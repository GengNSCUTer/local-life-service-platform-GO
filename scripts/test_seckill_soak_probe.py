"""No sockets or sleeping. Exercise only the opt-in stage7 order path."""
from concurrent.futures import Future
from contextlib import redirect_stdout
from importlib.util import module_from_spec, spec_from_file_location
import io
import json
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

spec = spec_from_file_location('seckill_soak', Path(__file__).with_name('seckill-soak.py'))
soak = module_from_spec(spec)
spec.loader.exec_module(soak)
START = 100 * soak.SECOND
ORDER = 'A'*26


class OrderProbeTest(unittest.TestCase):
    def setUp(self):
        self.args = SimpleNamespace(port=[23000], prefix='test-', voucher=9700, rate=5, seconds=2,
                                    probe_start_ns=START)
        stub = patch.object(soak.http.client, 'HTTPConnection')
        self.conn = stub.start().return_value
        self.addCleanup(stub.stop)
        response = self.conn.getresponse.return_value
        response.status = 202
        response.read.return_value = json.dumps({'success': True, 'data': {'orderId': ORDER}})

    def test_expired_slot_does_not_send(self):
        pool = Mock()
        with patch.object(soak.time, 'time_ns', return_value=START+soak.SECOND):
            row, followup = soak.probe_submit(self.args, 1, START, pool)
        self.assertEqual(row['result'], 'missed')
        self.assertIsNone(row['dispatchedNs'])
        self.assertIsNone(followup)
        self.conn.request.assert_not_called()
        pool.submit.assert_not_called()

    def test_confirmation_does_not_hold_writer_or_log_tokens(self):
        pool = Mock()
        outstanding = pool.submit.return_value = Future()
        with patch.object(soak.time, 'time_ns', return_value=START+1_000_000):
            row, future = soak.probe_submit(self.args, 1, START, pool)
        self.assertIs(future, outstanding)
        self.assertFalse(outstanding.done())
        self.assertEqual(row['dispatchedNs'], START+1_000_000)
        self.assertEqual(row['result'], 'accepted')
        self.assertNotIn('test-', json.dumps(row))
        self.assertNotIn(ORDER, json.dumps(row))

    def test_order_marker_only_allowed_at_start_of_suffix(self):
        cases = {
            ORDER: 'accepted',
            '8' + ORDER[1:]: 'accepted',
            '9' + ORDER[1:]: 'accepted',
            'V2-01-8' + ORDER[1:]: 'accepted',
            'V3-16-9' + ORDER[1:]: 'accepted',
            'V2-17-8' + ORDER[1:]: 'invalid',
            '1' + ORDER[1:]: 'invalid',
            'A8' + ORDER[2:]: 'invalid',
            'V3-16-' + ORDER[:-1] + '9': 'invalid',
            '8' + ORDER: 'invalid',
            '9' + ORDER[2:]: 'invalid',
        }
        for order, expected in cases.items():
            with self.subTest(order=order), patch.object(soak.time, 'time_ns', return_value=START):
                self.conn.getresponse.return_value.read.return_value = json.dumps(
                    {'success': True, 'data': {'orderId': order}})
                pool = Mock()
                row, _ = soak.probe_submit(self.args, 1, START, pool)
                self.assertEqual(row['result'], expected)
                self.assertEqual(pool.submit.called, expected == 'accepted')

    def test_transport_timeout_is_a_dispatched_error(self):
        self.conn.getresponse.side_effect = soak.socket.timeout()
        with patch.object(soak.time, 'time_ns', return_value=START+42):
            row, _ = soak.probe_submit(self.args, 2, START, Mock())
        self.assertEqual((row['result'], row['dispatchedNs']), ('timeout', START+42))

    def test_probe_uses_common_deadline_and_independent_executors(self):
        class Executor:
            def __init__(self, size):
                self.size = size

            def __enter__(self):
                return self

            def __exit__(self, *args):
                pass

            def submit(self, fn, *args):
                result = Future()
                if fn is soak.probe_confirm:
                    self.assert_size(8)
                    result.set_result(('confirmed', args[-1] + 10))
                else:
                    self.assert_size(30)
                    result.set_result(fn(*args))
                return result

            def assert_size(self, size):
                if self.size != size:
                    raise AssertionError('writer and confirmation tasks must not share capacity')

        now = [START - soak.SECOND]
        def advance(seconds):
            now[0] += round(seconds*soak.SECOND)
        out = io.StringIO()
        with patch.object(soak.time, 'time_ns', side_effect=lambda: now[0]), patch.object(soak.time, 'sleep', advance), \
                patch.object(soak.concurrent.futures, 'ThreadPoolExecutor', Executor), redirect_stdout(out):
            code = soak.probe_load(self.args)
        events = [json.loads(line) for line in out.getvalue().splitlines()]
        summary = events.pop()
        self.assertEqual(code, 0)
        self.assertEqual(summary['confirmationSamples'], 2)
        self.assertEqual([r['dispatchedNs'] for r in events], [START]*5 + [START+soak.SECOND]*5)
        self.assertEqual(now[0], START + 2*soak.SECOND)


if __name__ == '__main__':
    unittest.main()
