import unittest
import tempfile
from pathlib import Path
from collections import Counter
from unittest.mock import patch

if __package__:
    from . import social_hot
else:
    import social_hot


class LoadTest(unittest.TestCase):
    @patch.object(social_hot, "request", return_value=(503, None))
    def test_timing_trace_retains_slot_misses_and_sent_failures(self, request):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(social_hot.os.environ,
                SOCIAL_HOT_START_NS="10000000000", SOCIAL_HOT_TIMING_DIR=tmp):
            with patch.object(social_hot, "drop_reason", side_effect=[None, "slotFull"]):
                part = social_hot.run_load(2, 1, "comment", 1, [1], social_hot.time.monotonic_ns(), 0, 1)
            rows = [r.split() for r in (Path(tmp)/"social-timing-0.tsv").read_text().splitlines()]
            self.assertEqual(len(rows), 2)
            self.assertEqual(rows[0][:3], ["0", "comment", "10000000000"])
            self.assertEqual(rows[0][-2:], ["503", "error"])
            self.assertEqual(rows[1][:4], ["1", "comment", "10500000000", "0"])
            self.assertEqual(rows[1][-2:], ["0", "slotFull"])
            self.assertEqual(social_hot.summarize_load([part], 2)["failures"], 2)

    def test_misses_are_mutually_exclusive(self):
        self.assertEqual(social_hot.drop_reason(2, 2, 300_000_000, 0), "slotFull")
        self.assertEqual(social_hot.drop_reason(1, 2, 300_000_000, 0), "schedulerLate")
        self.assertIsNone(social_hot.drop_reason(1, 2, 250_000_000, 0))

    def test_merge_preserves_denominator_and_empty_groups(self):
        a = ({"feed_10": {(200, True): [1, 2], (503, False): [1000]}}, {1, 2},
             Counter({("messages_10", "slotFull"): 1}))
        b = ({"feed_10": {(200, True): [3], (0, False): [999], (200, False): [500]}}, {2},
             Counter({("messages_10", "schedulerLate"): 2}))
        report = social_hot.summarize_load([a, b], 9)
        self.assertEqual((report["attempted"], report["dropped"], report["failures"]), (6, 3, 6))
        self.assertEqual((report["httpErrors"], report["transportErrors"], report["invalidResponses"]), (1, 1, 1))
        self.assertEqual(report["failureRate"], 6 / 9)
        self.assertEqual(report["distinct_viewers"], 2)
        self.assertEqual(report["requestGroups"]["feed_10"]["p99_ns"], 3)
        row = report["requestGroups"]["messages_10"]
        self.assertEqual((row["planned"], row["attempted"], row["slotFull"], row["schedulerLate"]), (3, 0, 1, 2))
        self.assertIsNone(row["p99_ms"])
        with self.assertRaises(ValueError):
            social_hot.summarize_load([a, b], 8)

    def test_statuses_cannot_inflate_success(self):
        with self.assertRaises(ValueError):
            social_hot.summarize_load([({"detail": {(503, True): [10]}}, set(), Counter())], 1)

    @patch.object(social_hot, "request", side_effect=[(201, {"id": 5}), (200, None)])
    def test_successful_delete_preserves_one_comment_status(self, request):
        part = social_hot.run_load(1, 1, "comment", 1, [1], social_hot.time.monotonic_ns(), 0, 1)
        row = social_hot.summarize_load([part], 1)["requestGroups"]["comment"]
        self.assertEqual((row["success"], row["statuses"]), (1, {201: 1}))

    def test_http_threshold_before_rounding(self):
        part = ({"feed_10": {(200, True): [50_000_001] * 99 + [150_000_000]}}, set(), Counter())
        row = social_hot.summarize_load([part], 100)["requestGroups"]["feed_10"]
        self.assertEqual(row["p99_ns"], 50_000_001)
        self.assertGreater(row["p99_ms"], 50)

    def test_body_validation(self):
        for action in ("feed_10", "detail", "messages_10", "comment_depth", "comment_read", "publish"):
            for data in (None, {}, {"list": [None]}, social_hot.INVALID_RESPONSE):
                self.assertFalse(social_hot.valid_response(action, 200, data, 7))
        for action in ("like", "comment_delete"):
            self.assertTrue(social_hot.valid_response(action, 200, None, 7))
            self.assertFalse(social_hot.valid_response(action, 200, social_hot.INVALID_RESPONSE, 7))
        self.assertTrue(social_hot.valid_response("feed_10", 200, {"list": [{"id": 1}]}, 7))

    @patch.object(social_hot, "local")
    def test_response_envelope(self, local):
        response = local.conns.get.return_value.getresponse.return_value
        response.status = 200
        for raw in (b"{}", b'{"success":false}', b'{"data":null}'):
            response.read.return_value = raw
            self.assertEqual(social_hot.request(1, "GET", "/messages"), (200, social_hot.INVALID_RESPONSE))
        response.read.return_value = b'{"success":true}'
        self.assertEqual(social_hot.request(1, "DELETE", "/blog/like/1"), (200, None))

    @patch.object(social_hot, "request", side_effect=[(201, {"id": 5}), (503, None)])
    def test_comment_delete_failure_is_one_operation(self, request):
        part = social_hot.run_load(1, 1, "comment", 1, [1], social_hot.time.monotonic_ns(), 0, 1)
        report = social_hot.summarize_load([part], 1)
        self.assertEqual(request.call_count, 2)
        self.assertEqual((report["sentErrors"], report["attempted"], report["httpErrors"]), (1, 1, 1))

    @patch.object(social_hot, "request", return_value=(200, {"list": []}))
    def test_invalid_page_counted(self, request):
        part = social_hot.run_load(1, 1, "notifications", 1, [1], social_hot.time.monotonic_ns(), 0, 1)
        report = social_hot.summarize_load([part], 1)
        self.assertEqual((report["invalidResponses"], report["success"]), (1, 0))


if __name__ == "__main__":
    unittest.main()
