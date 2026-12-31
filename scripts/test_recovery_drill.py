"""仅用合成事件和内存归档，禁止执行任何现场适配器。"""
import contextlib
import io
import json
import unittest
from datetime import datetime, timezone
from unittest.mock import patch

import recovery_drill as d

BASE = 1800000000
ISOLATION = "p11-abc123"


def iso(ts):
    return datetime.fromtimestamp(ts, timezone.utc).isoformat()


def sample(request):
    action, scenario = request["action"], request["scenario"]
    if action == "preflight":
        return dict(request, ok=True, isolated=True, ready=True,
                    namespace="hmdp-" + ISOLATION, context="kind-" + ISOLATION)
    if action == "recover":
        return dict(request, ok=True, restored=True)
    n = list(d.EFFECT).index(scenario) + 1
    paid = scenario == "payment"
    t = request["deadline_at"] - 900
    count, active = (2, 1) if paid else (8, 8)
    rows = []
    queues = dict.fromkeys(d.QUEUES.split(), 0)
    reply = dict(request, ok=True, restored=True, manual_steps=[], effect=d.EFFECT[scenario],
                 baseline=queues, final=queues.copy(), business=rows, baseline_at=t+1,
                 injected_at=t+15, effect_at=t+16, revoked_at=t+36, recovered_at=t+40, drained_at=t+70)

    def emit(event, delta, **fields):
        rows.append(dict(event=event, at=t+delta, **fields))

    emit("start", 2, scenario=scenario, users=count, manifest="d"*64, revision=1)
    emit("sale", 3, shop_id=n, voucher_id=10+n, starts_at=t+10, stock=count, price_cents=1350)
    for i in range(count):
        user, oid = 10**12+n*100+i, chr(65+n)+chr(65+i)*25
        offset = 11+i*20 if paid else 17+i
        start = dict(index=i, user_id=user, voucher_id=10+n, started_at=t+offset)
        emit("submit_start", offset, **start)
        emit("submit", offset+1, **start, finished_at=t+offset+1, http_status=202,
             order_id=oid, accepted=True, outcome="accepted")
        if paid or i == count - 1:
            emit("probe", offset+2 if paid else 39, index=i, order_id=oid, success=True,
                 http_status=200, outcome="response")
        else:
            emit("db_confirmed", 44, user_id=user, order_id=oid)
        cancelled = paid and i == 1
        emit("order", 60, order_id=oid, user_id=user, status="cancelled" if cancelled else "confirmed",
             payment_status=("refunded" if cancelled else "paid") if paid else "unpaid",
             reason="user_cancelled" if cancelled else "-", synced=cancelled, evidence=True,
             claim=not cancelled, cancelled_at_present=cancelled)
        if paid:
            pair = dict(order_id=oid, payment_id=chr(75+i)*26)
            emit("suppressed", offset+5, injected_at=t+offset+4, channel="simulated", journal_count=0,
                 payment_status="pending", amount_cents=1350, **pair)
            emit("recovered", offset+10, recovered_at=t+offset+9, **pair)
            emit("posting", 48, kind="capture", journal_id=i+1, occurred_at=iso(t+offset+4),
                 recorded_at=iso(t+offset+8), amount_cents=1350, **pair)
            if cancelled:
                emit("posting", 49, kind="refund", journal_id=3, occurred_at=iso(t+43),
                     recorded_at=iso(t+44), amount_cents=1350, **pair)
            else:
                emit("receipt", 25, kind="redeemed", replayed=True, receipt_id=1,
                     occurred_at=iso(t+24), amount_cents=1350, **pair)
    totals = dict.fromkeys(d.COUNTS.split(), 0)
    totals.update(attempted=count, accepted=count, confirmed=count, active_confirmed=active,
                  cancelled=count-active, confirmed_then_cancelled=count-active)
    if paid:
        amounts = dict(captured_cents=2700, refunded_cents=1350, redeemed_cents=1350, net_cents=1350)
        emit("daily", 50, date=iso(t+8*3600)[:10], differences=0, **amounts)
        totals.update(injected_at=t+15, recovered_at=t+40, **amounts)
    emit("inventory", 55, voucherId=10+n, checkedAt=iso(t+54), status="consistent", totalStock=count,
         confirmedOrders=active, mysqlClaims=active, redisBuyers=active, pendingResolutions=0,
         mysqlRemaining=count-active, redisRemaining=count-active)
    emit("summary", 65, scenario=scenario, ok=True, shop_id=n, voucher_id=10+n,
         file=f"business-{scenario}-{'a'*24}.jsonl", inventory_ok=True, **totals)
    emit("sessions_removed", 66)
    rows.sort(key=lambda row: row["at"])
    return reply


def event(reply, name):
    return next(r for r in reply["business"] if r["event"] == name)


class DrillTest(unittest.TestCase):
    def setUp(self):
        self.output = io.StringIO()
        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        stack.enter_context(contextlib.redirect_stdout(self.output))
        stack.enter_context(contextlib.redirect_stderr(self.output))
        stack.enter_context(patch.object(d.subprocess, "Popen", side_effect=AssertionError("禁止启动进程")))
        self.file = io.BytesIO()
        self.calls = []

    def simulate(self, change=None, fail_write=False):
        def fake_invoke(path, digest, request):
            self.calls.append((request["action"], request["scenario"]))
            reply = sample(request)
            status = (change and change(reply)) or "success"
            return status, reply

        def record(stream, row):
            if fail_write and len(self.calls) >= 2:
                raise OSError("disk full")
            stream.write(json.dumps(row).encode()+b"\n")

        with patch.object(d, "invoke", fake_invoke), patch.object(d, "adapter_hash", return_value="b"*64), \
             patch.object(d.time, "time", side_effect=range(BASE, BASE+2000, 100)), patch.object(d, "append", record):
            d.run_series(self.file, object(), ISOLATION)

    def verify(self):
        self.file.seek(0)
        d.run_series(self.file)

    def test_five_rounds_and_read_only_replay(self):
        self.simulate()
        self.assertEqual(self.calls, [("preflight", None)] + [("round", s) for s in d.EFFECT])
        self.verify()
        self.assertIn('"drain_seconds": 30', self.output.getvalue())
        self.assertIn('"recovery_seconds": 25', self.output.getvalue())

    def test_failed_preflight(self):
        with self.assertRaises(ValueError):
            self.simulate(lambda reply: reply.update(ready=False))
        self.assertEqual(self.calls, [("preflight", None)])

    def test_failure_retains_evidence_and_stops(self):
        def change(reply):
            if reply["action"] == "round" and reply["scenario"] == "kafka":
                reply.update(ok=False)
                event(reply, "summary")["confirmed_lost"] = 1
                return "nonzero"
        with self.assertRaises(ValueError):
            self.simulate(change)
        self.assertEqual(self.calls[-2:], [("round", "kafka"), ("recover", "kafka")])
        self.assertIn(b'"confirmed_lost": 1', self.file.getvalue())
        with self.assertRaises(ValueError):
            self.verify()
        self.file.seek(0, io.SEEK_END)
        self.file.write(b"{}\n")
        with self.assertRaisesRegex(ValueError, "追加"):
            self.verify()

    def test_interrupted_or_secret_bearing_reply(self):
        for fault in (KeyboardInterrupt, TimeoutError, "sensitive", "wrong_id"):
            with self.subTest(fault=fault):
                def change(reply):
                    if reply["action"] == "round":
                        if fault == "sensitive":
                            event(reply, "order")["token"] = "DO_NOT_ARCHIVE"
                        elif fault == "wrong_id":
                            reply["run_id"] = "DO_NOT_ARCHIVE"
                        else:
                            raise fault()
                with self.assertRaises(ValueError):
                    self.simulate(change)
                self.assertEqual(self.calls[-1], ("recover", "rollout"))
                self.assertNotIn(b"DO_NOT_ARCHIVE", self.file.getvalue())
                self.assertNotIn("DO_NOT_ARCHIVE", self.output.getvalue())

    def test_recover_even_if_evidence_disk_fills(self):
        with self.assertRaisesRegex(ValueError, "恢复未证实"):
            self.simulate(fail_write=True)
        self.assertEqual(self.calls[-1], ("recover", "rollout"))

    def test_failed_recover_does_not_resume(self):
        def change(reply):
            if reply["action"] in ("round", "recover"):
                reply.update(restored=False)
        with self.assertRaisesRegex(ValueError, "恢复未证实"):
            self.simulate(change)
        self.assertEqual(self.calls[-1], ("recover", "rollout"))
        with self.assertRaisesRegex(ValueError, "恢复未证实"):
            self.verify()

    def test_distinguish_absent_orders(self):
        def absent(reply):
            reply["business"].remove(event(reply, "order"))
        def unseen(reply):
            absent(reply)
            reply["business"].remove(event(reply, "db_confirmed"))
        def lost(reply):
            unseen(reply)
            event(reply, "summary").update(reservation_lost=1, unresolved=1, ok=False)
        with self.assertRaisesRegex(ValueError, "受理缺单，预占待核实"):
            self.assess("redis", unseen)
        with self.assertRaisesRegex(ValueError, "受理预占丢失"):
            self.assess("redis", lost)
        with self.assertRaisesRegex(ValueError, "已确认丢失"):
            self.assess("redis", absent)

    def test_midnight_refund_by_occurrence_day(self):
        # 16:00 UTC 为上海次日零点。第二笔扣款当天记账，退款在次日发生。
        t = int(d.moment("2026-12-30T15:59:20Z").timestamp())
        request = dict(action="round", scenario="payment", isolation=ISOLATION, run_id="e"*32, deadline_at=t+900)
        reply = sample(request)
        day = event(reply, "daily")
        day.update(refunded_cents=0, net_cents=2700)
        reply["business"].insert(reply["business"].index(day)+1, dict(day, date="2026-12-31",
                                 captured_cents=0, refunded_cents=1350, redeemed_cents=0, net_cents=-1350))
        result = dict(status="success", reply=reply, finished_at=t+80)
        d.check_result(request, result, t, {})
        day["date"] = "2026-12-31"
        with self.assertRaises(ValueError):
            d.check_result(request, result, t, {})

    def test_time_identity_and_provenance(self):
        with self.assertRaisesRegex(ValueError, "库存审计"):
            self.assess("kafka", lambda r: event(r, "inventory").update(checkedAt=iso(BASE+13)))
        with self.assertRaises(ValueError):
            self.assess("rollout", lambda r: r["business"].insert(
                r["business"].index(event(r, "db_confirmed")), event(r, "db_confirmed")))
        with self.assertRaises(ValueError):
            self.assess("payment", lambda r: event(r, "probe").update(success=False))
        with self.assertRaises(ValueError):
            self.assess("payment", lambda r: event(r, "posting").update(occurred_at="2026-01-01T00:00:00"))
        with self.assertRaises(ValueError):
            self.assess("social", lambda r: r.update(run_id="d"*32))
        with self.assertRaises(ValueError):
            self.assess("kafka", lambda r: r.update(deadline_at=BASE+90))

    def test_bad_json(self):
        for raw in (b'{"a":0,"a":0}', b'{}{}', b'NaN', b'Infinity', b'\xff', b' '*(d.MAX_BYTES+257)+b"{}"):
            with self.assertRaises(ValueError):
                d.decode(raw)

    def test_no_reordering_deletion_or_replacement(self):
        self.simulate()
        lines = self.file.getvalue().splitlines(keepends=True)
        for bad in (lines[:-1], lines[:3]+lines[5:], lines[:5]+lines[3:], lines+lines[-2:],
                    lines[:3]+lines[5:7]+lines[3:5]+lines[7:]):
            self.file = io.BytesIO(b"".join(bad))
            with self.assertRaises(ValueError):
                self.verify()

    def assess(self, scenario, change):
        request = dict(action="round", scenario=scenario, isolation=ISOLATION, run_id="e"*32, deadline_at=BASE+900)
        reply = sample(request)
        change(reply)
        d.check_result(request, dict(status="success", reply=reply, finished_at=BASE+80), BASE, {})

    def test_response_loss_is_distinct_from_reservation_loss(self):
        def change(reply):
            event(reply, "submit").update(http_status=0, order_id=None, outcome="transport_error", accepted=False)
            event(reply, "summary").update(response_lost=1, accepted=7)
        self.assess("redis", change)

    def test_only_in_window_attempt_needs_http_response(self):
        def change(reply, code, outcome):
            # 首笔在第 17 秒发起，其余请求在第 18 秒及以后发起。
            reply["revoked_at"] = BASE + 17.75
            event(reply, "submit").update(finished_at=BASE + 17.5, http_status=code,
                                          order_id=None, outcome=outcome, accepted=False)
            for name in ("db_confirmed", "order"):
                reply["business"].remove(event(reply, name))
            event(reply, "inventory").update(confirmedOrders=7, mysqlClaims=7, redisBuyers=7,
                                             mysqlRemaining=1, redisRemaining=1)
            event(reply, "summary").update(accepted=7, confirmed=7, active_confirmed=7)

        self.assess("rollout", lambda r: change(r, 429, "rejected"))
        for outcome in ("no_ready_gateway", "transport_error"):
            with self.subTest(outcome=outcome), self.assertRaisesRegex(ValueError, "无完整 HTTP 响应"):
                self.assess("rollout", lambda r: change(r, 0, outcome))

    def test_response_after_revocation_is_not_in_window(self):
        # 唯一在故障期间发起的请求于第 18 秒收到 202，已晚于解除时间。
        with self.assertRaisesRegex(ValueError, "无完整 HTTP 响应"):
            self.assess("redis", lambda r: r.update(revoked_at=BASE + 17.75))

    def test_pending_timeout_requires_unpaid(self):
        def change(reply, payment):
            reply["business"].remove(event(reply, "db_confirmed"))
            event(reply, "order").update(status="cancelled", reason="pending_timeout", synced=True,
                                         claim=False, evidence=False, cancelled_at_present=True,
                                         payment_status=payment)
            event(reply, "inventory").update(confirmedOrders=7, mysqlClaims=7, redisBuyers=7,
                                             mysqlRemaining=1, redisRemaining=1)
            event(reply, "summary").update(confirmed=7, active_confirmed=7, cancelled=1, pending_timeout=1)

        self.assess("kafka", lambda r: change(r, "unpaid"))
        for payment in ("paid", "refunded"):
            with self.subTest(payment=payment), self.assertRaisesRegex(ValueError, "预占超时的支付状态异常"):
                self.assess("kafka", lambda r: change(r, payment))

    def test_unresolved_duplicates_and_mismatch(self):
        for name, values in [
            ("order", dict(status="pending")), ("order", dict(claim=False)), ("submit", dict(index=2)),
            ("submit", dict(accepted=1)), ("submit", dict(http_status=200)), ("submit", dict(order_id=None)),
            ("submit", dict(user_id=100)), ("submit_start", dict(voucher_id=15)),
            ("inventory", dict(mysqlClaims=7)), ("inventory", dict(redisRemaining=1)),
            ("inventory", dict(status="repairable")), ("probe", dict(success=False)),
            ("summary", dict(accepted=1)), ("summary", dict(confirmed=9)),
        ] + [("summary", {k: 1}) for k in d.ZERO.split()]:
            with self.subTest(name=name, values=values), self.assertRaises(ValueError):
                self.assess("rollout", lambda r: event(r, name).update(values))

    def test_missing_or_duplicate_evidence(self):
        for name in ("submit_start", "submit", "order", "inventory", "summary", "sessions_removed", "receipt",
                     "suppressed", "recovered", "daily", "posting"):
            with self.subTest(name=name):
                with self.assertRaises(ValueError):
                    self.assess("payment", lambda r: r["business"].remove(event(r, name)))
                with self.assertRaises(ValueError):
                    self.assess("payment", lambda r: r["business"].insert(
                        r["business"].index(event(r, name)), event(r, name)))

    def test_payment_cross_checks(self):
        for name, values in [
            ("posting", dict(amount_cents=1349)), ("posting", dict(journal_id=3)),
            ("posting", dict(kind="refund")), ("posting", dict(payment_id="T"*26)),
            ("receipt", dict(replayed=False)), ("receipt", dict(payment_id="W"*26)),
            ("suppressed", dict(journal_count=1)), ("suppressed", dict(payment_status="paid")),
            ("daily", dict(differences=1)), ("daily", dict(net_cents=0)), ("summary", dict(refunded_cents=0)),
        ]:
            with self.subTest(name=name, values=values), self.assertRaises(ValueError):
                self.assess("payment", lambda r: event(r, name).update(values))

    def test_failure_gates(self):
        for values in (dict(restored=False), dict(drained_at=BASE+35), dict(recovered_at=BASE+37),
                       dict(effect="worker_restarted"), dict(manual_steps=["operator_required"]),
                       dict(manual_steps=["shell"]), dict(final={}), dict(ok=False)):
            with self.subTest(values=values), self.assertRaises(ValueError):
                self.assess("redis", lambda r: r.update(values))
        for k in d.QUEUES.split():
            with self.assertRaises(ValueError):
                self.assess("social", lambda r: r["final"].update({k: 1}))


if __name__ == "__main__":
    unittest.main()
