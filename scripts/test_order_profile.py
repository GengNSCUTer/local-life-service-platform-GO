"""Offline fixtures for the scheduled order report. No services or requests."""

import contextlib
import io
import json
import runpy
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
from collections import Counter
from pathlib import Path


with patch.object(sys, "path", [str(Path(__file__).parent), *sys.path]):
    report = runpy.run_path(str(Path(__file__).with_name("order-profile-report.py")))


class OrderReportTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.work = Path(tmp.name)
        (self.work / "metrics").mkdir()
        self.write("metrics/1-api.prom", "")
        self.write("metrics/1-worker.prom",
                   'hmdp_seckill_kafka_lag{group="hmdp-seckill-dlq-v1",partition="0",topic="hmdp.seckill.order.dlq.v1"} 0\n')
        self.write("orders-audit-status.tsv", "pass\tpass\n")
        self.write("orders-finish.tsv", "drained\t1\n")

    def write(self, name, data):
        (self.work / name).write_text(data)

    def inventory(self, voucher, stock, confirmed):
        self.write(f"audit-{voucher}.json", json.dumps(dict(
            voucherId=voucher, status="consistent", totalStock=stock, confirmedOrders=confirmed,
            mysqlClaims=confirmed, redisBuyers=confirmed, pendingResolutions=0,
            mysqlRemaining=stock-confirmed, redisRemaining=stock-confirmed)))

    def offsets(self, count):
        rows = ["GROUP TOPIC PARTITION CURRENT-OFFSET LOG-END-OFFSET LAG"]
        for partition in range(24):
            n = count // 24 + (partition < count % 24)
            values = f"{n} {n} 0" if n else "- 0 -"
            rows.append(f"hmdp-seckill-orders-v1 hmdp.seckill.order.v1 {partition} {values}")
        self.write("orders-offsets-after.txt", "\n".join(rows) + "\n")

    def simulate(self, outcome="accepted", mode="strict", resolved=False, count=3, ppm=0):
        self.write("orders-fixture.tsv", f"audit_mode\t{mode}\naccepted_ids\t1\nallow_missed_ppm\t{ppm}\nconfirmations\t0\n")
        rows = ["\t".join(report["REQUEST_FIELDS"]) + "\n"]
        accepted, confirmed = [], []
        stats = Counter()
        for i in range(1, count + 1):
            voucher, user = (9916, 1) if i == 2 else (9900, i if i == 1 else i-1)
            result = outcome if i == 2 else "accepted"
            order = f"order-{count-i}" if result == "accepted" else ""
            if result == "duplicate":
                order = "recovered"
            rows.append(f"1\t{i}\t{voucher}\t{user}\t{result}\t{order}\n")
            stats[result] += 1
            if result == "accepted":
                accepted.append(f"{order}\t{voucher}\t{user}\n")
                confirmed.append(accepted[-1])
            elif resolved:
                confirmed.append(f"recovered\t{voucher}\t{user}\n")
        self.write("orders-plan.tsv", f"9900\t{count-1}\t{count-1}\n9916\t1\t1\n")
        self.write("orders-requests.tsv", "".join(rows))
        self.write("orders-accepted.tsv", "".join(accepted))
        self.write("orders-confirmed.tsv", "".join(sorted(confirmed)))
        self.inventory(9900, count-1, count-1)
        self.inventory(9916, 1, len(confirmed) - count + 1)
        self.offsets(len(confirmed))
        n = len(confirmed)
        self.write("orders-summary.tsv",
                   "orders\tconfirmed\tcancelled\tunexpected_pairs\tmissing_matching_claims\n"
                   f"{n}\t{n}\t0\t0\t0\nclaims\tdead_letters\treservation_anomalies\n{n}\t0\t0\n")
        self.write("orders-progress.tsv",
                   "elapsed\tconfirmed\tcancelled\toutbox\tpending\tkafka_lag\tlock_waits\tlock_wait_ms\n"
                   f"1\t{n}\t0\t0\t0\t0\t0\t0\n")
        total = {key: stats[key] for key in report["OUTCOMES"]}
        total.update(targetRPS=count, startSecond=0, scheduled=count, seconds=1, sent=count-stats["dropped"],
                     p95Ms=1, p99Ms=1, lateOver20ms=0)
        self.write("orders-http.json", json.dumps(dict(total=total, stages=[total], perSecond=[total], elapsedSeconds=0.999)))

    def run_report(self):
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            return report["main"](self.work)

    def test_exact_matching_and_duplicate_pairs(self):
        self.simulate()
        self.assertEqual(self.run_report(), 0)
        original = (self.work / "orders-confirmed.tsv").read_text()
        for invalid in (original.replace("9916", "9901"), original.replace("order-0", "order-1"),
                        original.replace("9900\t2", "9900\t1"), original.replace("order-2", "order-3")):
            self.write("orders-confirmed.tsv", invalid)
            self.assertEqual(self.run_report(), 1)
        self.write("orders-confirmed.tsv", original)
        self.write("orders-accepted.tsv", "")
        self.assertEqual(self.run_report(), 1)

    def test_overload_only_allows_backpressure(self):
        self.simulate("backpressure")
        self.assertEqual(self.run_report(), 1)
        self.simulate("backpressure", mode="overload")
        self.assertEqual(self.run_report(), 0)
        totals = report["load_tsv"](self.work / "orders-outcomes.tsv")
        self.assertEqual(dict(zip(totals[0], totals[2]))["backpressure"], "1")
        for outcome in ("otherRejected", "duplicate", "soldOut", "errors", "timeouts"):
            self.simulate(outcome, mode="overload")
            self.assertEqual(self.run_report(), 1, outcome)

    def admission_run(self, reserve=True, adaptive=False, hot_batch=False, requests=3):
        self.simulate("backpressure", mode="overload", count=requests)
        accepted = requests - 1
        script = Path(__file__).with_name("order-profile.sh").resolve()
        config = dict(pending=2048, outbox=128, age_ms=1500, hot_voucher=0, hot_pending=0, hot_outbox=0,
                      hot_age_ms=0, reserve_enabled=int(reserve), adaptive_enabled=int(adaptive))
        env = {"SECKILL_MYSQL_HOT_BATCH_BUCKET": str(hot_batch).lower()}
        if reserve:
            config.update(hot_voucher=9900 if adaptive or hot_batch else 9916, hot_pending=256, hot_outbox=96, hot_age_ms=500)
            env.update(SECKILL_ADMISSION_RESERVE_ENABLED="true", SECKILL_ADMISSION_HOT_VOUCHER=str(config["hot_voucher"]),
                       SECKILL_ADMISSION_HOT_PENDING="256", SECKILL_ADMISSION_HOT_OUTBOX="96",
                       SECKILL_ADMISSION_HOT_AGE="500ms", SECKILL_ADMISSION_ADAPTIVE_ENABLED=str(adaptive).lower())
        with (self.work / "orders-fixture.tsv").open("a") as stream:
            stream.write("pending_limit\t2048\noutbox_limit\t128\nmax_pending_age\t1.5s\n")
        harness = """source "$1"
work=$2
port=12300
curl() { echo "${!#}"; }
order_test_admission_baseline"""
        subprocess.run(["bash", "-eu", "-c", harness, "fixture", str(script), str(self.work)], env=env, check=True)
        gauges = "".join(f'hmdp_seckill_admission_config{{setting="{key}"}} {n}\n' for key, n in config.items())
        count = 'hmdp_seckill_operation_duration_seconds_count{operation="redis_reserve",outcome="'
        for role, port in (("api", 12306), ("worker", 12307)):
            path = self.work / f"orders-admission-{role}.prom"
            self.assertEqual(path.read_text().strip(), f"http://127.0.0.1:{port}/metrics")
            baseline = f"process_start_time_seconds {port}\n" + gauges
            baseline += "".join(f'hmdp_seckill_admission_hot_rejections_total{{reason="{k}"}} 0\n'
                                for k in ("pending", "outbox", "age"))
            if role == "api":
                baseline += count + 'accepted"} 7\n'
            else:
                baseline += (f"hmdp_seckill_mysql_hot_batch_bucket_enabled {int(hot_batch)}\n"
                             "hmdp_seckill_mysql_hot_batch_bucket_orders_total 5\n")
            path.write_text(baseline)
            after = baseline
            if role == "api":
                after = after.replace('accepted"} 7', 'accepted"} ' + str(7 + accepted)) + count + 'pending_overloaded"} 1\n'
                if reserve and not adaptive and not hot_batch:
                    after = after.replace('reason="pending"} 0', 'reason="pending"} 1')
            elif hot_batch:
                after = after.replace("hot_batch_bucket_orders_total 5", "hot_batch_bucket_orders_total 7")
            path = self.work / f"metrics/1-{role}.prom"
            dlq = "".join(line for line in path.read_text().splitlines(True) if line.startswith("hmdp_seckill_kafka_lag"))
            path.write_text(dlq + after)
        return config

    def test_hot_batch_report_distinguishes_configuration_and_confirmation_samples(self):
        for reserve, hot_batch, count, expected in [
            (False, False, 3, "未配置热券"),
            (True, False, 3, "热券 9916 的合桶功能已关闭，本轮无确认样本"),
            (True, True, 3, "热券 9900 的合桶功能已开启，合桶提交占该券确认订单的 2/2（100.00%）"),
            (True, True, 4, "合桶提交占该券确认订单的 2/3（66.67%）"),
        ]:
            with self.subTest(expected=expected):
                self.admission_run(reserve=reserve, hot_batch=hot_batch, requests=count)
                self.assertEqual(self.run_report(), 0)
                report_text = (self.work / "orders-report.md").read_text()
                self.assertIn(expected, report_text)
                self.assertNotIn("本轮热券确认 0 笔", report_text)
                self.assertNotIn("0/0（", report_text)
                if not reserve:
                    self.assertNotIn("合桶功能", report_text)

    def test_hot_batch_bucket_evidence(self):
        self.admission_run(hot_batch=True)
        self.assertEqual(self.run_report(), 0)
        proof = json.loads((self.work / "orders-admission.json").read_text())["hot_batch_bucket"]
        self.assertEqual(proof, dict(enabled=1, combined=2, hot_confirmed=2))
        worker = self.work / "metrics/1-worker.prom"
        original = worker.read_text()
        for old, new in [("hot_batch_bucket_enabled 1", "hot_batch_bucket_enabled 0"),
                         ("hot_batch_bucket_orders_total 7", "hot_batch_bucket_orders_total 4"),
                         ("hot_batch_bucket_orders_total 7", "hot_batch_bucket_orders_total 8"),
                         ("hmdp_seckill_mysql_hot_batch_bucket_orders_total 7", "")]:
            with self.subTest(new=new):
                worker.write_text(original.replace(old, new))
                self.assertEqual(self.run_report(), 1)
                self.assertFalse((self.work / "orders-admission.json").exists())

    def test_adaptive_feedback_counts_requests_and_switches_separately(self):
        self.admission_run(adaptive=True)
        self.assertEqual(self.run_report(), 1)  # Missing feedback is different from measured zeroes.
        for prefix, end in (("orders-admission", False), ("metrics/1", True)):
            for role, rows in {
                "api": [('budget_requests_total{mode="adaptive"}', 0, 0),
                        ('budget_requests_total{mode="fixed_fallback"}', 0, 2), ("fallbacks_total", 0, 1),
                        ('budget{setting="hot_pending"}', 2048, 2048), ('budget{setting="adaptive"}', 0, 0)],
                "worker": [('feedback_updates_total{result="success"}', 11, 12),
                           ('feedback_updates_total{result="failure"}', 1, 3), ("feedback_dropped_total", 0, 2),
                           ('feedback{setting="confirmed_5s"}', 0, 17), ('feedback{setting="hot_pending"}', 0, 64),
                           ('feedback{setting="updated_at_ms"}', 0, 10000)]
            }.items():
                with (self.work / f"{prefix}-{role}.prom").open("a") as stream:
                    for key, a, b in rows:
                        stream.write(f"hmdp_seckill_admission_{key} {b if end else a}\n")
        self.assertEqual(self.run_report(), 0)
        result = json.loads((self.work / "orders-admission.json").read_text())["feedback"]
        self.assertEqual([s["elapsed"] for s in result.pop("samples")], [None, 1])
        self.assertEqual(result, dict(adaptive_requests=0, fallback_requests=2, fallbacks=1,
                                      updates_success=1, updates_failure=2, dropped=2))
        self.assertIn("全程按硬限制回退", (self.work / "orders-report.md").read_text())
        path = self.work / "metrics/1-api.prom"
        original = path.read_text()
        for old, new in [('mode="fixed_fallback"} 2', 'mode="fixed_fallback"} 1'),
                         ('fallbacks_total 1', 'fallbacks_total 3'), ('"hot_pending"} 2048', '"hot_pending"} 512')]:
            path.write_text(original.replace(old, new))
            self.assertEqual(self.run_report(), 1)
        path.write_text(original.replace('mode="adaptive"} 0', 'mode="adaptive"} 1')
                        .replace('mode="fixed_fallback"} 2', 'mode="fixed_fallback"} 1'))
        self.assertEqual(self.run_report(), 0)
        self.assertIn("未证实动态调额", (self.work / "orders-report.md").read_text())
        self.assertFalse(json.loads((self.work / "orders-admission.json").read_text())["feedback_evidence"]["effective"])

    def test_dynamic_admission_needs_in_load_feedback_and_policy_use(self):
        def frame(elapsed, n, budget, confirmed, stamp, rpc=None):
            return (dict(adaptive_requests=n, fallback_requests=0, updates_success=n),
                    dict(elapsed=elapsed, hot_pending=budget, confirmed_5s=confirmed, updated_at_ms=stamp,
                         rpc_adaptive=int(n > 0), rpc_hot_pending=rpc or budget))

        start = frame(None, 0, 64, 0, 9000)
        first = frame(1, 1, 64, 0, 10500)
        second = frame(2, 2, 128, 1920, 11500)

        def proof(last=second, rejected=0, soft=0):
            return report["feedback_evidence"]([start, first, last], 256, 10_000_000_000, 3, rejected, soft)

        self.assertIsNone(report["feedback_evidence"]([start, start], 256, 10_000_000_000, 3, 0, 0))
        self.assertTrue(proof()["dynamic_observed"])
        self.assertTrue(proof(rejected=2, soft=1)["dynamic_observed"])
        hard = proof(rejected=2)
        self.assertEqual(hard["adaptive_accepted_or_soft_lower_bound"], 0)
        self.assertFalse(hard["effective"])
        for sample in [frame(2, 2, 64, 0, 11500), frame(2, 2, 128, 1920, 10500),
                       frame(3, 2, 128, 1920, 11500), frame(2, 2, 128, 1920, 13000)]:
            self.assertFalse(proof(sample)["effective"])
        for sample in [frame(2, 2, 64, 4, 11500), frame(2, 2, 128, 1920, 11500, rpc=64)]:
            self.assertTrue(proof(sample)["effective"])
            self.assertFalse(proof(sample)["dynamic_observed"])

    def test_admission_uses_rpc_and_worker_baselines(self):
        for reserve in (False, True):
            config = self.admission_run(reserve)
            self.assertEqual(self.run_report(), 0)
            result = json.loads((self.work / "orders-admission.json").read_text())
            self.assertEqual(result["config"], config)
            self.assertEqual(result["accepted"], 2)
            self.assertEqual(result["rejected"], dict(pending=1, age=0, outbox=0))
            self.assertEqual(result["hot_rejections"], dict(pending=int(reserve), age=0, outbox=0))

    def test_admission_missing_reset_or_inconsistent_fails_recheck(self):
        self.admission_run()
        self.assertEqual(self.run_report(), 0)
        for file, old, new in [
            ("orders-admission-api.prom", "process_start_time_seconds 12306", ""),
            ("orders-admission-worker.prom", 'setting="hot_pending"} 256', 'setting="hot_pending"} 64'),
            ("metrics/1-worker.prom", "process_start_time_seconds 12307", "process_start_time_seconds 99"),
            ("metrics/1-worker.prom", 'reason="pending"} 0', 'reason="pending"} 1'),
            ("metrics/1-api.prom", 'accepted"} 9', 'accepted"} 6'),
            ("metrics/1-api.prom", 'accepted"} 9', 'accepted"} 8'),
            ("metrics/1-api.prom", 'reason="pending"} 1', 'reason="pending"} 2'),
            ("metrics/1-api.prom", 'pending_overloaded"} 1', 'overloaded"} 1'),
            ("metrics/1-api.prom", 'reason="outbox"} 0', 'reason="outbox"} NaN'),
            ("orders-fixture.tsv", "admission_metrics\t1\n", "")]:
            with self.subTest(file=file, old=old, new=new):
                raw = (self.work / file).read_text()
                self.assertIn(old, raw)
                self.write(file, raw.replace(old, new))
                self.assertEqual(self.run_report(), 1)
                self.assertFalse((self.work / "orders-admission.json").exists())
                self.write(file, raw)

    def test_admission_counter_reset_invalidates_confirmation_summary(self):
        self.admission_run()
        self.write("confirmations-42-9000000000.tsv", self.enable_samples())
        progress = (self.work / "orders-progress.tsv").read_text().splitlines()
        self.write("orders-progress.tsv", progress[0] + "\n0\t0\t0\t0\t0\t0\t0\t0\t1\n1\t2\t0\t0\t0\t0\t0\t0\t1\n")
        for role in ("api", "worker"):
            self.write(f"metrics/0-{role}.prom", (self.work / f"orders-admission-{role}.prom").read_text())
        self.assertEqual(self.run_report(), 0)
        path = self.work / "metrics/0-api.prom"
        path.write_text(path.read_text().replace('accepted"} 7', 'accepted"} 10'))
        self.assert_invalid("invalid admission counter")

    def test_unknown_resolved_by_pair_still_fails(self):
        self.simulate("timeouts", mode="overload", resolved=True)
        self.assertEqual(self.run_report(), 1)
        differences = report["load_tsv"](self.work / "orders-differences.tsv")
        self.assertEqual(differences[1], ["1", "2", "9916", "1", "timeouts", "", "recovered"])

    def test_dropped_limit_and_audit_failures(self):
        self.simulate("dropped", count=1000, ppm=999)
        self.assertEqual(self.run_report(), 1)
        self.simulate("dropped", count=1000, ppm=1000)
        self.assertEqual(self.run_report(), 0)
        self.write("orders-audit-status.tsv", "fail\tpass\n")
        self.assertEqual(self.run_report(), 1)
        self.write("orders-audit-status.tsv", "pass\tfail\n")
        self.assertEqual(self.run_report(), 1)

    def test_invalid_sequence_or_forged_stage_total(self):
        self.simulate()
        log = (self.work / "orders-requests.tsv").read_text()
        self.write("orders-requests.tsv", log.replace("1\t2\t9916", "1\t3\t9916"))
        self.assertEqual(self.run_report(), 1)
        self.write("orders-requests.tsv", log)
        http = json.loads((self.work / "orders-http.json").read_text())
        http["stages"][0]["accepted"] = 2
        self.write("orders-http.json", json.dumps(http))
        self.assertEqual(self.run_report(), 1)


    def enable_samples(self):
        fixture = (self.work / "orders-fixture.tsv").read_text()
        self.write("orders-fixture.tsv", fixture.replace("confirmations\t0", "confirmations\t1"))
        self.write("worker.log", "")
        self.write("orders-worker-generations.tsv", "42\t8000000000\t20000000000\n")
        http = json.loads((self.work / "orders-http.json").read_text())
        http["startedAt"] = "1970-01-01T00:00:10Z"
        self.write("orders-http.json", json.dumps(http))
        self.write("orders-progress.tsv",
                   "elapsed\tconfirmed\tcancelled\toutbox\tpending\tkafka_lag\tlock_waits\tlock_wait_ms\tworker_generation\n"
                   "1\t3\t0\t0\t0\t0\t0\t0\t1\n")
        times = {"order-0": (10666, 12_666_000_000), "order-1": (10333, 12_333_000_001),
                 "order-2": (10000, 12_500_000_000), "recovered": (10333, 12_000_000_000)}
        return "".join(f"{self.work.name}\t42-9000000000\t{v}\t{u}\t{o}\t{times[o][0]}\t{times[o][1]}\n"
                       for o, v, u in report["load_tsv"](self.work / "orders-confirmed.tsv"))

    def summary(self):
        rows = report["load_tsv"](self.work / "orders-confirmation-summary.tsv")
        return dict(zip(rows[0], rows[-1]))

    def valid_run(self):
        self.simulate()
        samples = self.enable_samples()
        self.write("confirmations-42-9000000000.tsv", samples)
        self.assertEqual(self.run_report(), 0)
        return samples

    def assert_invalid(self, reason, evidence="orders-report.md"):
        self.assertEqual(self.run_report(), 1)
        self.assertIn(reason, (self.work / evidence).read_text())
        rows = report["load_tsv"](self.work / "orders-confirmation-summary.tsv")
        for row in rows[1:]:
            self.assertEqual(row[-5:], ["0", "", "", "", ""])

    def assert_recheck_failed(self, reason):
        self.assertEqual(self.run_report(), 1)
        self.assertFalse((self.work / "orders-confirmation-summary.tsv").exists())
        message = (self.work / "orders-report.md").read_text()
        self.assertNotIn("验收 通过", message)
        self.assertIn(reason, message)

    def test_truncated_fixture_cannot_reuse_old_confirmation_report(self):
        self.valid_run()
        self.assertEqual(self.summary()["valid"], "1")
        fixture = (self.work / "orders-fixture.tsv").read_text()
        self.write("orders-fixture.tsv", fixture.split("confirmations")[0])
        (self.work / "confirmations-42-9000000000.tsv").unlink()
        self.assert_recheck_failed("missing or invalid fixture setting confirmations")
        self.assertTrue((self.work / "orders-worker-generations.tsv").exists())

    def test_required_fixture_flags(self):
        self.valid_run()
        fixture = (self.work / "orders-fixture.tsv").read_text()
        for key in ("confirmations", "accepted_ids"):
            for flag in ("", "yes", "2"):
                with self.subTest(key=key, flag=flag):
                    row = f"{key}\t{flag}\n" if flag else ""
                    self.write("orders-fixture.tsv", fixture.replace(f"{key}\t1\n", row))
                    self.assert_recheck_failed(f"missing or invalid fixture setting {key}")
            self.write("orders-fixture.tsv", fixture + f"{key}\t0\n")
            self.assert_recheck_failed(f"duplicate fixture setting {key}")
        self.write("orders-fixture.tsv", fixture.replace("accepted_ids\t1", "accepted_ids\t0"))
        self.assert_recheck_failed("confirmations requires accepted_ids=1")

    def test_disabled_flags_conflict_with_recording_evidence(self):
        self.simulate()
        fixture = (self.work / "orders-fixture.tsv").read_text()
        for evidence in ("orders-worker-generations.tsv", "confirmations-42-9000000000.tsv",
                         "confirmations-42-9000000000.error", "worker.log"):
            with self.subTest(evidence=evidence):
                self.write(evidence, "HMDP_BENCH_CONFIRM_ERROR")
                self.assert_recheck_failed("confirmations=0 conflicts")
                self.assertTrue((self.work / evidence).exists())
                (self.work / evidence).unlink()
        self.write("orders-fixture.tsv", fixture.replace("accepted_ids\t1", "accepted_ids\t0"))
        self.assert_recheck_failed("accepted_ids conflicts")
        (self.work / "orders-accepted.tsv").unlink()
        self.assertEqual(self.run_report(), 0)
        self.assertEqual(self.run_report(), 0)

    def test_recheck_after_early_exit_preserves_inputs(self):
        samples = self.valid_run()
        previous = self.summary()
        self.assertEqual(self.run_report(), 0)
        self.assertEqual(self.summary(), previous)
        self.write("orders-finish.tsv", "client_failed\t-1\n")
        self.assert_recheck_failed("Client report unavailable")
        self.write("orders-finish.tsv", "drained\t1\n")
        self.assertEqual(self.run_report(), 0)
        self.assertEqual(self.summary(), previous)
        self.write("orders-http.json", "{")
        self.assert_recheck_failed("无法复核原始记录")
        self.assertEqual((self.work / "confirmations-42-9000000000.tsv").read_text(), samples)
        self.assertEqual((self.work / "orders-audit-status.tsv").read_text(), "pass\tpass\n")

    def test_recheck_inventory_despite_recorded_pass(self):
        self.valid_run()
        original = json.loads((self.work / "audit-9900.json").read_text())
        for key, value in (("voucherId", 7777), ("status", "mismatch"), ("totalStock", 1),
                           ("mysqlClaims", 0), ("redisBuyers", 3), ("pendingResolutions", 1),
                           ("mysqlRemaining", -1), ("redisRemaining", 1)):
            with self.subTest(key=key):
                self.write("audit-9900.json", json.dumps({**original, key: value}))
                self.assert_invalid("inventory mismatch for voucher 9900")

    def test_redis_sub_shard_identity_and_totals(self):
        self.valid_run()
        self.write("orders-plan.tsv", "9900\t2\t4\n9916\t1\t4\n")
        with (self.work / "orders-fixture.tsv").open("a") as stream:
            stream.write("redis_sub_shards\t4\n")
        for voucher, n in ((9900, 2), (9916, 1)):
            self.inventory(voucher, 4, n)
            audit = json.loads((self.work / f"audit-{voucher}.json").read_text())
            audit["redisSubShards"] = [dict(route=13+i, status="consistent", quota=1, redisRemaining=int(i >= n),
                                            redisBuyers=int(i < n), confirmedOrders=int(i < n)) for i in range(4)]
            self.write(f"audit-{voucher}.json", json.dumps(audit))
        self.assertEqual(self.run_report(), 0)
        part = audit["redisSubShards"][0]
        part.update(redisRemaining=1, redisBuyers=0, confirmedOrders=0)
        self.write("audit-9916.json", json.dumps(audit))
        self.assert_invalid("Redis sub-shard totals mismatch")
        part.update(route=14)
        self.write("audit-9916.json", json.dumps(audit))
        self.assert_invalid("unexpected Redis routes")

    def test_recheck_offset_coverage_and_values(self):
        self.valid_run()
        original = (self.work / "orders-offsets-after.txt").read_text()
        for invalid, reason in (("", "incomplete Kafka partitions"),
                                (original.replace("23 - 0 -", "22 - 0 -"), "invalid offsets"),
                                (original.replace("23 - 0 -", "24 - 0 -"), "incomplete Kafka partitions"),
                                (original.replace("0 1 1 0", "0 1 2 0"), "invalid offsets"),
                                (original.replace("0 1 1 0", "0 1 1 1"), "invalid offsets")):
            with self.subTest(reason=reason):
                self.write("orders-offsets-after.txt", invalid)
                self.assert_invalid(reason)

    def test_dead_letter_lag(self):
        self.valid_run()
        path = "metrics/1-worker.prom"
        self.write(path, (self.work / path).read_text().replace("} 0", "} 1"))
        self.assert_invalid("死信 Lag 1")

    def test_generation_must_cover_pre_restart_count(self):
        samples = self.valid_run()
        (self.work / "confirmations-42-9000000000.tsv").unlink()
        self.write("confirmations-43-11200000000.tsv", samples.replace("42-9000000000", "43-11200000000"))
        self.write("orders-worker-generations.tsv", "42\t8000000000\t11000000000\n43\t11100000000\t20000000000\n")
        for role in ("api", "worker"):
            self.write(f"metrics/3-{role}.prom", (self.work / f"metrics/1-{role}.prom").read_text())
        header = (self.work / "orders-progress.tsv").read_text().splitlines()[0]
        for snapshot, progress in ((0, 0), (1, 0), (0, 1), (1, 1)):
            self.write("orders-worker-restart.tsv", "elapsed_s\tconfirmed\toutbox\tpending\tkafka_lag\n"
                       f"1\t{snapshot}\t0\t2\t2\n")
            self.write("orders-progress.tsv", header + f"\n1\t{progress}\t0\t0\t2\t2\t0\t0\t1\n3\t3\t0\t0\t0\t0\t0\t0\t2\n")
            if snapshot or progress:
                self.assert_invalid("generation_coverage", "orders-confirmation-errors.tsv")
            else:
                self.assertEqual(self.run_report(), 0)

    def test_accepted_at_ms_not_after_http_end(self):
        samples = self.valid_run()
        path = "confirmations-42-9000000000.tsv"
        self.write(path, samples.replace("\t10000\t", "\t10999\t"))
        self.assertEqual(self.run_report(), 0)
        self.write(path, samples.replace("\t10000\t", "\t11000\t"))
        self.assert_invalid("clock", "orders-confirmation-errors.tsv")

    def test_accepted_at_ms_not_before_scheduled_slot(self):
        samples = self.valid_run()
        http = json.loads((self.work / "orders-http.json").read_text())
        # Slot 2 at 3 RPS adds 666666666ns. The extra 333334ns crosses a millisecond.
        http["startedAt"] = "1970-01-01T08:00:10.000333334+08:00"
        self.write("orders-http.json", json.dumps(http))
        self.assert_invalid("before_dispatch", "orders-confirmation-errors.tsv")
        self.write("confirmations-42-9000000000.tsv", samples.replace("\t10666\t", "\t10667\t"))
        self.assertEqual(self.run_report(), 0)

    def test_per_second_totals_must_match(self):
        self.valid_run()
        http = json.loads((self.work / "orders-http.json").read_text())
        for sent, accepted in ((4, 3), (3, 2)):
            http["perSecond"] = [dict(sent=sent, accepted=accepted)]
            self.write("orders-http.json", json.dumps(http))
            self.assert_invalid("perSecond counts differ from total")

    def test_schedule_must_be_contiguous(self):
        self.valid_run()
        http = json.loads((self.work / "orders-http.json").read_text())
        http["stages"][0]["startSecond"] = 1
        self.write("orders-http.json", json.dumps(http))
        self.assert_invalid("noncontiguous startSecond")
        http["stages"][0]["startSecond"] = 0
        http["total"]["seconds"] = 2
        self.write("orders-http.json", json.dumps(http))
        self.assert_invalid("incorrect total seconds")

    def test_zero_stage_duration_invalidates_previous_report(self):
        self.valid_run()
        http = json.loads((self.work / "orders-http.json").read_text())
        http["stages"][0]["seconds"] = 0
        self.write("orders-http.json", json.dumps(http))
        self.assert_invalid("档位参数无效")

    def test_saved_command_results_and_recomputed_status(self):
        self.valid_run()
        self.write("orders-audit-commands.tsv", "pass\tpass\n")
        self.assertEqual(self.run_report(), 0)
        self.write("orders-offsets-after.txt", "")
        self.assert_invalid("incomplete Kafka partitions")
        self.assertEqual((self.work / "orders-audit-status.tsv").read_text(), "fail\tpass\n")

    def test_duplicate_retains_original_order_without_acceptance(self):
        for mode in ("strict", "overload"):
            self.simulate("duplicate", mode, resolved=True)
            self.write("confirmations-42-9000000000.tsv", self.enable_samples())
            self.assert_invalid("重复 1 笔")
            diff = report["load_tsv"](self.work / "orders-differences.tsv")
            self.assertEqual(diff[1], ["1", "2", "9916", "1", "duplicate", "recovered", "recovered"])
            rows = report["load_tsv"](self.work / "orders-outcomes.tsv")
            self.assertEqual(dict(zip(rows[0], rows[2]))["accepted"], "0")

    def test_nanosecond_deadline_and_replay(self):
        self.simulate()
        samples = self.enable_samples()
        replay = samples.splitlines(True)[-1].replace("12500000000", "11000000000")
        self.write("confirmations-42-9000000000.tsv", samples + replay)
        self.assertEqual(self.run_report(), 0)
        totals = self.summary()
        self.assertEqual((totals["unique"], totals["within_2s"], totals["replays"]), ("3", "2", "1"))
        self.assertEqual((totals["goodput"], totals["p99_bucket_ms"]), ("2.000000", "2001"))

    def test_sample_errors_leave_diagnostics_and_hide_performance(self):
        self.simulate()
        samples = self.enable_samples()
        path = "confirmations-42-9000000000.tsv"
        for invalid, reason in (("", "missing"), (samples[:-1], "partial_line"),
                                (samples.replace("12666000000", "9999999999"), "clock"),
                                (samples.replace(self.work.name, "other-run"), "identity"),
                                (samples.replace("order-0", "order-1"), "identity"),
                                (samples.replace("42-9000000000", "43-9000000000"), "identity"),
                                (samples + samples.replace("\t10000\t", "\t10001\t"), "accepted_conflict")):
            self.write(path, invalid)
            self.assertEqual(self.run_report(), 1, reason)
            self.assertEqual(self.summary()["goodput"], "")
            self.assertIn(reason, (self.work / "orders-confirmation-errors.tsv").read_text())
        self.write(path, samples)
        self.write("confirmations-42-9000000000.error", "disk full")
        self.assertEqual(self.run_report(), 1)

    def test_missing_restart_does_not_publish_performance(self):
        self.simulate()
        samples = self.enable_samples()
        self.write("confirmations-42-9000000000.tsv", samples)
        with (self.work / "orders-fixture.tsv").open("a") as stream:
            stream.write("restart_worker_at\t10\n")
        self.assertEqual(self.run_report(), 1)
        self.assertEqual(self.summary()["goodput"], "")

    def test_restart_and_missing_generation(self):
        self.simulate()
        samples = self.enable_samples().splitlines(True)
        self.write("orders-worker-restart.tsv", "elapsed_s\tconfirmed\toutbox\tpending\tkafka_lag\n1\t2\t0\t1\t1\n")
        self.write("orders-progress.tsv", (self.work / "orders-progress.tsv").read_text().replace("1\t3\t", "1\t2\t"))
        self.write("orders-worker-generations.tsv", "42\t8000000000\t12700000000\n43\t12800000000\t20000000000\n")
        self.write("confirmations-42-9000000000.tsv", "".join(samples[:2]))
        self.write("confirmations-43-12900000000.tsv", samples[-1].replace("42-9000000000", "43-12900000000")
                   .replace("12500000000", "13000000000"))
        with (self.work / "orders-progress.tsv").open("a") as stream:
            stream.write("3\t3\t0\t0\t0\t0\t0\t0\t2\n")
        for role in ("api", "worker"):
            self.write(f"metrics/3-{role}.prom", (self.work / f"metrics/1-{role}.prom").read_text())
        self.assertEqual(self.run_report(), 0)
        self.write("orders-worker-generations.tsv", "42\t8000000000\t12100000000\n")
        self.assertEqual(self.run_report(), 1)
        self.assertIn("generation_gap", (self.work / "orders-confirmation-errors.tsv").read_text())

    def test_multistage_denominators(self):
        self.simulate()
        samples = self.enable_samples().replace("10666", "11000").replace("10333", "10500").replace("12333000001", "12500000001")
        self.write("confirmations-42-9000000000.tsv", samples)
        log = (self.work / "orders-requests.tsv").read_text()
        self.write("orders-requests.tsv", log.replace("1\t3\t9900", "2\t3\t9900"))
        http = json.loads((self.work / "orders-http.json").read_text())
        template = http["stages"][0]
        http["stages"] = [dict(template, targetRPS=n, startSecond=s, scheduled=n, sent=n, accepted=n)
                          for s, n in enumerate((2, 1))]
        http["perSecond"] = http["stages"]
        http["total"]["seconds"] = 2
        http["elapsedSeconds"] = 1.001
        self.write("orders-http.json", json.dumps(http))
        self.assertEqual(self.run_report(), 0)
        self.assertEqual(self.summary()["goodput"], "0.500000")
        rows = report["load_tsv"](self.work / "orders-outcomes.tsv")
        self.assertEqual([row[:3] for row in rows[1:]], [["1", "9900", "1"], ["1", "9916", "1"],
                                                        ["2", "9900", "1"], ["2", "9916", "0"]])

    def test_all_backpressure_needs_no_commit_file(self):
        self.simulate("backpressure", mode="overload")
        self.enable_samples()
        self.write("orders-requests.tsv", "\t".join(report["REQUEST_FIELDS"]) + "\n"
                   "1\t1\t9900\t1\tbackpressure\t\n1\t2\t9916\t1\tbackpressure\t\n1\t3\t9900\t2\tbackpressure\t\n")
        self.write("orders-accepted.tsv", "")
        self.write("orders-confirmed.tsv", "")
        self.inventory(9900, 2, 0)
        self.offsets(0)
        self.write("orders-summary.tsv", (self.work / "orders-summary.tsv").read_text().replace("2", "0"))
        http = json.loads((self.work / "orders-http.json").read_text())
        for stats in (http["stages"][0], http["total"], http["perSecond"][0]):
            stats.update(backpressure=3, accepted=0)
        self.write("orders-http.json", json.dumps(http))
        self.assertEqual(self.run_report(), 0)
        self.assertEqual(self.summary()["goodput"], "0.000000")

    def test_profile_drain_resamples_once_and_keeps_final_audits(self):
        script = Path(__file__).with_name("order-profile.sh").resolve()
        self.write("seckill-bench", """#!/bin/bash
echo '{"total":{"sent":10,"accepted":3,"backpressure":7}}'
""")
        (self.work / "seckill-bench").chmod(0o700)
        # Exercise the real sampling loop with a completed fake client and no services.
        harness = r"""
source "$1"
work=$2
python_bin=$3
mysql=(fake_mysql)
order_test_args=()
MYSQL_DATABASE=fixture HTTP_ADDR=fixture bench_worker=
kill() { [[ $1 == -0 ]] && return 1; exit 91; }
sleep() { [[ $1 == 1 ]]; SECONDS=$((SECONDS + 1)); }
order_test_lock_stats() { echo 0 0; }
order_test_queues() { echo 0 0; }
fake_mysql() {
    if [[ "$1" == --quick ]]; then echo final; return; fi
    if (( drain_retry )); then echo "$FINAL_SQL 0"; else echo "$FIRST_SQL $CANCELLED"; fi
}
order_test_metrics() {
    local count=$FIRST_BUCKET lag=0
    if (( drain_retry )); then count=$FINAL_BUCKET; lag=$FINAL_LAG; fi
    {
        echo 'hmdp_seckill_kafka_lag{topic="hmdp.seckill.order.v1"}' "$lag"
        if [[ $count != missing ]]; then
            echo 'hmdp_seckill_order_age_seconds_count{milestone="accepted_to_confirmed"}' "$count"
            echo 'hmdp_seckill_order_age_seconds_bucket{milestone="accepted_to_confirmed",le="+Inf"}' "$count"
        fi
    } > "$work/metrics/$1-worker.prom"
}
order_test_profile_audit() { echo audited > "$work/audit"; }
python3() {
    if [[ $1 == -c ]]; then "$python_bin" "$@"; return; fi
    [[ $1 == scripts/order-profile-report.py && $(cat "$work/audit") == audited ]]
    [[ $(cat "$work/orders-confirmed.tsv") == final ]]
    echo reported > "$work/report"
}
order_test_profile 10 1 9900
"""
        defaults = dict(FIRST_SQL="3", FIRST_BUCKET="3", FINAL_SQL="3", FINAL_BUCKET="3",
                        FINAL_LAG="0", CANCELLED="0", ORDER_TEST_CONFIRMATIONS="1")
        for changes, status, count in [
                ({}, "drained", 1),
                ({"FIRST_SQL": "2"}, "drained", 2),
                ({"FIRST_BUCKET": "2"}, "drained", 2),
                ({"FIRST_BUCKET": "missing"}, "drained", 2),
                ({"FIRST_SQL": "2", "FINAL_SQL": "2"}, "drain_unverified", 2),
                ({"FIRST_BUCKET": "2", "FINAL_BUCKET": "2"}, "drain_unverified", 2),
                ({"FIRST_SQL": "2", "FINAL_LAG": "1"}, "drain_unverified", 2),
                ({"FIRST_BUCKET": "4"}, "drain_unverified", 1),
                ({"FIRST_BUCKET": "missing", "ORDER_TEST_CONFIRMATIONS": "0"}, "drained", 1),
                ({"FIRST_BUCKET": "1", "ORDER_TEST_RESTART_WORKER_AT": "5"}, "drained", 1),
                ({"FIRST_SQL": "2", "ORDER_TEST_RESTART_MYSQL_AT": "5"}, "drained", 1),
                ({"FIRST_SQL": "2", "CANCELLED": "1"}, "drained", 1)]:
            with self.subTest(changes=changes):
                for name in ("audit", "report", "orders-confirmed.tsv"):
                    (self.work / name).unlink(missing_ok=True)
                subprocess.run(["bash", "-euo", "pipefail", "-c", harness, "drain", str(script),
                                str(self.work), sys.executable], check=True, capture_output=True,
                               env={**defaults, **changes}, timeout=5)
                self.assertTrue((self.work / "report").exists())
                progress = report["load_tsv"](self.work / "orders-progress.tsv")[1:]
                self.assertEqual(len(progress), count)
                self.assertEqual(progress[0][1], changes.get("FIRST_SQL", "3"))
                if count == 2:
                    self.assertGreater(int(progress[1][0]), int(progress[0][0]))
                self.assertEqual(report["load_tsv"](self.work / "orders-finish.tsv"),
                                 [[status, progress[-1][0] if status == "drained" else "-1"]])

    def test_window_fixture_requested_inputs(self):
        script = Path(__file__).with_name("order-profile.sh").resolve()
        for env, expected in [({}, ["0", "0", "false"]),
                              ({"KAFKA_ORDER_WINDOW_SIZE": "8", "KAFKA_ORDER_PROCESS_CONCURRENCY": "4",
                                "KAFKA_ORDER_MYSQL_BATCH": "true"}, ["4", "8", "true"])]:
            lines = subprocess.check_output(["bash", "-eu", "-c", 'source "$1"; order_test_consumer_fixture',
                                             "fixture", str(script)], env=env, text=True)
            self.assertEqual(dict(line.split("\t") for line in lines.splitlines()),
                             dict(zip(["order_concurrency", "order_window_size", "order_mysql_batch"], expected)))

    def test_window_metrics_report(self):
        self.simulate()
        self.write("orders-progress.tsv",
                   "elapsed\tconfirmed\tcancelled\toutbox\tpending\tkafka_lag\tlock_waits\tlock_wait_ms\n"
                   "0\t0\t0\t0\t0\t0\t9\t10\n1\t3\t0\t0\t0\t0\t11\t21\n")
        gauges = "".join(f'hmdp_seckill_order_consumer_config{{setting="{key}"}} {value}\n'
                         for key, value in dict(slots=4, window=8, mysql_batch=1, fill_ms=10).items())
        prefix = "hmdp_seckill_order_windows_total"
        full = f'{prefix}{{decision="batch",full="true",size="8"}}'
        step = "hmdp_seckill_step_duration_seconds"
        self.write("metrics/0-worker.prom", gauges + f"{full} 2\n"
                   'hmdp_seckill_shard_pending_age_seconds{shard="1"} 2.5\n'
                   'hmdp_seckill_shard_queue_sample_up{shard="1"} 1\n'
                   'hmdp_seckill_shard_pending_age_seconds{shard="2"} 90\n'
                   'hmdp_seckill_shard_queue_sample_up{shard="2"} 0\n'
                   f'{step}_count{{outcome="empty",step="relay_claim"}} 3\n')
        self.write("metrics/0-1-outbox-head-age-s.txt", "4.0\n")
        self.write("metrics/1-2-outbox-head-age-s.txt", "1.0\n")
        with (self.work / "metrics/1-worker.prom").open("a") as stream:
            stream.write(gauges + f"{full} 4\n"
                         f'{prefix}{{decision="singleton",full="false",size="1"}} 1\n'
                         f'{prefix}{{decision="stock_mismatch",full="false",size="3"}} 1\n'
                         f'{step}_count{{outcome="empty",step="relay_claim"}} 6\n'
                         f'{step}_count{{outcome="error",step="relay_claim"}} 1\n'
                         f'{step}_count{{outcome="ok",step="relay_claim"}} 2\n'
                         'hmdp_seckill_relay_claim_errors_total{reason="other"} 1\n'
                         f'{step}_bucket{{outcome="ok",step="order_window_fill",le="0.012"}} 4\n'
                         f'{step}_bucket{{outcome="ok",step="order_window_fill",le="+Inf"}} 4\n'
                         f'{step}_sum{{outcome="ok",step="order_window_fill"}} 0.020\n'
                         f'{step}_bucket{{outcome="ok",step="mysql_bucket_lookup",le="0.002"}} 3\n'
                         f'{step}_bucket{{outcome="ok",step="mysql_bucket_lookup",le="+Inf"}} 3\n'
                         f'{step}_sum{{outcome="ok",step="mysql_bucket_lookup"}} 0.003\n')
        self.assertEqual(self.run_report(), 0)
        headers, overall, stage = report["load_tsv"](self.work / "orders-windows.tsv")
        self.assertEqual(overall[1:], stage[1:])
        row = dict(zip(headers, overall))
        for key, value in dict(slots="4", window_size="8", mysql_batch="1", fill_ms="10", windows="4",
                               records="20", full="2", full_rate="0.500000", singletons="1", fallback_windows="1",
                               fallback_rate="0.250000", fallback_records="3", fallback_record_rate="0.150000",
                               lock_waits="2", lock_wait_ms="11", max_pending_age_s="2.5", max_outbox_head_age_s="4.0",
                               claim_attempts="6", claim_failures="1").items():
            self.assertEqual(row[key], value, key)
        self.assertEqual(json.loads(row["sizes"]), {"8": 2, "3": 1, "1": 1})
        self.assertEqual(json.loads(row["fallback_reasons"]), {"stock_mismatch": 1})
        self.assertEqual(json.loads(row["claim_errors"]), {"other": 1})
        breakdown = report["load_tsv"](self.work / "orders-breakdown.tsv")
        self.assertEqual(breakdown[1][4:8], ["4", "5.000", "12.000", "12.000"])
        lookups = [row for row in breakdown if 'step="mysql_bucket_lookup"' in row[3]]
        self.assertEqual([row[0] for row in lookups], ["overall", "stage_1"])
        self.assertTrue(all(row[4:8] == ["3", "1.000", "2.000", "2.000"] for row in lookups))
        text = (self.work / "orders-report.md").read_text()
        self.assertIn("满批 2/4 窗", text)
        self.assertIn("窗口上限 8 条", text)

    def test_window_metrics_missing_or_reset(self):
        self.simulate()
        (self.work / "metrics/1-api.prom").unlink()
        self.assertEqual(self.run_report(), 0)
        self.assertIn("无法核实生效窗口", (self.work / "orders-report.md").read_text())
        (self.work / "metrics/1-worker.prom").unlink()
        self.assertEqual(self.run_report(), 1)  # missing DLQ lag must still fail
        self.assertEqual(len(report["load_tsv"](self.work / "orders-windows.tsv")), 1)
        metric = 'hmdp_seckill_order_windows_total{decision="batch",full="true",size="4"}'
        self.assertEqual(report["window_stats"]({metric: 8}, {metric: 1}), {})
        self.assertEqual(report["window_stats"]({metric: 8}, {}), {})

    def test_breakdown_uses_each_generation_separately(self):
        progress = []
        for elapsed, count in enumerate((1, 4, 8, 10)):
            progress.append({"elapsed": elapsed, "worker_generation": 1 + elapsed // 2})
            metric = "hmdp_seckill_step_duration_seconds"
            self.write(f"metrics/{elapsed}-worker.prom",
                       f'{metric}_bucket{{step="commit",le="1"}} {count}\n'
                       f'{metric}_sum{{step="commit"}} {count}\n')
        report["write_breakdown"](self.work, progress, [{"startSecond": 0, "seconds": 3}])
        rows = report["load_tsv"](self.work / "orders-breakdown.tsv")
        self.assertEqual([(row[-1], row[4]) for row in rows if row[0] == "overall"], [("1", "3"), ("2", "2")])


if __name__ == "__main__":
    unittest.main()
