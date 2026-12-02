"""Summarize a scheduled seconds-based seckill run in its artifact directory."""

import csv
import json
import os
from bisect import bisect_right
from pathlib import Path
import sys


def load_tsv(path):
    with path.open() as stream:
        return list(csv.reader(stream, delimiter="\t"))


def read_metrics(path):
    metrics = {}
    for line in path.read_text().splitlines():
        if line.startswith("#") or not line:
            continue
        metric, value = line.rsplit(" ", 1)
        metrics[metric] = float(value)
    return metrics


def duration_p99(metrics, previous, operation, outcome):
    prefix = f'hmdp_seckill_operation_duration_seconds_bucket{{operation="{operation}",outcome="{outcome}",le="'
    buckets = [(float(key[len(prefix):-2]), value - previous.get(key, 0))
               for key, value in metrics.items() if key.startswith(prefix)]
    if not buckets or not previous:
        return ""
    buckets.sort()
    count = buckets[-1][1]
    if count <= 0:
        return ""
    return next(bound * 1000 for bound, n in buckets if n >= count * .99)


def write_timeline(work, progress):
    previous_api, previous_worker = {}, {}
    columns = ["elapsed", "confirmed", "cancelled", "outbox", "pending", "kafka_lag", "lock_waits",
               "lock_wait_ms", "redis_reserve_p99_bucket_ms", "kafka_publish_p99_bucket_ms",
               "mysql_persist_p99_bucket_ms", "kafka_commit_p99_bucket_ms", "redis_finalize_p99_bucket_ms",
               "mysql_open_connections", "mysql_in_use_connections",
               "mysql_pool_wait_count", "worker_retries_total", "kafka_sample_timestamp", "max_pending_age_s"]
    with (work / "orders-timeline.tsv").open("w") as stream:
        writer = csv.DictWriter(stream, columns, delimiter="\t")
        writer.writeheader()
        for row in progress:
            second = row["elapsed"]
            api = read_metrics(work / f"metrics/{second}-api.prom")
            worker = read_metrics(work / f"metrics/{second}-worker.prom")
            pending_ages = [value for key, value in worker.items()
                            if key.startswith("hmdp_seckill_shard_pending_age_seconds{")
                            and worker.get(key.replace("pending_age_seconds", "queue_sample_up")) == 1]
            writer.writerow({**row,
                             "redis_reserve_p99_bucket_ms": duration_p99(api, previous_api, "redis_reserve", "accepted"),
                             "kafka_publish_p99_bucket_ms": duration_p99(worker, previous_worker, "kafka_publish", "ok"),
                             "mysql_persist_p99_bucket_ms": duration_p99(worker, previous_worker, "mysql_persist", "ok"),
                             "kafka_commit_p99_bucket_ms": duration_p99(worker, previous_worker, "kafka_commit", "ok"),
                             "redis_finalize_p99_bucket_ms": duration_p99(worker, previous_worker, "redis_finalize", "ok"),
                             "mysql_open_connections": worker.get('go_sql_open_connections{db_name="hmdp"}', ""),
                             "mysql_in_use_connections": worker.get('go_sql_in_use_connections{db_name="hmdp"}', ""),
                             "mysql_pool_wait_count": worker.get('go_sql_wait_count_total{db_name="hmdp"}', ""),
                             "worker_retries_total": sum(value for key, value in worker.items()
                                                         if key.startswith("hmdp_seckill_retries_total{")),
                             "kafka_sample_timestamp": worker.get('hmdp_seckill_monitor_last_success_timestamp_seconds{source="kafka"}', ""),
                             "max_pending_age_s": max(pending_ages, default="")})
            previous_api, previous_worker = api, worker



def histogram_delta(metrics, previous, family):
    buckets_by_label = {}
    prefix = family + "_bucket{"
    for key, value in metrics.items():
        if key.startswith(prefix):
            labels, bound = key[len(prefix):-2].rsplit(',le="', 1)
            buckets_by_label.setdefault(labels, []).append((float(bound), value - previous.get(key, 0)))
    for labels, buckets in buckets_by_label.items():
        buckets.sort()
        count = buckets[-1][1]
        if count <= 0 or any(n < 0 for _, n in buckets):
            continue
        key = family + "_sum{" + labels + "}"
        total = metrics[key] - previous.get(key, 0)
        if total < 0 or any((b - a) < 0 for (_, a), (_, b) in zip(buckets, buckets[1:])):
            continue
        p50, p95, p99 = (next(bound for bound, n in buckets if n >= count * q) for q in (.50, .95, .99))
        yield labels, int(count), total / count, p50, p95, p99


def write_breakdown(work, times, stages):
    family = "hmdp_seckill_step_duration_seconds"
    snapshots = {second: read_metrics(work / f"metrics/{second}-worker.prom") for second in times}
    if not any(key.startswith(family) for key in snapshots[times[-1]]):
        return
    stage_start = [stage["startSecond"] for stage in stages]
    end = stages[-1]["startSecond"] + stages[-1]["seconds"]
    windows = [("overall", times[0], times[-1])]
    for index, (start, stop) in enumerate(zip(stage_start, stage_start[1:] + [end]), 1):
        # Only attribute observations from complete scrape intervals inside the stage.
        samples = [second for second in times if start <= second <= stop]
        if len(samples) >= 2:
            windows.append((f"stage_{index}", samples[0], samples[-1]))
    if times[-1] > end:
        samples = [second for second in times if second >= end]
        if len(samples) >= 2:
            windows.append(("drain", samples[0], samples[-1]))
    with (work / "orders-breakdown.tsv").open("w") as stream:
        writer = csv.writer(stream, delimiter="\t")
        writer.writerow(["window", "from_seconds", "to_seconds", "series", "samples",
                         "mean_ms", "p95_bucket_ms", "p99_bucket_ms", "p50_bucket_ms"])
        for name, first, last in windows:
            if (not snapshots[first] or not snapshots[last] or
                    snapshots[first].get("process_start_time_seconds") != snapshots[last].get("process_start_time_seconds")):
                continue
            for metric in (family, "hmdp_seckill_order_age_seconds", "hmdp_seckill_operation_duration_seconds"):
                for labels, count, mean, p50, p95, p99 in histogram_delta(snapshots[last], snapshots[first], metric):
                    writer.writerow([name, first, last, labels, count, *(f"{v*1000:.3f}" for v in (mean, p95, p99, p50))])

def main(work):
    with (work / "orders-progress.tsv").open() as stream:
        progress = list(csv.DictReader(stream, delimiter="\t"))
    write_timeline(work, progress)
    header, data, counters, counter_values = load_tsv(work / "orders-summary.tsv")
    database = {key: int(value if value != "NULL" else 0)
                for key, value in zip(header + counters, data + counter_values)}
    status, finished = load_tsv(work / "orders-finish.tsv")[0]
    offsets, inventory = load_tsv(work / "orders-audit-status.tsv")[0]
    if status == "client_failed" or not (work / "orders-http.json").stat().st_size:
        print(f"Client report unavailable ({status}). Database totals: {database}")
        return 1
    http = json.loads((work / "orders-http.json").read_text())
    total, seconds = http["total"], http["perSecond"]
    times = [int(row["elapsed"]) for row in progress]
    confirmed = [int(row["confirmed"]) for row in progress]
    write_breakdown(work, times, http["stages"])

    def confirmation_at(second):
        right = bisect_right(times, second)
        if right == len(times):
            return confirmed[-1]
        if right == 0:
            return 0
        left = right - 1
        ratio = (second - times[left]) / (times[right] - times[left])
        return confirmed[left] + ratio * (confirmed[right] - confirmed[left])

    def peak(field):
        return max(((int(row[field]), int(row["elapsed"])) for row in progress
                    if row[field] != "NA"), default=(None, None), key=lambda pair: pair[0])

    peak_confirmed = max(((b - a) / (end - start) for a, b, start, end in
                          zip(confirmed, confirmed[1:], times, times[1:]) if end > start), default=0)
    lines = [
        "# 秒杀流量曲线压测",
        "",
        "| 目标 RPS | 时长 (s) | 发出平均 / 峰值 RPS | 受理平均 / 峰值 RPS | 确认平均 / 峰值 (单/s) | P95 / P99 (ms) | 系统错误 / 超时 | 业务拒绝 |",
        "| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    missed_ppm = int(os.environ.get("ORDER_TEST_ALLOW_MISSED_PPM", 0))
    rate_valid = total["dropped"] * 1_000_000 <= total["scheduled"] * missed_ppm
    for stage in http["stages"]:
        start = stage["startSecond"]
        duration = stage["seconds"]
        end = start + duration
        window = seconds[start:end]
        rate = sum(row["sent"] for row in window) / duration
        rate_valid &= abs(rate - stage["targetRPS"]) <= stage["targetRPS"] * .05
        accepted = sum(row["accepted"] for row in window) / duration
        final_rate = (confirmation_at(end) - confirmation_at(start)) / duration
        final_peak = max(((b - a) / (right - left) for a, b, left, right in
                          zip(confirmed, confirmed[1:], times, times[1:])
                          if start <= left < right <= end), default=None)
        confirmation = f"{final_rate:,.1f} / {final_peak:,.1f}" if final_peak is not None else "—"
        business = sum(stage[key] for key in ("soldOut", "duplicate", "backpressure", "otherRejected"))
        lines.append(f"| {stage['targetRPS']:,} | {duration} | {rate:,.1f} / "
                     f"{max((row['sent'] for row in window), default=0):,} | {accepted:,.1f} / "
                     f"{max((row['accepted'] for row in window), default=0):,} | {confirmation} | "
                     f"{stage['p95Ms']} / {stage['p99Ms']} | {stage['errors']} / {stage['timeouts']} | {business} |")

    final_worker = read_metrics(work / f"metrics/{times[-1]}-worker.prom") if times else {}
    dlq_lag = final_worker.get('hmdp_seckill_kafka_lag{group="hmdp-seckill-dlq-v1",partition="0",topic="hmdp.seckill.order.dlq.v1"}')
    success = (rate_valid and status == "drained" and offsets == inventory == "pass" and dlq_lag == 0
               and total["sent"] == total["accepted"]
               and all(database[key] == total["accepted"] for key in ("orders", "confirmed", "claims"))
               and all(database[key] == 0 for key in ("cancelled", "unexpected_pairs", "missing_matching_claims",
                                                     "dead_letters", "reservation_anomalies")))
    elapsed = http["elapsedSeconds"]
    lag, lag_time = peak("kafka_lag")
    outbox, outbox_time = peak("outbox")
    pending, pending_time = peak("pending")
    errors = total["errors"] + total["timeouts"]
    last_sample = int(finished) if status == "drained" else (times[-1] if times else 0)
    lines.extend([
        "",
        f"- 验收 {'通过' if success else '失败'}，发压曲线 {'有效' if rate_valid else '无效'}，允许漏发 {missed_ppm / 10_000:.4f}%。",
        f"- 发出 {total['sent']:,} 笔，漏发 {total['dropped']:,} 笔，迟发超过 20 ms {total['lateOver20ms']:,} 笔。"
        f" HTTP 受理 {total['accepted']:,} 笔，总体 P95 / P99 为 {total['p95Ms']} / {total['p99Ms']} ms。",
        f"- HTTP 发出平均 / 峰值为 {total['sent'] / elapsed:,.1f} / "
        f"{max((row['sent'] for row in seconds), default=0):,} 请求/秒，受理平均 / 峰值为 "
        f"{total['accepted'] / elapsed:,.1f} / {max((row['accepted'] for row in seconds), default=0):,} 笔/秒。"
        f" 系统错误与超时合计 {errors:,} 笔，占 {errors / max(total['sent'], 1):.4%}。",
        f"- MySQL 确认 {database['confirmed']:,} 笔，确认平均 / 峰值为 "
        f"{database['confirmed'] / max(last_sample, 1):,.1f} / {peak_confirmed:,.1f} 单/秒。"
        f" 结束状态 `{status}`，第 {last_sample} 秒采完最后一组指标。",
        f"- Kafka lag 峰值 {lag}（第 {lag_time} 秒），Redis outbox 峰值 {outbox}（第 {outbox_time} 秒），"
        f"待确认索引峰值 {pending}（第 {pending_time} 秒）。",
        f"- MySQL 行锁等待共 {progress[-1]['lock_waits']} 次，累计 {progress[-1]['lock_wait_ms']} ms。"
        f" Kafka 订单分区对账 `{offsets}`，死信 Lag {dlq_lag if dlq_lag is not None else 'NA'}，"
        f"逐活动库存对账 `{inventory}`。",
    ])
    lines.append(f"- 业务响应包含售罄 {total['soldOut']:,} 笔、重复 {total['duplicate']:,} 笔、"
                 f"背压 {total['backpressure']:,} 笔、其他拒绝 {total['otherRejected']:,} 笔。")
    if status == "drained":
        lines.append(f"- 从计划停发到采样确认排空约 {max(0, last_sample - total['seconds'])} 秒。")
    if total.get("firstError"):
        lines.append(f"- 首个 HTTP 系统异常为 `{total['firstError']}`。")
    lines.extend(["", f"Kafka lag 约每 10 秒更新，确认吞吐约每 {os.environ.get('ORDER_TEST_PROFILE_INTERVAL', '10')} 秒采样，HTTP 峰值按 1 秒统计。"
                  "阶段吞吐以实际发生时间归桶，p95/p99 以请求所属阶段统计。"
                  "确认均值由相邻采样插算，阶段内没有完整采样窗口时以 — 标记。", ""])
    (work / "orders-report.md").write_text("\n".join(lines))
    print("\n".join(lines))
    return 0 if success else 1


if __name__ == "__main__":
    sys.exit(main(Path(sys.argv[1])))
