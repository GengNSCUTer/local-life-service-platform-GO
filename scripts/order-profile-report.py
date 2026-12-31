"""Summarize a scheduled seconds-based seckill run in its artifact directory."""

import csv
import json
import math
import mmap
import os
import re
import sys
from array import array
from bisect import bisect_right
from collections import Counter, defaultdict
from contextlib import ExitStack
from decimal import Decimal
from itertools import groupby
from pathlib import Path

from order_confirmations import ConfirmationAudit


def load_tsv(path):
    with path.open() as stream:
        return list(csv.reader(stream, delimiter="\t"))


def read_metrics(path, *, strict=False):
    metrics = {}
    if not path.is_file():
        return metrics
    for line in path.read_text().splitlines():
        if line.startswith("#") or not line:
            continue
        metric, value = line.rsplit(" ", 1)
        if strict and metric in metrics:
            raise ValueError(f"duplicate metric {metric} in {path.name}")
        metrics[metric] = float(value)
    return metrics


def duration_ms(value):
    if value == "0":
        return 0
    match = re.fullmatch(r"([0-9]+(?:\.[0-9]+)?)(ms|s|m|h)", value)
    if not match:
        raise ValueError("invalid admission age")
    return int(Decimal(match[1]) * {"ms": 1, "s": 1000, "m": 60000, "h": 3600000}[match[2]])


def admission_feedback(api, worker, elapsed, config):
    prefix = "hmdp_seckill_admission_"
    counts = dict(adaptive_requests=api[prefix + 'budget_requests_total{mode="adaptive"}'],
                  fallback_requests=api[prefix + 'budget_requests_total{mode="fixed_fallback"}'],
                  fallbacks=api[prefix + "fallbacks_total"],
                  updates_success=worker[prefix + 'feedback_updates_total{result="success"}'],
                  updates_failure=worker[prefix + 'feedback_updates_total{result="failure"}'],
                  dropped=worker[prefix + "feedback_dropped_total"])
    sample = {k: worker[prefix + f'feedback{{setting="{k}"}}'] for k in ("confirmed_5s", "hot_pending", "updated_at_ms")}
    sample.update({"rpc_" + k: api[prefix + f'budget{{setting="{k}"}}'] for k in ("hot_pending", "adaptive")})
    # The two endpoints and gauges are scraped independently, even during a switch.
    if (any(not n.is_integer() or n < 0 for n in sample.values())
            or sample["hot_pending"] > config["hot_pending"] or sample["rpc_adaptive"] not in (0, 1)
            or not (1 <= sample["rpc_hot_pending"] <= config["hot_pending"]
                    or sample["rpc_hot_pending"] == config["pending"])):
        raise ValueError("invalid admission feedback gauges")
    return counts, dict(elapsed=elapsed, **{key: int(value) for key, value in sample.items()})


def feedback_evidence(frames, limit, started_ns, seconds, hot_backpressure, soft):
    """Separate policy selection (even on hard rejection) from observed budget changes."""
    first, last = frames[0][0], frames[-1][0]
    adaptive = int(last["adaptive_requests"] - first["adaptive_requests"])
    if not adaptive and last["fallback_requests"] == first["fallback_requests"]:
        return None
    floor = (limit + 3) // 4
    stamps, worker_limits, rpc_limits = set(), set(), set()
    nonempty = regressed = False
    during_load = 0
    for (before, prev), (after, point) in zip(frames, frames[1:]):
        if not 0 <= point["elapsed"] < seconds:
            continue
        applied = int(after["adaptive_requests"] - before["adaptive_requests"])
        during_load += applied
        if applied and point["rpc_adaptive"] and floor <= point["rpc_hot_pending"] <= limit:
            rpc_limits.add(point["rpc_hot_pending"])
        stamp = point["updated_at_ms"]
        regressed |= stamp < prev["updated_at_ms"]
        if (started_ns is not None and 0 <= stamp * 1_000_000 - started_ns < seconds * 1_000_000_000
                and stamp > prev["updated_at_ms"] and after["updates_success"] > before["updates_success"]
                and floor <= point["hot_pending"] <= limit):
            stamps.add(stamp)
            worker_limits.add(point["hot_pending"])
            nonempty |= point["confirmed_5s"] > 0

    # Every soft rejection used a live budget. All remaining hot rejections
    # could have hit the hard limits, including requests with a live budget.
    accepted_min = max(0, adaptive - hot_backpressure)
    advancing = len(stamps) >= 2 and not regressed
    effective = advancing and nonempty and during_load > 0 and accepted_min + soft > 0
    return dict(floor=floor, worker_time_advanced=advancing, nonempty_worker_window=nonempty,
                worker_limits=sorted(worker_limits), rpc_limits=sorted(rpc_limits),
                adaptive_requests_seen_in_load=during_load, hot_hard_rejections=hot_backpressure - soft,
                adaptive_accepted_lower_bound=accepted_min, adaptive_accepted_or_soft_lower_bound=accepted_min + soft,
                effective=effective, dynamic_observed=effective and len(worker_limits) > 1 and len(rpc_limits) > 1)


def audit_admission(work, fixture, times, total, started_ns=None):
    if (not {"admission_metrics", "reserve_enabled", "adaptive_enabled"}.intersection(fixture)
            and not any(work.glob("orders-admission-*.prom"))):
        return None
    if fixture.get("admission_metrics") != "1" or any(a >= b for a, b in zip(times, times[1:])):
        raise ValueError("invalid admission sampling run")
    flags = {"false": 0, "true": 1}
    expected = dict(pending=int(fixture["pending_limit"]), outbox=int(fixture["outbox_limit"]),
                    age_ms=duration_ms(fixture["max_pending_age"]), hot_voucher=int(fixture["hot_voucher"]),
                    hot_pending=int(fixture["hot_pending"]), hot_outbox=int(fixture["hot_outbox"]),
                    hot_age_ms=duration_ms(fixture["hot_age"]), reserve_enabled=flags[fixture["reserve_enabled"]],
                    adaptive_enabled=flags[fixture["adaptive_enabled"]])
    reasons = dict(pending="pending_overloaded", outbox="overloaded", age="pending_age_overloaded")
    operation = 'hmdp_seckill_operation_duration_seconds_count{operation="redis_reserve",outcome="'
    outcomes = {operation + name + '"}': name for name in ("accepted", *reasons.values())}
    starts, previous, frames = {}, {}, []
    for elapsed in [None, *times]:
        prefix = "orders-admission" if elapsed is None else f"metrics/{elapsed}"
        pair = {}
        for role in ("api", "worker"):
            path = work / f"{prefix}-{role}.prom"
            pair[role] = metrics = read_metrics(path, strict=True)
            start = metrics["process_start_time_seconds"]
            if not math.isfinite(start) or start <= 0 or starts.setdefault(role, start) != start:
                raise ValueError(f"invalid process generation in {path.name}")
            for name, value in expected.items():
                if metrics[f'hmdp_seckill_admission_config{{setting="{name}"}}'] != value:
                    raise ValueError(f"admission setting {name} mismatch in {path.name}")
            if any(n and key.startswith(operation) and (role != "api" or key not in outcomes)
                   for key, n in metrics.items()):
                raise ValueError(f"unexpected reservation outcome in {path.name}")

        # Histogram series only appear after the first operation with this outcome.
        api = pair["api"]
        counts = {name: api.get(key, 0) for key, name in outcomes.items()}
        for reason in reasons:
            key = f'hmdp_seckill_admission_hot_rejections_total{{reason="{reason}"}}'
            counts[reason] = api[key]
            if pair["worker"][key] != 0:
                raise ValueError(f"unexpected Worker admission in {prefix}")
        worker = pair["worker"]
        if "hot_batch_bucket" in fixture or "hmdp_seckill_mysql_hot_batch_bucket_enabled" in worker:
            enabled = flags[fixture["hot_batch_bucket"]]
            if enabled > expected["reserve_enabled"] or worker["hmdp_seckill_mysql_hot_batch_bucket_enabled"] != enabled:
                raise ValueError(f"hot batch bucket setting mismatch in {prefix}")
            counts["combined"] = worker["hmdp_seckill_mysql_hot_batch_bucket_orders_total"]
        if expected["adaptive_enabled"]:
            feedback, sample = admission_feedback(api, pair["worker"], elapsed, expected)
            counts.update(feedback)
            frames.append((feedback, sample))
        for key, value in counts.items():
            if not float(value).is_integer() or value < previous.get(key, 0):
                raise ValueError(f"invalid admission counter {key} in {prefix}")
        if not previous:
            baseline = counts
        previous = counts

    delta = {key: int(value - baseline[key]) for key, value in counts.items()}
    rejected = {reason: delta[outcome] for reason, outcome in reasons.items()}
    hot = {reason: delta[reason] for reason in reasons}
    if delta["accepted"] != total["accepted"] or sum(rejected.values()) != total["backpressure"]:
        raise ValueError("Trade RPC admission counts disagree with HTTP")
    with (work / "orders-outcomes.tsv").open() as stream:
        hot_rows = [r for r in csv.DictReader(stream, delimiter="\t") if int(r["voucher_id"]) == expected["hot_voucher"]]
    hot_backpressure = sum(int(r["backpressure"]) for r in hot_rows)
    if any(hot[k] > rejected[k] for k in reasons) or sum(hot.values()) > hot_backpressure:
        raise ValueError("invalid hot rejection counts")
    result = dict(config=expected, accepted=delta["accepted"], rejected=rejected, hot_rejections=hot)
    if "hot_batch_bucket" in fixture:
        confirmed = sum(int(r["confirmed"]) for r in hot_rows)
        if delta["combined"] > confirmed or (not enabled and delta["combined"]):
            raise ValueError("invalid hot batch order count")
        result["hot_batch_bucket"] = dict(enabled=enabled, combined=delta["combined"], hot_confirmed=confirmed)
    if frames:
        if (delta["adaptive_requests"] + delta["fallback_requests"] != sum(int(r["sent"]) for r in hot_rows)
                or delta["fallbacks"] > delta["fallback_requests"]
                or sum(hot.values()) > delta["adaptive_requests"]):
            raise ValueError("admission feedback counters disagree with hot voucher requests")
        result["feedback"] = dict(samples=[point for _, point in frames], **{key: delta[key] for key in feedback})
        result["feedback_evidence"] = feedback_evidence(frames, expected["hot_pending"], started_ns, total["seconds"],
                                                        hot_backpressure, sum(hot.values()))
    (work / "orders-admission.json").write_text(json.dumps(result, sort_keys=True, indent=2) + "\n")
    return result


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


def counter_changes(before, after, family, selector=""):
    prefix = family + "{"
    # Only call this for bounded, unescaped worker labels.
    if any(key.startswith(prefix) and selector in key and key not in after for key in before):
        return []
    changes = []
    for key, value in after.items():
        if key.startswith(prefix) and selector in key:
            delta = value - before.get(key, 0)
            if not float(delta).is_integer() or delta < 0:
                return []
            if delta:
                labels = dict(re.findall(r'(\w+)="([^"]*)"', key))
                changes.append((labels, int(delta)))
    return changes


def rate(numerator, denominator):
    return f"{numerator / denominator:.6f}" if denominator else ""


def consumer_settings(metrics):
    settings = {}
    for name in ("slots", "window", "mysql_batch", "fill_ms"):
        key = f'hmdp_seckill_order_consumer_config{{setting="{name}"}}'
        if key not in metrics:
            return {}
        settings["window_size" if name == "window" else name] = int(metrics[key])
    return settings


def window_stats(before, after):
    sizes, reasons, claim_errors = Counter(), Counter(), Counter()
    full = single = interrupted = fallback_records = 0
    for labels, count in counter_changes(before, after, "hmdp_seckill_order_windows_total"):
        size, decision = int(labels["size"]), labels["decision"]
        sizes[size] += count
        if labels["full"] == "true":
            full += count
        if decision == "singleton":
            single += count
        elif decision == "interrupted":
            interrupted += count
        elif decision != "batch":
            reasons[decision] += count
            fallback_records += count * size
    for labels, count in counter_changes(before, after, "hmdp_seckill_relay_claim_errors_total"):
        claim_errors[labels["reason"]] += count
    result = consumer_settings(after)
    claims = counter_changes(before, after, "hmdp_seckill_step_duration_seconds_count", 'step="relay_claim"')
    if claims:
        result["claim_attempts"] = sum(count for _, count in claims)
        result["claim_failures"] = sum(count for labels, count in claims if labels["outcome"] == "error")
    if claim_errors:
        result["claim_errors"] = json.dumps(claim_errors, sort_keys=True)
    windows = sum(sizes.values())
    if windows:
        records = sum(n * count for n, count in sizes.items())
        fallback = sum(reasons.values())
        result.update(windows=windows, records=records, sizes=json.dumps(sizes, sort_keys=True),
                      full=full, full_rate=rate(full, windows), singletons=single,
                      interrupted=interrupted, fallback_windows=fallback,
                      fallback_rate=rate(fallback, windows), fallback_records=fallback_records,
                      fallback_record_rate=rate(fallback_records, records),
                      fallback_reasons=json.dumps(reasons, sort_keys=True))
    return result


def queue_ages(work, second, worker):
    pending = [value for key, value in worker.items()
               if key.startswith("hmdp_seckill_shard_pending_age_seconds{")
               and worker.get(key.replace("pending_age_seconds", "queue_sample_up")) == 1]
    heads = []
    for path in (work / "metrics").glob(f"{second}-*-outbox-head-age-s.txt"):
        raw = path.read_text().strip()
        if raw and math.isfinite(age := float(raw)) and age >= 0:
            heads.append(age)
    return {"max_pending_age_s": max(pending, default=""), "max_outbox_head_age_s": max(heads, default="")}


def lock_delta(progress, first, last, name):
    start, end = progress[first].get(name, ""), progress[last].get(name, "")
    if str(start).isdigit() and str(end).isdigit() and int(end) >= int(start):
        return int(end) - int(start)
    return ""


def write_timeline(work, progress):
    ages = {}
    previous_api, previous_worker, previous_generation = {}, {}, None
    columns = ["elapsed", "confirmed", "cancelled", "outbox", "pending", "kafka_lag", "lock_waits",
               "lock_wait_ms", "worker_generation", "redis_reserve_p99_bucket_ms", "kafka_publish_p99_bucket_ms",
               "mysql_persist_p99_bucket_ms", "kafka_commit_p99_bucket_ms", "redis_finalize_p99_bucket_ms",
               "mysql_open_connections", "mysql_in_use_connections",
               "mysql_pool_wait_count", "worker_retries_total", "kafka_sample_timestamp", "max_pending_age_s",
               "max_outbox_head_age_s"]
    with (work / "orders-timeline.tsv").open("w") as stream:
        writer = csv.DictWriter(stream, columns, delimiter="\t")
        writer.writeheader()
        for row in progress:
            second = row["elapsed"]
            api = read_metrics(work / f"metrics/{second}-api.prom")
            worker = read_metrics(work / f"metrics/{second}-worker.prom")
            generation = row.get("worker_generation", "1")
            if generation != previous_generation:
                previous_worker = {}
            previous_generation = generation
            ages[int(second)] = queue_ages(work, second, worker)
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
                             **ages[int(second)]})
            previous_api, previous_worker = api, worker
    return ages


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
        if key not in metrics:
            continue
        total = metrics[key] - previous.get(key, 0)
        if total < 0 or any((b - a) < 0 for (_, a), (_, b) in zip(buckets, buckets[1:])):
            continue
        p50, p95, p99 = (next(bound for bound, n in buckets if n >= count * q) for q in (.50, .95, .99))
        yield labels, int(count), total / count, p50, p95, p99


def write_breakdown(work, progress, stages, ages=None):
    rows = {int(row["elapsed"]): row for row in progress}
    ages = ages or {}
    summaries = []
    fields = ["window", "from_seconds", "to_seconds", "worker_generation",
              "slots", "window_size", "mysql_batch", "fill_ms",
              "windows", "records", "sizes", "full", "full_rate", "singletons", "interrupted",
              "fallback_windows", "fallback_rate", "fallback_records", "fallback_record_rate",
              "fallback_reasons", "claim_attempts", "claim_failures", "claim_errors", "lock_waits", "lock_wait_ms",
              "max_pending_age_s", "max_outbox_head_age_s"]
    generation = {int(row["elapsed"]): row.get("worker_generation", "1") for row in progress}
    times = list(generation)
    family = "hmdp_seckill_step_duration_seconds"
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
                         "mean_ms", "p95_bucket_ms", "p99_bucket_ms", "p50_bucket_ms", "worker_generation"])
        for name, first, last in windows:
            selected = (second for second in times if first <= second <= last)
            for number, segment in groupby(selected, generation.get):
                samples = [second for second in segment
                           if (path := work / f"metrics/{second}-worker.prom").is_file() and path.stat().st_size]
                if len(samples) < 2:
                    continue
                begin, end = samples[0], samples[-1]
                before = read_metrics(work / f"metrics/{begin}-worker.prom")
                after = read_metrics(work / f"metrics/{end}-worker.prom")
                if (not before or not after or consumer_settings(before) != consumer_settings(after)
                        or before.get("process_start_time_seconds") != after.get("process_start_time_seconds")):
                    continue
                stats = window_stats(before, after)
                stats.update(window=name, from_seconds=begin, to_seconds=end, worker_generation=number)
                for field in ("lock_waits", "lock_wait_ms"):
                    stats[field] = lock_delta(rows, begin, end, field)
                for field in ("max_pending_age_s", "max_outbox_head_age_s"):
                    stats[field] = max((value for second in samples
                                        if (value := ages.get(second, {}).get(field, "")) != ""), default="")
                summaries.append(stats)
                for metric in (family, "hmdp_seckill_order_age_seconds", "hmdp_seckill_operation_duration_seconds"):
                    for labels, count, mean, p50, p95, p99 in histogram_delta(after, before, metric):
                        writer.writerow([name, begin, end, labels, count,
                                         *(f"{v*1000:.3f}" for v in (mean, p95, p99, p50)), number])

    with (work / "orders-windows.tsv").open("w") as stream:
        writer = csv.DictWriter(stream, fields, delimiter="\t")
        writer.writeheader()
        writer.writerows(summaries)
    return summaries


OUTCOMES = ("dropped", "soldOut", "duplicate", "backpressure", "otherRejected", "timeouts", "errors", "accepted")
REQUEST_FIELDS = ["stage", "sequence", "voucher_id", "user_id", "outcome", "order_id"]


def index_confirmations(stream, plan, differences):
    # File offsets take four bytes per planned request. Even 10M rows with
    # 32-byte order IDs fit below 4 GiB. Keep the IDs in the MySQL export.
    positions = {voucher: array("I", [0]) * (demand + 1) for voucher, demand in plan.items()}
    previous, offset = b"", 1
    valid = True
    for line in stream:
        order, voucher, user = line.rstrip(b"\n").split(b"\t")
        voucher, user = int(voucher), int(user)
        if (order <= previous or voucher not in plan or not 1 <= user <= plan[voucher]
                or positions[voucher][user]):
            differences.writerow(["", "", voucher, user, "unexpectedConfirmation", "", order.decode()])
            valid = False
        else:
            positions[voucher][user] = offset
        previous = order
        offset += len(line)
    return positions, valid


def check_offsets(work, confirmed):
    partitions = {}
    with (work / "orders-offsets-after.txt").open() as stream:
        for line in stream:
            fields = line.split()
            if not fields or fields[0] == "GROUP":
                continue
            if fields[:2] != ["hmdp-seckill-orders-v1", "hmdp.seckill.order.v1"] or len(fields) < 6:
                raise ValueError("unexpected Kafka group or topic")
            partition, current, end, lag = fields[2:6]
            number = int(partition)
            # Kafka reports an unused partition without a committed offset.
            if (current, end, lag) == ("-", "0", "-"):
                current, lag = "0", "0"
            if number in partitions or not end.isdecimal() or current != end or lag != "0":
                raise ValueError(f"invalid offsets for Kafka partition {partition}")
            partitions[number] = int(end)
    if set(partitions) != set(range(24)) or sum(partitions.values()) < confirmed:
        raise ValueError("incomplete Kafka partitions or offsets")


def check_inventory(work, confirmations, sub_shards):
    for row in load_tsv(work / "orders-plan.tsv"):
        voucher, _, stock = map(int, row)
        audit = json.loads((work / f"audit-{voucher}.json").read_text())
        count = confirmations[voucher]
        expected = dict(voucherId=voucher, totalStock=stock, mysqlRemaining=stock-count,
                        redisRemaining=stock-count, mysqlClaims=count, redisBuyers=count,
                        confirmedOrders=count, pendingResolutions=0)
        if (audit["status"] != "consistent" or not 0 <= count <= stock
                or any(type(audit[key]) is not int or audit[key] != value for key, value in expected.items())):
            raise ValueError(f"inventory mismatch for voucher {voucher}")
        parts = audit.get("redisSubShards", [])
        n = len(parts) if sub_shards is None else int(sub_shards)
        if n not in (0, 4, 8) or len(parts) != n or (
                {part["route"] for part in parts} != {(voucher+i) % 16 + 1 for i in range(n)}):
            raise ValueError(f"unexpected Redis routes for voucher {voucher}")
        if not n:
            continue
        for part in parts:
            if (part["status"] != "consistent" or any(type(part[k]) is not int or part[k] < 0
                    for k in ("route", "quota", "redisRemaining", "redisBuyers", "confirmedOrders"))
                    or part["redisBuyers"] != part["confirmedOrders"]
                    or part["redisRemaining"] + part["redisBuyers"] != part["quota"]):
                raise ValueError(f"invalid Redis sub-shard for voucher {voucher}")
        if sum(p["quota"] for p in parts) != stock or sum(p["confirmedOrders"] for p in parts) != count:
            raise ValueError(f"Redis sub-shard totals mismatch for voucher {voucher}")


def check_artifacts(work, confirmed, confirmations, fixture, issues):
    # Older runs recorded a combined status. A recorded failure remains binding,
    # but a success never substitutes for checking the artifacts themselves.
    commands = work / "orders-audit-commands.tsv"
    status = work / "orders-audit-status.tsv"
    try:
        (offsets, inventory), = load_tsv(commands if commands.exists() else status)
        results = [offsets, inventory]
    except (OSError, ValueError) as exc:
        issues.append(f"missing audit status {exc}")
        results = ["fail", "fail"]
    checks = [(check_offsets, (work, confirmed)),
              (check_inventory, (work, confirmations, fixture.get("redis_sub_shards")))]
    for i, (check, args) in enumerate(checks):
        try:
            check(*args)
        except (OSError, KeyError, TypeError, ValueError) as exc:
            results[i] = "fail"
            issues.append(f"{check.__name__} {exc}")
    if commands.exists():
        status.write_text("\t".join(results) + "\n")
    return results


def check_schedule(http, issues):
    total, seconds = http["total"], http["perSecond"]
    start = 0
    for stage in http["stages"]:
        if stage["startSecond"] != start:
            issues.append("noncontiguous startSecond")
        if stage["targetRPS"] * stage["seconds"] != stage["scheduled"]:
            issues.append("incorrect scheduled count")
        start += stage["seconds"]
    if start != total["seconds"] or total["startSecond"] != 0:
        issues.append("incorrect total seconds")
    last_rate = http["stages"][-1]["targetRPS"]
    last_slot_ns = start * 1_000_000_000 - (1_000_000_000 + last_rate - 1) // last_rate
    if round(http["elapsedSeconds"] * 1_000_000_000) < last_slot_ns:
        issues.append("HTTP elapsed time precedes the last planned dispatch")
    if len(seconds) != min(int(http["elapsedSeconds"]) + 1, start + 7):
        issues.append("incorrect perSecond duration")
    sent = accepted = 0
    for row in seconds:
        if any(type(row[k]) is not int or row[k] < 0 for k in ("sent", "accepted")):
            issues.append("invalid perSecond count")
            break
        sent += row["sent"]
        accepted += row["accepted"]
        if accepted > sent:
            issues.append("perSecond acceptances precede requests")
            break
    if sent != total["sent"] or accepted != total["accepted"]:
        issues.append("perSecond counts differ from total")


def audit_requests(work, http, record_ids, samples, confirmations):
    plan = {}
    for voucher, demand, stock in load_tsv(work / "orders-plan.tsv"):
        voucher, demand = int(voucher), int(demand)
        if voucher in plan or voucher <= 0 or not 1 <= demand <= 100_000 or int(stock) <= 0:
            raise ValueError(f"invalid voucher plan for {voucher}")
        plan[voucher] = demand
    if not 1 <= len(plan) <= 100 or sum(plan.values()) != http["total"]["scheduled"]:
        raise ValueError("voucher plan and scheduled total differ")

    by_stage = [Counter() for _ in http["stages"]]
    by_activity = defaultdict(Counter)
    seen = Counter()
    with ExitStack() as files:
        differences = csv.writer(files.enter_context((work / "orders-differences.tsv").open("w")),
                                 delimiter="\t", lineterminator="\n")
        differences.writerow(REQUEST_FIELDS + ["confirmed_order_id"])
        export = files.enter_context((work / "orders-confirmed.tsv").open("rb"))
        positions, valid = index_confirmations(export, plan, differences)
        orders = files.enter_context(mmap.mmap(export.fileno(), 0, access=mmap.ACCESS_READ)) if export.tell() else b""
        if samples:
            samples.load(files, positions, orders)
        accepted = files.enter_context((work / "orders-accepted.tsv").open()) if record_ids else None
        requests = files.enter_context((work / "orders-requests.tsv").open())
        if requests.readline().rstrip("\n").split("\t") != REQUEST_FIELDS:
            raise ValueError("invalid request log header")
        expected_stage = 1
        for index, line in enumerate(requests, 1):
            stage, sequence, voucher, user, outcome, order = line.rstrip("\n").split("\t")
            stage, voucher, user = int(stage), int(voucher), int(user)
            seen[voucher] += 1
            if (int(sequence) != index or stage != expected_stage or stage > len(by_stage)
                    or not seen[voucher] == user <= plan.get(voucher, 0) or outcome not in OUTCOMES):
                raise ValueError(f"invalid request at sequence {index}")
            offset = positions[voucher][user] - 1
            confirmed = orders[offset:orders.find(b"\t", offset)].decode() if offset >= 0 else ""
            if (outcome in ("duplicate", "timeouts", "errors")
                    or (outcome == "accepted") != bool(order) or order != confirmed):
                differences.writerow([stage, index, voucher, user, outcome, order, confirmed])
                valid = False
            if accepted is not None and outcome == "accepted" and accepted.readline() != f"{order}\t{voucher}\t{user}\n":
                valid = False
            if samples:
                samples.observe(stage, by_stage[stage - 1]["scheduled"], voucher, user, confirmed)
            counts = by_activity[stage, voucher]
            counts[outcome] += 1
            counts["confirmed"] += bool(confirmed)
            summary = by_stage[stage - 1]
            summary[outcome] += 1
            summary["scheduled"] += 1
            if summary["scheduled"] == http["stages"][stage - 1]["scheduled"]:
                expected_stage += 1
        if samples:
            samples.check_coverage()
        if accepted is not None and accepted.readline():
            valid = False

    totals = Counter()
    for counts, stage in zip(by_stage, http["stages"]):
        counts["sent"] = counts["scheduled"] - counts["dropped"]
        valid &= all(counts[key] == stage[key] for key in (*OUTCOMES, "scheduled", "sent"))
        totals.update(counts)
    valid &= seen == plan and all(totals[key] == http["total"][key] for key in (*OUTCOMES, "scheduled", "sent"))
    with (work / "orders-outcomes.tsv").open("w") as output:
        writer = csv.writer(output, delimiter="\t", lineterminator="\n")
        writer.writerow(["stage", "voucher_id", "scheduled", "dropped", "sent", *OUTCOMES[1:], "confirmed"])
        for stage in range(1, len(by_stage) + 1):
            for voucher in plan:
                counts = by_activity[stage, voucher]
                scheduled = sum(counts[key] for key in OUTCOMES)
                confirmations[voucher] += counts["confirmed"]
                writer.writerow([stage, voucher, scheduled, counts["dropped"], scheduled - counts["dropped"],
                                 *(counts[key] for key in OUTCOMES[1:]), counts["confirmed"]])
    return valid


def read_fixture(work):
    fixture = {}
    for key, value in load_tsv(work / "orders-fixture.tsv"):
        if key in fixture:
            raise ValueError(f"duplicate fixture setting {key}")
        fixture[key] = value
    for key in ("confirmations", "accepted_ids"):
        if fixture.get(key) not in ("0", "1"):
            raise ValueError(f"missing or invalid fixture setting {key}")
    if fixture["confirmations"] == "1" and fixture["accepted_ids"] != "1":
        raise ValueError("confirmations requires accepted_ids=1")
    if (fixture["accepted_ids"] == "1") != (work / "orders-accepted.tsv").is_file():
        raise ValueError("accepted_ids conflicts with orders-accepted.tsv")
    if fixture["confirmations"] == "0":
        if (work / "orders-worker-generations.tsv").exists() or any(work.glob("confirmations-*")):
            raise ValueError("confirmations=0 conflicts with Worker samples")
        log = work / "worker.log"
        if log.exists():
            with log.open("rb") as stream:
                if any(b"HMDP_BENCH_CONFIRM_ERROR" in line for line in stream):
                    raise ValueError("confirmations=0 conflicts with Worker recording error")
    return fixture


def main(work):
    # Invalidate derived conclusions before reading any input, even on a failed recheck.
    # Without the command log, the older audit status is itself an input.
    summary = work / "orders-confirmation-summary.tsv"
    summary.unlink(missing_ok=True)
    (work / "orders-admission.json").unlink(missing_ok=True)
    (work / "orders-report.md").unlink(missing_ok=True)
    if (work / "orders-audit-commands.tsv").exists():
        (work / "orders-audit-status.tsv").unlink(missing_ok=True)
    try:
        return write_report(work, read_fixture(work))
    except (OSError, ValueError, KeyError, IndexError, TypeError, csv.Error) as exc:
        summary.unlink(missing_ok=True)
        (work / "orders-report.md").write_text(f"验收失败，无法复核原始记录 `{exc}`。\n")
        print(f"Order report failed: {exc}", file=sys.stderr)
        return 1


def write_report(work, fixture):
    with (work / "orders-progress.tsv").open() as stream:
        progress = list(csv.DictReader(stream, delimiter="\t"))
    ages = write_timeline(work, progress)
    header, data, counters, counter_values = load_tsv(work / "orders-summary.tsv")
    database = {key: int(value if value != "NULL" else 0)
                for key, value in zip(header + counters, data + counter_values)}
    status, finished = load_tsv(work / "orders-finish.tsv")[0]
    if status == "client_failed" or not (work / "orders-http.json").stat().st_size:
        raise ValueError(f"Client report unavailable ({status}). Database totals: {database}")
    http = json.loads((work / "orders-http.json").read_text())
    total, seconds = http["total"], http["perSecond"]
    times = [int(row["elapsed"]) for row in progress]
    confirmed = [int(row["confirmed"]) for row in progress]
    if not times:
        raise ValueError("No progress samples")
    issues, confirmations = [], Counter()
    mode = fixture["audit_mode"]
    samples = ConfirmationAudit(work, http, progress) if fixture["confirmations"] == "1" else None
    if (not http["stages"] or not math.isfinite(http["elapsedSeconds"]) or http["elapsedSeconds"] <= 0
            or any(type(stage[key]) is not int or stage[key] <= 0
                   for stage in http["stages"] for key in ("targetRPS", "seconds"))):
        if samples:
            samples.summarize(False)
        (work / "orders-report.md").write_text("验收失败，HTTP 运行时长或档位参数无效。\n")
        return 1
    check_schedule(http, issues)
    summaries = write_breakdown(work, progress, http["stages"], ages)
    try:
        matched = audit_requests(work, http, fixture["accepted_ids"] == "1", samples, confirmations)
    except (OSError, ValueError, KeyError) as exc:
        print(f"Request audit failed: {exc}", file=sys.stderr)
        matched = False

    offsets, inventory = check_artifacts(work, database["confirmed"], confirmations, fixture, issues)
    try:
        admission = audit_admission(work, fixture, times, total, getattr(samples, "started_ns", None))
    except (OSError, ValueError, KeyError) as exc:
        admission = None
        issues.append(f"admission: {exc}")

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
    missed_ppm = int(fixture["allow_missed_ppm"])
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
    allowed = total["backpressure"] if mode == "overload" else 0
    success = (not issues and rate_valid and matched and mode in ("strict", "overload") and status == "drained"
               and offsets == inventory == "pass" and dlq_lag == 0
               and all(progress[-1][key] == "0" for key in ("outbox", "pending", "kafka_lag"))
               and total["sent"] == total["accepted"] + allowed
               and all(database[key] == total["accepted"] for key in ("orders", "confirmed", "claims"))
               and all(database[key] == 0 for key in ("cancelled", "unexpected_pairs", "missing_matching_claims",
                                                     "dead_letters", "reservation_anomalies")))
    if issues:
        lines.extend(["", *(f"- 核查未通过 `{issue}`。" for issue in issues)])
    for component in ("worker", "mysql"):
        if int(fixture.get(f"restart_{component}_at", 0)) and not (work / f"orders-{component}-restart.tsv").exists():
            lines.extend(["", f"- 未执行指定的 `{component}` 重启。"])
            success = False
    if samples:
        success &= not samples.errors
        confirmation_summary = samples.summarize(success)
    elapsed = http["elapsedSeconds"]
    lag, lag_time = peak("kafka_lag")
    outbox, outbox_time = peak("outbox")
    pending, pending_time = peak("pending")
    errors = total["errors"] + total["timeouts"]
    last_sample = int(finished) if status == "drained" else (times[-1] if times else 0)
    lines.extend([
        "",
        f"- 验收 {'通过' if success else '失败'}，发压曲线 {'有效' if rate_valid else '无效'}，允许漏发 {missed_ppm / 10_000:.4f}%。",
        f"- 审计模式 `{mode}`，逐单核查{'通过' if matched else '失败'}。分档分券结果见 `orders-outcomes.tsv`，"
        "超时、未知及确认差异见 `orders-differences.tsv`。",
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
    if admission:
        config = admission["config"]
        lines.append(f"- Trade RPC 和 Worker 各次采样的准入配置一致，待确认、Outbox 和最老待确认年龄硬限制分别为 "
                     f"{config['pending']}、{config['outbox']} 和 {config['age_ms']} ms。"
                     f"从发压前至末次采样，RPC 受理 {admission['accepted']:,} 笔，"
                     f"背压 {sum(admission['rejected'].values()):,} 笔，其中热券预留拒绝 "
                     f"{sum(admission['hot_rejections'].values()):,} 笔。分项见 `orders-admission.json`。")
        if not config["reserve_enabled"] or not config["hot_voucher"]:
            lines.append("- 未配置热券。")
        elif bucket := admission.get("hot_batch_bucket"):
            state = "开启" if bucket["enabled"] else "关闭"
            combined, confirmed = bucket["combined"], bucket["hot_confirmed"]
            share = (f"合桶提交占该券确认订单的 {combined:,}/{confirmed:,}（{combined / confirmed:.2%}），"
                     "逐单回退只计入分母" if confirmed else "本轮无确认样本")
            lines.append(f"- 热券 {config['hot_voucher']} 的合桶功能已{state}，{share}。")
        if feedback := admission.get("feedback"):
            lines.append(f"- 热券请求中 {feedback['adaptive_requests']:,} 笔读到有效预算，"
                         f"{feedback['fallback_requests']:,} 笔回退固定硬限制，两者均含硬线拒绝。按请求观察到进入回退 "
                         f"{feedback['fallbacks']:,} 次，含首次请求即回退。Worker 反馈刷新成功 "
                         f"{feedback['updates_success']:,} 次、失败 {feedback['updates_failure']:,} 次，"
                         f"丢弃确认样本 {feedback['dropped']:,} 笔。两端独立采样，RPC 状态只反映最近一次热券请求，"
                         "离散快照无法确定回退持续时间。")
            evidence = admission["feedback_evidence"]
            if evidence is None:
                lines.append("- 本轮未发送指定热券请求，无法检验动态调额。")
            else:
                lines.append(f"- 热券硬线拒绝 {evidence['hot_hard_rejections']:,} 笔。读到有效预算且受理或触发软线的请求"
                             f"至少 {evidence['adaptive_accepted_or_soft_lower_bound']:,} 笔。"
                             f"发压期间采到的 Worker 发布额度为 {evidence['worker_limits']}，"
                             f"RPC 读到的额度为 {evidence['rpc_limits']}。")
                if not feedback["adaptive_requests"]:
                    lines.append("- 热券全程按硬限制回退，未证实动态调额。")
                elif not evidence["effective"]:
                    lines.append("- 发压期未能同时证实反馈时间推进、近五秒确认数非零及有效预算下的受理或软拒，未证实动态调额。")
                elif not evidence["dynamic_observed"]:
                    lines.append("- 已观察到有效反馈，未在两端都采到至少两种额度，未证实动态调额。")
                else:
                    lines.append("- 发压期两端均采到额度变化。动态调额对吞吐的影响仍需同版对照验证。")
    if status == "drained":
        lines.append(f"- 从计划停发到采样确认排空约 {max(0, last_sample - total['seconds'])} 秒。")
    if samples:
        lines.append(f"- {confirmation_summary}")
    effective = consumer_settings(final_worker)
    if effective:
        if effective["slots"]:
            mode_name = "开启" if effective["mysql_batch"] else "关闭"
            lines.append(f"- 末次采样每个消费者有 {effective['slots']} 个工作槽，每分区窗口上限 {effective['window_size']} 条，"
                         f"MySQL 批处理{mode_name}，首条后最多等 {effective['fill_ms']} ms。")
        else:
            lines.append("- 末次采样为旧版逐条消费者，并行窗口关闭。")
    else:
        lines.append("- 缺少消费者配置指标，无法核实生效窗口和槽数。")
    for stats in summaries:
        if stats["window"] == "overall" and stats.get("windows"):
            lines.append(f"- Worker 第 {stats['worker_generation']} 代，第 {stats['from_seconds']}–{stats['to_seconds']} 秒"
                         f"满批 {stats['full']}/{stats['windows']} 窗（{float(stats['full_rate']):.2%}），"
                         f"单条窗口 {stats['singletons']} 个。多条回退占全部批处理窗口 "
                         f"{stats['fallback_windows']}/{stats['windows']}，涉及 {stats['fallback_records']}/{stats['records']} 条。")
    lines.extend(["", "分档及排空段见 `orders-windows.tsv`，按同一 Worker 代次内首末有效采样作差。"
                  "仅统计批处理模式下已作处理决策的非空窗口，单条窗口计入总数并单列，重放重复计数。"
                  "满批和回退率以窗口数为分母，回退消息占比以这些窗口的消息总数为分母。"
                  "Relay 领取失败按返回的错误归类，尝试次数含成功、空队列和失败。"
                  "锁等待取同段增量，待确认及 Outbox 队首年龄取采样峰值，缺测留空。"
                  "各步骤的次数、均值和分位数桶上界见 `orders-breakdown.tsv`。"
                  "`order_window_fill` 从首条读取后计时，`batch_slot_wait` 按窗口、`order_slot_wait` 按逐条派发计时。"
                  "`mysql_stock_update` 按库存更新、`mysql_commit` 按事务、`redis_finalize` 按单次收尾尝试、"
                  "`kafka_commit` 按提交尝试计数。"
                  "`kafka_record_to_consumer` 含生产端组批、排队及消费端等待，无法单独衡量 Broker 延迟。", ""])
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
