"""Offline join of test-only Worker commit samples with the order fixture."""

import csv
import re
from array import array
from collections import Counter, defaultdict
from datetime import datetime

NS_PER_SECOND = 1_000_000_000
NS_PER_MS = 1_000_000
DEADLINE_NS = 2_000_000_000


class Distribution:
    def __init__(self):
        self.unique = self.timely = self.missing = self.replays = 0
        self.buckets = Counter()

    def add(self, latency_ns, replays):
        self.unique += 1
        self.timely += latency_ns <= DEADLINE_NS
        self.replays += replays
        # Millisecond upper bounds up to 10s, then powers of two seconds.
        ms = (latency_ns + NS_PER_MS - 1) // NS_PER_MS
        bound = ms if ms <= 10_000 else 1000 * (1 << ((ms - 1) // 1000).bit_length())
        self.buckets[bound] += 1

    def merge(self, other):
        self.unique += other.unique
        self.timely += other.timely
        self.missing += other.missing
        self.replays += other.replays
        self.buckets.update(other.buckets)

    def percentile(self, pct):
        cumulative = 0
        for bound, count in sorted(self.buckets.items()):
            cumulative += count
            if cumulative * 100 >= self.unique * pct:
                return bound
        return ""


class ConfirmationAudit:
    def __init__(self, work, http, progress):
        self.work = work
        self.http = http
        self.progress = progress
        self.groups = defaultdict(Distribution)
        self.errors = Counter()
        self.times = {}
        self.before_restart = self.before_restart_min = 0
        self.restart_ns = 0

    def error(self, reason, source="", line="", order=""):
        self.errors[reason] += 1
        self.writer.writerow([reason, source, line, order])

    def load(self, files, positions, orders):
        out = files.enter_context((self.work / "orders-confirmation-errors.tsv").open("w"))
        self.writer = csv.writer(out, delimiter="\t", lineterminator="\n")
        self.writer.writerow(["reason", "source", "line", "order_id"])
        # Arrays are indexed using the same per-voucher user sequence as the
        # confirmed order offsets. No per-order Python objects survive parsing.
        for voucher, offsets in positions.items():
            self.times[voucher] = (array("Q", [0]) * len(offsets), array("Q", [0]) * len(offsets),
                                   array("I", [0]) * len(offsets))
        try:
            self.read_generations(positions, orders)
        except (OSError, KeyError, ValueError, OverflowError) as exc:
            self.error("sample_source", str(exc))

    def read_generations(self, positions, orders):
        with (self.work / "orders-worker-generations.tsv").open() as stream:
            generations = [tuple(map(int, line.split())) for line in stream]
        observed = [int(row["worker_generation"]) for row in self.progress]
        expected = 1 + (self.work / "orders-worker-restart.tsv").exists()
        if (len(generations) != expected or sorted(set(observed)) != list(range(1, expected + 1))
                or observed != sorted(observed)):
            self.error("generation_gap")
        previous_end = 0
        for pid, start, end in generations:
            if pid < 1 or not previous_end < start <= end:
                self.error("generation_clock")
            previous_end = end
        if expected == 2 and generations:
            self.restart_ns = generations[0][2]
            with (self.work / "orders-worker-restart.tsv").open() as stream:
                restart, = csv.DictReader(stream, delimiter="\t")
            # SQL visibility may lead or trail the kill. Only apply the observed
            # lower bound, without assuming all commits were seen by the scrape.
            self.before_restart_min = max([int(restart["confirmed"])] +
                                          [int(row["confirmed"]) for row in self.progress
                                           if row["worker_generation"] == "1"])
        with (self.work / "worker.log").open("rb") as log:
            if any(b"HMDP_BENCH_CONFIRM_ERROR" in line for line in log):
                self.error("writer_error", "worker.log")
        for path in self.work.glob("confirmations-*.error"):
            self.error("writer_error", path.name)
        # Go emits RFC3339Nano. Preserve all nine digits before applying Redis TIME's millisecond floor.
        stamp = self.http["startedAt"].replace("Z", "+00:00")
        fraction = re.search(r"\.([0-9]{1,9})", stamp)
        whole = datetime.fromisoformat(stamp[:fraction.start()] + stamp[fraction.end():] if fraction else stamp)
        self.started_ns = int(whole.timestamp()) * NS_PER_SECOND
        if fraction:
            self.started_ns += int(fraction[1].ljust(9, "0"))
        self.finished_ms = (self.started_ns + round(self.http["elapsedSeconds"] * NS_PER_SECOND)) // NS_PER_MS
        used = set()
        for path in sorted(self.work.glob("confirmations-*.tsv")):
            match = re.fullmatch(r"confirmations-([1-9][0-9]*)-([1-9][0-9]*)\.tsv", path.name)
            if not match:
                self.error("generation_name", path.name)
                continue
            pid, epoch = map(int, match.groups())
            generation = f"{pid}-{epoch}"
            lifetime = next((g for g in generations if g[0] == pid and g[1] <= epoch <= g[2]), None)
            if lifetime is None or lifetime in used:
                self.error("generation_identity", path.name)
                continue
            used.add(lifetime)
            with path.open("rb") as stream:
                for number, line in enumerate(stream, 1):
                    try:
                        if not line.endswith(b"\n"):
                            raise ValueError("partial_line")
                        self.read_sample(line[:-1].decode("ascii").split("\t"), generation, epoch,
                                         lifetime[2], positions, orders)
                    except (ValueError, OverflowError) as exc:
                        self.error(str(exc) if str(exc) in ("partial_line", "identity", "clock", "accepted_conflict")
                                   else "malformed", path.name, number)

    def read_sample(self, fields, generation, epoch, end, positions, orders):
        run, source, voucher, user, order, accepted, confirmed = fields
        voucher, user, accepted, confirmed = map(int, (voucher, user, accepted, confirmed))
        if (run != self.work.name or source != generation or voucher not in positions
                or not 1 <= user < len(positions[voucher])):
            raise ValueError("identity")
        offset = positions[voucher][user] - 1
        if offset < 0 or orders[offset:orders.find(b"\t", offset)].decode() != order:
            raise ValueError("identity")
        if not (epoch <= confirmed <= end and 0 < accepted <= self.finished_ms and accepted * NS_PER_MS <= confirmed):
            raise ValueError("clock")
        starts, commits, replays = self.times[voucher]
        if commits[user]:
            if starts[user] != accepted:
                raise ValueError("accepted_conflict")
            replays[user] += 1
            confirmed = min(confirmed, commits[user])
        starts[user], commits[user] = accepted, confirmed

    def observe(self, stage, slot, voucher, user, order):
        group = self.groups[stage, voucher]
        if not order:
            return
        starts, commits, replays = self.times[voucher]
        if not commits[user]:
            self.error("missing", order=order)
            group.missing += 1
            return
        spec = self.http["stages"][stage - 1]
        planned_ns = self.started_ns + spec["startSecond"] * NS_PER_SECOND + slot * NS_PER_SECOND // spec["targetRPS"]
        if starts[user] < planned_ns // NS_PER_MS:
            self.error("before_dispatch", order=order)
            return
        if self.restart_ns and commits[user] <= self.restart_ns:
            self.before_restart += 1
        group.add(commits[user] - starts[user] * NS_PER_MS, replays[user])

    def check_coverage(self):
        if self.before_restart < self.before_restart_min:
            self.error("generation_coverage", "orders-worker-restart.tsv")

    def summarize(self, valid):
        overall = Distribution()
        stages = self.http["stages"]
        seconds = sum(stage["seconds"] for stage in stages)
        with (self.work / "orders-confirmation-summary.tsv").open("w") as output:
            writer = csv.writer(output, delimiter="\t", lineterminator="\n")
            writer.writerow(["stage", "voucher_id", "seconds", "unique", "within_2s", "replays", "missing",
                             "valid", "goodput", "p50_bucket_ms", "p95_bucket_ms", "p99_bucket_ms"])

            def row(stage, voucher, duration, stats):
                performance = [""] * 4
                if valid:
                    performance = [f"{stats.timely / duration:.6f}", *(stats.percentile(p) for p in (50, 95, 99))]
                writer.writerow([stage, voucher, duration, stats.unique, stats.timely, stats.replays, stats.missing,
                                 int(valid), *performance])

            for i, spec in enumerate(stages, 1):
                group = Distribution()
                for voucher in self.times:
                    stats = self.groups[i, voucher]
                    row(i, voucher, spec["seconds"], stats)
                    group.merge(stats)
                row(i, "all", spec["seconds"], group)
                overall.merge(group)
            row("all", "all", seconds, overall)
        result = f"唯一确认样本 {overall.unique:,} 笔，重放 {overall.replays:,} 笔，缺样 {overall.missing:,} 笔。"
        if valid:
            result += (f"受理后 2 秒内确认 {overall.timely:,} 笔，按计划发压 {seconds:,} 秒计算，"
                       f"每秒达标 {overall.timely / seconds:,.2f} 笔，含停发后达标订单。"
                       "延迟分位数取桶上界，10 秒内按毫秒、超过 10 秒按 2 的幂次秒分桶。")
        else:
            result += "本轮无有效的确认性能结论，异常明细见 `orders-confirmation-errors.tsv`。"
        return result + "分档分券统计见 `orders-confirmation-summary.tsv`。"
