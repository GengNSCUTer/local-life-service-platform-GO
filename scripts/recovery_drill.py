"""TEST-011 的串行入口。适配器在独立进程中负责核对资源归属、注入、撤销和采样。"""
import argparse
import hashlib
import json
import os
import re
import secrets
import signal
import stat
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

EFFECT = dict(rollout="rollout_revision_changed", kafka="kafka_blocked", redis="redis_promoted",
              payment="callback_suppressed", social="worker_restarted")
STEPS = "stop_sales drain rollback restore_kafka redis_failback restore_worker verify_ownership verify_ledger verify_inventory operator_required".split()
QUEUES = "kafka_lag trade_pending payment_pending social_pending redis_pending"
TIMES = "baseline_at injected_at effect_at revoked_at recovered_at drained_at".split()
ZERO = "unresolved reservation_lost confirmed_lost duplicate_redemptions money_differences unexplained"
COUNTS = "attempted accepted confirmed active_confirmed cancelled confirmed_then_cancelled pending_timeout response_lost " + ZERO
AMOUNTS = "captured_cents refunded_cents redeemed_cents net_cents"
MAX_BYTES = 2**20
LOG = "drill.jsonl"


class InvalidEvidence(ValueError):
    pass


def require(ok, message="证据格式错误"):
    if not ok:
        raise InvalidEvidence(message)


def fields(row, names):
    require(type(row) is dict and row.keys() == set(names.split()), "字段缺失或未获准归档")


def match(pattern, value):
    require(type(value) is str and re.fullmatch(pattern, value))


def number(value):
    return type(value) is int and 0 <= value < 2**64


def timestamp(value):
    return type(value) in (float, int) and 946684800 <= value < 4102444800


def decode(raw):
    def unique(pairs):
        obj = dict(pairs)
        require(len(obj) == len(pairs), "JSON 键重复")
        return obj
    require(len(raw) <= MAX_BYTES + 256, "证据过大")
    return json.loads(raw.decode("utf-8"), object_pairs_hook=unique, parse_constant=lambda _: require(False))


# 只接受现场合成夹具的脱敏事件。先校验值域，再落盘，包括退出码非零的回复。
REQUEST = "index user_id voucher_id started_at"
EVENTS = {
    "start": "scenario users manifest revision",
    "sale": "shop_id voucher_id starts_at stock price_cents",
    "submit_start": REQUEST,
    "submit": REQUEST + " finished_at http_status order_id accepted outcome",
    "probe": "index order_id http_status outcome success",
    "db_confirmed": "user_id order_id",
    "order": "order_id user_id status payment_status reason synced evidence claim cancelled_at_present",
    "inventory": "voucherId checkedAt status totalStock confirmedOrders mysqlClaims pendingResolutions mysqlRemaining redisRemaining redisBuyers",
    "suppressed": "order_id payment_id injected_at amount_cents channel payment_status journal_count",
    "recovered": "order_id payment_id recovered_at",
    "posting": "order_id payment_id kind journal_id amount_cents occurred_at recorded_at",
    "receipt": "order_id payment_id receipt_id amount_cents occurred_at kind replayed",
    "daily": "date differences " + AMOUNTS,
    "summary": "ok file shop_id voucher_id scenario inventory_ok " + COUNTS,
    "sessions_removed": "",
}
ENUM = {
    "outcome": "accepted rejected invalid_response transport_error no_ready_gateway response no_accepted_order",
    "status": "consistent repairable manual_review blocked confirmed cancelled pending",
    "reason": "- payment_timeout pending_timeout user_cancelled redemption_expired order_conflict inventory_mismatch invalid_order_event",
    "payment_status": "unpaid pending paid closed failed refunding refunded",
    "kind": "capture refund redeemed",
    "channel": "simulated",
}
BOOL = "ok success synced evidence claim cancelled_at_present inventory_ok replayed".split()
ORDER = r"(?:V[23]-(?:0[1-9]|1[0-6])-)?[A-Z2-9][A-Z2-7]{25}"


def check_event(row, scenario):
    event = row["event"]
    require(event in EVENTS)
    keys = EVENTS[event]
    if event == "probe" and row["outcome"] == "no_accepted_order":
        keys = "success outcome"
    if event == "summary" and scenario == "payment":
        keys += " injected_at recovered_at " + AMOUNTS
    fields(row, "event at " + keys)
    for name in ("at " + keys).split():
        value = row[name]
        if name in BOOL or (event == "submit" and name == "accepted"):
            require(type(value) is bool)
        elif name in ENUM:
            require(value in ENUM[name].split())
        elif name == "scenario":
            require(value == scenario)
        elif name == "user_id":
            require(number(value) and 10**12 + 2 <= value <= 2 * 10**12 + 20)
        elif name == "order_id":
            if value is not None or event != "submit":
                match(ORDER, value)
        elif name == "payment_id":
            match("[A-Z2-7]{26}", value)
        elif name == "manifest":
            match("[a-f0-9]{64}", value)
        elif name == "file":
            match(r"business-" + scenario + r"-[a-f0-9]{24}\.jsonl", value)
        elif name == "date":
            match(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value)
            datetime.strptime(value, "%Y-%m-%d")
        elif name in ("occurred_at", "recorded_at", "checkedAt"):
            match(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,9})?(?:Z|\+00:00)", value)
            moment(value)
        elif name == "net_cents":
            require(type(value) is int and number(abs(value)))
        elif name == "at" or name.endswith("_at"):
            require(timestamp(value))
        else:
            require(number(value))


def clean(request, reply):
    require(type(reply) is dict and type(reply.get("ok")) is bool)
    for key, value in request.items():
        require(type(reply[key]) is type(value) and reply[key] == value, "适配器回复不属于本次请求")
    common = " ".join(request) + " ok "
    if request["action"] == "recover" or (not reply["ok"] and len(reply) == len(request) + 2):
        fields(reply, common + "restored")
        require(type(reply["restored"]) is bool)
    elif request["action"] == "preflight":
        fields(reply, common + "context namespace isolated ready")
        require(reply["context"] == "kind-" + request["isolation"]
                and reply["namespace"] == "hmdp-" + request["isolation"]
                and type(reply["isolated"]) is bool and type(reply["ready"]) is bool, "隔离标识不符")
    else:
        fields(reply, common + "restored manual_steps effect baseline final business " + " ".join(TIMES))
        require(type(reply["restored"]) is bool and reply["effect"] == EFFECT[request["scenario"]])
        require(all(timestamp(reply[k]) for k in TIMES))
        require(type(reply["manual_steps"]) is list and all(s in STEPS for s in reply["manual_steps"]))
        for key in ("baseline", "final"):
            fields(reply[key], QUEUES)
            require(all(map(number, reply[key].values())))
        require(type(reply["business"]) is list)
        for row in reply["business"]:
            check_event(row, request["scenario"])


def moment(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def unique(rows, key):
    indexed = {r[key]: r for r in rows}
    require(len(indexed) == len(rows), "身份或样本重复")
    return indexed


def audit_payment(reply, groups, orders, accepted, price):
    """按订单和支付号查验回调抑制、补查、核销、全退和上海时区的逐日净额。"""
    lost, found, ledger = groups["suppressed"], groups["recovered"], groups["posting"]
    receipt, = groups["receipt"]
    require(len(lost) == len(found) == len(orders) == len(accepted) == 2 and len(ledger) == 3
            and len(unique(lost, "payment_id")) == len(unique(lost, "order_id")) == 2
            and min(unique(ledger, "journal_id")) > 0 and receipt["receipt_id"] and receipt["replayed"]
            and receipt["kind"] == "redeemed", "支付样本、账本或核销次数异常")
    require(reply["injected_at"] == lost[0]["injected_at"] and reply["recovered_at"] == found[1]["recovered_at"]
            and reply["effect_at"] == lost[0]["at"] and reply["revoked_at"] == lost[1]["at"],
            "支付故障时间与补查证据不一致")
    for i, (gap, done) in enumerate(zip(lost, found)):
        oid = gap["order_id"]
        require(oid in accepted and accepted[oid]["index"] == i and gap["payment_status"] == "pending"
                and any(p["success"] and p["order_id"] == oid and p["at"] <= gap["injected_at"]
                        for p in groups["probe"])
                and gap["journal_count"] == 0 and gap["amount_cents"] == price
                and accepted[oid]["at"] <= gap["injected_at"] <= gap["at"] <= done["recovered_at"] <= done["at"]
                and orders[oid]["status"] == ("cancelled" if i else "confirmed"), "回调丢弃或补查证据不符")
        entries = [r for r in ledger + [receipt] if r["order_id"] == oid]
        require(sorted(r["kind"] for r in entries) == ["capture", "refund" if i else "redeemed"]
                and all(r["order_id"] == oid and r["payment_id"] == gap["payment_id"] for r in entries + [done]),
                "核销、退款或支付号错配")
        for row in entries:
            happened = moment(row["occurred_at"]).timestamp()
            require(row["amount_cents"] == price and happened <= row["at"]
                    and (happened == gap["injected_at"] if row["kind"] == "capture" else happened >= done["recovered_at"]),
                    "资金或发生时间不符")
    by_day = {}
    for row in ledger + [receipt]:
        for key in ("occurred_at", "recorded_at"):
            if key not in row:
                continue
            when = moment(row[key])
            day = when.astimezone(timezone(timedelta(hours=8))).date().isoformat()
            amounts = by_day.setdefault(day, [0, 0, 0, 0])
            if key == "occurred_at":
                amounts[("capture", "refund", "redeemed").index(row["kind"])] += price
                amounts[3] = amounts[0] - amounts[1]
            else:
                require(moment(row["occurred_at"]) <= when and when.timestamp() <= row["at"], "入账时序错误")
    daily = unique(groups["daily"], "date")
    require(daily.keys() == by_day.keys() and all(not row["differences"] and
            [row[k] for k in AMOUNTS.split()] == by_day[day] for day, row in daily.items()), "日结差异")


def audit_business(reply, start, end, history):
    rows = reply["business"]
    groups = {name: [] for name in EVENTS}
    previous = start
    for row in rows:
        require(previous <= row["at"] <= end, "业务事件时序异常")
        previous = row["at"]
        groups[row["event"]].append(row)
    first, = groups["start"]
    sale, = groups["sale"]
    inventory, = groups["inventory"]
    summary, = groups["summary"]
    cleanup, = groups["sessions_removed"]
    paid = reply["scenario"] == "payment"
    count = first["users"]
    require(rows[0] is first and rows[-2:] == [summary, cleanup] and first["revision"] > 0
            and first["manifest"] == history.setdefault("manifest", first["manifest"])
            and (count == 2 if paid else 8 <= count <= 20)
            and sale["stock"] == count and sale["price_cents"] > 0
            and sale["shop_id"] == summary["shop_id"] > 0
            and sale["voucher_id"] == inventory["voucherId"] == summary["voucher_id"] > 0, "夹具不一致")
    for name in ("shop_id", "voucher_id", "user_id", "order_id"):
        ids = {r[name] for r in rows if r.get(name) is not None}
        used = history.setdefault(name, set())
        require(used.isdisjoint(ids), "跨轮复用身份")
        used.update(ids)

    starts = unique(groups["submit_start"], "index")
    sent = unique(groups["submit"], "index")
    users = unique(groups["submit"], "user_id")
    require(sent.keys() == starts.keys() == set(range(count)), "漏发或缺少响应")
    for i, row in sent.items():
        code, outcome = row["http_status"], row["outcome"]
        require(row["voucher_id"] == sale["voucher_id"] and row["user_id"] == sent[0]["user_id"] + i
                and all(starts[i][k] == row[k] for k in REQUEST.split())
                and sale["at"] <= sale["starts_at"] <= row["started_at"] <= starts[i]["at"]
                <= row["finished_at"] <= row["at"] <= inventory["at"], "提交身份或时间不符")
        require((code == 202 and row["order_id"] and row["accepted"] and outcome == "accepted")
                or (not row["accepted"] and row["order_id"] is None and
                    ((400 <= code <= 599 and outcome == "rejected")
                     or (code == 0 and outcome in ("transport_error", "no_ready_gateway")))), "HTTP 受理证据不符")
    accepted = unique([r for r in sent.values() if r["accepted"]], "order_id")
    require(accepted, "本轮未观测到受理")
    witnesses = unique(groups["db_confirmed"], "order_id")
    for row in witnesses.values():
        require(row["user_id"] in users and users[row["user_id"]]["at"] <= row["at"]
                <= summary["at"], "数据库确认见证时序异常")
    witnessed = {(r["user_id"], oid) for oid, r in witnesses.items()}
    probe_ok = False
    for row in groups["probe"]:
        if row["outcome"] == "no_accepted_order":
            require(not row["success"])
            continue
        target = sent[row["index"]]
        require(target["accepted"] and row["order_id"] == target["order_id"]
                and target["at"] <= row["at"] <= inventory["at"],
                "探测订单不符")
        if row["success"]:
            require(row["http_status"] == 200 and row["outcome"] == "response")
            witnessed.add((target["user_id"], target["order_id"]))
            probe_ok |= reply["revoked_at"] <= row["at"] <= reply["recovered_at"]
    orders = unique(groups["order"], "order_id")
    unique(groups["order"], "user_id")
    actual = {(r["user_id"], oid) for oid, r in orders.items()}
    expected = {(r["user_id"], oid) for oid, r in accepted.items()}
    require(not (witnessed - actual), "已确认丢失")
    # 最终数据库缺单也可能仍保留 Redis 预占。细分取现场核对结果，二者均须阻断。
    require(not (expected - actual), "受理预占丢失" if summary["reservation_lost"] else "受理缺单，预占待核实")
    active = historical = expired = 0
    for oid, row in orders.items():
        uid = row["user_id"]
        attempt = users[uid]
        require(inventory["at"] <= row["at"] and (oid not in witnesses or witnesses[oid]["at"] <= row["at"])
                and (attempt["order_id"] == oid or
                (not attempt["accepted"] and (attempt["http_status"] >= 500 or attempt["outcome"] == "transport_error"))),
                "订单与受理身份不一致")
        if row["status"] == "confirmed":
            require((uid, oid) in witnessed and row["claim"] and not row["cancelled_at_present"]
                    and row["reason"] == "-" and row["payment_status"] == ("paid" if paid else "unpaid"), "确认异常")
            active += 1
        else:
            require(row["status"] == "cancelled" and row["synced"] and not row["claim"]
                    and row["cancelled_at_present"], "订单未决或取消未同步")
            if not paid and row["reason"] == "pending_timeout":
                require(row["payment_status"] == "unpaid", "预占超时的支付状态异常")
                require(not row["evidence"] and (uid, oid) not in witnessed, "确认后异常丢失")
                expired += 1
            else:
                require((row["reason"], row["payment_status"]) == (("user_cancelled", "refunded")
                        if paid else ("payment_timeout", "closed")), "取消原因或退款异常")
                historical += 1
    last_submit = max(row["finished_at"] for row in sent.values())
    require(last_submit <= reply["drained_at"], "排空采样早于最后一次请求完成")
    require(inventory["status"] == "consistent" and inventory["totalStock"] == count
            and inventory["confirmedOrders"] == inventory["mysqlClaims"] == inventory["redisBuyers"] == active
            and inventory["pendingResolutions"] == 0
            and inventory["mysqlRemaining"] == inventory["redisRemaining"] == count - active
            and last_submit <= moment(inventory["checkedAt"]).timestamp() <= inventory["at"], "库存审计异常")
    totals = dict(attempted=count, accepted=len(expected), confirmed=active + historical, active_confirmed=active,
                  cancelled=historical + expired, confirmed_then_cancelled=historical, pending_timeout=expired,
                  response_lost=len(actual - expected))
    if paid:
        require(expected <= witnessed, "缺少付款前的确认见证")
        price = sale["price_cents"]
        audit_payment(reply, groups, orders, accepted, price)
        totals.update(injected_at=reply["injected_at"], recovered_at=reply["recovered_at"],
                      captured_cents=2*price, refunded_cents=price, redeemed_cents=price, net_cents=price)
    else:
        require(not any(groups[k] for k in ("suppressed", "recovered", "posting", "receipt", "daily")),
                "非支付轮出现资金流水")
        # 前面已校验状态与响应类型。网关不可用或传输失败均无 HTTP 响应，不能证明送达。
        require(any(r["http_status"] != 0 and reply["injected_at"] <= r["started_at"]
                    <= r["finished_at"] <= reply["revoked_at"] for r in sent.values()),
                "故障窗口内无完整 HTTP 响应")
        require(probe_ok, "缺少撤销后的成功探测")
    require(summary["ok"] and summary["inventory_ok"] and not any(summary[k] for k in ZERO.split())
            and all(summary[k] == v for k, v in totals.items()), "汇总失配或存在未解决差异")


def check_result(request, result, start, history):
    fields(result, "finished_at status reply")
    end, reply = result["finished_at"], result["reply"]
    require(timestamp(end) and start <= end <= request["deadline_at"], "操作超时或时钟倒退")
    require(result["status"] in ("success", "nonzero") and reply is not None, "适配器未交付有效回复")
    clean(request, reply)
    action = request["action"]
    if action == "preflight":
        require(reply["ok"] and reply["isolated"] and reply["ready"], "前置检查失败")
    elif action == "recover":
        require(reply["ok"] and reply["restored"], "撤销待人工复核")
    elif "business" in reply:
        times = [start] + [reply[k] for k in TIMES] + [end]
        require(times == sorted(times) and reply["injected_at"] < reply["recovered_at"], "故障、恢复或排空时序异常")
        require(reply["restored"] and "operator_required" not in reply["manual_steps"], "撤销未确认")
        require(all(n <= reply["baseline"][k] for k, n in reply["final"].items()), "积压未回落至基线")
        audit_business(reply, start, end, history)
    require(reply["ok"] and result["status"] == "success", "适配器报告失败")


def show(request, result):
    reply = result["reply"]
    info = dict(action=request["action"], scenario=request["scenario"], status=result["status"],
                deadline_at=request["deadline_at"])
    if reply is not None:
        info.update({k: reply[k] for k in ("ok", "restored") if k in reply})
    if reply is not None and "business" in reply:
        info.update({k: reply[k] for k in TIMES + ["effect", "manual_steps", "baseline", "final"]})
        info.update(recovery_seconds=reply["recovered_at"] - reply["injected_at"],
                    drain_seconds=reply["drained_at"] - reply["recovered_at"])
        for row in reply["business"]:
            if row["event"] == "summary":
                info.update({k: row[k] for k in COUNTS.split() + AMOUNTS.split() if k in row})
    print(json.dumps(info, ensure_ascii=False), flush=True)


def adapter_hash(path):
    info = path.lstat()
    parent = path.parent.stat()
    require(path.is_absolute() and path == path.resolve(strict=True) and path.suffix == ".py"
            and stat.S_ISREG(info.st_mode) and info.st_nlink == 1
            and info.st_uid == parent.st_uid == os.getuid() and not info.st_mode & 0o077
            and stat.S_IMODE(parent.st_mode) == 0o700, "需要绝对路径及本人私有目录中的私有 Python 适配器")
    return hashlib.sha256(path.read_bytes()).hexdigest()


def invoke(path, digest, request):
    require(adapter_hash(path) == digest, "适配器变更")
    env = dict(PATH="/usr/local/bin:/usr/bin:/bin", HOME=str(path.parent), LANG="C.UTF-8", KUBECONFIG=os.devnull)
    proc = subprocess.Popen([sys.executable, "-B", "-E", "-s", str(path)], cwd=path.parent,
                            env=env, start_new_session=True, stdin=subprocess.PIPE,
                            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    try:
        raw, _ = proc.communicate(json.dumps(request).encode() + b"\n", timeout=request["deadline_at"] - time.time())
    except BaseException:
        # 先让适配器在本进程执行 finally，超出宽限期再调用独立的恢复入口。
        if proc.poll() is None:
            proc.send_signal(signal.SIGINT)
            try:
                proc.communicate(timeout=60)
            except subprocess.TimeoutExpired:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait()
        raise
    require(len(raw) <= MAX_BYTES, "适配器回复过大")
    reply = decode(raw)
    return ("nonzero" if proc.returncode else "success"), reply


def append(stream, row):
    stream.write(json.dumps(row, allow_nan=False, separators=(",", ":")).encode() + b"\n")
    stream.flush()
    os.fsync(stream.fileno())


def read(stream):
    raw = stream.readline(MAX_BYTES + 257)
    require(raw.endswith(b"\n"), "归档截断或缺轮")
    return decode(raw)


def run_series(stream, adapter=None, isolation=None, timeout=900):
    """实时和离线复验共用相同的顺序、审计和失败分支。"""
    live = adapter is not None
    if live:
        header = dict(version=1, run_id=secrets.token_hex(16), isolation=isolation,
                      adapter_sha256=adapter_hash(adapter), timeout=timeout)
    else:
        header = read(stream)
    fields(header, "version run_id isolation adapter_sha256 timeout")
    require(type(header["version"]) is int and header["version"] == 1 and number(header["timeout"])
            and 1 <= header["timeout"] <= 3600)
    match("[a-f0-9]{32}", header["run_id"])
    match("[a-f0-9]{64}", header["adapter_sha256"])
    match("p11-[a-z0-9]{6,32}", header["isolation"])
    if live:
        append(stream, header)
    previous = 0
    history = {}

    def step(action, scenario=None):
        nonlocal previous
        record = {} if live else read(stream)
        start = time.time() if live else record["started_at"]
        # 归档介质或时钟故障不能阻挡受控撤销，原轮次仍然失败。
        recovering = live and action == "recover"
        require(timestamp(start) and (recovering or previous <= start), "各轮时间交叠")
        request = dict(action=action, run_id=header["run_id"], isolation=header["isolation"],
                       scenario=scenario, deadline_at=start + header["timeout"])
        if live:
            try:
                append(stream, dict(started_at=start, request=request))
            except OSError:
                if not recovering:
                    raise
            try:
                status, reply = invoke(adapter, header["adapter_sha256"], request)
                clean(request, reply)
            except (Exception, KeyboardInterrupt):
                status, reply = "aborted", None
            result = dict(finished_at=time.time(), status=status, reply=reply)
            append(stream, result)
        else:
            fields(record, "started_at request")
            require(record["request"] == request, "归档轮次、隔离身份或截止时间不符")
            result = read(stream)
            if result.get("reply") is not None:
                clean(request, result["reply"])
        require(result["status"] in ("aborted", "nonzero", "success"))
        previous = result["finished_at"]
        show(request, result)
        check_result(request, result, start, history)

    step("preflight")
    for scenario in EFFECT:
        try:
            step("round", scenario)
        except (Exception, KeyboardInterrupt) as error:
            try:
                step("recover", scenario)
            except (Exception, KeyboardInterrupt):
                raise InvalidEvidence("恢复未证实，保留现场并人工核对") from None
            print(scenario, "失败，已停止后续轮次，撤销记录已核对", file=sys.stderr)
            require(live or not stream.read(1), "失败轮后存在替换或追加结果")
            raise error
    require(live or not stream.read(1), "多余的归档记录")


def interrupt(*_):
    raise KeyboardInterrupt


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    commands = parser.add_subparsers(dest="action", required=True)
    run = commands.add_parser("run", allow_abbrev=False, help="调用受信的本机隔离适配器")
    run.add_argument("--adapter", type=Path, required=True)
    run.add_argument("--isolation", required=True)
    run.add_argument("--timeout", type=int, default=900, help="单次请求期限，秒")
    for command in (run, commands.add_parser("verify", allow_abbrev=False, help="只读复验本地归档")):
        command.add_argument("--archive", type=Path, required=True)
    args = parser.parse_args()
    try:
        if args.action == "run":
            for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
                signal.signal(sig, interrupt)
            args.archive.mkdir(mode=0o700)
            with (args.archive / LOG).open("xb") as stream:
                run_series(stream, args.adapter, args.isolation, args.timeout)
        else:
            with (args.archive / LOG).open("rb") as stream:
                run_series(stream)
    except (Exception, KeyboardInterrupt) as error:
        # 不打印适配器原文、路径、调用栈或 JSON 解析上下文。
        message = str(error) if isinstance(error, InvalidEvidence) else "归档或执行异常"
        print("演练未通过，停止扩容并核对回退。", message, file=sys.stderr)
        return 1
    print("五轮通过" if args.action == "run" else "归档复验通过，仅核对所交证据")
    return 0


if __name__ == "__main__":
    sys.exit(main())
