"""Windowed counters for an isolated Shop + Trade stack. No raw SQL, tokens or Redis arguments in logs."""
from collections import Counter
import http.client
import json
import os
from pathlib import Path
import re
import subprocess

METHODS = {"/hmdp.shop.v1.Shop/NearbyCandidates": "shop",
           "/hmdp.trade.v1.Trade/BatchAvailableVouchers": "trade"}


def rpc_counts(text):
    counts = Counter()
    for line in text.splitlines():
        if not line.startswith("hmdp_rpc_duration_seconds_count{"):
            continue
        labels = dict(re.findall(r'(\w+)="([^"]*)"', line))
        name = METHODS.get(labels.get("method"))
        if name and labels.get("direction") == "client":
            counts[name] += int(float(line.split()[1]))
    return dict(counts)


def gateway(port):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        conn.request("GET", "/metrics")
        response = conn.getresponse()
        counts = rpc_counts(response.read().decode())
        if response.status != 200 or set(counts) != {"shop", "trade"}:
            raise RuntimeError("missing Gateway client RPC metrics after traversal")
        return counts
    finally:
        conn.close()


def sql_family(statement):
    # Both binary prepared execution and text SELECTs can occur. Do not count
    # PREPARE or unrelated readiness/worker queries against the same schema.
    sql = " ".join(statement.lower().replace("`", "").split())
    if " from shop_geo_versions " in sql and "max(revision)" in sql:
        return "revision"
    if " from tb_shop " in sql:
        if re.match(r"select id,\s*x,\s*y from ", sql):
            return "points" if re.search(r"\bin\s*\(", sql) else "rebuild"
        if sql.startswith("select * ") and re.search(r"\bin\s*\(", sql):
            return "details"
    if " from voucher_redemption_rules " in sql and " join merchant_shops " in sql:
        return "offers"


def statements(text, databases):
    # nearby-smoke.sh passes the isolated shop and trade schemas in this order.
    domains = dict(zip(databases, ("shop", "trade")))
    groups = {}
    for line in text.splitlines():
        schema, event, digest, rows, query = line.split("\t")
        domain = domains[schema]
        # In MySQL 8.0.33 both SQL_TEXT and DIGEST can be NULL for binary
        # Execute. Preserve its actual counters, without guessing a SQL family.
        if query == "NULL" and event == "statement/com/Execute":
            family = domain + "Execute"
        else:
            family = sql_family(bytes.fromhex(query).decode())
        if family:
            key = schema, event, family, digest
            entry = groups.setdefault(key, dict(schema=schema, domain=domain, event=event, query=family,
                                                 digest=None if digest == "NULL" else digest,
                                                 calls=0, rowsExamined=0))
            entry["calls"] += 1
            entry["rowsExamined"] += int(rows)
    return list(groups.values())


def sql_covered(wave, rpc):
    # Only the two fixture reader accounts are active on these schemas. Check
    # each account's Execute delta against history, even after connections close.
    # Plain SELECT probes do not contribute to either Execute counter.
    expected = {
        "shop": {"revision": 2*rpc["shop"], "points": rpc["shop"], "details": rpc["shop"],
                 "rebuild": int(wave["scenario"] == "expired")},
        "trade": {"offers": rpc["trade"]},
    }
    for domain, families in expected.items():
        account = domain + "_reader"
        before = wave["sqlAccountsBefore"].get(account)
        after = wave["sqlAccountsAfter"].get(account)
        groups = [g for g in wave["sql"] if g["domain"] == domain]
        if not before or not after or before["errors"] != after["errors"]:
            return False
        for field in ("calls", "rowsExamined"):
            actual = sum(g[field] for g in groups if g["event"] == "statement/com/Execute")
            if actual != after[field] - before[field]:
                return False
        if not sum(g["rowsExamined"] for g in groups):
            return False
        counts = Counter()
        for group in groups:
            counts[group["query"]] += group["calls"]
        # Require full per-statement coverage whenever text is available.
        # Opaque batches must match the domain's exact RPC-derived total.
        opaque = domain + "Execute"
        if counts[opaque]:
            if counts != Counter({opaque: sum(families.values())}):
                return False
        elif counts != Counter({q: n for q, n in families.items() if n}):
            return False
    return True


def slow_commands(entries, previous, key):
    # SLOWLOG timestamps have only second resolution. Match the atomic
    # finishGeoBuild command itself, never infer overlap from a nearby time.
    fresh = [row for row in entries if row[0] > previous]
    if (entries and entries[0][0] < previous) or (not entries and previous >= 0) or (
            fresh and fresh[0][0] - previous != len(fresh)):
        raise RuntimeError("Redis slowlog window not covered")
    commands = []
    for seq, unix_s, duration_us, argv, *_ in fresh:
        command = argv[0].upper()
        build = (command in ("EVAL", "EVALSHA") and argv[2:6] == ["3", key, key+":ready", key+":build"]
                 and argv[7:9] == ["300000", "301000"])
        commands.append(dict(id=seq, unixSeconds=unix_s, durationUs=duration_us,
                             command=command, finishGeoBuild=build))
    return commands


def cli(command, env=None):
    proc = subprocess.run(command, env=env, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                          timeout=10, text=True)
    if proc.returncode:
        raise RuntimeError(f"{Path(command[0]).name} sampling failed")
    return proc.stdout


class Probe:
    def __init__(self, args, fixture):
        if not (args.metrics_port and args.redis_port and args.mysql_socket and args.mysql_db
                and all(re.fullmatch("[a-zA-Z0-9_]+", db) for db in args.mysql_db)):
            raise ValueError("provide isolated --metrics-port --redis-port --mysql-socket --mysql-db")
        self.args = args
        self.key = f"shop:geo:{{{fixture['query']['typeId']}}}:{fixture['revision']}"
        self.count = fixture["geoCount"]
        server = self.redis("INFO", "server").splitlines()
        if "run_id:" + fixture["redisRunId"] not in server:
            raise RuntimeError("wrong fixture Redis instance")
        config = self.redis("CONFIG", "GET", "slowlog-log-slower-than")
        self.threshold = int(config["slowlog-log-slower-than"] if isinstance(config, dict) else config[1])
        if self.threshold <= 0:
            raise RuntimeError("set a positive Redis slowlog threshold for this fixture")

    def redis(self, *args):
        binary = Path(os.getenv("REDIS_BIN_DIR", "/usr/bin")) / "redis-cli"
        auth = os.getenv("REDISCLI_AUTH") or os.getenv("REDIS_PASSWORD")
        fmt = "--raw" if args[0] == "INFO" else "--json"
        data = cli([str(binary), fmt, "-h", "127.0.0.1", "-p", str(self.args.redis_port), *args],
                   {"REDISCLI_AUTH": auth} if auth else {})
        return data if fmt == "--raw" else json.loads(data)

    def mysql(self, sql):
        binary = Path(os.environ["MYSQL_BIN_DIR"]) / "mysql"
        return cli([str(binary), "--no-defaults", "--protocol=socket", "-u", "root",
                    "--socket=" + self.args.mysql_socket, "-BN", "-e", sql], env={})

    def accounts(self):
        text = self.mysql("""
            SELECT USER,COUNT_STAR,SUM_ROWS_EXAMINED,SUM_ERRORS
            FROM performance_schema.events_statements_summary_by_user_by_event_name
            WHERE USER IN ('shop_reader','trade_reader') AND EVENT_NAME='statement/com/Execute'""")
        return {user: dict(calls=int(calls), rowsExamined=int(rows), errors=int(errors))
                for user, calls, rows, errors in (line.split("\t") for line in text.splitlines())}

    def begin(self, expire):
        if len(self.args.mysql_db) != 2 or len(set(self.args.mysql_db)) != 2:
            raise ValueError("expected --mysql-db SHOP_DB TRADE_DB for the isolated reader accounts")
        # Shorten only the two warmed keys, never the builder lease. Wait
        # outside the timing window for Redis itself to expire both entries.
        state = self.redis("EVAL", """
            if redis.call('ZCARD', KEYS[1]) ~= tonumber(ARGV[1])
               or redis.call('GET', KEYS[2]) ~= '1'
               or redis.call('EXISTS', KEYS[3]) ~= 0 then return 0 end
            if ARGV[2] == '1' then
                redis.call('PEXPIRE', KEYS[1], 1)
                redis.call('PEXPIRE', KEYS[2], 1)
            end
            return 1""", "3", self.key, self.key+":ready", self.key+":build", str(self.count), str(int(expire)))
        if state != 1:
            raise RuntimeError("unexpected GEO index or active builder")
        for _ in range(10):
            if self.redis("EXISTS", self.key, self.key+":ready") == (0 if expire else 2):
                break
        else:
            raise RuntimeError("unexpected index state before burst")
        self.accounts_before = self.accounts()
        # This connection has no default schema. Its finished SELECT marks
        # the lower bound and must still be present after the burst.
        self.thread = int(self.mysql("SELECT THREAD_ID FROM performance_schema.threads "
                                     "WHERE PROCESSLIST_ID=CONNECTION_ID()"))
        head = self.redis("SLOWLOG", "GET", "1")
        self.previous = head[0][0] if head else -1
        self.before = gateway(self.args.metrics_port)

    def end(self):
        after = gateway(self.args.metrics_port)
        commands = slow_commands(self.redis("SLOWLOG", "GET", "512"), self.previous, self.key)
        dbs = ",".join(f"'{db}'" for db in self.args.mysql_db)
        # Do not persist SQL_TEXT, which may contain bound values.
        groups = statements(self.mysql(f"""
            SELECT CURRENT_SCHEMA,EVENT_NAME,DIGEST,ROWS_EXAMINED,HEX(SQL_TEXT)
            FROM performance_schema.events_statements_history_long
            WHERE TIMER_START > (SELECT MAX(TIMER_END) FROM performance_schema.events_statements_history_long
                                 WHERE THREAD_ID={self.thread} AND EVENT_NAME='statement/sql/select')
              AND CURRENT_SCHEMA IN ({dbs})
              AND (EVENT_NAME='statement/com/Execute'
                   OR (EVENT_NAME='statement/sql/select' AND SQL_TEXT IS NOT NULL))"""), self.args.mysql_db)
        return dict(rpcBefore=self.before, rpcAfter=after, sql=groups,
                    sqlAccountsBefore=self.accounts_before, sqlAccountsAfter=self.accounts(),
                    slowThresholdUs=self.threshold, slowCommands=commands,
                    geoCount=self.redis("ZCARD", self.key))
