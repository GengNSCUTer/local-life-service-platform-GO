from copy import deepcopy
import json
import unittest
from types import SimpleNamespace
from unittest.mock import patch

if __package__:
    from . import nearby_measure as load, nearby_measure_stats as stats
else:
    import nearby_measure as load
    import nearby_measure_stats as stats


QUERY = dict(typeId=1, x=0, y=0, minPrice=2, maxPrice=8,
             useFrom="2099-01-01T10:00:00.123+08:00", useUntil="2099-01-01T03:00:00Z")


def item(i):
    offer = dict(id=100+i, title="tea", payValue=100, actualValue=300, stockHint=2,
                 beginTime="2000-01-01T00:00:00Z", endTime="2099-12-01T00:00:00Z",
                 validFrom="2099-01-01T02:00:00.123Z", validUntil=QUERY["useUntil"])
    return dict(id=i, name="cafe", distance=3000, typeId=1, avgPrice=2, vouchers=[offer])


def page(items, cursor):
    return dict(success=True, data=dict(items=items, nextCursor=cursor))


class NearbyTest(unittest.TestCase):
    def test_validation(self):
        self.assertEqual(load.validate(page([item(1)], "a.b"), QUERY), ([[1, [101]]], "a.b"))
        for field, value in [("distance", float("nan")), ("avgPrice", 9), ("id", True), ("typeId", 2),
                             ("vouchers", []), ("stockHint", False), ("payValue", 0), ("title", ""),
                             ("validUntil", "2099-01-01T02:59:59Z"), ("endTime", "2000-01-01T00:00:01Z"),
                             ("validFrom", "2099-01-01T02:00:00.1234Z")]:
            with self.subTest(field=field), self.assertRaises(ValueError):
                row = item(1)
                target = row if field in row else row["vouchers"][0]
                target[field] = value
                load.validate(page([row], ""), QUERY)
        for payload in (dict(page([], ""), success=1), page([], "?"), page([item(1)]*11, "")):
            with self.assertRaises(ValueError):
                load.validate(payload, QUERY)

    @patch("builtins.print")
    @patch.object(load, "fetch")
    def test_walk(self, fetch, _):
        fixture = dict(query=QUERY, geoCount=500, expected=[[i, [100+i]] for i in range(1, 21)])
        first = page([item(i) for i in range(1, 11)], "a")
        deep = page([item(i) for i in range(11, 21)], "")

        def walk(*pages):
            fetch.side_effect = [({"status": 200}, json.dumps(p)) for p in pages]
            return load.walk(8080, fixture)

        _, target = walk(first, page([], "b"), page([], "c"), deep)
        self.assertEqual(target[0], 4)
        self.assertIn("%2B08%3A00", target[1])
        self.assertTrue(target[1].endswith("&cursor=c"))
        for bad in (page([], ""), page([], "a"), page([item(12)], ""), page([item(1)], "b")):
            with self.assertRaises(ValueError):
                walk(first, bad)

    def test_statement_groups(self):
        def record(query):
            schema = "trade_db" if "voucher_redemption_rules" in query else "shop_db"
            return schema + "\tstatement/sql/select\tNULL\t2\t" + query.encode().hex()

        text = "\n".join(record(q) for q in (
            "SELECT COALESCE(MAX(revision), 0) FROM shop_geo_versions WHERE type_id = ?",
            "SELECT id, x, y FROM `tb_shop` WHERE type_id=? AND id IN (?,?)",
            "SELECT id, x, y FROM `tb_shop` WHERE type_id=1",
            "SELECT * FROM tb_shop WHERE type_id=1 AND id IN (1,2)",
            "SELECT v.id\nFROM voucher_redemption_rules r JOIN merchant_shops m ON m.shop_id=r.shop_id",
            "SELECT THREAD_ID FROM performance_schema.threads WHERE PROCESSLIST_ID=CONNECTION_ID()",
            "SELECT 1"))
        groups = stats.statements(text, ["shop_db", "trade_db"])
        self.assertEqual({g["query"] for g in groups}, {"revision", "points", "details", "offers", "rebuild"})
        self.assertEqual(sum(g["rowsExamined"] for g in groups), 10)

    def test_binary_execute_history_and_account_deltas(self):
        shop = "shop_db\tstatement/com/Execute\tNULL\t"
        trade = "trade_db\tstatement/com/Execute\tNULL\t"
        text = "\n".join([shop + str(rows) + "\tNULL" for rows in [2, 4, 2, 2, 2]] + [
            trade + "6\tNULL", "shop_db\tstatement/sql/select\tNULL\t1\t" + b"SELECT 1".hex()])
        wave = dict(scenario="expired", sql=stats.statements(text, ["shop_db", "trade_db"]),
                    sqlAccountsBefore={"shop_reader": dict(calls=5, rowsExamined=12, errors=0),
                                       "trade_reader": dict(calls=1, rowsExamined=6, errors=0)},
                    sqlAccountsAfter={"shop_reader": dict(calls=10, rowsExamined=24, errors=0),
                                      "trade_reader": dict(calls=2, rowsExamined=12, errors=0)})
        rpc = dict(shop=1, trade=1)
        self.assertEqual([(g["query"], g["calls"], g["rowsExamined"]) for g in wave["sql"]],
                         [("shopExecute", 5, 12), ("tradeExecute", 1, 6)])
        self.assertTrue(stats.sql_covered(wave, rpc))
        for field in ("calls", "rowsExamined", "errors"):
            bad = deepcopy(wave)
            bad["sqlAccountsAfter"]["shop_reader"][field] += 1
            self.assertFalse(stats.sql_covered(bad, rpc))
        for delta in (-1, 1):
            bad = deepcopy(wave)
            bad["sql"][0]["calls"] += delta
            bad["sqlAccountsAfter"]["shop_reader"]["calls"] += delta
            self.assertFalse(stats.sql_covered(bad, rpc))
        self.assertFalse(stats.sql_covered(dict(wave, scenario="hit"), rpc))
        self.assertFalse(stats.sql_covered(dict(wave, sql=[]), rpc))
        self.assertFalse(stats.sql_covered(dict(wave, sqlAccountsBefore={}), rpc))
        wave["sql"][1]["rowsExamined"] = 0
        wave["sqlAccountsAfter"]["trade_reader"]["rowsExamined"] = 6
        self.assertFalse(stats.sql_covered(wave, rpc))

    def test_rpc_direction_and_method(self):
        metrics = "\n".join(
            f'hmdp_rpc_duration_seconds_count{{code="OK",method="{method}",direction="{direction}"}} {value}'
            for method in [*stats.METHODS, "/other"]
            for direction, value in (("client", 8), ("server", 9)))
        self.assertEqual(stats.rpc_counts(metrics), {"shop": 8, "trade": 8})

    @patch.object(stats, "cli", return_value="1")
    @patch.dict(stats.os.environ, {"REDISCLI_AUTH": "", "REDIS_PASSWORD": "fixture-secret"})
    def test_redis_cli_is_local_without_credentials_in_argv(self, cli):
        probe = stats.Probe.__new__(stats.Probe)
        probe.args = SimpleNamespace(redis_port=20122)
        self.assertEqual(probe.redis("EXISTS", "isolated-key"), 1)
        argv, env = cli.call_args.args
        self.assertIn("127.0.0.1", argv)
        self.assertNotIn("fixture-secret", str(argv))
        self.assertEqual(env, {"REDISCLI_AUTH": "fixture-secret"})

    @patch.object(stats.Probe, "redis", return_value="run_id:unrelated")
    def test_wrong_instance_stops_before_expiry(self, redis):
        args = SimpleNamespace(redis_port=12345, metrics_port=11111, mysql_socket="mysql.sock", mysql_db=["shop"])
        fixture = dict(query=QUERY, revision=0, geoCount=10000, redisRunId="fixture")
        with self.assertRaises(RuntimeError):
            stats.Probe(args, fixture)
        redis.assert_called_once_with("INFO", "server")

    def test_slowlog(self):
        key = "shop:geo:{1}:0"
        args = ["EVALSHA", "sha", "3", key, key+":ready", key+":build", "private"]
        entries = [[4, 1, 18000, args+["300000", "301000", "0", "0", "1"]],
                   [3, 1, 2000, args+["2000"]], [2, 1, 18000, ["GEOSEARCH", key]]]
        commands = stats.slow_commands(entries, 1, key)
        self.assertEqual([c["finishGeoBuild"] for c in commands], [True, False, False])
        self.assertNotIn("private", json.dumps(commands))
        self.assertFalse(stats.slow_commands(entries, 3, key+"1")[0]["finishGeoBuild"])
        with self.assertRaises(RuntimeError):
            stats.slow_commands(entries, 0, key)

    def test_summary(self):
        wave = dict(scenario="hit", burst=1, geoCount=10, slowThresholdUs=1000, slowCommands=[],
                    requests=[dict(latencyNs=i*1000000) for i in range(1, 101)],
                    rpcBefore=dict(shop=4, trade=2), rpcAfter=dict(shop=104, trade=102),
                    sqlAccountsBefore={user: dict(calls=0, rowsExamined=0, errors=0)
                                       for user in ("shop_reader", "trade_reader")},
                    sqlAccountsAfter={user: dict(calls=0, rowsExamined=0, errors=0)
                                      for user in ("shop_reader", "trade_reader")},
                    sql=[dict(query=q, calls=n, rowsExamined=n, event="statement/sql/select",
                              domain="trade" if q == "offers" else "shop") for q, n in
                         [("revision", 200), ("points", 100), ("details", 100), ("offers", 100)]])
        report = load.summarize([wave], 10)
        self.assertEqual((report["p99Ms"], report["totalRowsExamined"]), (99, 500))
        self.assertIsNone(report["maxSlowRebuildUs"])
        wrong_family = deepcopy(wave)
        wrong_family["sql"][1]["query"] = "details"
        self.assertIsNone(load.summarize([wrong_family], 10)["totalRowsExamined"])
        wave["scenario"] = "expired"
        wave["requests"][0]["error"] = "transport"
        report = load.summarize([wave], 10)
        self.assertEqual(report["incompleteBursts"], [1])
        self.assertIsNone(report["totalRowsExamined"])
        self.assertEqual((report["attempted"], report["ok"], report["errors"]), (100, 99, {"transport": 1}))


if __name__ == "__main__":
    unittest.main()
