"""离线回归，使用本地 Helm 和 PyYAML。"""
from contextlib import redirect_stdout
import io
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import yaml

import connection_budget as budget


class ConnectionBudgetTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.profiles = {name: budget.render(name) for name in budget.PROFILES}

    def render(self, profile="scaled", **values):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "fixture.yaml"
            path.write_text(yaml.safe_dump(values))
            return budget.render(profile, path)

    def check(self, current, old=None, instances=()):
        quota, (new, _) = current
        output = io.StringIO()
        with redirect_stdout(output):
            status = budget.report(old if old is not None else new, new, quota, instances)
        return status, output.getvalue()

    def test_rendered_limits(self):
        for profile, counts, steady, rolling, redis in [
                ("default", (10, 0, 0), 61, 163, 496),
                ("callback", (11, 0, 0), 63, 169, 496),
                ("scaled", (10, 6, 3), 114, 269, 816),
                ("scaled-callback", (11, 6, 3), 116, 275, 816)]:
            with self.subTest(profile=profile):
                current = self.profiles[profile]
                quota, (pods, kinds) = current
                self.assertEqual(quota, 275)
                self.assertEqual((kinds["Deployment"], kinds[budget.HPA], kinds[budget.KEDA]), counts)
                self.assertTrue(all(p.surge == 1 for p in pods.values()))
                status, text = self.check(current)
                self.assertEqual(status, int(rolling == quota))
                self.assertIn(f"新稳态={steady} 合并滚更={rolling}", text)
                self.assertIn(f"基本池={redis} 通知池=0", text)
                self.assertIn("真实容量未验", text)

    def test_helm_thresholds(self):
        for profile, ceiling in [("default", 163), ("scaled", 269), ("scaled-callback", 275)]:
            with self.subTest(profile=profile):
                accepted = self.render(profile, mysql={"connectionBudget": ceiling})
                self.assertEqual(self.check(accepted)[0], 1)
                with self.assertRaisesRegex(ValueError, "exceeds budget"):
                    self.render(profile, mysql={"connectionBudget": ceiling - 1})

    def test_explicit_profiles_with_fixed_values(self):
        fixed = {key: {"enabled": False} for key in ("hpa", "keda", "wechatpay")}
        for profile in budget.PROFILES:
            with self.subTest(profile=profile):
                self.assertEqual(self.render(profile, **fixed), self.profiles[profile])
        actual = self.render("default", hpa={"enabled": True}, keda={"enabled": True},
                             kafka={"scalerBrokers": "offline.invalid:9092"})
        self.assertEqual(actual, self.profiles["scaled"])
        changed = self.render("scaled-callback", **{**fixed, "wechatpay": {
            "enabled": False, "callbackMySQLPool": 1}})
        self.assertIn("合并滚更=272", self.check(changed)[1])

    def test_old_and_new_profiles_independent(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "fixed.yaml"
            path.write_text("hpa: {enabled: false}\nkeda: {enabled: false}\nwechatpay: {enabled: false}\n")
            for old, new, expected in [("default", "scaled-callback", 220),
                                       ("scaled-callback", "default", 218)]:
                argv = ["budget", "--previous-profile", old, "--previous-values", str(path),
                        "--profile", new, "-f", str(path)]
                output = io.StringIO()
                with self.subTest(old=old, new=new), patch("sys.argv", argv), redirect_stdout(output):
                    self.assertEqual(budget.main(), 0)
                    self.assertIn(f"合并滚更={expected}", output.getvalue())

    def test_invalid_chart_values(self):
        for changes, reason in [
                ({"trade-worker": {"maxReplicas": 4}}, "exceeds Kafka partitions"),
                ({"shop-rpc": {"maxReplicas": 1}}, "must be at least replicas"),
                ({"payment-worker": {"mysqlPool": 0}}, "must be a positive integer"),
                ({"trade-rpc": {"env": {"MYSQL_MAX_OPEN_CONNS": "20"}}}, "must set mysqlPool"),
                ({"user-worker": {"replicas": 2}}, "exceeds budget")]:
            with self.subTest(changes=changes), self.assertRaisesRegex(ValueError, reason):
                self.render(components=changes, mysql={"connectionBudget": 274})

    def test_previous_limits_and_removed_callback(self):
        _, (old, _) = self.render(mysql={"connectionBudget": 320},
                                  components={"user-rpc": {"maxReplicas": 4, "mysqlPool": 6}})
        current = self.profiles["scaled"]
        status, text = self.check(current, old)
        self.assertEqual(status, 1)
        self.assertIn("合并滚更=278", text)
        callback = self.profiles["scaled-callback"]
        self.assertIn("合并滚更=271", self.check(current, callback[1][0])[1])
        self.assertIn("合并滚更=273", self.check(callback, current[1][0])[1])

    def test_shared_and_separate_instances(self):
        current = self.profiles["scaled"]
        for other, expected in [(40, 0), (41, 1), (42, 1)]:
            self.assertEqual(self.check(current, instances=[f"all=320,10,{other}"])[0], expected)
        for other, expected in [(0, 0), (1, 1)]:
            status, text = self.check(current, instances=[
                f"user,shop=90,10,{other}", "trade,social,payment=220,10,19"])
            self.assertEqual(status, expected)
            self.assertIn("应用=79", text)
            self.assertIn("应用=190", text)
        for specs in [["user=320,10,35"], ["all=320,10,35", "user=100,10,0"],
                      ["all=320,0,0"], ["all=320,10,-1"]]:
            with self.subTest(specs=specs), self.assertRaises(ValueError):
                self.check(current, instances=specs)

    def test_redis_pool_overrides(self):
        current = self.render(components={"social-worker": {
            "env": {"SOCIAL_NOTIFICATION_REDIS_ADDR": "offline.invalid:6379"}}})
        self.assertIn("基本池=816 通知池=112 同实例合计=928", self.check(current)[1])
        with self.assertRaisesRegex(ValueError, "重复环境变量"):
            self.render(components={"social-rpc": {"env": {"REDIS_POOL_SIZE": "32"}}})
        with self.assertRaisesRegex(ValueError, "按节点另算"):
            self.render(components={"trade-worker": {
                "env": {"SECKILL_REDIS_CLUSTER_ADDRS": "offline.invalid:6379"}}})


if __name__ == "__main__":
    unittest.main()
