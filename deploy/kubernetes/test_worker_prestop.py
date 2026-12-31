"""离线渲染 Worker 退出钩子，核对其余资源完全相同。"""
import os
from pathlib import Path
import subprocess
import unittest

import yaml


CHART = Path(__file__).resolve().parents[1] / "helm" / "hmdp"
WORKERS = {"user-worker", "trade-worker", "social-worker", "payment-worker"}


def render(values, *args):
    return subprocess.run(
        [os.getenv("HELM", "helm"), "template", "pilot", str(CHART), "-f", "-", *args],
        input=yaml.safe_dump(values), text=True, capture_output=True)


def lifecycle(seconds):
    return {"preStop": {"exec": {"command": ["/bin/sleep", str(seconds)]}}}


class WorkerPreStopTest(unittest.TestCase):
    def manifests(self, values, *args):
        result = render(values, *args)
        self.assertEqual(result.returncode, 0, result.stderr)
        return [doc for doc in yaml.safe_load_all(result.stdout) if doc]

    def test_default_and_worker_only(self):
        wechat = dict.fromkeys(("appID", "merchantID", "merchantSerial", "platformSerial",
                                "verificationSecret", "signingSecret", "callbackTLSSecret"), "offline")
        wechat.update(enabled=True, callbackHost="callback.offline.invalid")
        for values in ({}, {"wechatpay": wechat}):
            expected = self.manifests(values)
            self.assertEqual(expected, self.manifests(dict(values, workerPreStopSeconds=0)))
            deployments = [d for d in expected if d["kind"] == "Deployment"]
            self.assertEqual(len(deployments), 11 if values else 10)
            self.assertEqual(any(d["metadata"]["name"] == "pilot-payment-callback" for d in deployments),
                             bool(values))
            workers = {}
            for doc in deployments:
                name = doc["metadata"]["name"].removeprefix("pilot-")
                pod = doc["spec"]["template"]["spec"]
                container, = pod["containers"]
                if name == "payment-callback":
                    self.assertNotIn("lifecycle", container)
                    continue
                self.assertEqual(pod["terminationGracePeriodSeconds"], 40)
                if name in WORKERS:
                    self.assertNotIn("lifecycle", container)
                    workers[name] = container
                else:
                    self.assertEqual(container["lifecycle"], lifecycle(8))
            self.assertEqual(workers.keys(), WORKERS)
            for seconds in (1, 5, 8):
                with self.subTest(seconds=seconds, wechat=bool(values)):
                    for container in workers.values():
                        container["lifecycle"] = lifecycle(seconds)
                    if seconds == 5:
                        actual = self.manifests(values, "--set", "workerPreStopSeconds=5")
                    else:
                        actual = self.manifests(dict(values, workerPreStopSeconds=seconds))
                    self.assertEqual(actual, expected)

    def test_reject_invalid_delay(self):
        for delay in (-1, 9, 1.5, "5", "0", "", True, False, None, [], {}):
            with self.subTest(delay=delay):
                result = render({"workerPreStopSeconds": delay})
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("workerPreStopSeconds must be an integer from 0 to 8", result.stderr)


if __name__ == "__main__":
    unittest.main()
