"""使用本地 Helm 和 PyYAML 检查模拟试点的查账边界，无需集群或证书。"""
import os
from pathlib import Path
import subprocess
import unittest

import yaml


CHART = Path(__file__).resolve().parents[1] / "helm" / "hmdp"
SERVER = "pilot-pay-journal"
CLIENT = "pilot-trade-journal"
TOKEN = "HMDP_PAYMENT_RPC_CALLER_TOKEN"
PREFIX = "HMDP_JOURNAL_RPC_"
TLS_DIR = "/etc/hmdp-journal-tls"


def pilot(mode="mtls", sales="false"):
    env = {"TRADE_REDEMPTION_ENABLED": "true", "TRADE_REDEMPTION_SALES": sales,
           "TRADE_PAYMENT_CHANNEL": "simulated"}
    return {
        "admin": {"voucher": 21},
        "rpcTransport": {"mode": mode},
        "journalRPC": {"enabled": True, "paymentTLSSecret": "payment-ledger", "tradeTLSSecret": "trade-ledger"},
        "components": {name: {"env": env.copy()} for name in ("trade-rpc", "trade-worker")},
        "ingress": {"enabled": True, "host": "gateway.offline.invalid"},
    }


def render(values):
    return subprocess.run(
        [os.getenv("HELM", "helm"), "template", "pilot", str(CHART), "-f", "-"],
        input=yaml.safe_dump(values), text=True, capture_output=True, check=False)


def selector(component):
    return {"app.kubernetes.io/name": "hmdp", "app.kubernetes.io/instance": "pilot",
            "app.kubernetes.io/component": component}


class JournalRPCTest(unittest.TestCase):
    def manifests(self, values):
        result = render(values)
        self.assertEqual(result.returncode, 0, result.stderr)
        return [doc for doc in yaml.safe_load_all(result.stdout) if doc]

    def test_default_off(self):
        docs = self.manifests({})
        self.assertEqual(docs, self.manifests({"journalRPC": {"enabled": False}}))
        for marker in ("journal", PREFIX, "'containerPort': 8088", "TRADE_REDEMPTION_"):
            self.assertNotIn(marker, str(docs))
        self.assertEqual(sum(d["kind"] == "Deployment" for d in docs), 10)

    def test_internal_service_and_only_trade_ingress(self):
        docs = self.manifests(pilot())
        services = {d["metadata"]["name"]: d["spec"] for d in docs if d["kind"] == "Service"}
        self.assertEqual(services.pop(SERVER), {
            "type": "ClusterIP", "selector": selector("payment-rpc"),
            "ports": [{"name": "journal", "port": 8088, "targetPort": "journal", "protocol": "TCP"}]})
        for spec in services.values():
            self.assertNotIn("journal", str(spec))
            self.assertNotIn("8088", str(spec))
        ingress, = [d["spec"] for d in docs if d["kind"] == "Ingress"]
        self.assertEqual([p["backend"]["service"] for r in ingress["rules"] for p in r["http"]["paths"]],
                         [{"name": "pilot-gateway", "port": {"name": "http"}}])
        # NetworkPolicies add permissions. Check all rules, including the shared internal policy.
        grants = []
        for doc in docs:
            if doc["kind"] != "NetworkPolicy":
                continue
            spec = doc["spec"]
            for rule in spec.get("ingress", []):
                if not rule.get("ports") or any(p.get("port") in (None, 8088, "journal") for p in rule["ports"]):
                    grants.append((spec["podSelector"], rule))
        self.assertEqual(grants, [({"matchLabels": selector("payment-rpc")}, {
            "from": [{"podSelector": {"matchLabels": selector("trade-rpc")}}],
            "ports": [{"port": 8088, "protocol": "TCP"}]})])

    def test_endpoint_secrets_and_simulator_isolation(self):
        for mode, sales in (("mtls", "false"), ("plaintext", "true")):
            with self.subTest(mode=mode, sales=sales):
                docs = self.manifests(pilot(mode, sales))
                self.assertNotIn("Secret", [d["kind"] for d in docs])
                pods = {d["metadata"]["name"]: d["spec"]["template"]["spec"]
                        for d in docs if d["kind"] == "Deployment"}
                for name, pod in pods.items():
                    container, = pod["containers"]
                    env = {e["name"]: e for e in container["env"]}
                    self.assertEqual(len(env), len(container["env"]))
                    self.assertEqual(TOKEN in env, name == "pilot-payment-rpc")
                    ports = [p for p in container["ports"] if p["containerPort"] == 8088 or p["name"] == "journal"]
                    expected_ports = [{"name": "journal", "containerPort": 8088}] if name == "pilot-payment-rpc" else []
                    self.assertEqual(ports, expected_ports)
                    if name in ("pilot-trade-rpc", "pilot-trade-worker"):
                        self.assertEqual(env["TRADE_REDEMPTION_SALES"]["value"], sales)
                        self.assertEqual(env["TRADE_REDEMPTION_ENABLED"]["value"], "true")
                        self.assertEqual(env["TRADE_PAYMENT_CHANNEL"]["value"], "simulated")
                        self.assertEqual(env["TRADE_SIMULATED_PAYMENT"]["value"], "true")
                        self.assertEqual(env["VOUCHER_ADMIN_USER_ID"]["value"], "21")
                    if name not in ("pilot-trade-rpc", "pilot-payment-rpc"):
                        for marker in (PREFIX, "journal-tls", "payment-ledger", "trade-ledger"):
                            self.assertNotIn(marker, str(pod))
                for role in ("payment", "trade"):
                    pod = pods[f"pilot-{role}-rpc"]
                    container, = pod["containers"]
                    env = {e["name"]: e.get("value") for e in container["env"]}
                    self.assertEqual("HMDP_RPC_TLS_DIR" in env, mode == "mtls")
                    expected = {"SERVER_NAME": SERVER, "TRADE_NAME": CLIENT, "TLS_DIR": TLS_DIR}
                    if role == "payment":
                        expected["LISTEN"] = "0.0.0.0:8088"
                        if mode == "mtls":
                            self.assertEqual(env["HMDP_RPC_TLS_CALLERS"], "hmdp-payment-simulator")
                    else:
                        expected["TARGET"] = SERVER + ":8088"
                        self.assertNotIn(TOKEN, str(pod))
                    self.assertEqual({k[len(PREFIX):]: v for k, v in env.items() if k.startswith(PREFIX)}, expected)
                    mounts = [m for m in container["volumeMounts"] if m["name"] == "journal-tls"]
                    self.assertEqual(mounts, [{"name": "journal-tls", "mountPath": TLS_DIR, "readOnly": True}])
                    secret, = [v["secret"] for v in pod["volumes"] if v["name"] == "journal-tls"]
                    self.assertEqual(secret, {"secretName": role + "-ledger", "items": [
                        {"key": k, "path": k} for k in ("ca.crt", "tls.crt", "tls.key")]})

    def test_reject_invalid_pilot(self):
        wechat = dict.fromkeys(("appID", "merchantID", "merchantSerial", "platformSerial",
                                "verificationSecret", "signingSecret", "callbackTLSSecret"), "offline")
        wechat.update(enabled=True, callbackHost="callback.offline.invalid")
        for path, value, reason in [
            ("journalRPC.enabled", "false", "must be a boolean"),
            ("journalRPC.ingress", True, "accepts only"),
            ("networkPolicy.enabled", False, "networkPolicy.enabled"),
            ("wechatpay", wechat, "wechatpay.enabled=false"),
            ("journalRPC.paymentTLSSecret", "", "paymentTLSSecret"),
            ("journalRPC.tradeTLSSecret", "bad name", "tradeTLSSecret"),
            ("journalRPC.tradeTLSSecret", "payment-ledger", "dedicated Secret"),
            ("journalRPC.tradeTLSSecret", "hmdp-rpc-tls-trade-rpc", "dedicated Secret"),
            ("journalRPC.paymentTLSSecret", "hmdp-callers", "dedicated Secret"),
            ("journalRPC.paymentTLSSecret", "hmdp-trade-runtime", "dedicated Secret"),
            ("ingress.tlsSecret", "trade-ledger", "dedicated Secret"),
            ("secrets.names.trade", "hmdp-callers", "caller and runtime"),
            ("secrets.create.trade." + TOKEN, "", TOKEN),
            ("components.trade-worker.env." + TOKEN, "", TOKEN),
            ("components.trade-rpc.env.HMDP_JOURNAL_RPC_TARGET", "other:8080", "use journalRPC"),
            ("components.payment-rpc.env.HMDP_RPC_TLS_CALLERS", CLIENT, "HMDP_RPC_TLS_CALLERS"),
            ("components.payment-worker.env.WECHATPAY_ENABLED", "true", "WECHATPAY_ENABLED"),
            ("rpcTransport.paymentClientDNSNames", [CLIENT], "simulator identities"),
            ("rpcTransport.paymentClientDNSNames", ["pilot-trade-rpc"], "simulator identities"),
            ("rpcTransport.paymentClientDNSNames", ["sim pilot-trade-rpc"], "simulator identities"),
            ("admin.voucher", 0, "admin.voucher"),
            ("components.trade-rpc.env.VOUCHER_ADMIN_USER_ID", 42, "VOUCHER_ADMIN_USER_ID"),
            ("components.trade-rpc.env.TRADE_REDEMPTION_ENABLED", "false", "TRADE_REDEMPTION_ENABLED"),
            ("components.trade-worker.env.TRADE_REDEMPTION_SALES", "true", "TRADE_REDEMPTION_SALES"),
            ("components.trade-rpc.env.TRADE_REDEMPTION_SALES", None, "TRADE_REDEMPTION_SALES"),
            ("components.trade-worker.env.TRADE_PAYMENT_CHANNEL", "wechatpay", "TRADE_PAYMENT_CHANNEL"),
            ("components.trade-worker.env.TRADE_SIMULATED_PAYMENT", "false", "TRADE_SIMULATED_PAYMENT"),
            ("components.payment-rpc.kind", "worker", "original domain and kind"),
        ]:
            with self.subTest(path=path, value=value):
                values = pilot()
                target = values
                *parents, key = path.split(".")
                for parent in parents:
                    target = target.setdefault(parent, {})
                target[key] = value
                result = render(values)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(reason, result.stderr)


if __name__ == "__main__":
    unittest.main()
