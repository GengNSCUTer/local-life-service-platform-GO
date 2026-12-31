"""离线核算一次滚动更新。只读非敏感 values，假设域到实例的映射不变且更早的 Pod 已退出。"""
import argparse
import os
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
import subprocess

import yaml


CHART = Path(__file__).resolve().parents[1] / "helm" / "hmdp"
PROFILES = ("default", "scaled", "callback", "scaled-callback")
DOMAINS = {"shop", "user", "trade", "social", "payment"}
CALLBACK = "payment-callback"
COMPONENTS = {"gateway", *(d + "-rpc" for d in DOMAINS),
              *(d + "-worker" for d in DOMAINS - {"shop"})}
HPA, KEDA = "HorizontalPodAutoscaler", "ScaledObject"
LOADER = getattr(yaml, "CSafeLoader", yaml.SafeLoader)


@dataclass(frozen=True)
class Pod:
    minimum: int
    maximum: int
    surge: int
    mysql: int
    redis: int
    notification: int


def positive(value):
    if not str(value).isascii() or not str(value).isdecimal() or int(value) < 1:
        raise ValueError("副本、连接池和预算需为正整数")
    return int(value)


def render(profile, values=None):
    overrides, features = {}, []
    if profile.startswith("scaled"):
        features.extend(("hpa", "keda"))
        overrides["kafka"] = {"scalerBrokers": "kafka.offline.invalid:9092"}
    if profile.endswith("callback"):
        features.append("wechatpay")
        wechat = dict.fromkeys(("appID", "merchantID", "merchantSerial", "platformSerial",
                                "verificationSecret", "signingSecret", "callbackTLSSecret"), "offline")
        overrides["wechatpay"] = dict(wechat, callbackHost="callback.offline.invalid")
    extra = yaml.safe_load(values.read_text()) if values else {}
    if extra.get("secrets", {}).get("create"):
        raise ValueError("只接受无 Secret 内容的 values")
    defaults = yaml.safe_load((CHART / "values.yaml").read_text())
    budget = positive(extra.get("mysql", {}).get("connectionBudget", defaults["mysql"]["connectionBudget"]))
    cmd = [os.getenv("HELM", "helm"), "template", "hmdp", str(CHART)]
    if overrides:
        cmd.extend(["-f", "-"])
    if values:
        cmd.extend(["-f", str(values)])
    # 只强制打开明确指定的功能。default 完全遵循 values，池上限等参数始终按文件读取。
    for feature in features:
        cmd.extend(["--set", feature + ".enabled=true"])
    result = subprocess.run(cmd, input=yaml.safe_dump(overrides), capture_output=True, text=True)
    if result.returncode:
        for reason in ("exceeds budget", "exceeds Kafka partitions", "must be at least replicas",
                       "must set mysqlPool", "must be a positive integer"):
            if reason in result.stderr:
                raise ValueError("Helm 拒绝渲染 " + reason)
        raise ValueError("Helm 渲染失败，请用非敏感 values 单独检查")
    secrets = {**defaults["secrets"]["names"], **extra.get("secrets", {}).get("names", {})}
    pods, counts = inspect(list(yaml.load_all(result.stdout, Loader=LOADER)), secrets)
    if "hpa" in features and (not counts[HPA] or not counts[KEDA]):
        raise ValueError("指定的扩缩方案未同时渲染 HPA 和 KEDA")
    if "wechatpay" in features and CALLBACK not in pods:
        raise ValueError("指定的回调方案未渲染独立回调进程")
    return budget, (pods, counts)


def inspect(docs, secrets):
    deployments, configs, scales = {}, {}, {}
    for doc in filter(None, docs):
        kind, name = doc["kind"], doc["metadata"]["name"]
        if kind == "Deployment":
            if name in deployments:
                raise ValueError("重复 Deployment")
            deployments[name] = doc["spec"]
        elif kind == "ConfigMap":
            configs[name] = yaml.safe_load(doc["data"]["config.yaml"])
        elif kind in (HPA, KEDA):
            spec = doc["spec"]
            target = spec["scaleTargetRef"]["name"]
            if target in scales or spec["scaleTargetRef"].get("kind", "Deployment") != "Deployment":
                raise ValueError("重复或未知伸缩目标")
            suffix = "Replicas" if kind == HPA else "ReplicaCount"
            scales[target] = (positive(spec["min" + suffix]), positive(spec["max" + suffix]))
    if scales.keys() - deployments.keys():
        raise ValueError("伸缩目标缺少 Deployment")
    pods = {}
    for name, spec in deployments.items():
        template = spec["template"]
        component = template["metadata"]["labels"]["app.kubernetes.io/component"]
        if component not in COMPONENTS | {CALLBACK} or name != "hmdp-" + component:
            raise ValueError("未核对的组件")
        if name in scales:
            minimum, maximum = scales[name]
            if "replicas" in spec or minimum > maximum:
                raise ValueError("固定副本与伸缩范围冲突")
        else:
            minimum = maximum = positive(spec["replicas"])
        strategy = spec["strategy"]
        if strategy.get("type", "RollingUpdate") != "RollingUpdate":
            raise ValueError("仅支持滚动更新")
        surge = positive(strategy["rollingUpdate"]["maxSurge"])
        pod = template["spec"]
        container, = pod["containers"]
        if (pod.get("initContainers") or container.get("command") or container["name"] != "hmdp"
                or not container["image"].split(":")[-2].endswith("-" + component)):
            raise ValueError("容器或入口已变化，请重新核对连接池")
        domain = component.split("-")[0]
        if container["envFrom"] != [{"secretRef": {"name": secrets[domain]}}]:
            raise ValueError("运行配置与组件所属域不匹配")
        env = {v["name"]: v.get("value") for v in container["env"]}
        if len(env) != len(container["env"]):
            raise ValueError("容器存在重复环境变量")
        sql = 0 if component == "gateway" else positive(env["MYSQL_MAX_OPEN_CONNS"])
        # gateway 和 User/Shop RPC 从 ConfigMap 读取 Redis。Payment 和 User Worker 不开 Redis。
        redis = notification = 0
        if component == "gateway" or component.endswith("-rpc"):
            config = configs[name]
            mounts = {v["mountPath"]: v["name"] for v in container["volumeMounts"]}
            volumes = {v["name"]: v for v in pod["volumes"]}
            if (container["args"] != ["-f", "/etc/hmdp/config.yaml"] or config["Name"] != component
                    or volumes[mounts["/etc/hmdp"]]["configMap"]["name"] != name
                    or env["HMDP_KUBERNETES"] != "true"):
                raise ValueError("配置加载方式已变化")
            if component in ("gateway", "user-rpc", "shop-rpc"):
                redis = positive(config["Redis" if component == "gateway" else "StoreRedis"]["PoolSize"])
        elif container.get("args"):
            raise ValueError("额外命令需单独核算")
        # internal/app/clients.go 为 Trade/Social 开基本池，还可能开第二个客户端。
        if component.startswith(("trade-", "social-")):
            if env.get("REDIS_SENTINEL_ADDRS") or (
                    component.startswith("trade-") and env.get("SECKILL_REDIS_CLUSTER_ADDRS")):
                raise ValueError("Sentinel 和 Cluster 需按节点另算")
            redis = positive(env["REDIS_POOL_SIZE"])
            if component.startswith("social-") and env.get("SOCIAL_NOTIFICATION_REDIS_ADDR"):
                notification = redis
        pods[component] = Pod(minimum, maximum, surge, sql, redis, notification)
    if not COMPONENTS <= pods.keys():
        raise ValueError("缺少预期 Deployment")
    return pods, Counter(doc["kind"] for doc in docs if doc)


def instances(specs):
    remaining = DOMAINS.copy()
    for spec in specs:
        group, numbers = spec.split("=")
        domains = sorted(DOMAINS) if group == "all" else group.split(",")
        maximum, reserve, other = map(int, numbers.split(","))
        if (len(set(domains)) != len(domains) or not set(domains) <= remaining
                or maximum <= 0 or reserve <= 0 or other < 0):
            raise ValueError("按实例覆盖各域一次，管理预留必须为正，其他客户端数不得为负")
        remaining.difference_update(domains)
        yield group, domains, maximum, reserve, other
    if specs and remaining:
        raise ValueError("缺少部分域的实例参数")


def report(old, new, budget, specs):
    domains = Counter()
    empty = Pod(0, 0, 0, 0, 0, 0)
    redis = notification = steady = 0
    print("组件\t旧上限\t新下限\t新上限\t新增\t旧/新MySQL池\tMySQL滚更\t旧/新Redis池\tRedis滚更\t通知池滚更")
    for name in sorted(old.keys() | new.keys()):
        a, b = old.get(name, empty), new.get(name, empty)
        count = b.maximum + b.surge
        sql = a.maximum * a.mysql + count * b.mysql
        cache = a.maximum * a.redis + count * b.redis
        notice = a.maximum * a.notification + count * b.notification
        print(name, a.maximum, b.minimum, b.maximum, b.surge, f"{a.mysql}/{b.mysql}", sql,
              f"{a.redis}/{b.redis}", cache, notice, sep="\t")
        domains[name.split("-")[0]] += sql
        steady += b.maximum * b.mysql
        redis += cache
        notification += notice
    total = sum(domains.values())
    print("MySQL 分域", " ".join(f"{d}={domains[d]}" for d in sorted(DOMAINS)))
    print(f"MySQL 新稳态={steady} 合并滚更={total} 应用配额={budget} 配额余量={budget-total}")
    print(f"Redis 基本池={redis} 通知池={notification} 同实例合计={redis+notification}")
    print("仅计一次滚更和渲染可见的池。需另核外部 Secret、Redis 拓扑与 maxclients、上一批终止副本。")
    blocked = total >= budget
    if not specs:
        print("未提供实例容量和预留，真实容量未验。")
    for group, members, maximum, reserve, other in instances(specs):
        app = sum(domains[d] for d in members)
        free = maximum - reserve - other - app
        print(f"模拟实例 {group} max_connections={maximum} 管理={reserve} 其他={other} 应用={app} 余量={free}")
        blocked |= free <= 0
    if blocked:
        print("应用配额或实例余量不足，禁止扩副本。")
    return int(blocked)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=PROFILES, default="default",
                        help="default 按文件原值核算，其他方案强制打开对应功能")
    parser.add_argument("-f", "--values", type=Path, help="本地非敏感 values")
    parser.add_argument("--previous-profile", choices=PROFILES, help="旧版 profile，默认同新版")
    parser.add_argument("--previous-values", type=Path, help="指定旧版时独立叠加，旧版默认不继承新版 -f")
    parser.add_argument("--instance", action="append", default=[],
                        help="可重复，格式为 all 或逗号分隔的域名=max_connections,管理预留,其他客户端")
    args = parser.parse_args()
    try:
        budget, current = render(args.profile, args.values)
        previous = current
        if args.previous_profile or args.previous_values:
            _, previous = render(args.previous_profile or args.profile, args.previous_values)
        for label, (_, counts) in (("旧版", previous), ("新版", current)):
            print(f"Helm {label}渲染成功 Deployment={counts['Deployment']} HPA={counts[HPA]} ScaledObject={counts[KEDA]}")
        return report(previous[0], current[0], budget, args.instance)
    except (OSError, yaml.YAMLError, AttributeError, TypeError, KeyError, IndexError):
        parser.error("请检查本地 Helm、values 和模板结构")
    except ValueError as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    raise SystemExit(main())
