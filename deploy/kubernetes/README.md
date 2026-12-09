# Kubernetes 部署与回滚

正式模板在 [Helm chart](../helm/hmdp)。集群需要预先部署 MySQL、Redis、Kafka 和 Ingress Controller。开启 CPU HPA 时需要 `metrics.k8s.io`，开启 Kafka Lag 扩缩容时需要 KEDA。应用镜像支持参数 `COMPONENT`，组件名与 chart 的 `components` 一致。

## 发布配置

- 使用 [领域库迁移](../../migrations)将五个 schema 更新到当前版本，包括 Payment 的 `003_deferred_refunds.sql`。应用账号只授予所属领域的运行权限。先执行向后兼容的迁移，再滚动发布。在保留前一版镜像的回退窗口内保留旧版本使用的列、索引、Kafka Topic、Consumer Group 和事件字段。
- 在发布命名空间创建运行时 Secret。`hmdp-{user,shop,trade,social,payment}-runtime` 读取 `MYSQL_ADDR`、`MYSQL_USER`、`MYSQL_DATABASE`、`MYSQL_PASSWORD` 和需要时的 `REDIS_PASSWORD`。`hmdp-gateway-runtime` 提供 `HMDP_GATEWAY_REDIS_PASSWORD`，Gateway 的 Redis ACL 用户由 `redis.sessionUsername` 指定。媒体上传使用同一 Secret 传入 `MEDIA_S3_ENDPOINT`、`MEDIA_S3_ACCESS_KEY`、`MEDIA_S3_SECRET_KEY`、`MEDIA_S3_BUCKET`、`MEDIA_PUBLIC_URL`。Caller Secret 包含两个独立的至少 32 字节的键 `HMDP_USER_RPC_CALLER_TOKEN` 与 `HMDP_PAYMENT_RPC_CALLER_TOKEN`。
- RPC 默认使用 mTLS。准备内部 CA，为 Gateway 与各 RPC 分别创建 `hmdp-rpc-tls-<组件>` Secret，含 PEM 格式的 `tls.crt`、`tls.key`、`ca.crt`。证书 DNS SAN 使用 Helm 生成的 Service 名，例如 `hmdp-shop-rpc`，同时作为客户端的 RPC 证书需包含 `clientAuth` EKU。独立模拟器的 SAN 需匹配 `rpcTransport.paymentClientDNSNames`，并使用 Payment 专用调用凭据。应用按各域调用关系验证证书身份，RPC 启动和就绪探针使用 TCP，以兼容 mTLS。轮换证书后滚动重启相关进程。
- 已有明文环境可先显式保留 `rpcTransport.mode=plaintext` 升级镜像。切换 mTLS 时使用维护窗口停入口写流量，待 RPC 和 Gateway 全部切到同一传输模式、路由通过后恢复流量。演练用的 `stage10-values.yaml` 明确使用明文。
- Worker 的 KEDA 配置明确指定主 Topic 的实际分区数。`kafka.scalerBrokers` 和 Kafka 广播的地址都需要从 KEDA 命名空间解析。连接预算为同一 MySQL 实例的应用连接配额。用服务的副本上限、完整的上一版终止副本及一个滚动 surge 校验，MySQL 的监控、管理和其他客户端额度需另计。两次滚动之间应等待上一批 Pod 退出。
- 配置 `ingress.host`、`ingress.className` 和 `ingress.tlsSecret`。NetworkPolicy 匹配 `networkPolicy.ingressNamespaces` 与 `networkPolicy.metricsNamespaces`，由目标集群 CNI 执行。监控发现 `app.kubernetes.io/instance=hmdp` 的 Pod 并抓取命名端口 `metrics` 的 `/metrics`，可复用项目的 [Prometheus](../prometheus) 规则。pprof 保持关闭。

GitHub [发布流水线](../../.github/workflows/microservices.yml) 在分支推送和 PR 上运行生成差异、Go、镜像与 Helm 检查。仓库默认分支尚未包含此工作流时，以 `hmdp-release-<SHA 前 12 位>` 标签触发镜像发布，以 `hmdp-deploy-<SHA 前 12 位>` 标签触发发布并部署。标签指向 `refactor/microservices` 当前提交，发布任务会重新核验该提交。工作流进入默认分支后，也可在 Actions 手动选择 `refactor/microservices`。在 `microservices-release` 配置审批和允许的分支、标签，然后将环境变量 `HMDP_RELEASE_ENABLED` 设为 `true`。镜像写入 GHCR 并在流水线汇总记录每个 digest。触发部署时，环境还需提供 `HMDP_KUBECONFIG_BASE64`、`HMDP_NAMESPACE` 和只含非密钥设置的 `HMDP_HELM_VALUES`。私有镜像使用 `image.pullSecrets`。发布以 commit SHA 作为镜像标签。

```bash
helm history hmdp -n "$namespace"
helm rollback hmdp "$previous_revision" -n "$namespace" --wait --timeout 6m
kubectl -n "$namespace" get deployment,hpa,scaledobject
```

回退后比对每个 Deployment 的镜像及副本就绪状态，复核 Gateway 读写和各消费组位点。Helm 回退只调整发布对象，数据库维持兼容迁移后的结构。

## kind 验收

复现使用 Kubernetes 1.33.1、Helm 3.18.6、KEDA 2.17.2、metrics-server 0.7.2 和 Traefik 3.5.4。加载三个依赖镜像 `mysql:8.4.10`、`redis:8.2.4`、`apache/kafka:4.3.1` 到 kind，安装测试 Ingress、KEDA 和 metrics-server。kind 的测试 kubelet 证书可使用 metrics-server 的 `--kubelet-insecure-tls`。五个领域库、Topic 和 Secret 由 `stage10-init.sh` 初始化。

```bash
kind create cluster --name hmdp-stage10 --image kindest/node:v1.33.1
kind load docker-image --name hmdp-stage10 mysql:8.4.10 redis:8.2.4 apache/kafka:4.3.1
bash deploy/kubernetes/stage10-init.sh kind-hmdp-stage10
for component in gateway user-rpc shop-rpc trade-rpc social-rpc payment-rpc user-worker trade-worker social-worker payment-worker; do
  docker build -f deploy/docker/Dockerfile --build-arg COMPONENT="$component" -t "hmdp-stage10/hmdp-$component:v1" .
  kind load docker-image --name hmdp-stage10 "hmdp-stage10/hmdp-$component:v1"
done
helm upgrade --install hmdp deploy/helm/hmdp --kube-context kind-hmdp-stage10 -n hmdp-stage10 \
  -f deploy/kubernetes/stage10-values.yaml --atomic --wait
bash deploy/kubernetes/stage10-backlog.sh kind-hmdp-stage10
```

并发请求 `/shop-type/list` 可触发 Gateway 和 Shop HPA。保留一个 Gateway Pod，在 Shop 扩缩容前后查看它请求的各 Shop Pod 的 `hmdp_rpc_duration_seconds_count` 和服务的 EndpointSlice。通过 `helm upgrade --set-string image.tag=v2` 切到第二组镜像并持续发送 HTTP 请求和 Kafka 消息，之后回退至上一 Helm revision 并对账。演练数据与结论见 [阶段 10 验收记录](../../plan/phase-10-kubernetes.md)。
