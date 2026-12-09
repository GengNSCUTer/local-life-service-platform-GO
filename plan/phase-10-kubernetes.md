# 阶段 10 Kubernetes 部署验收

验收日期为 2026-12-08。使用单节点 kind Kubernetes 1.33.1、Helm 3.18.6、metrics-server 0.7.2、KEDA 2.17.2 和 Traefik 3.5.4。服务连接五个独立逻辑库、Redis 8.2.4 和三分区 Kafka 4.3.1。复现配置及发布参数见 [Kubernetes 部署说明](../deploy/kubernetes/README.md)。

## 镜像、探针与服务发现

- Gateway、五个 RPC、四个 Worker 的两组镜像均通过构建。10 个进程均通过 startup、readiness 和 liveness 检查，且能读取每个进程的 `/metrics`。Traefik 转发健康、店铺、券列表和社交热榜。用测试验证码完成登录和 `/user/me`，User Outbox 发布和 Social 投影各写入一条记录。
- 五个 RPC 的 Headless Service 仅发布就绪端点。客户端使用原生 gRPC DNS 解析与 `round_robin`，活跃连接每 5 秒请求重新解析。固定一个 Gateway Pod，在 Shop 扩为三副本后连续请求 54 次，各 Shop 的 `Shop/Types` 成功计数分别增加 18。缩为一个端点后进行额外 54 次请求，全部成功。
- Gateway 和 RPC 终止时留出 8 秒做端点摘除，并使用 go-zero 的 25 秒关停窗口。Worker 收到 SIGTERM 后立即进入关停，Trade Worker 日志记录了就绪探针 503、消费收尾和 `worker stopped`，从信号至退出约 3.4 秒。

## 扩缩容和 MySQL

| 验收项 | 观测结果 |
|---|---|
| CPU HPA | Gateway 从 2 扩至 4，负载停止后回到 2。Shop RPC 从 1 扩至 3，随后自动缩到 2，并以显式缩容验证单端点。 |
| 高压档 | 20 并发持续 95 秒，279,286 次返回 HTTP 200，16,985 次返回 HTTP 500。该档同时覆盖前一轮 Helm 配置更新，Gateway 指标记录了下游 `ResourceExhausted`。用于观察扩缩容触发和恢复。 |
| Kafka Lag | 行锁维持积压时，Trade Worker 由 1 扩到 3，每个成员各分配一个分区。分区写入 801、790、809 条。释放行锁后确认 2,400 笔，库存为 0，三个分区 Lag 均为 0，缩回 1 个副本。 |
| 分区并行和连接 | Trade Worker 每 Pod 一个消费组成员，共享一个 MySQL 落单槽。终止的成员离组后由剩余成员续接。积压演练 MySQL `Max_used_connections` 为 43，加入滚动及路由验收后峰值为 47，测试实例 `max_connections` 为 320。 |

同时启用 HPA 和 KEDA 时，默认 chart 允许最多 269 个 MySQL 应用连接，含一次全量滚动的旧副本和 surge。每个环境按实际 DB 配额校验。Social 和 Payment 的 ScaledObject 均就绪并读取 Kafka Lag，流量触发与回缩实测使用 Trade Worker。测试环境使用明文 Kafka 和内部 gRPC，通过 chart 的 NetworkPolicy 声明入口与监控的访问范围。

## 发布和回退

- `scripts/generate-microservices.sh --check`、`go test ./...`、`go vet ./...`、`go test -race ./...`、两套 Helm lint 与 Kubernetes API Server dry-run 通过。10 个 `v2` 镜像推送至本机 registry，并查询标签和记录 digest。
- Helm revision 2 使用 `v1`，revision 3 升级到 `v2`，revision 4 回到 revision 2 的 10 个 `v1` 镜像。升级和回退的 100 秒窗口内，3,643 次稳定负载请求均返回正确的 HTTP 200 响应。发布前、升级中及回退中各发送 60 笔订单，共确认 180 笔，剩余库存与死信均为 0。
- GitHub Actions 包含常规检查与手动发布任务。实际 GHCR 发布和目标集群部署需要配置 `microservices-release` 环境。当前验证使用本机 registry 和 kind。媒体对象存储、真实短信和目标集群的凭据与网络需要按部署环境填写与验收。

## 2026-12-09 迁移复查

- 以迁移前 `2f50fe1` 和阶段 10 的 `2ef4285` 为边界复查。分库脚本在目标库创建前拒绝外键孤儿，并为完整部署初始化 Payment 库。隔离 MySQL 上再次验证了两次分库复制、领域账号权限、库存对账和 Social Inbox 预热。
- 模拟退款可在付款请求前到达。回归在 Kafka 注入重复的提前退款，重启 Payment Worker 后核对四次扣款、三次全额退款、三次库存补偿和消费位点。旧版 Compose 的 API 和 Worker 镜像均重新构建。Gateway 验证了超限匿名上传的 JSON 401，并在 Redis 与 Shop RPC 故障时验证了已就绪券的幂等重放。
- kind 使用独立证书验证 Gateway 到 RPC 的正常调用，拒绝无证书和未授权的证书身份。同一套环境断开 Kafka Service 后，User 和 Payment Worker 就绪返回 503、存活返回 200，依赖恢复后就绪返回 200。Helm 会拒绝零值 MySQL 连接池。
- 发布工作流支持从迁移分支提交创建发布标签，保留 `microservices-release` 发布环境开关。真实环境发布、明文切换窗口以及证书配置见[部署说明](../deploy/kubernetes/README.md)。
