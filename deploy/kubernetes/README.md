# Kubernetes 部署与回滚

**推送到 `master` 只触发验证。** 发布镜像与部署是独立步骤。下列命令从仓库根目录运行，先确认是在做离线检查、隔离集群演练还是正式发布。

| 任务 | 操作与判断 |
| --- | --- |
| 检查改动 | [离线检查](#离线检查)核对模板和测试。通过后仍须验证目标环境的 Secret、网络与容量 |
| 上线或升级 | [发布条件](#发布条件)、[发布配置](#发布配置)、[连接预算](#滚动更新连接预算)。先核准旧版兼容性、数据库备份与回退目标 |
| 开通模拟商家功能 | [模板支持范围](#商家功能与模板边界)、[只读查账](#只读查账试点)。先停售验证，不能同时启用微信渠道 |
| 发布失败或业务异常 | [失败处置与回滚](#失败处置与回滚)，核对实际 revision、数据和消费位点 |
| 演练 | [kind 验收](#kind-验收)、[Social Worker 积压](#social-worker-积压观测)、[故障恢复](#故障恢复演练)限隔离环境 |

## 离线检查

使用 Helm 3.18.6、Python 3 和 PyYAML，无需连接集群。默认模板关闭 Ingress、HPA、KEDA、微信回调与独立查账，启用普通 RPC 的 mTLS 和入站 NetworkPolicy。第二组检查同时打开 HPA、KEDA 与 Ingress，示例地址仅用于渲染。

```bash
chart=deploy/helm/hmdp
scaled='hpa.enabled=true,keda.enabled=true,kafka.scalerBrokers=kafka.example.invalid:9092,ingress.enabled=true,ingress.host=ci.example.invalid'
helm lint --strict "$chart"
helm template hmdp "$chart" >/dev/null
helm lint --strict "$chart" --set "$scaled"
helm template hmdp "$chart" --set "$scaled" >/dev/null
python3 -B -m unittest discover -s deploy/kubernetes
```

逐条确认退出码为 0，Python 输出 `OK`，检查是否有跳过。实际回调和查账配置分开渲染，参考[工作流中的回调样例](../../.github/workflows/microservices.yml)和[查账测试](test_journal_rpc.py)。模板检查不会验证集群中证书内容、权限、账务或网络连通性。

## 发布条件

[Microservices 工作流](../../.github/workflows/microservices.yml)先执行 `verify`，包括生成物、Go 测试与 vet、商家工具和公开数据脚本、Helm 检查及镜像构建。验证会构建 11 个分库组件和共享库的 API、Worker。发布只推送 11 个分库组件，包括可选的 `payment-callback`。

| 触发方式 | 验证成功后的动作 |
| --- | --- |
| PR、普通推送到 `master`、手动选择其他分支 | 只验证，现有集群与 GHCR 镜像均不更新 |
| 手动选择 `master`，不勾选 `deploy`，或推送 `hmdp-release-<SHA 前 12 位>` 标签 | 进入 `release` 发布镜像，跳过部署 |
| 手动选择 `master` 并勾选 `deploy`，或推送 `hmdp-deploy-<SHA 前 12 位>` 标签 | 先发布镜像，再用 Helm 部署 |

1. 在 `microservices-release` 环境配置审批、允许的分支和标签，设置变量 `HMDP_RELEASE_ENABLED=true`。未启用时发布任务会报错。标签必须匹配发布时远端 `master` 的当前提交和规定后缀。手动执行先核对所选提交，工作流只对标签运行重新核验远端提交的步骤。
2. 发布任务使用 GitHub 提供的 `GITHUB_TOKEN` 写入 GHCR，按完整提交 SHA 标记镜像。逐项核对任务摘要中的摘要值（digest），私有镜像另配 `image.pullSecrets`。中途失败可能已推送部分组件，不要把单个标签当作整组发布成功。
3. 部署还需预建命名空间，配置环境 Secret `HMDP_KUBECONFIG_BASE64`、变量 `HMDP_NAMESPACE` 和只含非敏感设置的 `HMDP_HELM_VALUES`。部署固定使用 release `hmdp`，工作流覆盖 `image.repository` 和 `image.tag`，设置 `--atomic --wait --timeout 6m --history-max 10`，成功后将发布历史写入摘要。

## 发布配置

[Helm chart](../helm/hmdp) 使用外部 MySQL、Redis 和 Kafka。启用入口时需有对应 Ingress Controller，启用 CPU HPA 时需要 `metrics.k8s.io`，使用 Kafka 消费积压扩缩容时需要 KEDA。

- 使用 [领域库迁移](../../docs/data.md)将五个 schema 更新到当前版本，并核对[支付升级顺序](../../docs/payments.md)。应用账号只授予所属领域的运行权限。先执行向后兼容的迁移，再滚动发布。在保留前一版镜像的回退窗口内保留旧版本使用的列、索引、Kafka Topic、Consumer Group 和事件字段。
- 在发布命名空间创建运行时 Secret。`hmdp-{user,shop,trade,social,payment}-runtime` 读取 `MYSQL_ADDR`、`MYSQL_USER`、`MYSQL_DATABASE`、`MYSQL_PASSWORD` 和需要时的 `REDIS_PASSWORD`。`hmdp-gateway-runtime` 提供 `HMDP_GATEWAY_REDIS_PASSWORD`，Gateway 的 Redis ACL 用户由 `redis.sessionUsername` 指定。媒体上传使用同一 Secret 传入 `MEDIA_S3_ENDPOINT`、`MEDIA_S3_ACCESS_KEY`、`MEDIA_S3_SECRET_KEY`、`MEDIA_S3_BUCKET`、`MEDIA_PUBLIC_URL`。Caller Secret 包含两个独立的至少 32 字节的键 `HMDP_USER_RPC_CALLER_TOKEN` 与 `HMDP_PAYMENT_RPC_CALLER_TOKEN`。
- RPC 默认使用 mTLS。准备内部 CA，为 Gateway 与各 RPC 分别创建 `hmdp-rpc-tls-<组件>` Secret，含 PEM 格式的 `tls.crt`、`tls.key`、`ca.crt`。证书 DNS SAN 使用 Helm 生成的 Service 名，例如 `hmdp-shop-rpc`，同时作为客户端的 RPC 证书需包含 `clientAuth` EKU。独立模拟器的 SAN 需匹配 `rpcTransport.paymentClientDNSNames`，并使用 Payment 专用调用凭据。应用按各域调用关系验证证书身份，RPC 启动和就绪探针使用 TCP，以兼容 mTLS。轮换证书后滚动重启相关进程。
- 已有明文环境可先显式保留 `rpcTransport.mode=plaintext` 升级镜像。切换 mTLS 时使用维护窗口停入口写流量，待 RPC 和 Gateway 全部切到同一传输模式、路由通过后恢复流量。演练用的 `stage10-values.yaml` 明确使用明文。
- Worker 的 KEDA 配置明确指定主 Topic 的实际分区数。`kafka.scalerBrokers` 和 Kafka 广播的地址都需要从 KEDA 命名空间解析。连接预算为同一 MySQL 实例的应用连接配额。用服务的副本上限、完整的上一版终止副本及一个滚动 surge 校验，MySQL 的监控、管理和其他客户端额度需另计。两次滚动之间应等待上一批 Pod 退出。
- 配置 `ingress.host`、`ingress.className` 和 `ingress.tlsSecret`。NetworkPolicy 匹配 `networkPolicy.ingressNamespaces` 与 `networkPolicy.metricsNamespaces`，由目标集群 CNI 执行。监控发现 `app.kubernetes.io/instance=hmdp` 的 Pod 并抓取命名端口 `metrics` 的 `/metrics`，可复用项目的 [Prometheus](../prometheus) 规则。pprof 保持关闭。

## 商家功能与模板边界

[工作负载模板](../helm/hmdp/templates/workloads.yaml)会把 `components.<组件名>.env` 逐项写入容器环境。通用透传不会替你迁移数据、核验门店授权或验证所有[启动依赖](../../internal/app/trade.go)。以下布尔开关使用字符串 `"true"` 或 `"false"`，修改后确认相关副本都已更新。

| 能力 | 配置位置与限制 |
| --- | --- |
| 核销、开售、退券提醒 | Trade RPC 和 Worker 同步设置 `TRADE_REDEMPTION_ENABLED`、`TRADE_REDEMPTION_SALES`。提醒另需 [033](../../docs/data.md#退券提醒迁移与回退) 和 `TRADE_RESTOCK_ENABLED`，停售也会暂停派发 |
| 评价与看板、低峰实验、活动审批 | 两类 Trade 进程按 [034 至 036](../../docs/data.md#经营看板迁移与回退) 的迁移顺序依次启用 `TRADE_GROWTH_ENABLED`、`TRADE_EXPERIMENT_ENABLED`、`TRADE_CAMPAIGN_ENABLED`。本地规则草案另需 `TRADE_ASSISTANT_ENABLED` |
| 经营简报与自然语言问答 | [Trade RPC](../../app/trade/rpc/analysis.go) 单独读取 `TRADE_MERCHANT_ANALYSIS`，默认关闭。具备经营看板和查账条件后可先用 `local`。问答另需 `deepseek` 模式及 `TRADE_MERCHANT_QA_ENABLED=true`，见[数据边界与停用](../../docs/architecture.md#单店经营分析) |

**模型凭据需要单独配置。** 当前模板没有只给 Trade RPC 注入 `DEEPSEEK_API_KEY` 的专用配置。通用 `env` 会写入明文值，`secrets.names.trade` 又由 RPC 和 Worker 共同通过 `envFrom` 读取。不要将模型密钥放入 values、命令行或共享的 Trade Secret。需要外部模型时，先由部署方提供仅限 Trade RPC 的 Secret 引用与出站访问控制，并核验渲染结果和实际 Pod。缺少这些条件时保持 `local` 或关闭。[模板中的入站策略](../helm/hmdp/templates/access.yaml)不限制外发流量。

**核销试点仅限隔离的模拟环境。** [Chart 默认值](../helm/hmdp/values.yaml)在 Trade RPC 和 Worker 上已启用模拟支付，两个核销开关仍关闭，`admin.voucher` 默认为 `0`。先按[核销迁移与授权](../../docs/data.md#核销迁移与授权)停写、备份和迁移。先更新 Payment，再更新 Trade 和 Gateway，确认 032 前启动的所有 Trade RPC 和 Worker Pod 已替换。仅执行 SQL 或保持原 Pod 模板的 Helm 升级不会刷新启动探测结果。

将 `admin.voucher` 设为授权的券管理员 ID。在 `components.trade-rpc.env` 与 `components.trade-worker.env` 中同步设置[支付与核销开关](../../docs/payments.md#核销试点的支付与停售)，保持微信关闭。先开核销能力，确认旧 Pod 退出、所有副本就绪且消费正常，再开销售。可先在本地渲染隔离环境的非敏感 values，核对两处配置。

```bash
helm template hmdp deploy/helm/hmdp -f "${PILOT_VALUES:?}" |
  grep -E 'name: (TRADE_REDEMPTION_|TRADE_SIMULATED_PAYMENT|TRADE_PAYMENT_CHANNEL)'
```

## 只读查账试点

[Chart](../helm/hmdp/templates/journal.yaml) 已支持独立查账服务，`journalRPC.enabled` 默认 `false`，两个 TLS Secret 名默认空。仅用于分库模拟试点，先完成 Payment 011–013 和 Trade 032。

1. 在同一命名空间预建两个独立 Secret，分别由 `journalRPC.paymentTLSSecret` 和 `journalRPC.tradeTLSSecret` 引用。每个包含专用 `ca.crt`、本端 `tls.crt` 和 `tls.key`。以 release `hmdp` 为例，Payment 服务端证书唯一 DNS SAN 为 `hmdp-pay-journal`，用途 `serverAuth`。Trade 客户端唯一 DNS SAN 为 `hmdp-trade-journal`，用途 `clientAuth`。实际名称按[模板](../helm/hmdp/templates/_journal.tpl)生成。仅对应 RPC 容器只读挂载到 `/etc/hmdp-journal-tls`，Worker 不挂载。禁止把证书或私钥填进 values，禁止复用普通 RPC、运行时、调用凭据、Ingress 或拉镜像的 Secret。
2. 在非敏感试点 values 中设置 `journalRPC.enabled=true`、`networkPolicy.enabled=true`、`wechatpay.enabled=false`、正整数 `admin.voucher`。Trade RPC 和 Worker 的 `env` 均显式指定 `TRADE_REDEMPTION_ENABLED="true"`、`TRADE_SIMULATED_PAYMENT="true"`、`TRADE_PAYMENT_CHANNEL="simulated"` 与相同的 `TRADE_REDEMPTION_SALES`，先设 `"false"`。确认两个领域的运行时 Secret 和调用凭据分离。不得在环境变量或运行时 Secret 中自行注入 `HMDP_JOURNAL_RPC_*`。核对外部 Secret 实际内容，勿向 Trade 授予模拟器令牌。`rpcTransport.paymentClientDNSNames` 只能列独立模拟器身份，排除普通 Trade RPC 与双方查账身份。
3. 从仓库根目录运行 `python3 -B deploy/kubernetes/test_journal_rpc.py` 做离线模板检查。再用 `helm template hmdp deploy/helm/hmdp -f "${PILOT_VALUES:?}"` 核对渲染的 Service、Secret 引用、两个 RPC 的监听与目标及网络规则。Payment 监听 `0.0.0.0:8088`，Trade 连接 `hmdp-pay-journal:8088`。该端口仅通过 ClusterIP 提供，禁止暴露给 Ingress。即使普通 RPC 使用明文，[查账通道](../../docs/payments.md#只读查账通道)仍要求 TLS 1.3 双向认证。
4. 隔离集群试运行时，先核对 Payment 监听，再核对 Trade。查账入站规则仅放行同一命名空间、本 release 的 Trade RPC Pod。核对 CNI 实际执行、出站与 DNS 可达性及其他策略叠加后是否扩大授权。用有试点付款的店主核对[日结](../../docs/payments.md#门店日结)返回 `journalStatus=available`、`complete` 和金额。验证其他 Pod 无法连通，缺证书或错误身份不能查账、普通支付端口不能查账、查账端口不能写支付。若出现越权或不可用，暂停放量，检查端口、选择器、独立信任链和 DNS SAN。停售仍保留查账、核销与两域 Worker，不能降级明文。

缺项或配置不一致时暂停发布。已有试点订单后，故障时只关闭销售并保留兼容版本，先核对在途单和回执。下方通用回滚命令只适用于兼容当前数据与事件的 revision。kind 常规演练不覆盖该试点。

**2026-12-31 查账隔离实测。** 在下述 [kind 固定副本环境](#滚动更新连接预算)中，首轮制证失败。离线复现发现根证书重复声明 `basicConstraints`，OpenSSL 无法验证签发链。改用单一扩展来源，核对根证书仅有一次 `CA:TRUE`，再逐张验证信任链、唯一 DNS SAN 与用途。检查不通过时停止签发和发布。

停售期间从 Trade、Social Pod 进行 16 项检查，结果均符合预期，见本地 `runtime/p11-kind.cXAPJJ/journal-run.N09qfd/journal.log`。两端 DNS 可解析。Payment 普通端口 8080 拒绝 Trade 查账，Social 三次 TCP 对照均连通。对 Payment Pod 地址和 ClusterIP 的 8088 各检查五项。

- Trade 可建立 TCP 连接。缺证书和错误身份分别收到 `CERTIFICATE_REQUIRED`、`BAD_CERTIFICATE`。有效的 Trade 专属身份可用双向 TLS 执行空查账请求，普通查询和四项写操作均被拒绝。
- Social 对两个目标均连续四次观察到 `SYN_SENT`，与丢包相符，无法单独证明由 CNI 策略拦截。换集群后仍须重测。空查账也未验证带交易的日结金额或真实支付渠道。

## 失败处置与回滚

先区分失败阶段。验证失败时检查对应命令，镜像发布失败时对齐全部 digest。部署失败后，先查 `helm history` 和实际工作负载。首次安装失败时 `--atomic` 可能已经删除本次安装，升级失败时可能已自动回退。没有已确认的兼容 revision 时不要盲目再回退。

以下命令需要目标集群权限。先核对上下文和命名空间，检查 Deployment、副本就绪与事件。只有安装了 KEDA 才查询 `scaledobject`。

```bash
kubectl config current-context
helm history hmdp -n "${namespace:?请指定目标命名空间}"
kubectl -n "$namespace" get deployment,hpa
kubectl -n "$namespace" get events --sort-by=.lastTimestamp
```

若仍需人工回退，先暂停新写入或停售，确认目标版本兼容现有表、在途订单、支付和消息协议，保留必要的回调与消费能力。选择已核准的历史版本后再执行。

```bash
helm rollback hmdp "${previous_revision:?请指定兼容版本}" -n "${namespace:?}" --wait --timeout 6m
helm history hmdp -n "$namespace"
kubectl -n "$namespace" get deployment,hpa
```

回退后比对每个 Deployment 的镜像及副本就绪状态，复核 Gateway 读写和各消费组位点。Helm 回退只调整发布对象，数据库维持兼容迁移后的结构。

## 滚动更新连接预算

在仓库根目录使用 Python 3、PyYAML 和本地 Helm（默认 `helm`，可用 `HELM` 指定可执行文件）。[预算工具](connection_budget.py)仅调用 `helm template` 读取渲染结果，不连接集群、数据库或回调服务。`-f` 只传不含敏感信息的本地 values，禁止传入运行时 Secret。`--profile` 默认为 `default`，完全按 Chart 与 `-f` 的值渲染。`scaled` 强制打开 HPA 和 KEDA，`callback` 强制打开支付回调，`scaled-callback` 同时打开三项。显式方案只覆盖对应功能的启用位，即使文件中写了 `false` 也会启用，其他开关、连接池与上限仍按渲染值核算。回调使用离线占位配置，不与查账试点并用。

```bash
python3 -B deploy/kubernetes/test_connection_budget.py
python3 -B deploy/kubernetes/test_worker_prestop.py
python3 -B deploy/kubernetes/connection_budget.py
python3 -B deploy/kubernetes/connection_budget.py -f deploy/kubernetes/stage10-values.yaml
python3 -B deploy/kubernetes/connection_budget.py --profile scaled --instance all=320,10,35
```

- 默认按新旧两版配置相同计算。旧版不同可指定 `--previous-profile`、`--previous-values`。一旦显式指定旧版，旧版独立加载 values，不继承新版 `-f`，未指定旧版 profile 时沿用新版 profile。两次渲染都使用本地 Chart，若旧模板已变化，须另核实际旧版池和副本。
- 每组件按固定副本或 HPA、KEDA 上限计算。新稳态为新副本上限乘新池大小。一次滚更为旧副本上限乘旧池大小，再加上新副本上限与 `maxSurge` 之和乘新池大小。这里假定上上批 Pod 已退出，域与实例映射不变，当前各组件 `maxSurge=1`。等待旧 Pod 退出后再发起下一轮。
- `--instance` 依次填实例的 `max_connections`、管理预留、其他客户端峰值。预留必须为正，其他客户端含监控等。共享实例用 `all`，分实例时每个实例传一组，用逗号列域名，`user`、`shop`、`trade`、`social`、`payment` 各覆盖一次。上例是模拟输入，实例余量为 320 − 10 − 35 − 269 = 6。省略该参数只检查应用配额，**真实实例容量未验**。
- 退出码 0 表示所核项目有余量。应用滚更总量达到或超过 `mysql.connectionBudget`（默认 275），或任一实例扣除管理、其他客户端和该实例各域应用滚更连接后余量 ≤0，退出 1，禁止扩容。Helm 拒绝渲染、配置错误或工具不支持该拓扑时退出 2。先核对渲染和池参数，减少副本上限或核实新增容量后再算。Helm 能渲染也要核对实际余量。
- Redis 按基本池和额外通知池分别汇总，未自动校验 `maxclients`。按实际部署核对同实例合计、其他客户端、Secret 中的覆盖项和每节点连接上限。Sentinel、Cluster 需按节点另算。未取得实例配置、监控或拓扑数据时，不能据离线结果放行扩容。

**隔离环境滚更采样。** `workerPreStopSeconds` 仅接受 0 到 8 的整数。默认 0，Worker 不设退出钩子。若要给旧 Pod 留出采样时间，从首装起就在每轮 Helm 命令中加 `--set workerPreStopSeconds=5`。只在升级时设置对本轮旧 Pod 无效。用 `helm template hmdp deploy/helm/hmdp --set workerPreStopSeconds=5` 确认四个 Worker 的 `preStop` 均执行 `/bin/sleep 5`。请确认自定义镜像包含该程序。Gateway 和 RPC 仍等待 8 秒。启用微信时，配置同样作用于 Payment Worker，独立回调保持原样。

等待时间计入 40 秒退出宽限期。收到 SIGTERM 前旧 Worker 仍可能消费消息并持有连接，新旧副本重叠可能延长。Pod 就绪不能证明 Kafka 分区已交接。下一轮前确认旧 Pod 全部退出、消费组稳定、分区分配完整且积压清零。若有退出钩子失败、强制终止或就绪 Pod 指标缺失，暂停演练，检查事件、退出状态和采样耗时，保留失败记录。恢复默认值也会触发 Worker 滚更。

**2026-12-30 离线结果。** `79fbf97` 加工作区变更，Helm 3.18.6、Python 3.13.11、PyYAML 6.0.3。`runtime/p11-helm.egspB8/` 保存输入校验、`summary.tsv`、`checks.log` 和 `pilot.log`。新版[连接预算回归](test_connection_budget.py) 8 项与[查账模板回归](test_journal_rpc.py) 4 项通过，已核实显式方案可覆盖文件中的关闭值，新旧方案独立取值，并检查了证书挂载与身份隔离。34 个命令行场景退出码均符合预期，18 次为 0、10 次因余量不足为 1、6 次因配置或渲染错误为 2。之前的 `runtime/p11-budget.A7VUkD/` 仅记录旧版工具的六项回归。下表按新旧配置相同计算，Redis 为渲染可见的滚更池总量。

| 配置 | Deployment / HPA / ScaledObject | MySQL 新稳态 | MySQL 滚更 | 应用配额余量 | Redis |
| --- | --- | ---: | ---: | ---: | ---: |
| `default` | 10 / 0 / 0 | 61 | 163 | 112 | 496 |
| `callback` | 11 / 0 / 0 | 63 | 169 | 106 | 496 |
| `scaled` 或本轮 `stage10-values.yaml` | 10 / 6 / 3 | 114 | 269 | 6 | 816 |
| `scaled-callback` | 11 / 6 / 3 | 116 | 275 | 0 | 816 |

- `scaled-callback` 正好用尽配额，退出 1。四组各把配额调到对应滚更总量均退出 1，再降低一个连接均被 Helm 拒绝。`default` 升至 `scaled-callback` 的滚更总量为 220，反向为 218。`scaled` 新增回调为 273，移除回调为 271。旧版 User RPC 上限 4、池大小 6 的场景需 278，超出新配额 3。
- `scaled` 增加 Social Worker 通知池时，Redis 同实例合计从 816 变为 928。模拟共享实例余量 0 和 −1、混合部署有单实例余量 0 均拦截。
- 查账在试点销售开、关时均渲染出内部 `hmdp-pay-journal:8088`，入站规则限定 Trade RPC，模拟器调用令牌只注入 Payment RPC。两种固定副本场景均无 Ingress 或自动创建的 Secret，MySQL 滚更均为 163，启用 HPA 与 KEDA 时为 269。28 组非法查账配置均被拒绝，查账与微信回调同时启用也被拒绝。首次附加清单核查因本地 PyYAML 缺少 `CSafeLoader` 中断，改用 `SafeLoader` 后复核通过。

**2026-12-31 固定副本实测。** 在 Kubernetes 1.33.1 的三节点 kind（1 个控制平面、2 个工作节点）使用源码清单 `4fe42c9b23f2`。核对五域 58 项迁移，构建 10 个应用组件并在每个节点核对 20 个镜像标签。以下仅覆盖 v1、Helm revision 1、停售、固定 15 个应用 Pod。复核同类试点时用 `python3 -B deploy/kubernetes/connection_budget.py -f "${PILOT_VALUES:?}" --instance all=320,10,35`，按实际实例修改输入。

- **容量与假设。** MySQL 8.4.10 单实例实测 `max_connections=320`。管理预留 10、其他客户端上限 35 是演练假设。应用池稳态 61、一次滚更预算 163，按预算剩 112。Redis 8.2.4 一主一从，各节点 `maxclients=10000`。每节点按最坏情况承接全部 496 个池连接并预留 45 个，预算余量 9,459。未实测滚更峰值，不能据此批准扩容。
- **首装窗口漏采。** Helm 在采样起点后 0.83–6.68 秒执行完成。窗口内一次采样尚无应用 Pod，首次采齐 15 个 Pod 已到第 13.83 秒。安装检查因 `helm_window_unobserved` 退出 1。保留该缺口，发布前应让采样覆盖实际启动和副本重叠时段。
- **稳态补测。** 约 26.77 秒内采样 3 次，每次 15 个 Pod 全部就绪，共取得 45/45 份指标，无重启。三次 MySQL 的 `Threads_connected` 与 `Max_used_connections` 均为 26，其中五域账号合计 25。Redis 主从连接总数分别为 18、2，含观测与复制连接，应用分别占 16、0。未见 MySQL 连接上限错误或 Redis 拒连增量。只确认停售稳态，不补填首装数据。

**同日 11:35:15–11:36:07 模拟开售。** v1 切至 revision 2，开售前 Kafka 7 个消费组共 21 个分区已分配且无积压，未注入消息验证投递。开售后 15 个应用 Pod 通过健康检查。**滚更容量未通过验收。** 8 轮采样中 Pod 峰值为 17，重启 0 次，新旧 Trade RPC、Worker 分别在 4 轮、2 轮同时出现。就绪 Pod 的池指标只采到 122/123 份，检查因 `missing_pool_sample` 退出 1。旧 Trade Worker 可能在列出 Pod 与抓取指标之间退出，原因未确定。MySQL 实采连接峰值 23，实例历史高水位 26/320，Redis 主从实采峰值分别为 24、2，未见连接拒绝增量。保留缺口，不能据此批准扩容。该集群未开始五轮故障演练。

本地证据在 `runtime/p11-kind.cXAPJJ/` 的 `fixture-run.qhXowL/audit.log` 与 `app-run.lsPsnu/` 下的 `preflight.log`、`install.samples.json`、`observe.samples.json`、`sales-on.samples.json`。下节的常规演练使用另一套副本与传输配置。

**同日两次独立复测。** 先在 `runtime/p11-kind.sPkQef/` 优先采集旧 Worker，开售通过，但 v1 升 v2 时仍缺旧 Payment Worker 一份指标（134/135）。首轮失败，已回切 v1、核实窗口内唯一的 202 订单和库存，未继续注入。保留该目录的 `evidence/run.log` 和 `capacity-*.jsonl`。

随后在新隔离集群保留相同采样顺序，核实 Alpine 的 `/bin/sleep` 指向可执行的 BusyBox，从首装至停售的五个 revision 均设置 `workerPreStopSeconds=5`。就绪 Pod 池指标采齐 591/591 份。升版和回切各观测到 10/10 个 Deployment 的新旧进程重叠，复核时旧 Pod 已退出，消费组分区重新分配完毕。v1、v2 为同一构建的两组标签，仅验证真实换代和回切流程。详见[固定副本滚更与五轮故障演练](../../docs/performance.md#固定副本滚更与五轮故障演练)。采样可能错过瞬时峰值，管理及其他客户端额度仍为假设，维持固定副本，未放行扩容。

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

并发请求 `/shop-type/list` 可触发 Gateway 和 Shop HPA。保留一个 Gateway Pod，在 Shop 扩缩容前后查看它请求的各 Shop Pod 的 `hmdp_rpc_duration_seconds_count` 和服务的 EndpointSlice。通过 `helm upgrade --set-string image.tag=v2` 切到第二组镜像并持续发送 HTTP 请求和 Kafka 消息，之后回退至上一 Helm revision 并对账。演练数据与结论见 [集群演练](../../docs/performance.md#集群演练)。

## Social Worker 积压观测

仅用于隔离的单 Broker 明文夹具。两个主题和消费组须已由 [Social Worker](../../internal/social/notifications.go) 建立。探针须在能直接访问该 Broker 的环境执行，广播地址和协调器地址必须与参数一致。支持 `127.0.0.1:端口`（1024–65535）和 `kafka.<命名空间>.svc.cluster.local:9092`。不创建主题、不加入消费组、不提交位点。输出含成员地址，只保存在私有目录。

```bash
umask 077
go run ./cmd/message-probe backlog -broker "${BROKER:?}"
```

- 对照 [Helm 配置](../helm/hmdp/values.yaml) 和 [KEDA 模板](../helm/hmdp/templates/autoscaling.yaml)。博客使用 `hmdp.social.blog-published.v1` 和 `hmdp-social-notifications-v1`。普通消息使用 `hmdp.social.messages.v1` 和 `hmdp-social-messages-v1`。默认固定 1 个 Worker，KEDA 关闭。启用后现有 Social 触发器只看博客，配置 3 分区、阈值 25、最多 3 个副本。普通消息积压不进入此触发器。
- 每次读取实际分区。核对两组 `groupState=Stable`，按 `owner` 在 `hosts` 查成员地址，和 Worker Pod IP、节点逐一对应。多成员不能单独证明跨节点。每分区 `lag=end-committed`，`oldestKafkaNs` 为提交位点对应记录的 Kafka 时间，`oldestAgeNs` 为本次采样结束时的队首年龄。位点及时间均为抽样，不代表 Outbox 等待、落库耗时或用户可见时延。
- 退出 0 仍须检查分区。未提交时保留 `committed=-1`、`state=unknown`、`error=uncommitted` 和原始范围，不能按零积压统计。全新空博客只可据 `first=end=0` 确认日志为空。重平衡、成员变化、缺失记录、时间异常、位点越界或负积压均须停止判定，查清原因后重采。不得重置组位点或删记录。
- 仅在合成演练时增加 `-digests`。普通消息待处理区间合计最多 256 条，按分区从提交位点起逐条输出 `SHA256(key + 0x00 + value)` 的十六进制摘要。先核对 Outbox、真实积压、逐条摘要和行锁等待，再撤销阻塞并计时。本次演练要求固定副本在 120 秒内回到基线。核对每分区提交追平、Outbox 清空、接收者和事件一一对应、已读重放不改原记录。超时或对账失败保留现场，保持停售。仅在确认固定副本排空不足且[连接预算](#滚动更新连接预算)有余量后评估消息触发器，按实际可用分区与预算限顶，验证跨节点和退回固定副本。

**2026-12-31 固定单副本实测。** 在同一停售集群使用单 Broker Kafka 4.3.1。首轮构建将模块根目录设成 `TMPDIR`，Go 忽略该目录下的 `go.mod`，未安装探针或注入事件。改用独立临时子目录后通过。两组各 1 个稳定成员，均由同一 Social Worker 持有全部 3 个分区。

- **积压。** 合成消息共提交 102 条，含 3 条重放。预热后每分区已提交至 1，阻塞期间末位点均到 34，每分区积压 33 条，逐条核对 99 份摘要。峰值样本的三个队首年龄分别为 1.564、1.563、1.563 秒。
- **排空。** 从开始撤销行锁计，0.282 秒内确认解锁，0.649 秒内首次观察到三个分区均为 34/34，1.068 秒内核完 99 条唯一记录，1.413 秒内复查仍追平。原 3 条已读保留，96 条未读。时间是观测上界，不能用作用户可见延迟或持续容量承诺。
- **触发器。** 博客三分区始终 `first=end=0`、`committed=-1`，积压状态为 `unknown`。普通消息的每分区 33 条不能套用博客阈值 25。此次满足单副本排空要求，未新增或触发消息 KEDA，未验证跨节点消费和自动扩缩容。

本地证据见 `runtime/p11-backlog.zBPIs5/` 下的 `evidence-62a24e913835899e541ef669.jsonl` 和 `task039-build.fe2txcg0/attempt2-audit.json`。

## 故障恢复演练

[演练入口](../../scripts/recovery-drill.sh) 的 `run_drill` 使用 Bash 和 Python 3 标准库，按顺序编排五轮故障并复验业务证据。现场适配器有权变更发布、暂停指定进程和切换主从，且绑定本次集群与命名空间 UID、镜像、私有 kubeconfig 和撤销记录。为防止在其他环境误用，适配器与现场材料只保存在隔离环境，由负责人逐次审核。仓库提供协议和离线验证器。缺少适配器时 `run` 拒绝执行。禁止用空操作、伪造回复或默认集群替代。

### 离线自检

在仓库根目录、独占压测窗口外执行。使用 [go.mod](../../go.mod) 指定的 Go 工具链并备好模块依赖。以下检查只覆盖探针、入口语法和[合成事件单测](../../scripts/test_recovery_drill.py)，不调用现场适配器。

```bash
go test -count=1 ./cmd/message-probe
bash -n scripts/recovery-drill.sh
python3 -B scripts/test_recovery_drill.py -v
```

逐项核对退出码为 0、Go 输出 `ok`、Python 输出 `OK`。任一步失败先检查工具链、依赖及失败用例，修复后重验，暂停现场注入。

### 隔离环境与运行

先核实交易确认、支付核销和消息投递在目标版本的功能检查结果，三项通过后再独占演练窗口。核对本地 kind 集群、专用命名空间、分库、Redis、Kafka 和模拟支付的归属，检查指标采集、[消费者位点](#social-worker-积压观测)、[连接余量](#滚动更新连接预算)和回退预案。检查适配器及依赖、镜像和部署版本，确认所有用户均为合成身份。

适配器须为本人所有的 `.py` 文件，提供绝对路径，禁止符号链接及多个硬链接。文件不得向组或其他用户开放权限，建议设置为 0600，所属目录须为本人所有且权限 0700。脚本在每次调用前核对适配器 SHA-256，初始文件及其依赖仍须人工审核。

从仓库根目录运行。将 `P11_DRILL_ADAPTER` 指向已审核适配器，按[现场适配器协议](#现场适配器协议-v1)独立核实并设置 `P11_DRILL_ISOLATION`，将 `P11_DRILL_ARCHIVE` 设为本地 `runtime/` 下尚不存在的目录，父目录需已存在。**以下命令会实际注入故障。** `--timeout` 按单次调用计时，默认 900 秒。

```sh
scripts/recovery-drill.sh run \
  --adapter "${P11_DRILL_ADAPTER:?需要已审核的现场适配器}" \
  --isolation "${P11_DRILL_ISOLATION:?需要独立核实的隔离标识}" \
  --archive "${P11_DRILL_ARCHIVE:?需要新归档目录}" --timeout 900
```

### 判定与失败处置

- 仅在退出码为 0 且输出“五轮通过”时记录成功。逐轮保留 `recovery_seconds`、`drain_seconds`、`manual_steps`、积压和对账结果，另存现场原始证据，均不得提交。
- 预检失败时不注入。首个失败轮立即停止后续注入，入口尝试单独调用该轮的 `recover`。即使撤销成功，本次演练仍失败。停止扩容，核查故障是否撤销并按预案回退。
- 撤销未证实、归档不完整或入口被强制终止时，保留现场和操作记录。先人工确认资源归属，再按操作记录撤销遗留故障，复核服务恢复、积压及账目。确认清理完成后再回收演练凭据。任何重跑都要使用新目录，从预检开始。

离线复验已有归档时只需以下命令。它不会启动适配器、访问集群或执行撤销。

```sh
scripts/recovery-drill.sh verify --archive "${P11_DRILL_ARCHIVE:?需要已有归档目录}"
```

### 固定副本现场复核

2026-12-31 12:40:17–12:52:12（上海时间），三节点 kind、源码清单 `4fe42c9b23f2`、15 个固定应用 Pod、合成用户与模拟支付。在停售状态复核查账隔离和单 Worker 的 99 条唯一消息、3 条重放，再开售并封存环境身份。单次五轮及随后离线复验均通过。复现时按以下顺序留证。

1. **滚更。** 开售 v1 升 v2 再回 v1。将窗口请求与前后 Pod 代次、Helm revision 和池采样对应，回切后检查旧副本退出及消费者分配。
2. **Kafka。** 仅暂停独占 Broker 的 JVM，先确认 15 秒自动恢复保护有效。窗口请求前后均观察到 JVM 停止及连接受阻。主动撤销后复核同一 JVM 恢复、连接可用和原消费组重新分配。此次未等到保护超时。
3. **Redis。** 切主和回切前后各做一次落盘检查。每次写入唯一检查点，紧接着在该连接执行 `WAITAOF 1 1 10000`，核对复制位点、角色、ACL 和旧主拒写。新主已提升、Service 仍指向旧主时收到 1 次 503，该请求未落单。更新路由后清除专属旧主的应用长连接，保留复制。自发起 `FAILOVER` 至确认原两个网关都连到当前主，观测上界分别为 7.608 秒、4.427 秒。若网关未恢复，保留待核验状态，先复查角色、路由与连接，禁止重复切主。
4. **模拟支付。** 两次扣款各抑制一次回调，核对未入账、Worker 补查、核销重放、撤单全退及日结。未连接真实支付渠道。
5. **Social。** 驱逐指定 Worker。窗口下单时旧 Pod 正在终止且仍就绪，替代 Pod 尚未就绪。核对新成员接管后重放 3 条已读消息，三分区提交位点均由 34 到 35，保留 3 条已读、96 条未读。未验证全部消费者同时不可用。

五轮共有 34 笔下单请求，33 笔受理并确认，其中 1 笔确认后退款。四个非支付轮各在故障窗口提交 1 笔，撤销后提交 7 笔，再探测最新受理单至 HTTP 200 且为 `confirmed/unpaid`。支付轮从首次模拟扣款算到第二单补查恢复。排空时间包含对账和复采，不代表纯队列等待。

各轮五项积压回到零，Kafka 7 组 21 分区均核对位点。未提交的空分区另验 `first=end=0` 和空读取，不填数值零。停售前后核实订单绑定、网关写入计数不变、队列无积压，再按登记身份回收本轮资源。

保有本机私有归档时，在仓库根目录执行以下只读核验。先看 `evidence/result-review.log` 的脱敏计数，再对照 `evidence/run.log`、`evidence/verify.log` 和 `evidence/after-cleanup.log`。原始归档含合成订单标识，勿公开。缺少归档时无法复验本次结果。

```sh
K=runtime/p11-kind.6sfWYT
(cd "$K" && sha256sum --check --quiet evidence/closed.sha256 evidence/review.sha256) &&
  scripts/recovery-drill.sh verify --archive "$PWD/$K/archive-accept1"
```

### 现场适配器协议 v1

入口用 `python3 -IB` 启动编排器。编排器每次以同一解释器（`sys.executable`）加 `-B -E -s` 和适配器绝对路径启动独立进程。工作目录与 `HOME` 都为适配器目录，仅另传 `PATH=/usr/local/bin:/usr/bin:/bin`、`LANG=C.UTF-8` 和 `KUBECONFIG=/dev/null`。适配器负责使用专用 kubeconfig 和明确的 context，核验集群、命名空间、部署、资源归属、本轮排他锁及业务合成身份。禁止默认上下文、复用真实用户、向外发送数据或追加自由参数。

一次从标准输入读取一个 UTF-8 JSON 对象，标准输出只写一个不超过 1 MiB 的 JSON 对象。标准错误丢弃。不得输出原始异常、凭据、券码、环境和自由文本。所有请求恰含以下五项。

- `action` 为 `preflight`、`round` 或 `recover`。
- `isolation` 匹配 `p11-[a-z0-9]{6,32}`，由操作人独立指定。
- `run_id` 为本次连续五轮的同一组 32 位小写十六进制字符。
- `scenario` 在预检时为 null，其他时候按下表取值。
- `deadline_at` 为本次调用截止的 Unix 秒，按原数值和类型回显。单次限时 1–3600 秒。提前给撤销、采样与返回预留时间。

所有回复原样回显五项，加布尔 `ok` 和下列对应字段，禁用其他字段。成功需要退出码 0 和 `ok=true`。失败尽量提供完整脱敏回复，也可仅在五项外加 `ok=false, restored=<布尔值>`。有效非零回复同样留档。

- `preflight` 应只读检查所有前置，附 `isolated=true, ready=true, context="kind-"+isolation, namespace="hmdp-"+isolation`。
- `round` 在同进程内按 `try/finally` 完成注入、撤销与恢复检查，先落本地持久操作记录。附 `restored` 布尔值、`manual_steps`、`effect`、`baseline`、`final`、`business` 及下述六个时间。只有确认撤销并恢复后才可置 `restored=true`。
- `recover` 仅另附 `restored` 布尔值。核验本次 run_id、场景和环境所有权后，检查状态并幂等撤销遗留故障，禁止重做注入。失败、异常或中断后仅执行本轮恢复，即使撤销成功也不续跑。适配器须处理 SIGINT，尽量于 60 秒宽限期内结束清理。

| scenario | effect | 现场保留的依据 |
| --- | --- | --- |
| rollout | rollout_revision_changed | 版本切换、Pod 代次和就绪检查 |
| kafka | kafka_blocked | 目标连接实测受阻和撤销后连通 |
| redis | redis_promoted | 主节点身份及角色切换 |
| payment | callback_suppressed | 两次扣款后回调未入账，随后补查 |
| social | worker_restarted | 消息 Worker 重启及重新消费 |

六个时间均为本次调用内的 Unix 秒，不可倒退，且 `injected_at < recovered_at`。依次记录 `baseline_at`、`injected_at`、`effect_at`、`revoked_at`、`recovered_at`、`drained_at`，对应注入前采样、开始注入、实测生效、解除故障、服务恢复、恢复后复核积压回落。保留观察原始证据。恢复时长从注入算起，排空时长从服务恢复算起。

非支付轮至少一笔请求满足 `injected_at <= started_at <= finished_at <= revoked_at`，并取得 HTTP 202 或 400–599 的完整响应。`no_ready_gateway` 和 `transport_error` 不能证明请求送达。撤销后用已受理订单执行成功的 `probe`，再记 `recovered_at`。支付轮依次以首笔 `suppressed.injected_at`、首笔 `suppressed.at`、第二笔 `suppressed.at`、第二笔 `recovered.recovered_at` 作为中间四个时间点。回调为一次性丢弃。

`baseline` 和 `final` 两个对象各含同一组非负整数 `kafka_lag trade_pending payment_pending social_pending redis_pending`。每项终值须分别不高于基线。预检时明确现场 7 个消费组及其主题，逐分区核对位点并保留原始证据。编排器只比较汇总值，Social 探针只覆盖其中两组。空主题需验证起止均为零，未提交位点不能当成零积压。未知、过期或采样不全必须失败。

`manual_steps` 是字符串数组。仅记实际人工操作，无则为空，值限 `stop_sales drain rollback restore_kafka redis_failback restore_worker verify_ownership verify_ledger verify_inventory operator_required`，最后一项会阻止通过。

### 业务证据和复验

五轮使用同一份 `start.manifest`，每轮新建不同店、券和本地合成用户，订单号不得跨轮复用。非支付轮 8–20 人，支付轮 2 人。每轮库存等于人数，按 0 起始的连续 `index` 对应连续用户 ID。退出业务上下文并确认清理后，从本轮 `summary.file` 对应的私有 JSONL 中按原顺序读取以下事件，原字段不改写，组成 `business` 数组。每行必须包含 `event` 和 `at`，首行为 `start`，最后两行依次为 `summary`、`sessions_removed`。其余字段见[验证器](../../scripts/recovery_drill.py)的 `EVENTS` 与 `check_event`。调试事件和其他文件禁止混入。

```text
start sale submit_start submit probe db_confirmed inventory order
suppressed recovered posting receipt daily summary sessions_removed
```

公共入口逐笔核对下单索引、券和用户、HTTP 202 与实际订单、确认见证、取消补偿、库存和支付流水，按上海时区复算日结。确认数包含确认后正常取消，库存只对当前有效确认。非支付轮的 `pending_timeout` 取消必须为 `unpaid`，没有确认见证或确认痕迹，并且已同步释放。

支付轮两单扣款前均须成功探测订单，回调丢弃后核实 `pending` 且流水数为 0。补查后首单核销并重放，第二单取消并全退。复核两笔扣款、一笔退款和一张核销回执，按发生日对账。

传输错误或 5xx 后实际落库单列响应丢失。202 缺单时，已有确认见证的列为已确认丢失。未见确认且 Redis 仍有同对预占的列为未决，缺少预占的单列受理预占丢失。三类均阻止通过。重复核销、资金差异和未解释差异也必须为零。Redis 逐对身份以现场私有核验和 `summary` 为准，离线端仅能独立复核库存计数和逐单见证。

归档中的 `drill.jsonl` 按头部、各次请求和结果顺序保存。`verify` 只验证所交证据的一致性、顺序和门槛，不能独立证明现场真实性、原始证据完整性或归档未被篡改。须人工对照现场操作记录、原始采样、逐单流水和版本。复验完整五轮通过才输出“归档复验通过，仅核对所交证据”并退出 0。失败归档可复核成功前缀、首个失败轮和其撤销结果，复验仍非零，不得拼接后续轮次。
