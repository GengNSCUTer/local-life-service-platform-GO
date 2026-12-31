# 服务边界与开发验证

从 [HTTP 合约](../app/gateway/api/gateway.api) 找到路由，再按 Handler、RPC Logic、领域用例的顺序阅读。Gateway 校验 Redis 会话，把本人 ID 放进受信的 RPC 元数据。对外接口可使用 Bearer Token。本人资料由 User 实时读取，旧会话中的昵称可能已经过期。

| 领域 | 同步请求 | 后台任务 |
| --- | --- | --- |
| [User](../internal/user) | 验证码原子消费、登录、签到、公开资料 | 投递资料变更 |
| [Shop](../internal/shop) | 分类、详情、GEO 检索、店铺维护、每日 UV | 写入后失效缓存并维护 GEO 版本 |
| [Trade](../internal/seckill) | 创建券时校验店铺，预占、查单、取消、发起付款、[单店付费券核销](orders.md#单店付费券核销)、店员管理、[日结](payments.md#门店日结)和[活动审批](orders.md#店主预览与发布活动) | 确认订单、库存补偿、处理支付结果与发放权益 |
| [Social](../internal/social) | 发帖校验店铺，关注校验用户，读取 Feed 和[消息中心](social.md) | 消费资料、分发 Feed 与互动消息、更新计数和榜单。[特别关注分片](social.md#特别关注消息分片)仅限独立 Worker 试验，默认关闭 |
| [Payment](../internal/payment) | 内部支付与退款 RPC、[只读查账](payments.md#只读查账通道)、独立渠道回调 | 渠道查单、关单、退款和交易结果投递 |

## 运行方式

共享库启动见 [快速启动](../README.md)。分进程时分别运行 `go run ./cmd/api` 和 `go run ./cmd/worker`，确保两端加载同一份环境。API 默认监听 8080，Worker 健康端口为 8081。

微服务开发配置见 [Gateway YAML](../app/gateway/api/etc/gateway-api.yaml)。Gateway 监听 18888，直连 User 18081、Trade 18084 和 Social 18086，通过本机 etcd 2379 订阅 Shop。集群按 [Helm 模板](../deploy/helm/hmdp/templates) 使用服务 DNS。分库前先阅读 [数据切换步骤](data.md)。共享库 API 与 Worker 不启用核销，也不依赖核销表。试点通过 Gateway 调用 Trade RPC，Shop 校验门店，Trade 和 Payment 以消息传递[模拟付款结果](payments.md#核销试点的支付与停售)。

隔离开发实例可按下面的示例配置 Gateway 会话权限。ACL 命令会重置同名用户。RPC 和 Gateway 使用同一个调用凭据。

```bash
export HMDP_USER_RPC_CALLER_TOKEN="$(openssl rand -hex 32)"
export HMDP_GATEWAY_REDIS_PASSWORD="$(openssl rand -hex 24)"
REDISCLI_AUTH="$REDIS_PASSWORD" redis-cli -p 26379 ACL SETUSER hmdp-gateway reset on \
  ">$HMDP_GATEWAY_REDIS_PASSWORD" '+hello' '+client|setinfo' '+ping' \
  '(~login:token:* +eval +evalsha +hget +hmget +pttl +pexpire)' \
  '(~traffic:limit:auth_code_ip:* +eval +evalsha +get +incr +ttl +expire)'
```

## 生成与验证

生成器版本由 [生成脚本](../scripts/generate-microservices.sh) 校验。修改 API 或 proto 后运行脚本生成代码，再执行以下检查。

```bash
bash scripts/generate-microservices.sh --check
go test ./...
go vet ./...
```

隔离联调使用 Bash、Python 3、JDK 和本机安装的中间件。将 MYSQL_BIN_DIR、REDIS_BIN_DIR、KAFKA_BIN_DIR、ETCD_BIN_DIR 指向各自包含可执行文件的目录。脚本打印临时结果目录，成功时退出码为 0。

```bash
scripts/user-gateway-smoke.sh
scripts/stage7-local.sh microservices-db
SOCIAL_HOT_RPC=1 SOCIAL_HOT_WORKLOAD=smoke SOCIAL_HOT_BLOGS=5000 SOCIAL_HOT_COMMENTS=1000 scripts/stage7-local.sh social-hot
```

### 本地核销联调

在隔离开发机的干净环境中准备 Bash、GNU date、Python 3、OpenSSL、curl、JDK、[项目所需的 Go](../go.mod) 和支持 `-race` 的 C 编译器。导出 `MYSQL_BIN_DIR`（MySQL 8 服务端和客户端）、`KAFKA_BIN_DIR`、`ETCD_BIN_DIR`（须同时包含 `etcd` 和 `etcdctl`）。`REDIS_BIN_DIR` 默认 `/usr/bin`，须支持 Redis Cluster。使用可写的本地临时目录，保留足够的构建和中间件空间。不要加载真实服务配置或启用 Shell 跟踪。

[核销脚本](../scripts/redemption-integration.sh)启动本机临时数据库、Redis 和 etcd，支付使用模拟渠道。Shop RPC 必须向本机 etcd 注册，客户端和节点通信端口分别为 `STAGE7_BASE_PORT + 22`、`+ 23`。脚本核对注册地址后，Trade 直连回环地址上的 Shop。Shop 使用独立账号 `p3shop_reader`，只有 `p3shop.tb_shop` 的查询权限。

在项目根目录运行完整核销和支付回归。

```bash
HMDP_REDEMPTION_TEST=1 HMDP_PAYMENT_EXPIRY_TEST=1 HMDP_PAYMENT_ATTEMPTS_TEST=1 \
HMDP_PAYMENT_PROVIDER_TEST=1 HMDP_PAYMENT_ACCOUNTING_TEST=1 HMDP_PAYMENT_DELIVERY_TEST=1 \
scripts/stage7-local.sh payment
```

直接运行 `scripts/stage7-local.sh payment` 只做基础支付回归。`HMDP_REDEMPTION_TEST` 默认关闭，仅支持 `payment`。单独设为 `1` 会增加五个 Go 包串行 `-race` 和核销联调，自动准备支付渠道、对账和消息投递测试库。上面的完整命令还覆盖付款期限、多次付款尝试以及退款失败转人工、重启和重放审计。`HMDP_PAYMENT_ATTEMPTS_TEST=1` 要求同时开启 `HMDP_PAYMENT_EXPIRY_TEST=1`。

五包测试覆盖旧库、部分迁移、百次并发扫码、取消竞态及支付策略。旧券支付回归后，[核销联调](../tests/contract/redemption_test.go)用预置会话和授权经过 Gateway、Shop、Trade、Payment 和两域 Worker，以两笔模拟扣款检查一次核销、同号重试、错店与撤权、未用券取消重试只全退一次及库存。百次并发属于领域测试。Redis Cluster 短测仅检查功能，此流程不覆盖集群发布、真实渠道或日结。

成功时脚本退出码应为 0，输出 `PASS: TEST-003 race suite, five packages and no skipped tests`。在脚本打印的目录核对 `payment-acceptance.log` 与 `redemption-acceptance.log` 分别有 `TestStage08PaymentSaga`、`TestRedemptionSaga` 通过，两个 `*-inventory-audit.json` 均为 `consistent`，试点确认 1 单且 MySQL 和 Redis 各余 1 份。端口冲突时换空闲的 `STAGE7_BASE_PORT`（默认 29840，范围 1024–55525），同时留出偏移 0–13、17–24 和 10008–10010。出现失败或 `SKIP` 时检查 `redemption-integration.log` 中的用例、依赖与迁移完整性，修复后在新临时目录重跑。只归档脱敏报告和审计结果。

2026-12-30 在 `79fbf97` 加本轮工作区变更上使用 Go 1.27.1、MySQL 8.0.33 和 Redis 7.2.11，以上六开关命令退出码为 0。五包竞态测试、付款时限测试和两项契约均无跳过。两份库存审计结果如下。

| 本地场景 | 总库存 | 确认订单 | MySQL 余量 | Redis 余量 | 审计 |
|---|---:|---:|---:|---:|---|
| 旧券支付回归 | 11 | 3 | 8 | 8 | `consistent` |
| 单店核销试点 | 2 | 1 | 1 | 1 | `consistent` |

上述结果只覆盖本地模拟。全仓测试最初跳过 54 项，隔离联调补验 39 项。Social 的 12 项、Shop 的 2 项和 User 的 1 项仍需各自的专用环境。早期失败轮次仅保留脱敏诊断，单凭异常分类无法确认每条日志的成因。

### 本地日结与停售演练

沿用[本地核销联调](#本地核销联调)的工具、目录和空闲端口，另需 Linux 可读的 `/proc/net/tcp` 和本次子进程的 `/proc/<pid>/fd`、MySQL 8 同套 `mysqldump`、支持 `-addext` 的 OpenSSL、GNU realpath 和 stat。确保 JDK 的 `java` 可用、`ETCD_BIN_DIR` 同时提供 etcd 与 etcdctl。预先备好本机 Go 工具链和模块缓存，脚本使用 `GOTOOLCHAIN=local` 与 `GOPROXY=off`。除普通 Payment RPC 的基准端口偏移 18 外，另留偏移 25 给只读查账端口。设置可写且路径较短的 `STAGE7_RUNTIME_DIR`，默认在仓库 `runtime` 下。从项目根目录运行以下命令。

```bash
bash scripts/redemption-smoke.sh
```

[入口脚本](../scripts/redemption-smoke.sh)仅保留工具链、路径和本地夹具等环境变量，自动开启上面的六项回归和 `HMDP_DAILY_DEMO=1`。它在临时分库从 Payment 010、Trade 031 起步，停写备份，分别恢复比对行数，按[迁移顺序](data.md#核销迁移与授权)升级，生成短期查账证书，跑完旧券支付和核销回归，再依次执行[五项契约](../tests/contract/redemption_daily_test.go)。直接运行上一节命令不含这五项。

| 用例 | 操作和预期 |
| --- | --- |
| `TestRedemptionDaily` | 核对授权、撤权与重放，模拟跨日漏回调后补查，注入迟到、缺失、金额差异和冲正，恢复后重算 |
| `TestRedemptionDailyUnavailable` | 停止同时拥有普通和查账端口的 Payment RPC，保持两个 Worker 运行，检查账务不可用时现金汇总为 `null` |
| `TestRedemptionDailyPending` | 恢复 Payment RPC，确认两域与订单队列排空后暂停 Payment Worker，在仍可售时取消一单，只留这一笔已发布的退款待消费 |
| `TestRedemptionDailyRollback` | 仅关 `TRADE_REDEMPTION_SALES`，重启 Trade RPC、Trade Worker 和 Gateway。新抢券被拒，仍能取码、核销、同号找回回执和查账，退款仍在途 |
| `TestRedemptionDailyRestored` | 恢复 Payment Worker，原退款只全退一次。复核旧券购买、付款、取消、原回执和日结，再次排空 |

暂停 Worker 仅用于本地故障注入。正常[停售](payments.md#核销试点的支付与停售)保留消费和补偿。成功要求退出码为 0，末尾出现 `PASS: TEST-004 simulated daily reconciliation, outage, sales rollback and legacy payments`。检查脚本打印目录中的 `daily-migration.log`、五项 `daily-*.log` 和 `daily-retained.tsv`。两次试点合计预期 4 笔扣款 6,200 分、2 笔退款 3,100 分、2 张回执。`daily-closed-inventory-audit.json` 和 `daily-legacy-inventory-audit.json` 应为 `consistent`，分别确认 1 单余 2 份、确认 3 单余 8 份。

失败或跳过时按日志定位步骤。监听检查失败时核实端口归属和 `/proc` 权限，排空失败时核对未决退款、消息与库存补偿，勿跳过断言。修复后换空闲端口和新临时目录从头运行。临时备份、证书和中间状态在退出时清理，只保留脱敏证据。演练仅用本机模拟渠道，不覆盖真实资金或 Kubernetes 发布。

#### 2026 年 12 月 30 日验收结果

**TEST-004 通过本地模拟验收。** 在 `79fbf97` 加工作区变更的隔离副本上运行，源码清单摘要 `7c06a8fe2ac2`，Linux amd64、Go 1.27.1、`GOMAXPROCS=10`。正式轮 `runtime/p4-verify.HxbWFs/run-20261230-145659-e22c_19b` 使用基准端口 20320。两库备份分别恢复后表名和行数相符，增量迁移保留旧行。日结脚本运行 497.4 秒，含回归共通过 74 个顶层测试，无失败或跳过，上述五项契约全部通过。[库存偏斜测试](performance.md#2026-年-12-月-30-日库存桶偏斜回归)保留了前两轮超时记录。

按上海时间汇总两张试点券，单位为分。模拟漏回调时仅把一笔 1,750 分的渠道扣款时间设为前一日最后一毫秒，由 Worker 主动查单补记。这里的跨日来自夹具调时。

| 日期 | 按发生日实收 | 按入账日实收 | 成功退款 | 核销 |
| --- | --- | --- | --- | --- |
| 12 月 29 日 | 1 笔 1,750 | 0 | 0 | 0 |
| 12 月 30 日 | 3 笔 4,450 | 4 笔 6,200 | 2 笔 3,100 | 2 笔 3,100 |

流水与业务凭证借方合计相符，保留 2 张回执、2 份已核销权益、2 份作废权益和 3 条授权审计。停售前后核对到同一笔待退款，恢复后只退一次，两域与订单队列再次排空。5 份库存审计均为 `consistent`，日结券停售前确认 2 单余 1 份，最终确认 1 单余 2 份。旧券最终确认 3 单余 8 份。退出后临时目录已清理，未留监听端口或进程组。

同一副本通过生成与差异检查、`go vet ./...`、Gateway 和分库联调。`go test ./...` 首次通过 96 项、跳过 66 项，后续夹具按测试名补验 51 项。Social 12 项、Shop 2 项、User 1 项仍待专用环境。日志保留了拒绝、连接失败及故障注入等分类，无法逐条归因。该轮仅验证本地模拟，未验证真实资金或正式集群。

### 本地退券提醒联调

先按[本地核销联调](#本地核销联调)准备隔离环境、二进制和空闲端口。`HMDP_RESTOCK_TEST` 默认关闭，仅用于 `payment` 模式，要求同时打开其余六个测试开关，与 `HMDP_DAILY_DEMO=1` 分开运行。

```bash
HMDP_RESTOCK_TEST=1 HMDP_REDEMPTION_TEST=1 HMDP_PAYMENT_EXPIRY_TEST=1 \
HMDP_PAYMENT_ATTEMPTS_TEST=1 HMDP_PAYMENT_ACCOUNTING_TEST=1 \
HMDP_PAYMENT_DELIVERY_TEST=1 HMDP_PAYMENT_PROVIDER_TEST=1 scripts/stage7-local.sh payment
```

要求退出码为 0，五包竞态测试和三个契约都无失败或跳过。检查 `redemption-integration.log` 中 `TestRestockClusterRecovery`、`TestRestockClusterDispatchAndClick`、`TestRestockClusterDisabledAndPending`、`TestRestockClusterPendingProgress`、`TestRestockRepairCluster` 均通过，再核对 `restock-acceptance.log` 中 [TestRestockSaga](../tests/contract/restock_test.go) 和三份库存审计。若缺项，先核对 033、开关、Cluster 槽位和端口归属。若库存不一致或补偿未清，保留脱敏审计，按[退券提醒迁移与回退](data.md#退券提醒迁移与回退)检查补偿与派发，再换全新临时目录重跑。

**2026-12-30，TEST-005 本地通过。** `79fbf97` 加工作区变更的隔离副本，清单摘要 `029619f44975bffa`，Linux amd64、Go 1.27.1、`GOMAXPROCS=10`。正式轮 `runtime/p5-verify.nKVIm2/run-20261230-151235-pcciquiw` 依次完成生成、生成差异检查、全仓测试、vet、Gateway、分库和退券联调，七步退出码均为 0。末步用基准端口 17840，耗时 462.8 秒，88 项顶层测试通过，失败和跳过均为 0。包括 2 项付款期限测试、五包 `-race` 的 83 项（另有 64 项子测试）和 3 项 HTTP 契约。

- 上述五项 Cluster 用例在隔离的三主节点上运行，槽位为 0–5460、5461–10922、10923–16383。覆盖 Redis 补偿成功后 MySQL 回滚、重放、派发中断、限频、旧版本隔离、待办推进与手工修复。
- HTTP 契约在有认证的独立单机 Redis 上使用 V2 逻辑分片。试点券售罄后重复订阅、退订和重订，原买家重复取消，仅产生一条事件、一条提醒和一次首次点击记录。退订者无新提醒，点击未占货或改变支付。按总库存、确认订单、剩余库存统计，支付为 11、3、8，核销为 2、1、1，提醒为 1、0、1。三份审计均为 `consistent`，MySQL 与 Redis 余量相符，`pendingResolutions=0`。

全仓首次通过 114 项、跳过 72 项，后续按测试名补验 52 项。其余 20 项包括独立[日结演练](#本地日结与停售演练)的 5 项和 Social 12 项、Shop 2 项、User 1 项。未验证 Cluster 上的 HTTP 全链路、正式部署或真实支付。尚无连续两周的提醒点击数据，未启用候补占库存。

### 本地附近券联调

[附近券接口与下单约束](orders.md#附近可用券)需分库试点。先在所有 Shop RPC、Trade RPC 和相关 Worker 部署兼容版本，核对[模拟支付与试点销售配置](payments.md#核销试点的支付与停售)和 Trade、Redis 时钟，再更新 Gateway，最后放行新路径。Shop 各副本共用 GEO 缓存和 `shop:nearby:cursor:*` 的读写权限。新入口沿用现有表，无需专用迁移。若已启用提醒，保留 [033 和整套提醒配置](data.md#退券提醒迁移与回退)。回退查询先撤 Gateway 新路径，保留旧的 5 公里门店查询及已受理订单的处理能力。无需关闭销售或清空 Redis。

在隔离的 Linux 开发机准备可读的 `/proc`、Bash、GNU 工具、OpenSSL、Python 3、本地 Go 工具链、已缓存的模块及支持 `-race` 的 C 编译器。按[本地核销联调](#本地核销联调)设置 MySQL 8、Redis 和 etcd 二进制目录。基准端口 `STAGE7_BASE_PORT` 默认 29840，须在 1024–55525，留出偏移 0–12 和 10008–10010。在仓库根目录运行 `bash scripts/stage7-local.sh nearby`。

[夹具](../scripts/nearby-fixture.sh)离线构建，先用独立单机 Redis 和临时三主节点 Cluster 做指定竞态测试，停止 Cluster 后再用单机 Redis、只读数据库账号和本机 Shop、Trade、Gateway 做[查询联调](../scripts/nearby-smoke.sh)。不启动 Kafka、Payment 或 Worker。成功要求退出码为 0、末段输出 `PASS TEST-006`、`integration.log` 指定测试无跳过，`contract.jsonl` 显示第 2 页为空、共 91 页、核对 900 家距离、改条件 400、索引换版 409、重查 200。失败时先检查监听归属、离线依赖和 Redis 权限，再核对 `catalog-search.tsv`、`pagination.jsonl` 与契约差异，保留脱敏结果后换隔离目录重跑。

**2026-12-30，TEST-006 本地通过。** 生成、生成差异检查、全仓测试、vet、Gateway、分库与附近券联调七步退出码均为 0。末步耗时 198.5 秒，Shop、Trade 秒杀与 User 三包指定的 14 项竞态测试全部通过，无跳过，含 Cluster 库存和四项退券提醒回归。HTTP 查询在单机 Redis 上完成。[分页与检索召回、三轮延迟及两次未通过的采样](performance.md#2026-年-12-月-30-日附近可用券与检索召回)单独列出。全仓测试首次通过 133 项、跳过 79 项，本轮后续按测试名补验 24 项，余 55 项未覆盖。未验证正式集群发布或真实支付。

### 本地评价与经营看板联调

按[日结与停售演练](#本地日结与停售演练)准备本地工具、隔离目录与端口。`HMDP_GROWTH_TEST` 默认关闭。用以下命令在日结流程中附加 [Trade 033、034 迁移](data.md#经营看板迁移与回退)和[四项看板契约](../tests/contract/growth_test.go)，与退券提醒联调分开运行。

```bash
HMDP_GROWTH_TEST=1 STAGE7_BASE_PORT=19400 bash scripts/redemption-smoke.sh
```

预期退出码 0，出现 `PASS: TEST-008` 和 `PASS: TEST-004`。核对 `TestGrowthOpen`、`TestGrowthUnavailable`、`TestGrowthPending`、`TestGrowthRestored` 依次通过。覆盖[买家曝光与评价](orders.md#曝光与核销后评价)重放、未核销及他人订单拒绝、店主越权、封账缺失或数量不符、查账中断、退款跨停售、恢复后退款和内部业务冲销。出现失败或跳过，依次检查 `daily-migration.log`、`growth-*.log`、`growth-retained.tsv` 和只含汇总的 `growth-dashboard.json`（权限 0600）。核对依据见[经营看板口径](payments.md#经营看板口径)。查清迁移、授权或事件缺口后换临时目录重跑，不导出会话、凭据、评价或原单明细。

**2026-12-30，TEST-008 本地模拟通过。** `79fbf97` 加工作区变更，清单摘要 `b7a140671c4707f4`，Linux amd64、Go 1.27.1、`GOMAXPROCS=10`。记录在 `runtime/p8-verify.lWdQ3E/run-20261230-160501-gz7q9eko`。生成、差异检查、全仓测试、vet、Gateway、分库和带看板的日结七步均退出 0。末步 550.5 秒，123 项顶层测试通过，无失败或跳过，5 份库存审计均为 `consistent`。全仓首次通过 149 项、跳过 86 项，后续按名补验 69 项，本轮未覆盖 17 项。临时目录已清理，无遗留监听。

| 上海营业日与口径 | 分母人数 | 实收（分） | 成功退款（分） | 净额（分） |
| --- | ---: | ---: | ---: | ---: |
| 12 月 29 日，按发生日 | `null` | 1,750 | 0 | 1,750 |
| 12 月 30 日，按发生日 | 2 | 4,450 | 3,100 | 1,350 |
| 12 月 30 日，按原订单创建日 | 2 | 6,200 | 3,100 | 3,100 |

跨日来自夹具将一笔模拟扣款的发生时间调至前一日。29 日观测曝光 0 条，未封账，分母未知。30 日封账覆盖 3 条曝光、2 人，4 笔领取、2 人。两天按发生日合计净额 3,100 分，与 30 日原订单归因一致，两种口径不能相加。2 笔核销共 3,100 分，其中 1 笔 1,750 分随后业务冲销，净核销 1 笔，未产生额外退款或资金冲正。2 条评价中同一条先售后再冲销，剩 1 条有效五星，均分 5。无真实店主访谈、POS、资金或集群验证。

### 本地低峰实验联调

按[评价与看板联调](#本地评价与经营看板联调)准备隔离分库、工具、空闲端口和本地模拟支付环境。`HMDP_EXPERIMENT_TEST` 默认关闭，需同时启用 `HMDP_GROWTH_TEST`，与提醒演练分开运行。在仓库根目录执行以下命令。

```bash
HMDP_GROWTH_TEST=1 HMDP_EXPERIMENT_TEST=1 STAGE7_BASE_PORT=17640 bash scripts/redemption-smoke.sh
```

[联调脚本](../scripts/experiment-smoke.sh)先在 034 验证关闭实验时领取和优惠提交均返回 503，跑完日结与看板，停售排空后[恢复副本并升级 035](data.md#低峰实验迁移与回退)。再用独立的模拟店 9 跑[购买、停售、预占和补偿契约](../tests/contract/experiment_test.go)。预期退出 0，见 `PASS: TEST-009`，无实验跳过。失败时先看 `daily-migration.log` 和 `experiment-*.log`，核对旧表行数、实验预算、绑定、支付状态和两份实验库存审计。发现差异先保持停售，查清原因后换隔离目录重跑。禁止导出会话、资格、核销码或逐单信息。

**2026-12-30，TEST-009 本地模拟通过。** [首次失败与同源码重跑](performance.md#2026-年-12-月-30-日低峰实验联调重跑)分别保留。正式轮由含 16 笔旧订单、17 次付款尝试、4 份权益、2 张核销回执和 2 条评价的 034 升级。旧单状态、归属、当前付款不变，新价格列为空。实验集成测试通过 24 项，包括独立 Redis Cluster V2、V3 竞态子用例。HTTP 模拟结果与店 1 的看板样本及旧单分开。

| 证据 | 模拟店 9 结果，金额单位分 |
| --- | --- |
| 契约断言，资格与确认 | 入组 237 人。实验组 61 人并发领资格，60 人成功，1 人额度用尽。对照与实验组的确认领取人数为 1、2，净核销人数为 0、1。 |
| 契约断言，付款与核销 | 三笔确认后把券价从 1,800 改为 2,300，模拟扣款仍为 1,800、1,300、1,300，合计 4,400。原价单已付未用，一笔优惠单核销，另一笔全退 1,300。净现金 3,100，有效核销实收 1,300、补贴 500。 |
| 数据库脱敏汇总 `experiment-retained.tsv` | 预留 60 份共 30,000，优惠绑定 2 笔共减 1,000，期末已付 2 笔共 3,100，已退 1 笔 1,300，补偿 1 笔。未保留逐单证据。 |
| 预占与库存 | 停售时有效资格不能新购。恢复销售、停 Trade Worker 预占后，夹具主动提前截止领取，再起 Worker 核对 Redis 补偿与数据库处理结果。购买后和补偿后均为总量 5、确认 2、MySQL 与 Redis 各余 3。 |

`experiment-evidence.json` 分列契约断言和持久化汇总。观察窗尚未结束，库存与曝光覆盖未知，[实验报告](data.md#低峰实验报告)返回 `observation_open`、`inventory_unknown`、`exposure_unknown`，没有估计、区间或单位成本。只验证模拟路径和统计规则，未验证真实用户收益、真实支付渠道或集群发布。

### 本地活动审批与助手联调

[普通表单](orders.md#店主预览与发布活动)不依赖助手、看板或历史实验。完成[分库 036 与可信策略配置](data.md#活动审批迁移与回退)后，仅在隔离试验中临时设 `TRADE_ASSISTANT_ENABLED=true` 并重启 Trade RPC 和 Worker 以验证草案。`TRADE_CAMPAIGN_ENABLED=true` 是前置条件。关闭助手后 `/draft` 返回 503，普通规则、预览和发布仍可用。未通过真人对照前保持助手关闭。

**草案边界。** [Trade](../internal/seckill/assistant.go)从会话绑定当前店主与授权版本，读出本店策略。助手只按 `GetMetrics → GetRules → DraftCampaign` 的顺序操作。`diagnosis` 标出门店、实验、规则版本、日期、来源、观察窗、截止时间和样本。先核目标券当前可售及历史库存干扰，再核[看板发生日](payments.md#经营看板口径)的支付差异、资金冲正、日终后曝光封账、缺数与净核销，最后核[同店参考实验](data.md#低峰实验报告)的分组、样本和区间。无可用库存、仅有浏览、净核销不为正或低峰与全天未同时证明增长等情形会列出原因。诊断已阻断时仅执行前两步，返回 `evidence_blocked` 和空表单。当前售罄与参考实验曾受库存影响分别判断。

[本地建议逻辑](../internal/growth/assistant.go)使用确定性的 `LocalAdvisor`，不连外部模型。只传净核销、两组人数、每组下限和两项增量是否获支持，不传身份、凭据、原始单据、商品名或评论。建议仅能选择预填或转人工，无法执行 SQL、选择工具、改参数或发布。草案总预算 6 秒，建议调用至多 3 秒，每进程 4 个槽位，给权限复核留 1 秒。不持有交易连接等待建议。预算不足或超时返回 `model_timeout`，无可用槽或调用失败返回 `model_unavailable`，未知建议返回 `model_rejected`，明确转人工为 `manual`。返回预填前复核授权、规则和目标券，停售或无库存则撤掉预填。下单、支付、核销与发布均不调用建议逻辑。

**复验。** 沿用[本地低峰实验联调](#本地低峰实验联调)所列的 Linux 工具、短路径、隔离端口和本地模拟环境。另开启默认关闭的 `HMDP_CAMPAIGN_TEST`，从仓库根目录运行，勿接入外部服务。

```bash
HMDP_GROWTH_TEST=1 HMDP_EXPERIMENT_TEST=1 HMDP_CAMPAIGN_TEST=1 STAGE7_BASE_PORT=17600 bash scripts/redemption-smoke.sh
```

[夹具](../scripts/campaign-smoke.sh)在独立空库验证完整迁移与竞态，在 035 验证四个入口关闭，再从有数据的 035 停写恢复副本、升级 036。新建模拟店 10，开启助手验证阻断，再关助手验证独立普通发布，最后停售并重启验证收据重放。期望退出 0 且见 `PASS: TEST-010`。检查 `campaign-results.tsv` 各行失败与跳过均为零、`campaign-migration.log` 三项通过。若缺项，先保持停售，比对 `campaign-before.tsv`、`campaign-retained.tsv` 和对应 `campaign-*.log`，排查结构、授权版本、策略、审批失效时间和待定审计，修复后换隔离目录重跑。不保留审批凭据和候选人明细。详见[实测范围和未通过项](performance.md#2026-年-12-月-30-日活动审批与助手验证)。

#### 离线配对演练

在有 Go 工具链、模块缓存和可写 `runtime/` 的本地交互终端运行[演练程序](../cmd/campaign-trial/main.go)，标准输入和输出均不可重定向。示例从普通表单开始。另一名参与者可将 `AB` 改为 `BA`，从助手开始。两种顺序都逐案对调，使用相同的[合成案例](../cmd/campaign-trial/cases.go)。

```bash
go run ./cmd/campaign-trial -order AB
```

回车开始。A 为普通表单，B 为助手。按店主指令手填或修改，依次用空格分隔店号、上海开始时间与结束时间（均为 `HHMM`）、预算分、每份减免分、份数和规则版本。输入“确认”模拟发布，或“拒绝”。不自动确认，不连接交易服务。共 13 对、26 次操作，完成时分别核对两组均显示“完成 13/13”，检查工具、引用和动作轨迹。每次决定后更新 `runtime/campaign-trial-*.json`。退出或中断保留未完成项，不删除后按成功样本重算。计时与通过要求见[人工对照](performance.md#人工对照仍待验证)。

将 `$TRIAL_FILE` 设为程序打印的实际路径或原始 JSON 副本路径，在仓库根目录执行只读核验，无需交互终端。文件须为不超过 1 MiB 的本地普通文件，路径不能经过符号链接，也不能包含 `..` 分量。读取上级目录中的记录时，请指定绝对路径。

```bash
go run ./cmd/campaign-trial -report "$TRIAL_FILE"
```

[核验程序](../cmd/campaign-trial/report.go)按本版案例重放助手和动作轨迹，核对顺序、引用、计时、决策及汇总。两组均完成 13/13 时，报告比较全组时间中位数、修正次数和正确发布率，并检查两组是否有不符店主指令的模拟发布。应发布子集单列计时。应拒绝却确认即使被阻断也会警示。缺项、记录不符或未完成时返回非零，保留原件并核对程序版本及中断位置。合成测试与单份演练都无法核实真人身份或证明普遍提效，满足数值门槛也不会自动启用助手。

## 请求预算与隔离

Gateway 按路由保留 go-zero 的入口超时，默认 7 秒，交易路由 11 秒，旧 HTTP 代理 10 秒。RPC client 的预算受上游 Deadline 和本地超时共同约束。默认 Gateway 至 User、Shop 分别为 3 秒，Social 为 3.5 秒，Trade 为 7.5 秒。Social 到 User 的资料批量查询为 600 毫秒。Trade 与 Social 到 Shop 的存在性查询为 1 秒。RPC 回退预算为 2 秒。go-zero 的客户端熔断按下游方法隔离，Shop 保留缓存回源熔断，Social 保留写入并发槽，消息列表按收件人分页查询。

只有 Trade 和 Social 调用的 `Shop.Exists`、`User.Exists` 与 `User.BatchGetPublicProfiles` 允许对 `Unavailable` 补发一次。补发共用原 Deadline，仅在剩余时间大于 75 毫秒时等待 15 毫秒后尝试。秒杀提交、验证码、登录、付款、取消和核销均按目标方法调用一次。Redis 预占与订单唯一键、验证码冷却与原子消费、支付单唯一键及 Saga Outbox 继续约束客户端主动重发。

## 指标和链路

分库 Social Worker 启用[消息分片](data.md#特别关注消息迁移与回退)后，Kafka 位点只保证特别关注任务已入库。再查 `hmdp_social_message_fanout_pending_jobs`、`hmdp_social_message_fanout_pending_shards` 和 `hmdp_social_message_fanout_oldest_seconds`，分别看未完任务、待处理分片和最老任务年龄。关闭时不注册，指标缺失不能按零处理。各实例看同一份任务表，不能把副本读数相加。三项归零后还需核查收件人明细和缓存失效日志，见[本地分片回归](social.md#分库消息分片回归)。

每个进程的 `OBSERVABILITY_ADDR` 绑定独立回环地址。按 [Prometheus 目标配置](../deploy/prometheus/prometheus.microservices.yml) 分配端口，Prometheus 与 Grafana 使用同一主机网络，Grafana provisioning 和 dashboard 文件分别挂载到 `/etc/grafana/provisioning` 和 `/var/lib/grafana/dashboards`。本地排查需要 pprof 时设置 `PPROF_ENABLED=true`。

- HTTP 延迟按方法、路由模板、状态码汇总，RPC 直方图区分客户端、服务端和 gRPC 状态。指标不带用户、请求或订单 ID 维度。
- SQL 连接等待使用 `go_sql_wait_count_total`、`go_sql_wait_duration_seconds_total`。Redis 延迟区分逻辑连接池、命令或 pipeline，以及是否报错。
- 交易 Worker 沿用各分区 Kafka Lag、预占年龄和 Redis Outbox 指标。Social 暴露博客 Outbox 最老事件年龄、Feed 回源、写入拒绝与 Fanout 状态。消息积压另查消息 Outbox 和 Kafka 消费组。Grafana 也展示分服务的成功吞吐、进程 CPU 和 RSS。
- 使用 `TRACE_OTLP_ENDPOINT=http://127.0.0.1:4318/v1/traces` 和 `TRACE_SAMPLE_RATIO` 上报。Gateway 生成 `X-Request-ID`，RPC 使用受信元数据转发，Kafka 使用 W3C `traceparent` 延续被采样的秒杀、支付和 User 资料事件。RPC Span 记录状态码，保留既有敏感接口的请求和响应日志限制。
