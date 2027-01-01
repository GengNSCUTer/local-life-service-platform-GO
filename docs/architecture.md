# 服务边界与开发验证

## 运行方式

| 任务 | 入口和默认监听 | 数据与限制 |
| --- | --- | --- |
| 查看经营样例 | [离线工作台](../README.md#离线体验商家工作台)，打开本机 HTML | 合成数据或[叮咚买菜聚合样本](#叮咚买菜公开数据离线问答)，无需登录。两种数据互不混用 |
| 运行基础业务 | [共享库快速启动](../README.md#本地快速启动)，`cmd/all` 在 `127.0.0.1:8080` 同时运行 Gin 与后台任务 | [共享库迁移](data.md#共享库初始化与升级)，不启用核销、店主分析或公开资料维护 |
| 单独调试 HTTP 和后台任务 | 分别启动 `go run ./cmd/api` 和 `go run ./cmd/worker`，API 端口 8080，Worker 健康端口 8081 | 两进程使用相同的共享库和中间件配置，先停 `cmd/all`。`EXTERNAL_TRADE_WORKER`、`EXTERNAL_SOCIAL_WORKER` 默认均为 `false`，接管对应后台任务后再调整 |
| 联调五域业务 | [Gateway](../app/gateway/api/gateway.go) 默认 `127.0.0.1:18888`，先用[隔离验证脚本](#生成与验证) | Gateway 是 HTTP 入口，[分库](data.md#从共享库迁移)另需迁移和独立账号。集群按 [Kubernetes 手册](../deploy/kubernetes/README.md) 使用服务 DNS |

以下是分库模式的主要调用方向。实线表示同步请求，虚线表示经 Kafka 异步投递。各域节点合并展示 RPC 和所属后台进程。

```mermaid
flowchart LR
    Client["浏览器 / 客户端"] --> Gateway
    Gateway --> Redis["Redis 会话与限流"]
    Gateway --> User
    Gateway --> Shop
    Gateway --> Trade
    Gateway --> Social
    Trade -->|校验店铺| Shop
    Social -->|校验用户| User
    Social -->|校验店铺| Shop
    User -.资料事件.-> Social
    Trade -.支付与退款请求.-> Payment
    Payment -.支付与退款结果.-> Trade
    Trade -->|试点只读查账| Payment
    Channel["支付渠道"] -->|独立回调入口| Payment
```

从 [Gateway HTTP 合约](../app/gateway/api/gateway.api) 找到路由，按 [Handler](../app/gateway/api/internal/handler)、RPC Logic、领域用例的顺序阅读。共享库从 [Gin 注册入口](../internal/app/app.go) 追到各领域的 `Register`。Gateway 通过 Redis 校验会话，把用户 ID 放进受信 RPC 元数据，客户端不能自行指定操作人。

| 领域 | 同步请求 | 后台任务 |
| --- | --- | --- |
| [User](../internal/user) | 验证码原子消费、登录、签到、公开资料 | 投递资料变更 |
| [Shop](../internal/shop) | 分类、详情、GEO 检索、店铺维护、每日 UV | 写入后失效缓存并维护 GEO 版本 |
| [Trade](../internal/seckill) | 创建券时校验店铺，预占、查单、取消、发起付款、[单店付费券核销](orders.md#单店付费券核销)、店员管理、[日结](payments.md#门店日结)和[活动审批](orders.md#店主预览与发布活动) | 确认订单、库存补偿、处理支付结果与发放权益 |
| [Social](../internal/social) | 发帖校验店铺，关注校验用户，读取 Feed 和[消息中心](social.md) | 消费资料、分发 Feed 与互动消息、更新计数和榜单。[特别关注分片](social.md#特别关注消息分片)仅限独立 Worker 试验，默认关闭 |
| [Payment](../internal/payment) | 内部支付与退款 RPC、[只读查账](payments.md#只读查账通道)、独立渠道回调 | 渠道查单、关单、退款和交易结果投递 |

**共享库开发配置。** README 用 `--env-file .env.example` 为 Compose 提供本机示例值。宿主机上的 Go 进程按[环境变量](../internal/config/config.go)取值，不自动加载此文件。在干净终端中默认直连 `127.0.0.1:26379`，设置 `REDIS_SENTINEL_ADDRS` 后才使用 Sentinel。若自定义端口，应同时更新应用的地址。`MYSQL_ADDR`、`REDIS_ADDR`、`KAFKA_BROKERS` 会覆盖相应的本地端口设置。不要在有业务连接变量的终端运行演练。

### 网关、身份与开关

[开发 YAML](../app/gateway/api/etc/gateway-api.yaml) 直连 User 18081、Trade 18084、Social 18086，通过本机 etcd 2379 订阅 `hmdp.shop.rpc`。启动本地 Shop 时应配套设置 `HMDP_SHOP_RPC_PORT`、`HMDP_ETCD_PORT`、MySQL 与 Redis 地址，见 [Shop 配置](../app/shop/rpc/etc/shop.yaml) 和[各域账号](data.md#从共享库迁移)。共享库 Compose 不启动 etcd 或这些 RPC。

- `DisableLegacyProxy` 默认 `false`，开发配置由 `HMDP_DISABLE_LEGACY_PROXY` 控制。兼容模式会把部分未接管的路由转发到 `LegacyAPI`，默认是本机 Gin。附近券、核销和商家业务等受保护路径不能靠旧服务兜底，[兼容路由](../app/gateway/api/gateway.go)会拦截对应请求。`GET /merchant/assistant` 由 Gateway 自己提供。
- 设为 `true` 时必须配置 Shop、Trade、Social 和本地媒体处理，集群要求关闭旧代理。此时 Gateway 自己提供 `/health/live`、`/health/ready`，[就绪检查](../app/gateway/api/internal/handler/health.go)只探测会话 Redis。兼容模式的健康路径会落到旧服务，不能据此判断各 RPC 就绪。共享库 `cmd/all` 的[就绪检查](../internal/app/clients.go)覆盖 MySQL、Redis、Kafka。
- Gateway、User、Shop、Trade 和 Social 使用一致的 `HMDP_USER_RPC_CALLER_TOKEN`，至少 32 字节。Payment RPC 使用独立的 `HMDP_PAYMENT_RPC_CALLER_TOKEN`，Trade 的[只读查账](payments.md#只读查账通道)另用双向 TLS。服务间凭据和用户 Token 不可互换。
- [Trade 开关](../internal/config/config.go)默认关闭。模拟核销要求 `TRADE_SIMULATED_PAYMENT=true`、`TRADE_PAYMENT_CHANNEL=simulated` 和 `TRADE_REDEMPTION_ENABLED=true`。退券提醒与核销券新售另有独立开关。经营看板、低峰实验、活动审批和本地审批助手按[启动校验](../internal/app/trade.go)依次依赖前一项，分别对应 `TRADE_GROWTH_ENABLED`、`TRADE_EXPERIMENT_ENABLED`、`TRADE_CAMPAIGN_ENABLED` 和 `TRADE_ASSISTANT_ENABLED`。先按[迁移顺序](data.md#五域迁移与试恢复)准备库表、账号和授权。商家问答另见[单店经营分析](#单店经营分析)。

以下仅用于全新的隔离开发实例。先将 `REDIS_PASSWORD` 设为该实例的管理凭据，核对端口和目标。ACL 命令会重置同名用户。启动对应进程前分别注入生成值，不能在每个终端重新生成。

```bash
export HMDP_USER_RPC_CALLER_TOKEN="$(openssl rand -hex 32)"
export HMDP_GATEWAY_REDIS_PASSWORD="$(openssl rand -hex 24)"
REDISCLI_AUTH="$REDIS_PASSWORD" redis-cli -p 26379 ACL SETUSER hmdp-gateway reset on \
  ">$HMDP_GATEWAY_REDIS_PASSWORD" '+hello' '+client|setinfo' '+ping' \
  '(~login:token:* +eval +evalsha +hget +hmget +pttl +pexpire)' \
  '(~traffic:limit:auth_code_ip:* +eval +evalsha +get +incr +ttl +expire)'
```

## 用户与店铺接口

下表按 [User](../internal/user/http.go)、[Shop](../internal/shop/http.go) 和 [Gateway 处理器](../app/gateway/api/internal/handler) 核对。共享库使用 `http://127.0.0.1:8080`，Gateway 开发入口使用 `http://127.0.0.1:18888`。受保护的请求传 `Authorization: Bearer <Token>`。

| 接口 | 身份、参数与结果 |
| --- | --- |
| `POST /user/code?phone=…` → `POST /user/login` | 无需登录。登录 JSON 中 `phone` 和六位 `code` 都用字符串。验证码两分钟内一次有效，同号冷却 30 秒。登录成功的 `data` 为 Token |
| `GET /user/me`、`GET /user/:id` | 登录后查看本人或指定用户的公开信息。修改或删除本人公开资料使用 [Gateway 的 PATCH 和 DELETE 接口](data.md#公开资料修改与删除)，需先启用 User 资料事件和 Social 投影 |
| `POST /user/sign`、`GET /user/sign/count`、`POST /user/logout` | 登录后签到、查询本月截至当天的连续签到天数、退出当前会话。签到按上海日期计算 |
| `GET /shop-type/list`、`GET /shop/:id` | 公开读取分类和正整数 ID 对应的详情。详情成功后尝试记录访问，未登录访客可用 Cookie 去重 |
| `GET /shop/of/type?typeId=…`、`GET /shop/of/name?name=…` | 公开查询，分类 ID 为正整数，每页 5 条。名称最长 128 个字符，每页 10 条。普通分页 `current` 默认 1，最大 10000。也可从 `afterId=0` 开始，读取 `data.list`，用 `data.nextAfterId` 续查，勿与 `current` 混用 |
| `GET /shop/of/type?typeId=…&x=…&y=…` | 公开查询，同时提供经度 `x` 和纬度 `y`，按距离从近到远返回 5 公里内的店铺，每页 5 条。仅支持 `current` 1 至 1000。[附近券](orders.md#附近可用券)另有检索范围和游标 |
| `POST /shop`、`PUT /shop` | 门店管理员登录。新增的 JSON 必填 `name`、`typeId`、`address`、`x`、`y`，分类须存在。修改时附正整数 `id` 和要更新的字段 |
| `GET /shop/statistics/uv` | 门店管理员登录。必传上海日期 `date=YYYY-MM-DD`，可选 `shopId`。省略时读全站去重估计值。Redis 统计键从当天零点起保留 30 天 |

`SHOP_ADMIN_USER_ID` 和 `VOUCHER_ADMIN_USER_ID` 默认为 0，分别关闭店铺管理和券管理权限。使用分库服务时保持 Gateway 与对应 RPC 的管理员 ID 一致。门店管理员不自动获得指定店铺的[店主或店员授权](data.md#核销迁移与授权)。

**共享库登录演练。** 仅限隔离开发机。按 [README](../README.md#本地快速启动) 准备依赖和数据库，停止原来的 `cmd/all`，以 `AUTH_DEV_LOG_CODES=true go run ./cmd/all` 重启。默认关闭时发码返回 503。这个开关不会配置 User RPC，后者的 `DevCodes` 默认为 `false`，且[服务上下文](../app/user/rpc/internal/svc/servicecontext.go)丢弃开发日志。测试 Gateway 登录可用下文的隔离脚本。

在另一 Bash 终端执行，需要 Python 3。关闭 Shell 调试输出，从应用终端的 `development login code` 读取测试验证码。示例将验证码和令牌通过标准输入传给 curl，结束时退出会话。遇到 429 时按 `Retry-After` 等待，遇到 401 时检查验证码或重新登录。测试后关闭开发日志并清理含验证码的临时记录。

```bash
(
  set +x
  set -eo pipefail
  base=http://127.0.0.1:8080
  phone=13800000001
  curl -fsS -X POST "$base/user/code?phone=$phone"
  read -rs -p '输入测试验证码 ' code
  printf '\n'
  token=$(printf '{"phone":"%s","code":"%s"}' "$phone" "$code" |
    curl -fsS -H 'Content-Type: application/json' --data-binary @- "$base/user/login" |
    python3 -c 'import json,sys; print(json.load(sys.stdin)["data"])')
  printf 'Authorization: Bearer %s\n' "$token" | curl -fsS -H @- "$base/user/me"
  printf 'Authorization: Bearer %s\n' "$token" | curl -fsS -X POST -H @- "$base/user/logout"
)
```

以下两个只读请求不需要用户凭据。新迁移的空库没有业务样本，返回空列表正常。需要带坐标的真实测试点位时，单独运行[上海餐饮门店隔离联测](data.md#上海餐饮门店公开样本)。

```bash
base=http://127.0.0.1:8080
curl -fsS "$base/shop-type/list"
curl -fsSG "$base/shop/of/name" --data-urlencode 'name=南翔' --data-urlencode 'current=1'
```

## 生成与验证

先检查 `go version` 与 [go.mod](../go.mod)。在仓库根目录执行 `go test ./...` 和 `go vet ./...`，涉及并发时再用 `go test -race -count=1 ./...`（需启用 CGO 并提供 C 编译器）。未配置专用测试库、Redis 或其他集成依赖时，部分测试会跳过。用 `-v` 核对实际运行的用例，避免把单元测试通过当成跨服务验收。

修改 `.api` 或 `.proto` 后，先运行 `bash scripts/generate-microservices.sh`，审查生成差异再执行下列检查。[生成脚本](../scripts/generate-microservices.sh)要求 PATH 中有 goctl 1.11.0、protoc 29.3、protoc-gen-go v1.36.12 与 protoc-gen-go-grpc 1.6.1。`--check` 在临时目录重新生成并比对，版本不符时按 [CI 安装步骤](../.github/workflows/microservices.yml)对齐工具。

```bash
bash scripts/generate-microservices.sh --check
go test ./...
go vet ./...
```

[CI 的 verify 任务](../.github/workflows/microservices.yml)还会离线测试商家工作台、叮咚买菜与上海餐饮门店的数据转换逻辑，以及 SQLBot 文件预检。使用 Node.js 22 以上、Python 3.11 以上。下列测试使用本地样例，不运行 Playwright，不下载或上传业务数据。未设置 `SQLBOT_ROOT` 时会跳过 SQLBot 原版模块读表用例。

```bash
node --test internal/merchantdesk/*_test.mjs
python3 -B -m unittest scripts.test_public_retail scripts.test_public_shops
python3 -B -m unittest discover -s scripts -p test_merchant_sqlbot.py
```

先验证登录链路，再按需做完整联调。在隔离开发机用普通用户运行，准备 Bash、Python 3、Go 竞态检测工具链和本机二进制，`MYSQL_BIN_DIR` 与 `REDIS_BIN_DIR` 分别指向 MySQL 8 和 Redis 的 bin 目录。`user-gateway-smoke.sh` 启动临时实例，结束时清理。`ETCD_BIN_DIR` 可选，未设置时 `TestShopDiscovery` 会跳过。需要验证 Shop 服务发现时，设为包含 etcd 可执行文件的目录。检查 `TestUserGateway` 和 `TestStockInitializationRecoversAfterRedisFailure` 的 `PASS` 行。若失败先查脚本输出、可执行文件与本机空闲端口。

```bash
bash scripts/user-gateway-smoke.sh
```

以下演练还需 Kafka、JDK 和 `KAFKA_BIN_DIR`，请使用空闲端口和临时目录。`microservices-db` 直接验证[分库与资料同步](data.md#分库演练)，无需 etcd。第二条启用 `SOCIAL_HOT_RPC=1`，需要把 `ETCD_BIN_DIR` 指向同时包含 `etcd` 和 `etcdctl` 的目录。分开执行并核对[脚本](../scripts/stage7-local.sh)退出码和日志。

```bash
scripts/stage7-local.sh microservices-db
SOCIAL_HOT_RPC=1 SOCIAL_HOT_WORKLOAD=smoke SOCIAL_HOT_BLOGS=5000 SOCIAL_HOT_COMMENTS=1000 scripts/stage7-local.sh social-hot
```

**2027-01-01 本机复核。** 在 Linux 的 `d942cf7` 临时副本使用 Go 1.27.1、Compose v2.35.1、缓存的 MySQL 8.4.10、Redis 7.2、Kafka 4.1.2 和独立端口。七个容器均健康，25 份共享库迁移成功。`cmd/all` 就绪、空库分类和名称查询均返回 200，默认发码返回 503。重启并开启开发验证码后，发码、登录和本人资料各一次均返回 200。另跑 `user-gateway-smoke.sh`，上述两个指定测试通过，未配置 etcd 的服务发现及其他专用场景跳过。[分组验收](performance.md#2027-年-1-月-1-日合并前隔离回归)另行记录。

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

### 单店经营分析

[单店简报](../internal/merchantinsight/report.go)由本地代码计算和解释指标，店主可按指标查看待核查的问题。单日简报可让 DeepSeek 选择指标并提出排查问题。问答可单独启用模型理解问题。两种模式都无法查询明细、执行 SQL、写入业务数据或发布活动。[活动审批助手](#本地活动审批与助手联调)仍使用独立的 `LocalAdvisor`。

**默认离线。** 按 [README](../README.md#离线体验商家工作台) 生成合成页面，或运行下面的命令只查看终端简报。两者都用本地规则，不需要密钥。离线 HTML 内置数据与脚本，问答、试算和导出都在浏览器执行。合成数据只用于演示。

```bash
go run ./cmd/merchant-brief
```

**可选的模型模式会向外部服务发送数据，可能产生费用。** 仅在有授权时选择下列一种。使用 Go 1.27.1，在仓库外准备仅本人可读的配置文件，包含 `DEEPSEEK_API_KEY` 和可选的 `DEEPSEEK_BASE_URL`，将路径保存到 `DEEPSEEK_ENV_FILE`。命令只读取这两项，允许等号两侧空格和成对引号。不要执行配置文件或输出凭据。

**方式一，临时问答页面。** 启动时不生成日报，也不请求模型。

```bash
go run ./cmd/merchant-brief -chat -deepseek -env-file "${DEEPSEEK_ENV_FILE:?请设置配置文件路径}"
```

服务仅监听 `127.0.0.1` 的临时端口。在同一台电脑打开终端显示的完整链接。链接含本次进程的会话凭据，请勿转发、截图或保存到日志。页面读取后清除地址栏中的凭据，刷新后需从终端重新打开链接。按 Ctrl+C 停止服务。

“问问数据”默认使用本地规则。勾选“使用 DeepSeek 理解问题”后再提问，识别成功时标注“DeepSeek 理解 · 本地计算”。本机每 60 秒最多 6 次，取消已发出的请求仍可能产生费用。切换日期或清空对话会重置上下文和 AI 选择。

**方式二，生成带模型简报的离线页面。** 命令会尝试一次外部模型调用，使用末日的八项合成指标。打开生成结果时检查排查问题的来源，成功显示 DeepSeek Flash，失败时看本地降级原因。重复打开文件不会发起模型请求，也不能连接门店。

```bash
mkdir -p runtime
go run ./cmd/merchant-brief -deepseek -env-file "${DEEPSEEK_ENV_FILE:?请设置配置文件路径}" \
  -html runtime/merchant-deepseek.html
```

**接入店主看板。** 仅限[分库模拟支付试点](data.md#经营看板迁移与回退)，先完成 Trade 034、只读查账和店主授权，启用 `TRADE_GROWTH_ENABLED=true` 并更新 Gateway。共享库没有此路由。只在 Trade RPC 设置 `TRADE_MERCHANT_ANALYSIS`，重启全部 Trade RPC 生效。设为 `local` 可离线分析，设为 `deepseek` 时通过密钥管理向该进程注入上述两项配置。地址默认 `https://api.deepseek.com`，只允许此地址或其 `/v1` 路径，可带末尾斜杠。缺少密钥、地址不合规或前置开关未开会阻止相应模式启动。切回 `local` 并撤去密钥可停止外发，设为 `off` 或留空则关闭接口，返回 503。

使用试点店主会话 `OWNER_TOKEN`、所管门店 `SHOP_ID` 和上海自然日 `SHOP_DATE`（如 `2026-12-30`）。请求只接受日期，不接收查询参数、提示词或自报身份。请求头从标准输入传递。

```bash
printf 'Authorization: Bearer %s\n' "${OWNER_TOKEN:?请设置店主会话}" |
  curl --silent --show-error --write-out '\nHTTP %{http_code}\n' -H @- -H 'Content-Type: application/json' \
    --data "{\"date\":\"${SHOP_DATE:?请设置日期}\"}" \
    "http://127.0.0.1:18888/merchant/shops/${SHOP_ID:?请设置门店}/analysis"
```

成功时 HTTP 200 且 `success=true`，`data` 含 `shopId`、`date`、`cutoff`、`simulated`、`source`、`fallback`、`summary`、`facts` 和按 `key` 引用事实的 `suggestions`。400 检查日期格式和请求体，401 需重新登录，403 核对店主授权及版本，422 超出[看板试点上限](payments.md#经营看板口径)须线下核账，503 检查开关及上游服务。[Trade](../internal/seckill/analysis.go)在调用前后复核店主权限，期间释放看板快照。

| 口径 | 指标 |
| --- | --- |
| 发生日流水 | `net_cents` 收款减退款（分），`refunds` 成功退款笔数，`net_redemptions` 核销减撤销笔数 |
| 当日领取的同批用户，截至快照 | `claimed_users` 领取、`paid_users` 成功付款、`redeemed_users` 核销的去重人数 |
| 同批占比 | `pay_bps` 付款人数、`redeem_bps` 核销人数分别除以领取人数，按万分比向下取整 |

**单日简报的外发条件。** 只有模拟看板日终后曝光已封账、数据完整一致、无支付差异和资金冲正、同批领取至少 10 人时，才允许调用模型。仅发送固定说明和上述八项键值，不传店铺、用户、日期、会话、订单或评论。每个店主跨店、跨副本共用 Redis 每 60 秒一次额度，单进程最多并发 4 次。服务预算 6 秒，[模型调用](../internal/merchantinsight/deepseek.go)最多 3 秒，不重试，固定 `deepseek-flash`，关闭思考，输出上限 256 token，响应体上限 32 KiB。合成命令独立于服务配额，每次显式调用都可能计费。

`source=deepseek` 表示通过校验的 1 至 3 个中文问题。问题仅供核查，不能据此认定原因。`source=local` 时查看 `fallback`。如 `disabled` 表示本地模式，`unsealed`、`small_sample` 或 `differences` 需先核对数据，`rate_limited` 或 `busy` 可稍后再查，`timeout`、`unavailable` 或 `rejected` 表示超时、调用不可用或结果未通过校验。不要记录模型原文或上游错误正文。

#### 商家工作台

顶部导航可定位问答、概览、助手与试算。选中指标卡可查看同色趋势，聚焦图内日期后用左右键预览、回车选中。日期两侧的箭头可逐天切换，到首尾时对应方向停用。切换经营日会重置问答，再次选择当天保留对话。清空、断开和切换门店会丢弃未完成的问答结果。

在本地 Gateway 打开 [商家工作台](http://127.0.0.1:18888/merchant/assistant)。静态页面默认展示合成示例，读取试点数据需要店主身份。选择“连接门店”，填写门店 ID、截止日期和店主访问令牌，再点“读取看板”。会话只交给受信任的本机或 HTTPS 同源 Gateway，切勿填写模型密钥。读取历史用 `GET /merchant/shops/:id/analysis/history?date=YYYY-MM-DD`，与简报使用相同的店主权限和分析开关。读取历史不调用模型。“生成单日分析”使用上面的 POST 接口，在 `deepseek` 模式下可能计费。

[历史查询](../internal/seckill/analysis_history.go)以所选上海自然日为末日，返回 `data.days` 内按日期升序的连续八天。每项含 `date`、`fallback` 和 `facts`。未封账、存在差异或冲正、数据缺失或矛盾、领取不足十人都会留下缺口。缺口不补零，也不导出。概览可与前日或上周同日比较。比较两天时先看两边是否都有数据，基期不为正时不计算相对变化。同一用户可能多日领券，请勿跨日相加当作去重人数。

**连续提问。** 可查上表八项指标、单日概览和转化漏斗。可比较前日或上周同日，查询截至所选日的近三天、近七天或完整八天的趋势与极值。明确询问“最近八天”时需选中末日。直接问“哪天净收款最高”会查看整张图的八天。极值列出并列日期。仅当范围内每天都合格时，才可计算净收款、成功退款笔数、净核销的累计或日均。去重人数和比率不能跨日相加。展开简报中的排查问题可查看跟进步骤，例如按券种和原订单日期核对退款记录。简报和历史快照分别取数，比较前先核对截止时间。

**问答数据边界。** 本地模式由浏览器匹配规则，问题不离开页面。开启 AI 后，帮助和指标定义等仍由本地回答。需要模型识别时只发送当前中文短问题和可选的上轮查询条件，不附历史原文、店主身份、门店、订单、快照或试算表单。请输入 1 至 120 字的经营问题，勿输入姓名、电话、凭据、交易明细或成本等敏感内容。过滤规则无法识别所有敏感信息。[模型只返回指标、操作和时间范围](../internal/merchantinsight/question.go)，浏览器用当前快照计算，并在答案旁注明日期和指标。排查方向不代表原因。

**试点问答开关。** 在 `TRADE_MERCHANT_ANALYSIS=deepseek` 前提下，为 Trade RPC 设置 `TRADE_MERCHANT_QA_ENABLED=true`，重启所有实例。留空或设为 `false` 并重启可单独关闭问答接口。切回 `local` 或 `off` 前须同时关闭问答开关。店主连接后勾选 AI 才会请求 `POST /merchant/shops/:id/analysis/question`。[Trade](../internal/seckill/analysis_question.go)在识别前后核验店主授权版本，每位店主跨门店和副本共用每 60 秒 6 次额度，与单日简报分开。每进程最多并发 4 次问答，模型调用最多 3 秒。400 请缩短问题并移除敏感信息，401 或 403 请核对身份后重新连接，429 请稍后再问，503 请检查开关和模型可用性。限流或模型不可用时页面会标注回退到本地规则。

**单券试算。** [计算器](../internal/merchantdesk/tools.js)界面按元和百分数输入，内部使用整数分和基点，100 基点等于 1%。输入正售价、单券成本、比例费率、一次性固定费用和目标利润率。费率和目标利润率各限 0 至 100%，请按本店条件填写。单券贡献等于售价减去向上取整至分的手续费和单券成本。固定费用单独摊销，保本销量为固定费用除以单券贡献后向上取整。固定费用为零时需要摊销的销量为零，仍需看单券贡献是否为正。有固定费用且单券贡献不为正时，当前售价无法收回固定费用。

保本价和目标价都按正整数分求最低售价。先按比例公式向上取整，再逐分代回实际扣费规则，确保单券贡献占售价的比例达到目标。保本价按目标为零计算。费率与目标之和超过 100% 时不可达。恰好 100% 时仅零成本可达，取手续费恰好整分的最小正售价。例如售价 39.90 元、单券成本 22 元、费率 5%、固定费用 800 元、目标利润率 20%，单券贡献 15.90 元，保本价 23.16 元，需摊销 51 张，目标售价 29.34 元。试算不会改动在售券。

**在本机预检 SQLBot 文件。** 导出的 UTF-8 CSV 只有 `date` 和上表八个整数列，按日期升序，最多八行数据。没有合格日时不能导出。CSV 含经营汇总，请按本店数据权限保管。可选的[预检脚本](../scripts/merchant_sqlbot.py)已用 Python 3.13.11、pandas 2.3.3 和仓库外的 [SQLBot 固定版本](https://github.com/dataease/SQLBot/tree/df51643e774d49c5d1c08e6f9e6cea7951c52be7) 验证。将 `SQLBOT_ROOT` 指向该源码根目录，`MERCHANT_CSV` 指向浏览器下载的文件。

```bash
python3 -I scripts/merchant_sqlbot.py --sqlbot-root "${SQLBOT_ROOT:?请指定 SQLBot 源码根目录}" "${MERCHANT_CSV:?请指定导出文件}"
```

脚本核验 `backend/apps/datasource/utils/excel.py` 的 SHA-256，调用原版预览和读取函数，按日期和八个整数列核对内容。不会上传、联网或打印行数据。退出码 0 且显示“预检通过”代表本地解析一致。失败先核对版本、换行格式、依赖和原始导出文件，不要跳过校验。

若另有获准使用的 SQLBot 实例，可参照[官方导入步骤](https://www.dataease.cn/sqlbot/v1/user_manual/datasource_excel.html)新建“本地 Excel/CSV”数据源，选择文件并命名，在预览中确认 `date` 为日期、其余列为整数。创建后可在智能问数中尝试以下问题。先核对数据及模型外发授权，预检不需要这一步。

- 哪一天的净收款最高？按 `net_cents` 除以 100 换算成元，并列出并列日期。
- 请按日期展示付款率和核销率，将 `pay_bps`、`redeem_bps` 分别除以 100 后加百分号，缺测日期不要补零。

#### 叮咚买菜公开数据离线问答

在仓库根目录使用 Go 1.27.1、Python 3.11 以上版本和 PyArrow 23.0.1。数据来自叮咚买菜 [FreshRetailNet-50K 固定版本](https://huggingface.co/datasets/Dingdong-Inc/FreshRetailNet-50K/tree/c374e85975c82816c495acfa904cc55ab14a47d3)，按 [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) 聚合改编，分享时保留署名、链接与改编说明。下载需要网络，之后的导入和问答可离线运行，无需数据库或密钥。

```bash
out=../runtime/public-sim/retail
mkdir -p "$out"
base=https://huggingface.co/datasets/Dingdong-Inc/FreshRetailNet-50K/resolve/c374e85975c82816c495acfa904cc55ab14a47d3/data
for split in train eval; do
  curl --fail --location --proto '=https' "$base/$split.parquet" -o "$out/$split.parquet"
done
python3 -B scripts/public_retail.py "$out"
go run ./cmd/merchant-brief -dataset "$out/retail.json" -html "$out/merchant-public.html"
```

打开 `merchant-public.html`，先问“近三天销量怎么样？”，再问“哪天最高？”或“那折扣呢？”。用日期箭头或趋势图切换经营日会清空追问，重复选择当天会保留对话。缺货指标上升时用橙色提示。默认选截止 2024-07-02 的八天，取覆盖商品种类最多的匿名店，并列时取编码最小者。要换店和日期，可用以下命令。匿名编码范围为 0 至 897，截止日范围为 2024-04-04 至 2024-07-02。

```bash
python3 -B scripts/public_retail.py "$out" --store-id 0 --end 2024-04-04 --output "$out/alternate"
go run ./cmd/merchant-brief -dataset "$out/alternate/retail.json" -html "$out/alternate/merchant-public.html"
```

[转换器](../scripts/public_retail.py)检查两个文件的 SHA-256 和每天相同的商品集合，拒绝重复或缺失的商品日记录。输出 `stats.json` 留存匿名店号供复核，`report.md` 说明筛选与统计口径，页面只接收八日汇总。[导入入口](../cmd/merchant-brief/main.go)检查结构、日期和指标范围，拒绝联网模式及未知字段。校验失败先重新下载固定版本、核对日期和编码，勿把上次生成的文件当作新结果。

- 销量指数加总归一化销量。[数据方说明](https://github.com/Dingdong-Inc/frn-50k-baseline/issues/6#issuecomment-6076889211)未提供单价或收入，无法还原件数、净收款或核销率。
- 缺货商品数统计 06:00 至 22:00 出现缺货的商品种类。问“哪天缺货最严重？”按各商品缺货时长之和比较，单位为商品小时。
- 平均折扣率按商品等权计算，100% 表示原价，折扣商品数统计 `discount < 1` 的商品。[平台活动标记](https://github.com/Dingdong-Inc/frn-50k-baseline/issues/7)不用于推断单品促销。导出为独立七列 CSV，不能使用上文的 SQLBot 券业务预检脚本。

**2027-01-01 离线验证。** 读取训练集 450 万行和评估集 35 万行，覆盖 18 城、898 店、865 种商品。默认匿名店 2024-06-25 至 07-02 每天 164 种商品，共 1,312 条观测。近三日销量指数依次为 290.010、185.910、220.540，最高日为 06-30。八日内 07-02 缺货时长最多，共 729 商品小时，涉及 97 种商品。另测 2024-03-28 至 04-04 的匿名店 0，每天 74 种商品。在装有 Playwright 和 Chromium 的环境中，运行 `python3 -B scripts/test_public_retail_browser.py "$out"`，再将参数换为 `"$out/alternate"`。两份页面均通过 320、375、768 与 1280 像素视口的[离线问答、趋势、拒答及 CSV 逐行核对](../scripts/test_public_retail_browser.py)。样本不代表全店或全部城市，未调用外部模型。

#### 单店分析验证记录

**2027-01-01 工作台回归。** `d942cf7` 对应的 HTML 在无头 Chromium 的 320、375、768、1280 像素宽度下验证了固定导航、键盘操作与长数字排版。合成页和两套零售样本无横向溢出。模拟同源 Gateway 检查了切店、权限失效、迟到响应和会话清理。此项不使用真实凭据或外部模型，未覆盖真机软键盘、Safari 或真人效率。以下较早记录另列真实模型请求及当时的环境。

**2027-01-01 两轮合成问答。** Playwright 驱动 Chromium 打开本机 `-chat` 页面并勾选 AI，实际调用 DeepSeek Flash 两次，均返回 HTTP 200。首问“过去三天店里一共净收了多少钱？”识别为 `net_cents / sum / last3`，浏览器算出 5,405.00 元。追问“其中哪天最多？”识别为 `net_cents / max / last3`，沿用三天范围，页面显示 6 月 13 日最高，1,920.00 元。此项验证了模型识别、上下文延续和本地答案模板，未连接真实店主或生产看板。

**2026-12-31 工作台与导出验证。** Node.js 24.14.0 通过 [5 项试算和 CSV 测试](../internal/merchantdesk/tools_test.mjs)。设置 `SQLBOT_ROOT` 后 [4 项预检测试](../scripts/test_merchant_sqlbot.py)均通过，包含原版 SQLBot 读取器。Chromium 已通过桌面和手机视口的离线回归。HTTPS 模拟网关验证了切换门店收到 403 时清空旧数据、仅点击“生成单日分析”才请求分析接口。未使用真实店主会话联调。浏览器导出一份合成 CSV，8 日 × 8 项指标与 SQLBot 预览和读取结果逐行一致，未上传文件、部署 SQLBot 或验证在线问数。

```bash
node --test internal/merchantdesk/tools_test.mjs
SQLBOT_ROOT="${SQLBOT_ROOT:?请指定 SQLBot 源码根目录}" python3 -B scripts/test_merchant_sqlbot.py
```

另可在已安装 Playwright、Chromium 且 Go 依赖已缓存的环境运行 [浏览器回归](../scripts/test_merchant_desk.py) `python3 scripts/test_merchant_desk.py`。可通过 `MERCHANT_DESK_HTML` 指定已有合成页，`MERCHANT_DESK_CHROMIUM` 指定本机浏览器。检查桌面与移动用例均通过且无跳过。

**2026-12-31 合成验证。** Go 1.27.1、SDK v1.5.0，本地命令对同一组合成指标发起两次付费请求，均收到并展示问题。首次有一问越出单店范围，随后收紧提示词和校验。复验一次通过，模型提示按券面额核查已付未核销用户。合成样本领取 120 人、付款 78 人、核销 30 人，付款率 65%、核销率 25%。随后使用相同样本追加一次 `-deepseek -html` 付费请求，成功生成包含三个排查问题的离线网页。三次调用均通过命令行完成，不计入 Gateway 和 Trade RPC 的服务测试。真人效果、生产数据和生产部署均未验证。

**2026-12-31 Trade 服务验证。** MySQL 8.0.33 关闭网络，仅通过独立 Unix 套接字连接，Trade 迁移至 034。`TestAnalysisHistoryTrade`、`TestAnalyzeShopTrade`、`TestDashboardTrade` 通过 3/3，覆盖店主读取、店员拒绝、授权版本变化、跨年、小样本和未封账。两笔支付合并为一次批量查账，使用测试替身，未连接真实 Payment 或外部模型。

**2027-01-01 八日查询复验。** 独立 MySQL 8.0.33、Trade 034。[逐日对照测试](../internal/seckill/analysis_history_test.go)覆盖上海日界、跨年、同一用户跨天、截止时刻、零曝光和缺封账，查询次数及统计范围见[商家八日看板计算对照](performance.md#2027-年-1-月-1-日商家八日看板计算对照)。单日报告另验证了上海日终前拒收模型结论，模型调用异常时返回本地简报。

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
