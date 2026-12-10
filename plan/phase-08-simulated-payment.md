# 阶段 08 · 模拟支付与退款 Saga

Trade 的订单状态继续使用 `pending`、`confirmed`、`cancelled`。`confirmed` 表示订单已落库且库存扣减完成。独立的 `paymentStatus` 表示支付进度，金额取下单时关联优惠券的 `pay_value`，在发起支付时固化为整数最小货币单位。本页前半部分记录阶段 08 的初始单笔付款流程。当前分支支持多次付款尝试和部分退款，见[付款重试与部分退款](#付款重试与部分退款)。

| 触发条件 | Trade | Payment |
| --- | --- | --- |
| 已确认订单首次发起支付 | 同一事务写 `trade_payments`、`paymentStatus=pending` 和付款请求 | 消费请求，创建付款单 |
| 模拟成功回调 | 消费成功事件，已确认订单变为 `paid` | 原子写回调 ID、扣款流水和结果 Outbox |
| 取消先于支付结果 | 按原取消流程恢复库存，迟到的付款成功事件将支付状态推进为 `refunding` 并发退款请求 | 消费退款请求并全额退款 |
| 支付结果先于取消 | 同一事务将支付状态推进为 `refunding`、写退款请求并取消订单，沿用原 MySQL 与 Redis 库存补偿 | 消费退款请求并全额退款 |
| 退款成功 | 已取消订单的 `paymentStatus` 变为 `refunded` | 同一事务写退款流水、更新付款单并写结果 Outbox |

取消与支付结果锁定同一条订单记录，并按订单状态及当前支付状态进行条件更新。取消时同步恢复 MySQL 库存，Redis 补偿继续使用既有的订单补偿记录和 Lua 幂等处理。取消后等待迟到回调期间，未扣款的付款单仍显示 `pending`。回调事件 ID 在 Payment 库全局唯一，模拟流水按付款单和资金动作唯一，退款请求号固定为 `refund-<paymentId>`。补偿可跟随已取消订单独立重试。

## 启动与联调

当前分支的支付服务按本页的付款超时、支付消息投递和付款尝试升级步骤部署。下列步骤记录阶段 08 的初始部署及 `v1` 接口。

1. 在阶段 07 的 Trade 库依次执行 `migrations/trade/026_simulated_payment.sql` 和 `migrations/trade/027_payment_outbox.sql`。创建 `hmdp_payment` 并执行 `migrations/payment/` 下的 SQL。Payment RPC 和 Worker 使用该库的专用 `MYSQL_*` 环境及 CRUD 账号，Trade 进程继续使用自己的库和账号。
2. 创建 Kafka 主题 `hmdp.trade.payment-command.v1` 和 `hmdp.payment.trade-result.v1`。两域分别发布命令和结果，都以 `order_id` 为分区键。消费组分别为 `hmdp-payment-commands-v1` 和 `hmdp-trade-payment-results-v1`。Worker 在 Kafka 确认后标记 Outbox，在业务事务提交后提交消费位点。退款命令在 Payment 中持久化，等待对应付款创建、扣款成功且扣款事件发布后再应用，进程重启后继续处理。已有 Payment 库需先执行 `003_deferred_refunds.sql`。短暂的退款失败保留未提交位点并重试。进程重启从已提交位点续跑，重复投递由相同的付款、退款和状态条件收敛。
3. 将 `TRADE_SIMULATED_PAYMENT=true` 分别配置给 Trade RPC 和 Worker，再启动 `app/payment/worker` 和 `app/payment/rpc`。Payment RPC 仅绑定本机，在 dev/test 模式下使用独立的 `HMDP_PAYMENT_RPC_CALLER_TOKEN`。默认地址为 `127.0.0.1:18087`。使用生成的客户端调用 Payment，或将 `app/payment/rpc/payment.proto` 作为 `grpcurl` 的本地描述文件。
4. 买家通过 Gateway 调用 `POST /voucher-order/:id/payment`，获取 `paymentId`、金额和状态。再次发起返回同一付款单。等待 Payment `GetPayment` 返回后，模拟方填写 `payment_id` 和唯一 `event_id` 调用 `Capture`，gRPC metadata 中携带 `x-hmdp-caller-token`。买家可从 `GET /voucher-order/:id` 读取 `paymentStatus`。原取消入口 `POST /voucher-order/:id/cancel` 同时用于已付款订单，退款结果通过订单查询查看。

暂停新付款时，可在 Trade RPC 上关闭 `TRADE_SIMULATED_PAYMENT`，保留 Trade Worker 的配置和 Payment 两个进程。检查两域 Outbox、分区消费位点、`payment_ledger` 与 `seckill_order_resolutions` 后再停止 Worker。在已有 `pending` 付款可能继续收到成功回调时保留 Saga 处理路径。

## 验收复现

```bash
MYSQL_BIN_DIR=/path/to/mysql/bin REDIS_BIN_DIR=/path/to/redis/bin KAFKA_BIN_DIR=/path/to/kafka/bin \
  scripts/stage7-local.sh payment
```

TEST-007 使用独立的 Trade 和 Payment 库、真实 Gateway 与 RPC、独立 Worker，并校验两个运行账号都无法读取对方的表。覆盖订单落库前的付款拒绝、凭据和所有权校验、重复回调、支付先成功与取消先落定、并发支付与取消、Outbox 积压恢复、临时退款失败和消费者重新启动。使用库存审计与资金流水核对最终状态。

2026 年 12 月 8 日，TEST-007 连续通过两轮。验收记录有 4 笔模拟扣款、3 笔全额退款和 3 条完成的库存补偿，净收款 1,234 最小货币单位。两域 Outbox 排空，重放后两组 Kafka 消费位点均追平。MySQL 与 Redis 各剩 3 件库存，保留 1 笔已付款订单。阶段 05 的旧入口与 Trade Worker 切换、订单取消及回退回归通过。

## 付款超时、主动查单与关单

`TRADE_PAYMENT_TIMEOUT` 默认为 `15m`。开启付款超时后，Trade 在单笔或批量确认订单时持久化付款截止时间。已有 `pending` 付款在首次开启扫描时获得 15 分钟宽限，旧 `unpaid` 订单在第一次发起付款时建立窗口。秒杀 Redis 预占的 `SECKILL_PENDING_TIMEOUT` 继续负责尚未确认的订单。

| 到期时的状态 | 处理 |
| --- | --- |
| 已确认且从未发起付款 | Trade 在订单锁内确认状态并取消订单，复用 MySQL 库存恢复和 Redis 补偿 |
| 已发起，渠道确认扣款 | Payment 写扣款流水和成功事件。若订单早已被买家取消，Trade 继续走退款 Saga |
| 已发起，渠道确认关单 | Trade 应用 `payment_closed`，已确认订单转为 `cancelled`，支付状态转为 `closed`，自动库存补偿记录原因为 `payment_timeout` |
| 查单或关单结果未知 | 保留当前订单和库存，Payment 持久化下次查询时间，按退避策略复查 |

模拟渠道结果独立持久化。`Capture` 设置 `suppress_callback=true` 可模拟扣款成功但回调未送达。Payment Worker 从付款单建单后 30 秒开始查单。Trade 发起关单时把该付款的下一次查单提前到当前时间。已关单的模拟付款拒绝新扣款，重复投递关单请求或结果不重复扣款、退款或恢复库存。

### 部署顺序

1. 暂停旧版支付写入口，停止旧版 Trade 和 Payment 支付 Worker 及模拟回调，保留两域 Outbox 和 Kafka 位点。执行 Trade `migrations/trade/028_payment_deadlines.sql` 和 Payment `migrations/payment/004_simulated_channel.sql`。新环境按域执行全部迁移。迁移后的待付款记录和未发送事件默认属于 `v1`。
2. 保留原有主题及消费组，新建 `hmdp.trade.payment-command.v2` 和 `hmdp.payment.trade-result.v2`。两域 Worker 分别加入 `hmdp-payment-commands-v2` 和 `hmdp-trade-payment-results-v2`，保留 `v1` 消费组。先在 `TRADE_PAYMENT_EXPIRY=false` 下启动新版 Worker 并验证就绪，再恢复新版入口。旧版 Relay 要在 `v2` 生产者启用前退出，因为旧 Relay 只向 `v1` 主题发送。
3. 给 Trade RPC 和 Trade Worker 设置 `TRADE_SIMULATED_PAYMENT=true`、`TRADE_PAYMENT_EXPIRY=true` 和一致的 `TRADE_PAYMENT_TIMEOUT`。启用后，新付款走 `v2`。存量付款保留原支付、退款消息协议，仅关单控制和结果使用关联原付款的 `v2` 事件。通过配置关闭付款超时扫描时，保留支持 `v1` 和 `v2` 的 Worker 以完成已入队任务。

### 验收

```bash
MYSQL_BIN_DIR=/path/to/mysql/bin REDIS_BIN_DIR=/path/to/redis/bin KAFKA_BIN_DIR=/path/to/kafka/bin \
  HMDP_PAYMENT_EXPIRY_TEST=1 scripts/stage7-local.sh payment
```

验收包含单笔与批量订单付款期限、秒杀预占确认竞态、漏回调、查单与关单超时、重启恢复、重复关单及旧协议付款。付款超时验收将测试订单的截止时间和查询任务时间推进至当前时间，缩短演练等待。移除 `HMDP_PAYMENT_EXPIRY_TEST=1` 可复测原 `v1` 支付与退款 Saga。

2026 年 12 月 9 日，原 `v1` 支付与退款 Saga 回归通过。阶段 1 共验证 10 笔订单，产生 6 笔模拟扣款和 3 笔退款。查单或关单结果未知期间，关联订单保持 `confirmed/pending`。恢复后 3 笔订单以 `payment_timeout` 取消并完成库存补偿。另有 1 笔已取消的存量 `v1` 付款经 `v2` 关单，其原库存补偿记录保持有效。最后 MySQL 与 Redis 各剩 7 件库存，3 笔已付款订单保留，待补偿记录为 0。阶段 08 数据快照升级另行核对了挂起付款、历史扣款与退款、原资金流水及未发布的 `v1` Outbox。

## 支付消息投递与异常恢复

两域 Relay 在短事务内为同一订单领取最早未发布事件，租约默认 30 秒。Kafka 发送在事务外执行，预算 5 秒，确认后按领取令牌更新。副本退出后可由其他副本接管。Kafka 已确认但 Relay 尚未更新时，接管会再次发送，消费端按事件 ID 和内容去重。

消费者先在本域持久化 Inbox 或异常记录，再提交 Kafka 位点。业务和 Inbox 完成状态在同一事务提交。无法解码的消息保留原始键和值，DLQ 通知携带异常记录 ID 和 Kafka 位置。可识别订单的消息冲突或处理失败会暂停该订单，分区中的其他订单继续处理。旧付款的 `v1` 付款事件与 `v2` 关单控制仍由原有业务状态机协调到达顺序。

退款、查单和关单失败后持久化下次尝试时间，以 5 秒为基数翻倍，带 0%–20% 随机抖动，最长 15 分钟。第八次失败或任务满 24 小时仍待处理时，转入人工核查。渠道正常返回待支付时，按 30 秒间隔查询。Prometheus 告警覆盖人工核查、未解除的消息异常、超过 5 分钟的 Inbox 或 Outbox 积压和待发 DLQ 通知。`hmdp_payment_retry_attempts` 记录未完成任务已持久化的尝试次数之和。

### 部署与回退

1. 从支付改造阶段 1 升级时，暂停支付写入口和模拟回调，停止旧版 Trade Worker 和 Payment Worker。旧版进程不会检查租约或写入 Inbox。保留现有 `v1`、`v2` 主题和消费组位点。
2. 执行 Trade `029_saga_delivery.sql` 和 Payment `005_saga_delivery.sql`、`006_saga_task_retries.sql`。新环境按域执行全部迁移。创建 `hmdp.trade.payment-command.dlq.v1` 和 `hmdp.payment.trade-result.dlq.v1`，按生产配置授予对应域 Worker 发布权限。
3. 启动新版 Worker，确认就绪状态及 Prometheus 指标后恢复支付写入口。回退前先暂停支付写入口及回调，确认消费位点追平且新版本已处理 Inbox、Outbox 及待发 DLQ，逐项处置待确认的查单、退款和人工核查记录。保留两域数据库的新增表、迁移字段与审计记录。

### 人工处理与重放

使用异常所属域的 Worker 二进制和数据库配置执行命令。`inbox` 接收事件 ID，`failure` 接收 `payment_message_failures.id`。`refund` 和 `channel` 在 Payment 域使用 `payment_id`。命令要求操作者和处理原因，并写入 `payment_retry_audit`。

```bash
hmdp replay-payment -task failure -id 42 -operator oncall -reason '已核对渠道记录与原始消息'
hmdp replay-payment -task refund -id '<payment-id>' -operator oncall -reason '退款故障已恢复'
```

`inbox`、`refund` 和 `channel` 将人工核查中的任务重新加入处理队列。`failure` 将已核对的异常标为已解决，解除相关订单的阻塞并保留原始消息供追溯。

### 阶段 2 验收

```bash
MYSQL_BIN_DIR=/path/to/mysql/bin REDIS_BIN_DIR=/path/to/redis/bin KAFKA_BIN_DIR=/path/to/kafka/bin \
  HMDP_PAYMENT_DELIVERY_TEST=1 HMDP_PAYMENT_EXPIRY_TEST=1 scripts/stage7-local.sh payment
```

2026 年 12 月 9 日，TEST-002 和 TEST-003 通过真实 MySQL 和 Kafka 联调。覆盖 Relay 领取后退出及 Kafka 确认后退出的接管、过期令牌防护、异常消息同分区隔离、事件 ID 内容冲突及审计重放。查单与关单故障会持久化退避时间，退款第八次失败后进入人工核查，重启后通过审计命令恢复。原 `v1` 和启用付款超时的 `v2` Saga 回归通过。`v2` 场景结束时 MySQL 与 Redis 各剩 7 件，保留 3 笔已付款订单，待库存补偿为 0。存量库升级演练确认两域未发布的 `v1` 事件可立即领取，已发布标记、待退款、关单调度和历史扣款流水得到保留。

## 付款重试与部分退款

两域按 `payment_id` 保存尝试记录，订单内尝试号唯一。Trade 在订单上保存当前尝试，商户单号使用稳定的付款 ID。币种为 CNY，金额沿用首次付款时固化的价格。存量付款迁移为第 1 次尝试，已退款流水同步回填为成功退款记录，原消息、待退款任务和关单调度继续处理。

- 买家调用 `POST /voucher-order/:id/payment`，同一次请求使用相同的 `Idempotency-Key`。不同键在结果未知时仍定位同一笔尝试。订单保持 `confirmed`、仍在原付款期限内且前次尝试明确失败或关闭时，新键可发起下一次尝试。旧键始终解析到其原尝试。已有客户端省略该请求头时，同一订单继续返回当前尝试。
- 旧尝试的迟到扣款按原付款单记账，并生成单独的全额补偿退款。订单支付状态由当前尝试推进。由付款到期触发且最终得到渠道关单确认的订单，继续取消订单并释放库存。
- 部分退款通过内部 Payment RPC `RequestRefund` 申请。同一付款和幂等键复用退款单，金额变更返回冲突。`ApplyRefundResult` 接收 `unknown`、`succeeded` 和 `failed`，分别保留占用、完成退款和释放占用。成功与待确认金额合计受付款实收限制。取消订单时等待在途部分退款结果，再退剩余额度。取消命令抵达 Payment 后拒绝新的部分退款。
- 使用模拟渠道验收时，内部 `FailPayment` 可返回明确失败，`channel_closed=true` 可模拟渠道主动关闭。`Capture` 的 `late_channel_capture=true` 用于回放渠道已确认的迟到扣款。退款创建和结果提交使用 Payment RPC 内部凭据。

### 阶段 3 部署

1. 暂停订单支付写入和模拟渠道调用，停止 Trade RPC、Payment RPC 及两域 Worker，保留消费组位点与在途任务。升级前备份两域数据库。
2. 执行 Trade `030_payment_attempts.sql` 和 Payment `007_payment_attempts_and_refunds.sql`，核对存量尝试、退款和资金流水。迁移重命名了旧付款表，原应用版本需配合对应数据库版本。已发生重付或部分退款时需要保留新数据结构才能完整表达资金记录。
3. 同步更新 Gateway 和上述进程，再恢复流量。在 Trade RPC 和 Trade Worker 启用 `TRADE_PAYMENT_EXPIRY=true`，并设置相同的 `TRADE_PAYMENT_TIMEOUT`，使订单具备重付所需的付款期限。

### 阶段 3 验收

```bash
MYSQL_BIN_DIR=/path/to/mysql/bin REDIS_BIN_DIR=/path/to/redis/bin KAFKA_BIN_DIR=/path/to/kafka/bin \
  HMDP_PAYMENT_ATTEMPTS_TEST=1 HMDP_PAYMENT_EXPIRY_TEST=1 HMDP_PAYMENT_DELIVERY_TEST=1 scripts/stage7-local.sh payment
```

2026 年 12 月 9 日，TEST-004 和 TEST-005 在真实 MySQL、Redis 和 Kafka 上通过。已验证明确失败及关闭后重付、结果未知时并发重付复用原单、旧尝试迟到扣款只退款一次。对 10,000 分实收并发申请 3,000、5,000、3,000 分，成功与预占金额始终不超额。部分退款成功合计 7,000 分，取消订单等待剩余在途退款确认失败后退回 3,000 分。验收结束时 MySQL 与 Redis 各剩 8 件库存，待库存补偿为 0。独立存量库升级核对了当前尝试、在途退款、已结退款、原始流水、回调和关单调度。原 `v1`、`v2` 支付链路及阶段 2 的消息投递回归通过。

## 微信支付 API v3 Native

阶段 4 选用直连商户的微信支付 API v3 Native。HTTP 实现参照官方 Go SDK `v0.2.21` 中的 Native API `1.2.3` 和境内退款 API `1.1.1`。买家按阶段 3 的方式发起付款，用相同 `Idempotency-Key` 再次调用原入口，待响应中的 `checkoutUrl` 出现后可生成扫码二维码。渠道固定在付款尝试上，历史模拟付款继续由模拟渠道处理。

Payment Worker 用稳定的商户付款单号和退款单号调用渠道。传输超时后先查单，查明未受理时复用原单号。待支付单由到期任务通知关单。退款处理中或异常待核实期间保留占用额度，全部退回后才发退款完成事件。内网模拟扣款和模拟退款结果入口不能修改微信付款。

回调通过独立 HTTPS 路径 `/payment/callback/wechatpay` 接入。验签基于原始请求字节和 `Wechatpay-*` 请求头，时间窗口为 5 分钟，校验后用 API v3 密钥解密。校验商户、应用、单号、币种、金额及退款对应的渠道交易号。回调 Inbox 与状态、资金流水和 Outbox 在同一事务提交，提交后返回 HTTP 204。渠道重复通知与主动查询共用资金结果应用逻辑。

### 测试商户部署

1. 先执行 Payment `008_channel_delivery.sql` 和 Trade `031_payment_checkout.sql`，更新 Gateway、Trade RPC、Trade Worker、Payment RPC 和 Payment Worker。迁移新增字段与表，既有付款保留自己的渠道。
2. 准备直连测试商户的 Native 和退款权限、绑定的 AppID、商户证书序列号和私钥、API v3 密钥以及微信支付平台证书或公钥。签名 Secret 的键名为 `merchant-key.pem`，验证 Secret 的键名为 `api-v3-key` 和 `<Wechatpay-Serial>.pem`，文件名序列号与渠道头一致。只给 Payment Worker 挂载商户私钥。
3. 配置 Helm 的 `wechatpay` 节点，包括 `enabled`、`appID`、`merchantID`、`merchantSerial`、`platformSerial`、`verificationSecret`、`signingSecret`、`callbackHost` 及 `callbackTLSSecret`。待独立回调和 Payment Worker 就绪后，在 Trade RPC 和 Trade Worker 的 `env` 中设置 `TRADE_PAYMENT_CHANNEL=wechatpay`、`TRADE_PAYMENT_EXPIRY=true` 以及相同的 `TRADE_PAYMENT_TIMEOUT`。启用前用测试商户核对回调域名和出网权限，使用测试交易验证下单、查单、关单、部分退款及回调。
4. 轮换平台公钥或证书时先向验证 Secret 添加新文件，两把有效密钥可同时验签。确认更新已同步到 Worker 与回调 Pod 后再切换 `platformSerial`，待渠道签名切换及重复通知窗口结束后移除旧文件。API v3 密钥或商户私钥更新后重启对应进程。
5. 暂停微信新付款时先将 Trade 的新付款渠道切回 `simulated`，两域 Worker 和回调继续处理已创建的微信付款与退款。待在途任务查清后再关闭 `wechatpay.enabled`。渠道退款重试转人工后，可用 Payment Worker 的 `replay-payment -task channel-refund -id <refund-id>` 重查，命令同时要求 `-operator` 和 `-reason`。

### 阶段 4 验收进度

```bash
go test -race ./internal/payment/channel/wechatpay ./app/payment/callback
MYSQL_BIN_DIR=/path/to/mysql/bin REDIS_BIN_DIR=/path/to/redis/bin KAFKA_BIN_DIR=/path/to/kafka/bin \
  HMDP_PAYMENT_PROVIDER_TEST=1 scripts/stage7-local.sh payment
```

本地 TLS 协议夹具验证了 API 签名、证书与公钥并行验签、过期时间戳、改动报文与回调响应。独立 MySQL 夹具验证了金额和币种校验、重放、漏回调后查单入账、关单超时后重查、退款超时后的额度保留与退款确认。原 `v1`、`v2` 支付链路均通过回归。TEST-006 的真实测试商户端到端验收待商户与 HTTPS 回调环境就绪。Helm 默认关闭微信支付入口。

## 支付账务和渠道对账

阶段 5 增加 Payment 账务凭证与分录。旧版 `payment_ledger` 保留为支付状态机的资金流水。MySQL 在收款或退款流水写入的同一事务内记录借贷分录，因此旧版 Payment 进程也能在新库继续入账。历史流水由 `accounting backfill` 汇总核对后导入，按模拟和微信渠道分别查询。凭证按渠道、商户、币种、资金动作和动作 ID 幂等。修正使用可审计的反向分录，保留原凭证。

| 资金动作 | 借方 | 贷方 |
| --- | --- | --- |
| 收款确认 | 渠道应收 | 客户资金 |
| 退款确认 | 客户资金 | 渠道应收 |
| 渠道资金入账 | 微信账户 | 渠道应收 |
| 渠道资金退款 | 渠道应收 | 微信账户 |
| 手续费扣款 | 渠道手续费 | 微信账户 |
| 手续费退回 | 微信账户 | 渠道手续费 |
| 提现结算 | 银行清算 | 微信账户 |

账单按北京时间自然日处理。默认对账账户为 `BASIC`，也可指定 `OPERATION` 或 `FEES`。下载请求使用商户签名，校验申请响应中的账单摘要后才解析文件，数据库记录文件 SHA-256、下载时间和规范化明细。交易账单按收款或退款的渠道单号、商户单号、金额、币种和状态比对。退款账单只反映出账时状态，主动查单用于确认后续结果。同账期使用固定的差异键，账单文件内容变化时会停下并保留原证据。无法分类的资金行、对不上的收支和期初期末余额差异进入人工核查。银行清算科目还需与实际到账凭证核对。

### 对账和审计命令

在具有 Payment 运维权限的环境运行 Payment Worker 二进制。`reconcile` 和 `recheck` 复用该商户的微信签名及验证凭据。`backfill`、`assign`、`close`、`reverse` 按运维流程执行。差异重查会通过已认证的渠道响应推进资金状态，重新运行当日对账可更新差异状态。

```bash
hmdp accounting init-merchant -merchant "$WECHATPAY_MERCHANT_ID"
hmdp accounting backfill
hmdp accounting reconcile -date 2026-12-09 -account BASIC
hmdp accounting differences -date 2026-12-09 -account BASIC
hmdp accounting assign -key '<difference-key>' -owner finance -operator oncall -reason '核对渠道记录'
hmdp accounting recheck -key '<difference-key>' -operator finance -reason '重查渠道结果'
hmdp accounting close -key '<difference-key>' -operator finance -reason '已核对并记录处理凭证'
hmdp accounting reverse -journal '<journal-id>' -operator finance -reason '冲正原因和审批凭证'
```

### 部署、回退与真实资金前验收

1. 备份两域数据库，记录 Kafka 消费位点、待发 Outbox、在途查单和在途退款。在 Payment 库使用迁移账号执行 `009_accounting.sql`、`010_reconciliation.sql`。已经运行过微信交易的库，先绑定原商户号再导入旧流水。生产库在完整导入后检查每张凭证都有借贷双方且金额相等。开启真实渠道前，由财务确认期初余额、科目归属、手续费和清结算口径，以及日终账户余额、银行到账和账单权限。
2. 先部署并验证新版本，原支付、消息和回调入口继续使用已有位点与任务。在关单、退款、对账差异演练中复核到期支付的库存、回调缺失后的查单、退款额度和审计记录。微信实际商户的测试交易、账单下载和银行到账验收需在商户权限与 HTTPS 回调环境就绪后执行。
3. 回退时暂停新交易和对账任务，保留两域数据库、账务触发器以及 Kafka 位点。阶段 4 的 Payment 进程可继续处置在途支付和退款。回切阶段 5 后执行存量核对与导入，并重跑受影响账期。阶段 4 新产生的资金流水以本地入账时间记账，涉及跨日时需根据渠道记录复核。

### 本地验收命令

```bash
MYSQL_BIN_DIR=/path/to/mysql/bin REDIS_BIN_DIR=/path/to/redis/bin KAFKA_BIN_DIR=/path/to/kafka/bin \
  HMDP_PAYMENT_ACCOUNTING_TEST=1 HMDP_PAYMENT_PROVIDER_TEST=1 HMDP_PAYMENT_ATTEMPTS_TEST=1 \
  HMDP_PAYMENT_EXPIRY_TEST=1 HMDP_PAYMENT_DELIVERY_TEST=1 scripts/stage7-local.sh payment
```

2026 年 12 月 10 日，本地 TEST-007 用同一账期的 5 条交易记录和 4 条资金记录连续跑两次。账务共生成 12 张原始凭证和 24 条借贷分录，识别 4 项已知差异，对账期初 1,000 分、期末 2,985 分。另验证分派、关闭、重查补记、冲正审计，以及账单内容变更时拒绝覆盖原文件。

TEST-008 通过存量升级和混版本回退演练。先在阶段 4 的数据库结构中准备已收款、已退款、待付款和在途退款记录，再执行阶段 5 迁移及两次历史导入。回退演练使用 `fd052a8` 构建 Payment RPC 和 Worker，设置 `HMDP_PAYMENT_ROLLBACK_BIN_DIR` 为两者所在目录，再以 `HMDP_PAYMENT_DELIVERY_TEST=1` 运行 `scripts/stage7-local.sh payment`。阶段 4 Worker 接管已持久化的退款任务后，所有流水仍有对应凭证，MySQL 与 Redis 各剩 3 件，待库存补偿为 0。阶段 5 的原 `v1`、`v2` 支付、消息隔离和资金链路回归通过。
