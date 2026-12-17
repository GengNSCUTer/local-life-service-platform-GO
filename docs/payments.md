# 支付、退款与账务

Trade 维护订单与库存，Payment 维护渠道尝试和资金流水。订单 `confirmed` 后可发起付款，通过 `GET /voucher-order/:id` 查看独立的 `paymentStatus`。买家调用 `POST /voucher-order/:id/cancel` 时，已扣款和迟到的成功扣款都需要退款。库存补偿和资金退款分别核对。

## 接入与升级

1. 备份两域数据库和 Kafka 位点。升级前暂停支付写入、模拟回调和旧版 Worker，核对挂起的查单、退款和消息。在 [Trade](../migrations/trade) 与 [Payment](../migrations/payment) 库按序补齐迁移。Trade 030 和 Payment 007 涉及历史付款尝试，核对旧流水和退款后再放量。
2. 按 [初始化脚本](../deploy/kubernetes/stage10-init.sh) 中的清单准备支付命令、交易结果的 v1、v2 主题及两个 DLQ。保留旧消费组位点。同一订单用 order_id 作为分区键。
3. 更新 Gateway、Trade 与 Payment 的 RPC 和 Worker。Trade RPC 和 Worker 设置 `TRADE_SIMULATED_PAYMENT=true`。启用重付和到期处理时同步设置 `TRADE_PAYMENT_EXPIRY=true` 和相同的 `TRADE_PAYMENT_TIMEOUT`。模拟方通过 [Payment RPC](../app/payment/rpc/payment.proto) 调用 GetPayment 与 Capture，使用独立的 HMDP_PAYMENT_RPC_CALLER_TOKEN。
4. 回退时先关新付款入口，保留能处理在途消息的 Worker 与回调。核对两域 Inbox、Outbox、DLQ、查单、退款、库存补偿及资金流水后再切换。发生过多次付款或部分退款的库须保留对应表结构。

## 付款重试与部分退款

两域按 `payment_id` 保存尝试记录，订单内尝试号唯一。Trade 在订单上保存当前尝试，商户单号使用稳定的付款 ID。币种为 CNY，金额沿用首次付款时固化的价格。存量付款迁移为第 1 次尝试，已退款流水同步回填为成功退款记录，原消息、待退款任务和关单调度继续处理。

- 买家调用 `POST /voucher-order/:id/payment`，同一次请求使用相同的 `Idempotency-Key`。不同键在结果未知时仍定位同一笔尝试。订单保持 `confirmed`、仍在原付款期限内且前次尝试明确失败或关闭时，新键可发起下一次尝试。旧键始终解析到其原尝试。已有客户端省略该请求头时，同一订单继续返回当前尝试。
- 旧尝试的迟到扣款按原付款单记账，并生成单独的全额补偿退款。订单支付状态由当前尝试推进。由付款到期触发且最终得到渠道关单确认的订单，继续取消订单并释放库存。
- 部分退款通过内部 Payment RPC `RequestRefund` 申请。同一付款和幂等键复用退款单，金额变更返回冲突。`ApplyRefundResult` 接收 `unknown`、`succeeded` 和 `failed`，分别保留占用、完成退款和释放占用。成功与待确认金额合计受付款实收限制。取消订单时等待在途部分退款结果，再退剩余额度。取消命令抵达 Payment 后拒绝新的部分退款。
- 使用模拟渠道验收时，内部 `FailPayment` 可返回明确失败，`channel_closed=true` 可模拟渠道主动关闭。`Capture` 的 `late_channel_capture=true` 用于回放渠道已确认的迟到扣款。退款创建和结果提交使用 Payment RPC 内部凭据。

## 付款超时、主动查单与关单

`TRADE_PAYMENT_TIMEOUT` 默认为 `15m`。开启付款超时后，Trade 在单笔或批量确认订单时持久化付款截止时间。已有 `pending` 付款在首次开启扫描时获得 15 分钟宽限，旧 `unpaid` 订单在第一次发起付款时建立窗口。秒杀 Redis 预占的 `SECKILL_PENDING_TIMEOUT` 继续负责尚未确认的订单。

| 到期时的状态 | 处理 |
| --- | --- |
| 已确认且从未发起付款 | Trade 在订单锁内确认状态并取消订单，复用 MySQL 库存恢复和 Redis 补偿 |
| 已发起，渠道确认扣款 | Payment 写扣款流水和成功事件。若订单早已被买家取消，Trade 继续走退款 Saga |
| 已发起，渠道确认关单 | Trade 应用 `payment_closed`，已确认订单转为 `cancelled`，支付状态转为 `closed`，自动库存补偿记录原因为 `payment_timeout` |
| 查单或关单结果未知 | 保留当前订单和库存，Payment 持久化下次查询时间，按退避策略复查 |

模拟渠道结果独立持久化。`Capture` 设置 `suppress_callback=true` 可模拟扣款成功但回调未送达。Payment Worker 从付款单建单后 30 秒开始查单。Trade 发起关单时把该付款的下一次查单提前到当前时间。已关单的模拟付款拒绝新扣款，重复投递关单请求或结果不重复扣款、退款或恢复库存。

## 支付消息投递与异常恢复

两域 Relay 在短事务内为同一订单领取最早未发布事件，租约默认 30 秒。Kafka 发送在事务外执行，预算 5 秒，确认后按领取令牌更新。副本退出后可由其他副本接管。Kafka 已确认但 Relay 尚未更新时，接管会再次发送，消费端按事件 ID 和内容去重。

消费者先在本域持久化 Inbox 或异常记录，再提交 Kafka 位点。业务和 Inbox 完成状态在同一事务提交。无法解码的消息保留原始键和值，DLQ 通知携带异常记录 ID 和 Kafka 位置。可识别订单的消息冲突或处理失败会暂停该订单，分区中的其他订单继续处理。旧付款的 `v1` 付款事件与 `v2` 关单控制仍由原有业务状态机协调到达顺序。

退款、查单和关单失败后持久化下次尝试时间，以 5 秒为基数翻倍，带 0%–20% 随机抖动，最长 15 分钟。第八次失败或任务满 24 小时仍待处理时，转入人工核查。渠道正常返回待支付时，按 30 秒间隔查询。Prometheus 告警覆盖人工核查、未解除的消息异常、超过 5 分钟的 Inbox 或 Outbox 积压和待发 DLQ 通知。`hmdp_payment_retry_attempts` 记录未完成任务已持久化的尝试次数之和。

### 人工处理与重放

下例用 `hmdp` 表示对应的 Worker 可执行文件。使用异常所属域的 Worker 二进制和数据库配置执行命令。`inbox` 接收事件 ID，`failure` 接收 `payment_message_failures.id`。`refund` 和 `channel` 在 Payment 域使用 `payment_id`。命令要求操作者和处理原因，并写入 `payment_retry_audit`。

```bash
hmdp replay-payment -task failure -id 42 -operator oncall -reason '已核对渠道记录与原始消息'
hmdp replay-payment -task refund -id '<payment-id>' -operator oncall -reason '退款故障已恢复'
```

`inbox`、`refund` 和 `channel` 将人工核查中的任务重新加入处理队列。`failure` 将已核对的异常标为已解决，解除相关订单的阻塞并保留原始消息供追溯。

## 微信支付 API v3 Native

微信渠道采用直连商户的微信支付 API v3 Native。HTTP 实现参照官方 Go SDK `v0.2.21` 中的 Native API `1.2.3` 和境内退款 API `1.1.1`。买家按上文的幂等规则发起付款，用相同 `Idempotency-Key` 再次调用原入口，待响应中的 `checkoutUrl` 出现后可生成扫码二维码。渠道固定在付款尝试上，历史模拟付款继续由模拟渠道处理。

Payment Worker 用稳定的商户付款单号和退款单号调用渠道。传输超时后先查单，查明未受理时复用原单号。待支付单由到期任务通知关单。退款处理中或异常待核实期间保留占用额度，全部退回后才发退款完成事件。内网模拟扣款和模拟退款结果入口不能修改微信付款。

回调通过独立 HTTPS 路径 `/payment/callback/wechatpay` 接入。验签基于原始请求字节和 `Wechatpay-*` 请求头，时间窗口为 5 分钟，校验后用 API v3 密钥解密。校验商户、应用、单号、币种、金额及退款对应的渠道交易号。回调 Inbox 与状态、资金流水和 Outbox 在同一事务提交，提交后返回 HTTP 204。渠道重复通知与主动查询共用资金结果应用逻辑。

### 测试商户部署

1. 先执行 Payment `008_channel_delivery.sql` 和 Trade `031_payment_checkout.sql`，更新 Gateway、Trade RPC、Trade Worker、Payment RPC 和 Payment Worker。迁移新增字段与表，既有付款保留自己的渠道。
2. 准备直连测试商户的 Native 和退款权限、绑定的 AppID、商户证书序列号和私钥、API v3 密钥以及微信支付平台证书或公钥。签名 Secret 的键名为 `merchant-key.pem`，验证 Secret 的键名为 `api-v3-key` 和 `<Wechatpay-Serial>.pem`，文件名序列号与渠道头一致。只给 Payment Worker 挂载商户私钥。
3. 配置 Helm 的 `wechatpay` 节点，包括 `enabled`、`appID`、`merchantID`、`merchantSerial`、`platformSerial`、`verificationSecret`、`signingSecret`、`callbackHost` 及 `callbackTLSSecret`。待独立回调和 Payment Worker 就绪后，在 Trade RPC 和 Trade Worker 的 `env` 中设置 `TRADE_PAYMENT_CHANNEL=wechatpay`、`TRADE_PAYMENT_EXPIRY=true` 以及相同的 `TRADE_PAYMENT_TIMEOUT`。启用前用测试商户核对回调域名和出网权限，使用测试交易验证下单、查单、关单、部分退款及回调。
4. 轮换平台公钥或证书时先向验证 Secret 添加新文件，两把有效密钥可同时验签。确认更新已同步到 Worker 与回调 Pod 后再切换 `platformSerial`，待渠道签名切换及重复通知窗口结束后移除旧文件。API v3 密钥或商户私钥更新后重启对应进程。
5. 暂停微信新付款时先将 Trade 的新付款渠道切回 `simulated`，两域 Worker 和回调继续处理已创建的微信付款与退款。待在途任务查清后再关闭 `wechatpay.enabled`。渠道退款重试转人工后，可用 Payment Worker 的 `replay-payment -task channel-refund -id <refund-id>` 重查，命令同时要求 `-operator` 和 `-reason`。

## 支付账务和渠道对账

Payment 使用 账务凭证与分录。旧版 `payment_ledger` 保留为支付状态机的资金流水。MySQL 在收款或退款流水写入的同一事务内记录借贷分录，因此旧版 Payment 进程也能在新库继续入账。历史流水由 `accounting backfill` 汇总核对后导入，按模拟和微信渠道分别查询。凭证按渠道、商户、币种、资金动作和动作 ID 幂等。修正使用可审计的反向分录，保留原凭证。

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

### 本地验收命令

```bash
MYSQL_BIN_DIR=/path/to/mysql/bin REDIS_BIN_DIR=/path/to/redis/bin KAFKA_BIN_DIR=/path/to/kafka/bin \
  HMDP_PAYMENT_ACCOUNTING_TEST=1 HMDP_PAYMENT_PROVIDER_TEST=1 HMDP_PAYMENT_ATTEMPTS_TEST=1 \
  HMDP_PAYMENT_EXPIRY_TEST=1 HMDP_PAYMENT_DELIVERY_TEST=1 scripts/stage7-local.sh payment
```

2026 年 12 月 10 日，本地对账测试用同一账期的 5 条交易记录和 4 条资金记录连续跑两次。账务共生成 12 张原始凭证和 24 条借贷分录，识别 4 项已知差异，对账期初 1,000 分、期末 2,985 分。另验证分派、关闭、重查补记、冲正审计，以及账单内容变更时拒绝覆盖原文件。

本地模拟覆盖签名、重放、漏回调查单、关单和退款异常。真实测试商户交易、HTTPS 回调、账单下载和银行到账仍待验证。Helm 默认关闭微信支付。
