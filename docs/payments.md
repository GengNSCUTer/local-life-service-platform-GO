# 支付、退款与账务

**先用本人订单号查状态。** 付款请求受理、渠道扣款、库存恢复和退款到账是不同的结果。Trade 管订单、库存与权益，Payment 管付款尝试、退款和资金凭证。下文入口使用分库 Gateway，共享库的普通秒杀 API 不提供付款接口。

| 现场问题 | 核对入口 |
| --- | --- |
| 支付超时、重复点击、取消后又扣款 | [买家付款与查单](#买家付款与查单)、[重付与补偿退款](#付款重试与部分退款)、[到期关单](#付款超时主动查单与关单) |
| 模拟试点开售、停售或已核销后要求退款 | [核销试点](#核销试点的支付与停售)、[日结与停售演练](architecture.md#本地日结与停售演练) |
| 店主核账、看板缺数 | [只读查账](#只读查账通道)、[日结](#门店日结)、[经营看板](#经营看板口径)、[分析与问答](#商家分析与核账) |
| Worker 积压或任务进人工核查 | [消息投递与重放](#支付消息投递与异常恢复)、[本地验收](#本地验收命令) |
| 微信回调、资金差异或冲正 | [测试商户部署](#测试商户部署)、[账务与渠道对账](#支付账务和渠道对账) |

## 买家付款与查单

以买家本人登录态调用 [Gateway](../app/gateway/api/internal/handler/tradehandler.go)。先用 `GET /voucher-order/:id` 查订单，确认 `data.status=confirmed` 后发 `POST /voucher-order/:id/payment`，路径参数均为订单号。无需提交金额或渠道。每次付款意图使用一个 `Idempotency-Key`，限 1–96 个英文字母、数字或 `_.:-`，保留至结果查明。创建券或核销的请求号上限不同。

| 观察到的结果 | 处理 |
| --- | --- |
| 付款返回 202 | 读取 `data.paymentId`、`amount`（分）与 `status`。Gateway 对除 `paid` 外的付款响应都返回 202，包括旧键重放出的失败尝试。查订单的 `paymentStatus` 判定当前进度 |
| 付款返回 200 且 `data.status=paid` | 当前尝试已支付，试点券再查订单的 `redemptionStatus`，按[取码规则](orders.md#单店付费券核销)操作 |
| 400 / 401 / 404 / 409 | 依次核对订单号和请求键、登录态、本人归属与支付开关、订单状态与付款期限。付款功能关闭时也可能返回 404 |
| 超时、503 或回包丢失 | 先查原订单，再以原键重放。不要因暂时没有结果就另建付款。渠道结果未明时由 Worker [查单](#付款超时主动查单与关单) |
| 买家请求 `POST /voucher-order/:id/cancel` | 成功后核对 `data.order.status=cancelled`。202 表示库存补偿尚待同步。已扣款或迟到扣款另核对原付款的退款，不能以取消状态推断退款到账 |

## 接入与升级

1. 备份两域数据库和 Kafka 位点。升级前暂停支付写入、模拟回调和旧版 Worker，核对挂起的查单、退款和消息。在 [Trade](../migrations/trade) 与 [Payment](../migrations/payment) 库按序补齐迁移。Trade 030 和 Payment 007 涉及历史付款尝试，核对旧流水和退款后再放量。
2. 按 [初始化脚本](../deploy/kubernetes/stage10-init.sh) 中的清单准备支付命令、交易结果的 v1、v2 主题及两个 DLQ。保留旧消费组位点。同一订单用 order_id 作为分区键。
3. 先更新 Payment RPC 和 Worker，再更新 Trade RPC、Trade Worker 与 Gateway。Trade RPC 和 Worker 设置 `TRADE_SIMULATED_PAYMENT=true`。启用重付和到期处理时同步设置 `TRADE_PAYMENT_EXPIRY=true` 和相同的 `TRADE_PAYMENT_TIMEOUT`。模拟方通过 [Payment RPC](../app/payment/rpc/payment.proto) 调用 GetPayment 与 Capture，使用独立的 HMDP_PAYMENT_RPC_CALLER_TOKEN。
4. 回退时先关新付款入口，保留能处理在途消息的 Worker 与回调。核对两域 Inbox、Outbox、DLQ、查单、退款、库存补偿及资金流水后再切换。发生过多次付款或部分退款的库须保留对应表结构。

## 核销试点的支付与停售

试点仅支持模拟渠道。完成[分库迁移与授权](data.md#核销迁移与授权)后，先更新 Payment RPC 和 Worker，再更新 Trade RPC、Trade Worker 和 Gateway。确认所有实例都支持新策略后，按下表配置两类 Trade 进程并重启。集群另见[发布配置](../deploy/kubernetes/README.md#发布配置)。

| 环境变量 | 进程默认值 | 试点用途 |
| --- | --- | --- |
| `TRADE_SIMULATED_PAYMENT` | `false` | 设为 `true`，保留支付命令、结果消费和退款处理 |
| `TRADE_PAYMENT_CHANNEL` | `simulated` | 保持模拟渠道，启用核销时其他值会阻止启动 |
| `TRADE_REDEMPTION_ENABLED` | `false` | 设为 `true` 才能发起试点新付款尝试、取码、验券、核销、查回执、管理店员和查询日结 |
| `TRADE_REDEMPTION_SALES` | `false` | 上述配置就绪后才设为 `true`，允许新建和抢购试点券。单独开启会阻止启动 |

试点付款与关单命令携带 `redemption_policy=single_shop_v1`，Payment 在创建尝试时固化策略，拒绝独立的 `RequestRefund`，包括部分退款。旧尝试默认空策略，继续按下节处理。Trade 应用当前有效的模拟扣款结果时，在同一事务更新付款状态并发放一份权益。重复扣款事件不重复发放，旧尝试晚扣或取消后到达的扣款走原付款单全额补偿。使用期满后禁止新付款尝试，当前尝试首次成功结果到达 Trade 时若已过使用期，则取消订单并退款，不发权益。

买家已付款但未核销时，即使权益已过期仍可取消全退。取消先提交则权益作废。取消响应 202 表示库存补偿仍在处理中，退款进度以 `paymentStatus` 为准，从 `refunding` 到 `refunded`，另查[库存补偿](orders.md#库存对账)。[核销](orders.md#单店付费券核销)先提交则普通取消返回 409，例外售后转人工。

**停售只关闭 `TRADE_REDEMPTION_SALES`**，重启两类 Trade 进程并确认所有副本生效。试点新抢券应返回 409，已受理的重复请求仍可取原单号。保留 `TRADE_REDEMPTION_ENABLED=true`、模拟支付、两域 Worker 和只读查账通道，继续处理在途订单、核销、回执查询、退款与日结。核对旧券购买、支付、取消以及两域消息积压。未结订单、权益或回执仍需服务时，禁止切回不识别试点的版本或删除增量表。

启用退券提醒时，停售也会暂停派发，但仍可产生新的回补事件。需要撤下提醒时，按[退券提醒迁移与回退](data.md#退券提醒迁移与回退)先阻断入口并排空。

## 只读查账通道

[Payment RPC](../app/payment/rpc/journals.go) 在同一进程另开监听，仅接受 `BatchGetJournals`。普通支付端口拒绝该方法，查账端口拒绝模拟扣款、退款等其他方法。Trade RPC 不持有模拟器的 `HMDP_PAYMENT_RPC_CALLER_TOKEN`，也不应加入模拟器白名单。共享库和 Trade Worker 无需查账凭据。

| 进程 | 环境变量 | 用途 |
| --- | --- | --- |
| Payment RPC | `HMDP_JOURNAL_RPC_LISTEN` | 绑定独立的内部地址和端口，留空不监听 |
| Trade RPC | `HMDP_JOURNAL_RPC_TARGET` | 指向上述 `host:port`，启用核销时读取，留空无查账客户端 |
| 两端 | `HMDP_JOURNAL_RPC_SERVER_NAME`、`HMDP_JOURNAL_RPC_TRADE_NAME` | 双方约定相同的一对不同 DNS 名，分别指定 Payment 服务端和唯一允许的 Trade 客户端 |
| 两端 | `HMDP_JOURNAL_RPC_TLS_DIR` | 各自只读挂载专用 `ca.crt`、本端 `tls.crt` 和 `tls.key` |

[双向 TLS](../common/journalrpc/tls.go) 最低版本 1.3，使用独立信任库，普通 RPC 的明文开关对它无效。两端证书各有且只有一个 DNS SAN，须精确匹配本端配置，拒绝 IP 名、通配符及共享 DNS 身份。Payment 证书用于 `serverAuth`，Trade 用于 `clientAuth`。迁移后先启动 Payment RPC，再启动 Trade RPC。确认出现 `starting read-only Payment journal RPC`，用有试点付款的门店查询下方日报，核对 `journalStatus=available`。启动失败检查 [012 索引与 013 列](data.md#核销迁移与授权)、监听地址、专用证书与信任链，禁止降级明文或改走模拟端口。

## 门店日结

当前有效的店主登录后请求 `GET /merchant/shops/1/daily?date=2026-12-30`，将 1 换成本店 ID。无请求体，只接受一个 `date=YYYY-MM-DD`。未登录返回 401，日期或门店参数错误 400。Trade 在查账前后核验店主和门店版本，越店、店员访问或期间授权变更返回 403。

[日结](../internal/seckill/reconcile.go)按 `Asia/Shanghai` 当日零点到次日零点之前统计，币种 CNY，金额单位分。Trade 一次读取本店所有试点券的历史付款尝试，包括旧尝试和失败尝试。每批查询 1–100 个不同的 `payment_id`，按 ID 匹配结果。两库分开读取，无跨库事务。**单店累计上限为 2,000 次支付尝试、6,000 条查账分录**。超过任一上限或汇总金额溢出返回 422，转线下核账。改日期或反复重试无法缩小历史范围。

| 200 响应中的字段 | 统计口径 |
| --- | --- |
| `captured`、`refunded`、`netCents` | 当日实收、成功退款的 `count` 与 `amountCents`，净额为实收减成功退款。退款中不冲减实收 |
| `redeemed` | 按回执核销时间计当日笔数和原尝试金额，跨日付款与使用各归发生日 |
| `paidUnused`、`refundPending` | 查询时的已付未用和退款中存量。前者包含尚未到使用期或已过期但未作废的未用权益。回查历史日期也显示当前存量 |
| `entries`、`differences` | 用 `orderId`、`paymentId` 关联明细与差异，按需追查 `journalId`、`receiptId`、`reversalOf`。`expectedCents` 或 `actualCents` 为 `null` 表示该侧金额未知 |

模拟渠道首次扣款时保存 `captured_at`，再记资金流水和凭证。漏回调后补查或重放沿用首次时间。按 `occurredAt` 归日，`recordedAt` 用于查入账延迟，迟到后重查原日。旧扣款没有可靠渠道时间时标记 `occurred_at_unknown`，不按补查时间计入某天。

[核对逻辑](../internal/seckill/reconcile_journals.go)按渠道、商户、币种、来源、动作和动作 ID 去重。仅计 `operational` 的收款与退款，借贷平衡且为正时只累加借方。金额不符列 `amount_mismatch`，可确定的实际金额仍参与汇总。金额未知列 `amount_unknown`，明细 `amountKnown=false` 时不计笔数和金额。业务冲正列 `reversal` 并关联原凭证，保留原交易，不计作退款。资金账单及其冲正不纳入本表。

只有 `journalStatus=available` 且无差异才有 `complete=true`。成功读取但缺少应有分录时列 `missing_capture` 或 `missing_refund`，已知汇总可为零。差异核对覆盖历史尝试，可能涉及其他日期。未配置客户端或任一批查账失败时，`journalStatus=unavailable`，逐笔标记 `journal_unavailable`，丢弃已读批次，`captured`、`refunded`、`netCents` 均为 `null`，保留 Trade 核销和存量。遇到 `complete=false` 先恢复通道或逐笔核对差异，再查原日，不能按完整报表结算。

## 经营看板口径

[启用经营看板](data.md#经营看板迁移与回退)后，本店有效店主登录请求 `GET /merchant/shops/1/dashboard?date=2026-12-30`。门店、日期、请求体与鉴权规则同[门店日结](#门店日结)，店员不能查看。读取前后复核店主和门店版本。单店累计上限为 **2,000 张试点订单、2,000 次支付尝试和 6,000 条查账分录**。超过任一上限或汇总溢出返回 422，须线下核账。接口未启用或看板响应校验失败返回 503。

[Trade](../internal/seckill/dashboard.go) 在只读可重复读事务中取本店快照和 `cutoff`，释放连接再调 Payment，不跨库加锁。仅用截止时已入账的分录，重查时按原发生时间重新归日。若已入账的业务凭证或其冲正的发生时间晚于截止时间，看板将其标记为 `occurred_at_unknown`，受影响的阶段和净值留空。发生时间恰好等于截止时间时仍按发生日归属。两种口径都按上海时间自然日，含起点不含终点，金额单位分。同一阶段按事件标识去重，`count` 计笔数、`users` 计不同用户，曝光和领取的 `amountCents` 为 `null`。

| 字段 | 如何解读 |
| --- | --- |
| `observedExposure`、`occurred` | 前者是当日已收到的曝光。后者按各事件实际发生日统计。仅在截止前已有封账且应有笔数与观测笔数相符时，`exposure` 与 `denominatorUsers` 才给出曝光指标和曝光去重人数。否则两者为 `null`，差异标记 `exposure_unsealed` 或 `exposure_count_mismatch`。 |
| `cohort` | 按原订单创建日选取已确认的订单，跟踪到截止时的付款、核销、退款与冲销。分母为这批订单去重领取人数，曝光无法关联原单，始终为 `null`。各阶段用户可能不同，不能将跨日发生人数相除当作同一批人的转化率。 |
| `captured`、`refunded`、`netCents` | 实收减成功退款得到净额。退款中不扣减。`financialReversal` 单列资金凭证冲正，须核对原凭证。 |
| `redeemed`、`reversed`、`netRedemptions` | 核销笔数减业务冲销笔数。业务冲销按冲销时间和原核销金额展示，不改动原回执、日结收退款或资金凭证。 |
| `reviews` | 截止时全店累计评价，回查历史日也显示同一口径。`total` 含已冲销评价，`afterSale`、`reversed` 可重叠。仅扣除已冲销评价得到 `valid`，`stars` 按 1 至 5 星列有效数量，无有效评价时 `average=null`。 |

[差异核对](../internal/seckill/dashboard_metrics.go)覆盖本店历史订单。缺确认时间会使可能受影响日期的领取未知，有确认证据仍可按原单归因。若连确认事实也无法判定，相应归因分母也未知。支付尝试错配、结果事件未应用、分录缺失或金额与时间不可信时，受影响阶段及依赖它的净值为 `null`，不可当成零。查账中断时可以返回 200 和 `journal_unavailable`，保留可核实的本域数据。先恢复通道、按[消息重放流程](#人工处理与重放)核查事件，再重查相关日期，勿手填汇总。

`differences` 仅提供类型、预期与实际金额和可选的脱敏 `orderRef`（订单摘要前 8 字节的十六进制表示）。不返回明文订单号、支付号、用户标识或评价正文。按授权在日结与内部审计中核对，禁止把差异引用当作取单凭据。当前响应固定为 `simulated=true`、`posAvailable=false`、`interviewed=false`，仅表示模拟样本。

## 商家分析与核账

从 [Gateway 工作台](architecture.md#商家工作台)读取试点数据需要本店当前有效店主身份。店员无权查账。以下路径以 `/merchant/shops/:id` 为前缀，`:id` 是门店 ID。日结、看板或历史查询出现 422 时转线下核对，不靠缩短日期重试。

| 入口 | 先看什么 | 怎样处理异常 |
| --- | --- | --- |
| `GET /daily?date=YYYY-MM-DD` | `journalStatus`、`complete`、`differences` | 先排查查账通道与缺凭证，再按原业务日期复查 |
| `GET /dashboard?date=YYYY-MM-DD` | `cutoff`、曝光封账、发生日与原单归因 | 未知值留空，按差异类型核查资金凭证、确认时间或曝光完整性 |
| `GET /analysis/history?date=YYYY-MM-DD` | 截至所选日的连续八个上海自然日 | `fallback` 非空时该日留缺口。人数、比例不能跨日相加 |
| `POST /analysis`，JSON `{"date":"2026-12-30"}` | 核对 `source`、`fallback` 和建议所引用的 `facts` | 200 可能是本地降级。遇差异先核账，不能按模型建议改账 |
| `POST /analysis/question` | 只返回查询意图，由页面用已授权数据计算 | 429 等待限流窗口，503 检查问答开关或切回本地规则。401、403 重新核实身份与店主授权 |

分析默认关闭。问答还依赖单日分析启用 DeepSeek 并显式开放问答，详见[开关、限额与外发边界](architecture.md#单店经营分析)。日结按付款和回执核对，业务冲销只影响经营净核销，账务冲正保留原凭证，买家退款还要单独核实渠道结果。

## 低峰实验订单金额

[实验订单](orders.md#低峰实验资格与下单)确认时，原价单按当时的正数券价写入原价和应付价，优惠单按已校验的冻结原价减 500 分，必须仍为正数。[首次付款](../internal/seckill/payment.go)有快照就读 `payable_cents`，两列缺一、应付为零或高于原价均拒绝。两列均空的旧单仍按旧逻辑在首次付款时读取 `tb_voucher.pay_value`。重付沿用前次金额，退款与日结按实际付款尝试核对，保留[单店全额退款限制](#核销试点的支付与停售)。 交易净额与店主查看的[净核销和补贴](data.md#低峰实验报告)口径不同。

## 付款重试与部分退款

两域按 `payment_id` 保存尝试记录，订单内尝试号唯一。Trade 在订单上保存当前尝试，商户单号使用稳定的付款 ID。币种为 CNY，金额沿用首次付款时固化的价格。存量付款迁移为第 1 次尝试，已退款流水同步回填为成功退款记录，原消息、待退款任务和关单调度继续处理。

- 买家调用 `POST /voucher-order/:id/payment`，同一次请求使用相同的 `Idempotency-Key`。不同键在结果未知时仍定位同一笔尝试。只有订单仍为 `confirmed`、`paymentStatus=failed`、原付款期限已设置且尚未到期、未发起关单，并且上次尝试已明确失败或关闭，才可用新键[发起下一次尝试](../internal/seckill/payment.go)。旧键始终解析到其原尝试。已有客户端省略该请求头时，同一订单继续返回当前尝试。
- 旧尝试的迟到扣款按原付款单记账，并生成单独的全额补偿退款。订单支付状态由当前尝试推进。由付款到期触发且最终得到渠道关单确认的订单，继续取消订单并释放库存。
- 非核销试点订单的部分退款通过内部 Payment RPC `RequestRefund` 申请。同一付款和幂等键复用退款单，金额变更返回冲突。`ApplyRefundResult` 接收 `unknown`、`succeeded` 和 `failed`，分别保留占用、完成退款和释放占用。成功与待确认金额合计受付款实收限制。取消订单时等待在途部分退款结果，再退剩余额度。取消命令抵达 Payment 后拒绝新的部分退款。
- 使用模拟渠道验收时，内部 `FailPayment` 可返回明确失败，`channel_closed=true` 可模拟渠道主动关闭。`Capture` 的 `late_channel_capture=true` 用于回放渠道已确认的迟到扣款。退款创建和结果提交使用 Payment RPC 内部凭据。

## 付款超时、主动查单与关单

`TRADE_PAYMENT_EXPIRY` 默认为 `false`，`TRADE_PAYMENT_TIMEOUT` 默认为 `15m`。开启付款超时后，Trade 在单笔或批量确认订单时持久化付款截止时间。已有 `pending` 付款在首次开启扫描时获得 15 分钟宽限，旧 `unpaid` 订单在第一次发起付款时建立窗口。秒杀 Redis 预占的 `SECKILL_PENDING_TIMEOUT` 继续负责尚未确认的订单。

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

1. 微信测试商户使用独立环境，保持核销试点关闭。核对 Payment `008_channel_delivery.sql` 和 Trade `031_payment_checkout.sql`，按序补齐账务迁移和[新版启动所需的迁移](data.md#核销迁移与授权)，再更新 Payment、Trade 和 Gateway。既有付款保留自己的渠道。
2. 准备直连测试商户的 Native 和退款权限、绑定的 AppID、商户证书序列号和私钥、API v3 密钥以及微信支付平台证书或公钥。签名 Secret 的键名为 `merchant-key.pem`，验证 Secret 的键名为 `api-v3-key` 和 `<Wechatpay-Serial>.pem`，文件名序列号与渠道头一致。只给 Payment Worker 挂载商户私钥。
3. 配置 Helm 的 `wechatpay` 节点，包括 `enabled`、`appID`、`merchantID`、`merchantSerial`、`platformSerial`、`verificationSecret`、`signingSecret`、`callbackHost` 及 `callbackTLSSecret`。待独立回调和 Payment Worker 就绪后，在 Trade RPC 和 Trade Worker 的 `env` 中保留支付总开关 `TRADE_SIMULATED_PAYMENT=true`，设置 `TRADE_PAYMENT_CHANNEL=wechatpay`、`TRADE_PAYMENT_EXPIRY=true` 以及相同的 `TRADE_PAYMENT_TIMEOUT`（至少 2 分钟）。[发起付款](../internal/seckill/payment.go)时实付须为正数，付款期限须剩余超过 1 分钟。启用前用测试商户核对回调域名和出网权限，使用测试交易验证下单、查单、关单、部分退款及回调。
4. 轮换平台公钥或证书时先向验证 Secret 添加新文件，两把有效密钥可同时验签。确认更新已同步到 Worker 与回调 Pod 后再切换 `platformSerial`，待渠道签名切换及重复通知窗口结束后移除旧文件。API v3 密钥或商户私钥更新后重启对应进程。
5. 暂停微信新付款时先将 Trade 的新付款渠道切回 `simulated`，两域 Worker 和回调继续处理已创建的微信付款与退款。待在途任务查清后再关闭 `wechatpay.enabled`。渠道退款重试转人工后，可用 Payment Worker 的 `replay-payment -task channel-refund -id <refund-id>` 重查，命令同时要求 `-operator` 和 `-reason`。

## 支付账务和渠道对账

Payment 使用账务凭证与分录。旧版 `payment_ledger` 保留为支付状态机的资金流水。MySQL 在收款或退款流水写入的同一事务内记录借贷分录，因此旧版 Payment 进程也能在新库继续入账。历史流水由 `accounting backfill` 汇总核对后导入，按模拟和微信渠道分别查询。凭证按渠道、商户、币种、资金动作和动作 ID 幂等。修正使用可审计的反向分录，保留原凭证。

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

1. 备份两域数据库，记录 Kafka 消费位点、待发 Outbox、在途查单和在途退款。在 Payment 库使用迁移账号按序补齐 `009_accounting.sql`、`010_reconciliation.sql` 以及[后续迁移](data.md#核销迁移与授权)。已经运行过微信交易的库，先绑定原商户号再导入旧流水。生产库在完整导入后检查每张凭证都有借贷双方且金额相等。开启真实渠道前，由财务确认期初余额、科目归属、手续费和清结算口径，以及日终账户余额、银行到账和账单权限。
2. 先部署并验证新版本，原支付、消息和回调入口继续使用已有位点与任务。在关单、退款、对账差异演练中复核到期支付的库存、回调缺失后的查单、退款额度和审计记录。微信实际商户的测试交易、账单下载和银行到账验收需在商户权限与 HTTPS 回调环境就绪后执行。

### 本地验收命令

```bash
MYSQL_BIN_DIR=/path/to/mysql/bin REDIS_BIN_DIR=/path/to/redis/bin KAFKA_BIN_DIR=/path/to/kafka/bin \
  HMDP_PAYMENT_ACCOUNTING_TEST=1 HMDP_PAYMENT_PROVIDER_TEST=1 HMDP_PAYMENT_ATTEMPTS_TEST=1 \
  HMDP_PAYMENT_EXPIRY_TEST=1 HMDP_PAYMENT_DELIVERY_TEST=1 scripts/stage7-local.sh payment
```

2026 年 12 月 10 日，本地对账测试用同一账期的 5 条交易记录和 4 条资金记录连续跑两次。账务共生成 12 张原始凭证和 24 条借贷分录，识别 4 项已知差异，对账期初 1,000 分、期末 2,985 分。另验证分派、关闭、重查补记、冲正审计，以及账单内容变更时拒绝覆盖原文件。

本地模拟覆盖签名、重放、漏回调查单、关单和退款异常。真实测试商户交易、HTTPS 回调、账单下载和银行到账仍待验证。Helm 默认关闭微信支付。
