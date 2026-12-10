---
goal: "支付生产化改造"
version: "1.0"
date_created: 2026-12-09
last_updated: 2026-12-09
owner: "Trade 与 Payment"
status: "In progress"
tags: [upgrade, payment, saga, reconciliation]
---

# Introduction

![In progress](https://img.shields.io/badge/status-In%20progress-yellow)

以 `refactor/microservices` 的 `ec46546` 为基线，在阶段 08 的模拟支付 Saga 上补齐付款生命周期、消息治理、资金处理和渠道对账。先用模拟渠道验证漏回调、关单和重复投递，再接入选定渠道的测试环境。阶段 08 的业务入口、验收脚本和旧数据是迁移与回归基准。[阶段 08 实现与验收](phase-08-simulated-payment.md)

## 1. Requirements & Constraints

| 当前不足 | 生产级改造方向 | 交付任务 |
| --- | --- | --- |
| 模拟回调使用内部 Token | 公网回调验签、验证平台证书或公钥、检查时间戳、防重放、核对交易字段 | TASK-010、TASK-011 |
| 一个订单只有一笔付款 | 支持上一笔付款明确失败或关闭后再次发起，保留全部尝试，最多一笔有效收款 | TASK-007、TASK-008 |
| 一笔付款只允许一次全额退款 | 独立退款单，支持部分退款、多次退款，原子校验累计金额 | TASK-009 |
| `pending` 可能一直等模拟回调 | 订单付款期限、主动查单、确认关单、幂等库存补偿 | TASK-001–TASK-003 |
| 退款失败持续重试 | 任务持久化、指数退避、告警、人工核查与可审计恢复 | TASK-006 |
| Relay 在 MySQL 事务内等待 Kafka | 短事务领取、租约与令牌、事务外发送、确认后标记 | TASK-004 |
| 异常消息阻塞消费 | 按订单隔离，DLQ、可重试任务和受控重放 | TASK-005 |
| 只有模拟扣款与退款流水 | 不可变复式分录、清结算、渠道交易与资金账单对账 | TASK-012–TASK-014 |

- **REQ-001**: Trade 拥有订单与库存，Payment 拥有付款、退款及账务。跨域状态经持久化消息推进，各服务仅使用本域 MySQL 账号。
- **REQ-002**: 区分两类计时器。`SECKILL_PENDING_TIMEOUT` 处理 Redis 预占后尚未完成落库的订单，`TRADE_PAYMENT_TIMEOUT` 从订单确认起计，处理已确认而未支付的订单。模拟环境的付款窗口初值为 `15m`，使用 UTC 毫秒时间戳并持久化，配置修改只影响新窗口。
- **REQ-003**: 已有付款尝试到期时，Trade 先持久化请求，Payment 按该尝试的商户单号查单。已扣款时走支付成功链路，渠道确认未扣款且已关闭时才走超时取消，查询或关单结果不明时保留库存并安排下一次查询。确认从未发起付款的过期订单可直接取消。取消先落定且已产生真实扣款时，沿用 Saga 退款处理，并记录对账结果。
- **REQ-004**: 每次付款尝试和每笔退款都有独立 ID。渠道请求发出后的超时视为结果未知，继续使用原渠道单号查询。成功退款与已预占退款金额的合计须小于等于实收金额，金额用整数最小货币单位，币种随尝试固化。
- **SEC-001**: 内部 RPC 沿用已有身份校验，独立公网回调使用所选渠道的验签协议。原始请求体验签通过后方可解密或应用业务数据，按渠道规范校验时间戳和密钥序列号，支持密钥轮换。回调、查单和重放统一核对商户、单号、金额、币种与渠道交易 ID。日志仅保留脱敏标识和错误类别。
- **CON-001**: 新消费者先部署，再开启新生产者。所有会改变旧状态机或数据基数的新事件走 `hmdp.trade.payment-command.v2` 与 `hmdp.payment.trade-result.v2`，对应消费者使用独立 `v2` 消费组。以付款为单位固定付款和退款协议，保留 `v1` 消费和重放直到存量排空。存量 `pending` 的关单控制事件使用 `v2` 并校验原付款协议、ID、订单号和金额。已进入 `v2` 的付款和退款继续由对应 Worker 完成，切回旧入口时先停新写入并排空关联任务。
- **GUD-001**: 保留 `POST /voucher-order/:id/payment` 和订单查询的已有字段、金额单位及所有权校验。新增返回字段时同步更新 `app/trade/rpc/trade.proto`、`app/gateway/api/gateway.api` 和契约测试。`closed` 通过现有的字符串 `paymentStatus` 返回。
- **PAT-001**: 本域状态和后续事件同事务提交。所有外部调用在事务外执行，通过稳定幂等键、行锁或条件更新吸收重复交付，Kafka 确认与本地提交之间的中断允许重放。

## 2. Implementation Steps

### Implementation Phase 1

- **GOAL-001**: 在模拟渠道跑通已确认订单的超时、查单、关单和库存补偿，完成 TEST-001。先交付 TASK-001，TASK-002 与 TASK-003 分域实现后联合验收。

| Task | Description | Completed | Date |
| --- | --- | --- | --- |
| TASK-001 | 在 `migrations/trade/028_payment_deadlines.sql` 加入 `payment_due_at` 和到期扫描索引。在 `internal/seckill/payment.go` 的 `StartPayment`、`internal/seckill/stock.go` 的 `insertOrder`、`internal/seckill/order_batch.go` 的 `persistOrderBatch` 落实窗口写入和逾期拒绝。已有 `pending` 付款以启用时刻加 15 分钟入队，历史已确认且 `unpaid` 的订单在首次付款时建立窗口。已取消但支付仍为 `pending` 的历史订单也进入查单，渠道已扣款则退款。其余历史记录按原状态迁移。 | ✅ | 2026-12-09 |
| TASK-002 | 在 `internal/payment/channel.go` 定义 `QueryPayment` 与 `ClosePayment`，在 `migrations/payment/004_simulated_channel.sql` 持久化可独立于回调送达的模拟渠道结果和查单任务。付款提交后 30 秒开始主动查单，测试环境每 30 秒复查未支付订单，到期立即安排查单。Payment Worker 查单与回调共用 `internal/payment/service.go` 的状态应用逻辑。关单与模拟扣款竞争时通过同一付款记录串行处理。第三方接入前使用可注入故障的模拟适配器。 | ✅ | 2026-12-09 |
| TASK-003 | 在 `internal/seckill/payment_expiry.go` 扫描到期订单，由 `internal/app/worker.go` 启动。通过 `internal/paymentsaga/event.go` 增加 `payment_close_requested`、`payment_closed`，以 `order_id` 分区并携带 `payment_id`、金额和币种。Trade 在订单锁下校验当前尝试，复用 `internal/seckill/lifecycle.go` 的库存回补和 Redis 补偿，写入独立的 `payment_timeout` 原因。渠道未知结果保留原单号并持久化下次查询时间。第 1 阶段按 30 秒周期复查，第 2 阶段由 TASK-006 接管失败重试和告警。 | ✅ | 2026-12-09 |

阶段 1 开关、部署顺序及复现命令见 [模拟支付与退款 Saga](phase-08-simulated-payment.md#付款超时主动查单与关单)。

```mermaid
flowchart TD
    A[订单确认后开启付款窗口] --> B{到期时已有付款尝试}
    B -->|无，且验明未发起| C[Trade 取消订单并回补库存]
    B -->|有| D[Payment 按原商户单号查单]
    D -->|已扣款| E[按支付成功结果推进 Saga]
    D -->|未支付| F[发起关单并核实结果]
    D -->|未知| G[保留库存并安排查单]
    F -->|确认关闭| C
    F -->|已扣款| E
    F -->|未知| G
    G --> D
```

### Implementation Phase 2

- **GOAL-002**: Worker 重启或 Kafka 失败后可恢复投递与重试，异常订单的消息与同分区其他订单可独立推进。完成 TEST-002 和 TEST-003。TASK-004 与 TASK-005 可并行，TASK-006 在两者可用后联调。

| Task | Description | Completed | Date |
| --- | --- | --- | --- |
| TASK-004 | 改造 `internal/paymentsaga/outbox.go` 的 `publishBatch`。两域的 `payment_event_outbox` 增加 `lease_until`、`lease_token`、`attempts` 和 `next_attempt_at`。使用 `FOR UPDATE SKIP LOCKED` 短事务领取到期批次，每订单只发送最早未确认事件，保留 `order_id` 分区键。事务外等待 Kafka 确认，再按领取令牌条件标记。初始租约 `30s`，发送预算 `5s`，过期可接管，重复事件由消费者幂等去重。 | ✅ | 2026-12-09 |
| TASK-005 | 改造 `internal/paymentsaga/worker.go` 的 `consume`。将有效消息先落入本域 Inbox，以事件 ID 去重，持久化成功后提交 Kafka 位点。格式永久错误写入 DLQ Outbox。业务冲突保存在 Inbox 并隔离到同订单级别，保留原顺序，其他订单可继续。相同事件 ID 内容冲突进入人工核查。重放入口校验允许的状态并记录操作者和处理原因。 | ✅ | 2026-12-09 |
| TASK-006 | 将 `internal/payment/deferred_refunds.go` 的固定扫描改为持久化到期任务，并统一调度查单与关单。记录尝试次数、下一次调度时间及最近错误。默认从 `5s` 以 2 倍指数增长，单次上限 `15m`，加 0%–20% 抖动且仍受上限约束。8 次失败或 24 小时未解决即告警并进入人工核查，保留原渠道幂等键和订单、款项状态。通过 `deploy/prometheus/microservices.rules.yml` 告警，指标覆盖最大积压时间、重试、人工核查和 DLQ。 | ✅ | 2026-12-09 |

部署、重放和验收命令见 [支付消息投递与异常恢复](phase-08-simulated-payment.md#支付消息投递与异常恢复)。

### Implementation Phase 3

- **GOAL-003**: 支持失败后重付与部分、多次退款。先交付 TASK-007，再并行实现 TASK-008 和 TASK-009，完成 TEST-004 和 TEST-005。

| Task | Description | Completed | Date |
| --- | --- | --- | --- |
| TASK-007 | 在 `migrations/trade/` 与 `migrations/payment/` 新增付款尝试表，以 `payment_id` 为主键，并约束 `order_id` 与尝试序号唯一。Trade 保存当前尝试 ID，付款尝试保存独立且稳定的商户单号、渠道、金额、币种和状态。迁移阶段 08 的唯一付款为第 1 次尝试，并按已结状态校验映射。 | ✅ | 2026-12-09 |
| TASK-008 | 改造 `internal/seckill/payment.go` 的 `StartPayment` 与 `ApplyPaymentResult`，为同一次发起请求持久化幂等键。仅允许已确认、在期限内且上一笔渠道尝试已明确失败或关闭的订单创建新尝试。迟到回调按原尝试归档，确认存在多扣时发起独立补偿退款，订单只认一笔有效收款。 | ✅ | 2026-12-09 |
| TASK-009 | 在 Payment 增加 `refunds`，存独立 `refund_id`、渠道退款单号、金额、幂等键和状态。在 `internal/payment/refunds.go` 的 `RequestRefund` 锁定原付款，原子预占本次退款额度，在 `ApplyRefundResult` 应用已确认结果。渠道结果未知时保留额度，确认失败后释放额度。原订单全额取消入口复用该流程，拒绝与在途退款合计超额。 | ✅ | 2026-12-09 |

部署、接口和验收命令见 [付款重试与部分退款](phase-08-simulated-payment.md#付款重试与部分退款)。

### Implementation Phase 4

- **GOAL-004**: 选定渠道后在测试环境完成真实协议的下单、查单、关单和退款。依赖 GOAL-001–GOAL-003，完成 TEST-006。TASK-010 的适配器与 TASK-011 的 HTTP 入口按已定渠道契约并行开发。

| Task | Description | Completed | Date |
| --- | --- | --- | --- |
| TASK-010 | 在 `internal/payment/channel.go` 增加下单、退款申请和退款查询，渠道适配器在 `internal/payment/channel/` 中独立实现。按所选渠道官方文档固定 SDK 或 API 版本，并覆盖支付成功、明确失败、未支付、已关闭和结果未知。传输超时后先查单，按渠道约定重试。 | 实现与本地验证完成，待测试商户验收 | |
| TASK-011 | 新建独立公网回调 handler `app/payment/callback/`，使用原始请求字节和渠道签名头验证证书或公钥及时间戳。校验业务字段后在本域事务内写入回调 Inbox，以渠道和回调 ID 去重，持久化后按渠道格式应答。向 `deploy/helm/hmdp/` 添加回调路由与密钥挂载配置，默认停用，通过测试证书轮换和双密钥窗口。 | 实现与本地验证完成，待测试商户验收 | |

渠道采用微信支付 API v3 Native。配置、密钥轮换及 TEST-006 验收进度见 [微信支付 API v3 Native](phase-08-simulated-payment.md#微信支付-api-v3-native)。

### Implementation Phase 5

- **GOAL-005**: 完成可审计账务、渠道对账和上线演练。TASK-012 可在 GOAL-003 后与渠道测试并行，TASK-013 依赖 TASK-010 和 TASK-012，TASK-014 依赖全部前置任务，完成 TEST-007 和 TEST-008。

| Task | Description | Completed | Date |
| --- | --- | --- | --- |
| TASK-012 | 在 `migrations/payment/` 增加账务凭证与多分录表，在 `internal/payment/ledger.go` 以渠道资金动作 ID 幂等入账。分别表达收款、退款、手续费、应收与结算，各币种借贷平衡。修正使用冲正凭证。迁移前先按付款尝试核对旧流水，作为模拟环境历史账务单独导入。 | 已实现，本地验收通过 | 2026-12-10 |
| TASK-013 | 在 `internal/payment/reconciliation.go` 按渠道账期下载交易与资金账单，记录文件摘要和下载时间。按商户、币种和渠道交易或退款单号匹配，产出单边、金额或状态差异。差异可查证、分派、重查和关闭，人工修正写入审计，重复跑同账期得到相同对账键。 | 已实现，本地验收通过 | 2026-12-10 |
| TASK-014 | 补充 `plan/phase-08-simulated-payment.md` 和部署说明，演练新旧事件与数据的混版本部署、停新交易、续处理在途任务及回退。首次真实资金前核对期初余额、日终余额、渠道清结算和权限，完成关单、退款与对账异常的运维演练。 | 本地迁移和回退演练通过，待商户验收 | 2026-12-10 |

账务科目、对账命令、阶段 4 回退和真实资金前的商户验收见 [支付账务和渠道对账](phase-08-simulated-payment.md#支付账务和渠道对账)。

## 3. Alternatives

- **ALT-001**: 复用秒杀预占超时扫描会共享同一个截止时刻和状态入口。付款超时采用 Trade 库中的独立付款窗口，以渠道关单结果作为库存处置条件。
- **ALT-002**: 只等支付回调会让漏通知的付款停在 `pending`。回调、主动查单与关单结果采用同一资金状态应用逻辑。

## 4. Dependencies

- **DEP-001**: 阶段 05 的订单取消和库存补偿、阶段 07 的按域库账号、阶段 08 的双向 Kafka Outbox 与 TEST-007。
- **DEP-002**: 第 4 阶段启动前确定渠道、测试商户、平台证书或公钥、签名密钥、退款和账单权限。模拟渠道支持第 1–3 阶段的运行验收。
- **DEP-003**: 第 5 阶段按所选渠道核定币种、账期切分、手续费、清结算规则和初始科目映射。

## 5. Files

- **FILE-001**: `internal/seckill/payment.go`、`internal/seckill/lifecycle.go`、`internal/seckill/store.go`、`internal/seckill/order_batch.go` 和 `internal/app/worker.go` 实现 Trade 生命周期。
- **FILE-002**: `internal/payment/`、`app/payment/`、`internal/paymentsaga/` 实现付款、退款、回调、消息与账务。
- **FILE-003**: `migrations/trade/`、`migrations/payment/`、`deploy/helm/hmdp/`、`deploy/prometheus/microservices.rules.yml` 提供滚动迁移和运行配置。
- **FILE-004**: `tests/contract/payment_stage08_test.go` 和 `scripts/payment-stage8.sh` 继续执行阶段 08 原验收，新增 `tests/contract/payment_production_test.go` 覆盖改造场景。

## 6. Testing

- **TEST-001**: 无回调但已扣款经查单收敛到 `paid`。未付款的已确认订单关单后才释放库存在 MySQL 和 Redis 各 1 件。查单超时、关单超时、回调与关单并发和延迟回调均不重复扣款或回补。单条落单与批量落单均生成付款期限，秒杀预占超时原回归通过。
- **TEST-002**: 在领取后、Kafka 确认后和本地写确认前分别强制终止 Relay。两副本续跑后，每事件至少投递一次，每资金动作只生效一次，同订单事件顺序正确。
- **TEST-003**: 投入非法载荷、重复 ID 不同载荷和业务冲突消息。确认受影响订单被隔离，同一分区健康订单继续，瞬时失败按计划退避，耗尽后可审计地重新调度。
- **TEST-004**: 首次明确失败后允许第二次尝试。首次结果未知时并发重付只保留原尝试。若已关闭的原尝试迟到且渠道确认扣款，只触发一次补偿退款。
- **TEST-005**: 对实收 `10000` 分并发发起 `3000`、`5000`、`3000` 分退款。任意时刻已成功与预占金额合计不超过 `10000` 分，重复请求复用原退款单，退款结果未知时保留占用额度。
- **TEST-006**: 使用测试渠道验证有效回调、证书或公钥轮换、错误签名、过期时间戳、事件重放、币种或金额不符及回调漏送。扣款、关单和退款状态由渠道查单与本地状态相互核实。
- **TEST-007**: 导入含扣款、部分退款、手续费、结算和已知差异的账单两次。凭证按币种借贷平衡，金额、单边与状态差异数量符合样本，重跑无重复分录。
- **TEST-008**: 在独立 Trade、Payment、MySQL、Redis、Kafka 环境运行 `scripts/stage7-local.sh payment`、`go test ./...`、`go vet ./...`。从阶段 08 带已付款、已退款、待付款、在途退款的快照升级，验证双读、重新投递和回退演练。

## 7. Risks & Assumptions

- **RISK-001**: 渠道超时可能已扣款，按未支付取消会造成资金与库存错配。持续用原单号查证，并保留异常单的人工处理记录。
- **RISK-002**: 引入租约后消息仍可能重复，多个 Relay 可能改变消息顺序。按订单限制未确认事件并验证 Worker 幂等行为。
- **RISK-003**: 回调、查单与对账可能同时观察到同一笔资金动作。共用资金动作唯一键和状态迁移条件，事务内禁止重复入账。
- **ASSUMPTION-001**: 初始值 `15m`、`30s` 与重试阈值用于模拟和首轮测试环境，真实渠道启用前按渠道限制及压测结果确认。

## 8. Related Specifications / Further Reading

- [阶段 08 模拟支付与退款 Saga](phase-08-simulated-payment.md)
- [阶段 05 Trade 联调与回退](phase-05-trade.md)
- [微服务改造总计划](upgrade-microservices-1.md)
- 渠道协议参考示例。[微信支付查单与关单实践](https://pay.wechatpay.cn/doc/v3/merchant/4054257695) · [微信支付官方 Go SDK](https://github.com/wechatpay-apiv3/wechatpay-go)
