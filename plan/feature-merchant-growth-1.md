---
goal: '验证热券高峰下的确认速度，打通单店付费券核销、日结与低峰增量评估'
version: '2.0'
date_created: 2026-12-29
last_updated: 2026-12-31
owner: '个人 Go 后端开发者'
status: 'In progress'
tags: [feature, merchant, growth, performance, availability, agent]
---

# Introduction

![Status: In progress](https://img.shields.io/badge/status-In%20progress-blue)

**先让顾客知道抢到没有，让店员扫两次也只核销一次，让店主当天能把账对上。** 阶段 1 已复测基线 `79fbf97` 并通过逐单对账。[采样开关对照](../docs/performance.md#2026-年-12-月-30-日逐单采样开销校准)各跑一轮，尚不能单独估算采样开销。阶段 3、4 已通过[单店核销](../docs/architecture.md#本地核销联调)与[日结和停售恢复](../docs/architecture.md#本地日结与停售演练)的本地模拟验收。阶段 5 已通过[退券提醒联调](../docs/architecture.md#本地退券提醒联调)，尚无两周点击数据，未启用候补占库存。阶段 6 已通过[附近可用券与召回对照](../docs/performance.md#2026-年-12-月-30-日附近可用券与检索召回)，暂缓影子索引，第 91 页 P99 仍约 1 秒。阶段 9 已通过[低峰实验本地模拟](../docs/architecture.md#本地低峰实验联调)，没有增量结论。

阶段 2 [三组共 63 轮](../docs/performance.md#三组有效轮总账)通过最终审计，均未满足常规券保护条件，不推广。[新版四组对照](../docs/performance.md#2026-年-12-月-31-日热券四组复验中止)第 43 轮因 673 次 HTTP 429 中止。[独立补充 41 轮](../docs/performance.md#2026-年-12-月-31-日热券独立补充观察)已核对，原失败保留。[同版配对 42 轮](../docs/performance.md#2026-年-12-月-31-日指定热券合桶对照)通过指定热券定向验收，均匀负载未证明无退化。合桶、预留和自适应均默认关闭。

阶段 7 的[原版六组](../docs/performance.md#六组正式轮)和[首轮分片试验](../docs/performance.md#特别关注分片正式轮)均未通过。12 月 31 日，[V3](../docs/performance.md#v3-两档正式结果) 的 1 万档达标，独立复测的 10 万档首见超标。[V5](../docs/performance.md#v5-两档复测) 的 10 万档首见仍超标，1 万档缺有效对照。分片和页间错峰均默认关闭。

阶段 10 已完成[活动审批与助手功能回归](../docs/performance.md#2026-年-12-月-30-日活动审批与助手验证)和[配对报告的自动化验证](../docs/performance.md#人工对照仍待验证)。尚无真人对照数据，助手保持关闭。

阶段 11 已通过[本地固定副本验收](../docs/performance.md#固定副本滚更与五轮故障演练)。[同版回归](../docs/performance.md#2026-年-12-月-31-日阶段-11-同版合并回归与补验)补齐了初次跳过的 122 项顶层用例，五域 SQL 和本机切换回退通过。专属三节点 kind 集群已验证查账隔离、消息排空、滚更连接预算及五轮故障恢复。真实支付渠道、自动扩缩容及跨二进制版本升级仍待验证。

| 里程碑 | 交付与验收 | 单人估算 | 前置与可并行项 |
|---|---|---|---|
| P0 交易与核销 | 阶段 1 基线 2–3 日、阶段 2 混压隔离 3–5 日、阶段 3 单店核销 3–4 日、阶段 4 日结 2–3 日。交付对照报告和付款到日结演示 | 10–15 人日 | 1 → 2、3 → 4 两线可并行，共用环境的测量串行 |
| P1 发现与可靠性 | 阶段 5 回流提醒 3–4 日、阶段 6 附近可用券 4–6 日、阶段 7 消息隔离 3–5 日、阶段 11 故障演练 3–5 日 | 13–20 人日 | 阶段 5、6 各依赖阶段 3，阶段 7 独立。阶段 11 按阶段 2、4、7 各自完成情况开始，不等 P2 |
| P2 商家经营 | 阶段 8 评价和看板 4–6 日、阶段 9 低峰实验 5–7 日、阶段 10 助手 3–5 日 | 12–18 人日 | 4 → 8 → 9 → 10，与 P1 可并行，发布按各域迁移顺序 |

基本工作共 **35–53 人日**，不含观察窗、等待访谈或外部审批，也不含仅在测量后才决定的升级。工期、预算样例和新阈值均为建议值，未经本轮实测。各阶段先交可复核的测量或功能证据，优化没有收益或回归不通过就保留原方案，记录未达标项。待条件满足再估算和启用可选任务。

## 1. Requirements & Constraints

- **REQ-001**: 以一家工作日 14–17 点客流偏少的饮品店为例，店主愿意拿 300 元补贴 60 人，每人 5 元。要回答的是多带来了多少次有效核销、每多一次花了多少，还是仅把晚间消费提前了。
- **REQ-002**: 在真实试点前访谈店主，复盘上次促销的时段、成本和自然到店判断，确认收银系统（POS）覆盖范围和授权。访谈不阻塞合成数据演练。[Shop 日 UV](../internal/shop/uv.go#L86) 仅估算独立访客。缺少自然到店记录时，只报告平台可见的同店全券净核销增量，不推断真实客流或利润。
- **REQ-003**: 沿用[购买入口](../app/gateway/api/gateway.api#L118)，试点仅覆盖新建、支持支付的单店秒杀券。区分销售期和使用期。202 表示受理，确认、付款、发权益、核销、退款各自留证，按订单号追踪未明结果。
- **SEC-001**: 商家只管理已授权门店和店员，店员只验核本店券，顾客只查本人数据。服务端校验身份、门店及资源归属。授权变更、核销、退款、活动审批和发布记录主体、请求号、版本、时间与结果，日志脱敏，禁存明文券码和凭据。
- **SEC-002**: 模型不得取顾客名单、执行 SQL、操作资金或直接发布活动。工具按登录态限定门店、时间窗和字段，拒绝模型自行扩大权限。
- **CON-001**: 沿用[单仓服务边界](../docs/architecture.md)，不新增服务、不跨库联表或开启跨域事务。旧订单不追发券。共享库未开启新功能时不得访问新表，首轮支付只接模拟渠道。
- **GUD-001**: 每阶段着手陌生实现前，按[协作规则](../AGENTS.md)复核同类仓库近期实质提交、许可证原文、关键源码、依赖与 Issue 或 PR。在对应任务记录固定版本链接、取舍与使用条件，授权不清不复制。
- **PAT-001**: 阶段内按任务号顺序执行，阶段之间只按列明的前置推进。通过对应 TEST 并归档证据后才填完成列和日期。条件未触发的任务保留空栏，记录测量结果和暂缓原因，不阻塞基本交付。

## 2. Implementation Steps

### Implementation Phase 1

- GOAL-001: P0 复现交易基线并逐单解释压测结果。TASK-001 至 TASK-004 顺序执行，2–3 人日。完整对照选空闲时段和端口，在 Linux 准备 Go、JDK、Python 3、OpenSSL 和 ripgrep（`rg`），确保能读取 `/proc/diskstats` 和 `/proc/meminfo`。导出 `MYSQL_BIN_DIR`、`KAFKA_BIN_DIR`。`REDIS_BIN_DIR` 默认 `/usr/bin`，仅服务发现需 `ETCD_BIN_DIR`。除数据和日志外另留 50 GiB 空闲空间，低于此值会触发 [disk_guard](../scripts/order-profile.sh)。验收见 TEST-001。

| Task | Description | Completed | Date |
|------|-------------|-----------|------|
| TASK-001 | 按 [TEST-001](#6-testing) 建立干净副本，复测[历史基线](../docs/performance.md#2026-年-12-月-8-日微服务订单确认基线)，参数用 `git show 9d19554:plan/phase-05-trade.md` 核对。[orders](../scripts/stage7-local.sh) 默认关闭 RPC，显式开启后走 Gateway、Trade RPC、Worker 共享库夹具，不含支付。两轮串行验收通过，共享主机限制见[复测结果](../docs/performance.md#2026-年-12-月-30-日订单确认基线复测)。 | 已完成 | 2026-12-30 |
| TASK-002 | 用 [buildPlan](../cmd/seckill-bench/plan.go) 按权重生成确定的逐请求清单，保存档位、计划序号、券和用户。[runSchedule](../cmd/seckill-bench/schedule.go) 按清单发压，[writeLog](../cmd/seckill-bench/log.go) 记录实际返回的订单号。[order_test_plan 和 run_million_orders](../scripts/million-orders.sh) 按清单建券、备库存，独立分档建库。超总量、单券用户不足或重复券用户对时发压前失败。 | 已完成 | 2026-12-30 |
| TASK-003 | [order_test_profile 和 order_test_profile_audit](../scripts/order-profile.sh)、[order_test_queues](../scripts/million-orders.sh) 及[报告 audit_requests 和 main](../scripts/order-profile-report.py)，按实际券号集合审计，去掉连续区间及笛卡尔积假设。保留严格模式，另增过载模式。[脚本](../scripts/stage7-local.sh) 允许隔离参数覆盖重置的数量门槛。锁库的 `order_test_age_backpressure` 只验功能。 | 已完成 | 2026-12-30 |
| TASK-004 | 扩展 [observeOrderConfirmation](../internal/seckill/metrics.go#L308)，在 [persistOrder](../internal/seckill/store.go#L124) 和 [persistOrderBatch](../internal/seckill/order_batch.go#L66) 成功提交后、Redis 收尾前，仅测试环境落盘轮次、进程代次、券号、订单号、`accepted_at_ms`、提交返回时间。离线取首次成功，核对缺样、重放和时钟偏差。重启前后计数分段，禁止订单号或券号作 Prometheus 标签。 | 已完成 | 2026-12-30 |

### Implementation Phase 2

- GOAL-002: P0 检验批量确认和热券隔离。TASK-005 至 TASK-008 顺序执行，3–5 人日，依赖 TEST-001。验收见 TEST-002。保留原默认配置，仅对显式指定的 V2 非试点热券提供合桶选项，不阻塞阶段 3。

| Task | Description | Completed | Date |
|------|-------------|-----------|------|
| TASK-005 | 扩展 [processMySQLOrderBatch](../internal/seckill/order_batch.go#L44) 和 [processOrderWindows](../internal/seckill/consumer_parallel.go#L87)。分列组批等待、满批率、逐单回退、库存更新、事务提交、逐条 Redis 收尾与位点提交。对齐 [order_test_lock_stats](../scripts/million-orders.sh#L226) 的锁等待增量及队列年龄，避免把生产端组批算成纯 Kafka 延迟。[同版配对](../docs/performance.md#常规券独跑与三券混压)已核对每千笔受理的库存更新和锁等待，采样缺口单列。 | 已完成 | 2026-12-31 |
| TASK-006 | 在[配置](../internal/config/config.go#L212)新增 `KAFKA_ORDER_WINDOW_SIZE`，0 继承并发。经 [Worker](../internal/seckill/worker.go#L87) 传入 `consumeOrderGroup`，仅多条批处理解耦窗口与槽。固定并发 4、组批 10 ms，[窗口 4 和 8 各七档三轮](../docs/performance.md#三轮限时确认数)已完成对照。三券混压时扩大窗口使限时吞吐中位数增加 15.7 笔/秒，三轮限时合计却从 8,652 降至 7,251 笔， 9916 较独跑下降 97.5%，保留原配置。并发 0 走旧消费者，[Helm 的 1](../deploy/helm/hmdp/values.yaml#L115) 保持单条。整窗完成才提交连续位点，失败保留重放。 | | |
| TASK-007 | [固定保护对照](../docs/performance.md#2026-年-12-月-31-日固定保护对照)已触发常规活动保护试验。[reserveStock](../internal/seckill/redis.go#L78) 先查重复返回原单。全片硬阈值保留待确认 2,048、Outbox 128、最老待确认 1,500 ms。通过后仅对指定 V2 非试点热券加[软阈值](../docs/orders.md#热券预留和自适应保护) 256、96、500 ms。支付、核销、查单不占新单额度。开关默认关闭。[RESERVE 首轮功能失败](../docs/performance.md#第-43-轮失败与补验边界)，原轮保留，不重试。[其余 20 轮](../docs/performance.md#补充轮逐档核对)已独立核对，旧组每秒 1,000 笔均匀负载缺完整三轮。新增[指定热券合桶](../docs/orders.md#指定热券批量扣桶)，仅在同一消费窗口重复出现目标券时合并扣桶。[同版配对](../docs/performance.md#2026-年-12-月-31-日指定热券合桶对照)通过定向热点、常规券保护和最终对账验收。 | 已完成 | 2026-12-31 |
| TASK-008 | [UpdateBudget](../internal/seckill/admission.go#L116) 每秒尝试按同片近 5 秒确认量与队首年龄调整热券待确认阈值。探测下限 64 不保证每秒吞吐。反馈超过 2 秒[仅保留硬限制](../docs/orders.md#自适应预算与回退)。用 [order_test_profile](../scripts/order-profile.sh#L32) 核对生效参数、动态变化、反馈丢失、回退次数和请求数。[独立补充 21 轮](../docs/performance.md#调额证据与采样限制)记录了混压下实际调额，未出现预算回退。合桶配对未启用自适应，未证明调额带来额外收益，保留默认关闭。 | | |

### Implementation Phase 3

- GOAL-003: P0 单店付费秒杀券核销。TASK-009 至 TASK-012 顺序执行，3–4 人日，可与前两阶段并行，前置为隔离 Trade、Payment 分库及模拟支付。验收见 TEST-003。

| Task | Description | Completed | Date |
|------|-------------|-----------|------|
| TASK-009 | 新建 `migrations/trade/032_redemption.sql`，保存商家门店、店员授权、试点规则、一单唯一权益和每权益唯一成功流水。[Create](../internal/voucher/service.go#L117) 仅允许新建单店付费秒杀券启用，销售与使用时段分别校验。新建 `migrations/payment/011_redemption_policy.sql`，付款尝试默认沿用旧规则。 | 已完成 | 2026-12-30 |
| TASK-010 | [Event](../internal/paymentsaga/event.go) 增加可选策略，先部署 [ApplyCommand](../internal/payment/service.go#L141) 持久化与 [RequestRefund](../internal/payment/refunds.go#L35) 拒绝试点独立部分退款，再启用 Trade 发送。[ApplyPaymentResult](../internal/seckill/payment.go#L204) 仅当前有效 Capture 同事务发权益，订单保持 `confirmed`。旧尝试迟到扣款幂等原路补偿，保留取消全退。 | 已完成 | 2026-12-30 |
| TASK-011 | 在 [Gateway](../app/gateway/api/gateway.api) 与 [Trade](../app/trade/rpc/trade.proto) 增加 `POST /voucher-order/:id/code`、`POST /merchant/verify`、`POST /merchant/redeem`、`GET /merchant/receipts/:requestId`。本人取随机码，建议有效 60 秒，绑定权益和门店，验券只读。码过期不影响已授权的历史回执查询。未登录 401，错店或撤权 403，冲突 409，过期 410。用[生成脚本](../scripts/generate-microservices.sh)更新接口。 | 已完成 | 2026-12-30 |
| TASK-012 | 新建 `internal/seckill/redeem.go` 的 `RedeemVoucher`。鉴权后按主体和请求号查回执，绑定权益相同返回原结果，相异拒绝。新请求沿用 [cancelOrderTx](../internal/seckill/lifecycle.go#L70) 锁序，旧模式先锁活动，再锁订单、权益并复核授权和有效期。原子写流水和已用状态，超过使用期未用显示已过期，首期仍允许未核销订单取消全退，例外售后转人工。取消先提交则作废权益，核销先提交则禁止普通取消。 | 已完成 | 2026-12-30 |

### Implementation Phase 4

- GOAL-004: P0 单店日结与可重放演示。TASK-013 至 TASK-016 顺序执行，2–3 人日，依赖 TEST-003。验收见 TEST-004。

| Task | Description | Completed | Date |
|------|-------------|-----------|------|
| TASK-013 | 先按[迁移顺序](../docs/data.md#核销迁移与授权)补齐 Payment 011、[012 查账索引](../migrations/payment/012_journal_lookup.sql)、[013 模拟渠道首次扣款时间](../migrations/payment/013_simulated_capture_time.sql) 和 Trade 032。旧行时间未知时单列差异。[Payment 协议](../app/payment/rpc/payment.proto)新增只读 `BatchGetJournals`，独立配置和鉴权，仅放行 mTLS 白名单内的 Trade 身份，不授模拟扣款权。每批最多 100 个 `payment_id`。[payment_journals](../migrations/payment/009_accounting.sql#L8) 取表头、发生和入账时间，`operational` 按动作域内 `action_id` 去重，金额只计 `payment_journal_lines` 借方，禁止借贷双算和跨库 JOIN。 | 已完成 | 2026-12-30 |
| TASK-014 | [DailyReport](../internal/seckill/reconcile.go) 与[分录核对](../internal/seckill/reconcile_journals.go)，按 Asia/Shanghai 零点到次日零点左闭右开、单位分。Trade 汇集单店全部相关支付尝试，按发生日核实收和成功退款、按使用日算核销，列已付未用、退款中及差异。迟到分录重算原日，跨日关联原单，冲正和金额不确定项单列，区分缺失与服务不可用。 | 已完成 | 2026-12-30 |
| TASK-015 | 在 [Gateway](../app/gateway/api/gateway.api) 和 [Trade](../app/trade/rpc/trade.proto) 新增商家管理接口 `PUT/DELETE /merchant/shops/:id/staff/:uid` 和 `GET /merchant/shops/:id/daily?date=YYYY-MM-DD`。仅已绑定店主可授权、撤权、查看本店明细。店员仅能验券、核销和查本人回执。 | 已完成 | 2026-12-30 |
| TASK-016 | [run_demo](../scripts/redemption-smoke.sh)，隔离分库预置店主，模拟买券、收款、扫码、丢响应重试和跨日对账。按[本地演练](../docs/architecture.md#本地日结与停售演练)排空后暂停 Payment Worker，让一笔退款跨越停售，保留核销和查账，恢复 Worker 后验证退款及旧券购买、支付与取消。保留增量表和流水。 | 已完成 | 2026-12-30 |

### Implementation Phase 5

- GOAL-005: P1 · 售罄订阅与退券提醒，3–4 人日，前置阶段 3。按 TEST-005 证明一笔回补最多产生一次事件，退订后不再收到新提醒。

| Task | Description | Completed | Date |
|------|-------------|-----------|------|
| TASK-017 | 按[迁移与回退](../docs/data.md#退券提醒迁移与回退)部署 [Trade 033](../migrations/trade/033_restock.sql)。[订阅接口](../docs/orders.md#退券提醒)支持本人查询、订阅和退订。只接受在售且售罄的 V2 试点券，按用户和活动唯一，重订递增版本并排到队尾。 | 已完成 | 2026-12-30 |
| TASK-018 | 已确认试点订单主动取消或付款超时，在[返库存事务](../internal/seckill/lifecycle.go)内冻结订阅截止序号。Redis 补偿成功后，`markResolutionSynced` 在同一事务将 `redis_synced` 从假改真并按订单写唯一回补事件。失败由 `pendingResolutions` 重试。 | 已完成 | 2026-12-30 |
| TASK-019 | [Trade Worker 派发](../internal/seckill/restock_dispatch.go)每批最多 20 人，按订阅序号持久化游标。复查资格、库存和有效期，按事件和用户去重，同用户同活动每小时最多一条。[本人站内提醒](../internal/seckill/restock_alerts.go)只记录首次点击及服务端判定的售罄状态，不经过 Social，不留货、不扣款。 | 已完成 | 2026-12-30 |
| TASK-020 | 条件二期，尚无两周点击数据，未实施候补占库存。若回补后连续两周每周至少 100 次提醒点击且半数以上点击时再次售罄，再评估 `internal/seckill/waitlist.go` 的 `OfferNext`。独立预留单占库存 10 分钟，接受转订单，超时或退出幂等释放并顺延。退出和原买家取消均不恢复优先资格。按活动核对总量等于可售、候补占用、订单占用之和，按预留号核对 Redis 与 MySQL，差异未清暂停递补。 | | |

### Implementation Phase 6

- GOAL-006: P1 · 附近可用券，4–6 人日，前置阶段 3。按 TEST-006 交付可翻页的附近券列表、召回和延迟对照。

| Task | Description | Completed | Date |
|------|-------------|-----------|------|
| TASK-021 | [Shop 候选查询](../internal/shop/nearby.go)新增 `NearbyCandidates`，保留原 `Nearby` 的 5 公里接口。新入口取 3 公里内候选，过滤人均价，按距离、门店 ID 升序。[游标](../internal/shop/nearby_cursor.go)绑定查询条件、索引版本及扫描位置，版本变化提示重查。 | 已完成 | 2026-12-30 |
| TASK-022 | [Trade 批查](../internal/seckill/nearby.go)每批最多 50 家，校验销售期、指定使用时段、可售状态和库存提示。[Gateway](../internal/app/nearby.go) 合并 `GET /nearby-vouchers` 的有券门店，每店一行，券按 ID 排序。每页最多 10 家或 3 批，仍有候选则返回游标。下单时[重新校验资格和库存](../docs/orders.md#试点下单复查)。 | 已完成 | 2026-12-30 |
| TASK-023 | 在[店名检索样本](../scripts/catalog-search.sql)补充转义通配符与逐项 ID 集核对，保留字面检索兜底。[三轮测量](../scripts/nearby_measure.py)记录命中、过期、深页的 P99、SQL 扫描行、RPC 次数和 Redis 慢重建命令，保留[两次未通过的采样](../docs/performance.md#两次未通过的采样)。 | 已完成 | 2026-12-30 |
| TASK-024 | 暂缓。三轮过期首页 P99 均未超过命中的两倍。后续仅在至少两轮超过两倍且对应窗口有慢重建命令时，试将 [buildGeoIndex](../internal/shop/geo.go) 改为后台每批 500 条写影子键。核验版本和条目数后原子切换，版本变化丢弃重建，保留旧键供回切。重放无差异且过期 P99 降低才启用。 | | |

### Implementation Phase 7

- GOAL-007: P1 · 让普通互动不被大作者投递拖慢，3–5 人日，独立。按 TEST-007 比较当前消息中心和 Feed，分别报告接口时延与投递时延。

| Task | Description | Completed | Date |
|------|-------------|-----------|------|
| TASK-025 | [消息探针](../docs/social.md#消息可见延迟探针)按 1 万、10 万特别关注者分别对照无大作者、同分区和跨分区，记录普通点赞与特关发帖的首见时间、HTTP 分档、漏发和已发错误。[V5 复测](../docs/performance.md#v5-两档复测)的 1 万同分区组有 4,293 次 503，缺期末库存审计，未启动跨分区组。 | | |
| TASK-026 | 跟踪 [deliverMessage](../internal/social/message_worker.go) 每页 256 人、分区积压、最老事件年龄和提交等待。[串行等待下界](../docs/performance.md#同分区等待下界)已证实同分区长事件占用。[V3 两档复测](../docs/performance.md#v3-两档正式结果)已核齐特关缓存失效页，只有 1 万档达标。V5 的 10 万档慢消息中，拉取前耗时占首见总耗时的 75%–80%，包含发送等待，尚不能确定瓶颈。 | | |
| TASK-027 | 同分区等待下界超过对照可见 P99 的 110%，已试验[分库消息分片](../docs/social.md#特别关注消息分片)。[Social 030](../docs/data.md#特别关注消息迁移与回退) 与 [EnqueueMessageFanout](../internal/social/message_fanout.go) 已合入，默认关闭。任务和分片持久化后提交位点，按游标落消息并复核资格。重启、退订、重订与重放回归通过。[V5](../docs/performance.md#v5-两档复测) 固定错峰时，10 万档同分区、跨分区普通首见 P99 较对照分别上升 93.67%、112.65%。分片和页间错峰现须分别显式开启，默认均关闭。开关调整后只安排兼容验证，未重跑两档正式轮。 | | |

### Implementation Phase 8

- GOAL-008: P2 · 核销后评价和经营看板，4–6 人日，前置阶段 4。按 TEST-008 给出可逐单复核的单店漏斗和评价汇总。

| Task | Description | Completed | Date |
|------|-------------|-----------|------|
| TASK-028 | [Trade 034](../migrations/trade/034_reviews.sql) 按权益唯一保存评价。[评价接口](../docs/orders.md#曝光与核销后评价)限制已核销的本人订单，评分 1–5，按原键和内容重放。售后与冲销仅允许另行授权的内部操作，冲销后排除该评价再算有效星级和均分。 | 已完成 | 2026-12-30 |
| TASK-029 | [事件与聚合](../internal/growth/metrics.go)按来源和事件标识去重。确认与订单同事务，按本店订单、回执、支付结果收件箱和只读查账分录重算。按阶段列人数、笔数、分和分母，未封账曝光或缺失事实按[看板口径](../docs/payments.md#经营看板口径)显示未知。 | 已完成 | 2026-12-30 |
| TASK-030 | [经营看板](../internal/seckill/dashboard.go)只允许本店有效店主查询，列截止时间、发生日与原订单归因，差异仅展示脱敏引用和金额。不把跨日人数相除当作同批转化率。当前仅模拟样本，未取得店主访谈或 POS 数据。 | 已完成 | 2026-12-30 |

### Implementation Phase 9

- GOAL-009: P2 · 饮品店低峰营销实验，5–7 人日，前置阶段 8。按 TEST-009 证明分组不漂移、预算不超扣，证据不足时只显示事实。

| Task | Description | Completed | Date |
|------|-------------|-----------|------|
| TASK-031 | [Trade 035](../migrations/trade/035_growth.sql) 增加价格列和六张表，已验证[存量升级](../docs/data.md#低峰实验迁移与回退)。内部审批事务 [Assign](../internal/growth/experiment.go) 校验店主及版本，冻结新客、召回或低峰资格、时区、窗口与每组样本下限，按店、实验、用户稳定散列二分并落库。 | 已完成 | 2026-12-30 |
| TASK-032 | [Claim](../internal/growth/quota.go) 复核本人、实验组、原店主授权、规则和时效。名额、预算与唯一资格同事务写入，每人 500 分，60 份共 30,000 分。有效期内重放不重复预留，未使用、取消和退款不回收再发。 | 已完成 | 2026-12-30 |
| TASK-033 | [原价和优惠选择](../docs/orders.md#低峰实验资格与下单)随预占、Outbox 和 Kafka 传递。单笔与批量确认均由 [BindOfferTx](../internal/growth/bind.go) 固化价格，优惠资格只绑一单。失效拒绝，身份核实后补偿，禁止自动转原价。[StartPayment](../internal/seckill/payment.go) 优先读应付快照，保留旧单兼容，重付、退款和日结按原金额核对。 | 已完成 | 2026-12-30 |
| TASK-034 | [Estimate](../internal/growth/report.go) 按全体入组者比较上海工作日 14–17 时同店全券净核销，另列相邻时段与全天。按组按人重采样，低峰增量与区间下界均为正才给单位成本，全天独立判断。[报告](../docs/data.md#低峰实验报告)缺覆盖、样本不足或有库存干扰时只报事实。 | 已完成 | 2026-12-30 |

### Implementation Phase 10

- GOAL-010: P2 · 商家助手，3–5 人日，前置阶段 9。按 TEST-010 比较人工和辅助操作，保留普通表单为独立入口。

| Task | Description | Completed | Date |
|------|-------------|-----------|------|
| TASK-035 | [诊断逻辑](../internal/growth/assistant.go)只读本店策略指定的发生日看板与参考实验，列明样本、时间与来源。目标售罄、库存干扰、支付异常、缺数、无净核销或无可靠对照时阻断。功能回归通过，[只读报告](../cmd/campaign-trial/report.go)可核对工具顺序和引用，待真人配对验证。 | | |
| TASK-036 | [本地助手](../docs/architecture.md#本地活动审批与助手联调)只可按规则预填或退回普通表单，不接受自由 SQL、模型定价和写工具。正向预填与 3 秒超时已用合成证据、Gateway 和 Trade RPC 替身验证。待真人对照，默认关闭。 | | |
| TASK-037 | [Trade 036](../docs/data.md#活动审批迁移与回退) 已验证新建与旧库升级。[普通表单](../docs/orders.md#店主预览与发布活动)由店主预览并明确确认，重新校验授权、内容摘要、时限与预算，按操作人和请求号幂等。真实本地分库已验发布和停售重放。待人工对照审批轨迹。 | | |

### Implementation Phase 11

- GOAL-011: P1 · 可靠性和发布回退，3–5 人日。交易确认、支付核销、消息分别依赖阶段 2、4、7，可分开演练，不等经营实验。按 TEST-011 出具连接预算和恢复审计。

| Task | Description | Completed | Date |
|------|-------------|-----------|------|
| TASK-038 | [连接预算与滚更采样](../deploy/kubernetes/README.md#滚动更新连接预算)已核算固定副本、HPA 与 KEDA、支付回调及新旧副本重叠。保留前两次漏采记录。[固定副本复验](../docs/performance.md#固定副本滚更与五轮故障演练)采齐 591/591 份池指标，升级、回退各覆盖 10/10 个 Deployment 的新旧副本重叠。 | 已完成 | 2026-12-31 |
| TASK-039 | [Social Worker 积压观测](../deploy/kubernetes/README.md#social-worker-积压观测)中，单 Worker 的消息三分区各积压 33 条。从开始回滚持锁事务计，0.649 秒内首次观察到全部追平。核对 99 条唯一通知，3 条重放均保留已读。新增消息 KEDA 触发条件未达到，按 PAT-001 暂缓。仅在固定副本排空不足且连接有余量时再评估，按分区和预算限顶，验证跨节点消费及失败退回固定副本。 | | |
| TASK-040 | [故障恢复演练](../deploy/kubernetes/README.md#故障恢复演练)五轮逐一注入、撤销并排空，均无需人工恢复。归档复验通过，[逐轮对账](../docs/performance.md#固定副本滚更与五轮故障演练)记录了 34 笔请求、33 笔受理和 33 笔确认，其中 1 笔确认后取消。 | 已完成 | 2026-12-31 |
| TASK-041 | [五域 SQL 验收](../docs/data.md#2026-年-12-月-31-日五域-sql-验收)与[本机同库切换回退](../docs/data.md#2026-年-12-月-31-日同库升级与切换回退)通过，保留 Social 首轮监听失败记录。集群停售期间[只读查账](../deploy/kubernetes/README.md#发布配置)的 mTLS 与访问隔离检查 16/16 符合预期。Social 连接超时无法单独证明 CNI 拦截，空查账未验证交易金额。[集群升级与回退](../docs/performance.md#固定副本滚更与五轮故障演练)使用同一镜像的两个标签，跨版本兼容性仍须按 DEP-003 验证。 | 已完成 | 2026-12-31 |

## 3. Alternatives

- **ALT-001**: 同步事务防重可用于小流量对照。保留当前 Redis 预扣、Outbox 与异步确认，先测等待位置，再决定是否扩消费窗口、预留常规活动额度。不能仅根据 Kafka lag 扩分区。
- **ALT-002**: 退券先提醒。候补会增加占用、超时释放和对账状态，仅在 TASK-020 条件满足后另估。搜索先保留字面匹配，索引方案必须通过召回回归。
- **ALT-003**: 先由 Go 用例或 RPC 提供受限工具，多客户端确需复用时再评估 MCP。如果访谈显示售后查单更耗时，可先整理付款、取消、退款时间线，未知转人工，模型不得裁决退款。

## 4. Dependencies

- **DEP-001**: 用隔离 MySQL、Redis、Kafka 和模拟支付，服务发现另备 etcd。按[生成与验证](../docs/architecture.md#生成与验证)准备工具链和路径变量。API 或 proto 变更后依次执行 `bash scripts/generate-microservices.sh`、`bash scripts/generate-microservices.sh --check`、`go test ./...`、`go vet ./...`。任一步非零先修复再联调。
- **DEP-002**: 依次运行 `scripts/user-gateway-smoke.sh`、`scripts/stage7-local.sh microservices-db` 和对应业务脚本，检查退出码、审计与错误日志。共享库夹具只验证原链路，分库试点另验域间权限和模拟支付。集群演练需独立命名空间、指标服务及 KEDA，缺少环境时单列未验项。
- **DEP-003**: 存量库先关新入口、暂停受影响写入、排空并停对应 Worker，备份和核对行数。先按序迁移 Payment 011、012、013 和 Trade 032，核对存量后再部署新版 Payment、Trade 与 Gateway。新版 Payment 各进程启动依赖 011、013，启用独立查账监听还需 012。按[退券提醒迁移与回退](../docs/data.md#退券提醒迁移与回退)先排空旧补偿、停写再升 Trade 033，全部 Trade RPC 和 Worker 同步启用提醒，禁止新旧混跑。后续按阶段应用 034、035，再按[活动审批迁移与回退](../docs/data.md#活动审批迁移与回退)独立升 036。Social 030 仅按[分库分片迁移与回退](../docs/data.md#特别关注消息迁移与回退)在隔离库执行。先部署兼容读端，再启写端与 Worker，小流量验证后开入口。失败先关新入口，保留在途订单、原权益查验、补偿及退款，核清差异后回退到能读新数据的版本。已有新写入时不删表、不覆盖恢复，未写入才允许用备份还原。

## 5. Files

- **FILE-001**: [Gateway 契约](../app/gateway/api/gateway.api)、[Trade](../app/trade/rpc/trade.proto)、[Payment](../app/payment/rpc/payment.proto)、[Shop](../app/shop/rpc/shop.proto) 与[应用装配](../internal/app/trade.go)同步更新，生成文件由脚本维护。迁移按 [Trade](../migrations/trade/)、[Payment](../migrations/payment/)、[Social](../migrations/social/) 分域。
- **FILE-002**: 服务入口和指标写入[架构](../docs/architecture.md)，权益、核销和回流写入[订单](../docs/orders.md)，扣款与退款写入[支付](../docs/payments.md)，消息与 Feed 写入[社交](../docs/social.md)，统计口径与跨域同步写入[数据](../docs/data.md)，部署与回退写入[集群说明](../deploy/kubernetes/README.md)。写清前置、默认值、身份、命令、成功信号和失败处置。
- **FILE-003**: [性能记录](../docs/performance.md) 保留历史基线、最新对照和未通过项。逐轮记录日期、提交、环境、负载、分母、失败、限制及回退决定，原始样本只放本地 `runtime/`。各阶段完成后合并长期结论，清理本计划失效步骤，不另建活动计划。

## 6. Testing

- **TEST-001**: 2026-12-30 已通过[基线复测](../docs/performance.md#2026-年-12-月-30-日订单确认基线复测)、[非连续券加权及过载对账](../docs/performance.md#2026-年-12-月-30-日开发版逐单确认与背压)和[同版采样校准](../docs/performance.md#2026-年-12-月-30-日逐单采样开销校准)。开启组 360 万条唯一确认样本与订单逐笔相符，2 秒达标数与累计桶一致。数量越界、漏发、重放、缺样及代次异常另用定向单测和离线回放检验。保留默认关闭设置。

  复现时选择没有其他压测或联调的独立时段，从仓库根目录建立 TASK-001 的干净副本，串行运行两组命令。先跑 30 用户 × 100 活动的小样本，仅校验流程，通过后再跑完整对照。开发副本用相同参数校准打点开销。

  按本机磁盘布局选择快速临时盘。基线和开发副本分别使用独立的 `STAGE7_RUNTIME_DIR`，保持路径简短，避免超出 MySQL 套接字路径长度限制。下面的 `/tmp` 仅为示例，运行前按本机布局调整。脱敏证据另存于仓库 `runtime/`。

  ```bash
  root=$PWD && mkdir -p "$root/runtime" &&
    archive=$(mktemp -d "$root/runtime/p0.XXXXXX") &&
    run=$(mktemp -d /tmp/p0-run.XXXXXX) &&
    export STAGE7_RUNTIME_DIR="$run" &&
    base=$(mktemp -d /tmp/p0.XXXXXX) &&
    git worktree add --detach "$base/src" 79fbf97 && cd "$base/src" &&
    export GOMAXPROCS=12 ORDER_TEST_TRADE_RPC=1 ORDER_TEST_DURABLE=1 ORDER_TEST_CLUSTER=1 &&
    export KAFKA_ORDER_PROCESS_CONCURRENCY=4 KAFKA_ORDER_MYSQL_BATCH=true KAFKA_RELAY_BATCH=16 &&
    export ORDER_TEST_BUCKETS=16 ORDER_TEST_REDO_CAPACITY=536870912 ORDER_TEST_MAX_ORDERS=10000000 &&
    export ORDER_TEST_ACCEPTED_IDS=1 ORDER_TEST_ALLOW_MISSED_PPM=1000 &&
    ORDER_TEST_USERS=30 ORDER_TEST_ACTIVITIES=100 ORDER_TEST_SCHEDULE=100@30 scripts/stage7-local.sh orders &&
    ORDER_TEST_USERS=36000 ORDER_TEST_ACTIVITIES=100 ORDER_TEST_SCHEDULE=2000@1800 scripts/stage7-local.sh orders
  ```

  按轮次整理 `$run` 下的版本、硬件、配置、原始日志、停发后排空时间及差异，去掉凭据和敏感信息后归档到 `$archive`。核对归档完整后运行 `cd "$root" && git worktree remove "$base/src" && rmdir "$base"`，仅清理本次创建的干净副本。清理失败时保留现场，不强删。复测开发副本前重新创建 `run` 和 `archive` 并更新 `STAGE7_RUNTIME_DIR`。开发版先用[小样本](../docs/performance.md#开发版秒杀逐单复验)核对清单，再用同一快照逐轮运行完整负载，分别设 `ORDER_TEST_CONFIRMATIONS=0`、`1`，其他发压参数不变。

  - 各档各活动列计划、漏发、实发、各类拒绝、未知、受理、最终确认。严格要求实发全受理，过载仅接受预先列明的背压。漏发单列，超配置上限该轮无效。超时及未知按券用户对和订单号追查，不推定失败。逐单核对库存、领取资格、位点和样本，无超卖、重复、未解释差异。
  - 建议指标为全程受理后 2 秒内确认的唯一订单数除以发压总秒数，计入停发后达标订单。缺样、重启断档或时序异常不作性能结论。覆盖非连续券号、权重偏斜、数量越界、重放和漏发。

- **TEST-002**: 2026-12-30 至 31 日，[W4、W8 和 FIXED](../docs/performance.md#三组有效轮总账)同版 63 轮实发 11,664,000 笔，受理并最终确认 11,180,139 笔，限时确认 9,798,582 笔。W4 有一轮 `OVERLAP` 作废后同参数补跑。FIXED 混压限时中位 212.50 笔/秒，9916、9901 较独跑分别下降 92.73%、92.33%。三组均未达标，触发 TASK-007、TASK-008。12 月 31 日新版 `be170a149a0a` 的[定向用例与四组预检](../docs/performance.md#定向验证与小流量预检)通过。[正式对照](../docs/performance.md#新版有效轮对照)仅 W4、FIXED 共 42 轮有效，均未达常规券门槛。第 43 轮 RESERVE 出现 673 次 HTTP 429，保留原始 `FUNCTIONAL_FAILURE`，不重试、不计成绩。原未启动的 41 轮于同日完成[独立核对](../docs/performance.md#混压时常规券和热券的取舍)。静态预留和自适应混压限时中位数为 632.7、580.4 笔/秒，9916 较独跑分别下降 1.57%、0%，均背压约八成请求。补充记录不替代原轮。**原四组序列未通过。**
  - 原对照采用 V2、24 分区，每组独立跑 3 轮取中位数。100 个活动合计分别发 1,000、2,000、3,000 笔/秒各 180 秒，另发 4,000 笔/秒 30 秒。热点专测 30 秒，常规秒杀券 9916、9901 各 100 笔/秒先分别独跑，再同时叠加 9900 热券 2,800 笔/秒，共 90,000 笔，三券库存充足，每券至多 10 万不同用户。9900 与 9916 同 Redis 片，9901 跨片，Kafka 按订单号分区。对照默认、固定、预留与自适应组，另测反馈过期、提交失败重放。仅整体限时吞吐较基线提高、9916 较独跑跌幅 ≤5% 且 TEST-001 对账通过才推广。
  - **独立配对通过指定热券定向验收。** 2026-12-31，[同版快照 `ef9b0aacf049`](../docs/performance.md#配对设计与门槛)固定静态预留、窗口 4 和原负载，只切换 `SECKILL_MYSQL_HOT_BATCH_BUCKET`。专库 3 例 `-race` 无跳过，预检 2 轮不计成绩。独跑和混压共 18 轮，两组均触发软拒绝，开启组三轮混压均有合桶提交。整体限时吞吐中位数 481.67→2,096.77 笔/秒，背压率 83.94%→30.11%，9916 较独跑跌幅 4.63%→0%。满足吞吐提高、背压率降低、开启组 9916 跌幅 ≤5% 及 TEST-001 对账条件。
  - [均匀四档](../docs/performance.md#均匀负载与失败记录)24 轮有效，另保留 1 次未发压的 `PRELAUNCH_ENV` 和同参数单次补跑证据。每秒 3,000 笔档限时吞吐下降 1.70%，未证明均匀无退化。按 PAT-001 仅完成 TASK-005 观测核对和 TASK-007 定向保护，TASK-006 扩窗与 TASK-008 自适应未达推广条件。
- **TEST-003**: 2026-12-30 已通过[单店核销联调](../docs/architecture.md#本地核销联调)。环境为 `79fbf97` 加本轮工作区变更、Go 1.27.1、独立 Trade 和 Payment 库、Redis 和本地模拟支付。五个包的竞态测试通过 50 个顶层测试和 56 个子测试，零跳过。两项付款时限测试、旧券支付契约及核销契约均通过。
  - 同券 100 次并发扫码只写入一笔核销。模拟丢响应后同号重试取回原回执。码过期仍可授权查回执，异权益复用同号、错店、撤权和过期核销均被拒绝。取消与核销竞态只有一方成功。
  - 重复扣款通知、旧尝试迟到扣款补偿、拒绝独立部分退款、使用期满未核销取消全退和旧券回归均通过。HTTP 试点两笔模拟扣款，一笔核销，一笔取消全退。退款完成后再次取消保留原取消时间，退款流水仍只有一笔。两份库存审计均为 `consistent`。
  - 全仓 `go test ./...` 最初跳过 54 项，网关、分库和支付夹具合计补验 39 项。另 15 项待专用环境补验，涉及 Social 12 项、Shop 2 项、User 1 项，未计入通过数。
  - 按 DEP-001 和 DEP-002 准备本地工具并依次执行前置检查。在项目根目录运行下列命令，脚本自动设置独立库和 Redis 地址，分别验证 Trade 031、部分应用 032 和完整 032。逐项检查 `SKIP`、两份验收日志和两份库存审计。

  ```bash
  HMDP_REDEMPTION_TEST=1 HMDP_PAYMENT_EXPIRY_TEST=1 HMDP_PAYMENT_ATTEMPTS_TEST=1 \
  HMDP_PAYMENT_PROVIDER_TEST=1 HMDP_PAYMENT_ACCOUNTING_TEST=1 HMDP_PAYMENT_DELIVERY_TEST=1 \
  scripts/stage7-local.sh payment
  ```

- **TEST-004**: 2026-12-30 已通过[本地日结与停售演练](../docs/architecture.md#本地日结与停售演练)。正式轮按序迁移 Payment 011–013 和 Trade 032，验证店主权限、跨日补查、缺失与金额异常、冲正、查账中断、停售期间核销和在途退款恢复。两张试点券合计 4 笔扣款 6,200 分、2 笔退款 3,100 分、2 笔核销 3,100 分。旧券回归及 5 份库存审计通过。仅验本地模拟，[前两轮库存偏斜超时和诊断轮](../docs/performance.md#2026-年-12-月-30-日库存桶偏斜回归)未计入通过结果。

- **TEST-005**: 2026-12-30 已通过[本地退券提醒联调](../docs/architecture.md#本地退券提醒联调)。隔离三主节点 Redis Cluster 上的五项竞态测试与单机 Redis V2 的 HTTP 契约均通过。重复取消仅一条事件，重订、退订、限频、派发中断与补偿重试符合预期。三份库存审计一致，待补偿均为 0。未验证候补占库存，若启动 TASK-020 再测接受与超时竞态及退出后不复活。
- **TEST-006**: 2026-12-30 已通过[本地附近券联调](../docs/architecture.md#本地附近券联调)。91 页遍历含空页续查，900 家、953 张券与全量结果一致。五个店名样本的字面检索兜底 ID 差集均为空。[三轮对照](../docs/performance.md#首页与第-91-页延迟)共 2,304 次请求全部通过，未触发 TASK-024。第 91 页 P99 仍约 1 秒，待单独测量 GEO 深分页耗时。
- **TEST-007**: **未通过。** 2026-12-30 [原版六组](../docs/performance.md#六组正式轮)两档同分区均有观察超时，10 万档两组未排空。[首轮分片](../docs/performance.md#特别关注分片正式轮)两档均无效，1 万跨分区发压不完整，10 万两组缓存失效超时。独立重启和重放用例通过。旧链路[独立缓存轮](../docs/performance.md#3c298c0-独立纯缓存对照)漏发 510 次、503 共 11 次，不能替代新版结果。
  - 12 月 31 日，[V3 的 1 万档通过](../docs/performance.md#v3-两档正式结果)，随后 10 万对照无效，整套保留 `NOT_ACCEPTED`。同版独立 10 万档有效但未达标。[V4](../docs/performance.md#v4-错峰写页复测) 和 [V5](../docs/performance.md#v5-两档复测) 均未取得两档达标结果。V5 的 10 万档 HTTP 目标全部通过，普通首见 P99 却较对照上升 93.67%、112.65%。1 万档同分区组无效。各版独立判定，按 PAT-001，TASK-025 至 TASK-027 的完成栏和日期留空。
  - 各组按[原负载](../docs/performance.md#特别关注分片正式轮)跑 900 秒，每秒 360 次社交、5 笔秒杀。按 324,000 次计划社交操作计漏发和已发错误，合计 ≤0.1%。分档成功请求 P99 要求 Feed ≤50 ms、`/messages` 首屏 ≤200 ms。普通首见 P99 较同档无大作者对照恶化 ≤10%。重启、重放、退订、重订后无重复、无错误追发，已读不变。
- **TEST-008**: 2026-12-30 已通过[评价和经营看板本地模拟验收](../docs/architecture.md#本地评价与经营看板联调)。重复上报、评价限制、封账缺口、越权、断流和退款恢复均通过。两日净额 3,100 分，业务冲销 1 笔后净核销 1 笔，保留 1 条有效五星。5 份库存审计一致。
- **TEST-009**: 2026-12-30 [本地模拟通过](../docs/architecture.md#本地低峰实验联调)。保留[首次超时和同源码重跑](../docs/performance.md#2026-年-12-月-30-日低峰实验联调重跑)，首轮未定因。61 人争 60 份共 30,000 分。覆盖重放、越权、伪造、版本、并发绑定与回滚、调价、核销、退款、停售和过期补偿。固定样本验证未曝光者、时段迁移、非正增量和区间门槛。正式模拟观察未结束，库存和曝光覆盖未知，无增量或单位成本结论。
- **TEST-010**: **自动化验证完成，真人对照待验。** [七步功能回归](../docs/performance.md#正式分库功能回归)和[只读报告合成验证](../docs/performance.md#人工对照仍待验证)通过，尚无真人记录，TASK-035 至 TASK-037 保留空栏。使用[配对演练](../docs/architecture.md#离线配对演练)交替操作普通表单与助手，每组 13 例（4 应发布、9 应拒绝），核对工具顺序、引用、修正与审批结果。缺数、提示注入、越权、超时、超预算、过期和重放不得导致未授权发布。仅在真人配对的全组完成时间中位数下降、修正次数不增、正确发布率不降且无未授权发布时考虑保留助手。
- **TEST-011**: **2026-12-31 本地固定副本验收通过。** 2026-12-30 离线预算与模板检查符合预期，28 组非法查账配置均被拒绝。12 月 31 日，源码清单 `4fe42c9b23f2` 的[补验](../docs/performance.md#退券提醒补验)覆盖初始跳过的 122/122 项顶层用例。kind 固定副本下的[消息排空](../deploy/kubernetes/README.md#social-worker-积压观测)、[滚更容量与故障恢复](../docs/performance.md#固定副本滚更与五轮故障演练)通过。范围限于本地模拟支付和同一二进制的双标签发布。真实支付渠道、自动扩缩容和跨二进制版本升级仍待验证。
  - 分轮滚更、阻断 Kafka、切换 Redis 主节点、丢弃模拟支付回调和重启消息 Worker。每轮恢复后积压均回到注入前水平。对照客户端 202 清单、数据库订单、核销与模拟渠道流水，预占丢失、已确认丢失、重复核销、资金差异、未决单和未解释差异均为零。若出现已确认丢失、重复核销、资金差异或未解释差异，停止扩容并回退。

## 7. Risks & Assumptions

- **RISK-001**: 异步预占在故障中可能丢失，客户端必须能查最终状态。对结果未明的请求先追查，禁止按失败直接重下。历史[十分钟交易对照](../docs/performance.md#十分钟容量对照)中，3,000 笔/秒时 HTTP P99 为 10 ms，确认 P99 桶上界为 192 秒，停发时仍有 295,018 笔未确认，不能外推当前容量。
- **RISK-002**: HPA、KEDA 默认关闭。离线渲染两者同时开启的配置，单次滚更需 MySQL 应用连接 269，叠加支付回调为 275/275，已无余量。该值来自模板核算，新增池或副本前须重新核算并核对实例实际负载。
- **ASSUMPTION-001**: 名额上限会稀释触达率，需报告入组、实际曝光、领券和核销，不以领券者对未领券者代替随机对照。没有真实商家或足量数据时只交计算样例，无法判断经营收益。

## 8. Related Specifications / Further Reading

**交易和核销。** 用 [MySQL 事务优化](https://dev.mysql.com/doc/refman/8.0/en/optimizing-innodb-transaction-management.html)核对阶段 2 的提交成本，用 [AWS 公平队列](https://aws.amazon.com/blogs/compute/building-resilient-multi-tenant-systems-with-amazon-sqs-fair-queues/)对照常规活动隔离。阶段 3 参考[抖音核销工具](https://developer.open-douyin.com/docs/resource/zh-CN/mini-app/open-capacity/solutions/life-service-solutions/verification-tool)的店员扫码和回执查询。

**产品做法。** [美团门店点餐核销](https://developer.meituan.com/isv/announcement/detail?dockey=anno-all&id=announcement-1502)可对照核销入口。[DoorDash 智能营销](https://merchants.doordash.com/en-au/blog/behind-the-scenes-smart-campaigns)在分配预算时考虑顾客原本就会购买的可能性，属于营销思路。[美团在线对照实验](https://tech.meituan.com/2025/05/22/meituan-AB-Online-Controlled-Experiment-01.html)可对照分流和评估。

**[单店经营分析](../docs/architecture.md#单店经营分析)的开源复用。** 工作台移植指标比较、会话管理和单券试算逻辑，另用独立预检工具调用本机 SQLBot 读取器。

- Rill 的 [Go/MCP 指标摘要](https://github.com/rilldata/rill/blob/main/runtime/ai/metrics_view_summary.go)先鉴权，[12 月 3 日 PR](https://github.com/rilldata/rill/pull/10252)缩减大量指标。工作台将 [TypeScript 排行榜](https://github.com/rilldata/rill/blob/8e8751bd73d945f36e0aae5d77a39f7359706eac/web-common/src/features/dashboards/leaderboard/leaderboard-utils.ts)的比较值整理和最大值计算移植到 [rill.js](../internal/merchantdesk/rill.js)，改用本店每日数据，处理缺测和零基期。保留 [Apache-2.0 全文](../internal/merchantdesk/licences/rill.txt)。
- Nexscope 的[退款费用修复](https://github.com/nexscope-ai/eCommerce-Skills/commit/55c38c0fcc487d68041199cbd6a6c70fdd3d1f8a)反映平台费率容易混用。[tools.js](../internal/merchantdesk/tools.js)移植其 [Python 单品保本和定价算法](https://github.com/nexscope-ai/eCommerce-Skills/blob/dac94bc9f9d79def23a306738f3762d1ff834fe3/profit-margin-calculator/profit-margin-calculator-shopify/scripts/calculator.py)，去除预设平台费率，按分和基点计算，回代逐笔取整后的费用。保留 [MIT 许可与署名](../internal/merchantdesk/licences/nexscope.txt)。
- SQLBot 的 [LangChain、SQLAlchemy、sqlglot 问数流程](https://github.com/dataease/SQLBot/blob/main/backend/apps/chat/task/llm.py)有[思考模式兼容问题](https://github.com/dataease/SQLBot/issues/1115)。本服务不开放自然语言 SQL。[离线预检](../scripts/merchant_sqlbot.py)直接使用 [12 月 29 日版本的 excel.py](https://github.com/dataease/SQLBot/blob/df51643e774d49c5d1c08e6f9e6cea7951c52be7/backend/apps/datasource/utils/excel.py)，核对预览和整数导入，不分发其源码或前端。上游 [GPLv3 附加条款](https://github.com/dataease/SQLBot/blob/df51643e774d49c5d1c08e6f9e6cea7951c52be7/LICENSE)要求保留前端标识和版权信息。

[会话管理](../internal/merchantdesk/conversation.js)移植 Rill 的 [conversation.ts](https://github.com/rilldata/rill/blob/8e8751bd73d945f36e0aae5d77a39f7359706eac/web-common/src/features/chat/core/conversation.ts) 和消息分组逻辑，去掉 Svelte、TanStack 依赖，在页面内关联问答、取消请求和撤回失败消息。[Rill 澄清问题](https://github.com/rilldata/rill/pull/10308)与 SQLBot 的 `complete_question`、[输入过长](https://github.com/dataease/SQLBot/pull/1458)和[失败残留](https://github.com/dataease/SQLBot/pull/1584)仅作设计参考。每次最多发送当前短问题与上一轮结构化条件，数值留在本地计算。

实际复用 [deepseek-go v1.5.0](https://github.com/cohesion-org/deepseek-go/tree/v1.5.0)（[MIT](https://github.com/cohesion-org/deepseek-go/blob/v1.5.0/LICENSE)，[PR #96](https://github.com/cohesion-org/deepseek-go/pull/96)）。按[官方 JSON 模式说明](https://api-docs.deepseek.com/guides/json_mode/)处理空内容，空值、截断或结构不合规时回到本地问题。

**Agent 如何进产品。** [美团商家助手日巡检](https://tech.meituan.com/2026/11/17/Agent-Evaluation-White-Paper-02.html)先筛异常再下钻，明确停止条件，计算交给代码，验收工具调用顺序。[知识诊断评测](https://tech.meituan.com/2026/12/24/Agent-Evaluation-White-Paper-03-Knowledge-Base.html)可对照回答依据。[Shopify Sidekick](https://help.shopify.com/en/manual/ai-powered-tools/sidekick/generate-content)在后台生成折扣和客户分群供商家复核，[应用扩展](https://shopify.dev/docs/apps/build/sidekick)暴露受限数据和动作，引导商家进入操作界面。[Intercom Fin](https://www.intercom.com/help/en/articles/14468561-human-in-the-loop-approvals-for-fin-procedures)在高风险动作前暂停等审批。以上仅对照公开行为，不推断内部架构。

**可靠性。** 对照 [AWS 积压治理](https://aws.amazon.com/builders-library/avoiding-insurmountable-queue-backlogs/)、[Google SRE 过载保护](https://sre.google/sre-book/handling-overload/)和 [AWS 灾难恢复规划](https://docs.aws.amazon.com/wellarchitected/latest/reliability-pillar/rel_planning_for_recovery_disaster_recovery.html)，分别验证排空速度、过载时的有效吞吐和故障后的数据损失。

**开源对照。** 项目名指向代表维护提交。问题记录用于设计测试，不表示本项目存在同一缺陷。只借鉴设计，未复制实现代码。阶段 1 保留本地发压器的调度方式。并发已满或超过派发时限的请求单列为漏发，不再补发，按原计划序号逐笔关联券、用户、响应和受理订单号。

| 项目及许可 | 技术与可参考源码 | 实际 PR 或 Issue |
|---|---|---|
| [grafana/k6 2026-12-23](https://github.com/grafana/k6/commit/b1c03a003d43c1ce29e10b65124a2dd504e2955d) · [AGPLv3](https://github.com/grafana/k6/blob/b1c03a003d43c1ce29e10b65124a2dd504e2955d/LICENSE.md) | Go、logrus，[constant_arrival_rate.go](https://github.com/grafana/k6/blob/b1c03a003d43c1ce29e10b65124a2dd504e2955d/lib/executor/constant_arrival_rate.go#L325-L357)。没有空闲虚拟用户时记录漏发。 | [Issue #2837](https://github.com/grafana/k6/issues/2837) 讨论未达到目标迭代速率时如何中止测试。 |
| [tsenart/vegeta 2026-11-18](https://github.com/tsenart/vegeta/commit/7b9c7ab56b53bf658b4b81601097d696187fa38e) · [MIT](https://github.com/tsenart/vegeta/blob/7b9c7ab56b53bf658b4b81601097d696187fa38e/LICENSE) | Go、x/net，[attack.go](https://github.com/tsenart/vegeta/blob/7b9c7ab56b53bf658b4b81601097d696187fa38e/lib/attack.go#L475-L507)。按需增加工作协程，达到上限后阻塞等待。 | [Issue #660](https://github.com/tsenart/vegeta/issues/660) 讨论 `rate=0` 与连接数的关系。 |
| [lhpqaq/xzdp-go 2026-12-12](https://github.com/lhpqaq/xzdp-go/commit/74bebb3f539ee3e4b2bb4a2227aa00b2d67c2ce7) · [MIT](https://github.com/lhpqaq/xzdp-go/blob/0bacaf2b42f35c977ac47e8fea5882e29f8e491b/LICENSE) | Go、Redis、redsync、MySQL，[seckill_voucher.go](https://github.com/lhpqaq/xzdp-go/blob/0bacaf2b42f35c977ac47e8fea5882e29f8e491b/biz/service/voucher/seckill_voucher.go#L55-L92)。按用户和券加锁，查重、扣库存和插单放在同一事务。 | [PR #44](https://github.com/lhpqaq/xzdp-go/pull/44) 订单号误写到不存在的列，修复同时覆盖并发下单和插单失败回滚。 |
| [pretix/pretix 2026-12-23](https://github.com/pretix/pretix/commit/8dcb625506a15b14844488c6c48b9198f7b8dfb3) · [AGPLv3 附加条款](https://github.com/pretix/pretix/blob/8dcb625506a15b14844488c6c48b9198f7b8dfb3/LICENSE) | Python、Django ORM，[checkin.py](https://github.com/pretix/pretix/blob/8dcb625506a15b14844488c6c48b9198f7b8dfb3/src/pretix/base/services/checkin.py#L1016-L1151)。用事务行锁串行化核销，借助 nonce 识别重试。 另见[候补分配](https://github.com/pretix/pretix/blob/8dcb625506a15b14844488c6c48b9198f7b8dfb3/src/pretix/base/services/waitinglist.py#L89-L157)。 | [PR #6915](https://github.com/pretix/pretix/pull/6915) 列表缺姓名格式配置时逐行加载活动及配置，产生 N+1 查询。该 PR 涉及读路径。 另见[取消后资格 #1163](https://github.com/pretix/pretix/issues/1163)。 |
| [HiEventsDev/Hi.Events 2026-12-29](https://github.com/HiEventsDev/Hi.Events/commit/8c1fd9d5ded96ef24c67431289dc3bedca2ab9d6) · [AGPLv3 附加条款](https://github.com/HiEventsDev/Hi.Events/blob/8c1fd9d5ded96ef24c67431289dc3bedca2ab9d6/LICENCE) | PHP、Laravel，[CheckInAttendeeHandler.php](https://github.com/HiEventsDev/Hi.Events/blob/8c1fd9d5ded96ef24c67431289dc3bedca2ab9d6/backend/app/Services/Application/Handlers/Attendee/CheckInAttendeeHandler.php#L36-L86)。限定活动与参加者，入场前加锁复查资格。 | [PR #151](https://github.com/HiEventsDev/Hi.Events/pull/151) 修复取消资格后仍可签到的问题。 |
| [YunaiV/ruoyi-vue-pro 2026-12-28](https://github.com/YunaiV/ruoyi-vue-pro/commit/75e9003b6314cfea1065b9ca5669b7adc2aafde7) · [MIT](https://github.com/YunaiV/ruoyi-vue-pro/blob/0dfa1ff35a1094b3481c101c9dc940f7ac5bbc39/LICENSE) | Java、Spring、MyBatis-Plus，[TradeOrderUpdateServiceImpl.java](https://github.com/YunaiV/ruoyi-vue-pro/blob/0dfa1ff35a1094b3481c101c9dc940f7ac5bbc39/yudao-module-mall/yudao-module-trade/src/main/java/cn/iocoder/yudao/module/trade/service/order/TradeOrderUpdateServiceImpl.java#L902-L926)。自提订单核对取货方式、订单状态和自提点核销员。 [本人订单、完成状态与未评价](https://github.com/YunaiV/ruoyi-vue-pro/blob/0dfa1ff35a1094b3481c101c9dc940f7ac5bbc39/yudao-module-mall/yudao-module-trade/src/main/java/cn/iocoder/yudao/module/trade/service/order/TradeOrderUpdateServiceImpl.java#L1005-L1068)可对照本项目已核销门槛。 | [Issue #1320](https://github.com/YunaiV/ruoyi-vue-pro/issues/1320) ERP 看板把未审核出库单计入销售。此问题属于 ERP 报表，与商城自提代码分属不同模块。 另见[管理端评价归属 #1277](https://github.com/YunaiV/ruoyi-vue-pro/issues/1277)。 |
| [Trendyol/kafka-konsumer 2026-12-23](https://github.com/Trendyol/kafka-konsumer/commit/0f56c74d1442f210d3982ebab21ca03f5a927342) · [MIT](https://github.com/Trendyol/kafka-konsumer/blob/0f56c74d1442f210d3982ebab21ca03f5a927342/LICENSE) | Go、Kafka、kafka-go，[batch_consumer.go](https://github.com/Trendyol/kafka-konsumer/blob/0f56c74d1442f210d3982ebab21ca03f5a927342/batch_consumer.go#L139-L219)、[提交路径](https://github.com/Trendyol/kafka-konsumer/blob/0f56c74d1442f210d3982ebab21ca03f5a927342/batch_consumer.go#L274-L302)。[v2 依赖](https://github.com/Trendyol/kafka-konsumer/blob/0f56c74d1442f210d3982ebab21ca03f5a927342/go.mod#L12)与本项目 go.mod 第 11 行同为 v0.4.51。按消息数、字节数或等待时间触发批处理，跳过的消息也进入提交路径。 | [PR #214](https://github.com/Trendyol/kafka-konsumer/pull/214) 按消息头过滤时直接提交了较高位点，重启后可能漏掉前面尚未完成的记录。 |
| [twmb/franz-go 2026-12-22](https://github.com/twmb/franz-go/commit/f38b92de06eece9e340b517e62db493346a96835) · [BSD-3-Clause](https://github.com/twmb/franz-go/blob/17d82d8f1ff00c2526e8093d96186c2d04963209/LICENSE) | Go、Kafka 原生客户端，[consumer_group.go](https://github.com/twmb/franz-go/blob/17d82d8f1ff00c2526e8093d96186c2d04963209/pkg/kgo/consumer_group.go#L3303-L3366)。汇总分区位点并协调提交与重平衡。 | [Issue #1543](https://github.com/twmb/franz-go/issues/1543) 报告称旧成员重入组后提交旧任务，把新成员已提交位点从 200 回退到 48。 |
| [zeromicro/go-zero 2026-12-27](https://github.com/zeromicro/go-zero/commit/16726c7936a5c89c49ef5cebb4ed22080b8bb869) · [MIT](https://github.com/zeromicro/go-zero/blob/18d1af950011cd9305d101e056dd8ddbd32b0fa7/LICENSE) | Go、滑动窗口、gRPC，[adaptiveshedder.go](https://github.com/zeromicro/go-zero/blob/18d1af950011cd9305d101e056dd8ddbd32b0fa7/core/load/adaptiveshedder.go#L124-L225)。用 CPU、在途请求数、吞吐量和最小响应时间控制准入。 | [PR #5837](https://github.com/zeromicro/go-zero/pull/5837) gRPC 超时状态未被识别，超时请求被计作成功。 |
| [riverqueue/river 2026-12-29](https://github.com/riverqueue/river/commit/b1569b8e9badc68cda8116c79bd34ac93c4827f2) · [MPL-2.0](https://github.com/riverqueue/river/blob/b1569b8e9badc68cda8116c79bd34ac93c4827f2/LICENSE) | Go、PostgreSQL，[producer.go](https://github.com/riverqueue/river/blob/b1569b8e9badc68cda8116c79bd34ac93c4827f2/producer.go#L695-L742)。抓取任务或冷却期间释放的工作槽，在下一次允许抓取时补齐。 | [PR #1644](https://github.com/riverqueue/river/pull/1644) 有积压时工作槽仍可能空闲。另有 [Issue #1620](https://github.com/riverqueue/river/issues/1620) 报告特定唯一键配置下重试任务与副本同时到期，两者都被丢弃。 |
| [growthbook/growthbook-golang](https://github.com/growthbook/growthbook-golang/commit/71453bce27eb3fa9f5be5500bc6ae3b7b2f2b61c) · [MIT](https://github.com/growthbook/growthbook-golang/blob/71453bce27eb3fa9f5be5500bc6ae3b7b2f2b61c/LICENSE) | Go、go-sse，[稳定分桶](https://github.com/growthbook/growthbook-golang/blob/71453bce27eb3fa9f5be5500bc6ae3b7b2f2b61c/evaluator.go)和[曝光去重](https://github.com/growthbook/growthbook-golang/blob/71453bce27eb3fa9f5be5500bc6ae3b7b2f2b61c/tracking.go) | [Issue #121 json.Number 被当作字符串](https://github.com/growthbook/growthbook-golang/issues/121) |
| [cloudwego/eino](https://github.com/cloudwego/eino/commit/2a53e467b071335fc9010f829f7a9aae76743668) · [Apache-2.0](https://github.com/cloudwego/eino/blob/2a53e467b071335fc9010f829f7a9aae76743668/LICENSE-APACHE) | Go ADK、CheckPointStore，[审批后恢复](https://github.com/cloudwego/eino/blob/2a53e467b071335fc9010f829f7a9aae76743668/adk/runner.go) | [PR #1102 已消费检查点残留](https://github.com/cloudwego/eino/pull/1102) |
| [envoyproxy/envoy](https://github.com/envoyproxy/envoy/commit/b94485bc29191802f1e66dc54154ffa8b61cda89) · [Apache-2.0](https://github.com/envoyproxy/envoy/blob/b94485bc29191802f1e66dc54154ffa8b61cda89/LICENSE) | C++，[用 RTT 调并发](https://github.com/envoyproxy/envoy/blob/b94485bc29191802f1e66dc54154ffa8b61cda89/source/extensions/filters/http/adaptive_concurrency/controller/gradient_controller.cc#L192-L213)。异步交易不能用 202 延迟代替确认耗时 | [Issue #50182 并发下限过高时吞吐下降](https://github.com/envoyproxy/envoy/issues/50182) |
| [kedacore/keda](https://github.com/kedacore/keda/commit/25261c8a6a0035820cac22c860fda546e94a340c) · [Apache-2.0](https://github.com/kedacore/keda/blob/25261c8a6a0035820cac22c860fda546e94a340c/LICENSE) | Go、Sarama，[分区积压与扩容上限](https://github.com/kedacore/keda/blob/25261c8a6a0035820cac22c860fda546e94a340c/pkg/scalers/kafka_scaler.go#L920-L957) | [Issue #8296 负积压抵消其他分区](https://github.com/kedacore/keda/issues/8296) |
| [mastodon/mastodon](https://github.com/mastodon/mastodon/commit/defb83f226f13623cdc8b5430ff86a475fb32f06) · [AGPLv3](https://github.com/mastodon/mastodon/blob/defb83f226f13623cdc8b5430ff86a475fb32f06/LICENSE) | Rails、Sidekiq，[分批投递](https://github.com/mastodon/mastodon/blob/defb83f226f13623cdc8b5430ff86a475fb32f06/app/services/fan_out_on_write_service.rb) | [PR #36087 引用通知漏发](https://github.com/mastodon/mastodon/pull/36087) |
| [formancehq/ledger 2026-12-29](https://github.com/formancehq/ledger/commit/85100e86bd29bb037f96956f855b674ce673e879) · [MIT](https://github.com/formancehq/ledger/blob/85100e86bd29bb037f96956f855b674ce673e879/LICENSE) | Go、Protobuf、Pebble。v3 的 [transaction.go](https://github.com/formancehq/ledger/blob/85100e86bd29bb037f96956f855b674ce673e879/internal/proto/commonpb/transaction.go#L80-L92) 区分业务时间和写入时间，双向关联冲正。日结按 `payment_id` 匹配分录。 | [Issue #2443](https://github.com/formancehq/ledger/issues/2443) 报告 v2.4.15 并行批次回包与请求位置错配，未确认 v3 有相同问题。 |
| [frappe/erpnext 2026-12-03](https://github.com/frappe/erpnext/commit/e559c2b09806bf578c8d857c7bd0680511e92c03) · [GPLv3](https://github.com/frappe/erpnext/blob/e559c2b09806bf578c8d857c7bd0680511e92c03/license.txt) | Python、Frappe。[总账查询](https://github.com/frappe/erpnext/blob/e559c2b09806bf578c8d857c7bd0680511e92c03/erpnext/accounts/report/general_ledger/general_ledger.py#L306-L354)按日期、撤销标记和可见范围筛选分录，[有读取限制时](https://github.com/frappe/erpnext/blob/e559c2b09806bf578c8d857c7bd0680511e92c03/erpnext/accounts/report/general_ledger/general_ledger.py#L894-L896)回到常规查询。 | [Issue #47944](https://github.com/frappe/erpnext/issues/47944) 报告总账权限问题。日结需验证越店访问被拒绝。 |
| [redis/go-redis 2026-11-18](https://github.com/redis/go-redis/commit/23b116c54b6a7850d1b139fb6fe34547e0e6c500) · [BSD-2-Clause](https://github.com/redis/go-redis/blob/23b116c54b6a7850d1b139fb6fe34547e0e6c500/LICENSE) | Go、Redis。[geo_commands.go](https://github.com/redis/go-redis/blob/23b116c54b6a7850d1b139fb6fe34547e0e6c500/geo_commands.go#L96-L113) 和 [command.go](https://github.com/redis/go-redis/blob/23b116c54b6a7850d1b139fb6fe34547e0e6c500/command.go#L5377-L5409) 构造 `GEOSEARCH` 参数和 `COUNT ANY`。附近券需完整排序，避免任意提前截断。 | [PR #4335](https://github.com/redis/go-redis/pull/4335) 修复不带 `WITH` 选项时的回复解析。 |
| [typesense/typesense 2026-12-14](https://github.com/typesense/typesense/commit/107fca9068542f5abc12c524b359c4a9d7389b1a) · [GPLv3](https://github.com/typesense/typesense/blob/107fca9068542f5abc12c524b359c4a9d7389b1a/LICENSE.txt) | C++、S2。[filter_result_iterator.cpp](https://github.com/typesense/typesense/blob/107fca9068542f5abc12c524b359c4a9d7389b1a/src/filter_result_iterator.cpp#L1866-L1898) 将半径转为球面范围召回，再按阈值决定精确过滤。本项目保留 Redis 和 SQL。 | [Issue #3019](https://github.com/typesense/typesense/issues/3019) 报告半径过滤超出时间预算，附近券验收记录深页延迟和候选数量。 |
| [PostHog/posthog 2026-12-08](https://github.com/PostHog/posthog/commit/f40e04820add942446e8be52f3f3bfb23556944b) · [MIT Expat](https://github.com/PostHog/posthog/blob/f40e04820add942446e8be52f3f3bfb23556944b/LICENSE)，`ee` 与第三方代码另有许可 | Python、HogQL。[漏斗查询](https://github.com/PostHog/posthog/blob/f40e04820add942446e8be52f3f3bfb23556944b/products/experiments/backend/hogql_queries/experiment_funnel_query_builder.py#L175-L207)用稳定标识左连接事件，先按实体聚合，再[按组计数](https://github.com/PostHog/posthog/blob/f40e04820add942446e8be52f3f3bfb23556944b/products/experiments/backend/hogql_queries/experiment_funnel_query_builder.py#L250-L260)。[曝光预计算](https://github.com/PostHog/posthog/blob/f40e04820add942446e8be52f3f3bfb23556944b/products/experiments/backend/hogql_queries/exposures_precompute.py#L42-L53)检查 `person_id` 条件。阶段 8、9 参考去重和时间窗，阶段 9 分母计全部入组者，包含未曝光者。 | [PR #141080](https://github.com/PostHog/posthog/pull/141080) 指出数据仓库首行可能早于项目首个事件，旧版全时间范围查询会漏数。 |
| [chaos-mesh/chaos-mesh 2026-12-30](https://github.com/chaos-mesh/chaos-mesh/commit/44e6afd1b62e308c95c50bd951488b72aeacc51c) · [Apache-2.0](https://github.com/chaos-mesh/chaos-mesh/blob/44e6afd1b62e308c95c50bd951488b72aeacc51c/LICENSE) | Go、[client-go 和 controller-runtime](https://github.com/chaos-mesh/chaos-mesh/blob/44e6afd1b62e308c95c50bd951488b72aeacc51c/go.mod#L80-L84)。[HTTPChaos 恢复逻辑](https://github.com/chaos-mesh/chaos-mesh/blob/44e6afd1b62e308c95c50bd951488b72aeacc51c/controllers/chaosimpl/httpchaos/impl.go#L133-L213)等待 `observedGeneration` 追上目标版本，检查失败信息并处理目标已消失的情况。阶段 11 借鉴撤销后复核实际状态的做法，不引入依赖或复制代码。 | [Issue #5385](https://github.com/chaos-mesh/chaos-mesh/issues/5385) 报告撤销 HTTPChaos 前删除 TLS Secret 导致清理挂起。恢复演练应在确认清理完成后再回收凭据。 |

pretix 的 AGPLv3 第 13 条例外有适用条件，另有署名和修改说明要求。Hi.Events 要求网页及邮件保留可见署名和链接，企业目录另有许可。本仓库根目录未发现项目 LICENSE，未对再分发兼容性作承诺。

**阶段收尾核对。** 对照任务与 TEST 编号逐项核对脚本、链接、标题锚点和代码围栏，运行 `git diff --check`。确认迁移与回退演练、旧版本兼容、逐笔审计、证据和文档均有记录，再更新完成列。
