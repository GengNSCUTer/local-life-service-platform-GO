---
goal: '验证常规券保护、大作者消息时延和单店营销效果，明确发布与回退条件'
version: '3.0'
date_created: 2026-12-29
last_updated: 2027-01-01
owner: '个人 Go 后端开发者'
status: '进行中'
tags: [feature, merchant, growth, performance, availability, agent]
---

# 交易可靠性与单店经营验证计划

截至 2027 年 1 月 1 日，代码基线 `d942cf7`。本地已跑通模拟付款、单店核销、日结、退券提醒、评价、低峰实验和人工审批。**还没有证明大作者场景下的消息时延达标、真人使用助手更快或活动带来额外消费。** 消息分片、错峰、指定热券合桶、预留、自适应保护和助手相关开关保持默认关闭。验收范围按[本轮结论](../docs/performance.md#本轮结论)和[下表](#验收条件)分别判断。

## 接下来做什么

| 优先问题 | 可以开始的条件 | 下一步与停止条件 |
|---|---|---|
| P0 常规券受热点拖累（TASK-006 至 TASK-008） | 独占测试时段，冻结版本、库存、请求排期及配置 | 分开测三券偏斜和均匀四档，记录 2 秒内确认、软硬拒绝和排空。未过 TEST-002 不推广扩窗、合桶或自适应。 |
| P1 大作者导致普通消息变慢（TASK-025 至 TASK-027） | 可连续运行两档各三组 900 秒的隔离环境 | 先分解 Outbox 到拉取的等待，记录 CPU、磁盘、Kafka 和 Redis 时序，再做同版对照。保留无效轮。TEST-007 未通过前维持串行投递。 |
| P1 深分页（TASK-023、TASK-024） | 复用相同 GEO 样本、查询和索引版本 | 单独量第 91 页的候选扫描、RPC 和耗时。只有三轮中至少两轮过期首页 P99 超过命中两倍，且对应窗口有慢重建命令，才试每批 500 条的影子索引。切换前核对版本、条目与召回，保留回切键。 |
| P1 候补占库存（TASK-020） | 连续两周每周至少 100 次提醒点击，且半数以上点击时再次售罄 | 当前缺点击数据，继续只提醒。若触发，再评估 10 分钟独立预留、接受转单、超时释放和退出顺延。核对总量等于可售、候补占用和订单占用之和，差异未清暂停递补。 |
| P2 真人操作（TASK-035 至 TASK-037） | 有授权的参与者和本机交互终端 | 执行[离线配对演练](../docs/architecture.md#离线配对演练)并按 TEST-010 审计。缺场次不判达标。普通表单保留独立入口。 |
| P2 单店增量（REQ-001、REQ-002） | 访谈店主，确认收银系统（POS）覆盖和授权、样本下限、观察窗口与预算 | 复盘上次促销与自然到店，冻结实验规则。证据不足只报平台可见事实，不推断实际客流或利润。 |
| 发布与扩缩容（TASK-039 至 TASK-041） | 有独立集群、连接余量、回退镜像及目标渠道授权 | 分开验真实支付、跨版本升级和自动扩缩容。只有固定副本排空不足且连接仍有余量才评估消息 KEDA，按分区和预算限顶。出现丢单、重复核销、资金差异或无法解释的账差时停扩并回退。 |

## 权限与约束

- **REQ-001、REQ-002**　示例为上海工作日 14–17 时客流较少的饮品店，预算 300 元，60 人各 5 元。比较同店全券净核销、每次增量成本、相邻时段与全天变化。[Shop 日 UV](../internal/shop/uv.go)仅估算独立访客。
- **REQ-003、CON-001**　只试点新建的单店付费秒杀券，销售期与使用期分开，旧单不追发权益。HTTP 202 表示已受理，确认、扣款、发权益、核销和退款分别留证。按订单号查清未知结果，禁止盲目重下。沿用[服务边界](../docs/architecture.md)，不跨库联表或开启跨域事务，共享库关闭新功能时不访问试点表。
- **SEC-001**　顾客只查本人，店主按当前授权管理本店，店员仅能在本店验券、核销和查本人回执。售后冲销需独立内部权限。授权变化、核销、退款、审批、发布留存主体、请求号、版本、时间和结果。日志脱敏，不保存明文券码与凭据。
- **SEC-002**　工作台按登录态、店铺、时间与固定指标限制数据。模型不得取顾客名单、执行 SQL、定价、操作资金或发布活动。活动预填与经营问答分开控制，审批必须由获授权店主明确确认。
- **GUD-001、PAT-001**　继续按[协作规则](../AGENTS.md)核对陌生实现的上游版本、许可与实际取舍。通过对应验收才更新状态。保留失败与跳过记录，独立复跑不覆盖原轮，条件未触发的方案不启用。

## 验收条件

### 交易与履约

| 验收与任务 | 已有证据 | 仍须守住的边界 |
|---|---|---|
| TEST-001 · TASK-001 至 TASK-004 | [基线](../docs/performance.md#2026-年-12-月-30-日订单确认基线复测)、[逐单校准](../docs/performance.md#2026-年-12-月-30-日逐单采样开销校准)已通过。开启采样时 360 万条唯一确认样本逐笔相符。 | 按[开发版复验](../docs/performance.md#开发版秒杀逐单复验)分档分券记录计划、漏发、实发、拒绝、未知、受理和确认。严格模式实发全受理，过载只允许约定背压。核对首次确认、领取资格、库存和连续位点。缺样、代次断档或时钟异常不作性能结论。采样开关各一轮不足以估算开销。 |
| TEST-002 · TASK-005 至 TASK-008 | [63 轮原对照](../docs/performance.md#三组有效轮总账)未保护常规券。新版[第 43 轮](../docs/performance.md#第-43-轮失败与补验边界)因 673 次 429 中止，[41 轮独立补充](../docs/performance.md#补充轮逐档核对)不替代原轮。[指定热券配对](../docs/performance.md#2026-年-12-月-31-日指定热券合桶对照)仅定向通过。 | 同版每档三轮取中位数。混压总限时吞吐提高、背压率降低、同片常规券较独跑下降不超过 5%，并通过 TEST-001。均匀每秒 3,000 笔档仍下降 1.70%。不得把合桶收益归于扩窗或自适应。 |
| TEST-003 · TASK-009 至 TASK-012 | [模拟核销](../docs/architecture.md#本地核销联调)已通过。100 次并发扫码只有一笔成功流水，丢响应后同号查回执。 | 验券只读，错店、撤权、异权益重用请求号及过期核销被拒。取消和核销只有一方成功。仅有效扣款发一次权益，旧尝试迟到扣款原路补偿，试点不允许独立部分退款。 |
| TEST-004 · TASK-013 至 TASK-016 | [日结和停售恢复](../docs/architecture.md#本地日结与停售演练)已通过，覆盖查账中断、漏回调、迟到、冲正和退款跨停售。[库存偏斜超时](../docs/performance.md#2026-年-12-月-30-日库存桶偏斜回归)单列。 | 上海自然日左闭右开、金额按分。独立 mTLS 只读查账每批最多 100 个付款 ID。按动作域去重，不双算借贷。按发生日重算，缺失、金额不符与通道不可用分别报告。 |
| TEST-005 · TASK-017 至 TASK-020 | [退券提醒](../docs/architecture.md#本地退券提醒联调)在三主节点集群和单机 V2 契约通过。 | 回补只发一个事件，订阅按版本隔离，每批最多 20 人，同人同活动每小时最多一条。仅记录首次点击，不留货、不扣款。候补若启用，须另验接受和超时竞态、退出不恢复优先资格。 |
| TEST-006 · TASK-021 至 TASK-024 | [附近券与召回](../docs/performance.md#2026-年-12-月-30-日附近可用券与检索召回)通过，保留两次无效采样，第 91 页 P99 仍约 1 秒。 | 3 公里查询每页最多 10 家或 3 批，每批最多 50 家。91 页含空页续查，按 900 家、953 张券及五个店名样本核对全量结果。索引版本变化须重查，下单复核资格与库存。 |

TEST-002 的[配对条件](../docs/performance.md#配对设计与门槛)固定 V2、24 分区、窗口 4、静态预留，仅切换指定热券合桶。先将 9916、9901 各按 100 笔/秒独跑，再叠加每秒 2,800 笔的 9900，持续 30 秒。9916 同片、9901 跨片。两组均应有软拒绝，开启组确有合桶提交。均匀四档为 100 个活动合计每秒 1,000、2,000、3,000 笔各 180 秒及 4,000 笔 30 秒。保留反馈过期、整窗回滚、重放和实际扣桶退回检查。

### 消息、经营与发布

- **TEST-007 · TASK-025 至 TASK-027，时延未通过。** 分别用 1 万、10 万名特别关注者，按[消息探针](../docs/social.md#消息可见延迟探针)跑无大作者、同分区、跨分区三组。每组 900 秒，每秒 360 次社交操作和 5 笔秒杀。计划 324,000 次社交操作中，漏发和已发错误合计 ≤0.1%。分档成功请求 Feed P99 ≤50 ms、消息首屏 P99 ≤200 ms，普通消息首见 P99 相对同档对照恶化 ≤10%。重启、重放、退订和重订后无重复、无错误追发、已读不变。[原版六组](../docs/performance.md#六组正式轮)和[首轮分片](../docs/performance.md#特别关注分片正式轮)未过。[V3](../docs/performance.md#v3-两档正式结果)仅 1 万档达标。[V5](../docs/performance.md#v5-两档复测)的 1 万同分区组有 4,293 次 503，缺期末库存审计，未启动跨分区组。10 万档两组首见 P99 分别上升 93.67%、112.65%。[新缓存回归](../docs/performance.md#2027-年-1-月-1-日社交消息回归)仅验证正确性。
- **TEST-008 · TASK-028 至 TASK-030，本地模拟通过。** [评价和看板](../docs/architecture.md#本地评价与经营看板联调)只允许本人按已核销权益评价一次。业务冲销后重算有效评价，按发生日与同批领取分别核对。未封账、付款时间不可信或缺失事实按[看板口径](../docs/payments.md#经营看板口径)显示未知。跨日人数不能直接相除。
- **TEST-009 · TASK-031 至 TASK-034，本地模拟通过。** [低峰实验](../docs/architecture.md#本地低峰实验联调)覆盖旧库升级、稳定分组、61 人争 60 份资格和预算不超过 30,000 分。资格仅绑定一单，调价不改已绑定金额，失效不转原价，取消或退款不回收补贴再发。[首轮超时](../docs/performance.md#2026-年-12-月-30-日低峰实验联调重跑)原因未定。[实验报告](../docs/data.md#低峰实验报告)按全体入组者比较，观察未结束、覆盖未知、样本不足或有库存干扰时只列事实。按组按人重采样，低峰增量和区间下界均为正才报告单位成本，全天另判。
- **TEST-010 · TASK-035 至 TASK-037，功能已交付，真人对照待验。** [助手和普通审批](../docs/architecture.md#本地活动审批与助手联调)已验证阻断、人工发布、并发冲突、停售和重放。正向预填与 3 秒超时使用合成证据和替身。[配对报告](../docs/performance.md#人工对照仍待验证)只验证合成轨迹。真人需交替完成普通表单与规则预填两组，每组同样 13 例，4 应发布、9 应拒绝。核对引用、修正、工具顺序和审批，缺数、提示注入、越权、超时、超预算、过期及重放均不得导致未授权发布。只有全组完成时间中位数下降、修正次数不增、正确发布率不降且无未授权发布，才考虑保留预填。
- **TEST-011 · TASK-038 至 TASK-041，本地固定副本通过。** [五域分库验收](../docs/data.md#2026-年-12-月-31-日五域-sql-验收)及[固定副本滚更和五轮恢复](../docs/performance.md#固定副本滚更与五轮故障演练)覆盖滚更、Kafka 阻断、Redis 切主、模拟回调丢失和消息 Worker 重启。恢复后积压回到注入前水平，预占与确认丢失、重复核销、资金差异、未决及未解释差异均为零。双标签使用同一二进制。空查账未验证交易金额，连接超时不能单独证明网络策略生效。

## 商家工作台与国内样本

[单店经营分析](../docs/architecture.md#单店经营分析)在 TEST-008 的授权和数据口径上增加单日简报、八日趋势、连续问答、单券试算与 CSV。它不参与 TEST-010 的审批计时。公开演示使用合成数据，真实接口仅本店有效店主可读。历史查询不调用模型。单日外发只允许完整合格的模拟汇总，问答只解释意图，答案由浏览器按已授权快照计算。异常日不补零，去重人数和比率不跨日相加。验证见[工作台](../docs/architecture.md#商家工作台)和[八日计算对照](../docs/performance.md#2027-年-1-月-1-日商家八日看板计算对照)。

| 独立演示 | 核对方法与边界 |
|---|---|
| [上海餐饮门店](../docs/data.md#上海餐饮门店公开样本) | 使用 OpenStreetMap 上海快照，复验分类、位置和普通券。保留署名和 ODbL 许可。模拟券与真实商家无关，未核实门店营业状态。 |
| [叮咚买菜离线问答](../docs/architecture.md#叮咚买菜公开数据离线问答) | 按 FreshRetailNet-50K 固定版本校验并汇总匿名店连续八日，保留 CC BY 4.0 署名。核对销量指数、缺货商品小时、折扣、连续问答和 CSV。不能还原真实收入、核销或试点增量。 |

## 验证前提和回退

- **ASSUMPTION-001**　名额上限可能稀释触达率。对全部入组者分别报告曝光、领券和核销，不以领券者和未领券者的差异代替随机对照。
- **DEP-001、DEP-002**　按[生成与验证](../docs/architecture.md#生成与验证)准备工具和独立实例。契约变更后重新生成并执行 `bash scripts/generate-microservices.sh --check`、`go test -count=1 ./...`、`go vet ./...`。按域补跑网关、分库和专用夹具，逐项核对跳过项。单独标明代码版本和测试环境，不跨版本拼出一次全通过。
- **DEP-003**　旧库升级先关闭入口、停写、排空、停相应 Worker，备份并试恢复。按[核销迁移](../docs/data.md#核销迁移与授权)以及各域说明依序部署 Payment 011–013、Trade 032–036。Social 030 只用于[隔离分库试验](../docs/data.md#特别关注消息迁移与回退)。先部署兼容读端，再启写端与 Worker。失败时保留在途订单、查验、补偿和退款，核清差异后退到兼容版本。有新写入时不删表或覆盖恢复。
- **RISK-001、RISK-002**　按[历史长尾记录](../docs/performance.md#十分钟容量对照)区分受理和确认。HPA 和 KEDA 默认关闭，旧模板离线核算两者同开时，滚更需 269 个应用连接，叠加支付回调预算达到 275/275。每次变更副本或连接池前按[滚动更新连接预算](../deploy/kubernetes/README.md#滚动更新连接预算)重新计算并实测。

## 来源与取舍

**交易和核销。** 用 [MySQL 事务优化](https://dev.mysql.com/doc/refman/8.0/en/optimizing-innodb-transaction-management.html)核对 TEST-002 的提交成本，用 [AWS 公平队列](https://aws.amazon.com/blogs/compute/building-resilient-multi-tenant-systems-with-amazon-sqs-fair-queues/)对照常规活动隔离。TEST-003 参考[抖音核销工具](https://developer.open-douyin.com/docs/resource/zh-CN/mini-app/open-capacity/solutions/life-service-solutions/verification-tool)的店员扫码和回执查询。

**产品做法。** [美团门店点餐核销](https://developer.meituan.com/isv/announcement/detail?dockey=anno-all&id=announcement-1502)可对照核销入口。[DoorDash 智能营销](https://merchants.doordash.com/en-au/blog/behind-the-scenes-smart-campaigns)在分配预算时考虑顾客原本就会购买的可能性，属于营销思路。[美团在线对照实验](https://tech.meituan.com/2025/05/22/meituan-AB-Online-Controlled-Experiment-01.html)可对照分流和评估。

**[单店经营分析](../docs/architecture.md#单店经营分析)的开源复用。** 工作台移植指标比较、会话管理和单券试算逻辑，另用独立预检工具调用本机 SQLBot 读取器。

- Rill 的 [Go/MCP 指标摘要](https://github.com/rilldata/rill/blob/main/runtime/ai/metrics_view_summary.go)先鉴权，[12 月 3 日 PR](https://github.com/rilldata/rill/pull/10252)缩减大量指标。工作台将 [TypeScript 排行榜](https://github.com/rilldata/rill/blob/8e8751bd73d945f36e0aae5d77a39f7359706eac/web-common/src/features/dashboards/leaderboard/leaderboard-utils.ts)的比较值整理和最大值计算移植到 [rill.js](../internal/merchantdesk/rill.js)，改用本店每日数据，处理缺测和零基期。保留 [Apache-2.0 全文](../internal/merchantdesk/licences/rill.txt)。
- Nexscope 的[退款费用修复](https://github.com/nexscope-ai/eCommerce-Skills/commit/55c38c0fcc487d68041199cbd6a6c70fdd3d1f8a)反映平台费率容易混用。[tools.js](../internal/merchantdesk/tools.js)移植其 [Python 单品保本和定价算法](https://github.com/nexscope-ai/eCommerce-Skills/blob/dac94bc9f9d79def23a306738f3762d1ff834fe3/profit-margin-calculator/profit-margin-calculator-shopify/scripts/calculator.py)，去除预设平台费率，按分和基点计算，回代逐笔取整后的费用。保留 [MIT 许可与署名](../internal/merchantdesk/licences/nexscope.txt)。
- SQLBot 的 [LangChain、SQLAlchemy、sqlglot 问数流程](https://github.com/dataease/SQLBot/blob/main/backend/apps/chat/task/llm.py)有[思考模式兼容问题](https://github.com/dataease/SQLBot/issues/1115)。本服务不开放自然语言 SQL。[离线预检](../scripts/merchant_sqlbot.py)直接使用 [12 月 29 日版本的 excel.py](https://github.com/dataease/SQLBot/blob/df51643e774d49c5d1c08e6f9e6cea7951c52be7/backend/apps/datasource/utils/excel.py)，核对预览和整数导入，不分发其源码或前端。上游 [GPLv3 附加条款](https://github.com/dataease/SQLBot/blob/df51643e774d49c5d1c08e6f9e6cea7951c52be7/LICENSE)要求保留前端标识和版权信息。

[会话管理](../internal/merchantdesk/conversation.js)移植 Rill 的 [conversation.ts](https://github.com/rilldata/rill/blob/8e8751bd73d945f36e0aae5d77a39f7359706eac/web-common/src/features/chat/core/conversation.ts) 和消息分组逻辑，去掉 Svelte、TanStack 依赖，在页面内关联问答、取消请求和撤回失败消息。[Rill 澄清问题](https://github.com/rilldata/rill/pull/10308)与 SQLBot 的 `complete_question`、[输入过长](https://github.com/dataease/SQLBot/pull/1458)和[失败残留](https://github.com/dataease/SQLBot/pull/1584)仅作设计参考。每次最多发送当前短问题与上一轮结构化条件，数值留在本地计算。

实际复用 [deepseek-go v1.5.0](https://github.com/cohesion-org/deepseek-go/tree/v1.5.0)（[MIT](https://github.com/cohesion-org/deepseek-go/blob/v1.5.0/LICENSE)，[PR #96](https://github.com/cohesion-org/deepseek-go/pull/96)）。按[官方 JSON 模式说明](https://api-docs.deepseek.com/guides/json_mode/)处理空内容，空值、截断或结构不合规时回到本地问题。

**助手的权限与评估。** [美团商家助手日巡检](https://tech.meituan.com/2026/11/17/Agent-Evaluation-White-Paper-02.html)先筛异常再下钻，明确停止条件，计算交给代码，验收工具调用顺序。[知识诊断评测](https://tech.meituan.com/2026/12/24/Agent-Evaluation-White-Paper-03-Knowledge-Base.html)可对照回答依据。[Shopify Sidekick](https://help.shopify.com/en/manual/ai-powered-tools/sidekick/generate-content)在后台生成折扣和客户分群供商家复核，[应用扩展](https://shopify.dev/docs/apps/build/sidekick)暴露受限数据和动作，引导商家进入操作界面。[Intercom Fin](https://www.intercom.com/help/en/articles/14468561-human-in-the-loop-approvals-for-fin-procedures)在高风险动作前暂停等审批。以上仅对照公开行为，不推断内部架构。

**可靠性。** 对照 [AWS 积压治理](https://aws.amazon.com/builders-library/avoiding-insurmountable-queue-backlogs/)、[Google SRE 过载保护](https://sre.google/sre-book/handling-overload/)和 [AWS 灾难恢复规划](https://docs.aws.amazon.com/wellarchitected/latest/reliability-pillar/rel_planning_for_recovery_disaster_recovery.html)，分别验证排空速度、过载时的有效吞吐和故障后的数据损失。

**其他开源对照。** 项目名指向代表维护提交。问题记录用于设计测试，不表示本项目存在同一缺陷。只借鉴设计，未复制实现代码。TEST-001 保留本地发压器的调度方式。并发已满或超过派发时限的请求单列为漏发，不再补发，按原计划序号逐笔关联券、用户、响应和受理订单号。

| 项目及许可 | 技术与可参考源码 | 实际 PR 或 Issue |
|---|---|---|
| [grafana/k6 2026-12-23](https://github.com/grafana/k6/commit/b1c03a003d43c1ce29e10b65124a2dd504e2955d) · [AGPLv3](https://github.com/grafana/k6/blob/b1c03a003d43c1ce29e10b65124a2dd504e2955d/LICENSE.md) | Go、logrus，[constant_arrival_rate.go](https://github.com/grafana/k6/blob/b1c03a003d43c1ce29e10b65124a2dd504e2955d/lib/executor/constant_arrival_rate.go#L325-L357)。没有空闲虚拟用户时记录漏发。 | [Issue #2837](https://github.com/grafana/k6/issues/2837) 讨论未达到目标迭代速率时如何中止测试。 |
| [tsenart/vegeta 2026-11-18](https://github.com/tsenart/vegeta/commit/7b9c7ab56b53bf658b4b81601097d696187fa38e) · [MIT](https://github.com/tsenart/vegeta/blob/7b9c7ab56b53bf658b4b81601097d696187fa38e/LICENSE) | Go、x/net，[attack.go](https://github.com/tsenart/vegeta/blob/7b9c7ab56b53bf658b4b81601097d696187fa38e/lib/attack.go#L475-L507)。按需增加工作协程，达到上限后阻塞等待。 | [Issue #660](https://github.com/tsenart/vegeta/issues/660) 讨论 `rate=0` 与连接数的关系。 |
| [lhpqaq/xzdp-go 2026-12-12](https://github.com/lhpqaq/xzdp-go/commit/74bebb3f539ee3e4b2bb4a2227aa00b2d67c2ce7) · [MIT](https://github.com/lhpqaq/xzdp-go/blob/0bacaf2b42f35c977ac47e8fea5882e29f8e491b/LICENSE) | Go、Redis、redsync、MySQL，[seckill_voucher.go](https://github.com/lhpqaq/xzdp-go/blob/0bacaf2b42f35c977ac47e8fea5882e29f8e491b/biz/service/voucher/seckill_voucher.go#L55-L92)。按用户和券加锁，查重、扣库存和插单放在同一事务。 | [PR #44](https://github.com/lhpqaq/xzdp-go/pull/44) 订单号误写到不存在的列，修复同时覆盖并发下单和插单失败回滚。 |
| [pretix/pretix 2026-12-23](https://github.com/pretix/pretix/commit/8dcb625506a15b14844488c6c48b9198f7b8dfb3) · [AGPLv3 附加条款](https://github.com/pretix/pretix/blob/8dcb625506a15b14844488c6c48b9198f7b8dfb3/LICENSE) | Python、Django ORM，[checkin.py](https://github.com/pretix/pretix/blob/8dcb625506a15b14844488c6c48b9198f7b8dfb3/src/pretix/base/services/checkin.py#L1016-L1151)。用事务行锁串行化核销，借助 nonce 识别重试。 另见[候补分配](https://github.com/pretix/pretix/blob/8dcb625506a15b14844488c6c48b9198f7b8dfb3/src/pretix/base/services/waitinglist.py#L89-L157)。 | [PR #6915](https://github.com/pretix/pretix/pull/6915) 列表缺姓名格式配置时逐行加载活动及配置，产生 N+1 查询。该 PR 涉及读路径。 另见[取消后资格 #1163](https://github.com/pretix/pretix/issues/1163)。 |
| [HiEventsDev/Hi.Events 2026-12-29](https://github.com/HiEventsDev/Hi.Events/commit/8c1fd9d5ded96ef24c67431289dc3bedca2ab9d6) · [AGPLv3 附加条款](https://github.com/HiEventsDev/Hi.Events/blob/8c1fd9d5ded96ef24c67431289dc3bedca2ab9d6/LICENCE) | PHP、Laravel，[CheckInAttendeeHandler.php](https://github.com/HiEventsDev/Hi.Events/blob/8c1fd9d5ded96ef24c67431289dc3bedca2ab9d6/backend/app/Services/Application/Handlers/Attendee/CheckInAttendeeHandler.php#L36-L86)。限定活动与参加者，入场前加锁复查资格。 | [PR #151](https://github.com/HiEventsDev/Hi.Events/pull/151) 修复取消资格后仍可签到的问题。 |
| [YunaiV/ruoyi-vue-pro 2026-12-28](https://github.com/YunaiV/ruoyi-vue-pro/commit/75e9003b6314cfea1065b9ca5669b7adc2aafde7) · [MIT](https://github.com/YunaiV/ruoyi-vue-pro/blob/0dfa1ff35a1094b3481c101c9dc940f7ac5bbc39/LICENSE) | Java、Spring、MyBatis-Plus，[TradeOrderUpdateServiceImpl.java](https://github.com/YunaiV/ruoyi-vue-pro/blob/0dfa1ff35a1094b3481c101c9dc940f7ac5bbc39/yudao-module-mall/yudao-module-trade/src/main/java/cn/iocoder/yudao/module/trade/service/order/TradeOrderUpdateServiceImpl.java#L902-L926)。自提订单核对取货方式、订单状态和自提点核销员。 [本人订单、完成状态与未评价](https://github.com/YunaiV/ruoyi-vue-pro/blob/0dfa1ff35a1094b3481c101c9dc940f7ac5bbc39/yudao-module-mall/yudao-module-trade/src/main/java/cn/iocoder/yudao/module/trade/service/order/TradeOrderUpdateServiceImpl.java#L1005-L1068)可对照本项目已核销门槛。 | [Issue #1320](https://github.com/YunaiV/ruoyi-vue-pro/issues/1320) ERP 看板把未审核出库单计入销售。此问题属于 ERP 报表，与商城自提代码分属不同模块。 另见[管理端评价归属 #1277](https://github.com/YunaiV/ruoyi-vue-pro/issues/1277)。 |
| [Trendyol/kafka-konsumer 2026-12-23](https://github.com/Trendyol/kafka-konsumer/commit/0f56c74d1442f210d3982ebab21ca03f5a927342) · [MIT](https://github.com/Trendyol/kafka-konsumer/blob/0f56c74d1442f210d3982ebab21ca03f5a927342/LICENSE) | Go、Kafka、kafka-go，[batch_consumer.go](https://github.com/Trendyol/kafka-konsumer/blob/0f56c74d1442f210d3982ebab21ca03f5a927342/batch_consumer.go#L139-L219)、[提交路径](https://github.com/Trendyol/kafka-konsumer/blob/0f56c74d1442f210d3982ebab21ca03f5a927342/batch_consumer.go#L274-L302)。[v2 依赖](https://github.com/Trendyol/kafka-konsumer/blob/0f56c74d1442f210d3982ebab21ca03f5a927342/go.mod#L12)与[本项目的 kafka-go 依赖](../go.mod#L12)同为 v0.4.51。按消息数、字节数或等待时间触发批处理，跳过的消息也进入提交路径。 | [PR #214](https://github.com/Trendyol/kafka-konsumer/pull/214) 按消息头过滤时直接提交了较高位点，重启后可能漏掉前面尚未完成的记录。 |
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
| [PostHog/posthog 2026-12-08](https://github.com/PostHog/posthog/commit/f40e04820add942446e8be52f3f3bfb23556944b) · [MIT Expat](https://github.com/PostHog/posthog/blob/f40e04820add942446e8be52f3f3bfb23556944b/LICENSE)，`ee` 与第三方代码另有许可 | Python、HogQL。[漏斗查询](https://github.com/PostHog/posthog/blob/f40e04820add942446e8be52f3f3bfb23556944b/products/experiments/backend/hogql_queries/experiment_funnel_query_builder.py#L175-L207)用稳定标识左连接事件，先按实体聚合，再[按组计数](https://github.com/PostHog/posthog/blob/f40e04820add942446e8be52f3f3bfb23556944b/products/experiments/backend/hogql_queries/experiment_funnel_query_builder.py#L250-L260)。[曝光预计算](https://github.com/PostHog/posthog/blob/f40e04820add942446e8be52f3f3bfb23556944b/products/experiments/backend/hogql_queries/exposures_precompute.py#L42-L53)检查 `person_id` 条件。TEST-008、TEST-009 参考去重和时间窗，TEST-009 的 分母计全部入组者，包含未曝光者。 | [PR #141080](https://github.com/PostHog/posthog/pull/141080) 指出数据仓库首行可能早于项目首个事件，旧版全时间范围查询会漏数。 |
| [chaos-mesh/chaos-mesh 2026-12-30](https://github.com/chaos-mesh/chaos-mesh/commit/44e6afd1b62e308c95c50bd951488b72aeacc51c) · [Apache-2.0](https://github.com/chaos-mesh/chaos-mesh/blob/44e6afd1b62e308c95c50bd951488b72aeacc51c/LICENSE) | Go、[client-go 和 controller-runtime](https://github.com/chaos-mesh/chaos-mesh/blob/44e6afd1b62e308c95c50bd951488b72aeacc51c/go.mod#L80-L84)。[HTTPChaos 恢复逻辑](https://github.com/chaos-mesh/chaos-mesh/blob/44e6afd1b62e308c95c50bd951488b72aeacc51c/controllers/chaosimpl/httpchaos/impl.go#L133-L213)等待 `observedGeneration` 追上目标版本，检查失败信息并处理目标已消失的情况。TEST-011 借鉴撤销后复核实际状态的做法，不引入依赖或复制代码。 | [Issue #5385](https://github.com/chaos-mesh/chaos-mesh/issues/5385) 报告撤销 HTTPChaos 前删除 TLS Secret 导致清理挂起。恢复演练应在确认清理完成后再回收凭据。 |

pretix 的 AGPLv3 第 13 条例外有适用条件，另有署名和修改说明要求。Hi.Events 要求网页及邮件保留可见署名和链接，企业目录另有许可。本仓库根目录未发现项目 LICENSE，未对再分发兼容性作承诺。
