---
goal: 'User 与 Social 公开资料同步改造'
version: '1.0'
date_created: '2026-12-10'
last_updated: '2026-12-10'
owner: 'hmdp-go'
status: 'Implemented, performance target unmet'
tags: [upgrade, user, social, kafka, data-consistency]
---

# Introduction

四阶段实现已提交。功能联调通过，两轮混压的社交总失败率超过 0.1% 预算。 [混压与对账结果](phase-07-domain-data.md#2026-年-12-月-10-日公开资料混压)

这份计划延续微服务改造阶段 07，覆盖 User 资料事件投递、Social 异常隔离、后台对账和公开资料修改及删除。正常资料从 User 经 Kafka 更新 Social 投影，后台对账修复遗漏或漂移。Feed、详情、评论等继续批量读取 Social 本地资料。

| 当前不足 | 改造方向 | 阶段 |
| --- | --- | --- |
| User Outbox 在持有 MySQL 行锁的事务内等待 Kafka 确认 | 复用支付 Relay 的租约和令牌机制，事务外发送 | 1 |
| 资料解码或应用错误会使 Social 消费循环退出 | 依故障类型重试或持久化异常，增加 DLQ 和带审计的恢复入口 | 2 |
| 已存在但版本落后的投影不会触发回源 | 监控投递和应用延迟，按期对账并后台修复 | 3 |
| 现有实时事件从首次登录创建用户时产生 | 资料修改、删除与递增版本、Outbox 同事务提交 | 4 |

基线由 `publishProfileBatch`、`consumeProfile`、`batchProfiles` 和 `repository.create` 给出。阶段 07 的同口径混压中，资料齐备时批量资料 RPC 由 181,691 次降到 0 次。该测试流量中的资料预先导入，可用于回归本地读路径。 [阶段 07 报告](phase-07-domain-data.md#2026-年-12-月-9-日同口径混压复测)

## 1. Requirements & Constraints

- **REQ-001** 在同一 `user_id` 上按 `profile_version` 单调应用完整快照。跨副本或故障恢复产生重复时，投影状态只改变一次。旧快照、旧事件和迟到消息都要经过版本检查。
- **REQ-002** 永久格式错误、Kafka key 与资料 ID 不符、同版本内容冲突进入异常记录。数据库暂时不可用时保留 Kafka 位点并退避重试。异常处理和人工重放须可追溯。
- **REQ-003** 用源端资料版本和公开字段内容判断漂移。读取已有投影的请求走本地查询，投影缺失沿用有界批量 RPC。阶段 4 增加删除标记命中时跳过 RPC。
- **REQ-004** User 接收鉴权后的本人资料修改和删除，返回可确认的版本状态。删除定义为隐藏公开资料并保留账号及业务关联。投影携带删除标记，原帖子和评论显示已删除资料的占位名。
- **SEC-001** Kafka 资料事件、快照、差异报告、指标与日志仅包含公开资料投影所需字段或定位信息。异常记录保留来源主题、分区、位点、失败类别、可验证的数字用户 ID 和载荷摘要。原始载荷从原 Kafka 位点查证。受控重放命令记录操作者、原因与结果。
- **CON-001** User 负责账号和公开资料版本，Social 负责本地投影。各服务及定时任务使用本域账号。跨域同步经 Kafka、现有 User RPC 或经校验的快照文件。
- **GUD-001** 首轮配置采用 30 秒租约、5 秒发送预算、64 条领取批次、15 分钟为对账任务失败后的重试间隔、每日北京时间 03:00 启动全量版本对账。以隔离环境中的修复时间和压测结果评估后续调整。
- **PAT-001** 参考 `internal/paymentsaga/outbox.go` 的 `claimOutbox`、`publishBatch`、`finishOutbox`。对 User 资料和 Social DLQ 保留各自的表、主题、校验与权限，复用可独立验证的租约、确认令牌和退避规则。

## 2. Implementation Steps

### Implementation Phase 1

- **GOAL-001** Kafka 延时期间释放 User Outbox 行锁。两个 Relay 副本能接管未完成投递，且同一用户的较高版本须等待较低版本确认。完成 TEST-001。

| Task | Description | Completed | Date |
| --- | --- | --- | --- |
| TASK-001 | 新建 `migrations/user/026_profile_outbox_leases.sql`，新增 `lease_until`、`lease_token`、`attempts`、`next_attempt_at` 和 `created_at`，以 UTC 维护时间。给到期扫描、用户版本顺序和按令牌确认增加索引。升级后未发送的旧记录立即可领取，已发送记录保留原确认时间。 | ✅ | 2026-12-10 |
| TASK-002 | 在 TASK-001 后改造 `internal/user/profile_outbox.go` 的 `publishProfileBatch` 与 `RunProfileRelay`。使用 `READ COMMITTED` 和 `FOR UPDATE SKIP LOCKED` 在短事务内领取最早未发布的用户版本，提交后用 `acks=all` 发送。按当前租约令牌确认或登记重试时间。退避沿用支付的 5 秒起步、翻倍、最多 15 分钟及最多 20% 抖动。保留十进制 `user_id` 分区键和现有主题。 | ✅ | 2026-12-10 |
| TASK-003 | 更新 `app/user/worker/main.go` 与 `plan/phase-07-domain-data.md` 的升级步骤。先应用新增字段，再替换 User Worker。切换租约实现时停旧 Relay 并接续未发布记录，避免旧 Relay 越过租约并发发送。回退时停新版并等待活动租约退出或到期，再启动旧 Relay。 | ✅ | 2026-12-10 |

### Implementation Phase 2

- **GOAL-002** 坏消息可从主消费流中隔离。同一分区内后续健康事件可继续，MySQL 与 Kafka 故障恢复后能追平。完成 TEST-002。数据库迁移与阶段 1 可独立验证。

| Task | Description | Completed | Date |
| --- | --- | --- | --- |
| TASK-004 | 新建 `migrations/social/026_profile_message_failures.sql`。按源主题、分区、位点唯一保存异常与待发 DLQ 通知状态。扩展 `common/profileevent/event.go` 以区分无效载荷和有效资料。改造 `internal/social/profile_projection.go` 的 `applyProfile` 和 `consumeProfile`，在事务内判定同版本同内容、落后版本及同版本冲突。正常应用或异常记录持久化后提交 Kafka 位点。可重试的数据库错误保留位点并退避，位点提交失败时重新入组后由版本条件去重。 | ✅ | 2026-12-10 |
| TASK-005 | 在 TASK-004 后为 `internal/app/worker.go` 的 Social Worker 增加 `hmdp.user.profile.dlq.v1` 投递循环。租约领取异常通知并在事务外发送，DLQ 只承载异常记录定位和失败类别。DLQ 故障保留待发通知，源消费以异常记录持久化为提交条件。将主题加入 `deploy/kubernetes/stage10-init.sh`，部署时授予 Social Worker 消费源主题及生产 DLQ 的权限，沿用现有源主题和消费组位点。 | ✅ | 2026-12-10 |
| TASK-006 | 在 TASK-004 后为 `cmd/profile-sync/main.go` 增加 `review`。按异常 ID 查询来源定位，受控读取原位点进行验证。给 `export` 添加 `--user-id` 供 User 库按 ID 重新导出权威记录。同版本冲突按该快照及记录到的投影版本和内容执行条件修复，格式错误核对后以权威记录修复或审核关闭。记录操作者、原因、旧版本和处理结果。旧位点已过 Kafka 保留期时按可定位的用户 ID 从权威源重新导出，无法定位用户的记录保留待核查。 | ✅ | 2026-12-10 |

### Implementation Phase 3

- **GOAL-003** 在后台发现并修复缺失和落后的投影，展示同步延迟与异常积压。完成 TEST-003。依赖阶段 1 的 Outbox 时间字段和阶段 2 的异常状态。

| Task | Description | Completed | Date |
| --- | --- | --- | --- |
| TASK-007 | 在 User Worker 暴露待发 Outbox 数量和最老待发年龄。在 Social Worker 记录事件应用延迟、永久异常和 DLQ 待发数量，延迟按 `occurred_at` 到投影提交计算。扩展 `internal/social/metrics.go` 统计投影缺失回源，保留现有 `hmdp_social_profile_rpc_total{operation="batch"}` 口径。向 `deploy/prometheus/microservices.rules.yml` 添加最老待发超过 60 秒持续 5 分钟、DLQ 待发持续 5 分钟、最近一次成功对账距今超过 26 小时的初始告警。Kafka lag 沿用部署已有能力或从消费组位点记录。 | ✅ | 2026-12-10 |
| TASK-008 | 扩展 `internal/user/profile_outbox.go` 的 `ExportProfiles`、`internal/social/profile_projection.go` 的 `CheckProfiles` 与 `cmd/profile-sync/main.go`。User 逐页按 ID 导出按同一快照读到的 ID、版本及公开字段，页大小 1,000。保留现有 NDJSON，配套记录总数、快照时间与 SHA-256。Social 增加 `reconcile`，默认只读报告，带 `--repair` 时每批最多写 200 条。按缺失、版本落后、同版本字段不同、Social 版本超前、仅 Social 存在分类。自动补齐前两类。同版本不同需带审计复核并以权威版本及内容条件写入，超前和仅 Social 存在进入人工核查。修复与正常消费共用版本检查。 | ✅ | 2026-12-10 |
| TASK-009 | 在 TASK-008 后用 `scripts/` 中的定时入口按 GUD-001 调度对账，对同一环境禁止任务重叠。先以 User 账号导出，再以 Social 账号验摘要、对账与修复。持久化每次完成时间、各类差异和修复数量，失败间隔 15 分钟重试，下一次任务可重跑同一快照。更新 `plan/phase-07-domain-data.md` 的命令和故障定位步骤。 | ✅ | 2026-12-10 |

### Implementation Phase 4

- **GOAL-004** 资料修改、公开资料删除和首次创建纳入统一的版本流。副本乱序、旧 RPC 与快照重放均无法恢复已删除资料。完成 TEST-004 和 TEST-005。依赖阶段 2 的异常处理和阶段 3 的快照恢复能力。

| Task | Description | Completed | Date |
| --- | --- | --- | --- |
| TASK-010 | 新建 `migrations/user/027_public_profile_lifecycle.sql` 和 `migrations/social/027_profile_projection_lifecycle.sql`，在 `tb_user` 和 `social_user_profiles` 增加 `profile_deleted`，存量默认 `false`。扩展 `common/profileevent/event.go` 解码版本 2 的 `upsert` 和 `delete` 完整快照，版本 1 解码为有效资料。两版共用源主题、分区键和消费组。`delete` 携带用户 ID 和版本，并将昵称与头像清空。Social 接收标记后保留删除版本。`ImportProfiles`、`CheckProfiles`、对账修复以及 `batchProfiles` 都识别该标记。 | ✅ | 2026-12-10 |
| TASK-011 | 在 TASK-010 后为 `app/user/rpc/user.proto` 新增 `UpdatePublicProfile` 和 `DeletePublicProfile`，在 `app/user/rpc/user.go` 配置 Gateway 调用权限及本人身份要求，在 `app/gateway/api/gateway.api` 新增鉴权的 `PATCH /user/me/profile` 与 `DELETE /user/me/profile`。User 从可信的 Gateway 身份元数据取本人 ID，锁定账号行，修改仅允许昵称与头像，分别校验 32 和 255 个 Unicode 字符。复用 `internal/user/repository.go` 的事务写入模式，每次有效变更递增版本并写入完整事件。相同字段重复更新或重复删除返回当前版本，删除后普通更新返回冲突。用生成脚本更新 RPC 与 Gateway 代码。 | ✅ | 2026-12-10 |
| TASK-012 | 在 TASK-010 后更新公开单查、`BatchGetPublicProfiles` 和 `/user/me` 的公开字段读取。已删除资料从公开查询结果剔除。本人查看从 User 读取当前字段和删除状态，对历史 Redis 会话中的昵称头像同样应用该规则。Social 已删除资料渲染固定昵称 `已删除用户` 和空头像。快照导出包含删除标记及版本，导入旧版本或旧快照仍按版本防止回填。 | ✅ | 2026-12-10 |
| TASK-013 | 在 TASK-011 与 TASK-012 后关闭新版写入开关，先部署两域迁移、兼容两版的 Social Worker、RPC 和新版快照工具。核对消费位点与样本后启用 `USER_PROFILE_MUTATIONS`。发生故障时关闭写入口，使用能读两版的 Worker 和工具处理在途事件。启用过删除事件后，旧消费者和旧投影读路径退出回退范围。保留删除标记直到可重放事件和可用快照的期限均结束，本期保留标记。 | ✅ | 2026-12-10 |

## 3. Alternatives

- **ALT-001** 两域已有 Outbox。沿用各域表和主题，将投递机制复用到 User Relay 与 Social DLQ，部署时能独立验证。
- **ALT-002** 阶段 07 的读路径已实测降至 0 次批量资料 RPC。周期对账承接版本检查和修复，前台只保留既有缺失回源，后台操作单独统计。
- **ALT-003** 阶段 4 保留原 Kafka 主题和消费组，实现先升级读取、后开启新格式写入的版本切换，沿用用户分区键与已有位点。

## 4. Dependencies

- **DEP-001** 阶段 07 按域数据库、`hmdp.user.profile.v1`、`hmdp-social-user-profiles-v1` 和快照脚本已就绪。[阶段 07 部署与回退](phase-07-domain-data.md)
- **DEP-002** 阶段 1 借鉴支付改造阶段 2 的租约机制，独立测试 User 领域 SQL 与故障恢复。[支付消息投递与异常恢复](phase-08-simulated-payment.md#支付消息投递与异常恢复)
- **DEP-003** 阶段 2 需要新增 Kafka DLQ 主题。阶段 3 需要定时任务运行环境和可短期保留的快照存储。阶段 4 开启写入口前，覆盖整个 Social 消费者组和所有快照工具版本。

## 5. Files

- **FILE-001** `internal/user/profile_outbox.go`、`internal/user/repository.go`、`app/user/worker/main.go` 和 `migrations/user/` 处理产出、租约投递和资料状态。
- **FILE-002** `internal/social/profile_projection.go`、`internal/social/profiles.go`、`internal/social/metrics.go`、`internal/app/worker.go` 和 `migrations/social/` 处理消费、隔离、对账与读取。
- **FILE-003** `common/profileevent/event.go`、`app/user/rpc/user.proto`、`app/user/rpc/internal/logic/userlogic.go`、`app/gateway/api/gateway.api`、`app/gateway/api/internal/handler/userhandler.go` 和 `app/social/rpc/internal/svc/servicecontext.go` 承载事件、调用权限与读写接口。
- **FILE-004** `cmd/profile-sync/main.go`、`scripts/microservices-stage7.sh`、`deploy/helm/hmdp/`、`deploy/kubernetes/stage10-init.sh`、`deploy/prometheus/microservices.rules.yml` 和 `plan/phase-07-domain-data.md` 提供快照与对账、运行配置及验证说明。

## 6. Testing

- **TEST-001** 在真实 MySQL 和 Kafka 下同时运行两个 User Relay，注入领取后退出、Broker 已确认但本地未标记时退出和发送超时。确认旧令牌无法更新已接管记录，同一用户的后续版本按顺序发送，其他用户仍可领取。模拟 Kafka 慢响应时验证 MySQL 事务在发送前已提交。验证存量已发和未发状态。
- **TEST-002** 同一分区投递非法 JSON、键与 ID 不符、同版本冲突、有效新版本。确认异常记录和 DLQ 通知与 Kafka 位点一致，健康事件继续处理。中断 MySQL 或 Kafka 连接后恢复，验证位点和重放审计。重复确认同一源位点，异常记录保持一条。
- **TEST-003** 注入资料缺失、落后、同版本冲突、超前、仅 Social 存在各一条。首次只读报告各类检出 1 条，修复模式只自动写入缺失和落后两条，第二次自动修复数为 0。修复与实时高版本并发，将最终版本和字段与 User 核对。复核快照截断、摘要错误和对账任务逾期告警。
- **TEST-004** 验证本人修改、未授权修改、重复提交、并发修改和删除。将旧快照、重复事件和较早更新在删除后重新送达，确认公开查询及 Feed 仍显示删除后的状态，Social 不回源。演练从阶段 07 数据升级及先消费后产出的两版切换，验证关闭写入口后仍能处理在途事件。
- **TEST-005** 运行 `scripts/stage7-local.sh microservices-db`、`go test ./...`、`go vet ./...` 和 `bash scripts/generate-microservices.sh --check`。按阶段 07 同口径再跑 324,000 次社交操作和 4,500 笔秒杀，单独记录资料齐备与存在资料变更的场景。资料齐备时前台批量资料 RPC 保持 0 次。记录各类接口 P99、社交总错误率、资料可见延迟和后台修复量，社交总错误率按历史预算控制在 0.1% 内。

## 7. Risks & Assumptions

- **RISK-001** Kafka 已确认后进程可能退出，同一个事件可再次到达。按用户与版本去重，租约令牌约束旧 Relay 的状态更新。
- **RISK-002** 快照和事件可能交错。高版本优先，同版本修复须复核权威内容。删除标记参与相同版本检查，过期快照和旧事件均受约束。
- **RISK-003** 大快照可能占用数据库资源，定时任务使用分页、限批与错峰执行。对账耗时、回源次数和前台延迟一起作为验收记录。
- **ASSUMPTION-001** `03:00` 对账、60 秒待发告警和 26 小时对账告警是本计划的初始值，由运行验收确认。公开资料删除语义仅涉及公开资料投影与展示，账号注销保留独立业务语义。

## 8. Related Specifications / Further Reading

- [阶段 07 · 领域数据拆分和资料投影](phase-07-domain-data.md)
- [阶段 06 · 社交服务验收与性能基线](phase-06-social.md)
- [支付改造计划](upgrade-payment-1.md)
- [微服务改造总计划](upgrade-microservices-1.md)
