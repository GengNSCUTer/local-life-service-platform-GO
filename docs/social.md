# 社交读写与消息中心

[Gateway](../app/gateway/api/gateway.api) 和单体 Gin API 提供相同的社交接口，微服务调用见 [Social RPC](../app/social/rpc/social.proto)。图片上传由 Gateway 处理，本地开发使用本地存储，集群使用对象存储。

## 关注动态与互动消息

以下接口均需登录，使用 `Authorization: Bearer <token>`。表中结果为成功响应的 `data`。当前用户由会话确定，客户端不指定收件人。

| 请求 | 结果与用法 |
| --- | --- |
| `GET /blog/of/follow` | 关注动态，翻页传 `cursor`，读取不改变已看位置 |
| `GET /blog/of/follow/updates` | `{latestId, hasUpdates}`，最新可见帖子 ID 超过已看位置时显示红点，无帖子时返回 0 和 false |
| `PUT /blog/of/follow/seen/:id` | 传已看到的帖子 ID，返回 `true`。必须仍关注该帖作者，重复或较小的 ID 不回退位置 |
| `PUT /follow/special/:id/:enabled` | 作者 ID 和小写 `true` 或 `false`，成功返回 `true` |
| `GET /messages` | `{list, nextCursor}`，按收件人查询，每页最多 20 条，按 `created_at`、`id` 依次倒序。下一页原样传 `?cursor=<nextCursor>`，空串表示结束 |
| `GET /messages/unread` | 当前用户的未读消息数，直接返回数字 |
| `PUT /messages/:id/read` | 用消息 ID 标为已读，重复调用仍返回 `true`。不改变 Feed 红点 |
| `GET /blog/notifications` | 兼容旧客户端和 RPC `Notifications`，返回近 30 天最多 100 条关注动态的数组，不读写消息或已看位置 |

消息包含 `id`、`receiverId`、`senderId`、`targetId`、`type`、`isRead` 和 `createdAt`。读列表不会自动标为已读。未登录返回 401，非法游标、ID 或布尔值返回 400，不属于本人的消息和不可见的已看帖子返回 404。

| `type` | 收件人 | `targetId` |
| --- | --- | --- |
| `like` | 帖子作者 | 帖子 ID |
| `comment` | 帖子作者 | 新评论 ID |
| `reply` | 被回复的评论作者 | 新回复 ID |
| `follow` | 被关注人 | 被关注人 ID |
| `mention_blog` | 正文提及的用户 | 帖子 ID |
| `mention_comment` | 评论提及的用户 | 评论 ID |
| `special_post` | 开启特别关注的粉丝 | 帖子 ID |

发布博客正文或评论时用独立的 `@数字ID` 提及用户，例如 `一起去 @123 @456`。前后用空格或标点分隔。每次最多 10 个不同的正整数用户 ID，重复提及去重，超限或用户不存在返回 400。不会给自己投递消息。

普通关注影响 Feed。先关注作者，再开启特别关注，不能订阅自己。只提醒开启后发布的新帖，重复开启保留原起点。关闭提醒不影响普通关注，取消普通关注会同时移除提醒。Worker 投递时重新核对订阅和起点，取消后重新开启不会补发之前的帖子。

## 升级与回退

1. 暂停社交写入，排空旧发布 Outbox 和 Fanout，记录 Kafka 消费位点，停止旧 Worker 并备份数据库。确保 022 至 024 已应用，所有发帖端均在事务内推进分片及作者版本。按部署选择 [共享库 029](../migrations/029_social_messages.sql) 或 [Social 库 029](../migrations/social/029_social_messages.sql)，在对应库执行一次。迁移新增 `social_message_outbox`、`social_special_follows`、`social_notifications` 和 `social_feed_seen` 四张表，不回填历史互动。
2. 确认 Kafka 可创建或已提供 `hmdp.social.messages.v1`，授予 Social Worker 发布及消费权限。先启动新版 Worker，再升级 Social RPC 和 Gateway，单体升级 API 和 Worker。核对消息投递、已读、Feed 红点和兼容入口后恢复写入。避免新旧写端并行，旧端不会生成互动消息。
3. 回退前再次停写，等待两个 Outbox、Fanout 和 Kafka 消费积压清空，保存位点。无法排空时保留新 Worker 处理积压，暂缓降级。先撤下新入口，再回退服务和 Worker。保留 029 表、主题和位点，旧版运行期间发生的互动不会自动补发。重新使用旧通知路径前清理旧通知键和证明，核对 MySQL 后恢复流量。

恢复备份或重用 ID 时暂停相关读写和投递，清理受影响的 Feed 窗口、推拉事件、消息和详情缓存，重启相关实例清空本地 L1。不要清空共享 Redis 的会话或订单数据。

## 发布与 Redis 键

发布时按粉丝数决定每篇帖子的投递方式。`SOCIAL_PULL_MIN_FOLLOWERS` 默认 10,000，达到阈值走拉取，设为 0 则全部推送。只有推送帖子写入 `social_blog_outbox`，经 `hmdp.social.blog-published.v1` 分发 Feed 事件。推送和拉取帖子都可能因提及或特别关注写入独立的消息 Outbox。

两种方式都在发帖事务内按作者 ID 对 32 取模，锁定并递增对应分片的发布版本。写端先为新作者插入版本记录，已有记录则递增 `revision`，避免多个新作者并发首发时锁住同一索引间隙。随后用 `SELECT ... FOR UPDATE` 当前读取得分片新版本和作者上次发布的版本，最后更新 `publication_revision`。即使事务先前读过旧快照，也能接上前一篇帖子。

发布端在事务提交后写入推送事件暂存键或作者拉取集合。Feed 事件和窗口使用通知 Redis，未单独配置时共用主 Redis。

| 键 | 用途 | 有效期 |
| --- | --- | --- |
| `social:feed:event:<帖子ID>` | 暂存推送事件，Worker 消费 Kafka 消息后在 Fanout 时读取 | 24 小时 |
| `social:feed:push:<读者ID>` | Worker 写入粉丝的推送事件集合 | 24 小时 |
| `social:feed:pull:<作者ID>` | 发布端直接写入作者的拉取事件集合 | 24 小时 |
| `social:feed:window:v1:<读者ID>` | 完整的头部 ID 列表、关注版本、分片版本及校验和 | 180 至 209 秒 |

推送和拉取事件均使用 Redis 有序集合（ZSET），按定宽帖子 ID 排序。每次写入只保留 ID 最大的 64 条，每次读取每个键最多取最新 64 条。旧键即使超过 64 条也按此上限读取，下次写入时自动裁剪，无需批量清理。事件含帖子 ID、作者 ID、本次版本、同一作者的上次版本和校验和。

## Feed 如何处理乱序和漏投

Feed 在同一 MySQL 可重复读快照中核对版本和页面数据。Redis 不可用时从 MySQL 回源。消息列表不检查发布时钟。

- 窗口缺失、损坏，关注版本变化，或任一分片版本倒退时，不能复用旧结果。所有分片版本均未变化时，无需查询变更作者。
- 各分片累计推进不超过 512 次时，直接筛选读者关注的变更作者，最多查 17 人。超过 512 次时，先跨分片查最多 513 名不同的变更作者，再核对关注关系。同一作者多次发帖只占一个名额。
- 变更作者总数超过 512 人，或其中读者关注的作者超过 16 人时，放弃增量。此时与窗口失效时一样，Feed 首页从 MySQL 重建，Feed 游标请求只查当前页。未超限且只有未关注的作者发帖时，沿用原列表并推进版本。

Feed 窗口可复用时，按以下步骤处理增量。

1. 只处理本次变更且读者仍关注的作者。
2. 同时查读者推送集合和这些作者的拉取集合。以 MySQL 快照中的作者最新版本为起点，沿上次版本回溯，直到不高于旧窗口对应的分片版本。同一分片有多个作者，版本跳号正常。按链回溯可忽略到达顺序和快照之后的事件，也能跨越投递方式切换。
3. 若链中缺项、版本冲突或帖子 ID 重复，只从 MySQL 补查这些作者。将补查结果、完整链和旧窗口按帖子 ID 降序去重，保留最新 51 条。事务结束后仅当 Redis 原值未变才写回窗口，防止并发旧读覆盖新窗口。

**窗口最多覆盖连续 5 页。** 每页返回 10 条，多读 1 条判断是否还有下一页。51 条包含第 5 页所需的第 51 条。满窗口中小于游标的 ID 不足 11 条时，直接从 MySQL 查该页。翻页期间有新帖挤出旧帖，可能提前回源。窗口不足 51 条表示已覆盖全部结果。冷游标只查当前页，不用该页填充头部窗口。

### 正文和动态字段

Feed 窗口按本页候选 ID 用同一条 SQL 批量读取标题、图片、正文、作者、店铺、发布时间、投递方式和点赞、评论计数，同时核对关注关系和当前读者的点赞状态。返回行数与候选数不符时，从 MySQL 整页重查。SQL 报错直接返回错误。开启[资料投影](data.md)时，同一条 SQL 还读取昵称、头像和删除标记。已删除资料显示“已删除用户”并清空头像，缺失资料在事务结束后按作者去重批量回源。点赞和评论由 Worker 汇总分桶计数，排障时注意投影延迟。

`SOCIAL_DETAIL_CACHE` 默认开启，仅控制独立博客详情接口的公共详情缓存。主 Redis 使用 `social:blog:{帖子ID}:detail`，当前读者的点赞状态单独查库。`SOCIAL_DETAIL_L1` 默认关闭，仅在详情缓存开启时生效。两个开关都不改变 Feed 的正文读取方式。新版本不再读写旧版正文副本 `:feed`，最后一次写入后 10 秒自行过期。

## 消息投递与缓存

互动写入和 `social_message_outbox` 事件在同一事务提交。Social Worker 将事件投递到 `hmdp.social.messages.v1`，由消费组 `hmdp-social-messages-v1` 写入 `social_notifications`。默认在消费循环内按订阅人分批投递特别关注，独立分库另有[分片试验](#特别关注消息分片)。唯一键 `(receiver_id, event_id)` 防止重放重复插入或重置已读状态。写入成功到消息可见之间存在异步延迟。

消息首页和未读数在通知 Redis 分别使用 `social:messages:{用户ID}:first` 和 `social:messages:{用户ID}:unread`，有效期 10 秒。游标页直接查 MySQL。新消息落库和标记已读后失效两个键，缓存不可用时查库，失效失败时可能短暂读到旧值。旧通知 ZSET 和证明键不参与消息读取。

在 Social 环境执行 `go run ./app/social/worker warm-social-inbox 11` 预热用户 11 的消息首页与未读数。命令检查两个缓存键，失败时核对数据库、Redis 地址和访问权限。用该用户登录后比对列表及未读数和 MySQL 记录。

## 特别关注消息分片

**默认关闭，限隔离分库试验。** [正式对照](performance.md#特别关注分片正式轮)两档均无效，继续使用原链路。分片只处理 `special_post`，不改消息 Topic、消费组、HTTP 接口、普通互动或 Feed。启用条件与排空步骤见[分库迁移与回退](data.md#特别关注消息迁移与回退)。

1. [消费端](../internal/social/message_worker.go)把事件和全部分片写入同一事务，成功后才提交 Kafka 位点。固定当时最大订阅者 ID 为上界，最多 256 名订阅者用 1 片，更多则按用户 ID 对 8 取余分成 8 片。重放相同事件复用原任务与游标。相同事件 ID 的发送者或帖子冲突按无效事件处理，存储或任务状态错误保留重试。
2. 每个独立 Worker 的 MySQL 最大连接数为 1–7 时启动 1 个轮询协程，为 0（不限）或至少 8 时启动 2 个。与控制 Feed 的 `SOCIAL_FANOUT_WORKERS` 分开。[每次事务](../internal/social/message_fanout.go)按到期时间用 `FOR UPDATE SKIP LOCKED` 取一片，按游标读取至多 256 名订阅者，插入时复核仍关注、`since_blog_id` 小于帖子 ID 且非作者。保存消息和推进游标同事务提交。即使全页都无资格也推进，重放不改已读。已知失败按 1 至 64 秒指数退避，进程退出后由其他已启用的 Worker 接续。
3. 新增消息后释放数据库连接，再用 [Redis Pipeline](../internal/social/message_cache.go) 逐人删除首页与未读数缓存。每页最多两次，每次限时 75 ms。两次都失败会记录 `message page cache invalidation failed`，不会回滚已提交的消息或重跑数据库分页。进程在提交后、删除前退出也可能留下旧值。排障时核对[分片指标](architecture.md#指标和链路)、失败页涉及的账号、缓存和 MySQL，不能只看 Kafka 位点或把整页都算作读旧。

## 观察指标

按实例分组，查看 `hmdp_social_notification_cache_total` 的 `outcome` 在同一时段的增量。页面结果和事件链结果分开统计。

- 页面结果为 `feed_hit`（沿用窗口）、`feed_delta`（增量合并）、`feed_authority`（重建或整页重查）、`feed_cursor_fallback`（游标回源）。计算窗口直接命中率时，用 `feed_hit` 除以这四项之和。命中仍会查 MySQL。
- 仅在尝试增量合并时记录 `feed_events_complete` 或 `feed_events_fallback`。事件链完整率为前者除以两者之和。补查部分作者后仍可能记为 `feed_delta`，也可能继续走游标回源或整页重查。事件结果不能再加到页面总数。`feed_events_push` 和 `feed_events_pull` 标记用到的来源，同一次读取可同时计入两项。

结合 `hmdp_social_inbox_sql_seconds` 的 `phase` 查看版本校验（`version`）、增量补查（`merge`）、页面重建（`rebuild`）和详情读取（`details`）。事件补查增多时，检查 Redis 超时、键过期、Outbox 积压和 Fanout 延迟。升级或切换 Redis 实例时同时观察 MySQL 连接等待和接口延迟。

## 消息延迟或返回 503 时

- 先按请求 ID 查 Gateway 和 Social RPC 日志，区分会话 Redis、RPC 熔断、写入并发槽和 MySQL 错误。旧的 `notifications_overload` 等 `notifications_*` 结果已停用。`hmdp_social_notification_cache_total` 只统计 Feed，不能用来推断消息缓存命中率。
- 对照 `social_message_outbox` 的待发记录、`due_at` 和租约，检查消息消费组各分区 Lag、Worker 的重试及无效事件日志，再按收件人和事件 ID 查 `social_notifications`。记录已落库时复查两个消息缓存键。不要把 `hmdp_social_outbox_oldest_seconds` 当成消息积压指标，它只采样 `social_blog_outbox`。
- Feed 缺更新时，另查作者版本、`hmdp_social_fanout_pending_tasks` 和 `hmdp_social_fanout_failed_shards`。Redis 传输失败会触发分片重试，过期或缺失的事件由读取时的 MySQL 补查覆盖。历史压测见[混压记录](performance.md)。

## Feed 回归

先运行 `go test ./app/gateway/api/... ./app/social/rpc/... ./tests/contract` 核对路由、登录、参数和转发。联调时将 `MYSQL_BIN_DIR`、`REDIS_BIN_DIR`、`KAFKA_BIN_DIR` 和 `ETCD_BIN_DIR` 分别导出为各组件的可执行文件目录。确保 `PATH` 中有 Go、C 编译器、Java 和 Python 3，然后在项目根目录用 Bash 运行。

```bash
export GOMAXPROCS=8 MYSQL_MAX_OPEN_CONNS=32 SOCIAL_WRITE_CONCURRENCY=48
export SOCIAL_HOT_INTEGRATION=1 SOCIAL_HOT_RPC=1 SOCIAL_HOT_WORKLOAD=smoke
export SOCIAL_HOT_BLOGS=5000 SOCIAL_HOT_COMMENTS=10000
export SOCIAL_DETAIL_L1=true
export SOCIAL_COUNTER_BUCKET_COUNT=64 SOCIAL_FANOUT_WORKERS=4 SOCIAL_BALANCED_FANOUT=true

bash scripts/stage7-local.sh social-hot
```

**通过条件**为脚本退出码 0，且终端输出中 `Local validation artifacts` 指向的本次目录满足以下检查。

- `social-integration.log` 中 `TestFeedRecovery`、`TestFeedDetailWindow`、`TestInboxClockAuthorBoundsMySQL`、`TestMessageFlow`、`TestMessageReadsIntegration` 和 `TestMessageWorkerDelivery` 均为 `PASS`，没有跳过，包级结果为 `ok`。
- `social-smoke.log` 显示消息分页、读写隔离、特别关注和 Feed 更新校验通过。`social-message-lag.log` 中消息消费组追平，`social-message-audit.tsv` 依次为 27 条测试消息、1 条已读、7 种类型、0 条待发。终端显示 Kafka 消息投递和 Social RPC 契约检查通过。

失败时先查终端输出的首个错误。端口占用时换一段空闲的 `STAGE7_BASE_PORT` 后重跑。启动失败时检查组件目录及对应的 `mysql.log`、`redis.log`、`kafka.log` 或 `etcd.log`。集成测试失败时查 `social-integration.log` 的 `FAIL` 和 `DATA RACE`，若出现 `SKIP`，核对脚本创建的测试库、迁移和 Redis DB 1。接口断言失败时结合终端输出中的报错，按请求 ID 对照 `api*.log` 和 `social-rpc*.log`，投递异常再查 `worker.log`。

### 消息消费重启

`HMDP_MESSAGE_RESTART_TEST` 默认 `0`，只能和 `SOCIAL_HOT_INTEGRATION=1` 一起使用。先导出[Feed 回归](#feed-回归)示例中的环境变量。仅在隔离开发机运行，清除外部服务配置，不传媒体地址或真实凭据。脚本只接受本次启动的回环 Kafka，在无后台 Worker 写入的专用测试库和独立单分区 Topic 上验证重放。

```bash
(
  unset MEDIA_S3_ENDPOINT
  HMDP_MESSAGE_RESTART_TEST=1 SOCIAL_HOT_MESSAGE_PROBE=off bash scripts/stage7-local.sh social-hot
)
```

[重启用例](../internal/social/message_restart_test.go)在特别关注首批落库、消费位点尚未提交时终止测试消费者，修改订阅后启动新的消费者。先验证旧位点重放，再重复发布和发新帖。要求 `social-integration.log` 中 `TestMessageConsumerRestart` 通过且有 `PASS topic=stage7-message-`，最终 `duplicates=0 ineligible=0 outbox=0 lag=0`。失败先核对终止前已写行数、提交位点、退订和重订的截止帖子、已读状态，另开临时目录重跑。不要在压测中同时运行此用例。

### 分库消息分片回归

导出[Feed 回归](#feed-回归)中的变量，准备 MySQL 8、OpenSSL 和本机 etcd。只在隔离开发机使用，预留[探针端口](#消息可见延迟探针)，不传外部地址或凭据。[本地脚本](../scripts/social-message-split.sh)以 `SOCIAL_HOT_MESSAGE_FANOUT` 选择夹具，重置外部生产开关，限制 Social 账号只读写独立测试库。`off` 默认走共享库串行，`split-control` 在 Social 030 上串行，`split` 在同版 Social 库上启用分片。后两者要求 RPC、静态资料投影，关闭资料消费、故障注入和原版重启测试。

```bash
(
  unset MEDIA_S3_ENDPOINT
  export SOCIAL_HOT_RPC=1 SOCIAL_HOT_APIS=2 SOCIAL_HOT_WORKLOAD=smoke SOCIAL_HOT_INTEGRATION=1
  export SOCIAL_PROFILE_PROJECTION=true SOCIAL_PROFILE_CONSUMER=false
  export SOCIAL_HOT_MESSAGE_PROBE=off HMDP_MESSAGE_RESTART_TEST=0
  export SOCIAL_HOT_MESSAGE_FANOUT=split HMDP_MESSAGE_FANOUT_RESTART_TEST=1
  bash scripts/stage7-local.sh social-hot
)
```

`HMDP_MESSAGE_FANOUT_RESTART_TEST` 默认 `0`，单独在分库 smoke 中启用。要求退出 0、出现 `PASS split Social projection`，`social-fanout-integration.log` 中 `TestMessageFanoutMySQL`、`TestMessageFanoutSimulation`、`TestMessageFanoutCachePipeline` 和 [TestMessageFanoutRestart](../internal/social/message_fanout_restart_test.go) 均通过且有 `PASS fanout_restart`。`social-message-tasks.tsv` 应为 `1 1 0 0 1`，依次为任务、分片、异常任务、异常分片及符合预期的已读消息。失败先查迁移、账号隔离、任务游标、消费位点与资格，再对照缓存和已读状态，换新的临时目录重跑。

### 消息可见延迟探针

[探针](../scripts/social-message-probe.sh)默认关闭，限本地 `social-hot`。示例使用分库分片。要做同库串行对照改为 `split-control`，复测原版共享库改为 `off`。准备[Feed 回归](#feed-回归)所列工具，还需要 `setsid`、可用的 etcd 和足够的磁盘空间。三 Worker 时预留 `STAGE7_BASE_PORT`（默认 29840，范围 1024–65500）的偏移 0–13、17–29、32–35，独立通知 Redis 再留 31。以下从干净环境启动 60 秒诊断，每组使用新的临时实例，串行运行，不同时启动其他负载。

```bash
(
  export GOMAXPROCS=8 MYSQL_MAX_OPEN_CONNS=32 REDIS_POOL_SIZE=32 REDIS_POOL_TIMEOUT=300ms
  export SOCIAL_WRITE_CONCURRENCY=48 SOCIAL_COUNTER_BUCKET_COUNT=64 SOCIAL_FANOUT_WORKERS=4
  export SOCIAL_BALANCED_FANOUT=true SOCIAL_HOT_NOTIFICATION_REDIS=shared
  export SOCIAL_HOT_BLOGS=1000000 SOCIAL_HOT_COMMENTS=100000 SOCIAL_HOT_SECONDS=60
  export SOCIAL_HOT_WORKLOAD=combined SOCIAL_HOT_RPC=1 SOCIAL_HOT_INTEGRATION=0
  export SOCIAL_HOT_MESSAGE_FANOUT=split HMDP_MESSAGE_RESTART_TEST=0 HMDP_MESSAGE_FANOUT_RESTART_TEST=0
  for group in control same cross; do
    SOCIAL_HOT_MESSAGE_PROBE="$group" SOCIAL_HOT_PROBE_FOLLOWERS=10000 \
      bash scripts/stage7-local.sh social-hot || printf '%s 需核查报告\n' "$group"
  done
)
```

`control` 只额外注入普通点赞，`same` 和 `cross` 增加特别关注发帖，分别与点赞同分区、异分区。`SOCIAL_HOT_PROBE_WORKERS` 可选 1 或 3（默认 3），`SOCIAL_HOT_PROBE_FOLLOWERS` 可选 10000 或 100000（默认 10000）。`SOCIAL_HOT_PROBE_RATE` 默认为每秒 4 条普通事件，取 1–8。`SOCIAL_HOT_PROBE_SPECIAL_EVERY` 默认为每 30 秒一条特关事件，取 2–3600 秒。探针模式的 `SOCIAL_HOT_SECONDS` 取 2–900 秒，默认 900，正式轮保持 900。各组固定同一构建、数据规模、并发、注入节奏与 Redis 模式。

脚本为 Social Worker 启用 `messagebench` 构建标签。[注入器](../cmd/message-probe/run.go)直接写测试 Outbox，经原单消息 Topic 投递，另用[消息首页轮询](../cmd/message-probe/poll.go)检查可见性。此路径不计用户发起互动至写 Outbox 之前的耗时。保持资料静态，额外注入和轮询独立于社交流量。回退探针时去掉测试开关和构建标签，沿用原 Topic 和消费组。

从每次输出的 `Local validation artifacts` 记录三组目录，按下面顺序传给[比较工具](../scripts/message_probe_report.py)。

```bash
python3 scripts/message_probe_report.py compare "${CONTROL_DIR:?}" "${SAME_DIR:?}" "${CROSS_DIR:?}"
```

先核对 `probe-checks.tsv`、`probe-audit.json` 与 `probe-result.json`。`probe_errors` 中超过 250 ms 的注入延误、写入错误、轮询错误、轮询漏发和观察超时均须为零。除 `budget` 独立核算外，任何检查失败、审计缺失或分片缓存失效失败都会使测量无效。单 Worker 或非 900 秒的运行只供诊断。遇到非零退出先查 `invalid_checks`、`probe_errors` 和各分区位点，不用已成功观察的子集代替整组。单组退出 0 仍须查 HTTP 延迟与对照结果，比较脚本退出 0 仅表示完成比较。区分 `measurement_valid`、`comparison_valid` 与 `slo_met`，见[本地测量及限制](performance.md#2026-年-12-月-30-日消息可见延迟与消费者重启)。原始请求和轨迹仅保留在受限的本地目录，勿外发会话或账号明细。

[2026 年 12 月 30 日原版六组结果](performance.md#六组正式轮)未通过验收。对照组也会积压，消息首页响应时间和新消息可见时间要分别检查。10 万特别关注者的两组实验在[停机前均未排空](performance.md#分区积压与停机边界)。分片的[本地重启与重放](performance.md#特别关注分片试验)已通过，[正式轮](performance.md#特别关注分片正式轮)仍未通过。分库探针另查 `probe-drain-before.json`、`probe-drain-after.json`、三份 Worker 指标和分片逐页失效结果。停发后核实 SQL、Kafka、再查 SQL，排空限时 120 秒，前后分区归属须相同。

复核前先对齐停发、最后一次 Kafka 采样、数据库审计与 Worker 停机时间。按分区核对提交位点、末位点和最老消息年龄。若审计后仍有提交，保留原位点和证据，在消费排空、写入稳定后重新逐事件核对接收人和已读状态。只看到应用提交记录无法确认所有接收者已入库。若临时实例已清理，只报告审计截止时的缺口，另轮复测，不追补原轮数据。

### 通知 Redis 短测

`SOCIAL_HOT_NOTIFICATION_REDIS` 是本地 `social-hot` 实验参数。默认 `shared` 复用主 Redis。`always` 和 `cache` 仅能用于 `social-hot`，另起一个实例，监听本机 `STAGE7_BASE_PORT + 31`，运行前请确认端口空闲。`always` 开启 AOF 且每次写入刷盘，`cache` 关闭该实例的 AOF 和 RDB 快照。三组的主 Redis 均保持 `appendfsync always`，MySQL 的 `innodb_flush_log_at_trx_commit` 和 `sync_binlog` 均保持为 1。

沿用上面 smoke 示例导出的变量，在项目根目录串行运行以下短测。脚本预热请求只访问 `GET /messages`，不预热未读数或 Feed。至少保留 8 名读者供脚本抽查，预热人数不超过读者总数。此处只对比发帖、Feed 和消息列表，不覆盖完整分库混压。

```bash
(
for mode in shared always cache; do
  SOCIAL_HOT_NOTIFICATION_REDIS="$mode" SOCIAL_HOT_WORKLOAD=inbox_mix \
  SOCIAL_HOT_INTEGRATION=0 SOCIAL_HOT_ORDER_RATE=0 \
  SOCIAL_HOT_BLOGS=100000 SOCIAL_HOT_COMMENTS=10000 \
  SOCIAL_HOT_INBOX_VIEWERS=96 SOCIAL_HOT_WARM_VIEWERS=96 \
  SOCIAL_PULL_MIN_FOLLOWERS=10 SOCIAL_HOT_SECONDS=30 SOCIAL_HOT_RATE=40 \
  bash scripts/stage7-local.sh social-hot || exit $?
done
)
```

分别记录每轮 `Local validation artifacts` 目录。确认脚本退出码为 0、终端中 8 名读者的 Feed、消息首页和未读数均与 MySQL 一致。查看 `social-warm.json` 和 `social-hot.json` 核对预热、漏发和请求状态。主 Redis 日志为 `redis.log`，快照为 `social-redis-{before,load-end,after}.txt`。隔离模式另查 `notification-redis.log` 和 `social-notification-redis-{before,load-end,after}.txt`。若 `social-redis-checks.log` 未显示 `PASS`，先核对端口、进程归属和持久化设置。

**切换通知 Redis。** 生产隔离缓存必须使用专用 Redis 实例，禁止关闭主 Redis 的持久化。Social RPC（单体为 API）和 Social Worker 必须配置相同的 `SOCIAL_NOTIFICATION_REDIS_ADDR` 和 `SOCIAL_NOTIFICATION_REDIS_PASSWORD`。无持久化实例重启后，Feed 在后续读取时从 MySQL 重建窗口或补查缺失事件涉及的作者。消息缓存丢失后，首次读取按收件人回查 MySQL。分批预热活跃用户的消息首页与未读数，观察 MySQL 连接等待和读请求延迟，再逐步恢复流量。若只需恢复共用主 Redis，在服务和 Worker 同步清空上述两项配置并重启，重新核对预热和页面结果。
