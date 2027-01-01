# 社交读写与消息中心

接入时从[网关路由](../app/gateway/api/gateway.api#L255)、[身份和参数检查](../app/gateway/api/internal/handler/socialhandler.go)查起。微服务由 Gateway 调用 [Social RPC](../app/social/rpc/social.proto)，图片上传由网关单独处理。共享库部署由 Gin API 直接处理。

- 客户端可先看[帖子与互动](#帖子评论关注和图片)、[关注动态与互动消息](#关注动态与互动消息)。
- 运维按[升级与回退](#升级与回退)部署，按[消息排障](#消息延迟或返回-503-时)检查投递。默认串行消费。分片和错峰只用于隔离分库试验，[大作者时延尚未达标](performance.md#v5-两档复测)。
- [功能回归](#feed-回归)和[可见延迟探针](#消息可见延迟探针)分开跑。[本轮缓存验证](performance.md#2027-年-1-月-1-日社交消息回归)未重测混压时延。

## 帖子、评论、关注和图片

登录请求使用 `Authorization: Bearer <token>`，作者和操作者由会话决定。可选登录的接口不带令牌可匿名访问，带无效令牌返回 401。公开接口不解析会话。

| 请求 | 身份 | 输入与重试 |
|---|---|---|
| `GET /blog/:id`、`GET /blog/hot`、`GET /blog/of/user?id=…` | 可选登录 | 查详情、热门或指定作者的列表。作者列表用 `current`，默认 1，最大 10000。 |
| `GET /blog/of/me`、`POST /blog` | 登录 | 查自己的帖子或发帖。发帖 JSON 必填 `shopId`、`title`、`content`，可选 `images` 为字符串。成功返回帖子 ID，响应丢失时先查自己的帖子，直接重发可能重复。 |
| `GET /blog/likes/:id` | 公开 | 查最近点赞用户。 |
| `PUT /blog/like/:id?liked=true`、`DELETE /blog/like/:id` | 登录 | PUT 必传小写 `true` 或 `false`，DELETE 取消点赞。重复设置相同状态不会翻转。 |
| `GET /blog/:id/comments` | 公开 | 用 `afterId` 续查，带 `parentId` 查询回复。 |
| `POST /blog/:id/comments` | 登录 | JSON 的 `content` 去首尾空白后为 1–1000 字符，回复传 `parentId`。返回 201，可用下述幂等键重试。 |
| `DELETE /blog/:id/comments/:commentId` | 登录 | 仅评论作者可软删除，重复删除不重复扣数。 |
| `PUT /follow/:id/:state` | 登录 | 对其他用户设置小写 `true` 或 `false`，重复设置同一状态幂等。 |
| `GET /follow/or/not/:id`、`GET /follow/common/:id` | 登录 | 查关注状态、共同关注。后者支持 `afterId` 和 `limit`（1–100）。 |
| [`POST /media/images`](../app/gateway/api/internal/handler/mediahandler.go) | 登录 | `multipart/form-data` 首字段 `image`，JPEG 或 PNG，最多 5 MiB、1,600 万像素。成功返回 201 和 `data.url`。每次上传生成新对象。 |

[评论幂等键](../internal/social/comments.go)使用可选请求头 `Idempotency-Key`，非空时最多 128 字节。同一作者在同一帖子重试须沿用键、回复目标和去首尾空白后的正文，服务返回原 ID。改目标或内容却复用键返回 409。不传键无法防止重复创建。

[图片存储](../internal/media/upload.go)依赖 S3 兼容对象存储。未配置 `MEDIA_S3_ENDPOINT` 时上传返回 503。开启后需配置存储桶、可访问的公开地址和服务端凭据。浏览器只需使用返回的网址。[`blog-like.js`](../frontend/blog-like.js) 和[配套补丁](../frontend/blog-like.patch)供旧页面接入显式点赞状态，仓库未包含完整的消费者网页。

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

[回源选取帖子 ID](../internal/social/feed.go) 时，关注不超过 32 人按作者索引查。超过 32 人以首页最大帖子 ID 或翻页游标为起点，先按主键探查到起点减 4096 的位置，包含下界，翻页时排除游标本身。ID 空洞不代表已到表尾。若未取够且下界大于 0，再用主键定位下方第 4096 条实际帖子，按此边界补查一次。定位时计入未关注作者的帖子，不足 4096 条就查到表尾。两段范围不重叠。

仍未取够时，只找在更低区间有帖的关注作者。至多 2000 人时每批最多 64 人，按作者索引查询并降序合并。超过 2000 人继续沿主键向下查到取够或表尾。关注作者发帖稀疏时，额外定位、扫描和作者查询都会增加开销，整次回源可能扫描远超 4096 行。

### 正文和动态字段

Feed 窗口按本页候选 ID 用同一条 SQL 批量读取标题、图片、正文、作者、店铺、发布时间、投递方式和点赞、评论计数，同时核对关注关系和当前读者的点赞状态。返回行数与候选数不符时，从 MySQL 整页重查。SQL 报错直接返回错误。开启[资料投影](data.md)时，同一条 SQL 还读取昵称、头像和删除标记。已删除资料显示“已删除用户”并清空头像，缺失资料在事务结束后按作者去重批量回源。点赞和评论由 Worker 汇总分桶计数，排障时注意投影延迟。

`SOCIAL_DETAIL_CACHE` 默认开启，仅控制独立博客详情接口的公共详情缓存。主 Redis 使用 `social:blog:{帖子ID}:detail`，当前读者的点赞状态单独查库。`SOCIAL_DETAIL_L1` 默认关闭，仅在详情缓存开启时生效。两个开关都不改变 Feed 的正文读取方式。新版本不再读写旧版正文副本 `:feed`，最后一次写入后 10 秒自行过期。

## 消息投递与缓存

互动写入和 `social_message_outbox` 事件在同一事务提交。Social Worker 将事件投递到 `hmdp.social.messages.v1`，由消费组 `hmdp-social-messages-v1` 写入 `social_notifications`。默认在消费循环内按订阅人分批投递特别关注，独立分库另有[分片试验](#特别关注消息分片)。唯一键 `(receiver_id, event_id)` 防止重放重复插入或重置已读状态。写入成功到消息可见之间存在异步延迟。

消息首页和未读数在通知 Redis 分别使用 `social:messages:{用户ID}:first` 和 `social:messages:{用户ID}:unread`，有效期 10 秒。游标页直接查 MySQL。新消息落库和标记已读后失效两个键，缓存不可用时查库，失效失败时可能短暂读到旧值。旧通知 ZSET 和证明键不参与消息读取。

[缓存未命中](../internal/social/message_cache.go)时先尝试以随机标记占位 2 秒，再读 MySQL。只有占位仍匹配才回填。删除缓存同时移除占位，避免提交前开始的旧查询在删除后写回。缓存错误不回滚已提交的消息。

| [消费路径](../internal/social/message_worker.go) | 普通消息 | 特别关注 |
|---|---|---|
| 默认串行 | 逐条入库，新增才删除该用户的两个键。 | 消费循环按用户 ID 每页最多 256 人，插入时复核订阅。有新增才按人删除缓存，多人时最多 8 个协程，150 ms 后停止派发。处理完事件才确认位点。 |
| [分库分片](#特别关注消息分片) | 最多 8 条连续消息一组。多条提交成功后批量删缓存，单条和回退路径按人删，重放也删。 | 任务入库即可确认位点。另由轮询协程按页投递，有新增才按页批量删除缓存。 |

在 Social 环境执行 `go run ./app/social/worker warm-social-inbox 11` 预热用户 11 的消息首页与未读数。命令检查两个缓存键，失败时核对数据库、Redis 地址和访问权限。用该用户登录后比对列表及未读数和 MySQL 记录。

## 特别关注消息分片

**默认关闭，限隔离分库试验。** 共享库和线上保持 `SOCIAL_MESSAGE_FANOUT_ENABLED=false`。在独立 MySQL 8 Social 库确认 029 和资料投影后，按[分库迁移与回退](data.md#特别关注消息迁移与回退)停写、排空、备份并执行 030。迁移使用独立的建表账号。[本地分库夹具](../scripts/social-message-split.sh)只授予运行账号指定 Social 库的 SELECT、INSERT、UPDATE、DELETE，检查不能访问其他业务库。全部专用 Social Worker 同时设置 `SOCIAL_PROFILE_PROJECTION=true`、`SOCIAL_MESSAGE_FANOUT_ENABLED=true` 并重启。启动检查失败先修复库结构或投影，禁止与串行消费者混跑。该开关同时启用普通消息批提交和 `special_post` 分片，沿用原消息 Topic、消费组和 HTTP 接口，不影响 Feed 消费。

**普通消息。** [消费端](../internal/social/message_group.go)阻塞取首条。若首条是通过原有校验的普通消息，后续拉取共用 1 ms 期限，含首条最多 8 条。仅合并同一消息 Topic、同分区且 Kafka offset 逐条加 1 的有效普通消息。遇特别关注、非法消息、分区切换、位点不连续或超时才返回的消息，保留这一条，处理完当前组后再处理它。单条沿用原处理逻辑。

组内有多条时，在一个 MySQL 事务内逐条执行幂等插入，分别按 `RowsAffected` 判断新增。提交后按收件人首次出现顺序去重，用一次 Redis Pipeline 批量删除缓存。每个收件人的首页和未读数键同槽，共用一条 `DEL`。应用层整批最多尝试两次，每次限时 75 ms，重放也删除，失败记日志并由 10 秒缓存过期兜底。重复记录保留原 ID、创建时间和已读状态。随后按原序逐条提交 Kafka 位点，提交失败只重试当前位点。事务失败或提交结果不明时，按原序退回单条处理，沿用无效事件记录和可重试错误处理规则。退出时未确认的消息由消费组重放。

**特别关注。** 有效事件的 Kafka 位点可在任务持久化后确认，全部接收人可见还需等待分片投递。

1. [消费端](../internal/social/message_worker.go)把事件和全部分片写入同一事务，成功后才提交 Kafka 位点。固定当时最大订阅者 ID 为上界，最多 256 名订阅者用 1 片，更多则按用户 ID 对 8 取余分成 8 片。重放相同事件复用原任务与游标。相同事件 ID 的发送者或帖子冲突按无效事件处理，存储或任务状态错误保留重试。
2. 每个独立 Worker 的 MySQL 最大连接数为 1–7 时启动 1 个轮询协程，为 0（不限）或至少 8 时启动 2 个。与控制 Feed 的 `SOCIAL_FANOUT_WORKERS` 分开。[每次事务](../internal/social/message_fanout.go)按到期时间用 `FOR UPDATE SKIP LOCKED` 取一片，按游标读取至多 256 名订阅者，插入时复核仍关注、`since_blog_id` 小于帖子 ID 且非作者。保存消息和推进游标同事务提交。即使全页都无资格也推进，重放不改已读。已知失败按 1 至 64 秒指数退避，进程退出后由其他已启用的 Worker 接续。
3. 新增消息后释放数据库连接，再用 [Redis Pipeline](../internal/social/message_cache.go) 逐人删除首页与未读数缓存。每页最多两次，每次限时 75 ms。两次都失败会记录 `message page cache invalidation failed`，不会回滚已提交的消息或重跑数据库分页。进程在提交后、删除前退出也可能留下旧值。排障时核对[分片指标](architecture.md#指标和链路)、失败页涉及的账号、缓存和 MySQL，不能只看 Kafka 位点或把整页都算作读旧。

**页间错峰默认关闭。** 启用分片后，`SOCIAL_MESSAGE_FANOUT_PACING_ENABLED=false` 时正常推进游标不额外推迟下一页，普通消息仍按上述规则批提交。仅在已启用分片的专用 Social Worker 上可设为 `true`，其他 Worker 或未启用分片的组合会被[启动检查](../internal/app/worker.go)拒绝。全部副本须采用相同设置并重启。只关闭错峰时保持分片开启，已写入 MySQL 的 `due_at` 仍然有效。

开启错峰后，八分片任务的各片首批立即可领。每个非尾页推进游标时，按分片 0–7 将下一页的 `due_at` 设为数据库当前时间加 180、185、191、197、202、208、214、220 ms。等待期间不持锁或占用轮询协程。错峰用于分散连续写入，可能拉长后续收件人的等待和整体排空时间。实际领取还受轮询和积压影响。单分片不加延时，失败退避单独计算。

**恢复与回退。** 异常退出后保留原库和位点，用已启用分片的 Worker 接续任务。回退时先停写，保持 Worker 运行，确认消息 Outbox 清空、各分区位点追平并复查任务和分片均已完成，核对收件人、已读状态和缓存后停全部 Social Worker，统一关闭错峰和分片两个开关并重启，验证串行投递后恢复写入。保留任务表与游标。未排空时继续运行分片 Worker，关闭开关的 Worker 不会接手这些任务。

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

先运行以下检查。普通测试核对路由、参数和缓存调用，外部夹具未启用时对应契约或集成用例会跳过。带标签的测试检查探针轨迹。

```bash
go test -count=1 ./app/gateway/api/... ./app/social/rpc/... ./internal/social ./tests/contract
go test -count=1 -tags messagebench ./internal/social -run '^TestMessage(Group|Bench)'
python3 -m unittest discover -s scripts -p 'test_message_probe_report.py'
```

在干净的本地环境运行，不传外部服务地址、媒体配置或真实凭据。联调时将 `MYSQL_BIN_DIR`、`REDIS_BIN_DIR`、`KAFKA_BIN_DIR` 和 `ETCD_BIN_DIR` 分别导出为各组件的可执行文件目录。确保 `PATH` 中有 Go、C 编译器、Java 和 Python 3，然后在项目根目录用 Bash 运行。

```bash
export GOMAXPROCS=8 MYSQL_MAX_OPEN_CONNS=32 SOCIAL_WRITE_CONCURRENCY=48
export SOCIAL_HOT_INTEGRATION=1 SOCIAL_HOT_RPC=1 SOCIAL_HOT_WORKLOAD=smoke
export SOCIAL_HOT_BLOGS=5000 SOCIAL_HOT_COMMENTS=1000
export SOCIAL_HOT_MESSAGE_FANOUT=off SOCIAL_HOT_MESSAGE_FANOUT_PACING=off SOCIAL_HOT_MESSAGE_PROBE=off
export HMDP_MESSAGE_RESTART_TEST=0 HMDP_MESSAGE_FANOUT_RESTART_TEST=0
export SOCIAL_DETAIL_L1=true
export SOCIAL_COUNTER_BUCKET_COUNT=64 SOCIAL_FANOUT_WORKERS=4 SOCIAL_BALANCED_FANOUT=true

bash scripts/stage7-local.sh social-hot
```

**通过条件**为脚本退出码 0，且终端输出中 `Local validation artifacts` 指向的本次目录满足以下检查。

- `social-integration.log` 中 `TestFeedRecovery`、`TestFeedDetailWindow`、`TestFeedProbeRangesMySQL`、`TestInboxClockAuthorBoundsMySQL`、`TestMessageFlow`、`TestMessageReadsIntegration` 和 `TestMessageWorkerDelivery` 均为 `PASS`，没有跳过，包级结果为 `ok`。
- `social-smoke.log` 显示消息分页、读写隔离、特别关注和 Feed 更新校验通过。`social-message-lag.log` 中消息消费组追平，`social-message-audit.tsv` 依次为 27 条测试消息、1 条已读、7 种类型、0 条待发。终端显示 Kafka 消息投递和 Social RPC 契约检查通过。

失败时先查终端输出的首个错误。端口占用时换一段空闲的 `STAGE7_BASE_PORT` 后重跑。启动失败时检查组件目录及对应的 `mysql.log`、`redis.log`、`kafka.log` 或 `etcd.log`。集成测试失败时查 `social-integration.log` 的 `FAIL` 和 `DATA RACE`，分片、资料投影和重启测试需专用夹具，若上列必验项出现 `SKIP`，核对脚本创建的测试库、迁移和 Redis DB 1。接口断言失败时结合终端输出中的报错，按请求 ID 对照 `api*.log` 和 `social-rpc*.log`，投递异常再查 `worker.log`。

### 消息消费重启

`HMDP_MESSAGE_RESTART_TEST` 默认 `0`，只能和 `SOCIAL_HOT_INTEGRATION=1` 一起使用。先导出[Feed 回归](#feed-回归)示例中的环境变量。仅在隔离开发机运行，清除外部服务配置，不传媒体地址或真实凭据。脚本只接受本次启动的回环 Kafka，在无后台 Worker 写入的专用测试库和独立单分区 Topic 上验证重放。

```bash
(
  unset MEDIA_S3_ENDPOINT
  HMDP_MESSAGE_RESTART_TEST=1 SOCIAL_HOT_MESSAGE_PROBE=off bash scripts/stage7-local.sh social-hot
)
```

[重启用例](../internal/social/message_restart_test.go)在特别关注首批落库、消费位点尚未提交时终止测试消费者，修改订阅后启动新的消费者。先验证旧位点重放，再重复发布和发新帖。要求 `social-integration.log` 中 `TestMessageConsumerRestart` 通过且有 `PASS topic=stage7-message-`，最终 `duplicates=0 ineligible=0 outbox=0 lag=0`。失败先核对终止前已写行数、提交位点、退订和重订的截止帖子、已读状态，另开临时目录重跑。若基线就失败，保留首个失败行及 `sending baseline event`、`checking baseline consumer offset` 的进度。用例失败时只清理匹配本次事件、发送者、帖子和类型的待发记录。此措施用于隔离后续用例，[首次三项失败](performance.md#2027-年-1-月-1-日合并前隔离回归)的根因仍未知。不要在压测中同时运行此用例。

### 分库消息分片回归

导出[Feed 回归](#feed-回归)中的变量，准备 MySQL 8、OpenSSL 和本机 etcd。只在隔离开发机使用，预留[探针端口](#消息可见延迟探针)，不传外部地址或凭据。[本地脚本](../scripts/social-message-split.sh)以 `SOCIAL_HOT_MESSAGE_FANOUT` 选择夹具，重置外部生产开关，限制 Social 账号只读写独立测试库。`off` 默认走共享库串行，`split-control` 在 Social 030 上串行，`split` 在同版 Social 库上启用普通消息批提交和特别关注分片。后两者要求 RPC、静态资料投影，关闭资料消费、故障注入和原版重启测试。

本地 `SOCIAL_HOT_MESSAGE_FANOUT_PACING` 只接受 `off`（默认）和 `on`。仅 `split` 可选 `on`，脚本将同一设置传给各 Worker。以下按顺序验证两种模式。

```bash
(
  unset MEDIA_S3_ENDPOINT
  export SOCIAL_HOT_RPC=1 SOCIAL_HOT_APIS=2 SOCIAL_HOT_WORKLOAD=smoke SOCIAL_HOT_INTEGRATION=1
  export SOCIAL_PROFILE_PROJECTION=true SOCIAL_PROFILE_CONSUMER=false
  export SOCIAL_HOT_MESSAGE_PROBE=off HMDP_MESSAGE_RESTART_TEST=0
  export SOCIAL_HOT_MESSAGE_FANOUT=split HMDP_MESSAGE_FANOUT_RESTART_TEST=1
  for pacing in off on; do
    SOCIAL_HOT_MESSAGE_FANOUT_PACING="$pacing" bash scripts/stage7-local.sh social-hot || exit $?
  done
)
```

`HMDP_MESSAGE_FANOUT_RESTART_TEST` 默认 `0`，单独在分库 smoke 中启用。两轮均要求退出 0、出现 `PASS split Social projection`，`social-fanout-integration.log` 中 `TestMessageFanoutSchema`、`TestMessageFanoutSpacing`、`TestMessageFanoutMySQL`、`TestMessageFanoutSimulation`、`TestMessageFanoutCachePipeline`、[TestMessageFanoutGroupMySQL](../internal/social/message_group_test.go)（普通消息批提交与重放）和 [TestMessageFanoutRestart](../internal/social/message_fanout_restart_test.go)（特别关注任务重启）均通过且有 `PASS fanout_restart`。两轮日志中的 `first_page_delay_us` 应分别为 0 和 180000，`fanout restart pacing` 分别为 `false` 和 `true`。`social-message-tasks.tsv` 应为 `1 1 0 0 1`，依次为任务、分片、异常任务、异常分片及符合预期的已读消息。失败先查迁移、账号隔离、任务游标、消费位点与资格，再对照缓存和已读状态，换新的临时目录重跑。

### 消息可见延迟探针

[探针](../scripts/social-message-probe.sh)默认关闭，限本地 `social-hot`。示例使用分库分片。要做同库串行对照改为 `split-control`，复测原版共享库改为 `off`。准备[Feed 回归](#feed-回归)所列工具，还需要 `setsid`、可用的 etcd 和足够的磁盘空间。三 Worker 时预留 `STAGE7_BASE_PORT`（默认 29840，范围 1024–65500）的偏移 0–13、17–29、32–35，独立会话 Redis 再留 30，独立通知 Redis 再留 31。以下从干净环境启动 60 秒诊断，每组使用新的临时实例，串行运行，不同时启动其他负载。

```bash
(
  export GOMAXPROCS=8 MYSQL_MAX_OPEN_CONNS=32 REDIS_POOL_SIZE=32 REDIS_POOL_TIMEOUT=300ms
  export SOCIAL_WRITE_CONCURRENCY=48 SOCIAL_COUNTER_BUCKET_COUNT=64 SOCIAL_FANOUT_WORKERS=4
  export SOCIAL_BALANCED_FANOUT=true SOCIAL_HOT_NOTIFICATION_REDIS=shared
  export SOCIAL_HOT_BLOGS=1000000 SOCIAL_HOT_COMMENTS=100000 SOCIAL_HOT_SECONDS=60
  export SOCIAL_HOT_WORKLOAD=combined SOCIAL_HOT_RPC=1 SOCIAL_HOT_INTEGRATION=0
  export SOCIAL_HOT_MESSAGE_FANOUT=split HMDP_MESSAGE_RESTART_TEST=0 HMDP_MESSAGE_FANOUT_RESTART_TEST=0
  export SOCIAL_HOT_MESSAGE_FANOUT_PACING=off
  for group in control same cross; do
    SOCIAL_HOT_MESSAGE_PROBE="$group" SOCIAL_HOT_PROBE_FOLLOWERS=10000 \
      bash scripts/stage7-local.sh social-hot || printf '%s 需核查报告\n' "$group"
  done
)
```

`control` 只额外注入普通点赞，`same` 和 `cross` 增加特别关注发帖，分别与点赞同分区、异分区。`SOCIAL_HOT_PROBE_WORKERS` 可选 1 或 3（默认 3），`SOCIAL_HOT_PROBE_FOLLOWERS` 可选 10000 或 100000（默认 10000）。`SOCIAL_HOT_PROBE_RATE` 默认为每秒 4 条普通事件，取 1–8。`SOCIAL_HOT_PROBE_SPECIAL_EVERY` 默认为每 30 秒一条特关事件，取 2–3600 秒。探针模式的 `SOCIAL_HOT_SECONDS` 取 2–900 秒，默认 900，正式轮保持 900。各组固定同一构建、数据规模、并发、注入节奏、消息模式、错峰开关、两项 Redis 模式与 MySQL 资源配置。

脚本将社交和秒杀负载分别固定为每秒 360 次和 5 笔，启用静态资料投影并关闭资料消费。为 Social Worker 启用 `messagebench` 构建标签。[注入器](../cmd/message-probe/run.go)直接写测试 Outbox，经原单消息 Topic 投递，另用[消息首页轮询](../cmd/message-probe/poll.go)检查可见性。此路径不计用户发起互动至写 Outbox 之前的耗时。保持资料静态，额外注入和轮询独立于社交流量。回退探针时去掉测试开关和构建标签，沿用原 Topic 和消费组。

当前 `split` 默认不加页间延时。V5 测量时八分片固定错峰，对应当前显式设置 `SOCIAL_HOT_MESSAGE_FANOUT_PACING=on` 的调度策略，不能把 V5 数据当作当前默认模式的结果。切换模式后需完整重跑三组。历史审计使用该轮冻结源码中的对应版本脚本，保留原始目录和报告，不跨版本拼组。

从每次输出的 `Local validation artifacts` 记录三组目录，按下面顺序传给[比较工具](../scripts/message_probe_report.py)。

```bash
python3 scripts/message_probe_report.py compare "${CONTROL_DIR:?}" "${SAME_DIR:?}" "${CROSS_DIR:?}"
```

先核对 `probe-checks.tsv`、`probe-audit.json` 与 `probe-result.json`。`probe_errors` 中超过 250 ms 的注入延误、写入错误、轮询错误、轮询漏发和观察超时均须为零。除 `budget` 独立核算外，任何检查失败、审计缺失或分片缓存失效失败都会使测量无效。单 Worker 或非 900 秒的运行只供诊断。遇到非零退出先查 `invalid_checks`、`probe_errors` 和各分区位点，不用已成功观察的子集代替整组。单组退出 0 仍须查 HTTP 延迟与对照结果，比较脚本退出 0 仅表示完成比较。区分 `measurement_valid`、`comparison_valid` 与 `slo_met`，见[本地测量及限制](performance.md#2026-年-12-月-30-日消息可见延迟与消费者重启)。原始请求和轨迹仅保留在受限的本地目录，勿外发会话或账号明细。

分库探针另查 `probe-drain-before.json`、`probe-drain-after.json` 和各 Worker 指标。`split` 还要核对普通消息的拉取顺序、批次边界和逐条位点确认，以及分片逐页失效结果和数据库记录的到期、领取时间。同一事务的多条普通消息共享 `cacheStartedNs`、`groupCacheDoneNs` 及 `cacheNs`，反映同一批失效操作的时间，不能逐条累加，也不能仅凭耗时判定缓存删除成功。旧记录没有 `groupCacheDoneNs`，按前一条处理结束后再开始下一条删除校验，同一事务不能混用两种格式。当前 `split` 的 `probe-context.json` 中，`fanout_pacing` 和 `page_spacing_ms` 应与所有轮询协程的 `pacingEnabled` 及逐页 `nextDelayUs` 对应，尾页延时为 0。停发后核实 SQL、Kafka、再查 SQL，排空限时 120 秒，前后分区归属须相同。

复核前先对齐停发、最后一次 Kafka 采样、数据库审计与 Worker 停机时间。按分区核对提交位点、末位点和最老消息年龄。若审计后仍有提交，保留原位点和证据，在消费排空、写入稳定后重新逐事件核对接收人和已读状态。只看到应用提交记录无法确认所有接收者已入库。若临时实例已清理，只报告审计截止时的缺口，另轮复测，不追补原轮数据。

### 通知 Redis 短测

以下三个开关独立生效，仅供 [stage7 本地脚本](../scripts/stage7-local.sh) 的 `social-hot` 演练。两个 Redis 开关均默认 `shared`，复用主 Redis。运行前确认所需端口空闲。

| 参数 | 选择与边界 |
| --- | --- |
| `SOCIAL_HOT_SESSION_REDIS` | `always` 要求 `SOCIAL_HOT_RPC=1`。在 `STAGE7_BASE_PORT + 30` 单独启动会话 Redis，开启 AOF 并每次刷盘。Gateway、User RPC 和测试会话使用该实例，不支持 `cache` |
| `SOCIAL_HOT_NOTIFICATION_REDIS` | `always` 或 `cache` 在 `STAGE7_BASE_PORT + 31` 单独存放 Feed 事件、窗口和消息缓存。`always` 开启 AOF 并每次刷盘，`cache` 仅关闭该实例的 AOF 和 RDB 快照 |
| `SOCIAL_HOT_MYSQL_PROFILE` | `default` 使用 1 GiB InnoDB 缓冲池、512 MiB redo 容量。`4g` 要求 `SOCIAL_HOT_RPC=1`，两项各 4 GiB，预留内存和磁盘空间 |

主 Redis 始终使用 `appendfsync always`，MySQL 的 `innodb_flush_log_at_trx_commit` 和 `sync_binlog` 均为 1。沿用 [Feed 回归](#feed-回归) 的环境，安装 OpenSSL，使用支持 `ACL DRYRUN` 的 Redis，可同时演练三项配置。

```bash
SOCIAL_HOT_SESSION_REDIS=always SOCIAL_HOT_NOTIFICATION_REDIS=cache \
SOCIAL_HOT_MYSQL_PROFILE=4g bash scripts/stage7-local.sh social-hot
```

除 smoke 通过外，还应出现 `PASS session Redis isolation, ACL, renewal and logout`，确认测试会话未写入主 Redis，另用临时会话检查权限、续期、退出及再次访问返回 401。`social-mysql-profile.tsv` 应依次为 `4294967296 4294967296 1 1`。失败先查 `session_redis.log`、`social-redis-checks.log` 和 `mysql.log`。去掉这三个参数再跑即可恢复默认夹具。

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

分别记录每轮 `Local validation artifacts` 目录。确认脚本退出码为 0、终端中 8 名读者的 Feed、消息首页和未读数均与 MySQL 一致。查看 `social-warm.json` 和 `social-hot.json` 核对预热、漏发和请求状态。主 Redis 日志为 `redis.log`，快照为 `social-redis-{before,load-end,after}.txt`。隔离通知缓存时另查 `notification-redis.log` 和 `social-notification-redis-{before,load-end,after}.txt`。独立会话实例另看 `social-session-redis-{before,load-end,after}.txt`，主 Redis 内存采样不含另外两个实例。`4g` 下从 `social-mysql-counters.tsv` 核对脏页、日志等待和行锁等待。启用任一独立 Redis 时，若 `social-redis-checks.log` 未显示 `PASS`，先核对端口、进程归属和持久化设置。

**实际服务的会话配置。** 本地开关不会迁移已有会话。微服务的 [Gateway](../app/gateway/api/etc/gateway-api.yaml) 用 `Redis`，[User RPC](../app/user/rpc/etc/user.yaml) 用 `StoreRedis`，两者须指向同一持久化实例，分别配置账号权限。切换前安排会话迁移或重新登录，同步切换并验证登录、续期和退出。回退时也要防止旧实例上的已退出会话重新生效。单体 API 沿用主 Redis，不能用通知缓存参数切换会话。

**切换通知 Redis。** 生产隔离缓存必须使用专用 Redis 实例，禁止关闭主 Redis 的持久化。Social RPC（单体为 API）和 Social Worker 必须配置相同的 `SOCIAL_NOTIFICATION_REDIS_ADDR` 和 `SOCIAL_NOTIFICATION_REDIS_PASSWORD`。无持久化实例重启后，Feed 在后续读取时从 MySQL 重建窗口或补查缺失事件涉及的作者。消息缓存丢失后，首次读取按收件人回查 MySQL。分批预热活跃用户的消息首页与未读数，观察 MySQL 连接等待和读请求延迟，再逐步恢复流量。若只需恢复共用主 Redis，在服务和 Worker 同步清空上述两项配置并重启，重新核对预热和页面结果。
