# 社交读写与通知排障

[Gateway](../app/gateway/api/gateway.api) 接收博客、关注、评论和图片上传。上传由 Gateway 处理，本地开发使用本地存储，集群使用对象存储。业务调用见 [Social RPC](../app/social/rpc/social.proto)。

## 启用与回退

`SOCIAL_INBOX_READS` 和 `SOCIAL_INBOX_CLOCKS` 默认均为 `false`。先完成迁移 023、024，确认所有发帖进程都会在事务内推进发布版本，再在 Social RPC（单体部署为 API）和 Social Worker 同时将两个开关设为 `true`。Helm 在 [values](../deploy/helm/hmdp/values.yaml) 的 `components.social-rpc.env` 和 `components.social-worker.env` 中分别追加这两项，值用字符串 `"true"`，保留原有配置和 Chart 默认值。

滚动升级时，只要所有写端持续推进分片发布版本和作者版本，旧实例漏写的 Feed 事件就能从 MySQL 补齐。回退时先调整 Social RPC 或 API 和 Worker 的开关，再降级写端，并留意 MySQL 负载。

- 若旧写端不再推进分片发布版本，但仍更新作者版本 `social_author_revisions.revision`，关闭 `SOCIAL_INBOX_CLOCKS` 即可。保留 `SOCIAL_INBOX_READS` 时，Feed 首页使用旧版缓存，游标页走 MySQL。
- 若任一写端不再推进作者版本，**必须在降级前关闭两个开关**。旧版首页缓存也依赖作者版本，否则读端可能漏掉新帖。

恢复 MySQL 备份或重用 ID 时，先暂停相关读写和投递，清理受影响的 Feed 窗口、事件、收件箱证明、通知和详情缓存，重启相关实例清空本地 L1，再恢复流量。旧版本号和 ID 可能再次匹配，单靠版本校验无法识别旧数据。

## 发布与 Redis 键

发布时按粉丝数决定每篇帖子的投递方式。`SOCIAL_PULL_MIN_FOLLOWERS` 默认 10,000，达到阈值走拉取，设为 0 则全部推送。**只有推送（push）在保存帖子的同一 MySQL 事务内写入 Outbox。拉取（pull）不创建 Outbox 记录。**

两种方式都在发帖事务内按作者 ID 对 32 取模，锁定并递增对应分片的发布版本。双开关开启时，写端先为新作者插入版本记录，已有记录则递增 `revision`，避免多个新作者并发首发时锁住同一索引间隙。随后用 `SELECT ... FOR UPDATE` 当前读取得分片新版本和作者上次发布的版本，最后更新 `publication_revision`。即使事务先前读过旧快照，也能接上前一篇帖子。

双开关开启后，发布端在事务提交后写入推送事件暂存键或作者拉取集合。Feed 事件和窗口使用通知 Redis，未单独配置时共用主 Redis。

| 键 | 用途 | 有效期 |
| --- | --- | --- |
| `social:feed:event:<帖子ID>` | 暂存推送事件，Worker 消费 Kafka 消息后在 Fanout 时读取 | 24 小时 |
| `social:feed:push:<读者ID>` | Worker 写入粉丝的推送事件集合 | 24 小时 |
| `social:feed:pull:<作者ID>` | 发布端直接写入作者的拉取事件集合 | 24 小时 |
| `social:feed:window:v1:<读者ID>` | 完整的头部 ID 列表、关注版本、分片版本及校验和 | 180 至 209 秒 |

推送和拉取事件均使用 Redis 有序集合（ZSET），按定宽帖子 ID 排序。每次写入只保留 ID 最大的 64 条，每次读取每个键最多取最新 64 条。旧键即使超过 64 条也按此上限读取，下次写入时自动裁剪，无需批量清理。事件含帖子 ID、作者 ID、本次版本、同一作者的上次版本和校验和。

## Feed 如何处理乱序和漏投

双开关开启时，Feed 和通知都在各自的 MySQL 可重复读快照中核对版本和页面数据。两者共用以下增量判断规则。

- 窗口或通知证明缺失、损坏，关注版本变化，或任一分片版本倒退时，不能复用旧结果。所有分片版本均未变化时，无需查询变更作者。
- 各分片累计推进不超过 512 次时，直接筛选读者关注的变更作者，最多查 17 人。超过 512 次时，先跨分片查最多 513 名不同的变更作者，再核对关注关系。同一作者多次发帖只占一个名额。
- 变更作者总数超过 512 人，或其中读者关注的作者超过 16 人时，放弃增量。此时与窗口或证明失效时一样，Feed 首页和通知从 MySQL 重建，Feed 游标请求只查当前页。未超限且只有未关注的作者发帖时，沿用原列表并推进版本。

Feed 窗口可复用时，按以下步骤处理增量。

1. 只处理本次变更且读者仍关注的作者。通知按这些作者从 MySQL 补查，Feed 则核对 Redis 事件链。
2. 同时查读者推送集合和这些作者的拉取集合。以 MySQL 快照中的作者最新版本为起点，沿上次版本回溯，直到不高于旧窗口对应的分片版本。同一分片有多个作者，版本跳号正常。按链回溯可忽略到达顺序和快照之后的事件，也能跨越投递方式切换。
3. 若链中缺项、版本冲突或帖子 ID 重复，只从 MySQL 补查这些作者。将补查结果、完整链和旧窗口按帖子 ID 降序去重，保留最新 51 条。事务结束后仅当 Redis 原值未变才写回窗口，防止并发旧读覆盖新窗口。

**窗口最多覆盖连续 5 页。** 每页返回 10 条，多读 1 条判断是否还有下一页。51 条包含第 5 页所需的第 51 条。满窗口中小于游标的 ID 不足 11 条时，直接从 MySQL 查该页。翻页期间有新帖挤出旧帖，可能提前回源。窗口不足 51 条表示已覆盖全部结果。冷游标只查当前页，不用该页填充头部窗口。

### 正文和动态字段

Feed 窗口按本页候选 ID 用同一条 SQL 批量读取标题、图片、正文、作者、店铺、发布时间、投递方式和点赞、评论计数，同时核对关注关系和当前读者的点赞状态。返回行数与候选数不符时，从 MySQL 整页重查。SQL 报错直接返回错误。开启[资料投影](data.md)时，同一条 SQL 还读取昵称、头像和删除标记。已删除资料显示“已删除用户”并清空头像，缺失资料在事务结束后按作者去重批量回源。点赞和评论由 Worker 汇总分桶计数，排障时注意投影延迟。

`SOCIAL_DETAIL_CACHE` 默认开启，仅控制独立博客详情接口的公共详情缓存。主 Redis 使用 `social:blog:{帖子ID}:detail`，当前读者的点赞状态单独查库。`SOCIAL_DETAIL_L1` 默认关闭，仅在详情缓存开启时生效。两个开关都不改变 Feed 的正文读取方式。新版本不再读写旧版正文副本 `:feed`，最后一次写入后 10 秒自行过期。

## 观察指标

按实例和开关配置分组，查看 `hmdp_social_notification_cache_total` 的 `outcome` 在同一时段的增量。双开关开启时分开统计以下两组。

- 页面结果为 `feed_hit`（沿用窗口）、`feed_delta`（增量合并）、`feed_authority`（重建或整页重查）、`feed_cursor_fallback`（游标回源）。计算窗口直接命中率时，用 `feed_hit` 除以这四项之和。命中仍会查 MySQL。
- 仅在尝试增量合并时记录 `feed_events_complete` 或 `feed_events_fallback`。事件链完整率为前者除以两者之和。补查部分作者后仍可能记为 `feed_delta`，也可能继续走游标回源或整页重查。事件结果不能再加到页面总数。`feed_events_push` 和 `feed_events_pull` 标记用到的来源，同一次读取可同时计入两项。

结合 `hmdp_social_inbox_sql_seconds` 的 `phase` 查看版本校验（`version`）、增量补查（`merge`）、页面重建（`rebuild`）和详情读取（`details`）。事件补查增多时，检查 Redis 超时、键过期、Outbox 积压和 Fanout 延迟。切换开关时同时观察 MySQL 连接等待和接口延迟。

## 通知与 Feed 独立

通知保留最近 30 天的记录，最多 100 条。Feed 没有 30 天限制，超过缓存窗口仍可通过游标查询更早的帖子。

通知沿用 `social:notifications:<读者ID>` 和 `social:inbox-proof:notifications:<读者ID>`，开启版本校验后证明键追加 `:clock`。旧版 Feed 首页使用 `social:inbox-proof:feed:<读者ID>`。Feed 事件写入失败不会触发通知重试，通知排障单独看 `notifications_*`。

启用双开关后，通知完整回源在 MySQL 事务外排队。每个 Social 实例最多同时做 8 个完整回源，最多排队 32 个用户，等待上限 1.2 秒。同一用户在一个实例内只做一次完整回源，后续请求用自己的 MySQL 快照核对结果。队列满或超时返回 `503` 及 `Retry-After: 1`。

最近帖子索引先返回 1,024 个候选，命中 32–99 条时扩大到 4,096。窗口仍不足时，每个关注作者先取四条。只有第四条进入首次合并的前 100 名时才继续查该作者，最后一次性加载详情，按发布时间和帖子 ID 排序。

## 通知返回 503 时

先按请求 ID 检查 Gateway 日志。出现 `notification rebuild temporarily overloaded` 时检查通知重建队列、MySQL 慢查询和连接等待，结合 `hmdp_social_notification_cache_total` 的 `notifications_overload` 增量定位实例。出现 `circuit breaker is open` 时回看熔断前的 RPC 错误。查看 Social Outbox 最老年龄及 Fanout 待处理、失败分片，确认消费进度。

在 Social 环境用 `go run ./app/social/worker warm-social-inbox 11` 预热测试用户 11，核验两个 Gateway 返回的通知与 MySQL 一致。

## 后续验证

优先在独占环境重复冷启动与预热混压，分别记录漏发、重建过载和熔断。再按关注规模检查稀疏时间线查询、深层评论分页和热点计数锁等待。异步点赞、增量热榜和共同关注缓存保留为候选方案，先验证重复请求、乱序及缓存重建的正确性。见 [混压记录](performance.md)。

## Feed 回归

先将 `MYSQL_BIN_DIR`、`REDIS_BIN_DIR`、`KAFKA_BIN_DIR` 和 `ETCD_BIN_DIR` 分别导出为各组件的可执行文件目录。确保 `PATH` 中有 Go、C 编译器、Java 和 Python 3，然后在项目根目录用 Bash 运行。

```bash
export GOMAXPROCS=8 MYSQL_MAX_OPEN_CONNS=32 SOCIAL_WRITE_CONCURRENCY=48
export SOCIAL_HOT_INTEGRATION=1 SOCIAL_HOT_RPC=1 SOCIAL_HOT_WORKLOAD=smoke
export SOCIAL_HOT_BLOGS=5000 SOCIAL_HOT_COMMENTS=10000
export SOCIAL_INBOX_READS=true SOCIAL_INBOX_CLOCKS=true
export SOCIAL_ADAPTIVE_FEED=true SOCIAL_DETAIL_L1=true
export SOCIAL_COUNTER_BUCKET_COUNT=64 SOCIAL_FANOUT_WORKERS=4 SOCIAL_BALANCED_FANOUT=true

bash scripts/stage7-local.sh social-hot
```

**通过条件**为脚本退出码 0，且终端输出中 `Local validation artifacts` 指向的本次目录满足以下检查。

- `social-integration.log` 中 `TestFeedRecovery`、`TestFeedEventCurrentRead`、`TestFeedEventConcurrentFirstPublication`、`TestFeedEventRedis` 和 `TestNotificationRecovery` 均有 `PASS`，没有跳过，包级结果为 `ok`。
- 同一份集成日志中，`TestInboxClockAuthorBoundsMySQL` 和 `TestFeedDetailWindow` 也必须显示 `PASS`，不能跳过。前者核对 Feed 和通知在 512/513 名变更作者、16/17 名已关注变更作者处的边界。后者核对详情缓存开启时的 MySQL 正文、关注权限、点赞状态和资料删除处理，并确认窗口详情不读写 Redis。
- `social-smoke.log` 出现 `feed cursors and rank snapshots passed`，终端输出中详情 L1 和 Social RPC 契约检查均显示 `PASS`。

失败时先查终端输出的首个错误。端口占用时换一段空闲的 `STAGE7_BASE_PORT` 后重跑。启动失败时检查组件目录及对应的 `mysql.log`、`redis.log`、`kafka.log` 或 `etcd.log`。集成测试失败时查 `social-integration.log` 的 `FAIL` 和 `DATA RACE`，若出现 `SKIP`，核对脚本创建的测试库、迁移和 Redis DB 1。接口断言失败时结合终端输出中的报错，按请求 ID 对照 `api*.log` 和 `social-rpc*.log`，投递异常再查 `worker.log`。

### 通知 Redis 短测

`SOCIAL_HOT_NOTIFICATION_REDIS` 是本地 `social-hot` 实验参数。默认 `shared` 复用主 Redis。`always` 和 `cache` 仅能用于 `social-hot`，另起一个实例，监听本机 `STAGE7_BASE_PORT + 31`，运行前请确认端口空闲。`always` 开启 AOF 且每次写入刷盘，`cache` 关闭该实例的 AOF 和 RDB 快照。三组的主 Redis 均保持 `appendfsync always`，MySQL 的 `innodb_flush_log_at_trx_commit` 和 `sync_binlog` 均保持为 1。

沿用上面 smoke 示例导出的变量，在项目根目录串行运行以下短测。每轮只预热通知，不预热 Feed。至少保留 8 名读者供脚本抽查，预热人数不超过读者总数。此处只对比发帖、Feed 和通知，不覆盖完整分库混压。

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

分别记录每轮 `Local validation artifacts` 目录。确认脚本退出码为 0、终端中 8 名读者的 Feed 和通知均与 MySQL 一致。查看 `social-warm.json` 和 `social-hot.json` 核对预热、漏发和请求状态。主 Redis 日志为 `redis.log`，快照为 `social-redis-{before,load-end,after}.txt`。隔离模式另查 `notification-redis.log` 和 `social-notification-redis-{before,load-end,after}.txt`。若 `social-redis-checks.log` 未显示 `PASS`，先核对端口、进程归属和持久化设置。

**生产切换与回退。** 独立缓存必须使用专用 Redis 实例，禁止关闭主 Redis 的持久化。Social RPC（单体为 API）和 Social Worker 必须配置相同的 `SOCIAL_NOTIFICATION_REDIS_ADDR` 和 `SOCIAL_NOTIFICATION_REDIS_PASSWORD`。无持久化实例重启后，Feed 在后续读取时从 MySQL 重建窗口或补查缺失事件涉及的作者。通知缓存丢失会触发完整重建，集中访问可能增加 MySQL 负载并触发过载保护。先分批预热活跃读者的通知，再逐步恢复流量，观察重建队列和 `notifications_overload`。回退时在服务和 Worker 同步清空上述两项配置并重启，恢复共用主 Redis，重新核对预热和页面结果。
