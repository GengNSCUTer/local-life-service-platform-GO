# 社交模块 NVMe 优化与验收

基线为 `4d54bcb`。2026 年 12 月 4 日在 3090 单机测试。MySQL 8.4.10、Redis 7.2、Kafka 4.3.1 使用独立测试实例，数据目录在 NVMe 上。MySQL 每次事务提交刷 redo 并同步 binlog，redo 容量为 512 MiB，缓冲池为 1 GiB。Redis 使用 AOF `always`。业务压测通过两个 API 进程和一个 Worker。基线数据包括 100 万帖、10 万评论、单楼 1 万回复，以及固定的关注关系。HTTP P99 从压测客户端计划发出时刻计时，包含客户端排队。调度丢弃指客户端按计划来不及发出的操作。点赞刷新请求和发评后删除均通过正式 API。

## 基线及博客详情

每组 3 轮，每轮 15 秒，表中给出中位数。读场景的博客 ID 有 90% 集中在一篇帖子，详情兼有匿名请求和登录请求。

| 测试 | 请求目标 | 主要结果 |
| --- | ---: | --- |
| 详情和评论混读 | 800 操作/s | 12,000 次均完成，详情 P99 5.78 ms，评论首屏 P99 4.08 ms |
| 点赞、发评与删除混写 | 800 操作/s | 12,000 次逻辑操作均完成，点赞 P99 21.91 ms，发评加删除 P99 44.74 ms |
| Redis L2 + API 进程内公共详情 L1 | 800 操作/s | 每轮 Redis GET 约 9,327 → 972，详情 P99 5.78 → 5.86 ms |
| 公共详情 L1 + 个人点赞候选缓存 | 800 操作/s | 详情 P99 升至 10.56 ms，每轮 Redis GET 约 9,757，MySQL SELECT 约 11,106 → 10,865 |

公共详情 L1 每进程 2,048 槽、500 ms TTL，合并同一 ID 的本地回源，保留 Redis L2 的 3 秒 TTL 及跨进程回源租约。个人点赞候选的 Redis 往返超过它节省的 SQL 成本。当前登录读取直接查个人点赞关系，两个 API 的点赞、取消和用户间隔离均通过校验。 开启 L1 后每轮本地命中约 8,308 次、合并约 14 次，Redis 主线程 CPU 时间从 1.16 秒降至 0.80 秒。两台 API 轮末 RSS 合计分别约 80.27 和 74.57 MiB，该读负载下没有观察到内存上升。

## 点赞和评论写入

16 桶下，每档每轮 8 秒，共 3 轮。发评加删除是一次业务操作，对应两个 HTTP 请求。成功量按固定窗口的目标分母计算。

| 目标操作/s | 点赞成功 / 计划 | 点赞 P99 | 发评加删除成功 / 计划 | 发评加删除 P99 |
| ---: | ---: | ---: | ---: | ---: |
| 800 | 6,400 / 6,400 | 10.20 ms | 6,400 / 6,400 | 85.89 ms |
| 1,600 | 12,800 / 12,800 | 16.93 ms | 8,253 / 12,800 | 402.95 ms |
| 3,200 | 15,558 / 25,600 | 271.57 ms | 7,285 / 25,600 | 354.08 ms |
| 6,400 | 11,766 / 51,200 | 265.61 ms | 5,355 / 51,200 | 318.67 ms |

16 桶和 32 桶阶段结束时，用底层点赞和有效评论记录核对展示计数，差异均为零。高档的主要缺口是客户端来不及发出。压测也记录 MySQL 提交、行锁、连接池等待和投影延迟，用于确认饱和位置。限流和客户端调度能力与数据库上限分别判断。

## Feed 和通知

原版与自适应查询各 3 轮，每轮 15 秒，合计 360 次/s。活跃作者场景混合首页和深页，每轮 5,400 次全部完成。关注 10、500、2,000 人的 P99 从 24.97、13.62、7.40 ms 降到 7.44、10.53、6.40 ms。自适应实现将密集时间线的主键扫描限制在 4,096 个 ID 的窗口，稀疏时间线按作者索引取有限候选。MySQL SELECT 每轮约 5,878 → 18,458 次，延迟和数据库查询数量需要分别考虑。

针对活跃及稀疏作者各 4 个账号，分别关注 10、100、500 和 2,000 人。用独立 SQL 对照每个账号的前 3 页及从游标 `900000` 开始的 3 页，共 48 页，每页在两个 API 上核对，排序、游标与帖子集合一致。查询时间由独立容量轮记录。

Feed 首屏和通知复用粉丝 Redis 收件箱。普通作者通过 outbox、Kafka 和 Fanout Worker 推送，热门作者的近期发布走 `tb_blog` 作者索引。已验证的页面在 Redis 保存 60 秒，读时校验 MySQL 的当前关注成员和作者发布版本，以及推送条目是否还在 Redis。命中后批量从 MySQL 获取最新正文与个人点赞，发现关注关系变化、待分发帖子、Redis 丢项或故障时从 MySQL 计算完整页面并尝试读时修复。Feed 深页使用稳定的帖子 ID 游标。

隔离集成验证了热门作者与普通作者混合、发布已提交且 outbox 仍待发送、取关及重新关注、Redis 缺一个成员、收件箱被删除、Redis 客户端不可用。每轮通知按帖子 ID 与 MySQL 权威结果对比。

## Outbox、分发与榜单

迁移 `021` 为社交 outbox 增加租约和到期索引。Worker 在 `READ COMMITTED` 的短事务内通过 `FOR UPDATE SKIP LOCKED` 领取任务，事务提交后批量发 Kafka。删除时带领取令牌。隔离 MySQL 测试覆盖两次领取无重叠、旧租约不能确认新 Worker 的任务、过期重领，以及单次批量发送中仅确认成功的记录。迁移 `022` 增加作者发布版本表，发帖和版本递增在同一个事务进行。既有帖子由首次请求建立缓存。在只应用到 `020` 的隔离库里预置历史帖子和待发事件，连续应用两次 `021`、`022`，历史点赞数保持 47，待发事件仍可领取。升级时先应用迁移，再更新全部 API 和 Worker，最后开启依赖发布版本的 `SOCIAL_INBOX_READS`。

分发范围可按实际粉丝数切分。给 4,096 粉丝中的一个分配相距近十亿的用户 ID，按实际人数生成 8 个各 512 人的任务，所有粉丝的 Redis 收件箱逐一对账通过。普通任务并发、失败状态、断点游标及归档继续使用持久化分片。

现有 Top1000 使用 `idx_blog_hot` 覆盖索引，采样只读 1,000 条索引记录，查询 3.96 ms。保留现有版本化榜单。共同关注合并读取两个人的缓存版本，取关立即进入新版本。分页采用 `GET /follow/common/:id?limit=50&afterId=200`，按关注 ID 索引做游标查询，最大 100 条每页。500 人与 2,000 人的关注列表有交集时，同样的第 51 条探测由扫描 399 行及排序改为顺序扫描 51 行，单次 `EXPLAIN ANALYZE` 从约 6.06 ms 降到 0.62 ms。无游标的接口支持最多 2,000 条共同关注，超过时返回 `400` 并提示使用分页。2,000 条交集在正式 API 上翻完 40 页，逐条等同于旧接口的完整返回。交替请求完整列表和首屏，各 60 次，P99 分别为 30.52 ms 和 3.90 ms，单个 2,000 人的缓存集合约 78.7 KiB。两个接口返回的条数分别为 2,000 和 50。

## 故障演练

独立 Kafka 暂停期间，API 接收 40 篇帖子，MySQL 保留 40 条 outbox，Feed 和通知通过 SQL 返回最新发布。强制结束该测试 Worker 后恢复 Kafka 并启动 Worker，从恢复时起约 28.47 秒观察到 44 篇帖子的全部任务完成，其中 4 篇在故障前发布。重投同一事件后消费位点追平，Broker 累计 54 条消息，MySQL 对最后一篇已确认帖子仍只有一条任务，旁路抽样用户的 Redis 收件箱仍有 44 个不同成员。

独立通知 Redis 暂停期间，再发 12 篇帖子。登录 Redis 正常，通知和 Feed 均返回包含最新帖子的正确页面。Redis 恢复后约 896 ms，旁路抽样用户的收件箱已有 56 个成员，数据库无未完成或失败任务。再移除其中一个最新成员，通知读取从 SQL 补齐并恢复该成员。演练覆盖本机进程和独立容器的停顿与恢复。

## 本机复测入口

使用 [stage7-local.sh](../scripts/stage7-local.sh) 启动回环地址上的隔离实例。设置 `MYSQL_BIN_DIR`、`REDIS_BIN_DIR` 和 `KAFKA_BIN_DIR` 指向对应版本的工具，将 `STAGE7_RUNTIME_DIR` 设在本机 NVMe。比较同一负载时采用相同的持久化和进程数。脚本保存实际发压、MySQL 查询和行锁、Redis 命令、双 API 及 Worker 的 Prometheus 指标。

```bash
SOCIAL_HOT_WORKLOAD=read SOCIAL_HOT_RATE=800 SOCIAL_HOT_SECONDS=15 \
  SOCIAL_DETAIL_L1=true scripts/stage7-local.sh social-hot

SOCIAL_HOT_WORKLOAD=feed_matrix SOCIAL_HOT_RATE=120 SOCIAL_HOT_SECONDS=15 \
  SOCIAL_ADAPTIVE_FEED=true scripts/stage7-local.sh social-hot

SOCIAL_HOT_WORKLOAD=notifications SOCIAL_HOT_RATE=160 SOCIAL_HOT_SECONDS=15 \
  SOCIAL_INBOX_READS=true scripts/stage7-local.sh social-hot

SOCIAL_HOT_WORKLOAD=mixed SOCIAL_HOT_RATE=200 SOCIAL_HOT_SECONDS=3600 \
  SOCIAL_HOT_ORDER_RATE=2 SOCIAL_DETAIL_L1=true scripts/stage7-local.sh social-hot
```

每个用例可重复启动三次。移除对应开关获得基线，设置 `SOCIAL_HOT_WORKLOAD=like` 或 `comment` 可单测写入。通知的故障集成测试使用 `HMDP_SOCIAL_TEST_DSN` 和 `HMDP_SOCIAL_TEST_REDIS_ADDR` 指向有完整迁移的空测试库和隔离 Redis，然后运行 `go test ./internal/social -run '^TestNotificationRecovery$' -count=1`。
