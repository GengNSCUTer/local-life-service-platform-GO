# 秒杀 MySQL 写入对照与故障恢复

2026 年 12 月 2 日在 3090 单机上执行。对照组固定 24 个 Kafka 分区、24 个 Consumer，每成员 4 路处理，Relay 每批最多 16 条。MySQL 的 redo 容量为 512 MiB，`innodb_flush_log_at_trx_commit=1`，`sync_binlog=1`。从 Redis Lua 预占，经 Kafka 消费，到 MySQL 确认，全链路使用真实中间件和独立测试数据。MySQL、Kafka 与 Redis 在同一块 NVMe 上运行。

## 连接池对照

每组发出 36 万笔请求，每秒 6,000 笔持续 60 秒，均匀分给 100 个活动，每活动 16 个库存桶。连接池变量只作用于后台 Worker，API 连接池固定为 56。取连接等待和 `COMMIT` 数据是观察窗口内的增量。Kafka Lag 与订单确认数约每 10 秒采样。

| Worker 最大连接数 | 发压期间确认单/秒 | 停发后排空 | Kafka Lag 峰值 | 取连接等待次数 | `COMMIT` P99 桶上界 |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 56 | 4,975 | 20 秒 | 63,613 | 745,003 | 16 ms |
| 72 | 4,825 | 20 秒 | 71,967 | 413,699 | 24 ms |
| 96 | 4,594 | 20 秒 | 84,497 | 1,462 | 24 ms |

连接池放到 96 后，取连接等待次数下降约 99.8%，Kafka Lag 增加约 33%。三组全程均按约 4,500 单/秒完成确认。这轮选择 56 作为后续变量对照的池上限。

## 单笔事务和小批事务

以下各轮保留 56 个 Worker 连接，流量与连接池对照相同。活动的分片与库存布局在发布时写入 MySQL，Worker 在有固定上限的进程内缓存保存活动 ID、分片与库存桶数。扣减和去重由 MySQL 执行。

| 写入策略 | 发压期间确认单/秒 | 停发后全链路采样排空 | Kafka Lag 峰值 | `COMMIT` 采样次数 | `COMMIT` P99 桶上界 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 原版单笔事务 | 4,975 | 20 秒 | 63,613 | 359,733 | 16 ms |
| 缓存活动布局 | 5,283 | 10 秒 | 43,703 | 359,594 | 16 ms |
| 缓存布局和先写后按冲突回查 | 5,492 | 20 秒 | 29,488 | 359,488 | 16 ms |
| 试验版小批事务 | 5,996 | 10 秒 | 423 | 91,940 | 12 ms |

布局缓存版的运行窗口内，约 35.96 万次布局读取命中缓存。先写后回查减少了查重 SQL，在第 70 秒和缓存轮一样已确认全部订单，第 80 秒才采到 Kafka Lag 为零。最终选择保留逐笔路径的先查重逻辑，以保持已确认和已取消订单重放的短路径。

小批事务在同一 Kafka 分区的处理窗口取最多 4 笔。一次事务写入多行订单与领取资格，并合并同活动、同库存桶的扣减。扣减的 `WHERE` 条件检查桶里有足够库存。批内任何冲突、桶不足或事务错误都会走逐笔处理，沿用幂等、跨桶和死信逻辑。批事务成功后，窗口逐单清理 Redis，全部处理完才提交 Kafka offset。试验轮的 `COMMIT` 调用次数下降约 74%，行锁等待次数从 4,116 降到 180。各轮业务结果以逐活动对账和最终 Kafka 分区进度为准。

## MySQL 和 Worker 独立故障演练

使用最终代码和小批事务配置。每轮前 10 秒以每秒 10,000 笔发压，接着每秒 1,000 笔持续 20 秒，共 12 万笔。两轮都在第 10 秒向一个隔离进程发出 `SIGKILL`，再启动原实例。MySQL 演练用同一个数据目录，日志确认执行了 XA crash recovery。Worker 演练使用同一个 Kafka 消费组。

| 强杀进程 | 强杀前已确认 | 强杀前 Kafka Lag | 全链路采样排空 | 最终确认 |
| --- | ---: | ---: | ---: | ---: |
| MySQL | 64,340 | 38,663 | 第 40 秒 | 120,000 |
| Worker | 62,644 | 38,644 | 第 60 秒 | 120,000 |

两组各有 12 万条领取资格，100 个活动都通过库存对账，24 个分区提交位置均到达日志末尾，取消单、死信、异常和系统错误均为零。MySQL 集成测试还验证了重复订单混入一个批次、首选库存桶不足时整批回滚，接着逐笔重放，检查扣减、跨桶和幂等。已有的并发确认与过期、取消后重买也在该隔离数据库通过。

## 单券库存行锁与 Redis

针对一张券，按每秒 6,000 笔发出 90,000 笔，单笔提交 MySQL 事务，只改变库存桶数。每组 90,000 笔全部确认，两组都在第 40 秒采样确认全链路排空。

| 指标 | 16 桶 | 32 桶 |
| --- | ---: | ---: |
| 最初 10 秒内 MySQL 确认 | 26,462 | 37,616 |
| Kafka Lag 采样峰值 | 39,036 | 23,850 |
| MySQL 行锁等待累计时长 | 994.8 秒 | 402.2 秒 |
| 成功扣库存 SQL 平均耗时 | 11.64 ms | 5.05 ms |
| `seckill_stock_buckets.PRIMARY` 同时等待采样峰值 | 62 | 17 |
| Redis outbox 采样峰值 | 95 | 98 |

单券的 Redis 主节点前 10 秒主线程平均约占一个 CPU 核的 83% 至 84%。同一节点 `EVALSHA` 命令 P99 约 0.15 ms，应用观测的 Redis 预占与确认清理 P99 桶上界均为 5 ms。按当前 outbox 队首事件的创建时间计算，采到的队首年龄最大约 55 ms。当前负载下积压集中在 Kafka 与 MySQL 库存行锁，Redis 单槽仍有可见的 CPU 压力。

## 百万笔持续压测

最终代码以每秒 6,250 笔持续发压 160 秒，HTTP 成功受理 1,000,000 笔，P95 / P99 为 3 / 5 ms。MySQL 在第 240 秒采样时已确认全部订单，停发后约 80 秒排空。全程确认均值约 4,167 单/秒，Kafka Lag 和 Redis outbox 的采样峰值分别为 133,666 和 213。100 个活动的库存以及 24 个 Kafka 分区进度均通过对账，死信、异常、取消单和系统错误为零。

前 120 秒已确认 753,776 笔，之后 120 至 160 秒确认 113,498 笔。这段 MySQL 日志文件的 I/O 耗时上升。以 Performance Schema 统计的文件其他操作（包含同步操作）为例，110 至 120 秒的 redo / binlog 均值约 0.82 / 1.73 ms，130 至 140 秒分别升至 4.80 / 7.78 ms。同一时间 `Innodb_log_waits` 仍为零。共享盘环境下，日志和数据文件及其他进程竞争 I/O 的各自影响需用隔离存储对照。Redis 预占在 160 秒采样窗口的 P99 桶上界短时到了 250 ms，该轮 outbox 峰值为 213，后续积压在 Kafka 消费侧消化。

## 启用与复现

Worker 可用 `KAFKA_ORDER_MYSQL_BATCH=true` 启用 MySQL 小批事务，配合 `KAFKA_ORDER_PROCESS_CONCURRENCY=2` 到 `4` 使用。默认值为 `false`。布局缓存位于 Worker 进程内，升级可直接使用现有表结构。

```bash
export GOMAXPROCS=12 ORDER_TEST_DURABLE=1 ORDER_TEST_CLUSTER=1
export ORDER_TEST_BUCKETS=16 ORDER_TEST_ACTIVITIES=100 ORDER_TEST_REDO_CAPACITY=536870912
export KAFKA_RELAY_BATCH=16 KAFKA_ORDER_PROCESS_CONCURRENCY=4 KAFKA_ORDER_COMMIT_BATCH=1

# 更换 ORDER_TEST_MYSQL_MAX_OPEN_CONNS 对照 56、72、96
STAGE7_BASE_PORT=22200 ORDER_TEST_USERS=3600 ORDER_TEST_SCHEDULE=6000@60 \
  ORDER_TEST_MYSQL_MAX_OPEN_CONNS=56 scripts/stage7-local.sh orders

# MySQL 故障演练。换用 ORDER_TEST_RESTART_WORKER_AT=10 测 Worker。
STAGE7_BASE_PORT=22400 ORDER_TEST_USERS=1200 ORDER_TEST_SCHEDULE=10000@10,1000@20 \
  ORDER_TEST_MYSQL_INTEGRATION=1 ORDER_TEST_RESTART_MYSQL_AT=10 \
  KAFKA_ORDER_MYSQL_BATCH=true scripts/stage7-local.sh orders

# 单券对照。用另一个端口重跑 32 桶。
STAGE7_BASE_PORT=22456 ORDER_TEST_USERS=90000 ORDER_TEST_SCHEDULE=6000@15 \
  ORDER_TEST_ACTIVITIES=1 ORDER_TEST_BUCKETS=16 ORDER_TEST_DIAGNOSTICS=1 scripts/stage7-local.sh orders

# 百万笔真实落单
STAGE7_BASE_PORT=22500 ORDER_TEST_USERS=10000 ORDER_TEST_SCHEDULE=6250@160 \
  ORDER_TEST_DIAGNOSTICS=1 KAFKA_ORDER_MYSQL_BATCH=true scripts/stage7-local.sh orders
```

连接池对照使用基线提交 `7d2f618`。缓存、先写后回查、第一轮小批事务分别使用 `e21ec1a`、`c6c15fa` 和 `887e966`。最终代码保留逐笔查重、小批事务和布局缓存。`orders-report.md` 保存发压和对账结论，`orders-breakdown.tsv` 保存阶段耗时，`orders-*-restart.tsv` 保存强杀触发时的状态。开启诊断后，`metrics` 目录额外记录行锁对象、redo 等待、节点 CPU、Lua 延迟和单券 outbox 队首年龄。

## MySQL 库存桶偏斜复测

2026 年 12 月 3 日使用独立的 MySQL 8.4.10，固定 32 桶、24 路并发和每批 4 单。每组从空活动确认 8,000 笔，库存也为 8,000 张。均匀组使用连续用户 ID，偏斜组中 95% 的不同用户在旧路由下映射到同一个桶。对照直接经过生产单笔和批量 MySQL 写入函数，表中是各三轮中位数，P99 统计一批从开始写入到完成回退的耗时。

| 组别 | 确认吞吐 | 窗口 P99 | 批量回退 | 累计行锁等待 |
| --- | ---: | ---: | ---: | ---: |
| 原路由，均匀 | 10,920 笔/秒 | 17.8 ms | 0 / 2,000 | 5.21 秒 |
| 原路由，偏斜 | 155 笔/秒 | 1,171.4 ms | 1,934 / 2,000 | 1,154.33 秒 |
| 新路由，均匀 | 9,014 笔/秒 | 53.1 ms | 2 / 2,000 | 11.38 秒 |
| 新路由，偏斜 | 6,647 笔/秒 | 45.6 ms | 136 / 2,000 | 13.84 秒 |

每组均写入 8,000 笔确认订单和 8,000 条唯一资格，库存归零。新策略对每组连续的用户 ID 轮换首选桶，对首选桶耗尽时的探桶起点再做散列。均匀组本机结果有退化，因此增加独立的 `SECKILL_MYSQL_BUCKET_SPREAD` 开关，默认关闭。存量订单取消仍按订单记录的实际扣减桶返还。

```bash
# 需要隔离 MySQL、完整迁移和 performance_schema.global_status 的读取权限。
HMDP_SECKILL_SKEW_DSN='user:password@tcp(127.0.0.1:3306)/test?parseTime=true' \
SECKILL_MYSQL_BUCKET_SPREAD=false \
  go test ./internal/seckill -run '^TestMySQLStockSkew$' -count=3 -v
```

将 `SECKILL_MYSQL_BUCKET_SPREAD` 改为 `true` 复测开启组。数据库目录位于容器的 tmpfs。表中吞吐用于比较两种路由，Kafka lag 和生产磁盘吞吐需要在端到端负载中另测。

### 均匀流量下的并发窗口对照

继续使用 32 桶、8,000 个连续用户 ID、8,000 笔全量确认的独立 MySQL 写入测试。每个配置运行三轮，取中位数。

| 并行窗口数 × 每窗口订单数 | 原路由吞吐 | 新路由吞吐 | 原路由窗口 P99 | 新路由窗口 P99 |
| --- | ---: | ---: | ---: | ---: |
| 8 × 2 | 5,944 笔/秒 | 5,781 笔/秒 | 4.40 ms | 4.96 ms |
| 24 × 2 | 8,765 笔/秒 | 8,809 笔/秒 | 10.34 ms | 10.66 ms |
| 8 × 4 | 8,226 笔/秒 | 8,021 笔/秒 | 7.28 ms | 7.72 ms |
| 24 × 4 | 12,666 笔/秒 | 9,820 笔/秒 | 16.74 ms | 46.09 ms |

退化在 24 × 4 最明显。新路由的累计行锁等待从 4.59 秒升到 10.25 秒，等待次数从 1,784 降到 1,397，说明单次等待更久。新路由在每轮只有 2 个回退窗口，都出现在最后 10% 订单。两种路由都按 `(voucher_id, bucket)` 排序加锁。连续用户的首选桶分组会因路由策略改变，窗口可能拿到部分库存行锁后再等待其他窗口，现有汇总数据无法归因到具体桶对。`SECKILL_MYSQL_BUCKET_SPREAD` 继续默认关闭。

在前面的复现命令上设 `HMDP_SECKILL_SKEW_UNIFORM_ONLY=true`，再通过 `HMDP_SECKILL_SKEW_PARALLELISM` 和 `HMDP_SECKILL_SKEW_BATCH` 切换窗口配置。
