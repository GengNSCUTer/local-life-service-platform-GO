# 秒杀模块收尾验收

## 请求链路与一致性

```mermaid
flowchart LR
    A[POST 抢券] --> B[Redis Lua 查重和预占]
    B --> C[返回 202 和订单 ID]
    B --> D[Redis Outbox]
    D --> E[Relay 发布到 Kafka]
    E --> F[Consumer 确认 MySQL 订单]
    F --> G[清理 Redis 预占并推进 offset]
```

- Redis 把 16 个活动分片分布到 Cluster 主节点。同一个活动的库存、买家和队列仍留在一个槽内，预占 Lua 原子检查一人一单、扣库存和写事件。
- Relay 租约和 Kafka offset 支持重试。Consumer 在每个 Kafka 分区内并行处理、按连续完成的 offset 提交。MySQL 用唯一领取资格和库存桶防重并降低行锁竞争。小批事务失败可逐笔处理，取消时按实际库存桶归还。实现和此前各项对照分别见 [Redis 分片与 MySQL 库存桶](18-seckill-sharding.md)、[Consumer 并发](26-seckill-consumer-concurrency.md)和 [MySQL 写入对照](27-seckill-mysql-bottleneck.md)。
- 超时处理、补偿与库存审计负责恢复或暴露异常。根据同一订单的 ID 可以查询最终结果，通过 Trace 关联预占、发布、消费和 MySQL 提交。受理到确认的 Prometheus 直方图从 Redis 预占成功算到 MySQL 确认，口径见 [持续压测与端到端延迟](28-seckill-storage-latency-soak.md)。

## 按待确认年龄保护已受理订单

`SECKILL_MAX_PENDING_AGE` 默认为 `0s`。启用后，Lua 先处理重复提交、活动状态和库存，再用超时索引的最早分数估算最老待确认订单的年龄。达到阈值后，新请求得到 `503` 和 `Retry-After: 1`，本次请求没有预占库存。重复请求仍能获得原订单 ID。Kafka 已收到但 Redis 尚未清理的事件仍留在超时索引中，因此 Outbox 已清空时也能触发保护。在旧的共享槽配置下，阈值作用于共享队列。使用分片时，同一分片的活动共享阈值。

API 和 Worker 应使用相同的 `SECKILL_PENDING_TIMEOUT`。建议在队列排空后再调整该超时参数，年龄阈值应明显低于它。领取过期任务会移动超时分数，因此 `hmdp_seckill_shard_pending_age_seconds` 是估算值。结合 `hmdp_seckill_shard_queue_sample_up` 和采样时间判断观测是否有效。瞬间涌入的订单刚入队时年龄还小，配置 `SECKILL_PENDING_LIMIT` 可以同时限制它们。短期确认速率用于运维观测，入口依据固定阈值进行判断。

```promql
sum(rate(hmdp_seckill_order_age_seconds_count{milestone="accepted_to_confirmed"}[1m]))
```

## 本轮运行环境和判定口径

2026 年 12 月 2 日在 3090 单机使用本地隔离实例运行。测试使用 Go 1.27.1、MySQL 8.0.33、Redis 7.2.11 和 Kafka 4.1.2。Redis Cluster 由三个主节点组成，Kafka 使用单 Broker。多活动配置为 100 个活动、16 个库存桶、24 个 Kafka 分区、24 个 Consumer，每个 Consumer 并行处理 4 条，Relay 并行数 56，MySQL 连接池上限 56，小批事务开启，Relay 每批最多 16 条。MySQL 每次事务提交刷 redo 并同步 binlog，redo 容量为 512 MiB。压测每个用户只提交一笔同券订单。表内的确认数量来自 MySQL，HTTP `202` 表示 Redis 已受理。端到端和 MySQL 延迟为直方图桶上界，队列峰值为采样值。

连续容量候选档位按计划请求数计算，10 分钟停发时至少 99.5% 已确认，停发后 10 秒内采样排空。验收同时核对实际发出、HTTP 受理、MySQL 确认和领取资格四者等量，以及所有活动的 Redis 与 MySQL 库存一致。发压端漏发单独按计划数计，本轮使用 `ORDER_TEST_ALLOW_MISSED_PPM=1000` 容许最多 0.1% 的漏发。30 分钟重复最高通过档位，对比前、中、后三段的确认吞吐、积压、延迟和进程内存。单券阶段使用 32 个 MySQL 库存桶，观察同一 Redis 节点主线程 CPU、Lua 尾延迟和实际受理数。

## 十分钟容量对照

| 目标提交 RPS | 实际受理 / 最终确认 | 停发时已确认 | 停发到排空 | HTTP P99 | 受理到确认 P99 | Kafka Lag 峰值 | Redis Outbox 峰值 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2,000 | 1,199,940 / 1,199,940 | 1,199,940 | 0 s | 4 ms | 1 s | 790 | 182 |
| 3,000 | 1,800,000 / 1,800,000 | 1,504,982 | 150 s | 10 ms | 192 s | 294,487 | 74 |
| 4,000 | 2,400,000 / 2,400,000 | 1,439,395 | 450 s | 13 ms | 512 s | 959,712 | 137 |

2,000 档的客户端漏发 60 笔。原脚本把库存仍有剩余标成对账失败，复核了 100 份原始审计结果，剩余库存合计 60 份，与漏发数量一致。3,000 档启用更新后的报告逻辑。

3,000 档从约第 140 秒起出现持续积压。第 120 至 140 秒 redo 和 binlog 的文件其他操作均值约为 0.97 和 1.97 ms，第 140 至 150 秒升到 4.15 和 6.77 ms。该统计含文件同步操作。最后 60 秒约确认 2,247 单/秒，Kafka Lag 在停发时采到峰值，Redis Outbox 已经投递完毕。新指标在该轮采到的最大待确认年龄为 143.3 秒。

4,000 档停发时确认了计划量的约 60.0%，最终 240 万笔全部确认。Kafka 从采样峰值约 96 万条降到零，最老待确认年龄估计峰值为 444.9 秒。两组高档位都通过最终对账，超出了本轮持续容量判定的排空时间。

## 待确认年龄背压演练

用事务锁住热券的 MySQL 库存桶 12 秒，把 `SECKILL_MAX_PENDING_AGE` 设为 `2s`。第一笔订单已经进入 Kafka，采样时 Redis Outbox 为 0、待确认为 1。另一用户的新请求得到 `503` 和 `Retry-After: 1`，剩余库存维持 9，买家记录仍只有一条。原用户重复提交收到 `409` 和原订单 ID。

另一 Redis 分片的券在热券锁释放前确认。释放锁后，热券原订单确认，被拒绝的用户重试并确认。两张券的 Redis 和 MySQL 剩余库存分别都是 8 和 9，Kafka 及 Redis 队列最终排空。

## 单券短时峰值

| 目标 RPS | 时长 | 实际受理 | HTTP P95 / P99 | MySQL 确认速度估算 |
| ---: | ---: | ---: | ---: | ---: |
| 8,000 | 4 s | 32,000 | 5 / 8 ms | 2,591 单/s |
| 10,000 | 3 s | 30,000 | 20 / 33 ms | 1,866 单/s |
| 12,000 | 3 s | 36,000 | 30 / 32 ms | 2,613 单/s |

98,000 笔全部确认，停发后约 50 秒采样排空。第 10 秒已确认 23,800 笔，Kafka Lag 峰值 74,880，Redis Outbox 峰值 299。按相邻诊断文件的实际采样时间计算，同一个 Redis 主节点的主线程达到单核约 95% 至 98%，`EVALSHA` 累计 P99 约为 0.13 ms，采样最大 Outbox 队首年龄约 64 ms。数据库累计行锁等待约 875 秒，受理到确认 P99 桶上界 48 秒。

本版本保留活动内的单槽原子逻辑。券内子分片要重新设计库存配额、重试路由、取消和对账。Redis 确认出现单槽 CPU 上限后，可按业务峰值复测这项设计，用最终确认吞吐和库存利用率共同验收。

单券对照把 Relay 并行数从 56 降到 16，发压曲线保持一致。两组各跑一次，均确认 98,000 笔。16 路的 HTTP P99 从 31 降到 27 ms，Outbox 峰值从 299 增到 363，受理到确认 P99 从 48 增到 192 秒，停发到排空从 50 增到 140 秒。同轮 MySQL `COMMIT` P99 从 24 升到 48 ms，行锁等待也更长。当前证据不足以把差异单独归因于 Relay，继续使用基准配置。

## 30 分钟连续容量

按 2,000 笔/秒持续 30 分钟，实际发出及受理 3,600,000 笔。所有订单及领取资格最终一一对应，100 个活动通过库存对账，Kafka 最终 lag 为 0，系统错误、超时、死信及取消均为零。HTTP P95/P99 为 3/13 ms，受理到确认 P50/P95/P99 桶上界为 0.25/3/8 秒。第 1,811 秒采样已全量确认，第 1,820 秒确认 Kafka 与 Redis 队列排空。采样排空比 10 分钟组多约 20 秒。

| 确认采样区间 | MySQL 确认速度 | Kafka Lag 峰值 | 受理到确认 P99 |
| --- | ---: | ---: | ---: |
| 第 0–600 秒 | 2,000 单/s | 2,286 | 1 s |
| 第 600–1,200 秒 | 1,999 单/s | 5,137 | 3 s |
| 第 1,200–1,808 秒 | 1,974 单/s | 13,531 | 8 s |

最后一段以停发后第一组完整采样为界。分段确认速度按实际采样间隔计算。Worker RSS 从第 60 秒的 74 MiB 到第 1,808 秒的 82 MiB，MySQL 从 628 MiB 到 1,539 MiB，Redis 最大节点从 19 MiB 到 159 MiB。MySQL 缓冲池和 Redis 买家记录会随实际落单占用更多内存，Redis 节点连接拒绝和键驱逐为零。持续接近 2,000 笔/秒时这轮可以追上输入，但后段排队明显拉长。

## 百万笔磁盘对照

各组保持每秒 6,250 笔，持续 160 秒，Redis 留在 NVMe。

| 盘位 | 停发时已确认 | 停发到排空 | MySQL COMMIT P99 | 受理到确认 P99 | Kafka Lag 峰值 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 共享 NVMe | 523,380 | 220 s | 96 ms | 256 s | 476,880 |
| Kafka 在 HDD | 462,770 | 250 s | 96 ms | 256 s | 537,198 |
| MySQL 数据在 HDD，redo/binlog 在 NVMe | 390,504 | 240 s | 96 ms | 256 s | 609,496 |

三组均确认了 100 万笔，逐活动库存、领取资格和 Kafka 位点对账通过。Kafka 或 MySQL 数据页移到 HDD 的两组均比共享 NVMe 组排空更晚。本轮保留 MySQL 日志在 NVMe 时，单独移动数据页仍使停发时确认量下降。结合[上一轮日志搬盘测试](28-seckill-storage-latency-soak.md#物理盘隔离对照)，当前机器保留 NVMe 盘位。三组各一次，盘位对照也包含介质差异与共享主机波动。MySQL 数据页组在验收完成后关闭测试实例时超过脚本的 120 秒期限，脚本结束该隔离进程并删除临时数据目录。

## MySQL 故障恢复

在 12 万笔突发测试中，第 10 秒对隔离的 `mysqld` 执行 `SIGKILL`，用同一个数据目录重启。故障采样时已经确认 52,462 笔，Kafka Lag 为 47,546。重启日志记录了 XA 崩溃恢复，随后继续消费积压。HTTP 全部受理，第 50 秒全量确认并采样排空，死信、异常、取消和系统错误为零。100 个活动库存和 Kafka 位点通过最终对账。

同一轮连接隔离 MySQL 运行 Go 集成测试，覆盖批量事务回滚后逐笔重试、库存桶耗尽后的扣减及取消返还、确认与过期并发、已售罄订单重放和取消后重新购买。

## 部署环境验收边界

3090 目前提供一块 NVMe 和两块独立 HDD。物理盘对照用于定位日志 I/O 和数据页写入的影响。同级 NVMe 对照需要第二块 NVMe，届时分别移动 Kafka 日志、MySQL 数据页和 redo/binlog，并保持各组的提交持久性、发压和数据量相同。每种盘位至少重复三次，记录共享盘设备 I/O 和 MySQL 文件等待，再比较排空耗时。

现有本机验证包含 Redis Cluster 迁槽和带副本切换、Kafka Broker 进程故障和冷备恢复。本轮补充实际落单时的 MySQL 进程崩溃恢复。主机断网、掉电和 MySQL 主从切换需要可独立操作的测试主机。部署验收时记录故障起止、首次恢复受理和首次恢复确认的时间，用受理订单 ID 与最终 MySQL 订单逐笔核对，量化恢复时间和已受理订单损失。演练步骤见[本机与跨主机故障测试](13-split-api-worker.md)和[容器验证](23-docker-verification.md)。

## 本机复现

先设置 `MYSQL_BIN_DIR`、`REDIS_BIN_DIR` 和 `KAFKA_BIN_DIR`。如遇端口冲突，用 `STAGE7_BASE_PORT` 选择空闲范围，同时检查 Redis Cluster 总线端口。数据夹使用独立目录，脚本清理本轮启动的服务、测试数据和二进制，保留压测和对账报告。确认磁盘空间足够，再按同机串行执行各组。

```bash
export ORDER_TEST_DURABLE=1 ORDER_TEST_CLUSTER=1 ORDER_TEST_BUCKETS=16
export ORDER_TEST_REDO_CAPACITY=536870912 ORDER_TEST_MAX_ORDERS=10000000
export KAFKA_ORDER_PROCESS_CONCURRENCY=4 KAFKA_ORDER_MYSQL_BATCH=true KAFKA_RELAY_BATCH=16
export ORDER_TEST_DIAGNOSTICS=1 ORDER_TEST_ALLOW_MISSED_PPM=1000 GOMAXPROCS=12

ORDER_TEST_USERS=12000 ORDER_TEST_SCHEDULE=2000@600 scripts/stage7-local.sh orders
ORDER_TEST_USERS=18000 ORDER_TEST_SCHEDULE=3000@600 scripts/stage7-local.sh orders
ORDER_TEST_USERS=24000 ORDER_TEST_SCHEDULE=4000@600 scripts/stage7-local.sh orders
ORDER_TEST_USERS=36000 ORDER_TEST_SCHEDULE=2000@1800 scripts/stage7-local.sh orders
ORDER_TEST_USERS=5 ORDER_TEST_ACTIVITIES=2 ORDER_TEST_BACKPRESSURE=age scripts/stage7-local.sh orders
ORDER_TEST_USERS=98000 ORDER_TEST_ACTIVITIES=1 ORDER_TEST_BUCKETS=32 ORDER_TEST_PROFILE_INTERVAL=2 \
  ORDER_TEST_SCHEDULE=8000@4,10000@3,12000@3 scripts/stage7-local.sh orders
# 单券 Relay 对照使用同一命令并额外设置 ORDER_TEST_RELAY_WORKERS=16。
```

对于磁盘对照，每组设置 `ORDER_TEST_USERS=10000 ORDER_TEST_SCHEDULE=6250@160`。共盘组使用默认盘位，Kafka 隔离组设置 `ORDER_TEST_KAFKA_DATA_ROOT=/disk2/gengnan`，MySQL 数据页隔离组同时设置 `ORDER_TEST_MYSQL_DATA_ROOT=/disk2/gengnan ORDER_TEST_MYSQL_LOG_ROOT=/tmp`。用 `STAGE7_RUNTIME_DIR` 指定 NVMe 上的工作目录。MySQL 崩溃组设置 `ORDER_TEST_USERS=1200 ORDER_TEST_SCHEDULE=10000@10,1000@20 ORDER_TEST_RESTART_MYSQL_AT=10 ORDER_TEST_MYSQL_INTEGRATION=1`。

报告列在压测目录的 `orders-report.md`、`orders-breakdown.tsv` 和 `orders-timeline.tsv`。`orders-summary.tsv` 记录确认订单、领取资格和异常计数，`orders-offsets-after.txt` 和 `audit-*.json` 用于复核位点及各活动库存。
