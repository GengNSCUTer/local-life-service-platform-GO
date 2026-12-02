# 秒杀磁盘隔离、端到端延迟与持续压测

## 受理到确认的测量口径

Redis Lua 使用 Redis `TIME` 记录预占成功的毫秒时间戳，同时写入订单事件和备份。MySQL 事务首次提交成功后，Worker 用此时间计算 `accepted_to_confirmed`。单笔和批量事务均记录该指标，历史事件仍保留原有 `reservation_to_confirmed` 口径。跨主机比较需要保持 Redis 和 Worker 时钟同步。

`orders-breakdown.tsv` 输出 P50、P95、P99 的直方图桶上界。Trace 通过订单 ID 与 TraceID 串联 HTTP 即将响应 `202`、Redis 预占、Kafka Broker 确认发布、消费处理和 MySQL 确认。直方图的起点是 Redis 成功预占的受理时间，Trace 同时保留服务端写入 HTTP 响应的位置。

## Redis 单券分片设计

当前券 ID 决定 Redis 槽。每张券的库存、买家去重、预占事件和两个 ZSET 共用 slot，Lua 能一次完成预占。把券内的库存按 `hash(userID) % N` 拆成子分片时，每个子分片需要自己的库存配额、买家集合和 outbox。相同用户的重试与取消应始终回到同一子分片，订单 ID 应携带路由版本与分片号。

先在发布活动时固定配额，压测各分片售罄程度和配额利用率。某个分片售罄时的跨分片借库存需要持久化的转移记录与幂等状态机，否则会让单用户限购与库存上限脱离原来的原子边界。对照另外采集 Redis 每主节点 CPU、`EVALSHA` P99、队首事件年龄、接受数和取消后库存。当前代码改动合并了同槽订单事件和备份的 Redis 写入。

## 10 分钟稳定性

在 3090 单机上固定 24 个 Kafka 分区和 Consumer、每 Consumer 4 路、启用 MySQL 小批事务。每秒发出 1,000 笔，共 600,000 笔。停发时全部确认，Kafka Lag 和 Redis outbox 采样峰值分别为 68 和 50。100 个活动的库存和 Kafka offset 对账通过。HTTP P99 为 3 ms，受理到确认的 P50/P95/P99 桶上界为 100/100/250 ms，直方图窗口内有 599,775 笔确认样本。

从第 60 秒至 590 秒，Worker RSS 约从 74 MiB 增至 80 MiB，MySQL 约从 589 MiB 增至 864 MiB，Redis 最大节点约从 16 MiB 增至 35 MiB。该轮保留订单和购买记录，进程 RSS 同时覆盖缓存与业务数据。Redis 各主节点连接拒绝和键驱逐均为零。这是每秒 1,000 笔的 10 分钟结果。

## 物理盘隔离对照

测试机的 `/tmp` 位于 NVMe，`/disk2` 和 `/disk` 位于两块独立 HDD。每组以每秒 6,000 笔发出 120,000 笔。MySQL 提交刷盘和同步 binlog 开启，Redis 数据目录统一在 NVMe。

| 盘位 | 停发到排空 | MySQL `COMMIT` P99 桶上界 | 受理到确认 P99 桶上界 | Kafka Lag 峰值 |
| --- | ---: | ---: | ---: | ---: |
| 全部共用 NVMe | 10 s | 12 ms | 0.5 s | 220 |
| Kafka 在 `/disk2` | 10 s | 12 ms | 0.5 s | 507 |
| MySQL 数据目录在 `/disk2`，日志随数据目录 | 120 s | 256 ms | 128 s | 97,513 |
| MySQL 数据在 NVMe，redo/binlog 在 `/disk2` | 90 s | 128 ms | 96 s | 96,280 |
| MySQL 数据在 NVMe，redo/binlog 在 `/disk`，Kafka 在 `/disk2` | 90 s | 128 ms | 96 s | 94,247 |

各组订单、库存和 offset 对账通过。把 MySQL 日志放到 HDD 后，仅移动日志也能复现明显的提交变慢。短窗口中把 Kafka 单独移到 HDD 没带来排空收益。要量化共享 NVMe 上各进程竞争 I/O 的比例，还需同级 NVMe 盘位对照，并覆盖之前约两分钟后的降速窗口。数据目录组同时移动了默认日志位置，不能由这一组单独得到 MySQL 数据页的贡献。

## Redis Lua 对照与 Trace 验收

单券 90,000 笔、每秒 6,000 笔、32 个 MySQL 库存桶。两个版本分别在 Lua 中执行两次 `SET` 与一次 `MSET`，两版均记录受理时间。热点 Redis 节点 `EVALSHA` P99 约为 0.150 和 0.145 ms。两版各跑一次，这个差异需要复测。合并写入减少一次 Lua 对 Redis 命令的调用，券内子分片仍为设计方案。

500 笔 Trace 验收启用 `TRACE_SAMPLE_RATIO=1` 并导出到 Jaeger。抽检同一 TraceID 包含 HTTP、Redis 预占、Kafka 发布与消费，以及 MySQL 批量确认事件。

持续压测使用 `scripts/stage7-local.sh orders`，设置 `ORDER_TEST_USERS=6000 ORDER_TEST_SCHEDULE=1000@600`。磁盘对照设置 `ORDER_TEST_USERS=1200 ORDER_TEST_SCHEDULE=6000@20`，分别指定 `ORDER_TEST_MYSQL_DATA_ROOT`、`ORDER_TEST_MYSQL_LOG_ROOT` 或 `ORDER_TEST_KAFKA_DATA_ROOT`。有效目录必须已存在且有写入权限，脚本会在该目录下建立并清理独立测试子目录。各组开启 `ORDER_TEST_DURABLE=1 ORDER_TEST_CLUSTER=1 ORDER_TEST_BUCKETS=16 ORDER_TEST_REDO_CAPACITY=536870912 KAFKA_ORDER_PROCESS_CONCURRENCY=4 KAFKA_ORDER_MYSQL_BATCH=true KAFKA_RELAY_BATCH=16 ORDER_TEST_DIAGNOSTICS=1`。
