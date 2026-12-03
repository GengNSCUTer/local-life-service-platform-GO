# 单券 Redis 子分片

## 路由、库存与恢复

管理员创建秒杀券时可传 `redisSubShards: 4` 或 `8`。功能要求 `SECKILL_REDIS_SUBSHARDS_ENABLED=true` 和 `SECKILL_REDIS_CLUSTER_ADDRS`，库存至少等于分片数。省略字段沿用原布局。CLI `prepare-seckill` 使用 `-redis-sub-shards` 选择布局。券的布局和整券预热状态持久化在 MySQL。

总库存除以片数，余数从第一片开始每片加一。用户 ID 的 8 字节大端编码经 SHA-256 计算，取前 8 字节作为大端整数，再对片数取模。同一个用户的每次请求都指向同一片。16 个 V3 逻辑队列由 `{orders:v3:01}` 至 `{orders:v3:16}` 路由，券内片序号从 `voucher_id % 16` 起连续映射。这些逻辑片由实际 Cluster 槽位的 Master 承载。`V3-<两位路由号>-<26 字符随机串>` 与旧 V2 订单共用现有的 32 字符列。

每次预占脚本将该片的库存、购买资格、载荷、Outbox 和超时索引一起更新。预热任务先补齐各片，确认后才标记整券可售。重复执行预热保留既有库存。订单取消和超时按原片返还，补偿前检查该片买家及配额，Kafka 重放沿用 MySQL 订单 ID 和领取资格的唯一约束。库存差异无法根据订单和配额确定时进入人工核对。审计提供 `redisSubShards` 明细。Prometheus 队列标签 17–32 对应 V3 路由 01–16，按实际队列分别应用现有背压配置。

## Redis 预占容量

2026 年 12 月 3 日在 3090 本机用隔离的 Redis 7.2.11 三主节点实测。客户端调用生产 `reserveStock` Lua，Redis 保留 AOF `everysec`。单槽使用 V2 键，另外三组使用 4 个槽同一主节点、4 个槽跨三个主节点和 8 个槽跨三个主节点。对照按 8k、12k、16k、20k、24k 每秒各发 15 秒，每轮从空数据开始，交替执行三轮。P99 从计划发出时刻量到预占返回。有效档要求 P99 ≤ 30 ms，错误加漏发 ≤ 计划请求的 0.1%。

| 布局 | 三轮最高有效档（笔/秒） | 20,000 档 P99 中位数 | 20,000 档最忙主线程 CPU 中位数 |
| --- | ---: | ---: | ---: |
| 1 槽，1 Master | 8,000 / 12,000 / 12,000 | 33.72 ms | 98.3% |
| 4 槽，1 Master | 8,000 / 8,000 / 16,000 | 35.55 ms | 98.3% |
| 4 槽，3 Master | 20,000 / 20,000 / 20,000 | 6.03 ms | 68.2% |
| 8 槽，3 Master | 20,000 / 24,000 / 20,000 | 6.73 ms | 69.9% |

4 片跨 Master 的最高有效档中位数比单槽高 **66.7%**。同机 20,000 档中，单槽实际受理中位数约 18,867 笔/秒，4 片跨三个 Master 约 19,998 笔/秒。跨 Master 的三个 Redis 主线程 CPU 中位数分别约为 47.4%、47.2%、68.2%。4 与 8 片的最高有效档中位数相同，后续实验优先使用 4 片。

## 真实落单

每组按 8,000@4、10,000@3、12,000@3 发出 98,000 笔，MySQL 库存桶固定 32 个，共用相同的 24 个 Kafka 分区、每 Consumer 四路并行、小批事务和刷盘设置。各组初始库存 108,000。受理记录导出订单 ID、券 ID 和用户 ID，排序后同 MySQL 确认订单逐行比较，再审计逐片库存和 Kafka 位点。

| 布局 | 受理 / 最终确认 | 12,000 档 HTTP P99 | 受理到确认 P99 桶上界 | Kafka Lag 峰值 | 停发后排空 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 单槽复测 | 98,000 / 98,000 | 99 ms | 48 s | 73,073 | 40 s |
| 4 片跨 Master | 98,000 / 98,000 | 9 ms | 48 s | 68,189 | 40 s |
| 8 片跨 Master | 98,000 / 98,000 | 5 ms | 48 s | 68,365 | 40 s |

单槽首轮漏发了 1,107 笔，实际受理的 96,893 笔均确认，对照表采用完整复测。表中三组均全量确认，逐笔订单、库存和 Kafka 位点对账通过。三组同样在 50 秒采样排空，MySQL `COMMIT` P99 桶上界均为 8 ms。此次对照测得改善集中在入口，最终确认仍受同一套 MySQL 写入能力约束。

4 片故障组在第 4 秒强制结束独立 Worker 进程，故障前已确认 8,888 笔，超时索引有 23,620 笔。重启后从 Kafka 恢复消费，9.8 万笔全部确认，停发后约 66 秒采样排空。Redis 和 Kafka 队列最终归零，库存与订单逐笔核对通过，死信和预占异常均为零。

## 生命周期与库存利用率

在三个 Master 和三个副本的本机 Cluster 中，故意让第三片预热失败。已有两片写入库存，抢券接口保持不可用。移除故障后，初始化 Worker 补齐四片，并标记整券可售。验证了关闭创建开关后的已有活动、创建请求重放、取消后重买、重复取消、超时补偿、确认与过期并发、Kafka 重放及 V2 券的兼容处理。

演练迁移了已有买家记录的槽 3646。随后对持有另一个已受理预占的 Master 做本机副本切换。切换前的待确认订单可查询，切换后继续受理并确认。五张测试券的 Redis 与 MySQL 库存、购买资格和确认订单对账通过。该演练采用 Redis `CLUSTER FAILOVER` 协调切换。

| 40 张券，4 片，各 10 张 | 提交 | 确认 | 剩余库存 | 售罄响应 |
| --- | ---: | ---: | ---: | ---: |
| 均匀分布，每片 25 笔 | 100 | 40 | 0 | 60 |
| 95% 请求集中一片，分布 95 / 3 / 1 / 1 | 100 | 15 | 25 | 85 |

偏斜组剩下 62.5% 的初始库存，记录为固定配额对库存利用率的影响。

## 部署与复现

升级现有应用数据库时先执行 `018_seckill_redis_sub_shards.sql`，再更新 API、Worker 和 CLI。开关关闭时已有 V3 活动继续按原路由处理。上线测试需确认同一张券映射的槽实际跨 Master。本轮保留默认关闭的实验开关，4 片作为后续验证配置。固定配额在偏斜组的库存利用率为 37.5%，真实落单的排空时间与单槽一致。

```bash
REDIS_BIN_DIR=/path/to/redis/bin GOMAXPROCS=12 scripts/seckill-sub-shards-bench.sh

export MYSQL_BIN_DIR=/path/to/mysql/bin REDIS_BIN_DIR=/path/to/redis/bin KAFKA_BIN_DIR=/path/to/kafka/bin
export ORDER_TEST_DURABLE=1 ORDER_TEST_CLUSTER=1 ORDER_TEST_BUCKETS=32 ORDER_TEST_REDO_CAPACITY=536870912
export KAFKA_RELAY_BATCH=16 KAFKA_ORDER_PROCESS_CONCURRENCY=4 KAFKA_ORDER_MYSQL_BATCH=true
export ORDER_TEST_DIAGNOSTICS=1 ORDER_TEST_ACTIVITIES=1 ORDER_TEST_ALLOW_MISSED_PPM=1000
export ORDER_TEST_PROFILE_INTERVAL=2 ORDER_TEST_ACCEPTED_IDS=1 GOMAXPROCS=12
ORDER_TEST_USERS=98000 ORDER_TEST_INITIAL_STOCK=108000 ORDER_TEST_SCHEDULE=8000@4,10000@3,12000@3 \
  ORDER_TEST_REDIS_SUB_SHARDS=4 scripts/stage7-local.sh orders
ORDER_TEST_USERS=512 ORDER_TEST_SCHEDULE=1@1 ORDER_TEST_CLUSTER_REPLICAS=1 \
  ORDER_TEST_REDIS_SUB_SHARDS=4 ORDER_TEST_SUBSHARD_SCENARIO=1 scripts/stage7-local.sh orders
```

真实落单对照用相同命令切换 `ORDER_TEST_REDIS_SUB_SHARDS=0`、`4`、`8`。另加 `ORDER_TEST_RESTART_WORKER_AT=4` 可验证发压期间重启 Worker。运行目录保留 Redis 拓扑、每档结果、原始采样和订单对账。

## 固定用户路由下的配额调拨

迁移至 `019_seckill_redis_rebalance.sql` 后，同步更新 API 和 Worker。设置 `SECKILL_REDIS_REBALANCE=true` 为随后创建的 V3 活动启用调拨。活动在 MySQL 中保存开关，已创建的活动按持久化设置运行。要求 Redis Cluster 的应用连接能执行 `INFO`。开启调拨的活动需要保留 MySQL 调拨流水和 Redis 同槽调拨标记，供重放和对账使用。

用户继续从原片预占。原片缺货时 Lua 记录短时补货需求，HTTP 返回 `503` 和 `Retry-After: 1`。Worker 每 500 ms 扫描需求，从近期未请求补货的片转移未预占库存。小于等于 16 张时可一次转完，较大批次转移可用库存的一半，每批最多 1,024 张。Worker 确认 MySQL 库存与各片可售库存归零且无在途调拨后，写入短时售罄标记，使请求返回 `409`。

MySQL 每张券最多保存一个在途调拨。Worker 先扣调出片的库存和配额，再给调入片增加相同数量。两个 Lua 分别记录同槽幂等标记。Redis 切主后先暂停旧配额接单。Worker 校验复制链路、配额净额、最近流水标记和买家数量后恢复。有在途调拨、配额异常、流水标记缺失或复制链路无法匹配时继续暂停，`audit-seckill` 可查看 `redis_stock_transfer_in_flight` 或 `redis_quota_fenced`。取消仍退回原片，补偿使用该片当前配额。运行中的活动发生无法核实的回滚或槽迁移时，需要人工核对受影响活动。Redis 使用异步复制，已受理的预占仍受持久化和复制策略影响，MySQL 唯一资格与条件扣减保护最终确认。

### 本机端到端复测

2026 年 12 月 3 日使用隔离的 Redis 7.2 Cluster（三主三副本）、Kafka 4.3.1、MySQL 8.4.10 和真实 API、Worker。每组 40 张库存、100 个不同用户，按 `95 / 3 / 1 / 1` 投到四片。测试客户端按响应头每秒重试。

| 策略 | 最终确认 | 剩余库存 | 可重试响应 | 客户端结束耗时 |
| --- | ---: | ---: | ---: | ---: |
| 固定配额 | 15 | 25 | 0 | 0.10 秒 |
| 动态调拨，每次转半 | 40 | 0 | 901 | 13.78 秒 |
| 动态调拨，小额一次转完 | 40 | 0 | 288 | 4.27 秒 |

最终版本将 25 张余券分三次调给热片。两组 Redis 库存、MySQL 库存、确认订单和唯一资格均对账通过。耗时包括客户端重试和最终售罄判定，两种调拨配置各跑一组。Redis 集成测试还执行了源片扣减后 Worker 重放、多 Worker 并发重试、取消后重买、真实协调切主及模拟源片调拨记录和扣减回滚。活动出现回滚证据时保持暂停。

```bash
# 先在隔离实例应用所有迁移。切主开关仅适用于可演练的三主三副本集群。
HMDP_SECKILL_SKEW_DSN='user:password@tcp(127.0.0.1:3306)/test?parseTime=true' \
HMDP_SECKILL_CLUSTER_TEST_ADDRS=127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002 \
HMDP_SECKILL_CLUSTER_TEST_FAILOVER=true \
  go test ./internal/seckill -run '^TestRedisSubShardRebalance$' -v
```
