# 秒杀链路吞吐优化实测

上轮分段采样显示，持续压力下 MySQL `COMMIT` 耗时最高。Kafka Consumer 按笔同步确认 offset，Relay 在突发时每领一条订单就等待 Kafka 写入结果。此次按这三个环节做本机对照。[上一轮分段数据](24-seckill-traffic-profiles.md#worker-分段耗时复测)

## 行业做法与本项目的选择

- Meta 的 MyRocks 工程复盘通过 OS 和存储设备的指标观察写放大。MySQL InnoDB 手册说明 redo 容量会影响脏页刷盘的积极程度。本项目对照 100 MiB 与 512 MiB redo，保持 `innodb_flush_log_at_trx_commit=1` 和 `sync_binlog=1`。 [Meta 工程文章](https://engineering.fb.com/2016/08/31/core-infra/myrocks-a-space-and-write-optimized-mysql-database/) · [MySQL Redo Log](https://dev.mysql.com/doc/refman/8.0/en/innodb-redo-log.html)
- Apache Kafka 消费者文档展示了累积多条已处理消息再手动提交 offset 的做法。Go 消费者按原顺序处理，收集已处理完成的消息，由条数或 20 ms 窗口触发同步提交。进程退出前尝试提交余量，处理失败的消息留待重试。 [Apache Kafka 手动提交](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html)
- Redis 按分片原子领取一批预占，用同槽 `MGET` 读载荷。Kafka 返回成功后，按分片用一次 `ZREM` 清理已发送的事件。发布结果不明确时按租约重放，MySQL 继续按订单 ID 和领取资格去重。 [Redis MGET](https://redis.io/docs/latest/commands/mget/) · [Relay 源码](../internal/seckill/worker.go)
- Amazon Builders’ Library 建议按工作负载观测积压和消息年龄，并向上游传递背压。Cloudflare Waiting Room 用活跃人数和新用户进入速率做入口准入。项目已有按分片的 outbox 和待确认数阈值，这些做法为后续按用户等待时限调阈值提供依据。 [Amazon 队列积压](https://aws.amazon.com/builders-library/avoiding-insurmountable-queue-backlogs/) · [Cloudflare Waiting Room](https://developers.cloudflare.com/waiting-room/about/)

## 对照口径

单机 3090，MySQL、Kafka 与 Redis 运行在同一块 NVMe，使用同一套硬件和隔离数据。100 个活动，每活动 16 个 MySQL 库存桶。一个 API、一个 Worker、56 个 Relay、24 个 Consumer，Kafka 单 Broker 24 个订单分区，Redis Cluster 三个主节点。每轮重新初始化数据。

- 持续组发出 400,000 笔，以 2,000 请求/秒持续 200 秒。观察确认吞吐、停发后的排空时间、Kafka Lag 和 `COMMIT` 延迟。
- 突发组发出 300,000 笔，以 10,000 请求/秒跑 15 秒，5,000、2,000、500 请求/秒各跑 20 秒。观察 Relay 调用次数、取件等待时间、Redis outbox 与 Kafka Lag。
- 每轮按 Kafka 分区进度、订单与领取资格一一对应，以及 100 个活动的 Redis 和 MySQL 库存做最终对账。采样约每 10 秒一次。

## 2026 年 12 月 2 日实测

| 持续 40 万笔 | 开始至确认完成 | 停发至排空 | 全程确认单/秒 | MySQL `COMMIT` P99 桶上界 | Kafka Lag 峰值 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 原版 | 330 秒 | 130 秒 | 1,212 | 96 ms | 70,443 |
| 512 MiB redo | 260 秒 | 60 秒 | 1,538 | 32 ms | 38,642 |
| 仅 Kafka 批量提交 | 400 秒 | 200 秒 | 1,000 | 96 ms | 134,774 |

Redo 对照中，平均 `COMMIT` 从 10.38 ms 降到 6.96 ms。增大容量让 InnoDB 有更多空间安排检查点，在这组持续写入中减少了提交尾延迟。两组都使用提交刷盘和同步 binlog。独立磁盘对照仍需另一块性能相当的盘。

单独启用 Kafka 批量提交时，成功提交 offset 的应用调用从约 39.99 万次减少到 15.62 万次，降幅约 61%。同轮 MySQL 平均 `COMMIT` 升到 15.79 ms，总确认耗时增加。批量提交作为开关保留。当前共享盘场景优先调整 MySQL 与 Relay。

| 突发 30 万笔 | 原版 Relay | 每次最多领 16 条 |
| --- | ---: | ---: |
| Redis outbox 采样峰值 | 64,931 | 508 |
| 发起预占到 Relay 取件平均 | 7.43 s | 3.44 ms |
| Kafka 写入调用次数 | 299,149 | 198,439 |
| Kafka Lag 峰值 | 186,543 | 185,738 |
| 停发至全部确认、队列排空 | 205 秒 | 205 秒 |

成功调用次数来自运行窗口内 Prometheus 增量。Relay 批处理用更少调用完成同一批订单的交接，Kafka Lag 很快反映出下游待处理量。两轮每笔均完成确认。扫 Redis 槽、读备份预占和租约重试沿用现有机制。

## 组合与故障恢复

持续 40 万笔同时开启 512 MiB redo、Kafka 批量提交上限 8、Relay 批量上限 16，耗时 340 秒，停发到排空 140 秒，平均 1,176 单/秒。MySQL `COMMIT` 平均 13.33 ms，P99 桶上界 64 ms，Kafka Lag 峰值 116,963。共享盘上的收益没有叠加。单项 redo 轮的全程确认速度最高。每种配置只跑一轮，结果包含共享盘环境波动，不能分离各配置间的交互影响。

保持这三个配置，以 6,000 请求/秒发出 60,000 笔。第 10 秒对隔离 Worker 发出 `SIGKILL` 并重新启动。当时已确认 25,918 笔，Kafka Lag 为 34,405。第 70 秒采样时全部 60,000 笔已经确认，Kafka 分区和 100 个活动库存对账通过，死信和异常记录均为零。

## 配置与复现

| 配置 | 默认 | 已测值 | 用途 |
| --- | ---: | ---: | --- |
| `MYSQL_REDO_LOG_CAPACITY` | `104857600` | `536870912` | Compose 启动 MySQL 的 redo 容量，单位字节 |
| `KAFKA_RELAY_BATCH` | `1` | `16` | Relay 每次从一个 Redis 分片领取的最大事件数 |
| `KAFKA_ORDER_COMMIT_BATCH` | `1` | `8` | 每个 Consumer 最多累积多少条已处理消息再同步提交 offset |

以 `38035a1` 运行原版，再在当前版本按表一次调整一个变量。MySQL 和 Redis 可执行文件及 Kafka 发行包的位置沿用本地压测脚本环境变量。持续组与突发组的端口和数据目录彼此隔离。

```bash
export GOMAXPROCS=12 ORDER_TEST_DURABLE=1 ORDER_TEST_CLUSTER=1
export ORDER_TEST_BUCKETS=16 ORDER_TEST_ACTIVITIES=100

# 持续组，基线省略 ORDER_TEST_REDO_CAPACITY
STAGE7_BASE_PORT=21790 ORDER_TEST_USERS=4000 ORDER_TEST_SCHEDULE=2000@200 \
  ORDER_TEST_REDO_CAPACITY=536870912 scripts/stage7-local.sh orders

# 突发组，基线省略 KAFKA_RELAY_BATCH
STAGE7_BASE_PORT=21810 ORDER_TEST_USERS=3000 \
  ORDER_TEST_SCHEDULE=10000@15,5000@20,2000@20,500@20 \
  KAFKA_RELAY_BATCH=16 scripts/stage7-local.sh orders

# 带积压时强杀并重启本轮启动的 Worker
STAGE7_BASE_PORT=21920 ORDER_TEST_USERS=600 ORDER_TEST_SCHEDULE=6000@10 \
  ORDER_TEST_REDO_CAPACITY=536870912 KAFKA_RELAY_BATCH=16 KAFKA_ORDER_COMMIT_BATCH=8 \
  ORDER_TEST_RESTART_WORKER_AT=10 scripts/stage7-local.sh orders
```

`orders-report.md` 保存吞吐、队列和对账结果，`orders-breakdown.tsv` 保存分段耗时，`orders-worker-restart.tsv` 记录故障注入时的队列状态。
