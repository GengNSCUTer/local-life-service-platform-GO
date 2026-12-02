# Kafka 分区内并行落单实测

一个消费组成员可以从同一分区按序读取消息，再让多个 goroutine 并行处理其中的订单。当前实验按分区领取短窗口，成员用一个有界 channel 限制同时运行的订单处理任务。窗口内的消息都处理完成后，才向 Kafka 提交最后一条消息之后的 offset。分区重新分配时，旧一代停止读取和派发。已开始的事务有机会完成，提交进度绑定 Kafka 消费组的分配代次，新一代从 Broker 已接受的 offset 继续读取。 [消费实现](../internal/seckill/consumer_parallel.go)

## 实验设置

2026 年 12 月 2 日在 3090 单机上运行。每轮使用全新的 MySQL、Redis Cluster 和 Kafka 数据，24 个 Kafka 分区、24 个订单 Consumer 成员，MySQL Worker 连接池上限 56，redo 容量 512 MiB，Relay 每批最多 16 条。100 个活动，每个活动有 16 个 MySQL 库存桶和固定库存。MySQL 提交刷盘和 binlog 同步均开启。MySQL、Redis 和 Kafka 使用同一块 NVMe。

全程确认吞吐按总确认笔数除以开始发压到采样确认排空的时间计算。Kafka Lag、排空时间与各阶段吞吐约每 10 秒采样一次。单轮跑 20 万笔真实落单，各配置每种流量各跑一轮。

## 每秒 2,500 笔，持续 80 秒

| 指标 | 原版逐条处理并提交 | 每成员并行 2 笔 |
| --- | ---: | ---: |
| 确认订单数 | 200,000 | 200,000 |
| 全程确认单/秒 | 1,818.2 | 2,500.0 |
| Kafka Lag 采样峰值 | 44,422 | 66 |
| 停发到采样确认排空 | 30 秒 | 0 秒 |
| MySQL `COMMIT` P99 桶上界 | 12 ms | 12 ms |
| offset 提交调用数 | 199,879 | 112,549 |

两轮 HTTP P99 均为 2 ms。这一组测到的是并行落单和 offset 批量提交的共同收益。

## 每秒 4,000 笔，持续 50 秒

| 每成员处理方式 | 发压期间确认单/秒 | 全程确认单/秒 | 停发到采样确认排空 | Kafka Lag 峰值 | MySQL `COMMIT` P99 桶上界 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 路，每条提交 | 1,937.4 | 1,818.2 | 60 秒 | 101,757 | 12 ms |
| 1 路，每批最多两条 | 2,309.7 | 2,222.2 | 40 秒 | 83,911 | 12 ms |
| 2 路 | 3,095.1 | 2,857.1 | 20 秒 | 44,947 | 12 ms |
| 4 路 | 4,000.0 | 4,000.0 | 0 秒 | 407 | 16 ms |

为区分批量提交与并行落单的贡献，加跑了保持窗口容量为 2、处理名额为 1 的串行对照。两条路径各发起约 10 万次成功 offset 提交。把两个订单并行执行后，全程确认吞吐从 2,222 单/秒上升到 2,857 单/秒，约增加 29%。

并行度为 4 时，24 个成员合计最多有 96 个订单处理任务，56 个连接的池开始有明显排队。过程采样间累计约 9.9 万次连接等待，平均每次约 0.82 ms。连接等待按获取连接的操作计数，同一订单可以多次取连接。其余三组采样窗口内的连接等待次数均为零。

## 恢复验证

- 定向 Go 测试让 offset 100 保持阻塞，等待 offset 101 先完成，再取消处理。取消前后均无 offset 提交，重放两条消息完成后提交下一读取位置 102。
- 每成员并行 2 笔的故障演练以 6,000 请求/秒发压 10 秒，在 Kafka 尚积压 27,662 条时强杀并重启隔离 Worker。同样的故障演练使用每成员并行 4 笔，在 Kafka 积压 10,303 条时强杀 Worker。两轮都在第 60 秒采样确认全部 60,000 笔，Kafka 分区与 100 个活动的库存对账通过。订单与领取资格各 60,000 条，取消、死信、库存异常均为零。

## 启用与复现

`KAFKA_ORDER_PROCESS_CONCURRENCY` 默认为 `0`，使用原版串行 Consumer。`1` 至 `4` 启用分区处理窗口，限制每个成员的同时处理数。窗口最多等待 10 ms 填充其余位，窗口内都完成后同步提交进度。开启这个模式时，窗口大小决定 offset 的提交批次。

```bash
export GOMAXPROCS=12 ORDER_TEST_DURABLE=1 ORDER_TEST_CLUSTER=1
export ORDER_TEST_BUCKETS=16 ORDER_TEST_ACTIVITIES=100 ORDER_TEST_REDO_CAPACITY=536870912
export KAFKA_RELAY_BATCH=16 KAFKA_ORDER_COMMIT_BATCH=1
STAGE7_BASE_PORT=22100 ORDER_TEST_USERS=2000 ORDER_TEST_SCHEDULE=4000@50 \
  KAFKA_ORDER_PROCESS_CONCURRENCY=2 scripts/stage7-local.sh orders
```

查看 `orders-report.md`、`orders-breakdown.tsv` 和 `orders-timeline.tsv`。重启演练设置 `ORDER_TEST_RESTART_WORKER_AT=10`，按 `6000@10` 发压并设置 `ORDER_TEST_USERS=600`。`orders-worker-restart.tsv` 记录执行强杀前的确认和待处理状态。
