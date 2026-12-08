# 阶段 05 · Trade RPC 与 Trade Worker

Gateway 通过 Trade RPC 处理 `/voucher` 和 `/voucher-order` 的八条路由。这里的 `202` 表示 Redis 原子预扣并保存了待处理订单。确认、取消和库存归还仍沿用同一套订单状态及持久化记录。见 [HTTP 合约](../app/gateway/api/gateway.api)和 [Trade RPC 合约](../app/trade/rpc/trade.proto)。

```mermaid
flowchart LR
    Client[客户端] --> Gateway[Gateway]
    Gateway -->|会话| Redis[(Redis)]
    Gateway --> Trade[Trade RPC]
    Trade -->|新建优惠券| Shop[Shop RPC]
    Trade -->|Lua 预扣和 Outbox| Redis
    Trade -->|优惠券和订单查询及取消| MySQL[(MySQL)]
    Redis -->|Outbox| Worker[Trade Worker]
    Worker -->|发布及消费| Kafka[(Kafka)]
    Worker -->|确认与补偿事务| MySQL
    Worker -->|补偿与关闭预占| Redis
```

- 新券在进入写事务前调用 `Shop.Exists`。有幂等键时先检查原创建记录，重放可在 Shop 暂停期间返回同一个券 ID。顺序上的并发协调仍由同一张 SQL 幂等表和事务保证。秒杀提交、读单、取消和按店铺列券独立于 Shop RPC 的可用性。见 [优惠券用例](../internal/voucher/service.go)和 [Trade RPC 实现](../app/trade/rpc/internal/logic/tradelogic.go)。
- Trade RPC 沿用原 Redis 用户限流、Lua 背压和 `Retry-After`。重复提交保留 `409` 和第一次的订单 ID。Trade Worker 接手原 Relay、Consumer、库存初始化恢复、超时、DLQ、补偿、移库和监控。V2/V3 订单 ID、库存布局、Redis 哈希标签、MySQL 事务及 Kafka 主题和消费组沿用原值。见 [订单用例](../internal/seckill/http.go)和 [后台任务装配](../internal/app/worker.go)。

## 启动和切换

各交易进程使用同一组 `MYSQL_*`、`REDIS_*`、`SECKILL_*` 和 `KAFKA_*` 环境变量，并指向同一份数据。沿用现有配置中的 Redis Cluster、Sentinel 和库存桶等参数，已有活动按其持久化布局恢复。Gin 和两端交易服务使用相同的 `VOUCHER_ADMIN_USER_ID`。Gateway 和 RPC 使用同一个 `HMDP_USER_RPC_CALLER_TOKEN`，Gateway 的阶段 04 Redis ACL 可继续使用。Trade RPC 的默认开发地址为 `127.0.0.1:18084`，Shop 发现使用阶段 04 的 etcd。见 [阶段 04 环境](phase-04-shop-etcd.md#本机启动)。

建议先编译可直接接收信号的进程。各进程持续运行时分开终端，使用不同的健康和指标端口。

```bash
mkdir -p bin
go build -o bin/trade-rpc ./app/trade/rpc
go build -o bin/trade-worker ./app/trade/worker
go build -o bin/gateway ./app/gateway/api
go build -o bin/legacy-worker ./cmd/worker
```

1. 保留旧 API 作为写入入口，记录订单 Kafka 组 `hmdp-seckill-orders-v1` 的位点、Redis 待确认量和库存对账。保留相同的 Kafka Topic、数据库和 Redis。
2. 给旧 Worker 发 `SIGTERM` 并等待退出。把旧进程重新以 `EXTERNAL_TRADE_WORKER=true` 启动以继续社交任务。若原来使用 `cmd/all`，用相同环境变量重启旧进程即可继续 HTTP 和社交。
3. 启动 Trade Worker，确认 `/health/ready` 返回 `200`，验证原订单组继续推进且积压下降。已受理的请求跨切换保留在 Redis Outbox 或 Kafka。
4. 启动 Trade RPC，通过 Gateway 对照读券和读单，然后把交易写入流量切到配置了 `TradeRPC` 的 Gateway。

```bash
# 旧 API/Worker 使用原环境，旧 Worker 仅运行原社交任务
EXTERNAL_TRADE_WORKER=true bin/legacy-worker

# Trade Worker 的独立终端
WORKER_HEALTH_ADDR=127.0.0.1:18085 OBSERVABILITY_ADDR=127.0.0.1:19085 bin/trade-worker
curl -fsS http://127.0.0.1:18085/health/ready

# Trade RPC 和 Gateway 分别运行
OBSERVABILITY_ADDR=127.0.0.1:19084 bin/trade-rpc -f app/trade/rpc/etc/trade.yaml
bin/gateway -f app/gateway/api/etc/gateway-api.yaml
```

先把交易写流量切回旧 Gin，或从 Gateway 的配置副本移除 `TradeRPC` 后用该副本重启 Gateway。停止 Trade Worker，等待退出，再把旧 Worker 以 `EXTERNAL_TRADE_WORKER=false` 重启。核对原 Kafka 组继续推进、Redis 和 MySQL 库存一致，已经受理的订单以原 ID 恢复。

## 复现联调与压测

以下脚本创建隔离的回环中间件。`ETCD_BIN_DIR` 用于交接演练和需要在线创建店铺优惠券的四子分片场景。Go 与 MySQL、Redis、Kafka、etcd 工具版本沿用前序阶段。见 [隔离启动脚本](../scripts/stage7-local.sh)、[交接脚本](../scripts/trade-stage5.sh)和[原单体基线](baseline-microservices-1.md)。

```bash
export MYSQL_BIN_DIR=/path/to/mysql/bin REDIS_BIN_DIR=/path/to/redis/bin
export KAFKA_BIN_DIR=/path/to/kafka/bin ETCD_BIN_DIR=/path/to/etcd-release
export STAGE7_RUNTIME_DIR=/tmp/hmdp-trade GOMAXPROCS=8
scripts/stage7-local.sh trade

ORDER_TEST_TRADE_RPC=1 ORDER_TEST_SCHEDULE=500@30 ORDER_TEST_DURABLE=1 \
  ORDER_TEST_USERS=1500 ORDER_TEST_ACTIVITIES=10 ORDER_TEST_BUCKETS=32 \
  ORDER_TEST_ACCEPTED_IDS=1 scripts/stage7-local.sh orders

ORDER_TEST_TRADE_RPC=1 ORDER_TEST_CLUSTER=1 ORDER_TEST_CLUSTER_REPLICAS=1 \
  ORDER_TEST_REDIS_SUB_SHARDS=4 ORDER_TEST_SUBSHARD_SCENARIO=1 ORDER_TEST_SCHEDULE=500@1 \
  ORDER_TEST_USERS=500 ORDER_TEST_ACTIVITIES=1 ORDER_TEST_BUCKETS=32 \
  KAFKA_ORDER_PROCESS_CONCURRENCY=4 KAFKA_ORDER_MYSQL_BATCH=true scripts/stage7-local.sh orders

ORDER_TEST_TRADE_RPC=1 ORDER_TEST_CLUSTER=1 ORDER_TEST_REDIS_SUB_SHARDS=8 ORDER_TEST_SCHEDULE=100@4 \
  ORDER_TEST_USERS=400 ORDER_TEST_ACTIVITIES=1 ORDER_TEST_INITIAL_STOCK=800 ORDER_TEST_BUCKETS=32 \
  ORDER_TEST_ACCEPTED_IDS=1 ORDER_TEST_MYSQL_INTEGRATION=1 \
  KAFKA_ORDER_PROCESS_CONCURRENCY=4 KAFKA_ORDER_MYSQL_BATCH=true scripts/stage7-local.sh orders
```

设置 `ORDER_TEST_TRADE_RPC=0` 可用同一脚本测旧 Gin 与旧 Worker。Redis Cluster 如遇端口冲突，可用 `STAGE7_BASE_PORT=21720` 重新选择空闲端口。比较时固定 `ORDER_TEST_MYSQL_DATA_ROOT`、`ORDER_TEST_MYSQL_LOG_ROOT`、`ORDER_TEST_KAFKA_DATA_ROOT`、运行目录和目标曲线。

## 2026 年 12 月 8 日实测

- 隔离进程演练通过。旧 Gin 和新 Gateway 在 Worker 停机期间各受理一笔，Trade Worker 上线后均以同一 ID 确认。重复提交返回 `409` 和原订单 ID，超过待确认上限返回 `503` 与 `Retry-After: 1`。取消补偿可重放。回滚至旧 Gateway 路由与旧 Worker 后，另一个已受理订单以原 ID 恢复。最终活动总量 4，确认订单与领取资格各 2，两侧余量各 2，补偿待处理为 0。
- Redis Cluster 四子分片演练验证了部分初始化失败后的续跑、超时补偿、Kafka 消息重放、槽迁移和从节点提升。八子分片使用 32 个 MySQL 库存桶与 Kafka 并行批量消费，400 笔全部确认，受理 ID、领取资格、库存和 Kafka 位点对账通过。
- 两个 `500/s × 30s` 档位都发出、受理并确认全部 15,000 笔，无漏发、超时、业务拒绝和死信。已受理的订单 ID 逐笔核对，Redis、MySQL 和 Kafka 位点对账通过。同机使用 10 个活动 × 1,500 用户、24 个 Kafka 分区、56 路 Relay、32 个 MySQL 库存桶。MySQL 和 Kafka 放在机械盘，Redis AOF 放在系统卷，两轮设置一致。与阶段 01 历史档位的磁盘分配存在差异。

| 入口与 Worker | HTTP P95 / P99 | 受理至确认 P99 桶上界 | 确认平均吞吐 | Kafka Lag 峰值 | 停发后排空 |
| --- | --- | --- | --- | --- | --- |
| 旧 Gin + 旧 Worker | 2 / 2 ms | 96 s | 125.0 笔/s | 10,682 | 约 90 s |
| Gateway + Trade RPC + Trade Worker | 3 / 3 ms | 192 s | 78.9 笔/s | 12,066 | 约 160 s |

确认与排空采用 10 秒采样的报告口径。新链路这一轮确认更慢，MySQL 行锁累计等待也从 46.0 秒增加到 87.1 秒。两组各实测一轮，共享主机同时执行过功能联调，具体归因仍需复测。后续持续容量测试使用下面的 NVMe 与分区批量配置。

### 360 万笔持续容量验收

2026 年 12 月 8 日，Gateway、Trade RPC 和 Trade Worker 持续接收 `2,000 笔/s × 30 分钟`。实际发出、受理、MySQL 确认与领取资格均为 **3,600,000**。按订单 ID、券 ID、用户 ID 逐笔对比 HTTP 受理记录及数据库结果，完全一致。无漏发、系统错误、超时、取消、死信和预占异常。100 个活动的 Redis 库存与买家、MySQL 库存桶和领取资格通过对账，24 个订单 Kafka 分区最终无积压。

HTTP P95/P99 为 **4/26 ms**，受理至确认 P99 桶上界 **24 s**。Kafka Lag 峰值为 38,679，Redis Outbox 峰值为 322。第 1,807 秒采样确认排空，约为停发后 **7 s**。第 1,380 秒后与一轮短时社交联调重叠，积压随后增长。历史单体容量结果使用另一组主机和部署条件，确认峰值、尾延迟与原因需以同机串行对照确认。

本轮使用 NVMe 上的工作目录和独立实例，MySQL 每次提交同步 redo/binlog，Redis 每秒同步 AOF。Kafka 订单分区 24 个，每分区配置并行度 4，沿用批量确认和连续提交位点。100 个活动各配 16 个库存桶，使用 Redis Cluster V2 路由。原始摘要、采样进度和审计状态归档于项目相邻 `runtime/microservices-stage05/`。

```bash
export GOMAXPROCS=12 ORDER_TEST_TRADE_RPC=1 ORDER_TEST_DURABLE=1 ORDER_TEST_CLUSTER=1
export KAFKA_ORDER_PROCESS_CONCURRENCY=4 KAFKA_ORDER_MYSQL_BATCH=true KAFKA_RELAY_BATCH=16
export ORDER_TEST_BUCKETS=16 ORDER_TEST_REDO_CAPACITY=536870912 ORDER_TEST_MAX_ORDERS=10000000
export ORDER_TEST_ACCEPTED_IDS=1 ORDER_TEST_ALLOW_MISSED_PPM=1000
ORDER_TEST_USERS=36000 ORDER_TEST_ACTIVITIES=100 ORDER_TEST_SCHEDULE=2000@1800 \
  scripts/stage7-local.sh orders
```

### Trade Worker 强制退出恢复

另用相同的 Redis Cluster 和批量消费配置复测 30,000 笔突发流量，前 2 秒为 `8,000 笔/s`，后 14 秒为 `1,000 笔/s`。第 2 秒的采样中已确认 10,388 笔、待确认 4,102 笔，随后向 Trade Worker 发送 `SIGKILL` 并立即用原消费组启动新进程。Gateway 全程受理 30,000 笔，全部以原订单 ID 确认。第 42 秒采样时 Redis 和 Kafka 均已排空，逐笔记录、库存、领取资格与 Kafka 位点对账通过。
