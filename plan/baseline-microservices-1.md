# 阶段 01 · 单体基线与工具链

记录日期为 2026 年 12 月 7 日。改造分支为 `refactor/microservices`，单体对照使用 `2f50fe126226eb76d51f15878e7bdc3a6257e50f`。独立工作区与改造仓库并列，目录名为 `hmdp-go-baseline-2f50fe1`，使用 detached HEAD。各阶段回归时在这个工作区构建单体，在改造工作区构建对应服务。

[接口与依赖清单](phase-01-microservices-inventory.md)记录 HTTP 响应、鉴权、持久化边界、SQL、Redis、Kafka 与 Worker 的归属。[总计划](upgrade-microservices-1.md)记录每阶段交付范围。

## 本轮复测环境

| 项目 | 实际设置 |
| --- | --- |
| 主机 | Xeon Silver 4214R，48 个逻辑 CPU，共享主机。Go 进程设置 `GOMAXPROCS=8`，Kafka JVM `ActiveProcessorCount=4`。 |
| 磁盘与隔离 | 机械盘对照数据位于 `/disk2` 的 `/dev/sda`，ext4。NVMe 对照使用 `/tmp` 所在的 ext4 系统卷。各场景新建 MySQL、Redis 和 Kafka，监听回环地址，串行运行。 |
| 工具链与中间件 | Go `1.27.1 linux/amd64`，从现有 Go 镜像提取。MySQL `8.0.33`、Redis `7.2.11` 来自本机 `hmdp_runtime`。Kafka `4.3.1` 归档来自本机 Kafka 镜像，使用本机 Java 17。应用迁移 `001`–`024`。 |
| 交易 | 1 API、1 Worker。10 活动 × 1,500 用户，合成有效会话和固定开环 `500@30`。24 个订单 Kafka 分区，56 个 Worker 连接、56 路 Relay、32 个 MySQL 库存桶，沿用脚本默认旧单槽 Redis 布局。MySQL redo/binlog 每次提交同步，Redis AOF `everysec`。 |
| 社交混压 | 2 API、1 Worker。32 个 MySQL 连接/进程，64 个计数桶，4 路 Fanout。1,200 个读取账号、9,000 篇预置近期贴、每发压进程 48 客户端，360 社交操作/秒 + 5 真实抢券/秒，持续 90 秒。数据包含 100 万篇基础博客和 10 万条基础评论。启用 Inbox、32 分片时钟、自适应 Feed、L1 和均衡 Fanout。MySQL redo/binlog 每次提交同步，Redis AOF `always`。热组预热 1,200 个通知页，冷组直接发压。 |

本轮固定短档位用于保留可重复的端到端和正确性对照。原 3090 环境的多盘、多实例及峰值数据单列。后续比较 Gateway/RPC 开销时，单体与微服务都使用同一主机、版本、持久化、负载、冷暖状态和采样口径。

## Go 工具链验证

| 组件 | 阶段 02 固定版本 |
| --- | --- |
| Go | `1.27.1`，沿用 `go.mod` 与 `Dockerfile` |
| go-zero / goctl | `v1.11.0` / `v1.11.0` |
| `protoc` | `29.3` |
| `protoc-gen-go` | `v1.36.12` |
| `protoc-gen-go-grpc` | `v1.6.1` |

在临时基线副本新增最小 `.api`/`.proto`，执行 `go get github.com/zeromicro/go-zero@v1.11.0`、`goctl api go`、`goctl rpc protoc`，生成的 REST / zRPC 代码与现有项目一起通过 `go build -buildvcs=false -mod=mod ./...` 和 `go test -buildvcs=false -mod=mod ./...`。临时源码来自 `git archive`，构建禁用 VCS 盖章。实际 HTTP 到 RPC 的调用、Deadline 和错误映射归阶段 02。

引入 go-zero 后，版本选择将 MySQL Driver 从 `v1.8.1` 升到 `v1.10.1`，OpenTelemetry 从 `v1.40.0` 升到 `v1.46.0`，Prometheus Client 从 `v1.23.2` 升到 `v1.24.1`，gRPC 从 `v1.78.0` 升到 `v1.84.0`，Protobuf 从 `v1.36.11` 升到 `v1.36.12`，go-redis 保持 `v9.23.0`。阶段 02 引入依赖时查看 `go.mod` / `go.sum` 差异，并重跑本页短档位，区分依赖升级与进程拆分的开销。

默认 Go 模块代理在本机连接超时，使用 `GOPROXY=https://goproxy.cn` 验证，Go checksum 校验开启。安装命令如下，`protoc` 使用独立安装的 `29.3`。

```bash
go install github.com/zeromicro/go-zero/tools/goctl@v1.11.0
go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.1
```

## 当前主机实测

### 单元、竞态和集成

| 命令或用例 | 结果 |
| --- | --- |
| `go test -count=1 -v ./...` | 通过。16 项依赖 MySQL 或 Redis 的子套件入口因未配置测试地址而跳过。 |
| `go test -race -count=1 ./...` | 通过，外部依赖按同一套条件跳过。 |
| `go vet ./...` | 通过。 |
| `ORDER_TEST_MYSQL_INTEGRATION=1` | 通过。覆盖秒杀批量失败回滚、并发确认与超时、订单重放、取消后再购买及库存桶补偿。 |
| `SOCIAL_HOT_INTEGRATION=1` | 通过。覆盖发帖通知模式、通知恢复和 Outbox 租约恢复。 |
| 独立 MySQL + Redis 的 `go test -race -v -count=1 ./internal/user ./internal/shop ./internal/voucher ./internal/seckill` | 通过。补测验证码原子消费、店铺缓存失效与 GEO 驱逐恢复、券库存初始化失败恢复、秒杀预占补偿。 |

`TestRedisSubShardRebalance`、`TestRedisSubShardCapacity` 和 `TestMySQLStockSkew` 需要 Redis Cluster 或专用热点库存环境，保留给阶段 05 的交易回归。

### 秒杀短档

| 轮次 | 发出 / 受理 / MySQL 确认 | HTTP P95 / P99 | 受理至确认 P99 桶上界 | Kafka Lag 峰值 | 停发后采样排空 |
| --- | --- | --- | --- | ---: | ---: |
| 1 | 15,000 / 15,000 / 15,000 | 3 / 10 ms | 32 s | 7,229 | 约 40 s |
| 2 | 15,000 / 15,000 / 15,000 | 3 / 12 ms | 48 s | 7,988 | 约 40 s |

两轮均无漏发、系统错误、超时、取消或死信。订单、领取资格、逐活动 Redis/MySQL 库存和 Kafka 分区对账全部通过。确认延迟来自最终 Worker Prometheus 直方图的桶上界。排空来自每 10 秒采样。两次测量的 HTTP P99 相差 2 ms，确认 P99 跨一个桶，说明短档下的 HTTP 和异步指标要分别比较。最初设置的用户数与活动数乘积和发压曲线不一致，客户端在发压前拒绝，该次没有产生订单。

### 90 秒社交混压

| 轮次 | 社交成功 / 计划 | 服务错误 / 调度丢弃 | 总失败率 | Feed P99 | 通知 P99 | 秒杀受理 / 确认 |
| --- | --- | --- | --- | --- | --- | --- |
| 机械盘预热 1 | 22,648 / 32,400 | 376 / 9,376 | 30.099% | 363.497–391.107 ms | 1,851.348–1,891.919 ms | 450 / 450 |
| 机械盘预热 2 | 22,622 / 32,400 | 344 / 9,434 | 30.179% | 386.835–406.932 ms | 1,832.915–1,840.385 ms | 450 / 450 |
| 机械盘冷启 | 16,548 / 32,400 | 870 / 14,982 | 48.926% | 419.150–435.053 ms | 1,921.628–1,961.848 ms | 450 / 450 |
| NVMe 预热 | 32,400 / 32,400 | 0 / 0 | 0.000% | 17.628–18.906 ms | 73.198–84.531 ms | 450 / 450 |
| NVMe 冷启 | 31,642 / 32,400 | 756 / 2 | 2.340% | 19.483–20.302 ms | 1,673.843–1,681.114 ms | 450 / 450 |

统计以发压计划为分母，Feed 和通知 P99 取四档关注数量的成功请求区间。三轮机械盘测试与 NVMe 冷启动均超过 `0.1%` 错误预算。四次超过预算的 HTTP 错误均为通知 `503`，其余失败为客户端调度丢弃。秒杀库存、社交计数、Feed 与通知抽样页面、Outbox 和 Fanout 完成情况均通过对账。NVMe 预热组在 24.893 秒内预热 1,200 个页面，评论操作 P99 为 30.060 ms，秒杀受理 HTTP P99 10.61 ms，受理到确认 90 个抽样的 P99 为 172.81 ms。首批社交进程启动时遇到 MySQL Socket 路径超限，改用更短的运行目录后完成以上测量。

### 历史 3090 环境参考

| 场景 | 仓库历史结果 |
| --- | --- |
| 秒杀持续容量 | 2,000 笔/秒持续 30 分钟，360 万笔最终全部确认，HTTP P99 13 ms，确认 P99 桶上界 8 s。见[持续容量](../docs/29-seckill-closeout.md#30-分钟连续容量)。 |
| 活动 Redis 子分片 | 已有单活动跨槽预占、实际落单和动态配额迁移数据。见[Redis 子分片](../docs/30-seckill-redis-sub-shards.md)。 |
| 15 分钟预热社交混压 | 324,000 次社交计划操作，成功 323,992 次，失败与调度丢弃合计 0.00247%。Feed P99 129.927–146.469 ms，通知 P99 213.462–229.137 ms，4,500 笔秒杀全部确认。见[预热混压](../docs/33-social-inbox-closeout.md#15-分钟预热混压)。 |
| 社交纯冷启动及热点评论 | 90 秒冷启动最佳记录仍有 1.633% 失败率。评论阶梯中 800 操作/秒全部完成，1,600 操作/秒出现饱和和拒绝。见[社交复测](../docs/33-social-inbox-closeout.md)。 |

百万订单、持续 30 分钟秒杀、Redis Cluster 切主、百万粉丝规模和 15 分钟预热混压留作阶段 05、06、09 的完整回归。短档数据用于同环境比较。确认数据一致性和恢复是硬条件，吞吐与延迟以同环境的重复分布评估。阶段 06 和 09 的社交复测优先沿用 NVMe，预热与纯冷启动分别比较。

## 复现配置

从基线工作区运行。`MYSQL_BIN_DIR`、`REDIS_BIN_DIR`、`KAFKA_BIN_DIR` 指向上述版本。`STAGE7_RUNTIME_DIR` 使用短绝对路径，避免 Unix Domain Socket 的路径限制。测试套件环境变量一律指向临时实例。

```bash
export GOMAXPROCS=8
export STAGE7_BASE_PORT=30640
ORDER_TEST_MYSQL_INTEGRATION=1 ORDER_TEST_SCHEDULE=500@30 \
  ORDER_TEST_USERS=1500 ORDER_TEST_ACTIVITIES=10 ORDER_TEST_BUCKETS=32 \
  ORDER_TEST_DURABLE=1 scripts/stage7-local.sh orders
```

```bash
export STAGE7_BASE_PORT=30690
export MYSQL_MAX_OPEN_CONNS=32 SOCIAL_WRITE_CONCURRENCY=48 SOCIAL_DETAIL_L1=true
export SOCIAL_INBOX_READS=true SOCIAL_INBOX_CLOCKS=true SOCIAL_ADAPTIVE_FEED=true
export SOCIAL_COUNTER_BUCKET_COUNT=64 SOCIAL_FANOUT_WORKERS=4 SOCIAL_BALANCED_FANOUT=true
export SOCIAL_HOT_WORKLOAD=combined SOCIAL_HOT_RATE=360 SOCIAL_HOT_SECONDS=90
export SOCIAL_HOT_ORDER_RATE=5 SOCIAL_HOT_INBOX_VIEWERS=1200 SOCIAL_PULL_MIN_FOLLOWERS=150
export SOCIAL_HOT_BLOGS=1000000 SOCIAL_HOT_COMMENTS=100000 SOCIAL_HOT_SEED_POSTS=9000
export SOCIAL_LOAD_PROCESSES=2 SOCIAL_LOAD_CLIENTS=48
SOCIAL_HOT_WARM_VIEWERS=1200 SOCIAL_HOT_INTEGRATION=1 scripts/stage7-local.sh social-hot
# 在干净实例复测冷启动，保留其业务对账与错误预算报告。
env -u SOCIAL_HOT_WARM_VIEWERS scripts/stage7-local.sh social-hot
```

原始记录保存在本机项目相邻的 `runtime/microservices-stage01/logs/`。脚本首行的 `Local validation artifacts` 指向每轮逐活动审计、HTTP 报告、Kafka 位点、Worker 指标及社交统计所在目录。NVMe 结果另外复制到 `runtime/microservices-stage01/experiments/nvme/`。
