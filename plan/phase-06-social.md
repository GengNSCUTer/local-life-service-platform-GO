# 阶段 06 · Social RPC、Social Worker 与 Gateway 上传

Gateway 接管 `/blog`、`/follow` 和 `/media/images`。Social RPC 执行博客、点赞、关注、评论、Feed、通知和热榜用例。Social Worker 独立运行原有 MySQL Outbox、Kafka 消费、Fanout、计数投影和热榜任务。现有 SQL 表、Kafka Topic 和 `hmdp-social-notifications-v1` 消费组继续使用。见 [Social 合约](../app/social/rpc/social.proto)和 [Worker 装配](../internal/app/worker.go)。

```mermaid
flowchart LR
    Client[客户端] --> Gateway[Gateway]
    Gateway -->|社交请求| Social[Social RPC]
    Gateway -->|图片| MinIO[MinIO]
    Social -->|按批查询公开资料| User[User RPC]
    Social -->|发帖检查店铺| Shop[Shop RPC]
    Social -->|社交数据及 Outbox| MySQL[(MySQL)]
    Worker[Social Worker] --> MySQL
    Worker --> Kafka[(Kafka)]
    Social --> Redis[(Redis)]
    Worker --> Redis
```

- 作者资料在社交查询或事务结束后按页批量填充。原 `LEFT JOIN` 路径仍返回缺失作者的博客，昵称和头像为空字符串。共同关注和近期点赞先过滤缺失用户，再截断或分页。冷详情填充缓存时查一次作者，后续直接使用现有 L1 或 Redis 详情缓存。`hmdp_social_profile_rpc_total` 记录 `batch` 和 `exists` 调用。见 [公开资料填充](../internal/social/profiles.go)和 [近期点赞与共同关注](../internal/social/remote_reads.go)。
- Gateway 和旧 Gin 共用图片上传实现。会话校验后应用并发上限、文件大小和解码限制，然后写入原 MinIO 存储。Compose 的 `publish` profile 由 `DisableLegacyProxy=true` 禁用旧 Gin 代理。保留默认本地配置的切换能力。见 [上传实现](../internal/media/upload.go)和 [Compose 配置](../deploy/docker/compose.microservices.yaml)。

## 启动、切换和回滚

先启动前序 User、Shop、Trade 服务。Social RPC 使用同一组 `MYSQL_*`、`REDIS_*`、`SOCIAL_*` 与共享 RPC 凭据。Social Worker 使用同一组 `KAFKA_*`、MySQL、Redis 与 `SOCIAL_*` 配置。既有 Gateway Redis ACL 需要在账号命令集增加 `PING`，供无旧入口模式的本机就绪探针使用。见 [ACL 配置](phase-03-user-gateway.md#本机启动)。

```bash
mkdir -p bin
CGO_ENABLED=0 go build -o bin/gateway ./app/gateway/api
go build -o bin/social-rpc ./app/social/rpc
go build -o bin/social-worker ./app/social/worker

# 分别运行独立服务
OBSERVABILITY_ADDR=127.0.0.1:19086 bin/social-rpc -f app/social/rpc/etc/social.yaml
WORKER_HEALTH_ADDR=127.0.0.1:18087 OBSERVABILITY_ADDR=127.0.0.1:19087 bin/social-worker

# 发布入口连接主机回环地址上的 RPC 进程
CGO_ENABLED=0 go build -o bin/shop-rpc ./app/shop/rpc
docker compose -p hmdp-microservices -f deploy/docker/compose.microservices.yaml --profile publish up -d
```

1. 停止旧进程的社交任务。需要继续运行旧 Trade Worker 时，以 `EXTERNAL_SOCIAL_WORKER=true` 重启旧 Worker。如果 Trade 和 Social 均使用独立 Worker，旧 Worker 可以停止。原先使用 `cmd/all` 时，也可以同时启用 `EXTERNAL_TRADE_WORKER=true` 和 `EXTERNAL_SOCIAL_WORKER=true`，保留旧 HTTP 进程。
2. 用原 Kafka 消费组启动 Social Worker，确认 `/health/ready` 返回 `200`，MySQL Outbox 和 Fanout 继续处理。
3. 验证 Gateway 读写合约后切换社交和图片流量。关闭代理时，Gateway 的 `/health/ready` 检查会话 Redis，后端各进程分别检查各自的依赖。
4. 回切时使用带旧 Gin 入口的配置，移除 `SocialRPC` 并设置 `MediaLocal: false`。停止 Social Worker 后再恢复旧社交任务，沿用原消费组和待处理任务。

原通知页预热流程可从独立 Worker 发起。两个入口读写同一份 Inbox 和 Proof。

```bash
SOCIAL_INBOX_READS=true SOCIAL_INBOX_CLOCKS=true bin/social-worker warm-social-inbox 8001 8002
```

## 复现验收

环境需要 `MYSQL_BIN_DIR`、`REDIS_BIN_DIR`、`KAFKA_BIN_DIR` 和 `ETCD_BIN_DIR`。测试运行在隔离的回环地址与 MySQL、Redis 和 Kafka 目录。通过 `STAGE7_RUNTIME_DIR` 指定测试盘，报告以脚本输出位置为准。

```bash
export SOCIAL_HOT_RPC=1 GOMAXPROCS=8
SOCIAL_HOT_WORKLOAD=smoke SOCIAL_HOT_BLOGS=5000 SOCIAL_HOT_COMMENTS=1000 \
  SOCIAL_HOT_FAULTS=1 SOCIAL_DETAIL_L1=true scripts/stage7-local.sh social-hot

export MYSQL_MAX_OPEN_CONNS=32 SOCIAL_WRITE_CONCURRENCY=48 SOCIAL_DETAIL_L1=true
export SOCIAL_INBOX_READS=true SOCIAL_INBOX_CLOCKS=true SOCIAL_ADAPTIVE_FEED=true
export SOCIAL_COUNTER_BUCKET_COUNT=64 SOCIAL_FANOUT_WORKERS=4 SOCIAL_BALANCED_FANOUT=true
SOCIAL_HOT_WORKLOAD=combined SOCIAL_HOT_RATE=360 SOCIAL_HOT_SECONDS=900 \
  SOCIAL_HOT_ORDER_RATE=5 SOCIAL_HOT_INBOX_VIEWERS=1200 SOCIAL_PULL_MIN_FOLLOWERS=150 \
  SOCIAL_HOT_SEED_POSTS=9000 SOCIAL_HOT_WARM_VIEWERS=1200 SOCIAL_LOAD_PROCESSES=2 \
  SOCIAL_LOAD_CLIENTS=48 scripts/stage7-local.sh social-hot

SOCIAL_HOT_WORKLOAD=comment_stairs SOCIAL_HOT_COMMENT_RATES='800 1600' \
  SOCIAL_HOT_SECONDS=12 SOCIAL_HOT_BLOGS=20000 SOCIAL_HOT_COMMENTS=10000 \
  SOCIAL_LOAD_PROCESSES=4 SOCIAL_LOAD_CLIENTS=32 scripts/stage7-local.sh social-hot

SOCIAL_TEST_FOLLOWERS=1000000 SOCIAL_TEST_POPULAR_POSTS=1 SOCIAL_PULL_MIN_FOLLOWERS=10000 \
  scripts/stage7-local.sh social
SOCIAL_TEST_FOLLOWERS=1000000 SOCIAL_TEST_POPULAR_POSTS=1 SOCIAL_PULL_MIN_FOLLOWERS=0 \
  scripts/stage7-local.sh social
```

90 秒冷启动对照沿用混压参数并移除 `SOCIAL_HOT_WARM_VIEWERS`。`smoke` 支持使用已准备测试桶的本机 MinIO，通过 `MEDIA_S3_*` 和 `MEDIA_PUBLIC_URL` 注入，验证 Gateway 返回 `201` 和对象键。

## 2026 年 12 月 8 日实测

- 隔离 MySQL、Redis、Kafka 与真实 RPC/Gateway 的接口对照通过。覆盖缺失作者仍返回博客、缺失点赞用户和共同关注从结果排除、游标、深层回复、评论幂等与删除、登录后的点赞状态、快照热榜及旧格式错误。首次冷详情产生一次 User 批量调用，后续重复详情命中 L1，无额外调用。一个非空博客页使用一次 User 批量调用。
- Worker 与 Kafka 停机时，发帖继续写入原 MySQL Outbox。Kafka 恢复后，在 Social Worker 已领取 Fanout 租约时强制终止进程。重启后完成待处理任务，抽样通知齐全，失败分片与残余 Outbox 为零。有旧版基数的点赞计数及 Redis 不可用时的匿名详情均通过。
- Gateway 在无旧代理的模式下验证登录和 multipart 错误，并向本机 MinIO 写入实测 PNG。返回 `201`，从 MinIO 读取对象元数据得到 `image/png` 和 69 字节。生成文件、全量测试、竞态检测、`go vet` 和 Compose 配置校验通过。
- 串行预热 1,200 页用时 26.228 秒。之后以每秒 360 次社交操作及 5 笔实际秒杀持续 900 秒，324,000 次社交请求全部成功，4,500 笔秒杀全部受理及确认。计数无差异，MySQL Outbox 和待处理、失败 Fanout 均为 0，共有 12,951 篇帖子完成推送任务。抽样的 8 个用户在两个 Gateway 的 Feed 和通知页均与 MySQL 匹配。
- 预热混压的 Feed P99 为 118.221–126.081 ms，通知 P99 为 245.856–253.887 ms，评论 P99 为 133.824 ms。秒杀受理 P99 为 54.31 ms，受理至确认的 900 个抽样 P99 为 310.63 ms。两个 Social RPC 实例的批量资料调用在发压期间合计增加 181,697 次。首次混压与阶段 05 压测重叠，调度漏发超预算后停止。本段指标来自随后单独运行的完整测试。
- 90 秒冷启动成功 31,551/32,400，漏发 0，849 次错误均为通知 `503`，占 2.620%。成功请求的 Feed P99 为 110.653–132.844 ms，通知 P99 为 1,673.195–1,698.038 ms。450 笔秒杀均确认，计数、库存、抽样页面和 Fanout 对账通过。阶段 01 的同类 NVMe 冷启动记录为 2.340% 失败率，本轮高 0.280 个百分点。脚本在完成业务对账后报告冷启动超出 0.1%。
- 单个作者的 100 万粉丝推拉演练均通过。拉模式首 200 次通知读取 P99 为 7.597 ms，Redis `ZADD` 增量 4。推模式首 200 次 P99 为 27.252 ms，热门帖分成 64 个任务，Redis `ZADD` 增量 1,000,006，从发起工作负载到观测任务排空约 25 秒。两组的 Kafka 位点均追平，Outbox 与待处理和失败任务为零，取消关注后页面排除了对应作者。
- 独立评论阶梯使用每实例 48 个写入并发槽。800 操作/s 持续 12 秒，9,600 次全部成功，P99 为 38.943 ms。1,600 操作/s 持续 12 秒，19,181/19,200 次成功，19 次返回 `503`，成功 P99 为 48.875 ms。两个档位均无漏发，评论和点赞计数对账通过。早先使用默认 12 个槽的轮次在 800 操作/s 已出现拒绝。

本机原始报告保存于项目相邻的 `runtime/microservices-stage06/`。冷启动失败率和成功请求尾延迟供后续压测继续对照。
