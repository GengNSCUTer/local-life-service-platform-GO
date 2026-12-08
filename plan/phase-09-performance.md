# 阶段 09 · 服务治理与性能验收

## 请求预算与隔离

Gateway 按路由保留 go-zero 的入口超时，默认 7 秒，交易路由 11 秒，旧 HTTP 代理 10 秒。RPC client 的预算受上游 Deadline 和本地超时共同约束。默认 Gateway 至 User、Shop 分别为 3 秒，Social 为 3.5 秒，Trade 为 7.5 秒。Social 到 User 的资料批量查询为 600 毫秒。Trade 与 Social 到 Shop 的存在性查询为 1 秒。RPC 回退预算为 2 秒。go-zero 的客户端熔断按下游方法隔离，Shop 保留缓存回源熔断，Social 保留写入并发槽及通知冷查询限额。

只有 Trade 和 Social 调用的 `Shop.Exists`、`User.Exists` 与 `User.BatchGetPublicProfiles` 允许对 `Unavailable` 补发一次。补发共用原 Deadline，仅在剩余时间大于 75 毫秒时等待 15 毫秒后尝试。秒杀提交、验证码、登录、付款与取消均按目标方法调用一次。Redis 预占与订单唯一键、验证码冷却与原子消费、支付单唯一键及 Saga Outbox 继续约束客户端主动重发。

| 进程 | MySQL 连接上限 | Redis 主连接池上限 |
| --- | ---: | ---: |
| Gateway | 0 | 32 |
| User RPC、Shop RPC | 各 20 | 各 32 |
| Trade RPC、Social RPC | 各 20 | 各 32 |
| Trade Worker、Social Worker | 各 20 | 各 32 |
| Payment RPC、Payment Worker、User Worker | 各 20 | 0 |

User 和 Shop 在 YAML 中使用 `MySQL.MaxOpenConns`，Redis 客户端用 `PoolSize` 和 `PoolTimeout`。独立 Worker、Trade RPC 与 Social RPC 使用各自环境中的 `MYSQL_MAX_OPEN_CONNS`、`REDIS_POOL_SIZE` 和 `REDIS_POOL_TIMEOUT`，Redis 等待默认 300 毫秒。Redis Cluster 上限按节点计算，通知专用 Redis 单独计池。Redis 默认独立 pipeline 池最多再占 10 条连接。配置变更后用 `go_sql_max_open_connections`、`go_sql_open_connections` 和 `hmdp_redis_pool_connections` 核对运行值。

表中各服务和 Worker 各部署一份时最多配置 180 条 MySQL 应用连接和 224 条 Redis 主池连接。计入各自默认 pipeline 池后，单节点 Redis 配置上界为 294 条，Sentinel、管理员、监控和集群各节点的连接另计。扩一个 Gateway 增加最多 42 条 Redis 连接，扩一个默认配置的 RPC 或 Worker 增加相应的 20 条 MySQL 连接。实测混压按下文的连接预算执行。

## 指标和链路

每个进程的 `OBSERVABILITY_ADDR` 绑定独立回环地址。按 [Prometheus 目标配置](../deploy/prometheus/prometheus.microservices.yml) 分配端口，Prometheus 与 Grafana 使用同一主机网络，Grafana provisioning 和 dashboard 文件分别挂载到 `/etc/grafana/provisioning` 和 `/var/lib/grafana/dashboards`。本地排查需要 pprof 时设置 `PPROF_ENABLED=true`。

- HTTP 延迟按方法、路由模板、状态码汇总，RPC 直方图区分客户端、服务端和 gRPC 状态。指标不带用户、请求或订单 ID 维度。
- SQL 连接等待使用 `go_sql_wait_count_total`、`go_sql_wait_duration_seconds_total`。Redis 延迟区分逻辑连接池、命令或 pipeline，以及是否报错。
- 交易 Worker 沿用各分区 Kafka Lag、预占年龄和 Redis Outbox 指标。Social 额外暴露 MySQL Outbox 最老事件年龄，可查看缓存回源、写入拒绝与 Fanout 状态。Grafana 也展示分服务的成功吞吐、进程 CPU 和 RSS。
- 使用 `TRACE_OTLP_ENDPOINT=http://127.0.0.1:4318/v1/traces` 和 `TRACE_SAMPLE_RATIO` 上报。Gateway 生成 `X-Request-ID`，RPC 使用受信元数据转发，Kafka 使用 W3C `traceparent` 延续被采样的秒杀、支付和 User 资料事件。RPC Span 记录状态码，保留既有敏感接口的请求和响应日志限制。

## 复现

依赖版本、分支与数据生成方式沿用[阶段 01 基线](baseline-microservices-1.md)和[阶段 06 混压命令](phase-06-social.md)。`scripts/observability-stage9.py report <运行目录>` 从差分快照计算成功类直方图的分位数桶上界，并给出 RPC、HTTP、Redis、MySQL 等待和进程资源。`SOCIAL_HOT_RPC=1` 时记录 Gateway 与各运行 RPC 的指标。

```bash
scripts/user-gateway-smoke.sh
SOCIAL_HOT_RPC=1 SOCIAL_HOT_WORKLOAD=smoke SOCIAL_HOT_BLOGS=5000 \
  SOCIAL_HOT_COMMENTS=1000 SOCIAL_HOT_FAULTS=1 SOCIAL_DETAIL_L1=true \
  STAGE09_FAULTS=1 STAGE09_SHOP_CONNECTIONS=1 scripts/stage7-local.sh social-hot
```

加上 `STAGE09_JAEGER_URL`、`TRACE_OTLP_ENDPOINT` 和 `TRACE_SAMPLE_RATIO=0`，故障脚本会用单条带采样位的 Trace 请求贯穿秒杀并校验父子关系及请求 ID。

## TEST-008 比较口径

固定同一台 Xeon Silver 4214R 主机、系统卷、Go 和中间件版本、数据生成、MySQL 每次提交同步及 Redis AOF `always`。社交混压使用 100 万博客、10 万评论、9,000 篇近期帖子、两路发压和 1,200 个读者。微服务以两个 Gateway 搭配两台 Social RPC，Trade、Shop、User 和对应 Worker 单独运行。短档对照的压测路径保留批量 User RPC，便于观察跨进程开销。按进程分别采样连接、等待、CPU 与 RSS。客户端成功 P99 和服务端 Prometheus 分位桶分别记录。

预热主档保持失败与漏发合计不超过 `0.1%`，同时要求订单、库存、计数、抽样页面与异步水位一致。两轮短档的单体波动用于判断增量。生产前的对照观察线沿用阶段 06 长档余量，预热 Feed P99 150 ms、通知 P99 275 ms，秒杀受理 P99 75 ms。冷启单独记录，并与阶段 01 和阶段 06 的冷启结果比较。

## 故障演练与冷启动

| 场景 | 实测 |
| --- | --- |
| User 停机 | `/user/2` 用约 1.1 ms 返回 503，Gateway 会话读取和 Shop 分类继续返回 200。User 恢复后同一 Gateway 继续调用。 |
| etcd 暂停、Shop 停机 | etcd 暂停期间已有 Shop 连接继续返回 200。Shop 停机约 1.1 ms 返回 503，User 继续返回 200。Shop 重新注册后请求恢复。 |
| Shop MySQL 连接池耗尽 | 单连接被锁定表占用后，两条详情请求分别用 504 ms、503 ms 返回 503。Go SQL 指标记录一次队列等待约 385 ms。故障期间 User 资料查询返回 200。 |
| Kafka、Social Worker 中断 | Kafka 停机发帖后 Outbox 中有持久化待投递记录。恢复 Kafka 后强制退出持有 Fanout 租约的 Worker。随后重启，Fanout 和 Outbox 排空，抽样通知齐全。 |
| 评论饱和 | 800/s 档 9,600 次全成，P99 41.593 ms。1,600/s 档成功 19,185/19,200，15 次返回 503，成功 P99 46.737 ms。两档均无漏发，计数对账通过。 |

90 秒纯冷启动成功 31,597/32,400，无客户端漏发，803 次失败均为通知 `503`，占 2.478%。阶段 01 同类 NVMe 档为 2.340%，阶段 06 为 2.620%。本次成功 Feed P99 为 103.425–128.860 ms，通知为 1,674.004–1,688.019 ms。450 笔秒杀均受理及确认，库存、计数、抽样页面及 Fanout 对账通过。冷启仍超出 0.1% 观察线。

使用 Jaeger API 验证了同一 Trace 的 7 个父子 Span。链路依次经过 Gateway、Trade 客户端、Trade 服务端、Redis 预占、Kafka 发布、Kafka 消费和 MySQL 落单。各 Span 的请求 ID 与 HTTP 响应一致。Prometheus 配置和规则通过 `promtool`，Grafana 实际加载 12 个面板，通过数据源代理查询到 18 条 Gateway RPC 序列。

## 交易与百万粉丝复测

- NVMe `500/s × 30s` 秒杀共发出、受理并确认 15,000 笔，HTTP P95/P99 为 3/3 ms，无漏发、错误或拒绝。Kafka Lag 峰值 6，Redis Outbox 峰值 7，约在停发 10 秒后采样排空。逐笔订单 ID、领取资格、库存及 Kafka 位点通过对账。阶段 01 旧版同档的两轮 P99 为 10/12 ms，磁盘分配和 MySQL 争用条件见原报告。
- 100 万粉丝推拉两档均完成对账。拉模式首 200 次通知 P99 为 11.192 ms，Redis `ZADD` 增量为 4。推模式 P99 为 46.633 ms，`ZADD` 增量为 1,000,006，热门帖拆成 64 个任务。两档排空采样分别为 13 秒和 25 秒。

## 90 秒预热对照

| 入口 | 社交成功 / 计划 | Feed 成功 P99 | 通知成功 P99 | 评论成功 P99 | 秒杀受理 P99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 单体，第 1 轮 | 32,400 / 32,400 | 18.346–19.729 ms | 70.845–83.107 ms | 25.972 ms | 12.12 ms |
| 单体，第 2 轮 | 32,400 / 32,400 | 19.958–20.841 ms | 79.298–86.547 ms | 35.311 ms | 21.95 ms |
| Gateway + RPC | 32,400 / 32,400 | 20.163–21.291 ms | 78.597–90.026 ms | 28.859 ms | 12.15 ms |

三轮社交成功吞吐均为 360/s，秒杀均受理并确认 450 笔。微服务 Feed P99 上界比本次单体最高值增加 0.450 ms，通知增加 3.479 ms。主 Gateway 的成功 Feed HTTP P50/P95/P99 桶上界为 25/25/25 ms，主单体 API 为 10/25/25 ms。Gateway 的 Feed、通知和秒杀提交 RPC P99 桶上界分别为 25、100 和 10 ms，Social 调用 User 批量资料为 2.5 ms。Gateway、Social 与 Trade 的主 Redis 成功命令 P99 桶上界均为 5 ms。各微服务 SQL 池在短档记录的等待均为零。

应用进程 CPU 用量由单体的 147.52–152.05 核秒升至 232.00 核秒，结束 RSS 合计由约 130 MiB 升至约 560 MiB。统计包含两套入口、业务 RPC 和独立 Worker 的所有 Go 进程。微服务 SQL 池配置上限共 200 条，单体为 96 条。容量与扩容需计入常驻实例的成本。

首轮 15 分钟混压与部分功能联调重叠，客户端漏发 1,772 次（0.547%），收到的请求全部成功。Feed P99 为 191.238–195.332 ms，通知为 477.850–513.892 ms。4,500 笔秒杀均确认，所有业务对账通过。该轮数据保留作为故障及环境对照，重新串行运行 15 分钟主档。

## 15 分钟预热主档复测

串行复测启动 `SOCIAL_PROFILE_PROJECTION=true`，用阶段 07 的本地资料投影为同一批数据提供 Feed 等读取。在临时测试库中从已有用户导入投影，线上启用流程见[阶段 07 操作手册](phase-07-domain-data.md)。发压期间未观测到 Social 对 User 的批量资料 RPC。

社交成功 **323,842/324,000**，约 **359.82 次/秒**。客户端漏发 149 次，通知返回 503 共 9 次，合计 **0.049%**，通过 0.1% 验收门槛。4,500 笔秒杀均受理并确认，受理 P99 为 71.74 ms，900 笔确认采样的 P99 为 365.91 ms。库存、领取资格、互动计数和两套 Gateway 的八组 Feed/通知抽样均通过。最终 Social Outbox、失败或未完成 Fanout、Trade Kafka Lag 与库存补偿待办均为零。

成功 Feed P99 为 158.950–166.946 ms，通知为 300.305–346.942 ms，均高于本阶段的预热时延观察线。主 Gateway 的 Feed、通知和秒杀提交 RPC 成功 P99 桶上界分别为 250、500、50 ms。30 秒采样中 Social Outbox 峰值为 5 条，Fanout 待处理峰值为 3 条。各 SQL 池等待为零，应用进程 CPU 用量为 2,042.93 核秒，结束 RSS 合计约 592 MiB。对照数据与复测报告归档在项目相邻的 `runtime/microservices-stage09/`。
