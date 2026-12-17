# 服务边界与开发验证

从 [HTTP 合约](../app/gateway/api/gateway.api) 找到路由，再按 Handler、RPC Logic、领域用例的顺序阅读。Gateway 校验 Redis 会话，把本人 ID 放进受信的 RPC 元数据。对外接口可使用 Bearer Token。本人资料由 User 实时读取，旧会话中的昵称可能已经过期。

| 领域 | 同步请求 | 后台任务 |
| --- | --- | --- |
| [User](../internal/user) | 验证码原子消费、登录、签到、公开资料 | 投递资料变更 |
| [Shop](../internal/shop) | 分类、详情、GEO 检索、店铺维护、每日 UV | 写入后失效缓存并维护 GEO 版本 |
| [Trade](../internal/seckill) | 创建券时校验店铺，预占、查单、取消、发起付款 | 确认订单、库存补偿、处理支付结果 |
| [Social](../internal/social) | 发帖校验店铺，关注校验用户，读取 Feed 和[消息中心](social.md) | 消费资料、分发 Feed 与互动消息、更新计数和榜单 |
| [Payment](../internal/payment) | 内部支付与退款 RPC，独立渠道回调 | 渠道查单、关单、退款和交易结果投递 |

## 运行方式

共享库启动见 [快速启动](../README.md)。分进程时分别运行 `go run ./cmd/api` 和 `go run ./cmd/worker`，确保两端加载同一份环境。API 默认监听 8080，Worker 健康端口为 8081。

微服务开发配置见 [Gateway YAML](../app/gateway/api/etc/gateway-api.yaml)。Gateway 监听 18888，直连 User 18081、Trade 18084 和 Social 18086，通过本机 etcd 2379 订阅 Shop。集群按 [Helm 模板](../deploy/helm/hmdp/templates) 使用服务 DNS。分库前先阅读 [数据切换步骤](data.md)。

隔离开发实例可按下面的示例配置 Gateway 会话权限。ACL 命令会重置同名用户。RPC 和 Gateway 使用同一个调用凭据。

```bash
export HMDP_USER_RPC_CALLER_TOKEN="$(openssl rand -hex 32)"
export HMDP_GATEWAY_REDIS_PASSWORD="$(openssl rand -hex 24)"
REDISCLI_AUTH="$REDIS_PASSWORD" redis-cli -p 26379 ACL SETUSER hmdp-gateway reset on \
  ">$HMDP_GATEWAY_REDIS_PASSWORD" '+hello' '+client|setinfo' '+ping' \
  '(~login:token:* +eval +evalsha +hget +hmget +pttl +pexpire)' \
  '(~traffic:limit:auth_code_ip:* +eval +evalsha +get +incr +ttl +expire)'
```

## 生成与验证

生成器版本由 [生成脚本](../scripts/generate-microservices.sh) 校验。修改 API 或 proto 后运行脚本生成代码，再执行以下检查。

```bash
bash scripts/generate-microservices.sh --check
go test ./...
go vet ./...
```

隔离联调使用 Bash、Python 3、JDK 和本机安装的中间件。将 MYSQL_BIN_DIR、REDIS_BIN_DIR、KAFKA_BIN_DIR、ETCD_BIN_DIR 指向各自包含可执行文件的目录。脚本打印临时结果目录，成功时退出码为 0。

```bash
scripts/user-gateway-smoke.sh
scripts/stage7-local.sh microservices-db
SOCIAL_HOT_RPC=1 SOCIAL_HOT_WORKLOAD=smoke SOCIAL_HOT_BLOGS=5000 SOCIAL_HOT_COMMENTS=1000 scripts/stage7-local.sh social-hot
```

## 请求预算与隔离

Gateway 按路由保留 go-zero 的入口超时，默认 7 秒，交易路由 11 秒，旧 HTTP 代理 10 秒。RPC client 的预算受上游 Deadline 和本地超时共同约束。默认 Gateway 至 User、Shop 分别为 3 秒，Social 为 3.5 秒，Trade 为 7.5 秒。Social 到 User 的资料批量查询为 600 毫秒。Trade 与 Social 到 Shop 的存在性查询为 1 秒。RPC 回退预算为 2 秒。go-zero 的客户端熔断按下游方法隔离，Shop 保留缓存回源熔断，Social 保留写入并发槽，消息列表按收件人分页查询。

只有 Trade 和 Social 调用的 `Shop.Exists`、`User.Exists` 与 `User.BatchGetPublicProfiles` 允许对 `Unavailable` 补发一次。补发共用原 Deadline，仅在剩余时间大于 75 毫秒时等待 15 毫秒后尝试。秒杀提交、验证码、登录、付款与取消均按目标方法调用一次。Redis 预占与订单唯一键、验证码冷却与原子消费、支付单唯一键及 Saga Outbox 继续约束客户端主动重发。

## 指标和链路

每个进程的 `OBSERVABILITY_ADDR` 绑定独立回环地址。按 [Prometheus 目标配置](../deploy/prometheus/prometheus.microservices.yml) 分配端口，Prometheus 与 Grafana 使用同一主机网络，Grafana provisioning 和 dashboard 文件分别挂载到 `/etc/grafana/provisioning` 和 `/var/lib/grafana/dashboards`。本地排查需要 pprof 时设置 `PPROF_ENABLED=true`。

- HTTP 延迟按方法、路由模板、状态码汇总，RPC 直方图区分客户端、服务端和 gRPC 状态。指标不带用户、请求或订单 ID 维度。
- SQL 连接等待使用 `go_sql_wait_count_total`、`go_sql_wait_duration_seconds_total`。Redis 延迟区分逻辑连接池、命令或 pipeline，以及是否报错。
- 交易 Worker 沿用各分区 Kafka Lag、预占年龄和 Redis Outbox 指标。Social 暴露博客 Outbox 最老事件年龄、Feed 回源、写入拒绝与 Fanout 状态。消息积压另查消息 Outbox 和 Kafka 消费组。Grafana 也展示分服务的成功吞吐、进程 CPU 和 RSS。
- 使用 `TRACE_OTLP_ENDPOINT=http://127.0.0.1:4318/v1/traces` 和 `TRACE_SAMPLE_RATIO` 上报。Gateway 生成 `X-Request-ID`，RPC 使用受信元数据转发，Kafka 使用 W3C `traceparent` 延续被采样的秒杀、支付和 User 资料事件。RPC Span 记录状态码，保留既有敏感接口的请求和响应日志限制。
