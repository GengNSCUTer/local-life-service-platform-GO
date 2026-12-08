---
goal: '本地生活服务平台微服务升级改造'
version: '1.0'
date_created: '2026-12-07'
last_updated: '2026-12-08'
owner: 'hmdp-go 项目维护者'
status: 'In progress'
tags: [architecture, migration, go-zero, grpc]
---

# Introduction

![Status: In progress](https://img.shields.io/badge/status-In%20progress-yellow)

将本项目从 **Gin API + 通用 Worker** 渐进迁移到 **go-zero REST Gateway + zRPC/gRPC 领域服务 + 独立 Trade/Social Worker**。前期用 Docker Compose 和 etcd 学习部署与发现，后期拆分逻辑数据库、引入模拟支付，再迁移到 Kubernetes。保留现有客户端契约、秒杀库存一致性以及社交高并发读写能力。

| 项目 | 记录 |
| --- | --- |
| GitHub 仓库 | `GengNSCUTer/local-life-service-platform-GO` |
| 改造分支 | `refactor/microservices` |
| 阶段推送 | 每完成一个阶段，将该阶段的代码、文档和验收记录提交到 `refactor/microservices`，并推送一次到 GitHub。 |
| 单体对照基线 | `master` 的 `2f50fe126226eb76d51f15878e7bdc3a6257e50f`，已与 GitHub 核对 |
| 当前执行进度 | 10/10。阶段 10 已完成 Kubernetes 部署与本地发布验收。见[单体基线报告](baseline-microservices-1.md)、[接口与依赖清单](phase-01-microservices-inventory.md)、[阶段 02 联调记录](phase-02-go-zero-grpc.md)、[阶段 03 User / Gateway 联调](phase-03-user-gateway.md)、[阶段 04 Shop / etcd 联调](phase-04-shop-etcd.md)、[阶段 05 Trade 联调](phase-05-trade.md)、[阶段 06 Social 联调](phase-06-social.md)、[阶段 07 分库与资料投影](phase-07-domain-data.md)、[阶段 08 模拟支付](phase-08-simulated-payment.md)、[阶段 09 服务治理与性能](phase-09-performance.md)和[阶段 10 Kubernetes 验收](phase-10-kubernetes.md) |
| 工期 | 按下表逐阶段相加为 19–26 个学习与开发日，压测复测和停写演练单独计时 |

## 1. Requirements & Constraints

- **REQ-001**: 保持现有 HTTP 方法、路径、查询和请求字段、JSON `success/errorMsg/data`（保留 `omitempty` 行为）、分页与排序、状态码、`Retry-After`、访客 Cookie 和客户端可见错误语义。逐路由切换，以 `internal/app/app.go` 和各模块路由注册为准。
- **REQ-002**: 独立部署 Gateway、User RPC、Shop RPC、Trade RPC/Worker、Social RPC/Worker。Payment RPC 在阶段 08 新增，用于模拟支付。单仓单 `go.mod`，先拆进程，再拆逻辑库。
- **REQ-003**: 保留 MySQL/GORM、Redis/go-redis、Kafka/kafka-go、MinIO 以及既有 Prometheus 指标和 OpenTelemetry 埋点。用 go-zero REST、zRPC、goctl 和 YAML 配置替换入口、RPC、生成和配置装配。治理优先复用 go-zero 能力，业务背压和保护按既有语义迁移。
- **REQ-004**: 每次切换记录路由归属、写入进程、后台任务归属和回滚点。旧入口和新入口可以并行提供读取校验，每条写路径只由当前指定入口接收流量。秒杀和社交分别切换 Worker，保留其生产主题、消费组、持久化任务及已有位点。
- **SEC-001**: User 管理验证码、Token 签发和登出。Gateway 用受限 Redis 账号在本地复用会话校验和续期，沿用 `login:token:*` 和旧 Token。禁止透传客户端构造的内部身份 Metadata。RPC 入口校验调用方身份和方法权限，单机练习绑定回环地址，共享环境使用服务间 mTLS 和允许列表。日志排除完整 Token、手机号、验证码及凭据。
- **SEC-002**: 阶段 07 起按领域使用独立 DB 账号，迁移凭据与运行时凭据分离。Gateway 只访问会话与入口限流所需的 Redis Key，以及媒体上传所需的 MinIO。Worker 只访问所属领域的数据与主题。YAML 提交开发默认值和变量名，凭据从部署环境注入。
- **CON-001**: 交易域保留优惠券联动建活动、库存准备、Redis 预占与 Outbox、动态移库、数据库批量确认、取消补偿及库存对账。已就绪的秒杀请求只经过 Gateway 和 Trade RPC，认证完成后直接传用户 ID。
- **CON-002**: 社交域保留评论幂等与持锁优化、分桶计数、详情 L1/L2、热榜、持久化 Fanout、推拉结合、自适应 Feed、共享 Inbox/Proof、32 分片发布版本、回源限并发与预热工具。
- **GUD-001**: 新建 `app/` 和 `common/` 时继续使用现有 `internal/` 业务实现作为迁移起点。将 Gin Handler 提取为可传入 `context.Context` 的用例后再移动或替换装配，避免两套业务逻辑长期并行。`common/` 放鉴权协议、错误、事件和可观测基础设施。
- **PAT-001**: 各阶段依次完成原理学习、当期源码核查、细化改造任务、实现、提交审查、验收和源码复盘。先复用既有脚本和集成测试，再补 RPC 契约、进程切换或故障恢复新增的覆盖。

### 当前进程与数据耦合

| 现状 | 改造落点 |
| --- | --- |
| [`runAPI`](../internal/app/app.go) 组装全部 Gin 路由。[`openClients`](../internal/app/clients.go) 统一创建数据库、Redis 和 Kafka 等客户端。`cmd/all` 保留同进程模式。 | Gateway 只组装 HTTP、认证、媒体和 RPC Client。每个领域进程按自身数据依赖创建客户端、连接池、探针和诊断端口。阶段 02–06 保留旧进程给未迁移路由和回滚使用。 |
| [`startBackground`](../internal/app/worker.go) 同时启动社交 `RunWorkers`、秒杀 `RunWorkers`、秒杀 `RunMonitoring` 和 `RunStockInitialization`。现有就绪条件依赖两个 `RunWorkers` 的回调。 | 后三项归 Trade Worker，社交 `RunWorkers` 归 Social Worker。拆分时给旧 Worker 增加按领域启动的开关，就绪只等待其实际启用的依赖和任务。 |
| [`user/authenticate`](../internal/user/http.go) 与各域共享 Gin 上的身份上下文。店铺详情使用 `VisitorLogin`，社交公开查询部分使用 `OptionalLogin`。 | 优先提取 Redis 会话读写适配及 Gin 无关的身份模型。分别保留必登录、缺 Token 可匿名、店铺访客宽容三种行为。Gateway 负责访客 Cookie 和 HTTP 认证，Shop 负责 UV 统计；会话读取故障时保留店铺详情的现有降级行为。 |
| [`voucher.repository.create`](../internal/voucher/repository.go) 和 [`social.Service.publish`](../internal/social/blog.go) 在各自事务中读取 `tb_shop`。`voucher_seckill_links` 的外键实际连接两张交易域表。 | 增加内部 `Shop.Exists`，在写域打开事务前验证引用。Trade 先判定已成功的幂等重放和请求冲突，再校验新请求，事务内继续执行原子幂等仲裁。已就绪的抢券和订单 Worker 路径无 Shop 依赖。 |
| [`blogsQuery`](../internal/social/blog.go)、[`commonFollows`](../internal/social/follow.go) 和 [`likes`](../internal/social/http.go) 直接查 `tb_user`。`changeFollow` 在新增关注时校验 `tb_user`。 | 阶段 06 用 `User.Exists` 验证新增关注，解绑路径继续本地处理。列表按原排序和游标批量取候选，保留 `LEFT JOIN` 和 `INNER JOIN` 对缺资料的不同处理；后者过滤后补齐上限。阶段 07 改为 Social 本地投影。 |
| `migrations/001`–`024` 应用于同一逻辑库，`008_social.sql` 同时建社交表和 `shop_geo_versions`。现有 DDL 声明的这些外键都能落在各自领域内。 | 按表所有权拆迁移。`shop_geo_versions` 归 Shop，`voucher_seckill_links` 和库存初始化任务归 Trade；保留同域外键、索引、约束、锁顺序和新旧活动的库存布局。 |
| [`/media/images`](../internal/media/upload.go) 接受表单字段 `image` 并直接写 MinIO。运维命令与旧 API 共用 `cmd/api`。 | 初版将媒体上传保留在 Gateway，保持 multipart、5 MiB 图片上限、上传并发限制、对象 URL 和禁用行为。后续把秒杀准备/审计/补偿/移库命令归 Trade，把 Inbox 预热归 Social。 |

### 目标拓扑与运行归属

```mermaid
flowchart LR
    Client[现有客户端] --> Gateway[Gateway REST]
    Gateway --> User[User RPC]
    Gateway --> Shop[Shop RPC]
    Gateway --> Trade[Trade RPC]
    Gateway --> Social[Social RPC]
    Gateway --> MinIO[MinIO]
    Gateway --> Session[(User 会话 Redis)]
    User --> Session
    Trade <--> TradeWorker[Trade Worker 经 Redis Outbox]
    Social <--> SocialWorker[Social Worker 经 MySQL Outbox]
    TradeWorker <--> Kafka[Kafka]
    SocialWorker <--> Kafka
    User -->|资料事件经 Outbox| Kafka
    Payment[Payment RPC 阶段 08] <--> Kafka
    Gateway --> Payment
```

| 进程或领域 | MySQL 归属 | Redis / Kafka 归属 |
| --- | --- | --- |
| Gateway | 无 | 受限会话访问、现有验证码 IP 与秒杀用户入口限流。上传写 MinIO。 |
| User | `user_db` 的 `tb_user`，后续资料版本和 Outbox | `login:code:*`、`login:token:*`、`sign:*`。阶段 07 新发 `hmdp.user.profile-changed.v1`。 |
| Shop | `shop_db` 的 `tb_shop`、`tb_shop_type`、`shop_geo_versions` | `cache:shop:*`、`shop:geo:*`、`analytics:shop:uv:*` 等现有键。 |
| Trade RPC / Worker | `trade_db` 的 `tb_voucher`、`voucher_*`、`seckill_*` | 保留 `seckill:{orders:v2:…}:`、`seckill:{orders:v3:…}:` 等现有 Key 和槽位。保留 `hmdp.seckill.order.v1`、`hmdp.seckill.order.dlq.v1` 及当前消费组。 |
| Social RPC / Worker | `social_db` 的 `tb_blog`、`social_*`，后续用户资料投影 | 保留现有 `social:*`、通知 Redis 及 `hmdp.social.blog-published.v1` / `hmdp-social-notifications-v1`。阶段 07 新增用户投影消费组 `hmdp-social-user-profiles-v1`。 |
| Payment | 阶段 08 新建 `payment_db`，存模拟支付、退款、回调与 Outbox | 与 Trade 通过新增订单支付事件和各自消费组通信。Trade 保有订单和库存的写权限。 |

## 2. Implementation Steps

### Implementation Phase 1

- **GOAL-001**: 冻结可复现的单体对照并确定第一轮实施范围。预计 1 天。学习服务边界、单仓组织、调用图和数据所有权。

| Task | Description | Completed | Date |
|------|-------------|-----------|------|
| TASK-001 | 从 `master` 基线 SHA 创建并核对 GitHub 及本地的 `refactor/microservices`。 | ✅ | 2026-12-07 |
| TASK-002 | 在独立工作区检出基线提交，并在 `plan/baseline-microservices-1.md` 记录 `go test ./...`、`go test -race ./...`、`go vet ./...` 的结果和集成测试所需环境。固定硬件、Go/中间件版本、持久化、进程拓扑、数据集、客户端并发和冷/热状态，关联 TEST-001、TEST-004、TEST-005。历史结果与新实测分栏，失败档位也保留。 | ✅ | 2026-12-07 |
| TASK-003 | 根据本节依赖表复核各 `Register`、`startBackground`、`migrations/*.sql` 和 Key/Topic 常量。输出逐路由鉴权/状态码清单和逐表、Key、Topic、消费组清单，作为阶段 03–07 的输入。在临时基线副本验证 go-zero/goctl、protoc/Go 插件的可复现版本组合，并通过原项目与生成代码的共同构建和测试。阶段 02 的代码写入范围为 TASK-004–005。 | ✅ | 2026-12-07 |

### Implementation Phase 2

- **GOAL-002**: 完成独立可重现的 HTTP→zRPC→HTTP 响应。依赖 TASK-003。预计 1–2 天。学习 `.api`、Protobuf、生成代码、Handler/Logic/ServiceContext、连接、Metadata、Interceptor 与 Deadline。

| Task | Description | Completed | Date |
|------|-------------|-----------|------|
| TASK-004 | 添加 `app/gateway/api/gateway.api` 和 `app/user/rpc/user.proto`，由 `scripts/generate-microservices.sh` 使用固定工具版本生成代码。定义练习接口 `GET /internal/migration/ping` → `User.Ping` → `{"success":true,"data":{"message":"pong"}}`，用回环端口直连 RPC 并传递请求 ID 与截止时间。 | ✅ | 2026-12-08 |
| TASK-005 | 在 `tests/contract/gateway_test.go` 验证正常响应、RPC 不可达和取消传播；记录生成命令及二次生成差异检查。将练习路由限制在本地开发和测试配置。到阶段 03 接管首批正式 User 路由时移除练习路由。 | ✅ | 2026-12-08 |

### Implementation Phase 3

- **GOAL-003**: Gateway 接管 User 路由，其他客户端路由仍可用，多实例共享会话。依赖阶段 02。预计 2 天。学习网关、协议映射、可信身份与错误转换。

| Task | Description | Completed | Date |
|------|-------------|-----------|------|
| TASK-006 | 从 `internal/user/{http,redis,service,repository,sign}.go` 提取可由 Gin 和 User RPC 共用的用例。RPC 适配放在 `app/user/rpc/internal/`，会话访问放在 `common/auth/`。迁移发码、登录注册、个人资料、登录态、登出和签到。保留现有旧 Token 读法、Lua 原子续期、验证码冷却/尝试次数及签到时区。Gateway 先用受限 Redis 读取会话，传可信身份给后端；Logout 走 User 删除当前会话。 | ✅ | 2026-12-08 |
| TASK-007 | 在 Gateway 执行正式 User 路由的必登录校验，在代理到 Gin 的社交和店铺路由沿用可选登录和访客校验。由 `common/errors/` 负责 RPC→HTTP 映射。给尚未迁移的路由配置到旧 Gin API 的代理，保留原始 Authorization、查询、响应头及请求上下文，让旧入口执行其原有鉴权和限流。由 TEST-002 对照旧新契约，覆盖登出即时生效、旧 Token、可选身份、错误状态和跨实例登录。 | ✅ | 2026-12-08 |

### Implementation Phase 4

- **GOAL-004**: Gateway 无需重启即可发现新增或下线的 Shop 实例，店铺功能通过原有契约回归。依赖 TASK-007。预计 2 天。学习 etcd/Raft、租约、KeepAlive/Watch、客户端负载均衡、长连接与探针。

| Task | Description | Completed | Date |
|------|-------------|-----------|------|
| TASK-008 | 从 `internal/shop/{http,service,repository,geo,uv,breaker}.go` 迁移店铺分类、详情、维护、附近搜索和 UV。用 `app/shop/rpc/shop.proto` 定义 `Shop.Exists` 等内部能力。保留缓存失效、索引版本、重建和回源保护；在 Gateway 保持 `/shop` 路由、管理员语义和访客 Cookie。 | ✅ | 2026-12-08 |
| TASK-009 | 用新 Compose 配置 `deploy/docker/compose.microservices.yaml` 启动 etcd 和至少两个 Shop 实例，通过 zRPC 配置发现。复测单实例下线、恢复、未就绪、注册中断和全部不可用的响应；分别记录 etcd 暂停时已有连接与新实例注册的表现。 | ✅ | 2026-12-08 |

### Implementation Phase 5

- **GOAL-005**: 完整交易链进入 Trade RPC/Worker，已接单数据跨停机可恢复。依赖 `Shop.Exists` 和阶段 01 的交易对照。预计 2–3 天。学习库存事务边界、RPC/Kafka 分工、进程隔离、Offset 和幂等恢复。

| Task | Description | Completed | Date |
|------|-------------|-----------|------|
| TASK-010 | 从 `internal/{voucher,seckill}/` 提取交易用例到 `app/trade/rpc/` 的适配层。保持 `/voucher/*`、`/voucher-order/*`、订单 ID、受理 `202` 和背压表现。将查店铺限定为优惠券创建等维护路径，验证同一幂等键重放仍能返回已有结果。 | ✅ | 2026-12-08 |
| TASK-011 | 在 `app/trade/worker/` 接管秒杀 Relay、Consumer、库存初始化、补偿、移库恢复和监控。保留 Redis Outbox、Lua Key 哈希标签、V2/V3 布局、Kafka 分区内并行与连续 Offset 屏障、MySQL 分桶和批量事务。演练先停旧进程的交易任务，保留原消费组与数据，再启动新 Worker 和切路由。原入口可通过反向操作回滚。按 TEST-004 对账并测同负载的 P99、吞吐和积压。 | ✅ | 2026-12-08 |

### Implementation Phase 6

- **GOAL-006**: 交易和社交 Worker 独立发布或扩容，Feed、通知和评论结果通过对照。依赖 User 批量资料接口、`Shop.Exists` 和阶段 01 的社交对照。预计 2–3 天。学习跨服务查询、N+1、热点读写，以及请求与异步任务隔离。

| Task | Description | Completed | Date |
|------|-------------|-----------|------|
| TASK-012 | 在 `app/social/rpc/` 承接博客、点赞、评论、关注、Feed 与通知。给 `app/user/rpc/user.proto` 增加 `Exists`、`BatchGetPublicProfiles`，按基线清单保留 `LEFT JOIN` 与 `INNER JOIN` 的不同结果，SQL 事务结束后批量补齐公开资料；共同关注及点赞最近五人先过滤缺失资料，再完成分页或截断。复测详情 L1/L2、Feed/通知的下游 RPC 次数和开销。 | ✅ | 2026-12-08 |
| TASK-013 | `app/social/worker/` 接管 MySQL Outbox Relay、Kafka 消费、Fanout 任务、计数收敛、热榜刷新和清理。沿用租约、幂等和 Kafka 位点；核对推送与拉取、共享 Inbox/Proof、32 分片发布版本。迁移 Inbox 预热命令并通过 TEST-005 的正常、冷缓存和强制退出对照。 | ✅ | 2026-12-08 |
| TASK-014 | 在 Gateway 接管 `/media/images`，迁移 multipart 验证、MinIO 和上传限并发。确认所有业务路由已迁移后，在 Compose 发布配置移除旧入口代理，保留旧模式供基线和迁移回滚。 | ✅ | 2026-12-08 |

### Implementation Phase 7

- **GOAL-007**: 逻辑库与账号按领域隔离，用户资料投影支持补数、去重、乱序保护和重建。依赖阶段 03–06。预计 2–3 天。学习 Database per Service、CQRS、Transactional Outbox 和事件演进。

| Task | Description | Completed | Date |
|------|-------------|-----------|------|
| TASK-015 | 将迁移拆入 `migrations/{user,shop,trade,social}/`，保留旧迁移给基线进程。先验证空库安装，再用生产形态副本反复演练。按域停止写流量及后台写任务，备份后导入目标库，保留主键、自增值、库存桶、未完成任务与同域约束；核对行数、抽样字段和业务对账，再切 DSN 后恢复。旧库可用于新库开放写入前的回退；开放后回滚须先停写并同步差量、复核数据和任务水位。 | ✅ | 2026-12-08 |
| TASK-016 | User 在账号创建或资料变化的本地事务写事件及单调递增的资料版本，Relay 待 Kafka 确认后标记投递。事件按 `user_id` 分区，包含 `event_id`、`schema_version`、`profile_version`、`occurred_at` 和 `id/nickName/icon`。当前 `internal/user` 的 `Register` 未注册资料修改 API，先覆盖真实的账号创建路径；待业务新增资料修改入口时再接入对应事件。Social 按更大版本覆盖，投影提交后才提交消费位点。 | ✅ | 2026-12-08 |
| TASK-017 | 先启动投影消费并记录分区位点，再将带版本的 User 快照导入 Social，版本条件统一处理快照与实时事件。追平后切换热点读路径到本地投影。保留有界批量 RPC 用于过渡期差异抽查和回退。版本过旧或重复的事件不得覆盖较新资料；留存重建所需快照和消费位点。通过 TEST-006 的跨库授权校验及投影恢复用例。 | ✅ | 2026-12-08 |

### Implementation Phase 8

- **GOAL-008**: 新增模拟支付，支付、取消、退款和补偿在重复投递与中途重启后收敛。依赖 Trade 生命周期与 Outbox。预计 2–3 天。学习 2PC/3PC/TCC 的边界和 Saga 编排、状态机、幂等与对账。

| Task | Description | Completed | Date |
|------|-------------|-----------|------|
| TASK-018 | 新建 `app/payment/rpc/payment.proto`、`migrations/payment/`，在 Trade 增加独立支付状态。现有 `confirmed` 表示库存扣减和订单落库；沿用该订单含义。定义付款、退款、回调与订单状态转换，使用唯一支付单号、回调事件 ID 和唯一退款请求号。只处理模拟资金。 | ✅ | 2026-12-08 |
| TASK-019 | 由 Trade 订单状态转换协调 Saga，依赖本地事务、Outbox 和可重放事件发布支付请求/结果及退款结果。落单后才允许发起支付；取消和支付成功在 Trade 内用同一订单的条件更新判定胜负。取消先落定时将迟到的成功支付转为幂等退款，支付先落定时按已支付规则走退款。沿用交易库存补偿幂等与对账，覆盖 TEST-007 的重复、乱序、宕机和补偿。 | ✅ | 2026-12-08 |

### Implementation Phase 9

- **GOAL-009**: 可量化 RPC 开销、瓶颈和隔离效果，验证既有高并发能力。依赖阶段 05–08 和基线报告。预计 2–3 天。学习超时与取消、有限重试、熔断、限流、舱壁、链路追踪和性能诊断。

| Task | Description | Completed | Date |
|------|-------------|-----------|------|
| TASK-020 | 为各进程设置端到端 Deadline 与下游预算，重用 go-zero 的治理和现有业务级背压。只对明确可重放的调用启用有限重试，对提交、验证码和支付等写接口核对幂等策略。按服务分配 DB/Redis 池和并发预算，核对扩容后的总连接数。 | ✅ | 2026-12-08 |
| TASK-021 | 在 `common/observability/` 统一请求 ID、OTLP 上报及 HTTP、RPC、Kafka 上下文。用 `deploy/prometheus/` 迁移现有指标和告警，Grafana 展示按服务的延迟、错误、吞吐、Lag、Outbox 年龄、MySQL 等待和缓存回源，Jaeger 抽样核对完整链路。 | ✅ | 2026-12-08 |
| TASK-022 | 执行 TEST-003、TEST-004、TEST-005、TEST-008，量化 Gateway→RPC 时延、吞吐及资源增量。分别演练 User/Shop 下线、Social 过载、etcd 暂停、Kafka 积压、Worker 强制退出、MySQL 池耗尽。指标比较使用相同负载和成功口径，分别记录冷启和预热。 | ✅ | 2026-12-08 |

### Implementation Phase 10

- **GOAL-010**: 全量进程可在 Kubernetes 独立部署、扩容、滚动更新和回退。依赖阶段 09 的探针与容量报告。预计 3–4 天。学习镜像、Service/DNS/Ingress、探针、配置、滚动升级、HPA、KEDA、Helm 与 CI/CD。

| Task | Description | Completed | Date |
|------|-------------|-----------|------|
| TASK-023 | 在 `deploy/docker/` 多阶段构建各进程，在 `deploy/kubernetes/` 记录验证所用部署配置，由 `deploy/helm/hmdp/` 管理正式部署模板。配置 Deployment、Service、Ingress、ConfigMap、Secret、探针和 SIGTERM 排空。实际测试 DNS 解析、gRPC 长连接多副本分配及下线摘除后，记录 Kubernetes 环境采用的解析和负载均衡方案。 | ✅ | 2026-12-08 |
| TASK-024 | 为 API/RPC 配置 HPA，为 Kafka Consumer 配置 KEDA Lag 扩容。按实际 Kafka 分区数限制有效消费并行度，并测分区内并行度、MySQL 容量和连接预算。验证低负载回缩、积压恢复和 Worker 优雅终止。 | ✅ | 2026-12-08 |
| TASK-025 | 在 `.github/workflows/microservices.yml` 固定工具链，运行生成差异检查、`go test`、`go vet`、镜像构建与 Helm 校验；对批准的发布入口做镜像推送和滚动部署，记录镜像版本、数据库兼容窗口及回滚到上一版的方法。完成 TEST-009。 | ✅ | 2026-12-08 |

## 3. Alternatives

- **ALT-001**: 在 Kubernetes 直接验证原生 Service DNS 和支持多后端的 gRPC 解析/负载均衡。Compose 先用 etcd 完成服务发现学习，Kubernetes 根据实际连接分布和下线测试选择单一发现方案。
- **ALT-002**: 社交读侧短期用批量 RPC，长期用本地投影。RPC 负责渡过共享数据库拆分，投影负责 Feed、通知等读热点。阶段 06 和 07 各自复核排序、游标和缺失资料行为。
- **ALT-003**: 数据迁移使用同实例逻辑库和短停写窗口先做可重复演练。物理实例拆分或 CDC 在线迁移，取决于后续隔离目标、数据量和停写窗口实测。

## 4. Dependencies

- **DEP-001**: `go.mod` 和 `Dockerfile` 将当前 Go 基线设为 `1.27.1`。TASK-003 验证 go-zero/goctl `v1.11.0`、protoc `29.3`、`protoc-gen-go v1.36.12`、`protoc-gen-go-grpc v1.6.1` 可以共同构建。阶段 02 采用这组版本，依赖升级的差异见[工具链验证](baseline-microservices-1.md#go-工具链验证)。
- **DEP-002**: 首期复用 `compose.yaml`、`compose.apps.yaml`、`compose.kafka-ha.yaml` 和 `compose.media.yaml` 中的 MySQL、Redis/Sentinel、Kafka 和 MinIO。etcd 服务注册需要自己的持久卷和探针。已有 Redis Cluster 秒杀演练继续走原脚本及独立环境。
- **DEP-003**: Prometheus/Grafana、OpenTelemetry/Jaeger、Kubernetes/Helm、KEDA 与 GitHub Actions 分别在阶段 09–10 接入。运行时 Kafka Topic 和现有 Group ID 以源码常量及环境实际值为准。

## 5. Files

- **FILE-001**: 现有装配入口 `cmd/{api,worker,all}/main.go`、`internal/app/{app,router,clients,worker,diagnostics}.go`、`internal/config/config.go`。保留历史入口，用于合约对照、回滚演练和未迁移模块。
- **FILE-002**: `internal/{user,shop,voucher,seckill,social,media}/` 是业务实现和对应测试的迁移起点。`internal/platform/{httpx,observe,traffic}/` 提供兼容行为和已有指标。
- **FILE-003**: 新建 `app/gateway/api/`、`app/{user,shop,trade,social,payment}/rpc/`、`app/{trade,social}/worker/`。各进程保留自己的 `internal/` 与 `etc/`。新增 `common/{auth,errors,events,observability}/` 并限定公共职责。
- **FILE-004**: 保留旧库的 `migrations/*.sql`，新增 `migrations/{user,shop,trade,social,payment}/`。保留独立的回滚、备份和迁移对账流程。
- **FILE-005**: `scripts/` 继续承载复现与联调，`tests/contract/` 承载新增的 HTTP/RPC 兼容用例；`plan/baseline-microservices-1.md` 记录对照条件和实测。部署文件归 `deploy/{docker,prometheus,kubernetes,helm}/` 和 `.github/workflows/`。

## 6. Testing

- **TEST-001**: 在基线提交和每阶段运行 `go test ./...`、`go vet ./...`，涉及共享状态、并行消费或 Worker 时加跑 `go test -race ./...`。查清依赖存储的跳过测试，用隔离环境运行相关集成脚本。记录命令、版本及实际结果。
- **TEST-002**: 在旧 API 和 Gateway 跑同一套请求，核对 HTTP 状态码、JSON、空值、省略字段、Header、分页、匿名访问和鉴权。覆盖原始 Token / Bearer、Redis 故障、两实例登录/登出、同一个账号连签、店铺访客降级、媒体上传及关停期间就绪响应。
- **TEST-003**: 验证一轮 HTTP→RPC 元数据往返、超时/取消传播、错误码还原、客户端伪造身份无效、调用方受限，以及多实例上下线不用重启 Gateway。
- **TEST-004**: 复用 `scripts/million-orders.sh`、`scripts/order-profile.sh`、`scripts/stage7-local.sh orders`、`scripts/seckill-sub-shard-scenarios.sh`、`scripts/order-lifecycle-smoke.sh`、`scripts/seckill-compensation-smoke.sh`、`scripts/kafka-backlog-smoke.sh`。覆盖百万提交、持续容量、4/8 子分片、移库、重复消息和进程中断。对照 HTTP 受理、最终订单/资格、Redis 买家与库存、MySQL 库存、Outbox/Lag 和取消补偿。历史持续负载参考 2,000 笔/秒 × 30 分钟，比较受理 P99、确认 P99 和停发后排空时间。
- **TEST-005**: 复用 `scripts/stage7-local.sh social-hot` 和 `scripts/social-capacity.sh`，执行热点评论、百万粉丝推拉、Feed/通知读写及混压。预热主场景沿用 360 社交操作/秒 + 5 真实秒杀/秒 × 15 分钟，失败加漏发不超过 0.1%，订单、库存、评论/点赞计数和页面对账一致，Fanout 与 Kafka 最终排空。90 秒冷启动单列成功率、拒绝及成功 P99；历史纯冷启动超过同一失败线，记录改善或回归。评论至少复测历史 800 操作/秒通过档及 1,600 操作/秒的饱和对照。
- **TEST-006**: 用各域运行账号读写自身库并验证无法查询其他域业务表。导入完整性核对通过。模拟资料快照和实时 Kafka 重叠、重复事件、倒序版本、提交投影后进程退出，最终版本与 User 一致，Feed 热路径可用。
- **TEST-007**: 模拟支付回调重复、支付成功与订单取消并发、Outbox 生产中断、退款临时失败和消费者重启。最终每个付款、退款、取消及库存补偿各按其幂等键最多生效一次，状态和模拟资金流水可对账。
- **TEST-008**: 同机/同数据/同持久化与冷暖条件下，记录 HTTP p50/p95/p99、RPC p99、成功吞吐、错误和漏发、MySQL 等待、Redis P99、Kafka Lag、队首年龄、排空时长及进程资源。先在 TASK-002 记录基线重复测量的自然波动，再为新增开销给出预算。正确性验收为硬条件，压测差异按实际环境及成功率解释。
- **TEST-009**: 用 Helm 校验和部署演练验证所有入口、探针、日志和指标；测试 HPA/KEDA 触发及回缩、滚动更新期间请求与消息续接、故障恢复及回退到上一镜像版本。

## 7. Risks & Assumptions

- **RISK-001**: 网关和业务双重重试会放大热点请求。以入口 Deadline 限定端到端预算，按接口幂等性在单一层决定是否重试，追踪真实调用次数。
- **RISK-002**: Kafka 消费组、Redis 哈希标签或库存布局在进程切换时变化会破坏恢复。迁移前导出原组位点、分区、积压、活动布局和额度对账；相同持久化协议下停旧启新，再验证重放与重复处理。
- **RISK-003**: 新增 Pod 会放大 MySQL 总连接与冷回源。为所有进程分配总连接预算，压测冷启动与滚动替换，社交预热和限并发继续保留。
- **RISK-004**: 店铺校验从本地事务移到 RPC 后有检查与提交之间的时差。迁移采用当前店铺生命周期，后续引入删除时要补跨域引用生命周期。逐接口区分无效引用、依赖不可用和幂等重放。
- **RISK-005**: 移除用户表 JOIN 时可能改变过滤、排序、分页和缺失资料行为，或把热点压力转移到 User。先跑阶段 06 的有限批量方案，阶段 07 以投影恢复本地查询，必要时保留与原 SQL 一致的关联过滤。
- **ASSUMPTION-001**: 初期共用基础设施，领域独立逻辑库与凭据在阶段 07 启用。当前主机短档实测、历史高负载记录和复现命令均归 `plan/baseline-microservices-1.md`。
- **ASSUMPTION-002**: `/media/images` 由 Gateway 托管是本计划的首版部署选择。Payment 为新增的模拟业务，Kubernetes 为最后一段交付，两者均在核心域迁移之后。预计工期是学习和开发估算，验收仍以结果为准。

## 8. Related Specifications / Further Reading

- 现有架构：[项目总览](../docs/15-project-overview.md)、[API 与 Worker](../docs/13-split-api-worker.md)、[认证](../docs/07-user-authentication.md)、[店铺与缓存](../docs/08-shop-and-cache.md)、[优惠券与订单](../docs/09-voucher-and-order.md)。
- 交易实测：[治理与故障演练](../docs/21-seckill-governance.md)、[秒杀收尾与持续容量](../docs/29-seckill-closeout.md)、[单券 Redis 子分片](../docs/30-seckill-redis-sub-shards.md)。
- 社交实测：[通知分发](../docs/20-social-notification-fanout.md)、[社交高并发](../docs/22-social-hot-workloads.md)、[Inbox 与评论混压](../docs/32-social-inbox-and-comment-load.md)、[最新基线提交的复测](../docs/33-social-inbox-closeout.md)。
- 框架与部署：[go-zero](https://go-zero.dev/)、[gRPC Deadline](https://grpc.io/docs/guides/deadlines/)、[Kubernetes Service](https://kubernetes.io/docs/concepts/services-networking/service/)、[KEDA Kafka Scaler](https://keda.sh/docs/latest/scalers/apache-kafka/)。
