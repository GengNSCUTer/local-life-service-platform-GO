# 阶段 02 · go-zero REST 与 zRPC 联调

本页保留阶段 02 的实现和验收记录。当前 User 路由及启动方式见[阶段 03 联调](phase-03-user-gateway.md)。

在仓库根目录打开两个终端，分别启动 User RPC 和 Gateway。两个进程使用同一个 `go.mod`，通过回环地址直连。练习接口无需启动 MySQL、Redis、Kafka 或 etcd。

```bash
# 终端 1
go run ./app/user/rpc -f app/user/rpc/etc/user.yaml
```

```bash
# 终端 2
go run ./app/gateway/api -f app/gateway/api/etc/gateway-api.yaml
curl -i http://127.0.0.1:18888/internal/migration/ping
```

成功返回 `200`，HTTP 响应头带 `X-Request-ID`。同一个 ID 会出现在 User RPC 的 `user ping` 日志中。

```json
{"success":true,"data":{"message":"pong"}}
```

## 从源码追一次调用

```mermaid
sequenceDiagram
    participant HTTP as HTTP 客户端
    participant Gateway as Gateway Handler 与 Logic
    participant Client as zRPC Client
    participant User as User gRPC Server
    HTTP->>Gateway: GET /internal/migration/ping
    Gateway->>Client: Ping(ctx, request) 与请求 ID
    Client->>User: Protobuf 消息、Metadata 与 Deadline
    User->>User: 拦截器把请求 ID 写入日志上下文
    User-->>Client: PingResponse(message=pong)
    Client-->>Gateway: 返回响应或 gRPC 状态码
    Gateway-->>HTTP: HTTP 状态、JSON 与 X-Request-ID
```

1. `.api` 定义公开给本机客户端的路径、方法和 JSON 形状。goctl 生成 REST 路由和响应类型。`gateway.go` 加载 YAML、创建 REST Server，并注册生成路由。见 `app/gateway/api/gateway.api`、`app/gateway/api/gateway.go`。
2. Handler 接收 HTTP 的 `Context`，生成请求 ID 并处理 HTTP 响应。Logic 从 `ServiceContext` 获取 User 客户端，用请求上下文透传取消并附带 `x-request-id`。`ServiceContext` 在进程启动时创建一条共享 gRPC 客户端连接。见 `app/gateway/api/internal/handler/pinghandler.go`、`app/gateway/api/internal/logic/pinglogic.go`、`app/gateway/api/internal/svc/servicecontext.go`。
3. `.proto` 定义包 `hmdp.user.v1` 下的 `User.Ping`、请求和响应。Protobuf 插件生成消息编解码及 gRPC Stub，goctl 生成 zRPC Client 和服务端转接。字段号作为后续扩展的兼容标识。见 `app/user/rpc/user.proto`、`app/user/rpc/internal/server/userserver.go`。
4. User 的一元拦截器读取 Metadata，将请求 ID 放入日志上下文，随后调用 `PingLogic` 返回 `pong`。请求 ID 由 Gateway 生成，HTTP 来的 `X-Request-ID` 和身份字段均按本练习的契约忽略。见 `app/user/rpc/user.go`、`app/user/rpc/internal/logic/pinglogic.go`。

默认 HTTP、zRPC Client、RPC Server 的超时配置分别为 2000、1000、1500 ms。客户端调用使用 HTTP 的请求上下文，zRPC 在该上下文之下约束单次 RPC。RPC 超时映射 `504`，连接不可用映射 `503`，其他 RPC 错误映射 `500`。客户端断开时后端上下文会取消。测试替身只用于稳定触发错误和观察取消。两端配置只接受本地开发或测试模式，默认使用 `127.0.0.1:18888` 和 `127.0.0.1:18081`。阶段 03 接管正式 User 路由时移除练习路由注册。

## 生成与验证

按[阶段 01 工具链记录](baseline-microservices-1.md#go-工具链验证)安装 Go `1.27.1`、goctl `1.11.0`、protoc `29.3`、`protoc-gen-go v1.36.12`、`protoc-gen-go-grpc v1.6.1`，将工具放到 `PATH`。

```bash
scripts/generate-microservices.sh
scripts/generate-microservices.sh --check
go test -count=1 -v ./tests/contract
go test -count=1 ./...
go test -race -count=1 ./...
go vet ./...
```

生成脚本在临时目录运行，并只同步列出的六个生成文件。手写入口、Handler、Logic、ServiceContext 和 YAML 可以直接改。`--check` 比较生成文件与工作树，适合在变更契约后核对。新增方法若还需要新的 Handler 或 Logic，可从临时输出复制骨架，再补实现。

契约用例启动真实 Gateway 和真实 User RPC 验证 `pong` 及日志关联，并使用一个可控 gRPC 服务验证不可用 `503`、内部错误 `500`、Deadline `504` 与主动取消。见 `tests/contract/gateway_test.go`。

## 依赖升级对照

根模块现已引入 go-zero `v1.11.0`。`go mod tidy` 后保留了阶段 01 查到的 MySQL Driver、Prometheus、OpenTelemetry、gRPC 和 Protobuf 版本升级。使用原 Gin API 和原 Worker 跑短档，测量这一组依赖变化对已有路径的表现。阶段 01 的对照条件和历史结果见[单体基线报告](baseline-microservices-1.md)。

2026 年 12 月 8 日完成默认 YAML 双进程联调、五个契约子用例、生成后 `--check`、全量单元测试、竞态检测及 `go vet`。以下短档继续走原 Gin 与 Worker 入口。秒杀及社交通知的隔离集成测试也通过。

| 场景 | 阶段 01 | 阶段 02 |
| --- | --- | --- |
| 机械盘秒杀 `500@30` | 两轮各受理并确认 15,000 笔。HTTP P99 10、12 ms，停发后约 40 s 排空。 | 受理并确认 15,000 笔，逐活动库存及 Kafka 位点对账通过。HTTP P99 11 ms，停发后约 60 s 排空。 |
| NVMe 预热混压 90 s | 社交 32,400 次全部成功，450 笔秒杀全部确认。通知 P99 73.198–84.531 ms。 | 社交 32,400 次全部成功，450 笔秒杀全部确认。通知 P99 74.486–87.745 ms。计数、页面、Outbox 和 Fanout 对账通过。 |

阶段 02 的秒杀确认 P99 桶上界为 64 s，阶段 01 两轮分别为 32 s 和 48 s。单次短档只能记录这一轮差异，归因需要在同一时段重复测试。原始日志在项目相邻的 `runtime/microservices-stage02/`。
