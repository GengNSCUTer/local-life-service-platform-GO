# 阶段 03 · User RPC 与 API Gateway

阶段 03 中，Gateway 接管发码、登录、当前用户、公开资料、登出、签到和连续签到七条路由。店铺、社交、交易、图片上传及旧探针继续通过 Gateway 访问 Gin。阶段 02 的练习路由已移除。店铺路由的后续切换和复测见[阶段 04 联调记录](phase-04-shop-etcd.md)。

## 调用与数据边界

```mermaid
flowchart LR
    Browser[客户端] --> Gateway[go-zero Gateway]
    Gateway -->|会话续期与发码 IP 配额| Redis[(共享 Redis)]
    Gateway -->|用户 RPC 与可信身份| User[User RPC]
    Gateway -->|其余路由| Gin[旧 Gin API]
    User --> Redis
    User --> MySQL[(共享 MySQL)]
    Gin --> Redis
    Gin --> MySQL
```

- Gateway 直接用 Redis 查验原始 Token 或 Bearer Token。`/user/me` 读取同一份会话资料，继续返回 `Cache-Control: no-store`。接近续期阈值的受管会话用原 Lua 更新 TTL。旧会话可跨进程使用。见 [session.go](../common/auth/session.go)、[userhandler.go](../app/gateway/api/internal/handler/userhandler.go)。
- User RPC 复用现有 `internal/user` 业务用例与 GORM 仓储。Redis Token 签发和删除、验证码消费、UTC+8 签到按原规则执行。Gateway 使用独立 Redis ACL 账号，仅可读会话、续期和修改发码限流计数。新版登出通过 User RPC 删除同一个会话 Key。见 [User RPC 逻辑](../app/user/rpc/internal/logic/userlogic.go)、[原 User 用例](../internal/user/service.go)。
- Gateway 从已验证的会话建立 RPC Metadata，RPC 入口校验双方共享的调用凭据和方法权限，再使用用户 ID。开发与测试模式监听回环地址。局部调用凭据从环境注入，共享部署的服务间 mTLS 随后续部署引入。见 [User RPC 拦截器](../app/user/rpc/user.go)、[HTTP 错误映射](../common/errors/http.go)。
- 未迁移路由由 Gin 执行原鉴权。社交可选登录在缺 Token 时匿名，失效 Token 返回 `401`。店铺访客路径采用 25 ms 会话探测，Redis 故障时仍按旧逻辑处理店铺详情。代理保留原 `Authorization`、请求体、查询、来自 Gin 的 Cookie、响应状态和重定向。见 [Gateway 代理](../app/gateway/api/gateway.go)、[Gin 鉴权](../internal/user/http.go)。

## 本机启动

先按 [README](../README.md) 准备 MySQL、Redis 并应用迁移，启动旧 Gin API。以下命令都在仓库根目录运行。默认 YAML 指向本机 MySQL `23306`、Redis `26379` 和旧 Gin `8080`。用 Redis 管理账号连接本机测试实例，为 Gateway 创建受限账号。多进程开发沿用同一个调用凭据和 Gateway Redis 密码。

```bash
export HMDP_USER_RPC_CALLER_TOKEN="$(openssl rand -hex 32)"
export HMDP_GATEWAY_REDIS_PASSWORD="$(openssl rand -hex 24)"
REDISCLI_AUTH="$REDIS_PASSWORD" redis-cli -p 26379 ACL SETUSER hmdp-gateway reset on \
  ">$HMDP_GATEWAY_REDIS_PASSWORD" '+hello' '+client|setinfo' '+ping' \
  '(~login:token:* +eval +evalsha +hget +hmget +pttl +pexpire)' \
  '(~traffic:limit:auth_code_ip:* +eval +evalsha +get +incr +ttl +expire)'
```

当前 Gateway 默认启用 Shop 服务发现。单独复测阶段 03 时，在 Gateway 配置副本移除 `ShopRPC`。默认配置中的 `MYSQL_PASSWORD`、`REDIS_PASSWORD` 由现有开发环境提供。使用 Sentinel 时，在 `Redis` 或 `StoreRedis` 填入 `MasterName`、`SentinelAddrs` 及所需认证信息，各 Gateway 使用相同的 Redis ACL。若需手工验证发码，在隔离实例的 User YAML 中配置 `DevCodes: true`，从验证码 Key 取值完成登录。User RPC 关闭含凭据的报文日志。由部署环境持久化或同步各 Redis 节点的 ACL。

```bash
# 终端 1
# 沿用同一组环境变量
go run ./app/user/rpc -f app/user/rpc/etc/user.yaml
```

```bash
# 终端 2
# 沿用同一组环境变量
go run ./app/gateway/api -f app/gateway/api/etc/gateway-api.yaml
curl -i http://127.0.0.1:18888/user/me
curl -i http://127.0.0.1:18888/health/ready
```

## 验收与回滚

从当前分支用隔离 MySQL 和 Redis 复测。脚本启动一个 User RPC、两台 Gateway 和一个真实 Gin，覆盖验证码冷却、发码 IP 限流、错误验证码、注册登录、跨入口资料一致、老 Token 和续期、重复签到、跨实例登出、伪造身份拒绝、Redis 和 User RPC 不可用以及敏感字段日志检查。代理验证包含店铺、社交、图片存储禁用路径、访客 Cookie、旧探针、404、405 和重定向。

```bash
export MYSQL_BIN_DIR=/path/to/mysql/bin
export REDIS_BIN_DIR=/path/to/redis/bin
scripts/user-gateway-smoke.sh
scripts/generate-microservices.sh --check
go test -count=1 ./...
go test -race -count=1 ./...
go vet ./...
```

2026 年 12 月 8 日，隔离进程联调、生成文件一致性检查、全量单元测试、竞态检测和 `go vet` 均通过。该轮使用独立 MySQL、单节点 Redis 与受限账号，代理媒体用例核对了存储禁用的响应。

在本机切换时，客户端入口指向 Gateway 的 `18888`，旧 Gin 作为 Gateway 的上游。回滚只需恢复旧入口，沿用同一 Redis 和 MySQL，现有 Token 与签到数据可继续使用。
