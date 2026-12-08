# 阶段 04 · Shop RPC 与 etcd 服务发现

Gateway 接管店铺的七条 HTTP 路由。店铺分类、详情、按类型和名称查询保留原响应。按类型同时支持原 GEO 查询，维护接口和 UV 查询仍要求管理员。阶段 05 的 Trade 可通过 `Shop.Exists` 单独查询店铺是否存在。见 [Gateway 路由](../app/gateway/api/gateway.api)和 [Shop RPC 合约](../app/shop/rpc/shop.proto)。

```mermaid
flowchart LR
    Client[客户端] --> Gateway[Gateway]
    Gateway -->|会话读取| Redis[(Redis)]
    Gateway -->|订阅 hmdp.shop.rpc| Etcd[(etcd)]
    Shop1[Shop RPC 18082] -->|注册及续租| Etcd
    Shop2[Shop RPC 18083] -->|注册及续租| Etcd
    Gateway -->|gRPC| Shop1 & Shop2
    Shop1 & Shop2 --> Redis & MySQL[(MySQL)]
```

- Shop 和旧 Gin 共用店铺用例与 MySQL、Redis 数据。继续使用原详情缓存、分类缓存、GEO 版本索引和回源保护。写入后复用原缓存失效，详情按 `hmdp_visitor` 或登录身份统计 UTC+8 每日 UV。访客会话读取超时时，详情可以继续返回，跳过当次 UV 记录。见 [店铺用例](../internal/shop/service.go)、[GEO](../internal/shop/geo.go)和 [UV](../internal/shop/uv.go)。
- Shop 先检查 MySQL 和 Redis 连接，再经 zRPC 向 etcd 注册监听地址。服务端使用租约和 KeepAlive 维护注册，正常关停时主动撤销注册。Gateway 的 zRPC 客户端订阅实例变化，从可用的 gRPC 连接中用 go-zero 的 P2C/EWMA 选择实例，请求直接发到 Shop。`NonBlock` 让 Gateway 可先启动，实例随后上线即可接单。
- Gateway 用受限 Redis 账号读取登录身份，管理员请求在 Gateway 和 Shop 都会核对身份。RPC 仅在开发与测试模式监听 IPv4 回环地址，调用方凭据沿用 `HMDP_USER_RPC_CALLER_TOKEN`。Compose 采用 Linux host 网络，共用主机回环地址和现有数据库端口。etcd 单节点用于本机联调，故障演练覆盖注册与连接恢复。

## 本机启动

从仓库根目录执行。先准备已应用迁移的 MySQL 和 Redis，并启动旧 Gin 与 User RPC。沿用阶段 03 的共享凭据和 Redis ACL 配置。已有 `hmdp-gateway` 账号需用原密码重新执行 ACL 设置，当前规则为 `login:token:*` 增加了 `HGET`，用于详情的短时会话读取。当前默认 Gateway 配置会订阅 `127.0.0.1:2379`。交易路由的独立启动与回滚见[阶段 05](phase-05-trade.md#启动和切换)。见 [阶段 03 启动与 ACL](phase-03-user-gateway.md#本机启动)。

```bash
export SHOP_ADMIN_USER_ID=0  # 维护联调时改为管理员 ID，Gin、Gateway、Shop 使用同一个值
mkdir -p bin
CGO_ENABLED=0 go build -trimpath -o bin/shop-rpc ./app/shop/rpc
docker compose -p hmdp-microservices -f deploy/docker/compose.microservices.yaml up -d
go run ./app/gateway/api -f app/gateway/api/etc/gateway-api.yaml
```

在另一终端确认服务注册和 HTTP 响应。默认 MySQL 与 Redis 地址为 `127.0.0.1:23306` 和 `127.0.0.1:26379`。端口冲突时可用 `HMDP_ETCD_PORT`、`HMDP_ETCD_PEER_PORT`、`HMDP_SHOP_RPC_PORT_1`、`HMDP_SHOP_RPC_PORT_2` 设置端口。若改了 `HMDP_ETCD_PORT`，同时更新 Gateway YAML 的 `ShopRPC.Etcd.Hosts` 和下面诊断命令中的端口。镜像仓库受限时可用 `HMDP_ETCD_IMAGE` 和 `HMDP_SHOP_RUNTIME_IMAGE` 指定同版本的可访问镜像。见 [Compose 配置](../deploy/docker/compose.microservices.yaml)。

```bash
docker compose -p hmdp-microservices -f deploy/docker/compose.microservices.yaml exec etcd \
  etcdctl --endpoints=http://127.0.0.1:2379 get hmdp.shop.rpc/ --prefix
curl -i http://127.0.0.1:18888/shop-type/list
```

## 验收与回滚

2026 年 12 月 8 日，使用独立 MySQL、Redis、etcd `3.6.14` 和真实 Gateway、Shop、Gin 执行联调。Compose 演练使用由校验过的 etcd 官方发布二进制构建的同版本镜像，以及从镜像源获取的 Alpine 镜像。

| 场景 | 实测结果 |
| --- | --- |
| Gin 和 Gateway 接口对照 | 详情、分类、名称查询、类型分页、GEO、空列表和 `404` 契约匹配。维护接口验证 `401`、`403`、新建和更新后缓存失效。匿名 Cookie、登录 UV、受限 Redis ACL 和 `Shop.Exists` 通过。 |
| Shop 启动时 MySQL 不可用 | 进程退出，etcd 中没有对应实例。 |
| 已建立 RPC 连接时暂停 etcd | 当前实例仍能返回 `200`。新 Shop 等待 etcd，恢复后完成注册。 |
| Compose 启动两台 Shop 后停掉首台 | Gateway 无需重启，剩余实例返回 `200`。 |
| 两台都下线后恢复一台 | 所有实例下线时返回 `503`，恢复一台后同一 Gateway 再次返回 `200`。 |

复测脚本要求本机提供 `mysqld`、`redis-server`、`etcd` 与 Go。还可以在 Compose 中依次 `stop shop-1`、`stop shop-2`、`start shop-1`，每步查询实例和 `/shop-type/list`。见 [联调代码](../tests/contract/shop_test.go)。

```bash
export MYSQL_BIN_DIR=/path/to/mysql/bin
export REDIS_BIN_DIR=/path/to/redis/bin
export ETCD_BIN_DIR=/path/to/etcd-release
scripts/user-gateway-smoke.sh
scripts/generate-microservices.sh --check
go test -count=1 ./...
go test -race -count=1 ./...
go vet ./...
```

需要回滚时，从 Gateway 的配置副本移除 `ShopRPC`，用该副本重启 Gateway，店铺路由随即恢复由旧 Gin 处理。两种入口使用同一个管理员配置和存储，已写入的店铺和 UV 可继续读取。
