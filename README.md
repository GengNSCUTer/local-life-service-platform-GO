# 本地生活服务平台 · Go

平台支持验证码登录、店铺检索、抢券下单、支付退款、到店核销、探店社交和商家经营分析。微服务由 go-zero Gateway 接入，User、Shop、Trade、Social 和 Payment 分域处理业务，使用 MySQL、Redis 和 Kafka。

可以先离线体验商家工作台，或启动共享库 Gin 服务验证基础业务。完整支付、核销、公开资料维护和店主看板走 [Gateway 与分库服务](docs/architecture.md#运行方式)。

## 离线体验商家工作台

以下命令都从仓库根目录执行，使用 Go 1.27.1。首次构建需要下载 Go 依赖，已缓存依赖时可断网运行。无需数据库、服务或模型密钥。

```bash
mkdir -p runtime
go run ./cmd/merchant-brief -html runtime/merchant-demo.html
```

用现代浏览器打开 `runtime/merchant-demo.html`，确认标有“合成数据演示”。问“过去三天店里一共净收了多少钱？”，再问“其中哪天最多？”，应看到合计 5,405.00 元、6 月 13 日最高。未生成文件时先查看终端报错和输出目录权限。

## 本地快速启动

使用 Bash、Docker Compose v2（支持 `--wait`）和 curl。在没有导出其他项目数据库、缓存或消息队列配置的新终端运行。下例使用 [.env.example](.env.example) 的本机开发默认值，无需复制或执行 `.env`，示例口令仅适用于隔离开发环境。请确认 `hmdp-demo` 项目名与端口未被占用。

```bash
docker compose --env-file .env.example -p hmdp-demo up -d --wait
```

**仅首次安装空库**，等待容器健康后执行下列迁移。已有库先[核对版本并备份](docs/data.md#共享库初始化与升级)，只补缺失文件。遇到 SQL 报错请停下核对，避免整批重跑。

```bash
(
  set -e
  for migration in migrations/[0-9][0-9][0-9]_*.sql; do
    docker compose --env-file .env.example -p hmdp-demo exec -T mysql \
      sh -c 'MYSQL_PWD="$MYSQL_PASSWORD" mysql -u "$MYSQL_USER" "$MYSQL_DATABASE"' < "$migration"
  done
)
```

迁移成功后执行 `go run ./cmd/all`。另开终端验证就绪状态。

```bash
curl -fsS http://127.0.0.1:8080/health/ready
```

预期 HTTP 200，`data.checks` 中 `mysql`、`redis`、`kafka` 均为 `up`。连接失败先看应用启动日志，依赖未就绪运行 `docker compose --env-file .env.example -p hmdp-demo ps`。登录测试需另启[本地验证码日志](docs/architecture.md#用户与店铺接口)。按 Ctrl+C 停止应用，再执行 `docker compose --env-file .env.example -p hmdp-demo down` 停止依赖并保留数据卷。

## 主题导航

| 想做什么 | 从这里开始 |
| --- | --- |
| 找 HTTP 路由、RPC 调用和服务配置 | [架构与开发](docs/architecture.md) |
| 测试登录、签到和店铺检索 | [用户与店铺接口](docs/architecture.md#用户与店铺接口) |
| 在商家工作台连续提问、比较八日指标、试算券价和导出 CSV | [单店经营分析](docs/architecture.md#单店经营分析) |
| 导入上海餐饮门店，验证附近搜索和分页 | [上海餐饮门店公开样本](docs/data.md#上海餐饮门店公开样本) |
| 用叮咚买菜公开样本离线查询销量、缺货与折扣 | [叮咚买菜公开数据离线问答](docs/architecture.md#叮咚买菜公开数据离线问答) |
| 排查抢券、库存、取消与补偿 | [秒杀与订单](docs/orders.md) |
| 处理付款、回调、退款和渠道对账 | [支付与账务](docs/payments.md) |
| 理解 Feed、消息中心和社交写入 | [社交读写](docs/social.md) |
| 拆库、同步公开资料、修复异常 | [数据迁移与资料同步](docs/data.md) |
| 查看容量、失败率和验收缺口 | [性能与验收](docs/performance.md#本轮结论) |
| 部署微服务或回滚 | [Kubernetes 手册](deploy/kubernetes/README.md) |
| 跟进交易性能、到店履约与商家增长 | [开发计划](plan/feature-merchant-growth-1.md) |
