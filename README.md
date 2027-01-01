# 本地生活服务平台 · Go

平台支持验证码登录、店铺检索、抢券下单、支付退款和探店社交。微服务入口是 go-zero Gateway，业务由 User、Shop、Trade、Social 和 Payment 五个领域负责。开发时也可以用共享库启动 Gin API 和 Worker，验证基础业务。

| 想做什么 | 从这里开始 |
| --- | --- |
| 找 HTTP 路由、RPC 调用和服务配置 | [架构与开发](docs/architecture.md) |
| 在商家工作台连续提问、比较八日指标、试算券价和导出 CSV | [单店经营分析](docs/architecture.md#单店经营分析) |
| 导入上海餐饮门店，验证附近搜索和分页 | [上海餐饮门店公开样本](docs/data.md#上海餐饮门店公开样本) |
| 用叮咚买菜公开样本离线查询销量、缺货与折扣 | [叮咚买菜公开数据离线问答](docs/architecture.md#叮咚买菜公开数据离线问答) |
| 排查抢券、库存、取消与补偿 | [秒杀与订单](docs/orders.md) |
| 处理付款、回调、退款和渠道对账 | [支付与账务](docs/payments.md) |
| 理解 Feed、消息中心和社交写入 | [社交读写](docs/social.md) |
| 拆库、同步公开资料、修复异常 | [数据迁移与资料同步](docs/data.md) |
| 查看容量、失败率和验收缺口 | [性能与验收](docs/performance.md) |
| 部署微服务或回滚 | [Kubernetes 手册](deploy/kubernetes/README.md) |
| 跟进交易性能、到店履约与商家增长 | [开发计划](plan/feature-merchant-growth-1.md) |

## 本地快速启动

在仓库根目录使用 Go 1.27.1 和 Docker Compose。下面启动共享库开发环境。完整支付和公开资料修改使用微服务环境。

```bash
test -f .env || cp .env.example .env
set -a
. ./.env
set +a
docker compose up -d --wait
```

首次启动时，在空库执行以下迁移。已有库只补尚未执行的文件。领域子目录供分库部署使用。

```bash
(
  set -e
  for migration in migrations/[0-9][0-9][0-9]_*.sql; do
    docker compose exec -T mysql sh -c 'MYSQL_PWD="$MYSQL_PASSWORD" mysql -u "$MYSQL_USER" "$MYSQL_DATABASE"' < "$migration"
  done
)
```

迁移成功后运行 `AUTH_DEV_LOG_CODES=true go run ./cmd/all`。在另一个终端验证就绪状态，读取开发日志中的验证码完成登录。

```bash
curl -fsS http://127.0.0.1:8080/health/ready
base=http://127.0.0.1:8080
phone=13800000001
curl -i -X POST "$base/user/code?phone=$phone"
read -r -p '验证码: ' code
curl -i -H 'Content-Type: application/json' \
  -d "{\"phone\":\"$phone\",\"code\":\"$code\"}" "$base/user/login"
read -r -s -p '复制响应 data 中的 Token: ' token
printf '\n'
curl -i -H "Authorization: Bearer $token" "$base/user/me"
```

按 Ctrl+C 停止应用，运行 `docker compose down` 停止依赖并保留数据卷。开发配置见 [.env.example](.env.example)。文档更新约定见 [AGENTS.md](AGENTS.md)。
