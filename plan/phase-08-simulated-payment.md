# 阶段 08 · 模拟支付与退款 Saga

Trade 的订单状态继续使用 `pending`、`confirmed`、`cancelled`。`confirmed` 表示订单已落库且库存扣减完成。独立的 `paymentStatus` 表示支付进度，金额取下单时关联优惠券的 `pay_value`，在发起支付时固化为整数最小货币单位。每个订单分配一笔模拟付款，每笔付款至多全额退款一次。

| 触发条件 | Trade | Payment |
| --- | --- | --- |
| 已确认订单首次发起支付 | 同一事务写 `trade_payments`、`paymentStatus=pending` 和付款请求 | 消费请求，创建付款单 |
| 模拟成功回调 | 消费成功事件，已确认订单变为 `paid` | 原子写回调 ID、扣款流水和结果 Outbox |
| 取消先于支付结果 | 按原取消流程恢复库存，迟到的付款成功事件将支付状态推进为 `refunding` 并发退款请求 | 消费退款请求并全额退款 |
| 支付结果先于取消 | 同一事务将支付状态推进为 `refunding`、写退款请求并取消订单，沿用原 MySQL 与 Redis 库存补偿 | 消费退款请求并全额退款 |
| 退款成功 | 已取消订单的 `paymentStatus` 变为 `refunded` | 同一事务写退款流水、更新付款单并写结果 Outbox |

取消与支付结果锁定同一条订单记录，并按订单状态及当前支付状态进行条件更新。取消时同步恢复 MySQL 库存，Redis 补偿继续使用既有的订单补偿记录和 Lua 幂等处理。取消后等待迟到回调期间，未扣款的付款单仍显示 `pending`。回调事件 ID 在 Payment 库全局唯一，模拟流水按付款单和资金动作唯一，退款请求号固定为 `refund-<paymentId>`。补偿可跟随已取消订单独立重试。

## 启动与联调

1. 在阶段 07 的 Trade 库依次执行 `migrations/trade/026_simulated_payment.sql` 和 `migrations/trade/027_payment_outbox.sql`。创建 `hmdp_payment` 并执行 `migrations/payment/` 下的 SQL。Payment RPC 和 Worker 使用该库的专用 `MYSQL_*` 环境及 CRUD 账号，Trade 进程继续使用自己的库和账号。
2. 创建 Kafka 主题 `hmdp.trade.payment-command.v1` 和 `hmdp.payment.trade-result.v1`。两域分别发布命令和结果，都以 `order_id` 为分区键。消费组分别为 `hmdp-payment-commands-v1` 和 `hmdp-trade-payment-results-v1`。Worker 在 Kafka 确认后标记 Outbox，在业务事务提交后提交消费位点。退款命令在 Payment 中持久化，等待对应付款创建、扣款成功且扣款事件发布后再应用，进程重启后继续处理。已有 Payment 库需先执行 `003_deferred_refunds.sql`。短暂的退款失败保留未提交位点并重试。进程重启从已提交位点续跑，重复投递由相同的付款、退款和状态条件收敛。
3. 将 `TRADE_SIMULATED_PAYMENT=true` 分别配置给 Trade RPC 和 Worker，再启动 `app/payment/worker` 和 `app/payment/rpc`。Payment RPC 仅绑定本机，在 dev/test 模式下使用独立的 `HMDP_PAYMENT_RPC_CALLER_TOKEN`。默认地址为 `127.0.0.1:18087`。使用生成的客户端调用 Payment，或将 `app/payment/rpc/payment.proto` 作为 `grpcurl` 的本地描述文件。
4. 买家通过 Gateway 调用 `POST /voucher-order/:id/payment`，获取 `paymentId`、金额和状态。再次发起返回同一付款单。等待 Payment `GetPayment` 返回后，模拟方填写 `payment_id` 和唯一 `event_id` 调用 `Capture`，gRPC metadata 中携带 `x-hmdp-caller-token`。买家可从 `GET /voucher-order/:id` 读取 `paymentStatus`。原取消入口 `POST /voucher-order/:id/cancel` 同时用于已付款订单，退款结果通过订单查询查看。

暂停新付款时，可在 Trade RPC 上关闭 `TRADE_SIMULATED_PAYMENT`，保留 Trade Worker 的配置和 Payment 两个进程。检查两域 Outbox、分区消费位点、`payment_ledger` 与 `seckill_order_resolutions` 后再停止 Worker。在已有 `pending` 付款可能继续收到成功回调时保留 Saga 处理路径。

## 验收复现

```bash
MYSQL_BIN_DIR=/path/to/mysql/bin REDIS_BIN_DIR=/path/to/redis/bin KAFKA_BIN_DIR=/path/to/kafka/bin \
  scripts/stage7-local.sh payment
```

TEST-007 使用独立的 Trade 和 Payment 库、真实 Gateway 与 RPC、独立 Worker，并校验两个运行账号都无法读取对方的表。覆盖订单落库前的付款拒绝、凭据和所有权校验、重复回调、支付先成功与取消先落定、并发支付与取消、Outbox 积压恢复、临时退款失败和消费者重新启动。使用库存审计与资金流水核对最终状态。

2026 年 12 月 8 日，TEST-007 连续通过两轮。验收记录有 4 笔模拟扣款、3 笔全额退款和 3 条完成的库存补偿，净收款 1,234 最小货币单位。两域 Outbox 排空，重放后两组 Kafka 消费位点均追平。MySQL 与 Redis 各剩 3 件库存，保留 1 笔已付款订单。阶段 05 的旧入口与 Trade Worker 切换、订单取消及回退回归通过。
