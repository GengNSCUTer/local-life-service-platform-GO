# 秒杀与订单恢复

```mermaid
flowchart LR
    Client[客户端] --> Gateway[Gateway]
    Gateway -->|会话| Redis[(Redis)]
    Gateway --> Trade[Trade RPC]
    Trade -->|新建优惠券| Shop[Shop RPC]
    Trade -->|Lua 预扣和 Outbox| Redis
    Trade -->|优惠券和订单查询及取消| MySQL[(MySQL)]
    Redis -->|Outbox| Worker[Trade Worker]
    Worker -->|发布及消费| Kafka[(Kafka)]
    Worker -->|确认与补偿事务| MySQL
    Worker -->|补偿与关闭预占| Redis
```

创建优惠券时，Trade 用 Shop.Exists 校验店铺。携带相同幂等键重试会先查已有创建记录。抢券接口返回 HTTP 202 后保留订单 ID，通过 `GET /voucher-order/:id` 查询。重复抢券会收到 409 和原订单 ID。

Redis Lua 原子校验购买资格、扣库存并写入 Outbox。Relay 发到 Kafka，Consumer 在分区内并行处理，只提交连续完成的位点。MySQL 用领取资格唯一约束和库存桶条件扣减防重。确认后再清除预占。取消按原库存桶恢复，待同步记录由 Worker 重试。

`SECKILL_PENDING_TIMEOUT` 处理尚未确认的预占。`confirmed` 表示订单已落库，付款期限由 [支付流程](payments.md) 管理。

## 按待确认年龄保护已受理订单

`SECKILL_MAX_PENDING_AGE` 默认为 `0s`。启用后，Lua 先处理重复提交、活动状态和库存，再用超时索引的最早分数估算最老待确认订单的年龄。达到阈值后，新请求得到 `503` 和 `Retry-After: 1`，本次请求没有预占库存。重复请求仍能获得原订单 ID。Kafka 已收到但 Redis 尚未清理的事件仍留在超时索引中，因此 Outbox 已清空时也能触发保护。在旧的共享槽配置下，阈值作用于共享队列。使用分片时，同一分片的活动共享阈值。

API 和 Worker 应使用相同的 `SECKILL_PENDING_TIMEOUT`。建议在队列排空后再调整该超时参数，年龄阈值应明显低于它。领取过期任务会移动超时分数，因此 `hmdp_seckill_shard_pending_age_seconds` 是估算值。结合 `hmdp_seckill_shard_queue_sample_up` 和采样时间判断观测是否有效。瞬间涌入的订单刚入队时年龄还小，配置 `SECKILL_PENDING_LIMIT` 可以同时限制它们。短期确认速率用于运维观测，入口依据固定阈值进行判断。

```promql
sum(rate(hmdp_seckill_order_age_seconds_count{milestone="accepted_to_confirmed"}[1m]))
```

## 路由、库存与恢复

管理员创建秒杀券时可传 `redisSubShards: 4` 或 `8`。功能要求 `SECKILL_REDIS_SUBSHARDS_ENABLED=true` 和 `SECKILL_REDIS_CLUSTER_ADDRS`，库存至少等于分片数。省略字段沿用原布局。CLI `prepare-seckill` 使用 `-redis-sub-shards` 选择布局。券的布局和整券预热状态持久化在 MySQL。

总库存除以片数，余数从第一片开始每片加一。用户 ID 的 8 字节大端编码经 SHA-256 计算，取前 8 字节作为大端整数，再对片数取模。同一个用户的每次请求都指向同一片。16 个 V3 逻辑队列由 `{orders:v3:01}` 至 `{orders:v3:16}` 路由，券内片序号从 `voucher_id % 16` 起连续映射。这些逻辑片由实际 Cluster 槽位的 Master 承载。`V3-<两位路由号>-<26 字符随机串>` 与旧 V2 订单共用现有的 32 字符列。

每次预占脚本将该片的库存、购买资格、载荷、Outbox 和超时索引一起更新。预热任务先补齐各片，确认后才标记整券可售。重复执行预热保留既有库存。订单取消和超时按原片返还，补偿前检查该片买家及配额，Kafka 重放沿用 MySQL 订单 ID 和领取资格的唯一约束。库存差异无法根据订单和配额确定时进入人工核对。审计提供 `redisSubShards` 明细。Prometheus 队列标签 17–32 对应 V3 路由 01–16，按实际队列分别应用现有背压配置。

## 固定用户路由下的配额调拨

迁移至 `019_seckill_redis_rebalance.sql` 后，同步更新 API 和 Worker。设置 `SECKILL_REDIS_REBALANCE=true` 为随后创建的 V3 活动启用调拨。活动在 MySQL 中保存开关，已创建的活动按持久化设置运行。要求 Redis Cluster 的应用连接能执行 `INFO`。开启调拨的活动需要保留 MySQL 调拨流水和 Redis 同槽调拨标记，供重放和对账使用。

用户继续从原片预占。原片缺货时 Lua 记录短时补货需求，HTTP 返回 `503` 和 `Retry-After: 1`。Worker 每 500 ms 扫描需求，从近期未请求补货的片转移未预占库存。小于等于 16 张时可一次转完，较大批次转移可用库存的一半，每批最多 1,024 张。Worker 确认 MySQL 库存与各片可售库存归零且无在途调拨后，写入短时售罄标记，使请求返回 `409`。

MySQL 每张券最多保存一个在途调拨。Worker 先扣调出片的库存和配额，再给调入片增加相同数量。两个 Lua 分别记录同槽幂等标记。Redis 切主后先暂停旧配额接单。Worker 校验复制链路、配额净额、最近流水标记和买家数量后恢复。有在途调拨、配额异常、流水标记缺失或复制链路无法匹配时继续暂停，`audit-seckill` 可查看 `redis_stock_transfer_in_flight` 或 `redis_quota_fenced`。取消仍退回原片，补偿使用该片当前配额。运行中的活动发生无法核实的回滚或槽迁移时，需要人工核对受影响活动。Redis 使用异步复制，已受理的预占仍受持久化和复制策略影响，MySQL 唯一资格与条件扣减保护最终确认。

## 库存对账

```bash
go run ./cmd/api audit-seckill -voucher-id 9610
```

命令会输出 JSON 并保存该活动的最新对账结果。后台每分钟按活动 ID 排序分批检查，每批最多 20 个活动，`SECKILL_AUDIT_INTERVAL` 可以调整间隔。对账读两次 Redis，把中间那次 MySQL 查询放在同一个 SQL 语句中。两次 Redis 读数不同就记录 `blocked`，等待后续采样。

| 状态 | 当前处理 |
| --- | --- |
| `consistent` | MySQL 剩余库存加确认订单数等于总库存，Redis 剩余库存加买家占用数也等于总库存。Redis 买家包含已确认订单以及仍有占用的预占 |
| `repairable` | 计数通过检查，MySQL 有待同步的取消记录。已有补偿 Worker 按订单重试 Redis，成功后标记 `redis_synced` |
| `manual_review` | 库存、买家占用、购买资格或活动时间有差异，保留读数供定位 |
| `blocked` | Redis 暂不可用，或采样期间 Redis 读数变化。MySQL 不可用时通过日志和采样时间戳定位 |

计数对账是跨存储抽样，逐笔核对仍需要订单和 Redis 记录。它不能靠数量确认某个买家的身份，也无法重建已经丢失的预占。人工复核可按日志中的 `voucher_id` 查最新记录，再查看 `seckill_order_resolutions`、`seckill_dead_letters` 和 `seckill_reservation_anomalies`。历史差异可从日志追查，`seckill_inventory_audits` 每券保留一条最新结果。

```sql
SELECT voucher_id, status, detail, checked_at, mysql_remaining, redis_remaining, redis_buyers
FROM seckill_inventory_audits
WHERE status IN ('manual_review', 'repairable', 'blocked')
ORDER BY checked_at DESC;
```

在共享库开发环境可用以下命令创建演练活动。使用 GNU date，开始后携带登录令牌请求 `POST /voucher-order/seckill/42`。分库执行审计时使用 Trade 的数据库和 Redis 配置。

```bash
go run ./cmd/api prepare-seckill -voucher-id 42 -stock 10 \
  -starts-at "$(date -u -d '+30 seconds' +%FT%TZ)" \
  -ends-at "$(date -u -d '+20 minutes' +%FT%TZ)"
```
