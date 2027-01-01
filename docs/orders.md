# 秒杀与订单恢复

**抢券收到 202 后，用返回的 `data.orderId` 查本人订单。** `status=confirmed` 才表示抢券已确认。付款看 `paymentStatus`，核销看 `redemptionStatus`，三者独立。

| 要做什么 | 从哪里开始 | 核对结果 |
| --- | --- | --- |
| 创建活动、抢券、取消 | [买家查单与重试](#买家查单与重试)、[支付与退款](payments.md#买家付款与查单) | 用原订单号核对确认、取消和支付结果 |
| 店员验券、查回执 | [单店付费券核销](#单店付费券核销)、[店员管理](#店员管理) | [本地核销演练](architecture.md#本地核销联调)中重复扫码只产生一张回执 |
| 找券、订阅回补、评价 | [附近可用券](#附近可用券)、[退券提醒](#退券提醒)、[评价](#曝光与核销后评价) | 提醒与库存提示均不保留购买资格 |
| 试点活动 | [店主预览与发布](#店主预览与发布活动)、[买家领优惠](#低峰实验资格与下单) | [审批演练](architecture.md#本地活动审批与助手联调)核对发布收据，再查绑定的订单与付款金额 |
| 排查积压或库存差异 | [批量确认](#批量确认与位点提交)、[待确认保护](#按待确认年龄保护已受理订单)、[库存对账](#库存对账) | 先查原路由、待确认记录与消费位点，再决定是否补偿 |

[共享库 API](../internal/seckill/http.go)提供普通抢券、查单、列表和取消。[分库 Gateway](../app/gateway/api/gateway.api)另有支付、核销和经营试点接口。下图展示分库路径。共享库不执行分库的试点迁移。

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

## 买家查单与重试

[券管理员](../internal/voucher/http.go)用 `POST /voucher` 建普通券，用 `POST /voucher/seckill` 建秒杀券。分库 Trade 新建时调用 Shop.Exists 校验店铺。建议每次创建生成唯一的 `Idempotency-Key`（英文字母、数字或 `_.:-`，1–128 字符）。同键同参数重试先查已有记录，同键不同内容返回 409。若错误响应的 `data` 已带券 ID，先核对初始化进度，勿换键重建。

买家以本人登录态调用以下接口。路径中的券 ID 和订单 ID 不可混用。普通抢券不传请求体，实验优惠另见[下单参数](#低峰实验资格与下单)。

| 操作或结果 | 下一步 |
| --- | --- |
| `POST /voucher-order/seckill/:id`（券 ID）返回 202 | 保存订单号，请求 `GET /voucher-order/:id`（订单 ID）。`pending` 表示仍在确认，`cancelled` 表示已取消 |
| 抢券返回 409 | [重复提交](../internal/seckill/http.go)可带原订单号，取回后继续查单。无单号时看 `errorMsg`，区分售罄、非销售期、停售和优惠冲突 |
| 429、503、超时或回包丢失 | 已有单号先查单。没有单号时用同一账号、同一券和原优惠选择退避重试，若有 `Retry-After` 则按响应头等待。持续不可用查[试点下单复查](#试点下单复查)和[库存恢复](#路由库存与恢复) |
| `GET /voucher-order?current=1` | 查看本人已落库订单，每页 10 单，按创建时间和订单号倒序。预占可能还没入列表，已知单号时优先查详情 |
| `POST /voucher-order/:id/cancel`（订单 ID） | 查看 `data.order.status` 和 `data.compensationPending`。202 表示取消后仍待同步 Redis，200 也不能证明退款到账。回包丢失先查原单，已核销券转[人工售后](#曝光与核销后评价) |

查单或取消返回 401 时先恢复登录，404 时核对下单账号和订单号。不要通过切换账号或更换优惠选择处理不确定结果。

Redis Lua 原子校验购买资格、扣库存并写入 Outbox。Relay 发到 Kafka，消费者只提交连续完成的位点。进程默认串行，Helm 的 Trade Worker 默认一个处理槽。设为 2–4 个处理槽才支持[分区内并行](#批量确认与位点提交)。MySQL 用领取资格唯一约束和库存桶条件扣减防重。确认后再清除预占。取消按原库存桶恢复，待同步记录由 Worker 重试。

`SECKILL_PENDING_TIMEOUT` 处理尚未确认的预占。`confirmed` 表示订单已落库，付款期限由 [支付流程](payments.md) 管理。

## 单店付费券核销

仅在[分库试点](payments.md#核销试点的支付与停售)启用后走 Gateway 和 Trade RPC。以下操作均需登录，使用各自的 `Authorization: Bearer $TOKEN`。身份取自会话。店主和店员须有[本店有效授权](data.md#核销迁移与授权)，券管理员身份不授予门店核销权。

1. Gateway 与 Trade RPC 的 `VOUCHER_ADMIN_USER_ID` 设为同一位券管理员的用户 ID，默认 `0` 无人可创建。管理员调用 `POST /voucher/seckill`，提交 JSON 字段 正整数 `shopId`、非空 `title`（最多 255 字符）、正整数 `payValue`（分）、正整数 `stock`、`beginTime`、`endTime` 和对象 `redemption`。时间用带时区的 RFC 3339，按 UTC 毫秒校验。销售期从未来的 `beginTime` 到 `endTime`，使用期从 `redemption.from` 到 `redemption.until`，两段都含起点、不含终点，起点须早于终点，使用期结束不得早于停售时间。省略 `redemption` 沿用旧券规则，旧订单不补发权益。
2. 创建成功返回券 ID。建议携带唯一的 `Idempotency-Key`，超时后按原键和原参数重试。若已返回券 ID 但预热失败，开售前由管理员调用 `POST /voucher/seckill/:id/initialize`，确认返回 200。买家在销售期内调用 `POST /voucher-order/seckill/:id`，此处 `:id` 为券 ID。收到 202 后按订单 ID 查单，等 `status=confirmed` 再调用 `POST /voucher-order/:id/payment`。付款返回 202 时继续查单，等待模拟渠道扣款结果。
3. 本人通过 `GET /voucher-order/:id` 或 `GET /voucher-order?current=1` 查看订单（每页 10 单）。没有权益时省略 `redemptionStatus`。付款后可见 `paymentStatus=paid`，未使用的权益随时间显示 `not_yet_valid`、`available` 或 `expired`。只有 `available` 可以取码。核销后显示 `redeemed`，订单仍为 `confirmed`。已发权益被取消时显示 `void`。

| 操作 | 请求 | 200 响应的 `data` |
| --- | --- | --- |
| 买家取码 | `POST /voucher-order/:id/code`，仅本人订单，无需请求体 | `code` 和 `expiresAt`，最长 60 秒且不超过使用期 |
| 店主或店员验券 | `POST /merchant/verify`，JSON 仅传正整数 `shopId` 和取码原文 `code`，请求体最多 4096 字节 | `shopId`、`voucherId`、`validFrom`、`validUntil`，只读，不锁定使用资格 |
| 店主或店员核销 | `POST /merchant/redeem`，同验券请求体，另传一个 `Idempotency-Key` 请求头 | 回执含 `id`、`shopId`、`voucherId`、`requestId`、`redeemedAt` |
| 操作人查回执 | `GET /merchant/receipts/:requestId`，路径参数为核销时的幂等键 | 仅返回本人操作且仍有门店权限的原回执 |

核销请求号由客户端生成，长 1–128 个字符，可用英文字母、数字和 `_.:-`，不能为 `.`、`..` 或包含券码。响应丢失先查回执，也可由同一操作人用原键和同一权益的码重试。成功回执在码过期后仍有效。核销提交前会复查授权、付款和时效，在同一事务标记已用并写唯一回执。不同请求争用同一权益只能成功一次。

上述四个接口参数错误返回 400，未登录 401，错店或撤权 403，非本人订单、未发权益、找不到码或本人回执 404。未到使用期、已用、已作废或同号绑定其他权益返回 409。未用权益过期或其券码过期返回 410，只有使用期仍有效时才可重新取码。入口关闭或服务不可用返回 503，恢复后按原请求核对。禁止把券码和令牌写进 URL、请求号、日志或排障截图。

## 曝光与核销后评价

[启用经营看板](data.md#经营看板迁移与回退)后，分库 Gateway 提供两个[买家写入口](../app/gateway/api/internal/handler/growthhandler.go)。用 `Authorization: Bearer $TOKEN` 登录，每个请求带一个 `Idempotency-Key`，格式同[核销请求号](#单店付费券核销)。都不接受查询参数。每次新操作生成新键，丢响应后按原账号、原键、原参数重试。

- `POST /voucher/123/exposure` 记录本人看到券 123 的一次曝光，不带请求体。新事件要求有试点规则且门店启用。返回 `voucherId` 和服务端记录的 `occurredAt`。同一用户重放返回首次时间，复用键换券返回 409。曝光由登录用户上报，不能据此证明售卖资格、抢券成功或全部浏览量。
- `POST /voucher-order/:id/review` 中 `:id` 为本人订单号。JSON 示例 `{"stars":5,"comment":"服务周到"}`。请求体最多 4,096 字节，`stars` 为 1–5 的整数，`comment` 可省略，最长 200 个 Unicode 字符，须为有效 UTF-8，不能含控制字符或传 `null`。未知字段和重复字段均拒绝。成功返回 `orderId`、`stars`、`comment` 和 `createdAt`。

[创建评价](../internal/seckill/review.go)依次锁订单、权益，核对本人、已付款、有效期内核销回执和模拟扣款记录。每份权益只有一条评价，不可改写。已发生业务冲销后，原评价仍能按原键重放，不接受新评价。未核销、已作废、凭据不符、同键改内容或换单、同一权益换键均返回 409。参数错误返回 400，未登录 401，他人订单或不适用的曝光对象 404。开关关闭或依赖异常返回 503，恢复后再核对原请求。不要把令牌、请求号和评价正文写入日志。

售后标记和业务冲销只允许[独立授权的内部操作](data.md#经营看板迁移与回退)。已冲销评价从有效星级和均分中剔除。业务冲销保留原回执，不重新发券或发起退款，详见[经营看板口径](payments.md#经营看板口径)。

## 低峰实验资格与下单

先完成[实验迁移和内部发布](data.md#低峰实验迁移与回退)。对照组和实验组买同款试点券，只有实验组可以领优惠资格。以下[分库 Gateway 入口](../app/gateway/api/internal/handler/experimenthandler.go)使用本人 `Authorization: Bearer $TOKEN`，不传查询串，不传用户、售价或减免额。请求体至多 4,096 字节，不接受多余字段。示例数字需换成已批准的实验、券和规则版本。

1. `POST /experiments/91/claim`，JSON `{"voucherId":123,"ruleVersion":2}`。成功返回 200，包含 `offerId`、实验与券 ID、规则版本、原价、减免、应付分数及 `expiresAt`。资格仅供本人使用，不写入 URL 或日志。登录失效返回 401，非入组实验用户、错误版本、伪造参数或过期返回 400。
2. [领取事务](../internal/growth/quota.go)要求原店主授权和版本仍有效，按数据库时间在 `[startsAt, claimUntil)` 内复核。首次领取需活动就绪、有库存且本人未占该券购买资格。每人每实验限一份，事务内同时扣减名额与预算，60 份各 500 分，共 30,000 分。满额返回 409。响应丢失在有效期内原样重试，条件仍有效时即使已购、售罄或额度用完也返回原资格。领取不占库存，不保证买到。未使用、取消或退款均不回收预算再发。
3. `POST /voucher-order/seckill/123`。原价购买发零字节请求体。优惠购买发 JSON `{"offerId":"<领取返回的资格>","ruleVersion":2}`，两项都取自本人返回值。空对象、残缺字段、他人资格或无效资格返回 400，不会自动改成原价。202 仅代表预占受理，按原订单号查确认结果。重复购买返回 409，同一选择可取回已有单号，换价冲突不能替换原单。遇到暂不可用先核对原请求和订单，禁止去掉优惠重试。实验关闭时领取和优惠提交返回 503，停售时新领取与试点新购返回 409。

**订单确认和补偿**

开启实验后，新试点订单号的 26 字符随机后缀首位用 `8` 标记原价、`9` 标记优惠，保留原分片前缀和总长度。原价事件为 v1，不带资格，优惠事件为 v2，携带 `offerId` 和 `ruleVersion`，经 Redis Outbox 与 Kafka 传递。事件版本与库存分片版本相互独立。

[预占和确认](../internal/seckill/experiment.go)都校验本人、活动、规则和有效期。确认时核对 Redis 正本、备份和买家映射。允许缺一份副本，两份相互矛盾、均缺失或身份不符时先查证，不能凭可疑消息取消他人订单。身份已核实但资格失效、价格选择被篡改的预占走补偿。单笔与批量确认均在扣库存、写订单的事务内[唯一绑定资格并固化价格](../internal/growth/bind.go)，失败一并回滚。确认前取消可无价格，确认后重放按原绑定和快照核对。参见[付款与退款金额](payments.md#低峰实验订单金额)和[店主实验报告](data.md#低峰实验报告)。

## 店主预览与发布活动

[分库审批](data.md#活动审批迁移与回退)启用后，仅限本店当前有效店主使用 `Authorization: Bearer $TOKEN`。店员、券管理员与其他店主不自动取得权限。以下[网关接口](../app/gateway/api/internal/handler/campaignhandler.go)以 `/merchant/shops/10/campaigns/101` 为示例前缀，替换成已核准的门店与实验 ID。不传查询串，POST 用 JSON，最多 4,096 字节，未知字段拒绝。普通表单可独立完成第 1、3、4 步。

1. `GET /rules` 不带请求体，读取本店生效规则。构建 `form` 时只取 `shopId`、`experimentId`、`voucherId`、`ruleVersion`、`segment`、`startsAt`、`claimUntil`、`observeUntil`、`budgetCents`、`discountCents` 和 `quotaCount`。仅允许推迟开始或提前截止领取，开始时间同时决定观察起点，仍须早于领取截止。观察终点不动。时间用 RFC 3339 的 UTC `Z` 格式，最多三位小数。
2. 可选 `POST /draft`，例如 `{"date":"2026-12-29"}`，日期必须取自规则。核对[诊断依据](architecture.md#本地活动审批与助手联调)，有 `fallback` 或无 `form` 时转普通表单自行核实，异常未解决时不要确认。草案没有审批或发布权限。
3. `POST /preview`，提交 `requestId` 和完整 `form`。请求号放请求体，格式同[核销请求号](#单店付费券核销)。检查返回的表单、`originalCents` 和 `expiresAt`。预览须核实券价、销售期、使用期和库存，既不发布也不预占。有效期取预览起五分钟、活动开始、策略失效三者最早者。相同有效预览重试不延长有效期。
4. 店主逐项核对并明确确认后，`POST /publish` 原样提交 `requestId`、`form`，附预览返回的 `approvalId`、`digest` 并显式设置 `"confirmed":true`。凭据不得写日志或 URL。[发布事务](../internal/growth/campaign.go)重新核对授权版本、审批内容、期限、库存、分群、预算和观察窗。成功 200 返回请求号、门店、实验、版本和 `publishedAt`。发布只入组，由[买家另行领取和下单](#低峰实验资格与下单)。

**区分两种助手。** `TRADE_CAMPAIGN_ENABLED` 控制普通表单，`TRADE_ASSISTANT_ENABLED` 额外开放本地规则草案，两项默认关闭。[经营分析与问答](architecture.md#单店经营分析)只读，无法代替预览、确认或发布。发布后由本店店主按[实验报告](data.md#低峰实验报告)核对样本与观察窗。

**失败和重放。** 未登录 401，错误参数或未明确确认 400，越店、无权或错误诊断日期 403。同号异内容、凭据不匹配、竞争发布或停售新发返回 409。未发布审批或策略过期返回 410。修改或过期后先获取有效规则，用新请求号重新预览并确认。超试点上限返回 422，线下核查。关闭相应功能或暂不可用返回 503。遇超时、失联或提交结果不明，先以同一店主、原请求号、原表单与原凭据重放，不能换号重发。已发布收据在原授权版本仍有效时可重复取回，包括策略停用和停售期间。停售不会阻止读取有效规则或生成新预览。

## 店员管理

启用核销后，当前有效的店主以本人登录态操作本店，不能给自己授权或撤权。先核对目标用户 ID，接口按正整数 ID 写入授权。下面以门店 1、店员 4 为例，两个请求均不传请求体或查询参数，每次新操作各带一个唯一的 `Idempotency-Key`，格式同[核销请求号](#单店付费券核销)。

| 请求 | 效果 |
| --- | --- |
| `PUT /merchant/shops/1/staff/4` | 授权或恢复本店店员，首次授权版本为 1 |
| `DELETE /merchant/shops/1/staff/4` | 撤销本店权限并保留记录。从未授权时只写版本 0 的审计 |

200 返回 `shopId`、`userId`、`requestId`、`active`、`version` 和 `result`。状态改变时为 `changed`，后续每次改变递增版本。状态相同为 `unchanged`，不递增。授权与审计同事务提交。超时后由同一店主用原键、原路径和原方法重试，返回当时的结果。重放旧授权不会恢复后来撤销的权限。同一店主复用请求号改门店、目标或动作返回 409。

无效参数返回 400，未登录 401，非本店店主或操作自己返回 403。店员仅可验券、核销和查本人回执，不能管理店员或查看[门店日结](payments.md#门店日结)。撤权后连本人历史回执也不可查，重新授权后可查。

## 退券提醒

[完成 033 迁移并启用提醒](data.md#退券提醒迁移与回退)后，仅支持分库中采用 V2 活动分片的单店核销试点券。普通券、旧路由和 V3 子分片券不参与。提醒由 Trade 写本人站内信箱，不经过 Social。订阅、收到提醒和点击都不占库存、不下单、不扣款。要购买仍须走[抢券和支付流程](#单店付费券核销)。

[Gateway 接口](../app/gateway/api/gateway.api)均要求 `Authorization: Bearer $TOKEN`，不带请求体。路径 ID 为正整数，只有列表接受查询参数。

| 请求 | 返回与重试 |
| --- | --- |
| `GET /voucher/123/restock` | 查询本人对券 123 的 `voucherId`、`active`、`version`。从未订阅时为 `false`、版本 0。 |
| `PUT /voucher/123/restock` | 首次订阅版本为 1。须在售、使用期尚未结束、Redis 余量为零且本人未占有该券。重复订阅返回原状态。 |
| `DELETE /voucher/123/restock` | 退订后 `active=false`，重复退订不变。重订才递增版本并排到队尾。停售后仍能查状态和退订。 |
| `GET /restock-alerts` | `alerts` 按提醒 ID 降序，每页最多 20 条，含 `id`、`voucherId`、`sentAt`。`nextBeforeId` 非零时带回 `?beforeId=该值`，仅查更小的 ID，返回 0 时结束。 |
| `POST /restock-alerts/456/click` | 首次点击提醒 456 时由服务端记录 `clickedAt` 和 `soldOutAtClick`。停售、失去销售资格或已过期均不算再次售罄。重试返回首次结果。 |

参数错误返回 400，未登录 401，券不适用或提醒不属本人返回 404。新订阅遇到未开售、停售、有余量或本人已占用时返回 409，超过销售期或使用期返回 410。提醒未启用、在售库存不可信或依赖失败时先查配置和库存，恢复后重试曾返回 503 的请求，勿将错误计作售罄。

[取消事务](../internal/seckill/lifecycle.go)仅在已确认的试点订单因用户取消或付款超时返库存时，锁定券规则，冻结当时[订阅队尾](../internal/seckill/restock.go)。Redis 补偿成功后，首次将 `redis_synced` 改为真和写入按订单唯一的回补事件在同一个 MySQL 事务中完成。提交失败由 Worker 重试，截止序号保持不变。后来的新订阅或重订收不到这条旧事件。

[派发](../internal/seckill/restock_dispatch.go)按到期时间、事件 ID 领取待办，跳过被锁事件。每批按序锁定截止序号以内最多 20 个有效订阅，复查销售资格、时间、库存和购买记录。跳过已占有该券者，同用户同券两次发送至少相隔一小时，重订仍沿用上次发送时间。提醒按事件和用户去重，与发送时间、游标同事务提交。发完标记 `done`，再次售罄标记 `sold_out`，失去销售资格或超期标记 `expired`。依赖故障则回滚该批，延后 2 秒重试。关闭全局试点销售会暂停派发，待处理事件仍保留。

## 附近可用券

分库 Gateway 新增公开 [GET /nearby-vouchers](../app/gateway/api/internal/handler/nearbyhandler.go)，无需登录，返回 `Cache-Control: no-store`。原门店查询保留 5 公里范围。以下示例须换成尚未结束的使用时段。

```http
GET /nearby-vouchers?typeId=1&x=120.1&y=30.2&minPrice=0&maxPrice=150&useFrom=2027-01-01T06:00:00Z&useUntil=2027-01-01T09:00:00Z
```

- 必填正整数 `typeId`、十进制经度 `x`（绝对值 ≤180）、纬度 `y`（绝对值 ≤85.05112878），不接受科学计数法。可选 `minPrice`、`maxPrice` 为非负整数，按门店人均价 `tb_shop.avg_price` 筛选，含上下限。
- 必填 `useFrom`、`useUntil`，带时区的 RFC 3339，最多三位小数，正时区的 `+` 编为 `%2B`。起点早于终点，终点晚于当前时间。只显示查询时仍在售、库存提示为正、使用期完全覆盖所选左闭右开时段的试点券。
- 只允许上述参数和可选 `cursor`，各最多出现一次，不带请求体。首页省略游标，续页保留全部条件并将 `data.nextCursor` 原样作为 `cursor`。**空页仍可能有后续结果，游标为空才结束。**

[Shop](../internal/shop/nearby.go) 用 Redis GEOSEARCH 多取 1 米覆盖坐标精度误差，补齐边界同距候选，再用原坐标复算球面距离，保留 3,000 米以内（含边界）的门店，按距离、门店 ID 升序。每批先取最多 50 家再筛价。[Gateway](../internal/app/nearby.go) 每页至多查 3 批，每个非空批次调用一次 [Trade 批查](../internal/seckill/nearby.go)。`data.items` 最多 10 家，每家含门店字段、`distance`（米）和按券 ID 升序的 `vouchers`。每券有 `id`、`title`、`payValue`、`actualValue`、`stockHint`、`beginTime`、`endTime`、`validFrom`、`validUntil`。满页从最后返回的门店之后继续，未满页从最后扫描的位置继续。

[游标](../internal/shop/nearby_cursor.go)在 Shop 各副本共享的 Redis 中保存 5 分钟，绑定查询条件、门店索引版本和位置。可重放，不冻结库存和价格。400 检查参数，游标过期、被淘汰或条件变化时去掉游标重查。409 表示门店索引版本变化，也从首页重查。503 先排查试点销售开关、依赖、库存与配额。若单页超过 RPC 容量，检查每店券数和响应大小，缩小筛选范围。服务不会拆散一家店的券或返回部分结果。

### 试点下单复查

[销售资格](../internal/seckill/redemption_orders.go)由附近券、试点下单及[退券提醒](#退券提醒)的新订阅、派发和点击复查共用。门店须启用并有店主，券与门店匹配、`type=1`、`status=1`、实付价为正，库存初始化任务为 `ready`，V3 还须 `redis_ready`。只缓存活动创建时是否属于试点，旧活动不能事后加入。V3 的 `stockHint` 为各片余量之和，不保证当前用户所在片可买。提醒仍仅支持 V2。

登录后按[单店付费券核销](#单店付费券核销)抢券。Trade 在 MySQL 对门店、券、初始化任务行加共享锁，读取路由与既有购买资格。[预占 Lua](../internal/seckill/redis.go) 用 Redis 时间复核销售期和授权截止时间。**每个 Trade 实例与对应 Redis 节点的时钟偏差须在 50 毫秒以内**，越界时暂停新试点下单、校时后恢复。授权以当前时间加 1 秒、请求截止、使用期结束、3 秒锁预算结束前 100 毫秒中的最早值再减 50 毫秒。若发出预占后回包不确定，即使调用方断开，也在锁内等到授权截止后 50 毫秒再释放，不自动重跑事务。

遇到预占结果未知的 503，按 `Retry-After: 1` 用同一账号、同一券重试。启用调拨的 V3 活动在 `quota_fence` 与当前配额版本不一致时禁止新增预占，重放只读 MySQL 购买资格和原路由 Redis 买家记录。命中返回 409 和原 `orderId`，继续查单。未命中保持 503，先按[调拨恢复](#固定用户路由下的配额调拨)核对配额。停售或资格失效后也允许找回已受理的订单号。

## 批量确认与位点提交

[Trade Worker](../internal/seckill/worker.go) 的 `KAFKA_ORDER_PROCESS_CONCURRENCY` 默认为 0，走旧消费者。设为 1–4 时，每个消费组成员的各分区共享相应数量的处理槽。`KAFKA_ORDER_MYSQL_BATCH` 默认关闭。仅当它开启且并发大于 1 时，`KAFKA_ORDER_WINDOW_SIZE` 才能独立设置每分区窗口，默认 0 继承并发，最大 8。实际窗口为 1 时逐条处理。扩大窗口不会增加处理槽。

[分区消费者](../internal/seckill/consumer_parallel.go)取到首条后最多用 10 ms 补齐窗口。多条订单在首选库存桶充足时可合并提交。冲突或库存不足时整批回滚，逐单处理仍共享处理槽。提交 MySQL 后逐条完成 Redis 收尾，只在整窗成功后提交连续位点。中断或位点提交失败时，从已提交位置重放。

用 `hmdp_seckill_order_consumer_config` 核对 `slots`、`window`、`mysql_batch`、`fill_ms`。`hmdp_seckill_order_windows_total` 按 `size`、`full`、`decision` 在位点提交前计数，单条窗口与批量回退分开统计。`hmdp_seckill_step_duration_seconds` 分列组批 `order_window_fill`、等槽 `batch_slot_wait`、库存更新 `mysql_stock_update` 与事务提交 `mysql_commit`。通过 `hmdp_seckill_operation_duration_seconds` 分别查看收尾 `redis_finalize` 和位点提交 `kafka_commit`。生产端组批和调度也会影响记录到消费的时间。调参见[热券预跑](performance.md#2026-年-12-月-30-日热券预跑)。回退到原窗口时恢复 `KAFKA_ORDER_WINDOW_SIZE=0` 并重启 Worker，复核生效配置、位点和库存。

## MySQL 库存桶

`SECKILL_STOCK_BUCKETS` 默认 1，新活动沿用整券库存。配置和总库存都大于 1 时，实际桶数取配置、总库存与 32 的最小值，余量均分，余数从 0 号桶起分配。桶数随活动持久化。[首选桶](../internal/seckill/stock.go)默认按用户 ID 对桶数取模。`SECKILL_MYSQL_BUCKET_SPREAD=true` 按用户 ID 所在的整组轮转首选桶，默认关闭。

单笔事务先写订单和领取资格，再对首选桶有条件扣减。若首选桶空，按主键升序分至多两个范围环查，跳过首选桶。默认从下一桶开始，开启分散时从用户哈希高位选出的桶开始。`FOR UPDATE` 等待并锁定首个有余量的候选桶，再做条件扣减并回写实际桶号。找不到余量或再次扣减失败时报告库存不一致，整笔回滚。取消时退回订单记录的实际桶。`mysql_bucket_lookup` 单列范围查找耗时，`mysql_bucket_record` 记录回写耗时。

### 指定热券批量扣桶

`SECKILL_MYSQL_HOT_BATCH_BUCKET` 只接受小写 `true` 或 `false`，默认 `false`。[同版对照](performance.md#2026-年-12-月-31-日指定热券合桶对照)仅验证了单张已知热券的定向收益，均匀负载未证明无退化。启用前核对以下条件。

- Trade RPC 和 Worker 统一启用[静态预留](#热券预留和自适应保护)，按表设置 V2 Redis Cluster、软硬限制和唯一的 `SECKILL_ADMISSION_HOT_VOUCHER`。实测关闭自适应，未验证与动态调额叠加的收益。
- 设置 `KAFKA_ORDER_MYSQL_BATCH=true`，并发与有效窗口均至少为 2。实测 `KAFKA_ORDER_PROCESS_CONCURRENCY=4`、`KAFKA_ORDER_WINDOW_SIZE=0`（继承并发）。缺少预留、批处理或并发窗口条件时[启动校验](../internal/config/config.go)会拒绝启用。
- 指定券已持久化 2 至 32 个库存桶，实测新活动用 `SECKILL_STOCK_BUCKETS=16`。修改配置不会给存量单桶活动分桶。确认券号和布局后，在两端统一设置 `SECKILL_MYSQL_HOT_BATCH_BUCKET=true` 并重启。

[每个分区窗口](../internal/seckill/order_batch.go)内至少两笔属于指定热券时，才将这些订单写入同一实际桶，按券和桶汇总后有条件扣减。其他券仍各自选择首选桶。共享槽、V3、再均衡、核销试点和无法核清试点身份的活动均沿用原路径。[Worker](../internal/seckill/hot_batch.go)从随机位置起选在途事务最少的桶，同数时优先累计分配笔数较少者。短锁只保护本进程计数，退出时释放在途占用，各实例独立选择。可用库存始终以 MySQL 条件更新为准。

选中桶余量不足时整窗回滚，逐单按原规则查找有余量的桶。冲突和重放走原幂等路径，取消订单按实际桶退回。提交后仍逐单清理 Redis，整窗成功才提交 Kafka 连续位点，中断留待重放。

**核查和回退。** Worker 的 `hmdp_seckill_mysql_hot_batch_bucket_enabled` 显示配置状态，`hmdp_seckill_mysql_hot_batch_bucket_orders_total` 仅累计合桶提交成功的订单，排除逐单回退。隔离压测可用 `orders-admission.json` 中 `hot_batch_bucket.combined` 除以 `hot_batch_bucket.hot_confirmed` 核对实际覆盖率，分母为零时无样本。回退时暂停新单，保留消费与补偿，核清在途和位点，统一改为 `false` 并重启。确认 Worker 开关为 0、计数不再增加，再恢复新单。无需改写已有订单的桶号或重分库存。

## 按待确认年龄保护已受理订单

`SECKILL_MAX_PENDING_AGE` 默认为 `0s`。启用后，Lua 先处理重复提交、活动状态和库存，再用超时索引的最早分数估算最老待确认订单的年龄。达到阈值后，新请求得到 `503` 和 `Retry-After: 1`，本次请求没有预占库存。重复请求仍能获得原订单 ID。Kafka 已收到但 Redis 尚未清理的事件仍留在超时索引中，因此 Outbox 已清空时也能触发保护。在旧的共享槽配置下，阈值作用于共享队列。使用分片时，同一分片的活动共享阈值。

API 和 Worker 应使用相同的 `SECKILL_PENDING_TIMEOUT`。建议在队列排空后再调整该超时参数，年龄阈值应明显低于它。领取过期任务会移动超时分数，因此 `hmdp_seckill_shard_pending_age_seconds` 是估算值。结合 `hmdp_seckill_shard_queue_sample_up` 和采样时间判断观测是否有效。瞬间涌入的订单刚入队时年龄还小，配置 `SECKILL_PENDING_LIMIT` 可以同时限制它们。默认只用固定阈值判定。启用[自适应保护](#自适应预算与回退)后，同片短期确认量也影响热券准入。

```promql
sum(rate(hmdp_seckill_order_age_seconds_count{milestone="accepted_to_confirmed"}[1m]))
```

## 热券预留和自适应保护

**两个实验开关保持默认关闭。** [正式对照](performance.md#第-43-轮失败与补验边界)因 HTTP 429 中止。[独立补充观察](performance.md#混压时常规券和热券的取舍)中，静态预留的混压限时吞吐较高，自适应组的常规券全部按时确认，但两组都拒绝了约八成混压请求，未通过完整验收。[指定热券批量扣桶](#指定热券批量扣桶)另有同版对照，以下参数供隔离验证。保留原有 `SECKILL_PENDING_LIMIT`、`SECKILL_OUTBOX_LIMIT`、`SECKILL_MAX_PENDING_AGE` 三项全片硬限制，默认各为 `0`、`0`、`0s`，即不限制。

[新配置](../internal/config/config.go)要求 `SECKILL_REDIS_SHARDED=true`，`SECKILL_REDIS_CLUSTER_ADDRS` 填已核准的 Redis Cluster 地址（逗号分隔的主机与端口），`SECKILL_REDIS_SUBSHARDS_ENABLED=false` 且 `SECKILL_REDIS_REBALANCE=false`。只对显式指定的单张、实际走 V2 活动分片的非核销试点券执行软限制。旧共享槽、已持久化的 V3 路由及核销试点保留原逻辑。指定券号不改变其路由或试点身份。所有 Trade RPC 和 Worker 统一配置，包含相同的 `SECKILL_PENDING_TIMEOUT`。

| 变量 | 默认 | 隔离试验含义 |
| --- | --- | --- |
| `SECKILL_ADMISSION_RESERVE_ENABLED` | `false` | 设 `true` 为常规券留出空间，指定热券先触发软限制 |
| `SECKILL_ADMISSION_ADAPTIVE_ENABLED` | `false` | 依赖上项。开启后依据整片反馈调整热券待确认阈值 |
| `SECKILL_ADMISSION_HOT_VOUCHER` | 未设置 | 9900，须为正整数 |
| `SECKILL_ADMISSION_HOT_PENDING` | 未设置 | 256，全片硬限制 2,048 |
| `SECKILL_ADMISSION_HOT_OUTBOX` | 未设置 | 96，全片硬限制 128 |
| `SECKILL_ADMISSION_HOT_AGE` | 未设置 | 500 ms，全片硬限制 1,500 ms |

两个开关只接受小写 `true` 或 `false`。启用预留时各软阈值必须大于零且严格小于对应硬阈值。数量硬阈值不超过 2⁵³−1，年龄须为整毫秒，硬年龄至少 1 秒。配置冲突会阻止启动。关闭预留时同时关闭自适应和指定热券批量扣桶，并从环境移除四项 `SECKILL_ADMISSION_HOT_` 配置，不能填零代替移除。

[下单入口](../internal/seckill/http.go#L285)选择对应[预占 Lua](../internal/seckill/redis.go)，脚本先返回重复订单，再核活动与库存。全片先依次检查 Outbox、待确认数、最老待确认年龄，达到任一硬阈值即拒绝新单。通过后，只有热券新请求按同一顺序检查软阈值。两级都基于**全片**积压。软限制不为某张券实际锁定库存或吞吐。拒绝时不扣库存，返回 503、`seckill temporarily overloaded` 和 `Retry-After: 1`。查单、支付和核销不占新单额度。

### 自适应预算与回退

[Worker](../internal/seckill/admission.go)每秒尝试发布一次热券待确认阈值。令 `H` 为热券待确认上限，`T` 为热券年龄阈值毫秒数，`C` 为同片所有活动最近 5 秒去重确认数。预留量 `R = ceil(H / 4)`，先算 `G = floor(C × T / 5000)`，若队首年龄严格超过 `T / 2`，再把 `G` 减半向下取整。阈值为 `min(H, max(R, G − R))`。本例 `H=256`、`R=64`、`T=500`。有效反馈下即使近窗无确认也保留 64 的探测下限，避免把热券永久压到零。该值是整片待确认数的判定阈值，**不保证每秒受理 64 笔**，其他限制仍可先触发。

- [提交后采样](../internal/seckill/store.go)不阻塞事务或位点提交。本地队列容量 8,192，满 128 条或约 50 ms 异步写一次。[同槽反馈键](../internal/seckill/admission_redis.go)按热券、软硬阈值与待确认超时隔离版本。以 Redis 时间减 Worker 本地排队耗时估算确认时刻，存在提交回包、传输、调度和毫秒取整误差。按订单 ID 去重，重放不刷新样本时间。超时索引移动也会改变年龄估算。不能用反馈量替代逐单对账。
- 确认集合保留最近 5 秒，键过期时间 6 秒，上限 65,536 条。队列溢出、提交结果不明、样本写入不确定等会标记丢样，Worker 在丢样标记被确认前不续发预算。Redis 收到丢样标记会删除预算并在 5 秒内阻止发布。时钟差超过 250 ms、异常分数或超容量也会使窗口失效。进程突然退出或 Redis 不通时，未送达的样本或丢样标记可能无法反映在共享状态中。
- 同一 Redis 秒内首个有效快照发布成功，过期超过 250 ms 的快照不能发布。预算键过期时间 3 秒，但请求只使用距快照不超过 2 秒、版本相符且值有效的预算。有效时调整待确认软阈值，Outbox 和年龄软阈值不变。预算缺失、过旧、时间在未来或格式异常时仅执行全片硬限制，**三项热券软限制都停用**。读取预算键出错也如此回退，预占本身失败仍按订单异常处理。

**排查与关闭。** 核对 `hmdp_seckill_admission_` 前缀的[配置和拒绝指标](../internal/seckill/metrics.go)及[反馈指标](../internal/seckill/admission_metrics.go)。

| 指标后缀 | 核对方法 |
| --- | --- |
| `config`、`hot_rejections_total` | 两端配置一致。按 `outbox`、`pending`、`age` 看软拒绝，已计入相应 `redis_reserve` 背压，不能重复相加 |
| `feedback`、`feedback_updates_total`、`feedback_dropped_total` | Worker 最近成功发布的 `confirmed_5s`、`hot_pending`、`updated_at_ms`，刷新成败及丢样数。同秒未获发布权不计失败 |
| `budget`、`budget_requests_total`、`fallbacks_total` | Trade RPC 最后一笔适用请求的阈值和模式。`adaptive` 与 `fixed_fallback` 请求数都含硬拒绝。回退次数按进入回退状态的首个请求计，含首次请求即回退，无法据此推出持续时间 |

需要退回静态软阈值时仅关闭自适应，保留预留与四项热券配置。要退回固定硬限制则关闭合桶、自适应和预留，并移除四项热券配置。先暂停新单，保留已受理订单的消费和补偿，核清在途与位点后统一更新并重启相关实例。确认两端 `config` 与目标一致，旧反馈键自行过期，无需清理 Redis。若也要恢复无保护对照，再显式恢复三项硬限制的原值。见[四组复验方法](performance.md#热券保护四组复验)。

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
