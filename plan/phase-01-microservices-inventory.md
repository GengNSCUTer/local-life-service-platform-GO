# 阶段 01 · 单体接口与依赖清单

基线提交为 `2f50fe126226eb76d51f15878e7bdc3a6257e50f`。本清单从 Git 中的基线源码整理，供阶段 03–07 的契约测试、服务切换和数据库迁移使用。实际复测和版本选型见[单体基线报告](baseline-microservices-1.md)。

## HTTP 契约

状态码列记录业务响应和特有校验。全局还需保留 `404` 未注册路径、`405` 方法不匹配和异常恢复。业务 JSON 由 [`httpx.Respond`](../internal/platform/httpx/respond.go) 生成，字段为 `success`、`errorMsg,omitempty`、`data,omitempty`。就绪接口可以在失败时携带 `data.checks`。迁移时核对 JSON 中字段省略、空数组、布尔值以及数字类型。

| 鉴权方式 | 现有行为 |
| --- | --- |
| 必登录 | 接受原始 Token 或大小写不敏感的 `Bearer`。Token 无效返回 `401`，查询 Redis 失败返回 `503`。管理路由另校验配置中的管理用户 ID，失败返回 `403`。 |
| 可选登录 | 缺少 `Authorization` 时匿名。带了无效 Token 返回 `401`，会话查询失败返回 `503`。 |
| 店铺访客 | Redis 会话查询预算 25 ms，无 Token 或失效仍可读店铺详情。Redis 查询故障时跳过 UV 识别。匿名 Cookie 为 `hmdp_visitor`，路径 `/shop`。 |
| 公共 | 无登录中间件。发码和抢券仍各自执行 Redis 入口限流。限流 `429` 带 `Retry-After`，限流后端出错返回 `503`。社交写限并发拒绝 `503` 带 `Retry-After: 1`。 |

### User · 阶段 03

源码为 [`user/http.go`](../internal/user/http.go) 和 [`user/sign.go`](../internal/user/sign.go)。

| 方法和路径 | 鉴权 | 成功 | 其他业务状态与兼容点 |
| --- | --- | --- | --- |
| `POST /user/code` | 公共，IP 限流 | `200` | `400/429/503`。手机号为查询参数，保留验证码冷却和尝试次数。 |
| `POST /user/login` | 公共 | `200`，`data` 为 Token 字符串 | `400/401/503`。登录成功消费验证码并在需要时注册账号。 |
| `GET /user/me` | 必登录 | `200`，会话资料 | 保留会话中的资料字段，以及仅受管会话到续期窗口才原子续期。 |
| `GET /user/:id` | 必登录 | `200`，公开资料。用户缺失时仍返回 `200` 且省略 `data` | `400/503`。 |
| `POST /user/logout` | 必登录 | `200` | `503`。删除当前会话，另一网关实例后续请求立即失效。 |
| `POST /user/sign` | 必登录 | `200` | `503`。按 UTC+8 的当月日期更新 Bitmap。 |
| `GET /user/sign/count` | 必登录 | `200`，连续天数 | `503`。连续计数当前仅回溯本月。 |

### Shop · 阶段 04

源码为 [`shop/http.go`](../internal/shop/http.go)、[`shop/geo.go`](../internal/shop/geo.go) 和 [`shop/uv.go`](../internal/shop/uv.go)。

| 方法和路径 | 鉴权 | 成功 | 其他业务状态与兼容点 |
| --- | --- | --- | --- |
| `GET /shop-type/list` | 公共 | `200` | `503`。 |
| `GET /shop/:id` | 店铺访客 | `200` | `400/404/503`。保留缓存空值、访客 Cookie 和回源保护。 |
| `GET /shop/statistics/uv` | 必登录、管理 | `200` | `400/503`。保留 `date`、可选 `shopId` 和近似统计字段。 |
| `GET /shop/of/type` | 公共 | `200` | `400/503`。保留 `typeId` 和传统／游标分页。带坐标时走 GEO，以 `current` 分页。 |
| `GET /shop/of/name` | 公共 | `200` | `400/503`。保留 `name`、当前页和 `afterId` 两类响应形状。 |
| `POST /shop` | 必登录、管理 | `200`，店铺 ID | `400/503`。保留店铺写入与 GEO 版本同事务。 |
| `PUT /shop` | 必登录、管理 | `200` | `400/404/503`。保留部分字段更新、缓存失效和新旧分类 GEO 版本变更。 |

### Trade · 阶段 05

源码为 [`voucher/http.go`](../internal/voucher/http.go) 和 [`seckill/http.go`](../internal/seckill/http.go)。

| 方法和路径 | 鉴权 | 成功 | 其他业务状态与兼容点 |
| --- | --- | --- | --- |
| `GET /voucher/list/:shopId` | 公共 | `200` | `400/503`。沿用按店铺列券空结果和可领券过滤。 |
| `POST /voucher` | 必登录、管理 | `200`，券 ID | `400/404/409/503`。保留 `Idempotency-Key` 和请求指纹。 |
| `POST /voucher/seckill` | 必登录、管理 | `200`，券 ID | `400/404/409/503`。数据库成功但初始化失败时，保留错误响应中已创建的券 ID。 |
| `POST /voucher/seckill/:id/initialize` | 必登录、管理 | `200`，券 ID | `400/404/409/503`。保留库存初始化可重试语义。 |
| `POST /voucher-order/seckill/:id` | 必登录、用户限流 | `202`，`data.orderId` | `400/404/409/429/503`。重复受理的 `409` 携带原订单 ID，售罄和窗口冲突分别保留错误信息，业务背压 `503` 带 `Retry-After: 1`。 |
| `GET /voucher-order/:id` | 必登录 | `200`，订单视图 | `400/404/503`。本人权限和 Redis pending 回源逻辑需保留。 |
| `GET /voucher-order` | 必登录 | `200`，订单列表 | `400/503`。保留 `current` 和现有数据库排序。 |
| `POST /voucher-order/:id/cancel` | 必登录 | `200`，或 Redis 补偿待处理时 `202` | `400/404/409/503`。保留订单所有权、取消条件、补偿状态和重复取消行为。 |

### Social、媒体与探针 · 阶段 03–06

源码为 [`social/http.go`](../internal/social/http.go)、[`comments.go`](../internal/social/comments.go)、[`notifications.go`](../internal/social/notifications.go)、[`media/upload.go`](../internal/media/upload.go) 和 [`app/router.go`](../internal/app/router.go)。

| 方法和路径 | 鉴权 | 成功 | 其他业务状态与兼容点 |
| --- | --- | --- | --- |
| `POST /blog` | 写限并发，必登录 | `200`，博客 ID | `400/404/503`。保留 `shopId` 校验和发帖事务。 |
| `GET /blog/:id` | 可选登录 | `200` | `400/404/503`。保留当前查看人点赞态。 |
| `POST /blog/:id/comments` | 写限并发，必登录 | `201`，`data.id` | `400/404/409/503`。保留 `Idempotency-Key`、评论和多级回复。 |
| `GET /blog/:id/comments` | 公共 | `200` | `400/503`。保留父评论、`afterId` 游标、删除占位和顺序。 |
| `DELETE /blog/:id/comments/:commentId` | 写限并发，必登录 | `200` | `400/403/404/503`。保留作者校验和重复删除。 |
| `GET /blog/hot` | 可选登录 | `200` | `400/503`。沿用页码、`liked:id` 游标、`snapshot=true` 的版本游标。 |
| `GET /blog/of/user` | 可选登录 | `200` | `400/503`。`id`、`current`，按博客 ID 倒序。 |
| `GET /blog/of/me` | 必登录 | `200` | `400/503`。`current`，按博客 ID 倒序。 |
| `GET /blog/of/follow` | 必登录 | `200` | `400/503`。`cursor`、`lastId`，保留 `list/nextCursor/minTime/offset`。 |
| `GET /blog/notifications` | 必登录 | `200` | `503`。保留通知全量回源等待及 `Retry-After: 1`。 |
| `GET /blog/likes/:id` | 公共 | `200` | `400/503`。取有用户资料的最近 5 位，按 `created_at`、`user_id` 倒序。 |
| `PUT /blog/like/:id` | 写限并发，必登录 | `200` | `400/404/503`。用 `liked=true/false` 设置目标态。 |
| `DELETE /blog/like/:id` | 写限并发，必登录 | `200` | `400/404/503`。取消点赞。 |
| `PUT /follow/:id/:state` | 必登录，写限并发 | `200` | `400/503`。新增关注要验证目标存在，取消关注可直接处理。 |
| `GET /follow/or/not/:id` | 必登录 | `200`，布尔值 | `400/503`。 |
| `GET /follow/common/:id` | 必登录 | `200` | `400/503`。保留不分页数组、分页 `list/nextAfterId`、按用户 ID 排序，以及超过 2,000 人提示分页的行为。 |
| `POST /media/images` | 必登录 | `201`，`data.url` | `400/413/415/503`。multipart 字段 `image`，图片上限 5 MiB，保留格式检查和上传饱和时 `Retry-After: 1`。阶段 06 由 Gateway 托管。 |
| `GET /health/live` | 公共 | `200` | Gateway 和各进程均保留存活语义。 |
| `GET /health/ready` | 公共 | `200` | `503` 及 `data.checks`。各进程报告其必需依赖。旧 Worker 本身还有后台循环就绪检查。 |

[`diagnostics.go`](../internal/app/diagnostics.go) 的 `GET /metrics` 和可选 `/debug/pprof/*` 在独立回环监听器，响应格式按对应诊断协议。`cmd/api` 的 `prepare-seckill`、`audit-seckill`、`repair-seckill`、`reconcile-seckill-transfers`、`archive-seckill-transfers` 归 Trade 运维命令，`warm-social-inbox` 归 Social。

## 数据所有权与事务

迁移 `001`–`024` 共享现有库。下表区分迁移归属，`008` 必须按建表语句拆分。`005` 中 `seckill_orders` 的关联回填留在 Trade。DDL 中的外键均落在各自领域，跨域风险来自查表和事务中的存在性验证。

| 归属 | 表 | 相关迁移 |
| --- | --- | --- |
| User | `tb_user` | `003` |
| Shop | `tb_shop_type`、`tb_shop`、`shop_geo_versions` | `004`、`008` 的 GEO 部分 |
| Trade | `tb_voucher`、`voucher_seckill_links`、`voucher_create_requests`、`voucher_stock_init_tasks` | `005`、`016` |
| Trade | `seckill_activities`、`seckill_orders`、`seckill_dead_letters`、`seckill_order_claims`、`seckill_order_resolutions`、`seckill_reservation_anomalies`、`seckill_inventory_audits`、`seckill_stock_buckets`、`seckill_repair_attempts`、`seckill_redis_transfers`、`seckill_redis_transfers_archive` | `001`、`002`、`005`–`007`、`009`、`010`、`013`、`018`–`020` |
| Social | `tb_blog`、`social_blog_likes`、`social_follows`、`social_follow_versions`、`social_blog_outbox`、`social_blog_comments`、`social_blog_counter_buckets`、`social_fanout_tasks`、`social_fanout_jobs`、`social_fanout_shards`、`social_author_revisions`、`social_publication_clocks` | `008` 的社交部分、`011`、`012`、`014`、`015`、`017`、`021`–`024` |

| 现有访问 | 延续的业务条件 | 迁移位置 |
| --- | --- | --- |
| `voucher.repository.create` → `tb_shop` | 券、活动、幂等记录、库存初始化任务仍为 Trade 同域。已成功的重放与指纹冲突优先于新请求的店铺校验。 | 阶段 05 引入 `Shop.Exists`，新请求预查在事务外，原子仲裁仍在事务内。 |
| `social.Service.publish` → `tb_shop` | 校验店铺之后，发帖、决定通知模式、写 Outbox 和推进发布版本按原方式提交。 | 阶段 06 移出跨域查表，仅写路径调用 Shop。 |
| `social.Service.changeFollow` → `tb_user` | 只在新增关注时校验用户。关注关系与版本更新同事务。 | 阶段 06 在事务外走 `User.Exists`。 |
| `social.blogsQuery` → `tb_user` | `LEFT JOIN`，缺资料仍保留博客，显示字段回退为空。Feed 的候选、证明和事务快照仍由 Social 管理。 | 阶段 06 事务结束后每页批量补资料，阶段 07 改本地投影。 |
| `social.commonFollows*`、`social.likes` → `tb_user` | `INNER JOIN`，先排除缺资料用户再应用 5 条或分页上限。`afterId` 按原先有效结果推进。 | 阶段 06 按顺序成批取候选和公开资料，过滤后补齐上限。单批覆盖普通页，缺资料时继续取候选并受原请求 Deadline 约束。阶段 07 用本地投影恢复关联查询。 |

## Redis、Kafka 与 Worker

下列 Key 以形状标识。实际键名、哈希槽、字段和 TTL 要与旧进程兼容，尤其是会话续期、库存和 Inbox 证明。默认 Redis 与可独立配置的通知 Redis 由 [`openClients`](../internal/app/clients.go) 分别创建，秒杀可另配 Cluster。

| 归属与实例 | Key 或协议 | 迁移限制 |
| --- | --- | --- |
| User，默认 Redis | `login:code:{phone}`、同槽 `:cooldown`、`login:token:<token>`、`sign:<userId>:<YYYYMM>` | 保留验证码消费、续期 Lua 和签到 Bitmap。Gateway 只持有会话读取与续期所需权限，User 负责发码、签发、登出。 |
| Gateway，默认 Redis | `traffic:limit:auth_code_ip:<digest>`、`traffic:limit:seckill_user:<digest>` | 计数窗口和限流 Header 保持兼容。代理路线继续由其现有入口执行。 |
| Shop，默认 Redis | `cache:shop:<id>`。`shop:geo:{typeId}:<revision>` 与同槽 `:ready`、`:build`。`analytics:shop:uv:<date>` 和 `:<shopId>` | 详情缓存的空值、刷新标记、TTL 和防旧回填 CAS 保留。UV 一次写总量和分店两键，切 Redis 拓扑时先验证同一操作对应的槽位。 |
| Trade，默认 Redis 或 Cluster | `seckill:{orders}:`、`seckill:{orders:v2:NN}:`、`seckill:{orders:v3:NN}:`，后缀族为 `activity:<id>`、`:buyers`、`order:<id>`、`reservation:<id>`、`resolution:<id>`、`outbox`、`timeouts` | 保留旧 ID 路由、库存状态和配额调拨收据。回滚前核对新旧进程支持同一活动布局和订单格式。 |
| Social，默认 Redis | `social:{follows}:v1:<id>:<revision>`、`social:blog:{id}:detail` / `:fill`、`social:rank:v1:<version>` | 关注交集同槽执行。保留详情租约、L1/L2 和快照游标。 |
| Social，可单独配置通知 Redis | `social:notifications:<userId>` 和 `social:inbox-proof:<feed/notifications>:<userId>`（可加 `:clock`） | Worker 与读服务用相同通知 Redis，保留共享 Inbox、各自的 Proof 版本和条件更新。 |

| 现有 Topic | Consumer Group | 代码默认分区 | Key 与确认边界 |
| --- | --- | ---: | --- |
| `hmdp.seckill.order.v1` | `hmdp-seckill-orders-v1` | 3 | 按订单 ID 发出，事务或明确持久化失败处理后才允许推进连续 Offset。高压脚本会预建 24 分区。 |
| `hmdp.seckill.order.dlq.v1` | `hmdp-seckill-dlq-v1` | 1 | Key 为原 Topic/Partition/Offset，死信入库后提交。 |
| `hmdp.social.blog-published.v1` | `hmdp-social-notifications-v1` | 3 | 按作者 ID 发出。有效事件持久化 Fanout 任务后提交。格式非法的现有分支记录诊断后跳过。 |

[`startBackground`](../internal/app/worker.go) 的 `seckill.RunWorkers`、`seckill.RunMonitoring`、`voucher.RunStockInitialization` 归 Trade Worker。`social.RunWorkers` 内的 Outbox Relay、消息消费、持久化分发、计数收敛、热榜刷新和清理归 Social Worker。把两个 `RunWorkers` 的就绪回调拆成各进程自己的检查。切换同一领域时先让旧任务停接并排空，再启动新任务复用原组位点与任务库。Kafka 默认分区只用于初始化，发布时以目标环境的已有分区和组位点为准。

## 第一轮实现范围

阶段 02 写入 `app/gateway/api/`、`app/user/rpc/`、`scripts/generate-microservices.sh`、`tests/contract/` 和根模块依赖文件。先用固定版本生成 `.api` 和 `.proto`，使只在本机监听的 Gateway 通过 zRPC 调用 User `Ping`。契约测试覆盖 HTTP `200` 与 JSON 响应、RPC 不可达、请求 ID 传递和超时取消。现有 `cmd/{api,worker,all}` 及业务模块继续作为回归入口，阶段 03 才切换正式 User 路由。
