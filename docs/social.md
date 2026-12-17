# 社交读写与通知排障

[Gateway](../app/gateway/api/gateway.api) 接收博客、关注、评论和图片上传。上传由 Gateway 处理，本地开发使用本地存储，集群使用对象存储。业务调用见 [Social RPC](../app/social/rpc/social.proto)。

## 发布与读取

1. Social 在 MySQL 事务内保存帖子和 Outbox，按粉丝数确定投递方式。`SOCIAL_PULL_MIN_FOLLOWERS` 默认 10,000。发布事件进入 Kafka，Worker 通过 Fanout 分片为推送作者更新收件箱，读取时合并拉取作者的帖子。
2. 开启 `SOCIAL_INBOX_READS` 后，Feed 和通知首页通过 Redis 收件箱加速。使用 `SOCIAL_INBOX_CLOCKS` 校验发布版本。旧页或失效的缓存需要用 MySQL 核实。

   - 无关发帖验证通过后，以 Redis 原始证明为比较条件，推进当前页面的分片版本。条件更新挡住同时完成的旧读取。发帖和关注关系变更仍由 MySQL 事务验证。
   - 通知完整回源在 MySQL 事务外等待。每个 Social 实例最多同时做 8 个完整回源，最多排队 32 个用户，等待上限 1.2 秒。同一用户在一个 Social 实例内只做一次完整回源，后续请求用自己的 MySQL 快照核对结果。队列满或超时仍返回 `503` 及 `Retry-After: 1`。
   - 最近帖子索引先返回 1,024 个候选，命中 32–99 条时将窗口扩大到 4,096。窗口仍不足时，每个关注作者先取四条。只有第四条进入首次合并出的前 100 名时才需要继续查该作者，最后一次性加载帖子详情。稀疏时间线和热门作者混合时也按发布时间、帖子 ID 排序。

3. [资料投影](data.md) 按作者 ID 批量填充昵称和头像。投影缺失时批量回源。已删除资料显示“已删除用户”，保留帖子和评论。
4. 点赞与评论写入使用分桶计数，Worker 汇总计数。热点详情可打开 `SOCIAL_DETAIL_L1`。压测后分别核对评论数、点赞数、Feed 和通知页，避免把计数投影延迟误判为数据丢失。

## 通知返回 503 时

先按请求 ID 检查 Gateway 日志。出现 `notification rebuild temporarily overloaded` 时检查通知重建队列、MySQL 慢查询和连接等待，结合 `hmdp_social_notification_cache_total` 的 `notifications_overload` 增量定位实例。出现 `circuit breaker is open` 时回看熔断前的 RPC 错误。查看 Social Outbox 最老年龄及 Fanout 待处理、失败分片，确认消费进度。

在 Social 环境用 `go run ./app/social/worker warm-social-inbox 11` 预热测试用户 11，核验两个 Gateway 返回的通知与 MySQL 一致。

## 后续验证

优先在独占环境重复冷启动与预热混压，分别记录漏发、重建过载和熔断。再按关注规模检查稀疏时间线查询、深层评论分页和热点计数锁等待。异步点赞、增量热榜和共同关注缓存保留为候选方案，先验证重复请求、乱序及缓存重建的正确性。见 [混压记录](performance.md)。
