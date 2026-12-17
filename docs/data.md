# 分库、数据切换与公开资料同步

| 服务 | 逻辑库及运行账号 | 持有的数据 |
| --- | --- | --- |
| User RPC、User Worker | `hmdp_user` | `tb_user`、资料版本及 `user_profile_outbox` |
| Shop RPC | `hmdp_shop` | 店铺、类目、`shop_geo_versions` |
| Trade RPC、Trade Worker | `hmdp_trade` | 优惠券、秒杀活动、订单、库存桶、补偿和库存初始化任务 |
| Social RPC、Social Worker | `hmdp_social` | 帖子、评论、关注、互动计数、特别关注、消息与待发事件、Feed 已看位置和 Fanout 状态、`social_user_profiles` |
| Payment RPC、Worker 和渠道回调 | `hmdp_payment` | 付款尝试、退款、流水、凭证与对账差异 |

## 从共享库迁移

从仓库根目录运行。先准备 MySQL 8 迁移账号，把客户端配置文件路径保存到 MIGRATION_CNF，权限设为 0600。脚本在同一 MySQL 实例创建五个新库。安装空环境与复制旧库二选一。

```bash
# 安装空库，前缀 hmdp
scripts/migrate-domain-mysql.sh "$MIGRATION_CNF" install hmdp
```

复制前确认源库已应用根目录 001 至 024 和 [029](../migrations/029_social_messages.sql)，备份目录尚未创建。先停止 HTTP 写入，按[社交升级与回退](social.md#升级与回退)排空待发事件，再停止后台任务。记录 Kafka 位点、Redis 持久化位置、库存及未完成任务。保持两侧停写。

```bash
# 参数依次为目标前缀、源库名和备份目录
scripts/migrate-domain-mysql.sh "$MIGRATION_CNF" copy hmdp hmdp "$BACKUP_DIR"
test -f "$BACKUP_DIR/complete"
```

脚本检查表清单和孤儿行，备份旧库，复制四个业务域并初始化空 Payment 库。逐表核对行数、数据、自增水位和外键后再切换。检查失败时保留源库，修正原因后换新目标前缀重试。已有领域库按 [各域 SQL](../migrations) 文件名顺序补齐缺失迁移。

分别为五个运行账号授予所属库的 CRUD 权限。授权时转义库名中的下划线，用独立连接执行 SHOW GRANTS 并验证跨库读取被拒绝。

```sql
GRANT SELECT, INSERT, UPDATE, DELETE ON `hmdp\_user`.* TO 'hmdp_user'@'APP_HOST';
GRANT SELECT, INSERT, UPDATE, DELETE ON `hmdp\_shop`.* TO 'hmdp_shop'@'APP_HOST';
GRANT SELECT, INSERT, UPDATE, DELETE ON `hmdp\_trade`.* TO 'hmdp_trade'@'APP_HOST';
GRANT SELECT, INSERT, UPDATE, DELETE ON `hmdp\_social`.* TO 'hmdp_social'@'APP_HOST';
GRANT SELECT, INSERT, UPDATE, DELETE ON `hmdp\_payment`.* TO 'hmdp_payment'@'APP_HOST';
```

User RPC 配置 YAML 的 MySQL 和 `ProfileOutbox: true`。Shop 使用 `HMDP_SHOP_MYSQL_ADDR`、`HMDP_SHOP_MYSQL_USER`、`HMDP_SHOP_MYSQL_DATABASE` 和 MYSQL_PASSWORD。其他服务按域配置 MYSQL_ADDR、MYSQL_DATABASE、MYSQL_USER 和 MYSQL_PASSWORD。

## 首次导入资料

先创建 bin 目录，执行 `go build -o bin/profile-sync ./cmd/profile-sync`，将 bin 加入 PATH。创建 `hmdp.user.profile.v1` 和 `hmdp.user.profile.dlq.v1`，启动 User Worker 与配置了 `SOCIAL_PROFILE_CONSUMER=true` 的 Social Worker。等待分区分配。默认消费组为 `hmdp-social-user-profiles-v1`，导出和导入分别在对应域环境执行。

```bash
PROFILE_GROUP=hmdp-social-user-profiles-v1
kafka-get-offsets.sh --bootstrap-server "$KAFKA_BROKERS" --topic hmdp.user.profile.v1 --time earliest > profile-earliest.txt
kafka-get-offsets.sh --bootstrap-server "$KAFKA_BROKERS" --topic hmdp.user.profile.v1 --time latest > profile-before.txt
kafka-consumer-groups.sh --bootstrap-server "$KAFKA_BROKERS" --describe --group "$PROFILE_GROUP" > profile-group-before.txt
profile-sync export > profile.ndjson
sha256sum profile.ndjson > profile.ndjson.sha256
# 在 Social 环境执行
sha256sum -c profile.ndjson.sha256
profile-sync import < profile.ndjson
profile-sync check < profile.ndjson
```

记录导入后各分区末尾位点，等消费组追平，再导出最新快照执行 check。缺失、落后或同版本内容不同均须排查。开启 Social RPC 的 `SOCIAL_PROFILE_PROJECTION=true` 后核对 Feed 作者、订单、库存和任务积压，逐步恢复写入。

## 回退边界

开放写入前可停新进程、恢复旧库连接并核对位点。开始写入后须先停写、备份五库和旧库，记录位点和未完成补偿。先在隔离副本中合并增量并对账。旧共享库无法表达付款尝试、部分退款和资料删除版本，涉及这些数据时保留兼容的新服务与表结构。重建资料使用新投影和独立消费组，重新导出 User 快照并核对追平位点。

## User 资料 Relay 租约升级

执行 User `026_profile_outbox_leases.sql` 后停止旧 User Worker，再启动新版。Kafka 发送期间并发领取其他用户的事件。同一用户从最早未确认的资料版本继续，Kafka 确认后按租约令牌更新。领取者退出后，30 秒租约到期即可接管。已有未发事件升级后立即可领取。

回退前停止所有新版 User Worker，等待活动租约结束或到期，再启动旧版。保留原 Kafka 主题、消费组位点和数据库迁移字段。

## Social 资料异常隔离

执行 Social `026_profile_message_failures.sql` 并创建 `hmdp.user.profile.dlq.v1` 后升级 Social Worker，保留原消费组位点。消费者提交投影或异常记录后才提交位点，DLQ 待发记录由独立循环领取。排查命令使用 Social 数据库配置。

```bash
profile-sync review --id 42 --verify-source
profile-sync review --id 42 --operator oncall --reason '已核对原始事件'
```

权威记录用 User 数据库配置执行 `profile-sync export --user-id 10`。再以 Social 数据库配置执行 `profile-sync review --id 42 --repair --operator oncall --reason '已核对 User 记录'`，从标准输入读取该文件。旧位点超出保留期时可用权威记录恢复。回退前确认异常和 DLQ 队列可交接，保留数据库记录及消费组位点。

## 公开资料后台对账

应用 Social `028_profile_reconciliation.sql` 后启动新版 Social Worker。通过独立配置分别连接 User 和 Social。`scripts/reconcile-user-profiles.sh` 接收 `profile-sync` 二进制、User 环境文件和 Social 环境文件三个路径。将 `PROFILE_SYNC_STATE_DIR` 指向定时任务的私有目录，同一部署由一个调度实例每天北京时间 03:00 执行，失败后在 15 分钟重试一次。快照 SHA-256 校验通过后才开始修复，缺失和落后版本可自动修复。只读或修复对账报告通过 `conflictSamples` 提供最多 100 个同版本差异的用户 ID。用 User 数据库配置执行 `profile-sync export --user-id 850`，再用 Social 数据库配置执行 `profile-sync review --user-id 850 --repair --operator oncall --reason '已核对对账差异'`，从标准输入读取导出记录。修复前会锁定投影并复核版本和字段，审计与修复同时提交。监控中查看最老待发时间、投影应用延迟、DLQ 积压、最近成功对账时间和前台缺失回源量。

## 公开资料修改与删除

先执行 User `027_public_profile_lifecycle.sql` 和 Social `027_profile_projection_lifecycle.sql`，再更新 User RPC、Gateway、Social Worker、Social RPC 及快照工具。User RPC 要先于 Gateway 升级，因为新版 `GET /user/me` 会调用 `GetMyPublicProfile` 获取本人当前资料。完整升级后检查 Kafka 位点和样本投影，再设置 `USER_PROFILE_MUTATIONS=true`。Helm 可通过 `--set-string components.user-rpc.env.USER_PROFILE_MUTATIONS=true` 开启。默认关闭。

- `PATCH /user/me/profile` 接收 `nickName` 或 `icon`，可以同时修改。重复提交相同字段返回当前版本。
- `DELETE /user/me/profile` 清空昵称和头像并记录删除版本，保留账号以及帖子、评论等业务关联。重复删除返回当前状态，已删除资料的普通修改返回 HTTP 409。
- `GET /user/me` 返回本人最新的 `profileVersion` 和 `profileDeleted`。删除后公开查询省略该资料，Social 的帖子和评论使用 `已删除用户` 和空头像。

首次登录仍产生 v1 事件。修改与删除产生 v2 完整快照，沿用 `hmdp.user.profile.v1`、十进制用户 ID 分区键和已有消费组位点。快照保留删除版本，旧事件和旧快照的应用受版本检查约束。若需中止写入，设置 `USER_PROFILE_MUTATIONS=false` 并保留兼容两版事件的读取路径，等待在途事件处理完毕。数据中的删除标记持续保留。

## 分库演练

```bash
MYSQL_BIN_DIR=/path/to/mysql/bin REDIS_BIN_DIR=/path/to/redis/bin KAFKA_BIN_DIR=/path/to/kafka/bin \
  scripts/stage7-local.sh microservices-db
```
