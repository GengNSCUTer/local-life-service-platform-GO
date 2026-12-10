# 阶段 07 · MySQL 按域隔离与用户资料投影

| 服务 | 逻辑库及运行账号 | 持有的数据 |
| --- | --- | --- |
| User RPC、User Worker | `hmdp_user` | `tb_user`、资料版本及 `user_profile_outbox` |
| Shop RPC | `hmdp_shop` | 店铺、类目、`shop_geo_versions` |
| Trade RPC、Trade Worker | `hmdp_trade` | 优惠券、秒杀活动、订单、库存桶、补偿和库存初始化任务 |
| Social RPC、Social Worker | `hmdp_social` | 帖子、评论、关注、互动计数、通知和 Fanout 状态、`social_user_profiles` |

`migrations/{user,shop,trade,social}/` 按文件名排序执行。域目录用相对文件链接复用原有 SQL，Shop 和 Social 分别持有原 `008_social.sql` 中属于各自的 DDL。共享库仍可使用根目录的 `001` 到 `024` 迁移。两个域的 `025` 分别加入 User Outbox 与 Social 投影。

## 迁移与切换

1. 从应用根目录构建各 RPC、Worker 和 `profile-sync`。准备一个 MySQL 8 迁移账号及权限为 `0600` 的 MySQL `[client]` 配置文件。用以下命令初始化空环境，或在演练实例中从已执行根目录 `001` 到 `024` 的旧库复制。两条命令各自创建一组全新目标库，并为阶段 08 初始化空的 Payment 库。

   ```bash
   scripts/migrate-domain-mysql.sh "$MIGRATION_CNF" install hmdp_empty
   scripts/migrate-domain-mysql.sh "$MIGRATION_CNF" copy hmdp hmdp "$BACKUP_DIR"
   ```

2. 切换前停止旧库所有写入口及后台写任务，包括定时运维、Trade 消费和补偿、Social Outbox 与 Fanout。记录现有 Kafka 消费组位点、Redis 持久化位置、未完成订单和任务数。保持旧库、目标库停写直至复制校验完成。脚本在同一 MySQL 实例内按域复制。复制前扫描外键孤儿行，遇到未纳入清单的数据库对象会停止。脚本备份整个旧库，并逐表核对行数、主键排序的数据、增长水位和同域外键，再应用领域扩展迁移。备份目录生成 `complete` 文件后方可切换。演练使用库存桶、已确认订单、待处理任务、回复评论、发布时钟和较高的自增水位。环境如有额外业务表，须先确认归属与字段兼容性，再更新迁移清单。
3. 为四个账号分别配置 `SELECT, INSERT, UPDATE, DELETE`，连接来源和密码使用部署环境的实际值。MySQL 的库级授权会解释通配符，给库名里的下划线加转义。类似授权可交给 DBA，在独立连接上复核 `SHOW GRANTS`。

   ```sql
   GRANT SELECT, INSERT, UPDATE, DELETE ON `hmdp\_user`.* TO 'hmdp_user'@'APP_HOST';
   GRANT SELECT, INSERT, UPDATE, DELETE ON `hmdp\_shop`.* TO 'hmdp_shop'@'APP_HOST';
   GRANT SELECT, INSERT, UPDATE, DELETE ON `hmdp\_trade`.* TO 'hmdp_trade'@'APP_HOST';
   GRANT SELECT, INSERT, UPDATE, DELETE ON `hmdp\_social`.* TO 'hmdp_social'@'APP_HOST';
   ```

4. User RPC 的部署 YAML 配置 `MySQL` 和 `ProfileOutbox: true`。Shop RPC 使用 `HMDP_SHOP_MYSQL_ADDR`、`HMDP_SHOP_MYSQL_USER`、`HMDP_SHOP_MYSQL_DATABASE` 和本进程的 `MYSQL_PASSWORD`。给 Trade RPC、Trade Worker、Social RPC、Social Worker 和 User Worker 分别配置本进程的 `MYSQL_ADDR`、`MYSQL_USER`、`MYSQL_PASSWORD`、`MYSQL_DATABASE`。Gateway 沿用 RPC 路由。对照切换前记录验证登录、库存桶与订单、通知与任务水位。按域恢复后台任务和写流量，留住旧库作为备份。

## 资料同步和读切换

User 在首次登录创建账号的同一个 MySQL 事务中写入资料版本 `1` 和 Outbox。旧账号在迁移时以版本 `1` 纳入快照。事件按十进制 `user_id` 作 Kafka 分区键，字段包括 `event_id`、`schema_version`、`profile_version`、`occurred_at` 及 `profile` 中的 `id`、`nickName`、`icon`。新增资料编辑入口时应在更新资料的事务中递增版本并写同结构的 Outbox。以事件和快照中允许的字段为准，避免拷贝手机号、密码等私有字段。

User Worker 从 Outbox 取批次，等待 Kafka `acks=all` 后在 MySQL 标记已发送。Broker 确认与 MySQL 标记之间进程退出会发生重复投递。Social 消费者将事件应用到本地 MySQL 后同步提交位点，快照和实时事件都仅接受严格更高的资料版本。遇到无法识别的事件格式，消费者退出并保留待处理位点。保留失败日志的主题、分区、位点并按实际消息内容处理后恢复。可用 `user_profile_outbox` 中待发数量和 Kafka 消费组延迟检查积压。

1. 在 Kafka 上创建 `hmdp.user.profile.v1`，按环境选择分区数、复制因子和保留期。确认重建期间所需位点仍在保留范围。启动 User Worker 和带 `SOCIAL_PROFILE_CONSUMER=true` 的 Social Worker。首次初始化使用空投影表及新消费组，默认组为 `hmdp-social-user-profiles-v1`，无提交位点时从最早可用记录开始。
2. 确认消费组获分配分区，随后记录分区最早位点、末尾位点和当前提交位点。使用 User 的 `MYSQL_*` 环境导出，再用 Social 的 `MYSQL_*` 环境导入。导出按 ID 读取一次一致的查询结果，入库失败可用完整快照重跑。导出成功后再归档文件，并一起保存摘要和 Kafka 位点。

   ```bash
   kafka-get-offsets.sh --bootstrap-server "$KAFKA_BROKERS" --topic hmdp.user.profile.v1 --time earliest > profile-earliest.txt
   kafka-get-offsets.sh --bootstrap-server "$KAFKA_BROKERS" --topic hmdp.user.profile.v1 --time latest > profile-before.txt
   kafka-consumer-groups.sh --bootstrap-server "$KAFKA_BROKERS" --describe --group "$PROFILE_GROUP" > profile-group-before.txt
   profile-sync export > profile.ndjson
   sha256sum profile.ndjson > profile.ndjson.sha256
   # 在 Social 环境执行
   profile-sync import < profile.ndjson
   profile-sync check < profile.ndjson
   ```

3. 快照导入后确认阶段内待发 Outbox 已经投递，记下新的分区末尾位点。等消费组各分区的下一个消费位点达到这份记录。空分区可使用其最早位点判断。再导出一份 User 快照执行 `profile-sync check`。相同版本须逐字段相同，资料缺失或版本落后会失败，资料版本超前视为已消费后续事件。记录抽样的 User `BatchGetPublicProfiles` 与 Social Feed 作者结果。
4. Social RPC 设置 `SOCIAL_PROFILE_PROJECTION=true`，滚动重启。Feed、详情、评论等使用 Social 的批量资料读取。投影查不到的 ID 才走既有的有界批量 RPC。关注写入的用户存在性检查仍调用 User RPC。按阶段 06 的口径抽查查询结果及 `hmdp_social_profile_rpc_total{operation="batch"}`，已投影作者的 Feed 读取应省去该 RPC。

### 回退与重建

- 单独回退读路径时，在 Social RPC 上关闭 `SOCIAL_PROFILE_PROJECTION` 并滚动重启，保留消费组和投影。需要重建时先回退读路径，停投影消费者，在新投影和新消费组上从已归档快照及可读位点重放。默认的最早可用位点可直接重放。归档区间已被清理时，重新从 User 导出当前一致快照，并以本次记录的 Kafka 水位验收。
- 分库前记录旧库与新库的写入边界。新库开放写入前，可停止新进程、恢复旧 DSN，检查后台任务与消息位点后再恢复旧入口。
- 新库开放写入后先再次停写和停任务，分别备份四个新库和旧库，记录此时 Kafka、Redis 与补偿任务水位。用 binlog 或停写后的全量快照补齐切换后的插入、更新和删除。先在隔离的共享库副本中按旧 `001` 到 `024` 的字段合并各域原有业务表，`tb_user` 按旧字段清单导入。User Outbox 和 Social 投影随新库单独保留。复核行数、字段、外键、自增值、库存和订单对账、未完成任务及位点后再恢复旧进程。简单改 DSN 会遗失切换后的业务写入。

## 验收复现

```bash
MYSQL_BIN_DIR=/path/to/mysql/bin REDIS_BIN_DIR=/path/to/redis/bin KAFKA_BIN_DIR=/path/to/kafka/bin \
  scripts/stage7-local.sh microservices-db
```

2026 年 12 月 8 日，隔离 MySQL、Redis 和 Kafka 环境通过 TEST-006。四个空库安装成功，含库存桶与待处理任务的共享库副本连续复制两次，每次核对 31 张表。四个运行账号读写自身库，12 次跨域读取均被拒绝。真实 User 登录在 Outbox 写入失败时回滚账号，正常注册后只有一条事件。Social 重放了投影提交后、位点提交前退出的事件，在三个分区上追平 `4 / 1 / 0` 的验收水位。导入旧快照、重复、同版本冲突和低版本事件后，User 与 Social 资料一致，Feed 使用本地作者资料。生产切换按本手册单独执行。

## 2026 年 12 月 9 日同口径混压复测

沿用阶段 06 的 `combined` 混压脚本和随机种子。每轮预热 1,200 个用户的通知首页，以 360 次社交操作/s 和 5 笔秒杀/s 持续 900 秒。每轮计划 324,000 次社交操作和 4,500 笔秒杀。评论写入成功后立即删除，两次 HTTP 调用合计为一次评论操作，沿用阶段 06 的 P99 口径。每轮使用两个 Gateway、两个 Social RPC 实例与两个各有 48 个并发槽的发压进程。初始数据包含 100 万篇帖子、10 万条评论、9,000 篇用于构建收件箱的近期帖子和 12,000 条公开用户资料。

两轮均基于阶段 07 提交 `602900d`，在同一台本机上按关闭、开启 `SOCIAL_PROFILE_PROJECTION` 的顺序串行执行。每轮重建四个领域库和中间件数据目录，并为 Social 预装相同的资料快照。MySQL 8.0.33、Redis 7.2.11、Kafka 4.3.1 和 etcd 3.6.14 使用本机 NVMe。MySQL 每次事务提交刷日志，Redis 使用 `appendfsync always`。预检发现 CRUD 权限的 Social 账号为不存在的博客写评论时收到外键错误 `1216`，两轮使用同一个兼容补丁，将该错误与 `1452` 映射到同一个未找到响应。

批量资料 RPC 取两个 Social 实例的 `hmdp_social_profile_rpc_total{operation="batch"}` 在发压前后的增量之和。各组 P99 仅统计成功请求，包含发压调度延迟，秒杀确认 P99 以受理到确认的抽样为准。阶段 06 历史数据沿用共享 MySQL 库，阶段 07 开关两轮的差值用于计算投影开启后的变化。

### 吞吐、成功率与 RPC

| 指标 | 阶段 06 历史 | 阶段 07 投影关 | 阶段 07 投影开 |
| --- | ---: | ---: | ---: |
| 社交成功 / 计划 | 324,000 / 324,000 | 324,000 / 324,000 | 323,980 / 324,000 |
| 社交响应错误 / 发压漏发 | 0 / 0 | 0 / 0 | 0 / 20 |
| 成功社交操作/s | 360.00 | 360.00 | 359.98 |
| User `BatchGetPublicProfiles` 调用 | 181,697 | 181,691 | 0 |
| 秒杀受理 / 计划 | 4,500 / 4,500 | 4,500 / 4,500 | 4,500 / 4,500 |
| 秒杀确认抽样 / 未确认 | 900 / 0 | 900 / 0 | 900 / 0 |
| 秒杀受理 P99（ms） | 54.31 | 73.91 | 73.56 |
| 秒杀受理至确认 P99（ms） | 310.63 | 401.03 | 412.09 |

开启投影后，批量资料 RPC 从 181,691 次变为 0 次（-100.00%）。缺失资料时仍回退到 User RPC。该流量没有关注写入和实时资料更新，度量的是已预热、资料齐备时的读路径。

开启投影的一轮有 20 次发压漏发，均在首分钟，占计划操作的 0.006%，低于阶段 06 的 0.1% 错误预算。

### 成功请求 P99（ms）

| 操作 · 关注数 | 阶段 06 历史 | 阶段 07 投影关 | 阶段 07 投影开 | 阶段 07 开启后的变化 |
| --- | ---: | ---: | ---: | ---: |
| Feed · 10 | 122.880 | 167.100 | 164.540 | -1.53% |
| Feed · 100 | 120.796 | 166.270 | 163.943 | -1.40% |
| Feed · 500 | 118.221 | 169.415 | 166.831 | -1.53% |
| Feed · 2,000 | 126.081 | 168.720 | 164.850 | -2.29% |
| 通知 · 10 | 251.586 | 314.997 | 300.507 | -4.60% |
| 通知 · 100 | 245.856 | 301.619 | 300.940 | -0.23% |
| 通知 · 500 | 253.887 | 311.842 | 302.416 | -3.02% |
| 通知 · 2,000 | 252.469 | 303.343 | 293.734 | -3.17% |
| 博客详情 | 79.192 | 85.616 | 100.785 | +17.72% |
| 深层评论读取 | 4.939 | 5.035 | 4.995 | -0.79% |
| 评论写入与删除 | 133.824 | 172.784 | 187.633 | +8.59% |
| 发帖 | 96.812 | 140.871 | 153.749 | +9.14% |
| 点赞与取消点赞 | 62.388 | 82.185 | 94.542 | +15.04% |

阶段 07 内部对照中，Feed 四档 P99 下降 1.40%–2.29%，通知四档下降 0.23%–4.60%。博客详情、评论写入与删除、发帖和点赞 P99 上升 8.59%–17.72%。开启投影后，四档 Feed P99 比阶段 06 历史值高 30.75%–41.12%，通知 P99 高 16.34%–22.40%。两种模式各运行一次，且开启轮的主机 1 分钟负载采样中位数为 25.23，关闭轮为 17.56。P99 百分比反映本次实测差异，包含两轮主机负载变化。

两轮均确认 4,500 笔订单，MySQL 和 Redis 剩余库存均为 0。评论与点赞计数对账无差异，Outbox 与待处理、失败的 Fanout 分片均为 0，各有 12,951 篇帖子完成推送任务。抽样的 8 个用户在两个 Gateway 上的 Feed 和通知页均与 MySQL 一致。

原始结果、差分统计、环境记录、运行脚本与测试补丁保存在项目相邻的 `runtime/microservices-stage07-performance/`。`off/` 和 `on/` 分别包含两轮发压结果、Prometheus 快照和对账记录。复跑可使用该目录下的 `stage07-fixture.patch` 和 `run.sh off 900`、`run.sh on 900`，并通过 `compare.py` 从归档整理 `comparison.json`。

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

## 2026 年 12 月 10 日公开资料混压

沿用阶段 07 的 `combined` 流量，两轮串行运行 900 秒，每轮 360 次社交操作/s、5 笔秒杀/s，两个 Gateway 和两个 Social RPC，两个发压进程各 48 个并发客户端。每轮使用 12,000 份本地投影、1,000,000 篇基础博客、100,000 条评论，预热 1,200 名 Feed 和通知读者。变更轮启用 User Relay 和 Social 资料消费者，以每秒一次的速率轮流修改 52 位发帖作者的昵称。每次请求经 Gateway 写入，从发起 PATCH 到查到 Social MySQL 投影版本计算可见延迟，轮询间隔 100 ms。

| 指标 | 资料静止 | 持续变更 |
| --- | ---: | ---: |
| 社交成功 / 计划 | 320,929 / 324,000 | 322,686 / 324,000 |
| 发压漏发 | 3,009 | 447 |
| 已发操作返回错误 | 62 | 867 |
| 社交总失败率 | 0.948% | 0.406% |
| 两个 Social 实例的批量资料 RPC 增量 | 0 | 0 |
| 秒杀受理 / 最终确认 | 4,500 / 4,500 | 4,500 / 4,500 |
| 秒杀受理 P99（ms） | 209.78 | 98.34 |
| 秒杀确认耗时 P99（ms） | 1009.56 | 454.08 |

两轮均超过计划的 0.1% 社交总失败率预算，`TEST-005` 的性能门槛未通过。静止轮的 62 次 HTTP 503 来自通知重建并发限制。变更轮的 867 次 HTTP 503 也集中在通知接口，Gateway 记录 375 次通知重建负载过高和 492 次熔断打开。每种场景在同一台共享主机上各运行一次。静止轮发压期间准备了变更轮的隔离环境，并运行了本地集成测试。下表保留两次观测差值，测量条件不足以单独估计资料变更的影响。

| 成功操作 P99（ms） | 资料静止 | 持续变更 | 观测差值 |
| --- | ---: | ---: | ---: |
| Feed · 10 | 208.310 | 180.000 | -13.59% |
| Feed · 100 | 206.730 | 181.058 | -12.42% |
| Feed · 500 | 211.986 | 179.542 | -15.30% |
| Feed · 2,000 | 210.931 | 179.709 | -14.80% |
| 通知 · 10 | 1,008.066 | 1,273.275 | +26.31% |
| 通知 · 100 | 966.192 | 1,347.546 | +39.47% |
| 通知 · 500 | 985.488 | 1,282.088 | +30.10% |
| 通知 · 2,000 | 1,000.889 | 1,292.294 | +29.11% |
| 博客详情 | 120.931 | 98.107 | -18.87% |
| 深层评论读取 | 4.973 | 4.888 | -1.71% |
| 评论写入与删除 | 317.678 | 210.738 | -33.66% |
| 发帖 | 229.944 | 163.138 | -29.05% |
| 点赞与取消点赞 | 145.325 | 100.250 | -31.02% |

变更轮 900 次 PATCH 全部写入并在 Social 可见。写入响应 P99 为 120.95 ms，投影可见延迟 P50 为 383.92 ms、P99 为 509.82 ms。结束时核对 12,000 个版本和公开字段，五类差异、待发资料 Outbox、消费者异常记录均为 0。混压中没有主动修复。独立故障注入每类检出 1 条，首次自动修复缺失与落后共 2 条，重跑修复 0 条。同版本差异通过 `review` 单独修复并记录审计。两轮的评论与点赞计数对账无差异，秒杀 MySQL 和 Redis 剩余库存均为 0。静止轮的秒杀确认抽样有 1 笔未在观察期限内取到结果，最终库存核对确认全部 4,500 笔。

原始发压结果、Prometheus 快照、对账记录和复跑脚本保存在项目相邻的 `runtime/user-profile-upgrade/`。两个混压版本的补丁以功能提交 `c23dcca` 为基准。资料静止轮使用并发对账计数修正前的临时代码，压测期间未运行对账或资料消费者。
