# 分库、数据切换与公开资料同步

| 服务 | 逻辑库及运行账号 | 持有的数据 |
| --- | --- | --- |
| User RPC、User Worker | `hmdp_user` | `tb_user`、资料版本及 `user_profile_outbox` |
| Shop RPC | `hmdp_shop` | 店铺、类目、`shop_geo_versions` |
| Trade RPC、Trade Worker | `hmdp_trade` | 优惠券、秒杀活动、订单、库存桶、补偿、库存初始化任务、门店授权、核销规则、权益与回执 |
| Social RPC、Social Worker | `hmdp_social` | 帖子、评论、关注、互动计数、特别关注、消息与待发事件、Feed 已看位置和 Fanout 状态、`social_user_profiles` |
| Payment RPC、Worker 和渠道回调 | `hmdp_payment` | 付款尝试、退款、流水、凭证与对账差异 |

## 共享库初始化与升级

先确认目标。`cmd/all`、`cmd/api` 和 `cmd/worker` 使用共享库，按 [README](../README.md#本地快速启动) 运行 [migrations 根目录](../migrations) 的 25 份 SQL，顺序为 001 至 024、029。025 至 028 只在领域子目录中出现。共享库的 `shop_geo_versions` 在 [008](../migrations/008_social.sql) 创建。请勿再执行分库 Shop 的 008，也不要把五个子目录递归导入同一个库。

- **初始化空库前**，核对连接、库名和空表状态。完成后逐份核对建表和变更结果，启动服务验证就绪。迁移不填充商户和券样本。
- **升级已有共享库时**，对照上次发布清单、`SHOW CREATE TABLE`、索引和数据变更核实缺失项。先阻断新写、排空异步任务、停后台进程，再按[备份与试恢复](#五域迁移与试恢复)留存状态。只顺序执行确认尚未应用的 SQL。遇到部分成功的 DDL，先核对实际结构，在副本上验证修复步骤后再继续。已恢复写入时按[回退边界](#回退边界)处理。
- **准备拆库时**，为安装或复制流程提供全新目标库。已有领域库按本页对应章节升级。要体验国内样本可单独用[上海餐饮点位](#上海餐饮门店公开样本)验证门店服务，或打开[叮咚买菜离线问答](architecture.md#叮咚买菜公开数据离线问答)。二者都无需写入现有业务库。

## 从共享库迁移

从仓库根目录运行[迁移脚本](../scripts/migrate-domain-mysql.sh)。准备 Bash、MySQL 8 的 `mysql` 与 `mysqldump` 客户端和专用迁移账号，将权限为 0600 的客户端配置文件路径保存到 `MIGRATION_CNF`。目标前缀以小写字母开头，最多 40 个小写字母、数字或下划线。安装空环境与复制旧库二选一，五个目标库都必须不存在。脚本不创建运行账号。

```bash
# 安装空库，前缀 hmdp
scripts/migrate-domain-mysql.sh "$MIGRATION_CNF" install hmdp
```

安装模式成功时应分别看到五条 `Installed`。复制模式在同一 MySQL 实例操作，复制前确认源库已应用根目录 001 至 024 和 [029](../migrations/029_social_messages.sql)，备份目录尚未创建。先停止 HTTP 写入，按[社交升级与回退](social.md#升级与回退)排空待发事件，再停止后台任务。记录 Kafka 位点、Redis 持久化位置、库存及未完成任务。保持两侧停写。

```bash
# 参数依次为目标前缀、源库名和备份目录
scripts/migrate-domain-mysql.sh "$MIGRATION_CNF" copy hmdp hmdp "$BACKUP_DIR"
test -f "$BACKUP_DIR/complete"
```

复制模式校验源表归属和孤儿行，保存 `source.sql` 与外键清单。四个有源数据的领域先建基础表，Social 的 029 在复制前执行。随后按主键顺序导出、导入，逐表比对行数、数据、自增水位和外键，最后补装分库扩展。Payment 初始化为空库。源数据迁移成功应有四条 `Copied and verified`、一条 `Installed`，且 `complete` 内容为目标前缀。标记只表示脚本成功，还需试恢复备份、核对账号权限并[首次导入资料](#首次导入资料)后才能切换。失败时保持停写，保留源库、失败现场和备份，修正原因后换新前缀和新备份目录重试。

以下示例使用前缀 `hmdp`。预先创建受限运行账号并替换 `APP_HOST`，分别授予所属库的 CRUD 权限。授权时转义库名中的下划线，用独立连接执行 SHOW GRANTS 并验证跨库读取被拒绝。

```sql
GRANT SELECT, INSERT, UPDATE, DELETE ON `hmdp\_user`.* TO 'hmdp_user'@'APP_HOST';
GRANT SELECT, INSERT, UPDATE, DELETE ON `hmdp\_shop`.* TO 'hmdp_shop'@'APP_HOST';
GRANT SELECT, INSERT, UPDATE, DELETE ON `hmdp\_trade`.* TO 'hmdp_trade'@'APP_HOST';
GRANT SELECT, INSERT, UPDATE, DELETE ON `hmdp\_social`.* TO 'hmdp_social'@'APP_HOST';
GRANT SELECT, INSERT, UPDATE, DELETE ON `hmdp\_payment`.* TO 'hmdp_payment'@'APP_HOST';
```

本机 [User RPC YAML](../app/user/rpc/etc/user.yaml) 默认指向共享库。切换时在独立配置中修改 `MySQL` 的地址、用户和库名，设置 `ProfileOutbox: true`，用 `-f` 指定配置。Shop RPC 使用 `HMDP_SHOP_MYSQL_ADDR`、`HMDP_SHOP_MYSQL_USER`、`HMDP_SHOP_MYSQL_DATABASE` 和 `MYSQL_PASSWORD`。其他进程按域配置 `MYSQL_ADDR`、`MYSQL_DATABASE`、`MYSQL_USER` 和 `MYSQL_PASSWORD`。不要让多个进程继承同一个域的连接信息。

## 五域迁移与试恢复

当前五域共 58 份 SQL。下表按目录核对文件名编号，跳号是正常的。迁移脚本按 User、Shop、Trade、Social、Payment 的顺序创建空目标库。已有业务数据的跨域升级另按下文的依赖顺序执行。

| 目录 | 文件编号 | 数量 |
| --- | --- | ---: |
| [User](../migrations/user) | 003、025–027 | 4 |
| [Shop](../migrations/shop) | 004、008 | 2 |
| [Trade](../migrations/trade) | 001、002、005–007、009、010、013、016、018–020、026–036 | 23 |
| [Social](../migrations/social) | 008、011、012、014、015、017、021–030 | 16 |
| [Payment](../migrations/payment) | 001–013 | 13 |

**先停写，再验证备份。** 新装见[从共享库迁移](#从共享库迁移)。已有分库按下表各节阻断新写、排空在途任务、记录库存与位点，再停写进程。保持停写，锁定受影响的运行账号，核实无遗留连接，间隔一秒两次检查待办为零。每阶段先备份受影响的库，恢复到不同的空库，核对通过再执行增量 SQL。

下例只演示一个库。`SOURCE_DB` 为已核准的源库名，`BACKUP_DIR` 为尚不存在的私有目录。`MIGRATION_CNF` 连接源实例，`RESTORE_CNF` 仅连接独立的试恢复实例，两份客户端配置权限均为 0600。确认目标实例无业务数据，`restore_check` 不存在。多库需分别指定新的目录和目标库名，备份期间禁止 DDL。

```bash
(
  set -eu
  umask 077
  mkdir "${BACKUP_DIR:?}"
  dump="$BACKUP_DIR/domain.sql"
  mysqldump --defaults-file="${MIGRATION_CNF:?}" --single-transaction --hex-blob \
    --skip-dump-date --set-gtid-purged=OFF --no-tablespaces --triggers "${SOURCE_DB:?}" > "$dump"
  test -s "$dump"
  sha256sum "$dump" > "$dump.sha256"
  sha256sum -c "$dump.sha256"
  mysql --defaults-file="${RESTORE_CNF:?}" -e \
    'CREATE DATABASE restore_check DEFAULT CHARSET utf8mb4 COLLATE utf8mb4_0900_ai_ci'
  mysql --defaults-file="$RESTORE_CNF" restore_check < "$dump"
)
```

逐表比对定义、触发器、行数、全量数据摘要和自增水位。升级后按原列重读旧记录，先用只读连接验证备份库能读回原数据，再切回升级库核对兼容查询。任一步失败都保持停写，保留备份及失败记录，检查已提交的 DDL。只有确证升级后尚无新写且配套状态一致，才可按[回退边界](#回退边界)恢复。已有新写或无法排除时，保留新旧数据并向前修复。

### 2026 年 12 月 31 日五域 SQL 验收

MySQL 8.0.33，源码清单 `4fe42c9b23f2`，本机隔离实例仅用 Unix socket，未启用 binlog。新装五库执行 58 项迁移。另建带样本的旧分库，起点为 User 027、Shop 008、Payment 010、Trade 031、Social 029。以下六阶段顺序执行 9 个迁移文件。

| 阶段 | 增量顺序 | 每阶段试恢复 |
| --- | --- | --- |
| 1 | [Payment 011、012、013，再 Trade 032](#核销迁移与授权) | Payment、Trade 各 1 份 |
| 2–5 | Trade [033](#退券提醒迁移与回退)、[034](#经营看板迁移与回退)、[035](#低峰实验迁移与回退)、[036](#活动审批迁移与回退)，各一阶段 | Payment、Trade 各 1 份 |
| 6 | [Social 030](#特别关注消息迁移与回退) | Social 1 份 |

11 份备份均完成试恢复、旧列数据核对和新写前切读。每阶段写入样本后，演练程序均拒绝切回旧快照，重启同一 MySQL 实例后先验证只读查询再允许写入。五域最终表定义及触发器与新装一致。新装、旧库建成和最终重启后，各验证 5 个运行账号访问其余 4 库，共 60 次跨库读均被拒绝。`runtime/p11-verify.DfnRu4/job-383al8tr` 退出 0，`runtime/p11-migrate.g63rsf/run-s0kwgbmu/result.json` 为 `MYSQL_ONLY_OK` 且清理完成。只验证了 SQL 客户端切读和数据库重启，未演练共享库复制、真实 Worker 排空、应用回滚或 Redis、Kafka 恢复。

**保留两轮失败。** 同一迁移证据目录下，`run-2efasr4n` 因 `mysqldump` 不支持 `[client]` 下的 `connect-timeout` 失败，改为只在 `[mysql]` 设置。`run-ijn0y7oq` 因 Trade 恢复定义不一致停止。`probe-z01r7bhu` 复现旧库 21 张表中仅 `tb_voucher` 存在差异。

最终 5 份 Trade 恢复只允许这一处等价写法。源表与恢复表默认字符集和全部字符列都须为 `utf8mb4`、排序规则 `utf8mb4_general_ci`。仅在第 3 至 5 列 `title varchar(255)`、`sub_title varchar(255)`、`rules varchar(1024)` 的类型后各补一次 `CHARACTER SET utf8mb4`，整份 `SHOW CREATE TABLE` 结果须逐字节相同。其他表及其余 6 份备份均严格比对，不忽略其他差异。

### 2026 年 12 月 31 日同库升级与切换回退

另用[同版源码](performance.md#2026-年-12-月-31-日阶段-11-同版合并回归与补验)在本机隔离环境启停真实 Worker。以下作业均在 `runtime/p11-verify.DfnRu4/`，按上海时间记录。核对各作业的 `evidence/events.jsonl`、`summary.json` 和 `exit.json`。回退保留新表与已写数据，未覆盖恢复旧库、回拨位点或部署旧二进制。

**Social。** `job-ughif13_` 在启动 Kafka 时因 `nonlocal_listener` 退出 1，尚未启动 Worker。默认 JMX 配置是可能来源，原记录未标明异常端口或具体组件。重跑显式设置 `KAFKA_JMX_OPTS=-Djava.awt.headless=true`，不传 `JMX_PORT`，保留原监听检查。`job-70u9ls6y`（10:54:45–10:56:20）退出 0，不能据此确定首轮原因。

按[特别关注消息迁移与回退](#特别关注消息迁移与回退)，同一库依次运行 029 串行、030 分片、030 串行，每次只运行一个 Social Worker。029 停写后试恢复并核对 21 张旧表。共 14 次排空检查，其中 5 次在 Worker 停止后，每次连续两次核对 SQL 待办与 Kafka 位点。9 篇帖子、40 条消息输入含重放，最终 804 条通知、3 条已读，2 个分片任务共 9 片完成。另抽查 4 个用户的 Redis Feed 推送。业务请求由本地助手直接调用 Social 服务，未走 HTTP 或 RPC，不能替代[消息延迟验收](performance.md#特别关注分片正式轮)。

**Trade 与 Payment。** `job-kau3k05n`（10:57:27–11:06:37）退出 0。从 Payment 013、Trade 032 的核销和退款记录起，依次升级 Trade 033、034、035、036。每次先停 Gateway、排空，再停两域 RPC 与 Worker，分别备份两库并试恢复。4 次升级共 8 份试恢复，逐次复核旧列和旧单。13 组开关配置下记录了 53 个演练事件，使用本地 Kafka、认证单机 Redis 和模拟支付。

- 033 停入口时仍有 1 条提醒待派发，保持销售和提醒开启，待补偿和待派发连续两次归零后才关闭并重启。034 关闭经营写入，035 先停售再关实验，均保留原单、核销回执与退款记录。
- 036 先关助手、保留普通表单，停售重启后原发布收据可重放，新发布被拒。关闭表单后对旧单退款并重放，同一笔 1,800 分退款只记一次。最终 8 单，模拟收款 5 笔共 7,100 分、退款 3 笔共 4,450 分，核销回执 2 份。提醒、退券补偿、Redis 待确认及审批待审计均为零。以上未验证真实渠道、跨节点切换或集群滚更。

## 核销迁移与授权

共享库沿用根目录迁移。新版 Payment RPC、Worker 和渠道回调进程启动时均[检查策略列和模拟扣款时间](../internal/payment/service.go)，即使不开核销也需要 Payment 011 和 013。启用[独立查账监听](payments.md#只读查账通道)还会检查 012 索引。上面的 `install` 与 `copy` 会在新建领域库应用各域扩展，完成后只需核对结构。以下增量命令仅适用于已到 Payment 010、Trade 031 的独立领域库。用迁移账号核准目标实例，确认 `MIGRATION_CNF` 和两个库名，禁止在共享库执行。

1. 停止创建、抢券、付款、取消、退款、回调、模拟扣款、授权和核销等写入口，待预占、消息和补偿排空，记录未决单、库存、Redis 持久化位置、Kafka 位点和两域 Outbox。停止两域 Worker 及其余写进程，备份两库，在独立库试恢复并逐表比对表名和行数。迁移期间保持停写。
2. 部署新版前，从仓库根目录依次执行 Payment [011](../migrations/payment/011_redemption_policy.sql)、[012](../migrations/payment/012_journal_lookup.sql)、[013](../migrations/payment/013_simulated_capture_time.sql)，最后执行 [Trade 032](../migrations/trade/032_redemption.sql)。已运行核销试点的库只补缺少的迁移，勿重复执行。两库在不同实例时分别使用对应的客户端配置。

```bash
mysql --defaults-file="${MIGRATION_CNF:?}" "${PAYMENT_DB:?}" < migrations/payment/011_redemption_policy.sql &&
mysql --defaults-file="${MIGRATION_CNF:?}" "${PAYMENT_DB:?}" < migrations/payment/012_journal_lookup.sql &&
mysql --defaults-file="${MIGRATION_CNF:?}" "${PAYMENT_DB:?}" < migrations/payment/013_simulated_capture_time.sql &&
mysql --defaults-file="${MIGRATION_CNF:?}" "${TRADE_DB:?}" < migrations/trade/032_redemption.sql
```

3. 核对 `payment_attempts.redemption_policy` 默认空串、旧尝试策略未变。检查 `payment_journals` 的 `idx_payment_journal_payment (payment_id, id)` 和 `simulated_channel_payments.captured_at DATETIME(3) NULL`，旧行未知时间保留空值。复核两库原表行数。逐表核对 032 的七张表、列、外键和唯一键，特别是一单一权益、每权益一回执和操作人加请求号唯一。分库 Trade RPC 和 Worker 只在启动时探测结构，关闭核销时也会检查。完全没有 032 时仅可关闭核销并按旧模式运行，部分表或必需列缺失时启动失败。**所有在 032 前启动的 Trade RPC 和 Trade Worker 实例均须重启**，确认新版本就绪后再放行。详见[支付升级与停售](payments.md#核销试点的支付与停售)。
4. DDL 可分条提交。中断后保持停写，按实际结构核对已提交语句，仅补缺失部分。无法安全补齐且尚未恢复写入时，按同一备份点恢复两库及配套状态，复核位点和库存后再启服务。恢复写入后保留增量表、策略和流水，按订单对账并向前修复，不能直接恢复旧快照。

试点前先确认 Shop 有对应门店、User 有对应账号。由授权维护人员在 Trade 预置 `merchant_shops` 的 `shop_id`、`owner_id`，初始 `active=true`、`version=1`。变更店主或停用、恢复门店时保留原行，递增版本、更新 `updated_at`，在同一事务写 `merchant_authorization_audit` 记录主体、请求号、门店、目标用户、动作、版本、结果和时间。店主通过[店员管理接口](orders.md#店员管理)维护 `merchant_staff`。取码仅在 `redemption_codes` 保存码摘要、绑定与时间，过期后保留绑定供重试核对。

## 退券提醒迁移与回退

仅对已完成[核销迁移](#核销迁移与授权)的 Trade 独立库执行。新装库若已有 [033](../migrations/trade/033_restock.sql)，只核对结构。`TRADE_RESTOCK_ENABLED` 默认 `false`，共享库不启用。

1. 阻断新增写入，停旧 RPC、共享入口和手工 `repair-seckill -apply`，让原 Worker 消化在途订单和旧待补偿。排空后停所有旧 Worker，确认没有其他写入者，按上节备份、试恢复并记录库存和位点。未清的补偿先在原配置下解决。
2. 保持停写，用已核准的迁移账号在项目根目录执行一次。

```bash
mysql --defaults-file="${MIGRATION_CNF:?}" "${TRADE_DB:?}" < migrations/trade/033_restock.sql
```

3. 核对原表行数和 `seckill_order_resolutions.restock_cutoff`。旧行保持 `NULL`，不补发。新事件的截止序号为 0 表示退券时无人排队。检查 `restock_subscriptions` 按券和用户唯一、`restock_events` 按订单唯一、`restock_alerts` 按事件和用户唯一。DDL 中断按上节处理。
4. 同步更新 Trade RPC 和全部 Trade Worker，禁止与旧版混跑。各实例同时设置 `TRADE_RESTOCK_ENABLED=true`、`TRADE_REDEMPTION_ENABLED=true`、`TRADE_SIMULATED_PAYMENT=true`，保持 `TRADE_PAYMENT_CHANNEL=simulated`。新建提醒试点券时使用 `SECKILL_REDIS_SHARDED=true` 的 V2 路由，省略 `redisSubShards`。核对结构探测和 Worker 启动成功，更新 Gateway 后最后打开 `TRADE_REDEMPTION_SALES=true`，验证[订阅与提醒](orders.md#退券提醒)。手工修复写入也须使用同一版本和配置。若存在已冻结但未同步的补偿，关闭提醒后强制修复会被拒绝。

**回退提醒前先排空。** 在入口阻断新订阅、下单与取消，停止产生新的超时、支付关单等返库存任务。保留已启用的补偿和派发，维持试点销售开关开启。仅关销售会暂停派发，无法排空。确认在途来源已静止后，在 Trade 库反复核对以下两项。

```sql
SELECT COUNT(*) AS pending_returns FROM seckill_order_resolutions
WHERE restock_cutoff IS NOT NULL AND NOT redis_synced;
SELECT COUNT(*) AS pending_events FROM restock_events WHERE status = 'pending';
```

两项均稳定为零且库存一致后，才可停 Trade Worker、同步关闭 RPC 和 Worker 的提醒开关，再启动并恢复其余流程。非零时检查 Redis、事务失败和事件游标，保持新版重试，禁止手改同步标记、丢弃事件或删表。保留[核销、付款与退款](payments.md#核销试点的支付与停售)所需配置和进程。

## 经营看板迁移与回退

仅用于隔离分库的模拟核销试点。`TRADE_GROWTH_ENABLED` 默认 `false`。先按[核销迁移](#核销迁移与授权)与[退券提醒迁移](#退券提醒迁移与回退)依次完成 Payment 011–013 和 Trade 032、033。应用 033 无需打开提醒开关。共享库不执行本节命令。

1. 阻断新写入，排空在途订单、消息、补偿与已启用的提醒，确认无待办再停旧 RPC、Worker 及手工写入。关闭试点销售与经营开关，保持停写。记录位点，备份两库，试恢复并按表核对行数。已装 [Trade 034](../migrations/trade/034_reviews.sql) 的库只检查结构。其余从仓库根目录对已核准的独立 Trade 库执行一次。

```bash
mysql --defaults-file="${MIGRATION_CNF:?}" "${TRADE_DB:?}" < migrations/trade/034_reviews.sql
```

2. 核对旧行数不变、五张表及外键和唯一约束齐全。`voucher_reviews` 按权益唯一，`redemption_after_sales` 按权益和动作唯一，`growth_operators` 按店和操作人授权，`growth_events` 按来源和事件摘要去重，`growth_exposure_coverage` 按门店和营业日唯一。DDL 中断时按核销迁移的停写恢复规则处理，勿整文件重跑。
3. [Trade RPC 与全部 Trade Worker](../internal/app/trade.go) 使用相同版本和配置，同步启用 `TRADE_GROWTH_ENABLED=true`、`TRADE_REDEMPTION_ENABLED=true`、`TRADE_SIMULATED_PAYMENT=true`，保持 `TRADE_PAYMENT_CHANNEL=simulated`。启动时探测 034 的五张表和列，缺项先修复。配好[只读查账](payments.md#只读查账通道)，更新 Gateway，核对各实例就绪后再放行[曝光和评价](orders.md#曝光与核销后评价)、看板及试点销售。开关不依赖销售，停售时能继续核账。

启用后试点订单的单笔、批量确认和 `claimed` 事件同事务写入，失败一起回滚。领取按订单去重，`exposure` 按用户与请求号摘要去重。旧单不会自动补事件，禁止把订单创建时间代作确认时间。不得混跑缺少记录能力的旧 Worker。回退先关新入口和新下单，排空在途确认后停 Trade 进程，同步关闭经营开关并重启兼容版本。保留五张表、授权历史、原权益、核销、支付退款及相关 Worker。记录停采时段，恢复时核查缺口，不能直接用备份覆盖新数据。

**内部操作边界**

- 独立维护 `growth_operators`，默认没有授权行。只向核准的本店操作人授予 `active=true` 的权限，初始版本 1，变更递增版本，撤权保留原行。店主、店员和顾客身份均不自动获得此权限。[RecordAfterSale](../internal/seckill/review.go) 仅供 Trade 内部调用，无对外 HTTP 或 RPC 写口。每次包括重放都查当前授权，记录操作人、授权版本和请求摘要。每权益版本从 1 起，可以先记 `after_sale` 再以版本 2 记 `reversed`，也可直接以版本 1 冲销。冲销终结后不再追加。同一操作人同请求号仅允许原权益、动作、版本一致的重放。
- 曝光封账由独立核对流程按上海营业日写 `expected_count`，保留 `sealed_at`。依据独立确认的去重事件清单，禁止从同一张事件表反推应有量。没有可靠来源则不封账。未封账或数量不符时[看板保留观测值](payments.md#经营看板口径)，完整分母未知。联调使用模拟请求清单，未接入真实 POS 或外部封账系统。

## 低峰实验迁移与回退

仅限分库模拟核销试点。`TRADE_EXPERIMENT_ENABLED` 默认 `false`。先完成[经营看板迁移](#经营看板迁移与回退)，核实 Trade 034 有效。即便没有发布实验，开关打开后新试点原价单也会带价格标记，不能只更新一台 Worker。

1. 阻断新发布、领资格、下单和其他写入，暂停试点销售。保留现有消费者处理在途确认、补偿、支付与退款，排空后停 Gateway、两域 RPC 和全部 Worker，禁止共享进程或手工任务继续写。记录消费位点，备份两库。把 034 恢复到隔离副本，逐表核对行数并留存订单状态、当前付款关联和账本汇总。
2. 保持停写。确认尚未执行 [035](../migrations/trade/035_growth.sql) 后，在仓库根目录对核准的独立 Trade 库执行一次。DDL 中断先比对结构，按[停写恢复规则](#核销迁移与授权)处理，不整份重跑。

```bash
mysql --defaults-file="${MIGRATION_CNF:?}" "${TRADE_DB:?}" < migrations/trade/035_growth.sql
```

3. 比对旧表行数、订单归属、状态、当前付款及账本。旧 `seckill_orders` 的 `original_cents` 与 `payable_cents` 必须均为 `NULL`，不得按今天的售价回填。核对六张新表及约束。`growth_experiments` 存发布摘要、门店授权版本、时间窗与预留计数，`growth_rules` 存冻结规则。`growth_assignments` 和 `growth_offers` 各按实验与用户唯一，`growth_order_bindings` 限定订单与资格一一对应。`growth_inventory_coverage` 单独保存库存干扰核对结果。
4. 先更新模拟 Payment，再统一更新 [Trade RPC 及全部 Worker](../internal/app/trade.go) 与 Gateway。保留 `TRADE_SIMULATED_PAYMENT=true`、`TRADE_PAYMENT_CHANNEL=simulated`、`TRADE_REDEMPTION_ENABLED=true` 和 `TRADE_GROWTH_ENABLED=true`。两类 Trade 进程同步设 `TRADE_EXPERIMENT_ENABLED=true` 后重启，启动会[探测六表和两列](../internal/seckill/experiment.go)。缺项先补迁移。核准全部实例就绪后再开 `TRADE_REDEMPTION_SALES=true`、发布与[买家入口](orders.md#低峰实验资格与下单)。

**发布与封账权限**

[Assign](../internal/growth/experiment.go) 只供 Trade 内部审批事务使用。035 不直接开放发布接口，升级 036 后可由[店主审批](orders.md#店主预览与发布活动)触发，外部仍不能直接调用分组函数。调用方确认模拟试点已开售，传入可信候选集和已审批参数，任一错误都回滚。锁定启用中的本店店主及授权版本，重试也复核。按操作人和请求号摘要去重，仅同一规格、同一去重候选集可重放。拒绝同店观察窗重叠，交易库 UTC 毫秒时间不得晚于开窗时间。校验券、售价、可售期、使用期、初始化和余量后，在一个事务冻结规则与分组。

剔除已占该券购买资格者，按发布时本店未冲销的历史核销筛选。`new` 从未核销，`recall` 最近一次严格早于发布前 30 天，`off_peak` 包含全部合资格者。门店、实验与用户 ID 各用 8 字节大端编码顺次拼接，按 SHA-256 首位二分，对照与实验各有一半概率，实际人数可不相等。授权、规则版本、分群依据和分组落库，后续行为不重新分组。

独立核对同店同券、同实验版本在完整观察窗内的共用库存是否干扰购买，留存依据摘要、覆盖时间、`affected` 和封账时间。没有可靠依据就不补 `clear`。期末有余量不能排除中途抢空。曝光仍按 034 整店逐日封账，缺任一类证据都按[实验报告规则](#低峰实验报告)限制推断。

**停售与回退**

先阻断内部发布和新入口，关闭 `TRADE_REDEMPTION_SALES`，保留实验、经营、核销和模拟支付开关及消费者，继续处理原单、退款、补偿和查账。核清预占、Outbox、Kafka 在途消息、异常与付款差异后才能停 Trade、统一关闭实验并重启兼容版本。过早关闭会使带标记的在途确认失败。关实验后不能再领资格、优惠下单或读实验报告。保留 035、价格快照、授权历史与绑定，禁止回到不识别新标记和快照的旧版，禁止混跑或用备份覆盖新写入。

## 低峰实验报告

当前启用的本店店主用 `Authorization: Bearer $TOKEN` 请求 `GET /merchant/shops/9/experiments/91/report`，替换门店与实验 ID，不带查询串和请求体。仅限[已启用实验的分库试点](#低峰实验迁移与回退)。[读取前与返回前](../internal/seckill/experiment_report.go)两次校验店主及授权版本，未登录 401，越店、仅有店员权限或授权失效 403。成功 200，仅返回模拟汇总。超过 20,000 名入组用户、50,000 行候选核销或金额溢出返回 422，转线下核账。

- **分母与事件。** [Trade 只读可重复读快照](../internal/growth/report_snapshot.go)以首次读取时间为 `dataCutoff`。两组 `users` 含全部入组者，无访问或无核销者也计入。`offerUsers` 是领到优惠资格的人数，`claimedUsers` 是该券已记录确认事件的人数。曝光按人去重，`observedExposedUsers` 保留观测值，观察未完或所涉上海营业日整店曝光未全部封账核平时 `exposedUsers` 为 `null`。
- **净核销与金额。** 按 `[startsAt, observeUntil)` 内平台同店所有券的核销时间计数，截止快照复核回执、权益、当前模拟付款和绑定，排除已退款或业务冲销，窗后售后也可能改变结果。`redeemedUsers`、`paidCents` 和 `subsidyCents` 覆盖含周末的完整窗口。实收只计有效核销对应的折后付款，不再减补贴。补贴只计本实验有效优惠核销，不计预算预留、仅绑单或已付未用。现金流另查[门店日结](payments.md#门店日结)。
- **时段与样本。** 观察时段按上海周一至周五计次数，`midday` 为 11–14 时，`offPeak` 为 14–17 时，`evening` 为 17–20 时，均含起点不含终点。`allDay` 包含这三段以外的工作日核销。发布前按同类窗口含零值的人均次数方差和最小目标差，取每组下限 `ceil(2 × (1.96 + 0.842)² × 方差 / 目标差²)`，对应双侧 5% 和 80% 把握度。
- **何时只有事实。** 观察未结束、最低样本缺失或任一组不足、库存干扰存在或未知、曝光覆盖未知、发现分组、领用数、确认事件或核销证据不完整，或总入组超过 10,000 人时，只返回事实与 `reasons`，省略 `bootstrap` 和 `estimate`。勿将缺失估计当成零。
- **增量与成本。** 条件齐备才[按组以用户为单位重采样](../internal/growth/report.go)，固定 PCG 参数 34、9，抽 2,000 次，取 2.5% 和 97.5% 分位。新增次数为两组人均次数之差（实验减对照）乘实验组人数。仅当低峰点估计和区间下界均大于零，才给出低峰增量及实验组补贴总分除以低峰新增次数的单位成本。此时全天也须独立满足同样条件才显示全天增量。时段迁移不能证明全天增长，模拟结果不能外推到真实客流或利润。

## 活动审批迁移与回退

仅限独立 Trade 库与模拟支付。`TRADE_CAMPAIGN_ENABLED`（普通表单）和 `TRADE_ASSISTANT_ENABLED`（草案）均默认 `false`。普通表单依赖[低峰实验 035](#低峰实验迁移与回退)，助手还依赖普通表单。须保留实验、经营、核销和模拟支付配置。共享库不执行本节迁移，真实渠道和集群发布未验。

1. 新空库按[分库安装顺序](#从共享库迁移)执行 Trade 全套迁移，核实已含 [036](../migrations/trade/036_campaign.sql)，不要重复建表。已有 035 的库先关闭销售和新写入口，保持兼容消费者排空在途确认、库存补偿、支付和退款，记录位点，停 Gateway、Trade 与 Payment 的 RPC 和 Worker 及手工写入。保持两个新开关关闭。
2. 备份两库。035 含二进制摘要，使用 MySQL 8 `mysqldump --hex-blob`，在隔离副本试恢复，逐表核对行数，记录原实验、分组、优惠、绑定、评价、订单、核销和支付分录摘要。仅在确认尚未执行 036 时，在仓库根目录对核准的独立 Trade 库执行一次。

```bash
mysql --defaults-file="${MIGRATION_CNF:?}" "${TRADE_DB:?}" < migrations/trade/036_campaign.sql
```

3. 保持停写，比对旧表行数和摘要，核对四张新表、约束与索引。若中断，先查实际结构再补缺项，不能整份重跑。只有没有后续写入时才能还原备份。恢复模拟 Payment，更新 Trade RPC、全部 Trade Worker 和 Gateway。两类 Trade 进程同步配置 `TRADE_CAMPAIGN_ENABLED=true` 后重启，[启动检查](../internal/seckill/campaign.go)会探测四表字段。保持助手关闭，核对授权、规则和[预览](orders.md#店主预览与发布活动)，在隔离试验中最后开放 `TRADE_REDEMPTION_SALES=true`。

**受信规则和候选人**

- 由受控运维流程在事务内预置 `growth_campaign_policies` 和 `growth_campaign_candidates`。无公开写接口，不接受模型或表单传入的名单、售价或统计参数。先锁策略再改候选，任何修订都提高 `rule_version`。停用设 `active=false`，保留原行以供重放。
- 每个新实验 ID 对应一家店的一张已初始化的付费试点券。冻结券原价（大于 500 分）、分群、可领取和观察时间、历史方差与最小目标差，固定 60 份、每份 500 分、总预算 30,000 分。策略启用时间早于失效时间和活动开始，均按 UTC 毫秒。`dashboard_date` 为上海营业日。`reference_experiment_id` 为 0 表示无参考，否则必须指向同店另一已发布实验。缺参考仍可用普通表单，助手不会预填。
- [候选集](../internal/growth/campaign_policy.go)按实验和用户唯一，须有 1–10,000 名正整数用户 ID。预览与发布锁定并按用户排序读取。候选者未经分群和购券资格复核，实际入组以发布时 [Assign](../internal/growth/experiment.go) 结果为准。

**审批和审计**

`growth_campaign_approvals` 以操作人和请求号摘要定位，保存店主授权版本、随机数、表单与内容摘要、有效期及发布时间。内容摘要还绑定店主、请求、完整策略和排序后的候选集。发布锁定上述数据，在同一事务完成分组、生成收据和更新成功审计。已有独立实验不能被新审批认领。

[写入审计](../internal/growth/campaign_audit.go)在预览或正常发布的业务事务前向 `growth_campaign_audit` 单独写入 `result=pending` 的记录，记录尝试 ID、操作人、店、实验、版本、请求号摘要、动作与时间。不保存表单原文、候选名单和审批凭据。拒绝或失败回滚后另行更新结果。网关拦截、只读查询和停售只读重放不走此写入路径。进程中断后按操作人与请求摘要核查 `pending`、审批行和实验，未查清前不能当作失败另行发布。只对事务内部 MySQL 1213 死锁最多重试两次，提交结果不明时由店主原样重放。

**回退**先关闭助手并重启，保留普通表单。需停售时关闭 `TRADE_REDEMPTION_SALES`，另行阻断预览入口才能停止新审批写入。保留普通发布入口供已发布收据重放，排空在途请求、核清待定审计后才可关普通表单。两开关全关后也无法通过该入口重放收据。保留 036、035、已发布实验和价格快照，继续处理已受理订单、退款、补偿与核销。仅停用策略不会撤销已发布实验，禁止删表或以备份覆盖新写入。

## 特别关注消息迁移与回退

[消息分片](social.md#特别关注消息分片)仍在试验，正式测量未通过。仅在隔离的 MySQL 8 Social 分库操作。线上保持 `SOCIAL_MESSAGE_FANOUT_ENABLED=false`（默认）。共享库继续按[消息 029](social.md#升级与回退)串行投递，不执行 030。关闭分片的 Worker 不读取两张任务表。

1. 确认独立 Social 库已执行 [029](../migrations/social/029_social_messages.sql) 且[公开资料投影](#首次导入资料)有效。暂停社交写入和手工写入，排空原有 Outbox、Kafka 消费组与 Feed 任务，记录各分区位点。停旧 Worker，备份数据库并试恢复，比对订阅、消息和已读行数。保持停写，在仓库根目录对核准的隔离 Social 库执行 [030](../migrations/social/030_message_fanout.sql)。

```bash
mysql --defaults-file="${MIGRATION_CNF:?}" "${SOCIAL_DB:?}" < migrations/social/030_message_fanout.sql
```

2. 核对旧行不变，`social_special_follows.message_shard` 为 `MOD(user_id, 8)` 生成列，含 `idx_message_followers` 索引。检查 `social_message_fanout_jobs` 和 `social_message_fanout_shards` 的主键、外键与待处理索引。DDL 遇同名对象可能跳过，不能只看退出码。中断时保持停写，核对结构再修复。仅没有后续写入时才可从已验证备份恢复。
3. 所有专用 Social Worker 同时设置 `SOCIAL_PROFILE_PROJECTION=true` 和 `SOCIAL_MESSAGE_FANOUT_ENABLED=true` 后重启。禁止与串行消费者混跑。[启动检查](../internal/social/message_fanout.go)拒绝包含 `tb_user`、`tb_shop` 或 `seckill_orders` 的库，复核资料投影、生成列表达式、列及索引。发现缺项先修复，不能绕过检查。在每个副本核对[三项队列指标](architecture.md#指标和链路)，通过[隔离回归](social.md#分库消息分片回归)后仅放行试验流量。

**回退时先停写，保持分片消费者运行。** 等消息 Outbox 清空、Kafka 各分区提交位点追平末位点，再复查以下三项均为零。已提交位点的任务由分片 Worker 续跑，直接关开关会留下无人处理的任务。

```sql
SELECT COUNT(*) FROM social_message_outbox;
SELECT COUNT(*) FROM social_message_fanout_jobs j
WHERE completed_at IS NULL OR remaining_shards <> 0 OR shard_count NOT IN (1,8)
   OR shard_count <> (SELECT COUNT(*) FROM social_message_fanout_shards s
                      WHERE s.event_id = j.event_id);
SELECT COUNT(*) FROM social_message_fanout_shards s
LEFT JOIN social_message_fanout_jobs j USING (event_id)
WHERE j.event_id IS NULL OR s.due_at IS NOT NULL OR s.attempts <> 0
   OR s.shard >= j.shard_count;
```

未清零时核查失败日志、重试时间、游标与任务布局，恢复兼容的分片 Worker 继续排空。不得删除任务、手改完成数或以回拨位点代替排空。稳定后逐事件核对收件人与已读状态，复查缓存，停全部 Social Worker，统一关闭分片并重启，核对串行投递再恢复写入。保留 030 和已完成任务供重放核对。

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

在隔离 Linux 开发机准备好 MySQL 8、Redis、Kafka、JDK 和 Go 依赖缓存。以下命令用临时实例检查拆库与资料同步，运行前替换路径并确认[脚本端口](../scripts/stage7-local.sh)空闲。

```bash
MYSQL_BIN_DIR=/path/to/mysql/bin REDIS_BIN_DIR=/path/to/redis/bin KAFKA_BIN_DIR=/path/to/kafka/bin \
  scripts/stage7-local.sh microservices-db
```

确认退出码为 0，并在[资料联测](../scripts/microservices-stage7.sh)输出中找到 `PASS: User creation and relay`。失败时查看临时目录中的迁移记录、消费组位点和进程日志，勿用真实库重放测试。

## 上海餐饮门店公开样本

**© [OpenStreetMap 贡献者](https://www.openstreetmap.org/copyright)**。使用 Geofabrik [上海 2026-01-01 快照](https://download.geofabrik.de/asia/china/shanghai/shanghai-260101.osm.pbf)。筛选、映射后的门店数据和种子 SQL 也按 [ODbL 1.0](https://opendatacommons.org/licenses/odbl/1-0/) 开放。再发布时保留署名、来源与许可链接，按同一许可提供衍生数据库或重建所需的修改。门店信息来自众包快照，未核实营业状态。模拟券与商家无关。

[转换脚本](../scripts/public_shops.py) 仅取上海中心片区 WGS84 经度 121.42 至 121.54、纬度 31.18 至 31.27 内的餐厅节点。名称优先取 `name:zh`，缺失时取 `name`。名称和街道必须含汉字，门牌号必填。城市标签存在时须指向上海。用街道和门牌拼接地址，仅给纯数字门牌补“号”。保留 OSM 节点 ID，经度写入 `x`、纬度写入 `y`，无坐标偏移。统一归入“上海餐饮”，不导入图片、联系方式和商户经营数据，表中销量等默认值无统计意义。

在仓库根目录用普通用户运行。转换需要 Python 3.11 以上和 `osmium==4.2.0`。联测需要 Linux、MySQL 8、支持 GEOSEARCH 的 Redis、项目 Go 工具链和已缓存的 Go 依赖。将两个二进制目录变量设为实际路径。以下输出目录仅用于此次演练，别把数据提交到仓库。

```bash
out=../runtime/public-sim/shops
mkdir -p "$out"
curl -fL https://download.geofabrik.de/asia/china/shanghai/shanghai-260101.osm.pbf -o "$out/shanghai-260101.osm.pbf"
python3 -m venv "$out/venv"
"$out/venv/bin/python" -m pip install osmium==4.2.0
python3 -B -m unittest scripts.test_public_shops
"$out/venv/bin/python" scripts/public_shops.py "$out/shanghai-260101.osm.pbf" "$out"
MYSQL_BIN_DIR=/path/to/mysql/bin REDIS_BIN_DIR=/path/to/redis/bin \
  "$out/venv/bin/python" scripts/public_shops_verify.py "$out/shanghai-260101.osm.pbf" "$out"
```

转换前校验固定 SHA-256，内容变化会停止。历史文件不可用时使用已保存的同一快照，不可直接换成 `latest`。输出 `shops.json` 含筛选统计和文件摘要，`shops.sql` 只在当前库为 `hmdp_public_shops` 且店铺、分类、GEO 版本三表为空时插入。只在新建隔离库、无并发写入的情况下执行。[联测脚本](../scripts/public_shops_verify.py) 自动重建相同种子，启动临时 MySQL、三个独立 Redis，仅通过私有 Unix 套接字访问。公开门店和既有 Shop 测试分库，公开门店、Shop 测试、验证码分别用独立缓存。运行结束自动关闭实例并移除临时目录。失败时检查依赖、文件摘要和用例输出，修正后重新运行即可。

2027-01-01 在 Go 1.27.1、MySQL 8.0.33、Redis 7.2.11 上实测。3,898 个餐厅节点中排除窗口外 2,610 个、无中文名 640 个、缺街道或门牌 507 个、无中文街道 5 个。余下 136 个中 43 个没有城市标签，按窗口补上海市。错误库、首次导入、重复导入分别新增 0、136、0 行。搜索“南翔馒头”返回南翔馒头店，详情为上海市豫园路85号。[服务用例](../internal/shop/public_shops_test.go) 在其 5 公里内核对了 97 个点的顺序和距离，每页最多 5 条，共 20 页，第 21 页为空。普通券子用例检查创建、幂等重放、按店查询和不存在店铺拒绝后回滚。成功标志为 `PASS: isolated servers stopped and data removed`。独立的 `stage7-local.sh nearby` 使用合成样本，不能用其吞吐或分页数描述上海数据。
