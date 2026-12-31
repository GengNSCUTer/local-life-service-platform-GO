#!/usr/bin/env bash
# Sourced only by HMDP_REDEMPTION_TEST=1 scripts/stage7-local.sh payment.
# Keep stage 8's application databases, authenticated Redis and workers separate.
check_redemption_fixture() {
    set +x
    umask 077
    : "${ETCD_BIN_DIR:?set ETCD_BIN_DIR to the local etcd release directory}"
    [[ -x "$ETCD_BIN_DIR/etcd" && -x "$ETCD_BIN_DIR/etcdctl" ]] || {
        echo 'Local etcd and etcdctl are required for Shop RPC' >&2
        return 1
    }
    unset MYSQL_HOST MYSQL_PWD HMDP_PAYMENT_ROLLBACK_BIN_DIR HMDP_TEST_OUTBOX_CRASH
    unset HMDP_JOURNAL_RPC_LISTEN HMDP_JOURNAL_RPC_TARGET HMDP_JOURNAL_RPC_TLS_DIR
    unset HMDP_JOURNAL_RPC_SERVER_NAME HMDP_JOURNAL_RPC_TRADE_NAME
    unset HMDP_SECKILL_SKEW_UNIFORM_ONLY HMDP_SECKILL_SKEW_BATCH HMDP_SECKILL_SKEW_PARALLELISM
    unset ORDER_TEST_SUBSHARD_SCENARIO TRACE_OTLP_ENDPOINT OBSERVABILITY_ADDR HMDP_SHOP_MYSQL_USER
    export HMDP_KUBERNETES=false
    export WECHATPAY_ENABLED=false MYSQL_TEST_LOGIN_FILE=/dev/null
    export TRADE_PAYMENT_CHANNEL=simulated TRADE_REDEMPTION_ENABLED=false TRADE_REDEMPTION_SALES=false
    export HMDP_SECKILL_CLUSTER_TEST_FAILOVER=false NO_PROXY=127.0.0.1,localhost no_proxy=127.0.0.1,localhost
    # Trade 027 and 029 link to Payment. Order by the entry in Trade, never
    # by the target basename. Reject dangling links and paths outside this tree.
    python3 - <<'PY'
from pathlib import Path
import re

root = Path.cwd() / "migrations"
for domain, expected in {
    "": None,
    "trade": [1, 2, 5, 6, 7, 9, 10, 13, 16, 18, 19, 20, *range(26, 37)],
    "payment": list(range(1, 14)),
}.items():
    versions = []
    for sql in sorted((root / domain).glob("*.sql")):
        if not sql.is_file() or root not in sql.resolve().parents or not re.fullmatch(r"[0-9]{3}_.+\.sql", sql.name):
            raise SystemExit(f"Invalid migration: {sql}")
        versions.append(int(sql.name[:3]))
    if expected and versions != expected:
        raise SystemExit(f"Review TEST-003 migration versions for {domain}: {versions}")
PY
}

check_redemption_redis_pid() {
    local actual
    actual=$("$redis_bin/redis-cli" --raw -h 127.0.0.1 -p "$2" INFO server |
        awk -F '[:\r]' '$1 == "process_id" {print $2}')
    [[ "$actual" == "$1" ]] || { echo "Unexpected Redis process on port $2" >&2; return 1; }
}

verify_redemption() {
    local delivery=$1 provider=$2 accounting=$3 db sql
    local -x REDIS_PASSWORD= SECKILL_REDIS_CLUSTER_ADDRS=
    # Bash 5.0 still exports the outer value after unsetting a local shadow.
    # Save and remove the exported variable itself for the isolated nodes.
    local stage8_redis_cli_auth=$REDISCLI_AUTH
    local cluster_replicas=0
    local -a seckill_redis=("$redis_bin/redis-cli" --raw -h 127.0.0.1 -p "$((port+11))")
    local -a voucher_redis=("$redis_bin/redis-cli" --raw -h 127.0.0.1 -p "$((port+12))")
    unset REDISCLI_AUTH
    start_redis "$work/source/seckill" seckill_redis "$((port+11))"
    start_redis "$work/source/voucher" voucher_redis "$((port+12))"
    start_cluster

    for db in p3legacy p3partial p3trade p3seckill p3skew; do
        "${mysql[@]}" -e "CREATE DATABASE $db CHARACTER SET utf8mb4;
            GRANT SELECT, INSERT, UPDATE, DELETE ON $db.* TO '$MYSQL_USER'@'127.0.0.1';"
        for sql in migrations/trade/*.sql; do
            # The original suites must work on their pre-experiment schemas.
            if [[ $sql == migrations/trade/035_growth.sql ]]; then break; fi
            if [[ $sql == migrations/trade/032_redemption.sql ]]; then
                case "$db" in
                    p3legacy) break ;;
                    p3partial)
                        # Simulate DDL interruption after the first two tables.
                        awk '/^CREATE TABLE / && ++n == 3 {exit} {print} END {if (n != 3) exit 1}' "$sql" |
                            "${mysql[@]}" "$db"
                        break ;;
                esac
            fi
            "${mysql[@]}" "$db" < "$sql" >/dev/null
        done
    done
    "${mysql[@]}" -e "GRANT SELECT ON performance_schema.global_status TO '$MYSQL_USER'@'127.0.0.1';
        CREATE DATABASE p3payment CHARACTER SET utf8mb4;
        GRANT SELECT, INSERT, UPDATE, DELETE ON p3payment.* TO '$payment_user'@'127.0.0.1';"
    for sql in migrations/payment/*.sql; do "${mysql[@]}" p3payment < "$sql" >/dev/null; done

    # Stock initialization needs tb_shop, available in the fresh shared stage 7 DB.
    # Run packages serially because Voucher and Seckill both write to p3trade.
    # The Redis capacity case runs a one-second smoke check per rate only.
    local prefix="$MYSQL_USER:$MYSQL_PASSWORD@tcp($MYSQL_ADDR)"
    local log="$work/redemption-integration.log"
    local experiment_cases='^TestExperiment(MixedBatchAndPayment|ExpiredCompensation|SingleOrderPriceChoice|ReportMySQL|MarkedReservationGuards|MarkedReplayGuards|ClusterLifecycle)$|^TestCampaignServiceMySQL$'
    HMDP_REDEMPTION_LEGACY_DSN="$prefix/p3legacy?parseTime=true" \
    HMDP_REDEMPTION_PARTIAL_DSN="$prefix/p3partial?parseTime=true" \
    HMDP_GROWTH_TEST_DSN="$prefix/p3trade?parseTime=true" \
    HMDP_REDEMPTION_TEST_DSN="$prefix/p3trade?parseTime=true" \
    HMDP_REDEMPTION_PAYMENT_DSN="$payment_user:$payment_password@tcp($MYSQL_ADDR)/p3payment?parseTime=true" \
    HMDP_SECKILL_TEST_DSN="$prefix/p3seckill?parseTime=true" \
    HMDP_SECKILL_TEST_REDIS_ADDR="127.0.0.1:$((port+11))" \
    HMDP_SECKILL_SKEW_DSN="$prefix/p3skew?parseTime=true" \
    HMDP_SECKILL_CLUSTER_TEST_ADDRS="$SECKILL_REDIS_CLUSTER_ADDRS" \
    HMDP_ADMISSION_TEST_CLUSTER_ADDRS="$SECKILL_REDIS_CLUSTER_ADDRS" \
    HMDP_ADMISSION_TEST_PASSWORD="$REDIS_PASSWORD" \
    HMDP_ADMISSION_TEST_ADDR= \
    HMDP_SUBSHARD_BENCH_ADDRS="$SECKILL_REDIS_CLUSTER_ADDRS" \
    HMDP_SUBSHARD_BENCH_LAYOUT=four HMDP_SUBSHARD_BENCH_SECONDS=1 \
    HMDP_VOUCHER_TEST_DSN="$prefix/$MYSQL_DATABASE?parseTime=true" \
    HMDP_VOUCHER_TEST_REDIS_ADDR="127.0.0.1:$((port+12))" \
    HMDP_PAYMENT_DELIVERY_TEST_DB="$delivery" \
    HMDP_TEST_PROVIDER_DSN="$prefix/$provider?parseTime=true" \
    HMDP_TEST_ACCOUNTING_DSN="$prefix/$accounting?parseTime=true" \
    GOFLAGS=${redemption_goflags:-} go test -count=1 -v -race -p=1 -skip "$experiment_cases" ./internal/seckill ./internal/payment ./internal/voucher ./internal/app ./internal/paymentsaga 2>&1 |
        redemption_results "$log" 5
    if [[ "$experiment_test" == 1 ]]; then
        verify_experiment "$prefix/p3trade?parseTime=true&loc=UTC" "127.0.0.1:$((port+11))"
    fi
    if [[ "$campaign_test" == 1 ]]; then verify_campaign; fi
    export REDISCLI_AUTH="$stage8_redis_cli_auth"
    local test
    for test in TestAdmissionRedis TestAdmissionAdaptiveRedis TestAdmissionFeedbackRedis; do
        [[ $(grep -c "^--- PASS: $test " "$log") == 1 ]] || { echo "Expected one PASS for $test" >&2; return 1; }
    done
    for test in TestReviewTrade TestDashboardTrade TestGrowthConfirmationTrade; do
        grep -q "^--- PASS: $test " "$log" || { echo "Missing $test" >&2; return 1; }
    done
    echo 'PASS: Trade 034 review, dashboard and confirmation race tests'
    for test in TestRestockClusterRecovery TestRestockClusterDispatchAndClick TestRestockClusterDisabledAndPending TestRestockRepairCluster TestRestockClusterPendingProgress; do
        grep -q "^--- PASS: $test " "$log" || { echo "Missing $test" >&2; return 1; }
    done
    echo 'PASS: TEST-003 race suite, five packages and no skipped tests'
}

redemption_results() {
    local log=$1 expected=$2
    awk '/^[[:space:]]*--- (PASS|FAIL|SKIP): |^=== RUN |^ok[[:space:]]|^FAIL|^WARNING: DATA RACE/ {print; fflush(); next}
         /^[[:space:]]*stock_skew_test\.go:[0-9]+: spread=(true|false) parallel=[0-9]+ batch=[0-9]+ confirmed=[0-9]+ elapsed=([0-9]+m)?[0-9]+(\.[0-9]+)?s throughput=[0-9]+\/s window_p99=([0-9]+m)?[0-9]+(\.[0-9]+)?(ns|µs|ms|s) fallbacks=[0-9]+\/[0-9]+ tail_fallbacks=[0-9]+ waits=[0-9]+ wait_ms=[0-9]+$/ ||
         /^[[:space:]]*stock_skew_test\.go:[0-9]+: remaining=[0-9]+ confirmed=[0-9]+ claims=[0-9]+ failed=[0-9]+ error=<nil>$/ {print; fflush(); next}
         match($0, /[a-zA-Z0-9_]+\.go:[0-9]+:/) {
             where = substr($0, RSTART, RLENGTH)
             reason = "diagnostic omitted"
             if (match($0, /Error [0-9][0-9][0-9][0-9] \([0-9A-Z]+\)/)) reason = substr($0, RSTART, 10)
             else if ($0 ~ /context deadline exceeded/) reason = "deadline exceeded"
             else if ($0 ~ /connection refused/) reason = "connection refused"
             else if ($0 ~ /i\/o timeout/) reason = "I/O timeout"
             else if ($0 ~ /NOAUTH|WRONGPASS|ERR AUTH/) reason = "Redis authentication error"
             else if ($0 ~ /rpc error: code = /) reason = "RPC error"
             print "    " where " " reason
         }' | tee "$log"
    if grep -Eq '^[[:space:]]*--- SKIP:' "$log" || [[ $(grep -c '^ok[[:space:]]' "$log") != "$expected" ]]; then
        echo "TEST-003 requires $expected successful package(s) and no skipped tests" >&2
        return 1
    fi
}

start_redemption_shop() {
    local shop_port=$((port+20)) retry shop_password
    local client="http://127.0.0.1:$((port+22))" peer="http://127.0.0.1:$((port+23))"
    shop_password=$(openssl rand -hex 32)
    "${mysql[@]}" -e "CREATE DATABASE p3shop CHARACTER SET utf8mb4"
    "${mysql[@]}" p3shop < migrations/004_shop.sql
    "${mysql[@]}" <<SQL
CREATE USER 'p3shop_reader'@'127.0.0.1' IDENTIFIED BY '$shop_password';
GRANT SELECT ON p3shop.tb_shop TO 'p3shop_reader'@'127.0.0.1';
SQL
    "${mysql[@]}" p3shop -e "INSERT INTO tb_shop_type(id,name) VALUES (1,'Fixture');
        INSERT INTO tb_shop(id,name,type_id,images,address,x,y) VALUES (1,'Pilot',1,'','Local',0,0);"
    go build -o "$work/shop" ./app/shop/rpc
    # Local Shop RPC requires discovery even when Trade uses its loopback address.
    "$ETCD_BIN_DIR/etcd" --data-dir "$work/etcd-data" --listen-client-urls "$client" --advertise-client-urls "$client" \
        --listen-peer-urls "$peer" --initial-advertise-peer-urls "$peer" --initial-cluster "default=$peer" > "$work/etcd.log" 2>&1 &
    etcd_pid=$!
    for retry in {1..60}; do
        kill -0 "$etcd_pid"
        if curl -fsS --max-time 1 "$client/health" >/dev/null 2>&1; then break; fi
        sleep .2
    done
    curl -fsS --max-time 2 "$client/health" >/dev/null
    # The Trade fixture already points at this loopback endpoint. Share its
    # caller token directly through the private configuration files.
    grep '^CallerToken: ' "$work/trade.yaml" > "$work/shop.yaml"
    cat >> "$work/shop.yaml" <<YAML
Name: shop.rpc
Mode: test
ListenOn: 127.0.0.1:$shop_port
Health: false
DevServer:
  Enabled: false
Etcd:
  Hosts: [127.0.0.1:$((port+22))]
  Key: hmdp.shop.redemption
MySQL:
  Addr: $MYSQL_ADDR
  User: p3shop_reader
  Password: "$shop_password"
  Database: p3shop
StoreRedis:
  Addr: $REDIS_ADDR
  Password: "$REDIS_PASSWORD"
YAML
    "$work/shop" -f "$work/shop.yaml" > "$work/shop.log" 2>&1 & shop_pid=$!
    for retry in {1..100}; do
        kill -0 "$shop_pid"
        if (true >/dev/tcp/127.0.0.1/"$shop_port") 2>/dev/null &&
            "$ETCD_BIN_DIR/etcdctl" --endpoints="$client" --command-timeout=2s get hmdp.shop.redemption/ --prefix |
            grep -Fxq "127.0.0.1:$shop_port"; then return; fi
        sleep .2
    done
    echo 'Local Shop RPC did not start' >&2
    return 1
}

run_redemption_saga() {
    echo 'Starting local redemption pilot after Stage 8 inventory audit'
    stop "$api_pid"; api_pid=
    stop "$trade_pid"; trade_pid=
    start_redemption_shop
    export TRADE_REDEMPTION_ENABLED=true TRADE_REDEMPTION_SALES=true
    if [[ "$restock_test" == 1 ]]; then
        # Route V2 keys on the authenticated stage 8 Redis. The unauthenticated
        # cluster belongs exclusively to the worker-free race fixtures.
        [[ -z $SECKILL_REDIS_CLUSTER_ADDRS && -n $REDIS_PASSWORD ]]
        export TRADE_RESTOCK_ENABLED=true SECKILL_REDIS_SHARDED=true
    fi
    start_trade_gateway 2>/dev/null
    seed_sessions 5 > "$work/sessions.log"
    start_worker
    start_redemption_payment_worker
    run_payment_contract TestRedemptionSaga "$work/redemption-acceptance.log"
    if [[ "$restock_test" == 1 ]]; then
        run_payment_contract TestRestockSaga "$work/restock-acceptance.log"
    fi
}

start_redemption_payment_worker() {
    MYSQL_DATABASE=$payment_db MYSQL_USER=$payment_user MYSQL_PASSWORD=$payment_password \
        "$work/payment-worker" > "$work/payment-worker-redemption.log" 2>&1 & second_worker_pid=$!
    local retry
    for retry in {1..100}; do
        kill -0 "$second_worker_pid"
        if grep -q 'Payment worker started' "$work/payment-worker-redemption.log"; then
            kill -0 "$worker_pid" "$shop_pid" "$etcd_pid"
            return
        fi
        sleep .2
    done
    echo 'Local Payment worker did not start' >&2
    return 1
}
