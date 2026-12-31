#!/usr/bin/env bash
# Internal entry point. nearby-local.sh supplies a clean environment.
set +x +a
set -euo pipefail
umask 077
source scripts/redemption-smoke.sh       # daily_listener verifies /proc socket ownership
source scripts/redemption-integration.sh # redemption_results rejects skipped tests
: "${MYSQL_BIN_DIR:?set MYSQL_BIN_DIR to the MySQL 8 bin directory}"
: "${ETCD_BIN_DIR:?set ETCD_BIN_DIR to the etcd bin directory}"
export REDIS_BIN_DIR=${REDIS_BIN_DIR:-/usr/bin}
for binary in "$MYSQL_BIN_DIR"/{mysql,mysqld} "$ETCD_BIN_DIR"/{etcd,etcdctl} "$REDIS_BIN_DIR"/{redis-cli,redis-server}; do
    [[ -x $binary ]] || { echo "Missing executable: $binary" >&2; exit 2; }
done
port=${STAGE7_BASE_PORT:-29840}
python3 - "$port" <<'PY'
import socket, sys
base = int(sys.argv[1])
if str(base) != sys.argv[1] or not 1024 <= base <= 55525:
    sys.exit("Choose a decimal STAGE7_BASE_PORT between 1024 and 55525")
for offset in [*range(13), 10008, 10009, 10010]:
    with socket.socket() as listener:
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(("127.0.0.1", base + offset))
PY
mysql_addr="127.0.0.1:$((port+1))"
redis_port=$((port+2))
redis_addr="127.0.0.1:$redis_port"
shop_port=$((port+3))
trade_port=$((port+4))
metrics_port=$((port+5))
client="http://127.0.0.1:$((port+6))"
peer="http://127.0.0.1:$((port+7))"
shop_db=p6catalog
trade_db=p6offers
runtime=$(realpath -m -- "${STAGE7_RUNTIME_DIR:-$PWD/runtime}")
mkdir -p -- "$runtime"
work=$(mktemp -d "$runtime/stage7-nearby.XXXXXX")
private="$work/private"
mkdir "$private"
export TMPDIR="$private" GOTMPDIR="$private"
mysql=("$MYSQL_BIN_DIR/mysql" --no-defaults --protocol=socket --socket="$work/mysql.sock" -u root --default-character-set=utf8mb4)
redis=("$REDIS_BIN_DIR/redis-cli" --raw -h 127.0.0.1 -p "$redis_port")
children=()

phase() {
    step=$1
    printf '%s %s\n' "$(date -u +%FT%TZ)" "$step" | tee -a "$work/run.log"
}

stop_last() {
    local pid=${children[-1]} deadline=$((SECONDS+30))
    kill -TERM "$pid" 2>/dev/null || true
    while kill -0 "$pid" 2>/dev/null && (( SECONDS < deadline )); do sleep .2; done
    if kill -0 "$pid" 2>/dev/null; then
        echo "Shutdown timeout for local child $pid" >> "$work/run.log"
        kill -KILL "$pid" 2>/dev/null || true
    fi
    wait "$pid" 2>/dev/null || true
    unset 'children[-1]'
}

cleanup() {
    local status=$?
    trap '' HUP INT TERM
    set +e
    while (( ${#children[@]} )); do stop_last; done
    if (( status )); then
        printf 'FAIL %s (exit %s)\n' "${step:-setup}" "$status" >> "$work/run.log"
        # Private logs can include SQL, credentials and cursor handles.
        grep -hEo 'ERROR [0-9]{4} |MY-[0-9]+|permission denied|address already in use|connection refused|deadline exceeded|NOAUTH|WRONGPASS|NOPERM' \
            "$private"/*.log 2>/dev/null | sort | uniq -c >> "$work/run.log" || true
    fi
    rm -rf -- "$private"
    rm -f -- "$work/mysql.sock" "$work/mysql.sock.lock"
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM
echo "Local validation artifacts: $work"
phase build
{
    go version
    python3 --version
    "$MYSQL_BIN_DIR/mysql" --no-defaults --version
    "$REDIS_BIN_DIR/redis-server" --version
    "$ETCD_BIN_DIR/etcdctl" version
} > "$work/versions.log"
go build -o "$private/shop" ./app/shop/rpc
go build -o "$private/trade" ./app/trade/rpc
go build -o "$private/gateway" ./app/gateway/api

phase mysql
mysqld=("$MYSQL_BIN_DIR/mysqld" --no-defaults --basedir="$(dirname -- "$MYSQL_BIN_DIR")" --datadir="$private/mysql")
"${mysqld[@]}" --initialize-insecure > "$private/mysql.log" 2>&1
"${mysqld[@]}" --bind-address=127.0.0.1 --port="$((port+1))" --mysqlx=OFF --skip-name-resolve \
    --socket="$work/mysql.sock" --pid-file="$private/mysql.pid" --performance-schema=ON \
    --performance-schema-events-statements-history-long-size=10000 --performance-schema-max-sql-text-length=4096 \
    >> "$private/mysql.log" 2>&1 &
children+=("$!")
daily_listener "${children[-1]}" "$((port+1))"
for attempt in {1..100}; do
    if "${mysql[@]}" -e 'SELECT 1' >/dev/null 2>&1; then break; fi
    sleep .2
done
[[ $("${mysql[@]}" -BN -e 'SELECT VERSION()') == 8.* ]]
shop_pass=$(openssl rand -hex 24)
trade_pass=$(openssl rand -hex 24)
test_shop_pass=$(openssl rand -hex 24)
test_trade_pass=$(openssl rand -hex 24)
"${mysql[@]}" 2>> "$private/mysql.log" <<SQL
UPDATE performance_schema.setup_consumers SET ENABLED='YES'
 WHERE NAME IN ('events_statements_current','events_statements_history','events_statements_history_long','statements_digest');
CREATE DATABASE p6shop CHARACTER SET utf8mb4;
CREATE DATABASE p6trade CHARACTER SET utf8mb4;
CREATE DATABASE $shop_db CHARACTER SET utf8mb4;
CREATE DATABASE $trade_db CHARACTER SET utf8mb4;
CREATE USER 'test_shop'@'127.0.0.1' IDENTIFIED BY '$test_shop_pass';
CREATE USER 'test_trade'@'127.0.0.1' IDENTIFIED BY '$test_trade_pass';
CREATE USER 'shop_reader'@'127.0.0.1' IDENTIFIED BY '$shop_pass';
CREATE USER 'trade_reader'@'127.0.0.1' IDENTIFIED BY '$trade_pass';
GRANT SELECT, INSERT, UPDATE, DELETE ON p6shop.* TO 'test_shop'@'127.0.0.1';
GRANT SELECT, INSERT, UPDATE, DELETE ON p6trade.* TO 'test_trade'@'127.0.0.1';
GRANT SELECT ON $shop_db.* TO 'shop_reader'@'127.0.0.1';
GRANT SELECT ON $trade_db.* TO 'trade_reader'@'127.0.0.1';
SQL
for db in p6shop "$shop_db"; do
    for sql in migrations/shop/{004_shop,008_shop_geo_versions}.sql; do "${mysql[@]}" "$db" < "$sql"; done
done
for db in p6trade "$trade_db"; do
    for sql in migrations/trade/*.sql; do "${mysql[@]}" "$db" < "$sql" >/dev/null; done
done

phase redis
redis_pass=$(openssl rand -hex 24)
shop_cache_pass=$(openssl rand -hex 24)
gateway_pass=$(openssl rand -hex 24)
cat > "$private/redis.conf" <<CONF
user default reset on >$redis_pass ~* +@all
user shop on >$shop_cache_pass ~shop:* +ping +hello +client +eval +evalsha +get +set +del +exists +geoadd +geosearch +pexpire
user gateway on >$gateway_pass ~login:token:* +ping +hello +client +eval +evalsha +hget +hmget +pttl +pexpire
slowlog-log-slower-than 1000
slowlog-max-len 8192
CONF
server="$REDIS_BIN_DIR/redis-server"
"$server" "$private/redis.conf" --bind 127.0.0.1 --port "$redis_port" --dir "$private" --save '' > "$private/redis.log" 2>&1 &
children+=("$!")
daily_listener "${children[-1]}" "$redis_port"
redis_cmd() { REDISCLI_AUTH=$redis_pass "${redis[@]}" "$@"; }
run_id=$(redis_cmd INFO server | awk -F '[:\r]' '$1=="run_id" {print $2}')
[[ $run_id =~ ^[0-9a-f]{40}$ ]]
nodes=()
for offset in 8 9 10; do
    node=$((port+offset))
    nodes+=("127.0.0.1:$node")
    mkdir "$private/$node"
    "$server" --bind 127.0.0.1 --port "$node" --dir "$private/$node" --save '' \
        --cluster-enabled yes --cluster-node-timeout 3000 > "$private/$node.log" 2>&1 &
    children+=("$!")
    daily_listener "${children[-1]}" "$node" "$((node+10000))"
done
timeout 30 "$REDIS_BIN_DIR/redis-cli" --cluster create "${nodes[@]}" --cluster-replicas 0 --cluster-yes > "$private/cluster.log"
for node in "${nodes[@]}"; do
    for attempt in {1..100}; do
        if "$REDIS_BIN_DIR/redis-cli" -h 127.0.0.1 -p "${node##*:}" CLUSTER INFO | grep -q '^cluster_state:ok'; then break; fi
        sleep .1
    done
    "$REDIS_BIN_DIR/redis-cli" -h 127.0.0.1 -p "${node##*:}" CLUSTER INFO | grep -q '^cluster_state:ok'
done

phase integration
tests=(TestNearbyCandidatesMySQLRedis TestGeoIndexReadinessAfterEviction TestInvalidationRejectsAnOlderCacheFill
       TestNearbyInventory TestNearbyInventoryCluster TestNearbyInventoryLarge
       TestNearbySubmitEligibility TestNearbySubmitLockScope TestNearbyCancelledDelivery
       TestRestockClusterRecovery TestRestockClusterDispatchAndClick
       TestRestockClusterDisabledAndPending TestRestockClusterPendingProgress
       TestVerificationCodeCanOnlyBeConsumedOnce)
pattern=$(IFS='|'; echo "${tests[*]}")
HMDP_SHOP_TEST_DSN="test_shop:$test_shop_pass@tcp($mysql_addr)/p6shop?parseTime=true" \
HMDP_REDEMPTION_TEST_DSN="test_trade:$test_trade_pass@tcp($mysql_addr)/p6trade?parseTime=true" \
HMDP_SHOP_TEST_REDIS_ADDR=$redis_addr HMDP_SECKILL_TEST_REDIS_ADDR=$redis_addr \
HMDP_AUTH_TEST_REDIS_ADDR=$redis_addr REDIS_PASSWORD=$redis_pass \
HMDP_SECKILL_CLUSTER_TEST_ADDRS=$(IFS=,; echo "${nodes[*]}") \
    go test -count=1 -race -p=1 -v -run "^($pattern)$" ./internal/shop ./internal/seckill ./internal/user 2>&1 |
    redemption_results "$work/integration.log" 3
for test in "${tests[@]}"; do
    grep -q "^--- PASS: $test " "$work/integration.log" || { echo "Missing PASS for $test" >&2; exit 1; }
done
for node in "${nodes[@]}"; do stop_last; done

phase seed
python3 scripts/nearby_seed.py "$work" "$run_id" "$(date -u +%F)"
"${mysql[@]}" "$shop_db" < "$private/shop.sql"
"${mysql[@]}" "$trade_db" < "$private/trade.sql"
redis_cmd --pipe < "$private/stock.resp" > "$work/stock.log"
replies=$(grep -c '^\*' "$private/stock.resp")
grep -qx "errors: 0, replies: $replies" "$work/stock.log"
# Keep the default identity used by Trade and the measurement probe read-only
# on inventory. Only the GEO keys can be expired during measurement.
[[ $(redis_cmd ACL SETUSER default resetkeys '~seckill:*' -@all +hello +ping +client +eval +evalsha +hmget +hlen \
    +info '+config|get' '+slowlog|get' '(~shop:geo:* +get +zcard +exists +eval +pexpire)') == OK ]]
phase search
"${mysql[@]}" -B "$shop_db" < scripts/catalog-search.sql > "$work/catalog-search.tsv"
awk -F '\t' '
    /^route\tfive_terms_rows_examined$/ {scanning=1; next}
    /^sample\tngram_missing/ {scanning=0; reading=1; next}
    scanning {
        if (NF!=2 || $1 !~ /^(literal|ngram|fallback)$/ || $2 !~ /^[1-9][0-9]*$/) exit 1
        scans[$1]++
    }
    /^sample\tid/ {reading=0}
    reading {if (NF!=6 || $5!="0" || $6!="0") exit 1; n++}
    END {
        if (scans["literal"]!=1 || scans["ngram"]!=1 || scans["fallback"]!=1) {
            print "Expected one positive scan count per catalog search route" > "/dev/stderr"
            exit 1
        }
        if (n!=5) exit 1
    }' "$work/catalog-search.tsv"

source scripts/nearby-smoke.sh
