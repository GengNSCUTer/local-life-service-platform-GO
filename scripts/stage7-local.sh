#!/usr/bin/env bash
# Run against disposable, loopback-only middleware using installed binaries.
set -euo pipefail
unset TRADE_EXPERIMENT_ENABLED HMDP_EXPERIMENT_TEST_DSN
unset TRADE_CAMPAIGN_ENABLED TRADE_ASSISTANT_ENABLED HMDP_CAMPAIGN_TEST_DSN
if [[ ${1:-} == payment ]]; then
    # The fixture creates a private caller token. Keep inherited credentials
    # and shell tracing out of setup commands and unrelated child processes.
    set +x +a
    unset HMDP_PAYMENT_RPC_CALLER_TOKEN simulation_token TRADE_RESTOCK_ENABLED TRADE_GROWTH_ENABLED HMDP_GROWTH_TEST_DSN
fi
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
if [[ ${1:-} == nearby ]]; then
    shift
    exec bash scripts/nearby-local.sh "$@"
fi
: "${MYSQL_BIN_DIR:?set MYSQL_BIN_DIR to the MySQL bin directory}"
: "${KAFKA_BIN_DIR:?set KAFKA_BIN_DIR to the Kafka bin directory}"
redis_bin=${REDIS_BIN_DIR:-/usr/bin}
mode=${1:-restore}
case "$mode" in restore|soak|capacity|catalog|social|social-hot|orders|worker-scale|trade|microservices-db|payment) ;; *) echo 'usage: scripts/stage7-local.sh [restore|soak|capacity|catalog|nearby|social|social-hot|orders|worker-scale|trade|microservices-db|payment]' >&2; exit 2 ;; esac
port=${STAGE7_BASE_PORT:-29840}
redemption_test=${HMDP_REDEMPTION_TEST:-0}
[[ "$redemption_test" =~ ^[01]$ ]] || exit 2
daily_demo=${HMDP_DAILY_DEMO:-0}
[[ "$daily_demo" =~ ^[01]$ && ( "$daily_demo" == 0 || "$redemption_test" == 1 ) ]] || exit 2
growth_test=${HMDP_GROWTH_TEST:-0}
[[ "$growth_test" =~ ^[01]$ && ( "$growth_test" == 0 || "$daily_demo" == 1 ) ]] || {
    echo 'Use HMDP_GROWTH_TEST=1 bash scripts/redemption-smoke.sh for TEST-008' >&2
    exit 2
}
experiment_test=${HMDP_EXPERIMENT_TEST:-0}
[[ "$experiment_test" =~ ^[01]$ && ( "$experiment_test" == 0 || "$growth_test" == 1 ) ]] || {
    echo 'Use HMDP_GROWTH_TEST=1 HMDP_EXPERIMENT_TEST=1 bash scripts/redemption-smoke.sh for TEST-009' >&2
    exit 2
}
experiment_ready=0
campaign_test=${HMDP_CAMPAIGN_TEST:-0}
[[ "$campaign_test" =~ ^[01]$ && ( "$campaign_test" == 0 || "$experiment_test" == 1 ) ]] || {
    echo 'Use HMDP_GROWTH_TEST=1 HMDP_EXPERIMENT_TEST=1 HMDP_CAMPAIGN_TEST=1 bash scripts/redemption-smoke.sh for TEST-010' >&2
    exit 2
}
campaign_ready=0 assistant_enabled=false campaign_pid=
restock_test=${HMDP_RESTOCK_TEST:-0}
[[ "$restock_test" =~ ^[01]$ ]] || exit 2
if [[ "$restock_test" == 1 ]]; then
    [[ "$daily_demo" == 0 ]] || { echo 'Run TEST-005 separately from the Trade 032 daily demo' >&2; exit 2; }
    for flag in HMDP_REDEMPTION_TEST HMDP_PAYMENT_EXPIRY_TEST HMDP_PAYMENT_ATTEMPTS_TEST \
        HMDP_PAYMENT_ACCOUNTING_TEST HMDP_PAYMENT_DELIVERY_TEST HMDP_PAYMENT_PROVIDER_TEST; do
        [[ ${!flag:-} == 1 ]] || { echo "TEST-005 requires $flag=1" >&2; exit 2; }
    done
    STAGE7_RUNTIME_DIR=$(realpath -m -- "${STAGE7_RUNTIME_DIR:-$PWD/runtime}")
fi
if [[ "$redemption_test" == 1 ]]; then
    [[ "$mode" == payment ]] || { echo 'HMDP_REDEMPTION_TEST requires payment' >&2; exit 2; }
    source scripts/redemption-integration.sh
    redemption_goflags=
    if [[ "$restock_test" == 1 ]]; then redemption_goflags=-buildvcs=false; fi
    check_redemption_fixture
    if [[ "$daily_demo" == 1 ]]; then
        source scripts/redemption-smoke.sh
        check_daily_fixture
        if [[ "$experiment_test" == 1 ]]; then source scripts/experiment-smoke.sh; fi
        if [[ "$campaign_test" == 1 ]]; then source scripts/campaign-smoke.sh; fi
    fi
fi
notification_mode=${SOCIAL_HOT_NOTIFICATION_REDIS-shared}
case "$notification_mode" in
    shared) ;;
    always|cache)
        [[ "$mode" == social-hot ]] || { echo 'Isolated notification Redis requires social-hot' >&2; exit 2; }
        ;;
    *) echo 'SOCIAL_HOT_NOTIFICATION_REDIS must be shared, always or cache' >&2; exit 2 ;;
esac
message_probe=${SOCIAL_HOT_MESSAGE_PROBE:-off}
message_fanout=${SOCIAL_HOT_MESSAGE_FANOUT:-off}
fanout_restart=${HMDP_MESSAGE_FANOUT_RESTART_TEST:-0}
fanout_enabled=false
fanout_pacing_enabled=false
if [[ "$message_fanout" != off || ${SOCIAL_HOT_MESSAGE_FANOUT_PACING-off} != off ]]; then
    source scripts/social-message-split.sh
    configure_message_split
elif [[ "$fanout_restart" != 0 ]]; then
    echo 'HMDP_MESSAGE_FANOUT_RESTART_TEST requires split smoke' >&2
    exit 2
fi
# Scope the production switch to the Social workers of this run only.
unset SOCIAL_MESSAGE_FANOUT_ENABLED SOCIAL_MESSAGE_FANOUT_PACING_ENABLED HMDP_MESSAGE_FANOUT_TEST_DSN
probe_workers=1
if [[ "$message_probe" != off ]]; then
    set +x
    source scripts/social-message-probe.sh
    message_probe_configure
fi
social_rpc=${SOCIAL_HOT_RPC:-0}
[[ "$social_rpc" =~ ^[01]$ ]]
if [[ "$social_rpc" == 1 && "$mode" != social-hot && "$mode" != social ]]; then exit 2; fi
mysql_profile=${SOCIAL_HOT_MYSQL_PROFILE-default}
case "$mysql_profile" in
    default) ;;
    4g)
        [[ "$mode" == social-hot && "$social_rpc" == 1 ]] || {
            echo 'SOCIAL_HOT_MYSQL_PROFILE=4g requires social-hot RPC' >&2
            exit 2
        }
        ;;
    *) echo 'SOCIAL_HOT_MYSQL_PROFILE must be default or 4g' >&2; exit 2 ;;
esac
session_mode=${SOCIAL_HOT_SESSION_REDIS-shared}
case "$session_mode" in
    shared) ;;
    always)
        [[ "$mode" == social-hot && "$social_rpc" == 1 ]] || {
            echo 'Isolated session Redis requires social-hot RPC' >&2
            exit 2
        }
        set +x
        umask 077
        ;;
    *) echo 'SOCIAL_HOT_SESSION_REDIS must be shared or always' >&2; exit 2 ;;
esac
unset HMDP_BENCH_CONFIRM_DIR
trade_rpc=${ORDER_TEST_TRADE_RPC:-0}
if [[ "$mode" == trade || "$mode" == payment ]]; then trade_rpc=1; fi
[[ "$trade_rpc" =~ ^[01]$ ]]
if [[ "$trade_rpc" == 1 && "$mode" != trade && "$mode" != orders && "$mode" != payment ]]; then exit 2; fi
bench_worker=
if [[ ${ORDER_TEST_CONFIRMATIONS:-0} == 1 ]]; then
    [[ "$mode" == orders && -n ${ORDER_TEST_SCHEDULE:-} && ${ORDER_TEST_BACKPRESSURE:-0} == 0 &&
        ${ORDER_TEST_SUBSHARD_SCENARIO:-0} == 0 ]] || {
        echo 'ORDER_TEST_CONFIRMATIONS requires a scheduled orders run' >&2
        exit 2
    }
    bench_worker=worker
    if [[ "$trade_rpc" == 1 ]]; then bench_worker=trade-worker; fi
fi
export SECKILL_REDIS_SHARDED=false SECKILL_REDIS_CLUSTER_ADDRS= SECKILL_STOCK_BUCKETS=1
test_cluster=0
if [[ "$mode" == orders ]]; then
    export SECKILL_REDIS_SHARDED=${ORDER_TEST_SHARDED:-false} SECKILL_STOCK_BUCKETS=${ORDER_TEST_BUCKETS:-1}
    test_cluster=${ORDER_TEST_CLUSTER:-0}
    [[ "$test_cluster" =~ ^[01]$ ]]
    if [[ "$test_cluster" == 1 ]]; then export SECKILL_REDIS_SHARDED=true; fi
fi
cluster_replicas=${ORDER_TEST_CLUSTER_REPLICAS:-0}
[[ "$cluster_replicas" =~ ^[01]$ ]]
python3 - "$port" "$test_cluster" "$cluster_replicas" "$trade_rpc" "$social_rpc" "$notification_mode" "$redemption_test" "$probe_workers" "$session_mode" <<'PY'
import os
import socket
import sys

port = int(sys.argv[1])
if not 1024 <= port <= 65525:
    sys.exit('Choose STAGE7_BASE_PORT between 1024 and 65525')
ports = list(range(port, port + 11))
if sys.argv[7] == '1':
    if str(port) != sys.argv[1] or port + 10010 > 65535:
        sys.exit('Choose a decimal STAGE7_BASE_PORT between 1024 and 55525 for redemption')
    ports.extend([port + 11, port + 12, *range(port + 10008, port + 10011)])
    if os.getenv("HMDP_DAILY_DEMO") == "1":
        ports.append(port + 25)
if sys.argv[2] == '1':
    nodes = 3 + 3 * int(sys.argv[3])
    if port + 10007 + nodes > 65535:
        sys.exit('Choose a lower STAGE7_BASE_PORT for the Redis cluster bus')
    ports = list(range(port, port + 8 + nodes))
    ports.extend(range(port + 10008, port + 10008 + nodes))
if sys.argv[4] == '1':
    if port + 24 > 65535:
        sys.exit('Choose a lower STAGE7_BASE_PORT for the Trade fixture')
    ports.extend([port + 13, *range(port + 17, port + 25)])
if sys.argv[5] == '1':
    if port + 29 > 65535:
        sys.exit('Choose a lower STAGE7_BASE_PORT for the Social fixture')
    ports.extend(range(port + 11, port + 14))
    ports.extend(range(port + 17, port + 30))
if sys.argv[9] == 'always':
    if str(port) != sys.argv[1] or port + 30 > 65535:
        sys.exit('Choose a decimal STAGE7_BASE_PORT between 1024 and 65505 for session Redis')
    ports.append(port + 30)
if sys.argv[6] != 'shared':
    if str(port) != sys.argv[1] or port + 31 > 65535:
        sys.exit('Choose a decimal STAGE7_BASE_PORT between 1024 and 65504 for notification Redis')
    ports.append(port + 31)
if sys.argv[8] == '3':
    if port + 35 > 65535:
        sys.exit('Choose a lower STAGE7_BASE_PORT for additional Social workers')
    ports.extend(range(port + 32, port + 36))
for number in ports:
    with socket.socket() as listener:
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            listener.bind(('127.0.0.1', number))
        except OSError as exc:
            sys.exit(f'Local port {number} is unavailable. Set STAGE7_BASE_PORT to a free range. {exc}')
PY
runtime_dir=${STAGE7_RUNTIME_DIR:-$PWD/runtime}
mkdir -p "$runtime_dir"
work=$(mktemp -d "$runtime_dir/stage7-$mode.XXXXXX")
mysql_data="$work/source/mysql"
mysql_logs=
kafka_path="$work/source/kafka"
external_dirs=()
export TMPDIR="$work" GOTMPDIR="$work"
if [[ "$daily_demo" == 1 ]]; then export CURL_HOME="$work"; fi
export LOG_DIR="$work/kafka-logs"
export JAVA_TOOL_OPTIONS="${JAVA_TOOL_OPTIONS:-} -XX:ActiveProcessorCount=4 -XX:-UsePerfData -Djava.io.tmpdir=$work"
export KAFKA_HEAP_OPTS=${KAFKA_HEAP_OPTS:-'-Xms128m -Xmx384m'}
export HTTP_ADDR="127.0.0.1:$port" MYSQL_ADDR="127.0.0.1:$((port+1))" REDIS_ADDR="127.0.0.1:$((port+2))"
export KAFKA_BROKERS="127.0.0.1:$((port+3))" WORKER_HEALTH_ADDR="127.0.0.1:$((port+5))"
export MYSQL_DATABASE=hmdp_stage7 MYSQL_USER=hmdp_stage7 MYSQL_PASSWORD=stage7_local_mysql
social_db=$MYSQL_DATABASE
social_password=$MYSQL_PASSWORD
if [[ "$message_fanout" != off ]]; then
    social_db=hmdp_stage7_social
    social_password=$(openssl rand -hex 20)
fi
export REDIS_PASSWORD=stage7_local_redis REDISCLI_AUTH=stage7_local_redis REDIS_SENTINEL_ADDRS= GIN_MODE=release
export SOCIAL_NOTIFICATION_REDIS_ADDR= SOCIAL_NOTIFICATION_REDIS_PASSWORD=
export SECKILL_USER_LIMIT=0 SECKILL_OUTBOX_LIMIT=0 SECKILL_PENDING_LIMIT=0 SECKILL_PENDING_TIMEOUT=15m KAFKA_CONSUMER_WORKERS=${KAFKA_CONSUMER_WORKERS:-3}
if [[ "$mode" == orders ]]; then
    export SECKILL_PENDING_LIMIT=${ORDER_TEST_PENDING_LIMIT:-0} SECKILL_OUTBOX_LIMIT=${ORDER_TEST_OUTBOX_LIMIT:-0}
    export SECKILL_MAX_PENDING_AGE=${ORDER_TEST_MAX_PENDING_AGE:-0s}
    [[ "$SECKILL_PENDING_LIMIT" =~ ^(0|[1-9][0-9]{0,17})$ && "$SECKILL_OUTBOX_LIMIT" =~ ^(0|[1-9][0-9]{0,17})$ ]]
    # durationEnv silently disables values below one second or outside Go's duration range.
    [[ "$SECKILL_MAX_PENDING_AGE" =~ ^(0s?|[1-9][0-9]{0,8}([.][0-9]{1,9})?s|[1-9][0-9]{0,7}m|[1-9][0-9]{0,5}h|[1-9][0-9]{3,11}ms)$ ]]
fi
mysql=("$MYSQL_BIN_DIR/mysql" --no-defaults -u root --socket="$work/mysql.sock")
redis=("$redis_bin/redis-cli" --raw -p "$((port+2))")
session_redis=("${redis[@]}")
session_redis_addr=$REDIS_ADDR
session_redis_pid=
notification_redis=("${redis[@]}")
notification_redis_pid= seckill_redis_pid= voucher_redis_pid=
benchmark_pid= mysql_pid= redis_pid= kafka_pid= api_pid= worker_pid= second_pid= second_worker_pid=
social_sampler_pid= trade_pid= shop_pid= etcd_pid= social_pid= second_social_pid= user_rpc_pid= dedicated_trade_worker_pid=
scale_worker_pids=()
cluster_pids=()
voucher_id=9700
social_forced_stop=0
stop() {
    local pid=$1 result=0
    if [[ -n "$pid" ]]; then
        kill -TERM "$pid" 2>/dev/null || true
        # Reap owned children before temporary data can be removed. Bound shutdown.
        local deadline=$((SECONDS + ${2:-30}))
        while kill -0 "$pid" 2>/dev/null && (( SECONDS < deadline )); do sleep .2; done
        if kill -0 "$pid" 2>/dev/null; then
            printf 'Local process %s exceeded graceful shutdown timeout\n' "$pid" >&2
            if [[ "$mysql_profile" == 4g ]]; then social_forced_stop=1; fi
            kill -KILL "$pid" 2>/dev/null || true
        fi
        wait "$pid" || result=$?
        [[ "$result" == 0 || "$result" == 143 ]]
    fi
}
cleanup() {
    trap '' INT TERM
    if [[ "$redemption_test" == 1 ]]; then
        trap '' HUP
        # These files exist only inside this run's private mktemp directory.
        if [[ "$daily_demo" == 1 ]]; then
            if [[ -n $campaign_pid ]]; then
                touch "$work/daily-backup/campaign-abort"
                wait "$campaign_pid" || true
            fi
            rm -rf -- "$work"/{daily-backup,daily-tls,daily-state.json}
        fi
        rm -f -- "$work"/{trade,gateway,payment,shop}.yaml
    fi
    if [[ "$message_probe" != off ]]; then message_probe_cleanup || true; fi
    if [[ ( "$message_fanout" != off && "$message_probe" == off ) || "$session_mode" == always ]]; then
        rm -f -- "$work"/{gateway,gateway-second,user,social,social-second,trade,shop}.yaml
    fi
    stop "$benchmark_pid" || true
    stop "$social_sampler_pid" || true
    stop "$trade_pid" || true
    stop "$dedicated_trade_worker_pid" || true
    stop "$social_pid" || true
    stop "$second_social_pid" || true
    stop "$user_rpc_pid" || true
    stop "$shop_pid" || true
    stop "$etcd_pid" || true
    for pid in "${scale_worker_pids[@]}"; do stop "$pid" || true; done
    stop "$second_worker_pid" || true
    stop "$second_pid" || true
    stop "$api_pid" || true
    stop "$worker_pid" || true
    stop "$kafka_pid" || true
    for pid in "${cluster_pids[@]}"; do stop "$pid" || true; done
    stop "$seckill_redis_pid" || true
    stop "$voucher_redis_pid" || true
    stop "$notification_redis_pid" || true
    stop "$session_redis_pid" || true
    stop "$redis_pid" || true
    if [[ "$mysql_profile" == 4g && -n "$mysql_pid" ]]; then
        # The larger pool can have many more dirty pages at shutdown.
        # Allow the same flush time as the orders fixture, after measurement.
        local began=$SECONDS mysql_status=0
        stop "$mysql_pid" 120 || mysql_status=$?
        printf 'mysql\t120\t%s\t%s\n' "$((SECONDS-began))" "$mysql_status" > "$work/social-mysql-shutdown.tsv"
        if (( mysql_status != 0 )); then social_forced_stop=1; fi
    elif [[ "$mode" == orders || "$mode" == worker-scale ]]; then
        stop "$mysql_pid" 120 || true
    else
        stop "$mysql_pid" || true
    fi
    if [[ "$redemption_test" == 1 ]]; then
        # RPC logs may include request bodies. Keep filtered test reports and audits.
        rm -f -- "$work"/{trade,api,shop,payment-rpc,worker,sessions}.log "$work"/{trade,payment}-worker-*.log
    fi
    if [[ "$mode" == orders && ( -n ${ORDER_TEST_SCHEDULE:-} || ${ORDER_TEST_BACKPRESSURE:-0} != 0 ) ]]; then
        local log
        for log in "$work"/*.log; do
            [[ -f "$log" && $(stat -c %s -- "$log") -gt 1048576 ]] || continue
            tail -n 100 -- "$log" > "$log.tail"
            mv -f -- "$log.tail" "$log"
        done
    fi
    for dir in "${external_dirs[@]}"; do rm -r -- "$dir"; done
    rm -rf -- "$work/source" "$work/kafka-logs" "$work/restored" "$work/seckill-bench" "$work/etcd-data"
    if [[ "$mode" != capacity ]]; then
        rm -f -- "$work/api" "$work/worker" "$work/trade-rpc" "$work/trade-worker" "$work/gateway" "$work/shop" "$work/social-rpc" "$work/social-worker" "$work/user-rpc" "$work/user-worker" "$work/profile-sync" "$work/payment-rpc" "$work/payment-worker"
    fi
    if (( social_forced_stop )); then exit 1; fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
if [[ "$redemption_test" == 1 ]]; then trap 'exit 129' HUP; fi
printf 'Local validation artifacts: %s\n' "$work"
if [[ "$mode" == orders ]]; then
    source scripts/million-orders.sh
    order_test_plan
    for location in ORDER_TEST_MYSQL_DATA_ROOT ORDER_TEST_MYSQL_LOG_ROOT ORDER_TEST_KAFKA_DATA_ROOT; do
        [[ -n ${!location:-} ]] || continue
        dir=$(mktemp -d "${!location}/hmdp-order-test.XXXXXX")
        external_dirs+=("$dir")
        case "$location" in
            ORDER_TEST_MYSQL_DATA_ROOT) mysql_data="$dir/data" ;;
            ORDER_TEST_MYSQL_LOG_ROOT) mysql_logs="$dir" ;;
            ORDER_TEST_KAFKA_DATA_ROOT) kafka_path="$dir" ;;
        esac
    done
    findmnt -T "$work" -no SOURCE,FSTYPE > "$work/orders-storage.txt"
    for dir in "${external_dirs[@]}"; do findmnt -T "$dir" -no SOURCE,FSTYPE; done >> "$work/orders-storage.txt"
fi

build_worker() {
    local -a flags=()
    if [[ "$1" == "$bench_worker" ]]; then flags=(-tags orderbench); fi
    go build "${flags[@]}" -o "$work/$1" "$2"
}

if [[ "$mode" != microservices-db ]]; then
    go build -o "$work/api" ./cmd/api
    build_worker worker ./cmd/worker
fi
# Java .properties files decode Unicode escapes in otherwise ASCII text.
kafka_data=$(python3 -c 'import json,sys; print(json.dumps(sys.argv[1])[1:-1])' "$kafka_path")
cat > "$work/kafka.properties" <<PROPS
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:$((port+4))
listeners=PLAINTEXT://$KAFKA_BROKERS,CONTROLLER://127.0.0.1:$((port+4))
advertised.listeners=PLAINTEXT://$KAFKA_BROKERS
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
inter.broker.listener.name=PLAINTEXT
log.dirs=$kafka_data
num.partitions=3
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
auto.create.topics.enable=false
group.initial.rebalance.delay.ms=0
PROPS

start_mysql() {
    local data=$1
    mkdir -p "$data"
    local basedir
    local -a initialize_options=()
    if [[ -n "$mysql_logs" ]]; then initialize_options+=(--innodb-log-group-home-dir="$mysql_logs"); fi
    basedir=$(dirname -- "$MYSQL_BIN_DIR")
    "$MYSQL_BIN_DIR/mysqld" --no-defaults --basedir="$basedir" --datadir="$data" "${initialize_options[@]}" --initialize-insecure >>"$work/mysql.log" 2>&1 &
    mysql_pid=$!
    wait "$mysql_pid"
    mysql_pid=
    run_mysql "$data"
    "${mysql[@]}" -e "CREATE DATABASE $MYSQL_DATABASE; CREATE USER '$MYSQL_USER'@'127.0.0.1' IDENTIFIED BY '$MYSQL_PASSWORD'; GRANT ALL ON $MYSQL_DATABASE.* TO '$MYSQL_USER'@'127.0.0.1';"
}
run_mysql() {
    local -a options=()
    if [[ -n "$mysql_logs" ]]; then
        options+=(--innodb-log-group-home-dir="$mysql_logs" --log-bin="$mysql_logs/binlog")
    fi
    if [[ "$mode" == orders || "$mode" == worker-scale || "$mode" == social-hot ]]; then
        if [[ "$mysql_profile" == 4g ]]; then
            options+=(--innodb-buffer-pool-size=4G --innodb-redo-log-capacity=4G)
        else
            options+=(--innodb-buffer-pool-size=1G)
            if [[ "$mode" == social-hot ]]; then options+=(--innodb-redo-log-capacity=512M); fi
        fi
        if [[ "$mode" == orders && -n ${ORDER_TEST_REDO_CAPACITY:-} ]]; then
            [[ "$ORDER_TEST_REDO_CAPACITY" =~ ^[1-9][0-9]*$ ]] || return 2
            options+=(--innodb-redo-log-capacity="$ORDER_TEST_REDO_CAPACITY")
        fi
        if [[ "$mode" == social-hot || ( "$mode" == orders && ${ORDER_TEST_DURABLE:-0} == 1 ) ]]; then
            options+=(--innodb-flush-log-at-trx-commit=1 --sync-binlog=1)
        else
            options+=(--innodb-flush-log-at-trx-commit=2 --sync-binlog=0)
        fi
    fi
    "$MYSQL_BIN_DIR/mysqld" --no-defaults "${options[@]}" --basedir="$(dirname -- "$MYSQL_BIN_DIR")" --datadir="$1" --bind-address=127.0.0.1 --port="$((port+1))" --mysqlx=OFF --socket="$work/mysql.sock" --pid-file="$work/mysql.pid" >>"$work/mysql.log" 2>&1 & mysql_pid=$!
    for attempt in $(seq 1 120); do
        kill -0 "$mysql_pid" 2>/dev/null || return 1
        if "${mysql[@]}" -e 'SELECT 1' >/dev/null 2>&1; then break; fi
        sleep .25
    done
    "${mysql[@]}" -e 'SELECT 1' >/dev/null
}
start_redis() {
    mkdir -p "$1"
    local fsync=always aof=yes listen_port=$((port+2)) log=redis attempt
    local -n child_pid="${2:-redis}_pid" client="${2:-redis}"
    if [[ -n ${3:-} ]]; then
        listen_port=$3
        log=$2
    elif [[ ${2:-} == notification_redis ]]; then
        listen_port=$((port+31))
        log=notification-redis
        if [[ "$notification_mode" == cache ]]; then aof=no; fi
    elif [[ "$mode" == orders || "$mode" == worker-scale ]]; then
        fsync=everysec
    elif [[ "$mode" == social ]]; then
        fsync=${SOCIAL_TEST_REDIS_AOF_FSYNC:-always}
    fi
    "$redis_bin/redis-server" --bind 127.0.0.1 --port "$listen_port" --requirepass "$REDIS_PASSWORD" --save '' \
        --appendonly "$aof" --appendfsync "$fsync" --dir "$1" >>"$work/$log.log" 2>&1 & child_pid=$!
    for attempt in $(seq 1 120); do
        kill -0 "$child_pid" 2>/dev/null || return 1
        if "${client[@]}" ping 2>/dev/null | grep -qx PONG; then
            if [[ "$redemption_test" == 1 ]]; then check_redemption_redis_pid "$child_pid" "$listen_port"; fi
            return
        fi
        sleep .25
    done
    return 1
}
check_social_hot_redis() {
    local -n client=$1
    local expected_pid=$2 expected_aof=$3 actual_pid aof fsync save
    actual_pid=$("${client[@]}" INFO server | awk -F '[:\r]' '$1 == "process_id" {print $2}')
    aof=$("${client[@]}" CONFIG GET appendonly)
    fsync=$("${client[@]}" CONFIG GET appendfsync)
    save=$("${client[@]}" CONFIG GET save)
    printf '%s pid=%s expected_pid=%s appendonly=%s appendfsync=%s save=%q\n' \
        "$1" "$actual_pid" "$expected_pid" "${aof##*$'\n'}" "${fsync##*$'\n'}" "${save#save}"
    # Raw output for an empty save schedule loses both trailing newlines.
    [[ "$actual_pid" == "$expected_pid" && "$aof" == $'appendonly\n'"$expected_aof" &&
       "$fsync" == $'appendfsync\nalways' && "$save" == save ]] || return 1
    if [[ "$mysql_profile" == 4g && "$expected_aof" == yes ]]; then
        local percent minimum
        percent=$("${client[@]}" CONFIG GET auto-aof-rewrite-percentage) || return 1
        minimum=$("${client[@]}" CONFIG GET auto-aof-rewrite-min-size) || return 1
        percent=${percent##*$'\n'}
        minimum=${minimum##*$'\n'}
        [[ "$percent" =~ ^[0-9]+$ && "$minimum" =~ ^[0-9]+$ ]] || return 1
        printf '%s auto-aof-rewrite-percentage=%s auto-aof-rewrite-min-size=%s\n' "$1" "$percent" "$minimum"
    fi
    kill -0 "$expected_pid"
}

start_cluster() {
    local offset node addr attempt
    local -a nodes=()
    for ((offset=8; offset<11+3*cluster_replicas; offset++)); do
        node=$((port+offset))
        addr="127.0.0.1:$node"
        nodes+=("$addr")
        mkdir -p "$work/source/redis-$node"
        "$redis_bin/redis-server" --bind 127.0.0.1 --port "$node" --requirepass "$REDIS_PASSWORD" --masterauth "$REDIS_PASSWORD" \
            --cluster-enabled yes --cluster-node-timeout 3000 --cluster-config-file nodes.conf --dir "$work/source/redis-$node" --save '' \
            --appendonly yes --appendfsync everysec > "$work/redis-$node.log" 2>&1 &
        cluster_pids+=("$!")
        for attempt in $(seq 1 50); do
            if "$redis_bin/redis-cli" -p "$node" ping 2>/dev/null | grep -qx PONG; then break; fi
            sleep .1
        done
        "$redis_bin/redis-cli" -p "$node" ping | grep -qx PONG
        if [[ "$redemption_test" == 1 ]]; then check_redemption_redis_pid "${cluster_pids[-1]}" "$node"; fi
    done
    timeout 30 "$redis_bin/redis-cli" --cluster create "${nodes[@]}" --cluster-replicas "$cluster_replicas" --cluster-yes > "$work/redis-cluster-create.log"
    SECKILL_REDIS_CLUSTER_ADDRS=$(IFS=,; echo "${nodes[*]}")
    export SECKILL_REDIS_CLUSTER_ADDRS
    "$redis_bin/redis-cli" --raw -p "$((port+8))" CLUSTER NODES > "$work/redis-cluster-nodes.txt"
}
start_kafka() {
    "$KAFKA_BIN_DIR/kafka-server-start.sh" "$1" >>"$work/kafka.log" 2>&1 & kafka_pid=$!
    for attempt in $(seq 1 120); do
        kill -0 "$kafka_pid" 2>/dev/null || return 1
        if (true >/dev/tcp/127.0.0.1/"$((port+3))") 2>/dev/null; then return; fi
        sleep .5
    done
    return 1
}
wait_ready() {
    local addr=$1
    for attempt in $(seq 1 120); do
        if curl -fsS --max-time 3 "http://$addr/health/ready" >/dev/null 2>&1; then return; fi
        sleep .25
    done
    curl -fsS --max-time 3 "http://$addr/health/ready"
}
start_api() {
    if [[ "$social_rpc" == 1 ]]; then start_social_gateway; return; fi
    if [[ "$trade_rpc" == 1 ]]; then start_trade_gateway; return; fi
    KAFKA_BROKERS= OBSERVABILITY_ADDR="127.0.0.1:$((port+6))" "$work/api" >>"$work/api.log" 2>&1 & api_pid=$!
    wait_ready "$HTTP_ADDR"
}
start_worker() {
    local binary=worker
    if [[ "$trade_rpc" == 1 ]]; then binary=trade-worker; fi
    if [[ "$social_rpc" == 1 ]]; then
        binary=social-worker
        if [[ "$message_fanout" != off ]]; then
            local -x MYSQL_DATABASE=$social_db MYSQL_USER=$social_db MYSQL_PASSWORD=$social_password
            local -x SOCIAL_MESSAGE_FANOUT_ENABLED=$fanout_enabled
            local -x SOCIAL_MESSAGE_FANOUT_PACING_ENABLED=$fanout_pacing_enabled
        fi
    fi
    local -a settings=()
    if [[ "$binary" == "$bench_worker" ]]; then
        settings=("HMDP_BENCH_CONFIRM_DIR=$work")
        worker_started_ns=$(date +%s%N)
    fi
    if [[ "$binary" == trade-worker && "$growth_test" == 1 && ${TRADE_REDEMPTION_ENABLED:-} == true ]]; then
        settings+=(TRADE_GROWTH_ENABLED=true)
        if [[ "$experiment_ready" == 1 ]]; then settings+=(TRADE_EXPERIMENT_ENABLED=true); fi
        if [[ "$campaign_ready" == 1 ]]; then
            settings+=(TRADE_CAMPAIGN_ENABLED=true "TRADE_ASSISTANT_ENABLED=$assistant_enabled")
        fi
    fi
    MYSQL_USER=$MYSQL_USER MYSQL_PASSWORD=$MYSQL_PASSWORD REDIS_PASSWORD=$REDIS_PASSWORD \
        env "${settings[@]}" OBSERVABILITY_ADDR="127.0.0.1:$((port+7))" "$work/$binary" >>"$work/worker.log" 2>&1 & worker_pid=$!
    wait_ready "$WORKER_HEALTH_ADDR"
}
# Feed ZSET members are encoded events, all with score zero. SQL visibility
# alone cannot prove that Kafka fanout reached the sampled followers.
assert_feed_push() {
    local blog=$1 event viewer
    shift
    event=$("${notification_redis[@]}" GET "social:feed:event:$blog")
    [[ "$event" == "$(printf '%020d:' "$blog")"* ]] || { echo "Missing Feed event $blog" >&2; return 1; }
    for viewer in "$@"; do
        [[ $("${notification_redis[@]}" ZSCORE "social:feed:push:$viewer" "$event") == 0 ]] ||
            { echo "Missing Feed push for blog $blog viewer $viewer" >&2; return 1; }
    done
}

seed_sessions() {
    python3 - "$@" <<'PY' | REDISCLI_AUTH=$REDISCLI_AUTH "${session_redis[@]}" --pipe
import sys
if sys.argv[1] == '--probe-users':
    with open(sys.argv[2]) as users:
        ids = [int(line) for line in users]
    if not ids or min(ids) <= 12000 or len(ids) != len(set(ids)):
        sys.exit('invalid probe user IDs')
else:
    ids = range(1, int(sys.argv[1]) + 1)
for i in ids:
    fields = ['HSET', f'login:token:stage7-{i}', 'id', str(i)]
    sys.stdout.write(f'*{len(fields)}\r\n' + ''.join(f'${len(value)}\r\n{value}\r\n' for value in fields))
PY
}
wait_confirmed() {
    local expected=$1 found
    for attempt in $(seq 1 180); do
        found=$("${mysql[@]}" -N "$MYSQL_DATABASE" -e "SELECT COUNT(*) FROM seckill_orders WHERE voucher_id=$voucher_id AND status='confirmed'")
        if [[ "$found" == "$expected" ]]; then return; fi
        sleep .5
    done
    printf 'Expected %s confirmations, saw %s\n' "$expected" "$found" >&2
    return 1
}
wait_empty() {
    local expected=${1:-4} attempt metrics_port=$((port+7))
    if [[ "$social_rpc" == 1 ]]; then metrics_port=$((port+25)); fi
    for attempt in $(seq 1 120); do
        if curl -fsS --max-time 3 "http://127.0.0.1:$metrics_port/metrics" | awk -v expected="$expected" '
            /^hmdp_seckill_kafka_lag\{/ {lag += $2; n++}
            /^hmdp_seckill_queue_size\{/ {size += $2; queues++}
            END {exit !(n==expected && queues==2 && lag==0 && size==0)}'; then return; fi
        sleep .5
    done
    return 1
}
submit() {
    local addr=$1 user=$2
    curl -fsS --max-time 5 -X POST -H "Authorization: Bearer stage7-$user" "http://$addr/voucher-order/seckill/$voucher_id" |
        python3 -c 'import json,sys; print(json.load(sys.stdin)["data"]["orderId"])'
}
status() {
    curl -fsS --max-time 5 -H "Authorization: Bearer stage7-$1" "http://$HTTP_ADDR/voucher-order/$2" |
        python3 -c 'import json,sys; print(json.load(sys.stdin)["data"]["status"])'
}
assert_inventory() {
    "$work/api" audit-seckill -voucher-id "$voucher_id" | tee "${2:-$work/audit.json}" |
        python3 -c 'import json,sys; row=json.load(sys.stdin); assert row["status"]=="consistent" and row["confirmedOrders"]==int(sys.argv[1]) and row["mysqlRemaining"]==row["redisRemaining"]==0, row; print(row)' "$1"
}

mkdir -p "$work/source"
start_mysql "$mysql_data"
if [[ "$mysql_profile" == 4g ]]; then
    "${mysql[@]}" -NB -e 'SELECT @@GLOBAL.innodb_buffer_pool_size, @@GLOBAL.innodb_redo_log_capacity,
        @@GLOBAL.innodb_flush_log_at_trx_commit, @@GLOBAL.sync_binlog' > "$work/social-mysql-profile.tsv"
    [[ $(<"$work/social-mysql-profile.tsv") == $'4294967296\t4294967296\t1\t1' ]] || {
        echo 'Unexpected Social MySQL profile or durability' >&2
        exit 1
    }
fi
for sql in migrations/*.sql; do "${mysql[@]}" "$MYSQL_DATABASE" < "$sql"; done
if [[ "$message_fanout" != off ]]; then
    create_message_schema "$social_db" "$social_password"
elif [[ "$social_rpc" == 1 && ${SOCIAL_PROFILE_PROJECTION:-false} == true ]]; then
    "${mysql[@]}" "$MYSQL_DATABASE" < migrations/social/025_user_profile_projection.sql
    "${mysql[@]}" "$MYSQL_DATABASE" < migrations/social/027_profile_projection_lifecycle.sql
fi
if [[ "$mode" == orders && ${ORDER_TEST_MYSQL_INTEGRATION:-0} == 1 ]]; then
    HMDP_SECKILL_TEST_DSN="$MYSQL_USER:$MYSQL_PASSWORD@tcp($MYSQL_ADDR)/$MYSQL_DATABASE?parseTime=true" \
        go test -race -count=1 -v ./internal/seckill > "$work/orders-mysql-integration.log"
fi
start_redis "$work/source/redis"
if [[ "$session_mode" == always ]]; then
    session_redis_addr="127.0.0.1:$((port+30))"
    session_redis=("$redis_bin/redis-cli" --raw -h 127.0.0.1 -p "$((port+30))")
    start_redis "$work/source/session-redis" session_redis "$((port+30))"
fi
if [[ "$notification_mode" != shared ]]; then
    notification_redis=("$redis_bin/redis-cli" --raw -h 127.0.0.1 -p "$((port+31))")
    start_redis "$work/source/notification-redis" notification_redis
    expected_aof=yes
    if [[ "$notification_mode" == cache ]]; then expected_aof=no; fi
    export SOCIAL_NOTIFICATION_REDIS_ADDR="127.0.0.1:$((port+31))" SOCIAL_NOTIFICATION_REDIS_PASSWORD="$REDIS_PASSWORD"
fi
if [[ "$notification_mode" != shared || "$session_mode" == always ]]; then
    {
        if [[ "$notification_mode" != shared ]]; then
            printf 'Notification Redis mode=%s address=127.0.0.1:%s\n' "$notification_mode" "$((port+31))"
        fi
        check_social_hot_redis redis "$redis_pid" yes || exit 1
        if [[ "$notification_mode" != shared ]]; then
            check_social_hot_redis notification_redis "$notification_redis_pid" "$expected_aof" || exit 1
        fi
        if [[ "$session_mode" == always ]]; then
            printf 'Session Redis mode=%s address=%s\n' "$session_mode" "$session_redis_addr"
            check_social_hot_redis session_redis "$session_redis_pid" yes || exit 1
        fi
        durability=$("${mysql[@]}" -NB -e "SELECT @@GLOBAL.innodb_flush_log_at_trx_commit, @@GLOBAL.sync_binlog")
        printf 'MySQL innodb_flush_log_at_trx_commit sync_binlog: %s\n' "$durability"
        [[ "$durability" == $'1\t1' ]] || exit 1
        echo 'PASS: local Redis ownership and persistence, MySQL durability'
    } | tee "$work/social-redis-checks.log"
fi
if [[ "$test_cluster" == 1 ]]; then start_cluster; fi
"$KAFKA_BIN_DIR/kafka-storage.sh" format -t "$("$KAFKA_BIN_DIR/kafka-storage.sh" random-uuid)" -c "$work/kafka.properties" >/dev/null
start_kafka "$work/kafka.properties"
if [[ "$mode" == microservices-db ]]; then
    source scripts/microservices-stage7.sh
    verify_domain_migration
    exit 0
fi
if [[ "$trade_rpc" == 1 || "$social_rpc" == 1 ]]; then
    source scripts/trade-stage5.sh
    prepare_trade_fixture
fi
if [[ "$social_rpc" == 1 ]]; then
    source scripts/social-stage6.sh
    prepare_social_fixture
    if [[ "$message_probe" != off ]]; then message_probe_build; fi
fi
if [[ "$mode" == payment ]]; then
    source scripts/payment-stage8.sh
    verify_payment_saga
    exit 0
fi
if [[ "$mode" == trade ]]; then
    run_trade_handoff
    exit 0
fi
if [[ "$mode" == restore ]]; then export SECKILL_PENDING_LIMIT=2; fi
# The catalog scenario explicitly exercises push fanout to 99,999 followers.
if [[ "$mode" == catalog ]]; then export AUTH_DEV_LOG_CODES=true SOCIAL_PULL_MIN_FOLLOWERS=0; fi
if [[ "$mode" == capacity ]]; then
    export PPROF_ENABLED=true KAFKA_CONSUMER_WORKERS=2
fi
if [[ "$mode" == worker-scale ]]; then
    source scripts/worker-scale.sh
    run_worker_scale
    exit 0
fi
if [[ "$mode" == orders ]]; then
    run_million_orders
    exit 0
fi
start_api
if [[ "$message_probe" != off ]]; then
    HMDP_MESSAGE_BENCH_DIR="$work/message-traces" start_worker
else
    start_worker
fi

if [[ "$mode" == catalog ]]; then
    source scripts/catalog-scenarios.sh
    run_catalog
    exit 0
fi
if [[ "$mode" == social-hot ]]; then
    source scripts/social-hot.sh
    run_social_hot
    exit 0
fi
if [[ "$mode" == social ]]; then
    source scripts/social-capacity.sh
    run_social_capacity
    exit 0
fi
if [[ "$mode" == capacity ]]; then
    source scripts/stage8-scenarios.sh
    run_capacity
    exit 0
fi
stock=4
duration=${SOAK_SECONDS:-3660}
rate=${SOAK_RATE:-10}
if [[ "$mode" == soak ]]; then stock=$((duration * rate)); fi
seed_sessions "$stock"
starts=$(date -u -d '+6 seconds' +%FT%TZ)
"$work/api" prepare-seckill -voucher-id 9700 -stock "$stock" -starts-at "$starts" -ends-at "$(date -u -d "+$((duration + 1800)) seconds" +%FT%TZ)"
while (( $(date +%s) < $(date -d "$starts" +%s) )); do sleep .2; done

if [[ "$mode" == soak ]]; then
    wait_empty
    curl -fsS "http://127.0.0.1:$((port+6))/metrics" > "$work/api-before.prom"
    curl -fsS "http://127.0.0.1:$((port+7))/metrics" > "$work/worker-before.prom"
    python3 scripts/seckill-soak.py --port "$port" --voucher 9700 --seconds "$duration" --rate "$rate" --prefix stage7- | tee "$work/soak.jsonl"
    wait_confirmed "$stock"
    wait_empty
    assert_inventory "$stock"
    curl -fsS "http://127.0.0.1:$((port+6))/metrics" > "$work/api-after.prom"
    curl -fsS "http://127.0.0.1:$((port+7))/metrics" > "$work/worker-after.prom"
    exit 0
fi

# Keep a committed baseline, then create a pending order in each queue.
first=$(submit "$HTTP_ADDR" 1)
wait_confirmed 1
wait_empty
stop "$worker_pid"; worker_pid=
second_addr="127.0.0.1:$((port+8))"
HTTP_ADDR="$second_addr" KAFKA_BROKERS= OBSERVABILITY_ADDR= "$work/api" >"$work/api-second.log" 2>&1 & second_pid=$!
wait_ready "$second_addr"
stop "$api_pid"; api_pid=
second=$(submit "$second_addr" 2)
start_api
[[ $(status 2 "$second") == pending ]]
third=$(submit "$HTTP_ADDR" 3)
key='seckill:{orders}:'
payload=$("${redis[@]}" GET "${key}order:$third")
[[ -n "$payload" ]]
printf '%s\t%s\n' "$third" "$payload" | "$KAFKA_BIN_DIR/kafka-console-producer.sh" \
    --bootstrap-server "$KAFKA_BROKERS" --topic hmdp.seckill.order.v1 --property parse.key=true --producer-property acks=all
[[ $("${redis[@]}" ZREM "${key}outbox" "$third") == 1 ]]
[[ $("${redis[@]}" ZCARD "${key}outbox") == 1 ]]
[[ $(status 1 "$first") == confirmed && $(status 3 "$third") == pending ]]
code=$(curl -sS --max-time 5 -D "$work/backpressure-headers.txt" -o "$work/backpressure.json" -w '%{http_code}' \
    -X POST -H 'Authorization: Bearer stage7-4' "http://$HTTP_ADDR/voucher-order/seckill/9700")
[[ "$code" == 503 ]]
grep -iq '^Retry-After: 1' "$work/backpressure-headers.txt"
[[ $("${redis[@]}" HGET "${key}activity:9700" stock) == 1 ]]
[[ $("${redis[@]}" HLEN "${key}activity:9700:buyers") == 3 ]]
[[ $("${redis[@]}" ZCARD "${key}outbox") == 1 ]]
[[ $("${redis[@]}" ZCARD "${key}timeouts") == 2 ]]
stop "$second_pid"; second_pid=
stop "$api_pid"; api_pid=

# Snapshot with application writes stopped. Kafka and Redis are copied only after graceful stop.
mkdir -p "$work/backup" "$work/restored/redis"
"$MYSQL_BIN_DIR/mysqldump" --no-defaults --socket="$work/mysql.sock" -u root --single-transaction --no-tablespaces "$MYSQL_DATABASE" > "$work/backup/mysql.sql"
stop "$kafka_pid"; kafka_pid=
stop "$redis_pid"; redis_pid=
stop "$mysql_pid"; mysql_pid=
cp -a "$work/source/kafka" "$work/backup/kafka"
cp -a "$work/source/redis/appendonlydir" "$work/backup/appendonlydir"
cp -a "$work/backup/kafka" "$work/restored/kafka"
cp -a "$work/backup/appendonlydir" "$work/restored/redis/appendonlydir"
sed 's|/source/kafka$|/restored/kafka|' "$work/kafka.properties" > "$work/kafka-restored.properties"
start_mysql "$work/restored/mysql"
"${mysql[@]}" "$MYSQL_DATABASE" < "$work/backup/mysql.sql"
start_redis "$work/restored/redis"
start_kafka "$work/kafka-restored.properties"
start_api
[[ $(status 1 "$first") == confirmed && $(status 2 "$second") == pending && $(status 3 "$third") == pending ]]
[[ $("${redis[@]}" ZCARD "${key}outbox") == 1 ]]
"$KAFKA_BIN_DIR/kafka-consumer-groups.sh" --bootstrap-server "$KAFKA_BROKERS" --describe --group hmdp-seckill-orders-v1 > "$work/kafka-restored-offsets.txt"
awk '$1=="hmdp-seckill-orders-v1" {committed += $4} END {exit !(committed==1)}' "$work/kafka-restored-offsets.txt"
"$KAFKA_BIN_DIR/kafka-get-offsets.sh" --bootstrap-server "$KAFKA_BROKERS" --topic hmdp.seckill.order.v1 > "$work/kafka-restored-end-offsets.txt"
awk -F: 'NF==3 {n++; end += $3} END {exit !(n==3 && end==2)}' "$work/kafka-restored-end-offsets.txt"
start_worker
wait_confirmed 3
wait_empty
[[ $(status 1 "$first") == confirmed && $(status 2 "$second") == confirmed && $(status 3 "$third") == confirmed ]]
fourth=$(submit "$HTTP_ADDR" 4)
wait_confirmed 4
wait_empty
[[ $(status 4 "$fourth") == confirmed ]]
assert_inventory 4
printf 'PASS: API restart, pending backpressure, MySQL dump, Redis AOF and Kafka log/offset recovery\n'
