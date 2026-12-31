# Sourced only for the disposable stage7 fixture. Run all groups serially
# with the same worker count, Redis mode, fixture size and probe cadence.
# SOCIAL_HOT_MESSAGE_PROBE=same SOCIAL_HOT_PROBE_FOLLOWERS=10000 bash scripts/stage7-local.sh social-hot
message_probe_configure() {
    umask 077
    probe_pid= probe_load_pid= observe_pid=
    probe_workers=${SOCIAL_HOT_PROBE_WORKERS:-3}
    probe_followers=${SOCIAL_HOT_PROBE_FOLLOWERS:-10000}
    probe_rate=${SOCIAL_HOT_PROBE_RATE:-4}
    probe_every=${SOCIAL_HOT_PROBE_SPECIAL_EVERY:-30}
    export SOCIAL_HOT_SECONDS=${SOCIAL_HOT_SECONDS:-900}
    if [[ "$mode" != social-hot || ! "$message_probe" =~ ^(control|same|cross)$ ||
          ! "$probe_workers" =~ ^(1|3)$ || ! "$probe_followers" =~ ^(10000|100000)$ ||
          ! "$probe_rate" =~ ^[1-8]$ || ! "$probe_every" =~ ^[1-9][0-9]{0,3}$ ||
          ! "$SOCIAL_HOT_SECONDS" =~ ^[1-9][0-9]{0,2}$ || ! "$port" =~ ^[1-9][0-9]{3,4}$ ]] ||
       (( SOCIAL_HOT_SECONDS < 2 || SOCIAL_HOT_SECONDS > 900 || probe_every < 2 || probe_every > 3600 || port > 65504 )); then
        echo 'Use social-hot, control|same|cross, workers 1|3, followers 10000|100000, rate 1..8, special interval 2..3600s, duration 2..900s and a decimal base port.' >&2
        return 2
    fi
    : "${ETCD_BIN_DIR:?set ETCD_BIN_DIR to the etcd release directory}"
    command -v setsid >/dev/null
    # Keep combined traffic independent of the additional probe operations.
    # Profiles stay static for both shared and dedicated Social fixtures.
    local setting key value
    for setting in SOCIAL_HOT_RPC=1 SOCIAL_HOT_WORKLOAD=combined SOCIAL_HOT_APIS=2 \
        SOCIAL_HOT_RATE=360 SOCIAL_HOT_ORDER_RATE=5 SOCIAL_LOAD_PROCESSES=2 SOCIAL_LOAD_CLIENTS=48 \
        SOCIAL_LOAD_USERS=4096 SOCIAL_LOAD_USER_STRIDE=1 SOCIAL_HOT_PUBLISH_PERCENT=5 \
        SOCIAL_HOT_INBOX_VIEWERS=1200 SOCIAL_HOT_WARM_VIEWERS=1200 SOCIAL_HOT_FAULTS=0 SOCIAL_HOT_INTEGRATION=0 \
        SOCIAL_DETAIL_L1=true SOCIAL_DETAIL_CACHE=true SOCIAL_PROFILE_PROJECTION=true SOCIAL_PROFILE_CONSUMER=false; do
        key=${setting%=*}
        value=${setting#*=}
        if [[ ${!key:-$value} != "$value" ]]; then
            printf 'Message probe requires %s\n' "$setting" >&2
            return 2
        fi
        export "$setting"
    done
    if [[ -n ${STAGE7_RUNTIME_DIR:-} ]]; then
        STAGE7_RUNTIME_DIR=$(realpath -m -- "$STAGE7_RUNTIME_DIR")
        export STAGE7_RUNTIME_DIR
    fi
}

message_probe_build() {
    mkdir -m 700 "$work/message-traces"
    go build -tags messagebench -o "$work/social-worker" ./app/social/worker
    go build -o "$work/message-probe" ./cmd/message-probe
}

# setsid keeps the HTTP process pool isolated even if its leader has exited.
message_probe_stop_group() {
    local group=$1 deadline=$((SECONDS+5))
    kill -TERM -- "-$group" 2>/dev/null || return 0
    while kill -0 -- "-$group" 2>/dev/null && (( SECONDS < deadline )); do sleep .1; done
    kill -KILL -- "-$group" 2>/dev/null || true
}

message_probe_cleanup() {
    if [[ -n "$probe_load_pid" ]]; then
        message_probe_stop_group "$probe_load_pid"
        stop "$probe_load_pid" || true
    fi
    stop "$probe_pid" || true
    stop "$observe_pid" || true
    rm -f -- "$work/message-probe" "$work"/{gateway,gateway-second,user,social,social-second,trade,shop}.yaml
    if [[ ! -s "$work/probe-result.json" ]]; then
        printf '%s\n' '{"measurement_valid":false,"run_valid":false,"slo_met":false,"reason":"incomplete"}' > "$work/probe-result.json" || true
    fi
}

message_probe_seed() {
    probe_args=(-group "$message_probe" -followers "$probe_followers" -seconds "$duration"
                -rate "$probe_rate" -special-every "$probe_every" -port "$port" -dir "$work")
    if [[ "$message_fanout" != off ]]; then
        probe_args+=(-fanout "$message_fanout")
        "$work/message-probe" seed-users "${probe_args[@]}"
    fi
    local -x MYSQL_DATABASE=$social_db MYSQL_USER=$social_db MYSQL_PASSWORD=$social_password
    "$work/message-probe" seed "${probe_args[@]}"
    seed_sessions --probe-users "$work/probe-users.txt" > "$work/probe-sessions.log"
    local i health
    for ((i=2; i<=probe_workers; i++)); do
        health="127.0.0.1:$((port + 32 + (i-2)*2))"
        WORKER_HEALTH_ADDR="$health" OBSERVABILITY_ADDR="127.0.0.1:$((port + 33 + (i-2)*2))" \
            SOCIAL_MESSAGE_FANOUT_ENABLED=$fanout_enabled SOCIAL_MESSAGE_FANOUT_PACING_ENABLED=$fanout_pacing_enabled \
            HMDP_MESSAGE_BENCH_DIR="$work/message-traces" "$work/social-worker" > "$work/worker-$i.log" 2>&1 &
        scale_worker_pids+=("$!")
        wait_ready "$health"
    done
    python3 scripts/message_probe_report.py context "$work" "$notification_mode" "$worker_pid" "${scale_worker_pids[@]}"
    message_probe_drain before
}

message_probe_drain() {
    if [[ "$message_fanout" != off ]]; then
        local -x MYSQL_DATABASE=$social_db MYSQL_USER=$social_db MYSQL_PASSWORD=$social_password
        message_split_drain "$1"
        return
    fi
    local phase=$1 deadline=$((SECONDS+120)) pending file="$work/probe-kafka-$1"
    while (( SECONDS < deadline )); do
        pending=$("${mysql[@]}" -N "$MYSQL_DATABASE" -e 'SELECT COUNT(*) FROM social_message_outbox')
        printf '%s\t%s\t%s\n' "$(date +%s)" "$phase" "$pending" >> "$work/probe-outbox.tsv"
        if [[ "$pending" == 0 ]] && timeout 15 "$work/message-probe" snapshot "${probe_args[@]}" \
            -workers "$probe_workers" > "$file.owners" 2> "$file.log"; then
            if [[ "$phase" == after ]]; then
                cmp "$work/probe-kafka-before.owners" "$file.owners" || return 1
            fi
            return 0
        fi
        sleep 1
    done
    echo "Kafka assignment or drain failed ($phase)" >&2
    return 1
}

message_probe_snapshot() {
    social_hot_snapshot "$1"
    local i
    if [[ "$message_fanout" != off && "$1" != load-end ]]; then
        check_message_profiles "$work/social-api-$1.prom"
        check_message_profiles "$work/social-api-second-$1.prom"
        check_message_worker "$work/social-worker-$1.prom"
    fi
    for ((i=2; i<=probe_workers; i++)); do
        curl -fsS --max-time 3 "http://127.0.0.1:$((port + 33 + (i-2)*2))/metrics" > "$work/social-worker-$i-$1.prom"
        if [[ "$message_fanout" != off && "$1" != load-end ]]; then
            check_message_worker "$work/social-worker-$i-$1.prom"
        fi
    done
}

message_probe_launch() {
    local voucher_start=$1 start_ns
    shift
    message_probe_snapshot before
    social_hot_sample_loop > "$work/social-samples.tsv" & social_sampler_pid=$!
    start_ns=$(python3 - "$(date -d "$voucher_start" +%s%N)" <<'PY'
import sys, time
print(max(int(sys.argv[1]), time.time_ns() + 5_000_000_000))
PY
)
    printf '%s\n' "$start_ns" > "$work/probe-start-ns"
    MYSQL_DATABASE=$social_db MYSQL_USER=$social_db MYSQL_PASSWORD=$social_password \
        "$work/message-probe" observe "${probe_args[@]}" -start-ns "$start_ns" > "$work/probe-observe.log" 2>&1 & observe_pid=$!
    MYSQL_DATABASE=$social_db MYSQL_USER=$social_db MYSQL_PASSWORD=$social_password \
        "$work/message-probe" run "${probe_args[@]}" -start-ns "$start_ns" > "$work/probe-run.log" 2>&1 & probe_pid=$!
    SOCIAL_HOT_START_NS="$start_ns" SOCIAL_HOT_TIMING_DIR="$work" setsid python3 scripts/social_hot.py load \
        "$rate" "$duration" "$workload" "$((stock+1))" "$@" > "$work/social-hot.json" & probe_load_pid=$!
    python3 scripts/seckill-soak.py --port "$port" --voucher "$voucher_id" --seconds "$duration" \
        --rate "$order_rate" --prefix stage7- --measure-confirmation --probe-start-ns "$start_ns" \
        > "$work/seckill-soak.jsonl" & benchmark_pid=$!
    python3 -c 'import sys,time; time.sleep(max(0, (int(sys.argv[1])-time.time_ns())/1e9))' "$start_ns"
    kill -0 "$probe_pid" "$probe_load_pid" "$observe_pid" "$benchmark_pid"
}

# Keep independent audits running when an earlier check fails. Run each one
# under errexit, since wrapping a shell function in "if" disables its checks.
message_probe_check() {
    local name=$1
    shift
    set +e
    (set -e; "$@")
    local status=$?
    set -e
    printf '%s\t%s\n' "$name" "$status" >> "$work/probe-checks.tsv"
}

message_probe_wait() {
    local -n child=$2
    local status=0
    wait "$child" || status=$?
    if [[ "$1" == social_load ]]; then message_probe_stop_group "$child"; fi
    child=
    printf '%s\t%s\n' "$1" "$status" >> "$work/probe-checks.tsv"
}

message_probe_finish() {
    message_probe_wait social_load probe_load_pid
    local sampler_status=0
    stop "$social_sampler_pid" || sampler_status=$?
    printf 'sampler\t%s\n' "$sampler_status" >> "$work/probe-checks.tsv"
    social_sampler_pid=
    message_probe_check load_end message_probe_snapshot load-end
    message_probe_wait orders benchmark_pid
    message_probe_wait probe probe_pid
    message_probe_check kafka message_probe_drain after
    kill -TERM "$observe_pid" 2>/dev/null || true
    message_probe_wait observer observe_pid
    MYSQL_DATABASE=$social_db MYSQL_USER=$social_db MYSQL_PASSWORD=$social_password \
        message_probe_check delivery "$work/message-probe" audit "${probe_args[@]}"
    message_probe_check inventory social_hot_order_audit
    message_probe_check counters social_hot_assert_counters
    message_probe_check inbox social_hot_audit_inbox "$@"
    message_probe_check after message_probe_snapshot after
    message_probe_check budget social_hot_error_budget
    # Keep the workers alive through the drain and the final metrics snapshot.
    local pid worker_status=0
    for pid in "$worker_pid" "${scale_worker_pids[@]}"; do
        stop "$pid" || worker_status=1
    done
    worker_pid=
    scale_worker_pids=()
    printf 'workers\t%s\n' "$worker_status" >> "$work/probe-checks.tsv"
    python3 scripts/message_probe_report.py run "$work"
}
