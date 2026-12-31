# Preflight the exact client arguments before provisioning isolated middleware.
order_test_plan() {
    local users=${ORDER_TEST_USERS:-10000} activities=${ORDER_TEST_ACTIVITIES:-100}
    local weights=${ORDER_TEST_VOUCHER_WEIGHTS:-} schedule=${ORDER_TEST_SCHEDULE:-}
    local mode=${ORDER_TEST_AUDIT_MODE:-strict} stock=${ORDER_TEST_INITIAL_STOCK:-}
    local max_orders=${ORDER_TEST_MAX_ORDERS:-1000000} workers=${ORDER_TEST_CLIENT_CONCURRENCY:-2048}
    local total special=0
    [[ "$users" =~ ^[1-9][0-9]{0,5}$ && "$max_orders" =~ ^[1-9][0-9]{0,7}$ ]] || return 2
    (( users <= 100000 && max_orders <= 10000000 )) || return 2
    [[ -z "$stock" || "$stock" =~ ^[1-9][0-9]{0,8}$ ]] || return 2
    [[ "$mode" == strict || "$mode" == overload ]] || return 2
    [[ ${ORDER_TEST_ACCEPTED_IDS:-0} =~ ^[01]$ && ${ORDER_TEST_CONFIRMATIONS:-0} =~ ^[01]$ ]] || return 2
    [[ ${ORDER_TEST_BACKPRESSURE:-0} =~ ^(0|1|age)$ && ${ORDER_TEST_SUBSHARD_SCENARIO:-0} =~ ^[01]$ ]] || return 2
    if [[ ${ORDER_TEST_BACKPRESSURE:-0} != 0 || ${ORDER_TEST_SUBSHARD_SCENARIO:-0} == 1 ]]; then special=1; fi
    if [[ -n "$weights" || "$mode" == overload ]]; then
        [[ "$special" == 0 && -n "$schedule" && "$schedule" != *,* ]] || {
            echo 'Weighted and overload profiles require a single rate@seconds stage per orders run' >&2
            return 2
        }
    fi
    if [[ -n "$weights" ]]; then
        [[ "$schedule" =~ ^([1-9][0-9]{0,6})@([1-9][0-9]{0,7})$ ]] || return 2
        total=$((BASH_REMATCH[1] * BASH_REMATCH[2]))
        order_test_args=(-voucher-weights "$weights")
    else
        [[ "$activities" =~ ^[1-9][0-9]{0,2}$ ]] && (( activities <= 100 )) || return 2
        total=$((users * activities))
        order_test_args=(-voucher-id 9900 -vouchers "$activities")
    fi
    (( total <= max_orders )) || { echo 'Planned requests exceed ORDER_TEST_MAX_ORDERS' >&2; return 2; }
    order_test_args+=(-requests "$total" -users "$users")
    if [[ -n "$schedule" && "$special" == 0 ]]; then
        [[ "$workers" =~ ^[1-9][0-9]{0,7}$ ]] || return 2
        order_test_args+=(-schedule "$schedule" -workers "$((workers < total ? workers : total))")
    fi
    go build -o "$work/seckill-bench" ./cmd/seckill-bench || return
    if (( special )); then return 0; fi
    # Only canonical client-generated numeric IDs reach the fixture and SQL.
    "$work/seckill-bench" "${order_test_args[@]}" -plan-only |
        awk -F '\t' -v users="$users" -v expected="$total" -v stock="$stock" '
            NF != 2 || $1 !~ /^[1-9][0-9]*$/ || $2 !~ /^[1-9][0-9]*$/ || $2 > users || seen[$1]++ {exit 1}
            {sum += $2; printf "%s\t%s\t%s\n", $1, $2, stock ? stock : $2}
            END {if (!NR || NR > 100 || sum != expected) exit 1}' > "$work/orders-plan.tsv"
}

run_million_orders() {
    local users=${ORDER_TEST_USERS:-10000} activities=${ORDER_TEST_ACTIVITIES:-100}
    local rate=${ORDER_TEST_RATE:-800} sample_seconds=${ORDER_TEST_SAMPLE_SECONDS:-20}
    local partitions=24 first=9900 schedule=${ORDER_TEST_SCHEDULE:-}
    [[ "$rate" =~ ^[1-9][0-9]*$ && "$sample_seconds" =~ ^[1-9][0-9]*$ && ${ORDER_TEST_DURABLE:-0} =~ ^[01]$ ]]
    local sub_shards=${ORDER_TEST_REDIS_SUB_SHARDS:-0} initial_stock=${ORDER_TEST_INITIAL_STOCK:-$users}
    [[ "$sub_shards" =~ ^[048]$ ]]
    if (( sub_shards > 0 )); then
        [[ ${ORDER_TEST_CLUSTER:-0} == 1 && -n "$schedule" ]]
        export SECKILL_REDIS_SUBSHARDS_ENABLED=true
    fi
    if [[ -z "$schedule" ]]; then [[ "$initial_stock" == "$users" ]]; fi
    "${mysql[@]}" -BN -e 'SELECT @@GLOBAL.innodb_flush_log_at_trx_commit, @@GLOBAL.sync_binlog, @@GLOBAL.log_bin, @@GLOBAL.innodb_redo_log_capacity' > "$work/orders-mysql-settings.tsv"
    local worker_pool=${ORDER_TEST_MYSQL_MAX_OPEN_CONNS:-56} relay_workers=${ORDER_TEST_RELAY_WORKERS:-56}
    [[ "$worker_pool" =~ ^[1-9][0-9]*$ && "$relay_workers" =~ ^[1-9][0-9]*$ ]] && (( worker_pool <= 120 )) || return 2
    export KAFKA_CONSUMER_WORKERS=$partitions KAFKA_RELAY_WORKERS=$relay_workers MYSQL_MAX_OPEN_CONNS=$worker_pool
    printf 'worker_pool\t%s\nstock_buckets\t%s\nrelay_workers\t%s\n' \
        "$worker_pool" "$SECKILL_STOCK_BUCKETS" "$relay_workers" > "$work/orders-fixture.tsv"
    export SECKILL_PENDING_TIMEOUT=2h SECKILL_AUDIT_INTERVAL=10m
    "$KAFKA_BIN_DIR/kafka-topics.sh" --bootstrap-server "$KAFKA_BROKERS" --create \
        --topic hmdp.seckill.order.v1 --partitions "$partitions" --replication-factor 1
    printf 'audit_mode\t%s\npending_limit\t%s\noutbox_limit\t%s\nmax_pending_age\t%s\n' \
        "${ORDER_TEST_AUDIT_MODE:-strict}" "$SECKILL_PENDING_LIMIT" "$SECKILL_OUTBOX_LIMIT" "$SECKILL_MAX_PENDING_AGE" >> "$work/orders-fixture.tsv"
    python3 - "$users" <<'PY' | "${mysql[@]}" "$MYSQL_DATABASE"
import sys
count = int(sys.argv[1])
for start in range(1, count+1, 2000):
    rows = ','.join(f"({i}, '199{i:08d}', 'Test User {i}')" for i in range(start, min(start+2000,count+1)))
    print('INSERT INTO tb_user (id, phone, nick_name) VALUES ' + rows + ';')
PY
    seed_sessions "$users" > "$work/sessions.log"
    grep -q "errors: 0, replies: $users" "$work/sessions.log"
    if [[ ${ORDER_TEST_SUBSHARD_SCENARIO:-0} == 1 ]]; then
        source scripts/seckill-sub-shard-scenarios.sh
        run_sub_shard_scenarios
        return
    fi
    if [[ ${ORDER_TEST_BACKPRESSURE:-0} == age ]]; then
        source scripts/order-profile.sh
        order_test_age_backpressure "$first"
        return
    fi
    if [[ ${ORDER_TEST_BACKPRESSURE:-0} == 1 ]]; then
        source scripts/order-profile.sh
        order_test_backpressure "$first" "$users"
        return
    fi
    MYSQL_MAX_OPEN_CONNS=56 start_api
    start_worker
    local starts ends id demand stock
    local -a vouchers=()
    local lead=20
    if [[ -z "$schedule" ]]; then lead=$((lead + activities)); fi
    starts=$(date -u -d "+$lead seconds" +%FT%TZ)
    ends=$(date -u -d '+2 hours' +%FT%TZ)
    while IFS=$'\t' read -r id demand stock; do
        vouchers+=("$id")
        "$work/api" prepare-seckill -voucher-id "$id" -stock "$stock" -redis-sub-shards "$sub_shards" -starts-at "$starts" -ends-at "$ends"
    done < "$work/orders-plan.tsv" > "$work/prepare.log" 2>&1
    while (( $(date +%s) < $(date -d "$starts" +%s) )); do sleep .5; done

    if [[ -n "$schedule" ]]; then
        source scripts/order-profile.sh
        order_test_profile "$users" "$partitions" "${vouchers[@]}"
        return
    fi

    local lock_baseline total=$((users * activities))
    lock_baseline=$(order_test_lock_stats)
    local began=$SECONDS
    "$work/seckill-bench" -target "http://$HTTP_ADDR" -voucher-id "$first" -vouchers "$activities" \
        -requests "$total" -workers "$((total < 128 ? total : 128))" -rate "$rate" -users "$users" -token-prefix stage7- \
        > "$work/orders-http.json" 2> "$work/orders-client.log" &
    benchmark_pid=$!
    printf 'elapsed\torders\tconfirmed\tcancelled\tremaining\toutbox\tpending\tkafka_lag\tlock_waits\tlock_wait_ms\tphase\n' > "$work/orders-progress.tsv"
    local progress outbox pending confirmed kafka_lag lock_sample phase=submit
    local baseline_waits baseline_lock_ms waits lock_ms http_reported=0
    IFS=$'\t' read -r baseline_waits baseline_lock_ms <<< "$lock_baseline"
    while true; do
        if [[ "$phase" == http_end ]]; then phase=drain; fi
        if [[ "$phase" == submit ]] && ! kill -0 "$benchmark_pid" 2>/dev/null; then
            phase=http_end
        fi
        local elapsed=$((SECONDS-began))
        progress=$("${mysql[@]}" -BN "$MYSQL_DATABASE" -e "
            SELECT (SELECT COUNT(*) FROM seckill_orders),
                   (SELECT COUNT(*) FROM seckill_orders WHERE status='confirmed'),
                   (SELECT COUNT(*) FROM seckill_orders WHERE status='cancelled'),
                   (SELECT COALESCE(SUM(remaining_stock), 0) FROM seckill_activities WHERE stock_buckets=0) +
                   (SELECT COALESCE(SUM(remaining_stock), 0) FROM seckill_stock_buckets)")
        local queues
        queues=$(order_test_queues "${vouchers[@]}")
        read -r outbox pending <<< "$queues"
        curl -fsS --max-time 5 "http://127.0.0.1:$((port+7))/metrics" > "$work/orders-worker.prom"
        kafka_lag=$(awk -v expected="$partitions" '/^hmdp_seckill_kafka_lag\{.*topic="hmdp.seckill.order.v1"/ {n++; sum+=$2}
            END {if (n==expected) print sum; else print "NA"}' "$work/orders-worker.prom")
        lock_sample=$(order_test_lock_stats)
        IFS=$'\t' read -r waits lock_ms <<< "$lock_sample"
        printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$elapsed" "$progress" "$outbox" "$pending" "$kafka_lag" \
            "$((waits - baseline_waits))" "$((lock_ms - baseline_lock_ms))" "$phase" | tee -a "$work/orders-progress.tsv"
        IFS=$'\t' read -r _ confirmed _ _ <<< "$progress"
        if [[ "$phase" != submit ]]; then
            if (( http_reported == 0 )); then
                wait "$benchmark_pid"
                benchmark_pid=
                cat "$work/orders-http.json"
                python3 -c 'import json,sys; r=json.load(open(sys.argv[1])); assert r["accepted"]==int(sys.argv[2]),r' "$work/orders-http.json" "$total"
                http_reported=1
            fi
            if [[ "$confirmed" == "$total" && "$pending" == 0 && "$outbox" == 0 ]]; then break; fi
        fi
        (( SECONDS-began < 5400 )) || { echo 'Orders did not drain within 90 minutes' >&2; return 1; }
        sleep "$sample_seconds"
    done
    local summary
    summary=$("${mysql[@]}" -BN "$MYSQL_DATABASE" -e "
        SELECT (SELECT COUNT(*) FROM seckill_orders), (SELECT COUNT(*) FROM seckill_order_claims),
        (SELECT COUNT(*) FROM seckill_dead_letters), (SELECT COUNT(*) FROM seckill_reservation_anomalies),
        (SELECT COUNT(*) FROM seckill_activities a WHERE (CASE WHEN a.stock_buckets=0 THEN a.remaining_stock ELSE
         (SELECT SUM(b.remaining_stock) FROM seckill_stock_buckets b WHERE b.voucher_id=a.id) END)=0),
        (SELECT COUNT(*) FROM seckill_orders o LEFT JOIN tb_user u ON u.id=o.user_id WHERE u.id IS NULL)")
    printf 'orders\tclaims\tdead_letters\tanomalies\tempty_activities\tunknown_users\n%s\n' "$summary" | tee "$work/orders-summary.tsv"
    [[ "$summary" == "$total"$'\t'"$total"$'\t0\t0\t'"$activities"$'\t0' ]]
    local cursor=0 sample
    for (( sample=0; sample<18; sample++ )); do
        curl -fsS --max-time 5 "http://127.0.0.1:$((port+7))/metrics" > "$work/orders-worker.prom"
        if awk -v expected="$((partitions+1))" '/^hmdp_seckill_kafka_lag\{/ {n++; lag+=$2} END {exit !(n==expected && lag==0)}' "$work/orders-worker.prom"; then
            cursor=1
            break
        fi
        sleep 5
    done
    [[ "$cursor" == 1 ]]
    "$KAFKA_BIN_DIR/kafka-consumer-groups.sh" --bootstrap-server "$KAFKA_BROKERS" --describe \
        --group hmdp-seckill-orders-v1 > "$work/orders-offsets-after.txt"
    awk -v expected="$partitions" '$2=="hmdp.seckill.order.v1" {
        n++
        # Kafka prints a dash for a partition with no committed offset.
        if ($6!="0" && !($4=="-" && $5=="0" && $6=="-")) failed=1
    } END {exit (n!=expected || failed)}' "$work/orders-offsets-after.txt"
    for voucher_id in "${vouchers[@]}"; do
        assert_inventory "$users" "$work/audit-$voucher_id.json"
    done > "$work/orders-audits.log"
    if [[ ${ORDER_TEST_LIFECYCLE:-0} == 1 ]]; then
        order_test_lifecycle "$first" "$users"
    fi
    printf 'PASS %s confirmed orders and %s consistent activity audits\n' "$total" "$activities"
}

order_test_lifecycle() {
    local first=$1 stock=$2 order pending replacement restored attempt voucher_id=$1
    order=$("${mysql[@]}" -BN "$MYSQL_DATABASE" -e "SELECT id FROM seckill_orders WHERE voucher_id=$first AND user_id=1 AND status='confirmed'")
    [[ $(status 1 "$order") == confirmed ]]
    stop "$worker_pid"; worker_pid=
    cancel_order() {
        curl -fsS --max-time 6 -X POST -H 'Authorization: Bearer stage7-1' "http://$HTTP_ADDR/voucher-order/$1/cancel" |
            python3 -c 'import json,sys; r=json.load(sys.stdin)["data"]; assert r["order"]["status"]=="cancelled" and not r["compensationPending"], r'
    }
    cancel_order "$order"
    cancel_order "$order"
    [[ $(status 1 "$order") == cancelled ]]
    restored=$("${mysql[@]}" -BN "$MYSQL_DATABASE" -e "SELECT CASE WHEN a.stock_buckets=0 THEN a.remaining_stock ELSE
      (SELECT SUM(b.remaining_stock) FROM seckill_stock_buckets b WHERE b.voucher_id=a.id) END FROM seckill_activities a WHERE a.id=$first")
    [[ "$restored" == 1 ]]
    pending=$(submit "$HTTP_ADDR" 1)
    [[ $(status 1 "$pending") == pending ]]
    cancel_order "$pending"
    [[ $(status 1 "$pending") == cancelled ]]
    replacement=$(submit "$HTTP_ADDR" 1)
    [[ "$replacement" != "$pending" && "$pending" != "$order" ]]
    start_worker
    for attempt in $(seq 1 60); do
        if [[ $(status 1 "$replacement") == confirmed ]]; then break; fi
        sleep .5
    done
    [[ $(status 1 "$replacement") == confirmed ]]
    assert_inventory "$stock" "$work/lifecycle-audit.json"
    printf 'PASS confirmed cancellation, idempotent refund, pending cancellation and reorder\n'
}

order_test_lock_stats() {
    "${mysql[@]}" -BN -e "SELECT MAX(IF(VARIABLE_NAME='Innodb_row_lock_waits', VARIABLE_VALUE+0, NULL)),
        MAX(IF(VARIABLE_NAME='Innodb_row_lock_time', VARIABLE_VALUE+0, NULL))
        FROM performance_schema.global_status
        WHERE VARIABLE_NAME IN ('Innodb_row_lock_waits', 'Innodb_row_lock_time')"
}

order_test_queues() {
    local voucher prefix queue count total
    local -a prefixes=('seckill:{orders}:') command=("${redis[@]}")
    local -A seen=()
    if [[ ${SECKILL_REDIS_SHARDED:-false} == true ]]; then
        prefixes=()
        if [[ -n ${SECKILL_REDIS_CLUSTER_ADDRS:-} ]]; then
            local seed=${SECKILL_REDIS_CLUSTER_ADDRS%%,*}
            command=("$redis_bin/redis-cli" --raw -e -c -h "${seed%:*}" -p "${seed##*:}")
        fi
        for voucher in "$@"; do
            while read -r prefix; do
                if [[ -z ${seen[$prefix]:-} ]]; then
                    prefixes+=("$prefix")
                    seen[$prefix]=1
                fi
            done < <(order_test_shard_prefixes "$voucher")
        done
    fi
    for queue in outbox timeouts; do
        total=0
        for prefix in "${prefixes[@]}"; do
            count=$("${command[@]}" ZCARD "$prefix$queue") || return
            [[ "$count" =~ ^[0-9]+$ ]] || return 1
            total=$((total+count))
        done
        printf '%d ' "$total"
    done
    printf '\n'
}

order_test_shard_prefixes() {
    local voucher=$1 index
    # Normalise the signed shell remainder for uint64 voucher IDs.
    local shard=$(((voucher%16+16)%16))
    if (( ${ORDER_TEST_REDIS_SUB_SHARDS:-0} > 0 )); then
        for ((index=0; index<ORDER_TEST_REDIS_SUB_SHARDS; index++)); do
            printf 'seckill:{orders:v3:%02d}:\n' "$(((shard+index)%16+1))"
        done
    else
        printf 'seckill:{orders:v2:%02d}:\n' "$((shard+1))"
    fi
}
