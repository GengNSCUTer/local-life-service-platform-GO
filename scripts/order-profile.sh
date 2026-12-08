# Sourced after the isolated order fixture starts up.
order_test_profile() {
    local first=$1 users=$2 activities=$3 partitions=$4 schedule=$5 initial_stock=$6
    local total=$((users * activities)) workers=${ORDER_TEST_CLIENT_CONCURRENCY:-2048}
    local interval=${ORDER_TEST_PROFILE_INTERVAL:-10} began=$SECONDS lock_waits lock_ms elapsed next=0
    local confirmed cancelled outbox pending lag progress queues benchmark_exit=0
    local sent=-1 status=timeout drained_seconds=-1
    local missed_ppm=${ORDER_TEST_ALLOW_MISSED_PPM:-0}
    local restart_at=${ORDER_TEST_RESTART_WORKER_AT:-0} restarted=0
    local restart_mysql_at=${ORDER_TEST_RESTART_MYSQL_AT:-0} mysql_restarted=0
    [[ "$interval" =~ ^[1-9][0-9]?$ && "$missed_ppm" =~ ^(0|[1-9][0-9]{0,3})$ ]]
    [[ "$restart_at" =~ ^(0|[1-9][0-9]*)$ && "$restart_mysql_at" =~ ^(0|[1-9][0-9]*)$ ]]
    read -r lock_waits lock_ms < <(order_test_lock_stats)
    mkdir -p "$work/metrics"
    local -a record=()
    if [[ ${ORDER_TEST_ACCEPTED_IDS:-0} == 1 ]]; then record=(-accepted-ids "$work/orders-accepted.tsv"); fi
    "$work/seckill-bench" -target "http://$HTTP_ADDR" -voucher-id "$first" -vouchers "$activities" \
        -requests "$total" -workers "$((workers < total ? workers : total))" -schedule "$schedule" \
        -users "$users" -token-prefix stage7- "${record[@]}" > "$work/orders-http.json" 2> "$work/orders-client.log" &
    benchmark_pid=$!
    printf 'elapsed\tconfirmed\tcancelled\toutbox\tpending\tkafka_lag\tlock_waits\tlock_wait_ms\n' > "$work/orders-progress.tsv"
    while (( SECONDS - began <= 5400 )); do
        elapsed=$((SECONDS - began))
        if [[ -n "$benchmark_pid" ]] && ! kill -0 "$benchmark_pid" 2>/dev/null; then
            wait "$benchmark_pid" || benchmark_exit=$?
            benchmark_pid=
            if (( benchmark_exit != 0 )); then
                status=client_failed
                break
            fi
            sent=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["total"]["sent"])' "$work/orders-http.json")
        fi
        progress=$("${mysql[@]}" -BN "$MYSQL_DATABASE" -e \
            "SELECT (SELECT COUNT(*) FROM seckill_orders WHERE status='confirmed'), (SELECT COUNT(*) FROM seckill_orders WHERE status='cancelled')")
        read -r confirmed cancelled <<< "$progress"
        queues=$(order_test_queues "$first" "$activities")
        read -r outbox pending <<< "$queues"
        local lock_sample waits wait_ms lag_sample
        lock_sample=$(order_test_lock_stats)
        read -r waits wait_ms <<< "$lock_sample"
        order_test_metrics "$elapsed"
        if [[ ${ORDER_TEST_DIAGNOSTICS:-0} == 1 ]]; then
            order_test_diagnostics "$elapsed" "$first" "$activities"
        fi
        lag_sample=$(awk -v partitions="$partitions" '
            /^hmdp_seckill_kafka_lag\{.*topic="hmdp.seckill.order.v1"/ {n++; sum+=$2}
            END {if (n==partitions) print sum; else print "NA"}' "$work/metrics/$elapsed-worker.prom")
        lag=$lag_sample
        printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$elapsed" "$confirmed" "$cancelled" "$outbox" "$pending" "$lag" \
            "$((waits - lock_waits))" "$((wait_ms - lock_ms))" | tee -a "$work/orders-progress.tsv"
        if (( restart_at > 0 && restarted == 0 && elapsed >= restart_at && pending > 0 && confirmed > 0 )); then
            printf 'elapsed_s\tconfirmed\toutbox\tpending\tkafka_lag\n%s\t%s\t%s\t%s\t%s\n' \
                "$elapsed" "$confirmed" "$outbox" "$pending" "$lag" > "$work/orders-worker-restart.tsv"
            kill -KILL "$worker_pid"
            wait "$worker_pid" 2>/dev/null || true
            worker_pid=
            start_worker
            restarted=1
        fi
        if (( restart_mysql_at > 0 && mysql_restarted == 0 && elapsed >= restart_mysql_at && pending > 0 && confirmed > 0 )); then
            printf 'elapsed_s\tconfirmed\toutbox\tpending\tkafka_lag\n%s\t%s\t%s\t%s\t%s\n' \
                "$elapsed" "$confirmed" "$outbox" "$pending" "$lag" > "$work/orders-mysql-restart.tsv"
            kill -KILL "$mysql_pid"
            wait "$mysql_pid" 2>/dev/null || true
            mysql_pid=
            sleep 3
            run_mysql "$mysql_data"
            mysql_restarted=1
            # Global status counters start again when MySQL restarts.
            lock_waits=$((lock_waits - waits))
            lock_ms=$((lock_ms - wait_ms))
        fi
        if (( sent >= 0 && outbox == 0 && pending == 0 )) && [[ "$lag" == 0 ]]; then
            status=drained
            drained_seconds=$elapsed
            break
        fi
        if df -Pk "$work" | awk 'END {exit !($4 < 50 * 1024 * 1024)}'; then
            status=disk_guard
            break
        fi
        next=$((next+interval))
        if (( next > SECONDS - began )); then sleep "$((next - (SECONDS - began)))"; fi
    done
    printf '%s\t%s\n' "$status" "$drained_seconds" > "$work/orders-finish.tsv"
    if [[ -n "$benchmark_pid" ]]; then stop "$benchmark_pid" || true; benchmark_pid=; fi
    order_test_profile_audit "$first" "$users" "$activities" "$partitions" "$initial_stock"
    if (( ${#record[@]} > 0 )); then
        "${mysql[@]}" -BN "$MYSQL_DATABASE" -e "SELECT id,voucher_id,user_id FROM seckill_orders WHERE status='confirmed' ORDER BY id" > "$work/orders-confirmed.tsv"
        LC_ALL=C sort -o "$work/orders-accepted-sorted.tsv" "$work/orders-accepted.tsv"
        cmp "$work/orders-accepted-sorted.tsv" "$work/orders-confirmed.tsv"
    fi
    ORDER_TEST_PROFILE_INTERVAL="$interval" ORDER_TEST_ALLOW_MISSED_PPM="$missed_ppm" python3 scripts/order-profile-report.py "$work"
    if (( restart_at > 0 && restarted == 0 )); then
        printf 'Worker restart was not exercised\n' >&2
        return 1
    fi
    if (( restart_mysql_at > 0 && mysql_restarted == 0 )); then
        printf 'MySQL restart was not exercised\n' >&2
        return 1
    fi
}

order_test_metrics() {
    local elapsed=$1 role node
    for role in api worker; do
        node=$((port+6))
        if [[ "$role" == worker ]]; then node=$((port+7)); fi
        # An overloaded metrics endpoint leaves a visible gap in the report.
        curl -fsS --max-time 2 "http://127.0.0.1:$node/metrics" > "$work/metrics/$elapsed-$role.prom" || true
    done
    {
        date +%s
        cat /proc/diskstats
        rg '^(MemAvailable|MemTotal):' /proc/meminfo
        ps -o pid,pcpu,rss,comm -p "$(IFS=,; echo "$api_pid,$worker_pid,$mysql_pid,$kafka_pid,$redis_pid${trade_pid:+,$trade_pid}${cluster_pids[*]:+,${cluster_pids[*]}}")"
        printf '%s
' "$REDIS_ADDR"
        "$redis_bin/redis-cli" -p "$((port+2))" INFO stats | rg '^(instantaneous_ops_per_sec|rejected_connections|total_commands_processed):' || true
        for node in ${SECKILL_REDIS_CLUSTER_ADDRS//,/ }; do
            printf '%s\n' "$node"
            "$redis_bin/redis-cli" -p "${node##*:}" INFO stats | rg '^(instantaneous_ops_per_sec|rejected_connections|total_commands_processed):' || true
        done
    } > "$work/metrics/$elapsed-resources.txt"
}

order_test_diagnostics() {
    local elapsed=$1 first=$2 activities=$3 node
    "${mysql[@]}" -BN -e "
        SELECT VARIABLE_NAME, VARIABLE_VALUE FROM performance_schema.global_status
        WHERE VARIABLE_NAME IN ('Innodb_log_waits','Innodb_os_log_written','Innodb_redo_log_current_lsn',
            'Innodb_redo_log_checkpoint_lsn','Innodb_buffer_pool_wait_free','Threads_running');
        SELECT EVENT_NAME, COUNT_MISC, SUM_TIMER_MISC FROM performance_schema.file_summary_by_event_name
        WHERE EVENT_NAME IN ('wait/io/file/innodb/innodb_log_file','wait/io/file/sql/binlog');
        SELECT l.OBJECT_NAME, COALESCE(l.INDEX_NAME, ''), COUNT(*) FROM performance_schema.data_lock_waits w
        JOIN performance_schema.data_locks l ON l.ENGINE=w.ENGINE AND l.ENGINE_LOCK_ID=w.REQUESTING_ENGINE_LOCK_ID
        WHERE l.OBJECT_SCHEMA='$MYSQL_DATABASE' GROUP BY l.OBJECT_NAME,l.INDEX_NAME" > "$work/metrics/$elapsed-mysql.tsv"
    for node in ${SECKILL_REDIS_CLUSTER_ADDRS//,/ }; do
        "$redis_bin/redis-cli" -p "${node##*:}" INFO cpu stats commandstats latencystats |
            tr -d '\r' > "$work/metrics/$elapsed-redis-${node##*:}.txt"
    done
    if (( activities == 1 )) && [[ ${ORDER_TEST_CLUSTER:-0} == 1 ]]; then
        local prefix id
        local -a cluster_redis=("$redis_bin/redis-cli" --raw -c -p "$((port+8))")
        while read -r prefix; do
            id=$("${cluster_redis[@]}" ZRANGE "${prefix}outbox" 0 0)
            if [[ -n "$id" ]]; then
                "${cluster_redis[@]}" GET "${prefix}order:$id" |
                    python3 -c 'import datetime,json,sys; s=sys.stdin.read().strip(); print((datetime.datetime.now(datetime.timezone.utc)-datetime.datetime.fromisoformat(json.loads(s)["occurred_at"])).total_seconds()) if s else None' \
                    > "$work/metrics/$elapsed-${prefix##*v[23]:}-outbox-head-age-s.txt"
            fi
        done < <(order_test_shard_prefixes "$first")
    fi
}

order_test_profile_audit() {
    local first=$1 users=$2 activities=$3 partitions=$4 initial_stock=$5 last=$((first+activities-1))
    "${mysql[@]}" -B "$MYSQL_DATABASE" -e "
        SELECT COUNT(*) AS orders, SUM(status='confirmed') AS confirmed, SUM(status='cancelled') AS cancelled,
        SUM(o.voucher_id < $first OR o.voucher_id > $last OR o.user_id < 1 OR o.user_id > $users) AS unexpected_pairs,
        SUM(c.order_id IS NULL) AS missing_matching_claims
        FROM seckill_orders o LEFT JOIN seckill_order_claims c
        ON c.voucher_id=o.voucher_id AND c.user_id=o.user_id AND c.order_id=o.id;
        SELECT (SELECT COUNT(*) FROM seckill_order_claims) AS claims,
        (SELECT COUNT(*) FROM seckill_dead_letters) AS dead_letters,
        (SELECT COUNT(*) FROM seckill_reservation_anomalies) AS reservation_anomalies" \
        > "$work/orders-summary.tsv"
    local offsets=fail
    if timeout 30 "$KAFKA_BIN_DIR/kafka-consumer-groups.sh" --bootstrap-server "$KAFKA_BROKERS" --describe \
        --group hmdp-seckill-orders-v1 > "$work/orders-offsets-after.txt" &&
        awk -v partitions="$partitions" '$2=="hmdp.seckill.order.v1" {
            n++; if ($6!="0" && !($4=="-" && $5=="0" && $6=="-")) nonzero++
        } END {exit (n!=partitions || nonzero)}' "$work/orders-offsets-after.txt"; then
        offsets=pass
    fi
    local inventory=pass voucher_id
    for (( voucher_id=first; voucher_id<=last; voucher_id++ )); do
        "$work/api" audit-seckill -voucher-id "$voucher_id" > "$work/audit-$voucher_id.json" || inventory=fail
    done > "$work/orders-audits.log" 2>&1
    python3 - "$work" "$first" "$last" "$initial_stock" >> "$work/orders-audits.log" 2>&1 <<'PY' || inventory=fail
import json
import sys
from pathlib import Path

work = Path(sys.argv[1])
first, last, stock = map(int, sys.argv[2:])
for voucher in range(first, last + 1):
    audit = json.loads((work / f"audit-{voucher}.json").read_text())
    assert audit["status"] == "consistent" and audit["totalStock"] == stock, audit
    assert audit["mysqlRemaining"] == audit["redisRemaining"] == stock - audit["confirmedOrders"], audit
    for part in audit.get("redisSubShards", []):
        assert part["status"] == "consistent" and part["redisBuyers"] == part["confirmedOrders"], audit
PY
    printf '%s\t%s\n' "$offsets" "$inventory" > "$work/orders-audit-status.tsv"
}

order_test_backpressure() {
    local first=$1 users=$2 limit=16 index selector phase starts ends key user stock buyers pending
    local -a redis_cluster=("$redis_bin/redis-cli" --raw -e -c -p "$((port+8))")
    local -a rejected_users=()
    [[ "$users" == 5000 && ${ORDER_TEST_CLUSTER:-0} == 1 ]]
    starts=$(date -u -d '+5 seconds' +%FT%TZ)
    ends=$(date -u -d '+2 hours' +%FT%TZ)
    for index in 0 1; do
        "$work/api" prepare-seckill -voucher-id "$((first+index))" -stock "$users" -starts-at "$starts" -ends-at "$ends"
    done > "$work/prepare.log" 2>&1
    while (( $(date +%s) < $(date -d "$starts" +%s) )); do sleep .25; done
    printf 'queue\taccepted\trejected_503_retry_after\tremaining\tretry_order\n' > "$work/backpressure.tsv"
    for index in 0 1; do
        voucher_id=$((first+index))
        if [[ "$index" == 0 ]]; then
            phase=outbox
            selector=overloaded
            export SECKILL_OUTBOX_LIMIT=$limit SECKILL_PENDING_LIMIT=0
        else
            phase=pending
            selector=pending_overloaded
            export SECKILL_OUTBOX_LIMIT=0 SECKILL_PENDING_LIMIT=$limit
        fi
        start_api
        "$work/seckill-bench" -target "http://$HTTP_ADDR" -voucher-id "$voucher_id" -requests "$users" \
            -workers 2048 -schedule "$users@1" -users "$users" -token-prefix stage7- > "$work/$phase-http.json" &
        benchmark_pid=$!
        wait "$benchmark_pid"
        benchmark_pid=
        python3 - "$work/$phase-http.json" "$users" "$limit" <<'PY'
import json, sys
with open(sys.argv[1]) as stream:
    report = json.load(stream)["total"]
users, limit = map(int, sys.argv[2:])
assert report["sent"] == users and report["accepted"] == limit and report["backpressure"] == users-limit, report
PY
        curl -fsS --max-time 3 "http://127.0.0.1:$((port+6))/metrics" > "$work/$phase-api.prom"
        awk -v outcome="$selector" -v expect="$((users-limit))" '
            $1 == "hmdp_seckill_operation_duration_seconds_count{operation=\"redis_reserve\",outcome=\"" outcome "\"}" {
                count=$2
            } END {exit (count!=expect)}' "$work/$phase-api.prom"
        printf -v key 'seckill:{orders:v2:%02d}:activity:%d' "$((voucher_id%16+1))" "$voucher_id"
        stock=$("${redis_cluster[@]}" HGET "$key" stock)
        buyers=$("${redis_cluster[@]}" HLEN "$key:buyers")
        [[ "$stock" == "$((users-limit))" && "$buyers" == "$limit" ]]
        for ((user=1; user<=users; user++)); do
            if [[ $("${redis_cluster[@]}" HEXISTS "$key:buyers" "$user") == 0 ]]; then break; fi
        done
        [[ "$user" -le "$users" ]]
        rejected_users+=("$user")
        stop "$api_pid"
        api_pid=
    done
    start_api
    start_worker
    for index in 0 1; do
        voucher_id=$((first+index))
        wait_confirmed "$limit"
        local attempt order result
        phase=outbox
        if [[ "$index" == 1 ]]; then phase=pending; fi
        for attempt in $(seq 1 60); do
            read -r _ pending <<< "$(order_test_queues "$first" 2)"
            if [[ "$pending" == 0 ]]; then break; fi
            sleep .5
        done
        [[ "$pending" == 0 ]]
        order=$(submit "$HTTP_ADDR" "${rejected_users[index]}")
        [[ -n "$order" ]]
        wait_confirmed "$((limit+1))"
        result=$(status "${rejected_users[index]}" "$order")
        [[ "$result" == confirmed ]]
        "$work/api" audit-seckill -voucher-id "$voucher_id" > "$work/backpressure-audit-$voucher_id.json"
        python3 - "$work/backpressure-audit-$voucher_id.json" "$((limit+1))" "$((users-limit-1))" <<'PY'
import json, sys
with open(sys.argv[1]) as stream:
    audit = json.load(stream)
orders, remaining = map(int, sys.argv[2:])
assert audit["status"] == "consistent" and audit["confirmedOrders"] == orders, audit
assert audit["mysqlRemaining"] == audit["redisRemaining"] == remaining, audit
PY
        printf '%s\t%s\t%s\t%s\t%s\n' "$phase" "$limit" "$((users-limit))" "$((users-limit-1))" "$order" | tee -a "$work/backpressure.tsv"
    done
}

# Test the HTTP admission path with real MySQL/Kafka/Redis on a loopback fixture.
order_test_age_backpressure() {
    local first=$1 starts ends order ordinary retry stock buyers lock_pid response id attempt pending outbox
    local -a cluster_redis=("$redis_bin/redis-cli" --raw -e -c -p "$((port+8))")
    local voucher_id=$first
    [[ ${ORDER_TEST_CLUSTER:-0} == 1 ]]
    export SECKILL_MAX_PENDING_AGE=2s
    starts=$(date -u -d '+8 seconds' +%FT%TZ)
    ends=$(date -u -d '+2 hours' +%FT%TZ)
    for id in "$first" "$((first+1))"; do
        "$work/api" prepare-seckill -voucher-id "$id" -stock 10 -starts-at "$starts" -ends-at "$ends"
    done > "$work/prepare.log" 2>&1
    start_api
    start_worker
    while (( $(date +%s) < $(date -d "$starts" +%s) )); do sleep .25; done
    # Hold only the hot coupon's stock rows while leaving the store connection pool available.
    local lock_name="seckill-age-$port"
    "${mysql[@]}" -BN "$MYSQL_DATABASE" -e "START TRANSACTION;
        SELECT bucket FROM seckill_stock_buckets WHERE voucher_id=$first FOR UPDATE;
        SELECT GET_LOCK('$lock_name', 1); DO SLEEP(12); COMMIT" > "$work/age-lock.log" &
    lock_pid=$!
    for attempt in {1..40}; do
        if [[ $("${mysql[@]}" -BN -e "SELECT IS_FREE_LOCK('$lock_name')") == 0 ]]; then break; fi
        sleep .1
    done
    [[ $("${mysql[@]}" -BN -e "SELECT IS_FREE_LOCK('$lock_name')") == 0 ]]
    order=$(submit "$HTTP_ADDR" 1)
    sleep 3
    read -r outbox pending <<< "$(order_test_queues "$first" 2)"
    [[ "$outbox" == 0 && "$pending" == 1 ]]
    response=$(curl -sS --max-time 4 -D "$work/age-response.headers" -o "$work/age-response.json" \
        -w '%{http_code}' -X POST -H 'Authorization: Bearer stage7-2' "http://$HTTP_ADDR/voucher-order/seckill/$first")
    [[ "$response" == 503 ]]
    rg -qi '^Retry-After: 1' "$work/age-response.headers"
    local key
    printf -v key 'seckill:{orders:v2:%02d}:activity:%d' "$((first%16+1))" "$first"
    stock=$("${cluster_redis[@]}" HGET "$key" stock)
    buyers=$("${cluster_redis[@]}" HLEN "$key:buyers")
    [[ "$stock" == 9 && "$buyers" == 1 ]]
    local duplicate
    duplicate=$(curl -sS --max-time 4 -o "$work/age-duplicate.json" -w '%{http_code}' \
        -X POST -H 'Authorization: Bearer stage7-1' "http://$HTTP_ADDR/voucher-order/seckill/$first")
    [[ "$duplicate" == 409 ]]
    python3 -c 'import json,sys; assert json.load(open(sys.argv[1]))["data"]["orderId"] == sys.argv[2]' "$work/age-duplicate.json" "$order"
    voucher_id=$((first+1))
    ordinary=$(submit "$HTTP_ADDR" 2)
    wait_confirmed 1
    [[ $(status 2 "$ordinary") == confirmed ]]
    [[ $("${mysql[@]}" -BN -e "SELECT IS_FREE_LOCK('$lock_name')") == 0 ]]
    wait "$lock_pid"
    voucher_id=$first
    wait_confirmed 1
    for attempt in {1..40}; do
        read -r _ pending <<< "$(order_test_queues "$first" 2)"
        if [[ "$pending" == 0 ]]; then break; fi
        sleep .25
    done
    [[ "$pending" == 0 ]]
    retry=$(submit "$HTTP_ADDR" 2)
    wait_confirmed 2
    [[ $(status 2 "$retry") == confirmed ]]
    wait_empty 25
    for id in "$first" "$((first+1))"; do
        "$work/api" audit-seckill -voucher-id "$id" > "$work/age-audit-$id.json"
    done
    python3 - "$work" "$first" <<'PYTEST'
import json, sys
from pathlib import Path
work, first = Path(sys.argv[1]), int(sys.argv[2])
for voucher, confirmed in [(first, 2), (first + 1, 1)]:
    audit = json.loads((work / f'age-audit-{voucher}.json').read_text())
    assert audit['status'] == 'consistent' and audit['confirmedOrders'] == confirmed, audit
    assert audit['redisRemaining'] == audit['mysqlRemaining'] == 10 - confirmed, audit
PYTEST
    printf 'PASS hot coupon backpressure, safe duplicate, independent coupon, and retry after drain\n'
}
