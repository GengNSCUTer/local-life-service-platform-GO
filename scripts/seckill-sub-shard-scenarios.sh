# Sourced only by the local order fixture.
run_sub_shard_scenarios() {
    set -E
    trap 'printf "Sub-shard scenario failed at line %s: %s\n" "$LINENO" "$BASH_COMMAND" >&2' ERR
    local starts ends payload rc primary replica primary_id replica_id slot target target_id key redis_port=$((port+8))
    local pending purchase replay expired replacement legacy
    local -a redis_local=("$redis_bin/redis-cli" --raw -e)
    local -a cluster=("${redis_local[@]}" -c -p "$redis_port")
    [[ ${ORDER_TEST_REDIS_SUB_SHARDS:-0} == 4 && "$cluster_replicas" == 1 ]]
    export VOUCHER_ADMIN_USER_ID=1
    starts=$(date -u -d '+18 seconds' +%FT%TZ)
    ends=$(date -u -d '+20 minutes' +%FT%TZ)
    "${mysql[@]}" "$MYSQL_DATABASE" -e "INSERT INTO tb_shop (id,name,type_id,images,address,x,y) VALUES (1,'fixture',1,'','fixture',0,0)"
    # Voucher ID 1 uses V3 routes 02 through 05. Interrupt its third write.
    local blocked='seckill:{orders:v3:04}:activity:1'
    "${cluster[@]}" SET "$blocked" interrupted > /dev/null
    start_api
    payload=$(python3 -c 'import json,sys; print(json.dumps(dict(shopId=1,title="V3 fixture",stock=40,redisSubShards=4,beginTime=sys.argv[1],endTime=sys.argv[2])))' "$starts" "$ends")
    rc=$(curl -sS --max-time 5 -w '%{http_code}' -o "$work/initial-create.json" -X POST -H 'Authorization: Bearer stage7-1' \
        -H 'Content-Type: application/json' -H 'Idempotency-Key: v3-init' -d "$payload" "http://$HTTP_ADDR/voucher/seckill")
    [[ "$rc" == 503 ]]
    [[ $("${mysql[@]}" -BN "$MYSQL_DATABASE" -e 'SELECT redis_ready FROM seckill_activities WHERE id=1') == 0 ]]
    [[ $("${cluster[@]}" HGET 'seckill:{orders:v3:02}:activity:1' stock) == 10 ]]
    [[ $("${cluster[@]}" EXISTS 'seckill:{orders:v3:05}:activity:1') == 0 ]]
    [[ $(curl -sS --max-time 4 -o /dev/null -w '%{http_code}' -X POST -H 'Authorization: Bearer stage7-1' "http://$HTTP_ADDR/voucher-order/seckill/1") == 404 ]]
    "${cluster[@]}" DEL "$blocked" > /dev/null
    start_worker
    for attempt in {1..40}; do
        if [[ $("${mysql[@]}" -BN "$MYSQL_DATABASE" -e "SELECT status FROM voucher_stock_init_tasks WHERE voucher_id=1") == ready ]]; then break; fi
        sleep .2
    done
    [[ $("${mysql[@]}" -BN "$MYSQL_DATABASE" -e 'SELECT redis_ready FROM seckill_activities WHERE id=1') == 1 ]]
    [[ $("${mysql[@]}" -BN "$MYSQL_DATABASE" -e 'SELECT status FROM voucher_stock_init_tasks WHERE voucher_id=1') == ready ]]
    for route in 02 03 04 05; do
        [[ $("${cluster[@]}" HGET "seckill:{orders:v3:$route}:activity:1" quota) == 10 ]]
    done
    "$work/api" prepare-seckill -voucher-id 9901 -stock 40 -redis-sub-shards 4 -starts-at "$starts" -ends-at "$ends"
    "$work/api" prepare-seckill -voucher-id 9902 -stock 40 -redis-sub-shards 4 -starts-at "$starts" -ends-at "$ends"
    "$work/api" prepare-seckill -voucher-id 9903 -stock 10 -starts-at "$starts" -ends-at "$ends"
    "$work/api" prepare-seckill -voucher-id 9904 -stock 40 -redis-sub-shards 4 -starts-at "$starts" -ends-at "$ends"
    while (( $(date +%s) < $(date -d "$starts" +%s) )); do sleep .2; done
    local voucher_id=1
    stop "$worker_pid"; worker_pid=
    pending=$(submit "$HTTP_ADDR" 1)
    [[ $pending =~ ^V3-[0-9]{2}- && $(status 1 "$pending") == pending ]]
    [[ $(curl -sS --max-time 4 -o "$work/duplicate.json" -w '%{http_code}' -X POST -H 'Authorization: Bearer stage7-1' "http://$HTTP_ADDR/voucher-order/seckill/1") == 409 ]]
    python3 -c 'import json,sys; assert json.load(open(sys.argv[1]))["data"]["orderId"] == sys.argv[2]' "$work/duplicate.json" "$pending"
    cancel_sub_shard_order() {
        curl -fsS --max-time 6 -X POST -H "Authorization: Bearer stage7-$1" "http://$HTTP_ADDR/voucher-order/$2/cancel" |
            python3 -c 'import json,sys; r=json.load(sys.stdin)["data"]; assert r["order"]["status"]=="cancelled" and not r["compensationPending"], r'
    }
    cancel_sub_shard_order 1 "$pending"
    cancel_sub_shard_order 1 "$pending"
    purchase=$(submit "$HTTP_ADDR" 1)
    [[ "${pending:0:6}" == "${purchase:0:6}" && "$pending" != "$purchase" ]]
    expired=$(submit "$HTTP_ADDR" 2)
    key="seckill:{orders:v3:${expired:3:2}}:"
    "${cluster[@]}" ZADD "${key}outbox" "$(( $(date +%s)*1000 + 600000 ))" "$expired" >/dev/null
    "${cluster[@]}" ZADD "${key}timeouts" 1 "$expired" >/dev/null
    start_worker
    wait_confirmed 1
    for attempt in {1..40}; do
        if [[ $(status 2 "$expired") == cancelled ]]; then break; fi
        sleep .25
    done
    [[ $(status 2 "$expired") == cancelled ]]
    for attempt in {1..40}; do
        if [[ $("${cluster[@]}" HEXISTS "${key}activity:1:buyers" 2) == 0 ]]; then break; fi
        sleep .25
    done
    [[ $("${cluster[@]}" HEXISTS "${key}activity:1:buyers" 2) == 0 ]]
    replacement=$(submit "$HTTP_ADDR" 2)
    wait_confirmed 2
    [[ $(status 2 "$replacement") == confirmed ]]
    cancel_sub_shard_order 1 "$purchase"
    cancel_sub_shard_order 1 "$purchase"
    replay=$(submit "$HTTP_ADDR" 1)
    wait_confirmed 2
    [[ $(status 1 "$replay") == confirmed ]]
    # Re-apply the admin idempotency key with creation disabled on the restarted API.
    stop "$api_pid"; api_pid=
    SECKILL_REDIS_SUBSHARDS_ENABLED=false start_api
    rc=$(curl -sS --max-time 5 -w '%{http_code}' -o "$work/replayed-create.json" -X POST -H 'Authorization: Bearer stage7-1' \
        -H 'Content-Type: application/json' -H 'Idempotency-Key: v3-init' -d "$payload" "http://$HTTP_ADDR/voucher/seckill")
    [[ "$rc" == 200 && $(status 1 "$replay") == confirmed ]]
    voucher_id=9903
    legacy=$(submit "$HTTP_ADDR" 1)
    wait_confirmed 1
    [[ "$legacy" =~ ^V2- && $(status 1 "$legacy") == confirmed ]]
    voucher_id=9904
    local lock_name="sub-shard-confirm-$port" race_id lock_pid index_wait lease
    "${mysql[@]}" -BN "$MYSQL_DATABASE" -e "START TRANSACTION;
        SELECT bucket FROM seckill_stock_buckets WHERE voucher_id=9904 FOR UPDATE;
        SELECT GET_LOCK('$lock_name',1); DO SLEEP(8); COMMIT" > "$work/sub-shard-confirm-lock.tsv" &
    lock_pid=$!
    for attempt in {1..40}; do
        if [[ $("${mysql[@]}" -BN -e "SELECT IS_FREE_LOCK('$lock_name')") == 0 ]]; then break; fi
        sleep .1
    done
    [[ $("${mysql[@]}" -BN -e "SELECT IS_FREE_LOCK('$lock_name')") == 0 ]]
    race_id=$(submit "$HTTP_ADDR" 5)
    for attempt in {1..40}; do
        index_wait=$("${mysql[@]}" -BN -e "SELECT COUNT(*) FROM performance_schema.data_lock_waits w
            JOIN performance_schema.data_locks l ON l.ENGINE_LOCK_ID=w.REQUESTING_ENGINE_LOCK_ID
            WHERE l.OBJECT_SCHEMA='$MYSQL_DATABASE' AND l.OBJECT_NAME='seckill_stock_buckets'")
        if (( index_wait > 0 )); then break; fi
        sleep .1
    done
    (( index_wait > 0 ))
    key="seckill:{orders:v3:${race_id:3:2}}:"
    "${cluster[@]}" ZADD "${key}timeouts" 1 "$race_id" >/dev/null
    for attempt in {1..40}; do
        lease=$("${cluster[@]}" ZSCORE "${key}timeouts" "$race_id")
        if [[ "$lease" =~ ^[0-9]+$ ]] && (( lease > 1 )); then break; fi
        sleep .1
    done
    [[ "$lease" =~ ^[0-9]+$ ]] && (( lease > 1 ))
    [[ $("${mysql[@]}" -BN -e "SELECT IS_FREE_LOCK('$lock_name')") == 0 ]]
    wait "$lock_pid"
    wait_confirmed 1
    [[ $(status 5 "$race_id") == confirmed ]]
    printf '%s\t%s\t%s\n' "$race_id" "$lease" confirmed > "$work/sub-shard-expiry-race.tsv"
    # Migrate the original route with live buyer keys and existing confirmed orders.
    key="seckill:{orders:v3:${replay:3:2}}:"
    slot=$("${cluster[@]}" CLUSTER KEYSLOT "${key}activity:1")
    read -r primary primary_id < <("${redis_local[@]}" --json -p "$redis_port" CLUSTER SLOTS | python3 -c 'import json,sys; n=int(sys.argv[1]); slot=next(x for x in json.load(sys.stdin) if x[0]<=n<=x[1]); print(slot[2][1],slot[2][2])' "$slot")
    target=$redis_port
    if [[ "$target" == "$primary" ]]; then target=$((target+1)); fi
    target_id=$("${redis_local[@]}" -p "$target" CLUSTER MYID)
    "${redis_local[@]}" -p "$target" CLUSTER SETSLOT "$slot" IMPORTING "$primary_id" >/dev/null
    "${redis_local[@]}" -p "$primary" CLUSTER SETSLOT "$slot" MIGRATING "$target_id" >/dev/null
    local -a migrating_keys
    mapfile -t migrating_keys < <("${redis_local[@]}" -p "$primary" CLUSTER GETKEYSINSLOT "$slot" 200)
    if (( ${#migrating_keys[@]} > 0 )); then
        "${redis_local[@]}" -p "$primary" MIGRATE 127.0.0.1 "$target" '' 0 5000 AUTH "$REDIS_PASSWORD" KEYS "${migrating_keys[@]}" >/dev/null
    fi
    "${redis_local[@]}" -p "$target" CLUSTER SETSLOT "$slot" NODE "$target_id" >/dev/null
    for node in "$redis_port" "$((redis_port+1))" "$((redis_port+2))"; do
        if [[ "$node" != "$target" ]]; then "${redis_local[@]}" -p "$node" CLUSTER SETSLOT "$slot" NODE "$target_id" >/dev/null; fi
    done
    [[ $("${cluster[@]}" HGET "${key}activity:1:buyers" 1) == "$replay" ]]
    printf '%s\t%s\t%s\n' "$slot" "$primary" "$target" > "$work/sub-shard-migration.tsv"
    voucher_id=1
    # Leave an acknowledged reservation in Redis while a replica takes over.
    stop "$worker_pid"; worker_pid=
    local before_switch
    before_switch=$(submit "$HTTP_ADDR" 3)
    key="seckill:{orders:v3:${before_switch:3:2}}:"
    slot=$("${cluster[@]}" CLUSTER KEYSLOT "${key}activity:1")
    read -r primary primary_id < <("${redis_local[@]}" --json -p "$redis_port" CLUSTER SLOTS | python3 -c 'import json,sys; n=int(sys.argv[1]); slot=next(x for x in json.load(sys.stdin) if x[0]<=n<=x[1]); print(slot[2][1],slot[2][2])' "$slot")
    for attempt in {1..40}; do
        replica=$("${redis_local[@]}" -p "$primary" CLUSTER REPLICAS "$primary_id" | awk 'NR==1 { split($2,a,"[@:,]"); print a[2] }')
        if [[ -n "$replica" ]] && "${redis_local[@]}" -p "$replica" INFO replication | rg -q '^master_link_status:up'; then break; fi
        sleep .25
    done
    [[ -n "$replica" ]]
    replica_id=$("${redis_local[@]}" -p "$replica" CLUSTER MYID)
    "${redis_local[@]}" -p "$replica" CLUSTER FAILOVER >/dev/null
    for attempt in {1..50}; do
        if "${redis_local[@]}" -p "$replica" INFO replication | rg -q '^role:master'; then break; fi
        sleep .2
    done
    "${redis_local[@]}" -p "$replica" INFO replication | rg '^role:master' > /dev/null
    [[ $(status 3 "$before_switch") == pending ]]
    local after_switch
    after_switch=$(submit "$HTTP_ADDR" 4)
    start_worker
    wait_confirmed 4
    [[ $(status 3 "$before_switch") == confirmed && $(status 4 "$after_switch") == confirmed ]]
    printf '%s\t%s\t%s\t%s\t%s\n' "$slot" "$primary_id" "$replica_id" "$before_switch" "$after_switch" > "$work/sub-shard-failover.tsv"
    # Replay a confirmed ID and a cancelled ID after the same user has bought again.
    python3 - "$replay" "$purchase" <<'PY_REPLAY' | "$KAFKA_BIN_DIR/kafka-console-producer.sh" \
        --bootstrap-server "$KAFKA_BROKERS" --topic hmdp.seckill.order.v1 --property parse.key=true \
        > "$work/sub-shard-replay.log" 2>&1
import datetime, json, sys
for order in sys.argv[1:]:
    print(order + '\t' + json.dumps(dict(schema_version=1, order_id=order, voucher_id=1, user_id=1,
        occurred_at=datetime.datetime.now(datetime.timezone.utc).isoformat())))
PY_REPLAY
    # Broker end offsets must be committed on all 24 partitions after replay.
    local offsets
    for attempt in {1..12}; do
        offsets=$(timeout 20 "$KAFKA_BIN_DIR/kafka-consumer-groups.sh" --bootstrap-server "$KAFKA_BROKERS" \
            --describe --group hmdp-seckill-orders-v1 2>/dev/null)
        if awk '$2=="hmdp.seckill.order.v1" { n++; if ($6!="0" && !($4=="-" && $5=="0" && $6=="-")) pending++ }
                END {exit !(n==24 && !pending)}' <<< "$offsets"; then break; fi
        sleep .5
    done
    awk '$2=="hmdp.seckill.order.v1" { n++; if ($6!="0" && !($4=="-" && $5=="0" && $6=="-")) pending++ }
         END {exit !(n==24 && !pending)}' <<< "$offsets"
    printf '%s\n' "$offsets" > "$work/sub-shard-replay-offsets.txt"
    [[ $(status 1 "$replay") == confirmed && $(status 1 "$purchase") == cancelled ]]
    python3 scripts/sub-shard-demand.py "http://$HTTP_ADDR" 9901 9902 "$users" > "$work/sub-shard-demand.tsv"
    voucher_id=9901
    wait_confirmed 40
    voucher_id=9902
    wait_confirmed 15
    wait_empty 25
    for voucher_id in 1 9901 9902 9903 9904; do
        "$work/api" audit-seckill -voucher-id "$voucher_id" > "$work/sub-shard-audit-$voucher_id.json"
    done
    python3 - "$work" <<'PY'
import json, sys
from pathlib import Path
work = Path(sys.argv[1])
for voucher, confirmed, remaining in [(1, 4, 36), (9901, 40, 0), (9902, 15, 25), (9903, 1, 9), (9904, 1, 39)]:
    audit = json.loads((work / f"sub-shard-audit-{voucher}.json").read_text())
    assert audit['status'] == 'consistent' and audit['confirmedOrders'] == audit['mysqlClaims'] == confirmed, audit
    assert audit['redisRemaining'] == audit['mysqlRemaining'] == remaining, audit
    assert all(row['confirmedOrders'] == row['redisBuyers'] and row['status'] == 'consistent'
               for row in audit.get('redisSubShards', [])), audit
PY
    [[ $("${mysql[@]}" -BN "$MYSQL_DATABASE" -e 'SELECT (SELECT COUNT(*) FROM seckill_dead_letters) + (SELECT COUNT(*) FROM seckill_reservation_anomalies)') == 0 ]]
    printf 'PASS V3 partial initialization, idempotent creation and cancellation, expiry, Kafka replay, slot migration, replica promotion, skew and inventory reconciliation\n'
}
