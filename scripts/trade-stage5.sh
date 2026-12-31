# Sourced by stage7-local.sh after MySQL, Redis and Kafka are ready.
prepare_trade_fixture() {
    local shop_addr="127.0.0.1:$((port+20))"
    export VOUCHER_ADMIN_USER_ID=1
    local caller_token
    caller_token=$(openssl rand -hex 32)
    go build -o "$work/trade-rpc" ./app/trade/rpc
    build_worker trade-worker ./app/trade/worker
    go build -o "$work/gateway" ./app/gateway/api
    local redis_user=trade-gateway redis_secret
    redis_secret=$(openssl rand -hex 20)
    "${session_redis[@]}" ACL SETUSER "$redis_user" reset on ">$redis_secret" '+hello' '+client|setinfo' '+ping' \
        '(~login:token:* +eval +evalsha +hget +hmget +pttl +pexpire)' >/dev/null
    cat > "$work/trade.yaml" <<YAML
Name: trade.rpc
Mode: test
ListenOn: 127.0.0.1:$((port+17))
Timeout: 7500
Health: false
DevServer:
  Enabled: false
CallerToken: "$caller_token"
ShopRPC:
  Endpoints: [$shop_addr]
  NonBlock: true
  Timeout: 500
YAML
    cat > "$work/gateway.yaml" <<YAML
Name: gateway
Mode: test
Host: 127.0.0.1
Port: $port
Timeout: 7500
DevServer:
  Enabled: false
CallerToken: "$caller_token"
LegacyAPI: http://127.0.0.1:$((port+19))
VoucherAdminID: $VOUCHER_ADMIN_USER_ID
Redis:
  Addr: $session_redis_addr
  Username: $redis_user
  Password: "$redis_secret"
UserRPC:
  Endpoints: [127.0.0.1:$((port+21))]
  NonBlock: true
TradeRPC:
  Endpoints: [127.0.0.1:$((port+17))]
  NonBlock: true
  Timeout: 7500
YAML
    if [[ "$mode" != trade && ${ORDER_TEST_SUBSHARD_SCENARIO:-0} != 1 && "$social_rpc" != 1 ]]; then return; fi
    : "${ETCD_BIN_DIR:?set ETCD_BIN_DIR to the etcd release directory}"
    go build -o "$work/shop" ./app/shop/rpc
    local client="http://127.0.0.1:$((port+22))" peer="http://127.0.0.1:$((port+23))"
    "$ETCD_BIN_DIR/etcd" --data-dir "$work/etcd-data" --listen-client-urls "$client" --advertise-client-urls "$client" \
        --listen-peer-urls "$peer" --initial-advertise-peer-urls "$peer" --initial-cluster "default=$peer" > "$work/etcd.log" 2>&1 & etcd_pid=$!
    for _ in $(seq 1 60); do
        if curl -fsS --max-time 1 "$client/health" >/dev/null 2>&1; then break; fi
        sleep .2
    done
    curl -fsS --max-time 2 "$client/health" >/dev/null
    cat > "$work/shop.yaml" <<YAML
Name: shop.rpc
Mode: test
ListenOn: $shop_addr
Health: false
DevServer:
  Enabled: false
CallerToken: "$caller_token"
Etcd:
  Hosts: [127.0.0.1:$((port+22))]
  Key: hmdp.shop.stage5
MySQL:
  Addr: $MYSQL_ADDR
  User: $MYSQL_USER
  Password: "$MYSQL_PASSWORD"
  Database: $MYSQL_DATABASE
  MaxOpenConns: ${STAGE09_SHOP_CONNECTIONS:-20}
StoreRedis:
  Addr: $REDIS_ADDR
  Password: "$REDIS_PASSWORD"
YAML
    OBSERVABILITY_ADDR="127.0.0.1:$((port+13))" "$work/shop" -f "$work/shop.yaml" > "$work/shop.log" 2>&1 & shop_pid=$!
    # Exercise the same etcd client discovery as the development Trade config.
    sed -i "s|  Endpoints: \[$shop_addr\]|  Etcd:\n    Hosts: [127.0.0.1:$((port+22))]\n    Key: hmdp.shop.stage5|" "$work/trade.yaml"
    for _ in $(seq 1 50); do
        if "$ETCD_BIN_DIR/etcdctl" --endpoints="$client" get hmdp.shop.stage5/ --prefix | grep -Fxq "$shop_addr"; then return; fi
        sleep .2
    done
    return 1
}

start_trade_gateway() {
    stop "$trade_pid"
    if [[ ${daily_demo:-0} == 1 ]]; then
        start_daily_trade_rpc
    else
        OBSERVABILITY_ADDR="127.0.0.1:$((port+6))" "$work/trade-rpc" -f "$work/trade.yaml" >> "$work/trade.log" 2>&1 & trade_pid=$!
    fi
    "$work/gateway" -f "$work/gateway.yaml" >> "$work/api.log" 2>&1 & api_pid=$!
    if [[ ${daily_demo:-0} == 1 ]]; then
        daily_listener "$trade_pid" "$((port+17))"
        daily_listener "$api_pid" "$port"
    fi
    for _ in $(seq 1 80); do
        if curl -fsS --max-time 2 "http://$HTTP_ADDR/voucher/list/1" >/dev/null 2>&1; then return; fi
        sleep .25
    done
    tail -20 "$work/trade.log" "$work/api.log" >&2
    return 1
}

run_trade_handoff() {
    local legacy="127.0.0.1:$((port+19))" legacy_worker="127.0.0.1:$((port+24))"
    "${mysql[@]}" "$MYSQL_DATABASE" -e "INSERT INTO tb_shop_type (id,name) VALUES (1,'Shop type'); INSERT INTO tb_shop (id,name,type_id,images,address,x,y) VALUES (1,'Trade shop',1,'','Test',0,0);"
    seed_sessions 5 > "$work/sessions.log"
    HTTP_ADDR="$legacy" KAFKA_BROKERS= "$work/api" > "$work/legacy-api.log" 2>&1 & second_pid=$!
    wait_ready "$legacy"
    EXTERNAL_TRADE_WORKER=false WORKER_HEALTH_ADDR="$legacy_worker" "$work/worker" > "$work/legacy-worker.log" 2>&1 & second_worker_pid=$!
    wait_ready "$legacy_worker"
    export SECKILL_PENDING_LIMIT=2
    start_trade_gateway
    local start end
    start=$(date -u -d '+8 seconds' +%FT%TZ)
    end=$(date -u -d '+20 minutes' +%FT%TZ)
    local flash
    printf -v flash '{"shopId":1,"title":"Flash","stock":4,"beginTime":"%s","endTime":"%s"}' "$start" "$end"
    local normal='{"shopId":1,"title":"Normal","payValue":100,"actualValue":200}'
    trade_request "$HTTP_ADDR" POST /voucher stage7-2 403 '{'
    trade_request "$legacy" POST /voucher stage7-1 200 "$normal" old-key
    local normal_id
    normal_id=$(trade_data)
    trade_request "$HTTP_ADDR" POST /voucher/seckill stage7-1 200 "$flash" flash-key
    voucher_id=$(trade_data)
    trade_request "$HTTP_ADDR" POST "/voucher/seckill/$voucher_id/initialize" stage7-1 200
    trade_request "$HTTP_ADDR" GET /voucher/list/1 '' 200
    cp "$work/trade-body.json" "$work/gateway-vouchers.json"
    trade_request "$legacy" GET /voucher/list/1 '' 200
    cmp "$work/gateway-vouchers.json" "$work/trade-body.json"
    trade_request "$HTTP_ADDR" POST /voucher stage7-1 404 '{"shopId":99,"title":"Unknown shop"}' invalid-shop
    stop "$shop_pid"; shop_pid=
    trade_request "$HTTP_ADDR" POST /voucher stage7-1 200 "$normal" old-key
    [[ $(trade_data) == "$normal_id" ]]
    trade_request "$HTTP_ADDR" POST /voucher stage7-1 409 '{"shopId":1,"title":"Changed"}' old-key
    trade_request "$HTTP_ADDR" POST /voucher stage7-1 503 "$normal" new-key
    stop "$second_worker_pid"; second_worker_pid=
    EXTERNAL_TRADE_WORKER=true WORKER_HEALTH_ADDR="$legacy_worker" OBSERVABILITY_ADDR="127.0.0.1:$((port+18))" "$work/worker" \
        >> "$work/legacy-worker.log" 2>&1 & second_worker_pid=$!
    wait_ready "$legacy_worker"
    while (( $(date +%s) < $(date -d "$start" +%s) )); do sleep .2; done
    local old_order new_order rollback_order
    old_order=$(submit "$legacy" 2)
    trade_request "$HTTP_ADDR" POST "/voucher-order/seckill/$voucher_id" stage7-3 202
    new_order=$(trade_data orderId)
    trade_request "$HTTP_ADDR" POST "/voucher-order/seckill/$voucher_id" stage7-3 409
    [[ $(trade_data orderId) == "$new_order" ]]
    trade_request "$HTTP_ADDR" GET "/voucher-order/$new_order" stage7-2 404
    [[ $(status 2 "$old_order") == pending && $(status 3 "$new_order") == pending ]]
    trade_request "$HTTP_ADDR" POST "/voucher-order/seckill/$voucher_id" stage7-5 503
    grep -Eiq '^retry-after: 1[[:space:]]*$' "$work/trade-headers.txt"
    grep -Fq 'seckill temporarily overloaded' "$work/trade-body.json"
    curl -fsS "http://127.0.0.1:$((port+18))/metrics" > "$work/social-only.prom"
    ! grep -q '^hmdp_seckill_workers' "$work/social-only.prom"
    start_worker
    wait_confirmed 2
    [[ $(status 2 "$old_order") == confirmed && $(status 3 "$new_order") == confirmed ]]
    trade_request "$HTTP_ADDR" GET /voucher-order stage7-3 200
    cp "$work/trade-body.json" "$work/gateway-orders.json"
    trade_request "$legacy" GET /voucher-order stage7-3 200
    cmp "$work/gateway-orders.json" "$work/trade-body.json"
    trade_request "$HTTP_ADDR" POST "/voucher-order/$new_order/cancel" stage7-3 200
    trade_request "$HTTP_ADDR" POST "/voucher-order/$new_order/cancel" stage7-3 200
    [[ $(status 3 "$new_order") == cancelled ]]
    wait_empty
    stop "$worker_pid"; worker_pid=
    rollback_order=$(submit "$HTTP_ADDR" 4)
    [[ $(status 4 "$rollback_order") == pending ]]
    stop "$api_pid"; api_pid=
    sed -i '/^TradeRPC:/,$d' "$work/gateway.yaml"
    "$work/gateway" -f "$work/gateway.yaml" >> "$work/api.log" 2>&1 & api_pid=$!
    wait_ready "$HTTP_ADDR"
    stop "$trade_pid"; trade_pid=
    [[ $(status 4 "$rollback_order") == pending ]]
    stop "$second_worker_pid"; second_worker_pid=
    EXTERNAL_TRADE_WORKER=false WORKER_HEALTH_ADDR="$legacy_worker" OBSERVABILITY_ADDR="127.0.0.1:$((port+7))" "$work/worker" \
        >> "$work/legacy-worker.log" 2>&1 & second_worker_pid=$!
    wait_ready "$legacy_worker"
    wait_confirmed 2
    [[ $(status 4 "$rollback_order") == confirmed ]]
    wait_empty
    "$work/api" audit-seckill -voucher-id "$voucher_id" | tee "$work/trade-audit.json" | python3 -c \
        'import json,sys; r=json.load(sys.stdin); assert r["status"]=="consistent" and r["confirmedOrders"]==2 and r["mysqlRemaining"]==r["redisRemaining"]==2, r; print(r)'
    printf 'PASS Trade HTTP contract, idempotency without Shop, Worker handoff, compensation and rollback\n'
}

trade_request() {
    local addr=$1 method=$2 path=$3 token=$4 expected=$5 data=${6:-} key=${7:-}
    local -a args=()
    if [[ -n "$token" ]]; then args+=(-H "Authorization: Bearer $token"); fi
    if [[ -n "$key" ]]; then args+=(-H "Idempotency-Key: $key"); fi
    if [[ -n "$data" ]]; then args+=(-H 'Content-Type: application/json' --data "$data"); fi
    local actual
    actual=$(curl -sS --max-time 8 -D "$work/trade-headers.txt" -o "$work/trade-body.json" -w '%{http_code}' -X "$method" "${args[@]}" "http://$addr$path")
    if [[ "$actual" != "$expected" ]]; then
        printf '%s %s returned %s, expected %s\n' "$method" "$path" "$actual" "$expected" >&2
        cat "$work/trade-body.json" >&2
        return 1
    fi
}

trade_data() {
    python3 -c 'import json,sys; data=json.load(open(sys.argv[1]))["data"]; print(data[sys.argv[2]] if sys.argv[2] else data)' "$work/trade-body.json" "${1:-}"
}
