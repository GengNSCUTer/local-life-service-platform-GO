# Sourced from nearby-fixture.sh. No application listener starts until all
# fixture writes and the literal LIKE recall comparison have completed.
unset TRADE_EXPERIMENT_ENABLED HMDP_EXPERIMENT_TEST_DSN
unset TRADE_CAMPAIGN_ENABLED TRADE_ASSISTANT_ENABLED HMDP_CAMPAIGN_TEST_DSN
phase etcd
"$ETCD_BIN_DIR/etcd" --data-dir "$private/etcd-data" --listen-client-urls "$client" --advertise-client-urls "$client" \
    --listen-peer-urls "$peer" --initial-advertise-peer-urls "$peer" --initial-cluster "default=$peer" > "$private/etcd.log" 2>&1 &
children+=("$!")
daily_listener "${children[-1]}" "$((port+6))" "$((port+7))"
etcdctl=("$ETCD_BIN_DIR/etcdctl" --endpoints="$client" --command-timeout=5s)
"${etcdctl[@]}" endpoint health > "$private/health.log" 2>&1

phase rpc
# Keep both reader pools within their 10 idle slots to retain session
# statistics between bursts. The HTTP load stays at 16 concurrent clients.
token=$(openssl rand -hex 32)
cat > "$private/shop.yaml" <<YAML
Name: shop.rpc
Mode: test
ListenOn: 127.0.0.1:$shop_port
Timeout: 3500
Health: false
DevServer:
  Enabled: false
CallerToken: "$token"
Etcd:
  Hosts: [127.0.0.1:$((port+6))]
  Key: hmdp.shop.nearby
MySQL:
  Addr: $mysql_addr
  User: shop_reader
  Password: "$shop_pass"
  Database: $shop_db
  MaxOpenConns: 10
StoreRedis:
  Addr: $redis_addr
  Username: shop
  Password: "$shop_cache_pass"
YAML
cat > "$private/trade.yaml" <<YAML
Name: trade.rpc
Mode: test
ListenOn: 127.0.0.1:$trade_port
Timeout: 7500
Health: false
DevServer:
  Enabled: false
CallerToken: "$token"
ShopRPC:
  Endpoints: [127.0.0.1:$shop_port]
  NonBlock: true
  Timeout: 500
YAML
cat > "$private/gateway.yaml" <<YAML
Name: gateway
Mode: test
Host: 127.0.0.1
Port: $port
Timeout: 7500
DevServer:
  Enabled: false
CallerToken: "$token"
LegacyAPI: http://127.0.0.1:$((port+11))
Redis:
  Addr: $redis_addr
  Username: gateway
  Password: "$gateway_pass"
UserRPC:
  Endpoints: [127.0.0.1:$((port+12))]
  NonBlock: true
ShopRPC:
  Etcd:
    Hosts: [127.0.0.1:$((port+6))]
    Key: hmdp.shop.nearby
  Timeout: 3000
TradeRPC:
  Endpoints: [127.0.0.1:$trade_port]
  Timeout: 7500
YAML
"$private/shop" -f "$private/shop.yaml" > "$private/shop.log" 2>&1 &
children+=("$!")
daily_listener "${children[-1]}" "$shop_port"
for attempt in {1..50}; do
    if "${etcdctl[@]}" get hmdp.shop.nearby/ --prefix | grep -Fxq "127.0.0.1:$shop_port"; then break; fi
    sleep .2
done
"${etcdctl[@]}" get hmdp.shop.nearby/ --prefix | grep -Fxq "127.0.0.1:$shop_port"
MYSQL_MAX_OPEN_CONNS=10 MYSQL_ADDR=$mysql_addr MYSQL_USER=trade_reader MYSQL_PASSWORD=$trade_pass MYSQL_DATABASE=$trade_db \
REDIS_ADDR=$redis_addr REDIS_PASSWORD=$redis_pass SECKILL_REDIS_SHARDED=true TRADE_SIMULATED_PAYMENT=true \
TRADE_PAYMENT_CHANNEL=simulated TRADE_REDEMPTION_ENABLED=true TRADE_REDEMPTION_SALES=true \
    "$private/trade" -f "$private/trade.yaml" > "$private/trade.log" 2>&1 &
children+=("$!")
daily_listener "${children[-1]}" "$trade_port"
OBSERVABILITY_ADDR="127.0.0.1:$metrics_port" "$private/gateway" -f "$private/gateway.yaml" > "$private/gateway.log" 2>&1 &
children+=("$!")
daily_listener "${children[-1]}" "$port" "$metrics_port"

fixture=(--nearby-fixture "$work/nearby.json" --ports "$port" --clients 16)
phase pagination
python3 scripts/catalog_load.py pagination "${fixture[@]}" | tee "$work/pagination.jsonl"
nearby_reader_connections() {
    "${mysql[@]}" -BN -e "SELECT USER, SUM(TOTAL_CONNECTIONS), SUM(CURRENT_CONNECTIONS)
        FROM performance_schema.accounts WHERE USER IN ('shop_reader', 'trade_reader')
        GROUP BY USER ORDER BY USER" > "$work/readers-$1.tsv"
}
for scenario in geo-burst measure; do
    phase "$scenario"
    nearby_reader_connections "$scenario-before"
    REDISCLI_AUTH=$redis_pass python3 scripts/catalog_load.py "$scenario" "${fixture[@]}" --bursts 16 \
        --metrics-port "$metrics_port" --redis-port "$redis_port" --mysql-socket "$work/mysql.sock" \
        --mysql-db "$shop_db" "$trade_db" --output-dir "$work/$scenario" | tee "$work/$scenario.jsonl"
    nearby_reader_connections "$scenario-after"
done

# Run the one administrative version change after every measurement window.
phase contract
python3 - "$work/nearby.json" "$port" "${mysql[@]}" "$shop_db" <<'PY' | tee "$work/contract.jsonl"
import http.client
import json
from pathlib import Path
import subprocess
import sys
from urllib.parse import urlencode
from scripts.nearby_measure import require, validate

fixture = json.loads(Path(sys.argv[1]).read_text())
query = fixture["query"]


def get(status, **params):
    conn = http.client.HTTPConnection("127.0.0.1", int(sys.argv[2]), timeout=5)
    try:
        conn.request("GET", "/nearby-vouchers?" + urlencode({**query, **params}))
        response = conn.getresponse()
        require(response.status == status and response.getheader("Cache-Control") == "no-store",
                f"expected uncached HTTP {status}, got {response.status}")
        data = json.loads(response.read())
        require(data["success"] is (status == 200), "unexpected success flag")
        return data
    finally:
        conn.close()


cursor = None
for page in range(1, 92):
    result = get(200, cursor=cursor) if cursor else get(200)
    ids, cursor = validate(result, query)
    offset = max(0, page - 2) * 10
    expected = [] if page == 2 else fixture["expected"][offset:offset+10]
    require(ids == expected and bool(cursor) == (page < 91), f"unexpected page {page} boundary")
    for item in result["data"]["items"]:
        expected_mm = fixture["distanceMm"][str(item["id"])]
        require(abs(item["distance"] * 1000 - expected_mm) < 0.01, "unexpected distance")
    if page == 1:
        first_cursor = cursor
        get(400, cursor=cursor, minPrice=11)
print(json.dumps(dict(pages=page, emptyPage=2, distancesChecked=900, changedQuery=400)), flush=True)
subprocess.run(sys.argv[3:], input="INSERT INTO shop_geo_versions(type_id,revision) VALUES (1,1);", text=True, check=True)
get(409, cursor=first_cursor)
ids, _ = validate(get(200), query)
require(ids == fixture["expected"][:10], "revision restart mismatch")
print(json.dumps(dict(oldRevision=409, restart=200)))
PY
phase 'PASS TEST-006'
