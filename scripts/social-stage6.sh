# Sourced by the social-hot fixture for the Gateway, Social RPC and independent workers.
prepare_social_fixture() {
    go build -o "$work/user-rpc" ./app/user/rpc
    go build -o "$work/social-rpc" ./app/social/rpc
    go build -o "$work/social-worker" ./app/social/worker
    local caller_field
    caller_field=$(sed -n '/^CallerToken:/p' "$work/gateway.yaml")
    cat > "$work/user.yaml" <<YAML
Name: user.rpc
Mode: test
ListenOn: 127.0.0.1:$((port+21))
Health: false
DevServer:
  Enabled: false
$caller_field
MySQL:
  Addr: $MYSQL_ADDR
  User: $MYSQL_USER
  Password: "$MYSQL_PASSWORD"
  Database: $MYSQL_DATABASE
StoreRedis:
  Addr: $session_redis_addr
  Password: "$REDIS_PASSWORD"
YAML
    cat > "$work/social.yaml" <<YAML
Name: social.rpc
Mode: test
ListenOn: 127.0.0.1:$((port+24))
Timeout: 3500
Health: false
DevServer:
  Enabled: false
$caller_field
UserRPC:
  Endpoints: [127.0.0.1:$((port+21))]
  NonBlock: true
  Timeout: 600
ShopRPC:
  Etcd:
    Hosts: [127.0.0.1:$((port+22))]
    Key: hmdp.shop.stage5
  NonBlock: true
  Timeout: 1000
YAML
    cat >> "$work/gateway.yaml" <<YAML
DisableLegacyProxy: true
MediaLocal: true
ShopRPC:
  Etcd:
    Hosts: [127.0.0.1:$((port+22))]
    Key: hmdp.shop.stage5
  NonBlock: true
SocialRPC:
  Endpoints: [127.0.0.1:$((port+24))]
  NonBlock: true
  Timeout: 3500
YAML
    OBSERVABILITY_ADDR="127.0.0.1:$((port+10))" "$work/user-rpc" -f "$work/user.yaml" > "$work/user-rpc.log" 2>&1 & user_rpc_pid=$!
    OBSERVABILITY_ADDR="127.0.0.1:$((port+26))" "$work/trade-rpc" -f "$work/trade.yaml" > "$work/trade.log" 2>&1 & trade_pid=$!
    WORKER_HEALTH_ADDR="127.0.0.1:$((port+27))" OBSERVABILITY_ADDR="127.0.0.1:$((port+25))" \
        "$work/trade-worker" > "$work/trade-worker.log" 2>&1 & dedicated_trade_worker_pid=$!
    wait_ready "127.0.0.1:$((port+27))"
}

start_social_gateway() {
    stop "$social_pid"
    MYSQL_DATABASE=$social_db MYSQL_USER=$social_db MYSQL_PASSWORD=$social_password \
        OBSERVABILITY_ADDR="127.0.0.1:$((port+6))" "$work/social-rpc" -f "$work/social.yaml" >> "$work/social-rpc.log" 2>&1 & social_pid=$!
    OBSERVABILITY_ADDR="127.0.0.1:$((port+11))" "$work/gateway" -f "$work/gateway.yaml" >> "$work/api.log" 2>&1 & api_pid=$!
    wait_ready "$HTTP_ADDR"
    wait_social_route "$HTTP_ADDR"
}

start_second_social_gateway() {
    stop "$second_social_pid"
    sed "s/127\.0\.0\.1:$((port+24))/127.0.0.1:$((port+28))/" "$work/social.yaml" > "$work/social-second.yaml"
    sed -e "s/^Port: $port$/Port: $((port+8))/" -e "s/127\.0\.0\.1:$((port+24))/127.0.0.1:$((port+28))/" \
        "$work/gateway.yaml" > "$work/gateway-second.yaml"
    MYSQL_DATABASE=$social_db MYSQL_USER=$social_db MYSQL_PASSWORD=$social_password \
        OBSERVABILITY_ADDR="127.0.0.1:$((port+9))" "$work/social-rpc" -f "$work/social-second.yaml" >> "$work/social-rpc-second.log" 2>&1 & second_social_pid=$!
    OBSERVABILITY_ADDR="127.0.0.1:$((port+12))" "$work/gateway" -f "$work/gateway-second.yaml" >> "$work/api-second.log" 2>&1 & second_pid=$!
    wait_ready "127.0.0.1:$((port+8))"
    wait_social_route "127.0.0.1:$((port+8))"
}

wait_social_route() {
    local addr=$1
    for _ in {1..50}; do
        if curl -fsS --max-time 2 "http://$addr/blog/of/user?id=1" >/dev/null 2>&1; then return; fi
        sleep .2
    done
    curl -fsS --max-time 2 "http://$addr/blog/of/user?id=1"
}

# Exercise a managed session without modifying any of the load users' tokens.
# Keep these requests outside the timed scenarios and allow one or two gateways.
check_social_session() {
    local token key ttl peer=$HTTP_ADDR
    if [[ -n "$second_pid" ]]; then peer="127.0.0.1:$((port+8))"; fi
    token=$(openssl rand -hex 20)
    key="login:token:$token"
    [[ $("${redis[@]}" EXISTS login:token:stage7-1) == 0 ]]
    [[ $("${session_redis[@]}" HGET login:token:stage7-1 id) == 1 ]]
    [[ $("${session_redis[@]}" PTTL login:token:stage7-1) == -1 ]]
    [[ $("${session_redis[@]}" ACL DRYRUN trade-gateway HMGET "$key" id renew) == OK ]]
    [[ $("${session_redis[@]}" ACL DRYRUN trade-gateway HGET unrelated id) == *'no permissions'* ]]
    [[ $("${session_redis[@]}" HSET "$key" id 1 renew 1) == 2 ]]
    [[ $("${session_redis[@]}" PEXPIRE "$key" 60000) == 1 ]]
    trade_request "$HTTP_ADDR" GET /user/me "$token" 200
    [[ $(trade_data id) == 1 ]]
    ttl=$("${session_redis[@]}" PTTL "$key")
    [[ "$ttl" =~ ^[0-9]+$ ]] && ((ttl > 900000 && ttl <= 1800000)) || return 1
    trade_request "$peer" POST /user/logout "$token" 200
    [[ $("${session_redis[@]}" EXISTS "$key") == 0 ]]
    trade_request "$HTTP_ADDR" GET /user/me "$token" 401
    printf 'PASS session Redis isolation, ACL, renewal and logout\n'
}

check_social_rpc_contract() {
    local legacy="127.0.0.1:$((port+19))"
    HTTP_ADDR="$legacy" KAFKA_BROKERS= REDIS_ADDR="$session_redis_addr" "$work/api" > "$work/legacy-social.log" 2>&1 & second_worker_pid=$!
    wait_ready "$legacy"
    "${mysql[@]}" "$MYSQL_DATABASE" -e 'INSERT INTO tb_blog (id, shop_id,user_id,title,images,content) VALUES (900000001,1,999999,"Missing author","","fixture");
        INSERT INTO social_blog_likes (blog_id,user_id,created_at) VALUES (900000001,2,NOW()),(900000001,999999,NOW());
        INSERT IGNORE INTO social_follows (user_id,follow_user_id) VALUES (1,4),(2,4),(1,999999),(2,999999);'
    for route in '/blog/900000001' '/blog/likes/900000001' '/follow/common/2?limit=1' '/blog/1/comments' '/blog/hot?cursor=0' '/blog/of/user?id=999999' '/blog/of/follow'; do
        trade_request "$legacy" GET "$route" stage7-1 200
        cp "$work/trade-body.json" "$work/legacy-response.json"
        trade_request "$HTTP_ADDR" GET "$route" stage7-1 200
        python3 - "$work/legacy-response.json" "$work/trade-body.json" <<'PY'
import json, sys
with open(sys.argv[1]) as old, open(sys.argv[2]) as new:
    legacy, current = json.load(old), json.load(new)
    assert legacy == current, (legacy, current)
PY
    done
    trade_request "$HTTP_ADDR" GET '/blog/1' invalid-session 401
    if [[ -n ${MEDIA_S3_ENDPOINT:-} ]]; then
        check_social_media_upload
    else
        trade_request "$HTTP_ADDR" POST '/media/images' stage7-1 503
        grep -Fq 'image storage is disabled' "$work/trade-body.json"
    fi
    trade_request "$HTTP_ADDR" POST '/media/images' '' 401
    trade_request "$HTTP_ADDR" GET '/missing' '' 404
    trade_request "$HTTP_ADDR" GET '/blog/1/' '' 301
    if [[ ${SOCIAL_DETAIL_L1:-false} == true ]]; then check_social_profile_batches; fi
    printf 'PASS Social RPC missing profiles, order/pagination parity, and Gateway media auth\n'
}

check_social_media_upload() {
    python3 - "$work/social-fixture.png" <<'PY_IMAGE'
import struct, sys, zlib

def chunk(name, data):
    return struct.pack('>I', len(data)) + name + data + struct.pack('>I', zlib.crc32(name + data))

with open(sys.argv[1], 'wb') as f:
    f.write(b'\x89PNG\r\n\x1a\n' + chunk(b'IHDR', struct.pack('>IIBBBBB', 1, 1, 8, 2, 0, 0, 0))
            + chunk(b'IDAT', zlib.compress(b'\x00\x00\x00\x00')) + chunk(b'IEND', b''))
PY_IMAGE
    trade_request "$HTTP_ADDR" POST '/media/images' stage7-1 400
    local code
    code=$(curl -sS --max-time 7 -o "$work/social-image.json" -w '%{http_code}' -H 'Authorization: Bearer stage7-1' \
        -F "image=@$work/social-fixture.png" "http://$HTTP_ADDR/media/images")
    [[ "$code" == 201 ]]
    python3 -c 'import json,sys; from urllib.parse import urlsplit; u=urlsplit(json.load(open(sys.argv[1]))["data"]["url"]); assert u.path.endswith(".png"); print(u.path)' \
        "$work/social-image.json" > "$work/social-image-path.txt"
}

check_social_profile_batches() {
    local metrics="http://127.0.0.1:$((port+6))/metrics" first after pass
    # The fresh blog forces exactly one author lookup, followed by L1 or L2 hits.
    "${mysql[@]}" "$MYSQL_DATABASE" -e 'INSERT INTO tb_blog (id,shop_id,user_id,title,images,content) VALUES (900000002,1,2,"Cold author","","fixture");'
    first=$(social_profile_calls "$metrics")
    for pass in {1..5}; do trade_request "$HTTP_ADDR" GET '/blog/900000002' '' 200; done
    after=$(social_profile_calls "$metrics")
    [[ $((after-first)) == 1 ]]
    curl -fsS "$metrics" | awk '/^hmdp_social_detail_cache_total\{outcome="l1_hit"\}/ && $2 > 0 { hit = 1 } END { exit !hit }'
    first=$after
    trade_request "$HTTP_ADDR" GET '/blog/of/user?id=2' '' 200
    after=$(social_profile_calls "$metrics")
    [[ $((after-first)) == 1 ]]
    printf 'PASS cold detail, repeated L1 detail and one RPC for a blog page\n'
}

social_profile_calls() {
    curl -fsS "$1" | awk '/^hmdp_social_profile_rpc_total\{operation="batch"\}/ {sum += $2} END {print sum+0}'
}
