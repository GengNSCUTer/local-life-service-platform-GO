#!/usr/bin/env bash
# Redis-only pressure test. Runs on fresh, loopback-only Redis processes.
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
redis_bin=${REDIS_BIN_DIR:-/usr/bin}
base=${SUBSHARD_BENCH_BASE_PORT:-20590}
rounds=${SUBSHARD_BENCH_ROUNDS:-3}
[[ "$base" =~ ^[0-9]{4,5}$ && "$rounds" =~ ^[1-9]$ ]] && (( base >= 1024 && base <= 55533 ))
report=$(mktemp -d "${STAGE7_RUNTIME_DIR:-$PWD/runtime}/seckill-sub-shard-redis.XXXXXX")
work=$(mktemp -d /tmp/hmdp-sub-shard-redis.XXXXXX)
pids=()
cleanup() {
    for pid in "${pids[@]}"; do kill -TERM "$pid" 2>/dev/null || true; done
    for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null || true; done
    rm -rf -- "$work"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
printf 'Redis benchmark artifacts: %s\n' "$report"
if [[ $# == 0 && $rounds -gt 1 ]]; then layouts=(single four-on-one four eight); else layouts=("$@"); fi
if (( ${#layouts[@]} == 0 )); then layouts=(single four-on-one four eight); fi
python3 - "$base" <<'PY'
import socket, sys
port = int(sys.argv[1])
for number in (*range(port, port + 3), *range(port + 10000, port + 10003)):
    with socket.socket() as listener:
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(('127.0.0.1', number))
PY
nodes=()
redis_cli() { "$redis_bin/redis-cli" --raw -e "$@"; }
for ((index=0; index<3; index++)); do
    port=$((base+index))
    nodes+=("127.0.0.1:$port")
    mkdir -p "$work/$port"
    "$redis_bin/redis-server" --bind 127.0.0.1 --port "$port" --cluster-enabled yes --save '' \
        --appendonly yes --appendfsync everysec --cluster-config-file nodes.conf \
        --dir "$work/$port" > "$report/$port.log" 2>&1 & pids+=("$!")
    for attempt in {1..50}; do
        if redis_cli -p "$port" PING 2>/dev/null | rg -qx PONG; then break; fi
        sleep .1
    done
    redis_cli -p "$port" PING | rg -qx PONG
done
redis_cli --cluster create "${nodes[@]}" --cluster-yes > "$report/create.log"
master_ids=()
for ((index=0; index<3; index++)); do master_ids+=("$(redis_cli -p "$((base+index))" CLUSTER MYID)"); done
slots=()
for index in {0..7}; do
    printf -v tag 'orders:v3:%02d' "$(((9900+index)%16+1))"
    slots+=("$(redis_cli -p "$base" CLUSTER KEYSLOT "{$tag}")")
done
single_slot=$(redis_cli -p "$base" CLUSTER KEYSLOT '{orders:v2:13}')
go test -c ./internal/seckill -o "$work/seckill.test"
export HMDP_SUBSHARD_BENCH_ADDRS
HMDP_SUBSHARD_BENCH_ADDRS=$(IFS=,; echo "${nodes[*]}")
for ((round=0; round<rounds; round++)); do
    for ((step=0; step<${#layouts[@]}; step++)); do
        layout=${layouts[$(((round+step)%${#layouts[@]}))]}
        label="$((round+1))-$layout"
        for ((index=0; index<3; index++)); do redis_cli -p "$((base+index))" FLUSHALL SYNC >/dev/null; done
        for slot in "${slots[@]}"; do
            if [[ "$layout" == four-on-one ]]; then
                owner=$((single_slot / 5461))
            else
                owner=$((slot / 5461))
            fi
            if (( owner > 2 )); then owner=2; fi
            redis_cli -p "$((base+owner))" CLUSTER SETSLOT "$slot" NODE "${master_ids[owner]}" >/dev/null
            for ((index=0; index<3; index++)); do
                if (( index != owner )); then
                    redis_cli -p "$((base+index))" CLUSTER SETSLOT "$slot" NODE "${master_ids[owner]}" >/dev/null
                fi
            done
        done
        redis_cli -p "$base" CLUSTER NODES > "$report/$label-topology.txt"
        HMDP_SUBSHARD_BENCH_LAYOUT="$layout" "$work/seckill.test" -test.run '^TestRedisSubShardCapacity$' \
            -test.v -test.timeout 3m | tee "$report/$label.log"
    done
done
