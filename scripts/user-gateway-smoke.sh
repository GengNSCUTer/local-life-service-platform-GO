#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
: "${MYSQL_BIN_DIR:?set MYSQL_BIN_DIR to MySQL bin directory}"
redis_bin=${REDIS_BIN_DIR:-/usr/bin}
work=$(mktemp -d /tmp/hmdp-user.XXXXXX)
mysql_pid= redis_pid=
cleanup() {
    for pid in "$redis_pid" "$mysql_pid"; do
        if [[ -n "$pid" ]]; then
            kill -TERM "$pid" 2>/dev/null || true
            wait "$pid" || true
        fi
    done
    rm -rf -- "$work"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
read -r mysql_port redis_port < <(python3 - <<'PY'
import socket
with socket.socket() as mysql, socket.socket() as redis:
    for listener in (mysql, redis):
        listener.bind(('127.0.0.1', 0))
    print(mysql.getsockname()[1], redis.getsockname()[1])
PY
)
mysql_base=$(cd "$MYSQL_BIN_DIR/.." && pwd)
mysql=("$MYSQL_BIN_DIR/mysql" --no-defaults -uroot --socket="$work/mysql.sock")
"$MYSQL_BIN_DIR/mysqld" --no-defaults --basedir="$mysql_base" --datadir="$work/mysql" --initialize-insecure > "$work/mysql.log" 2>&1
"$MYSQL_BIN_DIR/mysqld" --no-defaults --basedir="$mysql_base" --datadir="$work/mysql" --socket="$work/mysql.sock" \
    --pid-file="$work/mysql.pid" --bind-address=127.0.0.1 --port="$mysql_port" --mysqlx=OFF >> "$work/mysql.log" 2>&1 &
mysql_pid=$!
"$redis_bin/redis-server" --bind 127.0.0.1 --port "$redis_port" --dir "$work" --save '' --appendonly no > "$work/redis.log" 2>&1 &
redis_pid=$!
for _ in $(seq 1 80); do
    if "${mysql[@]}" -e 'SELECT 1' > /dev/null 2>&1 && "$redis_bin/redis-cli" -p "$redis_port" ping | rg -qx PONG; then break; fi
    if ! kill -0 "$mysql_pid" "$redis_pid" 2>/dev/null; then tail -20 "$work/mysql.log" "$work/redis.log"; exit 1; fi
    sleep .25
done
"${mysql[@]}" -e "CREATE DATABASE hmdp_user_smoke; CREATE USER 'hmdp'@'127.0.0.1'; GRANT ALL ON hmdp_user_smoke.* TO 'hmdp'@'127.0.0.1';"
for sql in migrations/*.sql; do "${mysql[@]}" hmdp_user_smoke < "$sql"; done
"${mysql[@]}" hmdp_user_smoke -e "INSERT INTO tb_shop_type (id, name) VALUES (1, 'Test'); INSERT INTO tb_shop (id, name, type_id, images, address, x, y) VALUES (1, 'Test shop', 1, '', 'Test address', 0, 0); INSERT INTO tb_blog (id, shop_id, user_id, title, images, content) VALUES (1, 1, 1, 'Test blog', '', 'Test content');"
export HMDP_CONTRACT_MYSQL_ADDR="127.0.0.1:$mysql_port" HMDP_CONTRACT_REDIS_ADDR="127.0.0.1:$redis_port"
go test -race -v -count=1 ./tests/contract

HMDP_VOUCHER_TEST_DSN="hmdp@tcp(127.0.0.1:$mysql_port)/hmdp_user_smoke?parseTime=true" \
  HMDP_VOUCHER_TEST_REDIS_ADDR="127.0.0.1:$redis_port" REDIS_PASSWORD= \
  go test -race -v -count=1 ./internal/voucher -run '^TestStockInitializationRecoversAfterRedisFailure$'
