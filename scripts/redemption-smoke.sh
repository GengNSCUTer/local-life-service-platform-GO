#!/usr/bin/env bash
# TEST-004, optional TEST-008, TEST-009 and TEST-010. Sourcing only defines
# helpers. The entry point starts a fresh fixture with no caller app settings.
run_demo() {
    [[ $# == 0 ]] || { echo 'usage: bash scripts/redemption-smoke.sh' >&2; return 2; }
    local name script
    script=$(realpath -- "$(dirname -- "${BASH_SOURCE[0]}")/stage7-local.sh") || return 2
    local -a settings=()
    for name in HOME PATH JAVA_HOME LD_LIBRARY_PATH GOROOT GOPATH GOMODCACHE GOCACHE GOMAXPROCS \
        HMDP_GROWTH_TEST HMDP_EXPERIMENT_TEST HMDP_CAMPAIGN_TEST MYSQL_BIN_DIR REDIS_BIN_DIR KAFKA_BIN_DIR ETCD_BIN_DIR STAGE7_BASE_PORT STAGE7_RUNTIME_DIR; do
        if [[ -n ${!name:-} ]]; then settings+=("$name=${!name}"); fi
    done
    local -a launch=(env -i "${settings[@]}" LANG=C.UTF-8 GOENV=off GOWORK=off GOTOOLCHAIN=local GOPROXY=off GOFLAGS=-buildvcs=false \
        HMDP_DAILY_DEMO=1 HMDP_REDEMPTION_TEST=1 HMDP_PAYMENT_EXPIRY_TEST=1 HMDP_PAYMENT_ATTEMPTS_TEST=1 \
        HMDP_PAYMENT_ACCOUNTING_TEST=1 HMDP_PAYMENT_DELIVERY_TEST=1 HMDP_PAYMENT_PROVIDER_TEST=1 bash "$script" payment)
    if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then exec "${launch[@]}"; fi
    "${launch[@]}"
}

check_daily_fixture() {
    local flag
    for flag in HMDP_REDEMPTION_TEST HMDP_PAYMENT_EXPIRY_TEST HMDP_PAYMENT_ATTEMPTS_TEST \
        HMDP_PAYMENT_ACCOUNTING_TEST HMDP_PAYMENT_DELIVERY_TEST HMDP_PAYMENT_PROVIDER_TEST; do
        [[ ${!flag:-} == 1 ]] || { echo "TEST-004 requires $flag=1" >&2; return 2; }
    done
    [[ -x "$MYSQL_BIN_DIR/mysqldump" && -r /proc/net/tcp ]] || {
        echo 'TEST-004 requires local mysqldump and Linux /proc for listener checks' >&2
        return 2
    }
    STAGE7_RUNTIME_DIR=$(realpath -m -- "${STAGE7_RUNTIME_DIR:-$PWD/runtime}")
    unset HMDP_PAYMENT_RPC_CALLER_TOKEN
    redemption_goflags=-buildvcs=false
}

# Table names come from the pinned local migrations. Use exact counts, never
# information_schema.TABLE_ROWS estimates. Reuse the list after additive DDL.
daily_counts() {
    local db=$1 table
    while read -r table; do
        [[ "$table" =~ ^[a-z0-9_]+$ ]] || return 1
        printf "SELECT '%s',COUNT(*) FROM \`%s\`;\n" "$table" "$table"
    done < "$2" | "${mysql[@]}" -BN "$db"
}

daily_migrate() {
    local db sql copy dir="$work/daily-backup"
    mkdir -m 700 "$dir"
    for sql in migrations/trade/*.sql; do
        [[ $sql != migrations/trade/032_redemption.sql ]] || break
        "${mysql[@]}" "$trade_db" < "$sql" >/dev/null
    done
    for sql in migrations/payment/*.sql; do
        [[ $sql != migrations/payment/011_redemption_policy.sql ]] || break
        "${mysql[@]}" "$payment_db" < "$sql" >/dev/null
    done
    # Include actual legacy data without contributing to the Stage 8 ledger.
    "${mysql[@]}" "$trade_db" -e "INSERT INTO tb_voucher(id,title,pay_value,type) VALUES ($voucher_id,'stage08 voucher',1234,1)"
    "${mysql[@]}" "$payment_db" -e "INSERT INTO payment_attempts(payment_id,order_id,amount,status)
        VALUES ('legacyfailed','1001',1234,'failed')"
    # No application process has started. Keep both databases quiescent
    # through the two dumps, local restore checks and the ordered migration.
    [[ -z $api_pid$trade_pid$worker_pid$second_pid$second_worker_pid ]]
    for db in "$payment_db" "$trade_db"; do
        copy=${db}_restore
        "${mysql[@]}" -BN "$db" -e 'SHOW TABLES' > "$dir/$db.tables"
        [[ -s "$dir/$db.tables" ]]
        daily_counts "$db" "$dir/$db.tables" > "$work/$db-before.tsv"
        "$MYSQL_BIN_DIR/mysqldump" --no-defaults --socket="$work/mysql.sock" -u root \
            --single-transaction --set-gtid-purged=OFF --no-tablespaces "$db" > "$dir/$db.sql"
        "${mysql[@]}" -e "CREATE DATABASE $copy"
        "${mysql[@]}" "$copy" < "$dir/$db.sql"
        "${mysql[@]}" -BN "$copy" -e 'SHOW TABLES' | cmp "$dir/$db.tables" -
        daily_counts "$copy" "$dir/$db.tables" | cmp "$work/$db-before.tsv" -
    done
    echo 'PASS: Trade 031 and Payment 010 restored separately with matching row counts' | tee "$work/daily-migration.log"
    for sql in migrations/payment/011_redemption_policy.sql migrations/payment/012_journal_lookup.sql \
        migrations/payment/013_simulated_capture_time.sql; do
        "${mysql[@]}" "$payment_db" < "$sql"
    done
    [[ $("${mysql[@]}" -BN "$payment_db" -e "SELECT COUNT(*) FROM information_schema.statistics
        WHERE table_schema=DATABASE() AND table_name='payment_journals' AND index_name='idx_payment_journal_payment'
        AND ((seq_in_index=1 AND column_name='payment_id') OR (seq_in_index=2 AND column_name='id'))") == 2 ]]
    [[ $("${mysql[@]}" -BN "$payment_db" -e "SELECT COUNT(*) FROM information_schema.columns
        WHERE table_schema=DATABASE() AND table_name='simulated_channel_payments' AND column_name='captured_at'
        AND data_type='datetime' AND datetime_precision=3 AND is_nullable='YES'") == 1 ]]
    "${mysql[@]}" "$trade_db" < migrations/trade/032_redemption.sql
    if [[ "$growth_test" == 1 ]]; then
        "${mysql[@]}" "$trade_db" < migrations/trade/033_restock.sql
        "${mysql[@]}" "$trade_db" < migrations/trade/034_reviews.sql
        echo 'PASS: Trade 033 and 034 applied with sales and growth disabled' | tee -a "$work/daily-migration.log"
    fi
    for db in "$payment_db" "$trade_db"; do
        daily_counts "$db" "$dir/$db.tables" | cmp "$work/$db-before.tsv" -
    done
    [[ $("${mysql[@]}" -BN "$payment_db" -e "SELECT COUNT(*) FROM payment_attempts
        WHERE payment_id='legacyfailed' AND redemption_policy=''") == 1 ]]
    echo 'PASS: Payment 011, Payment 012, Payment 013, Trade 032 applied with legacy rows preserved' | tee -a "$work/daily-migration.log"
}

# Stage 8 regression accounts also own scratch fixtures. Give the running apps
# separate logins without access to those fixtures or to the other domain.
daily_accounts() {
    "${mysql[@]}" <<SQL
REVOKE SELECT, INSERT, UPDATE, DELETE ON \`hmdp\\_stage8\\_trade\`.* FROM '$MYSQL_USER'@'127.0.0.1';
REVOKE SELECT, INSERT, UPDATE, DELETE ON \`hmdp\\_stage8\\_payment\`.* FROM '$payment_user'@'127.0.0.1';
SQL
    # Only Trade RPC, its worker and Trade CLI calls need these credentials.
    # Keep them in the shell until the specific process is launched.
    export -n MYSQL_USER MYSQL_PASSWORD REDIS_PASSWORD REDISCLI_AUTH
    MYSQL_USER=daily_trade
    MYSQL_PASSWORD=$(openssl rand -hex 32)
    payment_user=daily_payment
    payment_password=$(openssl rand -hex 32)
    "${mysql[@]}" 2>"$work/daily-backup/accounts.log" <<SQL
CREATE USER '$MYSQL_USER'@'127.0.0.1' IDENTIFIED BY '$MYSQL_PASSWORD';
CREATE USER '$payment_user'@'127.0.0.1' IDENTIFIED BY '$payment_password';
GRANT SELECT, INSERT, UPDATE, DELETE ON \`hmdp\\_stage8\\_trade\`.* TO '$MYSQL_USER'@'127.0.0.1';
GRANT SELECT, INSERT, UPDATE, DELETE ON \`hmdp\\_stage8\\_payment\`.* TO '$payment_user'@'127.0.0.1';
SQL
    check_payment_isolation
}

daily_certificates() {
    journal_dir="$work/daily-tls"
    journal_addr="127.0.0.1:$((port+25))"
    journal_server=payment.journal.test
    journal_client=trade.journal.test
    mkdir -m 700 "$journal_dir"
    (
        cd "$journal_dir"
        openssl req -new -x509 -nodes -newkey rsa:2048 -days 1 -subj /CN=daily-test-ca \
            -addext 'basicConstraints=critical,CA:TRUE' -addext 'keyUsage=critical,keyCertSign' -keyout ca.key -out ca.crt
        for role in payment trade; do
            if [[ $role == payment ]]; then dns=$journal_server usage=serverAuth; else dns=$journal_client usage=clientAuth; fi
            mkdir -m 700 "$role"
            cp ca.crt "$role/"
            openssl req -new -nodes -newkey rsa:2048 -subj "/CN=$dns" -keyout "$role/tls.key" -out leaf.csr
            printf 'basicConstraints=critical,CA:FALSE\nsubjectAltName=DNS:%s\nextendedKeyUsage=%s\n' "$dns" "$usage" > leaf.ext
            openssl x509 -req -in leaf.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 1 -extfile leaf.ext -out "$role/tls.crt"
        done
        rm -f ca.key leaf.csr leaf.ext
        openssl verify -CAfile ca.crt -purpose sslserver -verify_hostname "$journal_server" payment/tls.crt
        openssl verify -CAfile ca.crt -purpose sslclient -verify_hostname "$journal_client" trade/tls.crt
    ) > "$journal_dir/setup.log" 2>&1
}

# A port that answered a connection might belong to another run. Require the
# expected child to own the listening loopback socket before relying on it.
daily_listener() {
    python3 - "$@" <<'PY'
import os, sys, time
pid, *ports = sys.argv[1:]
wanted = {f'0100007F:{int(p):04X}' for p in ports}
for _ in range(100):
    sockets = set()
    for fd in os.scandir('/proc/' + pid + '/fd'):
        try:
            sockets.add(os.readlink(fd.path))
        except FileNotFoundError:
            continue
    with open('/proc/net/tcp') as tcp:
        rows = [line.split() for line in tcp.readlines()[1:]]
    if wanted <= {r[1] for r in rows if r[3] == '0A' and f'socket:[{r[9]}]' in sockets}:
        break
    time.sleep(.2)
else:
    sys.exit('Expected local child did not bind all loopback listeners')
PY
}

start_daily_payment_rpc() {
    MYSQL_DATABASE=$payment_db MYSQL_USER=$payment_user MYSQL_PASSWORD=$payment_password \
        HMDP_PAYMENT_RPC_CALLER_TOKEN=$simulation_token HMDP_JOURNAL_RPC_LISTEN=$journal_addr \
        HMDP_JOURNAL_RPC_TLS_DIR="$journal_dir/payment" HMDP_JOURNAL_RPC_SERVER_NAME=$journal_server \
        HMDP_JOURNAL_RPC_TRADE_NAME=$journal_client \
        "$payment_binary" -f "$work/payment.yaml" >> "$work/payment-rpc.log" 2>&1 & second_pid=$!
    daily_listener "$second_pid" "$((port+18))" "$((port+25))"
}

start_daily_trade_rpc() {
    if [[ $TRADE_REDEMPTION_ENABLED == true ]]; then
        if [[ "$growth_test" == 1 ]]; then local -x TRADE_GROWTH_ENABLED=true; fi
        if [[ "$experiment_ready" == 1 ]]; then local -x TRADE_EXPERIMENT_ENABLED=true; fi
        if [[ "$campaign_ready" == 1 ]]; then
            local -x TRADE_CAMPAIGN_ENABLED=true TRADE_ASSISTANT_ENABLED=$assistant_enabled
        fi
        local -x HMDP_JOURNAL_RPC_TARGET=$journal_addr HMDP_JOURNAL_RPC_TLS_DIR="$journal_dir/trade"
        local -x HMDP_JOURNAL_RPC_SERVER_NAME=$journal_server HMDP_JOURNAL_RPC_TRADE_NAME=$journal_client
    fi
    MYSQL_USER=$MYSQL_USER MYSQL_PASSWORD=$MYSQL_PASSWORD REDIS_PASSWORD=$REDIS_PASSWORD \
        OBSERVABILITY_ADDR="127.0.0.1:$((port+6))" "$work/trade-rpc" -f "$work/trade.yaml" >> "$work/trade.log" 2>&1 & trade_pid=$!
}

daily_inventory() {
    local id=$1 total=$2 confirmed=$3 tag=$4
    payment_trade_cli audit-seckill -voucher-id "$id" | tee "$work/$tag-inventory-audit.json" | python3 -c '
import json, sys
voucher, stock, confirmed = map(int, sys.argv[1:])
r = json.load(sys.stdin)
if not (r["status"] == "consistent" and r["voucherId"] == voucher and r["totalStock"] == stock
        and r["confirmedOrders"] == confirmed and r["mysqlRemaining"] == r["redisRemaining"] == stock - confirmed):
    sys.exit("Unexpected inventory after daily contract")
print(f"PASS: inventory {voucher}, {confirmed} confirmed, {stock-confirmed} remaining")
' "$id" "$total" "$confirmed"
}

daily_drain() {
    # The normal contracts also check all four Payment Kafka group offsets.
    # During rollback the only permitted work is one previously published
    # refund, counted once on the order and once on the payment attempt.
    local held=${1:-} expected=0 since retry fresh=0 pending_trade pending_payment
    if [[ -n $held ]]; then
        [[ -z $second_worker_pid && $held =~ ^[A-Z2-7]{26}$ ]]
        expected=2
    else
        kill -0 "$second_worker_pid"
    fi
    since=$(( $(date +%s) + 1 ))
    local common="(SELECT COUNT(*) FROM payment_event_outbox WHERE published_at IS NULL)
        + (SELECT COUNT(*) FROM payment_event_inbox WHERE state <> 'applied')
        + (SELECT COUNT(*) FROM payment_message_failures WHERE resolved_at IS NULL)"
    for retry in {1..90}; do
        kill -0 "$worker_pid" "$trade_pid" "$second_pid"
        if curl -qfsS --max-time 3 "http://127.0.0.1:$((port+7))/metrics" |
            awk -v since="$since" '/^hmdp_seckill_monitor_last_success_timestamp_seconds\{source="(kafka|redis)"\}/ && $2>=since {n++}
                END {exit n!=2}'; then fresh=1; break; fi
        sleep .5
    done
    [[ $fresh == 1 ]] || { echo 'No fresh order queue sample' >&2; return 1; }
    wait_empty || { echo 'Order queues still have in-flight work' >&2; return 1; }
    for retry in {1..90}; do
        pending_trade=$("${mysql[@]}" -BN "$trade_db" -e "SELECT $common
            + (SELECT COUNT(*) FROM seckill_order_resolutions WHERE NOT redis_synced)
            + (SELECT COUNT(*) FROM seckill_orders WHERE payment_status IN ('pending','refunding'))
            + (SELECT COUNT(*) FROM trade_payment_attempts WHERE status='refunding')
            + (SELECT COUNT(*) FROM voucher_stock_init_tasks WHERE status='pending')")
        pending_payment=$("${mysql[@]}" -BN "$payment_db" -e "SELECT $common
            + (SELECT COUNT(*) FROM payment_deferred_refunds)
            + (SELECT COUNT(*) FROM payment_channel_checks)
            + (SELECT COUNT(*) FROM payment_channel_refunds)
            + (SELECT COUNT(*) FROM payment_attempts WHERE status='pending')
            + (SELECT COUNT(*) FROM refunds WHERE status IN ('pending','unknown'))")
        if [[ $pending_trade == "$expected" && $pending_payment == 0 ]]; then
            if [[ -n $held ]]; then
                daily_check_refund "$held"
            else
                kill -0 "$second_worker_pid"
                echo 'PASS: order queues, Trade and Payment drained'
            fi
            return
        fi
        sleep .5
    done
    echo 'Trade or Payment still has in-flight work' >&2
    return 1
}

daily_check_refund() {
    # Use the same payment identity on both sides of the restart. Check
    # each domain independently while the Payment consumer stays stopped.
    local id=$1 trade_count payment_count
    trade_count=$("${mysql[@]}" -BN "$trade_db" <<SQL
SELECT COUNT(*) FROM trade_payment_attempts p
JOIN seckill_orders o ON o.id=p.order_id AND o.current_payment_id=p.payment_id
JOIN payment_event_outbox b ON b.order_id=o.id AND b.event_id=CONCAT('refund_requested:',p.payment_id)
WHERE p.payment_id='$id' AND p.status='refunding' AND o.payment_status='refunding'
  AND o.user_id=5 AND o.status='cancelled' AND b.published_at IS NOT NULL;
SQL
    )
    payment_count=$("${mysql[@]}" -BN "$payment_db" <<SQL
SELECT COUNT(*) FROM payment_attempts p WHERE p.payment_id='$id' AND p.status='captured'
  AND p.redemption_policy='single_shop_v1' AND p.amount=1750
  AND NOT EXISTS (SELECT 1 FROM refunds r WHERE r.payment_id=p.payment_id);
SQL
    )
    [[ $trade_count == 1 && $payment_count == 1 ]] || {
        echo 'Expected only the original pilot cancellation awaiting Payment' >&2
        return 1
    }
    echo 'PASS: one original pilot refund in flight'
}

daily_retained() {
    # Only aggregate evidence survives the disposable fixture. No codes,
    # credentials, customer IDs or raw message/journal payloads.
    "${mysql[@]}" -BN "$trade_db" -e "
        SELECT 'pilot_rules',COUNT(*) FROM voucher_redemption_rules;
        SELECT 'entitlements',status,COUNT(*) FROM voucher_entitlements GROUP BY status;
        SELECT 'receipts',COUNT(*) FROM redemption_receipts;
        SELECT 'authorizations',COUNT(*) FROM merchant_authorization_audit;" > "$work/daily-retained.tsv"
    "${mysql[@]}" -BN "$payment_db" -e "
        SELECT 'pilot_ledger',l.kind,COUNT(*),SUM(l.amount)
            FROM payment_ledger l JOIN payment_attempts p USING(payment_id)
            WHERE p.redemption_policy='single_shop_v1' GROUP BY l.kind;
        SELECT 'pilot_journals',j.action,COUNT(*),SUM(d.amount)
            FROM payment_journals j JOIN payment_attempts p USING(payment_id)
            JOIN payment_journal_lines d ON d.journal_id=j.id AND d.side='debit'
            WHERE p.redemption_policy='single_shop_v1' AND j.source='operational' GROUP BY j.action;" >> "$work/daily-retained.tsv"
    grep -Fxq $'pilot_rules\t2' "$work/daily-retained.tsv"
    grep -Fxq $'authorizations\t3' "$work/daily-retained.tsv"
    grep -Fxq $'receipts\t2' "$work/daily-retained.tsv"
    grep -Fxq $'entitlements\tredeemed\t2' "$work/daily-retained.tsv"
    grep -Fxq $'entitlements\tvoid\t2' "$work/daily-retained.tsv"
    awk '$1=="pilot_ledger" {n[$2]=$3; v[$2]=$4}
         $1=="pilot_journals" {j[$2]=$3; d[$2]=$4}
         END {exit !(n["capture"]==4 && n["refund"]==2 && j["capture"]==4 && j["refund"]==2 &&
                     v["capture"]==6200 && d["capture"]==6200 && v["refund"]==3100 && d["refund"]==3100)}' "$work/daily-retained.tsv"
}

run_daily_saga() {
    local pilot held row
    echo 'Starting TEST-004 with the original pilot receipts and sessions'
    seed_sessions 12 > "$work/sessions.log"
    if [[ "$experiment_test" == 1 ]]; then run_payment_contract TestExperimentDisabled "$work/experiment-disabled.log"; fi
    run_payment_contract TestRedemptionDaily "$work/daily-acceptance.log"
    if [[ "$growth_test" == 1 ]]; then run_payment_contract TestGrowthOpen "$work/growth-acceptance.log"; fi
    [[ -f "$work/daily-state.json" && ! -L "$work/daily-state.json" && $(stat -c %a "$work/daily-state.json") == 600 ]]
    pilot=$(python3 -c 'import json,sys; print(json.load(sys.stdin)["newVoucherId"])' < "$work/daily-state.json")
    held=$(python3 -c 'import json,sys; print(json.load(sys.stdin)["Cancel"]["PaymentID"])' < "$work/daily-state.json")
    [[ "$pilot" =~ ^[1-9][0-9]*$ && "$pilot" != "$voucher_id" && "$held" =~ ^[A-Z2-7]{26}$ ]]
    daily_inventory "$pilot" 3 2 daily-open

    # Take down the one process owning both Payment listeners. Neither
    # worker is stopped while exercising the unavailable journal endpoint.
    daily_listener "$second_pid" "$((port+18))" "$((port+25))"
    stop "$second_pid"; second_pid=
    run_payment_contract TestRedemptionDailyUnavailable "$work/daily-unavailable.log"
    if [[ "$growth_test" == 1 ]]; then run_payment_contract TestGrowthUnavailable "$work/growth-unavailable.log"; fi
    start_daily_payment_rpc
    daily_drain

    # Submit the cancellation while sales are still enabled. Keep the
    # published command on Kafka until the new Trade processes have checked it.
    stop "$second_worker_pid"; second_worker_pid=
    run_payment_contract TestRedemptionDailyPending "$work/daily-pending.log"
    if [[ "$growth_test" == 1 ]]; then run_payment_contract TestGrowthPending "$work/growth-pending.log"; fi
    stop "$api_pid"; api_pid=
    daily_drain "$held"
    stop "$trade_pid"; trade_pid=
    stop "$worker_pid"; worker_pid=
    export TRADE_REDEMPTION_SALES=false
    start_worker
    start_trade_gateway 2>/dev/null
    run_payment_contract TestRedemptionDailyRollback "$work/daily-rollback.log"
    daily_drain "$held"
    start_redemption_payment_worker
    run_payment_contract TestRedemptionDailyRestored "$work/daily-restored.log"
    if [[ "$growth_test" == 1 ]]; then run_payment_contract TestGrowthRestored "$work/growth-restored.log"; fi
    stop "$api_pid"; api_pid=
    daily_drain
    daily_inventory "$pilot" 3 1 daily-closed
    daily_inventory "$voucher_id" 11 3 daily-legacy
    daily_retained
    if [[ "$growth_test" == 1 ]]; then
        "${mysql[@]}" -BN "$trade_db" -e "
            SELECT source,COUNT(*),COUNT(DISTINCT user_id) FROM growth_events GROUP BY source;
            SELECT 'sealed_views',SUM(expected_count) FROM growth_exposure_coverage WHERE shop_id=1;
            SELECT 'reviews',COUNT(*),SUM(stars) FROM voucher_reviews;
            SELECT kind,COUNT(*) FROM redemption_after_sales GROUP BY kind;" > "$work/growth-retained.tsv"
        for row in $'claimed\t4\t2' $'exposure\t3\t2' $'sealed_views\t3' $'reviews\t2\t8' $'after_sale\t1' $'reversed\t1'; do
            grep -Fxq "$row" "$work/growth-retained.tsv"
        done
        [[ -s "$work/growth-dashboard.json" && ! -L "$work/growth-dashboard.json" && $(stat -c %a "$work/growth-dashboard.json") == 600 ]]
        echo 'PASS: TEST-008 simulated reviews, dual-date dashboard, journal outage, delayed refund and business reversal'
    fi
    echo 'PASS: TEST-004 simulated daily reconciliation, outage, sales rollback and legacy payments'
    if [[ "$experiment_test" == 1 ]]; then run_experiment_saga; fi
    if [[ "$campaign_test" == 1 ]]; then run_campaign_saga; fi
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
    set +x
    set -euo pipefail
    run_demo "$@"
fi
