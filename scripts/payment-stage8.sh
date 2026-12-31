#!/usr/bin/env bash
# Sourced by stage7-local.sh with disposable loopback databases and Kafka.
# Scope driver credentials to go test, never to the output filter or logs.
payment_contract_go() {
    local name=$1
    shift
    local -x HMDP_STAGE08_WORK=$work HMDP_STAGE08_PAYMENT_ADDR=$payment_addr HMDP_STAGE08_PAYMENT_DB=$payment_db
    local -x HMDP_STAGE08_VOUCHER=$voucher_id
    if [[ "$name" == TestStage08PaymentSaga ]]; then
        local -x HMDP_STAGE08_PAYMENT_USER=$payment_user HMDP_STAGE08_PAYMENT_PASSWORD=$payment_password
    fi
    if [[ ${daily_demo:-0} == 1 ]]; then
        case "$name" in
            TestStage08PaymentSaga|TestRedemptionSaga)
                local -x MYSQL_USER=$MYSQL_USER MYSQL_PASSWORD=$MYSQL_PASSWORD REDIS_PASSWORD=$REDIS_PASSWORD ;;
        esac
    fi
    case "$name" in
        TestStage08PaymentSaga|TestRedemptionSaga|TestRedemptionDaily|TestRedemptionDailyRestored|TestExperimentPurchases)
            local -x HMDP_PAYMENT_RPC_CALLER_TOKEN=$simulation_token ;;
    esac
    go test -count=1 -v "$@" ./tests/contract -run "^${name}$"
}

run_payment_contract() {
    local name=$1 log=$2
    if [[ "$redemption_test" == 1 ]]; then
        local -a flags=()
        if [[ "$name" == TestRedemptionSaga || "$name" == TestRestockSaga || "$name" == TestGrowth* || "$name" == TestExperiment* ]]; then flags=(-race); fi
        if [[ "$name" == TestExperimentPurchases ]]; then flags+=(-parallel=61); fi
        GOFLAGS=${redemption_goflags:-} payment_contract_go "$name" "${flags[@]}" 2>&1 |
            redemption_results "$log" 1
        grep -q "^--- PASS: $name " "$log" || { echo "Missing $name" >&2; return 1; }
    else
        payment_contract_go "$name" | tee "$log"
    fi
}

payment_trade_cli() {
    MYSQL_USER=$MYSQL_USER MYSQL_PASSWORD=$MYSQL_PASSWORD REDIS_PASSWORD=$REDIS_PASSWORD "$work/api" "$@"
}

check_payment_isolation() {
    local output
    if output=$(MYSQL_PWD=$payment_password "$MYSQL_BIN_DIR/mysql" --no-defaults -h127.0.0.1 -P "$((port+1))" -u "$payment_user" "$payment_db" \
        -e "SELECT id FROM $trade_db.seckill_orders LIMIT 1" 2>&1); then
        printf 'Payment account can read Trade\n' >&2; return 1
    fi
    [[ $output == *'ERROR 1142'* || $output == *'ERROR 1044'* ]]
    if output=$(MYSQL_PWD=$MYSQL_PASSWORD "$MYSQL_BIN_DIR/mysql" --no-defaults -h127.0.0.1 -P "$((port+1))" -u "$MYSQL_USER" "$trade_db" \
        -e "SELECT payment_id FROM $payment_db.payment_attempts LIMIT 1" 2>&1); then
        printf 'Trade account can read Payment\n' >&2; return 1
    fi
    [[ $output == *'ERROR 1142'* || $output == *'ERROR 1044'* ]]
}

verify_payment_saga() {
    local trade_db=hmdp_stage8_trade payment_db=hmdp_stage8_payment payment_user=stage8_payment
    local payment_password=stage8_local_payment sql topic
    local buyers=4 confirmed=1 remaining=3
    if [[ ${HMDP_PAYMENT_EXPIRY_TEST:-0} == 1 ]]; then
        buyers=10 confirmed=3 remaining=7
        export TRADE_PAYMENT_EXPIRY=true TRADE_PAYMENT_TIMEOUT=15m
    else
        export TRADE_PAYMENT_EXPIRY=false
    fi
    if [[ ${HMDP_PAYMENT_ATTEMPTS_TEST:-0} == 1 ]]; then
        [[ ${HMDP_PAYMENT_EXPIRY_TEST:-0} == 1 ]] || { printf 'Enable HMDP_PAYMENT_EXPIRY_TEST for the attempts fixture\n' >&2; return 1; }
        buyers=11 remaining=8
    fi
    umask 077
    "${mysql[@]}" -e "CREATE DATABASE $trade_db; CREATE DATABASE $payment_db;
        GRANT SELECT, INSERT, UPDATE, DELETE ON \`hmdp\\_stage8\\_trade\`.* TO '$MYSQL_USER'@'127.0.0.1';
        CREATE USER '$payment_user'@'127.0.0.1' IDENTIFIED BY '$payment_password';
        GRANT SELECT, INSERT, UPDATE, DELETE ON \`hmdp\\_stage8\\_payment\`.* TO '$payment_user'@'127.0.0.1';"
    if [[ ${daily_demo:-0} == 1 ]]; then
        daily_migrate
    else
        for sql in migrations/trade/*.sql; do "${mysql[@]}" "$trade_db" < "$sql" >/dev/null; done
        for sql in migrations/payment/*.sql; do "${mysql[@]}" "$payment_db" < "$sql" >/dev/null; done
    fi
    if [[ ${HMDP_PAYMENT_EXPIRY_TEST:-0} == 1 ]]; then
        local -a deadline_tests=(go test -count=1 -v ./internal/seckill -run '^(TestOrderBatchRollbackAndIndividualRecovery|TestConcurrentConfirmationAndTimeoutKeepStockConsistent)$')
        local deadline_dsn="$MYSQL_USER:$MYSQL_PASSWORD@tcp($MYSQL_ADDR)/$trade_db?parseTime=true"
        if [[ "$redemption_test" == 1 ]]; then
            GOFLAGS=${redemption_goflags:-} HMDP_TEST_PAYMENT_DEADLINES=1 HMDP_SECKILL_TEST_DSN=$deadline_dsn "${deadline_tests[@]}" 2>&1 |
                redemption_results "$work/payment-deadline-integration.log" 1
        else
            HMDP_TEST_PAYMENT_DEADLINES=1 HMDP_SECKILL_TEST_DSN=$deadline_dsn "${deadline_tests[@]}" | tee "$work/payment-deadline-integration.log"
        fi
    fi
    check_payment_isolation
    for topic in hmdp.trade.payment-command.v1 hmdp.payment.trade-result.v1 hmdp.trade.payment-command.v2 hmdp.payment.trade-result.v2 hmdp.trade.payment-command.dlq.v1 hmdp.payment.trade-result.dlq.v1; do
        "$KAFKA_BIN_DIR/kafka-topics.sh" --bootstrap-server "$KAFKA_BROKERS" --create --topic "$topic" --partitions 3 --replication-factor 1
    done
    if [[ "$redemption_test" == 1 || ${HMDP_PAYMENT_DELIVERY_TEST:-0} == 1 ]]; then
        local delivery_db=hmdp_payment_delivery_test
        "${mysql[@]}" -e "CREATE DATABASE $delivery_db;
            GRANT SELECT, INSERT, UPDATE, DELETE ON \`hmdp\\_payment\\_delivery\\_test\`.* TO '$MYSQL_USER'@'127.0.0.1';"
        for sql in migrations/payment/*.sql; do "${mysql[@]}" "$delivery_db" < "$sql" >/dev/null; done
        for topic in hmdp.payment.delivery-test.v2 hmdp.payment.outbox-test.v2 hmdp.payment.dlq-test.v1; do
            "$KAFKA_BIN_DIR/kafka-topics.sh" --bootstrap-server "$KAFKA_BROKERS" --create --topic "$topic" --partitions 1 --replication-factor 1
        done
        if [[ "$redemption_test" == 0 ]]; then
            HMDP_PAYMENT_DELIVERY_TEST_DB=$delivery_db go test -count=1 -v ./internal/paymentsaga -run '^TestPayment' | tee "$work/payment-delivery.log"
        fi
    fi
    if [[ "$redemption_test" == 1 || ${HMDP_PAYMENT_PROVIDER_TEST:-0} == 1 ]]; then
        local provider_db=hmdp_payment_provider_test
        "${mysql[@]}" -e "CREATE DATABASE $provider_db;
            GRANT SELECT, INSERT, UPDATE, DELETE ON \`hmdp\\_payment\\_provider\\_test\`.* TO '$MYSQL_USER'@'127.0.0.1';"
        for sql in migrations/payment/*.sql; do "${mysql[@]}" "$provider_db" < "$sql" >/dev/null; done
        if [[ "$redemption_test" == 0 ]]; then
            HMDP_TEST_PROVIDER_DSN="$MYSQL_USER:$MYSQL_PASSWORD@tcp($MYSQL_ADDR)/$provider_db?parseTime=true" \
                go test -count=1 -v ./internal/payment -run '^TestProviderPaymentAndRefundRecovery$' | tee "$work/payment-provider.log"
        fi
    fi
    if [[ "$redemption_test" == 1 || ${HMDP_PAYMENT_ACCOUNTING_TEST:-0} == 1 ]]; then
        local accounting_db=hmdp_payment_accounting_test
        "${mysql[@]}" -e "CREATE DATABASE $accounting_db CHARACTER SET utf8mb4;
            GRANT SELECT, INSERT, UPDATE, DELETE ON \`hmdp\\_payment\\_accounting\\_test\`.* TO '$MYSQL_USER'@'127.0.0.1';"
        for sql in migrations/payment/00[1-8]*.sql; do "${mysql[@]}" "$accounting_db" < "$sql" >/dev/null; done
        "${mysql[@]}" "$accounting_db" <<'SQL'
INSERT INTO payment_attempts(payment_id,order_id,amount,status) VALUES
    ('oldpaid','1001',1200,'captured'),('oldrefunded','1002',2000,'refunded'),
    ('oldpending','1003',1800,'pending'),('oldwaiting','1004',900,'captured');
INSERT INTO payment_ledger(payment_id,kind,reference_id,amount) VALUES
    ('oldpaid','capture','cap-oldpaid',1200),('oldrefunded','capture','cap-oldrefunded',2000),
    ('oldrefunded','refund','refund-oldrefunded',2000),('oldwaiting','capture','cap-oldwaiting',900);
INSERT INTO refunds(refund_id,payment_id,idempotency_key,purpose,amount,status)
    VALUES ('refund-oldrefunded','oldrefunded','old','full',2000,'succeeded');
INSERT INTO payment_deferred_refunds(payment_id,refund_id,order_id,amount,trace_headers,attempts)
    VALUES ('oldwaiting','refund-oldwaiting','1004',900,'{}',2);
INSERT INTO payment_channel_checks(payment_id,next_check_at,close_requested) VALUES ('oldpending',UTC_TIMESTAMP(3),TRUE);
SQL
        for sql in migrations/payment/009*.sql migrations/payment/010*.sql migrations/payment/011*.sql migrations/payment/012*.sql migrations/payment/013*.sql; do "${mysql[@]}" "$accounting_db" < "$sql" >/dev/null; done
        if [[ "$redemption_test" == 0 ]]; then
            HMDP_TEST_ACCOUNTING_DSN="$MYSQL_USER:$MYSQL_PASSWORD@tcp($MYSQL_ADDR)/$accounting_db?parseTime=true" \
                go test -count=1 -v ./internal/payment -run '^TestBillAccounting$' | tee "$work/payment-accounting.log"
        fi
    fi
    if [[ "$redemption_test" == 1 ]]; then
        verify_redemption "$delivery_db" "$provider_db" "$accounting_db"
    fi
    export MYSQL_DATABASE=$trade_db TRADE_SIMULATED_PAYMENT=true
    local simulation_token
    simulation_token=$(openssl rand -hex 32)
    if [[ ${daily_demo:-0} == 1 ]]; then
        daily_accounts
        daily_certificates
    fi
    local payment_addr="127.0.0.1:$((port+18))"
    sed "s/127.0.0.1:18087/$payment_addr/" app/payment/rpc/etc/payment.yaml > "$work/payment.yaml"
    go build -o "$work/payment-rpc" ./app/payment/rpc
    go build -o "$work/payment-worker" ./app/payment/worker
    local payment_binary="$work/payment-rpc"
    if [[ -n ${HMDP_PAYMENT_ROLLBACK_BIN_DIR:-} ]]; then
        payment_binary="$HMDP_PAYMENT_ROLLBACK_BIN_DIR/payment-rpc"
    fi
    if [[ ${daily_demo:-0} == 1 ]]; then
        start_daily_payment_rpc
    else
        MYSQL_DATABASE=$payment_db MYSQL_USER=$payment_user MYSQL_PASSWORD=$payment_password \
            HMDP_PAYMENT_RPC_CALLER_TOKEN=$simulation_token \
            "$payment_binary" -f "$work/payment.yaml" > "$work/payment-rpc.log" 2>&1 & second_pid=$!
        local retry
        for retry in $(seq 1 100); do
            if (true >/dev/tcp/127.0.0.1/"$((port+18))") 2>/dev/null; then break; fi
            kill -0 "$second_pid"
            sleep .2
        done
    fi
    if [[ "$redemption_test" == 1 ]]; then
        # On timeout start_trade_gateway normally prints raw application logs.
        start_trade_gateway 2>/dev/null
    else
        start_trade_gateway
    fi
    seed_sessions "$buyers" > "$work/sessions.log"
    if [[ ${daily_demo:-0} != 1 ]]; then
        "${mysql[@]}" "$trade_db" -e "INSERT INTO tb_voucher (id, title, pay_value, type) VALUES ($voucher_id,'stage08 voucher',1234,1)"
    fi
    local starts
    starts=$(date -u -d '+3 seconds' +%FT%TZ)
    payment_trade_cli prepare-seckill -voucher-id "$voucher_id" -stock "$buyers" -starts-at "$starts" -ends-at "$(date -u -d '+20 minutes' +%FT%TZ)"
    while (( $(date +%s) < $(date -d "$starts" +%s) )); do sleep .2; done
    run_payment_contract TestStage08PaymentSaga "$work/payment-acceptance.log"
    if [[ -n ${HMDP_PAYMENT_ROLLBACK_BIN_DIR:-} ]]; then
        local unposted
        unposted=$("${mysql[@]}" -N "$payment_db" -e "SELECT COUNT(*) FROM payment_ledger l
            WHERE l.amount>0 AND NOT EXISTS (SELECT 1 FROM payment_journals j WHERE j.source='operational'
              AND j.action=l.kind AND j.action_id=l.reference_id AND j.payment_id=l.payment_id)")
        [[ $unposted == 0 ]] || { printf 'Rollback fixture lost accounting postings\n' >&2; return 1; }
    fi
    payment_trade_cli audit-seckill -voucher-id "$voucher_id" | tee "$work/payment-inventory-audit.json" | python3 -c \
        'import json,sys; r=json.load(sys.stdin); assert r["status"]=="consistent" and r["confirmedOrders"]==int(sys.argv[1]) and r["mysqlRemaining"]==r["redisRemaining"]==int(sys.argv[2]), r; print(r)' "$confirmed" "$remaining"
    if [[ "$redemption_test" == 1 ]]; then
        run_redemption_saga
        if [[ ${daily_demo:-0} == 1 ]]; then run_daily_saga; fi
    fi
}
