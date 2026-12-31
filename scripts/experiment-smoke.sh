#!/usr/bin/env bash
# Sourced by the disposable, split Trade daily demo only. Keep the 034
# compatibility and accounting checks intact before starting TEST-009.
verify_experiment() {
    local dsn=$1 redis_addr=$2 test log="$work/experiment-integration.log"
    [[ -z $worker_pid$second_worker_pid$trade_pid$api_pid && -z $REDIS_PASSWORD ]]
    check_redemption_redis_pid "$seckill_redis_pid" "$((port+11))"
    "${mysql[@]}" p3trade < migrations/trade/035_growth.sql
    # Both Redis fixtures are worker-free. Pass the cluster only through
    # the dedicated test variable so standalone tests keep their own route.
    HMDP_EXPERIMENT_TEST_DSN="$dsn" HMDP_SECKILL_TEST_REDIS_ADDR="$redis_addr" \
        HMDP_SECKILL_CLUSTER_TEST_ADDRS="$SECKILL_REDIS_CLUSTER_ADDRS" \
        SECKILL_REDIS_CLUSTER_ADDRS= GOFLAGS=$redemption_goflags \
        go test -count=1 -race -p=1 -v -run '^Test(Assign|OfferBinding|Claim|Estimate|Experiment|FrozenAssignment|MinimumPerArm)' \
        ./internal/growth ./internal/seckill 2>&1 | redemption_results "$log" 2
    for test in TestAssignTransaction TestAssignCurrentRead TestAssignSameShopNetReceipts TestOfferBindingSerializesAndRollsBack \
        TestExperimentOrderMarkers TestExperimentMarkedReservationGuards TestExperimentMarkedReplayGuards \
        TestExperimentClusterLifecycle TestExperimentClusterLifecycle/V2 TestExperimentClusterLifecycle/V3 \
        TestClaimConcurrentQuota TestClaimReplayAndEligibility TestExperimentMixedBatchAndPayment \
        TestExperimentExpiredCompensation TestExperimentSingleOrderPriceChoice TestExperimentReportMySQL \
        TestExperimentReportGuard TestEstimateReceiptScopeMySQL \
        TestEstimateAllAssigned TestEstimateMigration TestEstimateFactsOnly TestEstimateShanghaiBoundaries; do
        grep -q "^[[:space:]]*--- PASS: $test " "$log" || { echo "Missing $test" >&2; return 1; }
    done
    echo 'PASS: Trade 035 assignment, quota, binding, expiry, price, report and Redis Cluster V2/V3 race tests'
}

experiment_migrate() {
    local dir="$work/daily-backup" copy=${trade_db}_034
    [[ -z $api_pid$trade_pid$worker_pid$second_pid$second_worker_pid && $TRADE_REDEMPTION_SALES == false ]]
    "${mysql[@]}" -BN "$trade_db" -e 'SHOW TABLES' > "$dir/034.tables"
    grep -Fxq growth_events "$dir/034.tables"
    daily_counts "$trade_db" "$dir/034.tables" > "$work/experiment-before.tsv"
    "$MYSQL_BIN_DIR/mysqldump" --no-defaults --socket="$work/mysql.sock" -u root \
        --single-transaction --set-gtid-purged=OFF --no-tablespaces "$trade_db" > "$dir/034.sql"
    "${mysql[@]}" -e "CREATE DATABASE $copy"
    "${mysql[@]}" "$copy" < "$dir/034.sql"
    daily_counts "$copy" "$dir/034.tables" | cmp "$work/experiment-before.tsv" -
    "${mysql[@]}" "$trade_db" < migrations/trade/035_growth.sql
    daily_counts "$trade_db" "$dir/034.tables" | cmp "$work/experiment-before.tsv" -
    # The old orders include paid, redeemed and refunded examples. A migration
    # cannot invent a historical price, even for a voucher still on sale.
    [[ $("${mysql[@]}" -BN "$trade_db" -e "SELECT COUNT(*) FROM seckill_orders") -gt 0 ]]
    [[ $("${mysql[@]}" -BN "$trade_db" -e "SELECT COUNT(*) FROM seckill_orders o
        LEFT JOIN $copy.seckill_orders b ON b.id=o.id
        WHERE b.id IS NULL OR b.status<>o.status OR b.payment_status<>o.payment_status
        OR b.user_id<>o.user_id OR b.voucher_id<>o.voucher_id OR NOT (b.current_payment_id <=> o.current_payment_id)
        OR o.original_cents IS NOT NULL OR o.payable_cents IS NOT NULL") == 0 ]]
    daily_retained
    echo 'PASS: restored Trade 034 and upgraded to 035 with existing orders, counts and ledger intact' | tee -a "$work/daily-migration.log"
}

run_experiment_saga() {
    local pilot row
    # run_daily_saga stopped the gateway and drained both domains with sales
    # paused. Stop both pairs of processes before backup and additive DDL.
    stop "$trade_pid"; trade_pid=
    stop "$worker_pid"; worker_pid=
    stop "$second_worker_pid"; second_worker_pid=
    stop "$second_pid"; second_pid=
    experiment_migrate
    "${mysql[@]}" p3shop -e "INSERT INTO tb_shop(id,name,type_id,images,address,x,y) VALUES (9,'Experiment',1,'','Local',0,0)"
    seed_sessions 256 > "$work/sessions.log"
    experiment_ready=1
    export TRADE_REDEMPTION_SALES=true
    start_daily_payment_rpc
    start_worker
    start_trade_gateway 2>/dev/null
    start_redemption_payment_worker
    run_payment_contract TestExperimentPurchases "$work/experiment-purchases.log"
    pilot=$("${mysql[@]}" -BN "$trade_db" -e 'SELECT voucher_id FROM growth_experiments WHERE shop_id=9')
    [[ "$pilot" =~ ^[1-9][0-9]*$ && "$pilot" != "$voucher_id" ]]
    daily_drain
    daily_inventory "$pilot" 5 2 experiment-purchases

    # Pause sales while an unused offer is still valid. Keep the worker
    # stopped through the subsequent reservation so expiry cannot race Kafka.
    stop "$api_pid"; api_pid=
    stop "$worker_pid"; worker_pid=
    export TRADE_REDEMPTION_SALES=false
    start_trade_gateway 2>/dev/null
    run_payment_contract TestExperimentPaused "$work/experiment-paused.log"
    stop "$api_pid"; api_pid=
    export TRADE_REDEMPTION_SALES=true
    start_trade_gateway 2>/dev/null
    run_payment_contract TestExperimentReserve "$work/experiment-reserve.log"
    start_worker
    run_payment_contract TestExperimentCompensated "$work/experiment-compensated.log"
    if [[ "$campaign_test" == 1 ]]; then campaign_contract TestCampaignDisabled disabled; fi
    stop "$api_pid"; api_pid=
    daily_drain
    daily_inventory "$pilot" 5 2 experiment-compensated
    "${mysql[@]}" -BN "$trade_db" -e "
        SELECT 'reserved',reserved_count,reserved_cents FROM growth_experiments WHERE shop_id=9;
        SELECT 'bound',COUNT(*),SUM(o.original_cents-o.payable_cents) FROM growth_order_bindings b
            JOIN seckill_orders o ON o.id=b.order_id WHERE o.voucher_id=$pilot;
        SELECT o.payment_status,COUNT(*),SUM(o.payable_cents) FROM seckill_orders o
            WHERE o.voucher_id=$pilot AND o.payable_cents IS NOT NULL GROUP BY o.payment_status;
        SELECT outcome,COUNT(*) FROM seckill_dead_letters WHERE voucher_id=$pilot GROUP BY outcome;" > "$work/experiment-retained.tsv"
    for row in $'reserved\t60\t30000' $'bound\t2\t1000' $'paid\t2\t3100' $'refunded\t1\t1300' $'compensated\t1'; do
        grep -Fxq "$row" "$work/experiment-retained.tsv"
    done
    echo 'PASS: TEST-009 simulated full price, discount, redemption, refund, daily journals and expired reservation compensation'
}
