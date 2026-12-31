#!/usr/bin/env bash
# Sourced only by the split Trade demo. No model client or external service.
campaign_results() {
    local suite=$1 expected=$2 log="$work/campaign-$1.log" status=0
    redemption_results "$log" "$expected" || status=$?
    awk -v suite="$suite" '
        $1=="---" {n[$2,(index($3, "/")>0)]++}
        END {printf "%s\t%d\t%d\t%d\t%d\t%d\t%d\n",suite,
                n["PASS:",0],n["FAIL:",0],n["SKIP:",0],n["PASS:",1],n["FAIL:",1],n["SKIP:",1]}' \
        "$log" >> "$work/campaign-results.tsv"
    return "$status"
}

# Keep the case list explicit. A parent PASS does not prove that its
# database, stock, retry or expiry subtests actually ran.
campaign_passes() {
    local log="$work/campaign-$1.log"
    shift
    awk -v names="$*" '
        BEGIN {split(names, wanted, " "); for (i in wanted) required[wanted[i]]=1}
        $1=="---" && $2=="PASS:" {seen[$3]++}
        END {
            for (name in required) if (seen[name]!=1) {
                print "Expected exactly one PASS for " name
                bad=1
            }
            for (name in seen) if (!(name in required)) {
                print "Unlisted campaign test in " FILENAME
                bad=1
            }
            exit bad
        }' "$log" >&2
}

verify_campaign() {
    local sql password
    [[ -z $worker_pid$second_worker_pid$trade_pid$api_pid && $MYSQL_ADDR == "127.0.0.1:$((port+1))" ]]
    password=$(openssl rand -hex 32)
    "${mysql[@]}" 2>"$work/daily-backup/campaign-account.log" <<SQL
CREATE DATABASE p10trade CHARACTER SET utf8mb4;
CREATE USER 'p10runner'@'127.0.0.1' IDENTIFIED BY '$password';
GRANT SELECT, INSERT, UPDATE, DELETE ON p10trade.* TO 'p10runner'@'127.0.0.1';
SQL
    for sql in migrations/trade/*.sql; do "${mysql[@]}" p10trade < "$sql" >/dev/null; done
    printf 'suite\tPASS\tFAIL\tSKIP\tsubPASS\tsubFAIL\tsubSKIP\n' > "$work/campaign-results.tsv"
    HMDP_CAMPAIGN_TEST_DSN="p10runner:$password@tcp($MYSQL_ADDR)/p10trade?parseTime=true&loc=UTC" \
        GOFLAGS=$redemption_goflags go test -count=1 -race -p=1 -v -run '^Test(Assistant|DraftCampaign|Campaign)' \
        ./internal/growth ./internal/seckill 2>&1 | campaign_results integration 2
    campaign_passes integration \
        TestAssistantScope TestAssistantRejectsWrongEvidence TestAssistantDiagnosis TestAssistantBlockers \
        TestAssistantValidReasons \
        TestAssistantClosedEvidence TestAssistantOrdinaryForm TestAssistantRejectsInvalidRules TestDraftCampaignReplay \
        TestDraftCampaignNeverConsultsModelOnBlock TestDraftCampaignChoiceBoundary TestDraftCampaignHardTimeoutAndBound \
        TestDraftCampaignReservesTimeForOwnerRecheck TestDraftCampaignRechecksTargetAfterModel \
        TestCampaignBinding TestCampaignConcurrentReplay TestCampaignRejectsUnconfirmedAndChangedInput \
        TestCampaignRechecksTrustedFacts TestCampaignRollbackAfterAssign TestCampaignCompetingApprovals \
        TestCampaignTargetSale TestCampaignConcurrentShops TestCampaignDeadlockRetry \
        TestCampaignNeverRetriesCommit TestCampaignExpiryAfterAudit TestCampaignExposureSeal \
        TestCampaignGuards TestCampaignSchemaProbeFailure TestCampaignServiceMySQL \
        TestAssistantOrdinaryForm/{shop,experiment,voucher,version,segment,start,end,empty,observe,sub-ms,offset,budget,quota,subsidy} \
        TestAssistantBlockers/{priority,views_only,zero_net,not_sealed,target_unavailable,early_seal,no_journal,reversal} \
        TestAssistantBlockers/{confirmation_missing,day_open,unsealed_exposure,no_control,sample,time_shift,open_experiment,unknown_reference_exposure} \
        TestDraftCampaignNeverConsultsModelOnBlock/{absent_history,stockout,target_unavailable,early_seal,journal_mismatch,no_payment_facts} \
        TestDraftCampaignNeverConsultsModelOnBlock/{time_shift,revocation,version_changed,reference_changed,invalid_rule} \
        TestCampaignRechecksTrustedFacts/{candidate_removed,candidate_added,budget_policy_version,price_policy,statistics,disabled} \
        TestCampaignRechecksTrustedFacts/{revoked,regranted,expired_approval,expired_policy,real_price} \
        TestCampaignDeadlockRetry/{retry,bounded,lock_wait_timeout,lost_connection,grant_changed} \
        TestCampaignExpiryAfterAudit/{preview,preview_retry,publish,published_receipt} \
        TestCampaignExposureSeal/{missing,early,close,cutoff,later,mismatch} \
        TestCampaignServiceMySQL/evidence \
        TestCampaignServiceMySQL/evidence/{paused,sold_out,off_shelf,price_change,not_ready,redis_not_ready,short_sale,late_use} \
        TestCampaignServiceMySQL/evidence/{missing_buckets,bucket_stock,early_seal,count_mismatch,revoked}
    echo 'PASS: fresh Trade 036, manual approval, assistant and service race tests' | tee "$work/campaign-migration.log"
}

campaign_contract() {
    local name=$1 suite=$2
    GOFLAGS=$redemption_goflags payment_contract_go "$name" -race -parallel=2 2>&1 | campaign_results "$suite" 1
    case "$suite" in
        disabled) campaign_passes disabled TestCampaignDisabled ;;
        evidence) campaign_passes evidence TestCampaignEvidence TestCampaignEvidence/{missing,view_only,sold_out,restored} ;;
        manual) campaign_passes manual TestCampaignManual TestCampaignManual/{competing,competing/publish_0,competing/publish_1,paused_replay} ;;
        *) return 1 ;;
    esac
}

# Compare the old pilot and daily evidence before and after the new shop
# runs. Only a checksum travels to the caller, no rows or offer IDs on disk.
campaign_history() {
    "${mysql[@]}" -BN "$1" -e "
        SELECT * FROM growth_experiments WHERE shop_id<>10 ORDER BY id;
        SELECT * FROM growth_rules WHERE experiment_id=91 ORDER BY rule_version;
        SELECT * FROM growth_assignments WHERE experiment_id=91 ORDER BY user_id;
        SELECT * FROM growth_offers WHERE experiment_id=91 ORDER BY offer_id;
        SELECT * FROM growth_inventory_coverage WHERE experiment_id=91;
        SELECT * FROM growth_order_bindings ORDER BY order_id;
        SELECT * FROM growth_events WHERE shop_id<>10 ORDER BY source,event_hash;
        SELECT * FROM growth_exposure_coverage WHERE shop_id<>10 ORDER BY shop_id,business_date;
        SELECT * FROM voucher_reviews ORDER BY entitlement_id;
        SELECT * FROM redemption_after_sales ORDER BY entitlement_id,kind;
        SELECT * FROM seckill_orders ORDER BY id;
        SELECT * FROM trade_payment_attempts ORDER BY payment_id;
        SELECT * FROM redemption_receipts ORDER BY id;
        SELECT * FROM $payment_db.payment_ledger ORDER BY payment_id,kind,reference_id;" | sha256sum
}

campaign_migrate() {
    local dir="$work/daily-backup" copy=${trade_db}_035
    [[ -z $api_pid$trade_pid$worker_pid$second_pid$second_worker_pid && $TRADE_REDEMPTION_SALES == false && $campaign_ready == 0 ]]
    "${mysql[@]}" -BN "$trade_db" -e 'SHOW TABLES' > "$dir/035.tables"
    grep -Fxq growth_inventory_coverage "$dir/035.tables"
    daily_counts "$trade_db" "$dir/035.tables" > "$work/campaign-before.tsv"
    "$MYSQL_BIN_DIR/mysqldump" --no-defaults --socket="$work/mysql.sock" -u root --hex-blob \
        --single-transaction --set-gtid-purged=OFF --no-tablespaces "$trade_db" > "$dir/035.sql"
    "${mysql[@]}" -e "CREATE DATABASE $copy"
    "${mysql[@]}" "$copy" < "$dir/035.sql" 2>"$dir/035-restore.log"
    "${mysql[@]}" -BN "$copy" -e 'SHOW TABLES' | cmp "$dir/035.tables" -
    daily_counts "$copy" "$dir/035.tables" | cmp "$work/campaign-before.tsv" -
    [[ $(campaign_history "$copy") == "$history" ]]
    "${mysql[@]}" "$trade_db" < migrations/trade/036_campaign.sql
    daily_counts "$trade_db" "$dir/035.tables" | cmp "$work/campaign-before.tsv" -
    [[ $(campaign_history "$trade_db") == "$history" ]]
    echo 'PASS: Trade 035 restored and upgraded to 036 with sales closed and prior evidence intact' | tee -a "$work/campaign-migration.log"
}

# Keep the approval credentials in the Go client through the sales pause.
# Empty files inside the fixture's private directory signal the restart.
campaign_pause() {
    local retry dir="$work/daily-backup"
    campaign_contract TestCampaignManual manual & campaign_pid=$!
    for retry in {1..900}; do
        [[ ! -f "$dir/campaign-pause" ]] || break
        kill -0 "$campaign_pid" 2>/dev/null || break
        sleep .2
    done
    [[ -f "$dir/campaign-pause" ]] || { echo 'Missing campaign replay checkpoint' >&2; return 1; }
    stop "$api_pid"; api_pid=
    stop "$worker_pid"; worker_pid=
    export TRADE_REDEMPTION_SALES=false
    start_worker
    start_trade_gateway 2>/dev/null
    touch "$dir/campaign-paused"
    wait "$campaign_pid"
    campaign_pid=
}

run_campaign_saga() {
    local history row
    # TEST-009 has already stopped HTTP, drained both domains and verified
    # its seven inventory audits. The new activity never submits an order.
    export TRADE_REDEMPTION_SALES=false
    stop "$trade_pid"; trade_pid=
    stop "$worker_pid"; worker_pid=
    stop "$second_worker_pid"; second_worker_pid=
    stop "$second_pid"; second_pid=
    history=$(campaign_history "$trade_db")
    campaign_migrate
    "${mysql[@]}" p3shop -e "INSERT INTO tb_shop(id,name,type_id,images,address,x,y) VALUES (10,'Campaign',1,'','Local',0,0)"
    campaign_ready=1 assistant_enabled=true
    export TRADE_REDEMPTION_SALES=true
    start_daily_payment_rpc
    start_worker
    start_trade_gateway 2>/dev/null
    start_redemption_payment_worker
    campaign_contract TestCampaignEvidence evidence
    stop "$api_pid"; api_pid=
    daily_drain
    stop "$worker_pid"; worker_pid=
    assistant_enabled=false
    start_worker
    start_trade_gateway 2>/dev/null
    campaign_pause
    stop "$api_pid"; api_pid=
    daily_drain
    [[ $(campaign_history "$trade_db") == "$history" ]]
    echo 'PASS: paused sales rejected new publication, replayed the receipt and preserved prior Trade and Payment history' |
        tee -a "$work/campaign-migration.log"
    "${mysql[@]}" -BN "$trade_db" -e "
        SELECT action,result,COUNT(*) FROM growth_campaign_audit GROUP BY action,result ORDER BY action,result;
        SELECT 'receipts',COUNT(*) FROM growth_campaign_approvals WHERE published_at IS NOT NULL;
        SELECT 'published',COUNT(*),SUM(r.budget_cents),SUM(e.reserved_count),SUM(e.reserved_cents)
            FROM growth_experiments e JOIN growth_rules r ON r.experiment_id=e.id WHERE e.shop_id=10;
        SELECT 'assignments',COUNT(*) FROM growth_assignments a JOIN growth_experiments e ON e.id=a.experiment_id WHERE e.shop_id=10;" \
        > "$work/campaign-retained.tsv"
    for row in $'publish\tpublished\t1' $'receipts\t1' $'published\t1\t30000\t1\t500' $'assignments\t16'; do
        grep -Fxq "$row" "$work/campaign-retained.tsv"
    done
    echo 'PASS: TEST-010 simulated campaign safeguards, blocked draft, independent manual approval and paused replay'
}
