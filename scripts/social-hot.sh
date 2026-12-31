#!/usr/bin/env bash
# Sourced by the isolated stage7 harness.
run_social_hot() {
    local restart_test=${HMDP_MESSAGE_RESTART_TEST:-0} restart_broker=
    if [[ ! "$restart_test" =~ ^[01]$ || ( "$restart_test" == 1 && ${SOCIAL_HOT_INTEGRATION:-0} != 1 ) ]]; then
        echo 'HMDP_MESSAGE_RESTART_TEST=1 requires SOCIAL_HOT_INTEGRATION=1' >&2
        return 2
    fi
    if [[ "$restart_test" == 1 && -n ${MEDIA_S3_ENDPOINT:-} ]]; then
        echo 'Unset MEDIA_S3_ENDPOINT for the isolated message restart test' >&2
        return 2
    fi
    local duration=${SOCIAL_HOT_SECONDS:-30}
    local rate=${SOCIAL_HOT_RATE:-400}
    local workload=${SOCIAL_HOT_WORKLOAD:-mixed}
    local api_count=${SOCIAL_HOT_APIS:-2}
    local order_rate=${SOCIAL_HOT_ORDER_RATE:-0}
    local stock=$((duration * order_rate))
    local second_addr="127.0.0.1:$((port+8))"
    local -a targets=("$port")
    if [[ "$api_count" == 2 ]]; then
        if [[ "$social_rpc" == 1 ]]; then
            start_second_social_gateway
        else
            HTTP_ADDR="$second_addr" OBSERVABILITY_ADDR="127.0.0.1:$((port+9))" "$work/api" >"$work/api-second.log" 2>&1 & second_pid=$!
        fi
        wait_ready "$second_addr"
        targets+=("$((port+8))")
    fi
    local -a seed_size=("${SOCIAL_HOT_BLOGS:-1000000}" "${SOCIAL_HOT_COMMENTS:-100000}")
    if [[ "$message_fanout" != off ]]; then
        python3 scripts/social_hot.py seed-accounts "${seed_size[@]}" | "${mysql[@]}" "$MYSQL_DATABASE"
        python3 scripts/social_hot.py seed-social "${seed_size[@]}" | "${mysql[@]}" "$social_db"
    else
        python3 scripts/social_hot.py seed "${seed_size[@]}" | "${mysql[@]}" "$social_db"
    fi
    if [[ "$message_fanout" == off && "$social_rpc" == 1 && ${SOCIAL_PROFILE_PROJECTION:-false} == true ]]; then
        "${mysql[@]}" "$social_db" -e "INSERT INTO social_user_profiles (id, nick_name, icon, profile_version)
            SELECT id, COALESCE(nick_name, ''), COALESCE(icon, ''), 1 FROM tb_user"
    fi
    if [[ "$workload" == feed_matrix || "$workload" == inbox || "$workload" == notifications ]]; then
        python3 scripts/social_hot.py seed-sparse-feed | "${mysql[@]}" "$social_db"
    fi
    if [[ "$workload" == notifications ]]; then
        python3 scripts/social_hot.py seed-messages | "${mysql[@]}" "$social_db"
    fi
    if [[ "$workload" == clock_publish ]]; then
        [[ ${SOCIAL_PULL_MIN_FOLLOWERS:-} == 1 ]]
        python3 scripts/social_hot.py seed-clock-authors | "${mysql[@]}" "$social_db"
    fi
    local sessions=$((stock+4096))
    if [[ "$workload" == inbox_mix || "$workload" == combined ]]; then
        python3 scripts/social_hot.py seed-inbox "${SOCIAL_HOT_INBOX_VIEWERS:-1200}" | "${mysql[@]}" "$social_db"
        if ((sessions < 12000)); then sessions=12000; fi
    fi
    seed_sessions "$sessions" > "$work/sessions.log"
    if [[ "$message_fanout" != off && "$workload" == smoke ]]; then
        message_split_integration
    elif [[ ${SOCIAL_HOT_INTEGRATION:-0} == 1 ]]; then
        if [[ "$restart_test" == 1 ]]; then
            # Use only this run's disposable broker and the worker-free outbox database.
            [[ "$KAFKA_BROKERS" == "127.0.0.1:$((port+3))" ]] || return 2
            kill -0 "$kafka_pid" "$mysql_pid" "$redis_pid" || return 2
            restart_broker=$KAFKA_BROKERS
        fi
        # The recovery suite writes its own fixtures and must use a separate database.
        local test_db migration
        for test_db in hmdp_stage7_social_tests hmdp_stage7_outbox_tests hmdp_stage7_feed_tests; do
            "${mysql[@]}" -e "CREATE DATABASE $test_db; GRANT ALL ON $test_db.* TO '$MYSQL_USER'@'127.0.0.1';"
            for migration in migrations/*.sql; do "${mysql[@]}" "$test_db" < "$migration"; done
        done
        HMDP_MESSAGE_RESTART_TEST="$restart_test" HMDP_MESSAGE_RESTART_BROKER="$restart_broker" \
            HMDP_SOCIAL_TEST_DSN="$MYSQL_USER:$MYSQL_PASSWORD@tcp($MYSQL_ADDR)/hmdp_stage7_social_tests?parseTime=true" \
            HMDP_SOCIAL_OUTBOX_TEST_DSN="$MYSQL_USER:$MYSQL_PASSWORD@tcp($MYSQL_ADDR)/hmdp_stage7_outbox_tests?parseTime=true" \
            HMDP_FEED_TEST_DSN="$MYSQL_USER:$MYSQL_PASSWORD@tcp($MYSQL_ADDR)/hmdp_stage7_feed_tests?parseTime=true" \
            HMDP_SOCIAL_TEST_REDIS_ADDR="$REDIS_ADDR" HMDP_SOCIAL_TEST_REDIS_PASSWORD="$REDIS_PASSWORD" \
            HMDP_SOCIAL_TEST_REDIS_DB=1 go test -race -count=1 -v ./internal/social > "$work/social-integration.log"
        if [[ "$restart_test" == 1 ]]; then
            if ! grep -q '^--- PASS: TestMessageConsumerRestart ' "$work/social-integration.log" ||
                ! grep -Fq 'PASS topic=stage7-message-' "$work/social-integration.log"; then
                echo 'Missing message restart test result or delivery audit in social-integration.log' >&2
                return 1
            fi
        fi
    fi
    python3 scripts/social_hot.py verify "$port" "$((port+8))" "$api_count" "$workload" "$(( ${SOCIAL_HOT_BLOGS:-1000000} + 1 ))" | tee "$work/social-smoke.log"
    if [[ "$workload" == smoke ]]; then
        if [[ "$session_mode" == always ]]; then check_social_session; fi
        social_hot_check_messages
    fi
    if [[ "$workload" == matrix || "$workload" == sweep ]]; then
        social_hot_matrix
        return
    fi
    if [[ "$workload" == feed ]]; then
        social_hot_feed_plans
    fi
    if [[ "${SOCIAL_HOT_FAULTS:-0}" == 1 ]]; then
        social_hot_failures
        social_hot_legacy_base
        social_hot_cache_failure
    fi
    if [[ "$workload" == smoke ]]; then
        if [[ "$message_fanout" != off ]]; then
            check_message_split
        elif [[ "$social_rpc" == 1 ]]; then
            check_social_rpc_contract
        fi
        if [[ ${STAGE09_FAULTS:-0} == 1 && "$social_rpc" == 1 ]]; then
            source scripts/observability-stage9.sh
            stage09_faults
        fi
        return
    fi
    if [[ "${message_probe:-off}" != off ]]; then message_probe_seed; fi
    if [[ -n ${SOCIAL_HOT_WARM_VIEWERS:-} ]]; then
        [[ "$workload" == inbox_mix || "$workload" == combined ]]
        python3 scripts/social_hot.py warm-inbox "$SOCIAL_HOT_WARM_VIEWERS" "${targets[@]}" | tee "$work/social-warm.json"
    fi
    if [[ "$workload" == comment_stairs ]]; then
        local offered
        local -a rates=()
        read -r -a rates <<< "${SOCIAL_HOT_COMMENT_RATES:-800 1600 2400 3200}"
        for offered in "${rates[@]}"; do
            social_hot_snapshot "comment-$offered-before"
            python3 scripts/social_hot.py load "$offered" "$duration" comment 1 "${targets[@]}" | tee "$work/comment-$offered.json"
            social_hot_snapshot "comment-$offered-load-end"
            social_hot_assert_counters
        done
        return
    fi
    if ((order_rate > 0)); then
        local starts
        starts=$(date -u -d '+5 seconds' +%FT%TZ)
        "$work/api" prepare-seckill -voucher-id "$voucher_id" -stock "$stock" -starts-at "$starts" \
            -ends-at "$(date -u -d "+$((duration+600)) seconds" +%FT%TZ)"
        if [[ "${message_probe:-off}" != off ]]; then
            message_probe_launch "$starts" "${targets[@]}"
        else
            while (( $(date +%s) < $(date -d "$starts" +%s) )); do sleep .2; done
            python3 scripts/seckill-soak.py --port "$port" --voucher "$voucher_id" --seconds "$duration" --rate "$order_rate" --prefix stage7- --measure-confirmation > "$work/seckill-soak.jsonl" & benchmark_pid=$!
        fi
    fi
    if [[ "${message_probe:-off}" != off ]]; then
        message_probe_finish "${targets[@]}"
        return
    fi
    social_hot_snapshot before
    if [[ "$workload" == combined ]]; then
        social_hot_sample_loop > "$work/social-samples.tsv" & social_sampler_pid=$!
    fi
    python3 scripts/social_hot.py load "$rate" "$duration" "$workload" "$((stock+1))" "${targets[@]}" | tee "$work/social-hot.json"
    if [[ -n "$social_sampler_pid" ]]; then
        stop "$social_sampler_pid" || printf 'Resource sampler exited early\n' >&2
        social_sampler_pid=
    fi
    social_hot_snapshot load-end
    if ((order_rate > 0)); then
        wait "$benchmark_pid"
        benchmark_pid=
        social_hot_order_audit
    fi
    social_hot_assert_counters
    if [[ "$workload" == inbox_mix || "$workload" == combined ]]; then
        social_hot_audit_inbox "${targets[@]}"
    elif [[ "$workload" == notifications ]]; then
        local viewer
        for viewer in 1 5 2 3 6 7 8 9; do social_hot_audit_viewer "$viewer" "${targets[@]}"; done
    fi
    if [[ "$workload" == clock_publish ]]; then
        social_hot_audit_clock
    fi
    printf 'counter mismatches: 0\n' | tee "$work/social-counter-audit.txt"
    social_hot_snapshot after
    if ((order_rate > 0)); then social_hot_error_budget; fi
}

social_hot_order_audit() {
    wait_confirmed "$stock"
    wait_empty
    assert_inventory "$stock"
    tail -1 "$work/seckill-soak.jsonl"
}

social_hot_error_budget() {
    python3 - "$work/social-hot.json" <<'PY'
import json, sys
with open(sys.argv[1]) as report:
    data = json.load(report)
missed = data['dropped'] + sum(sum(row['statuses'].values()) - row['success'] for row in data['requestGroups'].values())
planned = data['offered_rps'] * data['seconds']
rate = missed / planned
print(f'social error budget: {missed}/{planned} ({rate:.3%}), target <= 0.100%')
assert missed * 1000 <= planned
PY
}

social_hot_audit_clock() {
    "${mysql[@]}" -N "$social_db" -e "SELECT COUNT(*), SUM(revision), MAX(revision) FROM social_publication_clocks;
        SELECT COUNT(*), COALESCE(SUM(notification_mode=1),0) FROM tb_blog WHERE title LIKE 'Concurrent post %';
        SELECT COUNT(*) FROM social_blog_outbox;" > "$work/social-clock-audit.tsv"
    python3 - "$work/social-hot.json" "$work/social-clock-audit.tsv" <<'PY'
import json, sys
with open(sys.argv[1]) as report:
    success = json.load(report)['requestGroups']['publish']['success']
with open(sys.argv[2]) as audit:
    (shards, revision, hottest), (posts, pull), (outbox,) = [list(map(int, row.split())) for row in audit]
print(f'publication audit: {shards} shards, {revision} revisions, {hottest} in the busiest shard, {posts} posts')
assert revision == posts == pull == success and outbox == 0
PY
}

social_hot_audit_inbox() {
    local attempt pending expected first_unseeded=$(( ${SOCIAL_HOT_BLOGS:-1000000} + 1 ))
    local completed="SELECT COUNT(DISTINCT blog_id) FROM social_fanout_shards WHERE due_at IS NULL AND failed_at IS NULL"
    local recipients='receiver_id>=8001' subscribers=''
    if [[ "${message_probe:-off}" != off ]]; then
        # Probe Feed posts and special followers have their own delivery audit.
        completed+=" AND EXISTS (SELECT 1 FROM tb_blog b WHERE b.id=social_fanout_shards.blog_id AND b.title LIKE 'Concurrent post %')"
        recipients+=" AND receiver_id<$((8001 + SOCIAL_HOT_INBOX_VIEWERS))"
        subscribers=" AND s.user_id BETWEEN 8001 AND $((8000 + SOCIAL_HOT_INBOX_VIEWERS))"
    fi
    expected=$("${mysql[@]}" -N "$social_db" -e "SELECT COUNT(*) FROM tb_blog
        WHERE id >= $first_unseeded AND notification_mode=0 AND title LIKE 'Concurrent post %'
        AND EXISTS (SELECT 1 FROM social_follows WHERE follow_user_id=tb_blog.user_id)")
    for attempt in {1..120}; do
        pending=$("${mysql[@]}" -N "$social_db" -e "$completed")
        [[ "$pending" == "$expected" ]] && break
        sleep .5
    done
    "${mysql[@]}" -N "$social_db" -e "SELECT
        (SELECT COUNT(*) FROM social_blog_outbox),
        (SELECT COUNT(*) FROM social_fanout_shards WHERE due_at IS NOT NULL),
        (SELECT COUNT(*) FROM social_fanout_shards WHERE failed_at IS NOT NULL),
        ($completed)" |
        tee "$work/social-fanout-audit.tsv"
    [[ $(cat "$work/social-fanout-audit.tsv") == $'0\t0\t0\t'"$expected" ]]
    # Check delivery, not only agreement between an empty table and an empty API.
    local viewer delivered
    expected=$("${mysql[@]}" -N "$social_db" -e "SELECT COUNT(*) FROM tb_blog b
        JOIN social_special_follows s ON s.follow_user_id=b.user_id AND b.id>s.since_blog_id
        WHERE b.id >= $first_unseeded AND b.title LIKE 'Concurrent post %'$subscribers")
    for attempt in {1..120}; do
        delivered=$("${mysql[@]}" -N "$social_db" -e "SELECT COUNT(*) FROM social_notifications
            WHERE type='special_post' AND $recipients")
        [[ "$delivered" == "$expected" ]] && break
        sleep .5
    done
    echo "Special post deliveries: $delivered/$expected"
    [[ "$delivered" == "$expected" ]]
    for ((viewer=8001; viewer<8001+${SOCIAL_HOT_INBOX_VIEWERS:-1200} && viewer<8009; viewer++)); do
        social_hot_audit_viewer "$viewer" "$@"
    done
}

social_hot_audit_viewer() {
    local viewer=$1
    shift
    "${mysql[@]}" -N "$social_db" -e "SELECT 'feed', b.id FROM social_follows f
        JOIN tb_blog b ON b.user_id=f.follow_user_id WHERE f.user_id=$viewer ORDER BY b.id DESC LIMIT 10;
        SELECT 'messages', id FROM social_notifications WHERE receiver_id=$viewer
        ORDER BY created_at DESC, id DESC LIMIT 20;
        SELECT 'unread', COUNT(*) FROM social_notifications WHERE receiver_id=$viewer AND is_read=0;" |
        python3 scripts/social_hot.py audit-inbox "$viewer" "$@"
}

social_hot_check_messages() {
    # Confirm broker commits independently of the HTTP and database checks.
    local attempt drained=0 lag="$work/social-message-lag.log"
    for attempt in {1..5}; do
        if "$KAFKA_BIN_DIR/kafka-consumer-groups.sh" --bootstrap-server "$KAFKA_BROKERS" \
            --describe --group hmdp-social-messages-v1 > "$lag" 2>&1 &&
            awk '$2=="hmdp.social.messages.v1" && $5+0>0 {total+=$4; if ($6!="0") pending++}
                END {exit !(total>=27 && !pending)}' "$lag"; then
            drained=1
            break
        fi
        sleep 1
    done
    cat "$lag"
    [[ "$drained" == 1 ]]
    # Only these receivers belong to verify_messages. Other checks also write comments.
    "${mysql[@]}" -N "$social_db" -e 'SELECT COUNT(*), SUM(is_read), COUNT(DISTINCT type),
        (SELECT COUNT(*) FROM social_message_outbox) FROM social_notifications WHERE receiver_id BETWEEN 40 AND 80' |
        tee "$work/social-message-audit.tsv"
    [[ $(cat "$work/social-message-audit.tsv") == $'27\t1\t7\t0' ]]
    echo 'PASS Kafka message delivery, 7 types, one read and empty message outbox'
}

# Read one compact set of global counters outside the request path.
social_mysql_sample() {
    [[ "$mysql_profile" == 4g ]] || return 0
    case "$1" in before|periodic|load-end|after) ;; *) return 0 ;; esac
    timeout 5 "${mysql[@]}" -NB -e "SELECT '$1', UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6)), VARIABLE_NAME, VARIABLE_VALUE
        FROM performance_schema.global_status WHERE VARIABLE_NAME IN
        ('Innodb_buffer_pool_pages_dirty','Innodb_buffer_pool_pages_total','Innodb_buffer_pool_reads',
        'Innodb_buffer_pool_wait_free','Innodb_log_waits','Innodb_os_log_written','Innodb_redo_log_current_lsn',
        'Innodb_redo_log_checkpoint_lsn','Innodb_row_lock_time','Innodb_row_lock_waits','Innodb_data_written',
        'Innodb_pages_written','Innodb_data_writes','Innodb_dblwr_pages_written','Binlog_cache_disk_use')
        UNION ALL
        SELECT '$1', UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6)), CONCAT('file_bytes_',SUBSTRING_INDEX(EVENT_NAME,'/',-1)),
            SUM_NUMBER_OF_BYTES_WRITE FROM performance_schema.file_summary_by_event_name
        WHERE EVENT_NAME IN ('wait/io/file/innodb/innodb_data_file','wait/io/file/innodb/innodb_log_file',
        'wait/io/file/sql/binlog')" >> "$work/social-mysql-counters.tsv"
}

social_hot_sample_loop() {
    local sample_wait=
    trap 'if [[ -n "$sample_wait" ]]; then kill "$sample_wait" 2>/dev/null || true; wait "$sample_wait" 2>/dev/null || true; fi; exit 0' TERM
    printf 'unix_time\toutbox\tfanout_pending\tapi_rss_kib\tapi_second_rss_kib\tworker_rss_kib\tredis_memory_bytes\ttrade_kafka_lag\ttrade_outbox\ttrade_pending_age_seconds\n'
    while true; do
        local queues api_rss second_rss worker_rss redis_memory trade_metrics trade_offset
        social_mysql_sample periodic
        queues=$(timeout 5 "${mysql[@]}" -N "$social_db" -e 'SELECT (SELECT COUNT(*) FROM social_blog_outbox),
            (SELECT COUNT(*) FROM social_fanout_shards WHERE due_at IS NOT NULL)') || queues=$'NA\tNA'
        api_rss=$(ps -o rss= -p "$api_pid" | tr -d ' ') || api_rss=NA
        second_rss=NA
        if [[ -n "$second_pid" ]]; then second_rss=$(ps -o rss= -p "$second_pid" | tr -d ' ') || second_rss=NA; fi
        worker_rss=$(ps -o rss= -p "$worker_pid" | tr -d ' ') || worker_rss=NA
        redis_memory=$(timeout 5 "${redis[@]}" INFO memory | awk -F '[:\r]' '$1 == "used_memory" { print $2 }') || redis_memory=NA
        trade_offset=7
        if [[ "$social_rpc" == 1 ]]; then trade_offset=25; fi
        trade_metrics=$(curl -fsS --max-time 3 "http://127.0.0.1:$((port+trade_offset))/metrics" | awk '
            /^hmdp_seckill_kafka_lag\{/ {lag += $2}
            /^hmdp_seckill_queue_size\{queue="outbox"\}/ {outbox=$2}
            /^hmdp_seckill_shard_pending_age_seconds\{/ {if ($2 > oldest) oldest=$2}
            END {printf "%d\t%d\t%.3f", lag, outbox, oldest}') || trade_metrics=$'NA\tNA\tNA'
        printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$(date +%s)" "$queues" "$api_rss" "$second_rss" "$worker_rss" "$redis_memory" "$trade_metrics"
        sleep 30 & sample_wait=$!
        wait "$sample_wait"
        sample_wait=
    done
}

social_hot_legacy_base() {
    "${mysql[@]}" "$social_db" -e 'UPDATE tb_blog SET liked=47 WHERE id=34;'
    curl -fsS -X PUT -H 'Authorization: Bearer stage7-2' "http://$HTTP_ADDR/blog/like/34?liked=true" >/dev/null
    local expected=48 verb
    for verb in PUT DELETE; do
        for attempt in {1..30}; do
            if [[ $("${mysql[@]}" -N "$social_db" -e 'SELECT liked FROM tb_blog WHERE id=34') == "$expected" ]]; then break; fi
            sleep .2
        done
        [[ $("${mysql[@]}" -N "$social_db" -e 'SELECT liked FROM tb_blog WHERE id=34') == "$expected" ]]
        if [[ "$verb" == PUT ]]; then
            curl -fsS -X DELETE -H 'Authorization: Bearer stage7-2' "http://$HTTP_ADDR/blog/like/34" >/dev/null
            expected=47
        fi
    done
    printf 'Legacy display count survived new like and unlike\n' | tee -a "$work/social-faults.log"
}

social_hot_feed_plans() {
    for viewer in 1 2 3; do
        "${mysql[@]}" "$social_db" -e "EXPLAIN ANALYZE SELECT b.id FROM tb_blog AS b
            JOIN social_follows f ON f.follow_user_id=b.user_id AND f.user_id=$viewer
            WHERE b.id < 900000 ORDER BY b.id DESC LIMIT 11;"
        "${mysql[@]}" "$social_db" -e "EXPLAIN ANALYZE SELECT recent.id FROM social_follows AS f
            JOIN LATERAL (SELECT candidate.id FROM tb_blog AS candidate FORCE INDEX (idx_blog_author)
            WHERE candidate.user_id=f.follow_user_id AND candidate.id < 900000 ORDER BY candidate.id DESC LIMIT 11) AS recent ON TRUE
            WHERE f.user_id=$viewer ORDER BY recent.id DESC LIMIT 11;"
    done > "$work/social-feed-plans.txt"
}

social_hot_matrix() {
    local round variant count kind offered buckets cache
    local second_addr="127.0.0.1:$((port+8))"
    local -a targets
    local -a variants=(legacy buckets cache combined)
    local -a steps=(read:200 read:800 write:200 write:800 mixed:400)
    local -a rounds=(1 2 3)
    if [[ ${SOCIAL_HOT_WORKLOAD:-} == sweep ]]; then
        variants=(combined)
        steps=(write:800 write:1600 write:2400 write:3200 write:4800)
        rounds=(1 2)
    fi
    for round in "${rounds[@]}"; do
        count=2
        if [[ "$round" == 1 ]]; then count=1; fi
        for variant in "${variants[@]}"; do
            buckets=false cache=false
            case "$variant" in buckets) buckets=true ;; cache) cache=true ;; combined) buckets=true; cache=true ;; esac
            stop "$second_pid"; second_pid=
            stop "$api_pid"; api_pid=
            export SOCIAL_COUNTER_BUCKETS=$buckets SOCIAL_DETAIL_CACHE=$cache
            start_api
            targets=("$port")
            if [[ "$count" == 2 ]]; then
                if [[ "$social_rpc" == 1 ]]; then
            start_second_social_gateway
        else
            HTTP_ADDR="$second_addr" OBSERVABILITY_ADDR="127.0.0.1:$((port+9))" "$work/api" >"$work/api-second.log" 2>&1 & second_pid=$!
        fi
                wait_ready "$second_addr"
                targets+=("$((port+8))")
            fi
            local spec
            for spec in "${steps[@]}"; do
                kind=${spec%:*}; offered=${spec#*:}
                local label="r${round}-${variant}-${kind}-${offered}"
                social_hot_snapshot "$label-before"
                python3 scripts/social_hot.py load "$offered" "${SOCIAL_HOT_SECONDS:-15}" "$kind" 1 "${targets[@]}" | tee "$work/$label.json"
                social_hot_assert_counters
                social_hot_snapshot "$label-after"
                printf 'Completed %s with %s API\n' "$label" "$count"
            done
        done
    done
}

social_hot_assert_counters() {
    local dirty
    for attempt in {1..60}; do
        dirty=$("${mysql[@]}" -N "$social_db" -e 'SELECT COUNT(*) FROM social_blog_counter_buckets WHERE dirty_since IS NOT NULL')
        if [[ "$dirty" == 0 ]]; then break; fi
        sleep .25
    done
    [[ "$dirty" == 0 ]] || return 1
    local failures
    failures=$("${mysql[@]}" -N "$social_db" -e 'SELECT COUNT(*) FROM tb_blog AS b WHERE b.id <= 33 AND
        (b.liked != (SELECT COUNT(*) FROM social_blog_likes l WHERE l.blog_id = b.id) OR
         b.comments != (SELECT COUNT(*) FROM social_blog_comments c WHERE c.blog_id = b.id AND c.deleted_at IS NULL))')
    [[ "$failures" == 0 ]]
}

social_hot_failures() {
    local blog=0 attempt
    local token='stage7-1'
    "${mysql[@]}" "$social_db" -e 'INSERT IGNORE INTO social_follows (user_id, follow_user_id) SELECT id, 1 FROM tb_user WHERE id BETWEEN 2 AND 4096'
    stop "$worker_pid"; worker_pid=
    stop "$kafka_pid"; kafka_pid=
    blog=$(curl -fsS -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
        --data '{"shopId":1,"title":"Outage test","content":"fixture"}' "http://$HTTP_ADDR/blog" | python3 -c 'import json,sys; print(json.load(sys.stdin)["data"])')
    [[ $("${mysql[@]}" -N "$social_db" -e "SELECT COUNT(*) FROM social_blog_outbox WHERE blog_id=$blog") == 1 ]]
    start_kafka "$work/kafka.properties"
    "${notification_redis[@]}" CLIENT PAUSE 9000 WRITE >/dev/null
    start_worker
    for attempt in {1..100}; do
        if [[ $("${mysql[@]}" -N "$social_db" -e "SELECT COUNT(*) FROM social_fanout_shards WHERE blog_id=$blog AND lease_token IS NOT NULL") -ge 1 ]]; then break; fi
        sleep .05
    done
    [[ $("${mysql[@]}" -N "$social_db" -e "SELECT COUNT(*) FROM social_fanout_shards WHERE blog_id=$blog AND lease_token IS NOT NULL") -ge 1 ]]
    kill -KILL "$worker_pid"; wait "$worker_pid" 2>/dev/null || true; worker_pid=
    start_worker
    for attempt in {1..150}; do
        if [[ $("${mysql[@]}" -N "$social_db" -e "SELECT COUNT(*) FROM social_fanout_shards WHERE blog_id=$blog AND due_at IS NOT NULL") == 0 ]]; then break; fi
        sleep .2
    done
    [[ $("${mysql[@]}" -N "$social_db" -e "SELECT COUNT(*) FROM social_fanout_shards WHERE blog_id=$blog AND due_at IS NOT NULL") == 0 ]]
    [[ $("${mysql[@]}" -N "$social_db" -e "SELECT COUNT(*) FROM social_fanout_shards WHERE blog_id=$blog AND due_at IS NULL AND failed_at IS NULL") -ge 1 ]]
    [[ $("${mysql[@]}" -N "$social_db" -e "SELECT COUNT(*) FROM social_fanout_shards WHERE blog_id=$blog AND failed_at IS NOT NULL") == 0 ]]
    [[ $("${mysql[@]}" -N "$social_db" -e "SELECT COUNT(*) FROM social_blog_outbox WHERE blog_id=$blog") == 0 ]]
    assert_feed_push "$blog" 2 2048 4096
    printf 'Worker and Kafka stopped during publish, worker killed after claiming a fanout task, recovered with no missing samples\n' | tee "$work/social-faults.log"
}

social_hot_cache_failure() {
    "${redis[@]}" DEL 'social:blog:{1}:detail' >/dev/null
    "${redis[@]}" CLIENT PAUSE 1500 ALL >/dev/null
    curl -fsS --max-time 3 "http://$HTTP_ADDR/blog/1" | python3 -c 'import json,sys; assert json.load(sys.stdin)["data"]["id"] == 1'
    printf 'Anonymous detail served from MySQL with Redis unavailable\n' | tee -a "$work/social-faults.log"
}

social_hot_snapshot() {
    social_mysql_sample "$1" || return 1
    "${mysql[@]}" -N "$social_db" -e "SELECT VARIABLE_NAME, VARIABLE_VALUE FROM performance_schema.global_status
        WHERE VARIABLE_NAME IN ('Innodb_row_lock_time','Innodb_row_lock_waits','Innodb_rows_read','Com_select','Com_commit','Threads_connected');
        SELECT d.DIGEST_TEXT, d.COUNT_STAR, d.SUM_ROWS_EXAMINED FROM performance_schema.events_statements_summary_by_digest d
        WHERE d.SCHEMA_NAME=DATABASE() AND (d.DIGEST_TEXT LIKE 'SELECT%' OR d.DIGEST_TEXT='COMMIT');" > "$work/social-mysql-$1.tsv"
    local -a info=(commandstats cpu memory)
    if [[ "$mysql_profile" == 4g ]]; then info+=(persistence); fi
    "${redis[@]}" INFO "${info[@]}" > "$work/social-redis-$1.txt"
    if [[ "$session_mode" == always ]]; then
        "${session_redis[@]}" INFO memory cpu commandstats persistence stats > "$work/social-session-redis-$1.txt"
    fi
    if [[ "$notification_mode" != shared ]]; then
        "${notification_redis[@]}" INFO memory cpu commandstats persistence stats > "$work/social-notification-redis-$1.txt"
    fi
    curl -fsS "http://127.0.0.1:$((port+6))/metrics" > "$work/social-api-$1.prom"
    if [[ -n "$second_pid" ]]; then
        curl -fsS "http://127.0.0.1:$((port+9))/metrics" > "$work/social-api-second-$1.prom"
    fi
    curl -fsS "http://127.0.0.1:$((port+7))/metrics" > "$work/social-worker-$1.prom"
    if [[ "$social_rpc" == 1 ]]; then
        local name offset spec
        for spec in gateway:11 user:10 shop:13 trade:26 trade-worker:25; do
            IFS=: read -r name offset <<< "$spec"
            curl -fsS --max-time 3 "http://127.0.0.1:$((port+offset))/metrics" > "$work/$name-$1.prom"
        done
        if [[ -n "$second_pid" ]]; then
            curl -fsS --max-time 3 "http://127.0.0.1:$((port+12))/metrics" > "$work/gateway-second-$1.prom"
        fi
    fi
}
