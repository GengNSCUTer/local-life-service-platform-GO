#!/usr/bin/env bash
# Sourced by stage7-local.sh after the isolated API and Worker are ready.
run_social_capacity() {
    local followers=${SOCIAL_TEST_FOLLOWERS:-100000} results="$work/social-results.json"
    [[ "$followers" =~ ^[1-9][0-9]{0,6}$ && "$followers" -le 1000000 ]]
    local threshold=${SOCIAL_PULL_MIN_FOLLOWERS:-10000} mismatched
    [[ "$threshold" =~ ^[0-9]+$ && ${#threshold} -le 9 ]]
    python3 scripts/social_capacity.py seed "$followers" | "${mysql[@]}" "$MYSQL_DATABASE" > "$work/social-seed.log"
    local rows
    rows=$("${mysql[@]}" -N "$MYSQL_DATABASE" -e 'SELECT COUNT(*) FROM social_follows WHERE follow_user_id = 2')
    [[ "$rows" == "$followers" ]]
    if (( 10#$threshold > 0 )); then
        "${mysql[@]}" -N "$MYSQL_DATABASE" -e "EXPLAIN ANALYZE SELECT EXISTS (SELECT 1
            FROM social_follows FORCE INDEX (idx_followers) WHERE follow_user_id = 2 ORDER BY user_id LIMIT 1 OFFSET $((10#$threshold-1)))" \
            | tee "$work/social-mode-plan.txt"
    fi
    for id in 1 2 3 7 101 "$((followers+100))"; do
        "${redis[@]}" HSET "login:token:social-$id" id "$id" >/dev/null
    done
    local before after started=$SECONDS
    before=$(social_zadds)
    python3 scripts/social_capacity.py measure "$followers" "$port" | tee "$results" & benchmark_pid=$!
    while kill -0 "$benchmark_pid" 2>/dev/null; do
        "$KAFKA_BIN_DIR/kafka-consumer-groups.sh" --bootstrap-server "$KAFKA_BROKERS" \
            --describe --group hmdp-social-notifications-v1 >> "$work/social-lag.log" 2>&1 || true
        for attempt in {1..20}; do
            if ! kill -0 "$benchmark_pid" 2>/dev/null; then break; fi
            sleep .25
        done
    done
    wait "$benchmark_pid"
    benchmark_pid=
    after=$(social_zadds)
    printf 'Redis ZADD delta during Feed reads: %s\n' "$((after-before))" | tee "$work/social-redis.txt"
    "$KAFKA_BIN_DIR/kafka-consumer-groups.sh" --bootstrap-server "$KAFKA_BROKERS" \
        --describe --group hmdp-social-notifications-v1 | tee "$work/social-lag-final.log"
    awk '$2 == "hmdp.social.blog-published.v1" && $5 ~ /^[0-9]+$/ && $5 > 0 {
        seen++; if ($6 != "0") failed=1
    } END {exit !(seen && !failed)}' "$work/social-lag-final.log"
    local outbox
    outbox=$("${mysql[@]}" -N "$MYSQL_DATABASE" -e 'SELECT COUNT(*) FROM social_blog_outbox')
    [[ "$outbox" == 0 ]]
    # The measurement unsubscribes one follower after publishing. Check against the seeded counts.
    mismatched=$("${mysql[@]}" -N "$MYSQL_DATABASE" -e "SELECT COUNT(*) FROM tb_blog b
        WHERE b.notification_mode <> ($threshold > 0 AND (CASE b.user_id WHEN 7 THEN 2 ELSE $followers END) >= $threshold)")
    [[ "$mismatched" == 0 ]]
    local pending deadline=$((SECONDS+600))
    while :; do
        pending=$("${mysql[@]}" -N "$MYSQL_DATABASE" -e 'SELECT COUNT(*) FROM social_fanout_shards WHERE due_at IS NOT NULL')
        if [[ "$pending" == 0 ]] || (( SECONDS >= deadline )); then break; fi
        sleep 1
    done
    printf 'Pending durable fanout tasks: %s\n' "$pending" | tee "$work/social-task-pending.txt"
    [[ "$pending" == 0 ]]
    [[ $("${mysql[@]}" -N "$MYSQL_DATABASE" -e 'SELECT COUNT(*) FROM social_fanout_shards WHERE failed_at IS NOT NULL') == 0 ]]
    after=$(social_zadds)
    printf 'Redis ZADD delta after fanout drain: %s. Drain observed at %ss after workload start.\n' \
        "$((after-before))" "$((SECONDS-started))" | tee "$work/social-drain.txt"
    "${mysql[@]}" -N "$MYSQL_DATABASE" -e 'SELECT blog_id, COUNT(*) AS shards FROM social_fanout_shards GROUP BY blog_id' \
        | tee "$work/social-shards.txt"
    local blog author viewer tail=$((followers+100))
    while read -r blog author; do
        viewer=$tail
        if [[ "$author" == 7 ]]; then viewer=1; fi
        # Viewer 101 unfollows author 2 at the end of the workload.
        if [[ "$viewer" == 101 && "$author" == 2 ]]; then continue; fi
        assert_feed_push "$blog" "$viewer"
    done < <("${mysql[@]}" -N "$MYSQL_DATABASE" -e 'SELECT id,user_id FROM (
        SELECT id,user_id,ROW_NUMBER() OVER (PARTITION BY user_id=7 ORDER BY id DESC) AS pos
        FROM tb_blog WHERE notification_mode=0) recent WHERE pos<=64')
}

social_zadds() {
    "${redis[@]}" INFO commandstats | awk -F'[,=]' '/^cmdstat_zadd:/ {calls=$2} END {print calls+0}'
}
