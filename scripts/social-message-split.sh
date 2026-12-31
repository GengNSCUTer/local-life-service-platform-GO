# Sourced only for a disposable stage7 social-hot run.
# off           original shared schema, serial special_post delivery
# split-control Social 030, serial delivery on the same data as split
# split         Social 030, durable message shards on each Social worker
# Select load via SOCIAL_HOT_MESSAGE_PROBE=control|same|cross, or use
# SOCIAL_HOT_WORKLOAD=smoke [HMDP_MESSAGE_FANOUT_RESTART_TEST=1].
configure_message_split() {
    set +x +a
    umask 077
    case "${SOCIAL_HOT_MESSAGE_FANOUT_PACING-off}" in
        off) fanout_pacing_enabled=false ;;
        on)
            [[ "$message_fanout" == split ]] || {
                echo 'SOCIAL_HOT_MESSAGE_FANOUT_PACING=on requires split' >&2
                return 2
            }
            fanout_pacing_enabled=true ;;
        *) echo 'SOCIAL_HOT_MESSAGE_FANOUT_PACING must be off or on' >&2; return 2 ;;
    esac
    if [[ "$mode" != social-hot || ! "$message_fanout" =~ ^(split|split-control)$ ||
          ${SOCIAL_HOT_RPC:-1} != 1 || ${SOCIAL_PROFILE_PROJECTION:-true} != true ||
          ${SOCIAL_PROFILE_CONSUMER:-false} != false || ${SOCIAL_HOT_FAULTS:-0} != 0 ||
          ${STAGE09_FAULTS:-0} != 0 || ${HMDP_MESSAGE_RESTART_TEST:-0} != 0 ||
          ! "$fanout_restart" =~ ^[01]$ ]]; then
        echo 'Use split or split-control with social-hot RPC, static profile projection and no legacy fault tests' >&2
        return 2
    fi
    if [[ "$message_probe" == off ]]; then
        if [[ ${SOCIAL_HOT_WORKLOAD:-} != smoke || ${SOCIAL_HOT_INTEGRATION:-1} != 1 ||
              ${SOCIAL_HOT_APIS:-2} != 2 || -n ${MEDIA_S3_ENDPOINT:-} ]]; then
            echo 'Use a message probe or SOCIAL_HOT_WORKLOAD=smoke with integration, two APIs and no external media' >&2
            return 2
        fi
        export SOCIAL_HOT_INTEGRATION=1
    elif [[ "$fanout_restart" == 1 ]]; then
        echo 'HMDP_MESSAGE_FANOUT_RESTART_TEST=1 requires split smoke' >&2
        return 2
    fi
    : "${ETCD_BIN_DIR:?set ETCD_BIN_DIR to the etcd release directory}"
    export SOCIAL_HOT_RPC=1 SOCIAL_PROFILE_PROJECTION=true SOCIAL_PROFILE_CONSUMER=false
    if [[ "$message_fanout" == split ]]; then fanout_enabled=true; fi
}

create_message_schema() {
    local db=$1 password=$2 migration last=
    # Each account can see just its own schema. Only the fixture administrator
    # runs DDL and seeds with sql_log_bin disabled.
    "${mysql[@]}" <<SQL
CREATE DATABASE $db;
CREATE USER '$db'@'127.0.0.1' IDENTIFIED BY '$password';
GRANT SELECT, INSERT, UPDATE, DELETE ON \`${db//_/\\_}\`.* TO '$db'@'127.0.0.1';
SQL
    for migration in migrations/social/[0-9][0-9][0-9]_*.sql; do
        last=${migration##*/}
        if (( 10#${last:0:3} > 30 )); then break; fi
        "${mysql[@]}" "$db" < "$migration"
        if [[ $last == 030_* ]]; then break; fi
    done
    [[ $last == 030_* ]] || { echo 'Social migration 030 required' >&2; return 1; }
    local -a client=("$MYSQL_BIN_DIR/mysql" --no-defaults --protocol=tcp -h 127.0.0.1 -P "$((port+1))" -u "$db" "$db")
    MYSQL_PWD=$password "${client[@]}" -e 'SELECT 1 FROM social_message_fanout_jobs, social_message_fanout_shards LIMIT 0'
    local visible
    visible=$(MYSQL_PWD=$password "${client[@]}" -N -e "SELECT GROUP_CONCAT(schema_name) FROM information_schema.schemata
        WHERE schema_name IN ('hmdp_stage7','hmdp_stage7_social','hmdp_social')")
    [[ "$visible" == "$db" ]] || { echo 'Expected a Social-only account' >&2; return 1; }
    visible=$(MYSQL_PWD=$MYSQL_PASSWORD "$MYSQL_BIN_DIR/mysql" --no-defaults --protocol=tcp -h 127.0.0.1 -P "$((port+1))" \
        -u "$MYSQL_USER" "$MYSQL_DATABASE" -N -e "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='$db'")
    [[ "$visible" == 0 ]] || { echo 'Unexpected Social privileges on shared account' >&2; return 1; }
}

message_split_integration() {
    local broker= password log="$work/social-fanout-integration.log" test
    local -a required=(TestMessageFanoutMySQL TestMessageFanoutSimulation TestMessageFanoutCachePipeline TestMessageFanoutGroupMySQL)
    if [[ "$fanout_restart" == 1 ]]; then
        [[ "$KAFKA_BROKERS" == "127.0.0.1:$((port+3))" && "$REDIS_ADDR" == "127.0.0.1:$((port+2))" &&
            "$MYSQL_ADDR" == "127.0.0.1:$((port+1))" ]] || return 2
        kill -0 "$kafka_pid" "$mysql_pid" "$redis_pid" || return 2
        broker=$KAFKA_BROKERS
        required+=(TestMessageFanoutRestart)
    fi
    password=$(openssl rand -hex 20)
    create_message_schema hmdp_social "$password"
    MYSQL_DATABASE=hmdp_social MYSQL_USER=hmdp_social MYSQL_PASSWORD="$password" \
        HMDP_MESSAGE_FANOUT_RESTART_TEST="$fanout_restart" HMDP_MESSAGE_RESTART_BROKER="$broker" \
        HMDP_MESSAGE_FANOUT_TEST_DSN="hmdp_social:$password@tcp($MYSQL_ADDR)/hmdp_social?parseTime=true" \
        HMDP_SOCIAL_TEST_REDIS_ADDR="$REDIS_ADDR" HMDP_SOCIAL_TEST_REDIS_PASSWORD="$REDIS_PASSWORD" \
        HMDP_SOCIAL_TEST_REDIS_DB=1 go test -race -count=1 -v ./internal/social -run '^TestMessageFanout' > "$log"
    for test in "${required[@]}"; do
        grep -q "^--- PASS: $test " "$log" || { echo "Missing $test result in $log" >&2; return 1; }
    done
}

check_message_split() {
    local offset expected=$'0\t0\t0\t0\t0' state attempt
    # verify_messages creates exactly one eligible special post. The normal
    # post and the post after unsubscribe must not enqueue a job.
    if [[ "$message_fanout" == split ]]; then expected=$'1\t1\t0\t0\t1'; fi
    for attempt in {1..60}; do
        state=$("${mysql[@]}" -N "$social_db" -e "SELECT
            (SELECT COUNT(*) FROM social_message_fanout_jobs),
            (SELECT COUNT(*) FROM social_message_fanout_shards),
            (SELECT COUNT(*) FROM social_message_fanout_jobs WHERE remaining_shards<>0 OR completed_at IS NULL OR shard_count<>1 OR end_receiver<>40),
            (SELECT COUNT(*) FROM social_message_fanout_shards WHERE due_at IS NOT NULL OR shard<>0 OR last_receiver<>40 OR attempts<>0),
            (SELECT COUNT(*) FROM social_message_fanout_jobs j JOIN social_notifications n USING(event_id,sender_id,target_id)
                WHERE n.type='special_post' AND n.receiver_id=40 AND j.sender_id=80 AND n.is_read=1)")
        [[ "$state" == "$expected" ]] && break
        sleep .25
    done
    printf '%s\n' "$state" | tee "$work/social-message-tasks.tsv"
    [[ "$state" == "$expected" ]]
    for offset in 0 8; do
        trade_request "127.0.0.1:$((port+offset))" GET '/blog/1' invalid-session 401
        trade_request "127.0.0.1:$((port+offset))" GET '/blog/1' stage7-1 200
        python3 -c 'import json,sys; assert json.load(open(sys.argv[1]))["data"]["name"] == "user 101"' "$work/trade-body.json"
    done
    for offset in 6 9; do
        curl -fsS --max-time 3 "http://127.0.0.1:$((port+offset))/metrics" > "$work/social-smoke-$offset.prom"
        check_message_profiles "$work/social-smoke-$offset.prom"
    done
    curl -fsS --max-time 3 "http://127.0.0.1:$((port+7))/metrics" > "$work/social-smoke-worker.prom"
    check_message_worker "$work/social-smoke-worker.prom"
    printf 'PASS %s Social projection, gateway auth, subscription and completed message tasks\n' "$message_fanout"
}

# Mention validation on writes still contacts User. Count only missing
# projected identities when checking display reads on both Social RPCs.
check_message_profiles() {
    grep -Fxq 'hmdp_social_profile_fallback_ids_total 0' "$1"
}

# Every replica must use the reported processing mode. The gauges exist
# only on enabled workers. Collect these checks at both drained boundaries.
check_message_worker() {
    local file=$1 gauge
    grep -q '^hmdp_social_fanout_pending_tasks ' "$file"
    if [[ "$message_fanout" == split ]]; then
        for gauge in pending_jobs pending_shards oldest_seconds; do
            grep -Fxq "hmdp_social_message_fanout_$gauge 0" "$file"
        done
    elif grep -q '^hmdp_social_message_fanout_' "$file"; then
        echo 'Unexpected fanout gauges on a control worker' >&2
        return 1
    fi
}

# Check SQL again after observing committed offsets. Jobs may first appear
# between the initial outbox query and the Kafka snapshot.
message_split_drain() {
    local phase=$1 file="$work/probe-kafka-$1" started elapsed drained=false
    local outbox pending_jobs pending_shards jobs shards state
    local sql='SELECT (SELECT COUNT(*) FROM social_message_outbox),
        (SELECT COUNT(*) FROM social_message_fanout_jobs j WHERE completed_at IS NULL OR remaining_shards<>0
            OR shard_count NOT IN (1,8)
            OR shard_count<>(SELECT COUNT(*) FROM social_message_fanout_shards s WHERE s.event_id=j.event_id)),
        (SELECT COUNT(*) FROM social_message_fanout_shards s LEFT JOIN social_message_fanout_jobs j USING(event_id)
            WHERE j.event_id IS NULL OR s.due_at IS NOT NULL OR s.attempts<>0 OR s.shard>=j.shard_count),
        (SELECT COUNT(*) FROM social_message_fanout_jobs),
        (SELECT COUNT(*) FROM social_message_fanout_shards)'
    started=$(date +%s%3N)
    while true; do
        state=$(timeout 5 "${mysql[@]}" -N "$social_db" -e "$sql")
        read -r outbox pending_jobs pending_shards jobs shards <<< "$state"
        printf '%s\t%s\t%s\n' "$(date +%s)" "$phase" "$outbox" >> "$work/probe-outbox.tsv"
        if [[ "$outbox" == 0 && "$pending_jobs" == 0 && "$pending_shards" == 0 ]] &&
            timeout 15 "$work/message-probe" snapshot "${probe_args[@]}" -workers "$probe_workers" > "$file.owners" 2> "$file.log"; then
            state=$(timeout 5 "${mysql[@]}" -N "$social_db" -e "$sql")
            read -r outbox pending_jobs pending_shards jobs shards <<< "$state"
            if [[ "$outbox" == 0 && "$pending_jobs" == 0 && "$pending_shards" == 0 ]] &&
                [[ ( "$message_fanout" == split && "$phase" == after ) || ( "$jobs" == 0 && "$shards" == 0 ) ]]; then
                drained=true
            fi
        fi
        elapsed=$(( $(date +%s%3N) - started ))
        if (( elapsed < 0 || elapsed > 120000 )); then drained=false; break; fi
        if [[ "$drained" == true ]]; then break; fi
        sleep 1
    done
    if [[ "$phase" == after ]] && ! cmp "$work/probe-kafka-before.owners" "$file.owners"; then drained=false; fi
    printf '{"mode":"%s","wait_ms":%d,"drained":%s,"outbox":%d,"pending_jobs":%d,"pending_shards":%d,"jobs":%d,"shards":%d}\n' \
        "$message_fanout" "$elapsed" "$drained" "$outbox" "$pending_jobs" "$pending_shards" "$jobs" "$shards" \
        > "$work/probe-drain-$phase.json"
    [[ "$drained" == true ]] || { echo "Message tasks or Kafka drain failed ($phase)" >&2; return 1; }
}
