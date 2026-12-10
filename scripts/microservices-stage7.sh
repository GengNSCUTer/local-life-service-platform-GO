#!/usr/bin/env bash
# Sourced by stage7-local.sh with disposable MySQL, Redis and Kafka.
verify_domain_migration() {
    local source_db=$MYSQL_DATABASE port_password=stage07_local_domain
    local domain table other output retry number profile_topic=hmdp.user.profile.v1
    local -A domain_table=([user]=tb_user [shop]=shop_geo_versions [trade]=seckill_stock_buckets [social]=tb_blog)
    local -A domain_key=([user]=id [shop]=type_id [trade]=bucket [social]=id)
    local -a client; local -a worker_env=(MYSQL_DATABASE=hmdp_social MYSQL_USER=hmdp_social MYSQL_PASSWORD="$port_password")
    (
        umask 077
        printf '[client]\nuser=root\nsocket="%s"\n' "$work/mysql.sock" > "$work/domain-client.cnf"
    )
    "${mysql[@]}" "$source_db" <<'SQL'
INSERT INTO tb_user (id, phone, nick_name, icon) VALUES
    (10, '13900000010', '迁移用户', 'old.png'), (11, '13900000011', '读者', '');
ALTER TABLE tb_user AUTO_INCREMENT=500;
INSERT INTO tb_shop_type (id, name) VALUES (4, '咖啡');
INSERT INTO tb_shop (id, name, type_id, images, address, x, y) VALUES (7, '旧门店', 4, '', '街道', 113, 23);
INSERT INTO shop_geo_versions VALUES (4, 19);
ALTER TABLE tb_shop AUTO_INCREMENT=800;
INSERT INTO tb_voucher (id, shop_id, title, type) VALUES (9, 7, '秒杀券', 1);
INSERT INTO seckill_activities (id, total_stock, remaining_stock, starts_at, ends_at, stock_buckets)
    VALUES (9, 6, 5, UTC_TIMESTAMP(), DATE_ADD(UTC_TIMESTAMP(), INTERVAL 1 DAY), 2);
INSERT INTO seckill_stock_buckets VALUES (9, 0, 3, 2), (9, 1, 3, 3);
INSERT INTO voucher_seckill_links VALUES (9);
INSERT INTO voucher_stock_init_tasks (voucher_id, status, attempts) VALUES (9, 'pending', 2);
INSERT INTO seckill_orders (id, voucher_id, user_id, status, created_at, stock_bucket)
    VALUES ('legacy-order', 9, 10, 'confirmed', UTC_TIMESTAMP(), 0);
INSERT INTO seckill_order_claims (voucher_id, user_id, order_id) VALUES (9, 10, 'legacy-order');
INSERT INTO seckill_order_resolutions (order_id, reason, redis_synced) VALUES ('legacy-order', 'fixture', 0);
INSERT INTO tb_blog (id, shop_id, user_id, title, images, content) VALUES (12, 7, 10, '旧帖子', '', '旧内容');
INSERT INTO social_follows VALUES (11, 10);
INSERT INTO social_blog_outbox (blog_id, author_id) VALUES (12, 10);
INSERT INTO social_blog_likes (blog_id, user_id) VALUES (12, 11);
INSERT INTO social_blog_comments (id, blog_id, author_id, content) VALUES (15, 12, 11, '父评论');
INSERT INTO social_blog_comments (id, blog_id, author_id, parent_id, reply_to_comment_id, content)
    VALUES (16, 12, 10, 15, 15, '子评论');
INSERT INTO social_fanout_jobs (blog_id, author_id, created_at) VALUES (12, 10, NOW(3));
INSERT INTO social_fanout_shards (blog_id, shard, last_follower, end_follower) VALUES (12, 0, 5, 20);
UPDATE social_publication_clocks SET revision=8 WHERE shard=10;
ALTER TABLE tb_blog AUTO_INCREMENT=900;
SQL
    "${mysql[@]}" "$source_db" -e "SET FOREIGN_KEY_CHECKS=0;
        INSERT INTO seckill_orders (id,voucher_id,user_id,status,created_at,stock_bucket)
        VALUES ('orphan-order',99999,10,'confirmed',NOW(),0);"
    if output=$(scripts/migrate-domain-mysql.sh "$work/domain-client.cnf" copy orphan_stage07 "$source_db" "$work/orphan-copy" 2>&1); then
        echo 'Migration accepted an orphaned order' >&2; return 1
    fi
    [[ $output == *'seckill_orders.seckill_order_activity'* && ! -e $work/orphan-copy ]]
    "${mysql[@]}" "$source_db" -e "DELETE FROM seckill_orders WHERE id='orphan-order'"
    scripts/migrate-domain-mysql.sh "$work/domain-client.cnf" install empty_stage07
    scripts/migrate-domain-mysql.sh "$work/domain-client.cnf" copy hmdp "$source_db" "$work/domain-copy"
    scripts/migrate-domain-mysql.sh "$work/domain-client.cnf" copy repeat_stage07 "$source_db" "$work/domain-repeat"
    for number in empty_stage07 hmdp repeat_stage07; do
        [[ $("${mysql[@]}" -NBe "SELECT COUNT(*) FROM ${number}_payment.payment_ledger") == 0 ]]
    done
    [[ $(cat "$work/domain-copy/complete") == hmdp ]]
    [[ $(cat "$work/domain-repeat/complete") == repeat_stage07 ]]
    for domain in user shop trade social; do
        table=${domain_table[$domain]}
        "${mysql[@]}" -e "CREATE USER 'hmdp_$domain'@'127.0.0.1' IDENTIFIED BY '$port_password';
            GRANT SELECT, INSERT, UPDATE, DELETE ON \`hmdp\\_$domain\`.* TO 'hmdp_$domain'@'127.0.0.1';"
        client=("$MYSQL_BIN_DIR/mysql" --no-defaults --batch --skip-column-names -h 127.0.0.1 -P "$((port+1))" -u "hmdp_$domain")
        MYSQL_PWD=$port_password "${client[@]}" "hmdp_$domain" -e "START TRANSACTION; SELECT * FROM $table LIMIT 1; UPDATE $table SET ${domain_key[$domain]}=${domain_key[$domain]}; ROLLBACK;" >/dev/null
        for other in user shop trade social; do
            [[ $other == "$domain" ]] && continue
            if output=$(MYSQL_PWD=$port_password "${client[@]}" "hmdp_$domain" -e "SELECT * FROM hmdp_$other.${domain_table[$other]} LIMIT 1" 2>&1); then
                printf '%s read another domain %s\n' "$domain" "$other" >&2; return 1
            fi
            if [[ $output != *'ERROR 1142'* && $output != *'ERROR 1044'* ]]; then
                printf '%s checking %s: %s\n' "$domain" "$other" "$output" >&2
                return 1
            fi
        done
    done
    [[ $("${mysql[@]}" -NBe 'SELECT SUM(b.remaining_stock)=MIN(a.remaining_stock) AND SUM(b.total_stock)=MIN(a.total_stock)
        FROM hmdp_trade.seckill_stock_buckets b JOIN hmdp_trade.seckill_activities a ON a.id=b.voucher_id WHERE a.id=9') == 1 ]]
    printf 'PASS: fresh domain installs, two verified copies, 12 denied cross-domain reads and inventory reconciliation\n'

    "$KAFKA_BIN_DIR/kafka-topics.sh" --bootstrap-server "$KAFKA_BROKERS" --create --topic "$profile_topic" --partitions 3 --replication-factor 1
    "$KAFKA_BIN_DIR/kafka-topics.sh" --bootstrap-server "$KAFKA_BROKERS" --create --topic hmdp.user.profile.dlq.v1 --partitions 3 --replication-factor 1
    "$KAFKA_BIN_DIR/kafka-topics.sh" --bootstrap-server "$KAFKA_BROKERS" --create --topic hmdp.user.profile.lease-test.v1 --partitions 1 --replication-factor 1
    MYSQL_DATABASE=hmdp_user MYSQL_USER=hmdp_user MYSQL_PASSWORD=$port_password HMDP_PROFILE_STAGE07_LEASE=1 \
        go test -count=1 -v ./internal/user -run '^TestStage07RelayLease$'
    go build -o "$work/profile-sync" ./cmd/profile-sync
    go build -o "$work/user-worker" ./app/user/worker
    go build -o "$work/social-worker" ./app/social/worker
    go build -o "$work/user-rpc" ./app/user/rpc
    sed -e "s/127.0.0.1:18081/127.0.0.1:$((port+6))/" -e "s/127.0.0.1:23306/$MYSQL_ADDR/" \
        -e "s/127.0.0.1:26379/$REDIS_ADDR/" -e 's/User: hmdp$/User: hmdp_user/' -e 's/Database: hmdp$/Database: hmdp_user/' \
        app/user/rpc/etc/user.yaml > "$work/user-stage07.yaml"
    printf '\nProfileOutbox: true\n' >> "$work/user-stage07.yaml"
    export HMDP_USER_RPC_CALLER_TOKEN=stage07-local-trusted-caller-token
    env MYSQL_PASSWORD="$port_password" USER_PROFILE_MUTATIONS=true "$work/user-rpc" -f "$work/user-stage07.yaml" > "$work/user-stage07.log" 2>&1 & user_rpc_pid=$!
    for retry in $(seq 1 80); do
        if (true >/dev/tcp/127.0.0.1/"$((port+6))") 2>/dev/null; then break; fi
        kill -0 "$user_rpc_pid"
        sleep .25
    done
    MYSQL_DATABASE=hmdp_user MYSQL_USER=hmdp_user MYSQL_PASSWORD=$port_password HMDP_PROFILE_STAGE07_USER_RPC="127.0.0.1:$((port+6))" \
        go test -count=1 -v ./internal/user -run '^TestStage07LoginAndOutbox$' | tee "$work/user-profile-test.log"

    env "${worker_env[@]}" SOCIAL_PROFILE_CONSUMER=true "$work/social-worker" > "$work/profile-consumer.log" 2>&1 & worker_pid=$!
    wait_ready "$WORKER_HEALTH_ADDR"
    for retry in $(seq 1 20); do
        "$KAFKA_BIN_DIR/kafka-consumer-groups.sh" --bootstrap-server "$KAFKA_BROKERS" --describe \
            --group hmdp-social-user-profiles-v1 --members > "$work/profile-start-members.txt" 2>&1 || true
        if awk '$1 == "hmdp-social-user-profiles-v1" && $NF+0 > 0 { found = 1 } END { exit !found }' "$work/profile-start-members.txt"; then break; fi
        sleep .25
    done
    awk '$1 == "hmdp-social-user-profiles-v1" && $NF+0 > 0 { found = 1 } END { exit !found }' "$work/profile-start-members.txt"
    "$KAFKA_BIN_DIR/kafka-get-offsets.sh" --bootstrap-server "$KAFKA_BROKERS" --topic "$profile_topic" --time earliest | sort > "$work/profile-start-offsets.txt"
    [[ $(wc -l < "$work/profile-start-offsets.txt") == 3 ]]
    MYSQL_DATABASE=hmdp_user MYSQL_USER=hmdp_user MYSQL_PASSWORD=$port_password "$work/profile-sync" export > "$work/profile-before.ndjson"
    env MYSQL_DATABASE=hmdp_user MYSQL_USER=hmdp_user MYSQL_PASSWORD="$port_password" "$work/user-worker" > "$work/profile-relay.log" 2>&1 & benchmark_pid=$!
    for retry in $(seq 1 120); do
        number=$("${mysql[@]}" -NBe 'SELECT COUNT(*) FROM hmdp_social.social_user_profiles WHERE id >= 500')
        [[ $number == 1 ]] && break
        sleep .25
    done
    [[ $number == 1 ]]
    env "${worker_env[@]}" "$work/profile-sync" import < "$work/profile-before.ndjson"
    env "${worker_env[@]}" "$work/profile-sync" check < "$work/profile-before.ndjson"
    "${mysql[@]}" -e "UPDATE hmdp_user.tb_user SET nick_name='实时昵称', icon='new.png', profile_version=2 WHERE id=10"
    env "${worker_env[@]}" HMDP_PROFILE_STAGE07_SOCIAL=1 go test -count=1 -v ./internal/social -run '^TestStage07(WarmInbox|MissingBlogComment|Projection)$' | tee "$work/social-profile-test.log"
    for retry in $(seq 1 60); do
        number=$("${mysql[@]}" -NBe 'SELECT COUNT(*) FROM hmdp_social.social_profile_failures WHERE published_at IS NOT NULL')
        [[ $number == 2 ]] && break
        sleep .25
    done
    [[ $number == 2 ]]
    number=$("${mysql[@]}" -NBe "SELECT id FROM hmdp_social.social_profile_failures WHERE reason='version_conflict'")
    env MYSQL_DATABASE=hmdp_user MYSQL_USER=hmdp_user MYSQL_PASSWORD="$port_password" "$work/profile-sync" export --user-id 10 > "$work/profile-repair.ndjson"
    env "${worker_env[@]}" "$work/profile-sync" review --id "$number" --verify-source --repair --operator fixture --reason 'review conflict' < "$work/profile-repair.ndjson"
    [[ $("${mysql[@]}" -NBe 'SELECT COUNT(*) FROM hmdp_social.social_profile_reviews') == 1 ]]
    env "${worker_env[@]}" "$work/profile-sync" import < "$work/profile-before.ndjson"
    MYSQL_DATABASE=hmdp_user MYSQL_USER=hmdp_user MYSQL_PASSWORD=$port_password "$work/profile-sync" export > "$work/profile-after.ndjson"
    env "${worker_env[@]}" "$work/profile-sync" check < "$work/profile-after.ndjson"
    "${mysql[@]}" -e 'INSERT INTO hmdp_user.tb_user (id,phone,nick_name) VALUES
        (850,"13900000850","conflict"),(852,"13900000852","ahead");
        INSERT INTO hmdp_social.social_user_profiles(id,nick_name,icon,profile_version) VALUES
        (850,"conflict-local","",1),(851,"social-only","",1),(852,"ahead-local","",2)'
    MYSQL_DATABASE=hmdp_user MYSQL_USER=hmdp_user MYSQL_PASSWORD=$port_password "$work/profile-sync" export > "$work/profile-after.ndjson"
    local digest
    digest=$(sha256sum "$work/profile-after.ndjson")
    "${mysql[@]}" -e "DELETE FROM hmdp_social.social_user_profiles WHERE id=11;
        UPDATE hmdp_social.social_user_profiles SET profile_version=1 WHERE id=10"
    env "${worker_env[@]}" "$work/profile-sync" reconcile --snapshot "$work/profile-after.ndjson" \
        --sha256 "${digest%% *}" --snapshot-at "$(date -u +%FT%TZ)" > "$work/reconcile-read.json"
    python3 -c 'import json,sys; r=json.load(sys.stdin); assert r["repaired"] == 0 and all(r[x] == 1 for x in ("missing", "behind", "conflict", "ahead", "socialOnly")), r' < "$work/reconcile-read.json"
    if env "${worker_env[@]}" "$work/profile-sync" reconcile --snapshot "$work/profile-after.ndjson" \
        --sha256 "$(printf '%064d' 0)" --snapshot-at "$(date -u +%FT%TZ)" --repair; then
        printf 'Reconcile accepted a wrong snapshot digest\n' >&2
        return 1
    fi
    for number in 2 0; do
        env "${worker_env[@]}" "$work/profile-sync" reconcile --snapshot "$work/profile-after.ndjson" \
            --sha256 "${digest%% *}" --snapshot-at "$(date -u +%FT%TZ)" --repair > "$work/reconcile-$number.json"
        python3 -c 'import json,sys; assert json.load(sys.stdin)["repaired"] == int(sys.argv[1])' "$number" < "$work/reconcile-$number.json"
    done
    env MYSQL_DATABASE=hmdp_user MYSQL_USER=hmdp_user MYSQL_PASSWORD="$port_password" "$work/profile-sync" export --user-id 850 > "$work/profile-drift.ndjson"
    env "${worker_env[@]}" "$work/profile-sync" review --user-id 850 --repair --operator fixture --reason 'review reconciliation drift' < "$work/profile-drift.ndjson"
    env "${worker_env[@]}" "$work/profile-sync" check < "$work/profile-drift.ndjson"
    [[ $("${mysql[@]}" -NBe 'SELECT COUNT(*) FROM hmdp_social.social_profile_reviews WHERE failure_id IS NULL AND user_id=850 AND prior_version=1') == 1 ]]
    MYSQL_DATABASE=hmdp_user MYSQL_USER=hmdp_user MYSQL_PASSWORD=$port_password HMDP_PROFILE_STAGE07_USER_RPC="127.0.0.1:$((port+6))" \
        go test -count=1 -v ./internal/user -run '^TestStage07ProfileLifecycle$'
    for retry in $(seq 1 120); do
        number=$("${mysql[@]}" -NBe 'SELECT COUNT(*) FROM hmdp_social.social_user_profiles WHERE id=10 AND profile_deleted AND profile_version=4')
        [[ $number == 1 ]] && break
        sleep .25
    done
    [[ $number == 1 ]]
    env "${worker_env[@]}" "$work/profile-sync" import < "$work/profile-before.ndjson"
    [[ $("${mysql[@]}" -NBe 'SELECT COUNT(*) FROM hmdp_social.social_user_profiles WHERE id=10 AND profile_deleted AND profile_version=4') == 1 ]]
    env "${worker_env[@]}" HMDP_PROFILE_STAGE07_SOCIAL=1 go test -count=1 -v ./internal/social -run '^TestStage07DeletedProfile$'
    "$KAFKA_BIN_DIR/kafka-get-offsets.sh" --bootstrap-server "$KAFKA_BROKERS" --topic "$profile_topic" --time latest | sort > "$work/profile-target-offsets.txt"
    for retry in $(seq 1 20); do
        "$KAFKA_BIN_DIR/kafka-consumer-groups.sh" --bootstrap-server "$KAFKA_BROKERS" --describe \
            --group hmdp-social-user-profiles-v1 > "$work/profile-end-group.txt"
        if awk -F: 'NR==FNR {target[$2]=$3; next} {split($0, row, /[[:space:]]+/); if (row[2]=="hmdp.user.profile.v1" && row[4]!="-") offset[row[3]]=row[4]} END { for (p in target) if (offset[p]+0 < target[p]) exit 1 }' \
            "$work/profile-target-offsets.txt" "$work/profile-end-group.txt"; then
            printf 'PASS: User creation and relay, overlap, duplicates, old versions, process replay and local Feed\n'
            return 0
        fi
        sleep .25
    done
    printf 'Social profiles did not reach the recorded Kafka offsets\n' >&2
    return 1
}
