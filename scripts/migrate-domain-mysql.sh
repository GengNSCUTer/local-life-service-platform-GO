#!/usr/bin/env bash
# Uses a MySQL client option file for the migration account. Keep writers stopped during copy.
set -euo pipefail
export LC_ALL=C
umask 077

usage() {
    printf '%s\n' 'usage: migrate-domain-mysql.sh CLIENT_CNF install TARGET_PREFIX' \
        '       migrate-domain-mysql.sh CLIENT_CNF copy TARGET_PREFIX SOURCE_DB BACKUP_DIR' >&2
    exit 2
}
[[ $# == 3 || $# == 5 ]] || usage
options=$(realpath -- "$1") mode=$2 prefix=$3
[[ -r $options && $prefix =~ ^[a-z][a-z0-9_]{0,39}$ ]] || usage
[[ ( $mode == install && $# == 3 ) || ( $mode == copy && $# == 5 ) ]] || usage
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
mysql=("${MYSQL_BIN_DIR:+$MYSQL_BIN_DIR/}mysql" --defaults-file="$options" --batch --skip-column-names)
dump=("${MYSQL_BIN_DIR:+$MYSQL_BIN_DIR/}mysqldump" --defaults-file="$options" --single-transaction
    --set-gtid-purged=OFF --no-tablespaces --default-character-set=utf8mb4)
domains=(user shop trade social payment)
declare -A tables=(
    [user]='tb_user'
    [shop]='shop_geo_versions tb_shop tb_shop_type'
    [trade]='seckill_activities seckill_dead_letters seckill_inventory_audits seckill_order_claims seckill_order_resolutions seckill_orders seckill_redis_transfers seckill_redis_transfers_archive seckill_repair_attempts seckill_reservation_anomalies seckill_stock_buckets tb_voucher voucher_create_requests voucher_seckill_links voucher_stock_init_tasks'
    [payment]=''
    [social]='social_author_revisions social_blog_comments social_blog_counter_buckets social_blog_likes social_blog_outbox social_fanout_jobs social_fanout_shards social_fanout_tasks social_feed_seen social_follow_versions social_follows social_message_outbox social_notifications social_publication_clocks social_special_follows tb_blog'
)

fail() { printf '%s\n' "$*" >&2; exit 1; }

apply_migrations() {
    local domain=$1 target=$2 phase=$3 file name
    for file in "$root"/migrations/"$domain"/*.sql; do
        name=${file##*/}
        # 029 is shared with the source schema and must precede the row copy.
        if [[ ${name:0:3} < 025 || $name == 029_social_messages.sql ]]; then
            if [[ $phase == extensions ]]; then continue; fi
        elif [[ $phase == base ]]; then
            continue
        fi
        "${mysql[@]}" "$target" < "$file" >/dev/null
    done
}

list_tables() {
    "${mysql[@]}" -e "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA='$1' AND TABLE_TYPE='BASE TABLE' ORDER BY BINARY TABLE_NAME"
}

list_constraints() {
    "${mysql[@]}" -e "SELECT r.TABLE_NAME, r.CONSTRAINT_NAME, k.ORDINAL_POSITION, k.COLUMN_NAME,
        r.REFERENCED_TABLE_NAME, k.REFERENCED_COLUMN_NAME, r.UPDATE_RULE, r.DELETE_RULE,
        k.REFERENCED_TABLE_SCHEMA = r.CONSTRAINT_SCHEMA
        FROM information_schema.REFERENTIAL_CONSTRAINTS r JOIN information_schema.KEY_COLUMN_USAGE k
          ON k.CONSTRAINT_SCHEMA = r.CONSTRAINT_SCHEMA AND k.TABLE_NAME = r.TABLE_NAME
          AND k.CONSTRAINT_NAME = r.CONSTRAINT_NAME
        WHERE r.CONSTRAINT_SCHEMA='$1' ORDER BY BINARY r.TABLE_NAME, BINARY r.CONSTRAINT_NAME, k.ORDINAL_POSITION"
}

# Re-enabling FOREIGN_KEY_CHECKS only affects subsequent writes. Check the existing
# rows before importing with checks disabled, including self-referencing comments.
check_source_integrity() {
    local source=$1 unsupported references orphan_checks orphans
    unsupported=$("${mysql[@]}" -e "SELECT TABLE_NAME FROM information_schema.TABLES
        WHERE TABLE_SCHEMA='$source' AND (TABLE_TYPE <> 'BASE TABLE' OR ENGINE <> 'InnoDB')
        UNION ALL SELECT TRIGGER_NAME FROM information_schema.TRIGGERS WHERE TRIGGER_SCHEMA='$source'
        UNION ALL SELECT ROUTINE_NAME FROM information_schema.ROUTINES WHERE ROUTINE_SCHEMA='$source'
        UNION ALL SELECT EVENT_NAME FROM information_schema.EVENTS WHERE EVENT_SCHEMA='$source'")
    [[ -z $unsupported ]] || fail "Unsupported source database objects: $unsupported"
    references=$("${mysql[@]}" -e "SELECT CONSTRAINT_NAME FROM information_schema.KEY_COLUMN_USAGE
        WHERE TABLE_SCHEMA='$source' AND REFERENCED_TABLE_SCHEMA <> '$source'")
    [[ -z $references ]] || fail "Cross-schema foreign keys in source database: $references"
    orphan_checks=$("${mysql[@]}" --raw -e "SET SESSION group_concat_max_len=65536;
        SELECT CONCAT('SELECT ', QUOTE(CONCAT(TABLE_NAME, '.', CONSTRAINT_NAME)),
          ' WHERE EXISTS (SELECT 1 FROM ', sys.quote_identifier(TABLE_NAME), ' AS child WHERE ',
          GROUP_CONCAT(CONCAT('child.', sys.quote_identifier(COLUMN_NAME), ' IS NOT NULL')
            ORDER BY ORDINAL_POSITION SEPARATOR ' AND '),
          ' AND NOT EXISTS (SELECT 1 FROM ', sys.quote_identifier(REFERENCED_TABLE_NAME), ' AS parent WHERE ',
          GROUP_CONCAT(CONCAT('parent.', sys.quote_identifier(REFERENCED_COLUMN_NAME),
            '=child.', sys.quote_identifier(COLUMN_NAME)) ORDER BY ORDINAL_POSITION SEPARATOR ' AND '), '));')
        FROM information_schema.KEY_COLUMN_USAGE
        WHERE TABLE_SCHEMA='$source' AND REFERENCED_TABLE_NAME IS NOT NULL
        GROUP BY TABLE_NAME, CONSTRAINT_NAME, REFERENCED_TABLE_NAME")
    orphans=$("${mysql[@]}" "$source" <<< "$orphan_checks")
    [[ -z $orphans ]] || fail "Orphaned source rows violate foreign keys: $orphans"
}

export_rows() {
    "${dump[@]}" --no-create-info --skip-triggers --compact --hex-blob --complete-insert --order-by-primary "$@"
}

for domain in "${domains[@]}"; do
    present=$("${mysql[@]}" -e "SELECT SCHEMA_NAME FROM information_schema.SCHEMATA WHERE SCHEMA_NAME='${prefix}_$domain'")
    [[ -z $present ]] || fail "Target schema ${prefix}_$domain already exists. Choose a fresh prefix."
done

charset=utf8mb4 collation=utf8mb4_0900_ai_ci
if [[ $mode == copy ]]; then
    source_db=$4 backup=$5
    [[ $source_db =~ ^[a-z][a-z0-9_]{0,63}$ ]] || usage
    expected=$(for domain in "${domains[@]}"; do tr ' ' '\n' <<< "${tables[$domain]}"; done | sed '/^$/d' | sort)
    actual=$(list_tables "$source_db")
    diff -u <(printf '%s\n' "$expected") <(printf '%s\n' "$actual") || fail "Source table ownership differs from the migration manifest."
    check_source_integrity "$source_db"
    defaults=$("${mysql[@]}" -e "SELECT DEFAULT_CHARACTER_SET_NAME, DEFAULT_COLLATION_NAME FROM information_schema.SCHEMATA WHERE SCHEMA_NAME='$source_db'")
    read -r charset collation <<< "$defaults"
    [[ $charset =~ ^[a-zA-Z0-9_]+$ && $collation =~ ^[a-zA-Z0-9_]+$ ]] || fail 'Invalid source character set or collation.'
    mkdir -m 700 -- "$backup"
    "${dump[@]}" --hex-blob --databases "$source_db" > "$backup/source.sql"
    list_constraints "$source_db" > "$backup/source-fk.tsv"
fi

for domain in "${domains[@]}"; do
    target=${prefix}_$domain
    "${mysql[@]}" -e "CREATE DATABASE \`$target\` DEFAULT CHARACTER SET $charset COLLATE $collation"
    if [[ $mode == install || -z ${tables[$domain]} ]]; then
        apply_migrations "$domain" "$target" all
        printf 'Installed %s\n' "$target"
        continue
    fi

    apply_migrations "$domain" "$target" base
    read -ra owned <<< "${tables[$domain]}"
    export_rows "$source_db" "${owned[@]}" > "$backup/$domain.sql"
    {
        printf '%s\n' 'SET NAMES utf8mb4;' "SET TIME_ZONE='+00:00';" 'SET SQL_MODE="NO_AUTO_VALUE_ON_ZERO";' \
            'SET FOREIGN_KEY_CHECKS=0;' 'START TRANSACTION;'
        if [[ $domain == social ]]; then printf '%s\n' 'DELETE FROM social_publication_clocks;'; fi
        cat "$backup/$domain.sql"
        printf '%s\n' 'COMMIT;' 'SET FOREIGN_KEY_CHECKS=1;'
    } | "${mysql[@]}" "$target"

    counters=$("${mysql[@]}" -e "SET SESSION information_schema_stats_expiry=0;
        SELECT TABLE_NAME, AUTO_INCREMENT FROM information_schema.TABLES
        WHERE TABLE_SCHEMA='$source_db' AND AUTO_INCREMENT IS NOT NULL ORDER BY BINARY TABLE_NAME")
    for table in "${owned[@]}"; do
        next=$(awk -v table="$table" '$1 == table {print $2}' <<< "$counters")
        if [[ -n $next ]]; then
            [[ $next =~ ^[0-9]+$ ]]
            "${mysql[@]}" "$target" -e "ALTER TABLE \`$table\` AUTO_INCREMENT = $next"
        fi
        before=$("${mysql[@]}" "$source_db" -e "SELECT COUNT(*) FROM \`$table\`")
        after=$("${mysql[@]}" "$target" -e "SELECT COUNT(*) FROM \`$table\`")
        [[ $before == "$after" ]] || fail "Row count differs for $target.$table."
        printf '%s\t%s\t%s\n' "$domain" "$table" "$after" >> "$backup/counts.tsv"
    done
    # The dump uses stable PK order and explicit columns. Compare every row, not only counts.
    export_rows "$target" "${owned[@]}" > "$backup/$domain.verify.sql"
    cmp "$backup/$domain.sql" "$backup/$domain.verify.sql"
    rm -- "$backup/$domain.verify.sql"
    target_counters=$("${mysql[@]}" -e "SET SESSION information_schema_stats_expiry=0;
        SELECT TABLE_NAME, AUTO_INCREMENT FROM information_schema.TABLES
        WHERE TABLE_SCHEMA='$target' AND AUTO_INCREMENT IS NOT NULL ORDER BY BINARY TABLE_NAME")
    printf '%s\n' "$target_counters" > "$backup/$domain-auto-increment.tsv"
    printf '%s\n' "$counters" | awk -v tables="${tables[$domain]}" 'BEGIN {n = split(tables, names); for (i=1; i<=n; i++) owned[names[i]] = 1} $1 in owned' > "$backup/$domain-source-auto-increment.tsv"
    # Empty output is possible for a domain without AUTO_INCREMENT columns.
    diff -u "$backup/$domain-source-auto-increment.tsv" <(printf '%s\n' "$target_counters" | sed '/^$/d')
    list_constraints "$target" > "$backup/$domain-fk.tsv"
    awk -v tables="${tables[$domain]}" 'BEGIN {n = split(tables, names); for (i=1; i<=n; i++) owned[names[i]] = 1} $1 in owned' \
        "$backup/source-fk.tsv" > "$backup/$domain-source-fk.tsv"
    diff -u "$backup/$domain-source-fk.tsv" "$backup/$domain-fk.tsv"
    apply_migrations "$domain" "$target" extensions
    printf 'Copied and verified %s\n' "$target"
done

if [[ $mode == copy ]]; then
    printf '%s\n' "$prefix" > "$backup/complete"
fi
