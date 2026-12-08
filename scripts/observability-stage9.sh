#!/usr/bin/env bash
# Sourced by the isolated Social fixture when STAGE09_FAULTS=1.
stage09_faults() {
    local holder health_trace
    local output="$work/stage09-faults.tsv"
    printf 'scenario\thttp\tseconds\n' > "$output"
    stage09_probe() {
        local row
        row=$(curl -sS --max-time 8 -o "$work/stage09-probe.json" -w '%{http_code}\t%{time_total}' \
            -H 'Authorization: Bearer stage7-2' "http://$HTTP_ADDR$2")
        printf '%s\t%s\n' "$1" "$row" >> "$output"
        [[ ${row%%$'\t'*} == "$3" ]]
    }
    stage09_probe user-before /user/2 200
    stop "$user_rpc_pid"; user_rpc_pid=
    stage09_probe user-down /user/2 503
    stage09_probe session-while-user-down /user/me 200
    stage09_probe shop-while-user-down /shop-type/list 200
    OBSERVABILITY_ADDR="127.0.0.1:$((port+10))" "$work/user-rpc" -f "$work/user.yaml" >> "$work/user-rpc.log" 2>&1 & user_rpc_pid=$!
    for _ in {1..30}; do if stage09_probe user-recovery /user/2 200; then break; fi; sleep .2; done
    stage09_probe user-restored /user/2 200
    stage09_probe shop-before /shop-type/list 200
    kill -STOP "$etcd_pid"
    local probe_status=0
    stage09_probe paused-etcd /shop-type/list 200 || probe_status=$?
    kill -CONT "$etcd_pid"
    (( probe_status == 0 ))
    stop "$shop_pid"; shop_pid=
    stage09_probe shop-down /shop-type/list 503
    stage09_probe user-while-shop-down /user/2 200
    OBSERVABILITY_ADDR="127.0.0.1:$((port+13))" "$work/shop" -f "$work/shop.yaml" >> "$work/shop.log" 2>&1 & shop_pid=$!
    for _ in {1..40}; do if stage09_probe shop-recovery /shop-type/list 200; then break; fi; sleep .25; done
    stage09_probe shop-restored /shop-type/list 200

    # A held MySQL table consumes the single Shop SQL connection. Other domains keep their own pools.
    "${mysql[@]}" "$MYSQL_DATABASE" -e "INSERT INTO tb_shop (id,name,type_id,images,address,x,y)
        VALUES (991001,'pool fixture 1',1,'','test',0,0), (991002,'pool fixture 2',1,'','test',0,0);"
    "${mysql[@]}" "$MYSQL_DATABASE" -e 'LOCK TABLES tb_shop WRITE; SELECT SLEEP(7);' > "$work/stage09-mysql-lock.log" 2>&1 & holder=$!
    sleep .4
    stage09_probe mysql-held /shop/991001 503 & local first=$!
    sleep .1
    stage09_probe mysql-pool-wait /shop/991002 503
    stage09_probe user-while-shop-pool-full /user/2 200
    wait "$first"
    wait "$holder"
    curl -fsS "http://127.0.0.1:$((port+13))/metrics" > "$work/stage09-shop-pool.prom"
    awk '/^go_sql_wait_count_total/ && $2>0 { ok=1 } END {exit !ok}' "$work/stage09-shop-pool.prom"
    for _ in {1..20}; do if stage09_probe mysql-recovery /shop/991001 200; then break; fi; sleep .25; done
    stage09_probe mysql-restored /shop/991001 200

    if [[ -n ${STAGE09_JAEGER_URL:-} ]]; then
        health_trace=$(openssl rand -hex 16)
        local parent_span
        parent_span=$(openssl rand -hex 8)
        local starts
        starts=$(date -u -d '+3 seconds' +%FT%TZ)
        "$work/api" prepare-seckill -voucher-id "$voucher_id" -stock 1 -starts-at "$starts" -ends-at "$(date -u -d '+10 minutes' +%FT%TZ)"
        while (( $(date +%s) < $(date -d "$starts" +%s) )); do sleep .2; done
        curl -fsS --max-time 5 -X POST -H 'Authorization: Bearer stage7-2' -H "traceparent: 00-$health_trace-$parent_span-01" \
            -D "$work/stage09-trace-headers.txt" "http://$HTTP_ADDR/voucher-order/seckill/$voucher_id" > "$work/stage09-trace-order.json"
        wait_confirmed 1
        for _ in {1..30}; do
            if curl -fsS --max-time 3 "$STAGE09_JAEGER_URL/api/traces/$health_trace" > "$work/stage09-trace.json" && \
                python3 scripts/observability-stage9.py trace "$work/stage09-trace.json" "$work/stage09-trace-headers.txt" > "$work/stage09-trace-audit.txt"; then
                cat "$work/stage09-trace-audit.txt"
                return 0
            fi
            sleep .5
        done
        return 1
    fi
}
