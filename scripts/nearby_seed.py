"""Generate the TEST-006 SQL, V2 stock and independent full-scan oracle."""
import json
import math
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys


def insert(file, table, rows):
    # All values are generated below. No external text is interpolated into SQL.
    file.write(f"INSERT INTO {table} VALUES\n" + ",\n".join(rows) + ";\n")


def hset(file, *args):
    fields = ["HSET", *map(str, args)]
    file.write(f"*{len(fields)}\r\n")
    for value in fields:
        file.write(f"${len(value)}\r\n{value}\r\n")


def timestamp(value):
    return value.strftime("%Y-%m-%d %H:%M:%S")


def generate(work, run_id, day):
    private = work / "private"
    start = day + timedelta(days=3)
    end = start + timedelta(hours=1)
    query = dict(typeId=1, x="0", y="0", minPrice=10, maxPrice=100,
                 useFrom=start.strftime("%Y-%m-%dT%H:%M:%SZ"), useUntil=end.strftime("%Y-%m-%dT%H:%M:%SZ"))
    # Distances are specified in millimeters along the equator. On this ray
    # arc length gives longitude directly, without the service's GEO ranker.
    shops = {}
    prices = {}
    offers = defaultdict(list)
    cases = Counter()
    boundary = {9: 2400, 9998: 2999999, 9999: 3000000, 10000: 3000001}
    for rank in range(1, 10001):
        sid = 1 + (rank * 7919) % 10000
        shops[rank] = sid, boundary.get(rank, rank * 300)
        prices[sid] = 10 + rank % 91

    # The second page scans 150 candidates and finds no matching shop.
    excluded = [*range(11, 26), *range(100, 941, 10)]
    reasons = ("cheap", "expensive", "unknown", "sold", "late", "short",
               "future", "ended", "inactive", "disabled")
    special = {slot: reasons[i % len(reasons)] for i, slot in enumerate(excluded)}
    merchants, vouchers, activities, links, tasks, rules = [], [], [], [], [], []
    with (private / "stock.resp").open("w", newline="") as stock:
        for slot in range(1, 1002):
            rank = {2: 9, 999: 9998, 1000: 9999, 1001: 10000}.get(slot, slot * 10 - 2)
            sid, mm = shops[rank]
            reason = special.get(slot, "outside" if mm > 3000000 else "available")
            cases[reason] += 1
            price = {"cheap": 9, "expensive": 101, "unknown": None}.get(reason, prices[sid])
            prices[sid] = price
            active = int(reason != "inactive")
            status = 2 if reason == "disabled" else 1
            remaining = 0 if reason == "sold" else 2
            begin = day + timedelta(days=1 if reason == "future" else -2)
            finish = day + timedelta(days=-1 if reason == "ended" else 2)
            valid_from = start + timedelta(seconds=int(reason == "late"))
            valid_until = end - timedelta(seconds=int(reason == "short"))
            merchants.append(f"({sid},{sid + 10000},{active})")
            # Deliberately insert multiple vouchers in descending order.
            for index in reversed(range(2 if slot % 17 == 1 else 1)):
                vid = 100000 + slot * 2 + index
                route = vid % 16 + 1
                vouchers.append(f"({vid},{sid},'Offer {vid}',1,{status},500,900)")
                activities.append(f"({vid},2,{remaining},'{timestamp(begin)}','{timestamp(finish)}',{route})")
                links.append(f"({vid})")
                tasks.append(f"({vid},'ready',NULL)")
                rules.append(f"({vid},{sid},'{timestamp(valid_from)}','{timestamp(valid_until)}')")
                key = f"seckill:{{orders:v2:{route:02d}}}:activity:{vid}"
                hset(stock, key, "stock", remaining, "starts_at", int(begin.timestamp()) * 1000,
                     "ends_at", int(finish.timestamp()) * 1000)
                if not remaining:
                    hset(stock, key + ":buyers", 1, "reserved-1", 2, "reserved-2")
                if active and status == 1 and remaining and begin <= day < finish and valid_from <= start and valid_until >= end:
                    offers[sid].append(vid)

    with (private / "shop.sql").open("w") as sql:
        insert(sql, "tb_shop_type(id,name)", ["(1,'Nearby')"])
        rows = []
        for sid, mm in shops.values():
            x = math.degrees(mm / 1000 / 6372797.560856)
            price = prices[sid] if prices[sid] is not None else "NULL"
            rows.append(f"({sid},'Shop {sid}',1,'','Local',{x:.17g},0,{price})")
        insert(sql, "tb_shop(id,name,type_id,images,address,x,y,avg_price)", rows)
    with (private / "trade.sql").open("w") as sql:
        insert(sql, "merchant_shops(shop_id,owner_id,active)", merchants)
        insert(sql, "tb_voucher(id,shop_id,title,type,status,pay_value,actual_value)", vouchers)
        insert(sql, "seckill_activities(id,total_stock,remaining_stock,starts_at,ends_at,redis_shard)", activities)
        insert(sql, "voucher_seckill_links(voucher_id)", links)
        insert(sql, "voucher_stock_init_tasks(voucher_id,status,due_at)", tasks)
        insert(sql, "voucher_redemption_rules(voucher_id,shop_id,valid_from,valid_until)", rules)

    expected = []
    for sid, mm in sorted(shops.values(), key=lambda p: (p[1], p[0])):
        price = prices[sid]
        if mm <= 3000000 and price is not None and query["minPrice"] <= price <= query["maxPrice"] and sid in offers:
            expected.append([sid, sorted(offers[sid])])
    if len(expected) != 900 or len(prices) != 10000 or expected[-1][0] != shops[9999][0]:
        raise ValueError("unexpected nearby fixture cardinality or boundary")
    fixture = dict(query=query, expected=expected, revision=0, geoCount=len(shops), redisRunId=run_id,
                   anchorUTC=day.date().isoformat(), cases=cases, voucherCount=len(vouchers),
                   distanceMm={sid: mm for sid, mm in shops.values() if sid in offers})
    (work / "nearby.json").write_text(json.dumps(fixture) + "\n")


if __name__ == "__main__":
    generate(Path(sys.argv[1]), sys.argv[2], datetime.strptime(sys.argv[3], "%Y-%m-%d").replace(tzinfo=timezone.utc))
