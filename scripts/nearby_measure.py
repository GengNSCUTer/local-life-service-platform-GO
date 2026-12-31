"""Optional catalog_load.py mode for the isolated nearby-vouchers fixture."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import http.client
import json
import math
from pathlib import Path
import re
from threading import Barrier
import time
from urllib.parse import urlencode

if __package__:
    from .nearby_measure_stats import Probe, sql_covered
else:
    from nearby_measure_stats import Probe, sql_covered


def require(condition, message):
    if not condition:
        raise ValueError(message)


def positive(value):
    return type(value) is int and value > 0


def instant(value):
    require(re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d{1,3})?(Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)", value),
            "invalid RFC3339 timestamp")
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def load(args):
    require(len(args.ports) == 1, "one isolated Gateway is required")
    fixture = json.loads(Path(args.nearby_fixture).read_text())
    query = fixture["query"]
    require(positive(query["typeId"]) and instant(query["useFrom"]) < instant(query["useUntil"])
            and "cursor" not in query, "invalid fixture query")
    require(positive(fixture["geoCount"]) and type(fixture["revision"]) is int and fixture["revision"] >= 0,
            "invalid GEO metadata")
    return fixture


def validate(payload, query):
    require(payload["success"] is True, "expected success")
    page = payload["data"]
    items, cursor = page["items"], page["nextCursor"]
    require(isinstance(items, list) and len(items) <= 10 and re.fullmatch("[A-Za-z0-9._-]{0,128}", cursor),
            "invalid page")
    now = datetime.now(timezone.utc)
    start, end = instant(query["useFrom"]), instant(query["useUntil"])
    ids = []
    for store in items:
        d = store["distance"]
        require(positive(store["id"]) and positive(store["typeId"]) and store["typeId"] == query["typeId"]
                and isinstance(store["name"], str) and store["name"].strip()
                and type(d) in (float, int) and 0 <= d <= 3000, "invalid shop")
        if "minPrice" in query or "maxPrice" in query:
            price = store["avgPrice"]
            require(type(price) is int and int(query.get("minPrice", 0)) <= price <= int(query.get("maxPrice", price)),
                    "price outside query")
        vouchers = store["vouchers"]
        require(isinstance(vouchers, list) and vouchers, "missing vouchers")
        offers = []
        for offer in vouchers:
            require(all(positive(offer[k]) for k in ("id", "stockHint", "payValue", "actualValue"))
                    and isinstance(offer["title"], str) and offer["title"].strip()
                    and instant(offer["beginTime"]) <= now < instant(offer["endTime"])
                    and instant(offer["validFrom"]) <= start < end <= instant(offer["validUntil"]),
                    "invalid voucher or time window")
            offers.append(offer["id"])
        require(offers == sorted(set(offers)), "unsorted or repeated voucher")
        ids.append([store["id"], offers])
    return ids, cursor


def fetch(port, path, barrier=None):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    if barrier:
        barrier.wait(timeout=10)
    status, body = 0, b""
    started = time.time_ns()
    start = time.monotonic_ns()
    try:
        connection.request("GET", path)
        response = connection.getresponse()
        status = response.status
        body = response.read()
    except (OSError, http.client.HTTPException):
        status = 0
    finally:
        duration = time.monotonic_ns() - start
        connection.close()
    return dict(startUnixNs=started, latencyNs=duration, status=status), body


def walk(port, fixture):
    query, expected = fixture["query"], fixture["expected"]
    path = "/nearby-vouchers?" + urlencode(query)
    first = deep = previous = None
    seen, shops, offers = set(), set(), set()
    cursor, offset, empty = "", 0, []
    for page in range(1, fixture["geoCount"] + 2):
        url = path + ("&" + urlencode({"cursor": cursor}) if cursor else "")
        sample, body = fetch(port, url)
        require(sample["status"] == 200, f"page {page}: HTTP {sample['status']}")
        data = json.loads(body)
        ids, cursor = validate(data, query)
        require(ids == expected[offset:offset+len(ids)], f"page {page}: unexpected shop or voucher sequence")
        for item, (shop, vouchers) in zip(data["data"]["items"], ids):
            rank = item["distance"], shop
            require((previous is None or previous < rank) and shop not in shops and offers.isdisjoint(vouchers),
                    "invalid global order or repeated IDs")
            previous = rank
            shops.add(shop)
            offers.update(vouchers)
        offset += len(ids)
        target = (page, url, ids, bool(cursor))
        if page == 1:
            first = target
        elif len(ids) == 10:
            deep = target
        if not ids and cursor and offset < len(expected):
            empty.append(page)
        if not cursor:
            require(offset == len(expected), "early cursor termination")
            require(first[2] and deep and empty, "fixture needs a nonempty first page, deep page and resumed empty page")
            print(json.dumps(dict(pages=page, shops=offset, vouchers=len(offers), emptyPagesResumed=empty,
                                  deepPage=deep[0], idDifferences=0)), flush=True)
            return first, deep
        require(cursor not in seen, "cursor repeated")
        seen.add(cursor)
    raise ValueError("cursor scan failed to terminate")


def pagination(args):
    walk(args.ports[0], load(args))


def burst(args, pool, query, target):
    _, path, expected, more = target
    barrier = Barrier(args.clients)
    jobs = [pool.submit(fetch, args.ports[0], path, barrier) for _ in range(args.clients)]
    samples = []
    # Finish all response reads before doing CPU-heavy fixture validation.
    replies = [job.result() for job in jobs]
    for row, body in replies:
        if row["status"] != 200:
            row["error"] = "http" if row["status"] else "transport"
        else:
            try:
                ids, cursor = validate(json.loads(body), query)
                if ids != expected or bool(cursor) != more or (cursor and path.endswith("&cursor=" + cursor)):
                    row["error"] = "pageMismatch"
            except (KeyError, ValueError, TypeError, OverflowError):
                row["error"] = "invalidResponse"
        samples.append(row)
    return samples


def summarize(waves, count):
    calls, rows, rpc, rebuild_us = Counter(), Counter(), Counter(), []
    times, errors, gaps = [], Counter(), []
    for wave in waves:
        sql = Counter()
        for group in wave["sql"]:
            sql[group["query"]] += group["calls"]
            rows[group["query"]] += group["rowsExamined"]
        calls.update(sql)
        delta = {k: v - wave["rpcBefore"][k] for k, v in wave["rpcAfter"].items()}
        rpc.update(delta)
        for row in wave["requests"]:
            if "error" in row:
                errors[row["error"]] += 1
            else:
                times.append(row["latencyNs"])
        # Missing history, overwritten markers and incomplete metrics are
        # measurement failures. Never substitute predicted row/call counts.
        if not (len(wave["requests"]) <= delta["shop"] <= 3*len(wave["requests"])
                and len(wave["requests"]) <= delta["trade"] <= delta["shop"]
                and sql_covered(wave, delta)
                and wave["geoCount"] == count):
            gaps.append(wave["burst"])
        rebuild_us.extend(c["durationUs"] for c in wave["slowCommands"] if c["finishGeoBuild"])
    times.sort()
    return dict(attempted=len(times)+sum(errors.values()), ok=len(times), errors=dict(errors),
                p99Ms=times[math.ceil(.99*len(times))-1]/1e6 if times else None,
                rpc=dict(rpc), sqlCalls=dict(calls), sqlRowsExamined=dict(rows),
                totalRowsExamined=sum(rows.values()) if not gaps else None, incompleteBursts=gaps,
                slowThresholdUs=waves[0]["slowThresholdUs"], slowCommands=sum(len(w["slowCommands"]) for w in waves),
                slowRebuilds=len(rebuild_us), maxSlowRebuildUs=max(rebuild_us, default=None))


def run(args, rounds, scenarios, bursts):
    fixture = load(args)
    require(args.output_dir and bursts > 0, "provide --output-dir and positive --bursts")
    root = Path(args.output_dir)
    root.mkdir(parents=True, exist_ok=True)
    probe = Probe(args, fixture)
    failed = False
    with ThreadPoolExecutor(max_workers=args.clients) as pool:
        for number in range(1, rounds+1):
            first, deep = walk(args.ports[0], fixture)
            for scenario in scenarios:
                target = deep if scenario == "deep" else first
                waves = []
                with (root / f"{args.mode}-{number}-{scenario}.jsonl").open("x") as out:
                    for i in range(1, bursts+1):
                        probe.begin(scenario == "expired")
                        samples = burst(args, pool, fixture["query"], target)
                        wave = dict(round=number, scenario=scenario, burst=i, page=target[0],
                                    requests=samples, **probe.end())
                        print(json.dumps(wave), file=out, flush=True)
                        waves.append(wave)
                summary = summarize(waves, fixture["geoCount"])
                print(json.dumps(dict(round=number, scenario=scenario, page=target[0], **summary)), flush=True)
                failed |= bool(summary["incompleteBursts"] or summary["errors"])
    if failed:
        raise SystemExit("nearby request errors or incomplete sampling")


def geo_burst(args):
    run(args, 1, ("expired",), 1)


def measure(args):
    require(args.clients * args.bursts >= 100, "at least 100 requests per nearby scenario and round")
    run(args, 3, ("hit", "expired", "deep"), args.bursts)
