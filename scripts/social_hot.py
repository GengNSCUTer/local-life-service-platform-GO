"""Fixed-rate, isolated social workload and compatibility checks."""
import concurrent.futures as cf
import http.client
import json
import math
import os
import random
import sys
import threading
import time
from collections import defaultdict


INBOX_VIEWER_START = 8001
INBOX_READ_COUNTS = (10, 100, 500, 2000)
INBOX_AUTHOR_START = 2300


def seed(blogs, comments):
    from catalog_seed import insert

    print("SET SESSION sql_log_bin = 0;")
    print("START TRANSACTION;")
    print("INSERT INTO tb_shop_type (id,name) VALUES (1,'Food');")
    print("INSERT INTO tb_shop (id,name,type_id,images,address,x,y) VALUES (1,'Fixture',1,'','address',0,0);")
    insert("tb_user", "id,phone,nick_name", (f"({i},'199{i:08d}','user {i}')" for i in range(1, 12001)))
    insert("tb_blog", "id,shop_id,user_id,title,images,content",
           (f"({i},1,{i % 2001 + 100},'Post {i}','','fixture')" for i in range(1, blogs + 1)))
    insert("social_blog_comments", "id,blog_id,author_id,parent_id,content",
           (f"({i},1,1,{1 if 1 < i <= min(10001, comments) else 'NULL'},'fixture')" for i in range(1, comments + 1)))
    print(f"UPDATE tb_blog SET comments={comments} WHERE id=1;")
    insert("social_follows", "user_id,follow_user_id", (f"({viewer},{i + 100})" for viewer, count in ((1, 10), (2, 500), (3, 2000), (5, 100)) for i in range(count)))
    print("COMMIT;")


def seed_sparse_feed():
    from catalog_seed import insert

    print("START TRANSACTION;")
    for author in range(2200, 2210):
        print(f"UPDATE tb_blog SET user_id={author} WHERE id BETWEEN {(author-2200)*15+10} AND {(author-2200)*15+24};")
    insert("social_follows", "user_id,follow_user_id", (f"({viewer},{i + 2200})" for viewer, count in ((6, 10), (7, 100), (8, 500), (9, 2000)) for i in range(count)))
    print("COMMIT;")


def seed_clock_authors():
    from catalog_seed import insert

    insert("social_follows", "user_id,follow_user_id", (f"(11900,{author})" for author in range(1, 513)))


def seed_inbox(viewers):
    from catalog_seed import insert

    assert 1 <= viewers <= 4000
    print("SET SESSION sql_log_bin = 0;")
    print("START TRANSACTION;")
    insert("social_follows", "user_id,follow_user_id", (
        f"({INBOX_VIEWER_START + i},{author})"
        for i in range(viewers)
        for author in (INBOX_AUTHOR_START + i % 48, INBOX_AUTHOR_START + 48 + i % 4,
                       *range(5000, 4998 + INBOX_READ_COUNTS[i % 4]))))
    insert("tb_blog", "shop_id,user_id,title,images,content", (
        f"(1,{author},'Recent post','','fixture')"
        for _ in range(3) for author in (*range(INBOX_AUTHOR_START, INBOX_AUTHOR_START + 52), *range(5000, 6998))))
    head_posts = int(os.getenv("SOCIAL_HOT_SEED_POSTS", "0"))
    assert 0 <= head_posts <= 100000
    if head_posts:
        rng = random.Random(100)
        insert("tb_blog", "shop_id,user_id,title,images,content,notification_mode", (
            f"(1,{INBOX_AUTHOR_START + (48 + rng.randrange(4) if i % 5 == 0 else rng.randrange(48))},"
            f"'Historical head post','','fixture',{int(i % 5 == 0)})"
            for i in range(head_posts)))
    print("COMMIT;")


local = threading.local()


def request(port, method, path, user=0, body=None, key=""):
    if not hasattr(local, "conns"):
        local.conns = {}
    conn = local.conns.get(port)
    if conn is None:
        conn = local.conns[port] = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    headers = {"Authorization": f"Bearer stage7-{user}"} if user else {}
    if body is not None:
        headers["Content-Type"] = "application/json"
        body = json.dumps(body)
    if key:
        headers["Idempotency-Key"] = key
    try:
        conn.request(method, path, body, headers)
        res = conn.getresponse()
        raw = res.read()
        return res.status, json.loads(raw).get("data")
    except (OSError, ValueError, http.client.HTTPException):
        conn.close()
        return 0, None


def verify(port, second, api_count, workload, next_blog):
    def check(method, path, user=0, body=None, key="", status=200, target=port):
        result, data = request(target, method, path, user, body, key)
        assert result == status, (method, path, result, status, data)
        return data

    path = "/blog/1/comments"
    root = check("POST", path, 1, {"content": "root"}, status=201)["id"]
    reply = check("POST", path, 2, {"content": "reply", "parentId": root}, status=201)["id"]
    retry_key = f"verify-reply-{reply}"
    with cf.ThreadPoolExecutor(8) as executor:
        ids = list(executor.map(lambda i: check("POST", path, 3, {"content": "deep", "parentId": reply}, retry_key, 201,
                                                   second if i % 2 and api_count == 2 else port)["id"], range(8)))
    assert len(set(ids)) == 1
    check("POST", path, 3, {"content": "another", "parentId": reply}, retry_key, 409)
    check("POST", "/blog/2/comments", 3, {"content": "cross", "parentId": reply}, status=404)
    check("POST", f"/blog/{2**62}/comments", 3, {"content": "missing blog"}, status=404)
    assert [(row["id"], row["replyToCommentId"]) for row in check("GET", f"{path}?parentId={root}")["list"]] == [(reply, root), (ids[0], reply)]
    page = check("GET", f"{path}?parentId=1")
    if len(page["list"]) == 20:
        next_page = check("GET", f"{path}?parentId=1&afterId={page['nextAfterId']}")
        assert next_page["list"][0]["id"] > page["list"][-1]["id"]
    check("DELETE", f"{path}/{reply}", 1, status=403)
    with cf.ThreadPoolExecutor(2) as executor:
        list(executor.map(lambda target: check("DELETE", f"{path}/{reply}", 2, target=target),
                          (port, second if api_count == 2 else port)))
    assert check("POST", path, 3, {"content": "deep", "parentId": reply}, retry_key, 201)["id"] == ids[0]
    check("POST", path, 3, {"content": "deleted", "parentId": reply}, status=404)
    assert check("GET", f"{path}?parentId={root}")["list"][0]["id"] == ids[0]
    check("DELETE", f"{path}/{root}", 1)
    assert check("GET", f"{path}?parentId={root}")["list"][0]["id"] == ids[0]
    check("PUT", "/blog/like/1?liked=true", 1)
    check("PUT", "/blog/like/1?liked=true", 1)
    assert check("GET", "/blog/1", 1)["isLike"] and not check("GET", "/blog/1", 2)["isLike"]
    check("PUT", "/blog/like/1", 1, status=400)
    assert check("GET", "/blog/1", 1)["isLike"]
    check("DELETE", "/blog/like/1", 1)
    check("DELETE", "/blog/like/1", 1)
    check("PUT", "/blog/like/1?liked=false", 1)
    assert not check("GET", "/blog/1", 1)["isLike"]
    for viewer in ((1, 2, 3) if workload in ("feed", "smoke") else (3,)):
        page = check("GET", "/blog/of/follow", viewer)
        ids = [row["id"] for row in page["list"]]
        assert ids == sorted(set(ids), reverse=True)
        if page.get("nextCursor"):
            tail = check("GET", "/blog/of/follow?cursor=" + page["nextCursor"], viewer)
            assert tail["list"][0]["id"] < ids[-1]
    assert check("GET", "/blog/of/follow", 4)["list"] == []
    if workload == "smoke":
        check("GET", f"/blog/{next_blog}", status=404)
        published = check("POST", "/blog", 1, {"shopId": 1, "title": "New", "content": "Fresh"})
        assert published == next_blog
        assert check("GET", f"/blog/{published}")["id"] == published
    for _ in range(30):
        status, page = request(port, "GET", "/blog/hot?snapshot=true")
        if status == 200 and page.get("nextCursor"):
            break
        time.sleep(.5)
    else:
        raise RuntimeError("rank snapshot never became visible")
    other = check("GET", "/blog/hot?snapshot=true&cursor=" + page["nextCursor"])
    assert not {row["id"] for row in page["list"]} & {row["id"] for row in other["list"]}
    check("GET", "/blog/hot?snapshot=true&cursor=1:10", status=410)
    print("deep replies, idempotency, deletion, personal likes, feed cursors and rank snapshots passed")


def audit_inbox(viewer, ports):
    expected = {"feed": [], "notifications": []}
    for line in sys.stdin:
        kind, blog_id = line.split()
        expected[kind].append(int(blog_id))
    for port in ports:
        for kind, path in (("feed", "/blog/of/follow"), ("notifications", "/blog/notifications")):
            status, data = request(port, "GET", path, viewer)
            assert status == 200, (viewer, port, path, status)
            items = data["list"] if kind == "feed" else data
            assert [row["id"] for row in items] == expected[kind], (viewer, port, path)
    print(f"Inbox viewer {viewer}: both pages match MySQL on {len(ports)} API(s)")


def warm_inbox(viewers, ports):
    assert 1 <= viewers <= int(os.getenv("SOCIAL_HOT_INBOX_VIEWERS", "1200"))
    started = time.monotonic()

    def warm(index):
        port = ports[index % len(ports)]
        viewer = INBOX_VIEWER_START + index
        return request(port, "GET", "/blog/notifications", viewer)[0]

    # Keep warmup below the cold-rebuild admission budget of the test APIs.
    with cf.ThreadPoolExecutor(4) as executor:
        warmed = sum(status == 200 for status in executor.map(warm, range(viewers)))
    print(json.dumps({"viewers": viewers, "warmed": warmed, "seconds": round(time.monotonic() - started, 3)}))
    assert warmed == viewers


def run_load(rate, duration, mode, first_user, ports, started, process_index, process_count):
    rng = random.Random(43 + process_index)
    clients = int(os.getenv("SOCIAL_LOAD_CLIENTS", "64"))
    user_stride = int(os.getenv("SOCIAL_LOAD_USER_STRIDE", "1"))
    user_count = int(os.getenv("SOCIAL_LOAD_USERS", "4096"))
    inbox_viewers = int(os.getenv("SOCIAL_HOT_INBOX_VIEWERS", "1200"))
    publish_percent = int(os.getenv("SOCIAL_HOT_PUBLISH_PERCENT", "5"))
    assert min(clients, user_stride, user_count) >= 1
    assert 1 <= inbox_viewers <= 4000 and 0 <= publish_percent <= 20
    results = {}
    pending = set()
    attempted = 0
    dropped = 0
    seen_viewers = set()
    dropped_by_action = defaultdict(int)

    def perform(port, action, method, path, user, body, sent):
        status, data = request(port, method, path, user, body)
        if action == "comment" and status == 201:
            status, _ = request(port, "DELETE", f"{path}/{data['id']}", user)
            if status == 200:
                status = 201
        return action, status, (time.monotonic() - sent) * 1000

    def collect(futures):
        for f in futures:
            action, code, elapsed = f.result()
            results.setdefault(action, {}).setdefault(code, []).append(elapsed)

    with cf.ThreadPoolExecutor(clients) as executor:
        for i in range(process_index, rate * duration, process_count):
            scheduled = started + i / rate
            time.sleep(max(0, scheduled - time.monotonic()))
            done = {f for f in pending if f.done()}
            collect(done)
            pending -= done
            blog = 1 if rng.random() < .9 else rng.randint(2, 33)
            user = first_user + user_stride * rng.randrange(user_count)
            write = mode in ("write", "like", "comment") or (mode == "mixed" and rng.random() < .1)
            if mode in ("inbox_mix", "combined"):
                draw = rng.randrange(100)
                if draw < publish_percent:
                    # Keep ordinary push and popular pull publishers active on each run.
                    author = (INBOX_AUTHOR_START + 48 + rng.randrange(4) if rng.randrange(5) == 0
                              else INBOX_AUTHOR_START + rng.randrange(48))
                    args = ("publish", "POST", "/blog", author,
                            {"shopId": 1, "title": f"Concurrent post {i}", "content": "inbox mix"})
                elif mode == "combined" and draw >= 60:
                    if draw < 75:
                        args = ("detail", "GET", f"/blog/{blog}", user, None)
                    elif draw < 85:
                        args = ("comment_depth", "GET", "/blog/1/comments?parentId=1&afterId=5000", 0, None)
                    elif draw < 95:
                        args = ("comment", "POST", f"/blog/{blog}/comments", user, {"content": "load"})
                    else:
                        method = "PUT" if i % 2 == 0 else "DELETE"
                        args = ("like", method, f"/blog/like/{blog}" + ("?liked=true" if method == "PUT" else ""), user, None)
                else:
                    index = rng.randrange(inbox_viewers)
                    kind = "feed" if rng.randrange(2) == 0 else "notifications"
                    path = "/blog/of/follow" if kind == "feed" else "/blog/notifications"
                    args = (f"{kind}_{INBOX_READ_COUNTS[index % 4]}", "GET", path, INBOX_VIEWER_START + index, None)
            elif mode in ("publish", "clock_publish"):
                author = 1 + rng.randrange(512) if mode == "clock_publish" else user
                args = ("publish", "POST", "/blog", author,
                        {"shopId": 1, "title": f"Concurrent post {i}", "content": "fanout load"})
            elif write and (mode == "like" or (mode != "comment" and rng.random() < .5)):
                method = "PUT" if rng.random() < .5 else "DELETE"
                path = f"/blog/like/{blog}"
                args = ("like", method, path + "?liked=true" if method == "PUT" else path, user, None)
            elif write:
                args = ("comment", "POST", f"/blog/{blog}/comments", user, {"content": "load"})
            elif mode in ("feed", "feed_matrix", "inbox", "notifications"):
                accounts = (1, 2, 3) if mode == "feed" else (1, 5, 2, 3, 6, 7, 8, 9)
                viewer = accounts[i % len(accounts)]
                if mode == "notifications":
                    args = (f"notifications_{viewer}", "GET", "/blog/notifications", viewer, None)
                else:
                    depth = (i // len(accounts)) % 2 if mode != "inbox" else 0
                    before = "?cursor=900000" if depth else ""
                    page = f"_{'deep' if depth else 'first'}" if mode == "feed_matrix" else ""
                    args = (f"feed_{viewer}{page}", "GET", "/blog/of/follow" + before, viewer, None)
            elif mode == "deep_comments":
                args = ("comment_depth", "GET", "/blog/1/comments?parentId=1&afterId=5000", 0, None)
            elif rng.random() < .25:
                if mode == "mixed" and i % 2 == 0:
                    args = ("comment_depth", "GET", "/blog/1/comments?parentId=1&afterId=5000", 0, None)
                else:
                    args = ("comment_read", "GET", f"/blog/{blog}/comments", 0, None)
            else:
                args = ("detail", "GET", f"/blog/{blog}", 0 if i % 2 else user, None)
            if len(pending) >= clients or time.monotonic() > scheduled + .25:
                dropped += 1
                dropped_by_action[args[0]] += 1
                continue
            if args[0].startswith(("feed_", "notifications_")):
                seen_viewers.add(args[3])
            target = (i // process_count + process_index) % len(ports)
            pending.add(executor.submit(perform, ports[target], *args, scheduled))
            attempted += 1
            if i >= rate * 60 and i % (rate * 60) < process_count:
                print(f"elapsed={i // rate}s process={process_index} dispatched={attempted} dropped={dropped}",
                      file=sys.stderr, flush=True)
        collect(pending)
    return results, attempted, dropped, seen_viewers, dropped_by_action


def load(rate, duration, mode, first_user, ports):
    processes = int(os.getenv("SOCIAL_LOAD_PROCESSES", "1"))
    assert 1 <= processes <= 8
    args = rate, duration, mode, first_user, ports, time.monotonic() + (1 if processes > 1 else 0)
    if processes == 1:
        results, attempted, dropped, seen_viewers, dropped_by_action = run_load(*args, 0, 1)
    else:
        results, attempted, dropped = {}, 0, 0
        seen_viewers, dropped_by_action = set(), defaultdict(int)
        with cf.ProcessPoolExecutor(processes) as executor:
            futures = [executor.submit(run_load, *args, index, processes) for index in range(processes)]
            for future in futures:
                groups, sent, missed, viewers, missed_groups = future.result()
                attempted += sent
                dropped += missed
                seen_viewers.update(viewers)
                for action, count in missed_groups.items():
                    dropped_by_action[action] += count
                for action, statuses in groups.items():
                    for status, elapsed in statuses.items():
                        results.setdefault(action, {}).setdefault(status, []).extend(elapsed)
    report = {}
    for action, groups in results.items():
        ok = sorted(v for code, times in groups.items() if code in (200, 201) for v in times)
        report[action] = {"statuses": {k: len(v) for k, v in groups.items()}, "success": len(ok),
                          "dropped": dropped_by_action[action],
                          "p99_ms": round(ok[math.ceil(.99 * len(ok)) - 1], 3) if ok else None}
    print(json.dumps({"mode": mode, "seconds": duration, "offered_rps": rate, "attempted": attempted, "dropped": dropped,
                      "load_processes": processes, "distinct_viewers": len(seen_viewers),
                      "droppedByGroup": dropped_by_action, "requestGroups": report}))


if __name__ == "__main__":
    if sys.argv[1] == "seed":
        seed(*map(int, sys.argv[2:]))
    elif sys.argv[1] == "seed-sparse-feed":
        seed_sparse_feed()
    elif sys.argv[1] == "seed-inbox":
        seed_inbox(int(sys.argv[2]))
    elif sys.argv[1] == "seed-clock-authors":
        seed_clock_authors()
    elif sys.argv[1] == "verify":
        verify(*map(int, sys.argv[2:5]), sys.argv[5], int(sys.argv[6]))
    elif sys.argv[1] == "audit-inbox":
        audit_inbox(int(sys.argv[2]), list(map(int, sys.argv[3:])))
    elif sys.argv[1] == "warm-inbox":
        warm_inbox(int(sys.argv[2]), list(map(int, sys.argv[3:])))
    else:
        load(int(sys.argv[2]), int(sys.argv[3]), sys.argv[4], int(sys.argv[5]), list(map(int, sys.argv[6:])))
