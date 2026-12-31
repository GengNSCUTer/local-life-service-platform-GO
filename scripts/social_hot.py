"""Fixed-rate, isolated social workload and compatibility checks."""
import concurrent.futures as cf
import http.client
import json
import os
import random
import sys
import threading
import time
from collections import Counter, defaultdict
from datetime import datetime
from urllib.parse import urlencode


INBOX_VIEWER_START = 8001
INBOX_READ_COUNTS = (10, 100, 500, 2000)
INBOX_AUTHOR_START = 2300


def seed(blogs, comments, domain="shared"):
    from catalog_seed import insert

    print("SET SESSION sql_log_bin = 0;")
    print("START TRANSACTION;")
    if domain != "social":
        print("INSERT INTO tb_shop_type (id,name) VALUES (1,'Food');")
        print("INSERT INTO tb_shop (id,name,type_id,images,address,x,y) VALUES (1,'Fixture',1,'','address',0,0);")
        insert("tb_user", "id,phone,nick_name", (f"({i},'199{i:08d}','user {i}')" for i in range(1, 12001)))
    if domain == "accounts":
        print("COMMIT;")
        return
    if domain == "social":
        insert("social_user_profiles", "id,nick_name,icon,profile_version",
               (f"({i},'user {i}','',1)" for i in range(1, 12001)))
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


def seed_messages(viewers):
    from catalog_seed import insert

    # More than one page per receiver, including equal creation times.
    insert("social_notifications", "receiver_id,sender_id,target_id,type,event_id,is_read", (
        f"({viewer},{3000+i},{viewer},'follow','fixture-{viewer}-{i}',{i % 2})"
        for viewer in viewers for i in range(25)))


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
    seed_messages(range(INBOX_VIEWER_START, INBOX_VIEWER_START + viewers))
    head_posts = int(os.getenv("SOCIAL_HOT_SEED_POSTS", "0"))
    assert 0 <= head_posts <= 100000
    if head_posts:
        rng = random.Random(100)
        insert("tb_blog", "shop_id,user_id,title,images,content,notification_mode", (
            f"(1,{INBOX_AUTHOR_START + (48 + rng.randrange(4) if i % 5 == 0 else rng.randrange(48))},"
            f"'Historical head post','','fixture',{int(i % 5 == 0)})"
            for i in range(head_posts)))
    # One real subscriber per active author keeps message reads changing under load.
    print(f"""INSERT INTO social_special_follows (user_id,follow_user_id,since_blog_id)
        SELECT MIN(user_id),follow_user_id,(SELECT MAX(id) FROM tb_blog) FROM social_follows
        WHERE user_id >= {INBOX_VIEWER_START} AND follow_user_id BETWEEN {INBOX_AUTHOR_START}
        AND {INBOX_AUTHOR_START+51} GROUP BY follow_user_id;""")
    print("COMMIT;")


local = threading.local()
INVALID_RESPONSE = object()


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
        try:
            payload = json.loads(raw)
        except ValueError:
            return res.status, INVALID_RESPONSE
        if not isinstance(payload, dict) or (200 <= res.status < 300 and payload.get("success") is not True):
            return res.status, INVALID_RESPONSE
        return res.status, payload.get("data")
    except (OSError, ValueError, http.client.HTTPException):
        conn.close()
        return 0, None


def verify_messages(check, reader):
    def get(path, user):
        return check("GET", path, user, target=reader)

    def write(path, user):
        assert check("PUT", path, user) is True, path

    def wait_unread(user, count):
        deadline = time.monotonic() + 30
        while True:
            actual = get("/messages/unread", user)
            if type(actual) is int and actual == count:
                return
            if time.monotonic() >= deadline:
                raise AssertionError((user, "unread", actual, count, get("/messages", user)))
            time.sleep(.2)

    def messages(user, expected):
        wait_unread(user, len(expected))
        page = get("/messages", user)
        rows = page["list"]
        assert len(rows) == min(20, len(expected)), page
        if len(expected) > 20:
            assert page["nextCursor"], page
            page = get("/messages?" + urlencode({"cursor": page["nextCursor"]}), user)
            rows = rows + page["list"]
        assert not page["nextCursor"] and len(rows) == len(expected), rows
        assert all(m["receiverId"] == user and m["isRead"] is False for m in rows)
        assert {(m["type"], m["senderId"], m["targetId"]) for m in rows} == expected, rows
        order = [(datetime.fromisoformat(m["createdAt"].replace("Z", "+00:00")), m["id"]) for m in rows]
        assert order == sorted(order, reverse=True) and len({m["id"] for m in rows}) == len(rows)
        return rows

    updates = "/blog/of/follow/updates"
    special = "/follow/special/80/"
    seen = "/blog/of/follow/seen/"
    for path in ("/messages", "/messages/unread", updates):
        check("GET", path, status=401)
    for path in ("/messages/1/read", special + "true", seen + "1"):
        check("PUT", path, status=401)
    check("GET", "/messages?cursor=bad", 40, status=400)
    check("PUT", special + "true", 40, status=400)
    check("PUT", seen + "1", 40, status=404)
    assert get(updates, 40) == {"latestId": 0, "hasUpdates": False}
    messages(40, set())
    messages(80, set())
    for viewer in range(40, 61):
        check("PUT", "/follow/80/true", viewer)
    check("PUT", "/follow/80/true", 40)
    normal = check("POST", "/blog", 80, {"shopId": 1, "title": "ordinary", "content": "hello @63 @63"})
    assert get(updates, 40) == {"latestId": normal, "hasUpdates": True}
    write(seen + str(normal), 40)
    assert get(updates, 40) == {"latestId": normal, "hasUpdates": False}
    write(special + "true", 40)
    blog = check("POST", "/blog", 80, {"shopId": 1, "title": "special", "content": "reminder"})
    assert get(updates, 40) == {"latestId": blog, "hasUpdates": True}
    reminder, = messages(40, {("special_post", 80, blog)})
    read = f"/messages/{reminder['id']}/read"
    check("PUT", read, 41, status=404)
    write(read, 40)
    write(read, 40)
    wait_unread(40, 0)
    assert get("/messages", 40)["list"][0]["isRead"] is True
    assert get(updates, 40)["hasUpdates"] is True
    write(seen + str(blog), 40)
    write(seen + str(normal), 40)
    assert get(updates, 40) == {"latestId": blog, "hasUpdates": False}
    write(special + "false", 40)
    last = check("POST", "/blog", 80, {"shopId": 1, "title": "off", "content": "feed only"})
    assert [item["id"] for item in get("/blog/of/follow", 40)["list"]] == [last, blog, normal]
    for _ in range(2):
        check("PUT", f"/blog/like/{blog}?liked=true", 41)
    path = f"/blog/{blog}/comments"
    comment = check("POST", path, 61, {"content": "hello @64"}, status=201)["id"]
    reply = check("POST", path, 62, {"content": "reply", "parentId": comment}, status=201)["id"]
    messages(80, {("follow", i, 80) for i in range(40, 61)} | {("like", 41, blog), ("comment", 61, comment)})
    messages(61, {("reply", 62, reply)})
    messages(63, {("mention_blog", 80, normal)})
    messages(64, {("mention_comment", 61, comment)})
    messages(41, set())
    wait_unread(40, 0)
    print("PASS messages, pagination, follow, like, comment, reply, mentions, read isolation, special follow and Feed updates")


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
        verify_messages(check, second if api_count == 2 else port)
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
    expected = {"feed": [], "messages": [], "unread": []}
    for line in sys.stdin:
        kind, value = line.split()
        expected[kind].append(int(value))
    for port in ports:
        for kind, path in (("feed", "/blog/of/follow"), ("messages", "/messages")):
            status, data = request(port, "GET", path, viewer)
            assert status == 200, (viewer, port, path, status)
            items = data["list"]
            assert [row["id"] for row in items] == expected[kind], (viewer, port, path)
        assert request(port, "GET", "/messages/unread", viewer) == (200, expected["unread"][0]), (viewer, port)
    print(f"Inbox viewer {viewer}: Feed, messages and unread match MySQL on {len(ports)} API(s)")


def warm_inbox(viewers, ports):
    assert 1 <= viewers <= int(os.getenv("SOCIAL_HOT_INBOX_VIEWERS", "1200"))
    started = time.monotonic()

    def warm(index):
        port = ports[index % len(ports)]
        viewer = INBOX_VIEWER_START + index
        return request(port, "GET", "/messages", viewer)[0]

    with cf.ThreadPoolExecutor(4) as executor:
        warmed = sum(status == 200 for status in executor.map(warm, range(viewers)))
    print(json.dumps({"viewers": viewers, "warmed": warmed, "seconds": round(time.monotonic() - started, 3)}))
    assert warmed == viewers


def positive_id(value):
    return type(value) is int and value > 0


def valid_response(action, status, data, user):
    if action == "comment":
        return status == 201 and isinstance(data, dict) and positive_id(data.get("id"))
    if status != 200:
        return False
    if action in ("like", "comment_delete"):
        # Both APIs return success without a data field.
        return data is None
    if action == "publish":
        return positive_id(data)
    if action == "detail":
        return isinstance(data, dict) and positive_id(data.get("id"))
    if not isinstance(data, dict) or not isinstance(data.get("list"), list):
        return False
    rows = data["list"]
    if not all(isinstance(row, dict) and positive_id(row.get("id")) for row in rows):
        return False
    if action.startswith("messages_"):
        return (len(rows) == 20 and isinstance(data.get("nextCursor"), str) and bool(data["nextCursor"])
                and all(row.get("receiverId") == user for row in rows))
    if action.startswith("feed_"):
        return len(rows) <= 10
    return action in ("comment_read", "comment_depth") and len(rows) <= 20


def drop_reason(active, clients, now, scheduled):
    # Count a full client pool first if both conditions hold.
    if active >= clients:
        return "slotFull"
    if now > scheduled + 250_000_000:
        return "schedulerLate"
    return None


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
    misses = Counter()
    seen_viewers = set()

    # Keep a monotonic time base for durations. Map failures back to the
    # shared probe epoch using the same origin as the fixed-rate schedule.
    epoch = int(os.environ.get("SOCIAL_HOT_START_NS", "0"))
    trace_dir = os.getenv("SOCIAL_HOT_TIMING_DIR")
    if trace_dir and (not epoch or not os.path.isabs(trace_dir)):
        raise ValueError("timing output requires a probe epoch and absolute directory")
    # Fixed slots cap storage at one entry per scheduled operation. Write only
    # after all requests complete, so disk backpressure cannot affect dispatch.
    trace = [None] * len(range(process_index, rate * duration, process_count)) if trace_dir else []
    stages = defaultdict(list)

    def perform(port, action, method, path, user, body, sent, seq):
        dispatched = time.monotonic_ns()
        status, data = request(port, method, path, user, body)
        valid = valid_response(action, status, data, user)
        if action == "comment" and valid:
            status, deleted = request(port, "DELETE", f"{path}/{data['id']}", user)
            valid = valid_response("comment_delete", status, deleted, user)
            if valid:
                status = 201
        return action, status, valid, sent, dispatched, time.monotonic_ns(), seq

    def collect(futures):
        for f in futures:
            action, code, valid, sent, dispatched, finished, seq = f.result()
            elapsed = finished - sent
            if trace_dir:
                trace[seq // process_count] = (seq, action, epoch + (sent - started), epoch + (dispatched - started),
                                               epoch + (finished - started), code, "ok" if valid else "error")
                if valid:
                    stages[action].append((dispatched - sent, finished - dispatched))
            results.setdefault(action, {}).setdefault((code, valid), []).append(elapsed)

    with cf.ThreadPoolExecutor(clients) as executor:
        for i in range(process_index, rate * duration, process_count):
            scheduled = started + i * 1_000_000_000 // rate
            time.sleep(max(0, scheduled - time.monotonic_ns()) / 1e9)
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
                    kind = "feed" if rng.randrange(2) == 0 else "messages"
                    path = "/blog/of/follow" if kind == "feed" else "/messages"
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
                    args = (f"messages_{viewer}", "GET", "/messages", viewer, None)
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
            decision = time.monotonic_ns()
            reason = drop_reason(len(pending), clients, decision, scheduled)
            if reason:
                misses[args[0], reason] += 1
                if trace_dir:
                    trace[i // process_count] = (i, args[0], epoch + (scheduled - started), 0,
                                                  epoch + (decision - started), 0, reason)
                continue
            if args[0].startswith(("feed_", "messages_")):
                seen_viewers.add(args[3])
            target = (i // process_count + process_index) % len(ports)
            pending.add(executor.submit(perform, ports[target], *args, scheduled, i))
            attempted += 1
            if i >= rate * 60 and i % (rate * 60) < process_count:
                print(f"elapsed={i // rate}s process={process_index} dispatched={attempted} dropped={sum(misses.values())}",
                      file=sys.stderr, flush=True)
        collect(pending)
    if trace_dir:
        path = os.path.join(trace_dir, f"social-timing-{process_index}.tsv")
        with open(path, "x", encoding="ascii") as out:
            for row in trace:
                if row is None:
                    raise ValueError("missing scheduled operation")
                out.write("\t".join(map(str, row)) + "\n")
        return results, seen_viewers, misses, stages
    return results, seen_viewers, misses


def summarize_load(parts, planned):
    results, misses, seen = {}, Counter(), set()
    stages = defaultdict(list)
    diagnostics = False
    for groups, viewers, lost, *extra in parts:
        if extra:
            diagnostics = True
            for action, samples in extra[0].items():
                stages[action].extend(samples)
        seen.update(viewers)
        misses.update(lost)
        for action, statuses in groups.items():
            for status, elapsed in statuses.items():
                results.setdefault(action, {}).setdefault(status, []).extend(elapsed)

    report = {}
    totals = Counter()
    for action in sorted(set(results) | {a for a, _ in misses}):
        statuses, ok = Counter(), []
        errors = Counter()
        for (code, valid), times in results.get(action, {}).items():
            statuses[code] += len(times)
            if valid:
                if code != (201 if action == "comment" else 200):
                    raise ValueError(f"unexpected success status {code} for {action}")
                ok.extend(times)
            else:
                if code == 0:
                    errors["transportErrors"] += len(times)
                elif 200 <= code < 300:
                    errors["invalidResponses"] += len(times)
                else:
                    errors["httpErrors"] += len(times)
        ok.sort()
        counts = {key: misses[action, key] for key in ("slotFull", "schedulerLate")}
        counts.update({key: errors[key] for key in ("httpErrors", "transportErrors", "invalidResponses")})
        counts.update(attempted=sum(statuses.values()), dropped=counts["slotFull"] + counts["schedulerLate"],
                      success=len(ok), sentErrors=sum(errors.values()))
        counts["planned"] = counts["attempted"] + counts["dropped"]
        counts["failures"] = counts["dropped"] + counts["sentErrors"]
        totals.update(counts)
        p99 = ok[(99 * len(ok) - 1) // 100] if ok else None
        report[action] = {**counts, "statuses": dict(statuses), "p99_ns": p99,
                          "p99_ms": p99 / 1_000_000 if ok else None}
    if planned <= 0 or totals["planned"] != planned or totals["success"] + totals["failures"] != planned:
        raise ValueError(f"planned {planned} operations but counted {totals['planned']}")
    if diagnostics:
        for action, row in report.items():
            samples = stages[action]
            if len(samples) != row["success"]:
                raise ValueError("incomplete success timing")
            # These independent quantiles do not add to the end-to-end P99.
            for i, name in enumerate(("dispatchP99Ns", "requestAndValidationP99Ns")):
                row[name] = sorted(pair[i] for pair in samples)[(99 * len(samples) - 1) // 100] if samples else None
    return {**totals, "failureRate": totals["failures"] / planned, "distinct_viewers": len(seen),
            "droppedByGroup": {key: row["dropped"] for key, row in report.items()}, "requestGroups": report}


def load(rate, duration, mode, first_user, ports):
    processes = int(os.getenv("SOCIAL_LOAD_PROCESSES", "1"))
    assert 1 <= processes <= 8
    started = time.monotonic_ns() + (1_000_000_000 if processes > 1 else 0)
    if "SOCIAL_HOT_START_NS" in os.environ:
        started = time.monotonic_ns() + int(os.environ["SOCIAL_HOT_START_NS"]) - time.time_ns()
    args = rate, duration, mode, first_user, ports, started
    if processes == 1:
        report = summarize_load([run_load(*args, 0, 1)], rate * duration)
    else:
        with cf.ProcessPoolExecutor(processes) as executor:
            futures = [executor.submit(run_load, *args, index, processes) for index in range(processes)]
            report = summarize_load((future.result() for future in futures), rate * duration)
    print(json.dumps({"mode": mode, "seconds": duration, "offered_rps": rate, "load_processes": processes, **report}))


if __name__ == "__main__":
    if sys.argv[1] == "seed":
        seed(*map(int, sys.argv[2:]))
    elif sys.argv[1] in ("seed-accounts", "seed-social"):
        seed(*map(int, sys.argv[2:]), domain=sys.argv[1][5:])
    elif sys.argv[1] == "seed-sparse-feed":
        seed_sparse_feed()
    elif sys.argv[1] == "seed-messages":
        seed_messages((1, 5, 2, 3, 6, 7, 8, 9))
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
