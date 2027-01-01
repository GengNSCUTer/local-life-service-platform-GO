"""Synthetic stage7 artifacts only. These tests open no sockets."""
import json
from collections import defaultdict
from pathlib import Path
import subprocess
import tempfile
import unittest

import message_probe_report as report
from message_probe_report import MS, SECOND, lines, read, store

START = 100 * SECOND
OWNERS = [f'kafka client same prefix {i}' for i in range(3)]


def records(path, rows):
    path.write_text(''.join(json.dumps(row) + '\n' for row in rows))


def poll_records(plans, visible):
    """Generate one target per active account and fixed empty reads for the others."""
    targets = {row['observedReceiverId']: row for row in visible}
    polls = []
    for plan in plans:
        uid = plan['receiverId']
        target = targets.get(uid)
        at = target['firstVisibleNs'] if target else 0
        misses = []
        due = START + plan['phaseNs']
        while due < plan['endNs'] or due < at:
            if due >= plan['endNs']:
                plan['tailSent'] += 1
            done = at if due < at <= due + plan['intervalNs'] else due + MS
            items = []
            if target and done >= at:
                items = [dict(targetId=target['targetId'], messageId=target['messageId'])]
            elif target and done >= target['committedNs']:
                misses.append(done)
            polls.append(dict(receiverId=uid, scheduledNs=due, dispatchNs=due, completedNs=done,
                              status='ok', items=items))
            due += plan['intervalNs']
        if target:
            target.update(polls=len(misses)+1, lastMissNs=misses[-1] if misses else 0)
    return polls


def http_timeline(root, groups):
    rows = [[], []]
    i = 0
    for action, row in groups.items():
        for _ in range(row['success']):
            due = START + i * SECOND // 360
            status = 201 if action == 'comment' else 200
            rows[i % 2].append(f"{i}\t{action}\t{due}\t{due+MS}\t{due+row['p99_ns']}\t{status}\tok\n")
            i += 1
    for process in range(2):
        (root / f'social-timing-{process}.tsv').write_text(''.join(rows[process]))


def fixture(root, group, delay=200):
    root.mkdir()
    traces = root / 'message-traces'
    traces.mkdir()
    pids = [123, 124, 125]
    for name in ('worker.log', 'worker-2.log', 'worker-3.log'):
        (root / name).touch()
    params = dict(Seconds=2, Rate=1, SpecialEvery=30, Port=29600, Followers=10000, Group=group)
    store(root / 'probe-fixture.json', params)
    store(root / 'probe-context.json', dict(settings={k: str(v) for k, v in report.SETTINGS.items()},
                                           pids=pids, build='a'*64, redis='shared', workload=report.LOAD))
    (root / 'probe-start-ns').write_text(str(START))
    (root / 'probe-checks.tsv').write_text(''.join(f'{name}\t0\n' for name in report.CHECKS))
    for phase in ('before', 'after'):
        (root / f'probe-kafka-{phase}.owners').write_text(''.join(f'{i} {name}\n' for i, name in enumerate(OWNERS)))
    actions = ['like', 'comment', 'comment_depth', 'publish', 'detail'] + [
        f'{kind}_{n}' for kind in ('feed', 'messages') for n in (10, 100, 500, 2000)]
    groups = {}
    for action in actions:
        n = 60 if action == 'like' else 55
        groups[action] = dict(planned=n, attempted=n, success=n, statuses={'201' if action == 'comment' else '200': n},
                              failures=0, sentErrors=0, slotFull=0, schedulerLate=0, dropped=0,
                              transportErrors=0, invalidResponses=0, httpErrors=0, p99_ms=12, p99_ns=12*MS)
    counts = {k: sum(row[k] for row in groups.values()) for k in groups['like'] if k != 'statuses' and not k.startswith('p99')}
    for row in groups.values():
        row.update(dispatchP99Ns=MS, requestAndValidationP99Ns=row['p99_ns']-MS)
    http_timeline(root, groups)
    store(root / 'social-hot.json', dict(mode='combined', seconds=2, offered_rps=360, load_processes=2,
          failureRate=0, requestGroups=groups, droppedByGroup=dict.fromkeys(actions, 0), **counts))
    orders = []
    for i in range(10):
        due = START + i//5 * SECOND
        orders.append(dict(sequence=i+1, scheduledNs=due, dispatchedNs=due+MS, status=202, finishedNs=due+5*MS,
                           result='accepted', confirmation=None if i%5 else 'confirmed', confirmedNs=None if i%5 else due+10*MS))
    records(root / 'seckill-soak.jsonl', orders + [dict(requests=10, accepted=10, errors=0, planned=10,
            startNs=START, endNs=START+2*SECOND, missed=0, timeouts=0, confirmationSamples=2, confirmationMissing=0)])
    poll_plan = [dict(receiverId=uid, intervalNs=SECOND//rate, phaseNs=phase*MS, startNs=START, endNs=START+2*SECOND,
                      planned=rate*2, sent=rate*2, missed=0, errors=0, tailSent=0, tailMissed=0, tailErrors=0,
                      late=0, saturated=0, tailLate=0, tailSaturated=0)
                 for uid, rate, phase in ((20005, 25, 0), (20006, 25, 20), (30001, 5, 10), (35001, 5, 70), (40000, 5, 130))]
    events, visible = [], []
    offsets = [0, 0, 0]
    workers = [[] for _ in pids]
    for seq, kind, uid, part, at in report.plan(params, START):
        eid = f'p7-{group}-10000-{seq:06d}-1'
        event = dict(eventId=eid, type=kind, seq=seq, partition=part, scheduledNs=at, receiverId=uid,
                     senderId=20002 if uid else 20001, targetId=100000000+seq,
                     dispatchNs=at, insertNs=at, commitStartNs=at+MS, committedNs=at+2*MS)
        events.append(event)
        for recipient in [uid] if uid else (30001, 35001, 40000):
            observed = at + (delay if uid else 610)*MS
            interval = (40 if uid else 200)*MS
            visible.append(dict(event, observedReceiverId=recipient, messageId=len(visible)+1, polls=3,
                                timeout=False, errors=0, missed=0, intervalNs=interval, windowStartNs=at+2*MS,
                                windowEndNs=observed, fullPages=0, firstVisibleNs=observed, lastMissNs=observed-interval))
        common = dict(eventId=eid, type=kind, partition=part, offset=offsets[part], kafkaNs=at+5*MS)
        offsets[part] += 1
        fetch = at + (120 if uid == 20006 and group == 'same' else 10)*MS

        def add(stage, when, **kwargs):
            workers[part].append(dict(common, stage=stage, atNs=when, handleAttempt=int(stage != 'fetch'),
                                      commitAttempt=int(stage.startswith('commit_')),
                                      result='started' if stage.endswith('_start') else 'ok', **kwargs))

        add('fetch', fetch)
        add('handle_start', fetch+MS)
        after = 0
        for i in range(1 if uid else 40):
            last = uid or 30000 + min(10000, 256*(i+1))
            add('batch', fetch+(i+3)*MS, startedNs=fetch+(i+2)*MS, page=i+1, after=after, last=last,
                viewers=1 if uid else last - (after or 30000), inserted=True, sqlNs=2000, cacheNs=3000)
            after = last
        finish = fetch + (5 if uid else 590)*MS
        add('handle_end', finish)
        add('commit_start', finish + MS)
        add('commit_end', finish + 2*MS, callNs=5000)
    for pid, worker in zip(pids, workers):
        gen = f'{pid}-{START-2*SECOND}'
        data = [dict(stage='start', atNs=START-SECOND, result='ok'), *worker,
                dict(stage='stop', atNs=START+3*SECOND, result='ok')]
        records(traces / f'message-worker-{gen}.jsonl', [dict(row, pid=pid, generation=gen) for row in data])
    samples = []
    # Only the first record is in the log at 8ms. Its first fetch is
    # at 10ms, and every ACK (including the reordered case) precedes 1.9s.
    for i, delta in enumerate((-500, 8, 1900, 2500)):
        at = START + delta*MS
        parts = []
        for part, owner in enumerate(OWNERS):
            hi = offsets[part] if i >= 2 else int(i == 1 and part == 0)
            lag = int(i == 1 and part == 0)
            parts.append(dict(partition=part, owner=owner, first=0, end=hi, committed=hi-lag if hi else -1,
                              lag=lag, state='pending' if lag else 'caught_up' if hi else 'empty',
                              oldestOffset=0 if lag else None, oldestKafkaNs=START+5*MS if lag else None,
                              oldestAgeNs=at+MS-(START+5*MS) if lag else None))
        samples.append(dict(startedNs=at, finishedNs=at+MS, elapsedNs=MS, members=OWNERS,
                            partitions=parts, final=i == 3, groupState='Stable'))
    records(root / 'probe-kafka.jsonl', samples)
    store(root / 'probe-kafka-before.log', dict(samples[0], startedNs=START-800*MS, finishedNs=START-799*MS))
    store(root / 'probe-kafka-after.log', dict(samples[-1], final=False, startedNs=START+2400*MS,
                                              finishedNs=START+2401*MS))
    records(root / 'probe-events.jsonl', events)
    records(root / 'probe-polls.jsonl', poll_records(poll_plan, visible))
    records(root / 'probe-visible.jsonl', visible)
    feed = dict(title='Probe feed', blogId=12, startedNs=START+SECOND, postedNs=START+SECOND+MS,
                firstVisibleNs=START+SECOND+3*MS, polls=1)
    records(root / 'probe-feed.jsonl', [feed])
    store(root / 'probe-summary.json', dict(startNs=START, planned=len(events), committed=len(events),
          insertErrors=0, lateOver250ms=0, expectedObservations=len(visible), observations=len(visible),
          pollErrors=0, pollMissed=0, pollPlan=poll_plan, timeouts=0, ordinaryVisibleP99Ns=delay*MS, ordinaryPlanned=2, ordinaryVisible=2, ordinaryVisibleP99Ms=delay, feed=feed))
    count = 2 if group == 'control' else 10002
    store(root / 'probe-audit.json', dict(expected=count, delivered=count, pending=0, missing=0,
                                          unexpected=0, mismatched=0, issues=None))
    return root


def split_fixture(root, mode='split'):
    f = read(root/'probe-fixture.json')
    store(root/'probe-fixture.json', dict(f, Fanout=mode))
    store(root/'probe-context.json', dict(read(root/'probe-context.json'), fanout=mode))
    jobs = int(mode == 'split' and f['Group'] != 'control')
    background = 55 if mode == 'split' else 0
    sql = [dict(eventId=r['eventId'], receiverId=r['observedReceiverId'], messageId=r['messageId'])
           for r in lines(root/'probe-visible.jsonl')]
    records(root/'probe-sql-messages.jsonl', reversed(sql))
    store(root/'probe-audit.json', dict(read(root/'probe-audit.json'), verified_jobs=jobs,
                                       verified_shards=8*jobs, verified_pages=10, verified_sql_messages=len(sql),
                                       background_posts=55, feed_posts=1, background_deliveries=55,
                                       background_jobs=background, background_shards=background))
    for phase, n in [('before', 0), ('after', jobs)]:
        combined = 0 if phase == 'before' else background
        store(root/f'probe-drain-{phase}.json', dict(mode=mode, drained=True, wait_ms=500,
             outbox=0, pending_jobs=0, pending_shards=0, jobs=n+combined, shards=n*8+combined))
    if mode != 'split':
        return root
    directory = root/'message-traces'
    pages = []
    for path in directory.glob('message-worker-*.jsonl'):
        worker = []
        for row in lines(path):
            if row['stage'] == 'fetch':
                fetched = row['atNs']
            elif row['stage'] == 'handle_start':
                row['window'] = dict(firstOffset=row['offset'], fetchNs=[fetched])
                if row['type'] == 'like':
                    row['window']['fillNs'] = fetched
            if row.get('type') == 'special_post':
                if row['stage'] == 'fetch':
                    at = row['atNs']
                    key = row['eventId']
                elif row['stage'] == 'batch':
                    if row['page'] != 1:
                        continue
                    row = {k: row[k] for k in ('eventId', 'type', 'pid', 'generation', 'offset', 'partition',
                                                 'kafkaNs', 'handleAttempt', 'commitAttempt', 'result')}
                    row.update(stage='enqueue', readyNs=at+2*MS, atNs=at+5*MS)
                elif row['stage'] != 'handle_start':
                    row['atNs'] = at + {'handle_end': 6, 'commit_start': 7, 'commit_end': 8}[row['stage']] * MS
            worker.append(row)
        records(path, worker)
    if jobs:
        # First claim beats the enqueue SQL reply. Page two can acquire
        # the first shard before the first cache call finishes elsewhere.
        after = [0]*8
        for i in range(40):
            shard = i%8
            n = 256 if i < 32 else 226
            last = (after[shard]+8 if after[shard] else 30000+(shard or 8)) + 8*(n-1)
            t = at+(2+i*5)*MS
            pages.append(dict(eventId=key, shard=shard, after=after[shard], last=last, viewers=n,
                              inserted=True, shardDone=i>=32, jobDone=i==39, stage='page', result='ok',
                              startedNs=t, claimedNs=t+MS, readyNs=t+2*MS, committedNs=t+3*MS,
                              atNs=t+(4 if i else 60)*MS, cacheResult='ok'))
            after[shard] = last
    for pid in (123, 124, 125):
        for worker in range(2):
            gen = f'{pid}-{worker}-{START-2*SECOND}'
            owned = pages[:1] if (pid, worker) == (125, 0) else pages[1:] if (pid, worker) == (123, 1) else []
            data = [dict(stage='start', result='ok', atNs=START-SECOND), *owned,
                    dict(stage='stop', result='ok', atNs=START+3*SECOND)]
            records(directory/f'message-fanout-{gen}.jsonl', [dict(r, pid=pid, worker=worker, generation=gen) for r in data])
    return root


def apply_pacing(root, mode):
    ctx = read(root/'probe-context.json')
    settings = report.pacing_settings('split', mode)
    store(root/'probe-context.json', dict(ctx, **settings))
    for path in (root/'message-traces').glob('message-fanout-*.jsonl'):
        rows = list(lines(path))
        for row in rows:
            row['pacingEnabled'] = mode == 'on'
            if row['stage'] != 'page':
                continue
            shard = row['shard']
            index = 0 if not row['after'] else (row['after']-30000-shard)//2048 + int(shard != 0)
            delay = settings['page_spacing_ms'][shard]*1000
            due = 1000 + index*(delay+10)
            row.update(dbDueUs=due, dbClaimUs=due, nextDelayUs=0 if row['shardDone'] else delay)
        records(path, rows)


class ReportTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.same = fixture(self.root / 'same', 'same', 220)

    def test_compare_exact_threshold_and_mismatches(self):
        control = fixture(self.root / 'control', 'control')
        cross = fixture(self.root / 'cross', 'cross', 221)
        dirs = [control, self.same, cross]
        result = report.run(self.same, write=True)
        self.assertTrue(result['run_valid'], result)
        self.assertEqual(result['consumer']['special_post']['sql']['count'], 40)
        self.assertEqual(result['consumer']['like']['commit_call']['p99_ms'], .005)
        self.assertEqual(result['partitions'][0]['max_oldest_age_ms'], 4)
        self.assertIsNone(result['partitions'][1]['max_oldest_age_ms'])
        diff = report.compare(dirs)
        self.assertTrue(diff['diagnostic'])
        self.assertFalse(diff['groups']['same']['worse_over_10_percent'])
        self.assertEqual(diff['groups']['same']['overlap_count'], 1)
        self.assertTrue(diff['groups']['cross']['worse_over_10_percent'])
        self.assertEqual(diff['groups']['cross']['overlap_count'], 0)
        path = cross / 'probe-context.json'
        original = read(path)
        for changed in (dict(original, redis='cache'),
                        dict(original, mysql_profile='4g'),
                        dict(original, session_redis='always'),
                        dict(original, settings=dict(original['settings'], REDIS_POOL_TIMEOUT='500ms')),
                        dict(original, settings=dict(original['settings'], REDIS_POOL_SIZE='64'))):
            store(path, changed)
            with self.assertRaisesRegex(ValueError, 'incompatible'):
                report.compare(dirs)

    def test_session_redis_mode(self):
        ctx = read(self.same / 'probe-context.json')
        fixture = read(self.same / 'probe-fixture.json')
        report.verify_context(ctx, fixture)
        report.verify_context(dict(ctx, session_redis='always'), fixture)
        for mode in ('', 'cache', 'shared', None):
            with self.assertRaisesRegex(ValueError, 'metadata fields'):
                report.verify_context(dict(ctx, session_redis=mode), fixture)

    def test_mysql_profile(self):
        ctx = read(self.same / 'probe-context.json')
        fixture = read(self.same / 'probe-fixture.json')
        report.verify_context(dict(ctx, mysql_profile='4g'), fixture)
        for mode in ('', 'default', None, '2g'):
            with self.assertRaisesRegex(ValueError, 'metadata fields'):
                report.verify_context(dict(ctx, mysql_profile=mode), fixture)

    def test_pacing_fixture_gate(self):
        # Source the configuration function only, without starting stage7.
        script = Path(__file__).with_name('social-message-split.sh')
        command = """set -eu
source "$1"
mode=social-hot fanout_restart=0 message_probe=off fanout_enabled=false
message_fanout=$2
configure_message_split
echo "$fanout_enabled $fanout_pacing_enabled"
"""
        for mode, pacing, expected in [('split', None, 'true false'), ('split', 'off', 'true false'),
                ('split', 'on', 'true true'), ('split-control', 'off', 'false false'),
                ('split-control', 'on', None), ('off', 'on', None), ('split', 'true', None), ('split', '', None)]:
            with self.subTest(mode=mode, pacing=pacing):
                env = dict(ETCD_BIN_DIR='unused', SOCIAL_HOT_WORKLOAD='smoke')
                if pacing is not None:
                    env['SOCIAL_HOT_MESSAGE_FANOUT_PACING'] = pacing
                result = subprocess.run(['bash', '-c', command, 'sh', script, mode], env=env,
                                        capture_output=True, text=True, timeout=5)
                if expected:
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertEqual(result.stdout.strip(), expected)
                else:
                    self.assertEqual(result.returncode, 2)
                    with self.assertRaises(ValueError):
                        report.pacing_settings(mode, pacing)

    def test_fanout_pacing_audit(self):
        split_fixture(self.same)
        path = self.same/'probe-context.json'
        legacy = read(path)
        for mode in ('off', 'on'):
            apply_pacing(self.same, mode)
            ctx = read(path)
            result = report.run(self.same)
            self.assertTrue(result['run_valid'], result)
            self.assertEqual(result['fanout']['timings']['db_claim_gap']['count'], 32)
            for metadata in (legacy, dict(legacy, page_spacing_ms=ctx['page_spacing_ms']),
                             dict(ctx, fanout_pacing='off' if mode == 'on' else 'on'),
                             dict(ctx, page_spacing_ms=[False]*8)):
                store(path, metadata)
                self.assertFalse(report.run(self.same)['measurement_valid'])
            store(path, ctx)
            for poller, index, mutation in [('124-0', 0, dict(pacingEnabled=mode != 'on')),
                    ('123-1', -1, dict(pacingEnabled=0)), ('123-1', 1, dict(nextDelayUs=1)),
                    ('123-1', -2, dict(nextDelayUs=1)), ('123-1', 1, dict(dbClaimUs=1)),
                    ('123-1', 1, dict(dbDueUs=None))]:
                trace = next((self.same/'message-traces').glob(f'message-fanout-{poller}-*'))
                rows = list(lines(trace))
                changed = list(rows)
                changed[index] = dict(rows[index], **mutation)
                records(trace, changed)
                self.assertFalse(report.run(self.same)['measurement_valid'])
                records(trace, rows)

    def test_fanout_pacing_comparison(self):
        control = split_fixture(fixture(self.root/'control', 'control'))
        cross = split_fixture(fixture(self.root/'cross', 'cross', 221))
        roots = [control, split_fixture(self.same), cross]
        for root in roots:
            apply_pacing(root, 'off')
        self.assertEqual(report.compare(roots)['fanout_pacing'], 'off')
        apply_pacing(control, 'on')
        self.assertTrue(report.run(control)['run_valid'])
        with self.assertRaisesRegex(ValueError, 'incompatible'):
            report.compare(roots)

    def test_fanout_database_clock(self):
        split_fixture(self.same)
        ctx = read(self.same/'probe-context.json')
        spacing = [180, 185, 191, 197, 202, 208, 214, 220]
        store(self.same/'probe-context.json', dict(ctx, page_spacing_ms=spacing))
        self.assertFalse(report.run(self.same)['measurement_valid'])
        for path in (self.same/'message-traces').glob('message-fanout-*.jsonl'):
            rows = list(lines(path))
            for page in rows[1:-1]:
                i = (page['after']-30000)//2048 if page['after'] else 0
                if page['after'] and page['shard']:
                    i += 1
                due = 1000+i*spacing[page['shard']]*1000
                page.update(dbDueUs=due, dbClaimUs=due)
            records(path, rows)
        result = report.run(self.same)
        self.assertTrue(result['measurement_valid'], result)
        self.assertEqual(result['fanout']['timings']['db_claim_gap']['count'], 32)
        path = next((self.same/'message-traces').glob('message-fanout-123-1-*'))
        rows = list(lines(path))
        for mutation in (dict(dbClaimUs=180999), dict(dbDueUs=180999), dict(dbDueUs=0)):
            changed = list(rows)
            changed[8] = dict(rows[8], **mutation)
            records(path, changed)
            self.assertFalse(report.run(self.same)['measurement_valid'])
        records(path, rows)
        store(self.same/'probe-context.json', ctx)
        self.assertFalse(report.run(self.same)['measurement_valid'])

    def test_missing_or_invalid_records(self):
        worker = next((self.same / 'message-traces').glob('message-worker-123-*'))
        for file, index, change in [
                (worker, -1, None), (worker, 1, dict(offset=1)), (worker, 1, dict(partition=1)),
                (worker, 1, dict(pid=124)), (worker, 3, dict(viewers=0)), (worker, 4, dict(result='timeout')),
                (worker, 6, dict(commitAttempt=2)), (worker, 6, dict(callNs=None)),
                ('probe-kafka.jsonl', -1, dict(final=False)), ('probe-kafka.jsonl', 2, dict(members=['new'])),
                ('probe-kafka.jsonl', 1, dict(groupState='PreparingRebalance')),
                ('probe-visible.jsonl', 0, dict(timeout=True)), ('probe-visible.jsonl', -1, None),
                ('probe-events.jsonl', 0, dict(insertNs=0)), ('probe-events.jsonl', 0, dict(dispatchNs=START-1)),
                ('probe-events.jsonl', 0, dict(dispatchNs=START+1)), ('probe-events.jsonl', 1, dict(error='late')), ('probe-feed.jsonl', 0, dict(firstVisibleNs=0))]:
            with self.subTest(file=file, index=index, change=change):
                path = self.same / file
                original = path.read_text()
                data = list(lines(path))
                if change is None:
                    data.pop(index)
                else:
                    data[index].update(change)
                records(path, data)
                self.assertFalse(report.run(self.same)['run_valid'])
                path.write_text(original)

    def test_concurrent_sql_and_reversed_kafka_order(self):
        # seq 3 can be committed and consumed before seq 2. The worker still
        # has to fetch strictly increasing offsets in its actual timeline.
        path = self.same / 'probe-events.jsonl'
        events = list(lines(path))
        special = events[1]
        special['committedNs'] = START + SECOND + 10*MS
        records(path, events)
        visible = list(lines(self.same / 'probe-visible.jsonl'))
        for row in visible:
            if row['type'] == 'special_post':
                row.update(special, windowStartNs=special['committedNs'],
                           windowEndNs=START+1760*MS, firstVisibleNs=START+1760*MS)
        plans = read(self.same / 'probe-summary.json')['pollPlan']
        records(self.same / 'probe-polls.jsonl', poll_records(plans, visible))
        records(self.same / 'probe-visible.jsonl', visible)
        trace = next((self.same / 'message-traces').glob('message-worker-123-*'))
        rows = list(lines(trace))
        first, post, last = rows[:7], rows[7:-7], rows[-7:-1]
        for row in post:
            row.update(offset=2, kafkaNs=START+1020*MS, atNs=row['atNs']+620*MS)
            if 'startedNs' in row:
                row['startedNs'] += 620*MS
        for row in last:
            row['offset'] = 1
        records(trace, first + last + post + rows[-1:])
        result = report.run(self.same, write=True)
        self.assertTrue(result['run_valid'], result)
        self.assertEqual(result['peak_sql_requests'], 2)
        self.assertEqual([(r['seq'], r['offset']) for r in lines(self.same / 'probe-joined.jsonl')],
                         [(1, 0), (2, 2), (3, 1)])
        for row in post:
            row['offset'] = 1
        records(trace, first + last + post + rows[-1:])
        self.assertFalse(report.run(self.same)['run_valid'])

    def test_concurrent_poll_order_uses_earliest_completion_then_slot(self):
        path = self.same / 'probe-polls.jsonl'
        data = list(lines(path))
        visible_path = self.same / 'probe-visible.jsonl'
        visible = list(lines(visible_path))
        # At 220ms, the 160ms slot completed first with no match. The 200ms
        # slot observed the target. An earlier request finished only at 230ms.
        data[3]['completedNs'] = START + 230*MS
        data[4]['completedNs'] = START + 220*MS
        row = visible[0]
        row.update(polls=4, lastMissNs=START+220*MS)
        records(path, reversed(data))
        records(visible_path, visible)
        result = report.run(self.same)
        self.assertTrue(result['run_valid'], result)
        self.assertGreaterEqual(result['polling']['peak_requests'], 3)
        # An earlier successful response cannot be ignored even if the rest
        # of the previously recorded window still looks plausible.
        data[3].update(items=data[5]['items'], completedNs=START+210*MS)
        records(path, data)
        self.assertFalse(report.run(self.same)['run_valid'])

    def test_before_ack_page_cannot_start_observation(self):
        events = list(lines(self.same / 'probe-events.jsonl'))
        events[0]['committedNs'] = START + 100*MS
        records(self.same / 'probe-events.jsonl', events)
        path = self.same / 'probe-visible.jsonl'
        visible = list(lines(path))
        visible[0].update(events[0], windowStartNs=events[0]['committedNs'])
        polls = poll_records(read(self.same / 'probe-summary.json')['pollPlan'], visible)
        polls[1]['items'] = polls[5]['items']
        records(self.same / 'probe-polls.jsonl', polls)
        records(path, visible)
        result = report.run(self.same)
        self.assertTrue(result['run_valid'], result)
        self.assertEqual(visible[0]['polls'], 3)

    def test_raw_poll_evidence_is_mandatory(self):
        path = self.same / 'probe-polls.jsonl'
        original = list(lines(path))
        item = original[5]['items'][0]
        for i, change in [
            (0, None), (4, dict(scheduledNs=START+159*MS)), (3, dict(dispatchNs=START+160*MS)),
            (3, dict(completedNs=START)), (3, dict(status='saturated', dispatchNs=0)),
            (3, dict(status='late', dispatchNs=0)), (3, dict(status='error')),
            (3, dict(items=None)), (0, dict(items=[item])), (6, dict(items=[item, item])),
            (6, dict(items=[dict(item, targetId=98765)])), (6, dict(items=[dict(item, messageId=808)])),
            (5, dict(items=[])), (6, dict(items=[dict(item, messageId=True)])),
            (0, dict(scheduledNs=START+40*MS)), (3, dict(receiverId=20006)),
        ]:
            with self.subTest(index=i, change=change):
                data = original.copy()
                if change is None:
                    data.pop(i)
                else:
                    data[i] = dict(data[i], **change)
                records(path, data)
                self.assertFalse(report.run(self.same)['run_valid'])
        records(path, original + [original[0]])
        self.assertFalse(report.run(self.same)['run_valid'])
        path.unlink()
        self.assertFalse(report.run(self.same)['run_valid'])

    def test_reconstruct_each_observation_window(self):
        path = self.same / 'probe-visible.jsonl'
        rows = list(lines(path))
        for field in ('firstVisibleNs', 'lastMissNs', 'windowStartNs', 'windowEndNs', 'intervalNs',
                      'missed', 'polls', 'fullPages', 'messageId'):
            with self.subTest(field=field):
                records(path, [dict(rows[0], **{field: rows[0][field]+1})] + rows[1:])
                self.assertFalse(report.run(self.same)['run_valid'])

    def test_tail_slots_and_control_empty_account_reads(self):
        root = fixture(self.root / 'tail', 'control', delay=1250)
        result = report.run(root)
        self.assertTrue(result['run_valid'], result)
        self.assertEqual(result['polling']['totals']['tailSent'], 6)
        path = root / 'probe-polls.jsonl'
        polls = list(lines(path))
        records(path, [r for r in polls if r['receiverId'] != 35001])
        self.assertFalse(report.run(root)['run_valid'])
        records(path, [r for r in polls if r['scheduledNs'] != START+2060*MS])
        self.assertFalse(report.run(root)['run_valid'])
        # A forged summary and matching extra slots after settlement must fail.
        summary = read(root / 'probe-summary.json')
        summary['pollPlan'][1]['tailSent'] += 3
        store(root / 'probe-summary.json', summary)
        for ms in (2260, 2300, 2340):
            due = START+ms*MS
            polls.append(dict(receiverId=20006, scheduledNs=due, dispatchNs=due, completedNs=due+MS,
                              status='ok', items=[]))
        records(path, polls)
        self.assertFalse(report.run(root)['run_valid'])

    def test_detect_false_counts_even_when_summary_looks_consistent(self):
        path = self.same / 'probe-summary.json'
        base = read(path)
        base['pollPlan'][0].update(missed=1, late=1, sent=49)
        base['pollMissed'] = 1
        store(path, base)
        self.assertEqual(report.run(self.same)['reason'], 'raw polling counts disagree')

        # With a real missed slot outside the first target's window, counts
        # agree, but zero missed slots remains a prerequisite for comparison.
        polls = list(lines(self.same / 'probe-polls.jsonl'))
        polls[0].update(status='late', completedNs=START+41*MS, dispatchNs=0)
        records(self.same / 'probe-polls.jsonl', polls)
        self.assertEqual(report.run(self.same)['reason'], 'probe errors or missed polling slots')

    def test_reject_probe_seq_reordering_even_if_ids_match(self):
        path = self.same / 'probe-events.jsonl'
        events = list(lines(path))
        records(path, reversed(events))
        self.assertEqual(report.run(self.same)['reason'], 'event plan mismatch')

    def test_request_concurrency_limit_and_simultaneous_completion(self):
        self.assertEqual(report.peak_requests([(1, 2), (2, 3)], 1), 1)
        with self.assertRaises(report.InvalidEvidence):
            report.peak_requests([(1, 3)]*209, 208)

    def test_bad_json_or_missing_evidence(self):
        path = self.same / 'probe-summary.json'
        for content in ('{', '{"startNs":0, "startNs":1}', '{"startNs":NaN}', '[]'):
            path.write_text(content)
            self.assertFalse(report.run(self.same)['measurement_valid'])
        path.unlink()
        self.assertFalse(report.run(self.same)['measurement_valid'])

    def test_cache_diagnostics_do_not_mask_failed_pages_or_retries(self):
        totals = report.Counter()
        page = dict(viewers=2, committedNs=1, atNs=5, cacheResult="timeout", cacheAttempts=[
            dict(atNs=2, result="timeout", deleted="1?"), dict(atNs=4, result="timeout", deleted="??")],
            cacheCheck=dict(startedNs=6, finishedNs=7, commands=4, first="YN", unread="-C"))
        report.cache_diagnostics(page, totals)
        self.assertEqual((totals["failed_pages"], totals["failed_attempts"], totals["inspection_gets"]), (1, 2, 4))
        self.assertEqual(totals["unconfirmed_del_replies"], 3)
        page.pop('cacheCheck')
        page['cacheAttempts'][1].update(result='ok', deleted='02')
        page['cacheResult'] = 'ok'
        report.cache_diagnostics(page, totals)
        self.assertEqual((totals["failed_pages"], totals["failed_attempts"]), (1, 3))
        page['cacheAttempts'][1]['deleted'] = '2'
        with self.assertRaises(report.InvalidEvidence):
            report.cache_diagnostics(page, totals)

    def test_timeline_rejects_lost_or_reordered_slots_and_wrong_percentile(self):
        path = self.same / 'social-timing-1.tsv'
        rows = path.read_text().splitlines(keepends=True)
        for changed in (rows[1:], rows[::-1], rows + rows[:1]):
            path.write_text(''.join(changed))
            self.assertFalse(report.run(self.same)['measurement_valid'])
        path.write_text(''.join(rows))
        data = read(self.same / 'social-hot.json')
        data['requestGroups']['feed_100']['dispatchP99Ns'] += 1
        store(self.same / 'social-hot.json', data)
        self.assertEqual(report.run(self.same)['reason'], 'HTTP timeline P99')

    def test_threshold_failure_is_not_an_invalid_measurement(self):
        path = self.same / 'social-hot.json'
        data = read(path)
        data['requestGroups']['feed_10'].update(p99_ms=50.000001, p99_ns=50*MS + 1, requestAndValidationP99Ns=49*MS+1)
        http_timeline(self.same, data['requestGroups'])
        store(path, data)
        result = report.run(self.same)
        self.assertTrue(result['measurement_valid'])
        self.assertFalse(result['http_targets_met'])
        self.assertFalse(result['slo_met'])
        data['requestGroups']['feed_10']['p99_ms'] = None
        store(path, data)
        self.assertFalse(report.run(self.same)['measurement_valid'])

    def test_worker_error_marker_and_unknown_lag(self):
        path = self.same / 'worker-2.log'
        path.write_text('HMDP_MESSAGE_BENCH_ERROR')
        self.assertFalse(report.run(self.same)['measurement_valid'])
        path.write_text('')
        path = self.same / 'probe-kafka.jsonl'
        samples = list(lines(path))
        samples[1]['partitions'][0]['oldestAgeNs'] = None
        records(path, samples)
        self.assertFalse(report.run(self.same)['measurement_valid'])

    def test_snapshot_requires_entire_member_id(self):
        path = self.same / 'probe-kafka-after.owners'
        original = path.read_text()
        path.write_text(original.replace('prefix 2', 'prefix 7'))
        self.assertFalse(report.run(self.same)['run_valid'])
        path.write_text(original)
        snapshot = self.same / 'probe-kafka-before.log'
        sample = read(snapshot)
        sample['partitions'][1]['owner'] = 'kafka'
        store(snapshot, sample)
        self.assertFalse(report.run(self.same)['run_valid'])

    def test_snapshot_owner_is_not_offset_evidence(self):
        for phase, lo, hi in [('before', 0, 1), ('after', 0, 0)]:
            with self.subTest(phase=phase):
                path = self.same/f'probe-kafka-{phase}.log'
                original = read(path)
                sample = read(path)
                sample['partitions'][0].update(first=lo, end=hi, committed=hi, lag=0,
                                                 state='caught_up' if hi else 'empty')
                store(path, sample)
                self.assertEqual(report.run(self.same)['reason'], 'snapshot disagrees with observer boundary'
                                 if phase == 'before' else 'Kafka offsets changed after drain')
                store(path, original)
        for phase, start in [('before', START-100*MS), ('after', START+2600*MS)]:
            path = self.same/f'probe-kafka-{phase}.log'
            sample = read(path)
            store(path, dict(sample, startedNs=start, finishedNs=start+MS))
            self.assertEqual(report.run(self.same)['reason'], 'Kafka snapshot order')
            store(path, sample)

    def test_trace_offsets_constrain_observer_timeline(self):
        path = self.same/'probe-kafka.jsonl'
        original = path.read_text()
        for delta, mutation, reason in [
            # First Kafka timestamp is 5ms, fetch at 10ms, commit from 16 to 17ms.
            (2, dict(committed=1), 'Kafka high watermark'),
            (11, dict(end=0, committed=-1), 'Kafka high watermark'),
            (10, dict(committed=1), 'Kafka commit'),
            (18, {}, 'Kafka commit'),
            (8, dict(oldestKafkaNs=START+6*MS), 'oldest record timestamp'),
        ]:
            with self.subTest(delta=delta, mutation=mutation):
                data = list(lines(path))
                s = data[1]
                s.update(startedNs=START+delta*MS, finishedNs=START+(delta+1)*MS)
                p = s['partitions'][0]
                p.update(mutation)
                if 'committed' in mutation:
                    p.update(state='caught_up' if p['end'] else 'empty', lag=0,
                             oldestKafkaNs=None, oldestOffset=None, oldestAgeNs=None)
                else:
                    p['oldestAgeNs'] = s['finishedNs'] - p['oldestKafkaNs']
                records(path, data)
                self.assertIn(reason, report.run(self.same)['reason'])
                path.write_text(original)
        # A sample spanning fetch/ACK may observe the pre-commit value.
        data = list(lines(path))
        data[1].update(finishedNs=START+19*MS, elapsedNs=11*MS)
        data[1]['partitions'][0]['oldestAgeNs'] = 14*MS
        records(path, data)
        self.assertTrue(report.run(self.same)['run_valid'])

    def test_reject_missing_or_inconsistent_http_actions(self):
        path = self.same / 'social-hot.json'
        data = read(path)
        data['requestGroups']['like']['statuses'] = {'503': 60}
        store(path, data)
        self.assertFalse(report.run(self.same)['run_valid'])
        data['requestGroups']['like']['statuses'] = {'200': 60}
        data['requestGroups']['unexpected'] = data['requestGroups'].pop('like')
        store(path, data)
        self.assertFalse(report.run(self.same)['run_valid'])

    def test_poll_misses_tail_and_account_phase(self):
        path = self.same / 'probe-summary.json'
        base = path.read_text()
        for override in [dict(missed=1, sent=49), dict(tailMissed=1), dict(tailSent=999), dict(phaseNs=1), dict(intervalNs=10),
                         dict(tailErrors=1, tailSent=1, lastError='timeout')]:
            data = json.loads(base)
            data['pollPlan'][0].update(override)
            data['pollMissed'] = override.get('missed', 0) + override.get('tailMissed', 0)
            data['pollErrors'] = override.get('tailErrors', 0)
            store(path, data)
            invalid = report.run(self.same)
            self.assertFalse(invalid['run_valid'])
            self.assertEqual(invalid['probe_errors']['pollMissed'], data['pollMissed'])

    def test_order_dispatch_must_match_each_second(self):
        path = self.same / 'seckill-soak.jsonl'
        data = list(lines(path))
        data[0]['dispatchedNs'] += SECOND
        data[0]['finishedNs'] += SECOND
        records(path, data)
        self.assertFalse(report.run(self.same)['run_valid'])

    def test_nearest_rank(self):
        self.assertEqual(report.stats(range(1, 101))['p99_ms'], 99/MS)

    def test_split_pollers_and_serial_comparison(self):
        control = split_fixture(fixture(self.root/'control', 'control'))
        cross = split_fixture(fixture(self.root/'cross', 'cross', 221))
        split_fixture(self.same)
        result = report.run(self.same, write=True)
        self.assertTrue(result['run_valid'], result)
        self.assertEqual(len(result['fanout_pollers']), 6)
        self.assertEqual(result['fanout']['pages'], 40)
        self.assertEqual(result['fanout']['before_kafka_ack'], 1)
        self.assertEqual(result['consumer']['special_post']['enqueue']['count'], 1)
        self.assertNotIn('sql', result['consumer']['special_post'])
        self.assertEqual(result['polling']['main_window_rps'], 65)
        post, = (r for r in lines(self.same/'probe-joined.jsonl') if r['type'] == 'special_post')
        self.assertLess(post['firstClaimNs'], post['enqueuedNs'])
        self.assertGreater(post['fanoutFinishedNs'], post['commitEndNs'])
        self.assertEqual(set(post['sampledReadyNs']), {'30001', '35001', '40000'})
        comparison = report.compare([control, self.same, cross])
        self.assertEqual(comparison['fanout'], 'split')
        self.assertEqual(comparison['groups']['same']['overlap_count'], 0)
        self.assertTrue(comparison['groups']['cross']['worse_over_10_percent'])
        serial = split_fixture(fixture(self.root/'serial', 'same'), 'split-control')
        self.assertEqual(report.run(serial)['consumer']['special_post']['sql']['count'], 40)
        with self.assertRaisesRegex(ValueError, 'incompatible'):
            report.compare([control, serial, cross])

    def test_split_group_commit_and_trace_order(self):
        root = split_fixture(fixture(self.root/'control', 'control', delay=1300))
        path = next((root/'message-traces').glob('message-worker-123-*'))
        source = list(lines(path))
        first, second = source[1:7], source[7:13]
        singleton = list(source)
        singleton[3] = dict(first[2], groupCacheDoneNs=first[2]['atNs'])
        records(path, singleton)
        self.assertFalse(report.run(root)['measurement_valid'])
        at = START + SECOND + 10*MS
        window = dict(firstOffset=0, fetchNs=[at, at+MS//2], fillNs=at+100)
        for i, event in enumerate((first, second)):
            event[0].update(atNs=window['fetchNs'][i])
            event[1].update(window=window, atNs=at+MS+i)
            event[2].update(startedNs=at+(i+2)*MS, execDoneNs=at+(i+2)*MS+2000,
                            groupReadyNs=at+4*MS, groupCommittedNs=at+5*MS,
                            cacheStartedNs=at+(6+i)*MS, atNs=at+(6+i)*MS+3000)
            event[3].update(atNs=event[2]['atNs']+1)
            event[4].update(atNs=at+(8+2*i)*MS)
            event[5].update(atNs=at+(9+2*i)*MS)
        rows = [source[0], first[0], second[0], first[1], second[1], *first[2:4],
                *second[2:4], *first[4:], *second[4:], source[-1]]
        records(path, rows)
        result = report.run(root, write=True)
        self.assertTrue(result['run_valid'], result)
        self.assertEqual(result['message_windows'], dict(windows_with_probes=1, grouped_probes=2, max_window=2))
        joined = list(lines(root/'probe-joined.jsonl'))
        self.assertEqual([j['groupIndex'] for j in joined], [0, 1])
        self.assertEqual([j['fetchNs'] for j in joined], window['fetchNs'])
        # The second trace write need not coincide with the shared pipeline end.
        shared = [dict(r) for r in rows]
        begin, end = rows[5]['cacheStartedNs'], rows[5]['atNs']
        for i in (5, 7):
            shared[i].update(cacheStartedNs=begin, groupCacheDoneNs=end)
        records(path, shared)
        self.assertTrue(report.run(root)['run_valid'])
        for i, changes in ((7, dict(cacheStartedNs=begin+1)), (7, dict(groupCacheDoneNs=end-1)),
                           (7, dict(cacheNs=3001)), (5, dict(groupCacheDoneNs=end+1)),
                           (6, dict(groupCacheDoneNs=end))):
            with self.subTest(shared=i, changes=changes):
                bad = list(shared)
                bad[i] = dict(shared[i], **changes)
                records(path, bad)
                self.assertFalse(report.run(root)['measurement_valid'])
        for i in (5, 7):
            mixed = list(shared)
            mixed[i] = rows[i]
            records(path, mixed)
            self.assertFalse(report.run(root)['measurement_valid'])
        for i, changes in [
                (7, dict(cacheStartedNs=rows[6]['atNs']-1, cacheNs=rows[7]['atNs']-rows[6]['atNs']+1)),
                (2, dict(partition=1)), (2, dict(offset=0)), (2, dict(offset=2)),
                (3, dict(window=dict(window, fetchNs=[at]*9))),
                (3, dict(window=dict(window, fillNs=at-1))),
                (4, dict(window=dict(window, firstOffset=1))),
                (4, dict(window=dict(window, fetchNs=[at, at+2*MS]))),
                (5, dict(groupCommittedNs=at+3*MS)), (5, dict(cacheStartedNs=at+4*MS)),
                (5, dict(execDoneNs=at+4*MS)), (7, dict(groupReadyNs=at+4*MS+1)),
                (7, dict(inserted=False)), (7, dict(cacheNs=2*MS)), (9, dict(commitAttempt=2)),
                (10, dict(result='timeout')), (11, dict(offset=0)), (12, dict(callNs=4*MS))]:
            with self.subTest(index=i, changes=changes):
                bad = list(rows)
                bad[i] = dict(rows[i], **changes)
                records(path, bad)
                self.assertFalse(report.run(root)['measurement_valid'])
        for left, right in ((1, 2), (3, 4), (8, 9), (10, 11)):
            # Keep the clock monotone so ordering must be checked independently.
            bad = [dict(r) for r in rows]
            bad[left], bad[right] = (dict(rows[right], atNs=rows[left]['atNs']),
                                     dict(rows[left], atNs=rows[right]['atNs']))
            records(path, bad)
            self.assertFalse(report.run(root)['measurement_valid'])
        for bad in (rows[:2]+rows[3:], rows[:7]+rows[8:], rows[:10]+rows[11:], rows[:3]+[rows[2]]+rows[3:]):
            records(path, bad)
            self.assertFalse(report.run(root)['measurement_valid'])

    def test_split_boundary_is_fetched_before_previous_handle(self):
        split_fixture(self.same)
        path = next((self.same/'message-traces').glob('message-worker-123-*'))
        rows = list(lines(path))
        # Move the first ordinary fetch and handler immediately ahead of
        # the special post. Its prefetch is the sole permitted lookahead.
        post = rows.pop(7)
        at = post['atNs']
        rows[1]['atNs'] = at - MS//2
        rows[2].update(window=dict(firstOffset=0, fetchNs=[at-MS//2], fillNs=at-MS//2,
                                   nextProbeNs=at), atNs=at+1)
        rows[3].update(startedNs=at+2, atNs=at+10000)
        for i in range(4, 7):
            rows[i]['atNs'] = at+i*10000
        rows.insert(2, post)
        # Audit consumer evidence independently of the synthetic poll clock.
        snapshots = list(lines(self.same/'probe-kafka.jsonl'))
        def inspect():
            records(path, rows)
            result = dict(fixture=read(self.same/'probe-fixture.json'), partitions=[{} for _ in range(3)])
            traces = report.trace_files(self.same, [123,124,125], snapshots[0], snapshots[-1], result)
            events = {e['eventId']: e for e in lines(self.same/'probe-events.jsonl')}
            return report.consume(events, traces, result['fixture'], snapshots[0], snapshots[-1], result)
        self.assertEqual(inspect()[post['eventId']]['fetchNs'], at)
        rows[3]['window'].pop('nextProbeNs')
        with self.assertRaises(report.InvalidEvidence):
            inspect()
        rows[3]['window']['nextProbeNs'] = at+1
        with self.assertRaises(report.InvalidEvidence):
            inspect()

    def test_split_background_fetch_before_first_ack(self):
        # A deadline races a real fetch. Offset 1 has no probe identity
        # but it is the first slot of the transaction containing offset 2.
        first = dict(partitions=[dict(end=0) for _ in range(3)])
        final = dict(partitions=[dict(committed=3) for _ in range(3)])
        late = dict(partition=0, offset=1, fetchNs=3*MS)
        prev = dict(firstOffset=0, fetchNs=[MS], fillNs=MS, background=late)
        current = dict(firstOffset=1, fetchNs=[3*MS, 10*MS], fillNs=10*MS)
        def check(left, right):
            rows = [dict(stage='start', atNs=1)]
            for key, offset, at, window in [('a', 0, 1, left), ('b', 2, 10, right)]:
                fields = dict(eventId=key, type='like', partition=0, offset=offset)
                rows.append(dict(fields, stage='fetch', atNs=at*MS))
                rows.append(dict(fields, stage='handle_start', atNs=(at+2)*MS, window=window))
                batch = dict(fields, stage='batch', atNs=(at+4)*MS)
                if len(window['fetchNs']) > 1:
                    batch.update(startedNs=13*MS, execDoneNs=13*MS+1, sqlNs=1,
                                 groupReadyNs=13*MS+2, groupCommittedNs=13*MS+3,
                                 cacheStartedNs=14*MS-1, cacheNs=1)
                rows.append(batch)
                for i, stage in enumerate(('handle_end','commit_start','commit_end'), 5):
                    rows.append(dict(fields, stage=stage, atNs=(at+i)*MS))
            rows.append(dict(stage='stop', atNs=18*MS))
            counts = defaultdict(int)
            report.verify_message_windows(rows, first, final, counts)
            return counts['grouped_probes']
        self.assertEqual(check(prev, current), 1)
        # A transaction containing only background traffic need not appear.
        self.assertEqual(check(prev, dict(firstOffset=2, fetchNs=[10*MS], fillNs=10*MS)), 0)
        for mutation in (dict(partition=1), dict(offset=0), dict(offset=2), dict(fetchNs=2*MS),
                         dict(fetchNs=3*MS-1), dict(fetchNs=4*MS), dict(payload='private')):
            with self.subTest(mutation=mutation), self.assertRaises(report.InvalidEvidence):
                check(dict(prev, background=dict(late, **mutation)), current)
        with self.assertRaises(report.InvalidEvidence):
            check(dict(prev, nextProbeNs=3*MS), current)
        prev.pop('background')
        with self.assertRaises(report.InvalidEvidence):
            check(prev, current)

    def test_split_trace_tampering(self):
        split_fixture(self.same)
        directory = self.same/'message-traces'
        first = next(directory.glob('message-fanout-125-0-*'))
        rest = next(directory.glob('message-fanout-123-1-*'))
        consumer = next(directory.glob('message-worker-123-*'))
        enqueue = next(i for i, r in enumerate(lines(consumer)) if r['stage'] == 'enqueue')
        for path, i, mutation in [
            (first, 1, None), (rest, -1, None), (rest, 1, dict(result='error')),
            (rest, 1, dict(cacheResult='timeout')), (rest, 1, dict(committedNs=0)),
            (rest, 1, dict(shard=8)), (rest, 1, dict(inserted=False)), (rest, 1, dict(viewers=255)),
            (rest, 1, dict(last=31111)), (rest, 1, dict(shardDone=True)), (rest, -2, dict(jobDone=False)),
            (rest, -3, dict(jobDone=True)), (rest, 8, dict(after=0)), (rest, 1, dict(worker=0)),
            (rest, 1, dict(eventId='alien')), (rest, 1, dict(generation='alien')),
            (first, 1, dict(startedNs=START+510*MS, claimedNs=START+511*MS)),
            (consumer, enqueue, None), (consumer, enqueue, dict(readyNs=START+516*MS)),
            (consumer, enqueue, dict(atNs=START+519*MS)), (consumer, enqueue, dict(stage='batch')),
        ]:
            with self.subTest(path=path.name, i=i, mutation=mutation):
                original = path.read_bytes()
                rows = list(lines(path))
                if mutation is None:
                    rows.pop(i)
                else:
                    rows[i].update(mutation)
                records(path, rows)
                self.assertFalse(report.run(self.same)['measurement_valid'])
                path.write_bytes(original)
        first.unlink()
        self.assertFalse(report.run(self.same)['measurement_valid'])

    def test_split_drains_and_gateway_audit(self):
        split_fixture(self.same)
        for name, change in [('drain-before', dict(pending_jobs=1)), ('drain-after', dict(pending_shards=1)),
                             ('drain-after', dict(mode='split-control')), ('drain-after', dict(wait_ms=120001)),
                             ('drain-after', dict(outbox=1)), ('drain-after', dict(shards=7)),
                             ('drain-after', dict(drained=False)), ('audit', dict(verified_jobs=0)),
                             ('audit', dict(verified_pages=9)), ('audit', dict(verified_shards=7)),
                             ('context', dict(fanout='split-control'))]:
            path = self.same/f'probe-{name}.json'
            before = read(path)
            store(path, dict(before, **change))
            self.assertFalse(report.run(self.same)['run_valid'], change)
            store(path, before)
        self.assertTrue(report.run(self.same)['run_valid'])

    def test_split_final_sql_identity_is_independent(self):
        split_fixture(self.same)
        path = self.same/'probe-sql-messages.jsonl'
        rows = list(lines(path))
        for change in (dict(messageId=rows[1]['messageId']), dict(receiverId=rows[1]['receiverId']),
                       dict(eventId=rows[1]['eventId']), dict(messageId=True), dict(extra='x')):
            records(path, [dict(rows[0], **change), *rows[1:]])
            self.assertFalse(report.run(self.same)['run_valid'], change)
        records(path, rows[1:])
        self.assertFalse(report.run(self.same)['run_valid'])
        # Two special readers have each other's message IDs but the total
        # and the number of unique IDs still agree.
        switched = [dict(r) for r in rows]
        switched[1]['messageId'], switched[2]['messageId'] = switched[2]['messageId'], switched[1]['messageId']
        records(path, switched)
        self.assertEqual(report.run(self.same)['reason'], 'poll message differs from final SQL identity')
        records(path, rows)
        # The visible summary and every raw HTTP response agree with one
        # another, but a replacement ID has no corresponding SQL row.
        visible = list(lines(self.same/'probe-visible.jsonl'))
        polls = list(lines(self.same/'probe-polls.jsonl'))
        old = visible[0]['messageId']
        visible[0]['messageId'] = 987654
        for poll in polls:
            for item in poll['items']:
                if item['messageId'] == old:
                    item['messageId'] = 987654
        records(self.same/'probe-visible.jsonl', visible)
        records(self.same/'probe-polls.jsonl', polls)
        self.assertEqual(report.run(self.same)['reason'], 'poll message differs from final SQL identity')

    def test_split_mixed_job_counts_cannot_compensate(self):
        split_fixture(self.same)
        path = self.same/'probe-audit.json'
        db = read(path)
        for change in [dict(background_posts=54, background_deliveries=54, background_jobs=54, background_shards=54),
                       dict(background_posts=56, background_deliveries=56, background_jobs=56, background_shards=56),
                       dict(verified_shards=7, background_shards=56), dict(verified_jobs=0, background_jobs=56),
                       dict(background_deliveries=54), dict(feed_posts=2), dict(verified_sql_messages=4)]:
            store(path, dict(db, **change))
            self.assertFalse(report.run(self.same)['run_valid'], change)
        store(path, db)
        result = report.run(self.same)
        self.assertTrue(result['run_valid'], result)
        self.assertEqual(result['verified_sql_messages'], 5)
        self.assertEqual(result['sql_drain']['after']['jobs'], 56)
        self.assertEqual(result['sql_drain']['after']['shards'], 63)
        for phase in ('before', 'after'):
            path = self.same/f'probe-drain-{phase}.json'
            original = read(path)
            store(path, dict(original, jobs=original['jobs']+1, shards=original['shards']+1))
            self.assertFalse(report.run(self.same)['run_valid'])
            store(path, original)
        serial = split_fixture(fixture(self.root/'serial', 'same'), 'split-control')
        path = serial/'probe-audit.json'
        store(path, dict(read(path), background_jobs=55, background_shards=55))
        self.assertFalse(report.run(serial)['run_valid'])

    def test_sql_evidence_does_not_repair_visibility_timeout(self):
        split_fixture(self.same)
        path = self.same/'probe-visible.jsonl'
        rows = list(lines(path))
        rows[0].update(timeout=True, messageId=0, firstVisibleNs=0)
        records(path, rows)
        result = report.run(self.same)
        self.assertEqual(result['verified_sql_messages'], 5)
        self.assertFalse(result['measurement_valid'])
        self.assertIn('timeout', result['reason'])

    def test_serial_mode_rejects_fanout_file(self):
        path = self.same/'message-traces'/'message-fanout-123-1-42.jsonl'
        path.touch()
        self.assertFalse(report.run(self.same)['run_valid'])
        split_fixture(self.same, 'split-control')
        self.assertFalse(report.run(self.same)['run_valid'])

    def test_large_split_cursor_order_and_commit_reply_races(self):
        # 100k leaves 212 recipients in each final page. Construct the
        # ranges directly from the eligible receiver set, in reverse order.
        shards = [[] for _ in range(8)]
        for shard in range(8):
            recipients = [uid for uid in range(30001, 130001) if uid%8 == shard]
            for i in range(0, len(recipients), 256):
                group = recipients[i:i+256]
                done = group[-1] == recipients[-1]
                started = 100 + i + shard
                commit = started + (300 if i == 0 else 4)
                shards[shard].insert(0, dict(after=recipients[i-1] if i else 0, last=group[-1],
                    viewers=len(group), inserted=True, shardDone=done, jobDone=done and shard == 7,
                    cacheResult='ok', startedNs=started, claimedNs=started+1, readyNs=started+2,
                    committedNs=commit, atNs=commit+2))
        job = dict(enqueueReadyNs=100, insertNs=1, pages=0, sampledReadyNs={}, sampledPageStartNs={})
        report.fanout_job(job, shards, 100000, defaultdict(list))
        self.assertEqual(job['pages'], 392)
        self.assertEqual(set(job['sampledReadyNs']), {30001, 80001, 130000})
        # A duplicate terminal page cannot be counted as another success.
        shards[0].append(shards[0][0])
        with self.assertRaisesRegex(ValueError, 'cursor'):
            report.fanout_job(job, shards, 100000, defaultdict(list))


if __name__ == '__main__':
    unittest.main()
