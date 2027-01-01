"""Offline audit of stage7 message probes. Compare raw run directories, never summaries alone."""
import argparse
import hashlib
import json
import os
import re
import sys
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from pathlib import Path

SECOND = 1_000_000_000
MS = 1_000_000
GROUPS = ('control', 'same', 'cross')
CHECKS = set('social_load sampler load_end orders probe kafka observer delivery inventory counters inbox after budget workers'.split())
LOAD = dict(gateways=2, social_rpc=2, load_processes=2, clients_per_process=48, social_rps=360,
            orders_per_second=5, warm_messages=1200, static_profiles=True)
# Only these numeric/boolean switches are safe to retain alongside benchmark evidence.
SETTINGS = dict(SOCIAL_HOT_BLOGS=1000000, SOCIAL_HOT_COMMENTS=100000, SOCIAL_HOT_SEED_POSTS=0,
                SOCIAL_PULL_MIN_FOLLOWERS=10000, SOCIAL_WRITE_CONCURRENCY=12, SOCIAL_FANOUT_WORKERS=2,
                SOCIAL_OUTBOX_BATCH=32, SOCIAL_COUNTER_BUCKET_COUNT=16, SOCIAL_COUNTER_BUCKET_HASH='false',
                SOCIAL_BALANCED_FANOUT='false', SOCIAL_COUNTER_BUCKETS='true', MYSQL_MAX_OPEN_CONNS=20,
                GOMAXPROCS=0, KAFKA_CONSUMER_WORKERS=3, KAFKA_RELAY_WORKERS=4, KAFKA_RELAY_BATCH=1,
                KAFKA_ORDER_COMMIT_BATCH=1, KAFKA_ORDER_PROCESS_CONCURRENCY=0, KAFKA_ORDER_MYSQL_BATCH='false',
                REDIS_POOL_SIZE=32, REDIS_POOL_TIMEOUT='300ms', SECKILL_PENDING_TIMEOUT='15m',
                SECKILL_AUDIT_INTERVAL='1m', STAGE09_SHOP_CONNECTIONS=20)


class InvalidEvidence(ValueError):
    pass


def require(ok, reason):
    if not ok:
        raise InvalidEvidence(reason)


def number(value, minimum=0):
    require(type(value) is int and value >= minimum, 'invalid integer')
    return value


def unique(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, 'duplicate field')
        result[key] = value
    return result


def decode(text):
    obj = json.loads(text, object_pairs_hook=unique)
    require(isinstance(obj, dict), 'expected JSON object')
    # Reject NaN and infinity, including overflowed exponents.
    json.dumps(obj, allow_nan=False)
    return obj


def read(path):
    return decode(path.read_text())


def lines(path):
    with path.open() as stream:
        for line in stream:
            require(line.endswith('\n'), 'truncated JSONL')
            yield decode(line)


def store(path, obj):
    tmp = path.with_suffix('.tmp')
    tmp.write_text(json.dumps(obj, indent=2, allow_nan=False) + '\n')
    tmp.replace(path)


def stats(durations):
    values = sorted(durations)
    if not values:
        return dict(count=0, p99_ms=None)
    require(values[0] >= 0, 'negative duration')
    return dict(count=len(values), p99_ms=values[(99 * len(values) - 1) // 100] / MS,
                max_ms=values[-1] / MS, total_ms=sum(values) / MS)


def valid_settings(settings):
    if set(settings) != set(SETTINGS):
        return False
    for name, value in settings.items():
        pattern = '[0-9]+'
        if name.endswith(('_TIMEOUT', '_INTERVAL')):
            pattern = r'(?:[0-9]+(?:[.][0-9]+)?(?:ns|us|µs|ms|s|m|h))+'
        elif SETTINGS[name] in ('true', 'false'):
            pattern = 'true|false'
        if not re.fullmatch(pattern, value):
            return False
    return True


def pacing_settings(mode, pacing):
    require(pacing in ('off', 'on') and (pacing == 'off' or mode == 'split'), 'invalid fanout pacing mode')
    if mode != 'split':
        return {}
    spacing = [180, 185, 191, 197, 202, 208, 214, 220] if pacing == 'on' else [0]*8
    return dict(fanout_pacing=pacing, page_spacing_ms=spacing)


def context(root, redis, pids):
    settings = {k: os.getenv(k) or str(default) for k, default in SETTINGS.items()}
    require(valid_settings(settings), 'invalid benchmark setting')
    digest = hashlib.sha256()
    for path in [root / binary for binary in ('social-worker', 'social-rpc', 'gateway', 'message-probe', 'trade-rpc', 'trade-worker')] + [
            Path('scripts/social_hot.py'), Path('scripts/seckill-soak.py')]:
        with path.open('rb') as source:
            for chunk in iter(lambda: source.read(1024 * 1024), b''):
                digest.update(chunk)
    ctx = dict(redis=redis, pids=pids, workload=LOAD, settings=settings, build=digest.hexdigest())
    session = os.getenv('SOCIAL_HOT_SESSION_REDIS', 'shared')
    require(session in ('shared', 'always'), 'invalid session Redis mode')
    if session != 'shared':
        ctx['session_redis'] = session
    profile = os.getenv('SOCIAL_HOT_MYSQL_PROFILE', 'default')
    require(profile in ('default', '4g'), 'invalid MySQL profile')
    if profile == '4g':
        require((root/'social-mysql-profile.tsv').read_text() == '4294967296\t4294967296\t1\t1\n',
                'incorrect MySQL profile')
        ctx['mysql_profile'] = profile
    mode = os.getenv('SOCIAL_HOT_MESSAGE_FANOUT') or 'off'
    if mode != 'off':
        require(mode in ('split', 'split-control'), 'invalid message fanout mode')
        ctx['fanout'] = mode
    ctx.update(pacing_settings(mode, os.getenv('SOCIAL_HOT_MESSAGE_FANOUT_PACING', 'off')))
    store(root / 'probe-context.json', ctx)


def verify_context(ctx, fixture):
    pids = ctx['pids']
    require(len(pids) in (1, 3) and len(set(pids)) == len(pids) and all(number(p, 1) for p in pids), 'worker PIDs')
    split = 'Fanout' in fixture
    # The original shared-session artifacts have no dedicated Redis field.
    session = {'session_redis'} if ctx.get('session_redis') == 'always' else set()
    profile = {'mysql_profile'} if ctx.get('mysql_profile') == '4g' else set()
    # Historical split runs either predate DB clocks or used fixed spacing.
    # New runs also bind the requested policy to every poller, even idle ones.
    spacing = set()
    if ctx.get('fanout') == 'split' and ('fanout_pacing' in ctx or 'page_spacing_ms' in ctx):
        expected = pacing_settings('split', ctx.get('fanout_pacing', 'on'))
        values = ctx.get('page_spacing_ms')
        require(values == expected['page_spacing_ms'] and all(type(v) is int for v in values),
                'invalid fanout spacing metadata')
        spacing.add('page_spacing_ms')
        if 'fanout_pacing' in ctx:
            spacing.add('fanout_pacing')
    require(set(ctx) == {'redis', 'pids', 'workload', 'settings', 'build'} | session | profile | spacing | ({'fanout'} if split else set()) and
            set(fixture) == {'Seconds', 'Rate', 'SpecialEvery', 'Group', 'Followers', 'Port'} |
            ({'Fanout'} if split else set()), 'metadata fields')
    if split:
        require(ctx['fanout'] == fixture['Fanout'] and ctx['fanout'] in ('split', 'split-control'), 'fanout mode mismatch')
    require(ctx['redis'] in ('shared', 'cache', 'always') and ctx['workload'] == LOAD and
            re.fullmatch('[0-9a-f]{64}', ctx['build']) and valid_settings(ctx['settings']), 'invalid context')
    require(fixture['Group'] in GROUPS and number(fixture['Followers']) in (10000, 100000)
            and 2 <= number(fixture['Seconds']) <= 900 and 1 <= number(fixture['Rate']) <= 8
            and 2 <= number(fixture['SpecialEvery']) <= 3600 and 1024 <= number(fixture['Port']) <= 65504,
            'invalid fixture')


def http_timeline(root, start, planned, groups):
    # The two processes own alternating sequence numbers. Recompute each
    # numerator and rank independently, including slot and scheduler misses.
    samples = defaultdict(list)
    statuses, missed = defaultdict(Counter), defaultdict(Counter)
    for process in range(2):
        expected = range(process, planned, 2)
        count = 0
        with (root / f'social-timing-{process}.tsv').open(encoding='ascii') as stream:
            for line in stream:
                require(line.endswith('\n') and count < len(expected), 'truncated or extra HTTP record')
                seq, action, due, dispatch, end, status, result = line.rstrip('\n').split('\t')
                seq, due, dispatch, end, status = map(int, (seq, due, dispatch, end, status))
                require(seq == expected[count] and due == start + seq * SECOND // 360
                        and action in groups and end >= due, 'HTTP operation schedule')
                count += 1
                if result in ('slotFull', 'schedulerLate'):
                    require(dispatch == status == 0 and (result == 'slotFull' or end > due + 250*MS),
                            'invalid missed HTTP operation')
                    missed[action][result] += 1
                    continue
                require(due <= dispatch <= end and result in ('ok', 'error'), 'HTTP request window')
                statuses[action][str(status)] += 1
                if result == 'ok':
                    require(status == (201 if action == 'comment' else 200), 'invalid HTTP success')
                    samples[action].append((end - due, dispatch - due, end - dispatch))
        require(count == len(expected), 'missing HTTP operation')
    for action, row in groups.items():
        require(statuses[action] == row['statuses'] and len(samples[action]) == row['success']
                and all(missed[action][k] == row[k] for k in ('slotFull', 'schedulerLate')), 'HTTP timeline counts')
        rank = (99 * row['success'] - 1) // 100
        for col, name in enumerate(('p99_ns', 'dispatchP99Ns', 'requestAndValidationP99Ns')):
            require(sorted(sample[col] for sample in samples[action])[rank] == number(row[name]), 'HTTP timeline P99')


def http_report(root, seconds, report, write):
    data = read(root / 'social-hot.json')
    planned = 360 * seconds
    require(data['mode'] == 'combined' and data['offered_rps'] == 360 and data['seconds'] == seconds
            and data['load_processes'] == 2 and data['planned'] == planned, 'combined workload')
    totals = Counter()
    fields = 'planned attempted success slotFull schedulerLate httpErrors transportErrors invalidResponses dropped sentErrors failures'.split()
    actions = {'publish', 'comment', 'comment_depth', 'like', 'detail'}
    actions.update(f'{kind}_{n}' for kind in ('feed', 'messages') for n in (10, 100, 500, 2000))
    require(set(data['requestGroups']) == actions and set(data['droppedByGroup']) == actions, 'missing combined action')
    for action, row in data['requestGroups'].items():
        totals.update({key: number(row[key]) for key in fields})
        statuses = row['statuses']
        require(all(re.fullmatch('0|[1-5][0-9]{2}', code) and number(n, 1) for code, n in statuses.items()),
                'invalid HTTP status')
        ok = sum(n for code, n in statuses.items() if code.startswith('2'))
        require(row['success'] > 0 and row['success'] <= statuses.get('201' if action == 'comment' else '200', 0)
                and ok == row['success'] + row['invalidResponses'] and row['transportErrors'] == statuses.get('0', 0)
                and row['httpErrors'] == sum(statuses.values()) - ok - row['transportErrors']
                and number(row['p99_ns'], 1) / MS == row['p99_ms']
                and row['dropped'] == number(data['droppedByGroup'][action]), 'HTTP status or latency mismatch')
        require(row['attempted'] == sum(statuses.values()) and
                row['dropped'] == row['slotFull'] + row['schedulerLate'] and
                row['sentErrors'] == row['httpErrors'] + row['transportErrors'] + row['invalidResponses'] and
                row['attempted'] == row['success'] + row['sentErrors'] and
                row['planned'] == row['attempted'] + row['dropped'] and
                row['failures'] == row['dropped'] + row['sentErrors'], 'combined count mismatch')
    require(all(number(data[key]) == totals[key] for key in fields)
            and type(data['failureRate']) in (int, float) and data['failureRate'] == totals['failures'] / planned, 'combined totals')
    http_timeline(root, int((root / 'probe-start-ns').read_text()), planned, data['requestGroups'])
    limits = {}
    rows = ['group\tsuccess\tp99_ms\ttarget_ms\tmet']
    for kind, target in [('feed', 50), ('messages', 200)]:
        for n in (10, 100, 500, 2000):
            key = f'{kind}_{n}'
            row = data['requestGroups'][key]
            p99 = row['p99_ms']
            require(row['success'] and type(p99) in (int, float) and p99 >= 0, 'missing HTTP samples')
            limits[key] = row['p99_ns'] <= target * MS
            rows.append(f"{key}\t{row['success']}\t{p99}\t{target}\t{limits[key]}")
    if write:
        (root / 'probe-latency.tsv').write_text('\n'.join(rows) + '\n')
    budget = totals['failures'] * 1000 <= planned
    report.update(combined=dict(totals, failureRate=data['failureRate'], success_per_second=totals['success']/seconds),
                  budget_met=budget, latency_met=limits,
                  http_targets_met=budget and all(limits.values()))


def order_report(root, start, seconds, report):
    rows = list(lines(root / 'seckill-soak.jsonl'))
    totals = rows.pop()
    require(len(rows) == number(totals['planned']) == 5 * seconds and totals['startNs'] == start
            and totals['endNs'] == start + seconds * SECOND, 'order plan')
    dispatch, outcomes, confirmations = Counter(), Counter(), Counter()
    delays = []
    for seq, row in enumerate(rows, 1):
        second = (seq-1) // 5
        due = start + second * SECOND
        require(number(row['sequence']) == seq and row['scheduledNs'] == due, 'order sequence')
        sent = row['dispatchedNs']
        result = row['result']
        require(result in ('accepted', 'http_error', 'invalid', 'transport', 'timeout', 'missed'), 'order outcome')
        outcomes[result] += 1
        if sent is None:
            require(result == 'missed', 'missing dispatch')
        else:
            require(due <= number(sent) < due + SECOND and number(row['finishedNs']) >= sent
                    and result != 'missed', 'order outside scheduled second')
            dispatch[(sent - start) // SECOND] += 1
            delays.append(sent - due)
        if result == 'accepted':
            require(number(row['status']) == 202, 'order response')
        outcome = row['confirmation']
        if seq % 5 == 1:
            require(outcome in ('confirmed', 'error', 'timeout', 'not_accepted')
                    and (outcome == 'not_accepted') == (result != 'accepted'), 'missing confirmation sample')
            confirmations[outcome] += 1
        else:
            require(outcome is None, 'extra confirmation sample')
        if outcome == 'confirmed':
            require(sent <= number(row['confirmedNs']) < sent + 4 * SECOND, 'confirmation timing')
        else:
            require(row['confirmedNs'] is None, 'unexpected confirmation time')
    expected = dict(requests=len(delays), accepted=outcomes['accepted'], errors=len(delays)-outcomes['accepted'],
                    missed=outcomes['missed'], timeouts=outcomes['timeout'], confirmationSamples=confirmations['confirmed'],
                    confirmationMissing=seconds-confirmations['confirmed'])
    report.update(orders_accepted=outcomes['accepted'], orders=dict(**expected, outcomes=outcomes,
                  confirmations=confirmations, dispatch_delay=stats(delays),
                  seconds_at_target=sum(n == 5 for n in dispatch.values())))
    require(all(number(totals[k]) == v for k, v in expected.items()) and outcomes['accepted'] == 5 * seconds
            and all(dispatch[i] == 5 for i in range(seconds)), 'order dispatch or acceptance incomplete')


def kafka(root, pids, start, end, report, timeline=None):
    owners = []
    snapshots = {}
    for phase in ('before', 'after'):
        text = (root / f'probe-kafka-{phase}.owners').read_text().splitlines()
        require(len(text) == 3 and all(line.startswith(f'{i} ') for i, line in enumerate(text)), 'Kafka owner list')
        current = [line.split(' ', 1)[1] for line in text]
        require(all(x and x != '-' for x in current) and len(set(current)) == len(pids)
                and (not owners or owners == current), 'Kafka ownership changed')
        owners = current
        snapshot = read(root / f'probe-kafka-{phase}.log')
        snapshots[phase] = snapshot
        require(snapshot['groupState'] == 'Stable' and not snapshot.get('error')
                and sorted(snapshot['members']) == sorted(set(owners)) and len(snapshot['partitions']) == 3
                and snapshot['final'] is False and number(snapshot['elapsedNs']) <= SECOND
                and 0 <= number(snapshot['finishedNs'], 1) - number(snapshot['startedNs'], 1) <= SECOND
                and (snapshot['finishedNs'] <= start if phase == 'before' else snapshot['startedNs'] >= end),
                'invalid broker snapshot')
        for i, p in enumerate(snapshot['partitions']):
            lo, hi, committed = number(p['first']), number(p['end']), number(p['committed'], -1)
            require(number(p['partition']) == i and p['owner'] == current[i] and not p.get('error')
                    and number(p['lag']) == 0 and hi >= lo and (committed == hi or committed == -1 and hi == lo)
                    and p['state'] == ('empty' if lo == hi else 'caught_up')
                    and all(p[k] is None for k in ('oldestOffset', 'oldestKafkaNs', 'oldestAgeNs')),
                    'snapshot not drained')
    peaks = [dict(partition=i, owner=owner, max_lag=0, max_oldest_age_ms=None) for i, owner in enumerate(owners)]
    previous = None
    for count, sample in enumerate(lines(root / 'probe-kafka.jsonl'), 1):
        begin, finish = number(sample['startedNs'], 1), number(sample['finishedNs'], 1)
        require(not sample.get('error') and sample['groupState'] == 'Stable' and
                sorted(sample['members']) == sorted(set(owners)) and len(sample['partitions']) == 3 and
                type(sample['final']) is bool and 0 <= finish - begin <= SECOND and
                number(sample['elapsedNs']) <= SECOND, 'Kafka sample or membership invalid')
        if previous is None:
            require(finish <= start, 'missing Kafka warmup')
            first = sample
        else:
            require(not previous['final'] and previous['finishedNs'] <= begin and
                    0 < begin - previous['startedNs'] <= 2 * SECOND, 'Kafka sample gap')
        for i, p in enumerate(sample['partitions']):
            lo, hi, committed = number(p['first']), number(p['end']), number(p['committed'], -1)
            offset = max(lo, committed)
            require(not p.get('error') and number(p['partition']) == i and p['owner'] == owners[i]
                    and (committed == -1 or committed >= lo) and number(p['lag']) == hi - offset,
                    'invalid Kafka offsets or assignment')
            if begin >= snapshots['after']['finishedNs']:
                require(all(p[k] == snapshots['after']['partitions'][i][k] for k in ('first', 'end', 'committed')),
                        'Kafka offsets changed after drain')
            if previous:
                require(lo == previous['partitions'][i]['first']
                        and all(p[k] >= previous['partitions'][i][k] for k in ('end', 'committed')),
                        'Kafka offset regression')
            if p['lag']:
                require(p['state'] == ('uncommitted' if committed == -1 else 'pending')
                        and number(p['oldestOffset']) == offset
                        and number(p['oldestAgeNs']) == finish - number(p['oldestKafkaNs'], 1), 'unknown lag age')
                peaks[i]['max_lag'] = max(peaks[i]['max_lag'], p['lag'])
                peaks[i]['max_oldest_age_ms'] = max(peaks[i]['max_oldest_age_ms'] or 0, p['oldestAgeNs'] / MS)
            else:
                require(p['state'] == ('empty' if hi == lo else 'caught_up') and
                        all(p[k] is None for k in ('oldestOffset', 'oldestAgeNs', 'oldestKafkaNs')), 'false empty sample')
        previous = sample
        if timeline is not None:
            timeline.append(sample)
    require(previous and previous['final'] and previous['startedNs'] >= end and
            all(p['lag'] == 0 for sample in (first, previous) for p in sample['partitions']), 'missing Kafka drain')
    # The harness snapshots a quiet group before launching the observer,
    # then drains and snapshots again before signalling its final sample.
    require(snapshots['before']['finishedNs'] <= first['startedNs'] and
            snapshots['after']['finishedNs'] <= previous['startedNs'], 'Kafka snapshot order')
    for phase, boundary in (('before', first), ('after', previous)):
        require(all(p[k] == boundary['partitions'][i][k]
                    for i, p in enumerate(snapshots[phase]['partitions'])
                    for k in ('first', 'end', 'committed')), 'snapshot disagrees with observer boundary')
    report.update(kafka_samples=count, partitions=peaks, assignment_evidence='sampled about once per second')
    return first, previous


def kafka_trace_coverage(timeline, traces, events, drained_ns):
    # OffsetFetch precedes ListOffsets. Their precise observation instants
    # are unknown, so compare against the bounds of the whole sample.
    for partition in range(3):
        parts = [s['partitions'][partition] for s in timeline]
        ends = [p['end'] for p in parts]
        commits = [p['committed'] for p in parts]
        created = {}
        for key, rows in traces.items():
            fetch = rows[0]
            if fetch['partition'] != partition:
                continue
            offset = fetch['offset']
            created[offset] = fetch['kafkaNs']
            present = bisect_right(ends, offset)
            ack = bisect_right(commits, offset)
            require(0 < present <= ack < len(parts), 'trace outside broker coverage')
            require(timeline[present-1]['startedNs'] <= fetch['atNs'] and
                    max(fetch['kafkaNs'], events[key]['commitStartNs']) <= timeline[present]['finishedNs'],
                    'trace contradicts Kafka high watermark')
            require(timeline[ack-1]['startedNs'] <= rows[-1]['atNs'] and
                    rows[-2]['atNs'] <= min(timeline[ack]['finishedNs'], drained_ns), 'trace contradicts Kafka commit')
        for p in parts:
            if p['oldestOffset'] in created:
                require(p['oldestKafkaNs'] == created[p['oldestOffset']], 'Kafka oldest record timestamp mismatch')


def plan(fixture, start):
    """Control omits special sends but retains the same sequence gaps and targets."""
    rate, seq = fixture['Rate'], 0
    for index in range(rate * fixture['Seconds']):
        at = start + index * SECOND // rate
        if index % (rate * fixture['SpecialEvery']) == rate:
            seq += 1
            if fixture['Group'] != 'control':
                yield seq, 'special_post', 0, int(fixture['Group'] == 'cross'), at - SECOND // (2 * rate)
        seq += 1
        yield seq, 'like', 20005 + index % 2, 0, at


def peak_requests(requests, limit):
    # A response finishing at the same instant as a dispatch frees its slot.
    changes = Counter()
    for sent, finished in requests:
        changes[sent] += 1
        changes[finished] -= 1
    active = peak = 0
    for at in sorted(changes):
        active += changes[at]
        peak = max(active, peak)
    require(peak <= limit and active == 0, 'probe concurrency exceeded')
    return peak


def production(root, fixture, start, summary, report):
    events = list(lines(root / 'probe-events.jsonl'))
    expected = list(plan(fixture, start))
    followers, group = fixture['Followers'], fixture['Group']
    ordinary = fixture['Rate'] * fixture['Seconds']
    special = len(expected) - ordinary
    require(len(expected) == len(events) == number(summary['planned']) == number(summary['committed'])
            and summary['ordinaryPlanned'] == ordinary and summary['startNs'] == start, 'production coverage')
    for event, (seq, kind, receiver, partition, at) in zip(events, expected):
        require(re.fullmatch(f'p7-{group}-{followers}-{seq:06d}-[0-9]+', event['eventId']) and
                event['type'] == kind and number(event['seq']) == seq and number(event['partition']) == partition
                and number(event['receiverId']) == receiver and event['senderId'] == (20002 if receiver else 20001)
                and number(event['targetId']) == 100000000 + seq and number(event['scheduledNs']) == at, 'event plan mismatch')
        require(not event.get('error') and at <= number(event['dispatchNs']) <= number(event['insertNs']) <= at + 250 * MS
                and event['insertNs'] <= number(event['commitStartNs']) <= number(event['committedNs']), 'insert timing')
    report['peak_sql_requests'] = peak_requests(((e['dispatchNs'], e['committedNs']) for e in events), 8)
    count = ordinary + special * followers
    db = read(root / 'probe-audit.json')
    require(number(db['expected']) == number(db['delivered']) == count and
            all(number(db[k]) == 0 for k in ('pending', 'missing', 'unexpected', 'mismatched'))
            and db['issues'] in (None, []), 'delivery audit')
    report.update(ordinary_planned=ordinary, special_planned=special, audited_deliveries=count)
    return {e['eventId']: e for e in events}


def verify_message_windows(records, first, final, counts):
    """Replay one split consumer, including the single prefetched boundary.

    Slots without an event ID are background traffic. Offsets for all slots
    are implicit from firstOffset. Never reorder probe rows to fit a window.
    """
    cursor, pending = 1, None
    last_ack = records[0]['atNs']
    watermark = {}
    background = None
    while cursor < len(records)-1 or pending is not None:
        fetched = [] if pending is None else [pending]
        held = pending is not None
        pending = None
        while records[cursor]['stage'] == 'fetch':
            fetched.append(records[cursor])
            cursor += 1
            require(len(fetched) <= 8, 'too many pending fetches')
        require(fetched and records[cursor]['stage'] == 'handle_start', 'missing split handle')
        window = records[cursor]['window']
        part = number(fetched[0]['partition'])
        offset = number(window['firstOffset'])
        stamps = window['fetchNs']
        size = len(stamps)
        require(isinstance(stamps, list) and 1 <= size <= 8 and
                first['partitions'][part]['end'] <= offset and offset + size <= final['partitions'][part]['committed']
                and offset >= watermark.get(part, 0), 'split group bounds')
        # A non-probe held past the fill deadline can lead the next
        # transaction. Match its exact identity and time, or account for
        # its offset in an intervening background-only transaction.
        carried = False
        if background is not None:
            prev_part, prev_offset, prev_at = background
            background = None
            if (part, offset) == (prev_part, prev_offset):
                require(not held and fetched[0]['type'] == 'like' and fetched[0]['offset'] > offset
                        and stamps[0] == prev_at, 'background boundary mismatch')
                carried = True
            else:
                require(prev_part != part or offset > prev_offset, 'background offset regression')
                watermark[prev_part] = prev_offset + 1
        watermark[part] = offset + size
        require(last_ack <= records[cursor]['atNs'] and
                (held or carried or last_ack <= number(stamps[0], 1)) and
                number(stamps[0], 1) <= stamps[-1] <= records[cursor]['atNs'], 'split fetch clock')
        if held:
            require(fetched[0]['offset'] == offset, 'lost prefetched boundary')
        ordinary = fetched[0]['type'] == 'like'
        fields = {'firstOffset', 'fetchNs'}
        if ordinary:
            fields.add('fillNs')
            fill = number(window['fillNs'], 1)
            require(max(stamps[0], last_ack) <= fill <= records[cursor]['atNs']
                    and all(fill <= number(t, 1) <= fill + MS for t in stamps[1:])
                    and stamps == sorted(stamps), 'split fill window')
            if 'nextProbeNs' in window:
                fields.add('nextProbeNs')
                pending = fetched.pop()
                at = number(window['nextProbeNs'], 1)
                require(fetched and size < 8 and max(fill, stamps[-1]) <= at == pending['atNs']
                        and (pending['type'] != 'like' or pending['partition'] != part or
                             pending['offset'] != offset + size or at > fill + MS),
                        'invalid prefetched boundary')
            elif 'background' in window:
                fields.add('background')
                entry = window['background']
                require(isinstance(entry, dict) and set(entry) == {'partition','offset','fetchNs'},
                        'background metadata')
                p, pos, at = number(entry['partition']), number(entry['offset']), number(entry['fetchNs'], 1)
                require(size < 8 and p < 3 and first['partitions'][p]['end'] <= pos < final['partitions'][p]['committed']
                        and pos >= watermark.get(p, 0) and max(fill, stamps[-1]) <= at <= records[cursor]['atNs']
                        and (p != part or pos != offset + size or at > fill + MS), 'invalid background boundary')
                background = p, pos, at
        else:
            require(size == 1, 'special post in ordinary transaction')
        require(set(window) == fields, 'split window metadata')
        keys = []
        for row in fetched:
            index = number(row['offset']) - offset
            require(row['partition'] == part and row['type'] == fetched[0]['type']
                    and 0 <= index < size and row['atNs'] == stamps[index], 'split fetch membership')
            keys.append(row['eventId'])

        def take(stage, key):
            nonlocal cursor
            row = records[cursor]
            require(row['stage'] == stage and row['eventId'] == key, 'split execution order')
            cursor += 1
            return row

        for key in keys:
            require(take('handle_start', key)['window'] == window, 'split group metadata')
        last_sql = previous_cache = records[cursor-1]['atNs']
        transaction = None
        for key in keys:
            batch = take('batch' if ordinary else 'enqueue', key)
            if size > 1:
                ready, committed, cache = (number(batch[k], 1) for k in
                                           ('groupReadyNs', 'groupCommittedNs', 'cacheStartedNs'))
                execution, done = number(batch['startedNs'], 1), number(batch['execDoneNs'], 1)
                cache_ns = number(batch['cacheNs'])
                shared = None
                if 'groupCacheDoneNs' in batch:
                    # One real pipeline interval for the transaction, even when
                    # writing the individual trace records takes additional time.
                    cache_end = number(batch['groupCacheDoneNs'], 1)
                    shared = (cache, cache_end, cache_ns)
                else:
                    # Older workers issued DEL after the preceding handle_end.
                    require(previous_cache <= cache, 'overlapping serial invalidations')
                    cache_end = batch['atNs']
                timing = (ready, committed, shared)
                require(last_sql <= execution <= done <= ready <= committed <= cache <= cache_end <= batch['atNs']
                        and (transaction is None or transaction == timing)
                        and abs(done - execution - number(batch['sqlNs'])) < MS
                        and abs(cache_end - cache - cache_ns) < MS,
                        'split transaction timing')
                last_sql, transaction = done, timing
            else:
                require(not {'groupReadyNs', 'groupCommittedNs', 'execDoneNs', 'cacheStartedNs',
                             'groupCacheDoneNs'}.intersection(batch), 'transaction evidence on singleton')
            previous_cache = take('handle_end', key)['atNs']
        for key in keys:
            take('commit_start', key)
            last_ack = take('commit_end', key)['atNs']
        counts['windows_with_probes'] += 1
        counts['grouped_probes'] += len(keys) if size > 1 else 0
        counts['max_window'] = max(counts['max_window'], size)
    require(cursor == len(records)-1, 'incomplete split transaction')


def trace_files(root, pids, first, final, report):
    directory = root / 'message-traces'
    for index in range(1, len(pids) + 1):
        log = 'worker.log' if index == 1 else f'worker-{index}.log'
        with (root / log).open('rb') as stream:
            require(not any(b'HMDP_MESSAGE_BENCH_ERROR' in line for line in stream), 'worker trace failure')
    paths = sorted(directory.glob('message-worker-*.jsonl'))
    require(len(paths) == len(pids) and not list(directory.glob('*.error')), 'trace files')
    traces = defaultdict(list)
    seen, pid_by_partition, last_offset = set(), {}, {}
    errors = Counter(handle_retries=0, commit_retries=0, trace_errors=0, trace_timeouts=0)
    report['worker_errors'] = errors
    split = report['fixture'].get('Fanout') == 'split'
    if split:
        report['message_windows'] = Counter(windows_with_probes=0, grouped_probes=0, max_window=0)
    for path in paths:
        records = list(lines(path))
        pid = number(records[0]['pid'], 1)
        gen = records[0]['generation']
        require(re.fullmatch(f'{pid}-[0-9]+', gen) and path.name == f'message-worker-{gen}.jsonl'
                and pid in pids and pid not in seen, 'worker identity')
        seen.add(pid)
        require(records[0]['stage'] == 'start' and records[-1]['stage'] == 'stop' and
                records[0]['atNs'] <= first['startedNs'] and records[-1]['atNs'] >= final['finishedNs'],
                'worker lifetime')
        previous, current = 0, None
        for row in records:
            require(number(row['pid']) == pid and row['generation'] == gen and
                    number(row['atNs'], 1) >= previous, 'worker clock or generation')
            previous = row['atNs']
            stage = row['stage']
            if 'groupCacheDoneNs' in row:
                require(split and stage == 'batch', 'unexpected shared cache timing')
            if row is records[0] or row is records[-1]:
                require(row['result'] == 'ok', 'start/stop failed')
                continue
            part = number(row['partition'])
            require(part < 3 and pid_by_partition.setdefault(part, pid) == pid, 'partition moved')
            if stage == 'fetch':
                require((split or current is None) and number(row['offset']) > last_offset.get(part, -1)
                        and row['eventId'] not in traces,
                        'interleaved handles or offset regression')
                last_offset[part] = row['offset']
                if not split:
                    current = row['eventId']
            if not split:
                require('window' not in row and row['eventId'] == current, 'trace event boundary')
                if stage == 'commit_end' and row['result'] == 'ok':
                    current = None
            else:
                require(('window' in row) == (stage == 'handle_start' and row['handleAttempt'] == 1),
                        'split window evidence')
            traces[row['eventId']].append(row)
            errors['handle_retries'] += int(stage == 'handle_start' and row['handleAttempt'] > 1)
            errors['commit_retries'] += int(stage == 'commit_start' and row['commitAttempt'] > 1)
            errors['trace_errors'] += int(row['result'] not in ('started', 'ok'))
            errors['trace_timeouts'] += int(row['result'] == 'timeout')
        require(current is None, 'uncommitted event')
        if split and not any(errors.values()):
            verify_message_windows(records, first, final, report['message_windows'])
    require(len(pids) == 1 or len(pid_by_partition) == len(set(pid_by_partition.values())), 'worker owns two probe partitions')
    for part, pid in pid_by_partition.items():
        report['partitions'][part]['probe_pid'] = pid
    require(not any(errors.values()), 'worker error or retry')
    return traces


def consume(events, traces, fixture, first, final, report):
    require(events.keys() == traces.keys(), 'missing or unexpected trace')
    stats_by_kind = {key: defaultdict(list) for key in ('like', 'special_post')}
    joined = {}
    for key, event in events.items():
        rows = traces[key]
        kind, part, receiver = event['type'], event['partition'], event['receiverId']
        audience = fixture['Followers'] if not receiver else 1
        sharded = fixture.get('Fanout') == 'split' and kind == 'special_post'
        pages = 0 if sharded else (audience + 255) // 256
        stages = (['fetch', 'handle_start'] + (['enqueue'] if sharded else ['batch'] * pages)
                  + ['handle_end', 'commit_start', 'commit_end'])
        require([row['stage'] for row in rows] == stages, 'missing, duplicate or reordered trace stages')
        fetch, handle = rows[:2]
        handled, committing, committed = rows[-3:]
        offset = number(fetch['offset'])
        # trace_files checks strictly increasing offsets in the worker's fetch order.
        # The concurrent outbox producers need not commit in scheduled sequence.
        require(first['partitions'][part]['end'] <= offset < final['partitions'][part]['committed'], 'offset outside run')
        kafka_ns = number(fetch['kafkaNs'], 1)
        require(event['commitStartNs'] - MS < kafka_ns <= fetch['atNs']
                and event['commitStartNs'] <= fetch['atNs'] and committed['atNs'] <= final['startedNs'],
                'Kafka timestamp or sampling coverage')
        for row in rows:
            stage = row['stage']
            require(row['type'] == kind and row['partition'] == part and number(row['offset']) == offset
                    and row['kafkaNs'] == kafka_ns and row['result'] == ('started' if stage.endswith('_start') else 'ok')
                    and number(row['handleAttempt']) == int(stage != 'fetch')
                    and number(row['commitAttempt']) == int(stage.startswith('commit_')), 'trace metadata')
        times = stats_by_kind[kind]
        after, previous = 0, handle['atNs']
        readers = [receiver] if receiver else [30001, 30001 + audience//2, 30000 + audience]
        page_starts = {}
        for page, batch in enumerate(rows[2:2+pages], 1):
            viewers = min(256, audience - (page-1)*256)
            last = receiver or 30000 + min(audience, page*256)
            require(number(batch['page']) == page and number(batch['after']) == after and number(batch['last']) == last
                    and number(batch['viewers']) == viewers and batch['inserted'] is True, 'page coverage')
            elapsed = batch['atNs'] - number(batch['startedNs'])
            require(previous <= batch['startedNs'] <= batch['atNs'] and
                    number(batch['sqlNs']) + number(batch['cacheNs']) <= elapsed + MS, 'page timing')
            times['sql'].append(batch['sqlNs'])
            times['cache_call'].append(batch['cacheNs'])
            times['page'].append(elapsed)
            for reader in readers:
                if after < reader <= last:
                    page_starts[reader] = batch['startedNs']
            after, previous = last, batch['atNs']
        call = number(committed['callNs'])
        require(call <= committed['atNs'] - committing['atNs'] + MS, 'commit timing')
        times['commit_call'].append(call)
        times['outbox_insert_to_fetch'].append(fetch['atNs'] - event['insertNs'])
        times['kafka_to_fetch'].append(fetch['atNs'] - kafka_ns)
        times['handle'].append(handled['atNs'] - handle['atNs'])
        times['fetch_to_commit'].append(committed['atNs'] - fetch['atNs'])
        joined[key] = dict(eventId=key, seq=event['seq'], dispatchNs=event['dispatchNs'], type=kind,
                           pid=fetch['pid'], partition=part, offset=offset, pages=pages,
                           insertNs=event['insertNs'], kafkaNs=kafka_ns, fetchNs=fetch['atNs'],
                           handleStartNs=handle['atNs'], handleEndNs=handled['atNs'], commitEndNs=committed['atNs'],
                           commitCallNs=call, sampledPageStartNs=page_starts, visible={})
        if 'window' in handle and len(handle['window']['fetchNs']) > 1:
            group = handle['window']
            page = rows[2]
            joined[key].update(groupFirstOffset=group['firstOffset'], groupSize=len(group['fetchNs']),
                               groupIndex=offset - group['firstOffset'], groupCommittedNs=page['groupCommittedNs'],
                               sampledReadyNs={receiver: page['groupReadyNs']})
        if sharded:
            enqueue = rows[2]
            require(handle['atNs'] <= number(enqueue['readyNs'], 1) <= enqueue['atNs']
                    <= handled['atNs'] <= committing['atNs'] <= committed['atNs'], 'enqueue before Kafka commit')
            joined[key].update(enqueueReadyNs=enqueue['readyNs'], enqueuedNs=enqueue['atNs'],
                               commitStartNs=committing['atNs'], sampledReadyNs={})
            times['enqueue'].append(enqueue['atNs'] - handle['atNs'])
            times['enqueue_to_kafka_ack'].append(committed['atNs'] - enqueue['atNs'])
    report['consumer'] = {k: {name: stats(values) for name, values in v.items()} for k, v in stats_by_kind.items()}
    return joined


def split_drain(root, mode, joined, report):
    db = read(root / 'probe-audit.json')
    posts = sum(v['type'] == 'special_post' for v in joined.values())
    count = posts if mode == 'split' else 0
    publish = read(root / 'social-hot.json')['requestGroups']['publish']
    background = number(db['background_posts'])
    jobs = background if mode == 'split' else 0
    # A failed HTTP reply can still have committed its post. The Feed probe
    # has no special subscribers. Each combined author has exactly one.
    require(publish['success'] <= background <= publish['attempted'] and number(db['feed_posts']) == 1
            and number(db['background_deliveries']) == background and number(db['background_jobs']) == jobs
            and number(db['background_shards']) == jobs, 'combined post, delivery or shard coverage')
    require(number(db['verified_jobs']) == count and number(db['verified_shards']) == count*8,
            'probe job or shard coverage')
    drains = {}
    for phase in ('before', 'after'):
        row = read(root / f'probe-drain-{phase}.json')
        require(row['mode'] == mode and row['drained'] is True and number(row['wait_ms']) <= 120000
                and all(number(row[k]) == 0 for k in ('outbox', 'pending_jobs', 'pending_shards'))
                and number(row['jobs']) == (0 if phase == 'before' else count+jobs)
                and number(row['shards']) == (0 if phase == 'before' else count*8+jobs),
                'SQL jobs, shards or outbox not drained')
        drains[phase] = {k: row[k] for k in ('wait_ms', 'jobs', 'shards')}
    ordinary = report['ordinary_planned']
    # Both Gateways return at least the first page, even for empty controls.
    pages = sum(max(1, (n+19)//20) for n in [(ordinary+1)//2, ordinary//2] + [posts]*3)
    require(number(db['verified_pages']) == 2*pages, 'gateway pagination')
    report.update(sql_drain=drains, verified_gateway_pages=2*pages,
                  background={k: db[k] for k in ('background_posts', 'feed_posts', 'background_deliveries',
                                                'background_jobs', 'background_shards')})


def sql_readers(root, joined, report):
    # Check final SQL independently of visibility, including timed-out
    # windows. Only a real response can establish a first-visible time.
    wanted = {(key, uid) for key, job in joined.items() for uid in job['sampledPageStartNs']}
    expected = report['ordinary_planned'] + 3*report['special_planned']
    require(len(wanted) == number(read(root/'probe-audit.json')['verified_sql_messages']) == expected,
            'SQL reader count')
    ids, seen = {}, set()
    for row in lines(root/'probe-sql-messages.jsonl'):
        require(set(row) == {'eventId', 'receiverId', 'messageId'}, 'SQL reader fields')
        identity = row['eventId'], number(row['receiverId'], 1)
        msg = number(row['messageId'], 1)
        require(identity in wanted and msg not in seen, 'duplicate or foreign SQL message')
        wanted.remove(identity)
        seen.add(msg)
        ids[identity] = msg
    require(not wanted, 'missing SQL message')
    report['verified_sql_messages'] = len(ids)
    return ids


def cache_diagnostics(page, totals):
    # A single successful attempt has no extra trace. Other pages retain
    # both attempts, including a timeout followed by a successful retry.
    attempts = page.get('cacheAttempts', [])
    result = page['cacheResult']
    check = page.get('cacheCheck')
    if not attempts:
        require(result == 'ok' and check is None, 'fanout cache invalidation failed')
        return
    require(len(attempts) == 2 and attempts[0]['result'] != 'ok' and attempts[-1]['result'] == result,
            'missing or inconsistent invalidation attempts')
    viewers = number(page['viewers'], 1)
    previous = page['committedNs']
    totals['retry_pages'] += 1
    for attempt in attempts:
        require(previous <= number(attempt['atNs']) <= page['atNs'] and
                attempt['result'] in ('ok', 'timeout', 'error', 'canceled') and
                len(attempt['deleted']) == viewers and set(attempt['deleted']) <= set('012?'),
                'invalid DEL observations')
        previous = attempt['atNs']
        totals['failed_attempts'] += int(attempt['result'] != 'ok')
        totals['unconfirmed_del_replies'] += attempt['deleted'].count('?')
    if result == 'ok':
        require(check is None, 'unexpected cache diagnostic')
        return
    totals['failed_pages'] += 1
    require(page['atNs'] <= number(check['startedNs']) <= number(check['finishedNs']), 'cache check window')
    count = number(check['commands'])
    require(count in (0, 2*viewers) and len(check['first']) == len(check['unread']) == count//2 and
            set(check['first']) <= set('-?YN') and set(check['unread']) <= set('-?C'), 'cache check coverage')
    totals['inspection_gets'] += count
    totals['skipped_inspections'] += int(count == 0)
    totals['first_page_without_target'] += check['first'].count('N')
    totals['first_page_with_target'] += check['first'].count('Y')


def fanout_streams(paths, pids, width, first, final, special, report):
    expected = {(pid, worker) for pid in pids for worker in range(width)}
    require(len(paths) == len(expected), 'missing or extra fanout poller')
    groups = {key: [[] for _ in range(8)] for key in special}
    pollers = []
    report['fanout_pollers'] = pollers
    pacing = report['context'].get('fanout_pacing')
    diagnostics = Counter(retry_pages=0, failed_attempts=0, failed_pages=0, inspection_gets=0)
    report['cache_diagnostics'] = diagnostics
    for path in paths:
        stream = list(lines(path))
        start, stop = stream[0], stream[-1]
        pid, worker = number(start['pid'], 1), number(start['worker'])
        generation = start['generation']
        require((pid, worker) in expected and re.fullmatch(f'{pid}-{worker}-[0-9]+', generation)
                and path.name == f'message-fanout-{generation}.jsonl', 'fanout poller identity')
        expected.remove((pid, worker))
        require(start['stage'] == 'start' and stop['stage'] == 'stop' and
                int(generation.split('-')[-1]) <= number(start['atNs'], 1) <= first['startedNs']
                and number(stop['atNs'], 1) >= final['finishedNs'], 'fanout poller lifetime')
        previous = 0
        for row in stream:
            at = number(row['atNs'], 1)
            require(row['generation'] == generation and number(row['pid']) == pid and number(row['worker']) == worker
                    and previous <= at, 'fanout stream generation or clock')
            require(row['result'] == 'ok', 'fanout page rollback or poller failure')
            if pacing is None:
                require('pacingEnabled' not in row and 'nextDelayUs' not in row, 'missing fanout pacing metadata')
            else:
                require(row['pacingEnabled'] is (pacing == 'on'), 'fanout poller pacing mismatch')
            if row is not start and row is not stop:
                key, shard = row['eventId'], number(row['shard'])
                require(row['stage'] == 'page' and key in special and shard < 8, 'foreign fanout page')
                require(previous <= number(row['startedNs'], 1) <= number(row['claimedNs'], 1)
                        <= number(row['readyNs'], 1) <= number(row['committedNs'], 1) <= at
                        and row['readyNs'] <= final['startedNs'], 'fanout page clock or missing commit')
                if pacing is not None:
                    delay = 0 if row['shardDone'] else report['context']['page_spacing_ms'][shard]*1000
                    require(number(row['nextDelayUs']) == delay, 'fanout page delay mismatch')
                cache_diagnostics(row, diagnostics)
                groups[key][shard].append(row)
            previous = at
        pollers.append(dict(generation=generation, pid=pid, worker=worker, pages=len(stream)-2,
                            started_ns=start['atNs'], stopped_ns=stop['atNs']))
    return groups


def fanout_job(job, shards, audience, times, spacing=None):
    # Static probe subscriptions are consecutive. Restore the order from
    # each cursor, never from worker ID, cache completion or SQL reply order.
    end = 30000 + audience
    readers = (30001, 30001 + audience//2, end)
    completions, finish, committed = [], 0, 0
    first_claim = None
    for shard, rows in enumerate(shards):
        cursor, previous = 0, job['enqueueReadyNs']
        previous_claim = None
        remaining = audience//8
        first_receiver = 30000 + (shard or 8)
        for page in sorted(rows, key=lambda p: number(p['after'])):
            require(remaining > 0 and page['after'] == cursor and previous <= page['claimedNs'],
                    'fanout cursor or claim before predecessor')
            if spacing is not None:
                due, claim = number(page['dbDueUs'], 1), number(page['dbClaimUs'], 1)
                require(claim >= due, 'fanout claim before database due time')
                if previous_claim is not None:
                    require(due >= previous_claim + spacing[shard]*1000, 'fanout page spacing')
                    times['db_claim_gap'].append((claim-previous_claim)*1000)
                    times['db_due_to_claim'].append((claim-due)*1000)
                previous_claim = claim
            else:
                require('dbDueUs' not in page and 'dbClaimUs' not in page, 'missing fanout spacing metadata')
            viewers = min(256, remaining)
            last = (cursor + 8 if cursor else first_receiver) + 8*(viewers-1)
            # Both supported audience sizes leave a nonempty short final page.
            remaining -= viewers
            require(number(page['last']) == last and number(page['viewers']) == viewers and page['inserted'] is True
                    and page['shardDone'] is (remaining == 0) and type(page['jobDone']) is bool
                    and (not page['jobDone'] or page['shardDone']), 'fanout page coverage or completion')
            require(page['cacheResult'] == 'ok', 'fanout cache invalidation failed')
            if page['shardDone']:
                completions.append(page)
            for uid in readers:
                if uid % 8 == shard and cursor < uid <= last:
                    job['sampledPageStartNs'][uid] = page['startedNs']
                    job['sampledReadyNs'][uid] = page['readyNs']
            job['pages'] += 1
            first_claim = min(first_claim or page['claimedNs'], page['claimedNs'])
            committed = max(committed, page['committedNs'])
            finish = max(finish, page['atNs'])
            times['sql'].append(page['committedNs']-page['startedNs'])
            times['cache_call'].append(page['atNs']-page['committedNs'])
            times['page'].append(page['atNs']-page['startedNs'])
            cursor, previous = last, page['readyNs']
        require(remaining == 0 and cursor == end - (end-shard)%8, 'incomplete fanout shard')
    # The final decrement locks the job after the other shard completions.
    # A commit reply can arrive late. Ready is inside the lock, before COMMIT.
    done = [p for p in completions if p['jobDone']]
    require(len(completions) == 8 and len(done) == 1 and
            done[0]['readyNs'] == max(p['readyNs'] for p in completions)
            and set(job['sampledReadyNs']) == set(readers), 'fanout job completion')
    job.update(firstClaimNs=first_claim, jobReadyNs=done[0]['readyNs'], jobCommittedNs=done[0]['committedNs'],
               lastPageCommittedNs=committed, fanoutFinishedNs=finish)
    times['insert_to_job_commit_reply'].append(job['jobCommittedNs']-job['insertNs'])
    times['insert_to_cache_finished'].append(finish-job['insertNs'])


def fanout(root, fixture, pids, first, final, joined, report):
    mode = fixture.get('Fanout')
    paths = sorted((root/'message-traces').glob('message-fanout-*.jsonl'))
    if mode:
        split_drain(root, mode, joined, report)
    else:
        require(not list(root.glob('probe-drain-*.json')), 'unexpected split SQL evidence')
    if mode != 'split':
        require(not paths, 'fanout enabled on serial control')
        return
    maximum = int(report['context']['settings']['MYSQL_MAX_OPEN_CONNS'])
    special = {key: v for key, v in joined.items() if v['type'] == 'special_post'}
    groups = fanout_streams(paths, pids, 1 if 0 < maximum < 8 else 2, first, final, special, report)
    times = defaultdict(list)
    for key, shards in groups.items():
        fanout_job(special[key], shards, fixture['Followers'], times, report['context'].get('page_spacing_ms'))
    report['fanout'] = dict(jobs=len(groups), shards=8*len(groups), pages=sum(j['pages'] for j in special.values()),
                            before_kafka_ack=sum(j['firstClaimNs'] < j['commitEndNs'] for j in special.values()),
                            timings={name: stats(values) for name, values in times.items()},
                            scope='Static subscriptions. SQL commit reply times bound durability from above. '
                                  'Independent restart, unsubscribe and resubscribe tests required.')


def verify_polling(fixture, start, summary, report):
    # Both active groups and the control use the same five accounts and phases.
    seconds, followers = fixture['Seconds'], fixture['Followers']
    slots = {20005: (25, 0), 20006: (25, 20), 30001: (5, 10),
             30001 + followers // 2: (5, 70), 30000 + followers: (5, 130)}
    plans = unique((number(p['receiverId']), p) for p in summary['pollPlan'])
    require(set(plans) == set(slots), 'poll receivers')
    totals = Counter()
    fields = ('planned', 'sent', 'missed', 'late', 'saturated', 'errors',
              'tailSent', 'tailMissed', 'tailLate', 'tailSaturated', 'tailErrors')
    accounts = []
    for user, (rate, phase) in slots.items():
        plan = plans[user]
        counts = {k: number(plan[k]) for k in fields}
        require(number(plan['startNs']) == start and number(plan['endNs']) == start + seconds * SECOND
                and number(plan['intervalNs']) == SECOND // rate and number(plan['phaseNs']) == phase * MS
                and plan['planned'] == rate * seconds == plan['sent'] + plan['missed']
                and plan['missed'] == plan['late'] + plan['saturated']
                and plan['tailMissed'] == plan['tailLate'] + plan['tailSaturated']
                and plan['errors'] <= plan['sent'] and plan['tailErrors'] <= plan['tailSent']
                and plan['sent'] > 0 and bool(plan.get('lastError')) == bool(plan['errors'] + plan['tailErrors']),
                'poll plan or counts')
        totals.update(counts)
        accounts.append(dict(receiverId=user, interval_ms=1000//rate, phase_ms=phase, **counts))
    report['polling'] = dict(accounts=accounts, totals=totals, main_window_rps=65)
    require(totals['planned'] == 65*seconds and totals['missed'] + totals['tailMissed'] == summary['pollMissed']
            and totals['errors'] + totals['tailErrors'] == summary['pollErrors'], 'aggregate polling counts')
    return plans


def poll_windows(root, events, joined, plans, final, report, sql_ids=None):
    """Validate every planned slot, then reconstruct observations in response order."""
    targets = {e['targetId']: key for key, e in events.items()}
    by_user = {user: {} for user in plans}
    hits, message_ids, identities = {}, {}, {}
    requests = []
    for row in lines(root / 'probe-polls.jsonl'):
        user = number(row['receiverId'], 1)
        plan = plans[user]
        due = number(row['scheduledNs'], 1)
        sent, finished = number(row['dispatchNs']), number(row['completedNs'], 1)
        items, status = row['items'], row['status']
        require(due not in by_user[user] and due <= finished <= final['startedNs'], 'duplicate or late poll evidence')
        require(isinstance(items, list) and len(items) <= 20 and (status == 'ok' or not items), 'invalid poll page')
        cutoff = due + plan['intervalNs']
        if status in ('late', 'saturated'):
            require(sent == 0 and (finished >= cutoff if status == 'late' else finished < cutoff),
                    'invalid missed slot')
        else:
            require(status in ('ok', 'error') and due <= sent < cutoff and sent <= finished, 'invalid poll dispatch')
            requests.append((sent, finished))
        # Retain just the first eligible hit per target. Do not retain every page
        # of 20 rows across a 900-second run.
        seen = set()
        for item in items:
            target, msg = number(item['targetId'], 1), number(item['messageId'], 1)
            require(target in targets and target not in seen, 'unexpected or duplicate page target')
            seen.add(target)
            key = targets[target]
            pages = joined[key].get('sampledReadyNs', joined[key]['sampledPageStartNs'])
            identity = (key, user)
            require(sql_ids is None or sql_ids.get(identity) == msg, 'poll message differs from final SQL identity')
            require(user in pages and pages[user] <= finished and message_ids.setdefault(identity, msg) == msg
                    and identities.setdefault(msg, identity) == identity, 'invalid poll recipient, message or page timing')
            if finished >= events[key]['committedNs']:
                candidate = (finished, due)
                if identity not in hits or candidate < hits[identity]:
                    hits[identity] = candidate
        by_user[user][due] = (finished, status, len(items) == 20)

    report['polling']['peak_requests'] = peak_requests(requests, 208)
    windows = {}
    last_commit = max(event['committedNs'] for event in events.values())
    for user, slots in by_user.items():
        plan = plans[user]
        base, step = plan['startNs'] + plan['phaseNs'], plan['intervalNs']
        sent, skipped = [], []
        counts = Counter()
        for index, due in enumerate(sorted(slots)):
            require(due == base + index * step, 'poll slot missing or off phase')
            finished, status, full = slots[due]
            tail = due >= plan['endNs']
            if status in ('late', 'saturated'):
                skipped.append(due)
                counts['tail' + status.capitalize() if tail else status] += 1
            else:
                sent.append((finished, due, full, status == 'error'))
                counts['tailSent' if tail else 'sent'] += 1
                counts['tailErrors' if tail else 'errors'] += int(status == 'error')
        fields = ('sent', 'errors', 'late', 'saturated', 'tailSent', 'tailErrors', 'tailLate', 'tailSaturated')
        require(all(counts[k] == plan[k] for k in fields), 'raw polling counts disagree')
        require(len(slots) == plan['planned'] + plan['tailSent'] + plan['tailMissed'], 'poll slot coverage')

        sent.sort()  # Ties in completion time are resolved by the scheduled slot.
        completion = [(finished, due) for finished, due, _, _ in sent]
        last_needed = last_commit
        for key, event in events.items():
            if user not in joined[key]['sampledPageStartNs']:
                continue
            identity = (key, user)
            begin = event['committedNs']
            hit = hits.get(identity)
            require(hit and hit[0] <= event['insertNs'] + 60 * SECOND, 'missing or timed out visibility')
            last_needed = max(last_needed, hit[0])
            first = bisect_left(completion, (begin, 0))
            last = bisect_right(completion, hit)
            eligible = sent[first:last]
            windows[identity] = dict(messageId=message_ids[identity], firstVisibleNs=hit[0],
                                     lastMissNs=next((r[0] for r in reversed(eligible[:-1]) if not r[3]), 0),
                                     polls=len(eligible), intervalNs=step, windowStartNs=begin, windowEndNs=hit[0],
                                     missed=bisect_right(skipped, hit[0]) - bisect_left(skipped, begin),
                                     fullPages=sum(r[2] for r in eligible), errors=sum(r[3] for r in eligible))
        # Tail slots remain contiguous. The decision to stop may race a response
        # or SQL acknowledgement by up to one interval at the boundary.
        next_slot = base + len(slots) * step
        require(next_slot + step >= last_needed and
                (len(slots) == plan['planned'] or next_slot - step <= last_needed + step), 'invalid poll tail')
    return windows


def visibility(root, events, joined, fixture, summary, report, windows):
    followers = fixture['Followers']
    targets = {30001, 30001 + followers // 2, 30000 + followers}
    durations = {'like': [], 'special_post': []}
    messages = set()
    gaps = {'like': [], 'special_post': []}
    full_pages = 0
    for row in lines(root / 'probe-visible.jsonl'):
        key = row['eventId']
        event, trace = events[key], joined[key]
        require(all(row[k] == v for k, v in event.items()) and row['timeout'] is False and number(row['polls'], 1)
                and number(row['errors']) == 0 and not row.get('lastError'), 'poll error or timeout')
        user = number(row['observedReceiverId'], 1)
        msg = number(row['messageId'], 1)
        at, miss = number(row['firstVisibleNs'], 1), number(row['lastMissNs'])
        expected_window = windows.pop((key, user), None)
        require(expected_window and all(number(row[k]) == v for k, v in expected_window.items()),
                'visibility disagrees with first eligible HTTP response')
        gaps[event['type']].append(at - (miss or event['committedNs']))
        full_pages += row['fullPages']
        require(msg not in messages and user not in trace['visible'] and
                (user == event['receiverId'] if event['receiverId'] else user in targets), 'visibility recipient')
        require(max(trace['sampledPageStartNs'][user], event['committedNs']) <= at <= event['insertNs'] + 60 * SECOND
                and (not miss or event['committedNs'] <= miss <= at), 'visibility timing')
        messages.add(msg)
        trace['visible'][user] = at
        durations[event['type']].append(at - event['insertNs'])
    expected = report['ordinary_planned'] + 3 * report['special_planned']
    require(not windows and len(messages) == expected == summary['expectedObservations'] == summary['observations']
            and len(durations['like']) == summary['ordinaryVisible'] == report['ordinary_planned'], 'visibility coverage')
    report['visible'] = {k: stats(v) for k, v in durations.items()}
    report['polling']['response_gap'] = {k: stats(v) for k, v in gaps.items()}
    report['polling']['full_page_observations'] = full_pages
    p99 = report['visible']['like']['p99_ms']
    require(p99 == summary['ordinaryVisibleP99Ms'] and p99 > 0, 'visibility P99')
    report['ordinary_visible_p99_ms'] = p99
    report['ordinary_visible_p99_ns'] = sorted(durations['like'])[(99*len(durations['like'])-1)//100]
    require(number(summary['ordinaryVisibleP99Ns']) == report['ordinary_visible_p99_ns'], 'ordinary P99 ns')
    feed, = lines(root / 'probe-feed.jsonl')
    require(feed == summary['feed'] and feed['title'] == 'Probe feed' and number(feed['blogId'], 1)
            and number(feed['polls'], 1) and not feed.get('error') and
            summary['startNs'] + SECOND <= number(feed['startedNs']) <= number(feed['postedNs'])
            <= number(feed['firstVisibleNs']) <= feed['startedNs'] + 60 * SECOND, 'Feed probe')
    report['feed'] = dict(scope='first page visibility only', polls=feed['polls'], publish_ms=(feed['postedNs'] - feed['startedNs'])/MS,
                          post_to_visible_ms=(feed['firstVisibleNs'] - feed['postedNs'])/MS,
                          total_ms=(feed['firstVisibleNs'] - feed['startedNs'])/MS)


def overlaps(joined):
    # Kafka timestamps have millisecond resolution. Only count unambiguous
    # overlaps on the same PID and partition. This is not a causal test.
    special = [row for row in joined.values() if row['type'] == 'special_post']
    waits = []
    for row in joined.values():
        if row['type'] != 'like':
            continue
        for post in special:
            if (post['pid'] == row['pid'] and post['partition'] == row['partition']
                    and post['offset'] < row['offset'] and post['handleStartNs'] <= row['kafkaNs']
                    and row['kafkaNs'] + MS <= post['handleEndNs'] <= post['commitEndNs'] <= row['fetchNs']):
                row['overlappingSpecial'] = post['eventId']
                waits.append(row['fetchNs'] - row['kafkaNs'])
                break
    return stats(waits)


def audit(root, result, write):
    ctx = read(root / 'probe-context.json')
    fixture = read(root / 'probe-fixture.json')
    verify_context(ctx, fixture)
    workers = len(ctx['pids'])
    pids = ctx.pop('pids')
    seconds = fixture['Seconds']
    start = int((root / 'probe-start-ns').read_text())
    end = start + seconds * SECOND
    result.update(fixture=fixture, context=ctx, social_workers=workers, diagnostic=seconds != 900 or workers != 3)
    checks = unique((k, int(v)) for k, v in
                    (line.split() for line in (root / 'probe-checks.tsv').read_text().splitlines()))
    require(set(checks) == CHECKS, 'missing checks')
    result['invalid_checks'] = [k for k, v in checks.items() if v and k != 'budget']
    summary = read(root / 'probe-summary.json')
    result['probe_errors'] = {k: number(summary[k]) for k in ('timeouts', 'insertErrors', 'lateOver250ms', 'pollErrors', 'pollMissed')}
    plans = verify_polling(fixture, start, summary, result)
    http_report(root, seconds, result, write)
    order_report(root, start, seconds, result)
    require(result['budget_met'] == (checks['budget'] == 0), 'inconsistent error budget')
    timeline = []
    first, final = kafka(root, pids, start, end, result, timeline)
    for poll in plans.values():
        tail = poll['tailSent'] + poll['tailMissed']
        require(not tail or end + poll['phaseNs'] + (tail - 1) * poll['intervalNs'] <= final['startedNs'],
                'tail polling beyond observation period')
    traces = trace_files(root, pids, first, final, result)
    events = production(root, fixture, start, summary, result)
    joined = consume(events, traces, fixture, first, final, result)
    kafka_trace_coverage(timeline, traces, events, read(root/'probe-kafka-after.log')['finishedNs'])
    fanout(root, fixture, pids, first, final, joined, result)
    sql_ids = sql_readers(root, joined, result) if 'Fanout' in fixture else None
    windows = poll_windows(root, events, joined, plans, final, result, sql_ids)
    visibility(root, events, joined, fixture, summary, result, windows)
    require(not any(result['probe_errors'].values()), 'probe errors or missed polling slots')
    require(not result['invalid_checks'], 'harness checks failed')
    result['ordinary_during_special_kafka_to_fetch'] = overlaps(joined)
    if fixture.get('Fanout') == 'split':
        result['overlap_scope'] = 'Kafka enqueue handler only. Independent SQL pages may run after ACK.'
    # Count events reaching each boundary inside the offered interval. Report
    # eventual totals separately, including drain, to avoid inflating goodput.
    throughput = {}
    for stage in ('insertNs', 'fetchNs', 'commitEndNs'):
        throughput[stage] = sum(start <= row[stage] < end for row in joined.values()) / seconds
    throughput['ordinaryVisible'] = sum(start <= t < end for row in joined.values()
                                        if row['type'] == 'like' for t in row['visible'].values()) / seconds
    result['probe_events_per_second_in_window'] = throughput
    if write:
        with (root / 'probe-joined.jsonl').open('w') as out:
            for row in joined.values():
                print(json.dumps(row), file=out)
    result.update(measurement_valid=True, run_valid=workers == 3,
                  comparison_blockers=[] if workers == 3 else ['one worker for all partitions'],
                  slo_met=None if not result['diagnostic'] and result['http_targets_met'] else False)


def run(root, write=False):
    result = dict(measurement_valid=False, run_valid=False, slo_met=False)
    try:
        audit(root, result, write)
    except (OSError, KeyError, ValueError, TypeError, IndexError, AttributeError, OverflowError, RecursionError) as exc:
        # A malformed file may contain sensitive data. Emit only validation
        # labels or exception types, never arbitrary contents or credentials.
        result['reason'] = str(exc) if isinstance(exc, InvalidEvidence) else type(exc).__name__
    if write:
        store(root / 'probe-result.json', result)
    return result


def compare(directories):
    runs = [run(root) for root in directories]
    for expected, result in zip(GROUPS, runs):
        require(result['run_valid'] and result['fixture']['Group'] == expected, f'invalid {expected} run')
    control = runs[0]
    for row in runs[1:]:
        require(row['context'] == control['context'] and row['social_workers'] == control['social_workers']
                and all(row['fixture'][k] == control['fixture'][k] for k in ('Seconds', 'Followers', 'Rate', 'SpecialEvery')),
                'incompatible runs')
    base = control['ordinary_visible_p99_ns']
    summary = {}
    for name, row in zip(GROUPS, runs):
        latency = row['ordinary_visible_p99_ns']
        gap_ms = row['polling']['response_gap']['like']['p99_ms']
        resolution = max(40, gap_ms, control['polling']['response_gap']['like']['p99_ms'])
        summary[name] = dict(p99_ms=latency / MS, change_percent=100*(latency-base)/base,
                             ordinary_poll_interval_ms=40, response_gap_p99_ms=gap_ms,
                             near_threshold_at_poll_resolution=abs(10*latency - 11*base) <= 10*resolution*MS,
                             worse_over_10_percent=10*latency > 11*base,
                             http_targets_met=row['http_targets_met'], budget_met=row['budget_met'],
                             overlap_count=row['ordinary_during_special_kafka_to_fetch']['count'],
                             partitions=row['partitions'])
    passed = all(not v['worse_over_10_percent'] and v['http_targets_met'] for v in summary.values())
    return dict(comparison_valid=True, diagnostic=control['diagnostic'], groups=summary,
                scope='first observed HTTP visibility; no restart or subscription fault tests',
                fanout=control['fixture'].get('Fanout', 'off'),
                fanout_pacing=control['context'].get('fanout_pacing',
                    'fixed' if 'page_spacing_ms' in control['context'] else 'legacy' if control['context'].get('fanout') == 'split' else 'n/a'),
                timing='40 ms ordinary and 200 ms special sampling. Response gaps include HTTP time. '
                       'Near-threshold differences cannot establish a change in underlying delivery time.',
                measured_targets_met=passed, slo_met=passed and not control['diagnostic'],
                attribution='manual review required; overlap and relative P99 do not prove consumer blocking')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='action', required=True)
    setup = commands.add_parser('context', help='internal stage7 harness metadata')
    setup.add_argument('root', type=Path)
    setup.add_argument('redis', choices=('shared', 'always', 'cache'))
    setup.add_argument('pids', nargs='+', type=int)
    commands.add_parser('run').add_argument('root', type=Path)
    commands.add_parser('compare').add_argument('roots', nargs=3, type=Path, metavar='DIR',
                                                help='control, same and cross run directories in that order')
    args = parser.parse_args()
    if args.action == 'context':
        context(args.root, args.redis, args.pids)
        return 0
    if args.action == 'run':
        output = run(args.root, write=True)
        success = output['measurement_valid'] and output['budget_met']
    else:
        try:
            output = compare(args.roots)
            success = True
        except ValueError as exc:
            output = dict(comparison_valid=False, slo_met=False, reason=str(exc))
            success = False
    print(json.dumps(output, allow_nan=False))
    return int(not success)


if __name__ == '__main__':
    sys.exit(main())
