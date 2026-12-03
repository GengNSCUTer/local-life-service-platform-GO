#!/usr/bin/env python3
"""Exercise Redis stock transfers with 95/3/1/1 distinct buyers (requires aiohttp for HTTP mode)."""

import argparse
import asyncio
from collections import Counter
import hashlib
import json
import math
import random
import sys


def buyers(total):
    remaining = [total * 95 // 100, total * 3 // 100, total // 100, total // 100]
    remaining[0] += total - sum(remaining)
    users = []
    user = 0
    while len(users) < total:
        user += 1
        digest = hashlib.sha256(user.to_bytes(8, 'big')).digest()
        shard = int.from_bytes(digest[:8], 'big') % 4
        if remaining[shard] > 0:
            remaining[shard] -= 1
            users.append(user)
    random.Random(17).shuffle(users)
    return users


def seed(users):
    for user in users:
        fields = ['HSET', f'login:token:lw-{user}', 'id', str(user)]
        sys.stdout.write(f'*{len(fields)}\r\n' + ''.join(f'${len(value)}\r\n{value}\r\n' for value in fields))


async def run(args, users):
    import aiohttp

    stages = [tuple(map(int, stage.split('@'))) for stage in args.schedule.split(',')]
    assert sum(rate * seconds for rate, seconds in stages) == len(users)
    assert all(rate > 0 and seconds > 0 for rate, seconds in stages)
    limiter = asyncio.Semaphore(args.concurrency)
    connector = aiohttp.TCPConnector(limit=args.concurrency)
    outcomes, initial = Counter(), Counter()
    durations = []
    route = f'http://127.0.0.1:{args.port}/voucher-order/seckill/{args.voucher}'
    loop = asyncio.get_running_loop()
    started = loop.time()
    queue = set()
    errors = []
    with open(args.accepted_ids, 'w', encoding='utf-8') as accepted:
        async with aiohttp.ClientSession(connector=connector, timeout=aiohttp.ClientTimeout(total=5)) as session:
            async def submit(user):
                for attempt in range(args.retries + 1):
                    try:
                        async with limiter:
                            sent = loop.time()
                            async with session.post(route, headers={'Authorization': f'Bearer lw-{user}'}) as response:
                                body = await response.json()
                                code = response.status
                                retry_after = response.headers.get('Retry-After')
                            if attempt == 0:
                                durations.append((loop.time() - sent) * 1000)
                                initial[code] += 1
                            outcomes[code] += 1
                        if code == 202:
                            accepted.write(f'{body["data"]["orderId"]}\t{args.voucher}\t{user}\n')
                            return
                        if code == 409 and body.get('errorMsg') == 'sold out':
                            return
                        if code != 503 or retry_after != '1':
                            raise ValueError(f'HTTP {code}: {body}')
                    except (aiohttp.ClientError, TimeoutError, ValueError, KeyError) as exc:
                        errors.append(str(exc))
                        return
                    await asyncio.sleep(1.0 + user % 100 / 1000)
                errors.append(f'retry budget exhausted for {user}')

            def enqueue(user):
                task = asyncio.create_task(submit(user))
                queue.add(task)
                task.add_done_callback(queue.discard)

            offset = 0.0
            index = 0
            for rate, seconds in stages:
                count = rate * seconds
                for i in range(0, count, 10):
                    await asyncio.sleep(max(0, started + offset + i / rate - loop.time()))
                    for _ in range(min(10, count - i)):
                        enqueue(users[index])
                        index += 1
                offset += seconds
            if queue:
                await asyncio.gather(*queue)
    durations.sort()
    print(json.dumps(dict(users=len(users), seconds=round(loop.time() - started, 3), first=dict(initial),
                          responses=dict(outcomes), errors=len(errors), firstError=errors[:1],
                          firstP99Ms=round(durations[math.ceil(len(durations) * .99) - 1], 2) if durations else None)))
    return int(bool(errors))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--users', type=int, default=100_000)
    parser.add_argument('--seed', action='store_true', help='emit Redis RESP for redis-cli --pipe')
    parser.add_argument('--port', type=int)
    parser.add_argument('--voucher', type=int)
    parser.add_argument('--accepted-ids')
    parser.add_argument('--schedule', default='2000@20,4000@15')
    parser.add_argument('--concurrency', type=int, default=192)
    parser.add_argument('--retries', type=int, default=90)
    args = parser.parse_args()
    if args.users <= 0 or args.concurrency <= 0 or args.retries < 0:
        parser.error('use positive users and concurrency and nonnegative retries')
    if args.seed:
        seed(buyers(args.users))
        return 0
    if not args.port or not args.voucher or not args.accepted_ids:
        parser.error('provide port, voucher and accepted IDs path')
    return asyncio.run(run(args, buyers(args.users)))


if __name__ == '__main__':
    raise SystemExit(main())
