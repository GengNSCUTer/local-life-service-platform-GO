#!/usr/bin/env python3
"""Submit a fixed-rate stream of distinct buyers to an isolated loopback API."""

import argparse
import concurrent.futures
import http.client
import json
import math
import re
import socket
import time


def submit(port, voucher, prefix, sequence, check_confirmation):
    connection = http.client.HTTPConnection('127.0.0.1', port, timeout=5)
    start = time.monotonic()
    error = None
    accepted = None
    confirmed = None
    try:
        connection.request('POST', f'/voucher-order/seckill/{voucher}',
                           headers={'Authorization': f'Bearer {prefix}{sequence}'})
        response = connection.getresponse()
        body = json.loads(response.read())
        if response.status != 202 or not (body.get('data') or {}).get('orderId'):
            error = f'HTTP {response.status}: {body}'
        else:
            accepted = (time.monotonic() - start) * 1000
            if check_confirmation:
                order = body['data']['orderId']
                while time.monotonic() - start < 4:
                    connection.request('GET', f'/voucher-order/{order}',
                                       headers={'Authorization': f'Bearer {prefix}{sequence}'})
                    result = connection.getresponse()
                    data = json.loads(result.read()).get('data') or {}
                    if result.status == 200 and data.get('status') == 'confirmed':
                        confirmed = (time.monotonic() - start) * 1000
                        break
                    time.sleep(.05)
    except (OSError, ValueError, http.client.HTTPException) as exc:
        if accepted is None:
            error = str(exc)
    finally:
        connection.close()
    return accepted if accepted is not None else (time.monotonic() - start) * 1000, error, confirmed


SECOND = 1_000_000_000


def probe_confirm(port, order, headers, dispatched):
    deadline = dispatched + 4 * SECOND
    conn = http.client.HTTPConnection('127.0.0.1', port, timeout=4)
    try:
        while time.time_ns() < deadline:
            conn.request('GET', f'/voucher-order/{order}', headers=headers)
            response = conn.getresponse()
            body = json.loads(response.read())
            now = time.time_ns()
            if now >= deadline:
                break
            if response.status != 200 or body['success'] is not True or body['data']['orderId'] != order:
                return 'error', None
            if body['data']['status'] == 'confirmed':
                return 'confirmed', now
            time.sleep(.05)
    except (socket.timeout, TimeoutError):
        pass
    except (OSError, ValueError, KeyError, TypeError, http.client.HTTPException):
        return 'error', None
    finally:
        conn.close()
    return 'timeout', None


def probe_submit(args, sequence, due, confirmations):
    port = args.port[0]
    headers = {'Authorization': f'Bearer {args.prefix}{sequence}'}
    sample = (sequence - 1) % args.rate == 0
    row = dict(sequence=sequence, scheduledNs=due, dispatchedNs=None, status=None,
               result='missed', confirmation='not_accepted' if sample else None, confirmedNs=None)
    conn = http.client.HTTPConnection('127.0.0.1', port, timeout=5)
    followup = None
    try:
        now = time.time_ns()
        # Never catch up an expired batch by overloading another second.
        if due <= now < due + SECOND:
            row['dispatchedNs'] = now
            conn.request('POST', f'/voucher-order/seckill/{args.voucher}', headers=headers)
            response = conn.getresponse()
            row['status'] = response.status
            raw = response.read()
            if response.status != 202:
                row['result'] = 'http_error'
            else:
                body = json.loads(raw)
                order = body['data']['orderId']
                if body['success'] is True and re.fullmatch(r'(V[23]-(0[1-9]|1[0-6])-)?[A-Z2-9][A-Z2-7]{25}', order):
                    row['result'] = 'accepted'
                    if sample:
                        followup = confirmations.submit(probe_confirm, port, order, headers, now)
                else:
                    row['result'] = 'invalid'
    except (socket.timeout, TimeoutError):
        row['result'] = 'timeout'
    except (OSError, http.client.HTTPException):
        row['result'] = 'transport'
    except (ValueError, TypeError, KeyError):
        row['result'] = 'invalid'
    finally:
        row['finishedNs'] = time.time_ns()
        conn.close()
    return row, followup


def probe_load(args):
    # Match the historical five simultaneous submissions per second. Confirmation
    # polling has a separate executor and never blocks scheduling a later batch.
    jobs = []
    with concurrent.futures.ThreadPoolExecutor(8) as confirmations, concurrent.futures.ThreadPoolExecutor(30) as writers:
        for second in range(args.seconds):
            due = args.probe_start_ns + second * SECOND
            time.sleep(max(0, due - time.time_ns()) / SECOND)
            for index in range(args.rate):
                sequence = second * args.rate + index + 1
                jobs.append(writers.submit(probe_submit, args, sequence, due, confirmations))
        end = args.probe_start_ns + args.seconds * SECOND
        time.sleep(max(0, end - time.time_ns()) / SECOND)
    missed = accepted = timeouts = confirmed = 0
    for job in jobs:
        row, followup = job.result()
        if followup:
            row['confirmation'], row['confirmedNs'] = followup.result()
        missed += row['result'] == 'missed'
        accepted += row['result'] == 'accepted'
        timeouts += row['result'] == 'timeout'
        confirmed += row['confirmation'] == 'confirmed'
        print(json.dumps(row))
    sent = len(jobs) - missed
    print(json.dumps(dict(startNs=args.probe_start_ns, endNs=end, planned=len(jobs), requests=sent,
                          accepted=accepted, errors=sent-accepted, missed=missed, timeouts=timeouts,
                          confirmationSamples=confirmed, confirmationMissing=args.seconds-confirmed)), flush=True)
    return int(accepted != len(jobs))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--port', type=int, action='append', help='loopback API port, repeat to distribute requests')
    parser.add_argument('--voucher', type=int, required=True)
    parser.add_argument('--seconds', type=int, default=3660)
    parser.add_argument('--rate', type=int, default=10)
    parser.add_argument('--prefix', default='soak-')
    parser.add_argument('--measure-confirmation', action='store_true', help='sample confirmation visibility by polling one order per second')
    parser.add_argument('--probe-start-ns', type=int, help='stage7 message probe only: shared Unix start in ns')
    args = parser.parse_args()
    ports = args.port or [8080]
    if any(not 1 <= port <= 65535 for port in ports) or min(args.voucher, args.seconds, args.rate) < 1:
        parser.error('provide positive values and a valid port')

    if args.probe_start_ns is not None:
        if (not args.port or len(args.port) != 1 or args.rate != 5 or not args.measure_confirmation
                or args.probe_start_ns <= 0 or not 2 <= args.seconds <= 900):
            parser.error('probe requires a single port, rate 5, 2..900 seconds, positive start and confirmation sampling')
        return probe_load(args)

    latencies = []
    confirmation = []
    errors = 0
    first_error = None
    accepted_by_port = dict.fromkeys(ports, 0)

    def send(sequence):
        port = ports[(sequence - 1) % len(ports)]
        check = args.measure_confirmation and (sequence - 1) % args.rate == 0
        return port, submit(port, args.voucher, args.prefix, sequence, check)

    with concurrent.futures.ThreadPoolExecutor(max_workers=args.rate) as pool:
        started = time.monotonic()
        for second in range(args.seconds):
            time.sleep(max(0, started + second - time.monotonic()))
            first = second * args.rate + 1
            for port, (elapsed, error, confirmed) in pool.map(send, range(first, first + args.rate)):
                latencies.append(elapsed)
                if confirmed is not None:
                    confirmation.append(confirmed)
                if error is None:
                    accepted_by_port[port] += 1
                else:
                    errors += 1
                    if first_error is None:
                        first_error = error
            if (second + 1) % 60 == 0:
                print(json.dumps({'seconds': second + 1, 'submitted': len(latencies), 'errors': errors}), flush=True)
        time.sleep(max(0, started + args.seconds - time.monotonic()))
    latencies.sort()
    percentile = latencies[math.ceil(len(latencies) * .99) - 1]
    confirmation.sort()
    print(json.dumps({'seconds': round(time.monotonic() - started, 3),
                      'requests': len(latencies), 'accepted': len(latencies) - errors,
                      'errors': errors, 'firstError': first_error, 'p99Ms': round(percentile, 2),
                      'confirmationSamples': len(confirmation),
                      'confirmationMissing': args.seconds - len(confirmation) if args.measure_confirmation else None,
                      'confirmationP99Ms': round(confirmation[math.ceil(len(confirmation)*.99)-1], 2) if confirmation else None,
                      'acceptedByPort': accepted_by_port}), flush=True)
    return int(errors > 0)


if __name__ == '__main__':
    raise SystemExit(main())
