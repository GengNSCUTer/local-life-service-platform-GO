#!/usr/bin/env python3
import collections
import json
import math
import re
import sys
from pathlib import Path


def trace(data_path, headers_path):
    request_id = next(value.strip() for key, _, value in
                      (line.partition(':') for line in Path(headers_path).read_text().splitlines())
                      if key.lower() == 'x-request-id')
    data, = json.loads(Path(data_path).read_text())['data']
    spans = data['spans']
    operations = {span['operationName']: span for span in spans}
    submit = '/hmdp.trade.v1.Trade/Submit'
    producer = 'kafka publish hmdp.seckill.order.v1'
    path = ['POST /voucher-order/seckill/:id', submit, submit, 'redis.reserve', producer,
            'kafka.process_order', 'mysql.persist_order']
    for operation in path:
        assert operation in operations, (operation, list(operations))
    index = {span['spanID']: span for span in spans}
    valid = []
    current = operations[path[-1]]
    while current:
        tags = {item['key']: item['value'] for item in current['tags']}
        assert tags.get('hmdp.request_id') == request_id, (current['operationName'], tags)
        valid.append(current['operationName'])
        parent = next((ref['spanID'] for ref in current['references'] if ref['refType'] == 'CHILD_OF'), None)
        current = index.get(parent)
    assert valid == path[::-1], valid
    print(' '.join([data['traceID'], request_id, ' -> '.join(path)]))


def metrics(file):
    for line in file.read_text().splitlines():
        match = re.fullmatch(r'([\w:]+)(?:\{(.*)\})? ([\deE.+-]+)', line)
        if match:
            name, raw, value = match.groups()
            labels = tuple(sorted(re.findall(r'(\w+)="([^\"]*)"', raw or '')))
            yield (name, labels), float(value)


def report(directory):
    root = Path(directory)
    readable = {}
    for last in sorted(root.glob('*-load-end.prom')):
        first = last.with_name(last.name.replace('-load-end.prom', '-before.prom'))
        if not first.exists():
            continue
        initial = dict(metrics(first))
        histograms = collections.defaultdict(dict)
        summary = {}
        for (name, labels), value in metrics(last):
            dimensions = dict(labels)
            if name.endswith('_bucket') and name.startswith(('hmdp_rpc_', 'hmdp_redis_', 'hmdp_http_')):
                limit = float(dimensions.pop('le'))
                key = (name, tuple(sorted(dimensions.items())))
                histograms[key][limit] = value - initial.get((name, labels), 0)
            elif name in ('go_sql_wait_count_total', 'go_sql_wait_duration_seconds_total', 'process_cpu_seconds_total'):
                summary[name] = value - initial.get((name, labels), 0)
            elif name in ('process_resident_memory_bytes', 'go_sql_open_connections', 'go_sql_max_open_connections', 'hmdp_redis_pool_connections'):
                summary[' '.join((name, *[f'{label}={label_value}' for label, label_value in labels]))] = value
        for (name, labels), bins in histograms.items():
            count = int(bins[math.inf])
            if count <= 0:
                continue
            quantiles = [next(limit * 1000 for limit, observations in sorted(bins.items()) if observations >= q * count)
                         for q in (.50, .95, .99)]
            summary[' '.join((name, *[f'{label}={value}' for label, value in labels]))] = dict(
                count=count, upper_ms=[value if math.isfinite(value) else None for value in quantiles])
        readable[last.name.removesuffix('-load-end.prom')] = summary
    print(json.dumps(readable, indent=2, ensure_ascii=False))


if __name__ == '__main__':
    operations = {'trace': trace, 'report': report}
    operations[sys.argv[1]](*sys.argv[2:])
