"""Exercise known 4-way user distributions in the isolated V3 fixture."""

import hashlib
import json
import sys
import urllib.error
import urllib.request


origin, even, skew, users = sys.argv[1:]
by_shard = [[], [], [], []]
for user in range(1, int(users) + 1):
    hashed = hashlib.sha256(user.to_bytes(8, 'big')).digest()
    by_shard[int.from_bytes(hashed[:8], 'big') % 4].append(user)
assert min(map(len, by_shard)) >= 95
print('voucher\trequests\taccepted\tsold_out')
for voucher, distribution, expected in [(even, [25, 25, 25, 25], 40), (skew, [95, 3, 1, 1], 15)]:
    accepted = sold_out = 0
    for current, count in zip(by_shard, distribution):
        for user in current[:count]:
            request = urllib.request.Request(f'{origin}/voucher-order/seckill/{voucher}', method='POST',
                                             headers={'Authorization': f'Bearer stage7-{user}'})
            try:
                with urllib.request.urlopen(request, timeout=5) as response:
                    assert response.status == 202 and json.load(response)['data']['orderId'].startswith('V3-')
                    accepted += 1
            except urllib.error.HTTPError as err:
                assert err.code == 409 and json.load(err)['errorMsg'] == 'sold out'
                sold_out += 1
    assert accepted == expected and accepted + sold_out == 100
    print(f'{voucher}\t100\t{accepted}\t{sold_out}')
