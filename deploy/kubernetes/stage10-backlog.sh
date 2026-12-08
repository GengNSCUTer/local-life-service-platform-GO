#!/usr/bin/env bash
set -euo pipefail
context=${1:?Specify the disposable kind context}
[[ $context == kind-* ]] || { echo 'Only a disposable kind context is supported.' >&2; exit 2; }
k=(kubectl --context "$context" -n hmdp-stage10)
mysql() { "${k[@]}" exec -i deploy/mysql -- sh -ec 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -N -u root hmdp_trade' <&0; }
kafka() {
  local tool=$1
  shift
  "${k[@]}" exec -i deploy/kafka -- "/opt/kafka/bin/$tool.sh" --bootstrap-server localhost:9092 "$@"
}

# Hold a row lock so an intact backlog remains visible to the autoscalers.
count=2400
activity=9201
topic=hmdp.seckill.order.v1
group=hmdp-seckill-orders-v1
mysql <<SQL
INSERT INTO seckill_activities(id,total_stock,remaining_stock,starts_at,ends_at)
VALUES ($activity,$count,$count,NOW() - INTERVAL 1 MINUTE,NOW() + INTERVAL 1 HOUR);
SQL
mysql <<SQL &
START TRANSACTION;
SELECT id FROM seckill_activities WHERE id=$activity FOR UPDATE;
DO SLEEP(42);
COMMIT;
SQL
lock_pid=$!
trap 'kill "$lock_pid" 2>/dev/null || true' EXIT
sleep 2
python3 - "$count" "$activity" <<'PY' | kafka kafka-console-producer --topic "$topic" --property parse.key=true --producer-property acks=all
import base64
import json
import sys
from datetime import datetime, timezone

count, activity = map(int, sys.argv[1:])
for index in range(1, count + 1):
    order_id = base64.b32encode(index.to_bytes(16, 'big')).decode().rstrip('=')
    event = {'schema_version': 1, 'order_id': order_id, 'voucher_id': activity,
             'user_id': 700000 + index, 'occurred_at': datetime.now(timezone.utc).isoformat()}
    print(order_id + '\t' + json.dumps(event, separators=(',', ':')))
PY
kafka kafka-get-offsets --topic "$topic"
"${k[@]}" wait --timeout=85s --for=jsonpath='{.status.readyReplicas}'=3 deploy/hmdp-trade-worker
kafka kafka-consumer-groups --describe --group "$group" --members --verbose
wait "$lock_pid"

for attempt in $(seq 1 40); do
  summary=$(mysql <<< "SELECT COUNT(*) FROM seckill_orders WHERE voucher_id=$activity AND status='confirmed'; SELECT remaining_stock FROM seckill_activities WHERE id=$activity;")
  if [[ $summary == "$count"$'\n'0 ]]; then break; fi
  sleep 2
done
printf '%s\n' "$summary"
[[ $summary == "$count"$'\n'0 ]]
kafka kafka-consumer-groups --describe --group "$group"
"${k[@]}" wait --timeout=100s --for=jsonpath='{.status.readyReplicas}'=1 deploy/hmdp-trade-worker
mysql <<< 'SHOW GLOBAL STATUS LIKE "Max_used_connections"; SHOW GLOBAL VARIABLES LIKE "max_connections";'
