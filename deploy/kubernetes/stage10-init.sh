#!/usr/bin/env bash
set -euo pipefail
repo=$(cd "$(dirname "$0")/../.." && pwd)
context=${1:?Specify the disposable kind context}
[[ $context == kind-* ]] || { echo 'Only a disposable kind context is supported.' >&2; exit 2; }
k=(kubectl --context "$context" -n hmdp-stage10)
password() { openssl rand -hex 24; }
secret() { "${k[@]}" create secret generic "$@" --dry-run=client -o yaml | "${k[@]}" apply -f - >/dev/null; }
"${k[@]}" create namespace hmdp-stage10
root=$(password)
redis=$(password)
session=$(password)
secret fixture-mysql --from-literal=MYSQL_ROOT_PASSWORD="$root"
secret fixture-redis --from-literal=REDIS_PASSWORD="$redis"
secret hmdp-callers --from-literal=HMDP_USER_RPC_CALLER_TOKEN="$(password)" --from-literal=HMDP_PAYMENT_RPC_CALLER_TOKEN="$(password)"
secret hmdp-gateway-runtime --from-literal=HMDP_GATEWAY_REDIS_PASSWORD="$session"
"${k[@]}" apply -f "$repo/deploy/kubernetes/stage10-fixtures.yaml"
for name in mysql redis kafka; do "${k[@]}" rollout status "deployment/$name" --timeout=180s; done
mysql() { "${k[@]}" exec -i deploy/mysql -- sh -ec 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -u root "$@"' mysql "$@"; }
for domain in user shop trade social payment; do
  domain_password=$(password)
  db="hmdp_$domain"
  grant_db="hmdp\\_$domain"
  mysql <<SQL
CREATE DATABASE $db CHARACTER SET utf8mb4;
CREATE USER '$db'@'%' IDENTIFIED BY '$domain_password';
GRANT SELECT, INSERT, UPDATE, DELETE ON \`$grant_db\`.* TO '$db'@'%';
SQL
  for migration in "$repo/migrations/$domain/"*.sql; do mysql "$db" < "$migration"; done
  secret "hmdp-$domain-runtime" --from-literal=MYSQL_ADDR=mysql:3306 --from-literal=MYSQL_USER="$db" \
    --from-literal=MYSQL_DATABASE="$db" --from-literal=MYSQL_PASSWORD="$domain_password" --from-literal=REDIS_PASSWORD="$redis"
done
mysql hmdp_shop <<'SQL'
INSERT INTO tb_shop_type(id, name, sort) VALUES (1, 'Restaurant', 1);
SQL
"${k[@]}" exec deploy/redis -- sh -ec 'REDISCLI_AUTH="$REDIS_PASSWORD" exec redis-cli ACL SETUSER "$@"' redis \
  hmdp-gateway reset on ">$session" '+hello' '+client|setinfo' '+ping' \
  '(~login:token:* +hget +hmget +pttl +pexpire +eval +evalsha)' \
  '(~traffic:limit:auth_code_ip:* +get +ttl +incr +expire +eval +evalsha)'
for topic in hmdp.seckill.order.v1 hmdp.seckill.order.dlq.v1 hmdp.social.blog-published.v1 hmdp.social.messages.v1 hmdp.user.profile.v1 hmdp.user.profile.dlq.v1 hmdp.trade.payment-command.v1 hmdp.payment.trade-result.v1 hmdp.trade.payment-command.v2 hmdp.payment.trade-result.v2 hmdp.trade.payment-command.dlq.v1 hmdp.payment.trade-result.dlq.v1; do
  "${k[@]}" exec deploy/kafka -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic "$topic" --partitions 3 --replication-factor 1
done
