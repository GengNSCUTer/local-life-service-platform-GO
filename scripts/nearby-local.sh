#!/usr/bin/env bash
# TEST-006 is independent of the Kafka, Worker and payment saga fixtures.
set +x +a
set -euo pipefail
[[ $# == 0 ]] || { echo 'usage: bash scripts/stage7-local.sh nearby' >&2; exit 2; }
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
settings=()
for name in HOME PATH LD_LIBRARY_PATH GOROOT GOPATH GOMODCACHE GOCACHE GOMAXPROCS \
    MYSQL_BIN_DIR REDIS_BIN_DIR ETCD_BIN_DIR STAGE7_BASE_PORT STAGE7_RUNTIME_DIR; do
    if [[ -n ${!name:-} ]]; then settings+=("$name=${!name}"); fi
done
exec env -i "${settings[@]}" LANG=C.UTF-8 GOENV=off GOWORK=off GOTOOLCHAIN=local GOPROXY=off \
    GOFLAGS=-buildvcs=false PYTHONDONTWRITEBYTECODE=1 MYSQL_TEST_LOGIN_FILE=/dev/null \
    bash scripts/nearby-fixture.sh
