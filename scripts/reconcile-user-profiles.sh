#!/usr/bin/env bash
set -euo pipefail
if [[ $# != 3 ]]; then
    printf 'Usage: %s PROFILE_SYNC USER_ENV SOCIAL_ENV\n' "$0" >&2
    exit 2
fi
profile_sync=$1
user_env=$2
social_env=$3
state=${PROFILE_SYNC_STATE_DIR:?set PROFILE_SYNC_STATE_DIR to a private writable directory}
umask 077
mkdir -p "$state"
exec 9>"$state/reconciliation.lock"
flock -n 9 || exit 0
snapshot=$(mktemp "$state/profile.XXXXXX")
trap 'rm -f -- "$snapshot"' EXIT
run_once() {
    local started digest
    started=$(date -u +%FT%TZ)
    (
        set -a
        source "$user_env"
        exec "$profile_sync" export
    ) > "$snapshot" || return
    digest=$(sha256sum "$snapshot") || return
    (
        set -a
        source "$social_env"
        exec "$profile_sync" reconcile --snapshot "$snapshot" --sha256 "${digest%% *}" --snapshot-at "$started" --repair
    )
}
run_once || { sleep 900; run_once; }
