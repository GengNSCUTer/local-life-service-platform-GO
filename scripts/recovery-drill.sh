#!/usr/bin/env bash
set -euo pipefail

run_drill() {
    local directory
    directory="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
    umask 077
    exec python3 -IB "$directory/recovery_drill.py" "$@"
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
    run_drill "$@"
fi
