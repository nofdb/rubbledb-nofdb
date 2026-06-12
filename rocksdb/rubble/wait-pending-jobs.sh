#!/usr/bin/env bash

set -euo pipefail

if [[ $# -ne 1 ]]; then
    echo "Usage: bash wait-pending-jobs.sh rocksdb_log_path" >&2
    exit 2
fi

log=$1

a=-1
b=$(grep -c LogAndApply "$log" 2>/dev/null || printf '0\n')

while [[ "$a" != "$b" ]]; do
    a=$b
    sleep 15
    b=$(grep -c LogAndApply "$log" 2>/dev/null || printf '0\n')
done
