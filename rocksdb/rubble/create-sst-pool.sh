#!/bin/bash

set -euo pipefail

if [ $# -lt 6 ] || [ $# -gt 7 ]; then
    echo "Usage: bash create-sst-pool.sh target_file_size_base max_num_mems_in_flush pool_size sst_dir nid sid [padding_bytes]"
    exit
fi

set -x

target_file_size_base=$1
max_num_mems_in_flush=$2
pool_size=$3
sst_dir=$4
nid=$5
sid=$6
padding=${7:-${RUBBLE_SST_SLOT_PADDING_BYTES:-5242880}}

mkdir -p "$sst_dir"
cd "$sst_dir"
touch "node-${nid}-shard-${sid}.txt"

robust_create() {
    local fname=$1
    local fsize=$2
    local size=0

    while [ "$size" -ne "$fsize" ]; do
        head -c "$fsize" /dev/zero > "$fname"
        size=$( ls -l "$fname" | awk '{print $5}' )
    done
}

validate_pool_range() {
    local first=$1
    local last=$2
    local expected_size=$3
    local expected_count=$(( last - first + 1 ))
    local sized_count

    sized_count=$( find . -maxdepth 1 -type f \
        -name '[0-9]*' -size "${expected_size}c" \
        | awk -F/ -v first="$first" -v last="$last" '
            $NF ~ /^[0-9]+$/ && $NF >= first && $NF <= last { count++ }
            END { print count + 0 }
        ' )

    if [ "$sized_count" -ne "$expected_count" ]; then
        echo "Bad RubbleDB SST slot pool: dir=${sst_dir} range=${first}-${last} sized_files=${sized_count} expected_files=${expected_count} expected_size=${expected_size}" >&2
        exit 1
    fi
}

for i in $(seq 1 "$pool_size"); do
   target_file_size=$(( target_file_size_base + padding ))
   echo "$i"
   if [ -f "$i" ] && [ "$(ls -l "$i" | awk '{print $5}')" == "$target_file_size" ] && [ "$(filefrag -e "$i" | grep unwritten)" == "" ]; then
       continue
   fi
   rm -f "$i"
   robust_create "$i" "$target_file_size"
done
validate_pool_range 1 "$pool_size" "$(( target_file_size_base + padding ))"

n=$(( pool_size + 1 ))
for t in $(seq 2 "$max_num_mems_in_flush"); do
    m=$(( n + 99 ))
    target_file_size=$(( target_file_size_base * t + padding ))
    for i in $(seq "$n" "$m"); do
        echo "$i"
        if [ -f "$i" ] && [ "$(ls -l "$i" | awk '{print $5}')" == "$target_file_size" ] && [ "$(filefrag -e "$i" | grep unwritten)" == "" ]; then
            continue
        fi
        rm -f "$i"
        robust_create "$i" "$target_file_size"
    done
    validate_pool_range "$n" "$m" "$target_file_size"
    n=$(( m + 1 ))
done
