#!/bin/bash

set -x

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
if [ -f "${SCRIPT_DIR}/helper.sh" ]; then
    source "${SCRIPT_DIR}/helper.sh"
else
    source /root/helper.sh
fi

nvme_dev="${RUBBLE_DATA_DEVICE:-${NOFDB_EVAL_DATA_DEVICE:-/dev/nvme1n1}}"
DATA_PATH="${RUBBLE_DATA_PATH:-/mnt/data}"
SST_PATH="${RUBBLE_SST_PATH:-/mnt/sst}"
RUBBLE_TARGET_FILE_SIZE_BASE="${RUBBLE_TARGET_FILE_SIZE_BASE:-67108864}"
RUBBLE_MAX_NUM_MEMS_IN_FLUSH="${RUBBLE_MAX_NUM_MEMS_IN_FLUSH:-1}"
RUBBLE_SST_POOL_SIZE="${RUBBLE_SST_POOL_SIZE:-4000}"
RUBBLE_SST_SLOT_PADDING_BYTES="${RUBBLE_SST_SLOT_PADDING_BYTES:-5242880}"

shard_num=$1
rf=$2

assert_approved_data_device "$nvme_dev"
mount_local_disk $rf ""
lsblk

nid=$( get_nid )
for (( sid=0; sid<${shard_num}; sid++ ));
do
    for f in db sst_dir;
    do
        mkdir -p ${DATA_PATH}/db/shard-${sid}/${f} 
    done
    ret=$( is_head $nid $sid $rf )
    if [ "$ret" == "false" ]
    then
        primary_node=$( sid_to_nid $sid $rf )
        shard_dir=${SST_PATH}/node-${primary_node}/shard-${sid}
        bash create-sst-pool.sh \
            ${RUBBLE_TARGET_FILE_SIZE_BASE} \
            ${RUBBLE_MAX_NUM_MEMS_IN_FLUSH} \
            ${RUBBLE_SST_POOL_SIZE} \
            ${shard_dir} \
            ${nid} \
            ${sid} \
            ${RUBBLE_SST_SLOT_PADDING_BYTES} > /dev/null 2>&1 &
    fi
done
wait

for pid in $(seq 1 "$rf")
do
    dev=$( device_partition "$nvme_dev" "$pid" )
    umount "$dev"
done

lsblk
