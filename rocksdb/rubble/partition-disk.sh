#!/bin/bash

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
if [ -f "${SCRIPT_DIR}/helper.sh" ]; then
    source "${SCRIPT_DIR}/helper.sh"
else
    source /root/helper.sh
fi

partition_dump="${RUBBLE_PARTITION_DUMP:-partition.dump}"
assert_approved_data_device "$RUBBLE_DATA_DEVICE"

sfdisk "$RUBBLE_DATA_DEVICE" < "$partition_dump"

mkfs.ext4 -F "$( device_partition "$RUBBLE_DATA_DEVICE" 1 )"
mkfs.ext4 -F "$( device_partition "$RUBBLE_DATA_DEVICE" 2 )"

mkdir -p /mnt/data /mnt/sst

mount "$( device_partition "$RUBBLE_DATA_DEVICE" 1 )" /mnt/data
mount "$( device_partition "$RUBBLE_DATA_DEVICE" 2 )" /mnt/sst
