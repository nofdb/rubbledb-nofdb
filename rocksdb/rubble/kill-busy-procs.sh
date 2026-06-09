#!/bin/bash

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
if [ -f "${SCRIPT_DIR}/helper.sh" ]; then
    source "${SCRIPT_DIR}/helper.sh"
else
    source /root/helper.sh
fi

procs=`lsof | grep -E '/mnt/sdb|/mnt/remote' | awk '{print $2}'`
sudo kill -9 $procs;

assert_approved_data_device "$RUBBLE_DATA_DEVICE"
umount "$( device_partition "$RUBBLE_DATA_DEVICE" 4 )" || true

if [ -n "${RUBBLE_REMOTE_DEVICE:-}" ]; then
    umount "$( device_partition "$RUBBLE_REMOTE_DEVICE" 4 )" || true
fi
