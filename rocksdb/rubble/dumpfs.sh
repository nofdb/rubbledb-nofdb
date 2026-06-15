#!/usr/bin/bash

suffix=$1
connected=$2

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
if [ -f "${SCRIPT_DIR}/helper.sh" ]; then
    source "${SCRIPT_DIR}/helper.sh"
else
    source /root/helper.sh
fi

assert_approved_data_device "$RUBBLE_DATA_DEVICE"

./dumpfs.py "$( device_partition "$RUBBLE_DATA_DEVICE" 2 )" /mnt/sst/node-2/shard-1/ local-node2-shard1-$suffix
./dumpfs.py "$( device_partition "$RUBBLE_DATA_DEVICE" 3 )" /mnt/sst/node-3/shard-2/ local-node3-shard2-$suffix

if [ $connected = 1 ]; then
    if [ -z "${RUBBLE_REMOTE_DUMP_DEVICES:-}" ]; then
        echo "RUBBLE_REMOTE_DUMP_DEVICES is required when connected=1" >&2
        exit 1
    fi
    read -r -a remote_dump_devices <<< "${RUBBLE_REMOTE_DUMP_DEVICES//,/ }"
    if [ "${#remote_dump_devices[@]}" -lt 2 ]; then
        echo "RUBBLE_REMOTE_DUMP_DEVICES must contain two remote NVMe devices" >&2
        exit 1
    fi
    ./dumpfs.py "$( device_partition "${remote_dump_devices[0]}" 2 )" /mnt/remote-sst/node-2/shard-0/ remote-node2-shard0-$suffix
    ./dumpfs.py "$( device_partition "${remote_dump_devices[1]}" 2 )" /mnt/remote-sst/node-3/shard-0/ remote-node3-shard0-$suffix
fi
