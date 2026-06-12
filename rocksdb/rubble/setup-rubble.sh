#!/bin/bash

set -euo pipefail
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
RUBBLE_SST_PARTITION_BUDGET_GIB="${RUBBLE_SST_PARTITION_BUDGET_GIB:-300}"
RUBBLE_PARTITION_WAIT_TIMEOUT_SECONDS="${RUBBLE_PARTITION_WAIT_TIMEOUT_SECONDS:-30}"
RUBBLE_TARGET_FILE_SIZE_BASE="${RUBBLE_TARGET_FILE_SIZE_BASE:-67108864}"
RUBBLE_MAX_NUM_MEMS_IN_FLUSH="${RUBBLE_MAX_NUM_MEMS_IN_FLUSH:-1}"
RUBBLE_SST_POOL_SIZE="${RUBBLE_SST_POOL_SIZE:-4000}"
RUBBLE_SST_SLOT_PADDING_BYTES="${RUBBLE_SST_SLOT_PADDING_BYTES:-5242880}"

install_dependencies() {
    apt update
    apt install -y build-essential autoconf libtool pkg-config libgflags-dev htop \
                   dstat sysstat cgroup-tools cmake python3-pip nvme-cli numactl nethogs \
                   linux-tools-generic linux-tools-`uname -r`
    pip3 install matplotlib
}

cleanup_stale_rubble_processes() {
    pkill -f '[s]erver_start_monitor.sh' || true
    pkill -f '[s]erver_kill_monitor.sh' || true
    killall db_node dstat iostat perf top nethogs 2>/dev/null || true
}

cleanup_stale_nvmeof_state() {
    local mountpoint
    local subsys

    for mountpoint in /mnt/remote-sst/node-*; do
        [ -e "$mountpoint" ] || continue
        umount "$mountpoint" >/dev/null 2>&1 || umount -l "$mountpoint" >/dev/null 2>&1 || true
    done

    while read -r subsys; do
        [ -n "$subsys" ] || continue
        nvme disconnect -n "$subsys" >/dev/null 2>&1 || true
    done < <(nvme list-subsys 2>/dev/null | sed -n 's/.*NQN=\(subsystem[0-9][0-9]*\).*/\1/p' | sort -u)

    udevadm settle >/dev/null 2>&1 || true
}

unmount_mountpoint() {
    local mountpoint=$1

    umount "$mountpoint" 2>/dev/null && return 0
    if command -v fuser >/dev/null 2>&1; then
        fuser -km "$mountpoint" >/dev/null 2>&1 || true
        sleep 1
        umount "$mountpoint" 2>/dev/null && return 0
    fi

    umount -l "$mountpoint"
}

unmount_data_device_tree() {
    local dev=$1
    local mountpoint
    while read -r mountpoint; do
        if [[ -n "$mountpoint" ]]; then
            unmount_mountpoint "$mountpoint"
        fi
    done < <(lsblk -nr -o MOUNTPOINT "$dev" | awk 'NF' | sort -r)
}

# After this function, the disk will look like:
# approved data SSD
# ├─partition 1
# ├─partition 2
# └─partition N
# partition 1 will be mounted to /mnt/data, and partitions {2..N} will
# be mounted to /mnt/sst/node-x, which holds SST files from node-x in Rubble
partition_disk() {
    lsblk

    local shard_num=$1
    local rf=$2

    assert_approved_data_device "$nvme_dev"
    if [ "$rf" -le 0 ] || [ $(( shard_num % rf )) -ne 0 ]; then
        echo "Refusing RubbleDB topology shard_num=${shard_num}, rf=${rf}; shard_num must be divisible by rf" >&2
        exit 1
    fi

    local pool_size=$RUBBLE_SST_PARTITION_BUDGET_GIB
    local data_part_size=$(( 50 + shard_num * 16 ))
    local remote_node_num=$(( rf - 1 ))
    local shard_per_node=$(( shard_num / rf ))
    local sst_part_size=$(( shard_per_node * pool_size ))
    local required_size_gib=$(( data_part_size + remote_node_num * sst_part_size ))
    local device_size_gib=$( lsblk -b -dn -o SIZE "$nvme_dev" | awk '{print int($1 / 1024 / 1024 / 1024)}' )

    if [ "$device_size_gib" -lt "$required_size_gib" ]; then
        echo "Refusing to partition ${nvme_dev}: need ${required_size_gib} GiB, found ${device_size_gib} GiB" >&2
        exit 1
    fi

    cleanup_stale_rubble_processes
    cleanup_stale_nvmeof_state
    unmount_data_device_tree "$nvme_dev"
    wipefs -a "$nvme_dev"

    local unit_str="G
    "

    local partition_str="n
    p


    +"

    local sync_str="w
    "

    local cmd_str="$partition_str"${data_part_size}"$unit_str"

    for (( i=0; i<$remote_node_num; i++ ))
    do
        cmd_str="${cmd_str}${partition_str}"${sst_part_size}"${unit_str}"
    done
    cmd_str="${cmd_str}${sync_str}"

    echo "$cmd_str" | fdisk "$nvme_dev"
    partprobe "$nvme_dev" || true
    
    local second_part_name=$( basename "$( device_partition "$nvme_dev" 2 )" )
    local deadline=$(( SECONDS + RUBBLE_PARTITION_WAIT_TIMEOUT_SECONDS ))
    while [[ -z $(lsblk -nr -o NAME | grep -x "$second_part_name") ]]; do
        if [[ "$SECONDS" -ge "$deadline" ]]; then
            echo "Timed out waiting for ${second_part_name} after partitioning ${nvme_dev}" >&2
            lsblk >&2 || true
            exit 1
        fi
        partprobe "$nvme_dev" || true
        sleep 1
    done

    for pid in $(seq 1 "$rf")
    do
        local dev=$( device_partition "$nvme_dev" "$pid" )
        mkfs.ext4 -F "$dev"
    done

    mkdir -p "$DATA_PATH" "$SST_PATH"
    mount_local_disk $rf ""

    lsblk
}

# After this function, the disk will look like:
# approved data SSD
# ├─partition 1
# ├─partition 2
# └─partition N
# partition 1 will be mounted to /mnt/data, and partitions {2..N} will
# be mounted to /mnt/sst/node-x, which holds SST files from node-x in Rubble
# Each remote-node partition must fit the selected per-shard SST pool.
# Experiment 04 uses 4000 slots of 64 MiB + 5 MiB each.
# partition_disk()
# {
#     sudo apt install -y nvme-cli

#     local shard_num=$1
#     local rf=$2

#     # MODIFIED: 100G --> harness-selected default 300G
#     # pool_size 指的是每个 shard 的池大小
#     local pool_size=300
#     local data_part_size=$(( 50 + shard_num * 16 ))
#     local remote_node_num=$(( rf - 1 ))
#     local shard_per_node=$(( shard_num / rf ))
#     local sst_part_size=$(( shard_per_node * pool_size ))

#     nvme format -s 1 ${nvme_dev}
#     parted -s ${nvme_dev} mklabel gpt
#     # Create data part
#     parted -s ${nvme_dev} mkpart primary ext4 1MiB ${data_part_size}GiB
#     # Create sst part
#     local start=${data_part_size}
#     for (( i = 0; i < remote_node_num; i++ )); do
#         local end=$(( start + sst_part_size ))
#         parted -s ${nvme_dev} mkpart primary ext4 ${start}GiB ${end}GiB
#         start=${end}
#     done

#     # wait serveral seconds
#     sleep 3

#     for dev in `ls ${nvme_dev}p*`
#     do
#         yes | mkfs.ext4 $dev
#     done

#     mkdir $DATA_PATH $SST_PATH
#     mount_local_disk $rf ""

#     lsblk
# }

setup_grpc() {
    local GPRC_VERSION=1.34.0
    local NUM_JOBS=`nproc`

    MY_INSTALL_DIR=/root
    mkdir -p $MY_INSTALL_DIR

    export PATH="$PATH:$MY_INSTALL_DIR/bin"

    cd ${DATA_PATH}

    git clone --recurse-submodules -b v${GPRC_VERSION} https://github.com/grpc/grpc

    cd grpc
    mkdir -p cmake/build
    pushd cmake/build
    cmake -DgRPC_INSTALL=ON \
        -DgRPC_BUILD_TESTS=OFF \
        -DCMAKE_INSTALL_PREFIX=$MY_INSTALL_DIR \
        ../..
    make -j${NUM_JOBS}
    make install
    popd

    echo "grpc build success, building hellp world example "

    cd ${DATA_PATH}/grpc/examples/cpp/helloworld
    mkdir -p cmake/build
    pushd cmake/build
    cmake -DCMAKE_PREFIX_PATH=$MY_INSTALL_DIR ../..
    make -j

    export PATH="/root:$PATH"
    grep -qxF 'export PATH=/root:$PATH' /root/.bashrc || echo 'export PATH=/root:$PATH' >> /root/.bashrc

    echo "hello world example build success"
}

setup_rocksdb() {
    lsblk

    local shard_num=$1
    local rf=$2
    local rocksdb_source="${RUBBLE_ROCKSDB_SOURCE:-$(cd "${SCRIPT_DIR}/.." && pwd)}"
    local rocksdb_dest="${DATA_PATH}/rocksdb"
    
    if [ ! -d "${rocksdb_source}/db" ] || [ ! -d "${rocksdb_source}/rubble" ]; then
        echo "RUBBLE_ROCKSDB_SOURCE must point to the local NoFDB RubbleDB RocksDB tree" >&2
        exit 1
    fi

    mkdir -p "${DATA_PATH}"
    if [ "$(cd "${rocksdb_source}" && pwd)" != "$(mkdir -p "${rocksdb_dest}" && cd "${rocksdb_dest}" && pwd)" ]; then
        rm -rf "${rocksdb_dest}"
        cp -a "${rocksdb_source}" "${rocksdb_dest}"
    fi

    cd "${rocksdb_dest}"

    bash build.sh

    cd rubble

    local nid=$( get_nid )
    for (( sid=0; sid<${shard_num}; sid++ ));
    do
        for f in db sst_dir;
        do
            mkdir -p ${DATA_PATH}/db/shard-${sid}/${f} 
        done
        local ret=$( is_head $nid $sid $rf )
        if [ "$ret" == "false" ]
        then
            local primary_node=$( sid_to_nid $sid $rf )
            local shard_dir=${SST_PATH}/node-${primary_node}/shard-${sid}
            bash create-sst-pool.sh \
                ${RUBBLE_TARGET_FILE_SIZE_BASE} \
                ${RUBBLE_MAX_NUM_MEMS_IN_FLUSH} \
                ${RUBBLE_SST_POOL_SIZE} \
                ${shard_dir} \
                ${nid} \
                ${sid} \
                ${RUBBLE_SST_SLOT_PADDING_BYTES} > /dev/null 2>&1
        fi
    done
    wait

    cd /
    sync
    for pid in $(seq 1 "$rf")
    do
        local dev=$( device_partition "$nvme_dev" "$pid" )
        umount "$dev" || true
        if [ "$pid" -gt 1 ]; then
            fsck.ext4 -y "$dev" || true
        fi
    done

    lsblk
}

install_dependencies
partition_disk $1 $2
setup_grpc
setup_rocksdb $1 $2

echo "Done!"
