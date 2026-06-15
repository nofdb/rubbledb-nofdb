#!/bin/bash

set -x
set -e

sst_slot_file_size() {
    echo $(( ${RUBBLE_TARGET_FILE_SIZE_BASE:-67108864} + ${RUBBLE_SST_SLOT_PADDING_BYTES:-5242880} ))
}

validate_sst_slot_pool() {
    local dir=$1
    local label=$2
    local expected_count=${RUBBLE_SST_POOL_SIZE:-4000}
    local expected_size
    local total_count
    local sized_count

    expected_size=$( sst_slot_file_size )

    if [ ! -d "$dir" ]; then
        echo "Missing RubbleDB SST slot pool for ${label}: ${dir}" >&2
        return 1
    fi

    total_count=$( find "$dir" -maxdepth 1 -type f | wc -l | tr -d ' ' )
    sized_count=$( find "$dir" -maxdepth 1 -type f -size "${expected_size}c" | wc -l | tr -d ' ' )

    if [ "$sized_count" -ne "$expected_count" ]; then
        echo "Bad RubbleDB SST slot pool for ${label}: dir=${dir} total_files=${total_count} sized_files=${sized_count} expected_files=${expected_count} expected_size=${expected_size}" >&2
        return 1
    fi
}

validate_target_sst_mounts() {
    local rf=$1
    local shard_num=$2
    local self
    local sid
    local primary_nid
    local ret
    local checked=0

    self=$( get_nid )
    for (( sid=0; sid<shard_num; sid++ )); do
        ret=$( is_head "$self" "$sid" "$rf" )
        if [ "$ret" == "false" ]; then
            primary_nid=$( sid_to_nid "$sid" "$rf" )
            validate_sst_slot_pool "/mnt/sst/node-${primary_nid}/shard-${sid}" "local node-${self} tail shard-${sid} for node-${primary_nid}"
            checked=$(( checked + 1 ))
        fi
    done

    if [ "$checked" -eq 0 ] && [ "$rf" -gt 1 ]; then
        echo "No local tail SST pools were expected for node-${self}; shard_num=${shard_num} rf=${rf}" >&2
        return 1
    fi
}

validate_remote_sst_mount() {
    local remote_nid=$1
    local rf=$2
    local shard_num=$3
    local local_nid
    local sid
    local local_ret
    local remote_ret
    local checked=0

    local_nid=$( get_nid )
    for (( sid=0; sid<shard_num; sid++ )); do
        local_ret=$( is_head "$local_nid" "$sid" "$rf" )
        remote_ret=$( is_head "$remote_nid" "$sid" "$rf" )
        if [ "$local_ret" == "true" ] && [ "$remote_ret" == "false" ]; then
            validate_sst_slot_pool "/mnt/remote-sst/node-${remote_nid}/shard-${sid}" "remote node-${remote_nid} tail shard-${sid} for local node-${local_nid}"
            checked=$(( checked + 1 ))
        fi
    done

    if [ "$checked" -eq 0 ]; then
        echo "No remote tail SST pools were expected for local node-${local_nid} -> remote node-${remote_nid}; shard_num=${shard_num} rf=${rf}" >&2
        return 1
    fi
}

mount_remote_disk() {
    local remote_nid=$1
    local nvme_ref=$2
    local rf=$3
    local shard_num=$4
    local allow_fsck=${5:-0}

    local local_nid=$( get_nid )
    local pid=$( nid_to_pid $local_nid $remote_nid )
    local mount_point=/mnt/remote-sst/node-${remote_nid}
    local remote_dev

    if [[ "$nvme_ref" == /dev/* ]]; then
        remote_dev=$( device_partition "$nvme_ref" "$pid" )
    else
        remote_dev=/dev/nvme${nvme_ref}n1p${pid}
    fi

    mkdir -p "$mount_point"
    ensure_remote_unmounted "$mount_point"
    if ! mount "$remote_dev" "$mount_point"; then
        if [ "${RUBBLE_ALLOW_REMOTE_FSCK:-0}" -eq 1 ] || [ "$allow_fsck" -eq 1 ]; then
            fsck.ext4 -y "$remote_dev" || true
            mount "$remote_dev" "$mount_point"
        else
            echo "Failed to mount remote SST partition ${remote_dev} at ${mount_point}; refusing automatic fsck" >&2
            exit 1
        fi
    fi
    findmnt -rn --mountpoint "$mount_point" >/dev/null
    validate_remote_sst_mount "$remote_nid" "$rf" "$shard_num"
}

ensure_unmounted() {
    local target=$1

    if findmnt -rn --mountpoint "$target" >/dev/null 2>&1; then
        rubble_run_with_timeout 10 umount "$target" >/dev/null 2>&1 || \
            rubble_run_with_timeout 10 umount -l "$target" >/dev/null 2>&1 || true
    fi
}

ensure_remote_unmounted() {
    local target=$1

    if findmnt -rn --mountpoint "$target" >/dev/null 2>&1; then
        rubble_run_with_timeout 5 umount -l "$target" >/dev/null 2>&1 || true
    fi
}

mount_target_data_disk() {
    local rf=$1
    local self=$( get_nid )
    local data_part=$( device_partition "$RUBBLE_DATA_DEVICE" 1 )
    local pid=2

    assert_approved_data_device "$RUBBLE_DATA_DEVICE"

    mkdir -p /mnt/data /mnt/sst
    if [ "$(findmnt -rn --mountpoint /mnt/data -o SOURCE 2>/dev/null || true)" != "$data_part" ]; then
        ensure_unmounted /mnt/data
        mount "$data_part" /mnt/data
    fi

    for (( nid=1; nid<=rf; nid++ )); do
        if [ "$nid" -ne "$self" ]; then
            local sst_part=$( device_partition "$RUBBLE_DATA_DEVICE" "$pid" )
            mkdir -p /mnt/sst/node-${nid}
            ensure_unmounted /mnt/sst/node-${nid}
            if ! mount -o ro,noload "$sst_part" /mnt/sst/node-${nid}; then
                echo "Failed to mount local RubbleDB SST partition ${sst_part} at /mnt/sst/node-${nid}; refusing automatic fsck" >&2
                return 1
            fi
            pid=$(( pid + 1 ))
        fi
    done
}

setup_as_target() {
    local offload=$1
    local rf=$2
    local shard_num=$3
    local private_ip=$( get_private_ip )
    local idx=$( ip_to_nid "$private_ip" )
    local subsys='subsystem'$idx

    lsblk

    /usr/local/etc/emulab/rc/rc.ifconfig shutdown
    /usr/local/etc/emulab/rc/rc.ifconfig boot

    disconnect_stale_rubble_subsystems
    cleanup_remote_sst_mounts
    cleanup_stale_nvmeof_targets

    if [ $offload -eq 1 ]; then
        modprobe -r nvme
        modprobe nvme num_p2p_queues=2
    fi

    mount_target_data_disk "$rf"
    validate_target_sst_mounts "$rf" "$shard_num"
    blockdev --flushbufs "$RUBBLE_DATA_DEVICE" || true
    blockdev --rereadpt "$RUBBLE_DATA_DEVICE" || true

    modprobe nvmet
    modprobe nvmet-rdma

    rm -f /sys/kernel/config/nvmet/ports/1/subsystems/${subsys} 2>/dev/null || true
    echo 0 > /sys/kernel/config/nvmet/subsystems/${subsys}/namespaces/1/enable 2>/dev/null || true
    rmdir /sys/kernel/config/nvmet/subsystems/${subsys}/namespaces/1 2>/dev/null || true
    rmdir /sys/kernel/config/nvmet/subsystems/${subsys} 2>/dev/null || true
    rmdir /sys/kernel/config/nvmet/ports/1 2>/dev/null || true

    mkdir -p /sys/kernel/config/nvmet/subsystems/${subsys}

    echo 1 > /sys/kernel/config/nvmet/subsystems/${subsys}/attr_allow_any_host
    
    if [ $offload -eq 1 ]; then
        echo 1 > /sys/kernel/config/nvmet/subsystems/${subsys}/attr_offload
    fi

    mkdir -p /sys/kernel/config/nvmet/subsystems/${subsys}/namespaces/1

    assert_approved_data_device "$RUBBLE_DATA_DEVICE"
    echo -n "$RUBBLE_DATA_DEVICE" > /sys/kernel/config/nvmet/subsystems/${subsys}/namespaces/1/device_path
    sleep 5
    echo 1 > /sys/kernel/config/nvmet/subsystems/${subsys}/namespaces/1/enable

    mkdir -p /sys/kernel/config/nvmet/ports/1

    echo 4420 > /sys/kernel/config/nvmet/ports/1/addr_trsvcid
    echo $private_ip > /sys/kernel/config/nvmet/ports/1/addr_traddr
    echo "rdma" > /sys/kernel/config/nvmet/ports/1/addr_trtype
    echo "ipv4" > /sys/kernel/config/nvmet/ports/1/addr_adrfam

    ln -s /sys/kernel/config/nvmet/subsystems/${subsys}/ /sys/kernel/config/nvmet/ports/1/subsystems/${subsys}
}

disconnect_subsystem() {
    local subsys=$1
    local deadline=$(( SECONDS + 20 ))

    while nvme list-subsys 2>/dev/null | grep -q "NQN=${subsys}"; do
        rubble_run_with_timeout 5 nvme disconnect -n "$subsys" >/dev/null 2>&1 || true
        rubble_delete_stale_nvmeof_controllers "$subsys"
        if [ "$SECONDS" -ge "$deadline" ]; then
            echo "Timed out disconnecting stale NVMe subsystem ${subsys}" >&2
            break
        fi
        sleep 1
    done
    udevadm settle >/dev/null 2>&1 || true
}

cleanup_remote_sst_mounts() {
    rubble_lazy_unmount_remote_sst_mounts
}

disconnect_stale_rubble_subsystems() {
    local subsys

    while read -r subsys; do
        [ -n "$subsys" ] || continue
        disconnect_subsystem "$subsys"
    done < <(nvme list-subsys 2>/dev/null | sed -n 's/.*NQN=\\(subsystem[0-9][0-9]*\\).*/\\1/p' | sort -u)
}

find_remote_disk_by_subsystem() {
    local subsys=$1
    local target_ip=$2
    local ctrl
    local ctrl_name
    local nqn
    local address
    local block
    local block_name

    for ctrl in /sys/class/nvme/nvme*; do
        [ -f "$ctrl/subsysnqn" ] || continue
        nqn=$( cat "$ctrl/subsysnqn" 2>/dev/null || true )
        [ "$nqn" == "$subsys" ] || continue

        address=$( cat "$ctrl/address" 2>/dev/null || true )
        if [ -n "$address" ] && [[ "$address" != *"traddr=${target_ip}"* ]]; then
            continue
        fi

        ctrl_name=$( basename "$ctrl" )
        for block in /sys/class/block/${ctrl_name}n*; do
            [ -e "$block" ] || continue
            block_name=$( basename "$block" )
            if [[ "$block_name" =~ ^nvme[0-9]+n[0-9]+$ ]]; then
                echo "/dev/${block_name}"
                return 0
            fi
        done
    done

    return 1
}

remote_disk_matches_subsystem() {
    local disk=$1
    local subsys=$2
    local target_ip=$3
    local disk_name
    local ctrl_name
    local nqn
    local address

    disk_name=$( basename "$disk" )
    if [[ ! "$disk_name" =~ ^(nvme[0-9]+)n[0-9]+$ ]]; then
        return 1
    fi
    ctrl_name=${BASH_REMATCH[1]}

    [ -f "/sys/class/nvme/${ctrl_name}/subsysnqn" ] || return 1
    nqn=$( cat "/sys/class/nvme/${ctrl_name}/subsysnqn" 2>/dev/null || true )
    [ "$nqn" == "$subsys" ] || return 1

    address=$( cat "/sys/class/nvme/${ctrl_name}/address" 2>/dev/null || true )
    if [ -n "$address" ] && [[ "$address" != *"traddr=${target_ip}"* ]]; then
        return 1
    fi

    return 0
}

setup_as_host() {
    local target_ip=$1
    local nvme_id=$2
    local rf=$3
    local shard_num=$4
    local nid=$( ip_to_nid $target_ip )
    local subsys='subsystem'$nid
    local remote_disk_verified=0

    modprobe nvme-rdma
    disconnect_subsystem "$subsys"
    ensure_remote_unmounted /mnt/remote-sst/node-${nid}
    local before=`nvme list`
    local before_names
    before_names="$(lsblk -dn -o NAME | grep -E '^nvme[0-9]+n[0-9]+$' || true)"

    nvme discover -t rdma -a $target_ip -s 4420
    nvme connect -t rdma -n $subsys -a $target_ip -s 4420
    while [ "$(nvme list)" == "$before" ]
    do
        sleep 1
    done

    local remote_disk=""
    local deadline=$(( SECONDS + 30 ))
    while [ -z "$remote_disk" ]; do
        remote_disk=$( find_remote_disk_by_subsystem "$subsys" "$target_ip" || true )
        if [ -n "$remote_disk" ]; then
            remote_disk_verified=1
            break
        fi

        while read -r name; do
            [ -n "$name" ] || continue
            if ! grep -qx "$name" <<< "$before_names"; then
                remote_disk="/dev/$name"
                break
            fi
        done < <(lsblk -dn -o NAME | grep -E '^nvme[0-9]+n[0-9]+$' || true)

        if [ -n "$remote_disk" ]; then
            break
        fi
        if [ "$SECONDS" -ge "$deadline" ]; then
            echo "Timed out waiting for remote NVMe namespace from ${target_ip}" >&2
            lsblk >&2 || true
            exit 1
        fi
        sleep 1
    done

    if [ "$remote_disk_verified" -ne 1 ]; then
        if remote_disk_matches_subsystem "$remote_disk" "$subsys" "$target_ip"; then
            remote_disk_verified=1
        else
            echo "Remote NVMe disk ${remote_disk} does not match ${subsys} at ${target_ip}" >&2
            exit 1
        fi
    fi

    blockdev --rereadpt "$remote_disk" || true
    udevadm settle >/dev/null 2>&1 || true
    mount_remote_disk "$nid" "$remote_disk" "$rf" "$shard_num" "$remote_disk_verified"

    lsblk
}

if [ $# -lt 2 ]
then
    echo "Usage: bash setup-nvmeof.sh target offload(0/1) rf [shard_num]"
    echo "Usage: bash setup-nvmeof.sh host target-IP nvme_id [rf] [shard_num]"
    exit
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
if [ -f "${SCRIPT_DIR}/helper.sh" ]; then
    source "${SCRIPT_DIR}/helper.sh"
else
    source /root/helper.sh
fi

if [ $1 == "target" ]
then
    rf=${3:-${RUBBLE_RF:-3}}
    shard_num=${4:-${RUBBLE_SHARD_NUM:-$rf}}
    setup_as_target "$2" "$rf" "$shard_num"
else
    rf=${4:-${RUBBLE_RF:-3}}
    shard_num=${5:-${RUBBLE_SHARD_NUM:-$rf}}
    setup_as_host "$2" "$3" "$rf" "$shard_num"
fi
