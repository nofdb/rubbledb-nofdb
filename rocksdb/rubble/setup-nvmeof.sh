#!/bin/bash

set -x
set -e

mount_remote_disk() {
    local remote_nid=$1
    local nvme_ref=$2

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
    umount "$mount_point" >/dev/null 2>&1 || true
    if ! mount "$remote_dev" "$mount_point"; then
        fsck.ext4 -y "$remote_dev" || true
        mount "$remote_dev" "$mount_point"
    fi
    findmnt -rn "$mount_point" >/dev/null
}

ensure_unmounted() {
    local target=$1

    if findmnt -rn --target "$target" >/dev/null 2>&1; then
        umount "$target" >/dev/null 2>&1 || umount -l "$target" >/dev/null 2>&1 || true
    fi
}

mount_target_data_disk() {
    local rf=$1
    local self=$( get_nid )
    local data_part=$( device_partition "$RUBBLE_DATA_DEVICE" 1 )
    local pid=2

    mkdir -p /mnt/data /mnt/sst
    if [ "$(findmnt -rn --target /mnt/data -o SOURCE 2>/dev/null || true)" != "$data_part" ]; then
        ensure_unmounted /mnt/data
        mount "$data_part" /mnt/data
    fi

    for (( nid=1; nid<=rf; nid++ )); do
        if [ "$nid" -ne "$self" ]; then
            local sst_part=$( device_partition "$RUBBLE_DATA_DEVICE" "$pid" )
            mkdir -p /mnt/sst/node-${nid}
            ensure_unmounted /mnt/sst/node-${nid}
            mount -o ro,noload "$sst_part" /mnt/sst/node-${nid}
            pid=$(( pid + 1 ))
        fi
    done
}

setup_as_target() {
    local offload=$1
    local rf=$2
    local private_ip=$( get_private_ip )
    local idx=$( ip_to_nid "$private_ip" )
    local subsys='subsystem'$idx

    lsblk

    /usr/local/etc/emulab/rc/rc.ifconfig shutdown
    /usr/local/etc/emulab/rc/rc.ifconfig boot

    if [ $offload -eq 1 ]; then
        modprobe -r nvme
        modprobe nvme num_p2p_queues=2
    fi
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

    mount_target_data_disk "$rf"
}

setup_as_host() {
    local target_ip=$1
    local nvme_id=$2
    local nid=$( ip_to_nid $target_ip )
    local subsys='subsystem'$nid

    modprobe nvme-rdma
    umount /mnt/remote-sst/node-${nid} >/dev/null 2>&1 || true
    nvme disconnect -n $subsys >/dev/null 2>&1 || true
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

    mount_remote_disk $nid "$remote_disk"

    lsblk
}

if [ $# -lt 2 ]
then
    echo "Usage: bash setup-nvmeof.sh target offload(0/1) rf"
    echo "Usage: bash setup-nvmeof.sh host target-IP nvme_id"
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
    setup_as_target $2 $3
else
    setup_as_host $2 $3
fi
