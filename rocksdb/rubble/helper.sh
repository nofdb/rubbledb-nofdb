#!/bin/bash

RUBBLE_DATA_DEVICE="${RUBBLE_DATA_DEVICE:-${NOFDB_EVAL_DATA_DEVICE:-}}"
RUBBLE_APPROVED_DATA_DEVICE="${RUBBLE_APPROVED_DATA_DEVICE:-${NOFDB_EVAL_DATA_DEVICE:-}}"
RUBBLE_CLIENT_IP="${RUBBLE_CLIENT_IP:-10.10.1.1}"

device_partition() {
    local dev=$1
    local part=$2

    if [[ "$dev" =~ [0-9]$ ]]; then
        echo "${dev}p${part}"
    else
        echo "${dev}${part}"
    fi
}

assert_approved_data_device() {
    local dev="${1:-$RUBBLE_DATA_DEVICE}"
    local approved="${2:-$RUBBLE_APPROVED_DATA_DEVICE}"

    if [[ -z "$dev" || "$dev" == "per-node" || "$dev" != /dev/* ]]; then
        echo "Refusing to use non-concrete RubbleDB data device: ${dev}" >&2
        exit 1
    fi
    if [[ -z "$approved" || "$approved" == "per-node" || "$approved" != /dev/* ]]; then
        echo "Refusing to use non-concrete RubbleDB approved data device: ${approved}" >&2
        exit 1
    fi
    if [ "$dev" != "$approved" ]; then
        echo "Refusing to use ${dev}; approved RubbleDB data device is ${approved}" >&2
        exit 1
    fi
}

cleanup_stale_nvmeof_targets() {
    local nvmet_root=/sys/kernel/config/nvmet
    local port
    local subsystem_link
    local subsys
    local ns

    [ -d "$nvmet_root" ] || return 0

    for port in "$nvmet_root"/ports/*; do
        [ -d "$port" ] || continue
        for subsystem_link in "$port"/subsystems/*; do
            [ -e "$subsystem_link" ] || continue
            rm -f "$subsystem_link" || true
        done
        rmdir "$port" 2>/dev/null || true
    done

    for subsys in "$nvmet_root"/subsystems/subsystem*; do
        [ -d "$subsys" ] || continue
        for ns in "$subsys"/namespaces/*; do
            [ -d "$ns" ] || continue
            echo 0 > "$ns/enable" 2>/dev/null || true
            rmdir "$ns" 2>/dev/null || true
        done
        rmdir "$subsys" 2>/dev/null || true
    done
}

rubble_run_with_timeout() {
    local seconds=$1
    shift

    if command -v timeout >/dev/null 2>&1; then
        timeout -k 2 "$seconds" "$@"
    else
        "$@"
    fi
}

rubble_lazy_umount_with_deadline() {
    local seconds=$1
    local mountpoint=$2
    local pid
    local deadline

    (
        umount -l "$mountpoint" >/dev/null 2>&1
    ) &
    pid=$!
    deadline=$(( SECONDS + seconds ))

    while kill -0 "$pid" >/dev/null 2>&1; do
        if [ "$SECONDS" -ge "$deadline" ]; then
            kill -KILL "$pid" >/dev/null 2>&1 || true
            echo "Timed out detaching stale RubbleDB mount ${mountpoint}; reboot this node before retrying" >&2
            return 124
        fi
        sleep 1
    done

    wait "$pid"
}

rubble_lazy_unmount_remote_sst_mounts() {
    local mountpoint
    local failed=0

    for mountpoint in /mnt/remote-sst/node-*; do
        [ -e "$mountpoint" ] || continue
        if findmnt -rn --mountpoint "$mountpoint" >/dev/null 2>&1; then
            rubble_lazy_umount_with_deadline 5 "$mountpoint" || failed=1
        fi
    done

    [ "$failed" -eq 0 ]
}

rubble_list_stale_nvmeof_subsystems() {
    {
        nvme list-subsys 2>/dev/null | sed -n 's/.*NQN=\(subsystem[0-9][0-9]*\).*/\1/p'
        local ctrl
        local nqn
        for ctrl in /sys/class/nvme/nvme*; do
            [ -f "$ctrl/subsysnqn" ] || continue
            nqn=$(cat "$ctrl/subsysnqn" 2>/dev/null || true)
            [[ "$nqn" =~ ^subsystem[0-9]+$ ]] || continue
            printf '%s\n' "$nqn"
        done
    } | sort -u
}

rubble_delete_stale_nvmeof_controllers() {
    local wanted_subsys=${1:-}
    local ctrl
    local nqn

    for ctrl in /sys/class/nvme/nvme*; do
        [ -f "$ctrl/subsysnqn" ] || continue
        nqn=$(cat "$ctrl/subsysnqn" 2>/dev/null || true)
        [[ "$nqn" =~ ^subsystem[0-9]+$ ]] || continue
        if [ -n "$wanted_subsys" ] && [ "$nqn" != "$wanted_subsys" ]; then
            continue
        fi
        [ -w "$ctrl/delete" ] || continue
        echo 1 > "$ctrl/delete" 2>/dev/null || true
    done
}

rubble_disconnect_stale_nvmeof_hosts() {
    local subsys

    while read -r subsys; do
        [ -n "$subsys" ] || continue
        rubble_delete_stale_nvmeof_controllers "$subsys"
        rubble_run_with_timeout 5 nvme disconnect -n "$subsys" >/dev/null 2>&1 || true
    done < <(rubble_list_stale_nvmeof_subsystems)

    rubble_delete_stale_nvmeof_controllers
    rubble_run_with_timeout 5 udevadm settle >/dev/null 2>&1 || true
    rubble_lazy_unmount_remote_sst_mounts

    while read -r subsys; do
        [ -n "$subsys" ] || continue
        rubble_delete_stale_nvmeof_controllers "$subsys"
        rubble_run_with_timeout 5 nvme disconnect -n "$subsys" >/dev/null 2>&1 || true
    done < <(rubble_list_stale_nvmeof_subsystems)
}

# Parameter:
#   - node ID
#   - shard ID
#   - replication factor
# Return value:
#   - true, if node-$nid holds the primary of shard-$sid
#   - false, otherwise
is_head() {
    local nid=$1
    local sid=$2
    local rf=$3

    local idx=$(( nid - 1 ))
    if [ $(($sid % $rf)) -eq $idx ]; then
        echo "true"
    else
        echo "false"
    fi
}

# Parameter:
#   - node ID
#   - shard ID
#   - replication factor
# Return value:
#   - partition number x, so that the approved data-device partition p$x will be mount to /mnt/sst/shard-$sid on node-$nid
sid_to_pid() {
    local nid=$1
    local sid=$2
    local rf=$3

    local pid=2
    for (( i=0; i<$sid; i++ )); do
        ret=$( is_head $nid $i $rf )
        if [ "$ret" == "false" ]; then
            pid=$(( pid + 1 ))
        fi
    done

    echo $pid
}

# Parameter:
#   - local node ID a
#   - remote node ID b
# Return value:
#   - partition number x, so that the approved data-device partition p$x on node-b holds SST files from node-a
nid_to_pid() {
    local local_nid=$1
    local remote_nid=$2

    if [ $local_nid -lt $remote_nid ]; then
        pid=$(( local_nid + 1 ))
    else
        pid=$local_nid
    fi

    echo $pid
}

# Parameter:
#   - shard ID
#   - replication factor
# Return value:
#   - node ID x, so that node-x holds the primary of shard ID
sid_to_nid() {
    local sid=$1
    local rf=$2

    local nid=$(( sid % rf + 1 ))

    echo $nid 
}

normalize_rubble_node_ips() {
    local raw="${RUBBLE_NODE_IPS:-}"
    if [ -n "$raw" ]; then
        raw="${raw//,/ }"
        # shellcheck disable=SC2086
        printf '%s\n' $raw
        return 0
    fi

    local rf="${RUBBLE_RF:-3}"
    local i
    for (( i=1; i<=rf; i++ )); do
        printf '10.10.1.%d\n' "$(( i + 1 ))"
    done
}

rubble_node_ip() {
    local nid=$1
    local idx=1
    local ip
    while IFS= read -r ip; do
        if [ "$idx" -eq "$nid" ]; then
            printf '%s\n' "$ip"
            return 0
        fi
        idx=$(( idx + 1 ))
    done < <(normalize_rubble_node_ips)

    echo "RubbleDB node id ${nid} is outside RUBBLE_NODE_IPS=${RUBBLE_NODE_IPS:-unset}" >&2
    return 1
}

# Parameter:
#   - private IP
# Return value:
#   - node ID, so that node-$nid's private IP is $ip
ip_to_nid() {
    local ip=$1
    local idx=1
    local configured_ip
    while IFS= read -r configured_ip; do
        if [ "$configured_ip" = "$ip" ]; then
            echo $idx
            return 0
        fi
        idx=$(( idx + 1 ))
    done < <(normalize_rubble_node_ips)

    local last_octet=${ip##*.}
    if [[ "$last_octet" =~ ^[0-9]+$ ]]; then
        echo $(( last_octet - 1 ))
        return 0
    fi

    echo "Cannot map IP ${ip} to a RubbleDB node id" >&2
    return 1
}

get_private_ip() {
    if [ -n "${RUBBLE_LOCAL_IP:-}" ]; then
        printf '%s\n' "$RUBBLE_LOCAL_IP"
        return 0
    fi

    local host_ip configured_ip
    for host_ip in $(hostname -I); do
        while IFS= read -r configured_ip; do
            if [ "$host_ip" = "$configured_ip" ]; then
                printf '%s\n' "$host_ip"
                return 0
            fi
        done < <(normalize_rubble_node_ips)
    done

    hostname -I | awk '{print $2}'
}

# Parameter:
#   None
# Return value:
#   - node ID of the current server
get_nid() {
    local ip=$( get_private_ip )
    local nid=$( ip_to_nid $ip )
    echo $nid
}

# Parameter:
#   - replication factor
#   - mount option
# Return value:
#   None
mount_local_disk() {
    local rf=$1
    local option=$2
    local self=$( get_nid )
    local pid=2
    local data_part=$( device_partition "$RUBBLE_DATA_DEVICE" 1 )

    assert_approved_data_device "$RUBBLE_DATA_DEVICE"

    mount "$data_part" /mnt/data
    for (( nid=1; nid<=$rf; nid++ )); do
        if [ $nid -ne $self ]; then
            mkdir -p /mnt/sst/node-${nid}
            local sst_part=$( device_partition "$RUBBLE_DATA_DEVICE" "$pid" )
            if [ -n "$option" ]; then
                mount ${option} "$sst_part" /mnt/sst/node-${nid}
            else
                mount "$sst_part" /mnt/sst/node-${nid}
            fi
            pid=$(( pid + 1 ))
        fi
    done

    lsblk
}
