#!/bin/bash

set -x

start_from_step="${RUBBLE_START_FROM_STEP:-2}"
skip_install_driver="${RUBBLE_SKIP_INSTALL_DRIVER:-0}"
skip_misc="${RUBBLE_SKIP_MISC:-0}"
skip_source_sync="${RUBBLE_SKIP_SOURCE_SYNC:-0}"

echo "Start from step: ${start_from_step}"
echo "Skip install driver: ${skip_install_driver}"
echo "Skip misc: ${skip_misc}"
echo "Skip source sync: ${skip_source_sync}"

if [ $# -lt 6 ]; then
    echo "Usage: bash setup.sh username is_mlnx(0/1) shard_num IP-1 IP-2 IP-3 ..."
    exit
fi

ssh_arg="${RUBBLE_SETUP_SSH_OPTS:--o ConnectTimeout=10 -o UserKnownHostsFile=/dev/null -o StrictHostKeyChecking=no -o ServerAliveInterval=30}"
if [ -n "${RUBBLE_SSH_IDENTITY_FILE:-}" ] && [ -f "${RUBBLE_SSH_IDENTITY_FILE}" ]; then
    ssh_arg="${ssh_arg} -i ${RUBBLE_SSH_IDENTITY_FILE} -o IdentitiesOnly=yes"
fi
RUBBLE_SSH_PUBLIC_KEY="${RUBBLE_SSH_PUBLIC_KEY:-}"
if [ -z "${RUBBLE_SSH_PUBLIC_KEY}" ] && [ -n "${RUBBLE_SSH_IDENTITY_FILE:-}" ] && [ -f "${RUBBLE_SSH_IDENTITY_FILE}.pub" ]; then
    RUBBLE_SSH_PUBLIC_KEY="${RUBBLE_SSH_IDENTITY_FILE}.pub"
fi
if [ -z "${RUBBLE_SSH_PUBLIC_KEY}" ]; then
    RUBBLE_SSH_PUBLIC_KEY="${HOME}/.ssh/id_rsa.pub"
fi
ssh_down=255
ssh_up=0
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RUBBLE_REPO_ROOT="${RUBBLE_REPO_ROOT:-$(cd "${SCRIPT_DIR}/../.." && pwd)}"
RUBBLE_REMOTE_SOURCE_ROOT="${RUBBLE_REMOTE_SOURCE_ROOT:-/root/rubbledb-nofdb}"

check_connectivity() {
    status=$1
    shift 1
    for ip in $@
    do
        while true
        do
            ssh $ssh_arg -q $username@$ip exit
            if [ $? -eq $status ]
            then
                break 1
            fi
        done
    done
}

username=$1
is_mlnx=$2
shard_num=$3

shift 3

sync_dir_to_remote() {
    local src=$1
    local ip=$2
    local dst=$3
    local attempts="${RUBBLE_SETUP_RETRY_ATTEMPTS:-5}"
    local attempt

    for (( attempt=1; attempt<=attempts; attempt++ )); do
        if ssh $ssh_arg root@$ip "rm -rf ${dst}; mkdir -p ${dst}" &&
           COPYFILE_DISABLE=1 tar --format ustar -C "$src" -cf - . |
             ssh $ssh_arg root@$ip "cd ${dst}; tar -xf -"; then
            return 0
        fi

        echo "sync_dir_to_remote failed for ${ip}:${dst} (attempt ${attempt}/${attempts})" >&2
        sleep "$(( attempt * 2 ))"
    done

    return 1
}

ssh_root_retry() {
    local ip=$1
    shift
    local cmd="$*"
    local attempts="${RUBBLE_SETUP_RETRY_ATTEMPTS:-5}"
    local attempt

    for (( attempt=1; attempt<=attempts; attempt++ )); do
        if ssh $ssh_arg root@$ip "$cmd"; then
            return 0
        fi

        echo "ssh failed for ${ip} (attempt ${attempt}/${attempts})" >&2
        sleep "$(( attempt * 2 ))"
    done

    return 1
}

# Step 1: configure SSH keys on each node
log=">> key_setup.log 2>&1"
if [ "${start_from_step}" -le 1 ]; then
    if [ ! -f "${RUBBLE_SSH_PUBLIC_KEY}" ]; then
        echo "Missing RubbleDB SSH public key: ${RUBBLE_SSH_PUBLIC_KEY}" >&2
        exit 1
    fi
    for ip in $@
    do
        scp $ssh_arg "${RUBBLE_SSH_PUBLIC_KEY}" $username@$ip:~/rubble_root_authorized_key.pub
        scp $ssh_arg "${SCRIPT_DIR}/setup-keys.sh" $username@$ip:~/
        ssh $ssh_arg $username@$ip "sudo bash setup-keys.sh ${log}"
        ssh $ssh_arg $username@$ip "
            set -e
            user_home=\$(getent passwd ${username} | cut -d: -f6)
            pub_file=\"\${user_home}/rubble_root_authorized_key.pub\"
            sudo install -d -m 700 /root/.ssh
            sudo touch /root/.ssh/authorized_keys
            sudo chmod 600 /root/.ssh/authorized_keys
            if ! sudo grep -qxF \"\$(cat \"\${pub_file}\")\" /root/.ssh/authorized_keys; then
                cat \"\${pub_file}\" | sudo tee -a /root/.ssh/authorized_keys >/dev/null
            fi
            sudo chmod 600 /root/.ssh/authorized_keys
        "
    done
fi

# Step 2: set up YCSB benchmark on IP-1
log=">> ycsb_build.log 2>&1"
ycsb_node=$1
shift 1
if [ "${start_from_step}" -le 2 ]; then
    if ! ssh_root_retry "$ycsb_node" "sudo apt update ${log}; yes | sudo apt install maven python3-pip ${log}; sudo pip3 install matplotlib ${log}"; then
        echo "Failed to prepare YCSB dependencies on ${ycsb_node}" >&2
        exit 1
    fi
    if [ "${skip_source_sync}" -eq 0 ]; then
        if ! sync_dir_to_remote "${RUBBLE_REPO_ROOT}/YCSB" "$ycsb_node" "/root/YCSB"; then
            echo "Failed to sync YCSB source to ${ycsb_node}" >&2
            exit 1
        fi
    else
        if ! ssh $ssh_arg root@$ycsb_node "test -d ${RUBBLE_REMOTE_SOURCE_ROOT}/YCSB; rm -rf /root/YCSB; cp -a ${RUBBLE_REMOTE_SOURCE_ROOT}/YCSB /root/YCSB"; then
            echo "Missing remote YCSB source on ${ycsb_node}: ${RUBBLE_REMOTE_SOURCE_ROOT}/YCSB" >&2
            exit 1
        fi
    fi
    if ! ssh_root_retry "$ycsb_node" "cd /root/YCSB; nohup bash build.sh ${log} &"; then
        echo "Failed to start YCSB build on ${ycsb_node}" >&2
        exit 1
    fi
fi

# Step 3: set up Rubble from IP-2 to IP-3
log=">> rubble_build.log 2>&1"
rubble_node=$@
rubble_node_hosts=( "$@" )
rf=$#

RUBBLE_CLIENT_IP="${RUBBLE_CLIENT_IP:-$ycsb_node}"
if [ -z "${RUBBLE_NODE_IPS:-}" ]; then
    RUBBLE_NODE_IPS="$*"
fi
RUBBLE_RF="${RUBBLE_RF:-$rf}"

read -r -a rubble_node_internal_ips <<< "${RUBBLE_NODE_IPS//,/ }"
rubble_node_data_devices_csv="${RUBBLE_NODE_DATA_DEVICES:-}"
rubble_node_approved_data_devices_csv="${RUBBLE_NODE_APPROVED_DATA_DEVICES:-${RUBBLE_NODE_DATA_DEVICES:-}}"
read -r -a rubble_node_data_devices <<< "${rubble_node_data_devices_csv//,/ }"
read -r -a rubble_node_approved_data_devices <<< "${rubble_node_approved_data_devices_csv//,/ }"

rubble_node_internal_ip() {
    local idx=$1
    local value="${rubble_node_internal_ips[$idx]:-${rubble_node_hosts[$idx]}}"
    printf '%s\n' "$value"
}

rubble_validate_data_device() {
    local value=$1
    local label=$2

    if [[ -z "$value" || "$value" == "per-node" || "$value" != /dev/* ]]; then
        echo "Invalid ${label}: ${value}; expected concrete /dev/... for this server" >&2
        exit 1
    fi
}

rubble_node_data_device() {
    local idx=$1
    local value="${rubble_node_data_devices[$idx]:-${RUBBLE_DATA_DEVICE:-${NOFDB_EVAL_DATA_DEVICE:-}}}"
    rubble_validate_data_device "$value" "RUBBLE_NODE_DATA_DEVICES[$idx]"
    printf '%s\n' "$value"
}

rubble_node_approved_data_device() {
    local idx=$1
    local fallback
    fallback="$(rubble_node_data_device "$idx")"
    local value="${rubble_node_approved_data_devices[$idx]:-${RUBBLE_APPROVED_DATA_DEVICE:-$fallback}}"
    rubble_validate_data_device "$value" "RUBBLE_NODE_APPROVED_DATA_DEVICES[$idx]"
    printf '%s\n' "$value"
}

remote_rubble_env() {
    local local_ip=$1
    local idx=${2:-0}
    local data_device
    local approved_data_device
    data_device="$(rubble_node_data_device "$idx")"
    approved_data_device="$(rubble_node_approved_data_device "$idx")"
    printf 'RUBBLE_DATA_DEVICE=%q RUBBLE_APPROVED_DATA_DEVICE=%q RUBBLE_CLIENT_IP=%q RUBBLE_NODE_IPS=%q RUBBLE_RF=%q RUBBLE_SHARD_NUM=%q RUBBLE_LOCAL_IP=%q RUBBLE_SST_PARTITION_BUDGET_GIB=%q RUBBLE_TARGET_FILE_SIZE_BASE=%q RUBBLE_MAX_NUM_MEMS_IN_FLUSH=%q RUBBLE_SST_POOL_SIZE=%q RUBBLE_SST_SLOT_PADDING_BYTES=%q ' \
        "$data_device" \
        "$approved_data_device" \
        "$RUBBLE_CLIENT_IP" \
        "$RUBBLE_NODE_IPS" \
        "$RUBBLE_RF" \
        "${RUBBLE_SHARD_NUM:-$shard_num}" \
        "$local_ip" \
        "${RUBBLE_SST_PARTITION_BUDGET_GIB:-300}" \
        "${RUBBLE_TARGET_FILE_SIZE_BASE:-67108864}" \
        "${RUBBLE_MAX_NUM_MEMS_IN_FLUSH:-1}" \
        "${RUBBLE_SST_POOL_SIZE:-4000}" \
        "${RUBBLE_SST_SLOT_PADDING_BYTES:-5242880}"
}

if [ "${start_from_step}" -le 3 ]; then
    setup_pids=()
    for (( i=0; i<rf; i++ )); do
        ip=${rubble_node_hosts[$i]}
        local_ip=$(rubble_node_internal_ip "$i")
        env_cmd=$(remote_rubble_env "$local_ip" "$i")
        if [ "${skip_source_sync}" -eq 0 ]; then
            if ! sync_dir_to_remote "${RUBBLE_REPO_ROOT}/rocksdb" "$ip" "${RUBBLE_REMOTE_SOURCE_ROOT}/rocksdb"; then
                echo "Failed to sync RubbleDB source to ${ip}" >&2
                exit 1
            fi
        else
            if ! ssh $ssh_arg root@$ip "test -d ${RUBBLE_REMOTE_SOURCE_ROOT}/rocksdb/rubble"; then
                echo "Missing remote RubbleDB source on ${ip}: ${RUBBLE_REMOTE_SOURCE_ROOT}/rocksdb/rubble" >&2
                exit 1
            fi
        fi
        ssh_root_retry "$ip" "cp ${RUBBLE_REMOTE_SOURCE_ROOT}/rocksdb/rubble/helper.sh /root/helper.sh; cd ${RUBBLE_REMOTE_SOURCE_ROOT}/rocksdb/rubble; ${env_cmd} RUBBLE_ROCKSDB_SOURCE=${RUBBLE_REMOTE_SOURCE_ROOT}/rocksdb bash setup-rubble.sh ${shard_num} ${rf} ${log}; setup_rc=\$?; umount /mnt/data >/dev/null 2>&1 || true; exit \$setup_rc" &
        setup_pids+=( "$!" )
    done
    setup_rc=0
    for setup_pid in "${setup_pids[@]}"; do
        wait "$setup_pid" || setup_rc=1
    done
    if [ "$setup_rc" -ne 0 ]; then
        exit "$setup_rc"
    fi
fi

# Step 4: set up NVMeoF
# Step 4a: adjust iommu
log=">> iommu.log 2>&1"
if [ "${skip_install_driver}" -eq 0 ]; then
    for ip in $rubble_node
    do
        if [ $is_mlnx -eq 0 ]; then
            ssh $ssh_arg root@$ip "cd ${RUBBLE_REMOTE_SOURCE_ROOT}/rocksdb/rubble; bash set-iommu.sh on ${log}" &
        else
            ssh $ssh_arg root@$ip "cd ${RUBBLE_REMOTE_SOURCE_ROOT}/rocksdb/rubble; bash set-iommu.sh off ${log}" &
        fi
    done
    wait
    check_connectivity $ssh_up $rubble_node
fi

# Step 4b: install MLNX_OFED/Broadcom driver
log=">> driver.log 2>&1"
if [ "${skip_install_driver}" -eq 0 ]; then
    for ip in $rubble_node
    do
        if [ $is_mlnx -eq 1 ]; then
            param=""
            script_name="install-mlnx-ofed.sh"
        else
            param="1"
            script_name="install-broadcom-driver.sh"
        fi
        ssh $ssh_arg root@$ip "cd ${RUBBLE_REMOTE_SOURCE_ROOT}/rocksdb/rubble; nohup bash ${script_name} ${param} ${log} &"
    done
    # 这里老是会被阻塞住，得手动再关闭一次 Server 节点
    # 修改为只检测第一个节点是否关机
    check_connectivity $ssh_down ${rubble_node%% *}
    check_connectivity $ssh_up   $rubble_node
    if [ $is_mlnx -eq 0 ]; then
        param="2"
        for ip in $rubble_node; do
            ssh $ssh_arg root@$ip "cd ${RUBBLE_REMOTE_SOURCE_ROOT}/rocksdb/rubble; nohup bash ${script_name} ${param} ${log} &"
        done
    fi
fi

# Step 4c: each node nvme-connects to its successor
log=">> nvmeof.log 2>&1"
if [ "${start_from_step}" -le 4 ]; then
    nvmeof_target_pids=()
    for (( i=0; i<rf; i++ )); do
        ip=${rubble_node_hosts[$i]}
        local_ip=$(rubble_node_internal_ip "$i")
        env_cmd=$(remote_rubble_env "$local_ip" "$i")
        ssh_root_retry "$ip" "cp ${RUBBLE_REMOTE_SOURCE_ROOT}/rocksdb/rubble/helper.sh /root/helper.sh; cd ${RUBBLE_REMOTE_SOURCE_ROOT}/rocksdb/rubble; ${env_cmd} bash setup-nvmeof.sh target ${is_mlnx} ${rf} ${shard_num} ${log}" &
        nvmeof_target_pids+=( "$!" )
    done
    nvmeof_target_rc=0
    for nvmeof_target_pid in "${nvmeof_target_pids[@]}"; do
        wait "$nvmeof_target_pid" || nvmeof_target_rc=1
    done
    if [ "$nvmeof_target_rc" -ne 0 ]; then
        exit "$nvmeof_target_rc"
    fi
fi

if [ "${start_from_step}" -le 4 ]; then
    for (( i=0; i<$rf; i++))
    do
        nvme_id=1
        for (( j=0; j<$rf; j++ ))
        do
            if [ $j -ne $i ]
            then
                ip=${rubble_node_hosts[$i]}
                local_ip=$(rubble_node_internal_ip "$i")
                next_ip=$(rubble_node_internal_ip "$j")
                env_cmd=$(remote_rubble_env "$local_ip" "$i")
                if ! ssh_root_retry "$ip" "cd ${RUBBLE_REMOTE_SOURCE_ROOT}/rocksdb/rubble; ${env_cmd} bash setup-nvmeof.sh host ${next_ip} ${nvme_id} ${rf} ${shard_num} ${log}"; then
                    echo "Failed to set up NVMe-oF host ${ip} -> ${next_ip}" >&2
                    exit 1
                fi
                nvme_id=$(( nvme_id + 1 ))
            fi
        done
    done
fi

# Step 5: misc
if [ "${skip_misc}" -eq 0 ]; then
    for ip in ${rubble_node_hosts[@]}
    do
        ssh $ssh_arg root@$ip "mkswap /dev/sda4; swapon /dev/sda4;"
        ssh $ssh_arg root@$ip "bash -c 'echo core.%e.%p > /proc/sys/kernel/core_pattern'"
        ssh $ssh_arg root@$ip "mkdir ~/.config/procps"
        scp $ssh_arg "${SCRIPT_DIR}/toprc" root@$ip:~/.config/procps/
        scp $ssh_arg "${SCRIPT_DIR}/dstat" root@$ip:/usr/bin/dstat
    done
fi

echo "Done!"
