#!/bin/bash

# set -x

# 新增 username
if [ $# != 9 ]; then
    echo "Usage: bash eval.sh phase workload rate suffix client_num mode shard_num replication_factor username"
    echo "Got: $@"
    exit
fi

phase=$1
workload=$2
rate=$3
suffix=$4
client_num=$5
mode=$6
shard_num=$7
rf=$8
username=$9
cpu_num=$(( 1 * client_num ))
RUBBLE_TARGET_FILE_SIZE_BASE="${RUBBLE_TARGET_FILE_SIZE_BASE:-67108864}"
RUBBLE_MAX_NUM_MEMS_IN_FLUSH="${RUBBLE_MAX_NUM_MEMS_IN_FLUSH:-1}"
RUBBLE_SST_POOL_SIZE="${RUBBLE_SST_POOL_SIZE:-4000}"
RUBBLE_SST_SLOT_PADDING_BYTES="${RUBBLE_SST_SLOT_PADDING_BYTES:-5242880}"
RUBBLE_SKIP_LEGACY_POSTPROCESS="${RUBBLE_SKIP_LEGACY_POSTPROCESS:-0}"
RUBBLE_REPLY_TIMEOUT_MS="${RUBBLE_REPLY_TIMEOUT_MS:-120000}"
RUBBLE_WORKLOAD_DIR="${RUBBLE_WORKLOAD_DIR:-workloads}"
RUBBLE_DIAG="${RUBBLE_DIAG:-0}"
RUBBLE_STATUS_INTERVAL_MS="${RUBBLE_STATUS_INTERVAL_MS:-5000}"
RUBBLE_SLOW_PUT_MS="${RUBBLE_SLOW_PUT_MS:-5000}"
RUBBLE_WAL_SYNC="${RUBBLE_WAL_SYNC:-0}"
RUBBLE_READ_FILL_CACHE="${RUBBLE_READ_FILL_CACHE:-0}"
case "${RUBBLE_READ_FILL_CACHE}" in
    0|false|FALSE|False|no|NO|No|off|OFF|Off)
        RUBBLE_READ_FILL_CACHE=0
        ;;
    *)
        echo "RUBBLE_READ_FILL_CACHE must stay disabled for NoFDB RubbleDB evaluation; got ${RUBBLE_READ_FILL_CACHE}" >&2
        exit 2
        ;;
esac
RUBBLE_MUTEX_DEBUG="${RUBBLE_MUTEX_DEBUG:-0}"
RUBBLE_PRESERVE_AFTER_LOAD="${RUBBLE_PRESERVE_AFTER_LOAD:-0}"
RUBBLE_PRESERVE_AFTER_RUN="${RUBBLE_PRESERVE_AFTER_RUN:-0}"
RUBBLE_LATENCY_BREAKDOWN="${RUBBLE_LATENCY_BREAKDOWN:-0}"
RUBBLE_CPU_ACCOUNTING="${RUBBLE_CPU_ACCOUNTING:-0}"
RUBBLE_REPLICATOR_CPU_ACCOUNTING="${RUBBLE_REPLICATOR_CPU_ACCOUNTING:-${RUBBLE_CPU_ACCOUNTING}}"
RUBBLE_BREAKDOWN_SAMPLE_START_OP="${RUBBLE_BREAKDOWN_SAMPLE_START_OP:-1}"
RUBBLE_BREAKDOWN_SAMPLE_LIMIT="${RUBBLE_BREAKDOWN_SAMPLE_LIMIT:-0}"
RUBBLE_TIME_SYNC_SAMPLES="${RUBBLE_TIME_SYNC_SAMPLES:-9}"
RUBBLE_PHASE="${RUBBLE_PHASE:-${phase}}"
RUBBLE_CLIENT_IP="${RUBBLE_CLIENT_IP:-10.10.1.1}"
RUBBLE_RF="${RUBBLE_RF:-${rf}}"
if [ -z "${RUBBLE_NODE_IPS:-}" ]; then
    RUBBLE_NODE_IPS=""
    for (( i=0; i<${rf}; i++ )); do
        if [ -n "$RUBBLE_NODE_IPS" ]; then
            RUBBLE_NODE_IPS="${RUBBLE_NODE_IPS} "
        fi
        RUBBLE_NODE_IPS="${RUBBLE_NODE_IPS}10.10.1.$(( i + 2 ))"
    done
fi
read -r -a RUBBLE_NODE_IP_ARRAY <<< "${RUBBLE_NODE_IPS//,/ }"
if [ "${#RUBBLE_NODE_IP_ARRAY[@]}" -lt "${rf}" ]; then
    echo "RUBBLE_NODE_IPS must contain at least ${rf} server IPs; got: ${RUBBLE_NODE_IPS}" >&2
    exit 2
fi
RUBBLE_NODE_IPS="$(IFS=,; echo "${RUBBLE_NODE_IP_ARRAY[*]}")"

echo -e "\033[0;32m ${phase} ${workload} ${mode} \033[0m"
echo "[rubbledb-eval] phase=${phase} workload=${workload} mode=${mode} rf=${rf} shard_num=${shard_num} client_num=${client_num} rate=${rate}"
echo "[rubbledb-eval] recordcount=${RUBBLE_YCSB_RECORD_COUNT:-workload_default} operationcount=${RUBBLE_YCSB_OPERATION_COUNT:-workload_default} reply_timeout_ms=${RUBBLE_REPLY_TIMEOUT_MS}"
echo "[rubbledb-eval] fieldcount=${RUBBLE_YCSB_FIELD_COUNT:-workload_default} fieldlength=${RUBBLE_YCSB_FIELD_LENGTH:-workload_default}"
echo "[rubbledb-eval] recovery_enabled=${RUBBLE_RECOVERY_ENABLED:-false} client_ip=${RUBBLE_CLIENT_IP} node_ips=${RUBBLE_NODE_IPS}"
echo "[rubbledb-eval] diag=${RUBBLE_DIAG} status_interval_ms=${RUBBLE_STATUS_INTERVAL_MS} slow_put_ms=${RUBBLE_SLOW_PUT_MS}"
echo "[rubbledb-eval] wal_sync=${RUBBLE_WAL_SYNC} read_fill_cache=${RUBBLE_READ_FILL_CACHE} preserve_after_load=${RUBBLE_PRESERVE_AFTER_LOAD} preserve_after_run=${RUBBLE_PRESERVE_AFTER_RUN} latency_breakdown=${RUBBLE_LATENCY_BREAKDOWN} breakdown_sample_start_op=${RUBBLE_BREAKDOWN_SAMPLE_START_OP} breakdown_sample_limit=${RUBBLE_BREAKDOWN_SAMPLE_LIMIT} time_sync_samples=${RUBBLE_TIME_SYNC_SAMPLES}"
echo "[rubbledb-eval] workload_dir=${RUBBLE_WORKLOAD_DIR}"

replicator_port=50040
shard_port=50050
rubble_dir="/mnt/data/rocksdb/rubble"
# add ssh args
ssh_arg="${RUBBLE_SSH_OPTS:--o ConnectTimeout=10 -o UserKnownHostsFile=/dev/null -o StrictHostKeyChecking=no -Tq}"
scp_arg="${RUBBLE_SCP_OPTS:-${RUBBLE_SSH_OPTS:--o ConnectTimeout=10 -o UserKnownHostsFile=/dev/null -o StrictHostKeyChecking=no -q}}"

# 添加 outputs 目录
output_dir="/users/${username}/outputs"
RUBBLE_BREAKDOWN_DIR="${RUBBLE_BREAKDOWN_DIR:-${output_dir}/breakdown}"
RUBBLE_CPU_ACCOUNTING_SCRIPT="${RUBBLE_CPU_ACCOUNTING_SCRIPT:-${rubble_dir}/process_cpu_accounting.sh}"
RUBBLE_CPU_ACCOUNTING_DIR="${RUBBLE_CPU_ACCOUNTING_DIR:-${output_dir}/cpu_accounting-${suffix}}"
RUBBLE_REPLICATOR_CPU_ACCOUNTING_SCRIPT="${RUBBLE_REPLICATOR_CPU_ACCOUNTING_SCRIPT:-$(pwd)/process_cpu_accounting.sh}"
RUBBLE_NODE_CPU_ACCOUNTING="${RUBBLE_NODE_CPU_ACCOUNTING:-${RUBBLE_CPU_ACCOUNTING}}"
RUBBLE_NODE_CPU_ACCOUNTING_SCRIPT="${RUBBLE_NODE_CPU_ACCOUNTING_SCRIPT:-${rubble_dir}/node_cpu_accounting.sh}"
RUBBLE_NODE_CPU_ACCOUNTING_DIR="${RUBBLE_NODE_CPU_ACCOUNTING_DIR:-${output_dir}/node_cpu_accounting-${suffix}}"
RUBBLE_LEGACY_CPU_MONITOR="${RUBBLE_LEGACY_CPU_MONITOR:-auto}"
RUBBLE_LEGACY_SERVER_STATS="${RUBBLE_LEGACY_SERVER_STATS:-auto}"
case "${RUBBLE_NODE_CPU_ACCOUNTING}" in
    1|true|TRUE|True|yes|YES|Yes|on|ON|On)
        [ "${RUBBLE_LEGACY_CPU_MONITOR}" = "auto" ] && RUBBLE_LEGACY_CPU_MONITOR=0
        [ "${RUBBLE_LEGACY_SERVER_STATS}" = "auto" ] && RUBBLE_LEGACY_SERVER_STATS=0
        ;;
    *)
        [ "${RUBBLE_LEGACY_CPU_MONITOR}" = "auto" ] && RUBBLE_LEGACY_CPU_MONITOR=1
        [ "${RUBBLE_LEGACY_SERVER_STATS}" = "auto" ] && RUBBLE_LEGACY_SERVER_STATS=1
        ;;
esac
echo "[rubbledb-eval] cpu_accounting=${RUBBLE_CPU_ACCOUNTING} cpu_accounting_dir=${RUBBLE_CPU_ACCOUNTING_DIR}"
echo "[rubbledb-eval] replicator_cpu_accounting=${RUBBLE_REPLICATOR_CPU_ACCOUNTING} replicator_cpu_accounting_script=${RUBBLE_REPLICATOR_CPU_ACCOUNTING_SCRIPT}"
echo "[rubbledb-eval] node_cpu_accounting=${RUBBLE_NODE_CPU_ACCOUNTING} node_cpu_accounting_dir=${RUBBLE_NODE_CPU_ACCOUNTING_DIR}"
echo "[rubbledb-eval] legacy_cpu_monitor=${RUBBLE_LEGACY_CPU_MONITOR} legacy_server_stats=${RUBBLE_LEGACY_SERVER_STATS}"

# monitor 相关
cpu_monitor_pid="${rubble_dir}/cpu_monitor.pid"
sample_interval=3

rubble_server_ip()
{
    local idx=$1
    echo "${RUBBLE_NODE_IP_ARRAY[$idx]}"
}

rubble_remote_env()
{
    local local_ip=$1
    printf 'env RUBBLE_CLIENT_IP=%q RUBBLE_NODE_IPS=%q RUBBLE_RF=%q RUBBLE_LOCAL_IP=%q RUBBLE_REPLICATOR_ADDR=%q RUBBLE_TARGET_FILE_SIZE_BASE=%q RUBBLE_MAX_NUM_MEMS_IN_FLUSH=%q RUBBLE_SST_POOL_SIZE=%q RUBBLE_SST_SLOT_PADDING_BYTES=%q RUBBLE_DIAG=%q RUBBLE_STATUS_INTERVAL_MS=%q RUBBLE_SLOW_PUT_MS=%q RUBBLE_WAL_SYNC=%q RUBBLE_READ_FILL_CACHE=%q RUBBLE_MUTEX_DEBUG=%q RUBBLE_LATENCY_BREAKDOWN=%q RUBBLE_BREAKDOWN_DIR=%q RUBBLE_BREAKDOWN_SAMPLE_START_OP=%q RUBBLE_BREAKDOWN_SAMPLE_LIMIT=%q RUBBLE_PHASE=%q ' \
        "$RUBBLE_CLIENT_IP" \
        "$RUBBLE_NODE_IPS" \
        "$RUBBLE_RF" \
        "$local_ip" \
        "${RUBBLE_CLIENT_IP}:${replicator_port}" \
        "$RUBBLE_TARGET_FILE_SIZE_BASE" \
        "$RUBBLE_MAX_NUM_MEMS_IN_FLUSH" \
        "$RUBBLE_SST_POOL_SIZE" \
        "$RUBBLE_SST_SLOT_PADDING_BYTES" \
        "$RUBBLE_DIAG" \
        "$RUBBLE_STATUS_INTERVAL_MS" \
        "$RUBBLE_SLOW_PUT_MS" \
        "$RUBBLE_WAL_SYNC" \
        "$RUBBLE_READ_FILL_CACHE" \
        "$RUBBLE_MUTEX_DEBUG" \
        "$RUBBLE_LATENCY_BREAKDOWN" \
        "$RUBBLE_BREAKDOWN_DIR" \
        "$RUBBLE_BREAKDOWN_SAMPLE_START_OP" \
        "$RUBBLE_BREAKDOWN_SAMPLE_LIMIT" \
        "$RUBBLE_PHASE"
}

ssh_with_retry()
{
    local ip=$1
    local cmd=$2
    until ssh ${ssh_arg} ${USER}@${ip} "$cmd exit 0"
    do
        sleep 1
    done
}

ssh_without_retry()
{
    local ip=$1
    local cmd=$2
    ssh ${ssh_arg} ${USER}@${ip} "$cmd exit 0"
}

ssh_status()
{
    local ip=$1
    local cmd=$2
    ssh ${ssh_arg} ${USER}@${ip} "$cmd"
}

start_server_cpu_monitor()
{
    rubble_legacy_cpu_monitor_enabled || return 0

    for (( i=0; i<${rf}; i++ ))
    do
        local ip=$(rubble_server_ip "$i")
        echo "Starting monitor for ${ip}"
        ssh_with_retry ${ip} "rm -rf ${cpu_monitor_pid}; cd ${rubble_dir}; nohup bash server_start_monitor.sh "${sample_interval}" "${output_dir}/monitor-${suffix}.log" >/dev/null 2>&1 & echo \$! > ${cpu_monitor_pid};"
    done
}

kill_server_cpu_monitor()
{
    rubble_legacy_cpu_monitor_enabled || return 0

    for (( i=0; i<${rf}; i++ ))
    do
        local ip=$(rubble_server_ip "$i")
        echo "Killing monitor for ${ip}"
        ssh_with_retry ${ip} "cd ${rubble_dir}; bash server_kill_monitor.sh ${cpu_monitor_pid};"
    done
}

rubble_cpu_accounting_enabled()
{
    case "${RUBBLE_CPU_ACCOUNTING}" in
        1|true|TRUE|True|yes|YES|Yes|on|ON|On)
            return 0
            ;;
        *)
            return 1
            ;;
    esac
}

rubble_replicator_cpu_accounting_enabled()
{
    case "${RUBBLE_REPLICATOR_CPU_ACCOUNTING}" in
        1|true|TRUE|True|yes|YES|Yes|on|ON|On)
            return 0
            ;;
        *)
            return 1
            ;;
    esac
}

rubble_replicator_pid()
{
    local pid
    pid="$(pgrep -f 'site[.]ycsb[.]db[.]rocksdb[.]Replicator' | head -n 1 || true)"
    if [ -n "${pid}" ]; then
        printf '%s\n' "${pid}"
        return 0
    fi

    if [ -s replicator.pid ]; then
        pid="$(cat replicator.pid 2>/dev/null || true)"
        if [ -n "${pid}" ] && kill -0 "${pid}" >/dev/null 2>&1 &&
            ps -p "${pid}" -o args= 2>/dev/null | grep -q 'site[.]ycsb[.]db[.]rocksdb[.]Replicator'; then
            printf '%s\n' "${pid}"
            return 0
        fi
    fi
    return 1
}

rubble_replicator_cpu_accounting_snapshot()
{
    local point=$1
    rubble_replicator_cpu_accounting_enabled || return 0

    local script=${RUBBLE_REPLICATOR_CPU_ACCOUNTING_SCRIPT}
    local out_dir=${RUBBLE_CPU_ACCOUNTING_DIR}
    local pid host
    mkdir -p "${out_dir}"
    [ -f "${script}" ] || { echo "missing RubbleDB replicator CPU accounting script: ${script}" >&2; return 78; }
    pid="$(rubble_replicator_pid || true)"
    [ -n "${pid}" ] || { echo "no RubbleDB Replicator PID found" >&2; return 79; }
    host="$(hostname -f 2>/dev/null || hostname)"
    bash "${script}" snapshot "${pid}" "${out_dir}/${phase}_replicator_pid_${pid}_cpu_${point}.tsv" \
        "rubbledb" "rubbledb_baseline" "${suffix}" "${phase}" "${host}" "replicator" \
        "rubbledb_replicator" "replication_runtime" "replicator"
}

rubble_replicator_cpu_accounting_diff()
{
    rubble_replicator_cpu_accounting_enabled || return 0

    local script=${RUBBLE_REPLICATOR_CPU_ACCOUNTING_SCRIPT}
    local out_dir=${RUBBLE_CPU_ACCOUNTING_DIR}
    shopt -s nullglob
    local starts=("${out_dir}/${phase}_replicator_pid_"*_cpu_start.tsv)
    shopt -u nullglob
    [ "${#starts[@]}" -gt 0 ] || { echo "missing RubbleDB Replicator CPU accounting start files in ${out_dir}" >&2; return 80; }
    local start_file end_file out_file
    for start_file in "${starts[@]}"; do
        end_file="${start_file%_start.tsv}_end.tsv"
        out_file="${start_file%_start.tsv}_accounting.tsv"
        [ -s "${end_file}" ] || { echo "missing RubbleDB Replicator CPU accounting end file: ${end_file}" >&2; return 81; }
        bash "${script}" diff "${start_file}" "${end_file}" "${out_file}"
    done
}

rubble_legacy_cpu_monitor_enabled()
{
    case "${RUBBLE_LEGACY_CPU_MONITOR}" in
        1|true|TRUE|True|yes|YES|Yes|on|ON|On)
            return 0
            ;;
        *)
            return 1
            ;;
    esac
}

rubble_legacy_server_stats_enabled()
{
    case "${RUBBLE_LEGACY_SERVER_STATS}" in
        1|true|TRUE|True|yes|YES|Yes|on|ON|On)
            return 0
            ;;
        *)
            return 1
            ;;
    esac
}

rubble_cpu_accounting_snapshot()
{
    local point=$1
    rubble_cpu_accounting_enabled || return 0

    for (( i=0; i<${rf}; i++ ))
    do
        local ip=$(rubble_server_ip "$i")
        ssh_with_retry ${ip} "
set -euo pipefail
script=${RUBBLE_CPU_ACCOUNTING_SCRIPT}
out_dir=${RUBBLE_CPU_ACCOUNTING_DIR}
phase=${phase}
suffix=${suffix}
point=${point}
system=rubbledb
stage=rubbledb_baseline
server_index=${i}
process_label=rubbledb_db_node
mkdir -p \"\${out_dir}\"
[[ -f \"\${script}\" ]] || { echo \"missing RubbleDB CPU accounting script: \${script}\" >&2; exit 71; }
pids=\"\$(pgrep -x db_node || true)\"
[[ -n \"\${pids}\" ]] || { echo \"no RubbleDB db_node PID found on server_index=\${server_index}\" >&2; exit 72; }
host=\"\$(hostname -f 2>/dev/null || hostname)\"
for pid in \${pids}; do
    bash \"\${script}\" snapshot \"\${pid}\" \"\${out_dir}/\${phase}_server_\${server_index}_pid_\${pid}_cpu_\${point}.tsv\" \
        \"\${system}\" \"\${stage}\" \"\${suffix}\" \"\${phase}\" \"\${host}\" \"\${server_index}\" \"\${process_label}\"
done
"
    done
}

rubble_cpu_accounting_diff()
{
    rubble_cpu_accounting_enabled || return 0

    for (( i=0; i<${rf}; i++ ))
    do
        local ip=$(rubble_server_ip "$i")
        ssh_with_retry ${ip} "
set -euo pipefail
script=${RUBBLE_CPU_ACCOUNTING_SCRIPT}
out_dir=${RUBBLE_CPU_ACCOUNTING_DIR}
phase=${phase}
server_index=${i}
shopt -s nullglob
starts=(\"\${out_dir}/\${phase}_server_\${server_index}_pid_\"*_cpu_start.tsv)
[[ \${#starts[@]} -gt 0 ]] || { echo \"missing RubbleDB CPU accounting start files in \${out_dir}\" >&2; exit 73; }
for start_file in \"\${starts[@]}\"; do
    end_file=\"\${start_file%_start.tsv}_end.tsv\"
    out_file=\"\${start_file%_start.tsv}_accounting.tsv\"
    [[ -s \"\${end_file}\" ]] || { echo \"missing RubbleDB CPU accounting end file: \${end_file}\" >&2; exit 74; }
    bash \"\${script}\" diff \"\${start_file}\" \"\${end_file}\" \"\${out_file}\"
done
"
    done
}

rubble_node_cpu_accounting_enabled()
{
    case "${RUBBLE_NODE_CPU_ACCOUNTING}" in
        1|true|TRUE|True|yes|YES|Yes|on|ON|On)
            return 0
            ;;
        *)
            return 1
            ;;
    esac
}

rubble_node_cpu_accounting_snapshot()
{
    local point=$1
    rubble_node_cpu_accounting_enabled || return 0

    for (( i=0; i<${rf}; i++ ))
    do
        local ip=$(rubble_server_ip "$i")
        ssh_with_retry ${ip} "
set -euo pipefail
script=${RUBBLE_NODE_CPU_ACCOUNTING_SCRIPT}
out_dir=${RUBBLE_NODE_CPU_ACCOUNTING_DIR}
phase=${phase}
suffix=${suffix}
point=${point}
system=rubbledb
stage=rubbledb_baseline
server_index=${i}
mkdir -p \"\${out_dir}\"
[[ -f \"\${script}\" ]] || { echo \"missing RubbleDB node CPU accounting script: \${script}\" >&2; exit 75; }
host=\"\$(hostname -f 2>/dev/null || hostname)\"
bash \"\${script}\" snapshot \"\${out_dir}/\${phase}_server_\${server_index}_node_cpu_\${point}.tsv\" \
    \"\${system}\" \"\${stage}\" \"\${suffix}\" \"\${phase}\" \"\${host}\" \"\${server_index}\" server \"\${point}\"
"
    done
}

rubble_node_cpu_accounting_diff()
{
    rubble_node_cpu_accounting_enabled || return 0

    for (( i=0; i<${rf}; i++ ))
    do
        local ip=$(rubble_server_ip "$i")
        ssh_with_retry ${ip} "
set -euo pipefail
script=${RUBBLE_NODE_CPU_ACCOUNTING_SCRIPT}
out_dir=${RUBBLE_NODE_CPU_ACCOUNTING_DIR}
phase=${phase}
server_index=${i}
start_file=\"\${out_dir}/\${phase}_server_\${server_index}_node_cpu_start.tsv\"
end_file=\"\${out_dir}/\${phase}_server_\${server_index}_node_cpu_end.tsv\"
out_file=\"\${out_dir}/\${phase}_server_\${server_index}_node_cpu.tsv\"
[[ -s \"\${start_file}\" ]] || { echo \"missing RubbleDB node CPU start file: \${start_file}\" >&2; exit 76; }
[[ -s \"\${end_file}\" ]] || { echo \"missing RubbleDB node CPU end file: \${end_file}\" >&2; exit 77; }
bash \"\${script}\" diff \"\${start_file}\" \"\${end_file}\" \"\${out_file}\"
"
    done
}

snapshot_db_nodes()
{
    local label=$1
    for (( i=0; i<${rf}; i++ ))
    do
        local ip=$(rubble_server_ip "$i")
        local snapshot_file="db_nodes-${label}-${suffix}.out"
        ssh_with_retry ${ip} "cd ${rubble_dir}; { \
            date '+snapshot_time=%Y-%m-%dT%H:%M:%S%z'; \
            echo 'label=${label}'; \
            echo 'db_node_processes:'; \
            ps -eo pid,ppid,stat,lstart,cmd | grep -F './db_node' | grep -v grep || true; \
            echo 'monitor_pid_file:'; \
            if [ -f ${cpu_monitor_pid} ]; then \
                cat ${cpu_monitor_pid}; \
                pid=\$(cat ${cpu_monitor_pid}); \
                ps -p \"\$pid\" -o pid,ppid,stat,lstart,cmd 2>/dev/null || true; \
            else \
                echo 'missing'; \
            fi; \
        } > ${snapshot_file};"
    done
}

launch_node()
{
    local ip=$1
    local port=$2
    local addr=$3
    local sid=$4
    local rid=$5
    local primary_ip=$6
    

    local cgroup_opts="cgexec -g cpuset:rubble-cpu -g memory:rubble-mem"
    # gprof_opts="env HEAPPROFILE=${rubble_dir}/shard-${sid}.hprof LD_PRELOAD=/usr/local/lib/libtcmalloc.so"
    local log="shard-${sid}.out"
    local env_cmd=$(rubble_remote_env "$ip")
    
    ssh_with_retry ${ip} "cd ${rubble_dir}; \
        ulimit -n 999999; ulimit -c unlimited; \
        nohup sudo ${env_cmd} ${cgroup_opts} ${gprof_opts} ./db_node ${port} ${addr} ${sid} ${rid} ${rf} ${primary_ip} > ${log} 2>&1 &"
}

set_cgroups()
{
    for (( i=0; i<${rf}; i++ ))
    do
        local ip=$(rubble_server_ip "$i")
        ssh_with_retry ${ip} "cd ${rubble_dir}; sudo bash create_cgroups.sh ${cpu_num} > /dev/null 2>&1;"
    done
}

launch_all_nodes()
{
    # 1. prepare the environment
    for (( i=0; i<${rf}; i++ ))
    do
        local ip=$(rubble_server_ip "$i")
        ssh_without_retry ${ip} "cd ${rubble_dir}; sudo pkill -f server_start_monitor; sudo pkill -f server_kill_monitor;"
        ssh_with_retry ${ip} "rm -rf ${output_dir}; mkdir -p ${output_dir}; mkdir -p ${output_dir}/figures; mkdir -p ${RUBBLE_BREAKDOWN_DIR};"
        ssh_with_retry ${ip} "cd ${rubble_dir}; sudo killall db_node dstat iostat perf > /dev/null 2>&1;"
        ssh_with_retry ${ip} "cd ${rubble_dir}; sudo bash clean.sh ${shard_num} > /dev/null 2>&1;"
        ssh_with_retry ${ip} "cd ${rubble_dir}; sudo bash change-mode.sh ${mode} 1 4;"
    done
    set_cgroups

    # 2. launch DB instances on the server
    for (( i=0; i<${shard_num}; i++ ))
    do
        local port=$(($shard_port + $i))
	local primary_ip="$(rubble_server_ip $(( i % rf ))):$port"

        for (( j=0; j<${rf}; j++ ))
        do
            local ip="$(rubble_server_ip $(((i + j) % rf)))"
            if [ $j -eq $(($rf - 1)) ]
            then
                local next_ip="${RUBBLE_CLIENT_IP}:${replicator_port}"
            else
                local next_ip="$(rubble_server_ip $(((i + j + 1) % rf))):$port"
            fi
            launch_node $ip $port ${next_ip} $i $j $primary_ip
        done
    done
}

verify_all_nodes_alive()
{
    local missing=0
    for (( i=0; i<${shard_num}; i++ ))
    do
        local port=$(($shard_port + $i))
        for (( j=0; j<${rf}; j++ ))
        do
            local ip="$(rubble_server_ip $(((i + j) % rf)))"
            local pattern="./db_node ${port} "
            if ! ssh_status "${ip}" "pgrep -af './db_node' | grep -F -- '${pattern}' >/dev/null"
            then
                echo "[rubbledb-eval] missing db_node ip=${ip} shard=${i} replica=${j} port=${port}" >&2
                missing=1
            fi
        done
    done

    if [ "${missing}" -ne 0 ]
    then
        snapshot_db_nodes "launch-failed"
        return 1
    fi
    snapshot_db_nodes "after-launch"
    return 0
}

start_replicator()
{
    if [ "$phase" = run ]; then
        if pgrep -f 'site[.]ycsb[.]db[.]rocksdb[.]Replicator' >/dev/null 2>&1; then
            echo "[rubbledb-eval] reusing live replicator process from load phase"
            return 0
        fi
        echo "[rubbledb-eval] starting fresh replicator for run phase"
    else
        sudo killall java > /dev/null 2>&1 || true
    fi

    replicator_args=$(assemble_args)
    nohup ./bin/ycsb.sh replicator rocksdb -s -P "${RUBBLE_WORKLOAD_DIR}/workload${workload}" \
        -p port=$replicator_port $replicator_args -p replica=$rf \
        -p rubble.recovery.enabled=${RUBBLE_RECOVERY_ENABLED:-false} \
        -p rubble.latency.breakdown=${RUBBLE_LATENCY_BREAKDOWN} \
        -p rubble.breakdown.dir=${RUBBLE_BREAKDOWN_DIR} \
        -p rubble.breakdown.sample.start.op=${RUBBLE_BREAKDOWN_SAMPLE_START_OP} \
        -p rubble.breakdown.sample.limit=${RUBBLE_BREAKDOWN_SAMPLE_LIMIT} \
        -p rubble.phase=${RUBBLE_PHASE} > replicator.out 2>&1 &
    echo $! > replicator.wrapper.pid

    local t replicator_pid
    for (( t=0; t<100; t++ )); do
        replicator_pid="$(rubble_replicator_pid || true)"
        if [ -n "${replicator_pid}" ]; then
            echo "${replicator_pid}" > replicator.pid
            return 0
        fi
        sleep 0.1
    done
    echo "[rubbledb-eval] warning: Replicator Java PID not found after start" >&2
}

record_stats()
{
    rubble_legacy_server_stats_enabled || return 0

    for (( i=0; i<${rf}; i++ ))
    do
        local ip=$(rubble_server_ip "$i")
        ssh_with_retry ${ip} "cd ${rubble_dir}; nohup sudo bash dstat.sh ${cpu_num} > /dev/null 2>&1 &"
        ssh_with_retry ${ip} "cd ${rubble_dir}; nohup sudo bash iostat.sh > /dev/null 2>&1 &"
        ssh_with_retry ${ip} "cd ${rubble_dir}; ps aux | grep -E './db_node' > pids.out;"
        ssh_with_retry ${ip} "cd ${rubble_dir}; nohup top -H -b -d 1 -w 512 > top.out 2>&1 &"
        # ssh_with_retry ${ip} "cd ${rubble_dir}; nohup bash perf.sh ${suffix} 0,2,4,6 600 > /dev/null 2>&1 &"
        ssh_with_retry ${ip} "cd ${rubble_dir}; nohup nethogs -t -a -v 3 > nethogs.out 2>&1 &"
        ssh_with_retry ${ip} "cd ${rubble_dir}; bash mark-load-end.sh ${shard_num} ${suffix};"
    done
}

assemble_args()
{
    local arg="-p shard=${shard_num} -p client=${client_num} -p rubble.node.ips=${RUBBLE_NODE_IPS} -p rubble.replicator.addr=${RUBBLE_CLIENT_IP}:${replicator_port} -p rubble.shard.port.base=${shard_port} -p rubble.latency.breakdown=${RUBBLE_LATENCY_BREAKDOWN} -p rubble.breakdown.dir=${RUBBLE_BREAKDOWN_DIR} -p rubble.breakdown.sample.start.op=${RUBBLE_BREAKDOWN_SAMPLE_START_OP} -p rubble.breakdown.sample.limit=${RUBBLE_BREAKDOWN_SAMPLE_LIMIT} -p rubble.time.sync.samples=${RUBBLE_TIME_SYNC_SAMPLES} -p rubble.phase=${RUBBLE_PHASE} "
    for (( i=0; i<${shard_num}; i++ ))
    do
        local port=$(($shard_port + $i))
        local head_ip="$(rubble_server_ip $(( i % rf )))"
        local tail_ip="$(rubble_server_ip $(((i + rf - 1) % rf)))"
        arg=$arg"-p head${i}=${head_ip}:${port} -p tail${i}=${tail_ip}:${port} "
    done

    echo $arg
}

relax_cpu()
{
    for (( i=0; i<${rf}; i++ ))
    do
        local ip=$(rubble_server_ip "$i")
        local cpu=`ssh_with_retry ${ip} "lscpu;" | grep "NUMA node0 CPU(s)" | awk '{print $(NF)}'`
        ssh_with_retry ${ip} "sudo cgset -r cpuset.cpus=${cpu} rubble-cpu;"
    done
}

wait_pending_jobs()
{
    local pid=()

    for (( i=0; i<${shard_num}; i++ ))
    do
        local db_dir="/mnt/data/db/shard-${i}/db/LOG"

        for (( j=0; j<${rf}; j++ ))
        do
            local ip="$(rubble_server_ip $(((i + j) % rf)))"
            ssh_with_retry ${ip} "cd ${rubble_dir}; bash wait-pending-jobs.sh ${db_dir};" &
            pid[$(($i * $rf + $j))]=$!
        done
    done

    for i in ${pid[@]}
    do
        wait $i
    done
}

massacre()
{
    sudo killall java > /dev/null 2>&1 || true
    for (( t=0; t<50; t++ ))
    do
        if ! pgrep -x java > /dev/null 2>&1
        then
            break
        fi
        sleep 0.1
    done
    for (( i=0; i<${rf}; i++ ))
    do
        local ip=$(rubble_server_ip "$i")
        ssh_with_retry ${ip} "sudo killall db_node dstat iostat perf top python3 nethogs;"
    done
}

kill_server_measurement_tools()
{
    for (( i=0; i<${rf}; i++ ))
    do
        local ip=$(rubble_server_ip "$i")
        ssh_with_retry ${ip} "sudo killall dstat iostat perf top python3 nethogs;"
    done
}

recreate_sst_pool()
{
    echo "Recreating SST Pool......"
    # recreate sst pool
    local pid=()
    for (( i=0; i<${rf}; i++ ))
    do
        local ip=$(rubble_server_ip "$i")
        # 64 MiB sst
        ssh_with_retry ${ip} "cd ${rubble_dir}; bash verify-sst-pool.sh ${RUBBLE_TARGET_FILE_SIZE_BASE} ${RUBBLE_MAX_NUM_MEMS_IN_FLUSH} ${RUBBLE_SST_POOL_SIZE} ${shard_num} ${rf} 1 ${RUBBLE_SST_SLOT_PADDING_BYTES}" >> recover-$i.log 2>&1 &
        pid[$i]=$!
    done
    for i in ${pid[@]}
    do
        wait $i
    done
    echo "Done!"
}

process_results()
{
	start_cut=$1
	end_cut=$2

    grep Throughput ycsb.out
    cp ycsb.out ${output_dir}/ycsb-${suffix}.out
    cp replicator.out ${output_dir}/replicator-${suffix}.out
    python3 plot-thru.py ${output_dir}/ycsb-${suffix}.out 10 ${start_cut} ${end_cut}

    runtime=`grep "RunTime(ms)" ycsb.out | tail -1 | cut -d ',' -f 3`

    for (( i=0; i<${rf}; i++ ))
    do
        local ip=$(rubble_server_ip "$i")
        ssh_with_retry ${ip} "cd ${rubble_dir}; bash save-result.sh ${shard_num} ${suffix} ${username};"
        ssh_with_retry ${ip} "cd ${rubble_dir}; python3 plot-dstat.py ${output_dir}/dstat-${suffix}.csv 10 ${cpu_num};"
        ssh_with_retry ${ip} "cd ${rubble_dir}; python3 plot-iostat.py ${output_dir}/iostat-${suffix}.out 10;"
        # 新增 username 参数
        ssh_with_retry ${ip} "cd ${rubble_dir}; python3 network-breakdown.py ${suffix} ${shard_num} ${runtime} ${username} > ${output_dir}/network_breakdown_${suffix}.out;"
    done
}

get_results()
{
    for (( i=0; i<${rf}; i++ ))
    do
        local ip=$(rubble_server_ip "$i")
        scp ${scp_arg} -r ${USER}@${ip}:${output_dir} ${output_dir}/
        mv ${output_dir}/outputs ${output_dir}/server_$(($i + 1))-${phase}-workload${workload}-clientthreads_${client_num}
        # 删除文件，仅保留 monitor
        sudo rm -rf ${output_dir}/server_$(($i + 1))-${phase}-workload${workload}-clientthreads_${client_num}/top*
        sudo rm -rf ${output_dir}/server_$(($i + 1))-${phase}-workload${workload}-clientthreads_${client_num}/LOG*
        sudo rm -rf ${output_dir}/server_$(($i + 1))-${phase}-workload${workload}-clientthreads_${client_num}/figures
        sudo rm -rf ${output_dir}/server_$(($i + 1))-${phase}-workload${workload}-clientthreads_${client_num}/*.csv
        sudo rm -rf ${output_dir}/server_$(($i + 1))-${phase}-workload${workload}-clientthreads_${client_num}/*.pdf
        sudo rm -rf ${output_dir}/server_$(($i + 1))-${phase}-workload${workload}-clientthreads_${client_num}/*.out
        sudo rm -rf ${output_dir}/server_$(($i + 1))-${phase}-workload${workload}-clientthreads_${client_num}/*.jpg
    done
}

# 修改 recordcount，operationcount 的值
# update_workload_file() {
#     # local shard_num=$1
#     # 30M
#     local cnt=30000000
#     for wl in "a" "b" "c" "d" "f" "g"
#     do
#         sed -i "s/recordcount=[0-9]\+/recordcount=${cnt}/g" workloads/workload${wl}
#         sed -i "s/operationcount=[0-9]\+/operationcount=${cnt}/g" workloads/workload${wl}
#     done
# }


# 0. Clean the environment. In NoFDB experiment 04, the paired read run reuses
# the live db_node and replicator processes left by the immediately preceding
# load phase.
if [ "$phase" = run ]; then
    kill_server_measurement_tools
    snapshot_db_nodes "run-after-reuse-cleanup"
else
    massacre
fi

# 每次跑之前都清理一下 sst-pool
# recreate_sst_pool

# make output dir
mkdir -p "${output_dir}"
mkdir -p "${output_dir}/figures"
mkdir -p "${RUBBLE_BREAKDOWN_DIR}"

# 1. start db instances. A measured load starts from a clean DB. A measured run
# must reuse the DB created by an earlier load phase.
case "$phase" in
    load)
        launch_all_nodes
        sleep 2
        verify_all_nodes_alive || exit 6
        ;;
    run)
        echo "[rubbledb-eval] reusing live db_node processes from load phase"
        snapshot_db_nodes "run-before-replicator"
        ;;
    *)
        echo "unsupported phase: ${phase}; expected load or run" >&2
        exit 3
        ;;
esac

# 2. start the replicator
start_replicator

# 3. run the selected YCSB phase
# update_workload_file
sleep_ms=1000
echo "" > ycsb.out

# 4. record performance metrics
record_stats

# 开启远端 monitor
start_server_cpu_monitor

# 5. run YCSB
accounting_rc=0
replicator_accounting_rc=0
node_accounting_rc=0
cpu_accounting_started=0
replicator_cpu_accounting_started=0
node_cpu_accounting_started=0
if rubble_node_cpu_accounting_snapshot start; then
    node_cpu_accounting_started=1
else
    node_accounting_rc=$?
fi
if [ "$node_accounting_rc" -eq 0 ]; then
    if rubble_cpu_accounting_snapshot start; then
        cpu_accounting_started=1
    else
        accounting_rc=$?
    fi
fi
if [ "$node_accounting_rc" -eq 0 ] && [ "$accounting_rc" -eq 0 ]; then
    if rubble_replicator_cpu_accounting_snapshot start; then
        replicator_cpu_accounting_started=1
    else
        replicator_accounting_rc=$?
    fi
fi
if [ "$accounting_rc" -eq 0 ] && [ "$replicator_accounting_rc" -eq 0 ] && [ "$node_accounting_rc" -eq 0 ]; then
    bash $phase.sh $workload localhost:$replicator_port $shard_num $sleep_ms $rate $client_num >> ycsb.out 2>&1
    ycsb_rc=$?
elif [ "$accounting_rc" -ne 0 ]; then
    ycsb_rc=$accounting_rc
elif [ "$replicator_accounting_rc" -ne 0 ]; then
    ycsb_rc=$replicator_accounting_rc
else
    ycsb_rc=$node_accounting_rc
fi

pending_rc=0
if [ "$phase" = load ] && [ "$ycsb_rc" -eq 0 ]; then
    wait_pending_jobs
    pending_rc=$?
fi

if [ "$replicator_cpu_accounting_started" -eq 1 ] && [ "$replicator_accounting_rc" -eq 0 ]; then
    rubble_replicator_cpu_accounting_snapshot end || replicator_accounting_rc=$?
fi
if [ "$replicator_cpu_accounting_started" -eq 1 ] && [ "$replicator_accounting_rc" -eq 0 ]; then
    rubble_replicator_cpu_accounting_diff || replicator_accounting_rc=$?
fi
if [ "$cpu_accounting_started" -eq 1 ]; then
    rubble_cpu_accounting_snapshot end || accounting_rc=$?
fi
if [ "$cpu_accounting_started" -eq 1 ] && [ "$accounting_rc" -eq 0 ]; then
    rubble_cpu_accounting_diff || accounting_rc=$?
fi
if [ "$node_cpu_accounting_started" -eq 1 ] && [ "$node_accounting_rc" -eq 0 ]; then
    rubble_node_cpu_accounting_snapshot end || node_accounting_rc=$?
fi
if [ "$node_cpu_accounting_started" -eq 1 ] && [ "$node_accounting_rc" -eq 0 ]; then
    rubble_node_cpu_accounting_diff || node_accounting_rc=$?
fi

# 6. Kill all processes, unless this successful load/run is explicitly paired
# with the next YCSB phase that reuses the same live service.
if [ "$phase" = load ] && [ "$ycsb_rc" -eq 0 ] && [ "$pending_rc" -eq 0 ] && [ "$RUBBLE_PRESERVE_AFTER_LOAD" = "1" ]; then
    echo "[rubbledb-eval] preserving live db_node and replicator processes for paired run phase"
    kill_server_measurement_tools
    snapshot_db_nodes "load-after-measurement-cleanup"
elif [ "$phase" = run ] && [ "$ycsb_rc" -eq 0 ] && [ "$RUBBLE_PRESERVE_AFTER_RUN" = "1" ]; then
    echo "[rubbledb-eval] preserving live db_node processes for next run phase"
    sudo killall java > /dev/null 2>&1 || true
    kill_server_measurement_tools
    snapshot_db_nodes "run-after-measurement-cleanup"
else
    massacre
fi

# 关闭远端 monitor
kill_server_cpu_monitor
if [ "$phase" = load ] && [ "$ycsb_rc" -eq 0 ] && [ "$pending_rc" -eq 0 ] && [ "$RUBBLE_PRESERVE_AFTER_LOAD" = "1" ]; then
    snapshot_db_nodes "load-after-monitor-cleanup"
elif [ "$phase" = run ] && [ "$ycsb_rc" -eq 0 ] && [ "$RUBBLE_PRESERVE_AFTER_RUN" = "1" ]; then
    snapshot_db_nodes "run-after-monitor-cleanup"
fi

# 7. save results and plot figures
start_cut=1000
end_cut=300
if [ "${RUBBLE_SKIP_LEGACY_POSTPROCESS}" != "1" ]; then
    process_results ${start_cut} ${end_cut}

    # 8. get remote node's result
    get_results
else
    grep Throughput ycsb.out || true
    cp ycsb.out ${output_dir}/ycsb-${suffix}.out 2>/dev/null || true
    cp replicator.out ${output_dir}/replicator-${suffix}.out 2>/dev/null || true
fi

if [ "$ycsb_rc" -ne 0 ]; then
    exit "$ycsb_rc"
fi
if [ "$pending_rc" -ne 0 ]; then
    exit "$pending_rc"
fi
if [ "$accounting_rc" -ne 0 ]; then
    exit "$accounting_rc"
fi
if [ "$replicator_accounting_rc" -ne 0 ]; then
    exit "$replicator_accounting_rc"
fi
if [ "$node_accounting_rc" -ne 0 ]; then
    exit "$node_accounting_rc"
fi
