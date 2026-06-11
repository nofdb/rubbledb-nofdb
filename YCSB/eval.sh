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
RUBBLE_SST_POOL_SIZE="${RUBBLE_SST_POOL_SIZE:-5000}"
RUBBLE_SST_SLOT_PADDING_BYTES="${RUBBLE_SST_SLOT_PADDING_BYTES:-5242880}"
RUBBLE_SKIP_LEGACY_POSTPROCESS="${RUBBLE_SKIP_LEGACY_POSTPROCESS:-0}"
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

replicator_port=50040
shard_port=50050
rubble_dir="/mnt/data/rocksdb/rubble"
# add ssh args
ssh_arg="-o ConnectTimeout=10 -o UserKnownHostsFile=/dev/null -o StrictHostKeyChecking=no -Tq"
scp_arg="-o ConnectTimeout=10 -o UserKnownHostsFile=/dev/null -o StrictHostKeyChecking=no -q"

# 添加 outputs 目录
output_dir="/users/${username}/outputs"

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
    printf 'env RUBBLE_CLIENT_IP=%q RUBBLE_NODE_IPS=%q RUBBLE_RF=%q RUBBLE_LOCAL_IP=%q RUBBLE_REPLICATOR_ADDR=%q RUBBLE_TARGET_FILE_SIZE_BASE=%q RUBBLE_MAX_NUM_MEMS_IN_FLUSH=%q RUBBLE_SST_POOL_SIZE=%q RUBBLE_SST_SLOT_PADDING_BYTES=%q ' \
        "$RUBBLE_CLIENT_IP" \
        "$RUBBLE_NODE_IPS" \
        "$RUBBLE_RF" \
        "$local_ip" \
        "${RUBBLE_CLIENT_IP}:${replicator_port}" \
        "$RUBBLE_TARGET_FILE_SIZE_BASE" \
        "$RUBBLE_MAX_NUM_MEMS_IN_FLUSH" \
        "$RUBBLE_SST_POOL_SIZE" \
        "$RUBBLE_SST_SLOT_PADDING_BYTES"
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

start_server_cpu_monitor()
{
    for (( i=0; i<${rf}; i++ ))
    do
        local ip=$(rubble_server_ip "$i")
        echo "Starting monitor for ${ip}"
        ssh_with_retry ${ip} "rm -rf ${cpu_monitor_pid}; cd ${rubble_dir}; nohup bash server_start_monitor.sh "${sample_interval}" "${output_dir}/monitor-${suffix}.log" >/dev/null 2>&1 & echo \$! > ${cpu_monitor_pid};"
    done
}

kill_server_cpu_monitor()
{
    for (( i=0; i<${rf}; i++ ))
    do
        local ip=$(rubble_server_ip "$i")
        echo "Killing monitor for ${ip}"
        ssh_with_retry ${ip} "cd ${rubble_dir}; bash server_kill_monitor.sh ${cpu_monitor_pid};"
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
        ssh_with_retry ${ip} "rm -rf ${output_dir}; mkdir -p ${output_dir}; mkdir -p ${output_dir}/figures;"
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

launch_existing_nodes()
{
    for (( i=0; i<${rf}; i++ ))
    do
        local ip=$(rubble_server_ip "$i")
        ssh_without_retry ${ip} "cd ${rubble_dir}; sudo pkill -f server_start_monitor; sudo pkill -f server_kill_monitor;"
        ssh_with_retry ${ip} "cd ${rubble_dir}; sudo killall db_node dstat iostat perf top python3 nethogs > /dev/null 2>&1;"
        ssh_with_retry ${ip} "cd ${rubble_dir}; sudo bash change-mode.sh ${mode} 1 4;"
    done
    set_cgroups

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

start_replicator()
{
    sudo killall java > /dev/null 2>&1 || true
    replicator_args=$(assemble_args)
    ./bin/ycsb.sh replicator rocksdb -s -P workloads/workload${workload} \
        -p port=$replicator_port $replicator_args -p replica=$rf \
        -p rubble.recovery.enabled=${RUBBLE_RECOVERY_ENABLED:-false} > replicator.out 2>&1 &
}

record_stats()
{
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
    local arg="-p shard=${shard_num} -p client=${client_num} -p rubble.node.ips=${RUBBLE_NODE_IPS} -p rubble.replicator.addr=${RUBBLE_CLIENT_IP}:${replicator_port} "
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


# 0. clean the environment
massacre

# 每次跑之前都清理一下 sst-pool
# recreate_sst_pool

# make output dir
mkdir -p "${output_dir}"
mkdir -p "${output_dir}/figures"

# 1. start db instances
launch_all_nodes

# 2. start the replicator
start_replicator

# 3. load the database
# update_workload_file
sleep_ms=1000
echo "" > ycsb.out
if [ $phase != load ]; then
    relax_cpu

    bash load.sh $workload localhost:$replicator_port $shard_num $sleep_ms 120000 $client_num > ycsb.out 2>&1

    wait_pending_jobs

    massacre
    launch_existing_nodes
    start_replicator

    set_cgroups
fi

# 4. record performance metrics
record_stats

# 开启远端 monitor
start_server_cpu_monitor

# 5. run YCSB
bash $phase.sh $workload localhost:$replicator_port $shard_num $sleep_ms $rate $client_num >> ycsb.out 2>&1

# 6. kill all processes
massacre

# 关闭远端 monitor
kill_server_cpu_monitor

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
