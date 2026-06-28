if [ $# -lt 6 ]; then
    echo "Usage: bash load.sh workload ip:port(replicator) shard_num status_interval target_rate thread_num"
    exit
fi

rm -rf null
extra_props=()
if [ -n "${RUBBLE_YCSB_RECORD_COUNT:-}" ]; then
    extra_props+=("-p" "recordcount=${RUBBLE_YCSB_RECORD_COUNT}")
fi
if [ -n "${RUBBLE_YCSB_OPERATION_COUNT:-}" ]; then
    extra_props+=("-p" "operationcount=${RUBBLE_YCSB_OPERATION_COUNT}")
fi
if [ -n "${RUBBLE_YCSB_FIELD_COUNT:-}" ]; then
    extra_props+=("-p" "fieldcount=${RUBBLE_YCSB_FIELD_COUNT}")
fi
if [ -n "${RUBBLE_YCSB_FIELD_LENGTH:-}" ]; then
    extra_props+=("-p" "fieldlength=${RUBBLE_YCSB_FIELD_LENGTH}")
fi
if [ -n "${RUBBLE_REPLY_TIMEOUT_MS:-}" ]; then
    extra_props+=("-p" "rubble.reply.timeout.ms=${RUBBLE_REPLY_TIMEOUT_MS}")
fi
RUBBLE_WORKLOAD_DIR="${RUBBLE_WORKLOAD_DIR:-workloads}"
./bin/ycsb.sh load rocksdb -s -P "${RUBBLE_WORKLOAD_DIR}/workload$1" -p rocksdb.dir=null -p replicator=$2 -p shard=$3 -p status.interval=$4 -p target=$5 "${extra_props[@]}" -threads $6
