#!/bin/bash

set -euo pipefail
set -x

ROCKSDB_DIR="${RUBBLE_ROCKSDB_BUILD_DIR:-/mnt/data/rocksdb}"
NUM_JOBS="${RUBBLE_BUILD_JOBS:-$(nproc)}"
export CMAKE_PREFIX_PATH="${CMAKE_PREFIX_PATH:-/root}"

cd ${ROCKSDB_DIR}
rm -rf cmake-build-debug CMakeCache.txt CMakeFiles cmake_install.cmake
cd ${ROCKSDB_DIR}/rubble
rm -rf cmake-build-debug CMakeCache.txt CMakeFiles cmake_install.cmake

PROTOC="${RUBBLE_PROTOC:-/root/bin/protoc}"
GRPC_CPP_PLUGIN="${RUBBLE_GRPC_CPP_PLUGIN:-/root/bin/grpc_cpp_plugin}"
if [ ! -x "${PROTOC}" ]; then
    PROTOC="$(command -v protoc || true)"
fi
if [ ! -x "${GRPC_CPP_PLUGIN}" ]; then
    GRPC_CPP_PLUGIN="$(command -v grpc_cpp_plugin || true)"
fi
if [ -z "${PROTOC}" ] || [ -z "${GRPC_CPP_PLUGIN}" ]; then
    echo "missing protoc or grpc_cpp_plugin" >&2
    exit 1
fi
"${PROTOC}" \
    --proto_path="${ROCKSDB_DIR}/protos" \
    --cpp_out="${ROCKSDB_DIR}/rubble" \
    --grpc_out="${ROCKSDB_DIR}/rubble" \
    --plugin=protoc-gen-grpc="${GRPC_CPP_PLUGIN}" \
    "${ROCKSDB_DIR}/protos/rubble_kv_store.proto"

cd ${ROCKSDB_DIR}
cmake -DFAIL_ON_WARNINGS=OFF .
make clean || true
make -j${NUM_JOBS} rocksdb
if [ ! -f "${ROCKSDB_DIR}/librocksdb.a" ]; then
    static_lib="$(find "${ROCKSDB_DIR}" -maxdepth 2 -type f -name 'librocksdb*.a' | sort | head -n 1)"
    if [ -z "${static_lib}" ]; then
        echo "RocksDB static library was not generated" >&2
        exit 1
    fi
    ln -sf "${static_lib}" "${ROCKSDB_DIR}/librocksdb.a"
fi

cd ${ROCKSDB_DIR}/rubble
cmake .
make clean || true
make -j${NUM_JOBS}
