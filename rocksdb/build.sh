#!/bin/bash

set -euo pipefail
set -x

ROCKSDB_DIR="${RUBBLE_ROCKSDB_BUILD_DIR:-/mnt/data/rocksdb}"
NUM_JOBS="${RUBBLE_BUILD_JOBS:-$(nproc)}"

cd ${ROCKSDB_DIR}
rm -rf cmake-build-debug CMakeCache.txt CMakeFiles cmake_install.cmake
cd ${ROCKSDB_DIR}/rubble
rm -rf cmake-build-debug CMakeCache.txt CMakeFiles cmake_install.cmake

cd ${ROCKSDB_DIR}/protos
make rubble_grpc_srcs

cd ${ROCKSDB_DIR}
cmake .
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

