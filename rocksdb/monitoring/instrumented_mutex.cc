//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "monitoring/instrumented_mutex.h"

#include <array>
#include <atomic>
#include <cstdint>

#include "monitoring/perf_context_imp.h"
#include "monitoring/thread_status_util.h"
#include "test_util/sync_point.h"

namespace ROCKSDB_NAMESPACE {
namespace {
#ifndef NPERF_CONTEXT
constexpr size_t kRegisteredStatsSlots = 64;
std::array<std::atomic<Statistics*>, kRegisteredStatsSlots> registered_stats;

bool is_registered_stats(Statistics* stats) {
  if (stats == nullptr) {
    return false;
  }
  for (const auto& slot : registered_stats) {
    if (slot.load(std::memory_order_acquire) == stats) {
      return true;
    }
  }
  return false;
}

Statistics* stats_for_report(Env* env, Statistics* stats) {
  // RubbleDB can leave secondary DB mutex instrumentation with a stale stats
  // pointer after applying remote version edits. Only dereference pointers that
  // were observed during mutex construction.
  if (!is_registered_stats(stats)) {
    return nullptr;
  }
  if (env != nullptr && stats != nullptr &&
      stats->get_stats_level() > kExceptTimeForMutex) {
    return stats;
  } else {
    return nullptr;
  }
}
#endif  // NPERF_CONTEXT
}  // namespace

void RegisterStatsForMutexInstrumentation(Statistics* stats) {
#ifndef NPERF_CONTEXT
  if (stats == nullptr) {
    return;
  }
  for (auto& slot : registered_stats) {
    Statistics* current = slot.load(std::memory_order_acquire);
    if (current == stats) {
      return;
    }
    if (current == nullptr &&
        slot.compare_exchange_strong(current, stats, std::memory_order_acq_rel,
                                     std::memory_order_acquire)) {
      return;
    }
  }
#else
  (void)stats;
#endif
}

void InstrumentedMutex::Lock() {
  PERF_CONDITIONAL_TIMER_FOR_MUTEX_GUARD(
      db_mutex_lock_nanos, stats_code_ == DB_MUTEX_WAIT_MICROS,
      stats_for_report(env_, stats_), stats_code_);
  LockInternal();
}

void InstrumentedMutex::LockInternal() {
#ifndef NDEBUG
  ThreadStatusUtil::TEST_StateDelay(ThreadStatus::STATE_MUTEX_WAIT);
#endif
  mutex_.Lock();
}

void InstrumentedCondVar::Wait() {
  PERF_CONDITIONAL_TIMER_FOR_MUTEX_GUARD(
      db_condition_wait_nanos, stats_code_ == DB_MUTEX_WAIT_MICROS,
      stats_for_report(env_, stats_), stats_code_);
  WaitInternal();
}

void InstrumentedCondVar::WaitInternal() {
#ifndef NDEBUG
  ThreadStatusUtil::TEST_StateDelay(ThreadStatus::STATE_MUTEX_WAIT);
#endif
  cond_.Wait();
}

bool InstrumentedCondVar::TimedWait(uint64_t abs_time_us) {
  PERF_CONDITIONAL_TIMER_FOR_MUTEX_GUARD(
      db_condition_wait_nanos, stats_code_ == DB_MUTEX_WAIT_MICROS,
      stats_for_report(env_, stats_), stats_code_);
  return TimedWaitInternal(abs_time_us);
}

bool InstrumentedCondVar::TimedWaitInternal(uint64_t abs_time_us) {
#ifndef NDEBUG
  ThreadStatusUtil::TEST_StateDelay(ThreadStatus::STATE_MUTEX_WAIT);
#endif

  TEST_SYNC_POINT_CALLBACK("InstrumentedCondVar::TimedWaitInternal",
                           &abs_time_us);

  return cond_.TimedWait(abs_time_us);
}

}  // namespace ROCKSDB_NAMESPACE
