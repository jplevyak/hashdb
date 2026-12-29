#pragma once

#include "hashdb.h"
#include "hashdb_internal.h"
#include <mutex>
#include <condition_variable>
#include <thread>
#include <atomic>
#include <barrier>
#include <vector>

class BatchReader;

class HDB : public HashDB {
 public:
  std::vector<std::unique_ptr<Slice>> slice_;
  std::mutex mutex_;
  std::thread sync_thread_;
  std::condition_variable sync_condition_;
  int exiting_{0};
  bool cache_{false};            // Retention::Cache
  bool database_{false};         // Retention::Database
  // Set by the options for open(), until close().
  bool option_read_only_{false}, option_check_hash_{false};
  bool finish_clearing_{false};  // on open, see Header::clearing_
  std::mutex reinitialize_mutex_;
  std::mutex replace_mutex_[64];  // for keys with the same number modulo 64, see replace_value()

  void stop_evacuating();
  int convert_to_database();
  int foreach_slice(void *(*pfn)(Doer *));
  void free_slices();
  void reset_options();

  std::unique_ptr<ThreadPool> io_pool_;  // writes to disk
  std::unique_ptr<BatchReader> batch_reader_;  // null if io_uring is not available
  uint32_t thread_pool_allocated_ : 1 = 0;
  int thread_pool_max_threads_{std::numeric_limits<int>::max()};
  std::atomic<uint32_t> current_write_slice_{0};

  // FUTURE Config variables
  int init_generations_{1};
  bool separate_db_per_slice_{true};
  int replication_factor_{0};

  int warn(cchar *format, ...);
  int err(cchar *format, ...);
  void crash();
  HDB();
  ~HDB() override;
};

void fail(const char *s, ...);
