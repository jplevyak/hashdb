#pragma once

#include "hdb.h"

// Reads for HashDB::read() of many keys, using io_uring.  A few threads look up the keys, submit the reads to the
// disk, and call the callbacks, so that no thread waits for each read and system calls are shared.
class BatchReader {
 public:
  // Returns null if io_uring is not available: not Linux, an old kernel, or blocked as it is in many containers.
  static std::unique_ptr<BatchReader> create(HDB *hdb);

  // Never waits.  Returns -1 after stop().
  virtual int read(std::span<const uint64_t> keys, HashDB::BatchReadCallback callback) = 0;
  // Complete all reads, including any started by their callbacks.
  virtual void stop() = 0;
  virtual ~BatchReader() = default;
};
