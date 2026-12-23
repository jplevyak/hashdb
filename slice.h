#pragma once

#include "hashdb_internal.h"
#include "hdb.h"
#include <memory>

// Combine the results of reads: 0 on a hit, 1 on a miss, -1 on an error.
static inline int combine_read_results(int a, int b) { return (a < 0 || b < 0) ? -1 : (a && b); }

class Slice {
 public:
  HDB *hdb_;
  int islice_;
  int fd_;
  char *pathname_;
  char *layout_pathname_;
  uint64_t layout_size_;
  uint64_t size_;
  uint64_t file_size_{0};  // 0 for raw devices
  uint64_t block_size_;    // alignment of I/O, from ATOMIC_WRITE_SIZE to SAFE_BLOCK_SIZE
  uint32_t is_raw_ : 1;
  uint32_t is_file_ : 1;
  uint32_t is_dir_ : 1;

  std::vector<std::unique_ptr<Gen>> gen_;

  int init();
  int open();
  int might_exist(uint64_t key);
  int read(uint64_t key, std::vector<HashDB::Extent> &hit);
  int write(uint64_t *key, int nkeys, uint64_t value_len, HashDB::SerializeFn serializer, HashDB::SyncMode mode);
  int verify();
  int close();

  Slice(HDB *hdb, int islice, const char *pathname, uint64_t layout_size = -1);
};
