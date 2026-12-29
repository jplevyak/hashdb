/*
  Copyright 2003-2019 John Plevyak, All Rights Reserved
*/
#pragma once

#include <string.h>

#include <cstdint>
#include <vector>

#include "threadpool.h"

#include <functional>
#include <span>
#include <memory>

#define HASHDB_SLICE_SIZE_MAX ((uint64_t)-1)

class HashDB {
 public:
  // When a write or remove returns (or calls back):
  //   Async: it is visible to reads, and will be made durable within several seconds.
  //   Flush: it is durable, having been written immediately.
  //   Sync: it is durable, after waiting up to sync_wait_msec_ for the disk to be idle in
  //     order to share the write with others.
  enum class SyncMode { Async, Flush, Sync };

  // What happens to the oldest values once the database is full:
  //   Fifo: they are overwritten.
  //   Cache: as Fifo, but values which are read while old are written again, so what is in use is kept.  Also write()
  //     replaces other values for the key(s), as replace(), unless write_adds_ is set.
  //   Database: nothing is lost.  Values in use are written again before they would be overwritten, and once these use
  //     fill_limit_ of the space, writes return ERROR_FULL.  write() replaces, as for Cache.
  // This is stored when a database is created.  Stored uses that, or Fifo for a new one.
  enum class Retention { Stored, Fifo, Cache, Database };

  // From write() and replace(), nearly always for Retention::Database.  Other errors are -1.  remove() is still possible.
  static const int ERROR_FULL = -2;        // the values in use have reached fill_limit_
  static const int ERROR_INDEX_FULL = -3;  // there is no space in the index for a key, see init_data_per_index_

  struct Extent {
    void *data;
    uint32_t len;
    operator bool() { return !data && !len; }
  };

  using WriteCallback = std::function<void(int)>;
  using ReadCallback = std::function<void(int, std::vector<Extent>)>;

  using BatchReadCallback = std::function<void(size_t, int, std::vector<Extent>)>;

  // Writes the value to the span, and returns its length.  Called without a lock, so those of different threads run at the
  // same time.  It must not wait for another write to become durable, as they may be in the same buffer.
  using SerializeFn = std::function<uint64_t(std::span<uint8_t>)>;

  // Specify a contiguous part of the database, may be a raw disk, directory or file.
  // The "size" is the size that will be used or allocated, and -1
  //   for file/dir or raw means use the existing or max size respectively.
  // An existing database keeps the size it was created with, and files are extended but never truncated.
  // At most 2TB, and 268 million index entries (size / init_data_per_index_), otherwise open() returns an error.
  // If "init" is true, the slice will be initialized.
  int slice(const char *pathname, uint64_t size = HASHDB_SLICE_SIZE_MAX, bool init = false);

  // Reinitialize all slices (clear data), either before or after open().  May be used concurrently with other
  // operations: writes which have not returned may or may not be cleared.  Data read before must not be
  // passed to remove() or next() afterward.  Returns 0 on success, -1 on an error or if read only.
  // After a crash either all slices are cleared or none, which may be completed by the next open().
  int reinitialize();
  static const int HDB_READ_ONLY = 0x01;
  static const int HDB_CHECK_HASH = 0x02;
  int open(int options = 0);  // Open all slices.

  // Read the set of chunks associated with the given key.
  // Returned chunks are free'd with free_chunk(), including any returned along with an error.
  // Returns 0 on success, 1 on a miss, -1 on an error.
  int read(uint64_t key, std::vector<Extent> &hit);
  int read(uint64_t key, ReadCallback callback, bool immediate_miss = false);

  // Read many keys, faster than one at a time.  The callback is called once for each key with its position in "keys",
  // the result as above, and the chunks.  They are in no particular order and other threads may call it, several at once.
  // It must not block or wait for other reads, as with io_uring (Linux 5.6 or later) a few threads do all of them.
  // Otherwise these use the thread pool.  Returns without waiting: 0 on success, -1 if the database is not open, when
  // the callback is not called.  "keys" are copied.  At most 256 are read from disk at once and the rest wait.
  int read(std::span<const uint64_t> keys, BatchReadCallback callback);

  // Write a continguous block of data and associate with the given key(s).
  // When a callback is provided, "data" and "keys" must be valid
  //   till the callback is called.  Without a callback they are copied before returning.
  // Returns 0 on success, -1 on an error: the value is too large (> write_buffer_size_ with
  //   overhead), a write to disk has failed, or read only.  Also ERROR_FULL or ERROR_INDEX_FULL.
  // Async writes return before the data is on disk.  If writing it then fails, those
  //   values are lost and all later writes, removes and close() return an error.  Reopen to recover.
  int write(uint64_t *key, int nkeys, uint64_t value_len, SerializeFn serializer, WriteCallback callback = nullptr,
            SyncMode mode = SyncMode::Async);
  int write(uint64_t *key, int nkeys, const void *data, int len, WriteCallback callback = nullptr,
            SyncMode mode = SyncMode::Async);
  int write(uint64_t key, const void *data, int len, WriteCallback callback = nullptr, SyncMode mode = SyncMode::Async);

  // Convenience for just SyncMode without callback
  int write(uint64_t *key, int nkeys, uint64_t value_len, SerializeFn serializer, SyncMode mode);
  int write(uint64_t *key, int nkeys, const void *data, int len, SyncMode mode);
  int write(uint64_t key, const void *data, int len, SyncMode mode);

  // Write a value which replaces all of those which there are for the key(s), otherwise as for write().  Another record
  // which also has other keys keeps those.  Reads find the old value or the new one, and never neither.  After a crash
  // there is also either the old one or the new one.  The exception is if there were several, for example from write():
  // these may be removed one at a time, before or after the new one is written.  If the function for the value throws then
  // nothing is changed.  Not for use with chain_collisions_, when it returns -1.
  int replace(uint64_t *key, int nkeys, uint64_t value_len, SerializeFn serializer, WriteCallback callback = nullptr,
              SyncMode mode = SyncMode::Async);
  int replace(uint64_t *key, int nkeys, const void *data, int len, WriteCallback callback = nullptr,
              SyncMode mode = SyncMode::Async);
  int replace(uint64_t key, const void *data, int len, WriteCallback callback = nullptr, SyncMode mode = SyncMode::Async);
  int replace(uint64_t *key, int nkeys, uint64_t value_len, SerializeFn serializer, SyncMode mode);
  int replace(uint64_t *key, int nkeys, const void *data, int len, SyncMode mode);
  int replace(uint64_t key, const void *data, int len, SyncMode mode);

  // Remove mapping for all keys of old_data, a result of HashDB::read, which must not have been changed.
  // Returns 0 on success, -1 on an error, including if read only.
  int remove(void *old_data, WriteCallback callback = nullptr, SyncMode mode = SyncMode::Async);
  int remove(void *old_data, SyncMode mode);

  // Get chained collision match
  int next(uint64_t key, void *old_data, std::vector<Extent> &hit);
  // int next(uint64_t key, void *old_data, Callback *callback, bool immediate_miss = false); // Deprecated/Unused?

  int get_keys(void *old_data, std::vector<uint64_t> &keys);

  // Read all the values, some at a time.  Each which is there from start_scan() until the end is returned once, though
  // twice if it is moved twice meanwhile, which needs an entire pass of the write position for each.  One which is written,
  // replaced or removed meanwhile may be returned or not.  A cache can overwrite values before the scan gets to them, and
  // then these are not returned.  The order is about that of writing.  This reads the values from disk, and does not
  // refresh them.  Several scans may be in progress, each used by one thread at a time, but none during close().
  class Scan;
  std::shared_ptr<Scan> start_scan();  // null on an error
  // Chunks are free'd with free_chunk(), and get_keys() has their keys.  Returns 0 with at least one, 1 at the end or if
  // the database was reinitialized, -1 on an error.
  int scan(Scan &scan, std::vector<Extent> &values);

  // Close all slices, after completing outstanding asynchronous operations if the thread pool is not the user's.
  // Returns non-zero if data could not be saved.
  int close();
  int free_chunk(void *);  // Free a chunk returned by read().

  // Config variables           defaults
  // Bytes of storage for each entry in the index, for a new database.  Keys are not spread evenly over the index, so use
  // about 1/3 of the average size of a value.  Otherwise some parts of it fill up early, and a write which needs one of
  // these drops an old value, or returns ERROR_INDEX_FULL for Retention::Database.
  int init_data_per_index_ = 16384;
  bool reinit_on_open_error_ = false;
  uint64_t write_buffer_size_ = 1024 * 1024;  // 1MB
  // The most data to read again after a crash, about.  The log is written once there is this much data which is not in it,
  // or 1/8 of the data area if that is less, or when its buffer is full.
  uint64_t log_interval_ = 256 * 1024 * 1024;
  int concurrency_ = 100;                     // * of slices
  int sync_wait_msec_ = 50;
  bool chain_collisions_ = false;  // for write-only only
  // For a new database.  To open an existing one it must be the same or Stored.  To change it, call reinitialize() before
  // open(), which clears the database.  The exception is that opening a Fifo or Cache with Database changes it, and keeps
  // the values, if these are within fill_limit_ and it was not in use during a crash since most of it was written.
  Retention retention_ = Retention::Stored;
  // For Retention::Cache.  A value is written again if it is read when in the oldest part of the data, of this size.  With
  // more fewer values are lost between reads, but values which are often read are written more often.
  double refresh_part_ = 0.25;
  // At most this many bytes are written again for each byte written otherwise, so nothing if there are only reads.
  double refresh_limit_ = 1;
  // Other than for Retention::Database.  If this is set before open() then it is called for each value which is about to be
  // overwritten, and if it returns true the value is written again.  So all of them are read once more from disk.  It is
  // called by a thread of the database, and must not use the database.  This is as well as can be done: writes do not wait
  // for it.  At most keep_limit_ bytes are written again for each byte written otherwise, so with 1 about half of the space
  // can be kept, and some values are lost if there is more.  Some can be saved up, as for refresh_limit_.
  std::function<bool(std::span<const uint8_t>)> keep_;
  double keep_limit_ = 1;
  bool write_adds_ = false;  // write() adds a value, as for Retention::Fifo
  // For Retention::Database, the most of the space for data which may be in use, up to 0.9.  With a part u in use, up to
  // 1 / (1 - u) bytes are written for each byte of new values.
  double fill_limit_ = 0.8;
  bool check_hash_ = false;       // Verify blake3 hash on read from disk
  bool read_only_ = false;        // Do not write to the disk.  These two can also be set by the options for open()
  int io_uring_threads_ = 4;      // for reads of many keys, 0 to use the thread pool
  std::unique_ptr<ThreadPool> thread_pool_;

  int verify();      // Verify integrity of the database metadata (very expensive).
  int dump_debug();  // dump debug info (DEVELOPER)
  virtual ~HashDB() = default;
  static std::unique_ptr<HashDB> create();
 protected:
  HashDB();
};

/*
  Usage Example

  auto db = HashDB::create();
  db->slice(".", 100000000);  // 100MB in "hashdb.data" in directory "."
  db->slice("tmp/mem.db");    // the existing file "mem.db" in "tmp", at its current size
  if (db->open()) return 1;
  uint64_t key = 0x1234123412341234ul;
  char buf[128] = "test data";
  db->write(key, buf, sizeof(buf));
  std::vector<HashDB::Extent> hits;
  db->read(key, hits);
  for (auto &hit : hits) db->free_chunk(hit.data);
  return db->close();
*/
