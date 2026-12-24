#pragma once

#include "hashdb_internal.h"
#include "slice.h"

#include <atomic>
#include <bit>
#include <mutex>
#include <condition_variable>

class WriteBuffer {
 public:
  Gen *gen_{};
  uint8_t *start_{nullptr};
  uint8_t *cur_{nullptr};
  uint8_t *end_{nullptr};
  int writing_{0};
  uint32_t phase_{0}, committed_phase_{0}, next_phase_{0};
  uint64_t offset_{0}, next_offset_{0};
  uint64_t pad_position_{0};
  uint64_t committed_write_position_{0};
  uint64_t committed_write_serial_{0};
  uint64_t end_total_{0};  // Gen::submitted_ at the end of this buffer
  uint64_t sequence_{0};   // order of submission
  ssize_t result_{0};

  void init(Gen *g, int i);
};

// The sectors of the index with the same number modulo INDEX_LOCKS, and the lookaside for the keys in these.
// Changing either needs both Gen::mutex_ and this mutex, so reading them needs only one of the two.
// Take Gen::mutex_ first, and only one of these at a time.
struct alignas(128) IndexShard {
  std::mutex mutex;
  uint64_t locked_reads{0};  // lookups which needed the mutex, see Gen::find_unlocked()
  LookasideCache lookaside;
};

// Entries found by a lookup without the mutex.  At most all of those in a bucket and in the overflow lists.
struct FoundIndexes {
  int n;
  Index index[ELEMENTS_PER_BUCKET + FREELIST_SIZE];
  uint64_t committed;  // Gen::committed_ for these
};

#define SECTOR_CHANGE (1ull << 32)
#define SECTOR_PENDING (SECTOR_CHANGE - 1)

// To change a sector of the index, or the lookaside for the keys of that.  Needs Gen::mutex_.
class SectorWriter {
 public:
  SectorWriter(Gen *g, int sector);
  ~SectorWriter();
  SectorWriter(const SectorWriter &) = delete;

 private:
  std::lock_guard<std::mutex> lock_;
  std::atomic<uint64_t> &state_;
};

// A read of a record in progress, see Gen::begin_read().
struct DataRead {
  Index index;
  void *buf{nullptr};
  uint64_t start{0}, bytes{0};  // entire blocks, to read from disk
  uint64_t position{0};         // of the record, as Gen::submitted_
  bool from_disk{false};
  bool unverified{false};  // it may have been overwritten before a crash
  bool ok{true}, hash_ok{true};
  Data *data{nullptr};  // if not from_disk: null if it is gone, or BAD_DATA
};

bool add_hit(Data *d, uint64_t key, std::vector<HashDB::Extent> &hit);

class Gen {
 public:
  Slice *slice_;
  int igen_;
  Header *header_{nullptr};
  Header *sync_header_{nullptr};
  uint64_t size_{0};
  uint32_t buckets_{0};
  uint64_t header_offset_{0};
  uint64_t index_offset_{0};
  uint64_t index_size_{0};
  uint64_t log_offset_[2];
  uint64_t log_size_{0};
  uint64_t log_buffer_size_{0};
  uint64_t data_offset_{0};
  uint64_t data_size_{0};
  int index_parts_{0};

  void *raw_index_{nullptr};
  // Read only, as entries are read without a lock: change them with set_index() and set_next().
  const Index *index(int e) { return &((const Index *)raw_index_)[e]; }
  // For each sector of the index: SECTOR_CHANGE * the number of times that a change to it began or ended, so odd during
  // one, plus the number of entries in the lookaside for its keys.  See SectorWriter and find_unlocked().
  std::unique_ptr<std::atomic<uint64_t>[]> sector_state_;
  uint8_t *index_dirty_marks_{nullptr};
  uint8_t *sync_buffer_{nullptr};
  void dirty_sector(int s) { index_dirty_marks_[s / (INDEX_BYTES_PER_PART / ATOMIC_WRITE_SIZE)] = 1; }
  int is_marked_part(int p) { return index_dirty_marks_[p]; }
  void unmark_part(int p) { index_dirty_marks_[p] = 0; }

  // From here on changed often, so not in the same cache line as the above which every read uses.
  alignas(128) WriteBuffer lbuf_[LOG_BUFFERS];
  WriteBuffer wbuf_[WRITE_BUFFERS];
  uint32_t cur_log_{0};
  uint32_t cur_write_{0};
  uint64_t log_position_{0};
  std::unordered_map<int, int> pending_inserts_;  // uncommitted inserts (in the lookaside) by bucket
  std::atomic<bool> io_error_{false};             // sticky: a write to disk failed, no more are accepted
  bool opened_{false};

  std::condition_variable write_condition_;
  std::mutex mutex_;  // not taken by reads
  int syncing_{0};
  int sync_part_{0};
  uint64_t committed_write_position_{0};
  uint64_t committed_write_serial_{0};
  uint32_t committed_phase_{0};
  // Every record has a serial, and these are the serials following the last record which was:
  //   submitted_: given to the I/O pool to write, committed_: written and indexed, synced_: made durable.
  uint64_t submitted_serial_{0};
  uint64_t synced_serial_{0};
  int fsyncing_{0};     // a sync_upto() is in progress
  int log_writing_{0};  // a log write is in progress
  uint64_t write_sequence_{0};
  // The write position as a number which only increases: pass * data_size_ + position, where the phase is pass & 1.
  // Of sync_header_ and of the header on disk.
  uint64_t snap_total_{0}, disk_total_{0};
  uint64_t committed_pass_{0};
  // Records from passes before this may have been overwritten before a crash, see Header::unverified_.
  uint64_t verified_from_pass_{0};
  // Likewise as given to the I/O pool to write, and as written and indexed.  Changed with the lock, read without.
  alignas(128) std::atomic<uint64_t> submitted_{0};
  std::atomic<uint64_t> committed_{0};
  IndexShard shard_[INDEX_LOCKS];

  char *debug_log_{nullptr}, *debug_log_ptr_{nullptr};

  HDB *hdb();
  uint64_t block_size() { return slice_->block_size_; }
  int sectors() { return (buckets_ + (BUCKETS_PER_SECTOR - 1)) / BUCKETS_PER_SECTOR; }
  int log_phase() { return header_->index_serial_ & 1; }

  void alloc_header();
  int init_header();
  int load_header();
  void write_header(Header *h);
  void free_header();
  void snap_header();
  void set_committed(uint64_t position, uint64_t serial, uint32_t phase);
  void init_committed(uint64_t pass = 2);
  void alloc_index();
  void init_index();
  int load_index();
  void write_index_part(int p);
  void begin_index_sync();
  void end_index_sync();
  void sync_index(int p, int stop_on_marked = 0);
  int checkpoint();
  void complete_index_sync();
  void free_index();
  void free_bufs();
  void write_log_buffer();
  void write_buffer(int force_wrap = 0);
  int compute_sizes(uint64_t asize, uint32_t data_per_index);
  void init_debug_log();
  void debug_log_it(uint64_t key, const Index *i, int tag);
  void dump_debug_log();

  int init();
  int open();
  int verify();
  int close();

  // These, as most functions here other than for reads, are called with the lock held and may release it while waiting.
  void wait();
  void commit_upto(uint64_t serial);
  int sync_upto(uint64_t serial, int wait_msec = 0);

  int datasync();
  int recovery();
  int recover_log();
  int recover_data();
  int save();
  void free();
  void periodic_sync();
  int _init();
  int reinit();
  void reset_buffers();
  void set_header_offset();

  int read(uint64_t key, std::vector<HashDB::Extent> &hit);
  int next(uint64_t key, Data *d, std::vector<HashDB::Extent> &hit);
  int write(uint64_t *key, int nkeys, uint64_t value_len, HashDB::SerializeFn serializer);
  int write_remove(uint64_t *key, int nkeys, Index *i);
  Data *read_data(const Index *i);
  DataRead begin_read(const Index *i);
  DataRead begin_buffer_read(const Index &i, const Data *d);
  DataRead begin_disk_read(const Index &i, uint64_t committed);
  void read_from_disk(DataRead &r);
  void loaded(DataRead &r, bool ok);
  Data *finish_read(DataRead &r);
  Data *check_read(DataRead &r);
  // The function is only for tests, and is called with the number of each step of a lookup without the mutex.
  template <typename F>
  bool find_unlocked(uint64_t key, FoundIndexes &found, F &&step);
  template <typename F>
  void begin_read(uint64_t key, std::vector<DataRead> &reads, F &&step);
  void begin_read(uint64_t key, std::vector<DataRead> &reads);
  void begin_locked_read(uint64_t key, std::vector<DataRead> &reads);
  bool might_exist(uint64_t key);
  Data *end_read(DataRead &r, bool ok);
  WriteBuffer *get_buffer(int nkeys, uint64_t data_len);

  IndexShard &sector_shard(int s) { return shard_[s % INDEX_LOCKS]; }
  IndexShard &key_shard(uint64_t key) { return sector_shard(key_to_sector(key)); }

  int key_to_sector(uint64_t key) { return bucket_to_sector(key_to_bucket(key)); }

  // The caller has the lock.  Those which change the index or lookaside also need a SectorWriter, other than the ones
  // which have it: clean_unlocked_sector(), clean_index_part(), check_index_space() and commit_*().
  int find_key(uint64_t key, uint32_t phase, uint32_t size, uint32_t offset);
  int insert_key(uint64_t key, uint32_t phase, uint32_t size, uint32_t offset);
  void delete_key(uint64_t key, uint32_t phase, uint32_t size, uint32_t offset);
  void set_index(int e, Index i) {
    assert(sector_state_[element_to_sector(e)].load(std::memory_order_relaxed) & SECTOR_CHANGE);
    std::atomic_ref<uint64_t>(((uint64_t *)raw_index_)[e]).store(std::bit_cast<uint64_t>(i), std::memory_order_release);
  }
  void set_next(int e, int next) {
    Index i = *index(e);
    i.next_ = next;
    set_index(e, i);
  }
  void copy_index(int to, int from) {  // other than next_
    Index i = *index(from);
    i.next_ = index(to)->next_;
    set_index(to, i);
  }
  void clear_element(int e) {
    Index i = *index(e);
    i.size_ = 0;
    set_index(e, i);
  }
  void set_overflow_present(int b, int n) { set_next(bucket_to_first_element(b), n); }
  void set_overflow_head(int b, int n) { set_next(bucket_to_first_element(b) + 1, n); }
  void set_freelist_present(int s, int n) { set_next(sector_to_first_element(s) + 2, n); }
  void set_freelist_head(int s, int n) { set_next(sector_to_first_element(s) + 3, n); }
  void set_element(int e, uint64_t key, bool phase, uint32_t size, uint32_t offset);
  void add_pending(uint64_t key, int n);
  template <typename F>
  void find_indexes(uint64_t key, F &&found);
  void delete_collision(uint64_t key);
  void init_sector(int s);
  int delete_bucket_element(int e, int b);
  int delete_overflow_element(int e, int p, int b);
  void reserve_log_space(int nkeys);
  void insert_log(uint64_t *key, int nkeys, Index *i);
  int key_to_bucket(uint64_t key) { return ((uint32_t)key) % buckets_; }
  int sector_has_space(int s);
  int check_index_space(uint64_t *key, int nkeys);
  void insert_lookaside(uint64_t key, Index *i, const Data *d);
  int delete_lookaside(uint64_t key, Index *i);
  void clean_sector(int s);
  void clean_unlocked_sector(int s);
  void clean_index_part(int p);
  void commit_log_entry(LogEntry *d);
  void commit_data(Data *d, int recovery = 0);
  void commit_buffer(uint8_t *start, uint8_t *end);
  void discard_buffer(uint8_t *start, uint8_t *end);
  int check_data(Data *d, uint64_t o, uint64_t l, uint32_t offset, int recovery = 0);
  void chain_keys_for_write(Data *d);

  ssize_t pwrite(int fd, const void *buf, size_t count, off_t offset);
  ssize_t pread(int fd, void *buf, size_t count, off_t offset);

  Gen(Slice *aslice, int aigen = 0);
};

// Find the entries for a key in the index without a mutex.  Returns false if that is needed: there are entries for the
// sector in the lookaside, or it is being changed.
template <typename F>
inline bool Gen::find_unlocked(uint64_t key, FoundIndexes &found, F &&step) {
  const int b = key_to_bucket(key), s = bucket_to_sector(b);
  const uint16_t tag = KEY2TAG(key);
  const std::atomic<uint64_t> &state = sector_state_[s];
  auto load = [&](int e) {
    return std::bit_cast<Index>(__atomic_load_n(&((const uint64_t *)raw_index_)[e], __ATOMIC_ACQUIRE));
  };
  auto check = [&](const Index &i) {
    if (i.tag_ == tag && i.size_) found.index[found.n++] = i;
  };
  for (int tries = 0; tries < 4; tries++) {
    const uint64_t before = state.load(std::memory_order_acquire);
    if (before & (SECTOR_CHANGE | SECTOR_PENDING)) return false;  // with the mutex waits for the change
    step(0);
    found.n = 0;
    const int first = bucket_to_first_element(b);
    const Index i0 = load(first), i1 = load(first + 1);  // these have the head of the overflow list
    check(i0);
    check(i1);
    for (int e = first + 2; e < first + BUCKET_SIZE; e++) check(load(e));
    step(1);
    if (i0.next_)
      // The links may be changing, so do not rely on these ending.  They can not leave the sector.
      for (int n = i1.next_, last = -1, steps = 0; n != last && steps < FREELIST_SIZE; steps++) {
        const Index i = load(overflow_element(s, n));
        check(i);
        last = n;
        n = i.next_;
      }
    // Before checking the state: a pass is only started once the sectors have been cleaned, see set_committed().
    found.committed = committed_.load(std::memory_order_acquire);
    step(2);
    if (state.load(std::memory_order_relaxed) == before) return true;
  }
  return false;
}

// Begin all the reads for a key, without the lock.
template <typename F>
inline void Gen::begin_read(uint64_t key, std::vector<DataRead> &reads, F &&step) {
  size_t first = reads.size();
  FoundIndexes found;
  if (find_unlocked(key, found, step)) {
    step(3);
    for (int i = 0; i < found.n; i++) reads.push_back(begin_disk_read(found.index[i], found.committed));
  } else
    begin_locked_read(key, reads);
  for (; first < reads.size(); first++)
    if (reads[first].from_disk) reads[first].buf = new_aligned(reads[first].bytes);
}
