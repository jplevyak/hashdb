#pragma once

#include "hashdb_internal.h"
#include "slice.h"

#include <atomic>
#include <bit>
#include <mutex>
#include <condition_variable>
#include <thread>
#include <limits>

class WriteBuffer {
 public:
  Gen *gen_{};
  uint8_t *start_{nullptr};
  uint8_t *cur_{nullptr};
  uint8_t *end_{nullptr};
  int writing_{0};
  std::atomic<uint32_t> copying_{0};  // records which are not complete, see Gen::reserve()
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

// For the sectors of the index with the same number modulo INDEX_LOCKS, and the lookaside for the keys in these.
// Changing either needs both Gen::mutex_ and this mutex.  They can be read with one of the two, or with neither by
// find_unlocked().  Take Gen::mutex_ first, and only one of these at a time.
struct alignas(64) IndexShard {
  std::mutex mutex;
  uint64_t locked_reads{0};  // lookups which needed the mutex
};

// The number of threads which are reading from each write buffer.  In several parts so that threads do not share these.
struct alignas(64) BufferPins {
  std::atomic<uint32_t> n[WRITE_BUFFERS];
};

// The entries found for a key.  Those in the lookaside are first, and for these data is the record in the write buffer,
// which is not reused until this is destroyed.
struct FoundIndexes {
  // Those in the index, and in the lookaside: there is space in the index for these, other than the ones which replace
  // others.
  static const int MAX_INDEX = ELEMENTS_PER_BUCKET + FREELIST_SIZE, MAX_REPLACING = 12;
  static const int MAX = 2 * MAX_INDEX + MAX_REPLACING;
  int n{0};
  Index index[MAX];
  const Data *data[MAX];
  const Data *moved_to[MAX];  // for one which is being replaced, the new one, see drop_moving()
  bool moving{false};         // there are any of these
  uint64_t committed;  // Gen::committed_ for these
  std::atomic<uint32_t> *pin[WRITE_BUFFERS]{};

  FoundIndexes() {}
  FoundIndexes(const FoundIndexes &) = delete;
  ~FoundIndexes() { unpin(); }
  void clear() {
    n = 0;
    moving = false;
  }
  void add(const Index &i, const Data *d, const Data *moved = nullptr) {
    assert(n < MAX);
    index[n] = i;
    moved_to[n] = moved;
    if (moved) moving = true;
    data[n++] = d;
  }
  void replace(const Index &old, const Data *d) {
    for (int i = 0; i < n; i++)
      if (index[i].offset_ == old.offset_ && index[i].phase_ == old.phase_) {
        moved_to[i] = d;
        moving = true;
      }
  }
  void unpin() {
    for (auto &p : pin)
      if (p) {
        p->fetch_sub(1, std::memory_order_release);
        p = nullptr;
      }
  }
};

// Space in a write buffer for a record, see Gen::reserve().
struct Reservation {
  WriteBuffer *buffer;
  Data *data;
  uint64_t serial;  // following that of the record
};

// The current values of a key, see Gen::find_values().
struct FoundValue {
  Index index;
  bool same_key;  // otherwise only the tag is the same
  bool in_buffer;
};

// Who is using space in a write buffer, see Gen::get_buffer().
enum class Use { Write, Remove, Evacuate };

// A record in use, from the index.
struct Listed {
  uint64_t position;  // as Gen::submitted_
  uint32_t size;
  int sector;  // of the index
};

#define SECTOR_CHANGE (1ull << 32)
#define SECTOR_LOOKASIDE (SECTOR_CHANGE - 1)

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

// See Gen::scan_next().
struct GenScan {
  // Where a part of the data ended, and committed_ when it was found what was in use there.
  struct Part {
    uint64_t end, committed;
  };
  uint64_t epoch{0};
  uint64_t begin{0};     // these are positions as Gen::submitted_
  uint64_t position{0};  // the next to look at
  uint64_t limit{0};     // committed_ at the start, from here on only copies are not new
  std::vector<Listed> listed;
  size_t next_listed{0};
  uint64_t listed_end{0};
  std::vector<Part> parts;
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
  bool hash_checked{false};
  bool overwritten{false};  // since the lookup, so if the record was moved then another finds it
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
  uint64_t refresh_age_{std::numeric_limits<uint64_t>::max()};  // in bytes written since, the default is never

  void *raw_index_{nullptr};
  // Read only, as entries are read without a lock: change them with set_index() and set_next().
  const Index *index(int e) { return &((const Index *)raw_index_)[e]; }
  // For each sector of the index: SECTOR_CHANGE * the number of times that a change to it began or ended, so odd during
  // one, plus the number of the first node in the lookaside for its keys.  See SectorWriter and find_unlocked().
  std::unique_ptr<std::atomic<uint64_t>[]> sector_state_;
  LookasideNode *lookaside_{nullptr};
  uint8_t *index_dirty_marks_{nullptr};
  uint8_t *sync_buffer_{nullptr};
  void dirty_sector(int s) { index_dirty_marks_[s / (INDEX_BYTES_PER_PART / ATOMIC_WRITE_SIZE)] = 1; }
  int is_marked_part(int p) { return index_dirty_marks_[p]; }
  void unmark_part(int p) { index_dirty_marks_[p] = 0; }

  // From here on changed often, so not in the same cache line as the above which every read uses.
  alignas(128) WriteBuffer lbuf_[LOG_BUFFERS];
  WriteBuffer wbuf_[WRITE_BUFFERS];
  uint64_t lookaside_free_{0};    // list of nodes which have been used
  uint64_t lookaside_unused_{1};  // the first which has never been used
  uint64_t lookaside_count_{0};
  uint32_t cur_log_{0};
  uint32_t cur_write_{0};
  uint64_t log_position_{0};
  int closed_log_{-1};         // the log buffer to write once the data for its entries is committed, see close_log_buffer()
  uint64_t log_begin_{0};      // submitted_ as of when the current log buffer was started
  uint64_t logged_serial_{0};  // following that of the last entry in the log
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
  uint64_t replaced_serial_{0};  // after the last record which replaced the entry for an older value, see write_index_part()
  int fsyncing_{0};     // a sync_upto() is in progress
  uint64_t dropped_{0};  // entries dropped to make space for others, see drop_oldest()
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
  BufferPins pins_[PIN_SLOTS]{};

  std::atomic<int64_t> refresh_budget_{0};  // bytes which may be written again, changed with the lock
  std::atomic<uint64_t> refreshed_{0};      // records
  std::atomic<uint64_t> refreshing_{0};     // bytes waiting in the thread pool

  // For Retention::Database.  A thread moves the records in use from in front of the write position, which may not pass
  // evacuated_.  See evacuate_range().
  bool database_{false};
  std::atomic<uint64_t> evacuated_{0};  // as submitted_, changed with the lock
  uint64_t evacuate_bytes_{0};          // at a time
  uint64_t reserve_{0};                 // space which only evacuation may use, as it needs some to make more
  uint64_t evacuate_ahead_{0};          // space to keep in front of the write position, including the reserve
  uint64_t used_limit_{0};
  // Bytes of the records in the index, and of those in the write buffers which are not moves.  For the records which are
  // used for several keys the number of these, by offset and phase.
  uint64_t used_{0}, pending_used_{0};
  std::unordered_map<uint64_t, uint32_t> used_keys_;
  std::vector<Listed> listed_;  // those in use up to listed_end_, in order, as of when listed
  size_t next_listed_{0};
  uint64_t listed_end_{0};
  uint64_t evacuate_epoch_{0};  // changes with reinit()
  uint64_t failed_position_{0};
  bool evacuate_stuck_{false}, stop_evacuating_{false};
  std::condition_variable evacuate_condition_;
  std::thread evacuate_thread_;
  std::atomic<uint64_t> evacuated_bytes_{0};  // moved
  // For HashDB::keep_ the same thread instead asks about the records in use there, and evacuated_ is how far it is.  Nothing
  // waits for it.
  bool keeping_{false};
  int64_t keep_budget_{0};  // bytes which may be moved
  uint64_t keep_skipped_{0};  // bytes for which it was too late, whether or not they were to be kept

  char *debug_log_{nullptr}, *debug_log_ptr_{nullptr};

  HDB *hdb();
  uint64_t block_size() { return slice_->block_size_; }
  int sectors() { return (buckets_ + (BUCKETS_PER_SECTOR - 1)) / BUCKETS_PER_SECTOR; }
  // The current log, for the entries since sync_header_.  The other is the previous log, for those from the header on disk
  // up to there.  On opening the header is that on disk, so this is the previous log till recovery is done.
  int log_phase() { return header_->index_serial_ & 1; }

  void alloc_header();
  int init_header(bool keep_layout);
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
  void submit_log(WriteBuffer &b);
  void close_log_buffer();
  void write_closed_log();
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
  int recover_log(int log);
  int recover_data();
  int save();
  void free();
  void periodic_sync();
  int _init(bool keep_layout = false);
  int read_disk_header(Header *h);
  int set_clearing(uint32_t clearing);
  int reinit();
  void reset_buffers();
  void set_header_offset();

  int read(uint64_t key, std::vector<HashDB::Extent> &hit);
  int next(uint64_t key, Data *d, std::vector<HashDB::Extent> &hit);
  // Writing a record is in two parts, so that the lock is not held while copying and hashing the value.  First, with the
  // lock, reserve space for it and add the entries for the keys.  Second, without the lock, complete it.  This must always
  // be done, as the buffer is not written to disk until then.
  int reserve(uint64_t *key, int nkeys, uint64_t value_len, Reservation *r);
  void complete(const Reservation &r, uint64_t value_len, const HashDB::SerializeFn &serializer);
  // If "check" and the record is not in use for any of the keys then returns 1, and does nothing.
  int reserve_remove(uint64_t *key, int nkeys, Index *i, Reservation *r, bool check = false);
  int remove(const Data *d, HashDB::SyncMode mode);
  // Write a record which was read from disk again, so that it is not overwritten.  The old one is no longer used once the
  // copy is complete, and after a crash exactly one of them is.  Returns 0 on success, 1 if there is nothing to do as
  // it is not in use or is about to be overwritten, and -1 on an error.  As for writes this is in two parts.
  int relocate(const DataRead &r);
  // The rest is for Retention::Database.
  int init_database();
  int convert_to_database();
  void start_evacuating();
  void stop_evacuating();
  void evacuate_main();
  int evacuate_range();
  template <typename F>
  void read_listed(const std::vector<Listed> &batch, F &&f);
  void move_listed(const std::vector<Listed> &batch);
  bool next_batch(uint64_t begin, std::vector<Listed> &batch, uint64_t *end, size_t *next);
  // For HashDB::keep_.
  int init_keeping();
  void keep_main();
  void keep_range();
  // For HashDB::scan().  The second returns 0 with at least one value, 1 at the end, -1 on an error.
  int start_scan(GenScan &scan);
  int scan_next(GenScan &scan, std::vector<HashDB::Extent> &values);
  bool is_current(const Data *d);
  template <typename F>
  void foreach_entry(int sector, F &&f);
  void list_records(uint64_t begin, uint64_t end, std::vector<Listed> &listed);
  uint64_t count_used();
  void release_used(const Index &i);
  void add_used(const Data *d, uint32_t nkeys);
  uint64_t space();
  int reserve_move(const DataRead &from, Reservation *r, Use use = Use::Remove);  // needs the lock
  void complete_move(const DataRead &from, const Reservation &r);
  bool in_use(uint64_t key, const Index &i);
  Data *find_moved(const Data *d);
  // For Retention::Cache, after reading a record from disk: write it again if it is old.  This does not wait, so may do
  // nothing, as the next read can do it.
  void refresh(const DataRead &r, uint64_t key) {
    if (submitted_ - r.position > refresh_age_ && refresh_budget_.load(std::memory_order_relaxed) > 0) refresh_old(r, key);
  }
  void refresh_old(const DataRead &r, uint64_t key);
  bool verify_for_move(const DataRead &r);
  bool has_space(uint64_t log_bytes, uint64_t data_len);
  void count_written(uint64_t bytes);
  void wait_for_replacement(uint64_t key);
  int remove_keys(uint64_t *key, int nkeys, Index old, bool check, Reservation *r);
  // Replacing values.  First find what there is now, which reads from disk to compare the key.  Returns -1 on an error.
  int find_values(uint64_t key, std::vector<FoundValue> &found);
  template <typename F>
  bool foreach_value(uint64_t key, F &&f);
  int read_key(const Index &i, uint64_t key);
  // Then write the new one, given what was found for each key.  Returns 1 if that has changed, or there are several for a
  // key.  With the lock, and then complete_value() without, as for writes.
  int reserve_replace(uint64_t *key, int nkeys, uint64_t len, const std::vector<std::vector<FoundValue>> &found,
                      Reservation *r);
  void complete_value(const Reservation &r, const void *data, uint64_t len);
  void complete(const Reservation &r);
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
  void find(uint64_t key, FoundIndexes &found, F &&step);
  void find_locked(uint64_t key, FoundIndexes &found);
  void drop_incomplete(FoundIndexes &found);
  void drop_moving(FoundIndexes &found);
  void pin(FoundIndexes &found);
  void wait_for_readers(const WriteBuffer &b);
  void wait_for_writers(WriteBuffer &b);
  template <typename F>
  void begin_read(uint64_t key, std::vector<DataRead> &reads, F &&step);
  void begin_read(uint64_t key, std::vector<DataRead> &reads);
  bool might_exist(uint64_t key);
  Data *end_read(DataRead &r, bool ok);
  // Returns null on an error, and the result for the caller.  "replaced" is what will no longer be in use.
  WriteBuffer *get_buffer(uint64_t log_bytes, uint64_t data_len, Use use, int *error, uint64_t replaced = 0);

  IndexShard &sector_shard(int s) { return shard_[s % INDEX_LOCKS]; }
  IndexShard &key_shard(uint64_t key) { return sector_shard(key_to_sector(key)); }

  int key_to_sector(uint64_t key) { return bucket_to_sector(key_to_bucket(key)); }

  // The caller has the lock.  Those which change the index or lookaside also need a SectorWriter, other than the ones
  // which have it: clean_unlocked_sector(), clean_index_part(), check_index_space() and commit_*().
  int find_key(uint64_t key, uint32_t phase, uint32_t size, uint32_t offset);
  int insert_key(uint64_t key, uint32_t phase, uint32_t size, uint32_t offset);
  bool delete_key(uint64_t key, uint32_t phase, uint32_t size, uint32_t offset);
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
  void delete_collision(uint64_t key);
  void init_sector(int s);
  int delete_bucket_element(int e, int b);
  int delete_overflow_element(int e, int p, int b);
  void reserve_log_space(uint64_t l);
  void insert_log(uint64_t *key, int nkeys, Index *i);
  int key_to_bucket(uint64_t key) { return ((uint32_t)key) % buckets_; }
  int sector_has_space(int s);
  int check_index_space(uint64_t *key, int nkeys, uint64_t log_bytes = 0, std::span<const Index> keep = {});
  uint64_t log_space_to_drop(uint64_t log_bytes, int nkeys);
  bool drop_oldest(int s, int b, std::span<const Index> keep = {});
  void drop_values(uint64_t key, const Data *d);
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

// An entry in the index, a sector_state_ or part of a LookasideNode, see SectorWriter.
static inline uint64_t load_acquire(const uint64_t &x) { return __atomic_load_n(&x, __ATOMIC_ACQUIRE); }
static inline void store_release(uint64_t &x, uint64_t v) { __atomic_store_n(&x, v, __ATOMIC_RELEASE); }

// Prevent the buffers with the data which was found from being reused.  This may be too late, so check afterwards that the
// entries are still in the lookaside.  Either that finds that they are not, or wait_for_readers() finds this.
inline void Gen::pin(FoundIndexes &found) {
  static std::atomic<unsigned> threads{0};
  thread_local const unsigned slot = threads++ % PIN_SLOTS;
  bool any = false;
  for (int i = 0; i < found.n && found.data[i]; i++)
    for (int b = 0; b < WRITE_BUFFERS; b++)
      if (!found.pin[b] && (uint8_t *)found.data[i] >= wbuf_[b].start_ && (uint8_t *)found.data[i] < wbuf_[b].end_) {
        found.pin[b] = &pins_[slot].n[b];
        found.pin[b]->fetch_add(1, std::memory_order_relaxed);
        any = true;
      }
  if (any) std::atomic_thread_fence(std::memory_order_seq_cst);
}

// Find the entries for a key without a mutex.  Returns false if that is needed: the sector is being changed, or there are
// many entries in the lookaside.
template <typename F>
inline bool Gen::find_unlocked(uint64_t key, FoundIndexes &found, F &&step) {
  const int MAX_NODES = 64, MAX_REMOVED = 16;
  const int b = key_to_bucket(key), s = bucket_to_sector(b);
  const uint16_t tag = KEY2TAG(key);
  const std::atomic<uint64_t> &state = sector_state_[s];
  Index removed[MAX_REMOVED];
  const Data *moved_to[MAX_REMOVED];
  int nremoved;
  auto load = [&](int e) { return std::bit_cast<Index>(load_acquire(((const uint64_t *)raw_index_)[e])); };
  auto check = [&](const Index &i) {
    if (i.tag_ != tag || !i.size_) return;
    for (int r = 0; r < nremoved; r++)
      if (removed[r].offset_ == i.offset_ && removed[r].phase_ == i.phase_) {
        if (moved_to[r]) found.add(i, nullptr, moved_to[r]);
        return;
      }
    found.add(i, nullptr);
  };
  for (int tries = 0; tries < 4; tries++) {
    const uint64_t before = state.load(std::memory_order_acquire);
    if (before & SECTOR_CHANGE) return false;  // with the mutex waits for the change
    step(0);
    found.clear();
    nremoved = 0;
    // The links may be changing, here and below, so do not rely on these ending.  They are always to a valid node.
    int nodes = 0;
    for (uint64_t n = before & SECTOR_LOOKASIDE; n;) {
      const LookasideNode &node = lookaside_[n];
      if (++nodes > MAX_NODES) return false;
      if (load_acquire(node.key) == key) {
        const Index i = std::bit_cast<Index>(load_acquire(node.index));
        const Data *d = (const Data *)load_acquire(node.data);
        if (i.next_ || !d) {
          if (nremoved == MAX_REMOVED) return false;
          moved_to[nremoved] = d;
          removed[nremoved++] = i;
        } else {
          if (found.n == FoundIndexes::MAX - FoundIndexes::MAX_INDEX) return false;
          found.add(i, d);
        }
      }
      n = load_acquire(node.next);
    }
    for (int r = 0; r < nremoved; r++)  // those which are replaced while in the write buffers
      if (moved_to[r]) found.replace(removed[r], moved_to[r]);
    const int first = bucket_to_first_element(b);
    const Index i0 = load(first), i1 = load(first + 1);  // these have the head of the overflow list
    check(i0);
    check(i1);
    for (int e = first + 2; e < first + BUCKET_SIZE; e++) check(load(e));
    step(1);
    if (i0.next_)
      for (int n = i1.next_, last = -1, steps = 0; n != last && steps < FREELIST_SIZE; steps++) {  // within the sector
        const Index i = load(overflow_element(s, n));
        check(i);
        last = n;
        n = i.next_;
      }
    // Before checking the state: a pass is only started once the sectors have been cleaned, see set_committed().
    found.committed = committed_.load(std::memory_order_acquire);
    if (found.n && found.data[0]) pin(found);
    step(2);
    if (state.load(std::memory_order_relaxed) == before) {
      if (found.moving || (found.n && found.data[0])) drop_incomplete(found);
      return true;
    }
    found.unpin();
  }
  return false;
}

// Find the entries for a key, without the lock.
template <typename F>
inline void Gen::find(uint64_t key, FoundIndexes &found, F &&step) {
  if (find_unlocked(key, found, step)) return;
  IndexShard &shard = key_shard(key);
  std::lock_guard<std::mutex> lock(shard.mutex);
  shard.locked_reads++;
  find_locked(key, found);
  pin(found);  // with the mutex the entries are still there
  drop_incomplete(found);
}

// Begin all the reads for a key, without the lock.
template <typename F>
inline void Gen::begin_read(uint64_t key, std::vector<DataRead> &reads, F &&step) {
  FoundIndexes found;
  // If this has passed an entry before the lookup then it was not moved, as that is completed before this, see
  // reserve_move().  Otherwise look again, see read().
  const uint64_t before = submitted_;
  find(key, found, step);
  step(3);
  for (int i = 0; i < found.n; i++) {
    if (found.data[i])
      reads.push_back(begin_buffer_read(found.index[i], found.data[i]));
    else {
      reads.push_back(begin_disk_read(found.index[i], found.committed));
      DataRead &r = reads.back();
      if (r.overwritten && before > r.position + data_size_) r.overwritten = false;
    }
  }
  found.unpin();
  for (auto &r : reads)
    if (r.from_disk && !r.buf) r.buf = new_aligned(r.bytes);
}
