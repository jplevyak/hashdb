// Simulated power loss.  Writes to disk are intercepted, and at a random one the power fails: a random selection of
// the sectors written since the last sync are reverted.  Then the database is opened and must have
//   - every write which was durable (unless since overwritten, or dropped from a full sector of the index), and no remove which was durable undone
//   - every value which was moved, exactly once
//   - for a key which is replaced one value, not older than the last which was durable
//   - only values which were written, at most once, and none which were already found to be lost
// This is repeated on the same database, with several databases in parallel, half of which are on an emulated drive
// with 4KB sectors (and occasionally moved to one with 512 byte sectors).
// Usage: test_crash [seconds [seed]]
#include "gen.h"
#include "hdb.h"
#include "slice.h"

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <random>
#include <set>
#include <string>

using Mode = HashDB::SyncMode;
using Hits = std::vector<HashDB::Extent>;

// --- The disk

struct DiskWrite {
  int fd;
  off_t offset;
  std::vector<uint8_t> old;
  bool same_header;  // it is the header, and has the same position as the old one
};
static std::mutex disk_mutex;
static std::vector<DiskWrite> unsynced;
static long writes_left = -1;  // till power loss, < 0 for never
static double lose = 0.5;      // probability that an unsynced sector is lost
static std::mt19937_64 disk_rng;

// Emulate a drive with 4KB sectors: report the alignment it needs, and fail I/O without it.
static uint64_t sector = ATOMIC_WRITE_SIZE;

static bool misaligned(uintptr_t buf, size_t count, off_t offset) {
  return sector && ((buf | count | offset) & (sector - 1));
}

extern "C" int statx(int fd, const char *path, int flags, unsigned mask, struct statx *st) noexcept {
  int r = syscall(SYS_statx, fd, path, flags, mask, st);
#ifdef STATX_DIOALIGN
  if (!r && sector && (mask & STATX_DIOALIGN)) {
    // the actual drive may need more
    if (st->stx_mask & STATX_DIOALIGN) sector = std::max<uint64_t>(sector, st->stx_dio_offset_align);
    st->stx_mask |= STATX_DIOALIGN;
    st->stx_dio_mem_align = st->stx_dio_offset_align = sector;
  }
#endif
  return r;
}

static void check_aligned(uintptr_t buf, size_t count, off_t offset) {
  if (!misaligned(buf, count, offset)) return;
  fprintf(stderr, "CHECK: misaligned I/O, offset %ld length %zu\n", (long)offset, count);
  _exit(1);
}

// Set once open, to check the order of writes.
static off_t header_offset = -1, index_begin, index_end, log_begin[2], data_begin;

static void check_write_order(off_t offset) {
  if (header_offset < 0) return;
  for (auto &w : unsynced) {
    const char *error = nullptr;
    if (offset == header_offset && w.offset >= index_begin && w.offset < index_end)
      error = "header written before the index was synced";
    // The header which may still be on disk needs this log.  The other one can be written at any time, as can this one if
    // the header is the same: the first one to be written after opening.
    if (w.offset == header_offset && !w.same_header && offset == log_begin[((Header *)w.old.data())->index_serial_ & 1])
      error = "log reused before the header was synced";
    if (error) {
      fprintf(stderr, "CHECK: %s\n", error);
      _exit(1);
    }
  }
}

static void power_loss() {
  std::set<off_t> kept;  // a later write reached the disk
  uint8_t *b = (uint8_t *)new_aligned(sector);
  for (auto w = unsynced.rbegin(); w != unsynced.rend(); ++w)
    for (size_t i = 0; i < w->old.size(); i += sector) {
      off_t o = w->offset + i;
      if (kept.count(o)) continue;
      if (std::uniform_real_distribution<>(0, 1)(disk_rng) >= lose) {
        kept.insert(o);
        continue;
      }
      memcpy(b, &w->old[i], sector);
      if (syscall(SYS_pwrite64, w->fd, b, sector, o) != (ssize_t)sector) _exit(2);
    }
  _exit(0);
}

static void count_others(const void *buf, size_t count, off_t offset);

extern "C" ssize_t pwrite(int fd, const void *buf, size_t count, off_t offset) {
  check_aligned((uintptr_t)buf, count, offset);
  std::lock_guard<std::mutex> lock(disk_mutex);
  count_others(buf, count, offset);
  if (writes_left >= 0 && count) {
    check_write_order(offset);
    void *old = new_aligned(count);
    if (syscall(SYS_pread64, fd, old, count, offset) != (ssize_t)count) _exit(2);
    Header *a = (Header *)old, *b = (Header *)buf;
    bool same = offset == header_offset && a->write_serial_ == b->write_serial_ &&
                a->write_position_ == b->write_position_ && a->index_serial_ == b->index_serial_;
    unsynced.push_back({fd, offset, std::vector<uint8_t>((uint8_t *)old, (uint8_t *)old + count), same});
    delete_aligned(old);
  }
  ssize_t r = syscall(SYS_pwrite64, fd, buf, count, offset);
  if (writes_left >= 0 && !writes_left--) power_loss();
  return r;
}

// The lock prevents reads after the power has failed.
static ssize_t disk_read(int fd, void *buf, size_t count, off_t offset) {
  std::lock_guard<std::mutex> lock(disk_mutex);
  return syscall(SYS_pread64, fd, buf, count, offset);
}

// Occasionally a read is interrupted for long enough for the data to be overwritten.
static std::atomic<int> reads;
static std::atomic<int> slow_read_interval{0};

extern "C" ssize_t pread(int fd, void *buf, size_t count, off_t offset) {
  size_t first = 0;
  check_aligned((uintptr_t)buf, count, offset);
  if (slow_read_interval && count > sector && ++reads % slow_read_interval == 0) {
    first = sector;
    if (disk_read(fd, buf, first, offset) != (ssize_t)first) return -1;
    usleep(reads % 7 * 10000);
  }
  ssize_t r = disk_read(fd, (char *)buf + first, count - first, offset + first);
  return r < 0 ? r : r + first;
}

// The same for reads of many keys, before these are submitted and before the results are seen.
extern "C" int hdb_io_uring_enter(int fd, unsigned to_submit, unsigned min_complete, unsigned flags) {
  auto sleep = [&] {
    if (slow_read_interval && to_submit > 1 && ++reads % slow_read_interval == 0) usleep(reads % 7 * 10000);
  };
  sleep();
  int r = syscall(SYS_io_uring_enter, fd, to_submit, min_complete, flags, nullptr, 0);
  const int error = errno;
  sleep();
  // Never returns after the power has failed, as the reads may be of what power_loss() has put back.  Those which complete
  // later can still be seen, so what uses the results also takes the lock: see hdb_report_error() and read_many().
  std::lock_guard<std::mutex> lock(disk_mutex);
  errno = error;
  return r;
}

extern "C" int fdatasync(int) {
  std::lock_guard<std::mutex> lock(disk_mutex);
  unsynced.clear();
  return 0;
}

// --- The model, shared by the processes

enum KeyState { UNUSED, MAYBE, DURABLE, MAYBE_REMOVED, GONE };

struct Shared {
  static const int MAX = 400000;
  std::atomic<int> nkeys;
  int first;  // number of keys at the start of the round
  std::atomic<uint64_t> total;  // bytes written to the database
  long crashes, checked, dropped;
  uint32_t length[MAX];
  uint64_t position[MAX];
  uint8_t state[MAX];
  // Keys which are replaced, and the value of each is a version of it.
  static const int REPLACED = 40;
  struct {
    std::atomic<uint32_t> last, durable, started;  // none older than the first may be found, durable is 0 for none
    std::atomic<uint32_t> least;                   // as of when it was opened
    std::atomic<uint64_t> position;                // of the durable one, which may have been overwritten since
  } replaced[REPLACED];
};
static Shared *shared;

// The padding which fills each write to a whole number of sectors, and records which were moved.
static void count_others(const void *buf, size_t count, off_t offset) {
  if (header_offset < 0 || offset < data_begin) return;
  for (size_t i = 0; i < count;) {
    Data *d = (Data *)((char *)buf + i);
    if (!d->size_) _exit(2);
    uint64_t len = size_to_length(d->size_);
    if ((d->padding_ && len < sector) || d->moved_) shared->total += len;
    i += len;
  }
}

static uint64_t key_of(int k) { return (k + 1) * 0x9E3779B97F4A7C15ull; }

static bool value_ok(int k, const HashDB::Extent &e) {
  if (e.len != shared->length[k]) return false;
  for (uint32_t i = 0; i < e.len; i++)
    if (((uint8_t *)e.data)[i] != (uint8_t)(k * 31 + i * (k | 1))) return false;
  return true;
}

struct Config {
  uint64_t size, write_buffer_size;
  int data_per_index, max_value;
};
static const Config database_configs[] = {
    {8 << 20, 128 << 10, 1024, 16 << 10},
    {24 << 20, 256 << 10, 64, 3 << 10},
    {12 << 20, 128 << 10, 2048, 120 << 10},
    {4 << 20, 64 << 10, 1024, 8 << 10},
};
static const Config configs[] = {
    {8 << 20, 256 << 10, 1024, 16 << 10},  // log fills, one index part
    {24 << 20, 256 << 10, 64, 3 << 10},    // several index parts
    {12 << 20, 128 << 10, 2048, 120 << 10},  // large values, so that the log never fills
    {2 << 20, 256 << 10, 1024, 8 << 10},   // few buffers in each pass
};

#define CHECK(_c, ...)                                 \
  do {                                                 \
    if (!(_c)) {                                       \
      fprintf(stderr, "CHECK(%s) line %d: ", #_c, __LINE__); \
      fprintf(stderr, __VA_ARGS__);                    \
      fprintf(stderr, "\n");                           \
      _exit(1);                                        \
    }                                                  \
  } while (0)

static HashDB::Retention retention;
static bool is_database() { return retention == HashDB::Retention::Database; }

// There must not be any errors, even if what is read is then correct.
static std::atomic<Gen *> current;

extern "C" void hdb_report_error(const char *format, va_list va) {
  std::lock_guard<std::mutex> lock(disk_mutex);  // never returns after the power has failed
  vfprintf(stderr, format, va);
  if (Gen *g = current)
    fprintf(stderr, "retention %d data size %lu submitted %lu committed %lu evacuated %lu\n", (int)retention, g->data_size_,
            g->submitted_.load(), g->committed_.load(), g->evacuated_.load());
  _exit(1);
}

static std::unique_ptr<HashDB> open_db(const Config &c) {
  auto db = HashDB::create();
  db->retention_ = retention;
  db->fill_limit_ = 0.5;  // as these are small
  db->concurrency_ = 4;
  db->write_buffer_size_ = c.write_buffer_size;
  db->init_data_per_index_ = c.data_per_index;
  db->log_interval_ = c.write_buffer_size << getpid() % 6;  // often and seldom, up to 1/8 of the data
  db->sync_wait_msec_ = 5;
  CHECK(!db->slice(".", c.size), "slice");
  CHECK(!db->open(), "open");
  current = ((HDB *)db.get())->slice_[0]->gen_[0].get();
  if (sector > ATOMIC_WRITE_SIZE) shared->total += sector;  // starts with an entire one
  return db;
}

// Operations are recorded when complete.  A durable operation makes durable all those completed before it started.
static std::mutex done_mutex;
struct Done {
  int key;
  KeyState state;
  uint64_t position;  // of the copy if it was moved, otherwise 0
  uint32_t version;   // if not 0 then this is for one of those which are replaced
};
static std::vector<Done> done;
static size_t durable;

static void now_durable(size_t before) {
  for (; durable < before; durable++) {
    auto &d = done[durable];
    if (d.version) {
      auto &r = shared->replaced[d.key];
      if (d.version < r.durable) continue;
      r.durable = d.version;
      r.position = d.position;
      continue;
    }
    if (shared->state[d.key] < d.state) shared->state[d.key] = d.state;
    if (shared->position[d.key] < d.position) shared->position[d.key] = d.position;
  }
}

static void complete(int k, KeyState s, bool is_durable, size_t before, uint64_t position = 0) {
  std::lock_guard<std::mutex> lock(done_mutex);
  done.push_back({k, s, position, 0});
  if (!is_durable) return;
  shared->state[k] = s;
  now_durable(before);
}

// These vary by round: few syncs leave much to be lost, and with records of the same size those which survived a
// power loss are at positions where later ones could be expected.
static int sync_interval = 10;
static bool same_size = false;
static std::atomic<long> batch_reads, moves;
static int move_interval = 0, replace_interval = 0;

static void read_many(HashDB *db, std::mt19937_64 &rng) {
  int n = shared->nkeys;
  if (!n) return;
  std::vector<uint64_t> keys(1 + rng() % 40);
  std::vector<std::pair<int, bool>> expect;  // and whether it is already gone
  std::unique_lock<std::mutex> state_lock(done_mutex);
  for (auto &key : keys) {
    int k = std::max<int>(0, n - 1 - rng() % 5000);
    expect.push_back({k, shared->state[k] == GONE});
    key = key_of(k);
  }
  state_lock.unlock();
  CHECK(!db->read(keys,
                  [db, expect](size_t i, int r, Hits hits) {
                    std::lock_guard<std::mutex> lock(disk_mutex);  // not after the power has failed
                    auto [k, gone] = expect[i];
                    CHECK(r == (hits.size() ? 0 : 1) && hits.size() <= 1, "key %d result %d", k, r);
                    CHECK(!gone || hits.empty(), "key %d reappeared", k);
                    for (auto &h : hits) {
                      CHECK(value_ok(k, h), "key %d has the wrong value", k);
                      db->free_chunk(h.data);
                    }
                    batch_reads++;
                  }),
        "read many");
}

// Write a record again, while others may be moving or removing it.
static uint64_t replaced_key(int i);

static void move(HashDB *db, int k) {  // < 0 for one of those which are replaced
  Gen *g = ((HDB *)db)->slice_[0]->gen_[0].get();
  std::vector<DataRead> reads;
  const bool replaced = k < 0;
  g->begin_read(replaced ? replaced_key(-1 - k) : key_of(k), reads);
  for (auto &r : reads) {
    if (!r.from_disk) {
      if (r.data && r.data != BAD_DATA) delete_aligned(r.data);
      continue;
    }
    g->read_from_disk(r);
    Data *d = g->finish_read(r);
    if (!d || d == BAD_DATA) continue;
    uint64_t position = shared->total;
    int res = g->relocate(r);
    delete_aligned(d);
    CHECK(res >= 0, "move key %d", k);
    if (!res && !replaced) complete(k, DURABLE, false, 0, position);
    moves += !res;
  }
}

static uint64_t replaced_key(int i) { return (i + 1) * 0xD6E8FEB86659FD93ull; }

static uint32_t version_length(int i, uint32_t v) { return 4 + (i * 31 + v) * 7919 % (v % 8 ? 600 : 6000); }

// Returns 0 if the value is not one of these.
static uint32_t version_of(int i, const HashDB::Extent &e) {
  uint32_t v;
  if (e.len < sizeof(v)) return 0;
  memcpy(&v, e.data, sizeof(v));
  if (e.len != version_length(i, v)) return 0;
  for (uint32_t x = sizeof(v); x < e.len; x++)
    if (((uint8_t *)e.data)[x] != (uint8_t)(v + x)) return 0;
  return v;
}

static void check_version(HashDB *db, int i) {
  auto &r = shared->replaced[i];
  uint32_t last = r.last;
  Hits hits;
  CHECK(db->read(replaced_key(i), hits) >= 0 && hits.size() <= 1, "%zu values", hits.size());
  for (auto &h : hits) {
    uint32_t v = version_of(i, h);
    CHECK(v >= last && v <= r.started, "replaced key %d has version %u after %u", i, v, last);
    db->free_chunk(h.data);
  }
}

static std::mutex replace_mutex[Shared::REPLACED];  // one version of a key at a time

static void replace(HashDB *db, int i, Mode mode) {
  std::lock_guard<std::mutex> lock(replace_mutex[i]);
  auto &r = shared->replaced[i];
  size_t before;
  {
    std::lock_guard<std::mutex> lock(done_mutex);
    before = done.size();
  }
  uint32_t v = ++r.started, len = version_length(i, v);
  std::vector<uint8_t> value(len);
  for (uint32_t x = 0; x < len; x++) value[x] = v + x;
  memcpy(value.data(), &v, sizeof(v));
  uint64_t position = shared->total += size_to_length(length_to_size(len + 92));
  if (int res = db->replace(replaced_key(i), value.data(), len, mode)) {
    CHECK(!is_database() || res != -1, "replace");
    CHECK(!((HDB *)db)->slice_[0]->gen_[0]->io_error_, "io error");
    return;  // no space in the index
  }
  r.last = v;
  std::lock_guard<std::mutex> done_lock(done_mutex);
  done.push_back({i, DURABLE, position, v});
  if (mode != Mode::Async) {
    now_durable(before);
    if (v > r.durable) {
      r.durable = v;
      r.position = position;
    }
  }
}

static void work(HashDB *db, const Config &c, uint64_t seed, int ops, int thread, int nthreads) {
  std::mt19937_64 rng(seed);
  std::vector<int> mine;
  if (is_database())  // which only has space for more if those from before are also removed
    for (int k = thread; k < shared->first; k += nthreads)
      if (shared->state[k] == DURABLE) mine.push_back(k);
  int remove_part = 4;
  for (int n = 0; n < ops; n++) {
    size_t before;
    {
      std::lock_guard<std::mutex> lock(done_mutex);
      before = done.size();
    }
    int m = rng() % (2 * sync_interval);
    if (rng() % 20 == 0) read_many(db, rng);
    if (move_interval && replace_interval && rng() % 4 == 0) move(db, -1 - rng() % Shared::REPLACED);
    if (move_interval && rng() % move_interval == 0 && shared->nkeys)
      move(db, rng() % 2 ? rng() % shared->nkeys : std::max<int>(0, shared->nkeys - 1 - rng() % 100));
    Mode mode = m == 0 ? Mode::Flush : m == 1 ? Mode::Sync : Mode::Async;
    if (replace_interval && rng() % replace_interval == 0) {
      int i = rng() % Shared::REPLACED;
      check_version(db, i);
      replace(db, i, mode);
      check_version(db, i);
      continue;
    }
    if (mine.size() && rng() % remove_part == 0) {
      remove_part = 4;
      size_t i = rng() % mine.size();
      int k = mine[i];
      mine.erase(mine.begin() + i);
      Hits hits;
      db->read(key_of(k), hits);
      CHECK(hits.size() <= 1, "key %d has %zu values", k, hits.size());
      CHECK(hits.size() || !is_database(), "key %d lost", k);
      if (hits.empty()) continue;  // overwritten
      CHECK(value_ok(k, hits[0]), "key %d has the wrong value", k);
      {
        std::lock_guard<std::mutex> lock(done_mutex);
        shared->state[k] = MAYBE_REMOVED;
      }
      CHECK(!db->remove(hits[0].data, mode), "remove");
      db->free_chunk(hits[0].data);
      hits.clear();
      CHECK(db->read(key_of(k), hits) == 1, "read after remove of key %d", k);
      shared->total += ATOMIC_WRITE_SIZE;
      complete(k, GONE, mode != Mode::Async, before);
    } else {
      int k = shared->nkeys++;
      if (k >= Shared::MAX) {
        shared->nkeys = Shared::MAX;
        return;
      }
      uint32_t len = same_size ? 100 : rng() % (rng() % 4 ? 1000 : c.max_value);
      std::vector<uint8_t> v(len);
      for (uint32_t i = 0; i < len; i++) v[i] = k * 31 + i * (k | 1);
      shared->length[k] = len;
      shared->position[k] = shared->total += size_to_length(length_to_size(len + 92));
      {
        std::lock_guard<std::mutex> lock(done_mutex);
        shared->state[k] = MAYBE;
      }
      if (int r = db->write(key_of(k), v.data(), len, mode)) {
        CHECK(!is_database() || r != -1, "write");
        remove_part = 1;
        CHECK(!((HDB *)db)->slice_[0]->gen_[0]->io_error_, "io error");
        std::lock_guard<std::mutex> lock(done_mutex);
        shared->state[k] = GONE;  // no space in the index
        continue;
      }
      complete(k, DURABLE, mode != Mode::Async, before);
      mine.push_back(k);
    }
  }
}

static void workload(const Config &c, uint64_t seed) {
  std::mt19937_64 rng(seed);
  disk_rng.seed(rng());
  const double loss[] = {0, 0.05, 0.5, 0.95, 1};
  lose = loss[rng() % 5];
  sync_interval = rng() % 2 ? 10 : 100000;
  same_size = rng() % 3 == 0;
  move_interval = rng() % 3 * 4;
  replace_interval = rng() % 3 * 3;
  // sometimes fail during recovery
  long n = rng() % 4 ? rng() % 200 : rng() % 6;
  {
    std::lock_guard<std::mutex> lock(disk_mutex);
    writes_left = n;
  }
  auto db = open_db(c);
  {
    Gen *g = ((HDB *)db.get())->slice_[0]->gen_[0].get();
    std::lock_guard<std::mutex> lock(disk_mutex);
    index_begin = g->index_offset_;
    index_end = g->index_offset_ + g->index_size_;
    for (int i = 0; i < 2; i++) log_begin[i] = g->log_offset_[i];
    data_begin = g->data_offset_;
    header_offset = g->header_offset_;
  }
  slow_read_interval = rng() % 2 ? 0 : 50;
  shared->first = std::min<int>(shared->nkeys, Shared::MAX);
  std::vector<std::thread> threads;
  int ops = 1 + rng() % 1500, nthreads = 1 + rng() % 4;
  for (int i = 0; i < nthreads; i++) threads.emplace_back(work, db.get(), c, rng(), ops, i, nthreads);
  for (auto &t : threads) t.join();
  CHECK(!db->close(), "close");
  now_durable(done.size());
  _exit(3);  // no power loss
}

// Other than for a database, the oldest entries are dropped if there is no space for another in a sector of the index.
// Then the bucket and the overflow list were full, all of these newer.  They may have been removed since, and a few may not
// be counted: those which were being replaced, or of which a move was not completed.
static bool may_be_dropped(Gen *g, uint64_t key, uint64_t position) {
  if (is_database()) return false;
  const int sector = g->key_to_sector(key), n = std::min<int>(shared->nkeys, Shared::MAX);
  int newer = 0;
  for (int k = 0; k < n; k++) newer += shared->position[k] > position && g->key_to_sector(key_of(k)) == sector;
  for (int i = 0; i < Shared::REPLACED; i++) newer += g->key_to_sector(replaced_key(i)) == sector;
  shared->dropped++;
  return newer >= ELEMENTS_PER_BUCKET + FREELIST_SIZE - 6;
}

static void verify(const Config &c, bool clean) {
  auto db = open_db(c);
  Gen *g = ((HDB *)db.get())->slice_[0]->gen_[0].get();
  // Padding, which is not counted, is less than the largest value for each pass.
  uint64_t keep = is_database() ? UINT64_MAX : g->data_size_ - g->data_size_ / 8 - 2 * c.max_value;
  if (is_database()) {
    std::lock_guard<std::mutex> lock(g->mutex_);
    uint64_t used = g->used_;
    CHECK(used == g->count_used(), "%lu are in use", used);
  }
  // Half of the time read all of the keys at once.
  int n = std::min<int>(shared->nkeys, Shared::MAX);
  std::vector<Hits> all(n);
  if (clean) {
    std::vector<uint64_t> keys;
    for (int k = 0; k < n; k++) keys.push_back(key_of(k));
    std::atomic<int> done{0};
    CHECK(!db->read(keys,
                    [&](size_t k, int r, Hits hits) {
                      CHECK(r == (hits.size() ? 0 : 1), "key %zu result %d", k, r);
                      all[k] = std::move(hits);
                      done++;
                    }),
          "read many");
    while (done < n) usleep(100);
  }
  for (int k = 0; k < n; k++) {
    uint8_t &s = shared->state[k];
    if (s == UNUSED) continue;
    Hits hits = std::move(all[k]);
    if (!clean) CHECK(db->read(key_of(k), hits) != -1, "unable to read key %d", k);
    CHECK(hits.size() <= 1, "key %d has %zu values", k, hits.size());
    if (hits.size()) {
      CHECK(value_ok(k, hits[0]), "key %d has the wrong value", k);
      CHECK(s != GONE, "key %d reappeared", k);
      s = DURABLE;
      db->free_chunk(hits[0].data);
      shared->checked++;
    } else {
      CHECK(s != DURABLE || shared->total - shared->position[k] > keep ||
                may_be_dropped(g, key_of(k), shared->position[k]), "key %d of %d lost, %lu bytes ago", k,
            (int)shared->nkeys, shared->total - shared->position[k]);
      s = GONE;
    }
  }
  for (int i = 0; i < Shared::REPLACED; i++) {
    auto &r = shared->replaced[i];
    Hits hits;
    CHECK(db->read(replaced_key(i), hits) >= 0 && hits.size() <= 1, "replaced key %d has %zu values", i, hits.size());
    uint32_t v = 0;
    if (hits.size()) {
      v = version_of(i, hits[0]);
      CHECK(v && v >= r.durable && v >= r.least && v <= r.started, "replaced key %d has version %u, %u was durable", i, v, +r.durable);
      db->free_chunk(hits[0].data);
      shared->checked++;
    } else {
      CHECK(!r.durable || shared->total - r.position > keep || may_be_dropped(g, replaced_key(i), r.position), "replaced key %d lost, version %u", i, +r.durable);
    }
    r.durable = v;
    r.least = r.last = v ? v : r.started + 1;  // one which was lost must not be found later
  }
  if (clean) CHECK(!db->close(), "close");
  _exit(0);
}

static int run(void (*f)(const Config &, uint64_t), const Config &c, uint64_t arg) {
  fflush(stdout);
  pid_t pid = fork();
  if (!pid) {
    alarm(30);
    f(c, arg);
  }
  int status = -1;
  if (pid < 0 || waitpid(pid, &status, 0) != pid) return -1;
  return WIFEXITED(status) ? WEXITSTATUS(status) : -WTERMSIG(status);
}

static int run_database(int config, uint64_t seed, double seconds, uint64_t sector_size) {
  shared = (Shared *)mmap(nullptr, sizeof(Shared), PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0);
  if (shared == MAP_FAILED) return 1;
  std::mt19937_64 rng(seed);
  retention = std::array{HashDB::Retention::Fifo, HashDB::Retention::Cache, HashDB::Retention::Database,
                         HashDB::Retention::Database}[rng() % 4];
  const Config &c = is_database() ? database_configs[config] : configs[config];
  auto end = std::chrono::steady_clock::now() + std::chrono::duration<double>(seconds);
  int rounds = 0;
  while (std::chrono::steady_clock::now() < end && shared->nkeys < Shared::MAX / 2) {
    uint64_t s = rng();
    auto pick_sector = [&] { sector = rng() % 8 ? sector_size : ATOMIC_WRITE_SIZE; };
    pick_sector();
    int r = run(workload, c, s);
    if (r == 0) shared->crashes++;
    if (r != 0 && r != 3) {
      printf("FAIL: seed %lu round %d: workload %s %d\n", seed, rounds, r < 0 ? "signal" : "exit", abs(r));
      return 1;
    }
    pick_sector();
    r = run([](const Config &c, uint64_t clean) { verify(c, clean); }, c, rng() % 2);
    if (r) {
      printf("FAIL: seed %lu round %d: verify after %s: %s %d\n", seed, rounds, r ? "crash or close" : "",
             r < 0 ? "signal" : "exit", abs(r));
      return 1;
    }
    rounds++;
  }
  printf("PASS: seed %lu%s: %d rounds, %ld power losses, %d keys, %ld values checked, %ld dropped\n", seed, is_database() ? " database" : retention == HashDB::Retention::Cache ? " cache" : "", rounds, shared->crashes,
         (int)shared->nkeys, shared->checked, shared->dropped);
  return 0;
}

int main(int argc, char **argv) {
  setvbuf(stdout, nullptr, _IONBF, 0);  // else errors are lost by _exit()
  double seconds = argc > 1 ? atof(argv[1]) : 10;
  uint64_t seed = argc > 2 ? strtoull(argv[2], nullptr, 0) : std::random_device{}() & ~7u;
  const int databases = 8;
  int failed = 0, status;
  std::vector<std::string> dirs;
  for (int i = 0; i < databases; i++) {
    char dir[] = "test_crash.XXXXXX";
    if (!mkdtemp(dir)) {
      perror("mkdtemp");
      return 1;
    }
    dirs.push_back(dir);
    fflush(stdout);
    pid_t pid = fork();
    if (pid < 0) {
      perror("fork");
      return 1;
    }
    if (!pid) {
      if (chdir(dir)) _exit(1);
      int r = run_database(i % 4, seed + i, seconds, i < 4 ? ATOMIC_WRITE_SIZE : 4096);
      fflush(stdout);
      _exit(r);
    }
  }
  while (wait(&status) > 0) failed += status != 0;
  for (auto &d : dirs) {
    unlink((d + "/hashdb.data").c_str());
    rmdir(d.c_str());
  }
  printf("%d databases, %d failed\n", databases, failed);
  return failed != 0;
}
