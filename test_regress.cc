// Regression tests.  Each test runs in its own process and temporary directory, all in parallel, so that
// crashes and hangs are reported as failures.  All are run as is, and again on an emulated drive with 4KB sectors.
// Usage: test_regress [test name]...
#include "batch_reader.h"
#include "gen.h"
#include "hdb.h"
#include "slice.h"

#include <fcntl.h>
#include <signal.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/mman.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <filesystem>
#include <set>
#include <barrier>
#include <cerrno>
#include <format>
#include <map>
#include <random>
#include <string>

using Mode = HashDB::SyncMode;
using Hits = std::vector<HashDB::Extent>;

static const uint64_t SIZE = 100000000;
static const int TIMEOUT = 180;  // seconds, only for those which hang as the disk may be slow

#define CHECK(_c)                                                  \
  do {                                                             \
    if (!(_c)) {                                                   \
      fprintf(stderr, "%s:%d: CHECK(%s)\n", __FILE__, __LINE__, #_c); \
      _exit(1);                                                    \
    }                                                              \
  } while (0)

// Intercept I/O: call a function in the middle of a read, and hold up the completion of a write.
static std::function<void()> during_read;
static std::atomic<off_t> hold_offset{-1};
static std::atomic<int> held{0};

// Power loss after a number of writes, some or all of those which were not synced are lost.
struct UnsyncedWrite {
  int fd;
  off_t offset;
  std::vector<char> old;
};
static std::vector<UnsyncedWrite> unsynced;
static std::mutex unsynced_mutex;
static int writes_left = -1;  // < 0 for never
static int lose = 0;          // of each 2 sectors
static off_t lose_from = 0;   // only from this offset
static bool real_sync = true;  // not needed if the power loss is emulated

// Emulate a drive with 4KB sectors: report the alignment it needs, and fail I/O without it.
static uint64_t sector = 0;  // 0 is that of the actual drive

static bool misaligned(const void *buf, size_t count, off_t offset) {
  return sector && (((uintptr_t)buf | count | offset) & (sector - 1));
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

static off_t count_reads_from = -1;  // count the bytes read from this offset on
static std::atomic<uint64_t> bytes_read{0};

static bool is_direct(int fd) { return fcntl(fd, F_GETFL) & O_DIRECT; }

extern "C" ssize_t pread(int fd, void *buf, size_t count, off_t offset) {
  size_t first = 0;
  if (is_direct(fd) && misaligned(buf, count, offset)) {
    errno = EINVAL;
    return -1;
  }
  if (count_reads_from >= 0 && offset >= count_reads_from) bytes_read += count;
  if (during_read && count > SAFE_BLOCK_SIZE) {
    first = SAFE_BLOCK_SIZE;
    if (syscall(SYS_pread64, fd, buf, first, offset) != (ssize_t)first) return -1;
    auto f = std::move(during_read);
    during_read = nullptr;
    f();
  }
  ssize_t r = syscall(SYS_pread64, fd, (char *)buf + first, count - first, offset + first);
  if (!real_sync) std::lock_guard<std::mutex> lock(unsynced_mutex);  // never returns after the power has failed
  return r < 0 ? r : r + first;
}

static void before_write(int fd, size_t count, off_t offset) {
  std::lock_guard<std::mutex> lock(unsynced_mutex);
  if (writes_left < 0) return;
  if (!writes_left--) {
    std::mt19937_64 rng(offset + count);
    char *b = (char *)new_aligned(SAFE_BLOCK_SIZE);
    for (auto w = unsynced.rbegin(); w != unsynced.rend(); ++w)
      for (size_t i = 0; i < w->old.size(); i += SAFE_BLOCK_SIZE) {
        if ((int)(rng() % 2) >= lose || w->offset < lose_from) continue;
        size_t n = std::min<size_t>(SAFE_BLOCK_SIZE, w->old.size() - i);
        memcpy(b, &w->old[i], n);
        if (syscall(SYS_pwrite64, w->fd, b, n, w->offset + i) != (ssize_t)n) _exit(1);
      }
    _exit(0);
  }
  char *b = (char *)new_aligned(ROUND_TO(count, SAFE_BLOCK_SIZE));
  if (syscall(SYS_pread64, fd, b, count, offset) != (ssize_t)count) _exit(1);
  unsynced.push_back({fd, offset, std::vector<char>(b, b + count)});
  delete_aligned(b);
}

extern "C" int fdatasync(int fd) {
  int r = real_sync ? syscall(SYS_fdatasync, fd) : 0;
  std::lock_guard<std::mutex> lock(unsynced_mutex);
  std::erase_if(unsynced, [&](auto &w) { return w.fd == fd; });
  return r;
}

extern "C" ssize_t pwrite(int fd, const void *buf, size_t count, off_t offset) {
  if (is_direct(fd) && misaligned(buf, count, offset)) {
    errno = EINVAL;
    return -1;
  }
  before_write(fd, count, offset);
  ssize_t r = syscall(SYS_pwrite64, fd, buf, count, offset);
  off_t h = hold_offset;
  if (h >= offset && h < offset + (off_t)count) {
    held = 1;
    while (hold_offset >= 0) usleep(100);
    held = 0;
  }
  return r;
}

// The same for reads of many keys: call functions before the reads are submitted, and before the results are seen.
static std::function<void()> before_submit, after_submit;

extern "C" int hdb_io_uring_enter(int fd, unsigned to_submit, unsigned min_complete, unsigned flags) {
  auto call = [](std::function<void()> &f) {
    auto g = std::move(f);
    f = nullptr;
    if (g) g();
  };
  bool reads = to_submit > 1;  // one is for the event
  if (reads) call(before_submit);
  int r = syscall(SYS_io_uring_enter, fd, to_submit, min_complete, flags, nullptr, 0);
  if (reads) call(after_submit);
  return r;
}

static std::unique_ptr<HashDB> open_db(int data_per_index = 0, int options = 0, int slices = 1) {
  auto db = HashDB::create();
  if (data_per_index) db->init_data_per_index_ = data_per_index;
  for (int i = 0; i < slices; i++) {
    std::string dir = "s" + std::to_string(i);
    mkdir(dir.c_str(), 0700);
    CHECK(!db->slice(dir.c_str(), SIZE));
  }
  CHECK(!db->open(options));
  return db;
}

// Read the single value of a key.  Returns the result of read().
static int get(HashDB *db, uint64_t key, std::string *value = nullptr) {
  Hits hits;
  int r = db->read(key, hits);
  if (r == 0) CHECK(hits.size() == 1);
  if (value && hits.size()) value->assign((char *)hits[0].data, hits[0].len);
  for (auto &h : hits) db->free_chunk(h.data);
  return r;
}

struct Result {
  int calls = 0, result = -2;
  std::vector<std::string> values;
};

// Read many keys and wait for all of the results.
static std::vector<Result> get_many(HashDB *db, const std::vector<uint64_t> &keys) {
  std::vector<Result> results(keys.size());
  std::mutex m;
  std::atomic<int> done{0};
  CHECK(!db->read(keys, [&](size_t i, int r, Hits hits) {
    std::lock_guard<std::mutex> lock(m);
    results[i].calls++;
    results[i].result = r;
    for (auto &h : hits) {
      results[i].values.emplace_back((char *)h.data, h.len);
      db->free_chunk(h.data);
    }
    done++;
  }));
  while (done != (int)keys.size()) usleep(100);  // bounded by the alarm
  std::lock_guard<std::mutex> lock(m);
  for (auto &r : results) CHECK(r.calls == 1 && (r.result == 0) == (r.values.size() > 0));
  return results;
}

static bool has(HashDB *db, uint64_t key, const std::string &expected) {
  std::string v;
  return get(db, key, &v) == 0 && v == expected;
}

static int put(HashDB *db, uint64_t key, const std::string &v, Mode mode = Mode::Async) {
  return db->write(key, v.data(), v.size(), mode);
}

static void wait_for(std::atomic<int> &n, int expected) {
  while (n != expected) usleep(1000);  // bounded by the alarm
}

// The lookaside dropped entries when a hash bucket was full.
static void random_keys() {
  std::mt19937_64 rng(1);
  std::vector<uint64_t> keys(20000);
  auto db = open_db(1024);
  for (auto &k : keys) {
    k = rng();
    CHECK(!put(db.get(), k, std::to_string(k)));
  }
  for (auto k : keys) CHECK(has(db.get(), k, std::to_string(k)));
  CHECK(!db->close());
  db = open_db(1024);
  for (auto k : keys) CHECK(has(db.get(), k, std::to_string(k)));
}

// Is there no space in the index for another entry for the key?  Drops nothing.
static bool no_space(Gen *g, uint64_t key) {
  std::lock_guard<std::mutex> lock(g->mutex_);
  return g->check_index_space(&key, 1);
}

// Keys which did not fit in the index were dropped although the write succeeded, and later the write failed.  Now the
// oldest are dropped, other than by a database.
static void index_full() {
  for (auto retention : {HashDB::Retention::Fifo, HashDB::Retention::Cache, HashDB::Retention::Database}) {
    const bool database = retention == HashDB::Retention::Database;
    auto open = [&] {
      auto db = HashDB::create();
      db->retention_ = retention;
      db->write_buffer_size_ = 128 << 10;
      CHECK(!db->slice("full.data", 64 << 20) && !db->open());
      return db;
    };
    std::mt19937_64 rng(2);
    std::vector<uint64_t> keys;
    auto db = open();
    Gen *g = ((HDB *)db.get())->slice_[0]->gen_[0].get();
    int failed = 0;
    for (int i = 0; i < 20000; i++) {
      uint64_t k = rng();
      int r = put(db.get(), k, std::to_string(k));
      CHECK(!r || (database && r == HashDB::ERROR_INDEX_FULL));
      if (r)
        failed++;
      else
        keys.push_back(k);
    }
    CHECK(database ? failed && !g->dropped_ : g->dropped_ > 10000 && g->dropped_ < 18000);
    size_t found = 0;
    std::vector<bool> kept(keys.size());
    for (size_t i = 0; i < keys.size(); i++) found += kept[i] = !get(db.get(), keys[i]);
    CHECK(found == keys.size() - g->dropped_ && found > 3000);
    auto check = [&] {
      for (size_t i = 0; i < keys.size(); i++)
        CHECK(kept[i] ? has(db.get(), keys[i], std::to_string(keys[i])) : get(db.get(), keys[i]) == 1);
      for (size_t i = keys.size() - 1000; i < keys.size(); i++) CHECK(kept[i]);  // the newest
    };
    check();
    CHECK(!db->close());
    db = open();
    check();
    CHECK(!db->close() && !unlink("full.data"));
  }
}

// These were ignored, as open() set them from its options.
static void options_as_fields() {
  auto open = [](bool field, int options, std::unique_ptr<HashDB> db = HashDB::create()) {
    if (field) db->read_only_ = db->check_hash_ = true;
    CHECK(!db->slice("options.data", 64 << 20) && !db->open(options));
    return db;
  };
  auto db = open(false, 0);
  CHECK(!db->read_only_ && !db->check_hash_ && !put(db.get(), 1, "one") && !db->close());
  auto size = [] {
    struct stat st;
    CHECK(!stat("options.data", &st));
    return std::pair(st.st_mtim.tv_sec, st.st_mtim.tv_nsec);
  };
  const auto before = size();
  usleep(20000);
  db = open(true, 0);
  CHECK(put(db.get(), 2, "two") == -1 && has(db.get(), 1, "one") && !db->close());
  CHECK(db->read_only_ && db->check_hash_);
  // An option is only for that open().
  db = open(false, HashDB::HDB_READ_ONLY | HashDB::HDB_CHECK_HASH);
  CHECK(db->read_only_ && db->check_hash_ && put(db.get(), 2, "two") == -1 && !db->close());
  CHECK(!db->read_only_ && !db->check_hash_ && size() == before);
  db = open(false, 0, std::move(db));
  CHECK(!put(db.get(), 2, "two") && !db->close());
}

// The header size was computed with the wrong size for each key.
static void multiple_keys() {
  for (int nkeys : {2, 3, 26, 27, 28, 53, 60}) {
    std::vector<uint64_t> keys;
    for (int i = 0; i < nkeys; i++) keys.push_back(nkeys * 1000003ull + i * 7919);
    std::string v = "ABCDEFGHIJKLMNOPQRSTUVWXYZ";
    auto db = open_db(0, HashDB::HDB_CHECK_HASH);
    CHECK(!db->write(keys.data(), nkeys, v.data(), v.size(), Mode::Flush));
    for (auto k : keys) CHECK(has(db.get(), k, v));
    Hits hits;
    CHECK(!db->read(keys[1], hits) && hits.size() == 1);
    CHECK(!db->remove(hits[0].data));
    db->free_chunk(hits[0].data);
    for (auto k : keys) CHECK(get(db.get(), k) == 1);
    CHECK(!db->close());
    db = open_db();
    for (auto k : keys) CHECK(get(db.get(), k) == 1);
  }
}

// Sizes just under a change of size class were encoded as 0.
static void value_sizes() {
  auto db = open_db(0, HashDB::HDB_CHECK_HASH);
  std::map<uint64_t, std::string> values;
  std::vector<int> sizes = {0, 1, 420, 421, 512, 130000, 130467, 130468, 130469, 130900, 130980, 131072, 1000000};
  for (int n : sizes) {
    uint64_t k = 77 + values.size();
    values[k] = std::string(n, 'a' + values.size());
    CHECK(!put(db.get(), k, values[k], Mode::Flush));
  }
  CHECK(put(db.get(), 1, std::string(1024 * 1024, 'x')) == -1);
  for (auto &[k, v] : values) CHECK(has(db.get(), k, v));
  CHECK(!db->close());
  db = open_db(0, HashDB::HDB_CHECK_HASH);
  for (auto &[k, v] : values) CHECK(has(db.get(), k, v));
}

// Async writes indexed past the slices, and async reads always used slice 0 first.
static void async_slices() {
  auto db = open_db(0, 0, 3);
  std::atomic<int> done{0}, failed{0};
  std::vector<std::string> values;
  for (int i = 0; i < 60; i++) values.push_back("value " + std::to_string(i));
  for (int i = 0; i < 60; i++)
    CHECK(!db->write(
        1000 + i, values[i].data(), values[i].size(),
        [&](int r) {
          if (r) failed++;
          done++;
        },
        i % 10 ? Mode::Async : Mode::Sync));
  wait_for(done, 60);
  CHECK(!failed);
  for (int i = 0; i < 60; i++) CHECK(has(db.get(), 1000 + i, values[i]));
  done = 0;
  for (int i = 0; i < 61; i++)
    db->read(1000 + i, [&, i](int r, Hits hits) {
      if (i == 60) {
        if (r != 1 || hits.size()) failed++;
      } else if (r || hits.size() != 1 || std::string((char *)hits[0].data, hits[0].len) != values[i])
        failed++;
      for (auto &h : hits) db->free_chunk(h.data);
      done++;
    });
  wait_for(done, 61);
  CHECK(!failed);
}

// Without a callback the data was used after write() returned.
static void write_copies() {
  auto db = open_db();
  char buf[16];
  for (int i = 0; i < 100; i++) {
    snprintf(buf, sizeof(buf), "%015d", i);
    CHECK(!db->write(500 + i, buf, 15));
    memset(buf, 'X', sizeof(buf));
  }
  for (int i = 0; i < 100; i++) {
    snprintf(buf, sizeof(buf), "%015d", i);
    CHECK(has(db.get(), 500 + i, buf));
  }
}

// close() hung if called before the sync thread was waiting.
static void open_close() {
  for (int i = 0; i < 200; i++) CHECK(!open_db()->close());
}

// The periodic sync never ran.
static void periodic_sync() {
  pid_t pid = fork();
  if (!pid) {
    auto db = open_db();
    CHECK(!put(db.get(), 7, "periodic"));
    sleep(SYNC_PERIOD + 2);
    _exit(0);  // crash
  }
  int status = -1;
  CHECK(waitpid(pid, &status, 0) == pid && !status);
  CHECK(has(open_db().get(), 7, "periodic"));
}

// close() did not save index parts which were changed after they were last written.
static void close_saves_index() {
  std::mt19937_64 rng(3);
  std::vector<uint64_t> keys(1000);
  std::string big(900000, 'b');
  auto db = open_db(1024);
  Gen *g = ((HDB *)db.get())->slice_[0]->gen_[0].get();
  CHECK(g->index_parts_ > 1);
  for (int i = 0; i < 80; i++) CHECK(!put(db.get(), rng(), big));
  CHECK(g->sync_part_ > 0);
  for (auto &k : keys) CHECK(!put(db.get(), k = rng(), "small"));
  CHECK(!db->close());
  db = open_db(1024);
  for (auto k : keys) CHECK(has(db.get(), k, "small"));
}

// Databases were created with the default data_per_index, but opened with the configured one.
static void data_per_index() {
  auto db = open_db(4096);
  CHECK(!put(db.get(), 9, "configured"));
  CHECK(!db->close());
  CHECK(has(open_db(4096).get(), 9, "configured"));
  CHECK(has(open_db().get(), 9, "configured"));  // an existing database keeps its layout
}

// The data overran the end of the slice.
static void slice_size() {
  auto db = open_db(1024);
  std::string v(500000, 'v');
  for (int i = 0; i < 300; i++) CHECK(!put(db.get(), i, v));  // wraps
  CHECK(!db->close());
  struct stat st;
  CHECK(!stat("s0/hashdb.data", &st));
  CHECK((uint64_t)st.st_size <= SIZE);
  db = open_db(1024);
  int found = 0;
  for (int i = 0; i < 300; i++) {
    std::string r;
    int res = get(db.get(), i, &r);
    CHECK(res == 1 || (res == 0 && r == v));
    found += !res;
  }
  CHECK(found > 150 && found < 200);
  CHECK(has(db.get(), 299, v));
}

// Padding was written from the wrong buffer, and used the last record even if there was none.
static void wrap_after_open() {
  auto db = open_db(1024);
  Gen *g = ((HDB *)db.get())->slice_[0]->gen_[0].get();
  std::string v(900000, 'w');
  uint64_t n = g->data_size_ / size_to_length(length_to_size(v.size() + 92));
  for (uint64_t i = 0; i < n; i++) CHECK(!put(db.get(), i, v));
  CHECK(!db->close());
  db = open_db(1024);
  g = ((HDB *)db.get())->slice_[0]->gen_[0].get();
  uint64_t end = g->header_->write_position_;
  CHECK(end < g->data_size_ && !g->header_->phase_);
  CHECK(!put(db.get(), n, v, Mode::Flush));
  CHECK(g->header_->phase_);
  CHECK(has(db.get(), n, v) && has(db.get(), n - 1, v) && get(db.get(), 0) == 1);
  // the rest of the data area must be padding records
  int fd = open("s0/hashdb.data", O_RDONLY);
  CHECK(fd >= 0);
  while (end < g->data_size_) {
    Data d;
    CHECK(pread(fd, (void *)&d, sizeof(d), g->data_offset_ + end) == sizeof(d));
    CHECK(d.magic_ == DATA_MAGIC && d.padding_ && d.offset_ == end / ATOMIC_WRITE_SIZE && d.size_);
    end += size_to_length(d.size_);
  }
  CHECK(end == g->data_size_);
  ::close(fd);
}

static void return_codes() {
  auto db = open_db();
  CHECK(get(db.get(), 0) == 1);  // key 0 matched empty lookaside entries
  CHECK(get(db.get(), 5) == 1);
  uint64_t keys[2] = {0, 5};
  CHECK(!db->write(keys, 2, "x", 1, Mode::Flush));
  Hits hits;
  CHECK(db->read(5, hits) == 0 && hits.size() == 1);
  std::vector<uint64_t> k;
  CHECK(!db->get_keys(hits[0].data, k) && k == std::vector<uint64_t>({0, 5}));
  CHECK(db->read(6, hits) == 1);  // a miss although "hits" is not empty
  db->free_chunk(hits[0].data);
  CHECK(!db->verify());
  CHECK(!db->dump_debug());
}

// A database can be moved between drives with different sector sizes, closed or after a crash.
static void sector_sizes() {
  std::mt19937_64 rng(5);
  std::map<uint64_t, std::string> values;
  uint64_t next = 1;
  for (int round = 0; round < 12; round++) {
    sector = round & 1 ? 4096 : 512;
    auto db = open_db(1024, round % 3 ? 0 : HashDB::HDB_CHECK_HASH);
    CHECK(((HDB *)db.get())->slice_[0]->block_size_ == sector);
    for (auto &[k, v] : values) CHECK(has(db.get(), k, v));
    for (int i = 0; i < 150; i++) {
      std::string v(rng() % (i % 10 ? 900 : 20000), 'a' + next % 26);
      CHECK(!put(db.get(), next, v, i % 7 ? Mode::Async : Mode::Flush));
      values[next++] = v;
      if (i % 11 == 0) {
        auto it = values.begin();
        std::advance(it, rng() % values.size());
        Hits hits;
        CHECK(!db->read(it->first, hits) && hits.size() == 1 && !db->remove(hits[0].data));
        db->free_chunk(hits[0].data);
        CHECK(get(db.get(), it->first) == 1);
        values.erase(it);
      }
    }
    if (round % 4 < 2) {
      CHECK(!put(db.get(), next, "last", Mode::Flush));
      values[next++] = "last";
      CHECK(!((HDB *)db.get())->slice_[0]->gen_[0]->io_error_);
      ((HDB *)db.release())->crash();
    } else
      CHECK(!db->close());
  }
}

// Recovery which stops within a block must continue with the next one, and not bring back what was lost there.
static void partly_filled_block() {
  for (int lost : {2, 3}) {
    sector = 512;
    unlink("s0/hashdb.data");
    auto db = open_db();
    if (sector != 512) return;  // not possible on this drive
    Gen *g = ((HDB *)db.get())->slice_[0]->gen_[0].get();
    for (int i = 1; i <= 3; i++) CHECK(!put(db.get(), i, "value", Mode::Flush));
    CHECK(g->header_->write_position_ == 3 * ATOMIC_WRITE_SIZE);
    off_t start = g->data_offset_;
    g->mutex_.lock();  // the index is on disk, but not yet the header
    for (int p = 0; p < g->index_parts_; p++) g->write_index_part(p);
    g->mutex_.unlock();
    ((HDB *)db.release())->crash();
    int fd = open("s0/hashdb.data", O_WRONLY);
    char zeros[ATOMIC_WRITE_SIZE] = {};
    off_t o = start + (lost - 1) * ATOMIC_WRITE_SIZE;
    CHECK(fd >= 0 && pwrite(fd, zeros, sizeof(zeros), o) == sizeof(zeros) && !fsync(fd));
    ::close(fd);
    sector = 4096;
    for (int round = 0; round < 2; round++) {
      db = open_db();
      for (int i = 1; i <= 3; i++) CHECK(i < lost ? has(db.get(), i, "value") : get(db.get(), i) == 1);
      g = ((HDB *)db.get())->slice_[0]->gen_[0].get();
      CHECK(g->header_->write_position_ == 4096 * (1 + (uint64_t)round));
      CHECK(!put(db.get(), 4 + round, "more", Mode::Flush));
      for (int i = 0; i <= round; i++) CHECK(has(db.get(), 4 + i, "more"));
      ((HDB *)db.release())->crash();
    }
  }
}

// Buffers which are not a whole number of blocks, filled past the last whole one, over several passes.
static void odd_buffer_size() {
  for (uint64_t size : {(256 << 10) - 512, (256 << 10) + 100, 65536 + 3584}) {
    auto open_odd = [&] {
      auto db = HashDB::create();
      db->write_buffer_size_ = size;
      db->init_data_per_index_ = 256;
      std::string file = "s" + std::to_string(size % 3);
      mkdir(file.c_str(), 0700);
      CHECK(!db->slice(file.c_str(), 4 << 20) && !db->open());
      return db;
    };
    unlink(("s" + std::to_string(size % 3) + "/hashdb.data").c_str());
    auto db = open_odd();
    std::string v(400, 'o');
    const uint64_t N = 16000;  // of 512 bytes, two passes
    for (uint64_t i = 1; i <= N; i++) CHECK(!put(db.get(), i, v + std::to_string(i)));
    CHECK(!put(db.get(), N + 1, v, Mode::Flush));
    for (uint64_t i = N - 2000; i <= N; i++) CHECK(has(db.get(), i, v + std::to_string(i)));
    CHECK(get(db.get(), 1) == 1);
    ((HDB *)db.release())->crash();
    db = open_odd();
    for (uint64_t i = N - 2000; i <= N; i++) CHECK(has(db.get(), i, v + std::to_string(i)));
    CHECK(!db->close());
  }
}

// Data from the previous pass was looked for in the buffer which was about to overwrite it.
static void read_before_overwrite() {
  auto db = open_db(1024);
  Gen *g = ((HDB *)db.get())->slice_[0]->gen_[0].get();
  std::string v(900000, 'w');
  CHECK(!put(db.get(), 1, v) && !put(db.get(), 2, "two", Mode::Flush));
  for (uint64_t i = 3; !g->header_->phase_; i++) CHECK(!put(db.get(), i, v, Mode::Flush));
  uint64_t pos = g->header_->write_position_;
  CHECK(pos < 1000000 && has(db.get(), 2, "two"));
  std::string big(1000000, 'b');
  CHECK(!put(db.get(), 1000, big));  // stays in the buffer
  CHECK(g->header_->write_position_ == pos);
  CHECK(has(db.get(), 2, "two") && has(db.get(), 1000, big));
}

// Hashes are set when the buffer is written, and checked for what is read from disk.
static void hashes() {
  auto db = open_db(1024, HashDB::HDB_CHECK_HASH);
  Gen *g = ((HDB *)db.get())->slice_[0]->gen_[0].get();
  std::string v(20000, 'h');
  hold_offset = g->data_offset_;
  std::thread writer([&] { CHECK(!put(db.get(), 1, v) && !put(db.get(), 2, v, Mode::Flush)); });
  while (!held) usleep(100);
  CHECK(has(db.get(), 1, v) && has(db.get(), 2, v));  // from the buffer being written
  CHECK(!put(db.get(), 3, v) && has(db.get(), 3, v));  // from the other
  hold_offset = -1;
  writer.join();
  Hits hits;
  CHECK(!db->read(3, hits) && hits.size() == 1 && !db->remove(hits[0].data, Mode::Flush));
  db->free_chunk(hits[0].data);
  CHECK(has(db.get(), 1, v) && has(db.get(), 2, v) && get(db.get(), 3) == 1);  // from disk
  off_t start = g->data_offset_;
  CHECK(!db->close());
  // every record on disk has a valid hash, and a changed value is detected
  int fd = open("s0/hashdb.data", O_RDWR);
  CHECK(fd >= 0 && pwrite(fd, "x", 1, start + 10000) == 1 && !fsync(fd));
  ::close(fd);
  db = open_db(1024, HashDB::HDB_CHECK_HASH);
  CHECK(get(db.get(), 1) == -1 && has(db.get(), 2, v) && get(db.get(), 3) == 1);
}

// The official test vectors, databases can not be read if these change.  Uses the version for this CPU.
static void blake3_vectors() {
  const std::vector<std::pair<size_t, std::string>> vectors = {
      {0, "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262"},
      {1, "2d3adedff11b61f14c886e35afa036736dcd87a74d27b5c1510225d0f592e213"},
      {1023, "10108970eeda3eb932baac1428c7a2163b0e924c9a9e25b35bba72b28f70bd11"},
      {1024, "42214739f095a406f3fc83deb889744ac00df831c10daa55189b5d121c855af7"},
      {1025, "d00278ae47eb27b34faecf67b4fe263f82d5412916c1ffd97c8cb7fb814b8444"},
      {2049, "5f4d72f40d7a5f82b15ca2b2e44b1de3c2ef86c426c95c1af0b6879522563030"},
      {4097, "9b4052b38f1c5fc8b1f9ff7ac7b27cd242487b3d890d15c96a1c25b8aa0fb995"},
      {8193, "bab6c09cb8ce8cf459261398d2e7aef35700bf488116ceb94a36d0f5f1b7bc3b"},
      {16384, "f875d6646de28985646f34ee13be9a576fd515f76b5b0a26bb324735041ddde4"},
      {31744, "62b6960e1a44bcc1eb1a611a8d6235b6b4b78f32e7abc4fb4c6cdcce94895c47"},
      {102400, "bc3e3d41a1146b069abffad3c0d44860cf664390afce4d9661f7902e7943e085"},
  };
  for (auto &[len, expected] : vectors) {
    std::vector<uint8_t> v(len);
    for (size_t i = 0; i < len; i++) v[i] = i % 251;
    for (size_t first : {(size_t)0, std::min<size_t>(len, 48), len / 2}) {
      blake3_hasher h;
      uint8_t out[BLAKE3_OUT_LEN];
      std::string hex;
      blake3_hasher_init(&h);
      blake3_hasher_update(&h, v.data(), first);
      blake3_hasher_update(&h, v.data() + first, len - first);
      blake3_hasher_finalize(&h, out, BLAKE3_OUT_LEN);
      for (uint8_t b : out) hex += std::format("{:02x}", b);
      CHECK(hex == expected);
    }
  }
}

static void default_size() {
  CHECK(!put(open_db().get(), 3, "three", Mode::Flush));  // destroyed without close()
  auto db = HashDB::create();
  CHECK(!db->slice("s0/hashdb.data"));
  CHECK(!db->open());
  CHECK(has(db.get(), 3, "three"));
}

// next() deadlocked, and the hash did not cover the chain.
static void chained() {
  auto db = HashDB::create();
  db->chain_collisions_ = true;
  CHECK(!db->slice(".", SIZE) && !db->open(HashDB::HDB_CHECK_HASH));
  CHECK(!put(db.get(), 11, "old", Mode::Flush));
  CHECK(!put(db.get(), 11, "new", Mode::Flush));
  Hits hits, older;
  CHECK(!db->read(11, hits) && hits.size() == 1 && !memcmp(hits[0].data, "new", 3));
  CHECK(!db->next(11, hits[0].data, older) && older.size() == 1 && !memcmp(older[0].data, "old", 3));
  db->free_chunk(hits[0].data);
  db->free_chunk(older[0].data);
}

// Failed writes to disk were indexed and reported as successful.
static void write_error() {
  auto db = open_db();
  CHECK(!put(db.get(), 1, "good", Mode::Flush));
  signal(SIGXFSZ, SIG_IGN);
  struct rlimit old, limit;
  CHECK(!getrlimit(RLIMIT_FSIZE, &old));
  limit = old;
  limit.rlim_cur = 4096;  // fail all but the header
  CHECK(!setrlimit(RLIMIT_FSIZE, &limit));
  CHECK(!put(db.get(), 2, "async"));
  CHECK(put(db.get(), 3, "flush", Mode::Flush) == -1);
  CHECK(put(db.get(), 4, "later") == -1);
  CHECK(get(db.get(), 2) == 1 && get(db.get(), 3) == 1);
  CHECK(has(db.get(), 1, "good"));
  CHECK(db->close());
  CHECK(!setrlimit(RLIMIT_FSIZE, &old));
  db = open_db();
  CHECK(has(db.get(), 1, "good"));
  CHECK(get(db.get(), 3) == 1);
  CHECK(!put(db.get(), 3, "retry", Mode::Flush));
  CHECK(has(db.get(), 3, "retry"));
}

// Run in another process which then exits without closing: f must not destroy the database.
template <class F>
static void crash_after(F f) {
  fflush(stdout);
  pid_t pid = fork();
  if (!pid) {
    alarm(TIMEOUT);
    f();
    _exit(0);
  }
  int status = -1;
  CHECK(waitpid(pid, &status, 0) == pid && !status);
}

// An entry which was dropped to make space for another must not be found again after a crash, as another value may have
// replaced it since.  The log has it if that was written, and otherwise it is found when scanning the data.
static void index_drop_crash() {
  enum { SCAN, LOG, BOTH };
  auto key = [](uint64_t i) { return (i + 1) << 48 | 5; };  // the same bucket
  for (auto retention : {HashDB::Retention::Fifo, HashDB::Retention::Cache})
    for (int how : {SCAN, LOG, BOTH})
      for (int many : {0, 1}) {
        auto open = [&] {
          auto db = HashDB::create();
          db->retention_ = retention;
          db->write_buffer_size_ = 128 << 10;
          CHECK(!db->slice("drop.data", 64 << 20) && !db->open());
          return db;
        };
        auto set = [&](HashDB *db, uint64_t k, const std::string &v) {
          uint64_t keys[] = {k, k << 1 | 1ull << 40};  // the other is in another bucket
          return db->replace(keys, 1 + many, v.data(), v.size(), Mode::Flush);
        };
        const uint64_t FIRST = 24, MORE = 40;
        {
          auto db = open();  // so that the index on disk has the first values
          for (uint64_t i = 0; i < FIRST; i++) CHECK(!set(db.get(), key(i), "old" + std::to_string(i)));
          CHECK(!((HDB *)db.get())->slice_[0]->gen_[0]->dropped_ && !db->close());
        }
        crash_after([&] {
          auto db = open();
          Gen *g = ((HDB *)db.get())->slice_[0]->gen_[0].get();
          auto write_log = [&] {
            std::unique_lock<std::mutex> lock(g->mutex_);
            g->commit_upto(g->header_->write_serial_);
            g->write_log_buffer();
            g->write_condition_.wait(lock, [&] { return !g->log_writing_; });
          };
          for (uint64_t i = 0; i < MORE; i++) CHECK(!set(db.get(), key(FIRST + i), "new" + std::to_string(FIRST + i)));
          CHECK(g->dropped_ >= MORE && get(db.get(), key(3)) == 1);
          if (how == BOTH) write_log();
          CHECK(!set(db.get(), key(3), "again") && has(db.get(), key(3), "again"));
          if (how == LOG) write_log();
          CHECK(!put(db.get(), 1000, "", Mode::Flush));
          _exit(0);
        });
        auto db = open();
        // Neither lost nor found twice, see get().
        CHECK(has(db.get(), key(3), "again") && !get(db.get(), 1000));
        int found = 0;
        for (uint64_t i = 0; i < FIRST + MORE; i++) {
          if (i == 3) continue;
          std::string v;
          if (get(db.get(), key(i), &v)) continue;
          found++;
          CHECK(i > FIRST && v == "new" + std::to_string(i));
        }
        CHECK(found >= 20);
        CHECK(!db->close() && !unlink("drop.data"));
      }
}

// The entry of a value which is being replaced is used for the new one, so it must not be dropped before that.
static void index_drop_replacing() {
  auto key = [](uint64_t i) { return (i + 1) << 48 | 5; };
  for (bool crash : {false, true}) {
    const uint64_t N = 24;
    auto open = [] {
      auto db = HashDB::create();
      db->retention_ = HashDB::Retention::Cache;
      CHECK(!db->slice("drop.data", 64 << 20) && !db->open());
      return db;
    };
    auto remove = [&](HashDB *db, uint64_t i) {
      Hits hits;
      CHECK(!db->read(key(i), hits) && hits.size() == 1 && !db->remove(hits[0].data));
      db->free_chunk(hits[0].data);
    };
    {
      auto db = open();
      for (uint64_t i = 0; i < N; i++) CHECK(!put(db.get(), key(i), "old", Mode::Flush));
      CHECK(!db->close());
    }
    auto change = [&](HashDB *db) {
      Gen *g = ((HDB *)db)->slice_[0]->gen_[0].get();
      // The oldest is being replaced, so the next is dropped.  The second time by the same record.
      CHECK(no_space(g, key(N)) && !put(db, key(0), "new") && !put(db, key(N), "a", Mode::Flush));
      CHECK(g->dropped_ == 1 && has(db, key(0), "new") && has(db, key(N), "a") && get(db, key(1)) == 1);
      uint64_t keys[] = {key(N + 1), key(2)};
      CHECK(!db->write(keys, 2, "b", 1, Mode::Flush) && g->dropped_ == 2);
      CHECK(has(db, key(N + 1), "b") && has(db, key(2), "b") && get(db, key(3)) == 1);
      // One is dropped as the space from a remove can not be used yet.  In recovery it can be, so the old value is still
      // there when its key is written again, which must remove it.
      remove(db, 10);
      CHECK(!put(db, key(N + 2), "c", Mode::Flush) && g->dropped_ == 3 && get(db, key(4)) == 1);
      remove(db, 11);
      CHECK(!put(db, key(4), "again", Mode::Flush) && g->dropped_ == 3);
      {
        std::lock_guard<std::mutex> lock(g->mutex_);  // never by a database, also in recovery
        SectorWriter w(g, 0);
        g->header_->retention_ = RETENTION_DATABASE;
        CHECK(!g->drop_oldest(0, 5));
        g->header_->retention_ = RETENTION_CACHE;
      }
    };
    auto db = open();
    if (crash) {
      CHECK(!db->close());
      crash_after([&] {
        auto db = open();
        change(db.get());
        _exit(0);
      });
      db = open();
    } else
      change(db.get());
    CHECK(has(db.get(), key(0), "new") && has(db.get(), key(2), "b") && has(db.get(), key(4), "again"));
    CHECK(has(db.get(), key(N), "a") && has(db.get(), key(N + 1), "b") && has(db.get(), key(N + 2), "c"));
    CHECK(get(db.get(), key(10)) == 1 && get(db.get(), key(11)) == 1);
    for (uint64_t i = 5; i < N; i++) CHECK(i == 10 || i == 11 || has(db.get(), key(i), "old"));
    CHECK(!db->close() && !unlink("drop.data"));
  }
}

// An entry which was moved from the overflow list, to replace one which was removed, was not itself checked.  So
// recovery could find a sector to be full, and lose a value which was durable.
static void clean_overflow() {
  auto db = open_db();
  Gen *g = ((HDB *)db.get())->slice_[0]->gen_[0].get();
  std::unique_lock<std::mutex> lock(g->mutex_);
  SectorWriter w(g, 0);
  const uint32_t unwritten = g->data_size_ / ATOMIC_WRITE_SIZE - 100;
  for (uint64_t i = 0; i < 20; i++) CHECK(!g->insert_key((i + 1) << 48, 0, 1, unwritten + i));
  g->clean_sector(0);
  for (int e = 0; e < ELEMENTS_PER_BUCKET; e++) CHECK(!g->index(e)->size_);
  CHECK(!g->overflow_present(0));
  _exit(0);  // its state is not valid
}

// Recover one sector of the index, which is often full, from many crashes: with the header from one time, the index from a
// later one, and the log and then the data up to a third.  Everything which was in the index must be there again.
static void recover_full_sector() {
  auto db = open_db(1 << 20);  // only a few sectors, as each pass cleans all of them
  Gen *g = ((HDB *)db.get())->slice_[0]->gen_[0].get();
  std::unique_lock<std::mutex> lock(g->mutex_);
  struct Op {
    uint64_t key;
    uint32_t offset, phase;
    bool remove;
    uint64_t end;  // committed position after it
  };
  const uint64_t D = g->data_size_ / ATOMIC_WRITE_SIZE;
  std::mt19937_64 rng(1);
  auto commit = [&](uint64_t end) { g->set_committed(end % D * ATOMIC_WRITE_SIZE, 0, end / D & 1); };
  auto start = [&](uint64_t end) {
    g->header_->write_position_ = end % D * ATOMIC_WRITE_SIZE;
    g->header_->phase_ = end / D & 1;
    g->init_committed();
  };
  auto apply = [&](const Op &o) {
    SectorWriter w(g, 0);
    if (o.remove)
      g->delete_key(o.key, o.phase, 1, o.offset);
    else if (g->find_key(o.key, o.phase, 1, o.offset) < 0)
      g->insert_key(o.key, o.phase, 1, o.offset);  // which may fail in recovery for one which is removed later
  };
  auto entries = [&](int first, int n) { return std::vector<Index>(g->index(first), g->index(first) + n); };
  uint64_t checked = 0, full = 0, tags = 0;
  auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(4);
  int run = 0;
  for (; run < 100 || std::chrono::steady_clock::now() < deadline; run++) {
    const uint64_t step = D / (50 + rng() % 60);  // to the next for this sector
    uint64_t end = 2 * D;
    start(end);
    for (int s = 0; s < g->sectors(); s++) g->init_sector(s);
    std::vector<Op> live, ops, buffered;
    // Run for a while to fill it, and then to the time of the header, index, end of the log and the crash.
    const int header = 100 + rng() % 200, crash = header + 1 + rng() % 40;
    const int index = header + rng() % (crash - header), log = header + rng() % (crash - header);
    uint64_t header_end = 0, log_end = 0;
    size_t log_ops = 0;
    std::vector<Index> saved;
    for (int n = 0; n < crash; n++) {
      uint64_t offset = end + rng() % step;
      end = offset + 1;
      commit(end);
      std::erase_if(live, [&](const Op &o) { return o.end + D <= end; });  // the end of it is one more than its start
      if (n % 7 == 0 && buffered.size()) {  // removed before it was in the index
        ops.push_back(buffered.back());
        ops.back().remove = true;
        buffered.pop_back();
      } else if (rng() % 8 == 0 && live.size()) {
        size_t i = rng() % live.size();
        ops.push_back(live[i]);
        ops.back().remove = true;
        apply(ops.back());
        live.erase(live.begin() + i);
      } else {
        Op o{(++tags & 0xffff) << 48 | rng() % BUCKETS_PER_SECTOR, (uint32_t)(offset % D), (uint32_t)(offset / D & 1),
             false, end};
        g->pending_inserts_.clear();
        for (auto &b : buffered) g->pending_inserts_[g->key_to_bucket(b.key)]++;
        if (g->check_index_space(&o.key, 1)) {
          full++;
        } else {
          ops.push_back(o);
          if (rng() % 8)
            apply(o), live.push_back(o);
          else
            buffered.push_back(o);
        }
      }
      if (n == header) {
        header_end = end;
        ops.clear();
        // those which are not committed yet are after the header
        for (auto &b : buffered) ops.push_back(b);
      }
      if (n == index) {
        g->clean_unlocked_sector(0);
        saved = entries(0, ELEMENTS_PER_SECTOR);
      }
      if (n == log) log_end = end, log_ops = ops.size();
    }
    g->pending_inserts_.clear();
    start(header_end);
    {
      SectorWriter w(g, 0);
      for (int e = 0; e < ELEMENTS_PER_SECTOR; e++) g->set_index(e, saved[e]);
    }
    if (log_ops) commit(log_end);
    for (size_t i = 0; i < ops.size(); i++) {
      if (i >= log_ops && !ops[i].remove) commit(std::max(log_end, ops[i].end));
      apply(ops[i]);
    }
    commit(end);
    for (auto &o : live) {
      if (g->find_key(o.key, o.phase, 1, o.offset) < 0) fprintf(stderr, "run %d: lost offset %u\n", run, o.offset);
      CHECK(g->find_key(o.key, o.phase, 1, o.offset) >= 0);
      checked++;
    }
  }
  CHECK(checked > 1000 && full > 100);
  printf("%d recoveries, %llu checked, %llu times full\n", run, (unsigned long long)checked, (unsigned long long)full);
  _exit(0);  // its state is not valid
}

// Neither waited for the remove to be written.
static void durable_remove() {
  for (Mode mode : {Mode::Flush, Mode::Sync}) {
    crash_after([mode] {
      auto db = open_db();
      CHECK(!put(db.get(), 1, "removed", Mode::Flush));
      Hits hits;
      CHECK(!db->read(1, hits) && hits.size() == 1);
      CHECK(!db->remove(hits[0].data, mode));
      db.release();
    });
    CHECK(get(open_db().get(), 1) == 1);
  }
}

// The header on disk was not updated often enough to recover from.
static void crash_after_wrap() {
  std::string v(200000, 'c');
  crash_after([&] {
    auto db = open_db();
    for (int i = 0; i < 1300; i++) CHECK(!put(db.get(), i, v));  // more than two passes
    CHECK(!put(db.get(), 5000, "last", Mode::Flush));
    db.release();
  });
  auto db = open_db();
  CHECK(has(db.get(), 5000, "last"));
  for (int i = 1300 - 450; i < 1300; i++) CHECK(has(db.get(), i, v));
}

// Writes which were lost must not reappear once those which replace the missing ones have been written.
static void lost_stay_lost() {
  uint64_t start = 0;
  int pipes[2];
  CHECK(!pipe(pipes));
  crash_after([&] {
    auto db = open_db();
    Gen *g = ((HDB *)db.get())->slice_[0]->gen_[0].get();
    uint64_t s = g->data_offset_ + g->header_->write_position_;
    CHECK(::write(pipes[1], &s, sizeof(s)) == sizeof(s));
    for (int i = 0; i < 100; i++) CHECK(!put(db.get(), 100 + i, "same size"));
    CHECK(!put(db.get(), 200, "same size", Mode::Flush));
    db.release();
  });
  CHECK(::read(pipes[0], &start, sizeof(start)) == sizeof(start));
  int fd = open("s0/hashdb.data", O_WRONLY);
  char zeros[ATOMIC_WRITE_SIZE] = {};
  CHECK(fd >= 0 && pwrite(fd, zeros, sizeof(zeros), start + 50 * ATOMIC_WRITE_SIZE) == sizeof(zeros) && !fsync(fd));
  ::close(fd);
  for (int pass = 0; pass < 3; pass++) {
    auto db = open_db();
    for (int i = 0; i <= 100; i++) CHECK(get(db.get(), 100 + i) == (i < 50 ? 0 : 1));
    CHECK(!put(db.get(), 1000 + pass, "same size", Mode::Flush));
    CHECK(!db->close());
  }
}

// A read returned a mix of the old and new data if this was overwritten while it was being read.
//   0: the write is in progress when the read ends, 1: an entire pass is written during the read,
//   2: the write is in progress when the read starts, and the read ends at the same position in the next pass
// A read as done by BatchReader, but in two parts and with the function called between them.
static int get_torn(Gen *g, uint64_t key, uint64_t position, std::function<void()> &during, std::string *value) {
  Hits hits;
  std::vector<DataRead> reads;
  g->begin_read(key, reads);
  for (auto &r : reads) {
    if (!r.from_disk) {
      CHECK(add_hit(r.data, key, hits));
      continue;
    }
    int fd = g->slice_->fd_;
    uint64_t first = SAFE_BLOCK_SIZE < r.bytes ? SAFE_BLOCK_SIZE : 0;
    CHECK(pread(fd, r.buf, first, r.start) == (ssize_t)first);
    if ((uint64_t)r.index.offset_ * ATOMIC_WRITE_SIZE == position) {
      auto f = std::move(during);
      during = nullptr;
      f();
    }
    CHECK(pread(fd, (char *)r.buf + first, r.bytes - first, r.start + first) == (ssize_t)(r.bytes - first));
    CHECK(add_hit(g->end_read(r, true), key, hits));
  }
  if (hits.empty()) return 1;
  CHECK(hits.size() == 1);
  value->assign((char *)hits[0].data, hits[0].len);
  free(PTR_TO_DATA(hits[0].data));
  return 0;
}

enum class ReadBy { One, Many, Torn };

static void overwritten_during(std::function<void()> &during_read, ReadBy by) {
  for (int variant = 0; variant < 3; variant++) {
    auto db = HashDB::create();
    db->write_buffer_size_ = 256 << 10;
    db->init_data_per_index_ = 512;
    CHECK(!db->slice(".", 4 << 20, true) && !db->open());
    Gen *g = ((HDB *)db.get())->slice_[0]->gen_[0].get();
    uint64_t n = 1000;
    std::string v(8000, 'v'), filler(4000, 'f');
    auto position = [&] {
      std::lock_guard<std::mutex> lock(g->mutex_);
      return std::make_pair(g->header_->write_position_, g->header_->phase_);
    };
    auto fill = [&] { CHECK(!put(db.get(), n++, filler)); };
    auto fill_to = [&](uint32_t phase, uint64_t pos) {
      while (position().second != phase || position().first < pos) fill();  // submits a buffer at a time
      CHECK(!put(db.get(), n++, filler, Mode::Flush));
    };
    fill_to(0, 300 << 10);
    uint64_t at = position().first;
    CHECK(!put(db.get(), 1, v, Mode::Flush));
    fill_to(1, 8 << 10);  // the next pass, not yet overwritten
    CHECK(has(db.get(), 1, v));
    auto start_overwriting = [&] {
      hold_offset = g->data_offset_ + at;
      while (position().first <= at) fill();  // no more, as that would wait for the write being held
      while (!held) usleep(100);
    };
    auto next_pass = [&] {
      hold_offset = -1;
      // stop as soon as the position has passed, which for 2 is just less than an entire pass
      fill_to(0, 0);
      while (position().first < at + (8 << 10)) CHECK(!put(db.get(), n++, filler, Mode::Flush));
    };
    if (variant == 0) during_read = start_overwriting;
    if (variant == 1) during_read = next_pass;
    if (variant == 2) {
      start_overwriting();
      during_read = next_pass;
    }
    std::string r;
    int res;
    if (by == ReadBy::Torn)
      res = get_torn(g, 1, at, during_read, &r);
    else if (by == ReadBy::Many) {
      if (!((HDB *)db.get())->batch_reader_) return;  // not available
      auto results = get_many(db.get(), {1});
      res = results[0].result;
      if (!res) r = results[0].values[0];
    } else
      res = get(db.get(), 1, &r);
    CHECK(res == 1 || (res == 0 && r == v));
    CHECK(!during_read || variant == 2);  // which may find it already overwritten
    during_read = nullptr;
    hold_offset = -1;
    CHECK(!db->close());
  }
}

// Opening with a smaller size truncated the database.
static void smaller_size() {
  std::string v(200000, 's');
  auto db = open_db();
  for (int i = 0; i < 400; i++) CHECK(!put(db.get(), i, v));  // 80MB
  CHECK(!db->close());
  for (uint64_t size : {SIZE / 2, (uint64_t)1 << 20, (uint64_t)4096, SIZE}) {
    db = HashDB::create();
    CHECK(!db->slice("s0", size) && !db->open());
    for (int i = 0; i < 400; i++) CHECK(has(db.get(), i, v));
    CHECK(!put(db.get(), 1000 + size, "added", Mode::Flush) && has(db.get(), 1000 + size, "added"));
    CHECK(!db->close());
    struct stat st;
    CHECK(!stat("s0/hashdb.data", &st) && (uint64_t)st.st_size == SIZE);
  }
  // If it has been truncated by something else then do not use it.
  CHECK(!truncate("s0/hashdb.data", SIZE / 2));
  db = HashDB::create();
  CHECK(!db->slice("s0") && db->open());
}

// reinitialize() crashed before open(), and after it continued with the old buffers.
static void reinitialize() {
  std::string v(100000, 'r');
  auto db = open_db(1024);
  for (int i = 0; i < 1100; i++) CHECK(!put(db.get(), i, v));  // wraps
  CHECK(!put(db.get(), 5000, "flushed", Mode::Flush) && !put(db.get(), 5001, "pending"));
  for (int pass = 0; pass < 3; pass++) {
    CHECK(!db->reinitialize());
    for (int i = 0; i < 1100; i++) CHECK(get(db.get(), i) == 1);
    for (int i = 5000; i < 5010; i++) CHECK(get(db.get(), i) == 1);
    CHECK(!put(db.get(), 5002 + pass, "new", Mode::Flush) && has(db.get(), 5002 + pass, "new"));
  }
  CHECK(!db->close());
  auto check = [&] {
    for (int i = 0; i < 1100; i++) CHECK(get(db.get(), i) == 1);
    for (int i = 5000; i < 5004; i++) CHECK(get(db.get(), i) == 1);
    CHECK(has(db.get(), 5004, "new"));
  };
  db = open_db();  // with another data_per_index, the layout is kept
  check();
  CHECK(!db->reinitialize() && !put(db.get(), 5004, "new") && !db->close());
  db = open_db();
  check();
  CHECK(!db->close());
  crash_after([] {
    auto db = open_db();
    CHECK(!put(db.get(), 1, "old", Mode::Flush) && !db->reinitialize());
    CHECK(!put(db.get(), 5004, "new", Mode::Flush));
    db.release();
  });
  db = open_db();
  check();
  CHECK(!db->close());
  db = open_db(0, HashDB::HDB_READ_ONLY);
  CHECK(db->reinitialize());
  check();
  CHECK(!db->close());
  db = HashDB::create();
  CHECK(!db->slice("s0", SIZE) && !db->reinitialize() && !db->open());
  CHECK(get(db.get(), 5004) == 1);
}

// After a crash in reinitialize(), or while completing it on opening, either all of the values are there or none.
static void reinitialize_crash() {
  const int KEYS = 9, SLICES = 3;
  int kept = 0, cleared = 0;
  real_sync = false;
  auto run = [&](int writes, auto f) {
    fflush(stdout);
    pid_t pid = fork();
    if (!pid) {
      alarm(TIMEOUT);
      f([&] { writes_left = writes; });
      _exit(3);
    }
    int status = -1;
    CHECK(waitpid(pid, &status, 0) == pid && WIFEXITED(status));
    CHECK(WEXITSTATUS(status) == 0 || WEXITSTATUS(status) == 3);
    return WEXITSTATUS(status) == 3;  // it completed
  };
  for (bool before_open : {false, true})
    for (lose = 1; lose <= (before_open ? 1 : 2); lose++) {
      bool completed = false;
      for (int writes = 0; !completed; writes++) {
        auto db = open_db(0, 0, SLICES);
        CHECK(!db->reinitialize());
        for (int k = 0; k < KEYS; k++) CHECK(!put(db.get(), k, "old", Mode::Flush));
        CHECK(!db->close());
        completed = run(writes, [&](auto arm) {
          auto db = HashDB::create();
          for (int i = 0; i < SLICES; i++) CHECK(!db->slice(("s" + std::to_string(i)).c_str(), SIZE));
          if (!before_open) CHECK(!db->open());
          arm();
          CHECK(!db->reinitialize());
          db.release();
        });
        if (writes % 2)
          run(writes / 2 % 7, [&](auto arm) {
            arm();
            open_db(0, 0, SLICES).release();
          });
        db = open_db(0, 0, SLICES);
        int n = 0;
        for (int k = 0; k < KEYS; k++) n += has(db.get(), k, "old");
        printf("before %d lose %d after %d writes: %d\n", before_open, lose, writes, n);
        CHECK(n == 0 || n == KEYS);
        CHECK(!completed || !n);
        (n ? kept : cleared)++;
        for (int k = 0; k < SLICES; k++) CHECK(!put(db.get(), 100 + k, "new", Mode::Flush));
        CHECK(!db->close());
        db = open_db(0, 0, SLICES);  // it is only done once
        for (int k = 0; k < SLICES; k++) CHECK(has(db.get(), 100 + k, "new"));
        CHECK(!db->close());
      }
    }
  lose = 0;
  CHECK(kept > 3 && cleared > 3);
}

// With chain_collisions_ the entry for a new value replaces the one for the last.  If the power fails after the index was
// written, but before the new data is durable, then the old value must still be found.
static void index_before_data() {
  real_sync = false;
  int crashed = 0, old = 0;
  auto open_chained = [] {
    auto db = HashDB::create();
    db->chain_collisions_ = true;
    db->init_data_per_index_ = 512;
    CHECK(!db->slice(".", 64 << 20) && !db->open());
    CHECK(((HDB *)db.get())->slice_[0]->gen_[0]->index_parts_ > 1);  // so that there is no sync right after the first
    return db;
  };
  for (int writes = 0; writes < 24; writes++) {
    auto db = open_chained();
    CHECK(!db->reinitialize() && !put(db.get(), 1, "old", Mode::Flush));
    off_t data_offset = ((HDB *)db.get())->slice_[0]->gen_[0]->data_offset_;
    CHECK(!db->close());
    fflush(stdout);
    pid_t pid = fork();
    if (!pid) {
      alarm(TIMEOUT);
      auto db = open_chained();
      lose = 2;  // all of the data, and none of the index
      lose_from = data_offset;
      writes_left = writes;
      for (int i = 0; i < 600; i++)  // less than a pass
        CHECK(!put(db.get(), i % 40 ? 1000 + i : 1, i % 40 ? std::string(60000, 'f') : "new"));
      _exit(3);
    }
    int status = -1;
    CHECK(waitpid(pid, &status, 0) == pid && WIFEXITED(status));
    CHECK(WEXITSTATUS(status) == 0 || WEXITSTATUS(status) == 3);
    crashed += !WEXITSTATUS(status);
    db = open_chained();
    std::string v;
    CHECK(!get(db.get(), 1, &v));
    printf("after %d writes: %s\n", writes, v.c_str());
    CHECK(v == "old" || v == "new");
    old += v == "old";
    CHECK(!db->close());
  }
  CHECK(crashed > 12 && old);
}

static void reinitialize_concurrently() {
  auto db = HashDB::create();
  db->write_buffer_size_ = 256 << 10;
  db->init_data_per_index_ = 512;
  CHECK(!db->slice(".", 8 << 20) && !db->open());
  std::atomic<bool> stop{false};
  std::vector<std::thread> threads;
  for (int t = 0; t < 4; t++)
    threads.emplace_back([&, t] {
      std::mt19937_64 rng(t);
      for (uint64_t i = 0; !stop; i++) {
        uint64_t k = (i << 8 | t) * 0x9E3779B97F4A7C15ull;
        std::string v(rng() % 5000, 'a' + k % 26), r;
        int mode = rng() % 50;
        if (put(db.get(), k, v, mode == 0 ? Mode::Flush : mode == 1 ? Mode::Sync : Mode::Async)) continue;  // full
        int res = get(db.get(), k, &r);
        CHECK(res == 1 || (res == 0 && r == v));
      }
    });
  for (int i = 0; i < 50; i++) {
    usleep(10000);
    CHECK(!db->reinitialize());
  }
  stop = true;
  for (auto &t : threads) t.join();
  CHECK(!put(db.get(), 1, "before") && !db->reinitialize() && get(db.get(), 1) == 1);
  CHECK(!put(db.get(), 2, "after") && !db->close());
  db = HashDB::create();
  CHECK(!db->slice(".") && !db->open());
  CHECK(get(db.get(), 1) == 1 && has(db.get(), 2, "after"));
}

// Waiting for writes in the thread pool which was to do them.  Also close() completes outstanding operations.
static void many_sync_callbacks() {
  auto db = HashDB::create();
  db->concurrency_ = 2;
  CHECK(!db->slice(".", SIZE) && !db->open());
  std::atomic<int> done{0}, failed{0};
  for (int i = 0; i < 200; i++)
    CHECK(!db->write(
        i, "value", 5,
        [&](int r) {
          failed += r != 0;
          done++;
        },
        i % 2 ? Mode::Sync : Mode::Flush));
  CHECK(!db->close());
  CHECK(done == 200 && !failed);
}

// A failure to read the header reinitialized the database.
static void header_read_error() {
  CHECK(!put(open_db().get(), 1, "precious", Mode::Flush));
  {
    auto db = HashDB::create();
    CHECK(!db->slice("s0", SIZE));
    int fd = open("s0/hashdb.data", O_WRONLY);  // reads fail, writes would succeed
    CHECK(fd >= 0 && dup2(fd, ((HDB *)db.get())->slice_[0]->fd_) >= 0);
    ::close(fd);
    CHECK(db->open());
    db->close();
  }
  CHECK(has(open_db().get(), 1, "precious"));
}

// Writes were accepted and then lost.
static void read_only() {
  {
    auto db = open_db();
    CHECK(!put(db.get(), 1, "one", Mode::Sync) && !db->close());
  }
  auto db = open_db(0, HashDB::HDB_READ_ONLY);
  for (auto mode : {Mode::Async, Mode::Flush, Mode::Sync}) CHECK(put(db.get(), 2, "two", mode) == -1);
  std::atomic<int> done{0}, failed{0};
  auto callback = [&](int r) {
    failed += r == -1;
    done++;
  };
  CHECK(!db->write(2, "two", 4, callback));
  wait_for(done, 1);
  CHECK(failed == 1 && get(db.get(), 2) == 1);
  Hits hits;
  CHECK(!db->read(1, hits) && hits.size() == 1);
  CHECK(db->remove(hits[0].data) == -1);
  CHECK(!db->remove(hits[0].data, callback));
  wait_for(done, 2);
  CHECK(failed == 2);
  db->free_chunk(hits[0].data);
  CHECK(has(db.get(), 1, "one") && !db->close());
  db = open_db();
  CHECK(has(db.get(), 1, "one") && get(db.get(), 2) == 1);
}

// Data after the first 2TB was lost, and an index of 2GB or more crashed.  The files are sparse.
static void too_large() {
  auto open_size = [](uint64_t size, int data_per_index, bool init) {
    unlink("hashdb.data");
    auto db = HashDB::create();
    db->init_data_per_index_ = data_per_index;
    int r = db->slice(".", size, init);
    CHECK(!init || r);
    if (!r) r = db->open();
    if (!r) CHECK(!put(db.get(), 1, "one", Mode::Sync) && has(db.get(), 1, "one"));
    CHECK(!db->close());
    return r;
  };
  const uint64_t GB = 1ull << 30;
  for (bool init : {false, true}) {
    CHECK(open_size(2049 * GB, 1 << 20, init));
    CHECK(open_size(160 * GB, 512, init));
    CHECK(open_size(2048 * GB, 1, init));
  }
  CHECK(!open_size(2048 * GB, 1 << 20, false));
}

static void overwritten_during_read() { overwritten_during(during_read, ReadBy::One); }
static void overwritten_before_submit() { overwritten_during(before_submit, ReadBy::Many); }
static void overwritten_after_submit() { overwritten_during(after_submit, ReadBy::Many); }
static void overwritten_torn() {
  std::function<void()> during;
  overwritten_during(during, ReadBy::Torn);
}

// slice() creates a file which does not exist.
static void new_file() {
  mkdir("s0", 0700);
  for (const char *path : {"new.db", "s0/new.db"}) {
    for (int i = 0; i < 2; i++) {
      auto db = HashDB::create();
      CHECK(!db->slice(path, 10000000) && !db->open());
      CHECK(i ? has(db.get(), 1, "one") : !put(db.get(), 1, "one", Mode::Flush));
      CHECK(!db->close());
    }
    CHECK(!unlink(path));
  }
}

static void read_many() {
  for (int uring : {4, 1, 0}) {
    for (int i = 0; i < 3; i++) mkdir(("s" + std::to_string(i)).c_str(), 0700);
    auto open_slices = [&] {
      auto db = HashDB::create();
      db->init_data_per_index_ = 1024;
      db->io_uring_threads_ = uring;
      for (int i = 0; i < 3; i++) CHECK(!db->slice(("s" + std::to_string(i)).c_str(), SIZE));
      CHECK(!db->open(HashDB::HDB_CHECK_HASH));
      CHECK(uring || !((HDB *)db.get())->batch_reader_);
      return db;
    };
    auto db = open_slices();
    CHECK(!db->reinitialize());
    auto key = [](uint64_t i) { return (i + 1) * 0x9E3779B97F4A7C15ull; };
    auto value = [](uint64_t i) { return std::string(i % 100 == 7 ? 300000 : i * 37 % 6000, 'a' + i % 26); };
    const int n = 5000;
    std::vector<uint64_t> keys;
    for (int i = 0; i < n; i++) {
      if (i % 5) CHECK(!put(db.get(), key(i), value(i)));  // the others are missing
      if (i % 7 == 1 && i % 5) CHECK(!put(db.get(), key(i), "second"));
      keys.push_back(key(i));
    }
    keys.push_back(key(1));  // the same one again
    for (int pass = 0; pass < 2; pass++) {
      auto results = get_many(db.get(), keys);
      for (int i = 0; i <= n; i++) {
        int k = i < n ? i : 1;
        auto &r = results[i];
        CHECK(r.result == (k % 5 ? 0 : 1));
        if (!(k % 5)) continue;
        CHECK(r.values.size() == (k % 7 == 1 ? 2 : 1));
        CHECK(std::count(r.values.begin(), r.values.end(), value(k)) == 1);
      }
      if (pass) break;
      CHECK(!db->close());  // then again, all from disk
      db = open_slices();
    }
    CHECK(!db->read(std::span<const uint64_t>(), [](size_t, int, Hits) { CHECK(false); }));
    // Reads started by a callback, and close() completes all of them.  From several threads.
    std::atomic<int> done{0};
    auto count = [&](size_t, int r, Hits hits) {
      CHECK(r >= 0);
      for (auto &h : hits) db->free_chunk(h.data);
      done++;
    };
    std::vector<std::thread> threads;
    for (int t = 0; t < 4; t++)
      threads.emplace_back([&] {
        for (int i = 0; i < 100; i++) CHECK(!db->read(std::span(keys).subspan(i, 10), count));
      });
    for (auto &t : threads) t.join();
    if (uring && ((HDB *)db.get())->batch_reader_)
      CHECK(!db->read(std::span(keys).first(1), [&](size_t i, int r, Hits hits) {
        CHECK(!db->read(std::span(keys).first(1000), count));
        count(i, r, hits);
      }));
    else
      CHECK(!db->read(std::span(keys).first(1001), count));
    CHECK(!db->close());
    CHECK(done == 5001);
    CHECK(db->read(keys, count) == -1);
  }
}

static void read_many_errors() {
  auto db = open_db(0, HashDB::HDB_CHECK_HASH);
  CHECK(!put(db.get(), 1, "one", Mode::Flush) && !put(db.get(), 2, "two", Mode::Flush) && !db->close());
  db = open_db(0, HashDB::HDB_CHECK_HASH);
  int fd = ((HDB *)db.get())->slice_[0]->fd_, saved = dup(fd), bad = open("s0/hashdb.data", O_WRONLY);
  CHECK(saved >= 0 && bad >= 0);
  auto check = [&](int one, int two) {
    auto r = get_many(db.get(), {1, 2, 3});
    CHECK(r[0].result == one && r[1].result == two && r[2].result == 1);
  };
  check(0, 0);
  // Only io_uring fails.
  before_submit = [&] { CHECK(dup2(bad, fd) >= 0); };
  after_submit = [&] { CHECK(dup2(saved, fd) >= 0); };
  check(0, 0);
  before_submit = after_submit = nullptr;
  // All reads fail.
  CHECK(dup2(bad, fd) >= 0);
  check(-1, -1);
  CHECK(dup2(saved, fd) >= 0);
  check(0, 0);
  // A bad hash.
  Hits hits;
  CHECK(!db->read(1, hits) && hits.size() == 1);
  Gen *g = ((HDB *)db.get())->slice_[0]->gen_[0].get();
  off_t o = g->data_offset_ + (uint64_t)PTR_TO_DATA(hits[0].data)->offset_ * ATOMIC_WRITE_SIZE;
  char *b = (char *)new_aligned(SAFE_BLOCK_SIZE);
  off_t block = ROUND_DOWN(o, SAFE_BLOCK_SIZE);
  CHECK(pread(fd, b, SAFE_BLOCK_SIZE, block) == SAFE_BLOCK_SIZE);
  b[o - block + ((char *)hits[0].data - (char *)PTR_TO_DATA(hits[0].data))] ^= 1;
  CHECK(pwrite(fd, b, SAFE_BLOCK_SIZE, block) == SAFE_BLOCK_SIZE);
  delete_aligned(b);
  db->free_chunk(hits[0].data);
  check(-1, 0);
  ::close(saved);
  ::close(bad);
  // Without io_uring, here as there are no more file descriptors.
  db = HashDB::create();
  CHECK(!db->slice("s0"));
  rlimit limit;
  CHECK(!getrlimit(RLIMIT_NOFILE, &limit));
  int next = dup(0);
  ::close(next);
  limit.rlim_cur = next;
  CHECK(!setrlimit(RLIMIT_NOFILE, &limit) && !db->open() && !((HDB *)db.get())->batch_reader_);
  check(0, 0);
}

// Reads take only the mutex for part of the index.  With that taken for all of the generation, these must complete.
static void reads_without_lock() {
  auto db = open_db();
  CHECK(!put(db.get(), 1, "disk", Mode::Flush) && !put(db.get(), 2, "buffered"));
  Gen *g = ((HDB *)db.get())->slice_[0]->gen_[0].get();
  std::lock_guard<std::mutex> lock(g->mutex_);
  std::thread([&] {
    CHECK(has(db.get(), 1, "disk") && has(db.get(), 2, "buffered") && get(db.get(), 3) == 1);
    auto r = get_many(db.get(), {1, 2, 3});
    CHECK(r[0].result == 0 && r[1].result == 0 && r[2].result == 1);
    CHECK(r[0].values[0] == "disk" && r[1].values[0] == "buffered");
  }).join();
}

// A key which exists must always be found, once, while others in the same few sectors are written and removed so that the
// entries move from the lookaside to the index, and from the overflow lists to the buckets.
static void never_missed() {
  auto db = HashDB::create();
  db->write_buffer_size_ = 64 << 10;
  db->init_data_per_index_ = 1024;
  CHECK(!db->slice(".", 256 << 20) && !db->open());
  Gen *g = ((HDB *)db.get())->slice_[0]->gen_[0].get();
  const uint64_t SECTORS = 4, PER_BUCKET = 10, SLOTS = 2 * SECTORS * PER_BUCKET, WRITERS = 3, FIRST = g->submitted_;
  std::atomic<uint64_t> live[SLOTS] = {};  // the key which exists for each
  // For the first two buckets of the first sectors, with more than fit in the bucket.
  auto key = [&](uint64_t slot, uint64_t n) {
    uint64_t bucket = slot % SECTORS * BUCKETS_PER_SECTOR + slot / SECTORS % 2;
    return (n * SLOTS + slot + 1) << 48 | bucket;
  };
  auto value = [](uint64_t k) { return std::string(100 + (k >> 48) % 7 * 300, 'a' + ((k >> 48) + k) % 26); };
  std::atomic<int> running{0};
  std::atomic<uint64_t> checked{0}, replaced{0};
  std::vector<std::thread> threads;
  auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(4);
  for (uint64_t t = 0; t < WRITERS; t++) {
    running++;
    threads.emplace_back([&, t] {
      std::mt19937_64 rng(t);
      for (uint64_t i = 0; std::chrono::steady_clock::now() < deadline; i++) {
        if (g->submitted_ - FIRST > g->data_size_ / 4 * 3) break;  // before any are overwritten
        uint64_t slot = rng() % (SLOTS / WRITERS) * WRITERS + t, old = live[slot], k = key(slot, i % 800);
        live[slot] = 0;
        if (old) {
          Hits hits;
          CHECK(!db->read(old, hits) && hits.size() == 1);
          CHECK(!db->remove(hits[0].data, i % 64 ? Mode::Async : Mode::Flush));
          db->free_chunk(hits[0].data);
          CHECK(get(db.get(), old) == 1);
          replaced++;
        }
        // Full only until the removes have been written, unless entries are lost.
        for (int tries = 0; put(db.get(), k, value(k)); tries++) {
          CHECK(tries < 20);
          CHECK(!put(db.get(), rng() | 1 << 16, "", Mode::Flush));
        }
        live[slot] = k;
        CHECK(has(db.get(), k, value(k)));
        // to other sectors, so that buffers are written
        CHECK(!put(db.get(), 1000 + i * WRITERS + t, std::string(8000, 'f')));
      }
      running--;
    });
  }
  auto check = [&](uint64_t slot, uint64_t k, const std::vector<std::string> &values) {
    if (live[slot] != k) return;  // it may have been removed
    CHECK(values.size() == 1 && values[0] == value(k));
    checked++;
  };
  for (int t = 0; t < 4; t++)
    threads.emplace_back([&, t] {
      std::mt19937_64 rng(100 + t);
      while (running) {
        uint64_t slot = rng() % SLOTS, k = live[slot];
        if (!k) continue;
        if (t < 2) {
          Hits hits;
          CHECK(db->read(k, hits) >= 0);
          std::vector<std::string> values;
          for (auto &h : hits) {
            values.emplace_back((char *)h.data, h.len);
            db->free_chunk(h.data);
          }
          check(slot, k, values);
        } else if (t == 2) {
          bool r = ((HDB *)db.get())->slice_[0]->might_exist(k);
          CHECK(r || live[slot] != k);
        } else {
          std::vector<uint64_t> slots, keys;
          for (uint64_t j = 0; j < SLOTS; j++)
            if ((k = live[j])) {
              slots.push_back(j);
              keys.push_back(k);
            }
          auto r = get_many(db.get(), keys);
          for (size_t j = 0; j < keys.size(); j++) check(slots[j], keys[j], r[j].values);
        }
      }
    });
  for (auto &t : threads) t.join();
  CHECK(checked > 100 && replaced > 100);
  CHECK(!db->close());
}

// Reads while many passes are written: recent values must be found, and those being overwritten either whole or not.
static void read_while_wrapping() {
  auto db = HashDB::create();
  db->write_buffer_size_ = 256 << 10;
  db->init_data_per_index_ = 512;
  CHECK(!db->slice(".", 16 << 20) && !db->open());
  Gen *g = ((HDB *)db.get())->slice_[0]->gen_[0].get();
  const uint64_t LEN = 6000, N = g->data_size_ / size_to_length(length_to_size(LEN + 92));  // at most, in a pass
  const uint64_t FIRST_PASS = g->submitted_ / g->data_size_;
  auto key = [](uint64_t i) { return (i + 1) * 0x9E3779B97F4A7C15ull; };
  auto value = [&](uint64_t i) { return std::string(LEN, 'a' + i % 23); };
  std::atomic<uint64_t> next{0};
  std::atomic<bool> stop{false};
  std::atomic<uint64_t> hits{0}, misses{0};
  std::vector<std::thread> threads;
  for (int t = 0; t < 4; t++)
    threads.emplace_back([&, t] {
      std::mt19937_64 rng(t);
      while (!stop) {
        uint64_t n = next, back = rng() % (N + N / 8);
        if (back >= n) continue;
        uint64_t i = n - 1 - back;
        std::string v;
        int r = get(db.get(), key(i), &v);
        CHECK(r == 1 || (!r && v == value(i)));
        CHECK(!r || next - i > N / 2);  // otherwise it has not been overwritten
        (r ? misses : hits)++;
      }
    });
  auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(4);
  auto enough = [&] { return hits && misses && g->submitted_ / g->data_size_ > FIRST_PASS + 2; };
  for (; !enough() || (next < 40 * N && std::chrono::steady_clock::now() < deadline); next++)
    CHECK(!put(db.get(), key(next), value(next)));
  stop = true;
  for (auto &t : threads) t.join();
  CHECK(!db->close());
}

// The entry in the index for a key with one value on disk.
static Index index_entry(Gen *g, uint64_t key) {
  std::vector<DataRead> reads;
  g->begin_read(key, reads);
  CHECK(reads.size() == 1 && reads[0].from_disk);
  delete_aligned(reads[0].buf);
  return reads[0].index;
}

// Write till the position is in the first part of the next pass.
static void next_pass(HashDB *db, uint64_t *key) {
  Gen *g = ((HDB *)db)->slice_[0]->gen_[0].get();
  uint64_t pass = g->submitted_ / g->data_size_;
  while (g->submitted_ / g->data_size_ == pass) CHECK(!put(db, (*key)++, std::string(100000, 'n')));
  CHECK(!put(db, (*key)++, "", Mode::Flush));
  CHECK(g->submitted_ / g->data_size_ == pass + 1 && g->submitted_ % g->data_size_ < g->data_size_ / 4);
}

// Starting a pass removes the entries from two passes before, which would then seem to be from the new one.  Stop it
// before it has done this for a key: a read must not take the entry for a new one.
static void read_while_cleaning() {
  auto db = open_db(1024);
  Gen *g = ((HDB *)db.get())->slice_[0]->gen_[0].get();
  CHECK(!put(db.get(), 1, "old", Mode::Flush));
  Index i = index_entry(g, 1);
  std::unique_lock<std::mutex> shard_lock(g->key_shard(1).mutex);
  uint64_t start = g->committed_;
  std::thread t([&] {
    std::lock_guard<std::mutex> lock(g->mutex_);
    g->set_committed(0, g->committed_write_serial_, 1);  // it has not been overwritten yet
    g->submitted_ = start + 2 * g->data_size_;
    g->set_committed(g->data_size_ / 2, g->committed_write_serial_, 0);
  });
  while (g->submitted_ == start) usleep(100);
  usleep(100000);
  CHECK(!g->begin_disk_read(i, g->committed_).from_disk);
  shard_lock.unlock();
  t.join();
  CHECK(get(db.get(), 1) == 1);
  db.release();  // its state is no longer valid
}

// A read which finds the entry before reinitialize() has removed it, and ends after that.
static void reinitialize_during_read() {
  uint64_t n = 1000;
  auto db = open_db(1024);
  Gen *g = ((HDB *)db.get())->slice_[0]->gen_[0].get();
  for (int phase = 0; phase < 2; phase++) {
    if (phase) next_pass(db.get(), &n);
    CHECK(!put(db.get(), 1, "old", Mode::Flush));
    Index i = index_entry(g, 1);
    CHECK((int)i.phase_ == phase);
    std::unique_lock<std::mutex> shard_lock(g->key_shard(1).mutex);
    std::thread t([&] { CHECK(!db->reinitialize()); });
    usleep(100000);
    DataRead r = g->begin_disk_read(i, g->committed_);
    shard_lock.unlock();
    if (r.from_disk) {
      r.buf = new_aligned(r.bytes);
      g->read_from_disk(r);
      t.join();
      CHECK(!g->finish_read(r));
    } else
      t.join();
    CHECK(get(db.get(), 1) == 1);
  }
  CHECK(!db->close());
}

// After a crash, what was written up to the end of that pass is verified, also if closed and opened since.
static void unverified_after_crash() {
  crash_after([] {
    auto db = open_db(1024);
    CHECK(!put(db.get(), 1, "one", Mode::Flush) && !put(db.get(), 2, "two", Mode::Flush));
    db.release();
  });
  uint64_t n = 1000;
  auto db = open_db(1024);
  Gen *g = ((HDB *)db.get())->slice_[0]->gen_[0].get();
  auto unverified = [&](uint64_t key) { return g->begin_disk_read(index_entry(g, key), g->committed_).unverified; };
  CHECK(!put(db.get(), 3, "three", Mode::Flush));
  CHECK(unverified(1) && unverified(2) && unverified(3));
  // Damage one of the values.
  off_t o = g->data_offset_ + (uint64_t)index_entry(g, 1).offset_ * ATOMIC_WRITE_SIZE;
  int fd = open("s0/hashdb.data", O_RDWR);
  CHECK(fd >= 0 && pwrite(fd, "x", 1, o + sizeof(Data) + sizeof(DataFooter)) == 1);
  CHECK(!fsync(fd) && !posix_fadvise(fd, 0, 0, POSIX_FADV_DONTNEED));
  ::close(fd);
  CHECK(get(db.get(), 1) == 1 && has(db.get(), 2, "two"));
  while (g->submitted_ % g->data_size_ < g->data_size_ / 2) CHECK(!put(db.get(), n++, std::string(100000, 'f')));
  CHECK(!put(db.get(), 5, "five", Mode::Flush));
  next_pass(db.get(), &n);
  CHECK(!put(db.get(), 6, "six", Mode::Flush));
  CHECK(unverified(5) && !unverified(6));
  CHECK(!db->close());
  db = open_db(1024);
  g = ((HDB *)db.get())->slice_[0]->gen_[0].get();
  CHECK(unverified(5) && !unverified(6));
  while (g->submitted_ % g->data_size_ < g->data_size_ / 2) CHECK(!put(db.get(), n++, std::string(100000, 'f')));
  CHECK(!put(db.get(), 7, "seven", Mode::Flush));
  next_pass(db.get(), &n);
  CHECK(!unverified(7));
  CHECK(!db->close());
}

// Find a key without the mutex, calling a function once at one of the steps, and read what was found.
static int get_unlocked(Gen *g, uint64_t key, int at, std::function<void()> f, std::vector<std::string> *values) {
  Hits hits;
  std::vector<DataRead> reads;
  bool done = false;
  g->begin_read(key, reads, [&](int step) {
    if (step != at || done) return;
    done = true;
    f();
  });
  CHECK(done);
  for (auto &r : reads) {
    if (r.from_disk) g->read_from_disk(r);
    CHECK(add_hit(r.from_disk ? g->finish_read(r) : r.data, key, hits));
  }
  for (auto &h : hits) {
    values->emplace_back((char *)h.data, h.len);
    free(PTR_TO_DATA(h.data));
  }
  return reads.size();
}

static uint64_t locked_reads(Gen *g) {
  uint64_t n = 0;
  for (auto &s : g->shard_) {
    std::lock_guard<std::mutex> lock(s.mutex);
    n += s.locked_reads;
  }
  return n;
}

// The index of a sector changes in the middle of a lookup which does not have the mutex.
static void changed_during_lookup() {
  for (int step = 0; step <= 3; step++) {
    auto db = open_db(1024);
    CHECK(!db->reinitialize());  // from the previous step
    Gen *g = ((HDB *)db.get())->slice_[0]->gen_[0].get();
    auto key = [](uint64_t i) { return (i + 1) << 48 | 1; };  // all for the same bucket
    auto remove = [&](uint64_t k) {
      Hits hits;
      CHECK(!db->read(k, hits) && hits.size() == 1);
      CHECK(!db->remove(hits[0].data, Mode::Flush));
      db->free_chunk(hits[0].data);
    };
    std::vector<std::string> v;
    // The last is the head of the overflow list, and is moved to the bucket when one there is removed.
    const uint64_t last = ELEMENTS_PER_BUCKET + 2;
    for (uint64_t i = 0; i <= last; i++) CHECK(!put(db.get(), key(i), std::to_string(i), Mode::Flush));
    uint64_t locked = locked_reads(g);
    CHECK(get_unlocked(g, key(last), step, [] {}, &v) == 1 && v.size() == 1 && locked_reads(g) == locked);
    // The link to it is from an entry which moves to the free list.
    v.clear();
    get_unlocked(g, key(last - 1), step, [&] { remove(key(last)); }, &v);
    CHECK(v.size() == 1 && v[0] == std::to_string(last - 1));
    // It moves to the bucket, and its old place is used by another key.
    v.clear();
    get_unlocked(g, key(last - 1), step, [&] {
      remove(key(0));
      CHECK(!put(db.get(), key(40), "40", Mode::Flush));
    }, &v);
    CHECK(v.size() == 1 && v[0] == std::to_string(last - 1));
    // Its own entry is replaced by one for another key.
    v.clear();
    get_unlocked(g, key(3), step, [&] {
      remove(key(3));
      CHECK(!put(db.get(), key(50), "50", Mode::Flush));
    }, &v);
    CHECK(v.empty() || (v.size() == 1 && v[0] == "3"));
    CHECK(get(db.get(), key(3)) == 1);
    // It is not known yet, so needs the mutex if found.
    v.clear();
    get_unlocked(g, key(60), step, [&] { CHECK(!put(db.get(), key(60), "60")); }, &v);
    CHECK(v.empty() || (v.size() == 1 && v[0] == "60"));
    CHECK(has(db.get(), key(60), "60"));
    CHECK(!db->close());
  }
}

// Passes are started, or the database is cleared, in the middle of a lookup which does not have the mutex.
static void pass_during_lookup() {
  for (int step = 0; step <= 3; step++) {
    auto db = open_db(1024);
    CHECK(!db->reinitialize());  // from the previous step
    Gen *g = ((HDB *)db.get())->slice_[0]->gen_[0].get();
    std::vector<std::string> v;
    uint64_t n = 1000;
    for (int phase = 0; phase < 2; phase++) {
      if (phase) next_pass(db.get(), &n);
      CHECK(!put(db.get(), 1, "cleared", Mode::Flush));
      get_unlocked(g, 1, step, [&] { CHECK(!db->reinitialize()); }, &v);
      CHECK(v.empty());
    }
    CHECK(!put(db.get(), 1, "old", Mode::Flush));
    std::vector<DataRead> reads;
    bool done = false;
    g->begin_read(1, reads, [&](int s) {
      if (s != step || done) return;
      done = true;
      std::lock_guard<std::mutex> lock(g->mutex_);
      uint64_t start = g->committed_;
      g->set_committed(0, g->committed_write_serial_, 1);
      g->submitted_ = start + 2 * g->data_size_;
      g->set_committed(g->data_size_ / 2, g->committed_write_serial_, 0);
    });
    CHECK(done);
    for (auto &r : reads) CHECK(!r.from_disk && !r.data);  // gone, it must not seem to be from the new pass
    ((HDB *)db.get())->crash();  // its state is no longer valid
    db.release();
  }
}

// When the mutex is needed.
static void unlocked_lookups() {
  auto db = open_db(1024);
  Gen *g = ((HDB *)db.get())->slice_[0]->gen_[0].get();
  CHECK(!put(db.get(), 1, "one", Mode::Flush));
  uint64_t locked = locked_reads(g);
  {
    std::lock_guard<std::mutex> lock(g->key_shard(1).mutex);
    std::thread([&] {
      CHECK(has(db.get(), 1, "one") && get(db.get(), 1ull << 48 | 1) == 1);
      CHECK(((HDB *)db.get())->slice_[0]->might_exist(1) && !((HDB *)db.get())->slice_[0]->might_exist(1ull << 48 | 1));
      CHECK(get_many(db.get(), {1})[0].result == 0);
    }).join();
  }
  CHECK(locked_reads(g) == locked);
  auto unlocked = [&](uint64_t key) {
    FoundIndexes found;
    return g->find_unlocked(key, found, [](int) {});
  };
  // Nor when there are entries in the lookaside, for a write or a remove, until these have been written.
  CHECK(unlocked(1) && !put(db.get(), 1ull << 48 | 1, "two") && unlocked(1) && unlocked(1000));
  CHECK(has(db.get(), 1, "one") && has(db.get(), 1ull << 48 | 1, "two"));
  CHECK(!put(db.get(), 1000, "", Mode::Flush) && unlocked(1));
  Hits hits;
  CHECK(!db->read(1, hits) && !db->remove(hits[0].data) && unlocked(1) && get(db.get(), 1) == 1);
  CHECK(!put(db.get(), 1001, "", Mode::Flush) && unlocked(1) && get(db.get(), 1) == 1);
  // If a buffered value is removed then nothing remains.
  hits.clear();
  CHECK(!put(db.get(), 1, "removed") && unlocked(1));
  CHECK(!db->read(1, hits) && !db->remove(hits[0].data) && unlocked(1) && get(db.get(), 1) == 1);
  CHECK(!put(db.get(), 1002, "", Mode::Flush) && unlocked(1) && get(db.get(), 1) == 1);
  CHECK(!put(db.get(), 1, "cleared") && unlocked(1) && !db->reinitialize() && unlocked(1) && get(db.get(), 1) == 1);
  CHECK(!g->lookaside_count_ && locked_reads(g) == locked);
  {
    std::lock_guard<std::mutex> lock(g->mutex_);
    SectorWriter w(g, 0);
    CHECK(!unlocked(1));  // being changed
    // A lookup in a list which has become a loop must end.  This can only be seen before checking the state.
    int first = overflow_element(0, 3), second = overflow_element(0, 4);
    g->set_overflow_present(1, 1);
    g->set_overflow_head(1, 3);
    for (int e : {first, second}) {
      g->set_index(e, Index(0, 0, 1, 0, 0));
      g->set_next(e, e == first ? 4 : 3);
    }
  }
  FoundIndexes found;
  CHECK(g->find_unlocked(1, found, [](int) {}) && found.n <= (int)std::size(found.index));
  db.release();
}

// Read a key while it moves from the lookaside to the index, and while it is removed from there.
static void read_while_committing() {
  auto db = HashDB::create();
  db->write_buffer_size_ = 64 << 10;
  db->init_data_per_index_ = 2048;
  CHECK(!db->slice(".", 64 << 20) && !db->open());
  std::atomic<uint64_t> live{0}, reads{0};
  std::atomic<bool> stop{false};
  std::vector<std::thread> threads;
  for (int t = 0; t < 3; t++)
    threads.emplace_back([&] {
      while (!stop) {
        uint64_t k = live;
        if (!k) continue;
        std::string v;
        int r = get(db.get(), k, &v);
        CHECK(live != k || (!r && v == "value"));
        reads++;
      }
    });
  auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(4);
  uint64_t n = 0;
  auto fill = [&] { CHECK(!put(db.get(), 1ull << 40 | (n += 7919), std::string(60000, 'f'))); };  // a buffer
  for (uint64_t i = 1; std::chrono::steady_clock::now() < deadline || reads < 1000; i++) {
    uint64_t k = i << 32 | i * 0x9E3779B9 % (1 << 30);
    CHECK(!put(db.get(), k, "value"));
    live = k;
    for (int j = 0; j < 4; j++) fill();
    live = 0;
    Hits hits;
    CHECK(!db->read(k, hits) && hits.size() == 1 && !db->remove(hits[0].data));
    db->free_chunk(hits[0].data);
    for (int j = 0; j < 4; j++) {
      CHECK(get(db.get(), k) == 1);
      fill();
    }
  }
  stop = true;
  for (auto &t : threads) t.join();
  CHECK(!db->close());
}

// Lookups without the mutex as fast as possible, while the entries of the sector are changed.  This is for the memory
// ordering, so it is most useful on ARM: x86 does not reorder these.
static void changing_sector() {
  auto db = open_db(1024);
  Gen *g = ((HDB *)db.get())->slice_[0]->gen_[0].get();
  auto key = [](uint64_t i) { return (i + 1) << 48 | 1; };  // all in the same bucket, which is of sector 0
  const uint32_t MOVED = 100, OTHER = 101, IN_PASS = 102;
  std::atomic<bool> stop{false};
  std::atomic<uint64_t> found{0}, changed{0};
  auto find = [&](uint64_t k, FoundIndexes &f) { return g->find_unlocked(k, f, [](int) {}); };
  std::unique_lock<std::mutex> lock(g->mutex_);
  {
    SectorWriter w(g, 0);
    for (int i = 0; i < ELEMENTS_PER_BUCKET - 1; i++) CHECK(!g->insert_key(key(i), 0, 1, i));
    CHECK(!g->insert_key(key(OTHER), 0, 1, OTHER) && !g->insert_key(key(MOVED), 0, 1, MOVED));
  }
  const uint64_t position = g->committed_ & ~1ull;
  g->committed_ = position + 1;
  std::vector<std::thread> threads;
  for (int t = 0; t < 3; t++)
    threads.emplace_back([&, t] {
      FoundIndexes f;
      for (uint64_t n = 0; !stop; n++) {
        if ((n + t) & 1) {
          if (!find(key(MOVED), f)) continue;
          CHECK(f.n == 1 && f.index[0].offset_ == MOVED && f.index[0].size_ == 1);
          found.fetch_add(1, std::memory_order_relaxed);
        } else {  // exists only while the position is even
          if (find(key(IN_PASS), f)) CHECK(!f.n || !(f.committed & 1));
        }
      }
    });
  auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(4);
  std::mt19937_64 rng(1);
  auto pause = [&] {
    for (int n = rng() % 64; n > 0; n--) std::atomic_signal_fence(std::memory_order_seq_cst);
  };
  while (std::chrono::steady_clock::now() < deadline || found < 1000) {
    for (int i = 0; i < 1000; i++) {
      {
        SectorWriter w(g, 0);
        g->delete_key(key(OTHER), 0, 1, OTHER);  // which moves the other from the overflow list to the bucket
      }
      pause();
      {
        SectorWriter w(g, 0);
        CHECK(!g->insert_key(key(OTHER), 0, 1, OTHER));
        g->delete_key(key(MOVED), 0, 1, MOVED);  // and back
        CHECK(!g->insert_key(key(MOVED), 0, 1, MOVED));
      }
      pause();
      g->committed_ = position;
      {
        SectorWriter w(g, 0);
        CHECK(!g->insert_key(key(IN_PASS), 0, 1, IN_PASS));
      }
      pause();
      {
        SectorWriter w(g, 0);
        g->delete_key(key(IN_PASS), 0, 1, IN_PASS);
      }
      g->committed_ = position + 1;
      pause();
      changed += 4;
    }
  }
  stop = true;
  for (auto &t : threads) t.join();
  printf("%llu found, %llu changes\n", (unsigned long long)found, (unsigned long long)changed);
  lock.release();
  db.release();  // its state is not valid
}

// The same for the lookaside: entries move between nodes, which are reused at once for other sectors.
static void changing_lookaside() {
  auto db = open_db(1024);
  Gen *g = ((HDB *)db.get())->slice_[0]->gen_[0].get();
  auto key = [](uint64_t i, uint64_t sector) { return (i + 1) << 48 | sector * BUCKETS_PER_SECTOR; };
  const uint64_t SAME = key(1, 0), OTHER = key(2, 0), SOMETIMES = key(1, 1);
  Data *same = (Data *)g->wbuf_[0].start_, *sometimes = (Data *)(g->wbuf_[0].start_ + 4096);
  for (Data *d : {same, sometimes}) {
    memset((void *)d, 0, sizeof(Data));
    d->magic_ = DATA_MAGIC;
  }
  Index same_index(10, 0, 1, 0, 0), other_index(11, 0, 1, 0, 0), sometimes_index(12, 0, 1, 0, 0);
  std::atomic<bool> stop{false};
  std::atomic<uint64_t> found{0};
  std::unique_lock<std::mutex> lock(g->mutex_);
  auto change = [&](uint64_t k, auto f) {
    SectorWriter w(g, g->key_to_sector(k));
    f();
  };
  change(SAME, [&] { g->insert_lookaside(SAME, &same_index, same); });
  std::vector<std::thread> threads;
  for (int t = 0; t < 3; t++)
    threads.emplace_back([&, t] {
      for (uint64_t n = 0; !stop; n++) {
        FoundIndexes f;
        if ((n + t) & 1) {
          if (!g->find_unlocked(SAME, f, [](int) {})) continue;
          CHECK(f.n == 1 && f.index[0].offset_ == 10 && f.data[0] == same);
          found.fetch_add(1, std::memory_order_relaxed);
        } else if (g->find_unlocked(SOMETIMES, f, [](int) {}))
          CHECK(!f.n || (f.n == 1 && f.index[0].offset_ == 12 && f.data[0] == sometimes));
      }
    });
  auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(4);
  std::mt19937_64 rng(1);
  auto pause = [&] {
    for (int n = rng() % 64; n > 0; n--) std::atomic_signal_fence(std::memory_order_seq_cst);
  };
  while (std::chrono::steady_clock::now() < deadline || found < 1000) {
    for (int i = 0; i < 1000; i++) {
      change(SAME, [&] { g->insert_lookaside(OTHER, &other_index, same); });
      pause();
      change(SAME, [&] {
        CHECK(g->delete_lookaside(SAME, &same_index));
        g->insert_lookaside(SAME, &same_index, same);
      });
      pause();
      change(SAME, [&] { CHECK(g->delete_lookaside(OTHER, &other_index)); });
      change(SOMETIMES, [&] { g->insert_lookaside(SOMETIMES, &sometimes_index, sometimes); });
      pause();
      change(SOMETIMES, [&] { CHECK(g->delete_lookaside(SOMETIMES, &sometimes_index)); });
    }
  }
  stop = true;
  for (auto &t : threads) t.join();
  lock.release();
  db.release();  // its state is not valid
}

// The same for a write buffer: a record is completed, read, removed and then the buffer is reused.
static void changing_buffer() {
  auto db = open_db(1024);
  Gen *g = ((HDB *)db.get())->slice_[0]->gen_[0].get();
  const uint64_t KEY = 1;
  const int WORDS = 40;
  WriteBuffer *b = &g->wbuf_[0];
  Data *d = (Data *)b->start_;
  std::atomic<bool> stop{false};
  std::atomic<uint64_t> found{0};
  std::unique_lock<std::mutex> lock(g->mutex_);
  memset((void *)d, 0, sizeof(Data));
  d->nkeys_ = d->size_ = 1;
  std::vector<std::thread> threads;
  for (int t = 0; t < 3; t++)
    threads.emplace_back([&] {
      while (!stop) {
        FoundIndexes f;
        g->find(KEY, f, [](int) {});
        if (!f.n) continue;
        CHECK(f.n == 1 && f.data[0] == d);
        const volatile uint64_t *v = (const uint64_t *)DATA_TO_PTR(d);
        for (int i = WORDS - 1; i >= 0; i--) CHECK(v[i] == f.index[0].offset_);
        found.fetch_add(1, std::memory_order_relaxed);
      }
    });
  auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(4);
  std::mt19937_64 rng(1);
  auto pause = [&] {
    for (int n = rng() % 256; n > 0; n--) std::atomic_signal_fence(std::memory_order_seq_cst);
  };
  auto fill = [&](uint64_t x) {
    for (int i = 0; i < WORDS; i++) ((volatile uint64_t *)DATA_TO_PTR(d))[i] = x;
  };
  for (uint32_t n = 1; std::chrono::steady_clock::now() < deadline || found < 1000; n++) {
    Index index(n % 1000000, 0, 1, 0, 0);
    __atomic_store_n(&d->magic_, 0, __ATOMIC_RELAXED);  // as add_record()
    b->copying_ = 1;
    {
      SectorWriter w(g, g->key_to_sector(KEY));
      g->insert_lookaside(KEY, &index, d);
    }
    g->complete({b, d, 0}, WORDS * 8, [&](std::span<uint8_t>) {
      fill(index.offset_);
      return WORDS * 8;
    });
    pause();
    {
      SectorWriter w(g, g->key_to_sector(KEY));
      CHECK(g->delete_lookaside(KEY, &index));
    }
    g->wait_for_readers(*b);
    fill(~0ull);
  }
  stop = true;
  for (auto &t : threads) t.join();
  lock.release();
  db.release();  // its state is not valid
}

// Many threads copy values into the same buffers at once.  Each must see its own at once, and all must be valid on disk.
static void concurrent_writers() {
  const uint64_t THREADS = 8, N = 1500;
  auto value = [](uint64_t k) { return std::string((k * 7919) % 20000, 'a' + k % 26) + std::to_string(k); };
  auto open = [] {
    auto db = HashDB::create();
    db->write_buffer_size_ = 64 << 10;
    db->init_data_per_index_ = 1024;
    CHECK(!db->slice(".", 256 << 20) && !db->open(HashDB::HDB_CHECK_HASH));
    return db;
  };
  auto db = open();
  std::vector<std::thread> threads;
  for (uint64_t t = 0; t < THREADS; t++)
    threads.emplace_back([&, t] {
      for (uint64_t i = 0; i < N; i++) {
        uint64_t k = i * THREADS + t + 1, before = k - (i % 50) * THREADS;
        CHECK(!put(db.get(), k, value(k), i % 100 ? Mode::Async : i % 200 ? Mode::Flush : Mode::Sync));
        CHECK(has(db.get(), k, value(k)) && has(db.get(), before, value(before)));
      }
    });
  for (auto &t : threads) t.join();
  for (int reopened = 0; reopened < 2; reopened++) {
    for (uint64_t k = 1; k <= N * THREADS; k++) CHECK(has(db.get(), k, value(k)));
    CHECK(!db->verify() && !db->close());
    if (!reopened) db = open();
  }
}

// While one value is being copied others can be written and read, but the buffer is not written to disk.
static void write_while_copying() {
  auto db = open_db();
  Slice *slice = ((HDB *)db.get())->slice_[0].get();
  // so that there are old records in the same place in both of the buffers
  for (int i = 0; i < 2; i++) CHECK(!put(db.get(), 5, std::string(5000, 'o'), Mode::Flush));
  std::atomic<bool> copying{false}, finish{false}, flushed{false};
  uint64_t slow = 1;
  std::string v(5000, 's');
  std::thread writer([&] {
    CHECK(!db->write(&slow, 1, v.size(), [&](std::span<uint8_t> s) {
      memcpy(s.data(), v.data(), 100);
      copying = true;
      while (!finish) usleep(100);
      memcpy(s.data(), v.data(), v.size());
      return v.size();
    }, Mode::Async));
  });
  while (!copying) usleep(100);
  CHECK(get(db.get(), 1) == 1 && !slice->might_exist(1));  // not yet
  CHECK(!put(db.get(), 2, "other") && has(db.get(), 2, "other"));
  Hits hits;
  CHECK(!db->read(2, hits) && !db->remove(hits[0].data) && get(db.get(), 2) == 1);
  db->free_chunk(hits[0].data);
  std::thread flusher([&] {
    CHECK(!put(db.get(), 3, "flush", Mode::Flush));
    flushed = true;
  });
  while (get(db.get(), 3)) usleep(100);
  usleep(50000);
  CHECK(!flushed);
  CHECK(!put(db.get(), 4, "next buffer") && has(db.get(), 4, "next buffer") && has(db.get(), 3, "flush"));
  finish = true;
  writer.join();
  CHECK(has(db.get(), 1, v));
  flusher.join();
  CHECK(!db->close());
  db = open_db();
  CHECK(has(db.get(), 1, v) && get(db.get(), 2) == 1 && has(db.get(), 3, "flush") && has(db.get(), 4, "next buffer"));
}

// If the function for a value throws, the older ones can still be reached from those which were written meanwhile.
static void chain_after_throw() {
  auto db = HashDB::create();
  db->chain_collisions_ = true;
  CHECK(!db->slice(".", SIZE) && !db->open());
  uint64_t key = 1;
  CHECK(!put(db.get(), 1, "old", Mode::Flush));
  bool caught = false;
  try {
    db->write(&key, 1, 100, [&](std::span<uint8_t>) -> uint64_t {
      CHECK(!put(db.get(), 1, "new"));
      throw 1;
    }, Mode::Async);
  } catch (int) {
    caught = true;
  }
  auto check = [&] {
    Hits hits, older;
    CHECK(caught && !db->read(1, hits) && hits.size() == 1 && !memcmp(hits[0].data, "new", 3));
    CHECK(!db->next(1, hits[0].data, older) && older.size() == 1 && !memcmp(older[0].data, "old", 3));
  };
  check();
  CHECK(!put(db.get(), 2, "", Mode::Flush));
  check();
}

// The older value can be read until the new one is complete.
static void chain_while_copying() {
  auto db = HashDB::create();
  db->chain_collisions_ = true;
  CHECK(!db->slice(".", SIZE) && !db->open());
  CHECK(!put(db.get(), 1, "old", Mode::Flush));
  uint64_t key = 1;
  CHECK(!db->write(&key, 1, 3, [&](std::span<uint8_t> s) {
    CHECK(has(db.get(), 1, "old"));
    memcpy(s.data(), "new", 3);
    return 3;
  }, Mode::Async));
  CHECK(has(db.get(), 1, "new"));
  CHECK(!put(db.get(), 2, "", Mode::Flush) && has(db.get(), 1, "new"));
}

// If the function for the value throws then there is no value, and nothing else is affected.
static void serializer_throws() {
  crash_after([] {
    auto db = open_db();
    CHECK(!put(db.get(), 2, "before", Mode::Flush));
    for (uint64_t len : {0, 100, 5000}) {
      uint64_t keys[] = {1, 2};
      bool caught = false;
      try {
        db->write(keys, 2, len, [](std::span<uint8_t>) -> uint64_t { throw 1; }, Mode::Flush);
      } catch (int) {
        caught = true;
      }
      CHECK(caught && get(db.get(), 1) == 1 && has(db.get(), 2, "before"));
      CHECK(!((HDB *)db.get())->slice_[0]->might_exist(1));
    }
    CHECK(!put(db.get(), 3, "after", Mode::Flush));
    CHECK(get(db.get(), 1) == 1 && has(db.get(), 2, "before") && has(db.get(), 3, "after"));
    CHECK(!((HDB *)db.get())->slice_[0]->gen_[0]->lookaside_count_);
    db.release();
  });
  auto db = open_db(0, HashDB::HDB_CHECK_HASH);
  CHECK(get(db.get(), 1) == 1 && has(db.get(), 2, "before") && has(db.get(), 3, "after"));
}

// Whether the key is in the index, so no longer in the lookaside.
static bool index_has(Gen *g, uint64_t key) {
  FoundIndexes found;
  return g->find_unlocked(key, found, [](int) {}) && found.n && !found.data[0];
}

// Moving a record.  Returns as for Gen::relocate(), or 1 if it is not on disk.
static DataRead read_for_move(Gen *g, uint64_t key) {
  std::vector<DataRead> reads;
  g->begin_read(key, reads);
  CHECK(reads.size() <= 1);
  if (reads.empty()) return {};
  DataRead r = reads[0];
  if (!r.from_disk) {
    if (r.data) delete_aligned(r.data);
    return {};
  }
  g->read_from_disk(r);
  if (!g->finish_read(r)) r.from_disk = false;  // and it was freed
  return r;
}

static int move(Gen *g, uint64_t key) {
  DataRead r = read_for_move(g, key);
  if (!r.from_disk) return 1;
  int res = g->relocate(r);
  delete_aligned(r.buf);
  return res;
}

static Gen *first_gen(HashDB *db) { return ((HDB *)db)->slice_[0]->gen_[0].get(); }

// Write about this many bytes, with other keys.  These have tags which others here do not, and are in other sectors than 5.
static void fill(HashDB *db, uint64_t bytes, uint64_t *n) {
  std::string v(60000, 'f');
  Gen *g = first_gen(db);
  for (uint64_t i = 0; i < bytes; i += v.size()) {
    uint64_t key;
    do {
      ++*n;
      key = (0x8000 + *n % 0x7000) << 48 | (1000000 + *n);
    } while (g->key_to_sector(key) == g->key_to_sector(5));
    CHECK(!put(db, key, v));
  }
}

static void move_record() {
  auto db = open_db();
  Gen *g = first_gen(db.get());
  uint64_t keys[] = {7, 8, 9}, n = 0;
  std::string v(5000, 'v');
  auto check = [&] {
    for (uint64_t k : keys) CHECK(has(db.get(), k, v));
    Hits hits, older;
    std::vector<uint64_t> found;
    CHECK(!db->read(8, hits) && hits.size() == 1 && !db->get_keys(hits[0].data, found));
    CHECK(found == std::vector<uint64_t>({7, 8, 9}));
    CHECK(!db->next(8, hits[0].data, older) && older.empty());
    db->free_chunk(hits[0].data);
  };
  CHECK(!db->write(keys, 3, v.data(), v.size()));
  CHECK(move(g, 7) == 1);  // in the buffer
  CHECK(!put(db.get(), 1, "", Mode::Flush));
  for (int i = 0; i < 12; i++) {  // 3 passes
    CHECK(!put(db.get(), 1, "", Mode::Flush));
    uint32_t before = index_entry(g, 7).offset_;
    CHECK(!move(g, keys[i % 3]));
    check();
    CHECK(move(g, 7) == 1);
    if (i % 2) CHECK(!put(db.get(), 1, "", Mode::Flush));
    fill(db.get(), SIZE / 4, &n);
    check();
    CHECK(!put(db.get(), 1, "", Mode::Flush) && index_entry(g, 7).offset_ != before);
    if (i % 4 == 3) {
      CHECK(!db->close());
      db = open_db();
      g = first_gen(db.get());
      check();
    }
  }
  CHECK(!put(db.get(), 1, "", Mode::Flush) && !g->lookaside_count_ && g->pending_inserts_.empty());
  // With only the log and data to recover from.
  CHECK(!db->close());
  crash_after([&] {
    auto db = open_db();
    CHECK(!move(first_gen(db.get()), 7) && !put(db.get(), 2, "", Mode::Flush));
    db.release();
  });
  db = open_db();
  check();
  CHECK(!db->close());
  // A corrupt record is not moved, as the copy would be valid.
  db = open_db();
  CHECK(!put(db.get(), 50, v, Mode::Flush));
  g = first_gen(db.get());
  DataRead r = read_for_move(g, 50);
  CHECK(r.from_disk);
  ((char *)r.buf)[3000] ^= 1;
  CHECK(g->relocate(r) == -1);
  ((char *)r.buf)[3000] ^= 1;
  CHECK(!g->relocate(r) && g->relocate(r) == 1);  // only once
  CHECK(!db->reinitialize() && g->relocate(r) == 1 && get(db.get(), 50) == 1);
  delete_aligned(r.buf);
}

// Recover moves from the log, which is small so that parts of it are written.
static void move_in_log() {
  auto open_small = [] {
    auto db = HashDB::create();
    db->init_data_per_index_ = 32768;
    CHECK(!db->slice(".", 64 << 20) && !db->open());
    return db;
  };
  for (int n = 40; n < 800; n += 60) {
    auto db = open_small();
    CHECK(!db->reinitialize() && !put(db.get(), 1, "value", Mode::Flush) && !put(db.get(), 2, "removed", Mode::Flush));
    CHECK(!put(db.get(), 4, "old", Mode::Flush));
    CHECK(!db->close());
    crash_after([&] {
      auto db = open_small();
      Gen *g = first_gen(db.get());
      CHECK(!db->replace(4, "new", 3) && !db->replace(5, "a", 1) && !db->replace(5, "b", 1));
      CHECK(!move(g, 1) && !move(g, 2) && !put(db.get(), 9, "", Mode::Flush) && !move(g, 1) && !put(db.get(), 3, ""));
      for (int i = 0; i < n; i++) {
        Hits hits;
        CHECK(!db->read(i ? 3 : 2, hits));
        for (auto &h : hits) CHECK(!db->remove(h.data));
        for (auto &h : hits) db->free_chunk(h.data);
        if (i) CHECK(!put(db.get(), 3, ""));
      }
      CHECK(!put(db.get(), 9, "", Mode::Flush));
      db.release();
    });
    db = open_small();
    CHECK(has(db.get(), 1, "value") && get(db.get(), 2) == 1 && get(db.get(), 3) == 0);
    CHECK(has(db.get(), 4, "new") && has(db.get(), 5, "b"));
    CHECK(!db->close());
  }
}

// Recovery uses the log for the header on disk and then the current one, so that only the data since the last log record is
// read.  With large values that is because the log is also written when its buffer is not full.
enum class LogDamage { None, LastOfPrevious, FirstOfCurrent };

static void recover_logs(size_t len, HashDB::Retention mode, LogDamage damage) {
  const uint64_t INTERVAL = 2 << 20;
  auto open_logs = [&] {
    auto db = HashDB::create();
    db->init_data_per_index_ = 512;  // so that the index has several parts
    db->log_interval_ = INTERVAL;
    db->retention_ = mode;
    CHECK(!db->slice(".", SIZE) && !db->open());
    return db;
  };
  auto value = [&](uint64_t i) { return std::to_string(i) + std::string(len + i % 7 * 100, 'a' + i % 26); };
  auto key = [](uint64_t i) { return (i + 1) * 0x9E3779B97F4A7C15ull; };
  struct Shared {
    uint64_t keys, behind;
  } *shared = (Shared *)mmap(nullptr, sizeof(Shared), PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0);
  uint64_t first = 0;
  uint64_t log_offset[2], data_offset, data_size;
  {
    auto db = open_logs();
    CHECK(!db->reinitialize());
    Gen *g = first_gen(db.get());
    for (int i = 0; i < 2; i++) log_offset[i] = g->log_offset_[i];
    data_offset = g->data_offset_, data_size = g->data_size_;
    CHECK(!db->close());
  }
  // Each starts from what the one before it recovered, with what is left in the logs from then.
  for (double part : {0.28, 0.45, 0.1, 0.33, 0.7}) {
    crash_after([&] {
      auto db = open_logs();
      Gen *g = first_gen(db.get());
      const uint64_t end = g->submitted_ + data_size * part;
      uint64_t i = first;
      for (; g->submitted_ < end; i++) {
        CHECK(!put(db.get(), key(i), value(i)));
        {  // otherwise with a slow disk it could be far behind
          std::unique_lock<std::mutex> lock(g->mutex_);
          g->write_condition_.wait(lock, [&] { return !g->log_writing_; });
        }
        if (i > first && i % 10 == 3) {
          Hits hits;
          CHECK(!db->read(key(i - 1), hits) && hits.size() == 1 && !db->remove(hits[0].data));
          db->free_chunk(hits[0].data);
        }
      }
      CHECK(!put(db.get(), key(i), value(i), Mode::Flush));
      std::lock_guard<std::mutex> lock(g->mutex_);
      shared->keys = i + 1;
      shared->behind = g->submitted_ - g->disk_total_;
      _exit(0);
    });
    CHECK(shared->behind >= data_size * std::min(part, 0.25) * 0.9);
    bool damaged = false;
    if (damage != LogDamage::None) {
      int fd = open("hashdb.data", O_RDWR);
      CHECK(fd >= 0);
      std::vector<char> b(SAFE_BLOCK_SIZE);
      CHECK(syscall(SYS_pread64, fd, b.data(), b.size(), 0) == (ssize_t)b.size());
      const Header h = *(Header *)b.data();
      const int log = damage == LogDamage::LastOfPrevious ? h.index_serial_ & 1 : !(h.index_serial_ & 1);
      off_t record = -1;
      LogHeader l;
      for (off_t o = log_offset[log];; o += l.size_) {
        CHECK(syscall(SYS_pread64, fd, &l, sizeof(l), o) == sizeof(l));
        if (l.magic_ != LOG_MAGIC || !l.size_ || l.last_write_serial_ < h.write_serial_) break;
        if (damage == LogDamage::LastOfPrevious && l.last_write_serial_ != h.write_serial_) break;
        record = o;
        if (damage == LogDamage::FirstOfCurrent) break;
      }
      if (record >= 0) {
        l.hash_[0]++;
        CHECK(syscall(SYS_pwrite64, fd, &l, sizeof(l), record) == sizeof(l));
        damaged = true;
      }
      ::close(fd);
      if (part == 0.28 || part == 0.45) CHECK(damaged);
    }
    bytes_read = 0;
    count_reads_from = data_offset;
    auto db = open_logs();
    count_reads_from = -1;
    const uint64_t read = bytes_read;
    // Up to an interval in each of the closed and current buffers, those being written, and the read after the end.
    if (!damaged) CHECK(read <= 2 * INTERVAL + 6 * db->write_buffer_size_);
    // Recent enough not to have been overwritten.
    const uint64_t n = shared->keys, recent = data_size / 2 / ROUND_TO(len + 1500, 512);
    for (uint64_t i = std::max(first, n > recent ? n - recent : 0); i < n; i++)
      if (i + 2 < n && (i + 1) % 10 == 3) {
        CHECK(get(db.get(), key(i)) == 1);  // removed
      } else {
        CHECK(has(db.get(), key(i), value(i)));
      }
    first = n;
    CHECK(!db->close());
  }
  munmap(shared, sizeof(Shared));
}

static void recover_both_logs() {
  recover_logs(3000, HashDB::Retention::Fifo, LogDamage::None);
  unlink("hashdb.data");
  recover_logs(3000, HashDB::Retention::Cache, LogDamage::None);
}

static void recover_large_values() { recover_logs(60000, HashDB::Retention::Fifo, LogDamage::None); }

// If a record of the log is lost then those after it, including in the other log, can not be used.
static void recover_damaged_log() {
  recover_logs(3000, HashDB::Retention::Fifo, LogDamage::LastOfPrevious);
  unlink("hashdb.data");
  recover_logs(3000, HashDB::Retention::Fifo, LogDamage::FirstOfCurrent);
}

// The log buffers are written in order.  Here the next one is full before the one which was closed could be written, as that
// also has entries for data in the write buffer after the one which was then written.
static void recover_closed_log() {
  static const uint64_t KEYS = 4000;
  static const int NEXT = 20;
  auto open_small = [] {
    auto db = HashDB::create();
    db->init_data_per_index_ = 256;
    db->write_buffer_size_ = 64 << 10;
    db->retention_ = HashDB::Retention::Cache;  // write() replaces
    CHECK(!db->slice(".", 64 << 20) && !db->open());
    return db;
  };
  auto key = [](uint64_t i) { return (i + 1) * 0x9E3779B97F4A7C15ull; };
  crash_after([&] {
    auto db = open_small();
    Gen *g = first_gen(db.get());
    for (uint64_t i = 0; i < KEYS; i++) CHECK(!put(db.get(), key(i), "single"));
    CHECK(!put(db.get(), key(KEYS), "", Mode::Flush));
    hold_offset = g->index_offset_;
    std::atomic<bool> stop{false};
    std::thread filler([&] {
      for (uint64_t i = 1; !stop; i++) CHECK(!put(db.get(), key(KEYS + i), std::string(3000, 'f')));
    });
    // It writes part of the index before the data, without the lock, so meanwhile the next buffer can be used.
    while (!held) usleep(100);
    stop = true;
    db->write_adds_ = true;  // to replace it may wait for the index
    for (int i = 0; i < NEXT; i++) CHECK(!put(db.get(), key(100000 + i), "in the closed one"));
    db->write_adds_ = false;
    db->log_interval_ = 1;
    hold_offset = -1;
    filler.join();
    db->log_interval_ = 1 << 30;
    {
      std::lock_guard<std::mutex> lock(g->mutex_);
      CHECK(g->closed_log_ >= 0 && g->lbuf_[g->closed_log_].committed_write_serial_ > g->submitted_serial_);
    }
    // Each has an entry for every old record, so more in the log than in the data.
    for (uint64_t i = 0; i < KEYS; i += 100) {
      std::vector<uint64_t> keys;
      for (uint64_t k = i; k < i + 100; k++) keys.push_back(key(k));
      CHECK(!db->write(keys.data(), keys.size(), "together", 8));
    }
    CHECK(!put(db.get(), key(KEYS), "", Mode::Flush));
    std::unique_lock<std::mutex> lock(g->mutex_);
    g->write_condition_.wait(lock, [&] { return !g->log_writing_; });
    _exit(0);
  });
  auto db = open_small();
  for (int i = 0; i < NEXT; i++) CHECK(has(db.get(), key(100000 + i), "in the closed one"));
  for (uint64_t i = 0; i < KEYS; i++) CHECK(has(db.get(), key(i), "together"));
}

// Until the copy is complete reads find the old record, and remove() waits for it.
static void move_while_copying() {
  auto db = open_db();
  Gen *g = first_gen(db.get());
  std::string v(5000, 'v');
  // The number found with the mutex, and whether it is the old one.
  auto locked = [&](uint64_t key) {
    FoundIndexes found;
    std::lock_guard<std::mutex> lock(g->key_shard(key).mutex);
    g->find_locked(key, found);
    g->pin(found);
    g->drop_incomplete(found);
    return std::make_pair(found.n, found.n && !found.data[0]);
  };
  for (uint64_t key : {10, 11}) {
    CHECK(!put(db.get(), key, v, Mode::Flush));
    DataRead r = read_for_move(g, key);
    CHECK(r.from_disk);
    Hits handle;
    CHECK(!db->read(key, handle));
    Reservation res;
    {
      std::lock_guard<std::mutex> lock(g->mutex_);
      CHECK(!g->reserve_move(r, &res));
    }
    CHECK(has(db.get(), key, v) && move(g, key) == 1 && locked(key) == std::make_pair(1, true));
    if (key == 11) {  // without a remove
      g->complete_move(r, res);
      CHECK(has(db.get(), key, v) && locked(key) == std::make_pair(1, false));
      CHECK(!db->remove(handle[0].data) && get(db.get(), key) == 1 && !locked(key).first);
      delete_aligned(r.buf);
      db->free_chunk(handle[0].data);
      break;
    }
    std::atomic<bool> removed{false};
    std::thread t([&] {
      CHECK(!db->remove(handle[0].data));
      removed = true;
    });
    usleep(50000);
    CHECK(!removed && has(db.get(), key, v));
    g->complete_move(r, res);
    t.join();
    CHECK(get(db.get(), key) == 1);
    CHECK(!put(db.get(), 1, "", Mode::Flush) && get(db.get(), key) == 1);
    delete_aligned(r.buf);
    db->free_chunk(handle[0].data);
  }
  CHECK(!db->close());
  db = open_db();
  CHECK(get(db.get(), 10) == 1 && get(db.get(), 11) == 1);
}

// Remove a record with what was read before it was moved.
static void remove_moved() {
  for (int state = 0; state < 6; state++) {
    auto db = open_db();
    Gen *g = first_gen(db.get());
    CHECK(!db->reinitialize());
    uint64_t keys[] = {1, 2};
    std::string v(3000, 'v');
    CHECK(!db->write(keys, 2, v.data(), v.size(), Mode::Flush));
    Hits old;
    CHECK(!db->read(2, old));
    auto move_all = [&](Mode mode) { CHECK(!move(g, 1) && !put(db.get(), 9, "", mode)); };
    if (state == 0) move_all(Mode::Async);  // in the buffer
    if (state >= 1) move_all(Mode::Flush);  // on disk
    if (state == 2) move_all(Mode::Async);  // twice
    if (state == 3) {                       // with others which have not moved, one with the same value
      CHECK(!put(db.get(), 1, v) && !put(db.get(), 2, "other", Mode::Flush));
    }
    if (state == 4) {  // already removed
      Hits now;
      CHECK(!db->read(1, now) && !db->remove(now[0].data));
      db->free_chunk(now[0].data);
      CHECK(get(db.get(), 1) == 1);
    }
    auto check = [&] {
      if (state == 3)
        CHECK(has(db.get(), 1, v) && has(db.get(), 2, "other"));
      else
        CHECK(get(db.get(), 1) == 1 && get(db.get(), 2) == 1);
    };
    std::atomic<int> done{0};
    if (state == 5) {
      CHECK(!db->remove(old[0].data, [&](int r) { done += r ? 100 : 1; }, Mode::Flush));
      wait_for(done, 1);
    } else
      CHECK(!db->remove(old[0].data, Mode::Flush));
    check();
    CHECK(!db->remove(old[0].data));  // again
    check();
    db->free_chunk(old[0].data);
    CHECK(!put(db.get(), 9, "", Mode::Flush));
    check();
    CHECK(!g->lookaside_count_ && g->pending_inserts_.empty());
    CHECK(!db->close());
    db = open_db();
    check();
  }
}

// There may be no other entry in the index for the copy.
static void move_in_full_sector() {
  auto db = open_db();
  Gen *g = first_gen(db.get());
  std::vector<uint64_t> keys;
  for (uint64_t i = 1; !no_space(g, i << 48 | 5); i++) {
    CHECK(!put(db.get(), i << 48 | 5, std::to_string(i)));
    keys.push_back(i << 48 | 5);
  }
  CHECK(keys.size() > 8 && !put(db.get(), 1000, "", Mode::Flush));
  uint64_t n = 0;
  auto check = [&] {
    for (uint64_t k : keys) CHECK(has(db.get(), k, std::to_string(k >> 48)));
  };
  for (int i = 0; i < 6; i++) {
    for (uint64_t k : keys) CHECK(!move(g, k));
    check();
    CHECK(no_space(g, 100ull << 48 | 5));
    fill(db.get(), SIZE / 3, &n);
    CHECK(!put(db.get(), 1000 + i, "", Mode::Flush));
    check();
  }
  CHECK(!db->close());
  crash_after([&] {
    auto db = open_db();
    for (uint64_t k : keys) CHECK(!move(first_gen(db.get()), k));
    CHECK(!put(db.get(), 2000, "", Mode::Flush));
    db.release();
  });
  db = open_db();
  check();
}

// The old record is overwritten while it is being read, but the value was moved so must be found.
static void move_while_reading() {
  for (int uring : {-1, 4}) {
    auto db = HashDB::create();
    if (uring >= 0) db->io_uring_threads_ = uring;
    CHECK(!db->slice(".", SIZE) && !db->open() && !db->reinitialize());
    if (uring >= 0 && !((HDB *)db.get())->batch_reader_) continue;
    Gen *g = first_gen(db.get());
    std::string v(20000, 'v');
    uint64_t n = 0;
    CHECK(!put(db.get(), 1, v, Mode::Flush));
    fill(db.get(), SIZE / 2, &n);
    int calls = 0;
    std::function<void()> f = [&] {
      CHECK(!move(g, 1));
      uint64_t old = g->submitted_;
      fill(db.get(), SIZE * 2 / 3, &n);
      CHECK(g->submitted_ > old + SIZE / 2);
      calls++;
    };
    if (uring < 0) {
      during_read = f;
      CHECK(has(db.get(), 1, v));
    } else {
      before_submit = f;
      auto results = get_many(db.get(), {1});
      CHECK(results[0].result == 0 && results[0].values.size() == 1 && results[0].values[0] == v);
    }
    CHECK(calls == 1);
  }
}

// Reads always find exactly one, while records are moved, removed with old handles and overwritten.
static void move_concurrently() {
  auto db = HashDB::create();
  db->write_buffer_size_ = 256 << 10;
  db->init_data_per_index_ = 1024;
  CHECK(!db->slice(".", 24 << 20) && !db->open());
  Gen *g = first_gen(db.get());
  const int KEYS = 60, REMOVED = 6;  // the first are also removed
  auto value = [](uint64_t k) { return std::string(200 + k * 97 % 9000, 'a' + k % 26); };
  for (uint64_t k = 0; k < KEYS; k++) CHECK(!put(db.get(), k, value(k), Mode::Flush));
  std::atomic<bool> stop{false};
  std::atomic<uint64_t> reads{0}, moves{0}, removes{0};
  std::vector<std::thread> threads;
  for (int t = 0; t < 3; t++)
    threads.emplace_back([&, t] {
      std::mt19937_64 rng(t);
      while (!stop) {
        uint64_t k = rng() % KEYS;
        std::string v;
        int r = get(db.get(), k, &v);
        CHECK(r == 0 || (k < REMOVED && r == 1));
        if (!r) CHECK(v == value(k));
        reads++;
      }
    });
  for (int t = 0; t < 2; t++)
    threads.emplace_back([&, t] {
      std::mt19937_64 rng(100 + t);
      while (!stop) {
        int r = move(g, rng() % KEYS);
        CHECK(r >= 0);
        moves += !r;
        usleep(100);  // else there is little else written
      }
    });
  threads.emplace_back([&] {
    std::mt19937_64 rng(200);
    while (!stop) {
      uint64_t k = rng() % REMOVED;
      Hits hits;
      CHECK(!db->read(k, hits) && hits.size() == 1);
      usleep(rng() % 3000);
      CHECK(!db->remove(hits[0].data, rng() % 20 ? Mode::Async : Mode::Flush));
      db->free_chunk(hits[0].data);
      CHECK(get(db.get(), k) == 1 && !put(db.get(), k, value(k)));
      removes++;
    }
  });
  uint64_t n = 0, start = g->submitted_;
  for (int i = 0; i < 40; i++) {  // 5 passes
    CHECK(!put(db.get(), 999, "", Mode::Flush));
    for (uint64_t k = 0; k < KEYS; k++) move(g, k);
    fill(db.get(), 3 << 20, &n);
  }
  CHECK(g->submitted_ > start + 4 * g->data_size_);
  stop = true;
  for (auto &t : threads) t.join();
  printf("%lu reads, %lu moves, %lu removes\n", reads.load(), moves.load(), removes.load());
  CHECK(!db->close());
  db = HashDB::create();
  db->write_buffer_size_ = 256 << 10;
  CHECK(!db->slice(".") && !db->open());
  for (uint64_t k = 0; k < KEYS; k++) CHECK(has(db.get(), k, value(k)));
}

// Durable values are moved, and then the power fails.  Exactly one of each must be found.
static void move_crash() {
  real_sync = false;
  const int KEYS = 40;
  auto value = [](uint64_t k) { return std::string(100 + k * 997 % 20000, 'a' + k % 26); };
  auto open_small = [] {
    auto db = HashDB::create();
    db->init_data_per_index_ = 512;
    CHECK(!db->slice(".", 64 << 20) && !db->open());
    return db;
  };
  int crashed = 0;
  for (lose = 0; lose <= 2; lose++)
    for (int writes = 1; writes < 20; writes += 1 + writes / 8) {
      auto db = open_small();
      CHECK(!db->reinitialize());
      for (uint64_t k = 0; k < KEYS; k++) CHECK(!put(db.get(), k, value(k), Mode::Flush));
      off_t data_offset = first_gen(db.get())->data_offset_;
      CHECK(!db->close());
      fflush(stdout);
      pid_t pid = fork();
      if (!pid) {
        alarm(TIMEOUT);
        auto db = open_small();
        if (lose == 2 && writes % 2) lose_from = data_offset;  // none of the index
        writes_left = writes;
        uint64_t n = 0;
        for (int i = 0; i < 30; i++) {
          for (uint64_t k = i % 4; k < KEYS; k += 4) CHECK(move(first_gen(db.get()), k) >= 0);
          fill(db.get(), 1 << 20, &n);
          if (i % 5 == writes % 7) CHECK(!put(db.get(), 999, "", Mode::Flush));
        }
        _exit(3);
      }
      int status = -1;
      CHECK(waitpid(pid, &status, 0) == pid && WIFEXITED(status));
      CHECK(WEXITSTATUS(status) == 0 || WEXITSTATUS(status) == 3);
      crashed += !WEXITSTATUS(status);
      db = open_small();
      for (uint64_t k = 0; k < KEYS; k++) CHECK(has(db.get(), k, value(k)));
      CHECK(!db->close());
    }
  lose = 0;
  CHECK(crashed > 20);
}

static void replace() {
  for (int slices : {1, 3})
    for (Mode mode : {Mode::Async, Mode::Flush, Mode::Sync}) {
      auto db = open_db(0, 0, slices);
      CHECK(!db->reinitialize());
      auto set = [&](uint64_t k, const std::string &v) { return db->replace(k, v.data(), v.size(), mode); };
      std::string big(6000, 'b');
      CHECK(!set(1, "first") && has(db.get(), 1, "first"));
      CHECK(!set(1, "second") && has(db.get(), 1, "second"));
      CHECK(!put(db.get(), 100, "", Mode::Flush) && has(db.get(), 1, "second"));
      CHECK(!set(1, big) && has(db.get(), 1, big));
      // several values, in each of the slices
      for (int i = 0; i < 7; i++) CHECK(!put(db.get(), 2, std::to_string(i), i % 2 ? Mode::Async : Mode::Flush));
      Hits hits, older;
      CHECK(!db->read(2, hits) && hits.size() == 7);
      for (auto &h : hits) db->free_chunk(h.data);
      CHECK(!set(2, "only") && has(db.get(), 2, "only"));
      // a record keeps its other keys
      uint64_t keys[] = {3, 4, 5}, two[] = {4, 6}, across[] = {2, 5, 7};
      CHECK(!db->write(keys, 3, big.data(), big.size(), mode));
      CHECK(!set(3, "3") && has(db.get(), 3, "3") && has(db.get(), 4, big) && has(db.get(), 5, big));
      CHECK(!db->replace(two, 2, "two", 3, mode));
      CHECK(has(db.get(), 3, "3") && has(db.get(), 4, "two") && has(db.get(), 5, big) && has(db.get(), 6, "two"));
      CHECK(!db->replace(across, 3, "across", 6, mode));  // which may have been in different slices
      hits.clear();
      CHECK(!db->read(5, hits) && hits.size() == 1 && !db->next(5, hits[0].data, older) && older.empty());
      // remove() of all, and of what was replaced
      Hits first;
      CHECK(!set(8, "old") && !db->read(8, first) && !set(8, "new"));
      CHECK(!db->remove(first[0].data) && has(db.get(), 8, "new"));
      CHECK(!put(db.get(), 9, "gone") && !set(9, "gone too"));
      Hits gone;
      CHECK(!db->read(9, gone) && !db->remove(gone[0].data, mode) && get(db.get(), 9) == 1);
      CHECK(!set(10, "back") && !db->remove(hits[0].data) && get(db.get(), 2) == 1 && get(db.get(), 7) == 1);
      for (auto &h : {hits[0], first[0], gone[0]}) db->free_chunk(h.data);
      auto check = [&] {
        CHECK(has(db.get(), 1, big) && has(db.get(), 3, "3") && has(db.get(), 4, "two") && has(db.get(), 6, "two"));
        for (int k : {2, 5, 7, 9}) CHECK(get(db.get(), k) == 1);
        CHECK(has(db.get(), 8, "new") && has(db.get(), 10, "back"));
      };
      check();
      for (int i = 0; i < slices; i++) CHECK(!put(db.get(), 200 + i, "", Mode::Flush));
      check();
      for (int i = 0; i < slices; i++) {
        Gen *g = ((HDB *)db.get())->slice_[i]->gen_[0].get();
        CHECK(!g->lookaside_count_ && g->pending_inserts_.empty());
      }
      CHECK(!db->close());
      db = open_db(0, 0, slices);
      check();
    }
}

static void replace_errors() {
  auto db = open_db();
  auto set = [&](uint64_t k, const std::string &v) { return db->replace(k, v.data(), v.size()); };
  CHECK(!set(1, "old"));
  uint64_t key = 1;
  bool caught = false;
  try {
    db->replace(&key, 1, 100, [](std::span<uint8_t>) -> uint64_t { throw 1; }, Mode::Flush);
  } catch (int) {
    caught = true;
  }
  CHECK(caught && has(db.get(), 1, "old"));
  CHECK(set(1, std::string(db->write_buffer_size_, 'x')) == -1 && has(db.get(), 1, "old"));
  CHECK(db->replace(&key, 1, 1ull << 40, [](std::span<uint8_t>) -> uint64_t { return 0; }) == -1);
  CHECK(!db->replace(&key, 1, 100, [](std::span<uint8_t> s) -> uint64_t { return s[0] = 'n', 1; }));
  CHECK(has(db.get(), 1, "n") && !set(1, "") && has(db.get(), 1, ""));
  std::atomic<int> done{0};
  auto callback = [&](int r) { done += r ? 100 : 1; };
  CHECK(!db->replace(1, "a", 1, callback, Mode::Flush));
  wait_for(done, 1);
  CHECK(has(db.get(), 1, "a") && !db->replace(&key, 1, "b", 1, callback));
  wait_for(done, 2);
  CHECK(has(db.get(), 1, "b"));
  // Another key with the same bucket and tag, on disk and in the buffer.
  const uint64_t other = 1ull << 40 | 1;
  CHECK(!set(other, "other") && has(db.get(), 1, "b") && has(db.get(), other, "other"));
  for (int i = 0; i < 3; i++) {
    CHECK(!put(db.get(), 50, "", Mode::Flush) && !set(1, std::to_string(i)));
    CHECK(has(db.get(), 1, std::to_string(i)) && has(db.get(), other, "other"));
  }
  // Many keys, so that these are not all in the first block.
  std::vector<uint64_t> keys;
  for (int i = 0; i < 2000; i++) keys.push_back((i + 1) * 0x9E3779B97F4A7C15ull);
  CHECK(!db->write(keys.data(), keys.size(), "many", 4, Mode::Flush));
  CHECK(!set(keys[1500], "one") && has(db.get(), keys[1500], "one") && has(db.get(), keys[1501], "many"));
  CHECK(!db->replace(keys.data(), keys.size(), "all", 3, Mode::Flush));
  for (uint64_t k : keys) CHECK(has(db.get(), k, "all"));
  // A full sector.
  std::vector<uint64_t> full;
  for (uint64_t i = 1; !no_space(first_gen(db.get()), i << 48 | 5); i++) {
    CHECK(!put(db.get(), i << 48 | 5, ""));
    full.push_back(i << 48 | 5);
  }
  for (int i = 0; i < 40; i++) {
    for (uint64_t k : full) CHECK(!set(k, std::to_string(i)) && has(db.get(), k, std::to_string(i)));
    CHECK(no_space(first_gen(db.get()), 1000ull << 48 | 5));
    if (i % 8 == 0) CHECK(!put(db.get(), 50, "", Mode::Flush));
  }
  CHECK(!db->close());
  db = open_db(0, HashDB::HDB_READ_ONLY);
  for (uint64_t k : full) CHECK(has(db.get(), k, "39"));
  CHECK(set(1, "x") == -1 && has(db.get(), 1, "2"));
  db = HashDB::create();
  db->chain_collisions_ = true;
  CHECK(!db->slice("c.data", SIZE) && !db->open() && set(1, "x") == -1);
}

// The entries in a full sector: how many there are must be right before the values are in the index.
static void replace_in_full_sector() {
  auto db = open_db();
  auto key = [](uint64_t i) { return (i + 1) << 48 | 5; };
  auto set = [&](uint64_t i, const std::string &v) { return db->replace(key(i), v.data(), v.size()); };
  auto flush = [&] { CHECK(!put(db.get(), 1000, "", Mode::Flush)); };
  auto remove = [&](uint64_t i) {
    Hits hits;
    CHECK(!db->read(key(i), hits) && hits.size() == 1 && !db->remove(hits[0].data));
    db->free_chunk(hits[0].data);
  };
  uint64_t n = 0;
  Gen *g = first_gen(db.get());
  while (!no_space(g, key(n))) CHECK(!put(db.get(), key(n++), "old"));
  CHECK(n > 8);
  flush();
  // One which is new uses an entry, and one which replaces another does not.
  remove(0);
  flush();
  CHECK(!set(1, "new") && !set(100, "a") && no_space(g, key(101)));
  flush();
  remove(100);
  flush();
  CHECK(!set(2, "new") && !put(db.get(), key(0), "again") && no_space(g, key(101)));
  flush();
  CHECK(has(db.get(), key(1), "new") && has(db.get(), key(2), "new") && has(db.get(), key(0), "again"));
  // Remove a record of which one of the keys was replaced, all in the buffer.
  remove(0);
  remove(1);
  flush();
  uint64_t keys[] = {key(0), key(1)};
  Hits both;
  CHECK(!db->write(keys, 2, "both", 4) && !db->read(key(0), both) && !set(0, "new") && !db->remove(both[0].data));
  CHECK(has(db.get(), key(0), "new") && get(db.get(), key(1)) == 1);
  CHECK(!put(db.get(), key(102), "c") && no_space(g, key(103)));
  db->free_chunk(both[0].data);
  flush();
  CHECK(has(db.get(), key(0), "new") && has(db.get(), key(102), "c"));
  for (uint64_t i = 3; i < n; i++) CHECK(has(db.get(), key(i), "old"));
  CHECK(!g->dropped_);
}

static void replace_same_key() {
  auto db = open_db(0, 0, 3);
  // Many times while in the buffer.
  for (int i = 0; i < 1000; i++) {
    std::string v = std::to_string(i);
    CHECK(!db->replace(1, v.data(), v.size()) && has(db.get(), 1, v));
  }
  // The first values for a key at the same time.
  std::barrier start(4);
  std::vector<std::thread> threads;
  for (int t = 0; t < 4; t++)
    threads.emplace_back([&, t] {
      for (uint64_t k = 100; k < 1100; k++) {
        start.arrive_and_wait();
        CHECK(!db->replace(k, &t, sizeof(t)));
        CHECK(get(db.get(), k) == 0);  // only one
      }
    });
  for (auto &t : threads) t.join();
  // With old values in different slices.
  uint64_t keys[] = {2, 3, 4};
  for (uint64_t k : keys) CHECK(!put(db.get(), k, "old"));
  CHECK(!db->replace(keys, 3, "new", 3));
  for (uint64_t k : keys) CHECK(has(db.get(), k, "new"));
}

// Until the new value is complete reads find the old one, whether it is in a buffer or on disk.
static void replace_while_copying() {
  auto db = open_db();
  Gen *g = first_gen(db.get());
  uint64_t key = 1;
  for (int on_disk = 0; on_disk < 2; on_disk++)
    for (int remove = 0; remove < 2; remove++) {
      CHECK(!db->replace(key, "old", 3));
      if (on_disk) CHECK(!put(db.get(), 50, "", Mode::Flush));
      Hits old;
      CHECK(!db->read(key, old));
      std::vector<std::vector<FoundValue>> found(1);
      Reservation r;
      CHECK(!g->find_values(key, found[0]) && found[0].size() == 1 && found[0][0].same_key);
      CHECK(found[0][0].in_buffer == !on_disk);
      {
        std::lock_guard<std::mutex> lock(g->mutex_);
        CHECK(!g->reserve_replace(&key, 1, 3, found, &r));
      }
      auto locked = [&] {
        FoundIndexes f;
        std::lock_guard<std::mutex> lock(g->key_shard(key).mutex);
        g->find_locked(key, f);
        g->pin(f);
        g->drop_incomplete(f);
        CHECK(f.n == 1);
        return f.index[0].offset_ == PTR_TO_DATA(old[0].data)->offset_;
      };
      CHECK(has(db.get(), key, "old") && locked() && move(g, key) == 1);
      std::atomic<bool> removed{false};
      std::thread t([&] {
        if (remove) CHECK(!db->remove(old[0].data));  // it has been replaced
        removed = true;
      });
      usleep(20000);
      while (!remove && !removed) usleep(1000);
      CHECK(removed == !remove && has(db.get(), key, "old"));
      g->complete_value(r, "new", 3);
      t.join();
      CHECK(has(db.get(), key, "new") && !locked());
      CHECK(!put(db.get(), 50, "", Mode::Flush) && has(db.get(), key, "new"));
      db->free_chunk(old[0].data);
    }
  CHECK(!g->lookaside_count_ && g->pending_inserts_.empty());
}

// Reads always find exactly one value and never go back to an older one, while keys are replaced, moved and overwritten.
static void replace_concurrently() {
  for (int slices : {1, 2}) {
    auto db = HashDB::create();
    db->write_buffer_size_ = 256 << 10;
    db->init_data_per_index_ = 1024;
    for (int i = 0; i < slices; i++) CHECK(!db->slice(("r" + std::to_string(i)).c_str(), 24 << 20));
    CHECK(!db->open());
    const int KEYS = 12;
    std::atomic<uint64_t> version{0}, reads{0}, last[KEYS]{};
    auto value = [](uint64_t v) {
      std::string s(sizeof(v) + v * 97 % 3000, 'a' + v % 26);
      memcpy(s.data(), &v, sizeof(v));
      return s;
    };
    auto version_of = [&](const std::string &s) {
      uint64_t v = *(uint64_t *)s.data();
      CHECK(s == value(v));
      return v;
    };
    std::mutex order[KEYS];  // so that a later version replaces an earlier one
    auto set = [&](std::mt19937_64 &rng) {
      uint64_t keys[] = {rng() % KEYS, KEYS};
      int n = 1;
      if (rng() % 4 == 0 && keys[0] + 1 < KEYS) keys[n++] = keys[0] + 1;
      for (int i = 0; i < n; i++) order[keys[i]].lock();
      uint64_t v = ++version;
      std::string s = value(v);
      CHECK(!db->replace(keys, n, s.data(), s.size(), rng() % 50 ? Mode::Async : Mode::Flush));
      for (int i = 0; i < n; i++) {
        last[keys[i]] = v;
        order[keys[i]].unlock();
      }
    };
    std::mt19937_64 rng(0);
    for (uint64_t k = 0; k < KEYS; k++) {
      std::string s = value(last[k] = ++version);
      CHECK(!db->replace(k, s.data(), s.size()));
    }
    std::atomic<bool> stop{false};
    std::vector<std::thread> threads;
    for (int t = 0; t < 3; t++)
      threads.emplace_back([&, t] {
        std::mt19937_64 rng(t);
        while (!stop) {
          uint64_t k = rng() % KEYS, before = last[k];
          Hits hits;
          CHECK(!db->read(k, hits));
          // With several slices, and a key which was in another than the new value, both can be found for a moment.
          CHECK(hits.size() == 1 || (slices > 1 && hits.size() == 2));
          uint64_t v = 0;
          for (auto &h : hits) {
            v = std::max(v, version_of(std::string((char *)h.data, h.len)));
            db->free_chunk(h.data);
          }
          CHECK(v >= before);
          reads++;
        }
      });
    for (int t = 0; t < 3; t++)
      threads.emplace_back([&, t] {
        std::mt19937_64 rng(10 + t);
        while (!stop) set(rng);
      });
    threads.emplace_back([&] {
      std::mt19937_64 rng(20);
      while (!stop)
        for (int i = 0; i < slices; i++) {
          std::vector<DataRead> found;
          Gen *g = ((HDB *)db.get())->slice_[i]->gen_[0].get();
          g->begin_read(rng() % KEYS, found);
          for (auto &r : found) {
            if (r.from_disk) {
              g->read_from_disk(r);
              r.data = g->finish_read(r);
              if (r.data) CHECK(g->relocate(r) >= 0);
            }
            delete_aligned(r.data);
          }
        }
    });
    uint64_t n = 0;
    for (int i = 0; i < 40 * slices; i++) {
      for (uint64_t k = 0; k < KEYS; k++) {  // so that none are overwritten
        std::lock_guard<std::mutex> lock(order[k]);
        std::string s = value(++version);
        CHECK(!db->replace(k, s.data(), s.size()));
        last[k] = version_of(s);
      }
      fill(db.get(), 2 << 20, &n);
    }
    stop = true;
    for (auto &t : threads) t.join();
    printf("%d slices: %lu reads, %lu replaced\n", slices, reads.load(), version.load());
    for (int reopened = 0; reopened < 2; reopened++) {
      for (uint64_t k = 0; k < KEYS; k++) CHECK(has(db.get(), k, value(last[k])));
      if (reopened) break;
      CHECK(!db->close());
      db = HashDB::create();
      db->write_buffer_size_ = 256 << 10;
      for (int i = 0; i < slices; i++) CHECK(!db->slice(("r" + std::to_string(i)).c_str()));
      CHECK(!db->open());
    }
  }
}

// The power fails while keys are replaced.  Each has one value, which is not older than what was durable.
static void replace_crash() {
  real_sync = false;
  const int KEYS = 10;
  auto open_small = [] {
    auto db = HashDB::create();
    db->init_data_per_index_ = 512;
    CHECK(!db->slice(".", 64 << 20) && !db->open());
    return db;
  };
  auto *durable = (std::atomic<uint64_t> *)mmap(nullptr, 4096, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0);
  int crashed = 0, newer = 0;
  for (lose = 0; lose <= 2; lose++)
    for (int writes = 1; writes < 24; writes += 1 + writes / 8) {
      auto db = open_small();
      CHECK(!db->reinitialize());
      for (uint64_t k = 0; k < KEYS; k++) CHECK(!db->replace(k, "0", 1, Mode::Flush));
      off_t data_offset = first_gen(db.get())->data_offset_;
      CHECK(!db->close());
      *durable = 0;
      fflush(stdout);
      pid_t pid = fork();
      if (!pid) {
        alarm(TIMEOUT);
        auto db = open_small();
        if (lose == 2 && writes % 2) lose_from = data_offset;  // none of the index
        writes_left = writes;
        uint64_t n = 0;
        for (int i = 1; i < 40; i++) {
          std::string v = std::to_string(i);
          bool flush = i % 7 == writes % 7;
          for (uint64_t k = 0; k < KEYS; k++)
            CHECK(!db->replace(k, v.data(), v.size(), flush && k == KEYS - 1 ? Mode::Flush : Mode::Async));
          if (flush) *durable = i;
          fill(db.get(), 1 << 20, &n);
        }
        _exit(3);
      }
      int status = -1;
      CHECK(waitpid(pid, &status, 0) == pid && WIFEXITED(status));
      CHECK(WEXITSTATUS(status) == 0 || WEXITSTATUS(status) == 3);
      crashed += !WEXITSTATUS(status);
      db = open_small();
      for (uint64_t k = 0; k < KEYS; k++) {
        std::string v;
        CHECK(!get(db.get(), k, &v) && strtoull(v.c_str(), nullptr, 10) >= *durable);
        newer += v != "0";
      }
      CHECK(!db->close());
    }
  lose = 0;
  CHECK(crashed > 20 && newer);
}

using Retention = HashDB::Retention;

static std::unique_ptr<HashDB> open_cache(Retention retention = Retention::Cache, std::function<void(HashDB *)> f = {},
                                          int options = 0) {
  auto db = HashDB::create();
  db->retention_ = retention;
  db->refresh_part_ = 0.5;
  db->write_buffer_size_ = 256 << 10;
  db->init_data_per_index_ = 1024;
  if (f) f(db.get());
  CHECK(!db->slice("cache.data", 32 << 20) && !db->open(options));
  return db;
}

// The retention is that which the database was created with.
static void retention() {
  auto fails = [](Retention r, bool chain = false) {
    auto db = HashDB::create();
    db->retention_ = r;
    db->chain_collisions_ = chain;
    return db->slice("cache.data") || db->open();
  };
  auto adds = [](HashDB *db) {
    CHECK(!put(db, 1, "a") && !put(db, 1, "b"));
    Hits hits;
    CHECK(!db->read(1, hits));
    for (auto &h : hits) db->free_chunk(h.data);
    return hits.size() > 1;
  };
  CHECK(adds(open_cache(Retention::Stored).get()));
  CHECK(fails(Retention::Cache) && !fails(Retention::Fifo) && !fails(Retention::Stored));
  auto db = HashDB::create();  // change it
  db->retention_ = Retention::Cache;
  CHECK(!db->slice("cache.data") && !db->reinitialize() && !db->open() && get(db.get(), 1) == 1 && !adds(db.get()));
  CHECK(has(db.get(), 1, "b"));
  uint64_t key = 1;
  auto serializer = [](std::span<uint8_t> s) -> uint64_t { return s[0] = 'c', 1; };
  std::atomic<int> done{0};
  auto callback = [&](int r) { done += r ? 100 : 1; };
  CHECK(!db->write(&key, 1, 10, serializer) && has(db.get(), 1, "c"));
  CHECK(!db->write(1, "d", 1, callback));
  wait_for(done, 1);
  CHECK(has(db.get(), 1, "d") && !db->write(&key, 1, 10, serializer, callback));
  wait_for(done, 2);
  CHECK(has(db.get(), 1, "c") && !db->reinitialize() && !adds(db.get()) && !db->close());
  CHECK(fails(Retention::Fifo) && !fails(Retention::Cache) && !fails(Retention::Stored) && fails(Retention::Stored, true));
  db = HashDB::create();
  CHECK(!db->slice("cache.data") && !db->open() && !db->reinitialize() && !adds(db.get()) && !db->close());
  CHECK(fails(Retention::Fifo));
  db = HashDB::create();
  db->write_adds_ = true;
  CHECK(!db->slice("cache.data") && !db->open() && adds(db.get()) && !db->close());
  db = HashDB::create();  // slices which are not the same
  CHECK(!db->slice("cache.data") && !db->slice("other.data", 32 << 20) && db->open());
  // One which was created by a later version.
  int fd = open("cache.data", O_RDWR);
  uint32_t later = 2;
  CHECK(pwrite(fd, &later, sizeof(later), offsetof(Header, retention_)) == sizeof(later) && !close(fd));
  CHECK(fails(Retention::Stored) && fails(Retention::Cache));
}

// Those which are read often enough are kept, by each way to read.  Others are not, or without a cache.
static void cache_keeps() {
  const int KEYS = 100;
  auto value = [](uint64_t k) { return std::string(k % 10 ? 100 + k * 37 : 50000 + k, 'a' + k % 26); };
  std::vector<uint64_t> keys;
  for (uint64_t k = 0; k < KEYS; k++) keys.push_back(k);
  for (int how = 0; how < 5; how++) {
    if (how) CHECK(!unlink("cache.data"));
    auto db = open_cache(how == 3 ? Retention::Fifo : Retention::Cache, [&](HashDB *db) {
      if (how == 4) db->refresh_part_ = 0;
    });
    Gen *g = first_gen(db.get());
    for (uint64_t k : keys) CHECK(!put(db.get(), k, value(k)) && !put(db.get(), k + 5000, value(k)));  // the latter not read
    uint64_t n = 0;
    std::atomic<int> found{0};
    int expected = 0;
    for (int i = 0; i < 40; i++) {  // 5 passes
      fill(db.get(), g->data_size_ / 8, &n);
      expected += KEYS;
      if (how == 0) {
        for (uint64_t k : keys) found += has(db.get(), k, value(k));
      } else if (how == 1) {
        auto results = get_many(db.get(), keys);
        for (uint64_t k : keys) found += !results[k].result && results[k].values[0] == value(k);
      } else {
        std::atomic<int> done{0};
        for (uint64_t k : keys)
          CHECK(!db->read(k, [&, k](int r, Hits hits) {
            CHECK(r || (hits.size() == 1 && std::string((char *)hits[0].data, hits[0].len) == value(k)));
            found += !r;
            for (auto &h : hits) db->free_chunk(h.data);
            done++;
          }));
        wait_for(done, KEYS);
      }
      while (g->refreshing_) usleep(100);
    }
    printf("%d: found %d of %d, %lu refreshed\n", how, found.load(), expected, g->refreshed_.load());
    if (how < 3) {
      CHECK(found == expected && g->refreshed_ >= KEYS * 5);
      CHECK(g->refreshed_ < KEYS * 15);  // not each time that these are read
    } else
      CHECK(found < expected / 3 && !g->refreshed_);
    for (uint64_t k : keys) CHECK(get(db.get(), k + 5000) == 1);
  }
}

// Only as much is written again as is written otherwise, whatever is read.
static void cache_limit() {
  auto db = open_cache();
  Gen *g = first_gen(db.get());
  uint64_t n = 0;
  const std::string v(4000, 'v');
  const uint64_t KEYS = g->data_size_ / 4096 * 9 / 10;  // almost all of it
  for (uint64_t k = 0; k < KEYS; k++) CHECK(!put(db.get(), k * 0x9E3779B97F4A7C15ull, v));
  CHECK(!put(db.get(), 1, "", Mode::Flush));
  auto read_all = [&] {
    uint64_t found = 0;
    for (uint64_t k = 0; k < KEYS; k++) found += !get(db.get(), k * 0x9E3779B97F4A7C15ull);
    while (g->refreshing_) usleep(100);
    return found;
  };
  for (int i = 0; i < 3; i++) read_all();
  uint64_t refreshed = g->refreshed_, serial = g->header_->write_serial_;
  // The limit is checked before each of those which another thread does.
  CHECK(refreshed && refreshed * 4096 <= g->data_size_ / 4 + db->write_buffer_size_ + 32768);
  uint64_t found = read_all();
  CHECK(read_all() == found && g->refreshed_ == refreshed && g->header_->write_serial_ == serial);
  for (int i = 0; i < 20; i++) {
    uint64_t before = g->submitted_;
    refreshed = g->refreshed_;
    fill(db.get(), 1 << 20, &n);
    read_all();
    CHECK(!put(db.get(), 1, "", Mode::Flush));
    CHECK((g->refreshed_ - refreshed) * 4096 < (3 << 20) / 2 && g->submitted_ - before < 3 << 20);
  }
  CHECK(!db->close());
  db = open_cache(Retention::Stored, {}, HashDB::HDB_READ_ONLY);
  g = first_gen(db.get());
  serial = g->header_->write_serial_;
  read_all();
  CHECK(!g->refreshed_ && g->header_->write_serial_ == serial);
}

// Reads never wait to write a value again.
static void cache_does_not_wait() {
  auto db = open_cache();
  Gen *g = first_gen(db.get());
  uint64_t n = 0;
  for (uint64_t k = 0; k < 10; k++) CHECK(!put(db.get(), k, std::string(k < 5 ? 3000 : 60000, 'v')));
  fill(db.get(), g->data_size_ * 3 / 4, &n);
  CHECK(!put(db.get(), 100, "", Mode::Flush));
  {
    std::lock_guard<std::mutex> lock(g->mutex_);
    for (uint64_t k = 0; k < 10; k++) CHECK(!get(db.get(), k));
    for (auto &r : get_many(db.get(), {0, 1, 2, 3, 4, 5, 6, 7, 8, 9})) CHECK(!r.result);
    // Some are waiting in other threads, which use a limited amount of memory.
    CHECK(!g->refreshed_ && g->refreshing_ > 5 * 3000 && g->refreshing_ <= db->write_buffer_size_);
  }
  while (g->refreshing_) usleep(100);
  CHECK(g->refreshed_ >= 5 && g->refreshed_ < 10);
  // While closing, with the thread pool of the user or not.
  std::atomic<int> done{0};
  for (int i = 0; i < 40; i++) {
    CHECK(!db->close());
    auto pool = std::make_unique<ThreadPool>(4);
    ThreadPool *p = pool.get();
    db = open_cache(Retention::Stored, [&](HashDB *db) {
      if (i % 2) db->thread_pool_ = std::move(pool);
    });
    fill(db.get(), 1 << 20, &n);
    CHECK(!put(db.get(), 100, "", Mode::Flush));
    done = 0;
    for (uint64_t k = 0; k < 10; k++)
      CHECK(!db->read(k, [&](int, Hits hits) {
        for (auto &h : hits) free(PTR_TO_DATA(h.data));
        done++;
      }));
    if (i % 2) wait_for(done, 10);
    CHECK((db->thread_pool_.get() == p) == i % 2);
    if (i % 2 == 0) {
      CHECK(!db->close() && done == 10);
      db = open_cache();
    }
  }
}

// Jobs in the thread pool of the user must be complete before it is closed.
static void cache_close_waits() {
  std::atomic<bool> stop{false}, closed{false};
  auto pool = std::make_unique<ThreadPool>(1);
  auto db = open_cache(Retention::Cache, [&](HashDB *db) { db->thread_pool_ = std::move(pool); });
  db->thread_pool_->enqueue([&] {
    while (!stop) usleep(100);
  });
  Gen *g = first_gen(db.get());
  uint64_t n = 0;
  CHECK(!put(db.get(), 1, std::string(60000, 'v')));
  fill(db.get(), g->data_size_ * 3 / 4, &n);
  CHECK(!put(db.get(), 100, "", Mode::Flush) && !get(db.get(), 1) && g->refreshing_);
  std::thread closing([&] {
    CHECK(!db->close());
    closed = true;
  });
  usleep(100000);
  CHECK(!closed);
  stop = true;
  closing.join();
  db = open_cache();
  CHECK(has(db.get(), 1, std::string(60000, 'v')));
}

// Reading a key does not keep the value of another with the same place in the index.
static void cache_other_key() {
  auto db = open_cache();
  Gen *g = first_gen(db.get());
  uint64_t n = 0;
  const uint64_t key = 5ull << 48 | 5, other = key | 1ull << 32;
  CHECK(!put(db.get(), key, "value"));
  fill(db.get(), g->data_size_ * 3 / 4, &n);
  CHECK(!put(db.get(), 100, "", Mode::Flush));
  CHECK(get(db.get(), other) == 1 && get_many(db.get(), {other})[0].result == 1 && !g->refreshed_);
  CHECK(has(db.get(), key, "value") && g->refreshed_ == 1);
}

static void cache_concurrently() {
  auto db = open_cache();
  Gen *g = first_gen(db.get());
  const int KEYS = 300;
  auto value = [](uint64_t k, uint64_t v) {
    std::string s(8 + (k * 97 + v) * 31 % (k % 50 ? 4000 : 60000), 'a' + (k + v) % 26);
    memcpy(s.data(), &v, 8);
    return s;
  };
  std::atomic<uint64_t> last[KEYS]{}, hits{0}, misses{0};
  std::atomic<bool> stop{false};
  std::mutex order[KEYS];
  std::vector<std::thread> threads;
  for (int t = 0; t < 6; t++)
    threads.emplace_back([&, t] {
      std::mt19937_64 rng(t);
      // Changes are as often as the position moves, so that values become old however fast the reads are.
      uint64_t changed = g->submitted_;
      while (!stop) {
        const bool change = g->submitted_ - changed > g->data_size_ / 50;
        if (change) changed = g->submitted_;
        std::vector<uint64_t> keys(1 + rng() % 8), before;
        for (auto &k : keys) before.push_back(last[k = rng() % KEYS]);
        auto check = [&](size_t i, const std::string &s) {
          uint64_t v;
          CHECK(s.size() >= 8);
          memcpy(&v, s.data(), 8);
          CHECK(v >= before[i] && s == value(keys[i], v));
          hits++;
        };
        if (t % 2) {
          auto r = get_many(db.get(), keys);
          for (size_t i = 0; i < keys.size(); i++) {
            CHECK(r[i].result >= 0 && r[i].values.size() <= 1);
            if (!r[i].result) check(i, r[i].values[0]);
          }
        } else {
          std::string s;
          if (!get(db.get(), keys[0], &s)) {
            check(0, s);
            if (change && rng() % 10 == 0) {
              Hits h;
              std::lock_guard<std::mutex> lock(order[keys[0]]);
              if (!db->read(keys[0], h)) {
                CHECK(!db->remove(h[0].data) && get(db.get(), keys[0]) == 1);
                db->free_chunk(h[0].data);
              }
            }
          } else
            misses++;
        }
        if (change) {
          uint64_t k = rng() % KEYS;
          std::lock_guard<std::mutex> lock(order[k]);
          std::string s = value(k, last[k] + 1);
          CHECK(!put(db.get(), k, s));
          last[k]++;
        }
      }
    });
  uint64_t n = 0;
  while (g->submitted_ < 10 * g->data_size_) {
    fill(db.get(), 1 << 20, &n);
    usleep(5000);
  }
  stop = true;
  for (auto &t : threads) t.join();
  printf("%lu hits, %lu misses, %lu refreshed\n", hits.load(), misses.load(), g->refreshed_.load());
  CHECK(g->refreshed_ > 100 && !db->close());
}

static std::unique_ptr<HashDB> open_database(std::function<void(HashDB *)> f = {}, Retention r = Retention::Database) {
  return open_cache(r, [&](HashDB *db) {
    db->write_buffer_size_ = 128 << 10;
    if (f) f(db);
  });
}

// What is counted as in use is the same as what is.
static void check_used(HashDB *db) {
  for (auto &s : ((HDB *)db)->slice_) {
    Gen *g = s->gen_[0].get();
    std::lock_guard<std::mutex> lock(g->mutex_);
    g->commit_upto(g->header_->write_serial_);
    auto keys = g->used_keys_;
    uint64_t used = g->used_;
    CHECK(used == g->count_used() && keys == g->used_keys_ && !g->pending_used_);
  }
}

// Write values which replace each other.
static void churn(HashDB *db, uint64_t bytes) {
  static uint64_t n = 0;
  std::string v(20000, 'c');
  for (uint64_t b = 0; b < bytes; b += 20480) CHECK(!db->replace(1000000 + n++ % 20, v.data(), v.size()));
}

// Everything is kept, for many passes, with records which are removed or are still used for only some of the keys.
static void database_keeps() {
  std::mt19937_64 rng(1);
  std::map<uint64_t, std::string> values;
  std::set<uint64_t> gone;
  auto check = [&](HashDB *db) {
    for (auto &[k, v] : values) CHECK(has(db, k, v));
    for (uint64_t k : gone) CHECK(get(db, k) == 1);
    check_used(db);
  };
  auto db = open_database();
  uint64_t next = 1, written = 0;
  for (int i = 0; i < 3; i++) {
    Gen *g = first_gen(db.get());
    uint64_t end = g->submitted_ + (i ? 1 : 3) * g->data_size_;
    while (g->submitted_ < end) {
      uint64_t keys[3];
      int n = rng() % 4 ? 1 : 3;
      std::string v(rng() % (rng() % 10 ? 4000 : 100000), 'a' + rng() % 26);
      bool replace = values.size() && rng() % 4 == 0;
      for (int k = 0; k < n; k++) keys[k] = next++;
      if (replace) {
        auto it = values.lower_bound(rng() % next);
        keys[0] = it == values.end() ? values.begin()->first : it->first;
      }
      int r = db->write(keys, n, v.data(), v.size(), rng() % 100 ? Mode::Async : Mode::Flush);
      CHECK(!r || r == HashDB::ERROR_FULL);
      if (!r) {
        for (int k = 0; k < n; k++) values[keys[k]] = v;
        written += v.size();
      }
      for (int x = 0; x < (r ? 30 : 1) && values.size(); x++) {
        if (!r && rng() % 3) continue;
        auto it = values.lower_bound(rng() % next);
        if (it == values.end()) it = values.begin();
        Hits hits;
        std::vector<uint64_t> all;
        const uint64_t removed = it->first;
        CHECK(!db->read(removed, hits) && hits.size() == 1 && !db->get_keys(hits[0].data, all));
        CHECK(!db->remove(hits[0].data));
        // Others for that record are removed, unless they have been replaced.
        for (uint64_t k : all)
          if (get(db.get(), k) == 1) {
            values.erase(k);
            gone.insert(k);
          }
        CHECK(!values.count(removed));
        db->free_chunk(hits[0].data);
      }
    }
    check(db.get());
    {
      std::lock_guard<std::mutex> lock(g->mutex_);
      CHECK(g->evacuated_bytes_ && g->used_ > g->data_size_ / 2);
    }
    CHECK(!db->close());
    db = open_database({}, i % 2 ? Retention::Stored : Retention::Database);
    check(db.get());
  }
}

static void database_full() {
  auto db = open_database();
  Gen *g = first_gen(db.get());
  std::string v(4000, 'v');
  uint64_t n = 0;
  int r;
  while (!(r = put(db.get(), n, v))) n++;
  CHECK(r == HashDB::ERROR_FULL && n * 4096 > g->data_size_ * 78 / 100 && n * 4096 <= g->data_size_ * 8 / 10);
  CHECK(put(db.get(), n, v) == HashDB::ERROR_FULL && get(db.get(), n) == 1);
  CHECK(put(db.get(), 0, std::string(8000, 'x')) == HashDB::ERROR_FULL && has(db.get(), 0, v));
  // Values can be replaced by others of the same size, for as long as needed.
  std::string v2(4000, 'w');
  for (int pass = 0; pass < 3; pass++)
    for (uint64_t k = 0; k < n; k += 3) CHECK(!put(db.get(), k, v2));
  for (uint64_t k = 0; k < n; k++) CHECK(has(db.get(), k, k % 3 ? v : v2));
  // Removing makes space.
  Hits hits;
  CHECK(!db->read(1, hits) && !db->remove(hits[0].data) && !put(db.get(), n, v));
  db->free_chunk(hits[0].data);
  CHECK(put(db.get(), n + 1, v) == HashDB::ERROR_FULL);
  check_used(db.get());
  // It does not move anything if there are no writes.
  CHECK(!put(db.get(), 3, v, Mode::Flush));
  usleep(200000);
  uint64_t moved = g->evacuated_bytes_;
  usleep(200000);
  CHECK(moved == g->evacuated_bytes_ && !db->close());
  db = open_database();
  usleep(200000);
  g = first_gen(db.get());
  CHECK(g->evacuated_bytes_ < g->data_size_ / 8 && put(db.get(), n + 1, v) == HashDB::ERROR_FULL);
  CHECK(!db->close());
  // The index can also be full, at which other keys can still be written.
  CHECK(!unlink("cache.data"));
  db = open_database();
  auto same_bucket = [](uint64_t i) { return (i + 1) << 48 | 5; };
  n = 0;
  while (!(r = put(db.get(), same_bucket(n), "v"))) n++;
  CHECK(r == HashDB::ERROR_INDEX_FULL && n > 8 && !put(db.get(), 6000, "v"));
  CHECK(put(db.get(), same_bucket(n), "v") == HashDB::ERROR_INDEX_FULL && !put(db.get(), same_bucket(0), "w"));
  db->write_adds_ = true;
  CHECK(put(db.get(), same_bucket(n), "v") == HashDB::ERROR_INDEX_FULL && !put(db.get(), 6000, "w"));
  // With several slices the others are used, in each way of writing.
  for (int how = 0; how < 3; how++) {
    CHECK(!db->close() && !unlink("cache.data"));
    db = HashDB::create();
    db->retention_ = Retention::Database;
    db->write_buffer_size_ = 128 << 10;
    db->write_adds_ = how;
    CHECK(!db->slice("cache.data", 32 << 20) && !db->slice("other.data", 48 << 20) && !db->open());
    std::string big(100000, 'b');
    uint64_t space = 0;
    for (auto &s : ((HDB *)db.get())->slice_) space += s->gen_[0]->used_limit_;
    for (n = 0;; n++) {
      std::atomic<int> done{0};
      if (how == 2) {
        CHECK(!db->write(n, big.data(), big.size(), [&](int x) { r = x, done = 1; }));
        wait_for(done, 1);
      } else
        r = put(db.get(), n, big);
      if (r) break;
    }
    CHECK(r == HashDB::ERROR_FULL && n * size_to_length(length_to_size(100100)) > space * 95 / 100);
    for (uint64_t k = 0; k < n; k++) CHECK(has(db.get(), k, big));
    CHECK(!db->close() && !unlink("other.data"));
  }
}

// A value which can not be read is not dropped: there are no more writes until it is removed.
static void database_corrupt() {
  auto db = open_database();
  Gen *g = first_gen(db.get());
  for (uint64_t k = 1; k < 100; k++) CHECK(!put(db.get(), k, std::string(1000, 'a' + k % 26)));
  CHECK(!put(db.get(), 100, "", Mode::Flush));
  Index i = index_entry(g, 50);
  uint8_t *b = (uint8_t *)new_aligned(4096);
  const off_t o = g->data_offset_ + ROUND_DOWN((uint64_t)i.offset_ * ATOMIC_WRITE_SIZE, 4096);
  CHECK(pread(g->slice_->fd_, b, 4096, o) == 4096);
  b[(uint64_t)i.offset_ * ATOMIC_WRITE_SIZE % 4096 + 300] ^= 1;
  CHECK(pwrite(g->slice_->fd_, b, 4096, o) == 4096);
  delete_aligned(b);
  std::string v(20000, 'c');
  int r = 0;
  uint64_t n = 0;
  while (!r && g->submitted_ < 5 * g->data_size_) r = db->replace(1000 + n++ % 20, v.data(), v.size());
  CHECK(r == -1 && !g->io_error_ && g->submitted_ < 4 * g->data_size_ && db->replace(1000, v.data(), v.size()) == -1);
  for (uint64_t k = 1; k < 100; k++) CHECK(k == 50 || has(db.get(), k, std::string(1000, 'a' + k % 26)));
  Hits hits;
  CHECK(!db->read(50, hits) && !db->remove(hits[0].data));
  db->free_chunk(hits[0].data);
  for (int t = 0; t < 100 && r; t++) {
    usleep(50000);
    r = db->replace(1000, v.data(), v.size());
  }
  CHECK(!r);
  churn(db.get(), 3 * g->data_size_);
  for (uint64_t k = 1; k < 100; k++) CHECK(k == 50 ? get(db.get(), k) == 1 : has(db.get(), k, std::string(1000, 'a' + k % 26)));
}

static void database_convert() {
  auto fails = [](Retention r, std::function<void(HashDB *)> f = {}) {
    auto db = HashDB::create();
    db->retention_ = r;
    db->write_buffer_size_ = 128 << 10;
    if (f) f(db.get());
    return db->slice("cache.data") || db->open();
  };
  const std::string v(4000, 'v');
  for (Retention from : {Retention::Fifo, Retention::Cache}) {
    auto db = open_database({}, from);
    Gen *g = first_gen(db.get());
    const uint64_t size = g->data_size_;
    // Too much is in use.
    uint64_t n = 0;
    for (; n < size * 9 / 10 / 4096; n++) CHECK(!put(db.get(), n, v));
    CHECK(!db->close() && fails(Retention::Database) && !fails(Retention::Stored) && !fails(from));
    db = open_database({}, from);
    for (uint64_t k = 0; k < n; k += 2) {
      Hits hits;
      CHECK(!db->read(k, hits) && !db->remove(hits[0].data));
      db->free_chunk(hits[0].data);
    }
    CHECK(!db->close());
    db = open_database();
    churn(db.get(), 3 * size);
    for (uint64_t k = 0; k < n; k++) CHECK(k % 2 ? has(db.get(), k, v) : get(db.get(), k) == 1);
    check_used(db.get());
    CHECK(!db->close() && fails(Retention::Fifo) && fails(Retention::Cache) && !fails(Retention::Stored));
    CHECK(fails(Retention::Database, [](HashDB *db) { db->chain_collisions_ = true; }));
    CHECK(fails(Retention::Database, [](HashDB *db) { db->write_buffer_size_ = 4 << 20; }));  // too small for it
    db = HashDB::create();
    CHECK(!db->slice("cache.data") && !db->open(HashDB::HDB_READ_ONLY) && has(db.get(), 1, v) && put(db.get(), 1, v) == -1);
    CHECK(!db->close());
    // Earlier code must not open it.
    Header *h = (Header *)new_aligned(4096);
    int fd = open("cache.data", O_RDONLY);
    CHECK(pread(fd, h, 4096, 0) == 4096 && h->major_version_ == 2 && h->retention_ == RETENTION_DATABASE && !close(fd));
    delete_aligned(h);
    // It can be changed back by clearing it.
    db = HashDB::create();
    db->retention_ = Retention::Fifo;
    CHECK(!db->slice("cache.data") && !db->reinitialize() && !db->open() && get(db.get(), 1) == 1 && !db->close());
    CHECK(!fails(Retention::Fifo) && !unlink("cache.data"));
  }
  // After a crash some of the data may have been overwritten.
  crash_after([] {
    auto db = open_database({}, Retention::Fifo);
    put(db.get(), 1, "one", Mode::Flush);
    _exit(0);
  });
  CHECK(!fails(Retention::Fifo) && fails(Retention::Database) && !fails(Retention::Fifo));
  // Interrupted after the first of two slices.
  unlink("cache.data");
  auto two = [](Retention r) {
    auto db = HashDB::create();
    db->retention_ = r;
    db->write_buffer_size_ = 128 << 10;
    CHECK(!db->slice("cache.data", 32 << 20) && !db->slice("other.data", 32 << 20));
    return db;
  };
  auto db = two(Retention::Fifo);
  CHECK(!db->open());
  for (uint64_t k = 0; k < 100; k++) CHECK(!put(db.get(), k, v));
  CHECK(!db->close());
  db = HashDB::create();
  db->retention_ = Retention::Database;
  db->write_buffer_size_ = 128 << 10;
  CHECK(!db->slice("cache.data") && !db->open() && !db->close());
  CHECK(two(Retention::Stored)->open() && two(Retention::Fifo)->open());
  db = two(Retention::Database);
  CHECK(!db->open());
  for (uint64_t k = 0; k < 100; k++) CHECK(has(db.get(), k, v));
  CHECK(!db->close() && !two(Retention::Stored)->open());
}

// Each step of evacuation can be passed by other changes.
static void database_concurrently() {
  auto db = open_database();
  Gen *g = first_gen(db.get());
  const int KEYS = 1500, THREADS = 6;
  std::vector<std::thread> threads;
  std::atomic<bool> stop{false};
  auto value = [](uint64_t k, uint32_t v) {
    std::string s(4 + (k * 97 + v) * 31 % (k % 50 ? 8000 : 60000), 'a' + (k + v) % 26);
    memcpy(s.data(), &v, 4);
    return s;
  };
  std::vector<std::atomic<uint32_t>> version(KEYS);  // 0 if removed
  for (int t = 0; t < THREADS; t++)
    threads.emplace_back([&, t] {
      std::mt19937_64 rng(t);
      uint32_t next = 1;
      while (!stop) {
        const uint64_t k = rng() % (KEYS / THREADS) * THREADS + t;  // each is changed by one thread
        const uint32_t v = version[k];
        Hits hits;
        CHECK(db->read(k, hits) == !v && hits.size() == (v != 0));
        if (v) CHECK(std::string((char *)hits[0].data, hits[0].len) == value(k, v));
        if (v && rng() % 4 == 0) {
          CHECK(!db->remove(hits[0].data, rng() % 50 ? Mode::Async : Mode::Sync));
          version[k] = 0;
        } else {
          std::string s = value(k, ++next);
          int r = put(db.get(), k, s, rng() % 50 ? Mode::Async : Mode::Sync);
          CHECK(!r || r == HashDB::ERROR_FULL);
          if (!r) version[k] = next;
        }
        for (auto &h : hits) db->free_chunk(h.data);
        // Those of the others, which always have a value or none.
        for (auto &r : get_many(db.get(), {rng() % KEYS, rng() % KEYS})) CHECK(r.result >= 0 && r.values.size() <= 1);
      }
    });
  while (g->submitted_ < 12 * g->data_size_) usleep(10000);
  stop = true;
  for (auto &t : threads) t.join();
  check_used(db.get());
  CHECK(g->evacuated_bytes_ > g->data_size_ / 32 && !db->close());
  db = open_database();
  for (int k = 0; k < KEYS; k++) CHECK(version[k] ? has(db.get(), k, value(k, version[k])) : get(db.get(), k) == 1);
}

// While values are being moved, and writes are waiting for that.
static void database_reinitialize() {
  auto db = open_database();
  Gen *g = first_gen(db.get());
  for (int i = 0; i < 15; i++) {
    std::atomic<bool> stop{false};
    std::vector<std::thread> threads;
    for (int t = 0; t < 3; t++)
      threads.emplace_back([&, t] {
        std::string v(3000, 'v');
        for (uint64_t k = 0; !stop; k++) {
          int r = put(db.get(), k % 1500 * 4 + t, v);
          CHECK(!r || r == HashDB::ERROR_FULL);
        }
      });
    uint64_t end = g->submitted_ + g->data_size_ * 3 / 2;
    while (g->submitted_ < end) usleep(1000);
    CHECK(!db->reinitialize());
    stop = true;
    for (auto &t : threads) t.join();
    CHECK(!db->reinitialize() && get(db.get(), 0) == 1);
    check_used(db.get());
    CHECK(!g->used_keys_.size());
  }
  CHECK(!put(db.get(), 1, "one") && !db->close());
  db = open_database();
  CHECK(has(db.get(), 1, "one") && get(db.get(), 0) == 1);
}

// A buffer is not reused while a value is being read from it, and a value is not read from a buffer which was.
static void read_while_reusing() {
  auto db = open_db();
  Gen *g = ((HDB *)db.get())->slice_[0]->gen_[0].get();
  auto read = [&](std::function<void(int)> f) {
    std::vector<DataRead> reads;
    g->begin_read(1, reads, f);
    CHECK(reads.size() == 1);
    if (reads[0].from_disk) {
      g->read_from_disk(reads[0]);
      reads[0].data = g->finish_read(reads[0]);
    }
    Hits hits;
    CHECK(add_hit(reads[0].data, 1, hits) && hits.size() == 1);
    CHECK(std::string((char *)hits[0].data, hits[0].len) == "value");
    db->free_chunk(hits[0].data);
    return reads[0].from_disk;
  };
  auto reuse = [&](uint64_t k) {  // both of the buffers
    for (uint64_t i = 0; i < 4; i++) CHECK(!put(db.get(), k + i, std::string(5000, 'x'), Mode::Flush));
  };
  for (int at = 0; at < 3; at++) {
    CHECK(!put(db.get(), 1, "value"));
    int calls = 0;
    std::thread later;
    CHECK(read([&](int step) {
      if (step == at && !calls++) std::thread([&] {
          if (at < 2) return reuse(100 + 10 * at);
          // The buffer is pinned, so is not reused, but the values become durable and it is removed from the lookaside.
          later = std::thread([&] { reuse(120); });
          while (!index_has(g, 1)) usleep(100);
        }).join();
    }));
    if (later.joinable()) later.join();
    Hits hits;
    CHECK(!db->read(1, hits) && !db->remove(hits[0].data, Mode::Flush));
    db->free_chunk(hits[0].data);
  }
  // From when the state has been checked till the value has been copied.
  CHECK(!put(db.get(), 1, "value"));
  std::atomic<bool> reused{false};
  std::thread t;
  CHECK(!read([&](int step) {
    if (step != 3) return;
    t = std::thread([&] {
      reuse(200);
      reused = true;
    });
    while (!index_has(g, 1)) usleep(100);
    usleep(50000);
    CHECK(!reused);
  }));
  t.join();
}

// next() takes no lock, for a value in a write buffer or on disk.
static void next_without_lock() {
  auto db = HashDB::create();
  db->chain_collisions_ = true;
  CHECK(!db->slice(".", SIZE) && !db->open(HashDB::HDB_CHECK_HASH));
  CHECK(!put(db.get(), 1, "first", Mode::Flush) && !put(db.get(), 1, "second"));
  Gen *g = ((HDB *)db.get())->slice_[0]->gen_[0].get();
  auto newer = [&](const std::string &a, const std::string &b) {
    Hits hits, older;
    CHECK(!db->read(1, hits) && !hits.empty() && !db->next(1, hits[0].data, older) && older.size() == 1);
    CHECK(std::string((char *)hits[0].data, hits[0].len) == a);
    CHECK(std::string((char *)older[0].data, older[0].len) == b);
    for (auto &h : hits) db->free_chunk(h.data);
    for (auto &h : older) db->free_chunk(h.data);
  };
  {
    std::lock_guard<std::mutex> lock(g->mutex_);
    std::thread([&] { newer("second", "first"); }).join();
  }
  CHECK(!put(db.get(), 2, "", Mode::Flush));
  newer("second", "first");
  // the older one is also in the buffer
  Hits hits, older;
  for (auto v : {"z", "a", "b"}) CHECK(!put(db.get(), 3, v));
  CHECK(!db->read(3, hits) && hits.size() == 3);
  std::unique_lock<std::mutex> lock(g->mutex_);
  std::thread([&] {
    CHECK(!db->next(3, hits[2].data, older) && older.size() == 1 && !memcmp(older[0].data, "a", 1));
  }).join();
  lock.unlock();
  // each replaced the one before
  CHECK(!put(db.get(), 2, "", Mode::Flush) && has(db.get(), 3, "b"));
}

// Walk the chains of values while these are written, and move from the buffers to disk.
static void next_while_writing() {
  auto db = HashDB::create();
  db->chain_collisions_ = true;
  db->write_buffer_size_ = 64 << 10;
  CHECK(!db->slice(".", 256 << 20) && !db->open(HashDB::HDB_CHECK_HASH));
  const uint64_t KEYS = 20, APART = 1000;  // so that each has a sector of the index
  std::atomic<bool> stop{false};
  std::atomic<uint64_t> steps{0};
  std::vector<std::thread> threads;
  auto check = [](uint64_t k, const HashDB::Extent &e) {
    std::string v((char *)e.data, e.len);
    CHECK(v.size() > 1000 && v[0] == (char)('a' + k) && v == std::string(v.size(), v[0]));
  };
  for (uint64_t k = 0; k < KEYS; k++) CHECK(!put(db.get(), (k + 1) * APART, std::string(1001, 'a' + k), Mode::Flush));
  for (int t = 0; t < 4; t++)
    threads.emplace_back([&, t] {
      std::mt19937_64 rng(t);
      while (!stop) {
        uint64_t k = rng() % KEYS;
        Hits hits;
        CHECK(!db->read((k + 1) * APART, hits) && !hits.empty());
        for (auto &h : hits) check(k, h);
        for (int i = 0; i < 10 && !hits.empty(); i++) {
          Hits older;
          CHECK(!db->next((k + 1) * APART, hits.back().data, older));
          for (auto &h : hits) db->free_chunk(h.data);
          for (auto &h : older) check(k, h);
          steps += older.size();
          hits = older;
        }
        for (auto &h : hits) db->free_chunk(h.data);
      }
    });
  std::mt19937_64 rng(9);
  auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(4);
  for (int i = 0; i < 20000 && std::chrono::steady_clock::now() < deadline; i++) {
    uint64_t k = rng() % KEYS;
    CHECK(!put(db.get(), (k + 1) * APART, std::string(1001 + rng() % 4000, 'a' + k)));
  }
  while (!steps) usleep(100);
  stop = true;
  for (auto &t : threads) t.join();
}

// --- scan() and keep_

using Scanned = std::map<uint64_t, std::vector<std::string>>;

// Scan everything, and call a function between the parts.
static Scanned scan_all(HashDB *db, std::function<void()> between = {}) {
  Scanned found;
  auto scan = db->start_scan();
  CHECK(scan);
  while (true) {
    Hits values;
    const int r = db->scan(*scan, values);
    CHECK(r >= 0 && (r == 1) == values.empty());
    for (auto &v : values) {
      std::vector<uint64_t> keys;
      CHECK(!db->get_keys(v.data, keys));
      for (uint64_t k : keys) found[k].push_back(std::string((char *)v.data, v.len));
      db->free_chunk(v.data);
    }
    if (r) break;
    if (between) between();
  }
  Hits none;
  CHECK(db->scan(*scan, none) == 1 && none.empty());
  return found;
}

static void scan_finds_all() {
  for (auto retention : {Retention::Fifo, Retention::Cache, Retention::Database}) {
    ::unlink("cache.data");
    auto open = [&] { return open_cache(retention, [](HashDB *db) { db->write_buffer_size_ = 128 << 10; }); };
    auto db = open();
    CHECK(!db->reinitialize() && scan_all(db.get()).empty());
    Scanned expected;
    std::mt19937_64 rng(2);
    for (uint64_t k = 1; k < 1500; k++) {
      std::string v(rng() % (k % 20 ? 5000 : 90000), 'a' + k % 26);
      CHECK(!db->replace(k, v.data(), v.size()));
      expected[k] = {v};
    }
    for (uint64_t k = 1; k < 1500; k += 7) {  // most are on disk, and the last still in the buffer
      if (k % 2) {
        Hits hits;
        CHECK(!db->read(k, hits) && hits.size() == 1 && !db->remove(hits[0].data));
        db->free_chunk(hits[0].data);
        expected.erase(k);
      } else {
        std::string v = "replaced " + std::to_string(k);
        CHECK(!db->replace(k, v.data(), v.size()));
        expected[k] = {v};
      }
    }
    uint64_t several[] = {5000, 5001, 5002};
    CHECK(!db->write(several, 3, "several", 7));
    for (uint64_t k : several) expected[k] = {"several"};
    CHECK(scan_all(db.get()) == expected);
    CHECK(!db->close());
    db = open();
    CHECK(scan_all(db.get()) == expected);
    CHECK(!db->close());
  }
}

static bool is_kept(std::span<const uint8_t> v) { return v.size() && v[0] == 'K'; }

static std::unique_ptr<HashDB> open_keeping(std::function<bool(std::span<const uint8_t>)> keep) {
  return open_cache(Retention::Cache, [&](HashDB *db) {
    db->write_buffer_size_ = 128 << 10;
    db->keep_ = keep;
  });
}

// Writes no faster than the thread which keeps values, as otherwise some would be lost.
static void fill_slowly(HashDB *db, uint64_t bytes, uint64_t *n) {
  for (uint64_t b = 0; b < bytes; b += 256 << 10) {
    fill(db, 256 << 10, n);
    Gen *g = first_gen(db);
    std::unique_lock<std::mutex> lock(g->mutex_);
    while (g->space() < g->evacuate_ahead_ / 2) {  // bounded by the alarm
      lock.unlock();
      usleep(100);
      lock.lock();
    }
  }
}

static uint64_t skipped(Gen *g) {
  std::lock_guard<std::mutex> lock(g->mutex_);
  return g->keep_skipped_;
}

static void keep_values() {
  std::atomic<bool> is_over{false};
  auto db = open_keeping([&](auto v) { return !is_over && is_kept(v); });
  Gen *g = first_gen(db.get());
  const uint64_t KEPT = 400, OTHER = 1ull << 40;
  auto value = [](uint64_t k) { return "K" + std::string(k * 37 % 9000, 'a' + k % 26); };
  for (uint64_t k = 0; k < KEPT; k++) CHECK(!put(db.get(), OTHER + k, value(k)));
  CHECK(!put(db.get(), OTHER + KEPT, "lost"));
  uint64_t n = 0;
  auto pass = [&](int passes) {
    for (uint64_t end = g->submitted_ + passes * g->data_size_; g->submitted_ < end;) fill_slowly(db.get(), 1 << 20, &n);
  };
  pass(4);
  CHECK(!skipped(g));
  for (uint64_t k = 0; k < KEPT; k++) CHECK(has(db.get(), OTHER + k, value(k)));
  CHECK(get(db.get(), OTHER + KEPT) == 1);
  // It is not in memory which are kept.
  CHECK(!db->close());
  db = open_keeping([&](auto v) { return !is_over && is_kept(v); });
  g = first_gen(db.get());
  pass(2);
  for (uint64_t k = 0; k < KEPT; k += 2) CHECK(has(db.get(), OTHER + k, value(k)));
  is_over = true;
  pass(3);
  for (uint64_t k = 0; k < KEPT; k++) CHECK(get(db.get(), OTHER + k) == 1);
  CHECK(!db->close());
}

// If everything is to be kept then there is still space for what is new, and it does not move values without end.
static void keep_limit() {
  auto db = open_keeping([](auto) { return true; });
  Gen *g = first_gen(db.get());
  uint64_t n = 0;
  const uint64_t begin = g->submitted_;
  while (g->submitted_ < begin + 6 * g->data_size_) fill_slowly(db.get(), 1 << 20, &n);
  usleep(200000);
  const uint64_t moved = g->evacuated_bytes_, end = g->submitted_;
  printf("%lu of %lu written were moved\n", moved, end - begin);
  CHECK(moved > g->data_size_ && moved <= (end - begin) / 2 + g->data_size_ / 4);
  usleep(200000);
  CHECK(g->submitted_ == end && g->evacuated_bytes_ == moved);
  CHECK(!db->close());
}

// What is there all along is returned once, though it is moved during the scan.
static void scan_while_moving() {
  uint64_t n = 0;
  size_t moved_during = 0;
  auto db = open_keeping(is_kept);
  Gen *g = first_gen(db.get());
  const uint64_t KEPT = 600, KEY = 1ull << 40;
  auto value = [](uint64_t k) { return "K" + std::to_string(k) + std::string(k * 37 % 9000, 'a' + k % 26); };
  for (uint64_t k = 0; k < KEPT; k++) {
    CHECK(!put(db.get(), KEY + k, value(k)));
    if (k % 4 == 0) fill_slowly(db.get(), g->data_size_ / 300, &n);
  }
  for (int i = 0; i < 24; i++) {
    fill_slowly(db.get(), g->data_size_ / 7 * (i % 5), &n);
    const uint64_t begin = g->submitted_, before = g->evacuated_bytes_;
    // At different speeds, so that values are moved before the scan gets to them or after, though always in less than a pass.
    int step = 0;
    auto found = scan_all(db.get(), [&] {
      if (step++ % (1 + i % 3) == 0 && g->submitted_ < begin + g->data_size_ * 3 / 4)
        fill_slowly(db.get(), i % 4 ? 256 << 10 : 1 << 20, &n);
    });
    CHECK(g->submitted_ < begin + g->data_size_);
    moved_during += g->evacuated_bytes_ > before;
    for (uint64_t k = 0; k < KEPT; k++) {
      auto &f = found[KEY + k];
      if (f != std::vector<std::string>{value(k)})
        printf("scan %d key %lu found %zu times, get %d, skipped %lu\n", i, k, f.size(), get(db.get(), KEY + k), skipped(g));
      CHECK(f == std::vector<std::string>{value(k)});
    }
  }
  printf("values were moved during %zu scans\n", moved_during);
  CHECK(moved_during > 5 && !db->close());
}

static void scan_and_reinitialize() {
  auto db = open_cache();
  uint64_t n = 0;
  fill(db.get(), 8 << 20, &n);
  auto scan = db->start_scan();
  Hits values;
  CHECK(scan && !db->scan(*scan, values) && values.size());
  for (auto &v : values) db->free_chunk(v.data);
  values.clear();
  CHECK(!db->reinitialize() && db->scan(*scan, values) == 1 && values.empty());
  CHECK(!put(db.get(), 1, "new"));
  CHECK(db->scan(*scan, values) == 1 && scan_all(db.get()) == Scanned({{1, {"new"}}}));
  CHECK(!db->close());
}

static const std::map<std::string, void (*)()> tests = {
#define T(_t) {#_t, _t}
    T(random_keys),       T(index_full), T(index_drop_crash), T(index_drop_replacing), T(options_as_fields),    T(multiple_keys), T(value_sizes),  T(async_slices), T(write_copies),
    T(open_close),        T(periodic_sync),  T(data_per_index), T(slice_size),  T(return_codes), T(default_size),
    T(close_saves_index), T(chained),        T(write_error),   T(header_read_error),
    T(wrap_after_open),   T(durable_remove),  T(crash_after_wrap), T(lost_stay_lost), T(many_sync_callbacks),
    T(overwritten_during_read), T(smaller_size), T(reinitialize), T(reinitialize_concurrently),
    T(sector_sizes),      T(partly_filled_block), T(odd_buffer_size),
    T(read_before_overwrite), T(hashes), T(blake3_vectors), T(read_only), T(too_large),
    T(read_many),         T(read_many_errors), T(overwritten_before_submit), T(overwritten_after_submit),
    T(overwritten_torn),    T(new_file),
    T(reads_without_lock), T(never_missed), T(read_while_wrapping),
    T(read_while_cleaning), T(reinitialize_during_read), T(unverified_after_crash),
    T(changed_during_lookup), T(pass_during_lookup), T(unlocked_lookups), T(read_while_committing),
    T(clean_overflow), T(recover_full_sector), T(recover_both_logs), T(recover_large_values), T(recover_damaged_log), T(recover_closed_log),
    T(changing_lookaside), T(changing_buffer),
    T(changing_sector),    T(concurrent_writers), T(write_while_copying), T(serializer_throws),
    T(chain_while_copying), T(chain_after_throw), T(reinitialize_crash), T(index_before_data),
    T(move_record), T(move_in_log), T(move_while_copying), T(remove_moved), T(move_in_full_sector), T(move_while_reading),
    T(move_concurrently), T(move_crash),
    T(replace), T(replace_errors), T(replace_in_full_sector), T(replace_same_key), T(replace_while_copying), T(replace_concurrently), T(replace_crash),
    T(retention), T(cache_keeps), T(cache_limit), T(cache_does_not_wait), T(cache_close_waits), T(cache_other_key), T(cache_concurrently),
    T(database_keeps), T(database_full), T(database_corrupt), T(database_convert), T(database_concurrently),
    T(database_reinitialize),
    T(read_while_reusing), T(next_without_lock), T(next_while_writing),
    T(scan_finds_all), T(scan_while_moving), T(scan_and_reinitialize), T(keep_values), T(keep_limit),
#undef T
};

int main(int argc, char **argv) {
  std::vector<std::string> names;
  for (int i = 1; i < argc; i++) names.push_back(argv[i]);
  if (names.empty())
    for (auto &t : tests) names.push_back(t.first);
  struct Child {
    std::string name, dir;
    std::chrono::steady_clock::time_point start;
  };
  const size_t MAX_RUNNING = 12;  // more only wait for the disk, till they time out
  std::vector<std::pair<std::string, uint64_t>> runs;
  for (auto &name : names)
    for (uint64_t s : {0, 4096}) runs.push_back({name, s});
  std::map<pid_t, Child> children;
  int failed = 0;
  auto wait_for_one = [&] {
    int status;
    pid_t pid = wait(&status);
    if (pid < 0) return;
    auto &c = children[pid];
    const long ms = (std::chrono::steady_clock::now() - c.start) / std::chrono::milliseconds(1);
    if (!status) {
      printf("PASS: %s (%.1f s)\n", c.name.c_str(), ms / 1000.);
    } else {
      failed++;
      printf("FAIL: %s: %s %d (%.1f s)\n", c.name.c_str(), WIFSIGNALED(status) ? "signal" : "exit",
             WIFSIGNALED(status) ? WTERMSIG(status) : WEXITSTATUS(status), ms / 1000.);
      if (FILE *f = fopen((c.dir + "/log").c_str(), "r")) {
        char line[512];
        for (int n = 0; n < 40 && fgets(line, sizeof(line), f); n++) printf("    %s", line);
        fclose(f);
      }
    }
    std::error_code ignored;
    std::filesystem::remove_all(c.dir, ignored);  // made by mkdtemp() below
    children.erase(pid);
  };
  for (auto &[name, sector_size] : runs) {
    auto t = tests.find(name);
    if (t == tests.end()) {
      fprintf(stderr, "unknown test '%s'\n", name.c_str());
      return 1;
    }
    while (children.size() >= MAX_RUNNING) wait_for_one();
    char dir[] = "test_regress.XXXXXX";
    if (!mkdtemp(dir)) {
      perror("mkdtemp");
      return 1;
    }
    fflush(stdout);
    pid_t pid = fork();
    if (pid < 0) {
      perror("fork");
      return 1;
    }
    if (!pid) {
      if (chdir(dir) || !freopen("log", "w", stdout) || dup2(1, 2) < 0) _exit(1);
      setvbuf(stdout, nullptr, _IONBF, 0);
      alarm(TIMEOUT);
      sector = sector_size;
      t->second();
      exit(0);
    }
    children[pid] = {name + (sector_size ? " (4KB sectors)" : ""), dir, std::chrono::steady_clock::now()};
  }
  while (children.size()) wait_for_one();
  printf("%zu tests, %d failed\n", runs.size(), failed);
  return failed != 0;
}
