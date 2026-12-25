#include "batch_reader.h"
#include "gen.h"
#include "slice.h"

#if defined(__linux__) && __has_include(<linux/io_uring.h>)
#include <linux/io_uring.h>
#endif

#ifndef IORING_FEAT_RW_CUR_POS  // Linux 5.6, as is IORING_OP_READ

std::unique_ptr<BatchReader> BatchReader::create(HDB *) { return nullptr; }

#else

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <deque>
#include <poll.h>
#include <sys/eventfd.h>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <unistd.h>

// Weak so that the tests can intercept it, as they do pread().
extern "C" __attribute__((weak)) int hdb_io_uring_enter(int fd, unsigned to_submit, unsigned min_complete,
                                                        unsigned flags) {
  return syscall(SYS_io_uring_enter, fd, to_submit, min_complete, flags, nullptr, 0);
}

namespace {

const unsigned MAX_IN_FLIGHT = 256;  // by all threads
const unsigned MAX_PER_SUBMIT = 32;  // so that the first reads do not wait for all of the lookups
const size_t CHUNK_SIZE = 32;        // keys looked up by the same thread

struct Batch {
  std::vector<uint64_t> keys;
  HashDB::BatchReadCallback callback;
};

struct Chunk {
  std::shared_ptr<Batch> batch;
  size_t next, end;
};

struct KeyRead {
  std::shared_ptr<Batch> batch;
  size_t index;
  unsigned pending = 0;
  bool error = false, overwritten = false;
  std::vector<HashDB::Extent> hits;
};

struct Op {
  KeyRead *key_read;
  Gen *gen;
  DataRead read;
};

class Ring;

class UringReader : public BatchReader {
 public:
  explicit UringReader(HDB *hdb);
  ~UringReader() override;
  bool init();
  int read(std::span<const uint64_t> keys, HashDB::BatchReadCallback callback) override;
  void stop() override;

  HDB *hdb_;
  std::vector<std::unique_ptr<Ring>> rings_;
  std::vector<std::thread> threads_;
  std::atomic<size_t> outstanding_{0};  // keys for which the callback has not returned

  std::mutex mutex_;  // for these
  std::deque<Chunk> queue_;
  std::vector<Ring *> sleeping_;
  bool stopping_ = false;

  bool done() { return stopping_ && !outstanding_; }  // with the lock
  void wake_one();
  void wake_all();
};

// Each is used by one thread, other than wake().
class Ring {
 public:
  Ring(UringReader *reader, unsigned max_in_flight) : reader_(reader), max_in_flight_(max_in_flight) {}

  ~Ring() {
    if (sqes_ != MAP_FAILED) munmap(sqes_, sqes_size_);
    if (ring_ != MAP_FAILED) munmap(ring_, ring_size_);
    if (ring_fd_ >= 0) ::close(ring_fd_);
    if (event_fd_ >= 0) ::close(event_fd_);
  }

  bool init() {
    io_uring_params p{};
    ring_fd_ = syscall(SYS_io_uring_setup, max_in_flight_, &p);
    if (ring_fd_ < 0) return false;
    const unsigned needed = IORING_FEAT_SINGLE_MMAP | IORING_FEAT_NODROP | IORING_FEAT_RW_CUR_POS;
    if ((p.features & needed) != needed) return false;
    ring_size_ = std::max<size_t>(p.sq_off.array + p.sq_entries * sizeof(unsigned),
                                  p.cq_off.cqes + p.cq_entries * sizeof(io_uring_cqe));
    sqes_size_ = p.sq_entries * sizeof(io_uring_sqe);
    const int prot = PROT_READ | PROT_WRITE, flags = MAP_SHARED | MAP_POPULATE;
    ring_ = mmap(nullptr, ring_size_, prot, flags, ring_fd_, IORING_OFF_SQ_RING);
    sqes_ = mmap(nullptr, sqes_size_, prot, flags, ring_fd_, IORING_OFF_SQES);
    if (ring_ == MAP_FAILED || sqes_ == MAP_FAILED) return false;
    auto at = [&](unsigned offset) { return (unsigned *)((char *)ring_ + offset); };
    sq_head_ = at(p.sq_off.head);
    sq_tail_ = at(p.sq_off.tail);
    sq_mask_ = *at(p.sq_off.ring_mask);
    sq_entries_ = p.sq_entries;
    cq_head_ = at(p.cq_off.head);
    cq_tail_ = at(p.cq_off.tail);
    cq_mask_ = *at(p.cq_off.ring_mask);
    cqes_ = (io_uring_cqe *)at(p.cq_off.cqes);
    for (unsigned i = 0; i < sq_entries_; i++) at(p.sq_off.array)[i] = i;
    event_fd_ = eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
    if (event_fd_ < 0) return false;
    return !syscall(SYS_io_uring_enter, ring_fd_, 0, 0, 0, nullptr, 0);  // may be blocked separately
  }

  void wake() { eventfd_write(event_fd_, 1); }
  void run();

 private:
  UringReader *reader_;
  unsigned max_in_flight_;
  int ring_fd_ = -1, event_fd_ = -1;
  void *ring_ = MAP_FAILED, *sqes_ = MAP_FAILED;
  size_t ring_size_ = 0, sqes_size_ = 0;
  unsigned *sq_head_, *sq_tail_, sq_mask_, sq_entries_, *cq_head_, *cq_tail_, cq_mask_;
  io_uring_cqe *cqes_;

  Chunk chunk_{};           // being looked up, if any
  std::deque<Op *> ready_;  // looked up, to be submitted
  unsigned in_flight_ = 0;
  bool polling_ = false, reported_ = false;
  std::vector<DataRead> reads_;

  bool next_chunk() {
    if (chunk_.batch) return true;
    std::lock_guard<std::mutex> lock(reader_->mutex_);
    if (reader_->queue_.empty()) return false;
    chunk_ = std::move(reader_->queue_.front());
    reader_->queue_.pop_front();
    return true;
  }

  void look_up_next_key() {
    auto k = new KeyRead;
    k->batch = chunk_.batch;
    k->index = chunk_.next++;
    uint64_t key = k->batch->keys[k->index];
    if (chunk_.next == chunk_.end) chunk_.batch = nullptr;
    k->pending = 1;  // till all have been started
    for (const auto &s : reader_->hdb_->slice_)
      for (const auto &g : s->gen_) {
        reads_.clear();
        g->begin_read(key, reads_);
        for (auto &r : reads_) {
          if (r.from_disk) {
            k->pending++;
            ready_.push_back(new Op{k, g.get(), r});
          } else
            k->error = !add_hit(r.data, key, k->hits) || k->error;
          k->overwritten = k->overwritten || r.overwritten;
        }
      }
    finish(k);
  }

  // Something was overwritten during the read, but may have been moved.  This is rare, so do not use io_uring.
  void read_again(KeyRead *k) {
    for (auto &hit : k->hits) delete_aligned(PTR_TO_DATA(hit.data));
    k->hits.clear();
    k->error = false;
    for (const auto &s : reader_->hdb_->slice_) k->error = s->read(k->batch->keys[k->index], k->hits) < 0 || k->error;
  }

  void finish(KeyRead *k) {
    if (--k->pending) return;
    if (k->overwritten) read_again(k);
    int result = k->error ? -1 : k->hits.empty();  // before these are moved
    k->batch->callback(k->index, result, std::move(k->hits));
    delete k;
    if (!--reader_->outstanding_) {
      std::lock_guard<std::mutex> lock(reader_->mutex_);
      if (reader_->done()) reader_->wake_all();
    }
  }

  io_uring_sqe *get_sqe() {
    if (*sq_tail_ - __atomic_load_n(sq_head_, __ATOMIC_ACQUIRE) >= sq_entries_) return nullptr;
    auto sqe = &((io_uring_sqe *)sqes_)[*sq_tail_ & sq_mask_];
    memset(sqe, 0, sizeof(*sqe));
    return sqe;
  }

  void put_sqe() { __atomic_store_n(sq_tail_, *sq_tail_ + 1, __ATOMIC_RELEASE); }

  void poll_event() {  // completes when there is something in the queue while sleeping
    io_uring_sqe *sqe = polling_ ? nullptr : get_sqe();
    if (!sqe) return;
    sqe->opcode = IORING_OP_POLL_ADD;
    sqe->fd = event_fd_;
    sqe->poll_events = POLLIN;
    sqe->user_data = 0;
    put_sqe();
    polling_ = true;
  }

  // Returns false if there is no space for more.
  bool prepare(Op *op) {
    io_uring_sqe *sqe = in_flight_ < max_in_flight_ ? get_sqe() : nullptr;
    if (!sqe) return false;
    sqe->opcode = IORING_OP_READ;
    sqe->fd = op->gen->slice_->fd_;
    sqe->off = op->read.start;
    sqe->addr = (uint64_t)(uintptr_t)op->read.buf;
    sqe->len = op->read.bytes;
    sqe->user_data = (uint64_t)(uintptr_t)op;
    put_sqe();
    in_flight_++;
    return true;
  }

  void complete(Op *op, int result) {
    KeyRead *k = op->key_read;
    Data *d = op->gen->end_read(op->read, result >= 0 && (uint64_t)result == op->read.bytes);
    if (d && d != BAD_DATA) op->gen->refresh(op->read, k->batch->keys[k->index]);
    k->error = !add_hit(d, k->batch->keys[k->index], k->hits) || k->error;
    k->overwritten = k->overwritten || op->read.overwritten;
    delete op;
    finish(k);
  }

  void reap() {
    unsigned head = *cq_head_;
    while (head != __atomic_load_n(cq_tail_, __ATOMIC_ACQUIRE)) {
      io_uring_cqe cqe = cqes_[head++ & cq_mask_];
      __atomic_store_n(cq_head_, head, __ATOMIC_RELEASE);
      if (!cqe.user_data) {
        eventfd_t unused;
        eventfd_read(event_fd_, &unused);
        polling_ = false;
        continue;
      }
      in_flight_--;
      complete((Op *)(uintptr_t)cqe.user_data, cqe.res);
    }
  }
};

void Ring::run() {
  while (true) {
    bool full = false;
    for (unsigned n = 0; n < MAX_PER_SUBMIT && !full; n++) {
      if (ready_.empty()) {
        if (!next_chunk()) break;
        look_up_next_key();
      }
      while (!ready_.empty() && !full) {
        if (prepare(ready_.front()))
          ready_.pop_front();
        else
          full = true;
      }
    }
    bool sleep = false;
    if (!full && !chunk_.batch) {
      std::lock_guard<std::mutex> lock(reader_->mutex_);
      if (reader_->queue_.empty()) {
        if (reader_->done()) return;
        sleep = true;
        reader_->sleeping_.push_back(this);
      }
    }
    poll_event();
    unsigned to_submit = *sq_tail_ - __atomic_load_n(sq_head_, __ATOMIC_ACQUIRE);
    if (hdb_io_uring_enter(ring_fd_, to_submit, full || sleep, IORING_ENTER_GETEVENTS) < 0 && errno != EINTR) {
      // short of resources, try again
      if (errno != EAGAIN && errno != EBUSY && !reported_) {
        reader_->hdb_->err("io_uring error, errno %d", errno);
        reported_ = true;
      }
      usleep(1000);
    }
    if (sleep) {
      std::lock_guard<std::mutex> lock(reader_->mutex_);
      std::erase(reader_->sleeping_, this);
    }
    reap();
  }
}

UringReader::UringReader(HDB *hdb) : hdb_(hdb) {}
UringReader::~UringReader() { stop(); }

bool UringReader::init() {
  unsigned n = std::clamp<unsigned>(hdb_->io_uring_threads_, 1, MAX_IN_FLIGHT);
  for (unsigned i = 0; i < n; i++) {
    rings_.push_back(std::make_unique<Ring>(this, MAX_IN_FLIGHT / n));
    if (!rings_.back()->init()) return false;
  }
  for (auto &r : rings_) threads_.emplace_back([ring = r.get()] { ring->run(); });
  return true;
}

int UringReader::read(std::span<const uint64_t> keys, HashDB::BatchReadCallback callback) {
  if (keys.empty()) return 0;
  auto batch = std::make_shared<Batch>();
  batch->keys.assign(keys.begin(), keys.end());
  batch->callback = std::move(callback);
  std::lock_guard<std::mutex> lock(mutex_);
  if (done()) return -1;
  outstanding_ += keys.size();
  for (size_t i = 0; i < keys.size(); i += CHUNK_SIZE) {
    queue_.push_back({batch, i, std::min(i + CHUNK_SIZE, keys.size())});
    wake_one();
  }
  return 0;
}

void UringReader::stop() {
  {
    std::lock_guard<std::mutex> lock(mutex_);
    stopping_ = true;
    wake_all();
  }
  for (auto &t : threads_) t.join();
  threads_.clear();
}

void UringReader::wake_one() {
  if (sleeping_.empty()) return;
  sleeping_.back()->wake();
  sleeping_.pop_back();
}

void UringReader::wake_all() {
  while (!sleeping_.empty()) wake_one();
}

}  // namespace

std::unique_ptr<BatchReader> BatchReader::create(HDB *hdb) {
  auto r = std::make_unique<UringReader>(hdb);
  if (!r->init()) return nullptr;
  return r;
}

#endif
