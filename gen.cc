/*
  Copyright 2003-2022 John Plevyak, All Rights Reserved
*/

#include "gen.h"
#include "hdb.h"
#include "slice.h"
#include "prime.h"

#include <algorithm>
#include <cerrno>
#include <cinttypes>
#include <assert.h>
#include <stdlib.h>
#include <new>
#include <stdexcept>
#include <unistd.h>
#include <stdio.h>
#include <cstdarg>
#include <sys/types.h>
#include <sys/stat.h>
#include <sys/mman.h>
#include <fcntl.h>
#include <cstring>
#include <chrono>
#include <limits>
#include <thread>
#include <unordered_set>

inline HDB *Gen::hdb() { return slice_->hdb_; }

void WriteBuffer::init(Gen *g, int i) { gen_ = g; }

void Gen::init_debug_log() {
  char debug_log_filename[256];
  strcpy(debug_log_filename, DEBUG_LOG_FILENAME);
  snprintf(debug_log_filename + strlen(debug_log_filename), sizeof(debug_log_filename) - strlen(debug_log_filename),
           "%d.%d", slice_->islice_, igen_);
  ::truncate(debug_log_filename, DEBUG_LOG_SIZE);
#ifndef O_NOATIME
#define O_NOATIME 0
#endif
  int debug_log_fd = ::open(debug_log_filename, O_RDWR | O_CREAT | O_NOATIME, 00660);
  assert(debug_log_fd > 0);
  debug_log_ptr_ = debug_log_ =
      (char *)mmap(0, DEBUG_LOG_SIZE, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_NORESERVE, debug_log_fd, 0);
  ::close(debug_log_fd);
}

Gen::Gen(Slice *aslice, int aigen) {
  mutex_.lock();
  // memset((void*)this, 0, sizeof(*this)); // Unsafe for non-POD types
  slice_ = aslice;
  igen_ = aigen;

  for (int i = 0; i < LOG_BUFFERS; i++) lbuf_[i].init(this, i);
  for (int i = 0; i < WRITE_BUFFERS; i++) wbuf_[i].init(this, i);
#ifdef DEBUG_LOG
  init_debug_log();
#endif
  mutex_.unlock();
}

inline ssize_t Gen::pwrite(int fd, const void *buf, size_t count, off_t offset) {
  if (!hdb()->read_only_) {
    return ::pwrite(fd, buf, count, offset);
  } else
    return count;
}

// Make completed writes durable.  Call without the lock.
int Gen::datasync() {
  if (hdb()->read_only_ || !::fdatasync(slice_->fd_)) return 0;
  // The state of the unsynced writes is now unknown, retrying does not help.
  hdb()->err("unable to sync, errno %d gen %d '%s'", errno, igen_, slice_->pathname_);
  io_error_ = true;
  return -1;
}

// Wait for a change in state.  The caller holds the lock.
void Gen::wait() {
  std::unique_lock<std::mutex> lock(mutex_, std::adopt_lock);
  write_condition_.wait(lock);
  lock.release();
}

inline ssize_t Gen::pread(int fd, void *buf, size_t count, off_t offset) {
  // printf("pread %lld %lld\n", (long long int)count, (long long int)offset);
  return ::pread(fd, buf, count, offset);
}

#ifdef DEBUG_LOG
void Gen::debug_log_it(uint64_t key, const Index *i, int tag) {
  if (hdb()->read_only_) return;
  DebugLogEntry *e = (DebugLogEntry *)debug_log_ptr_;
  e->key_ = key;
  e->set_tag(tag);
  assert(tag);
  assert(e->get_tag() == tag);
  e->set_i((Index *)i);
  assert(e->get_i() == i);
  // printf("%s %llu %p\n", DEBUG_LOG_TYPE_NAME[e->get_tag()], e->key_, e->get_i());
  debug_log_ptr_ += sizeof(DebugLogEntry);
  if (debug_log_ptr_ - debug_log_ + sizeof(DebugLogEntry) > DEBUG_LOG_SIZE) {
    debug_log_ptr_ = debug_log_;
    printf("rolling debug_log %d %d\n", slice_->islice_, igen_);
  } else
    memset(debug_log_ptr_, 0, sizeof(DebugLogEntry));
}
#else
void Gen::debug_log_it(uint64_t key, const Index *i, int tag) {}
// #define debug_log_it(a, b, c) // Already defined as empty if needed or just use function
#endif

const static char *DEBUG_LOG_TYPE_NAME[] = {"empty ", "set   ", "delete ", "ins la",
                                            "del la", "inskey", "delkey",  "write "};

void Gen::dump_debug_log() {
  if (!debug_log_) return;  // only with DEBUG_LOG
  char *p = debug_log_;
  while (p - debug_log_ + sizeof(DebugLogEntry) < DEBUG_LOG_SIZE) {
    DebugLogEntry *e = (DebugLogEntry *)p;
    if (!e->get_tag()) break;
    printf("%s %llu %p\n", DEBUG_LOG_TYPE_NAME[e->get_tag()], (unsigned long long)e->key_, e->get_i());
    p += sizeof(DebugLogEntry);
  }
}

void Gen::alloc_header() {
  if (!header_) header_ = (Header *)new_aligned(SAFE_BLOCK_SIZE);
  memset(header_, 0, SAFE_BLOCK_SIZE);
  if (!sync_header_) sync_header_ = (Header *)new_aligned(SAFE_BLOCK_SIZE);
  memset(sync_header_, 0, SAFE_BLOCK_SIZE);
}

void Gen::set_header_offset() {
  header_offset_ = size_ * igen_;
  if (slice_->is_raw_) header_offset_ += SAFE_BLOCK_SIZE;  // don't overwrite MBR
}

int Gen::compute_sizes(uint64_t asize, uint32_t data_per_index) {
  if (!asize) {
    uint64_t tmp = slice_->size_;
    tmp = ROUND_DOWN_SAFE_BLOCK_SIZE(tmp / slice_->gen_.size());
    if (slice_->is_raw_)  // don't overwrite MBR
      tmp -= SAFE_BLOCK_SIZE;
    asize = tmp;
  }
  size_ = asize;
  set_header_offset();
  if (size_ < 2 * SAFE_BLOCK_SIZE || !data_per_index) {
    hdb()->err("invalid size for gen %d '%s'", igen_, slice_->pathname_);
    return -1;
  }
  // compute buckets
  uint64_t s = size_;
  s -= SAFE_BLOCK_SIZE;  // header
  uint64_t i = s / data_per_index;
  if (i > MAX_INDEX_SIZE / sizeof(Index)) {
    hdb()->err("index too large for gen %d '%s', use a smaller size or a larger init_data_per_index_", igen_,
               slice_->pathname_);
    return -1;
  }
  int sectors = i / ELEMENTS_PER_SECTOR;
  buckets_ = sectors * BUCKETS_PER_SECTOR;
  buckets_ = next_higher_prime(buckets_);
  sectors = (buckets_ + 5) / 6;
  // compute index length
  i = sectors;
  i *= ELEMENTS_PER_SECTOR;
  i *= sizeof(Index);
  assert(8 == sizeof(Index));
  index_size_ = ROUND_TO(i, SAFE_BLOCK_SIZE);
  index_parts_ = ROUND_DIV(index_size_, INDEX_BYTES_PER_PART);
  log_size_ = index_size_;
  log_buffer_size_ = hdb()->write_buffer_size_ < log_size_ ? hdb()->write_buffer_size_ : log_size_;
  // compute offsets
  index_offset_ = header_offset_ + SAFE_BLOCK_SIZE;
  log_offset_[0] = index_offset_ + index_size_;
  log_offset_[1] = log_offset_[0] + log_size_;
  data_offset_ = log_offset_[1] + log_size_;
  // compute data length
  uint64_t overhead = data_offset_ - header_offset_;  // header, index and both logs
  if (size_ < overhead + hdb()->write_buffer_size_) {
    hdb()->err("size too small for gen %d '%s'", igen_, slice_->pathname_);
    return -1;
  }
  data_size_ = ROUND_DOWN_SAFE_BLOCK_SIZE(size_ - overhead);
  // One which was created before this was checked can still be read.
  if (data_size_ > MAX_DATA_SIZE && !hdb()->read_only_) {
    hdb()->err("size too large for gen %d '%s', the most is 2TB", igen_, slice_->pathname_);
    return -1;
  }
  // printf("index_size = %llu data_size = %llu data_offset = %llu\n", index_size_, data_size_, data_offset_);
  return 0;
}

int Gen::init_header(bool keep_layout) {
  uint64_t serial = std::chrono::high_resolution_clock::now().time_since_epoch().count();
  uint32_t data_per_index = hdb()->init_data_per_index_;
  uint32_t retention = keep_layout ? header_->retention_ : RETENTION_FIFO;
  if (hdb()->retention_ != HashDB::Retention::Stored)
    retention = (int)hdb()->retention_ - (int)HashDB::Retention::Fifo;
  if (keep_layout) {  // and never go back to earlier serials
    data_per_index = header_->data_per_index_;
    serial = std::max<uint64_t>(serial, header_->write_serial_ + RECOVERY_SERIAL_SKIP);
  } else if (compute_sizes(0, data_per_index))
    return -1;
  // setup header
  alloc_header();
  header_->magic_ = HDB_MAGIC;
  header_->major_version_ = version_for(retention);
  header_->minor_version_ = HDB_MINOR_VERSION;
  header_->write_position_ = 0;
  header_->index_serial_ = (int32_t)time(NULL);
  // semi-monotonic, semi-random for fast clearing
  header_->write_serial_ = serial;
  header_->phase_ = 0;
  header_->data_per_index_ = data_per_index;
  header_->size_ = size_;
  header_->generations_ = slice_->gen_.size();
  header_->retention_ = retention;
  memcpy(sync_header_, header_, SAFE_BLOCK_SIZE);
  return 0;
}

int Gen::load_header() {
  alloc_header();
  if (pread(slice_->fd_, header_, SAFE_BLOCK_SIZE, header_offset_) != SAFE_BLOCK_SIZE) return -1;
  return 0;
}

void Gen::free_header() {
  if (header_) {
    delete_aligned(header_);
    header_ = 0;
  }
  if (sync_header_) {
    delete_aligned(sync_header_);
    sync_header_ = 0;
  }
}

void Gen::snap_header() {
  memcpy(sync_header_, header_, SAFE_BLOCK_SIZE);
  sync_header_->write_position_ = committed_write_position_;
  sync_header_->write_serial_ = committed_write_serial_;
  sync_header_->phase_ = committed_phase_;
  snap_total_ = committed_;
}

// Set the committed position, on starting a new pass over the data area dropping
// the entries for the data which the previous pass has overwritten.
void Gen::set_committed(uint64_t position, uint64_t serial, uint32_t phase) {
  if (phase != committed_phase_) {
    // Readers do not have the lock.  They see the end of the pass until all of the sectors have been cleaned, as
    // after that the entries from the pass before it would seem to be from this one.
    committed_write_position_ = data_size_;
    committed_ = ++committed_pass_ * data_size_;
    for (int s = 0; s < sectors(); s++) clean_unlocked_sector(s);
    if (header_->unverified_) header_->unverified_--;
  }
  committed_write_position_ = position;
  committed_write_serial_ = serial;
  committed_phase_ = phase;
  committed_ = committed_pass_ * data_size_ + position;
}

// Nothing is outstanding: everything up to the position in the header is on disk.  The pass must be even, and not 0 as
// the entries may be for the one before.
void Gen::init_committed(uint64_t pass) {
  committed_write_position_ = header_->write_position_;
  committed_write_serial_ = submitted_serial_ = synced_serial_ = header_->write_serial_;
  committed_phase_ = header_->phase_;
  committed_pass_ = pass + committed_phase_;
  committed_ = submitted_ = committed_pass_ * data_size_ + committed_write_position_;
}

void Gen::free_index() {
  sector_state_.reset();
  if (raw_index_) {
    delete_aligned(raw_index_);
    raw_index_ = 0;
  }
  if (index_dirty_marks_) {
    delete[] index_dirty_marks_;
    index_dirty_marks_ = 0;
  }
  if (sync_buffer_) {
    delete_aligned(sync_buffer_);
    sync_buffer_ = 0;
  }
}

void Gen::free_bufs() {
  for (int i = 0; i < LOG_BUFFERS; i++) {
    if (lbuf_[i].start_) {
      delete_aligned(lbuf_[i].start_);
      lbuf_[i].start_ = 0;
    }
  }
  for (int i = 0; i < WRITE_BUFFERS; i++) {
    if (wbuf_[i].start_) {
      delete_aligned(wbuf_[i].start_);
      wbuf_[i].start_ = 0;
    }
  }
}

void Gen::alloc_index() {
  free_index();
  assert(index_size_);
  raw_index_ = new_aligned(index_size_);
  sector_state_ = std::make_unique<std::atomic<uint64_t>[]>(sectors());
  index_dirty_marks_ = new uint8_t[index_parts_];
  sync_buffer_ = (uint8_t *)new_aligned(INDEX_BYTES_PER_PART);
}

void Gen::init_index() {
  used_ = pending_used_ = 0;
  used_keys_.clear();
  if (!opened_) {  // otherwise it may be in use, and is the same size
    alloc_index();
    memset(raw_index_, 0, index_size_);
  }
  memset(index_dirty_marks_, 1, index_parts_);
  pending_inserts_.clear();
  for (int i = 0; i < INDEX_LOCKS; i++) {
    std::lock_guard<std::mutex> lock(shard_[i].mutex);
    for (int s = i; s < sectors(); s += INDEX_LOCKS) init_sector(s);
  }
  lookaside_free_ = lookaside_count_ = 0;
  lookaside_unused_ = 1;
}

// Call with the mutex of the shard.
void Gen::init_sector(int s) {
  uint64_t state = sector_state_[s] & ~SECTOR_LOOKASIDE;
  sector_state_[s].store(state + SECTOR_CHANGE, std::memory_order_relaxed);
  int first = sector_to_first_element(s);
  for (int e = first; e < first + ELEMENTS_PER_SECTOR; e++) set_index(e, Index(0, 0, 0, 0, 0));
  set_freelist_present(s, 1);
  set_freelist_head(s, 0);
  for (int i = 0; i < FREELIST_SIZE; i++)
    set_next(overflow_element(s, i), i != FREELIST_SIZE - 1 ? i + 1 : i);  // terminate with self pointer
  sector_state_[s].store(state + 2 * SECTOR_CHANGE, std::memory_order_release);
}

int Gen::_init(bool keep_layout) {
  if (init_header(keep_layout)) return -1;
  init_index();
  init_committed();
  header_->clean_ = 1;
  return checkpoint();
}

int Gen::init() {
  std::lock_guard<std::mutex> lock(mutex_);
  return opened_ ? reinit() : _init();
}

// The header on disk, which may be used before opening.
int Gen::read_disk_header(Header *h) {
  if (!opened_) {
    size_ = ROUND_DOWN_SAFE_BLOCK_SIZE(slice_->size_ / slice_->gen_.size());
    set_header_offset();
  }
  if (pread(slice_->fd_, h, SAFE_BLOCK_SIZE, header_offset_) == SAFE_BLOCK_SIZE) return 0;
  hdb()->err("unable to read header for gen %d '%s'", igen_, slice_->pathname_);
  return -1;
}

// Change only this in the header on disk, and make it durable.  There is nothing to do if there is no database there.
int Gen::set_clearing(uint32_t clearing) {
  std::lock_guard<std::mutex> lock(mutex_);
  begin_index_sync();  // nothing else writes the header
  Header *h = (Header *)new_aligned(SAFE_BLOCK_SIZE);
  int r = read_disk_header(h);
  if (!r && h->magic_ == HDB_MAGIC && h->major_version_ == version_for(h->retention_)) {
    h->clearing_ = clearing;
    if (pwrite(slice_->fd_, h, SAFE_BLOCK_SIZE, header_offset_) != (ssize_t)SAFE_BLOCK_SIZE || datasync()) {
      hdb()->err("unable to save header for gen %d '%s'", igen_, slice_->pathname_);
      r = -1;
    }
    if (opened_) header_->clearing_ = sync_header_->clearing_ = r ? 0 : clearing;  // it may be written again before then
  }
  delete_aligned(h);
  end_index_sync();
  return r;
}

// Discard everything, including what has not been written yet, while other threads may be using the database.
int Gen::reinit() {
  if (hdb()->read_only_) return -1;
  auto busy = [&] {
    for (auto &b : wbuf_)
      if (b.writing_) return true;
    for (auto &b : lbuf_)
      if (b.writing_) return true;
    return fsyncing_ || syncing_ || log_writing_;
  };
  while (true) {
    if (closed_log_ >= 0) {  // nothing writes it now, and what it is for is discarded
      WriteBuffer &b = lbuf_[closed_log_];
      b.cur_ = b.start_ + sizeof(LogHeader);
      b.writing_ = 0;
      closed_log_ = -1;
    }
    if (!busy()) break;
    wait();
  }
  for (auto &b : wbuf_) wait_for_writers(b);  // which do not need the lock
  // The lock is released while writing the index, make writers wait.
  for (auto &b : wbuf_) b.writing_ = 1;
  for (auto &b : lbuf_) b.writing_ = 1;
  io_error_ = false;
  init_header(true);
  init_index();
  // Skip at least one entire pass, as reads in progress are of data which is gone.  Only after the index was cleared,
  // as the old entries would seem to be for the pass which was skipped.
  init_committed((submitted_ / data_size_ + 3) & ~1ull);
  evacuated_ = submitted_.load();
  evacuate_epoch_++;
  evacuate_condition_.notify_all();
  for (auto &b : wbuf_) wait_for_readers(b);
  reset_buffers();
  int r = checkpoint();
  for (auto &b : wbuf_) b.writing_ = 0;
  for (auto &b : lbuf_) b.writing_ = 0;
  write_condition_.notify_all();
  return r;
}

// Start with empty buffers at the position in the header.
void Gen::reset_buffers() {
  const uint64_t none = std::numeric_limits<uint64_t>::max();  // short circuit test in Gen::begin_read
  for (auto &b : lbuf_) {
    b.offset_ = none;
    b.cur_ = b.start_ + sizeof(LogHeader);
    b.committed_write_serial_ = 0;
  }
  cur_log_ = 0;
  closed_log_ = -1;
  log_begin_ = submitted_;
  log_position_ = 0;
  for (auto &b : wbuf_) {
    b.offset_ = b.next_offset_ = none;
    b.cur_ = b.start_;
    b.next_phase_ = 0;
  }
  cur_write_ = 0;
  wbuf_[cur_write_].offset_ = data_offset_ + header_->write_position_;
  wbuf_[cur_write_].phase_ = header_->phase_;
}

static void hash_data(Data *d, uint8_t *hash) {
  blake3_hasher hasher;
  blake3_hasher_init(&hasher);
  blake3_hasher_update(&hasher, d, d->hash_ - (uint8_t *)d);
  // from the chain to the end of the block
  blake3_hasher_update(&hasher, d->chain_, (uint8_t *)d + size_to_length(d->size_) - (uint8_t *)d->chain_);
  blake3_hasher_finalize(&hasher, hash, BLAKE3_OUT_LEN);
}

static bool verify_data_hash(Data *d) {
  uint8_t hash[BLAKE3_OUT_LEN];
  hash_data(d, hash);
  return !memcmp(hash, d->hash_, BLAKE3_OUT_LEN);
}

static void hash_log(LogHeader *h, uint8_t *hash) {
  blake3_hasher hasher;
  blake3_hasher_init(&hasher);
  blake3_hasher_update(&hasher, h + 1, h->length_ - sizeof(LogHeader));
  blake3_hasher_finalize(&hasher, hash, BLAKE3_OUT_LEN);
}

// The header on disk is a position for which all earlier data is in the index on disk.  The index
// may also have later changes, replaying these is harmless.  The previous log has the index entries for
// the data which follows, and the current one continues from there.  From the last log record on they are
// recovered from the data itself.
int Gen::recovery() {
  init_committed();
  if (recover_log(log_phase()) || recover_log(!log_phase()) || recover_data()) return -1;
  // It was read, but if only the process crashed then it may not be durable.  See write_index_part().
  if (datasync()) return -1;
  header_->write_position_ = committed_write_position_;
  header_->write_serial_ = committed_write_serial_;
  header_->phase_ = committed_phase_;
  return 0;
}

int Gen::recover_log(int log) {
  int ret = 0;
  // All records in a log are relative to the same header.  For the previous log that is the one on disk.  For the current
  // one it was not written yet, so take it from the first record, but not if that is left from before the one on disk.
  bool first = log != log_phase();
  uint64_t base_position = header_->write_position_, base_serial = header_->write_serial_;
  uint32_t base_phase = header_->phase_;
  uint64_t size = ROUND_TO(log_buffer_size_, SAFE_BLOCK_SIZE);
  uint8_t *buf = (uint8_t *)new_aligned(size);
  for (uint64_t pos = 0; pos < log_size_;) {
    // The records are not aligned if these were written with a smaller block size.
    uint64_t start = ROUND_DOWN(pos, block_size()), skip = pos - start;
    uint64_t bytes = std::min(size, log_size_ - start);
    if (pread(slice_->fd_, buf, bytes, log_offset_[log] + start) != (ssize_t)bytes) {
      hdb()->err("unable to read log for gen %d '%s'", igen_, slice_->pathname_);
      ret = -1;
      break;
    }
    LogHeader *h = (LogHeader *)(buf + skip);
    if (first && h->magic_ == LOG_MAGIC && h->last_write_serial_ >= base_serial) {
      base_position = h->last_write_position_;
      base_serial = h->last_write_serial_;
      base_phase = h->initial_phase_;
    }
    if (h->magic_ != LOG_MAGIC || h->initial_phase_ != base_phase || h->last_write_position_ != base_position ||
        h->last_write_serial_ != base_serial || h->length_ < sizeof(LogHeader) || h->length_ > log_size_ - pos)
      break;
    if (h->length_ > bytes - skip) {  // more than is in the buffer
      size = ROUND_TO(skip + h->length_, SAFE_BLOCK_SIZE);
      delete_aligned(buf);
      buf = (uint8_t *)new_aligned(size);
      continue;
    }
    uint8_t hash[BLAKE3_OUT_LEN];
    hash_log(h, hash);
    if (memcmp(hash, h->hash_, BLAKE3_OUT_LEN)) break;  // the write was interrupted
    uint64_t len = h->size_ ? h->size_ : ROUND_TO((uint64_t)h->length_, ATOMIC_WRITE_SIZE);
    if (len < h->length_ || len % ATOMIC_WRITE_SIZE) break;
    if (h->first_serial_ > committed_write_serial_) break;  // the record before this one was lost
    first = false;
    pos += len;
    if (h->write_serial_ <= committed_write_serial_) continue;  // all are in the index on disk
    set_committed(h->write_position_, h->write_serial_, h->final_phase_);
    for (uint8_t *b = (uint8_t *)(h + 1), *end = (uint8_t *)h + h->length_; b + sizeof(LogEntry) <= end;) {
      LogEntry *e = (LogEntry *)b;
      if (e->nkeys_ > (uint64_t)(end - b) / sizeof(uint64_t) || b + e->size() > end) break;
      commit_log_entry(e);
      b += e->size();
    }
  }
  delete_aligned(buf);
  return ret;
}

int Gen::recover_data() {
  int ret = 0;
  uint64_t size = std::min(ROUND_TO(2 * hdb()->write_buffer_size_, SAFE_BLOCK_SIZE), data_size_);
  uint8_t *buf = (uint8_t *)new_aligned(size);
  uint64_t start = 0, bytes = 0;  // the part of the data area in buf
  while (1) {
    uint64_t pos = committed_write_position_;
    if (pos >= data_size_) {
      set_committed(0, committed_write_serial_, !committed_phase_);
      continue;
    }
    // Get at least the header, and then the rest of the record.
    uint64_t need = ATOMIC_WRITE_SIZE;
    Data *d;
    while (1) {
      if (pos < start || pos + need > start + bytes) {
        start = ROUND_DOWN(pos, block_size());
        if (pos + need > start + size) {
          size = ROUND_TO(pos + need - start, SAFE_BLOCK_SIZE);
          delete_aligned(buf);
          buf = (uint8_t *)new_aligned(size);
        }
        bytes = std::min(size, data_size_ - start);
        if (pread(slice_->fd_, buf, bytes, data_offset_ + start) != (ssize_t)bytes) {
          hdb()->err("unable to read data for gen %d '%s'", igen_, slice_->pathname_);
          ret = -1;
          goto Lreturn;
        }
      }
      d = (Data *)(buf + (pos - start));
      if (need > ATOMIC_WRITE_SIZE) break;
      need = size_to_length(d->size_);
      if (d->magic_ != DATA_MAGIC || !need || need > data_size_ - pos) goto Lreturn;
      if (d->padding_ || need == ATOMIC_WRITE_SIZE) break;
    }
    uint64_t len = size_to_length(d->size_);
    if (check_data(d, pos, len, pos / ATOMIC_WRITE_SIZE, 1)) goto Lreturn;
    if (d->padding_) {  // has the serial of the last record
      if (d->write_serial_ != committed_write_serial_ - 1) goto Lreturn;
      set_committed(pos + len, committed_write_serial_, committed_phase_);
      continue;
    }
    if (d->write_serial_ != committed_write_serial_ || d->phase_ != committed_phase_) goto Lreturn;
    if (!verify_data_hash(d)) goto Lreturn;  // the write was interrupted
    set_committed(pos + len, committed_write_serial_ + 1, committed_phase_);
    commit_data(d, 1);
  }
Lreturn:
  delete_aligned(buf);
  return ret;
}

int Gen::load_index() {
  alloc_index();
  memset(index_dirty_marks_, 0, index_parts_);
  if ((uint64_t)pread(slice_->fd_, raw_index_, index_size_, index_offset_) != index_size_) {
    hdb()->err("unable to read index for gen %d '%s'", igen_, slice_->pathname_);
    return -1;
  }
  return recovery();
}

int Gen::open() {
  mutex_.lock();
  io_error_ = false;
  size_ = ROUND_DOWN_SAFE_BLOCK_SIZE(slice_->size_ / slice_->gen_.size());
  set_header_offset();
  // Never initialize on a read error: that would destroy a valid database.
  if (load_header() < 0) {
    hdb()->err("unable to read header for gen %d '%s'", igen_, slice_->pathname_);
    goto Lerror;
  }
  if (header_->magic_ != HDB_MAGIC || header_->major_version_ != version_for(header_->retention_)) {
    if (slice_->hdb_->reinit_on_open_error_ || header_->magic_ == 0) {
      if (_init()) goto Lerror;
    } else {
      hdb()->err("bad magic or unsupported version %u for gen %d '%s'", header_->major_version_, igen_,
                 slice_->pathname_);
      goto Lerror;
    }
  } else {  // normal load path, with the size and layout the database was created with
    if (slice_->file_size_ && header_offset_ + header_->size_ > slice_->file_size_) {
      hdb()->err("file is smaller than the database for gen %d '%s'", igen_, slice_->pathname_);
      goto Lerror;
    }
    if (compute_sizes(header_->size_, header_->data_per_index_)) goto Lerror;
    if (header_->clearing_ && hdb()->finish_clearing_) {
      if (hdb()->read_only_) {
        hdb()->err("reinitialize was interrupted, open for writing to complete it, gen %d '%s'", igen_,
                   slice_->pathname_);
        goto Lerror;
      }
      if (_init(true)) goto Lerror;
    } else {
      header_->clearing_ = 0;  // it was interrupted before anything was cleared
      const auto stored = (HashDB::Retention)(header_->retention_ + (int)HashDB::Retention::Fifo);
      // If it is to be a database then that is done once all of them are open, see HDB::convert_to_database().
      const bool ok = hdb()->retention_ == HashDB::Retention::Stored || hdb()->retention_ == stored ||
                      (hdb()->retention_ == HashDB::Retention::Database && !hdb()->read_only_);
      if (header_->retention_ > RETENTION_DATABASE || !ok) {
        hdb()->err("created with another retention (%u) than was requested for gen %d '%s'", header_->retention_, igen_,
                   slice_->pathname_);
        goto Lerror;
      }
      if (load_index()) goto Lerror;
    }
  }
  if (header_->retention_ != RETENTION_FIFO || hdb()->retention_ == HashDB::Retention::Database) {
    if (hdb()->chain_collisions_) {
      hdb()->err("chain_collisions_ can only be used with Retention::Fifo, gen %d '%s'", igen_, slice_->pathname_);
      goto Lerror;
    }
    if (header_->retention_ == RETENTION_CACHE && !hdb()->read_only_) refresh_age_ = data_size_ * (1 - std::clamp(hdb()->refresh_part_, 0.0, 1.0));
  }
  for (auto &b : lbuf_) {
    b.start_ = (uint8_t *)new_aligned(log_buffer_size_);
    b.end_ = b.start_ + log_buffer_size_;
  }
  for (auto &b : wbuf_) {
    b.start_ = (uint8_t *)new_aligned(hdb()->write_buffer_size_);
    b.end_ = b.start_ + hdb()->write_buffer_size_;
  }
  // Each entry is for one of the keys of a record which is in a write buffer.  Memory is only used once these are.
  // Twice for one which is moved.
  lookaside_ = (LookasideNode *)calloc(2 * WRITE_BUFFERS * (hdb()->write_buffer_size_ / sizeof(KeyChain)) + 1,
                                       sizeof(LookasideNode));
  assert(lookaside_);
  // Drop the entries for writes which were lost, before moving the position past any of these.
  init_committed();
  for (int s = 0; s < sectors(); s++) {
    SectorWriter w(this, s);
    clean_sector(s);
  }
  // Start with an entire block, recovery may have stopped within one.
  header_->write_position_ = ROUND_TO(header_->write_position_, block_size());
  reset_buffers();
  // Writes which were lost in a crash may have been followed by others which were not.  Skip serials so
  // that a later recovery can not continue from new data into these.
  header_->write_serial_ += RECOVERY_SERIAL_SKIP;
  if (!header_->clean_) header_->unverified_ = 2;
  if (!hdb()->read_only_) header_->clean_ = 0;
  init_committed();
  // 2 includes what is written in this pass, 1 only the previous one.
  verified_from_pass_ = committed_pass_ + header_->unverified_ - 1;
  if (header_->retention_ == RETENTION_DATABASE && !hdb()->read_only_ && init_database()) goto Lerror;
  if (checkpoint()) goto Lerror;
  opened_ = true;
  mutex_.unlock();
  return 0;
Lerror:
  mutex_.unlock();
  return -1;
}

static inline void wait_for_write_to_complete(WriteBuffer *b) {
  std::unique_lock<std::mutex> lk(b->gen_->mutex_, std::adopt_lock);
  while (b->writing_) b->gen_->write_condition_.wait(lk);
  lk.release();  // release ownership so mutex remains locked for caller
}

// Wait till everything before the serial has been written, though it might not be durable.
void Gen::commit_upto(uint64_t serial) {
  while (committed_write_serial_ < serial) {
    WriteBuffer &w = wbuf_[cur_write_];
    if (submitted_serial_ < serial && !w.writing_)
      write_buffer();
    else
      wait();
  }
}

// Make everything before the serial durable.  If the disk is busy first wait up to wait_msec for
// it, so that concurrent writers can share a write and a sync.
int Gen::sync_upto(uint64_t serial, int wait_msec) {
  if (wait_msec) {
    auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(wait_msec);
    std::unique_lock<std::mutex> lock(mutex_, std::adopt_lock);
    write_condition_.wait_until(lock, deadline, [&] {
      bool busy = fsyncing_;
      for (auto &b : wbuf_) busy = busy || b.writing_;
      return !busy || submitted_serial_ >= serial || io_error_;
    });
    lock.release();
  }
  commit_upto(serial);
  while (synced_serial_ < serial && !io_error_) {
    if (fsyncing_) {
      wait();
      continue;
    }
    fsyncing_ = 1;
    uint64_t s = committed_write_serial_;
    mutex_.unlock();
    int r = datasync();
    mutex_.lock();
    fsyncing_ = 0;
    if (!r && synced_serial_ < s) synced_serial_ = s;
    write_condition_.notify_all();
  }
  return io_error_ ? -1 : 0;
}

WriteBuffer *Gen::get_buffer(uint64_t log_bytes, uint64_t l, Use use, int *error, uint64_t replaced) {
  *error = -1;
  if (l > hdb()->write_buffer_size_) return 0;
  if (sizeof(LogHeader) + log_bytes >= log_buffer_size_) return 0;  // too many keys
  bool committed = false;
Lagain:
  reserve_log_space(log_bytes);
  WriteBuffer *b = &wbuf_[cur_write_];
  if (b->writing_) {
    wait_for_write_to_complete(b);
    goto Lagain;
  }
  uint64_t end = b->offset_ + (b->cur_ - b->start_);
  int force_wrap = end + l > data_offset_ + data_size_;
  if (database_) {
    if (io_error_) return 0;
    if (use == Use::Write && used_ + pending_used_ + l > used_limit_ + replaced) {
      if (committed) {
        *error = HashDB::ERROR_FULL;
        return 0;
      }
      commit_upto(header_->write_serial_);  // which may include removes
      committed = true;
      goto Lagain;
    }
    uint64_t need = l + block_size() + (force_wrap ? data_offset_ + data_size_ - end : 0);
    // To make space one which can not be read may need to be removed.  Moving the others in the same range has already used
    // some of the reserve, and once this is done that range is free.
    if (use != Use::Evacuate)
      need += reserve_ - (use == Use::Remove && evacuate_stuck_ ? evacuate_bytes_ + hdb()->write_buffer_size_ : 0);
    if (space() < need) {
      if (use == Use::Evacuate || evacuate_stuck_ || stop_evacuating_) return 0;
      evacuate_condition_.notify_all();
      wait();
      goto Lagain;
    }
  }
  if (b->cur_ + l > b->end_ || force_wrap) {
    write_buffer(force_wrap);
    goto Lagain;
  }
  return b;
}

void Gen::write_index_part(int p) {
  clean_index_part(p);
  uint64_t o = INDEX_BYTES_PER_PART * p;
  uint8_t *b = ((uint8_t *)raw_index_) + o;
  int l = INDEX_BYTES_PER_PART;
  if (p >= index_parts_ - 1) l = index_size_ - o;
  memcpy(sync_buffer_, b, l);
  unmark_part(p);  // before releasing the lock, so that changes made during the write are kept
  // If the entry for a new value replaced that for an older one, then without the new data both would be lost.
  // Otherwise the index may be written before the data, as recovery drops the entries for what was lost.
  bool sync = replaced_serial_ > synced_serial_;
  uint64_t serial = committed_write_serial_;
  mutex_.unlock();  // release lock around write
  bool synced = !sync || !datasync();
  bool ok = synced && pwrite(slice_->fd_, sync_buffer_, l, index_offset_ + o) == (ssize_t)l;
  mutex_.lock();
  if (sync && synced && synced_serial_ < serial) synced_serial_ = serial;
  if (!ok) {
    if (synced) hdb()->err("unable to save index part %d for gen %d '%s'", p, igen_, slice_->pathname_);
    index_dirty_marks_[p] = 1;
    io_error_ = true;
  }
  // printf("write index part %d at %lld length %d\n", p, index_offset + o, l);
}

// Only one thread at a time writes the index.
void Gen::begin_index_sync() {
  while (syncing_) wait();
  syncing_ = 1;
}

void Gen::end_index_sync() {
  syncing_ = 0;
  write_condition_.notify_all();
}

// Continue writing the index up to a part.  When all parts have been written the header is
// advanced to the position as of when the first one was.
void Gen::sync_index(int p, int stop_on_marked) {
  begin_index_sync();
  if (p > index_parts_) p = index_parts_;
  while (sync_part_ < p) {
    int marked = is_marked_part(sync_part_);
    if (marked) write_index_part(sync_part_);
    sync_part_++;
    if (marked && stop_on_marked) break;
  }
  if (sync_part_ >= index_parts_) complete_index_sync();
  end_index_sync();
}

// Write the entire index and advance the header to the current position.  There must be no writes in progress.
int Gen::checkpoint() {
  begin_index_sync();
  while (log_writing_) wait();
  for (int p = 0; p < index_parts_; p++)
    if (is_marked_part(p)) write_index_part(p);
  if (!io_error_) {
    mutex_.unlock();
    // the index and data must be durable before the header, and the header before anything is overwritten
    if (!datasync()) write_header(header_);
    if (!io_error_) datasync();
    mutex_.lock();
  }
  if (!io_error_) {
    sync_part_ = 0;
    log_position_ = 0;
    logged_serial_ = committed_write_serial_;
    snap_header();
    disk_total_ = snap_total_;
  }
  end_index_sync();
  return io_error_ ? -1 : 0;
}


void Gen::write_header(Header *aheader) {
  if (pwrite(slice_->fd_, aheader, SAFE_BLOCK_SIZE, header_offset_) != (ssize_t)SAFE_BLOCK_SIZE) {
    hdb()->err("unable to save header for gen %d '%s'", igen_, slice_->pathname_);
    io_error_ = true;
  }
}

int Gen::save() {
  // On an error leave the header, so that what was written is recovered from there.
  if (io_error_ || sync_upto(header_->write_serial_)) {
    for (int i = 0; i < WRITE_BUFFERS; i++) wait_for_write_to_complete(&wbuf_[i]);
    while (log_writing_) wait();
    return -1;
  }
  for (int i = 0; i < WRITE_BUFFERS; i++) wait_for_write_to_complete(&wbuf_[i]);
  header_->clean_ = 1;
  return checkpoint();
}

// Find the position of a record, as for Gen::submitted_, given the committed position.  Returns false if it is not
// within the last data_size_ bytes before that, so has not been written or has been overwritten.
static bool find_position(const Index &i, uint64_t committed, uint64_t data_size, uint64_t *position) {
  uint64_t pass = committed / data_size;
  if ((pass & 1) != i.phase_) pass--;
  *position = pass * data_size + (uint64_t)i.offset_ * ATOMIC_WRITE_SIZE;
  return *position + size_to_length(i.size_) <= committed && committed <= *position + data_size;
}

// The same with the lock, which avoids the division as this is used for the entire index.
static int verify_offset(Gen *g, const Index *i) {
  if (!i->size_) return 0;
  uint64_t o = ((uint64_t)i->offset_) * ATOMIC_WRITE_SIZE;
  if (g->committed_phase_ == i->phase_) return o + size_to_length(i->size_) <= g->committed_write_position_ ? 0 : -1;
  return g->committed_write_position_ <= o ? 0 : -1;
}

static int verify_element(Gen *g, int e) {
  const Index *i = g->index(e);
  if (!i->size_) return 0;  // empty
  if (verify_offset(g, i)) return -1;
  Data *d = g->read_data(i);
  if (!d || d == BAD_DATA) return -1;
  printf("key %llu size %d off %d\n", (unsigned long long)d->chain_[0].key_, d->size_, i->offset_);
  delete_aligned(d);
  return 0;
}

int Gen::verify() {
  mutex_.lock();
  int ret = 0;
  for (uint32_t b = 0; b < buckets_; b++) {
    foreach_contiguous_element(this, e, b, tmp) ret = verify_element(this, e) | ret;
    foreach_overflow_element(this, e, b, tmp) ret = verify_element(this, e) | ret;
  }
  mutex_.unlock();
  return ret;
}

void Gen::free() {
  free_header();
  free_index();
  free_bufs();
  ::free(lookaside_);
  lookaside_ = nullptr;
  pending_inserts_.clear();
}

int Gen::close() {
  while (refreshing_) std::this_thread::yield();  // if the thread pool is the user's
  std::lock_guard<std::mutex> lock(mutex_);
  int res = opened_ ? save() : 0;  // nothing valid to save if open() failed
  opened_ = false;
  free();
  return res;
}

void Gen::complete_index_sync() {
  sync_part_ = 0;
  if (io_error_) return;
  if (disk_total_ == committed_ && !log_position_ && !log_writing_) return;  // no changes
  mutex_.unlock();
  // the index and data must be durable before the header, and the header before anything is overwritten
  if (!datasync()) write_header(sync_header_);
  if (!io_error_) datasync();
  mutex_.lock();
  while (log_writing_) wait();
  if (io_error_) return;
  // The header on disk uses the current log, switch to the other for the next cycle.
  disk_total_ = snap_total_;
  header_->index_serial_++;
  log_position_ = 0;
  snap_header();
}

void Gen::periodic_sync() {
  std::lock_guard<std::mutex> lock(mutex_);
  if (io_error_ || !opened_) return;
  sync_upto(header_->write_serial_);
  write_closed_log();
  sync_index(sync_part_ + 1, 1);  // write one more
}

// A record without data, d must be zero.
static void init_padding(Gen *g, Data *d, uint64_t pos, uint32_t size, uint64_t last_serial) {
  d->magic_ = DATA_MAGIC;
  d->write_serial_ = last_serial;  // that of the last record
  d->slice_ = g->slice_->islice_;
  d->gen_ = g->igen_;
  d->padding_ = 1;
  d->offset_ = pos / ATOMIC_WRITE_SIZE;
  d->length_ = size_to_length(size) - sizeof(Data) - sizeof(DataFooter);
  d->size_ = size;
}

// Fill from the end of the buffer's data to the end of the data area with padding records.
static int write_padding(WriteBuffer *b) {
  Gen *g = b->gen_;
  int res = 0;
  Data *d = (Data *)new_aligned(g->data_size_ - b->pad_position_);
  memset((void *)d, 0, g->data_size_ - b->pad_position_);
  // not all lengths can be represented by a single record
  for (uint64_t pos = b->pad_position_; pos < g->data_size_;) {
    uint64_t left = g->data_size_ - pos;
    uint32_t size = length_to_size(left);
    if (size_to_length(size) > left) size--;
    uint64_t len = size_to_length(size);
    init_padding(g, d, pos, size, b->committed_write_serial_ - 1);
    if (g->pwrite(g->slice_->fd_, d, len, g->data_offset_ + pos) != (ssize_t)len) {
      res = -1;
      g->hdb()->err("write error, errno %d slice %d generation %d offset %lld length %d", errno, g->slice_->islice_,
                    g->igen_, (long long)(g->data_offset_ + pos), (int)len);
    }
    pos += len;
  }
  delete_aligned(d);
  return res;
}

// Wait till all of the records in a buffer are complete.  These do not need the lock.
void Gen::wait_for_writers(WriteBuffer &b) {
  while (uint32_t n = b.copying_.load(std::memory_order_acquire)) b.copying_.wait(n);
}

// Wait till nothing is being read from a buffer, after having removed the entries for it from the lookaside.  See pin().
// Reads do not wait for anything with a buffer pinned.
void Gen::wait_for_readers(const WriteBuffer &b) {
  std::atomic_thread_fence(std::memory_order_seq_cst);
  for (auto &p : pins_)
    while (p.n[&b - wbuf_].load(std::memory_order_acquire)) std::this_thread::yield();
}

static void *do_write_buffer(WriteBuffer *b) {
  Gen *g = b->gen_;
#ifdef HELGRIND
  pthread_mutex_lock(&g->mutex_);  // for halgrind
#endif
  // producer-consumer, no races
  const bool allowed = !g->database_ || b->end_total_ <= g->evacuated_;
  ssize_t r = allowed ? g->pwrite(g->slice_->fd_, b->start_, b->cur_ - b->start_, b->offset_) : -1;
  int write_errno = errno;
  bool ok = r == b->cur_ - b->start_;
#ifdef HELGRIND
  pthread_mutex_unlock(&g->mutex_);  // for halgrind
#endif
  if (allowed && b->pad_position_ && write_padding(b)) g->io_error_ = true;
  g->mutex_.lock();
  if (!ok) {
    g->io_error_ = true;
    g->hdb()->err("write error, errno %d slice %d generation %d offset %lld length %d", write_errno,
                  g->slice_->islice_, g->igen_, b->offset_, (int)(b->cur_ - b->start_));
  }
  b->result_ = r;
  // printf("write buffer absolute write position = %lld, wserial = %lld, phase = %d, offset = %d\n",
  // b->committed_write_position_ + g->data_offset_, b->committed_write_serial_, b->phase_, (int)((b->offset_ -
  // b->gen_->data_offset_)/512));
  g->set_committed(b->committed_write_position_, b->committed_write_serial_, b->committed_phase_);
  assert(g->committed_ == b->end_total_);
  if (ok)
    g->commit_buffer(b->start_, b->cur_);
  else
    g->discard_buffer(b->start_, b->cur_);
  // There are now no entries in the lookaside for it.
  g->mutex_.unlock();
  g->wait_for_readers(*b);
  g->mutex_.lock();
  b->cur_ = b->start_;
  b->offset_ = b->next_offset_;
  b->phase_ = b->next_phase_;
  b->next_offset_ = std::numeric_limits<unsigned long long>::max();  // short circuit test in Gen::begin_read
  b->writing_ = 0;
  g->write_condition_.notify_all();
  g->mutex_.unlock();
  return 0;
}

void Gen::write_buffer(int force_wrap) {
  WriteBuffer &w = wbuf_[cur_write_];
  assert(!w.writing_);
  w.writing_ = 1;
  w.pad_position_ = 0;
  w.sequence_ = ++write_sequence_;
  // Fill the last block.  The data area is a whole number of blocks, as is the memory for the buffer.
  uint64_t used = w.cur_ - w.start_, pad = ROUND_TO(used, block_size()) - used;
  if (pad) {
    memset(w.cur_, 0, pad);
    init_padding(this, (Data *)w.cur_, header_->write_position_ + used, length_to_size(pad),
                 header_->write_serial_ - 1);
    w.cur_ += pad;
  }
  uint64_t total = submitted_ + (w.cur_ - w.start_);
  uint64_t new_write_position = header_->write_position_ + (w.cur_ - w.start_);
  assert(new_write_position <= data_size_);
  if (new_write_position > data_size_ || force_wrap) {
    if (new_write_position < data_size_) {
      w.pad_position_ = new_write_position;
      total += data_size_ - new_write_position;
    }
    header_->phase_ = (header_->phase_ + 1) & 1;
    header_->write_position_ = 0;
  } else
    header_->write_position_ = new_write_position;
  assert(total % data_size_ == header_->write_position_ % data_size_);
  if (database_ && total > evacuated_ && !io_error_) {  // not possible, see get_buffer()
    hdb()->err("would overwrite data which is in use, slice %d generation %d", slice_->islice_, igen_);
    io_error_ = true;
  }
  w.end_total_ = total;
  // Before it is written, so that a read which gets any of the new data finds that this has passed it.
  submitted_ = total;
  if ((database_ || keeping_) && space() < evacuate_ahead_) evacuate_condition_.notify_all();
  std::atomic_thread_fence(std::memory_order_seq_cst);
  w.committed_write_position_ = header_->write_position_;
  w.committed_write_serial_ = header_->write_serial_;
  w.committed_phase_ = header_->phase_;
  submitted_serial_ = header_->write_serial_;
  int prev_write = (cur_write_ + (WRITE_BUFFERS - 1)) % WRITE_BUFFERS;
  cur_write_ = (cur_write_ + 1) % WRITE_BUFFERS;
  WriteBuffer &p = wbuf_[prev_write], &n = wbuf_[cur_write_];
  if (n.writing_) {
    n.next_offset_ = data_offset_ + header_->write_position_;
    n.next_phase_ = header_->phase_;
  } else {
    n.offset_ = data_offset_ + header_->write_position_;
    n.phase_ = header_->phase_;
  }
  // Others can fill the next buffer meanwhile.  No more records are added to this one while writing_ is set.  The
  // previous one may still be being written.
  if (w.copying_.load(std::memory_order_acquire)) {
    mutex_.unlock();
    wait_for_writers(w);
    mutex_.lock();
  }
  while (p.writing_ && p.sequence_ < w.sequence_) wait();  // written and committed in order
  // Recovery starts from the header on disk, so the data from there on must not be overwritten.  That header is up
  // to two cycles behind, so complete several cycles in each pass over the data area.
  int parts = (w.end_total_ - snap_total_) * INDEX_SYNCS_PER_PASS * index_parts_ / data_size_;
  if (parts > sync_part_) sync_index(parts);
  while (w.end_total_ - disk_total_ > data_size_ && !io_error_) sync_index(index_parts_);
  hdb()->io_pool_->add_job((void *(*)(void *))do_write_buffer, (void *)&w);
  write_closed_log();
  if (submitted_ - log_begin_ >= std::min(hdb()->log_interval_, data_size_ / 8)) close_log_buffer();
}

static void add_log_header(WriteBuffer *b) {
  LogHeader *h = (LogHeader *)b->start_;
  assert(b->cur_ <= b->end_);
  uint32_t l = b->cur_ - b->start_;
  memset((void *)h, 0, sizeof(LogHeader));
  h->magic_ = LOG_MAGIC;
  Gen *g = b->gen_;
  // The position of the last entry.  Later data may have been committed, but its entries are not in this record.
  h->write_position_ = b->committed_write_position_;
  h->write_serial_ = b->committed_write_serial_;
  h->final_phase_ = b->committed_phase_;
  h->initial_phase_ = g->sync_header_->phase_;
  h->last_write_position_ = g->sync_header_->write_position_;
  h->last_write_serial_ = g->sync_header_->write_serial_;
  h->first_serial_ = g->logged_serial_;
  uint32_t s = ROUND_TO(l, g->block_size());
  h->length_ = l;
  h->size_ = s;
  hash_log(h, h->hash_);

  // padding
  if (s - l) memset(b->cur_, 0, s - l);
  b->cur_ += s - l;  // pad out
}

static void *do_write_log_buffer(WriteBuffer *b) {
  Gen *g = b->gen_;
  // log_writing_ prevents changes to the log position and sync header
  g->datasync();             // recovery trusts the data up to the position in the log
  bool skip = g->io_error_;  // the log space may not have been reclaimed
  add_log_header(b);
  ssize_t len = b->cur_ - b->start_;
  b->offset_ = g->log_offset_[g->log_phase()] + g->log_position_;
  b->result_ = skip ? 0 : g->pwrite(g->slice_->fd_, b->start_, len, b->offset_);
  if (!skip && b->result_ != len) {
    g->io_error_ = true;
    g->hdb()->err("write error, errno %d slice %d generation %d offset %lld length %d", errno, g->slice_->islice_,
                  g->igen_, b->offset_, (int)len);
  }
  g->mutex_.lock();
  if (!skip) {
    g->log_position_ += len;
    g->logged_serial_ = b->committed_write_serial_;
  }
  b->writing_ = 0;
  b->cur_ = b->start_ + sizeof(LogHeader);
  g->log_writing_ = 0;
  g->write_condition_.notify_all();
  g->mutex_.unlock();
  return 0;
}

// Set writing_ for the buffer first.  The data for all of the entries must have been committed.
void Gen::submit_log(WriteBuffer &b) {
  assert(b.writing_ && b.committed_write_serial_ <= committed_write_serial_);
  while (log_writing_) wait();
  uint64_t len = ROUND_TO((uint64_t)(b.cur_ - b.start_), block_size());
  while (log_position_ + len > log_size_ && !io_error_) sync_index(index_parts_);
  log_writing_ = 1;
  hdb()->io_pool_->add_job((void *(*)(void *))do_write_log_buffer, (void *)&b);
}

// The data for all of the entries must have been committed.
void Gen::write_log_buffer() {
  WriteBuffer &b = lbuf_[cur_log_], &other = lbuf_[!cur_log_];
  assert(!b.writing_);
  b.writing_ = 1;
  write_closed_log();
  while (other.writing_) wait();  // in order
  submit_log(b);
  cur_log_ = !cur_log_;
  log_begin_ = submitted_;
}

// Start another log buffer though this one is not full, as otherwise with large values there would be much data which is
// not in the log.  Some of the data for its entries may not have been written yet, so the buffer is only written later.
void Gen::close_log_buffer() {
  WriteBuffer &b = lbuf_[cur_log_];
  if (b.writing_ || lbuf_[!cur_log_].writing_ || b.cur_ == b.start_ + sizeof(LogHeader)) return;  // try again later
  b.writing_ = 1;
  closed_log_ = cur_log_;
  cur_log_ = !cur_log_;
  log_begin_ = submitted_;
}

void Gen::write_closed_log() {
  if (closed_log_ < 0 || lbuf_[closed_log_].committed_write_serial_ > committed_write_serial_) return;
  WriteBuffer &b = lbuf_[closed_log_];
  closed_log_ = -1;
  submit_log(b);
}

// Changing a sector.  Readers which do not have the mutex load its state, the entries and then the state again, and use
// the entries only if it is the same.  Each of the entries, in the index and in the lookaside, is stored with release and
// loaded with acquire, so a reader which gets one from a change also finds that the state is no longer the same.
SectorWriter::SectorWriter(Gen *g, int sector) : lock_(g->sector_shard(sector).mutex), state_(g->sector_state_[sector]) {
  state_.store(state_.load(std::memory_order_relaxed) + SECTOR_CHANGE, std::memory_order_relaxed);
}

SectorWriter::~SectorWriter() {
  state_.store(state_.load(std::memory_order_relaxed) + SECTOR_CHANGE, std::memory_order_release);
}

int Gen::delete_bucket_element(int e, int b) {
  const Index *i = index(e);
  debug_log_it(0, i, DEBUG_LOG_DELETE);
  int s = bucket_to_sector(b);
  dirty_sector(s);
  if (overflow_present(b)) {
    int ee = overflow_element(s, overflow_head(b));
    copy_index(e, ee);
    return delete_overflow_element(ee, -1, b);
  } else
    clear_element(e);  // just blow it away
  return 0;
}

int Gen::delete_overflow_element(int e, int p, int b) {
  int s = bucket_to_sector(b);
  const Index *i = index(e);
  debug_log_it(0, i, DEBUG_LOG_DELETE);
  int r = -1;
  dirty_sector(s);
  if (p == -1) {  // first element
    int n = (int)overflow_element(s, i->next_);
    if (e == n)  // end of list, only element
      set_overflow_present(b, 0);
    else {
      r = n;
      set_overflow_head(b, i->next_);
    }
  } else {
    int n = (int)overflow_element(s, i->next_);
    if (e == n)  // end of list
      set_next(p, overflow_element_number(p));
    else {
      r = n;
      set_next(p, i->next_);
    }
  }
  if (!freelist_present(s)) {
    set_freelist_present(s, 1);
    set_next(e, overflow_element_number(e));
  } else {
    set_next(e, freelist_head(s));
  }
  set_freelist_head(s, overflow_element_number(e));
  return r;
}

void Gen::set_element(int e, uint64_t key, bool phase, uint32_t size, uint32_t offset) {
  assert(size);
  set_index(e, Index(offset, KEY2TAG(key), size, index(e)->next_, phase));
  debug_log_it(key, index(e), DEBUG_LOG_SET);
}

void Gen::clean_sector(int s) {
  for (int b = sector_to_bucket(s); b < sector_to_bucket(s) + BUCKETS_PER_SECTOR; b++) {
    // Deleting one may move another there from the overflow list, which must also be checked.
    foreach_contiguous_element(this, e, b, tmp) while (verify_offset(this, index(e))) {
      if (database_ && opened_) hdb()->err("data in use was overwritten, slice %d generation %d", slice_->islice_, igen_);
      delete_bucket_element(e, b);
    }
  Lagain:
    int l = -1;
    foreach_overflow_element(this, e, b, p) {
      if (l == e) {
        hdb()->err("breaking cyclic overflow");
        set_next(p, overflow_element_number(p));
      }
      if (l == -1) l = e;
      if (verify_offset(this, index(e))) {
        if (database_ && opened_) hdb()->err("data in use was overwritten, slice %d generation %d", slice_->islice_, igen_);
        if ((e = delete_overflow_element(e, p, b)) < 0) break;
        goto Lagain;
      }
    }
  }
}

// As clean_sector(), when not holding the mutex of the shard.  Almost always there is nothing to do.
void Gen::clean_unlocked_sector(int s) {
  int first = sector_to_first_element(s);
  for (int e = first; e < first + ELEMENTS_PER_SECTOR; e++)
    if (verify_offset(this, index(e))) {  // or it is an old entry on the free list
      SectorWriter w(this, s);
      return clean_sector(s);
    }
}

void Gen::clean_index_part(int p) {
  int s = element_to_sector((INDEX_BYTES_PER_PART * p) / sizeof(Index));
  int ss = element_to_sector((INDEX_BYTES_PER_PART * (p + 1)) / sizeof(Index));
  if (ss > sectors()) ss = sectors();
  for (int i = s; i < ss; i++) clean_unlocked_sector(i);
}

int Gen::check_data(Data *d, uint64_t o, uint64_t l, uint32_t offset, int recovery) {
  if (d->magic_ != DATA_MAGIC) {
    if (!recovery) hdb()->err("bad data magic, slice %d generation %d offset %lld", slice_->islice_, igen_, o);
    return -1;
  }
  if (((char *)(&d->chain_[d->nkeys_])) > ((char *)d) + l) {
    if (!recovery) hdb()->err("off the end, slice %d generation %d offset %lld", slice_->islice_, igen_, o);
    return -1;
  }
  if (d->length_ > l - (((char *)&d->chain_[d->nkeys_]) - ((char *)d))) {
    if (!recovery) hdb()->err("too small, slice %d generation %d offset %lld", slice_->islice_, igen_, o);
    return -1;
  }
  if (d->offset_ != offset) {
    if (!recovery)
      hdb()->err("bad data offset, slice %d generation %d offset %lld, data offset %d, offset %d", slice_->islice_,
                 igen_, o, d->offset_, offset);
    return -1;
  }
  if ((int)d->gen_ != igen_) {
    if (!recovery)
      hdb()->err("bad data gen, slice %d generation %d offset %lld, data gen %d", slice_->islice_, igen_, o, d->gen_);
    return -1;
  }
  if ((int)d->slice_ != slice_->islice_) {
    if (SLICE_INDEX_MISMATCH_RESULT) return 1;
    hdb()->warn("unexpected data slice index, slice %d generation %d offset %lld, data slice index %d", slice_->islice_,
                igen_, o, d->slice_);
  }
  return 0;
}

// For Gen::used_keys_.
static uint64_t used_key(const Index &i) { return (uint64_t)i.phase_ << 32 | i.offset_; }

// An entry for the record is no longer in the index.
void Gen::release_used(const Index &i) {
  auto k = used_keys_.find(used_key(i));
  if (k == used_keys_.end())
    used_ -= size_to_length(i.size_);
  else if (--k->second == 1)
    used_keys_.erase(k);
}

void Gen::add_used(const Data *d, uint32_t nkeys) {
  used_ += size_to_length(d->size_);
  if (nkeys > 1) used_keys_[used_key(Index(d->offset_, 0, d->size_, 0, d->phase_))] = nkeys;
}

// A write for which the function for the value failed: the record was changed to one which removes itself, see complete().
static bool is_cancelled(Data *d, const Index &removed) {
  return removed.offset_ == d->offset_ && removed.phase_ == d->phase_;
}

void Gen::commit_data(Data *d, int recovery) {
  uint32_t inserted = 0;
  bool cancelled = false;
  auto remove = [&](uint64_t key, const Index &i) {
    if (delete_key(key, i.phase_, i.size_, i.offset_) && database_ && !recovery) release_used(i);
  };
  auto insert = [&](uint64_t key) {
    int r = insert_key(key, d->phase_, d->size_, d->offset_);
    // Then one was dropped before the write, which is only in the log.
    const int b = key_to_bucket(key);
    if (r && recovery && drop_oldest(bucket_to_sector(b), b)) r = insert_key(key, d->phase_, d->size_, d->offset_);
    inserted += !r;
  };
  for (uint32_t i = 0; i < d->nkeys_; i++) {
    // Move it from the lookaside to the index at once, so that a reader does not miss it.
    SectorWriter w(this, key_to_sector(d->chain_[i].key_));
    if (d->remove_) {
      Index index;
      memcpy((void *)&index, DATA_TO_PTR(d), sizeof(index));  // may be unaligned
      if (is_cancelled(d, index)) {
        index.next_ = 0;
        cancelled = true;
        if (!recovery) delete_lookaside(d->chain_[i].key_, &index);
      } else if (recovery || delete_lookaside(d->chain_[i].key_, &index))
        remove(d->chain_[i].key_, index);
    } else if (d->replaces_ && d->chain_[i].next_.size_) {
      const uint64_t key = d->chain_[i].key_;
      const Index old = d->chain_[i].next_;
      Index index(d->offset_, 0, d->size_, 0, d->phase_), removed(old.offset_, 0, old.size_, 1, old.phase_);
      // If not then the new one has been removed.
      bool used = recovery || delete_lookaside(key, &index);
      if (!recovery) delete_lookaside(key, &removed);
      int e = find_key(key, old.phase_, old.size_, old.offset_);
      if (!used || find_key(key, d->phase_, d->size_, d->offset_) >= 0)
        remove(key, old);
      else if (e >= 0) {  // use the same entry, as there may be no other
        set_element(e, key, d->phase_, d->size_, d->offset_);
        if (database_ && !recovery) release_used(old);
        inserted++;
        dirty_sector(key_to_sector(key));
      } else
        insert(key);
      replaced_serial_ = d->write_serial_ + 1;
    } else {
      Index index(d->offset_, KEY2TAG(d->chain_[i].key_), d->size_, 0, d->phase_);
      if (recovery && d->replaces_) drop_values(d->chain_[i].key_, d);
      if (recovery || delete_lookaside(d->chain_[i].key_, &index)) {
        if (d->chain_[i].next_.size_)  // !empty
          if (verify_offset(this, &d->chain_[i].next_) >= 0) {
            delete_key(d->chain_[i].key_, d->chain_[i].next_.phase_, d->chain_[i].next_.size_,
                       d->chain_[i].next_.offset_);
            replaced_serial_ = d->write_serial_ + 1;
          }
        if (find_key(d->chain_[i].key_, d->phase_, d->size_, d->offset_) < 0)
          insert(d->chain_[i].key_);
      }
    }
  }
  if (!database_ || recovery || !d->nkeys_) return;
  if (!d->moved_ && (!d->remove_ || cancelled)) pending_used_ -= size_to_length(d->size_);
  if (inserted) add_used(d, inserted);
}

void Gen::commit_log_entry(LogEntry *e) {
  Index *index = e->index();
  uint64_t *keys = e->keys();
  for (uint32_t i = 0; i < e->nkeys_; i++) {
    SectorWriter w(this, key_to_sector(keys[i]));
    if (index->next_) {  // remove
      delete_key(keys[i], index->phase_, index->size_, index->offset_);
    } else {
      if (hdb()->chain_collisions_) delete_collision(keys[i]);
      if (find_key(keys[i], index->phase_, index->size_, index->offset_) < 0)
        insert_key(keys[i], index->phase_, index->size_, index->offset_);
    }
  }
}

void Gen::commit_buffer(uint8_t *start, uint8_t *end) {
  uint8_t *b = start;
  while (b < end) {
    Data *d = (Data *)b;
    int len = size_to_length(d->size_);
    commit_data(d);
    b += len;
  }
}

// The buffer could not be written: forget its uncommitted index entries.
void Gen::discard_buffer(uint8_t *start, uint8_t *end) {
  for (uint8_t *b = start; b < end;) {
    Data *d = (Data *)b;
    Index index(d->offset_, 0, d->size_, 0, d->phase_);
    if (d->remove_) memcpy((void *)&index, DATA_TO_PTR(d), sizeof(index));
    if (d->remove_ && is_cancelled(d, index)) index.next_ = 0;
    if (database_ && d->nkeys_ && !d->moved_ && !index.next_) pending_used_ -= size_to_length(d->size_);
    for (uint32_t i = 0; i < d->nkeys_; i++) {
      SectorWriter w(this, key_to_sector(d->chain_[i].key_));
      delete_lookaside(d->chain_[i].key_, &index);
      if (d->replaces_ && d->chain_[i].next_.size_) {  // the old one is used again
        const Index &old = d->chain_[i].next_;
        Index removed(old.offset_, 0, old.size_, 1, old.phase_);
        delete_lookaside(d->chain_[i].key_, &removed);
      }
    }
    b += size_to_length(d->size_);
  }
}

int Gen::find_key(uint64_t key, uint32_t phase, uint32_t size, uint32_t offset) {
  int b = ((uint32_t)key) % buckets_;
  uint16_t tag = KEY2TAG(key);
  foreach_contiguous_element(this, e, b, tmp) {
    const Index *i = index(e);
    if (i->tag_ == tag && i->phase_ == phase && i->size_ == size && i->offset_ == offset) return e;
  }
  foreach_overflow_element(this, e, b, tmp) {
    const Index *i = index(e);
    if (i->tag_ == tag && i->phase_ == phase && i->size_ == size && i->offset_ == offset) return e;
  }
  return -1;
}

int Gen::insert_key(uint64_t key, uint32_t phase, uint32_t size, uint32_t offset) {
  debug_log_it(key, 0, DEBUG_LOG_INS_KEY);
  int b = ((uint32_t)key) % buckets_;
  int s = bucket_to_sector(b);
  int retry = 0;
  dirty_sector(s);
  {
  Lretry:
    foreach_contiguous_element(this, e, b, tmp) {
      const Index *i = index(e);
      if (!i->size_) {
        set_element(e, key, phase, size, offset);
        return 0;
      }
    }
    if (!freelist_present(s)) {
      if (retry) {
        // Not possible after opening, as write() checks for space first.  In recovery it is for one which is removed
        // later in the log, as those which remain did fit: see recover_full_sector in test_regress.cc.
        if (opened_) hdb()->err("freelist empty, slice %d generation %d sector %d", slice_->islice_, igen_, s);
        return -1;
      } else {
        clean_sector(s);
        retry = 1;
        goto Lretry;
      }
    }
  }
  int f = freelist_head(s);
  int e = overflow_element(s, f);
  const Index *i = index(e);
  int n = i->next_;
  if (n == f)
    set_freelist_present(s, 0);
  else
    set_freelist_head(s, n);
  int nn = 0;
  if (overflow_present(b)) {
    nn = overflow_head(b);
  } else {
    set_overflow_present(b, 1);
    nn = f;  // indicates end-of-list
  }
  set_overflow_head(b, f);
  set_element(e, key, phase, size, offset);
  set_next(e, nn);
  return 0;
}

bool Gen::delete_key(uint64_t key, uint32_t phase, uint32_t size, uint32_t offset) {
  debug_log_it(key, 0, DEBUG_LOG_DEL_KEY);
  int b = ((uint32_t)key) % buckets_;
  int s = bucket_to_sector(b);
  uint16_t tag = KEY2TAG(key);
  foreach_contiguous_element(*this, e, b, tmp) {
    const Index *i = index(e);
    if (i->offset_ == offset && i->tag_ == tag && i->size_ == size && i->phase_ == phase) {
      if (overflow_present(b)) {
        int ee = overflow_element(s, overflow_head(b));
        copy_index(e, ee);
        delete_overflow_element(ee, -1, b);
      } else
        clear_element(e);  // just blow it away
      goto Ldeleted;
    }
  }
  foreach_overflow_element(this, e, b, p) {
    const Index *i = index(e);
    if (i->offset_ == offset && i->tag_ == tag && i->size_ == size && i->phase_ == phase) {
      delete_overflow_element(e, p, b);
      goto Ldeleted;
    }
  }
  return false;
Ldeleted:
  dirty_sector(s);
  return true;
}

void Gen::delete_collision(uint64_t key) {
  int b = ((uint32_t)key) % buckets_;
  int s = bucket_to_sector(b);
  uint16_t tag = KEY2TAG(key);
  foreach_contiguous_element(*this, e, b, tmp) {
    const Index *i = index(e);
    if (i->tag_ == tag && i->size_) {
      if (overflow_present(b)) {
        int ee = overflow_element(s, overflow_head(b));
        copy_index(e, ee);
        delete_overflow_element(ee, -1, b);
      } else
        clear_element(e);  // just blow it away
      goto Ldeleted;
    }
  }
  foreach_overflow_element(this, e, b, p) {
    const Index *i = index(e);
    if (i->tag_ == tag && i->size_) {
      delete_overflow_element(e, p, b);
      goto Ldeleted;
    }
  }
  return;
Ldeleted:
  dirty_sector(s);
  return;
}

// All of the entries for a record are in the same record in the log.
void Gen::reserve_log_space(uint64_t l) {
Lagain:
  WriteBuffer *b = &lbuf_[cur_log_];
  if (b->writing_) {
    wait_for_write_to_complete(b);
    goto Lagain;
  }
  if (b->cur_ + l >= b->end_) {
    if (committed_write_serial_ < b->committed_write_serial_)
      commit_upto(b->committed_write_serial_);  // may release the lock
    else
      write_log_buffer();
    goto Lagain;
  }
}

void Gen::insert_log(uint64_t *key, int nkeys, Index *i) {
  int l = log_entry_size(nkeys);
  WriteBuffer *b = &lbuf_[cur_log_];
  assert(b->cur_ + l < b->end_);
  LogEntry *le = (LogEntry *)b->cur_;
  uint64_t *e = (uint64_t *)b->cur_;
  le->reserved_ = 0;
  le->nkeys_ = nkeys;
  int x = sizeof(LogEntry) / sizeof(uint64_t);
  memcpy(&e[x], i, sizeof(Index));
  x += sizeof(Index) / sizeof(uint64_t);
  memcpy(&e[x], key, nkeys * sizeof(*key));
  assert(l == ((uint8_t *)&e[x + nkeys]) - b->cur_);
  b->cur_ += l;
  WriteBuffer *w = &wbuf_[cur_write_];  // the end of the data for this entry
  b->committed_write_position_ = w->offset_ - data_offset_ + (w->cur_ - w->start_);
  b->committed_write_serial_ = header_->write_serial_;
  b->committed_phase_ = w->phase_;
}

// Can the sector hold all of its pending inserts?  Mirrors insert_key(): free
// elements in the bucket are used first, then the overflow elements shared by the sector.
int Gen::sector_has_space(int s) {
  int needed = 0;
  for (int b = sector_to_bucket(s); b < sector_to_bucket(s) + BUCKETS_PER_SECTOR; b++) {
    auto it = pending_inserts_.find(b);
    if (it == pending_inserts_.end()) continue;
    int n = it->second;
    foreach_contiguous_element(this, e, b, tmp) if (!index(e)->size_) n--;
    if (n > 0) needed += n;
  }
  if (!needed) return 1;
  if (!freelist_present(s)) return 0;
  for (int i = freelist_head(s);;) {
    if (!--needed) return 1;
    int n = index(overflow_element(s, i))->next_;
    if (n == i) return 0;
    i = n;
  }
}

// Space in the log for the entries which check_index_space() may drop, given what the write itself needs.
uint64_t Gen::log_space_to_drop(uint64_t log_bytes, int nkeys) {
  if (database_ || sizeof(LogHeader) + log_bytes + 1 >= log_buffer_size_) return 0;
  return std::min<uint64_t>((uint64_t)nkeys * log_entry_size(1), log_buffer_size_ - sizeof(LogHeader) - log_bytes - 1);
}

// Unless nothing may be lost, drop the oldest of the entries which leave space for one in bucket b of the sector.  Not
// those which are being removed or replaced, as a new one may be about to use the same entry, nor any in "keep".  This is
// logged as a remove, since otherwise after a crash it could be found again along with a value which has replaced it. The
// caller has the SectorWriter.
bool Gen::drop_oldest(int s, int b, std::span<const Index> keep) {
  if (header_->retention_ == RETENTION_DATABASE) return false;
  int oldest = -1, bucket = 0;
  uint64_t first = 0;
  auto same = [](const Index &x, const Index &y) { return x.offset_ == y.offset_ && x.phase_ == y.phase_; };
  auto check = [&](int e, int eb) {
    const Index &i = *index(e);
    uint64_t position;
    if (!i.size_ || !find_position(i, committed_, data_size_, &position) || (oldest >= 0 && position >= first)) return;
    if (std::any_of(keep.begin(), keep.end(), [&](const Index &k) { return k.size_ && same(k, i); })) return;
    for (uint64_t n = sector_state_[s].load(std::memory_order_relaxed) & SECTOR_LOOKASIDE; n; n = lookaside_[n].next) {
      const Index l = std::bit_cast<Index>(lookaside_[n].index);
      if (l.next_ && same(l, i)) return;
    }
    oldest = e, bucket = eb, first = position;
  };
  for (int eb = sector_to_bucket(s); eb < sector_to_bucket(s) + BUCKETS_PER_SECTOR; eb++) {
    if (eb != b && !overflow_present(eb)) continue;  // would only leave space in that bucket
    foreach_contiguous_element(this, e, eb, tmp) check(e, eb);
    foreach_overflow_element(this, e, eb, tmp) check(e, eb);
  }
  if (oldest < 0) return false;
  // The key is not known, but only these parts of it are used to find the entry.
  Index i = *index(oldest);
  uint64_t key = (uint64_t)i.tag_ << 48 | (uint32_t)bucket;
  delete_key(key, i.phase_, i.size_, i.offset_);
  dropped_++;
  if (opened_) {
    Index removed(i.offset_, 0, i.size_, 1, i.phase_);
    insert_log(&key, 1, &removed);
  }
  return true;
}

// In recovery, of a record which replaces the others for the key but did not find any.  If there is one in the index then
// it had been dropped, see drop_oldest(), and the log for that was lost.  Reads the key of any with the same tag, which
// are few.
void Gen::drop_values(uint64_t key, const Data *d) {
  if (header_->retention_ == RETENTION_DATABASE) return;
  const int b = key_to_bucket(key);
  std::vector<Index> found;
  auto check = [&](const Index &i) {
    if (i.size_ && i.tag_ == KEY2TAG(key) && (i.offset_ != d->offset_ || i.phase_ != d->phase_)) found.push_back(i);
  };
  foreach_contiguous_element(this, e, b, tmp) check(*index(e));
  foreach_overflow_element(this, e, b, tmp) check(*index(e));
  for (const Index &i : found)
    if (read_key(i, key) > 0) delete_key(key, i.phase_, i.size_, i.offset_);
}

// Inserts into the index happen after write() returns, so check now that they will succeed.  "log_bytes" is the space
// there is in the log for entries which are dropped to make space for these.
int Gen::check_index_space(uint64_t *key, int nkeys, uint64_t log_bytes, std::span<const Index> keep) {
  int res = 0, drop = log_bytes / log_entry_size(1);
  for (int i = 0; i < nkeys; i++) pending_inserts_[key_to_bucket(key[i])]++;
  for (int i = 0; i < nkeys && !res; i++) {
    int s = bucket_to_sector(key_to_bucket(key[i]));
    if (sector_has_space(s)) continue;
    clean_unlocked_sector(s);  // reclaim entries for overwritten data
    while (!res && !sector_has_space(s)) {
      SectorWriter w(this, s);
      if (drop-- <= 0 || !drop_oldest(s, key_to_bucket(key[i]), keep)) res = -1;
    }
  }
  for (int i = 0; i < nkeys; i++) {
    auto it = pending_inserts_.find(key_to_bucket(key[i]));
    if (!--it->second) pending_inserts_.erase(it);
  }
  return res;
}

void Gen::insert_lookaside(uint64_t key, Index *i, const Data *d) {
  auto &state = sector_state_[key_to_sector(key)];
  uint64_t s = state.load(std::memory_order_relaxed), n = lookaside_free_;
  assert(s & SECTOR_CHANGE);
  if (n)
    lookaside_free_ = lookaside_[n].next;
  else
    n = lookaside_unused_++;
  assert(n <= 2 * WRITE_BUFFERS * (hdb()->write_buffer_size_ / sizeof(KeyChain)));
  lookaside_count_++;
  store_release(lookaside_[n].key, key);
  store_release(lookaside_[n].index, std::bit_cast<uint64_t>(*i));
  store_release(lookaside_[n].data, (uint64_t)d);
  store_release(lookaside_[n].next, 0);
  uint64_t last = s & SECTOR_LOOKASIDE;
  if (!last)
    state.store(s + n, std::memory_order_relaxed);
  else {
    while (lookaside_[last].next) last = lookaside_[last].next;
    store_release(lookaside_[last].next, n);
  }
  if (!i->next_ && !i->tag_) pending_inserts_[key_to_bucket(key)]++;
  debug_log_it(key, i, DEBUG_LOG_INSERT_LA);
}

int Gen::delete_lookaside(uint64_t key, Index *i) {
  auto &state = sector_state_[key_to_sector(key)];
  uint64_t s = state.load(std::memory_order_relaxed), last = 0, n = s & SECTOR_LOOKASIDE;
  assert(s & SECTOR_CHANGE);
  for (; n; last = n, n = lookaside_[n].next) {
    Index l = std::bit_cast<Index>(lookaside_[n].index);
    // The size is not compared as it will mismatch on removes.
    if (lookaside_[n].key == key && l.offset_ == i->offset_ && l.next_ == i->next_ && l.phase_ == i->phase_) break;
  }
  int r = n != 0;
  bool pending = r && !i->next_ && !std::bit_cast<Index>(lookaside_[n].index).tag_;
  if (r) {
    uint64_t next = lookaside_[n].next;
    if (last)
      store_release(lookaside_[last].next, next);
    else
      state.store((s & ~SECTOR_LOOKASIDE) + next, std::memory_order_relaxed);
    store_release(lookaside_[n].next, lookaside_free_);
    lookaside_free_ = n;
    lookaside_count_--;
  }
  if (pending) {
    auto it = pending_inserts_.find(key_to_bucket(key));
    if (!--it->second) pending_inserts_.erase(it);
  }
  if (r) debug_log_it(key, i, DEBUG_LOG_DELETE_LA);
  return r;
}

// Add the header and keys of a record to the current buffer.  Readers do not use it until complete() sets the magic.
static Data *add_record(Gen *g, WriteBuffer *b, uint64_t *key, int nkeys, uint32_t size) {
  Data *d = (Data *)b->cur_;
  __atomic_store_n(&d->magic_, 0, __ATOMIC_RELAXED);
  d->write_serial_ = g->header_->write_serial_++;
  d->slice_ = g->slice_->islice_;
  d->gen_ = g->igen_;
  d->reserved1_ = 0;
  d->offset_ = (b->offset_ + (b->cur_ - b->start_) - g->data_offset_) / ATOMIC_WRITE_SIZE;
  ((&d->offset_)[1]) = 0;  // clear flags
  d->phase_ = b->phase_;
  d->size_ = size;
  d->nkeys_ = nkeys;
  memset((void *)d->chain_, 0, nkeys * sizeof(KeyChain));
  for (int i = 0; i < nkeys; i++) d->chain_[i].key_ = key[i];
  DATA_TO_FOOTER(d)->nkeys_ = nkeys;
  b->copying_.fetch_add(1, std::memory_order_relaxed);
  b->cur_ += size_to_length(size);
  return d;
}

int Gen::reserve(uint64_t *key, int nkeys, uint64_t value_len, Reservation *r) {
  if (io_error_ || hdb()->read_only_) return -1;
  uint64_t hsize = sizeof(Data) + sizeof(DataFooter) + (nkeys - 1) * sizeof(KeyChain);
  uint32_t size = length_to_size(std::max<uint64_t>(value_len, sizeof(Index)) + hsize);  // see cancel()
  // It must also be possible to move it, see reserve_move().
  int error;
  uint64_t log_bytes = (database_ ? 2 : 1) * log_entry_size(nkeys), drop_bytes = log_space_to_drop(log_bytes, nkeys);
  WriteBuffer *b = get_buffer(log_bytes + drop_bytes, size_to_length(size), Use::Write, &error);
  debug_log_it(*key, 0, DEBUG_LOG_WRITE);
  if (!b) return error;
  if (io_error_) return -1;  // may have failed while waiting for the buffer
  if (check_index_space(key, nkeys, drop_bytes)) return HashDB::ERROR_INDEX_FULL;
  Data *d = add_record(this, b, key, nkeys, size);
  count_written(size_to_length(size));
  pending_used_ += size_to_length(size);
  if (hdb()->chain_collisions_) chain_keys_for_write(d);
  Index index(d->offset_, 0, d->size_, 0, d->phase_);
  insert_log(key, nkeys, &index);
  for (int i = 0; i < nkeys; i++) {
    SectorWriter w(this, key_to_sector(key[i]));
    insert_lookaside(key[i], &index, d);
  }
  *r = {b, d, d->write_serial_ + 1};
  return 0;
}

// Change a record to one which removes itself, there is always space for that.  See commit_data().
static uint64_t cancel(Data *d) {
  Index index(d->offset_, 0, d->size_, 1, d->phase_);
  d->remove_ = 1;
  memcpy(DATA_TO_PTR(d), (void *)&index, sizeof(index));  // may be unaligned
  return sizeof(index);
}

void Gen::complete(const Reservation &r, uint64_t value_len, const HashDB::SerializeFn &serializer) {
  Data *d = r.data;
  uint8_t *target = (uint8_t *)DATA_TO_PTR(d), *end = (uint8_t *)d + size_to_length(d->size_);
  std::exception_ptr error;
  try {
    d->length_ = serializer(std::span<uint8_t>(target, value_len));
  } catch (...) {
    d->length_ = cancel(d);
    error = std::current_exception();
  }
  if (target + d->length_ < end) memset(target + d->length_, 0, end - (target + d->length_));
  complete(r);
  if (error) std::rethrow_exception(error);
}

void Gen::complete(const Reservation &r) {
  // From here on it can be read, other than the hash.
  __atomic_store_n(&r.data->magic_, DATA_MAGIC, __ATOMIC_RELEASE);
  hash_data(r.data, r.data->hash_);
  // From here on the buffer can be written and reused.
  if (r.buffer->copying_.fetch_sub(1, std::memory_order_release) == 1) r.buffer->copying_.notify_all();
}

// With the lock or the mutex of the shard.
void Gen::find_locked(uint64_t key, FoundIndexes &found) {
  int b = key_to_bucket(key);
  uint16_t tag = KEY2TAG(key);
  const uint64_t nodes = sector_state_[bucket_to_sector(b)].load(std::memory_order_relaxed) & SECTOR_LOOKASIDE;
  auto lookaside = [&](auto &&f) {
    for (uint64_t n = nodes; n; n = lookaside_[n].next)
      if (lookaside_[n].key == key) f(std::bit_cast<Index>(lookaside_[n].index), (const Data *)lookaside_[n].data);
  };
  found.clear();
  lookaside([&](const Index &i, const Data *d) {
    if (!i.next_) found.add(i, d);
  });
  lookaside([&](const Index &i, const Data *d) {
    if (i.next_ && d) found.replace(i, d);
  });
  auto check = [&](const Index &i) {
    if (i.tag_ != tag || !i.size_) return;
    bool removed = false;
    const Data *moved_to = nullptr;
    lookaside([&](const Index &l, const Data *d) {
      if (!l.next_ || l.offset_ != i.offset_ || l.phase_ != i.phase_) return;
      removed = true;
      moved_to = d;
    });
    if (!removed || moved_to) found.add(i, nullptr, moved_to);
  };
  foreach_contiguous_element(this, e, b, tmp) check(*index(e));
  foreach_overflow_element(this, e, b, tmp) check(*index(e));
  found.committed = committed_;
}

// Drop those for which write() has not returned as the value is still being copied, or which failed.  With
// chain_collisions_ the others in the write buffers replace those on disk.  The buffers must be pinned.
void Gen::drop_incomplete(FoundIndexes &found) {
  if (found.moving) drop_moving(found);
  int n = 0;
  for (int i = 0; i < found.n; i++) {
    const Data *d = found.data[i];
    if (d && (__atomic_load_n(&d->magic_, __ATOMIC_ACQUIRE) != DATA_MAGIC || d->remove_)) continue;
    if (!d && n && found.data[0] && hdb()->chain_collisions_) break;
    found.index[n] = found.index[i];
    found.data[n++] = d;
  }
  found.n = n;
}

// Of a record which is being moved or replaced use exactly one of the two: the old one if the new one is incomplete.  This
// is checked once for both, as it may be completed meanwhile.  If the new one was not found then it has been removed.
void Gen::drop_moving(FoundIndexes &found) {
  bool drop[FoundIndexes::MAX] = {};
  for (int i = 0; i < found.n; i++) {
    if (!found.moved_to[i]) continue;
    int copy = std::find(found.data, found.data + found.n, found.moved_to[i]) - found.data;
    bool incomplete = copy < found.n && __atomic_load_n(&found.data[copy]->magic_, __ATOMIC_ACQUIRE) != DATA_MAGIC;
    drop[incomplete ? copy : i] = true;
  }
  int n = 0;
  for (int i = 0; i < found.n; i++) {
    if (drop[i]) continue;
    found.index[n] = found.index[i];
    found.data[n++] = found.data[i];
  }
  found.n = n;
}

void Gen::chain_keys_for_write(Data *d) {
  for (uint32_t i = 0; i < d->nkeys_; i++) {
    FoundIndexes found;
    find_locked(d->chain_[i].key_, found);
    // The newest: those in the lookaside are in order, and otherwise there is normally only one.
    int last = 0;
    while (last + 1 < found.n && found.data[last + 1]) last++;
    if (found.n) d->chain_[i].next_ = found.index[last];
  }
}

int Gen::reserve_remove(uint64_t *key, int nkeys, Index *i, Reservation *r, bool check) {
  if (io_error_ || hdb()->read_only_) return -1;
  assert(nkeys);
  uint64_t hsize = sizeof(Data) + sizeof(DataFooter) + (nkeys - 1) * sizeof(KeyChain);
  uint32_t size = length_to_size(hsize + sizeof(Index));
  uint64_t l = size_to_length(size);
  int error;
  WriteBuffer *b = get_buffer(log_entry_size(nkeys), l, Use::Remove, &error);
  if (!b || io_error_) return -1;
  if (check && std::none_of(key, key + nkeys, [&](uint64_t k) { return in_use(k, *i); })) return 1;
  Data *d = add_record(this, b, key, nkeys, size);
  count_written(l);
  d->remove_ = 1;
  d->length_ = sizeof(Index);
  memcpy(DATA_TO_PTR(d), (void *)i, sizeof(Index));  // may be unaligned
  memset((char *)d + hsize + sizeof(Index), 0, l - hsize - sizeof(Index));
  *r = {b, d, d->write_serial_ + 1};
  return 0;
}

// Is the record at this position used for the key?  The caller has the lock.
bool Gen::in_use(uint64_t key, const Index &i) {
  bool written = false;
  for (uint64_t n = sector_state_[key_to_sector(key)].load(std::memory_order_relaxed) & SECTOR_LOOKASIDE; n;
       n = lookaside_[n].next) {
    const Index l = std::bit_cast<Index>(lookaside_[n].index);
    if (lookaside_[n].key != key || l.offset_ != i.offset_ || l.phase_ != i.phase_) continue;
    if (l.next_) return false;
    written = true;
  }
  return written || find_key(key, i.phase_, i.size_, i.offset_) >= 0;
}

int Gen::reserve_move(const DataRead &from, Reservation *r, Use use) {
  const Data *d = (const Data *)from.buf;
  if (io_error_ || hdb()->read_only_ || hdb()->chain_collisions_) return -1;
  int error;
  WriteBuffer *b = get_buffer(2 * log_entry_size(d->nkeys_), size_to_length(d->size_), use, &error);
  if (!b || io_error_) return -1;
  // The lock is not released from here on.  The old record is used until the copy is complete, so it must not be
  // overwritten by the end of this buffer or the next, which may be submitted before then.  Each may be followed by
  // almost as much padding.  This is also not so if the database was reinitialized since the read.
  // A database never overwrites one which is in use.
  if (database_ ? evacuated_ > from.position + data_size_
                : submitted_ + 2 * WRITE_BUFFERS * hdb()->write_buffer_size_ > from.position + data_size_)
    return 1;
  if (from.position + size_to_length(d->size_) > committed_) return 1;
  std::vector<uint64_t> keys;
  std::unordered_set<uint64_t> seen;
  for (uint32_t i = 0; i < d->nkeys_; i++) {
    uint64_t key = d->chain_[i].key_;
    if (in_use(key, from.index) && seen.insert(key).second) keys.push_back(key);
  }
  if (keys.empty()) return 1;
  uint64_t hsize = sizeof(Data) + sizeof(DataFooter) + (keys.size() - 1) * sizeof(KeyChain);
  Data *n = add_record(this, b, keys.data(), keys.size(), length_to_size(d->length_ + hsize));
  assert(n->size_ <= d->size_);
  n->moved_ = n->replaces_ = 1;
  refresh_budget_ -= size_to_length(n->size_);
  for (uint32_t i = 0; i < n->nkeys_; i++)
    n->chain_[i].next_ = Index(d->offset_, KEY2TAG(keys[i]), d->size_, 0, d->phase_);
  Index index(n->offset_, 1, n->size_, 0, n->phase_), removed(d->offset_, 0, d->size_, 1, d->phase_);
  insert_log(keys.data(), keys.size(), &removed);
  insert_log(keys.data(), keys.size(), &index);
  for (uint64_t key : keys) {
    SectorWriter w(this, key_to_sector(key));
    insert_lookaside(key, &index, n);
    insert_lookaside(key, &removed, n);
  }
  *r = {b, n, n->write_serial_ + 1};
  return 0;
}

void Gen::complete_value(const Reservation &r, const void *data, uint64_t len) {
  Data *d = r.data;
  uint8_t *target = (uint8_t *)DATA_TO_PTR(d), *end = (uint8_t *)d + size_to_length(d->size_);
  d->length_ = len;
  if (len) memcpy(target, data, len);
  memset(target + len, 0, end - (target + len));
  complete(r);
}

void Gen::complete_move(const DataRead &from, const Reservation &r) {
  const Data *d = (const Data *)from.buf;
  complete_value(r, DATA_TO_PTR(d), d->length_);
}

// The copy has a new hash, so do not make corrupt data valid.
bool Gen::verify_for_move(const DataRead &r) {
  if (verify_data_hash((Data *)r.buf)) return true;
  hdb()->err("hash mismatch moving data, slice %d generation %d offset %lld", slice_->islice_, igen_,
             (long long)r.index.offset_ * ATOMIC_WRITE_SIZE);
  return false;
}

int Gen::relocate(const DataRead &from) {
  if (!from.from_disk || !from.ok || from.overwritten) return 1;
  if (!verify_for_move(from)) return -1;
  Reservation r;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (int res = reserve_move(from, &r)) return res;
  }
  complete_move(from, r);
  return 0;
}

// Would get_buffer() return without waiting?
bool Gen::has_space(uint64_t log_bytes, uint64_t l) {
  const WriteBuffer &b = lbuf_[cur_log_], &w = wbuf_[cur_write_];
  return !b.writing_ && !w.writing_ && b.cur_ + log_bytes < b.end_ && w.cur_ + l <= w.end_ &&
         w.offset_ + (w.cur_ - w.start_) + l <= data_offset_ + data_size_;
}

// Bytes written other than by moves, so that more may be moved.  What can be saved up is limited, so that after a lot of
// writes there are not a lot of moves at once.  Needs the lock.
void Gen::count_written(uint64_t bytes) {
  if (keeping_) keep_budget_ = std::min<int64_t>(keep_budget_ + (int64_t)(bytes * hdb()->keep_limit_), data_size_ / 4);
  if (refresh_age_ == std::numeric_limits<uint64_t>::max()) return;
  refresh_budget_ = std::min<int64_t>(refresh_budget_ + (int64_t)(bytes * hdb()->refresh_limit_), data_size_ / 4);
}

void Gen::refresh_old(const DataRead &r, uint64_t key) {
  const uint64_t MAX_INLINE = 32 << 10;  // copying and hashing more takes too long
  const Data *d = (const Data *)r.buf;
  if (std::none_of(d->chain_, d->chain_ + d->nkeys_, [&](const KeyChain &k) { return k.key_ == key; })) return;
  const uint64_t l = size_to_length(d->size_);
  if (l <= MAX_INLINE) {
    if (!r.hash_checked && !verify_for_move(r)) return;  // if it was then it was valid, and has not changed since
    std::unique_lock<std::mutex> lock(mutex_, std::try_to_lock);
    if (lock && has_space(2 * log_entry_size(d->nkeys_), l)) {
      Reservation to;
      if (reserve_move(r, &to)) return;
      lock.unlock();
      complete_move(r, to);
      refreshed_++;
      return;
    }
  }
  // Otherwise with a copy in another thread, though not if too many are waiting.
  if (refreshing_.fetch_add(l) + l > hdb()->write_buffer_size_) {
    refreshing_ -= l;
    return;
  }
  struct Job {
    Gen *gen;
    DataRead read;
  };
  auto job = new Job{this, r};
  job->read.buf = new_aligned(l);
  memcpy(job->read.buf, r.buf, l);
  auto run = [](void *p) -> void * {
    std::unique_ptr<Job> job((Job *)p);
    if (!job->gen->relocate(job->read)) job->gen->refreshed_++;
    const uint64_t l = size_to_length(((Data *)job->read.buf)->size_);
    delete_aligned(job->read.buf);
    job->gen->refreshing_ -= l;
    return nullptr;
  };
  try {
    hdb()->thread_pool_->add_job(run, job);
  } catch (const std::runtime_error &) {  // this read is one of the last which close() waits for
    delete_aligned(job->read.buf);
    delete job;
    refreshing_ -= l;
  }
}

// --- Retention::Database

// The space which can be written before what has not been evacuated.
uint64_t Gen::space() {
  const WriteBuffer &w = wbuf_[cur_write_];
  const uint64_t end = submitted_ + (w.writing_ ? 0 : w.cur_ - w.start_);
  return evacuated_ > end ? evacuated_ - end : 0;
}

// With the lock, or before it is in use.  Nothing has been evacuated yet, though what is not in use is soon found.
int Gen::init_database() {
  const uint64_t w = hdb()->write_buffer_size_;
  const double limit = std::clamp(hdb()->fill_limit_, 0.0, 0.9);
  evacuate_bytes_ = std::clamp(ROUND_DOWN_SAFE_BLOCK_SIZE(data_size_ / 64), w, 4 * w);
  // Each write to disk is filled to an entire block, so moving records which are all in use needs more space than these
  // had.  Also for: a record over the end of the range, one which does not fit before the end of the data area, both for
  // evacuation and the last write before it, and the buffer.
  reserve_ = evacuate_bytes_ + 4 * w + 2 * block_size() * (data_size_ / w);
  evacuate_ahead_ = reserve_ + evacuate_bytes_ + 2 * w;
  used_limit_ = data_size_ * limit;
  // Otherwise it would move records for ever, and not find enough space.
  if (evacuate_ahead_ + evacuate_bytes_ > (data_size_ - used_limit_) * 3 / 4) {
    hdb()->err("too small for a database, use a larger size, smaller write_buffer_size_ or lower fill_limit_, gen %d '%s'",
               igen_, slice_->pathname_);
    return -1;
  }
  used_ = count_used();
  evacuated_ = submitted_.load();
  listed_.clear();
  next_listed_ = 0;
  listed_end_ = 0;
  evacuate_stuck_ = stop_evacuating_ = false;
  database_ = true;
  return 0;
}

// Once all of them are open.
int Gen::convert_to_database() {
  std::lock_guard<std::mutex> lock(mutex_);
  if (header_->retention_ == RETENTION_DATABASE) return 0;
  if (!database_) {  // first check that all can be
    if (header_->unverified_) {
      hdb()->err("some data may have been lost in a crash, this can be a database after it is overwritten, gen %d '%s'",
                 igen_, slice_->pathname_);
      return -1;
    }
    if (init_database()) return -1;
    if (used_ <= used_limit_) return 0;
    hdb()->err("too much is in use for a database, %llu of %llu bytes, gen %d '%s'", (unsigned long long)used_,
               (unsigned long long)data_size_, igen_, slice_->pathname_);
    return -1;
  }
  refresh_age_ = std::numeric_limits<uint64_t>::max();
  header_->retention_ = RETENTION_DATABASE;
  header_->major_version_ = HDB_DATABASE_VERSION;
  return checkpoint();
}

// The entries of a sector.  Needs its mutex or the lock.
template <typename F>
void Gen::foreach_entry(int s, F &&f) {
  for (int b = sector_to_bucket(s); b < sector_to_bucket(s) + BUCKETS_PER_SECTOR; b++) {
    foreach_contiguous_element(this, e, b, tmp) if (index(e)->size_) f(*index(e));
    foreach_overflow_element(this, e, b, tmp) if (index(e)->size_) f(*index(e));
  }
}

// The records in the index which start at these positions, which are in the same pass, in order.  Without the lock.
void Gen::list_records(uint64_t begin, uint64_t end, std::vector<Listed> &listed) {
  const uint64_t pass = begin / data_size_, first = begin - pass * data_size_, last = end - pass * data_size_;
  listed.clear();
  for (int s = 0; s < sectors(); s++) {
    std::lock_guard<std::mutex> lock(sector_shard(s).mutex);
    foreach_entry(s, [&](const Index &i) {
      const uint64_t o = (uint64_t)i.offset_ * ATOMIC_WRITE_SIZE;
      if (i.phase_ == (pass & 1) && o >= first && o < last) listed.push_back({pass * data_size_ + o, (uint32_t)i.size_, s});
    });
  }
  std::sort(listed.begin(), listed.end(), [](auto &a, auto &b) { return a.position < b.position; });
}

// With the lock, so that the entries do not change, though this takes the mutexes of the sectors.
uint64_t Gen::count_used() {
  const uint64_t part = ROUND_TO(data_size_ / 16, SAFE_BLOCK_SIZE);  // to use less memory
  uint64_t used = 0;
  std::vector<Listed> l;
  used_keys_.clear();
  for (int phase = 0; phase < 2; phase++)
    for (uint64_t begin = 0; begin < data_size_; begin += part) {
      list_records(phase * data_size_ + begin, phase * data_size_ + std::min(begin + part, data_size_), l);
      for (size_t i = 0, j; i < l.size(); i = j) {
        for (j = i; j < l.size() && l[j].position == l[i].position;) j++;
        used += size_to_length(l[i].size);
        const uint64_t offset = (l[i].position - phase * data_size_) / ATOMIC_WRITE_SIZE;
        if (j - i > 1) used_keys_[used_key(Index(offset, 0, 0, 0, phase))] = j - i;
      }
    }
  return used;
}

void Gen::start_evacuating() {
  if (database_)
    evacuate_thread_ = std::thread(&Gen::evacuate_main, this);
  else if (keeping_)
    evacuate_thread_ = std::thread(&Gen::keep_main, this);
}

void Gen::stop_evacuating() {
  if (!evacuate_thread_.joinable()) return;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    stop_evacuating_ = true;
    evacuate_condition_.notify_all();
    write_condition_.notify_all();
  }
  evacuate_thread_.join();
}

void Gen::evacuate_main() {
  std::unique_lock<std::mutex> lock(mutex_);
  while (!stop_evacuating_) {
    if (io_error_ || space() >= evacuate_ahead_) {
      evacuate_condition_.wait(lock);
      continue;
    }
    evacuate_stuck_ = evacuate_range() != 0;
    if (!evacuate_stuck_) continue;
    write_condition_.notify_all();  // those waiting for space return an error
    evacuate_condition_.wait_for(lock, std::chrono::milliseconds(100));  // it may be removed
  }
}

// Read the records, and call the function with each which is valid.  Without the lock.
template <typename F>
void Gen::read_listed(const std::vector<Listed> &batch, F &&f) {
  const uint64_t pass = batch[0].position / data_size_ * data_size_;
  const uint64_t start = ROUND_DOWN(batch[0].position - pass, block_size());
  uint64_t end = 0;
  for (auto &l : batch) end = std::max(end, l.position - pass + size_to_length(l.size));
  const uint64_t bytes = ROUND_TO(end, block_size()) - start;
  std::unique_ptr<void, void (*)(void *)> buf(new_aligned(bytes), delete_aligned);
  if (pread(slice_->fd_, buf.get(), bytes, data_offset_ + start) != (ssize_t)bytes) return;
  uint64_t last = 0;
  for (auto &l : batch) {
    if (l.position == last) continue;  // for several keys
    last = l.position;
    const uint64_t o = l.position - pass, len = size_to_length(l.size);
    Data *d = (Data *)((char *)buf.get() + (o - start));
    if (d->magic_ != DATA_MAGIC || d->size_ != l.size || d->offset_ != o / ATOMIC_WRITE_SIZE || !d->nkeys_ ||
        offsetof(Data, chain_) + d->nkeys_ * sizeof(KeyChain) + sizeof(DataFooter) + d->length_ > len ||
        !verify_data_hash(d))
      continue;
    DataRead from;
    from.index = Index(d->offset_, 0, l.size, 0, (l.position / data_size_) & 1);
    from.buf = d;
    from.position = l.position;
    f(from);
  }
}

// Copy the records to the current position.  Without the lock.  Any which are not are found by evacuate_range().
void Gen::move_listed(const std::vector<Listed> &batch) {
  read_listed(batch, [&](const DataRead &from) {
    Reservation r;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (reserve_move(from, &r, Use::Evacuate)) return;
    }
    evacuated_bytes_ += size_to_length(r.data->size_);
    complete_move(from, r);  // after which the buffer may be reused
  });
}

// The next records in use from a position, and where the range with these ends.  Has the lock, but releases it.  Returns
// false after a reinit().
bool Gen::next_batch(uint64_t begin, std::vector<Listed> &batch, uint64_t *batch_end, size_t *batch_next) {
  const uint64_t epoch = evacuate_epoch_;
  if (begin >= listed_end_ || begin + data_size_ / 8 < listed_end_) {  // or since reinit()
    const uint64_t pass_end = (begin / data_size_ + 1) * data_size_;
    const uint64_t end = std::min(begin + std::max(ROUND_TO(data_size_ / 16, SAFE_BLOCK_SIZE), evacuate_bytes_), pass_end);
    std::vector<Listed> listed;
    mutex_.unlock();
    list_records(begin, end, listed);
    mutex_.lock();
    if (epoch != evacuate_epoch_) return false;
    listed_ = std::move(listed);
    next_listed_ = 0;
    listed_end_ = end;
  }
  while (next_listed_ < listed_.size() && listed_[next_listed_].position < begin) next_listed_++;
  batch.clear();
  uint64_t end = listed_end_;
  size_t next = next_listed_;
  if (next < listed_.size()) {
    // If there is a gap then that may be needed to have the space.
    if (listed_[next].position >= begin + evacuate_bytes_ || (listed_[next].position > begin && space() < reserve_))
      end = listed_[next].position;
    else {
      end = std::min(begin + evacuate_bytes_, listed_end_);
      while (next < listed_.size() && listed_[next].position < end) batch.push_back(listed_[next++]);
    }
  }
  *batch_end = end;
  *batch_next = next;
  return true;
}

// Move the records in use from the next part of the data, so that it can be overwritten.  Has the lock, but releases it.
//
// What is in use is found from the index, so it does not matter what else is in the data, for example after a crash.  No
// more entries are added for that part, as it was written almost an entire pass ago.  Before it may be overwritten:
//  - All of the copies are durable, as are any removes and values which replaced those which were there.  Otherwise after
//    a crash the index could still have the old ones.
//  - There are no entries for it in the index.  If there is one then it was not possible to read it.
int Gen::evacuate_range() {
  const uint64_t epoch = evacuate_epoch_, begin = evacuated_ - data_size_;
  std::vector<Listed> batch;
  uint64_t end;
  size_t next;
  if (!next_batch(begin, batch, &end, &next)) return 0;
  if (batch.size()) {
    mutex_.unlock();
    move_listed(batch);
    mutex_.lock();
    if (epoch != evacuate_epoch_) return 0;
  }
  if (sync_upto(header_->write_serial_)) return -1;
  if (epoch != evacuate_epoch_) return 0;
  for (auto &l : batch) {
    const Index old(l.position % data_size_ / ATOMIC_WRITE_SIZE, 0, l.size, 0, (l.position / data_size_) & 1);
    bool found = false;
    foreach_entry(l.sector, [&](const Index &i) { found = found || (i.offset_ == old.offset_ && i.phase_ == old.phase_); });
    if (!found) continue;
    if (failed_position_ != l.position)
      hdb()->err("unable to move data which is in use, slice %d generation %d offset %lld", slice_->islice_, igen_,
                 (long long)(l.position % data_size_));
    failed_position_ = l.position;
    return -1;
  }
  next_listed_ = next;
  evacuated_ = end + data_size_;
  write_condition_.notify_all();
  return 0;
}

// --- HashDB::keep_

// With the lock, or before it is in use.
int Gen::init_keeping() {
  const uint64_t w = hdb()->write_buffer_size_;
  evacuate_bytes_ = std::clamp(ROUND_DOWN_SAFE_BLOCK_SIZE(data_size_ / 64), w, 4 * w);
  reserve_ = 0;
  // Writes do not wait, so this has to be far ahead: at 1GB/s even 100MB is only 0.1 seconds.  At least what reserve_move()
  // needs, and the parts which are being moved and written.
  evacuate_ahead_ = std::max(data_size_ / 8, 2 * WRITE_BUFFERS * w + 2 * evacuate_bytes_);
  if (evacuate_ahead_ > data_size_ / 4) {
    hdb()->err("too small to keep values, use a larger size or smaller write_buffer_size_, gen %d '%s'", igen_,
               slice_->pathname_);
    return -1;
  }
  evacuated_ = submitted_.load();
  listed_.clear();
  next_listed_ = 0;
  listed_end_ = 0;
  keep_budget_ = data_size_ / 4;
  stop_evacuating_ = false;
  keeping_ = true;
  return 0;
}

void Gen::keep_main() {
  std::unique_lock<std::mutex> lock(mutex_);
  while (!stop_evacuating_) {
    if (io_error_ || space() >= evacuate_ahead_)
      evacuate_condition_.wait(lock);
    else
      keep_range();
  }
}

// Move the records which are to be kept from the next part of the data.  Has the lock, but releases it.  Unlike
// evacuate_range() this does not have to be sure that they were moved, and if it is too slow then it skips what was
// overwritten.
void Gen::keep_range() {
  if (evacuated_ < submitted_) {
    keep_skipped_ += submitted_ - evacuated_;
    evacuated_ = submitted_.load();
  }
  const uint64_t epoch = evacuate_epoch_, begin = evacuated_ - data_size_;
  std::vector<Listed> batch;
  uint64_t end;
  size_t next;
  if (!next_batch(begin, batch, &end, &next)) return;
  mutex_.unlock();
  if (batch.size())
    read_listed(batch, [&](const DataRead &from) {
      const Data *d = (const Data *)from.buf;
      if (!hdb()->keep_({(const uint8_t *)DATA_TO_PTR(d), d->length_})) return;
      Reservation r;
      {
        std::lock_guard<std::mutex> lock(mutex_);
        if (keep_budget_ <= 0) return;
        if (reserve_move(from, &r)) {  // or it is not in use any more
          if (submitted_ + 2 * WRITE_BUFFERS * hdb()->write_buffer_size_ > from.position + data_size_)
            keep_skipped_ += size_to_length(d->size_);
          return;
        }
        const uint64_t l = size_to_length(r.data->size_);
        keep_budget_ -= l;
        refresh_budget_ += l;  // which has its own limit
        evacuated_bytes_ += l;
      }
      complete_move(from, r);
    });
  mutex_.lock();
  if (epoch != evacuate_epoch_) return;
  next_listed_ = next;
  evacuated_ = end + data_size_;
}

// --- HashDB::scan()

int Gen::start_scan(GenScan &scan) {
  std::lock_guard<std::mutex> lock(mutex_);
  // So that all there is now is in the index, and what was removed or replaced is not.
  if (!hdb()->read_only_) commit_upto(header_->write_serial_);
  scan.epoch = evacuate_epoch_;
  scan.limit = committed_;
  scan.begin = scan.position = submitted_ > data_size_ ? submitted_ - data_size_ : 0;
  return 0;
}

// Is a record in the index for any of its keys, and has not been removed or replaced?  If a copy is not committed then this
// is still true of the old one.  Needs the lock.
bool Gen::is_current(const Data *d) {
  for (uint32_t k = 0; k < d->nkeys_; k++) {
    const uint64_t key = d->chain_[k].key_;
    if (find_key(key, d->phase_, d->size_, d->offset_) < 0) continue;
    bool gone = false;
    for (uint64_t n = sector_state_[key_to_sector(key)].load(std::memory_order_relaxed) & SECTOR_LOOKASIDE; n;
         n = lookaside_[n].next) {
      const Index l = std::bit_cast<Index>(lookaside_[n].index);
      const Data *by = (const Data *)lookaside_[n].data;
      if (lookaside_[n].key == key && l.next_ && l.offset_ == d->offset_ && l.phase_ == d->phase_ && (!by || !by->moved_))
        gone = true;
    }
    if (!gone) return true;
  }
  return false;
}

// Goes from the oldest record to the newest.  Records are moved meanwhile, always from in front of the write position to
// it, so a copy must be returned unless the old one was.  For each part of the data it is known what committed_ was when it
// was found what is in use there.  The index has the old one until the copy is committed, so if the copy is from after that
// then the old one was returned.
int Gen::scan_next(GenScan &scan, std::vector<HashDB::Extent> &values) {
  const uint64_t batch_bytes = 4 * hdb()->write_buffer_size_;
  auto add_part = [&](uint64_t end, uint64_t committed) {
    if (scan.parts.size() && scan.parts.back().committed == committed)
      scan.parts.back().end = end;
    else
      scan.parts.push_back({end, committed});
    scan.position = end;
  };
  while (true) {
    uint64_t committed;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (scan.epoch != evacuate_epoch_) return 1;
      if (submitted_ > scan.position + data_size_)  // overwritten, so not returned
        add_part(submitted_ - data_size_, std::numeric_limits<uint64_t>::max());
      committed = committed_;
    }
    if (scan.position >= committed || scan.position >= scan.limit + data_size_) return 1;
    if (scan.position >= scan.listed_end) {
      const uint64_t pass_end = (scan.position / data_size_ + 1) * data_size_;
      scan.listed_end = std::min({scan.position + ROUND_TO(data_size_ / 16, SAFE_BLOCK_SIZE), pass_end, committed});
      list_records(scan.position, scan.listed_end, scan.listed);
      scan.next_listed = 0;
    }
    size_t &next = scan.next_listed;
    while (next < scan.listed.size() && scan.listed[next].position < scan.position) next++;
    uint64_t end = scan.listed_end;
    std::vector<Listed> batch;
    if (next < scan.listed.size()) {
      end = std::min(scan.listed[next].position + batch_bytes, scan.listed_end);
      while (next < scan.listed.size() && scan.listed[next].position < end) batch.push_back(scan.listed[next++]);
    }
    std::vector<std::pair<Data *, uint64_t>> records;
    if (batch.size())
      read_listed(batch, [&](const DataRead &from) {
        const uint64_t l = size_to_length(((Data *)from.buf)->size_);
        Data *d = (Data *)new_aligned(l);
        memcpy(d, from.buf, l);
        records.push_back({d, from.position});
      });
    std::lock_guard<std::mutex> lock(mutex_);
    const bool same = scan.epoch == evacuate_epoch_;
    const size_t before = values.size();
    for (auto &[d, position] : records) {
      bool wanted = same && is_current(d) && (position < scan.limit || d->moved_);
      uint64_t from;
      if (wanted && d->moved_ && find_position(d->chain_[0].next_, position, data_size_, &from) && from >= scan.begin) {
        auto part = std::upper_bound(scan.parts.begin(), scan.parts.end(), from,
                                     [](uint64_t p, const GenScan::Part &x) { return p < x.end; });
        if (part != scan.parts.end() && position >= part->committed) wanted = false;
      }
      if (wanted)
        values.push_back({DATA_TO_PTR(d), (uint32_t)d->length_});
      else
        delete_aligned(d);
    }
    if (!same) return 1;
    add_part(end, committed_);
    if (values.size() > before) return 0;
  }
}

// Until the new record is complete reads find the old one, so wait for any which there are now.
void Gen::wait_for_replacement(uint64_t key) {
  auto incomplete = [&] {
    std::lock_guard<std::mutex> lock(key_shard(key).mutex);
    for (uint64_t n = sector_state_[key_to_sector(key)].load(std::memory_order_relaxed) & SECTOR_LOOKASIDE; n;
         n = lookaside_[n].next) {
      const Data *d = (const Data *)lookaside_[n].data;
      if (lookaside_[n].key == key && !std::bit_cast<Index>(lookaside_[n].index).next_ &&
          __atomic_load_n(&d->magic_, __ATOMIC_ACQUIRE) != DATA_MAGIC && d->replaces_)
        return true;
    }
    return false;
  };
  while (incomplete()) std::this_thread::yield();
}

// The copy of a record which has been moved, to be freed by the caller, or null.  If there are several copies of the
// same value for the same keys then it does not matter which.
Data *Gen::find_moved(const Data *d) {
  std::unordered_set<uint64_t> keys;
  for (uint32_t i = 0; i < d->nkeys_; i++) keys.insert(d->chain_[i].key_);
  Data *found = nullptr;
  for (uint64_t key : keys) {
    wait_for_replacement(key);
    std::vector<HashDB::Extent> hits;
    read(key, hits);
    for (auto &hit : hits) {
      Data *h = PTR_TO_DATA(hit.data);
      bool same = !found && h->moved_ && h->length_ == d->length_ && !memcmp(hit.data, DATA_TO_PTR(d), d->length_);
      for (uint32_t i = 0; i < h->nkeys_ && same; i++) same = keys.count(h->chain_[i].key_);
      if (same)
        found = h;
      else
        delete_aligned(h);
    }
    if (found) break;
  }
  return found;
}

// Write a remove of the record at a position for some of its keys, to be completed.  As for reserve_remove().
int Gen::remove_keys(uint64_t *key, int nkeys, Index old, bool check, Reservation *r) {
  Index removed(old.offset_, 0, old.size_, 1, old.phase_), index(old.offset_, 0, old.size_, 0, old.phase_);
  std::lock_guard<std::mutex> lock(mutex_);
  int res = reserve_remove(key, nkeys, &removed, r, check);
  if (res) return res;
  for (int i = 0; i < nkeys; i++) {
    // If it is being replaced for this key then the entry in the index is for the new one.
    if (!hdb()->chain_collisions_ && !in_use(key[i], index)) continue;
    SectorWriter w(this, key_to_sector(key[i]));
    if (!delete_lookaside(key[i], &index)) insert_lookaside(key[i], &removed, nullptr);
  }
  insert_log(key, nkeys, &removed);
  return 0;
}

int Gen::remove(const Data *d, HashDB::SyncMode mode) {
  Reservation r;
  Data *moved = nullptr;
  bool check = !hdb()->chain_collisions_;  // there are never copies
  while (true) {
    const Data *from = moved ? moved : d;
    std::vector<uint64_t> keys(from->nkeys_);
    for (uint32_t i = 0; i < from->nkeys_; i++) keys[i] = from->chain_[i].key_;
    int res = remove_keys(keys.data(), keys.size(), Index(from->offset_, 0, from->size_, 0, from->phase_), check, &r);
    delete_aligned(moved);
    moved = nullptr;
    if (res < 0) return -1;
    if (!res) break;
    // It was moved since it was read.  If there is no copy then it has been removed, replaced or overwritten.  Write a
    // record for it even so, as with a SyncMode the caller expects that it was removed durably.
    moved = find_moved(d);
    if (!moved) check = false;
  }
  complete(r);
  if (!hdb()->chain_collisions_)
    for (uint32_t i = 0; i < d->nkeys_ && d->nkeys_ > 1; i++) wait_for_replacement(d->chain_[i].key_);
  if (mode == HashDB::SyncMode::Async) return 0;
  std::lock_guard<std::mutex> lock(mutex_);
  return sync_upto(r.serial, mode == HashDB::SyncMode::Sync ? hdb()->sync_wait_msec_ : 0);
}

// Call with the index, and data if in a write buffer, of the current values, including those which only have the same tag.
// Needs the lock or the mutex of the shard.  Returns false if one is being moved, so there will soon be another.
// Writes which have not returned are not included, so are as if after this.
template <typename F>
bool Gen::foreach_value(uint64_t key, F &&f) {
  const int b = key_to_bucket(key);
  const uint64_t nodes = sector_state_[bucket_to_sector(b)].load(std::memory_order_relaxed) & SECTOR_LOOKASIDE;
  auto removed = [&](const Index &i) {
    for (uint64_t n = nodes; n; n = lookaside_[n].next) {
      const Index l = std::bit_cast<Index>(lookaside_[n].index);
      if (lookaside_[n].key == key && l.next_ && l.offset_ == i.offset_ && l.phase_ == i.phase_) return true;
    }
    return false;
  };
  auto check = [&](const Index &i) {
    if (i.tag_ == KEY2TAG(key) && i.size_ && !removed(i)) f(i, nullptr);
  };
  foreach_contiguous_element(this, e, b, tmp) check(*index(e));
  foreach_overflow_element(this, e, b, tmp) check(*index(e));
  for (uint64_t n = nodes; n; n = lookaside_[n].next) {
    const Index l = std::bit_cast<Index>(lookaside_[n].index);
    const Data *d = (const Data *)lookaside_[n].data;
    if (lookaside_[n].key != key || l.next_) continue;
    if (__atomic_load_n(&d->magic_, __ATOMIC_ACQUIRE) != DATA_MAGIC) {
      if (d->replaces_) return false;
    } else if (!d->remove_ && !removed(l))
      f(l, d);
  }
  return true;
}

// Is the record on disk for this key?  Only reads the start, unless there are many keys.  Returns -1 on an error.
int Gen::read_key(const Index &i, uint64_t key) {
  DataRead r = begin_disk_read(i, committed_);
  if (!r.from_disk) return 0;  // overwritten
  const uint64_t skip = data_offset_ + (uint64_t)i.offset_ * ATOMIC_WRITE_SIZE - r.start, l = size_to_length(i.size_);
  int res = 0;
  for (uint64_t bytes = std::min<uint64_t>(r.bytes, SAFE_BLOCK_SIZE);; bytes = r.bytes) {
    void *buf = new_aligned(bytes);
    const Data *d = (const Data *)((char *)buf + skip);
    res = pread(slice_->fd_, buf, bytes, (off_t)r.start) == (ssize_t)bytes ? 0 : -1;
    bool more = false;
    if (!res && d->magic_ == DATA_MAGIC && !d->remove_ && d->offset_ == i.offset_) {
      uint64_t end = offsetof(Data, chain_) + d->nkeys_ * sizeof(KeyChain);
      more = end <= l && skip + end > bytes;
      if (end <= l && !more)
        for (uint32_t k = 0; k < d->nkeys_; k++) res = res || d->chain_[k].key_ == key;
    }
    delete_aligned(buf);
    if (!more) break;
  }
  std::atomic_thread_fence(std::memory_order_seq_cst);
  return submitted_ > r.position + data_size_ ? 0 : res;
}

int Gen::find_values(uint64_t key, std::vector<FoundValue> &found) {
  while (true) {
    found.clear();
    std::unique_lock<std::mutex> lock(key_shard(key).mutex);
    if (foreach_value(key, [&](const Index &i, const Data *d) { found.push_back({i, d != nullptr, d != nullptr}); })) break;
    lock.unlock();
    std::this_thread::yield();
  }
  for (auto &f : found) {
    if (f.in_buffer) continue;
    int r = read_key(f.index, key);
    if (r < 0) return -1;
    f.same_key = r;
  }
  return 0;
}

int Gen::reserve_replace(uint64_t *key, int nkeys, uint64_t len, const std::vector<std::vector<FoundValue>> &found,
                         Reservation *r) {
  if (io_error_ || hdb()->read_only_) return -1;
  // The number of nodes for a key is limited, see FoundIndexes.
  for (int i = 0; i < nkeys; i++) {
    int replacing = 0;
    for (uint64_t n = sector_state_[key_to_sector(key[i])].load(std::memory_order_relaxed) & SECTOR_LOOKASIDE; n;
         n = lookaside_[n].next)
      replacing += lookaside_[n].key == key[i] && std::bit_cast<Index>(lookaside_[n].index).tag_;
    if (replacing >= FoundIndexes::MAX_REPLACING - 1) {
      commit_upto(header_->write_serial_);
      return io_error_ ? -1 : 1;
    }
  }
  const uint64_t hsize = sizeof(Data) + sizeof(DataFooter) + (nkeys - 1) * sizeof(KeyChain);
  const uint32_t size = length_to_size(len + hsize);
  // In the log there is an entry for the new record, and for each old one with the keys next to each other which had it.
  auto same_record = [](const Index &a, const Index &b) {
    return a.offset_ == b.offset_ && a.phase_ == b.phase_ && a.size_ == b.size_;
  };
  const Index none(0, 0, 0, 0, 0);
  uint64_t log_bytes = log_entry_size(nkeys), replaced = 0;
  Index last = none;
  for (int i = 0; i < nkeys; i++) {
    Index x = none;
    for (auto &f : found[i])
      if (f.same_key) x = f.index;
    if (x.size_) log_bytes += i && same_record(x, last) ? sizeof(uint64_t) : log_entry_size(1);
    if (database_ && x.size_ && !used_keys_.count(used_key(x))) replaced += size_to_length(x.size_);
    last = x;
  }
  if (database_) log_bytes = std::max<uint64_t>(log_bytes, 2 * log_entry_size(nkeys));  // to move it
  int error;
  const uint64_t drop_bytes = log_space_to_drop(log_bytes, nkeys);
  WriteBuffer *b = get_buffer(log_bytes + drop_bytes, size_to_length(size), Use::Write, &error, replaced);
  if (!b || io_error_) return error;
  // The lock is not released from here on.
  std::vector<Index> old(nkeys, none);
  std::vector<uint64_t> need_entry;
  std::vector<uint16_t> same_entry(nkeys);
  for (int i = 0; i < nkeys; i++) {
    bool changed = false;
    bool ok = foreach_value(key[i], [&](const Index &x, const Data *d) {
      auto f = std::find_if(found[i].begin(), found[i].end(), [&](auto &f) { return same_record(f.index, x); });
      changed = changed || f == found[i].end();
      if (changed || !f->same_key) return;
      changed = old[i].size_;  // there are several
      old[i] = Index(x.offset_, KEY2TAG(key[i]), x.size_, 0, x.phase_);
      // The entry of one which is about to be overwritten may be reused before this is committed, see reserve_move().
      uint64_t position;
      same_entry[i] = d || database_ || (find_position(x, committed_, data_size_, &position) &&
                            submitted_ + 2 * WRITE_BUFFERS * hdb()->write_buffer_size_ <= position + data_size_);
    });
    if (!ok || changed) return 1;
    if (!same_entry[i]) need_entry.push_back(key[i]);
  }
  if (need_entry.size() && check_index_space(need_entry.data(), need_entry.size(), drop_bytes, old))
    return HashDB::ERROR_INDEX_FULL;
  Data *d = add_record(this, b, key, nkeys, size);
  count_written(size_to_length(size));
  pending_used_ += size_to_length(size);
  d->replaces_ = 1;
  Index index(d->offset_, 0, d->size_, 0, d->phase_);
  for (int i = 0, end; i < nkeys; i = end) {
    for (end = i; end < nkeys && same_record(old[i], old[end]); end++) d->chain_[end].next_ = old[end];
    Index removed(old[i].offset_, 0, old[i].size_, 1, old[i].phase_);
    if (old[i].size_) insert_log(&key[i], end - i, &removed);
  }
  insert_log(key, nkeys, &index);
  for (int i = 0; i < nkeys; i++) {
    SectorWriter w(this, key_to_sector(key[i]));
    Index removed(old[i].offset_, 0, old[i].size_, 1, old[i].phase_);
    index.tag_ = same_entry[i];
    insert_lookaside(key[i], &index, d);
    if (old[i].size_) insert_lookaside(key[i], &removed, d);
  }
  *r = {b, d, d->write_serial_ + 1};
  return 0;
}

// Add the value to the hits if it is for this key, otherwise free it.  Returns false on an error.
bool add_hit(Data *d, uint64_t key, std::vector<HashDB::Extent> &hit) {
  if (d == BAD_DATA) return false;
  if (!d) return true;
  for (uint32_t x = 0; x < d->nkeys_; x++) {
    if (d->chain_[x].key_ == key) {
      hit.push_back(HashDB::Extent());
      HashDB::Extent &e = hit.back();
      e.data = DATA_TO_PTR(d);
      e.len = d->length_;
      return true;
    }
  }
  delete_aligned(d);
  return true;
}

Data *Gen::read_data(const Index *i) {
  DataRead r = begin_read(i);
  if (!r.from_disk) return r.data;
  mutex_.unlock();
  read_from_disk(r);
  Data *d = finish_read(r);
  mutex_.lock();
  return d;
}

// Reading a record is in three parts, so that no mutex is held while waiting for the disk.  First find where it is. If
// it is not on disk then that is all, and the result is in "data".
//
// This one is for an entry in the index, and needs the lock.
DataRead Gen::begin_read(const Index *i) {
  DataRead r = begin_disk_read(*i, committed_);
  if (r.from_disk) r.buf = new_aligned(r.bytes);
  return r;
}

void Gen::begin_read(uint64_t key, std::vector<DataRead> &reads) {
  begin_read(key, reads, [](int) {});
}

bool Gen::might_exist(uint64_t key) {
  FoundIndexes found;
  find(key, found, [](int) {});
  return found.n;
}

// Copy a record from a write buffer, which must be pinned.
DataRead Gen::begin_buffer_read(const Index &i, const Data *b) {
  DataRead r;
  r.index = i;
  uint32_t l = size_to_length(i.size_);
  r.buf = new_aligned(l);
  // Has not been read from disk so there is no need to check the hash, which might be being set.
  Data *d = (Data *)r.buf;
  memcpy(r.buf, (const void *)b, offsetof(Data, hash_));
  memset(d->hash_, 0, sizeof(d->hash_));
  memcpy((void *)d->chain_, (const char *)b + offsetof(Data, chain_), l - offsetof(Data, chain_));
  r.data = check_read(r);
  return r;
}

// The buffer is to be allocated by the caller.  The committed position must be from when the entry was in the index: it
// may be loaded with the lock, with the mutex for the sector, or as by find_unlocked().
DataRead Gen::begin_disk_read(const Index &i, uint64_t committed) {
  DataRead r;
  r.index = i;
  // It may also have been overwritten by a write which has not completed.
  bool valid = find_position(i, committed, data_size_, &r.position);
  if (!valid || submitted_ > r.position + data_size_) {
    r.overwritten = valid;
    if (STALE_INDEX_RESULT)
      hdb()->warn("state index entry, slice %d generation %d offset %lld", slice_->islice_, igen_,
                  (long long)i.offset_ * ATOMIC_WRITE_SIZE);
    return r;
  }
  r.unverified = r.position / data_size_ < verified_from_pass_;
  // Read entire blocks.
  uint64_t o = data_offset_ + ((uint64_t)i.offset_) * ATOMIC_WRITE_SIZE;
  r.start = ROUND_DOWN(o, block_size());
  r.bytes = ROUND_TO(o + size_to_length(i.size_), block_size()) - r.start;
  r.from_disk = true;
  return r;
}

// Second, read it.
void Gen::read_from_disk(DataRead &r) {
  loaded(r, pread(slice_->fd_, r.buf, r.bytes, (off_t)r.start) == (ssize_t)r.bytes);
}

void Gen::loaded(DataRead &r, bool ok) {
  r.ok = ok;
  if (!ok) return;
  uint32_t l = size_to_length(r.index.size_);
  uint64_t o = data_offset_ + ((uint64_t)r.index.offset_) * ATOMIC_WRITE_SIZE;
  if (o != r.start) memmove(r.buf, (char *)r.buf + (o - r.start), l);  // the caller frees the address of the record
  Data *d = (Data *)r.buf;
  if (hdb()->check_hash_ || r.unverified) {
    r.hash_ok = size_to_length(d->size_) == l && verify_data_hash(d);
    r.hash_checked = true;
  }
}

// Third, was it overwritten?  This needs no lock.
Data *Gen::finish_read(DataRead &r) {
  if (!r.ok) {
    delete_aligned(r.buf);
    return (Data *)BAD_DATA;
  }
  // The data was intact when the read started.  If any of it is from a later write, then the position was changed
  // before that began.  The data arrived through the disk, so a fence is needed for this to be loaded after it.
  std::atomic_thread_fence(std::memory_order_seq_cst);
  if (submitted_ > r.position + data_size_) {
    r.overwritten = true;
    delete_aligned(r.buf);
    return nullptr;
  }
  return check_read(r);
}

Data *Gen::check_read(DataRead &r) {
  Data *d = (Data *)r.buf;
  uint32_t l = size_to_length(r.index.size_);
  uint64_t o = data_offset_ + ((uint64_t)r.index.offset_) * ATOMIC_WRITE_SIZE;
  if (d->remove_) goto Lreturn;
  if (check_data(d, o, l, r.index.offset_, r.unverified)) goto Lreturn;  // errors are expected if unverified
  if (!r.hash_ok && r.unverified) goto Lreturn;                          // overwritten before a crash
  if (!r.hash_ok) {
    hdb()->err("hash mismatch reading data at offset %llu slice %d gen %d", o, slice_->islice_, igen_);
    delete_aligned(r.buf);
    return (Data *)BAD_DATA;
  }

  if (!SLICE_INDEX_MISMATCH_RESULT)  // fixup slice number
    d->slice_ = slice_->islice_;
  return d;
Lreturn:
  delete_aligned(r.buf);
  return nullptr;
}

// For BatchReader, after reading from the disk.  If that failed try again without io_uring, which may not be supported
// by the file system, and can return part of the data.
Data *Gen::end_read(DataRead &r, bool ok) {
  if (ok)
    loaded(r, true);
  else
    read_from_disk(r);
  return finish_read(r);
}

int Gen::read(uint64_t key, std::vector<HashDB::Extent> &hit) {
  bool error, again;
  size_t before = hit.size();
  std::vector<DataRead> reads;
  do {
    error = again = false;
    begin_read(key, reads);
    for (auto &r : reads) {
      Data *d = r.data;
      if (r.from_disk) {
        read_from_disk(r);
        d = finish_read(r);
        if (d && d != BAD_DATA) refresh(r, key);
      }
      error = !add_hit(d, key, hit) || error;
      again = again || r.overwritten;
    }
    if (again) {  // it may have been moved
      for (size_t i = before; i < hit.size(); i++) delete_aligned(PTR_TO_DATA(hit[i].data));
      hit.resize(before);
      reads.clear();
    }
  } while (again);
  if (error) return -1;
  return hit.size() > before ? 0 : 1;
}

// The next one may be in a write buffer, in which case it is in the lookaside, or on disk.
int Gen::next(uint64_t key, Data *d, std::vector<HashDB::Extent> &hit) {
  if (d->replaces_) return 0;  // next_ is no longer used
  for (uint32_t i = 0; i < d->nkeys_; i++) {
    const Index &next = d->chain_[i].next_;
    if (d->chain_[i].key_ != key || !next.size_) continue;
    DataRead r;
    {
      FoundIndexes found;
      find(key, found, [](int) {});
      int x = 0;
      while (x < found.n && !(found.data[x] && found.index[x].offset_ == next.offset_ && found.index[x].phase_ == next.phase_))
        x++;
      r = x < found.n ? begin_buffer_read(next, found.data[x]) : begin_disk_read(next, found.committed);
    }
    if (r.from_disk) {
      r.buf = new_aligned(r.bytes);
      read_from_disk(r);
    }
    return add_hit(r.from_disk ? finish_read(r) : r.data, key, hit) ? 0 : -1;
  }
  return 0;
}
