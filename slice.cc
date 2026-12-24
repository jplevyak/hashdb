/*
  Copyright 2003-2022 John Plevyak, All Rights Reserved
*/

#include "slice.h"
#include "hdb.h"
#include "gen.h"

#include <algorithm>
#include <cerrno>
#include <cinttypes>
#include <assert.h>
#include <stdlib.h>
#include <new>
#include <unistd.h>
#include <stdio.h>
#include <cstdarg>
#include <sys/types.h>
#include <sys/stat.h>
#include <sys/mman.h>
#include <fcntl.h>
#include <cstring>
#include <string>
#ifdef __linux__
#include <sys/ioctl.h>
#include <linux/fs.h>
#endif

void fail(const char *s, ...);

// The alignment which the file system and drive need for direct I/O.
static uint64_t file_block_size(int fd) {
#if defined(__linux__) && defined(STATX_DIOALIGN)
  struct statx st;
  if (!::statx(fd, "", AT_EMPTY_PATH, STATX_DIOALIGN, &st) && (st.stx_mask & STATX_DIOALIGN) &&
      st.stx_dio_offset_align)
    return st.stx_dio_offset_align;
#endif
  return SAFE_BLOCK_SIZE;  // unknown, this is enough for either sector size
}

Slice::Slice(HDB *ahdb, int aislice, const char *alayout_pathname, uint64_t alayout_size) {
  struct stat stat_buf;

  hdb_ = ahdb;
  islice_ = aislice;
  fd_ = ::open(alayout_pathname, O_RDONLY);
  layout_pathname_ = strdup(alayout_pathname);
  layout_size_ = alayout_size;
  size_ = 0;
  is_raw_ = is_file_ = is_dir_ = 0;
  bool is_new = false;

  if (stat(layout_pathname_, &stat_buf)) {
    if (errno == ENOENT) {  // a new file
      is_file_ = 1;
      is_new = true;
    } else {
      fail("unable to stat '%s'", layout_pathname_);
    }
  } else {
    switch (stat_buf.st_mode & S_IFMT) {
      case S_IFBLK:
      case S_IFCHR:
        is_raw_ = 1;
        break;
      case S_IFDIR:
        is_dir_ = 1;
        break;
      case S_IFREG:
        is_file_ = 1;
        break;
      default:
        fail("unknown stat result '%s'", layout_pathname_);
    }
  }
  if (is_file_)
    pathname_ = layout_pathname_;
  else if (is_dir_) {
    char p[1024];
    strcpy(p, layout_pathname_);
    strcat(p, "/hashdb.data");
    pathname_ = strdup(p);
  } else {
#ifndef __linux__
    fail("raw devices not supported");
#else
    if (::ioctl(fd_, BLKGETSIZE64, &size_)) fail("unable to get raw device size");
    pathname_ = layout_pathname_;
#endif
  }
  ::close(fd_);
#ifndef O_DIRECT
#define O_DIRECT 0
#endif
  if ((fd_ = ::open(pathname_, O_CREAT | O_RDWR | O_DIRECT, S_IRUSR | S_IWUSR)) < 0)
    fail("unable to open '%s'", pathname_);
  if (is_dir_ || is_new) {  // make the entry for a new file durable
    std::string dir = pathname_;
    size_t slash = dir.rfind('/');
    dir = slash == std::string::npos ? "." : dir.substr(0, slash + 1);
    int dir_fd = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY);
    if (dir_fd < 0 || ::fsync(dir_fd)) hdb_->warn("unable to sync directory '%s'", dir.c_str());
    if (dir_fd >= 0) ::close(dir_fd);
  }
  if (::fstat(fd_, &stat_buf)) fail("unable to stat '%s'", pathname_);
  if (!is_raw_) {
    if ((stat_buf.st_mode & S_IFMT) != S_IFREG) fail("bad file type '%s'", pathname_);
    size_ = stat_buf.st_size;
    file_size_ = size_;
    block_size_ = file_block_size(fd_);
  } else {
#ifdef __linux__
    int sector_size = 0;
    if (::ioctl(fd_, BLKSSZGET, &sector_size)) fail("unable to get block size '%s'", pathname_);
    block_size_ = sector_size;
#endif
  }
  if (block_size_ > SAFE_BLOCK_SIZE) hdb_->warn("unsupported block size %d '%s'", (int)block_size_, pathname_);
  block_size_ = std::clamp<uint64_t>(block_size_, ATOMIC_WRITE_SIZE, SAFE_BLOCK_SIZE);
  if (layout_size_ && layout_size_ != HASHDB_SLICE_SIZE_MAX) {
    // Only ever extend a file, it may have a larger database.
    if (!is_raw_ && size_ < layout_size_) {
      if (ftruncate(fd_, layout_size_) < 0) fail("unable to extend '%s'", pathname_);
      file_size_ = layout_size_;
    }
    size_ = layout_size_;
  }
  size_ = ROUND_DOWN_SAFE_BLOCK_SIZE(size_);
}

int Slice::init() {
  int res = 0;
  for (const auto &g : gen_)
    if (!res)
      res = g->init();
    else
      g->init();
  return res;
}

int Slice::open() {
  int res = 0;
  for (const auto &g : gen_)
    if (!res)
      res = g->open();
    else
      g->open();
  return res;
}

int Slice::read(uint64_t key, std::vector<HashDB::Extent> &hit) {
  int r = 1;
  for (const auto &g : gen_) r = combine_read_results(r, g->read(key, hit));
  return r;
}

int Slice::might_exist(uint64_t key) {
  int buckets = gen_[0]->buckets_;
  int b = ((uint32_t)key) % buckets;
  uint16_t tag = KEY2TAG(key);
  for (const auto &g : gen_) {
    IndexShard &shard = g->key_shard(key);
    std::lock_guard<std::mutex> lock(shard.mutex);
    if (const std::vector<LookasideEntry> *la = shard.lookaside.find(key))
      for (auto &l : *la)
        if (!l.index.next_) return 1;
    foreach_contiguous_element(g.get(), e, b, tmp) {
      Index *i = g->index(e);
      if (i->tag_ == tag && i->size_) {
        return 1;
      }
    }
    foreach_overflow_element(g.get(), e, b, tmp) {
      Index *i = g->index(e);
      if (i->tag_ == tag && i->size_) {
        return 1;
      }
    }
  }
  return 0;
}

int Slice::write(uint64_t *key, int nkeys, uint64_t value_len, HashDB::SerializeFn serializer, HashDB::SyncMode mode) {
  Gen *g = gen_[0].get();
  std::unique_lock<std::mutex> lock(g->mutex_);
  int res = g->write(key, nkeys, value_len, serializer);
  if (!res) {
    // Flush writes immediately, Sync may wait for a concurrent write to complete
    if (mode != HashDB::SyncMode::Async)
      res = g->sync_upto(g->header_->write_serial_, mode == HashDB::SyncMode::Sync ? hdb_->sync_wait_msec_ : 0);
  }
  return res;
}

int Slice::verify() {
  int res = 0;
  for (const auto &g : gen_)
    if (!res)
      res = g->verify();
    else
      g->verify();
  return res;
}

int Slice::close() {
  int res = 0;
  for (const auto &g : gen_) res |= g->close();
  return res;
}
