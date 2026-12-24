// How lookups scale with threads, see LOCKFREE.md.  Uses files in the current directory, and removes them.
//   bench_lookup                                     a table of the common cases, takes about 15 seconds
//   bench_lookup <mode> <readers> [writers] [slices] [bytes written by each write]
// Modes:
//   miss      keys which do not exist, needs no disk
//   buffered  values which are still in a write buffer, needs no disk
//   disk      4KB values on disk, bypasses the page cache

#include "hashdb.h"

#include <sys/resource.h>
#include <unistd.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <random>
#include <string>
#include <thread>
#include <vector>

using Mode = HashDB::SyncMode;

static double now() {
  return std::chrono::duration<double>(std::chrono::steady_clock::now().time_since_epoch()).count();
}

static double cpu_time() {
  rusage r;
  getrusage(RUSAGE_SELF, &r);
  return r.ru_utime.tv_sec + r.ru_stime.tv_sec + (r.ru_utime.tv_usec + r.ru_stime.tv_usec) / 1e6;
}

static uint64_t key(uint64_t i) { return (i + 1) * 0x9E3779B97F4A7C15ull; }

static void die(const char *s) {
  fprintf(stderr, "bench_lookup: %s\n", s);
  exit(1);
}

static void run(const std::string &mode, int readers, int writers, int slices, int bytes = 4000) {
  const bool miss = mode == "miss", disk = mode == "disk";
  if (!miss && !disk && mode != "buffered") die("the mode must be miss, buffered or disk");
  if (readers < 0 || writers < 0 || slices < 1 || bytes < 0) die("bad argument");
  if (writers && mode == "buffered") die("writers would replace the values in the buffers");
  std::vector<std::string> files;
  auto db = HashDB::create();
  db->init_data_per_index_ = bytes < 1000 ? 256 : 2048;  // enough that it does not fill up with small values
  for (int i = 0; i < slices; i++) {
    files.push_back("bench_lookup." + std::to_string(getpid()) + "." + std::to_string(i));
    if (db->slice(files.back().c_str(), 512 << 20)) die("unable to create a file");
  }
  if (db->open()) die("unable to open");

  const uint64_t keys = miss ? 100000 : disk ? 50000 : 1000;
  const std::string value(disk ? 4000 : 100, 'v'), other(bytes, 'w');
  for (uint64_t i = 0; i < keys; i++)
    if (db->write(key(i), (void *)value.data(), value.size())) die("unable to write");
  if (mode != "buffered" && db->write(1, (void *)"x", 1, Mode::Flush)) die("unable to flush");

  std::atomic<bool> stop{false};
  std::atomic<uint64_t> lookups{0}, wrong{0}, writes{0};
  std::vector<std::thread> threads;
  double start = now(), cpu = cpu_time();
  for (int t = 0; t < readers; t++)
    threads.emplace_back([&, t] {
      std::mt19937_64 rng(t);
      std::vector<HashDB::Extent> hits;
      uint64_t n = 0, bad = 0;
      for (; !stop; n++) {
        hits.clear();
        int r = db->read(miss ? rng() : key(rng() % keys), hits);
        // the writers may overwrite the values on disk
        if (r != (miss ? 1 : 0) && !(disk && writers && r == 1)) bad++;
        for (auto &h : hits) db->free_chunk(h.data);
      }
      lookups += n;
      wrong += bad;
    });
  for (int t = 0; t < writers; t++)
    threads.emplace_back([&, t] {
      std::mt19937_64 rng(1000 + t);
      uint64_t n = 0;
      while (!stop)  // which fails if the part of the index for the key is full
        if (!db->write(rng(), (void *)other.data(), other.size())) n++;
      writes += n;
    });
  usleep(500000);
  stop = true;
  for (auto &t : threads) t.join();
  double seconds = now() - start;
  printf("%-8s  %7d  %7d  %6d  %11.0f  %5.1f  %9.0f\n", mode.c_str(), readers, writers, slices,
         lookups / seconds / 1e3, (cpu_time() - cpu) / seconds, writes / seconds);
  fflush(stdout);
  if (wrong) die("wrong results");
  if (writers && !writes) die("unable to write");
  if (db->close()) die("unable to close");
  for (auto &f : files) unlink(f.c_str());
}

int main(int argc, char **argv) {
  printf("mode      readers  writers  slices  K lookups/s  cores   writes/s\n");
  if (argc > 1) {
    auto arg = [&](int i, int otherwise) { return i < argc ? atoi(argv[i]) : otherwise; };
    run(argv[1], arg(2, 1), arg(3, 0), arg(4, 1), arg(5, 4000));
    return 0;
  }
  const int max = std::max(1u, std::thread::hardware_concurrency());
  for (auto mode : {"miss", "buffered", "disk"})
    for (int n = 1; n <= max; n *= strcmp(mode, "disk") ? 2 : 4) run(mode, n, 0, 1);
  run("miss", 8, 0, 4);
  run("miss", 8, 2, 1);
  run("disk", 8, 2, 1);
  run("miss", 0, 2, 1);  // only writes
  return 0;
}
