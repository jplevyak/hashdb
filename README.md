# hashdb

A persistent key-value store for C++, for 64-bit keys and values of up to about 1MB. It is a library which stores its data in files or raw devices of a fixed size.

- **Log-structured:** values are written sequentially, and a read is normally a single disk read.
- **Durable when you ask for it:** each write can return immediately, or wait until it is on disk.
- **Crash recovery:** the database recovers when it is opened after a crash.
- **Checked:** every value is stored with a BLAKE3 hash.
- **Multiple disks:** a database can be spread over several files or devices.
- **Thread safe**, with optional callbacks for asynchronous use.

## Before you use it

`hashdb` differs from most key-value stores in ways that matter:

- **By default, when it is full new values overwrite the oldest ones.** This is not an error. The size must be large enough for everything you want to keep, or your application must be able to lose old values, like a cache. To keep everything create it as a database, see `retention_` below.
- **Writing a key again adds a value, it does not replace the old one.** `read()` returns all the values for a key, in no particular order. To replace a value use `replace()`.
- **Keys are not hashed.** The low 32 bits select the place in the index and the high 16 bits are compared before reading from disk, so keys should be well distributed, such as the output of a hash function.
- **`slice()` exits the process** if a path can not be opened.

## Building

This needs GNU `make` and a compiler with the C++23 `<print>` header: g++ 14 or later, or clang 18 or later with the standard library from g++ 14. There are no other dependencies. It is tested on Linux on x86-64.

```bash
make libhashdb.a CXX=g++-14
```

`make` alone also builds `hashdb-cli`, and builds and runs all the tests. **This deletes any `hashdb.data` in the current directory.**

| Option | Effect |
|---|---|
| `CXX=...`, `CC=...` | The C++ and C compilers |
| `OPTIMIZE=` | Build without `-O3` |
| `NATIVE=1` | Use all the features of this CPU. The library may not run on others. |

`make install` puts the library, headers and `hashdb-cli` in `PREFIX`, by default `/usr/local`. The headers are in `include/hashdb`. Or copy `hashdb.h`, `threadpool.h` and `libhashdb.a`:

```bash
g++-14 -std=c++23 example.cc libhashdb.a -lpthread -o example
```

## Usage

```cpp
#include "hashdb.h"
#include <cstdio>
#include <vector>

int main() {
  auto db = HashDB::create();
  db->slice(".", 100000000);  // 100MB in "hashdb.data" in the current directory
  if (db->open()) return 1;

  uint64_t key = 0x1234123412341234ul;
  char value[] = "test data";
  if (db->write(key, value, sizeof(value), HashDB::SyncMode::Sync)) return 1;

  std::vector<HashDB::Extent> hits;
  if (db->read(key, hits) == 0) {  // 0: found, 1: not found, -1: error
    for (auto &hit : hits) printf("%u bytes: %s\n", hit.len, (char *)hit.data);
    db->remove(hits[0].data);  // remove takes a value returned by read
  }
  for (auto &hit : hits) db->free_chunk(hit.data);  // also after an error

  return db->close();  // non-zero if data could not be saved
}
```

### Slices

Call `slice()` once for each part of the database before `open()`, in the same order each time. The path is one of:

| Path | Data is stored in |
|---|---|
| A directory | `hashdb.data` in that directory, which is created if needed |
| A file | That file, which is created if needed. This needs a size, and the directory must exist. |
| A raw device | The device. **This overwrites what is on it.** |

The size is in bytes. An existing database keeps the size it was created with, and files are never truncated. Without a size, a file or device is used at its current size. `open()` returns an error for a slice larger than 2TB, the most the index can address, so give a size for a larger device.

### Durability

The last argument of `write()` and `remove()` selects when they return:

| `SyncMode` | Returns | After a crash |
|---|---|---|
| `Async` (default) | Immediately | The last several seconds may be lost |
| `Sync` | Once on disk, after waiting up to 50 ms to share the disk write with others | Kept |
| `Flush` | Once on disk, written immediately | Kept |

If writing to disk fails, `Async` writes which have already returned may be lost. All later writes and `close()` then return an error until the database is reopened.

### Command line

`make hashdb-cli` builds a tool for trying out and inspecting databases. For example:

```bash
./hashdb-cli init 100 my.db  # 100MB, and writes hashdb.config which the other commands use
./hashdb-cli write greeting hello
./hashdb-cli read greeting
./hashdb-cli help            # the other commands
```

### More operations

- **Several keys for one value:** `write(keys, nkeys, data, len)`. Removing the value removes it for all of its keys, and `get_keys()` lists them. Until `write()` or `remove()` returns, other threads may see the change for only some of the keys.
- **Reading everything:** `start_scan()` and then `scan()` until it returns 1. Each value which is there all along is returned once, while others go on reading and writing. See the comments in `hashdb.h` for what may be left out.
- **Reading many keys:** `read(keys, callback)` is the fastest way for one thread to read a lot. It returns immediately, and calls the callback once for each key, from other threads and in any order. The callback must be quick, and must not block or wait for other reads. This uses io_uring on Linux 5.6 or later, and otherwise the thread pool, for example in containers which block io_uring.

  ```cpp
  std::vector<uint64_t> keys = {1, 2, 3};
  db->read(keys, [&](size_t i, int result, std::vector<HashDB::Extent> hits) {
    // the result for keys[i]
    for (auto &hit : hits) db->free_chunk(hit.data);
  });
  ```
- **Replacing a value:** `replace(key, data, len)` removes any other values for the key. Reads find the old value or the new one, also after a crash. If the old value is on disk this first reads the start of it.
- **Cache:** set `retention_` to `HashDB::Retention::Cache` when creating a database. Values which are read when in the oldest quarter of the data are written again, so those in use are kept. Other values are lost once new ones need the space. Also `write()` replaces other values for the key, as `replace()`.
- **Database:** set `retention_` to `HashDB::Retention::Database`, so that nothing is lost. Values in use are written again before they would be overwritten. Once 80% of the space is in use `write()` returns `ERROR_FULL`, until values are removed. This has been tested with millions of simulated power losses, but not with real drives losing power, so keep a copy of anything important. See [RETENTION.md](RETENTION.md).
- **Callbacks:** `read()`, `write()`, `replace()` and `remove()` accept a callback, which runs on another thread. The keys and data passed to `write()` or `replace()` must stay valid until then.
- **Building a value in place:** `write()` accepts a function which fills in the buffer, avoiding a copy.
- **Clearing the database:** `reinitialize()`. If this is interrupted by a crash then either everything is cleared, or nothing.
- **Checking the database:** `verify()` reads every value, and prints a line for each. It is slow.

`hashdb.h` describes these in detail.

### Options

Pass these to `open()`, combined with `|`:

- `HDB_CHECK_HASH`: check the hash of every value read from disk. Without it, hashes are only checked after a crash.
- `HDB_READ_ONLY`: do not write to the disk. `write()`, `remove()` and `reinitialize()` return an error.

These can also be set as `check_hash_` and `read_only_`. Set these on the `HashDB` before calling `open()`:

| Setting | Default | Meaning |
|---|---|---|
| `init_data_per_index_` | 16384 | Bytes of storage for each index entry, used when a database is created. **Set it to about 1/3 of the average size of your values**, so the default suits values of 48KB. Keys are not spread evenly, so with less room parts of the index fill up early. Then a write drops the oldest value in that part, or with `Database` returns `ERROR_INDEX_FULL`. Each value uses at least 512 bytes. The index is kept in memory, at 8 bytes for each entry, and is limited to 2GB: a slice of about 128GB at 512, or a little over 1TB at 5461, which is for 16KB values. |
| `write_buffer_size_` | 1MB | Also limits the size of a value, including a small header |
| `log_interval_` | 256MB | About the most data to read again after a crash, at most 1/8 of the size. With less, recovery is faster and the disk is synced more often. |
| `sync_wait_msec_` | 50 | The longest `Sync` waits to share a disk write |
| `concurrency_` | 100 | Threads per slice for callbacks |
| `retention_` | `Stored` | `Fifo`, `Cache` or `Database`, for a new database. `Stored` uses what an existing one was created with, or `Fifo` for a new one. Opening an existing one with `Database` converts it, if there is space. |
| `fill_limit_` | 0.8 | For a database, the most of the space which may be in use. With more, more is written for each new value. |
| `refresh_part_` | 0.25 | For a cache, the oldest part of the data, in which values are written again if read. With more, values which are read less often are also kept, but more is written. |
| `refresh_limit_` | 1 | For a cache, the most bytes to write again for each byte written otherwise |
| `keep_` | none | For a cache, is asked about each value which is about to be overwritten, and those for which it returns true are written again |
| `keep_limit_` | 1 | For `keep_`, the most bytes to write again for each byte written otherwise |
| `write_adds_` | `false` | For a cache or database, `write()` adds a value instead of replacing others |
| `io_uring_threads_` | 4 | Threads for reading many keys, 0 to use the thread pool instead |

## Tests

| Program | Tests |
|---|---|
| `test_hashdb` | Basic operations |
| `test_regress [name...]` | Regression tests, all or those named |
| `test_crash [seconds [seed]]` | Random operations with simulated crashes, for 10 seconds by default |
| `test_model` | The memory ordering for reads without a lock, using a model of it |

These use the current directory. Build one with, for example, `make test_regress`.

`make bench` measures how lookups scale with the number of threads. It takes about 15 seconds, and uses all of the CPUs.

## Design

See [DESIGN.md](DESIGN.md) for the disk format, recovery and locking.

## License

Apache 2.0, see [LICENSE](LICENSE). The files in `blake3/` are from [BLAKE3](https://github.com/BLAKE3-team/BLAKE3), under CC0 or Apache 2.0.
