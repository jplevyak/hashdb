# Reading the index without the lock

Status: all three steps are done, and since then what is in "Writing in parallel". The sections from "Is it worth doing?" on are the proposal as it was before these, other than "Testing", "Risks" and where noted.

## Summary

Every read took `Gen::mutex_`, once to look up the key and again after reading from disk. This did not limit reads from disk, but it did limit lookups which need no disk read: these got slower as threads were added.

Atomic access to the `Index` entries is possible and cheap, but is not enough on its own, as a lookup depends on several things which change together. This describes what else is needed, in steps:

1. **Done:** make the write position atomic, so that a read need not take the lock again after the disk.
2. **Done:** split the lock for the index and lookaside by index sector. This is ordinary locking.
3. **Done:** replace the split locks for readers with a version counter for each sector (a seqlock).

## Results

From `make bench`, in thousands of lookups/s. Medians of three runs with one slice, on a 16 core Ryzen 9 3950X with other jobs using part of the CPU.

**Missing keys**

| Threads | Before | Steps 1 and 2 | Step 3 |
|---|---|---|---|
| 1 | 28,380 | 26,460 | 29,549 |
| 2 | 9,119 | 22,871 | 59,577 |
| 4 | 7,088 | 35,562 | 116,455 |
| 8 | 7,111 | 59,753 | 230,173 |
| 16 | 6,421 | 107,105 | 395,250 |
| 32 | 5,101 | 166,355 | 550,848 |
| 8, and 2 writing | 2,077 | 41,010 | 85,758 |
| 8, with 4 slices | 2,986 | 16,067 | 47,101 |

**Values in a write buffer**, which still need a mutex

| Threads | Before | Steps 1 and 2 | Step 3 |
|---|---|---|---|
| 1 | 6,763 | 5,752 | 5,625 |
| 2 | 3,343 | 8,846 | 8,546 |
| 4 | 2,464 | 15,038 | 14,092 |
| 8 | 2,420 | 27,861 | 26,704 |
| 16 | 2,194 | 44,607 | 42,977 |
| 32 | 1,812 | 56,229 | 53,649 |

Step 3, compared to steps 1 and 2:

- **Missing keys:** 3 to 4 times faster with many threads and about 10% with one. This is the same as with no locking at all, which was measured by removing it with nothing writing: a median of 536,063 with 32 threads.
- **Values in a write buffer:** up to about 5% slower, as a lookup now first finds that it needs the mutex.
- **Reads from disk:** the same.
- **Writes:** no difference larger than the noise. For values of 100 bytes on a RAM disk, the median of 24 runs was 5% less with one thread and 1% less with two, and the fastest quarter of the runs within about 1%.
- **While writing, some lookups still need the mutex:** those in a sector which has a write that is not yet in the index. With both of the write buffers full, that is an estimated 10% of the sectors for this 512MB database with values of 4KB, 63% with 100 bytes, and less than 1% for either at 64GB.

Steps 1 and 2, compared to before:

- **One thread is slightly slower**, as each lookup now also selects the mutex: about 3% for missing keys, and 13% for values in a write buffer.
- **Only reads from disk:** the same.
- **Only writes:** the same, within the noise.
- **8 threads reading from disk with 2 writing flat out:** 13% fewer reads/s and 7% fewer writes/s in one set of nine runs, but these vary a lot. All of the extra time is spent in the drive. Making reads wait for `Gen::mutex_` again, and changing nothing else, restored both. So the lock had been limiting how much the drive was given to do at once, which this drive is better with.

Differences from the proposal below:

- The version and the number of entries in the lookaside are in one 64-bit atomic for each sector, `sector_state_`.
- Step 3 has no fences, other than for the disk. The entries are stored with release and loaded with acquire, which costs nothing more on x86.
- `index()` returns a const pointer, so a change to an entry which is not an atomic store does not compile.
- The committed position must be loaded before the version is checked again. Otherwise an entry which was removed on starting a pass could be used with the position of that pass, for which it would seem to be valid.
- Values in a write buffer are copied while holding the mutex for the sector, the option at the end of step 2. An entry in the lookaside has a pointer to its record, so the position and phase of the buffers are not needed.
- `set_committed()` only takes the mutex for the sectors which have something to clean.
- On starting a pass, `committed_` is set to the end of the previous one until all sectors have been cleaned. Otherwise entries from two passes before would seem to be from the new one.

## Writing in parallel

Done after the three steps, and changes some of the above:

- **Values are copied and hashed without a lock.** `Gen::reserve()` has the lock while it reserves space in the write buffer and adds the entries to the lookaside. `Gen::complete()` then copies and hashes the value without it, and sets `magic_` last. A read ignores a record until then, so a value can be read once `write()` returns. The buffer counts the records which are not complete, and is not written to disk until there are none.
- **The lookaside is read without a mutex.** It is now a list for each index sector, of nodes in an array which is never freed while the database is open. The number of the first is in `sector_state_`, instead of how many there are, so one version covers both the lookaside and the index.
- **Values in a write buffer are read without a mutex.** A reader pins the buffer, and then checks that the sector has not changed. A buffer is only reused after its entries were removed and there are no pins. There are 64 sets of pins so that threads seldom share a cache line.
- **`next()` does not take the lock.**
- The mutex of a shard is still used by a lookup if the sector is being changed, after four tries, or if there are more than 64 entries in the lookaside for the sector.

Before and after, the median of three runs. Writes are to a RAM disk other than where noted, in thousands/s:

| Writing | 1 thread | 2 | 4 | 8 | 16 |
|---|---|---|---|---|---|
| 100 bytes | 612 → 842 | 600 → 819 | | 431 → 478 | 370 → 384 |
| 4,000 bytes | 190 → 187 | 234 → 298 | 167 → 397 | 256 → 423 | 160 → 378 |
| 4,000 bytes, NVMe | 215 → 210 | | | 166 → 329 | |
| 64,000 bytes | 35 → 36 | | | 27 → 46 | |

| Thousands of lookups/s | 1 thread | 8 | 32 |
|---|---|---|---|
| Values in a write buffer | 5,322 → 6,578 | 26,957 → 53,584 | 51,291 → 110,468 |
| Missing keys | 33,758 → 32,210 | | 559,417 → 550,238 |

On an Apple M3 with Linux in a virtual machine, all of the tests pass: `test_regress`, with io_uring, `test_crash`, `test_hashdb` and `test_model`. With macOS, 25 of those in `test_regress` do. `changing_lookaside` and `changing_buffer` are for the memory ordering. With each new ordering weakened in turn, these found the store and load of the nodes in the lookaside and the fence after pinning. They did not find the store and load of `magic_` or the fence before checking for pins, which only `test_model` finds.

With small values more threads still make writes slower, as nearly all of the time is then spent with the lock. Runs vary: the 256 is 155 to 170 in others.

## Is it worth doing?

Measured on a 16 core Ryzen 9 3950X, with one slice. Ranges are over three runs.

**Lookups which do not use the disk** get slower with more threads, while using more CPU:

| Threads | Missing keys, M/s | Values still in a write buffer, M/s |
|---|---|---|
| 1 | 28.4-28.8 | 6.0-6.1 |
| 2 | 13.2-15.0 | 3.3-3.5 |
| 4 | 6.5-6.8 | 2.2-2.4 |
| 8 | 4.6-5.2 | 1.8-1.9 |
| 16 | 4.3-4.6 | 1.8 |
| 32 | 3.9-4.0 | 1.5-1.6 |

With 2 threads also writing, 8 threads looked up 1.7-2.1 M missing keys/s.

**Reads from disk** are limited by the disk. 32 threads reached about 350,000 reads/s of 4KB, similar to using io_uring directly on the same file. With writers running flat out, waiting for the lock averaged 0.03-0.05 ms for each read and the disk 0.5-4 ms. The 99th percentile wait for the lock was 0.4-0.6 ms, which might matter to some.

So this is worth doing for a workload where many threads look up keys which are mostly missing, or were just written. Otherwise it is not.

**Using more slices does not help.** The slice of a key is not known, so each lookup takes the lock of every slice. With 4 slices, 8 threads looked up 2.5-2.9 M missing keys/s, less than with one.

## Why atomic entries are not enough

An `Index` is 8 bytes and aligned, so with `std::atomic_ref<uint64_t>` it can be loaded and stored whole. A reader then never sees part of an entry. The lock also protects the following.

### 1. Moving entries within a sector

The entries for a key are in one bucket of 8, and in an overflow list which shares 16 entries with the other buckets of the sector. The links, the heads of the lists and the free list are in the `next_` fields of entries. Changes to these take several stores:

- `delete_bucket_element()` and `delete_key()` move the head of the overflow list into the bucket. A reader which has passed the bucket, but not yet the list, misses a key which exists.
- `delete_overflow_element()` puts the entry on the free list, reusing `next_`. A reader on that entry continues into the free list, or into another bucket's list.
- `insert_key()` takes an entry from the free list, and then sets its contents.

The fields are bit-fields, so `i->size_ = 0` is a load, a change and a store, and not atomic.

### 2. The lookaside

Writes which are not yet in the index are in `lookaside_`, a `std::unordered_map` of vectors. It can not be read while it is changed. `commit_data()` also moves an entry from there to the index, and a reader must not miss it in both.

### 3. The write buffers

A value which is not yet on disk is copied out of `wbuf_`. Without the lock the buffer could be reused during the copy. `offset_`, `phase_` and `cur_` of the buffer must also match.

### 4. The write position

Whether the data of an entry has been overwritten depends on the position and phase together, both as submitted (`is_overwritten()`) and as committed (`verify_offset()`). A position from one pass with the phase of another gives the wrong answer, and could return the wrong data.

## What makes it easier

- **Everything in the index for a key is in one 512 byte sector**: the bucket, the overflow list and the free list. One lock or version for each sector is enough, and no operation on a key needs two.
- **Writers can keep the lock.** Only readers need to avoid it, so there is one writer at a time.
- **An entry in the index is always on disk.** `do_write_buffer()` commits a buffer to the index after writing it, and reuses the buffer in the same critical section. So only entries from the lookaside need the write buffers.
- **The memory for the index does not move** between `open()` and `close()`, so there is nothing to reclaim.
- **The lock is still there.** A reader can fall back to it for anything unusual, so only the common case needs a new path:
  - the key has an entry in the lookaside
  - `unverified_` is set, after a crash
  - `reinitialize()` is running
  - it has retried too many times

## Step 1: an atomic write position

Replace the position and phase with one number which only increases:

```
total = pass * data_size_ + write_position_
phase = pass & 1
```

There are two of these, `submitted` and `committed`, each a `std::atomic<uint64_t>`. A single load of either gives a position and phase which match. `total_` already counts like this for the reads which are in progress, and `reinitialize()` would skip to the start of an even pass.

`finish_read()` then needs no lock. A read is good if:

- when it began, the entry was valid for `committed` and `submitted`
- after reading from disk, `submitted` has not passed the entry, nor advanced by an entire pass

The order matters. A writer must store `submitted` before it gives the buffer to the I/O pool, as `write_buffer()` does now, and a reader must load it after the read from disk completes. The second needs a fence, as the C++ memory model says nothing about data which arrives through a disk.

This halves the number of times a read from disk takes the lock. It is also needed by the following steps.

## Step 2: split the lock

Add an array of 256 mutexes, each on its own cache line, selected by the sector. Each protects its sectors of the index, and its part of the lookaside, which becomes 256 maps.

- **Readers** take only the mutex for the sector.
- **Writers** take `Gen::mutex_` as now, and then that for the sector for each change. Always in that order.
- **Values in a write buffer:** release the mutex for the sector, take `Gen::mutex_`, and look up the key again as now.

Moving an entry from the lookaside to the index is under one mutex, so a reader can not miss it. No change is needed to the format of the entries or to how lists are changed, and ThreadSanitizer can check all of it.

`set_committed()` now cleans every sector at the start of a pass, with the lock held. Readers would only wait for the one sector.

Values in a write buffer would still take `Gen::mutex_`, so the second column of the table above would not improve much. If that matters, a reader could copy the value while holding the mutex for the sector: the buffer can not be reused until all of its entries have been committed, which needs that mutex. The offset and phase of each buffer would have to be atomic too.

## Step 3: a version for each sector

This is a seqlock. Each sector has two 32-bit atomics in a separate array, which is 1.6% more memory than the index and not on disk:

- `version`: odd while the sector is being changed
- `pending`: the number of entries in the lookaside for keys of this sector, both writes and removes

A reader:

```cpp
for (int tries = 0; tries < MAX_TRIES; tries++) {
  uint32_t v = m.version.load(std::memory_order_acquire);
  if (v & 1) continue;
  if (m.pending.load(std::memory_order_relaxed)) break;  // use the lock
  // Copy the entries of the bucket, and if it has any those of the overflow list, with relaxed atomic loads.
  // At most 16 steps, as the links may be changing.
  std::atomic_thread_fence(std::memory_order_acquire);
  if (m.version.load(std::memory_order_relaxed) == v) return found;
}
return look_up_with_lock();
```

A writer, with `Gen::mutex_` held:

```cpp
uint32_t v = m.version.load(std::memory_order_relaxed);
m.version.store(v + 1, std::memory_order_relaxed);
std::atomic_thread_fence(std::memory_order_release);
// Change the entries with relaxed atomic stores, and "pending".
m.version.store(v + 2, std::memory_order_release);
```

- **Nothing read may be used before the version is checked**, other than to find the next entry, which must stay within the sector.
- **`pending` is changed within the same version** as the index. `commit_data()` changes both at once, so a reader sees the entry in one or the other. `write()` adds to it before returning, so a thread always sees its own writes.
- **Every store to the index must be atomic**: `insert_key()`, `set_element()`, `delete_key()`, `delete_collision()`, `delete_bucket_element()`, `delete_overflow_element()`, `clean_sector()` and `init_index()`. The `overflow_head()` and similar macros assign to bit-fields, and need to become functions which load, change and store the whole entry.

## Comparison

A model of only the index lookup, a scan of one bucket of a random sector with one thread attempting 150,000 changes/s. These are not predictions for `hashdb`, which does more for each lookup.

| | 1 reader, M/s | 8 readers, M/s | 32 readers, M/s | The writer, with 32 readers |
|---|---|---|---|---|
| One mutex, as now | 48-49 | 10 | 7-8 | slowed to 94,000-131,000/s |
| `std::shared_mutex` | 35-51 | 28-30 | 30 | **almost stopped** |
| 256 mutexes (step 2) | 49-50 | 73-78 | 174-180 | kept up |
| Version counters (step 3) | 67-71 | 556-559 | 1180-1240 | kept up |

- **`std::shared_mutex` is not an option.** All readers still change the same cache line, and here they starved the writer.
- **256 mutexes** are about 7 times slower than version counters with 32 readers, but about 24 times faster than now, and far beyond what the rest of a read needs.
- **Atomic entries only**, without a version, can miss keys which exist, see above.
- **RCU or epochs** solve the reclaiming of memory, which is not a problem here, and not that of several entries changing together.

## Risks

A mistake would be a key which is occasionally not found, or the wrong data, under load. That is hard to notice and to reproduce. In step 3 in particular:

- ThreadSanitizer reports data races, and there are none if all accesses are atomic, even when the order is wrong. It also does not support `std::atomic_thread_fence`.
- x86 hides most missing barriers. It has to be tested on ARM hardware, not only emulated, see below. `test_model` checks the ordering, but of a model of the code and not the code itself.

## Testing

- **The benchmark** is `bench_lookup.cc`. Record the results before and after a change.
- **Existing tests:** `test_regress` and `test_crash` with ASan and TSan, with 512 byte and 4KB sectors.
- **Stress tests**, both in `test_regress`: `never_missed`, for keys which must be found while entries move between the lookaside, the buckets and the overflow lists, and `read_while_wrapping`, for reads while many passes are written.
- **Tests of a single moment:** `reads_without_lock`, `read_while_cleaning`, `reinitialize_during_read` and `unverified_after_crash`, and the `overwritten_*` tests.
- **Break it on purpose.** This was done for steps 1 and 2 in ten ways, such as not holding the mutex while moving an entry, or not checking the position after a read. The tests found eight, and the other two (cleaning a sector, or copying from a write buffer, without the mutex) were only found with ThreadSanitizer. So run the tests with that after changing the locking.
- **Tests of step 3:** `changed_during_lookup` and `pass_during_lookup` call a function at each step of a lookup, `unlocked_lookups` is for when the mutex is needed, and `read_while_committing` reads a key as it moves to the index. These, with the above, found all of eleven ways to break it, including not checking the version, ignoring the lookaside, and loading the position late.
- **On ARM:** 29 of the 50 tests in `test_regress` were run on an Apple M3 with 8 cores, including all of those for reads without a lock, and pass. Missing keys: 50 M/s with one thread and 280 M/s with 8. `changing_sector` is for the memory ordering, and was also run with each ordering of step 3 weakened, one at a time. It failed within seconds for the store and load of the entries, the first load of the state and the load of the committed position. It did not for the store of the state after a change, which only `test_model` finds. With all of the loads or all of the stores weakened it still passes on x86. This was built for macOS with some changes to the tests, and without `test_crash`, as the tests need Linux.
- **The memory ordering:** `test_model` tries every value which the C++ memory model allows each load to return, and then checks that it fails if any one of the orderings is weakened. Relacy was tried first, but in its exhaustive mode a load is at most one store out of date, so it did not find some of these.

## What remains

- Reserving space for small values, and moving entries to the index, still need `Gen::mutex_`.
- With `chain_collisions_` the function for a value writes to a temporary buffer, before anything is reserved, so that if it throws there is nothing which a later value could refer to. Otherwise the record becomes one which removes itself.
