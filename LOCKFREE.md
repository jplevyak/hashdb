# Proposal: reading the index without the lock

Status: steps 1 and 2 are done, step 3 is not. The sections from "Is it worth doing?" on are the proposal as it was before these, other than where noted.

## Summary

Every read took `Gen::mutex_`, once to look up the key and again after reading from disk. This did not limit reads from disk, but it did limit lookups which need no disk read: these got slower as threads were added.

Atomic access to the `Index` entries is possible and cheap, but is not enough on its own, as a lookup depends on several things which change together. This describes what else is needed, in steps:

1. **Done:** make the write position atomic, so that a read need not take the lock again after the disk.
2. **Done:** split the lock for the index and lookaside by index sector. This is ordinary locking.
3. **Not done:** replace the split locks for readers with a version counter for each sector (a seqlock).

## Results of steps 1 and 2

From `make bench`, before and after, in thousands of lookups/s. On the same CPU, with one slice unless noted. Medians of three runs, with other jobs using part of the CPU.

| Threads | Missing keys, before | after | Values in a write buffer, before | after |
|---|---|---|---|---|
| 1 | 28,380 | 27,483 | 6,763 | 5,872 |
| 2 | 9,119 | 23,386 | 3,343 | 8,920 |
| 4 | 7,088 | 34,390 | 2,464 | 15,750 |
| 8 | 7,111 | 58,222 | 2,420 | 27,780 |
| 16 | 6,421 | 109,622 | 2,194 | 44,314 |
| 32 | 5,101 | 158,550 | 1,812 | 55,339 |

| 8 threads looking up missing keys | Before | After |
|---|---|---|
| 2 others writing | 2,077 | 44,492 |
| 4 slices | 2,986 | 15,326 |

- **One thread is slightly slower**, as each lookup now also selects the mutex: about 3% for missing keys, and 13% for values in a write buffer.
- **Only reads from disk:** the same.
- **Only writes:** the same, within the noise.
- **8 threads reading from disk with 2 writing flat out:** 13% fewer reads/s and 7% fewer writes/s in one set of nine runs, but these vary a lot. All of the extra time is spent in the drive. Making reads wait for `Gen::mutex_` again, and changing nothing else, restored both. So the lock had been limiting how much the drive was given to do at once, which this drive is better with.

Differences from the proposal below:

- Values in a write buffer are copied while holding the mutex for the sector, the option at the end of step 2. An entry in the lookaside has a pointer to its record, so the position and phase of the buffers are not needed.
- `set_committed()` only takes the mutex for the sectors which have something to clean.
- On starting a pass, `committed_` is set to the end of the previous one until all sectors have been cleaned. Otherwise entries from two passes before would seem to be from the new one.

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
- x86 hides most missing barriers. It has to be tested on ARM hardware, not only emulated.

## Testing

- **The benchmark** is `bench_lookup.cc`. Record the results before and after step 3.
- **Existing tests:** `test_regress` and `test_crash` with ASan and TSan, with 512 byte and 4KB sectors.
- **Stress tests**, both in `test_regress`: `never_missed`, for keys which must be found while entries move between the lookaside, the buckets and the overflow lists, and `read_while_wrapping`, for reads while many passes are written.
- **Tests of a single moment:** `reads_without_lock`, `read_while_cleaning`, `reinitialize_during_read` and `unverified_after_crash`, and the `overwritten_*` tests.
- **Break it on purpose.** This was done for steps 1 and 2 in ten ways, such as not holding the mutex while moving an entry, or not checking the position after a read. The tests found eight, and the other two (cleaning a sector, or copying from a write buffer, without the mutex) were only found with ThreadSanitizer. So run the tests with that after changing the locking. For step 3 also try without checking the version, and without `pending`.
- **For step 3**, check the reader and writer with a tool which explores the orders allowed by the C++ memory model, such as GenMC or Relacy.

## Recommendation

Leave it here. With steps 1 and 2 a lookup without the disk is no longer much of a limit, and all of the locking can be checked with ThreadSanitizer. Step 3 has the best numbers, but the hardest mistakes to find.
