# HashDB Design Document

## Architecture Overview

HashDB is a high-performance, persistent key-value store optimized for concurrent read/write operations. It employs a hierarchical architecture designed for scalability and durability.

### Core Architecture Components

1.  **HDB (Hash Database)**: The top-level interface. It manages a collection of *Slices* and coordinates concurrent operations.
2.  **Slice**: A physical partition of the database. Each slice maps to a file or raw device. Slices allow for horizontal scaling and parallel I/O.
3.  **Gen (Generation)**: A temporal version within a Slice. Generations enable data management features like log-structured writes, snapshots, and potentially garbage collection (though primarily focused on appending and indexing).

## Data structures

### On-Disk Structures (Persistent)

*   **Header**: Stores metadata about a [Gen](gen.h#139-140), including write positions, versions, and configuration.
    *   `magic`: Verification signature.
    *   [write_position](hashdb.cc#532-536): Current append point in the log.
    *   [phase](gen.h#71-72): Flips (0/1) to detect partial writes during recovery.

*   **Index**: A 64-bit entry describing a key's location.
    *   [offset](gen.cc#539-551): Block offset of the data.
    *   [tag](hashdb_internal.h#241-242): 16-bit hash prefix for quick filtering.
    *   [size](hashdb_internal.h#200-201): Size of the data chunk.
    *   [next](gen.cc#1314-1326): Linkage for collision chains or overflow buckets.
    *   [phase](gen.h#71-72): Parity bit for consistency checking.

*   **Data Layout in [Gen](gen.h#139-140)**:
    1.  **Header**: At the start of the file.
    2.  **Index Area**: A hash table region mapping keys to Data offsets. Organized into *Sectors*, *Buckets*, and *Overflow Areas*.
        *   A sector has 6 buckets of 8 entries, and 16 overflow entries which these share. If there is no space for a key then `drop_oldest()` drops the oldest entry which makes some, other than for a database, for which the write fails. The log has this as a remove. If that part of the log was lost then recovery drops entries in the same way, and `drop_values()` removes any older value for a key which was replaced after that.
    3.  **Log/Data Area**: Append-only log containing [LogHeaderFooter](hashdb_internal.h#185-196), [LogEntry](hashdb_internal.h#197-204) (metadata), and [Data](hashdb_internal.h#210-226) (payload).

*   **Data Chunk**:
    *   `magic`, [length](hashdb_internal.h#135-136), `nkeys`: Metadata.
    *   [KeyChain](hashdb_internal.h#205-209): List of keys associated with this data block (supporting aliases).
    *   Payload: The actual value bytes.

*   **LogEntry**:
    *   Records batch persistent updates (insertions/removals) for recovery.
    *   Contains keys and associated indices.

### In-Memory Structures (Volatile)

*   **WriteBuffer**: Buffers data before flushing to the persistent log. Each [Gen](gen.h#139-140) has double-buffered write buffers (`wbuf`).
*   **Lookaside**: A list for each sector of the index (`LookasideNode`) that tracks recent updates/deletions not yet fully committed to the persistent [Index](hashdb_internal.h#161-162). This bridges the gap between [write](hashdb.cc#627-630) and [sync](hashdb.cc#139-152), ensuring read-your-writes consistency.

## Lifecycle

### 1. Initialization and Open
*   **Init**: `HDB::slice()` creates [Slice](slice.cc#31-108) objects. `Slice::init()` creates [Gen](gen.h#139-140) objects.
*   **Open**: `HDB::open()` iterates through slices and generations to parallelize loading. Each [Gen](gen.h#139-140) memory-maps its index and header.
*   **Reinitialize**: `Header::clearing_` is set to prepared for every Generation, then to committed for the first, and only then are these cleared, the first one last. `open()` completes this if the first is committed, and otherwise ignores those which are prepared. So after a crash either everything is cleared or nothing.
*   **Recovery**: If a crash is detected (mismatched phases/serials), `Gen::recovery()` scans the log from the last known good commit point to replay [LogEntry](hashdb_internal.h#197-204) records and rebuild the [Lookaside](hashdb_internal.h#166-173) or [Index](hashdb_internal.h#161-162).

### 2. Write Path (`HashDB::write`)
1.  **Hash computation**: Key is hashed to determine Slice and Bucket.
2.  **Buffering**: Data is appended to the current [WriteBuffer](gen.h#9-26).
3.  **Lookaside Insertion**: A mapping is added to the lookaside. The data is visible once it has been copied to the buffer.
4.  **Log Flush (Async/Sync)**:
    *   When the buffer fills or [sync](hashdb.cc#139-152) is requested, the [WriteBuffer](gen.h#9-26) is formatted into [Data](hashdb_internal.h#210-226) chunks and written to disk.
    *   A [LogEntry](hashdb_internal.h#197-204) is created to record the new indices.
5.  **Index Update**: Once data is durably on disk, the persistent [Index](hashdb_internal.h#161-162) (memory-mapped) is updated. The [Lookaside](hashdb_internal.h#166-173) entry is removed.

### 3. Read Path (`HashDB::read`)
1.  **Slice & Gen Selection**: Key determines the [Slice](slice.cc#31-108) (usually via modulo or consistent hashing, though currently simple modulo in `HDB::read`).
2.  **Lookaside Check**: First, check the lookaside. If found (and not deleted), return data.
3.  **Index Lookup**:
    *   Calculate bucket: `key % buckets` (ModuloHash).
    *   Scan [Index](hashdb_internal.h#161-162): Check primary bucket and overflow chains.
    *   Verify `Tag`: Use `KEY2TAG` (XorHash high bits) to filter collisions.
4.  **Data Retrieval**: If index match found, use [offset](gen.cc#539-551) and [size](hashdb_internal.h#200-201) to read [Data](hashdb_internal.h#210-226) payload from disk. Verify collisions using the full key stored in [KeyChain](hashdb_internal.h#205-209).

### 4. Remove Path
*   Writes a "remove" record to the log.
*   Updates [Lookaside](hashdb_internal.h#166-173) with a "deleted" marker (`next=1`).
*   Eventually updates [Index](hashdb_internal.h#161-162) to size 0 to reclaim the slot.

## Durability and Recovery

### What is on disk
*   **Data**: every write and remove is a record in the data area, with a serial, phase and hash. This is sufficient to recover, the log and index only avoid having to read all of it.
*   **Index**: written in parts, in cycles. After all parts have been written the header is advanced to the position as of the start of that cycle, so the index on disk always includes everything before the position in the header.
*   **Log**: the index entries for data after the position in the header. There are two, selected by `index_serial`, as the entries for a cycle are needed till the header has been advanced past it. The *current log* is for the cycle in progress, and the *previous log* for the one before, which starts at the header on disk. A record is written when its buffer is full, or once there is `log_interval_` of data (256MB, at most 1/8 of the data area) which is not in the log.

### Ordering
1.  The index parts and data are synced before the header is written, and the header is synced before the log or data from before it is overwritten. If an entry for an older value was replaced then the data is also synced before the index parts, as otherwise both values could be lost.
2.  A log record is only written once the data for all of its entries has been synced.
3.  There are several cycles in each pass over the data area, and a write waits if it would overwrite data from after the position in the header on disk.
4.  `Flush` and `Sync` return after `fdatasync`. Concurrent callers share a write and a sync. If any write or sync fails no more are accepted until the database is reopened.

### Recovery
1.  **Previous log** (`recover_log`): entries are replayed from the records which match the header on disk and have a valid hash.
2.  **Current log** (`recover_log`): the same, for records which match the first one there. Each has the serial at which the record before it ended (`first_serial_`), so if one was lost, in either log, then those after it are not used.
3.  **Data** (`recover_data`): continuing from the last log record, data is indexed while each record has the next serial and a valid hash, following padding to the start of the next pass.
4.  The index and header are written before the database is used. The serial skips ahead so that records which survived beyond a lost one are never mistaken for later data.

Writes which were lost may have partly overwritten older data. After an unclean shutdown (`unverified` in the header) reads verify the hash until that data has been replaced.

## Moving a Record

`Gen::relocate()` writes a record again so that it is not overwritten. The copy has `moved_` set, and `next_` is the old position for each key, so on committing it the entry in the index is changed from the one to the other. Until the copy is complete lookups find the old record. `remove()` of data which was read before the move looks for the copy.

`replace()` works in the same way, with `replaces_` set and a new value instead of a copy (`moved_` is only set for a copy). See `replace_value()`.

For a cache, `Gen::refresh()` moves a record which was read when it is old. It never waits. For a database `Gen::evacuate_range()` moves all of those in use from in front of the write position. See [RETENTION.md](RETENTION.md).

## Performance Analysis

### Read Performance
*   **Index Lookup**: The [Index](hashdb_internal.h#161-162) is memory-mapped.
    *   *Hot Index*: **0 seeks** (hits in RAM).
    *   *Cold Index*: **1 random read** (page fault).
*   **Data Read**:
    *   **Small Objects** (fit in one block): **1 seek + 1 read** (fetching Header + KeyChain + Value).
    *   **Large Objects**: **1 seek + sequential reads**.
*   **Total**: Typically **1 random read** (cached index) or **2 random reads** (cold index).

### Write Performance
HashDB uses a Log-Structured Merge (LSM)-like append-only approach for the current generation.
*   **Buffer Append**: **0 I/O** (in-memory memcpy to [WriteBuffer](gen.h#9-26)).
*   **Log Flush (Async)**: Background sequential writes. Effectively **0 seek** latency for the writer.
*   **Log Flush (Sync)**:
    1.  Append Data: 1 sequential write, shared by concurrent writers.
    2.  `fdatasync`.

### Recovery Performance
*   **Log**: the entries for up to half a pass over the data area, as at full speed the header on disk is up to that far behind. About 0.2 seconds for each million.
*   **Data**: only what was written since the last log record, about `log_interval_`, or somewhat more if the disk is slow to sync. It is read and hashed by one thread, at about 1 GB/s.
*   **Index**: read entirely, and the parts which changed are written.
*   Slices are recovered in parallel.

Measured after killing a process which was writing at full speed, just before the header was advanced: 0.2 seconds for 16GB with values of 16KB, and 1.8 seconds for 8GB with values of 400 bytes.

## Concurrency
*   **Thread Pool**: [HDB](hdb.h#11-36) manages a thread pool for parallel operations across slices.
*   **Locking**:
    *   `HDB::mutex`: Protects global state (e.g., list of slices).
    *   `Gen::mutex_`: For everything which writes, including to the index and log. Reads do not take it, other than `verify()`. It is not held for disk I/O, or while copying or hashing values.
    *   **Writing a record**: `Gen::reserve()` has the lock, and reserves the space and adds the keys to the log and the lookaside. `Gen::complete()` does not, and copies the value, sets `magic_` so that it can be read, and then the hash. `WriteBuffer::copying_` counts the records which are not complete, and `write_buffer()` waits for these. So the function which provides a value must not wait for another write to become durable.
    *   `IndexShard::mutex`: There are 256 for each Generation, each for every 256th sector of the index and the lookaside for the keys in these. Changing either needs both this and `Gen::mutex_`, by using a `SectorWriter`. Take `Gen::mutex_` first, and only one of these at a time. An entry moves from the lookaside to the index with this held, so that a read finds it in one or the other. A write with several keys becomes visible for one key at a time.
    *   **Without a mutex**: `Gen::find_unlocked()` reads the lookaside and the index. `sector_state_` has a number for each sector, which `SectorWriter` changes before and after a change, and which includes the first node of the lookaside. A reader loads this, the entries and the committed position, and then this again. If it is not the same it tries again, and after a few times uses the mutex. The entries are only changed by `set_index()`, `set_next()`, `insert_lookaside()` and `delete_lookaside()`, which are atomic.
    *   **Reading from a write buffer**: `Gen::pin()` adds to a count for the buffer before the state is checked again, and it is not reused until `wait_for_readers()` finds that all of these are zero. If you change the order of any of these steps then also change `test_model.cc`, which checks it.
*   **Write Position**: `Gen::submitted_` and `Gen::committed_` are atomic, and only increase: the pass over the data area times its size, plus the position. The phase is whether the pass is odd. A record is intact until `submitted_` is more than the size of the data area past it. `submitted_` is changed before the write to disk begins, and checked after each read from disk ends, so this needs no lock. See [LOCKFREE.md](LOCKFREE.md).
*   **Reading many keys** (`BatchReader`): the keys are queued in chunks for a few threads, each with an io_uring. These look up the keys, submit reads for up to 32 at a time, and call the callbacks. Reading a record is in the same three parts as for other reads: `begin_read()` finds the entries, then the I/O and checking the hash, and `finish_read()` discards the data if it has been overwritten. If io_uring fails to read something it is read again with `pread()`. Each thread also polls an eventfd, which wakes it when there are new keys. The other callbacks use the thread pool, as those may block.
*   **Sync Thread**: A background thread ([sync_main](hashdb.cc#139-152)) wakes up periodically to flush buffers and commit index changes to disk.

## BLAKE3
`blake3/` has unmodified files from the `c` directory of [BLAKE3](https://github.com/BLAKE3-team/BLAKE3) 1.8.3 (CC0 or Apache 2.0). On x86-64 the SSE2, SSE4.1, AVX2 and AVX-512 versions are all included and one is selected when running, on 64-bit ARM NEON is used, and elsewhere the portable version. All give the same hashes.

## Storage Format Constants
*   `ATOMIC_WRITE_SIZE`: 512 bytes (aligned for atomic sector writes, unit of allocation).
*   `Slice::block_size_`: 512 to 4096 bytes, the alignment which direct I/O needs. This is the logical sector size of a raw device, and for a file what `statx(STATX_DIOALIGN)` reports, or 4096 if the kernel or file system does not report it. Records are always in units of 512 bytes. With a larger block size, each write of a buffer is filled to a whole block with a padding record, reads include the entire blocks around the record, and after opening writes start with a new block. The format is the same, so that a database can be moved between drives. On a drive with 4KB sectors every flush uses at least 4KB, so small synchronous writes by a single thread use more space there.
*   `SAFE_BLOCK_SIZE`: 4096 bytes (safe for atomic writes on modern storage like SSDs).
*   `BUCKETS_PER_SECTOR`: 6.
*   `ELEMENTS_PER_SECTOR`: 64 (Index entries).
