# Keeping data: database and cache modes

Status: all of the steps are done. Database mode is experimental until the crash test has run for much longer.

## Summary

There are two uses for this code:

1. **A database.** Nothing may be lost, so everything still in use is copied from in front of the write position before it is overwritten.
2. **A cache.** Nothing is copied from in front of the write position. Instead, a value which is read while in the older half of the data is written again, so that it lasts for another round.

Today there is neither. The write position overwrites whatever is oldest, whether or not it is still in use or was recently read. As long as everything written fits nothing is lost, but there is no warning when it no longer does.

Both need the same thing, which is to move a record safely. The proposal is to build that first, then the cache, and then the database:

| Step | What | Size |
|---|---|---|
| 1 | **Done:** sync the data before the index which refers to it. This fixed a bug. | Small |
| 2 | **Done:** `relocate()`, and `remove()` of a record which has moved | Medium |
| 3 | **Done:** `replace()`, to write a key without keeping the old value | Small, after step 2 |
| 4 | **Done:** Cache mode | Small, after step 2 |
| 5 | **Done:** Database mode | Large |

## Choosing the mode

The mode is a property of the data, not of the program which opens it. Opening a database as a cache would destroy data. So:

- It is in the header on disk, in space which is now zero, and zero means what is done today.
- It is set when a database is created. Opening with no mode uses the one in the header, and opening with a different one is an error.
- Database mode has a new major version, so that older versions of this library refuse to open it instead of overwriting data. The other modes keep the current version.
- Neither can be used with `chain_collisions_` at first. The chains refer to older values by position, and these would move.

## Step 1: sync the data before the index

`write_index_part()` writes a part of the index in place, and did so without first syncing the data for the entries in it. After a power loss the index on disk can have an entry for data which never reached the disk.

For an ordinary write this does no harm: the new value was not durable, and recovery drops the entry. But if the same change also removed the entry for an older value, then that is lost too, even if it was durable. A move does exactly this, and so does `replace()`.

**This happened with `chain_collisions_`**, where a new value replaces the entry for the last one. In a test which wrote a value with `Flush`, wrote others for the same key without, and then lost power, the key had no value after 2 or 3 of 38 power losses. Without `chain_collisions_` this was 0 of 38.

Now the data is synced first, but only if an entry was replaced since the last sync (`replaced_serial_`). Ordinary writes cost the same as before. Recovery also syncs what it found, as after a crash of only the process that may not be durable. See `index_before_data` in `test_regress.cc`.

## Step 2: moving a record

### Is it in use?

An entry in the index has the exact position, size and phase of its record. So a record is in use for a key if `find_key()` finds that entry, and no remove for it is waiting in the lookaside. A record with several keys can be in use for only some of these, and the copy is only given those.

### One record for the whole move

Each key in a record already has a `chain_[i].next_`, the position of an older value. On committing the record, `commit_data()` deletes the entry for that and inserts the new one. That is a move, and since it is a single record with a hash, after a crash either both have happened or neither.

- **A flag** in the unused bits of `Data` marks a record as moved, so that `next()` does not take the old position for an older value.
- **In the log**, a move is a remove and an insert. Both must be in the same log record, so the space for both is reserved together. A record with so many keys that two entries do not fit in the buffer for the log can be written but not moved, which step 5 has to prevent.
- **The index entry is changed in place.** Deleting and inserting could fail if the sector is full, and a move must not fail. For the same reason `check_index_space()` must not count it as another entry.

### Reading during a move

The value is copied into the write buffer without the lock, as for other writes, and is not visible until it is complete. If the old entry were hidden from the start then a read could find neither. So a lookup which finds an incomplete moved record uses the old position. That is still intact, as a move is refused if the old position could be overwritten by the end of the buffer with the copy, or of the next one. With write buffers of 1MB that is the last 4MB before a record is overwritten.

A read from disk can also be so slow that the old position is overwritten meanwhile. That was simply a miss, but now the value may have been moved. So the key is looked up again. This ends, as each time the write position has moved.

### Two moves, or a move and a remove, at once

The check that the old entry is in use, and adding the new one, are done together with `Gen::mutex_`. Whichever is second finds that the old entry is gone. A move then does nothing, and a remove looks for the copy.

### Removing a record which has moved

`remove(old_data)` finds the record by the position in the data which was read earlier. If it has moved since then, nothing is found, and the value would stay. This matters most for a database, where it would stay forever.

If the old position is not in use, `remove()` looks for a copy: it reads what the key now has, and compares the keys and the value with `old_data`. Only records with the flag for a move are considered, so another write of the same value is not removed. A match is removed, and the check repeated with the lock in case it has moved again. If there are several copies of the same value for a key it does not matter which is removed.

- This needs no change to the format, and no memory for a table of what was moved.
- It costs a read from disk, but only if the record is no longer where it was.
- The caller must not have changed the data, which is documented in `hashdb.h`.

### Corrupt data

A copy gets a new hash. So the hash of the original must be checked first, whatever `check_hash_` is, or corrupt data would become valid.

## Step 3: replacing a value

Writing a key again does not replace its value: `read()` returns both. Today the old ones are eventually overwritten. With either mode they might not be, as a database copies them and a cache refreshes everything a read returns.

So there is now `replace(key, value)`, which removes the others. **In the new modes `write()` is to do the same**, and adding another value will need to be asked for. That comes with the modes.

It uses the same `next_` as a move, so a single record removes the old value and adds the new one. Reads find one or the other, as does recovery.

- **Comparing the key.** Entries in the index only have a 16 bit tag, and can be for another key. Before replacing one the start of its record is read to check the key. So replacing a value on disk costs a read of 4KB, and one in a write buffer costs none.
- **One at a time.** There is a mutex for replaces of the same key, held till the new value can be read. Others may move or remove the old value meanwhile, so what was found is checked again with `Gen::mutex_`, and if it has changed then it starts again.
- **Only for its own keys.** If the old record also has other keys then it is still used for those.
- **In place.** The new value takes over the entry in the index, so this works if the sector is full.
- **Often the same key.** Lookups go through a list of what is in the write buffers. After 11 replaces of a key while in these, the next waits for them to be written.

If a key has several values then one record can not replace all of them, as it only refers to one for each key. The others are removed first, one at a time. After a crash some of these may be gone, but never all.

With several slices the new value is written to the slice which has the old one. If a single `replace()` is of several keys, with old values in different slices, then the new value is made durable before those in the other slices are removed. Until then reads find both.

## Step 4: cache mode

When a read finds a record on disk, `begin_disk_read()` already has both its position and the write position. So its age is a subtraction, and only those which are old enough do anything more. If it is in the older part of the data then it is moved, using the data which was just read.

### How much is written

Let H be the size of what is read often, C the capacity, and f the part of it which is refreshed, 1/2 as proposed. Something which is read all the time is written again each time that the write position moves by (1 - f) * C. So of everything which is written, the part which is refreshes is

    H / ((1 - f) * C)

| H, of the capacity | f = 1/2 | f = 1/4 |
|---|---|---|
| 10% | 20% | 13% |
| 25% | 50% | 33% |
| 40% | 80% | 53% |
| 50% | 100% | 67% |

At 100% there is no space for anything new: refreshes alone move the write position, which causes more refreshes. Something which only reads would then write to the disk without end.

A smaller f writes less, but a value is only kept if it is read at least once every f * C. For 1/2 that is half of a round.

### Limiting it

Limit refreshes to a multiple of what is written otherwise, by default 1. This is a simple rule with useful results:

- At most half of what is written is refreshes.
- If nothing new is written then there are none, and none are needed, as nothing is being overwritten.

### It must not slow down reads

A refresh is optional, and can be done on the next read instead. So it is skipped if the limit has been reached. A record of up to 32KB is copied by the thread which read it, if `Gen::mutex_` is free and there is space in the write buffer. Otherwise a copy is left to the thread pool, or skipped if there is already `write_buffer_size_` waiting there.

Losing a refresh in a crash does no harm, so these need no sync other than that of step 1.

### As built

- `retention_` is `Fifo` or `Cache`, and is stored in the header when a database is created. It uses a field which was 0, which is `Fifo`, so the format has not changed. Older versions of this code ignore it, so would open a cache as `Fifo`.
- `refresh_part_` is the part to refresh, by default 1/4 (see below, 1/2 was proposed).
- `refresh_limit_` is the limit, by default 1. What is not used is saved up, to at most 1/4 of the capacity.
- `write()` replaces other values, unless `write_adds_` is set.
- Nothing is refreshed in read only mode, from `next()`, or when reading another key with the same place in the index.
- `chain_collisions_` can not be used, as records can not be moved with it.

### What it gains

This reads keys at random, and writes those which were not found. There are 4 times as many keys as fit in 256MB, and how often each is read follows a Zipf distribution. One run of each, with one thread and a RAM disk:

| | Zipf 0.8: found | written | Zipf 1.0: found | written |
|---|---|---|---|---|
| `Fifo` | 60.0% | 780MB | 82.2% | 346MB |
| `Cache`, 1/2 | 61.7% | 1025MB | 83.2% | 494MB |
| `Cache`, 1/4 | 62.0% | 887MB | 83.5% | 410MB |

So here it finds a little more, for more writes, and 1/4 is better than 1/2 at both. What is read once by chance is also refreshed, and takes space from others. `Fifo` also does well as what is often read is soon written again after it is lost. The gain is that those values are not lost at all, which matters most if they are expensive to get again.

### Keeping some values

A cache can have values which it promised to keep for a while, though nobody reads them. With `keep_` set, a thread for each generation stays ahead of the write position. It reads the records in use there, as database mode does, and moves those for which the function returns true.

- **Writes do not wait for it.** That is the difference to database mode, and why it needs no reserve and no limit on how full it is. If the thread is too slow then values are lost, as `keep_skipped_` counts. It is 1/8 of the capacity ahead, or 6 write buffers if that is more.
- **Everything is read once more.** On one NVMe disk with 10KB values this kept all of them at 400MB/s of writes with a capacity of 128MB. At 1GB and full speed writes went from 840MB/s to 390MB/s, and with 1% of the values to be kept half of them were lost in one of two runs. So it should only be set if there is something to keep.
- **`keep_limit_`** has its own budget, as otherwise a cache with only such values would write them for ever. With the default of 1 about half of the capacity can be kept.

### Reading everything

`scan()` goes from the oldest record to the newest, by the positions in the index, and reads a few MB at a time. Values are moved meanwhile, always from in front of the write position to it, so a value can be come to twice or be gone before it was come to:

- A copy from after the start is returned too, unless the old one was. For each part of the data the scan has the committed position when it read that. If the copy was committed later then the old one was still in use, and was returned.
- One which is moved twice between two calls can be returned twice, which takes an entire pass of writes in that time.

## Step 5: database mode

A thread for each `Gen` moves what is in use from in front of the write position. The rest is free.

### How much is written

If a part u of the capacity is in use, and what is not is spread evenly, then for each byte written by the user 1 / (1 - u) are written in total:

| In use | Written for each byte |
|---|---|
| 50% | 2 |
| 70% | 3.3 |
| 80% | 5 |
| 90% | 10 |

This is the most, as values which are replaced have the time of almost an entire round for that. With values of 4KB which are replaced at random, in 512MB with one thread and one run of each:

| In use | Written for each byte | New values, RAM disk | New values, disk |
|---|---|---|---|
| 50%, `Cache` with no refreshes | 1.0 | 548MB/s | 31MB/s |
| 50% | 1.3 to 1.4 | 514MB/s | 28MB/s |
| 70% | 1.9 to 2.0 | 337MB/s | 21MB/s |
| 79% | 2.9 | 193MB/s | 18MB/s |

This is the cost of having a single write position, as values which never change are also copied in each round. Choosing the emptiest parts to clean would be cheaper, but needs a different layout, as positions, phases and recovery all depend on there being one sequence.

### Order

See `Gen::evacuate_range()`. For each range of 1 to 4 write buffers:

1. Read the range, and move what is in use.
2. Sync, so that all of the copies are durable. So are all removes and new values, as otherwise after a crash the index could still have an old value which was in this range.
3. Check that nothing in the index refers to the range.
4. Only now may it be overwritten.

Writes check that there is space before they use a buffer. As a last check `write_buffer()` does not write past what has been evacuated, and stops all writes instead.

### Finding the records

These are found from the index, not by following the records on disk as was first proposed. The index is read for each 1/16 of the data, which gives the positions in use. That is little work, as the index is much smaller than the data. It does not matter what else is in the data, such as part of a write which was lost, and nothing needs to be kept in the header.

A record which is in use but can not be read, or has a bad hash, is not dropped. An error is printed, and `write()` returns -1 once the space in front of it has been used. `remove()` still works, and once that value is removed writes continue.

### Running out of space

- **A limit** on what is in use, `fill_limit_`, by default 80%. Past this `write()` returns `ERROR_FULL`. `remove()` is still allowed, as is replacing a value with one which is not larger.
- **A reserve** which only evacuation may use, as moving a range needs space before it frees any.
- **The index** can also be full, for some of the keys. That does not go away by itself, so `init_data_per_index_` matters more than for a cache, which drops the oldest of the values there instead. The error is `ERROR_INDEX_FULL`. With values of the size which the setting is for, the index is as full as the data, and a few writes in a thousand fail before `fill_limit_` is reached. At 1/3 of the average size there are practically none, even with 1TB.
- **Slices.** If one is full then the others are tried, other than when replacing a value as that stays in the same slice.
- **A minimum size.** With the default settings it is about 60MB for each slice. `open()` returns an error if it is too small.

The number of bytes in use is counted when opening, from the index, and then kept up to date. A record with several keys is only counted once.

### Waiting

When evacuation does not keep up, writes wait for it. It keeps some space free in front, and does nothing if there are no writes.

### Converting

Opening a `Fifo` or `Cache` with `Retention::Database` changes it, and keeps the values. This is refused if more than the limit is in use, or if it was in use during a crash and has not been overwritten since, as some of the values may be damaged. All slices are checked before any is changed. It can not be changed back, other than with `reinitialize()`.

A database has major version 2 in the header, so that earlier code does not open it and overwrite values. The version of the others is still 1.

## Testing

- **`test_regress`:** each of the races above, with the steps held in place as `write_while_copying` does now. A full sector, records for which only some keys are in use, and removes of what has moved.
- **`test_crash`:** for a database everything which was durable must be found, over many rounds and close to the limit, and nothing removed may return. For a cache nothing may return twice. This is the most important test for step 5.
- **`test_model`:** the rule for reading an incomplete move, as it changes the lookup without a lock.
- **`make bench`:** ordinary reads and writes must not become slower. For a cache, the hit rate and what is written for a skewed set of keys, compared to today. For a database, writes at 50%, 80% and 90% in use, compared to the table.

## Risks

- **Database mode makes a promise which the code does not make now.** Any mistake loses data which the user was told is safe. It should be called experimental until the crash test has run for a long time.
- **`remove()` compares values**, which depends on the caller not changing them.
- **Cache mode makes reads write.** The limit bounds it, but the time for some reads will be longer.
