# NEW_LOCKING: replacing `topMutRW`

Status: implemented (`locks.go`, `memtable_shared.go`, `memtable_frozen.go`,
`memtable_shard.go`), and formally modelled (section 10 and
`formal/README.md`). This document is the specification the TLA+ and Lean
work in `formal/` is written against. Section 14 has the measurements and
lists where the code is more conservative than the design.

## 1. Problems this solves

Today one `sync.RWMutex` (`topMutRW`) guards everything. Put, Delete, the
flush and all maintenance take it exclusively; Get, Find, View and
iterators take it shared. Four problems follow:

1. **Lock convoy.** Every Put is a writer on the RWMutex. One goroutine
   doing Puts against N goroutines doing hot Gets (measured, v0.22.5):

   | Readers | Puts/s | Gets/s (all readers) |
   |---|---|---|
   | 0 | 1,397,000 | n/a |
   | 4 | 103,000 | 0.47M |
   | 47 | 10,400 | 0.97M |

   The same readers reach 15.6M Gets/s with no writer.
2. **The flush stops the world.** `doFlush` holds the exclusive lock for
   the whole flush: about 0.8s of CPU per million keys, plus fsyncs.
3. **One writer.** Puts run one at a time, and never overlap the flush.
4. **Views against Puts.** YCSB workload E runs 95% scans, each through
   `db.View`. They share the RWMutex with the 5% Puts and hit the convoy.

## 2. Decisions

| Decision | Choice |
|---|---|
| Memtable locking | 64 `sync.Mutex`, one per hash partition of the key space |
| Writers | any number at once |
| View | a frozen snapshot for its duration |
| Views against each other | run concurrently, as one view group |
| Puts during a View | wait; a waiting Put stops new Views joining |
| Active memtable full while the frozen one is flushing | writers wait |
| Flush that meets a View | queues behind the open view group and runs next |
| View that meets a flush | runs between two chunks of it, then the flush resumes |
| `sync.RWMutex` | not used anywhere on these paths |

## 3. State

Three layers, searched top-down. The first layer that has the key wins.

| Layer | Contents | Mutated by |
|---|---|---|
| Active memtable | 64 sub-tables, key assigned by hash | Put, Delete, Batch, Merge |
| Frozen memtable | at most one; a former active memtable | nobody (immutable from rotation until dropped) |
| Lower | FlexSpace: sparse index, anchors, cached pages, FlexTree, key bloom | flush install, maintenance |

Each memtable has its own MEMWAL file. The active memtable's is
`FLEXDB.MEMWAL`. Rotation renames it to `FLEXDB.MEMWAL.FROZEN` and starts a
new `FLEXDB.MEMWAL`, so the two files are the two generations there can be.

## 4. Locks

Ranks give the only permitted acquisition order: a goroutine may acquire a
lock only if its rank is higher than every lock it already holds. There is
one exception, the view group's exit (rule L5).

| Rank | Lock | Type | Guards |
|---|---|---|---|
| 0 | `viewTurn` | `sync.Mutex` | the turnstile. A View passes through it. Anyone else on a slow path holds it until they have the lock they are waiting for, which keeps new Views out. |
| 1 | `viewMu` | `sync.Mutex` | `viewCount`, the number of open Views. |
| 2 | `flushMu` | `sync.Mutex` | the right to change the frozen and lower layers. Held by the flusher (let go between chunks to a View or maintenance operation that waits for it), by an open view group, and by maintenance. |
| 3 | `writeMu` | `sync.Mutex` | the right to stop all writers. Held by an open view group, by rotation, by ordered Find, `Len` and Batch, and by maintenance. A Put does not take it. |
| 4 | `wsweepGate` | `sync.Mutex` | held for the duration of a write-stripe sweep. |
| 5 | `wstripes[W]` | padded `sync.Mutex` array | **write stripes.** A writer locks any one for the length of its Put. A sweep locks all of them, in index order, and so waits for every in-flight Put. |
| 6 | `sweepGate` | `sync.Mutex` | held for the duration of a read-stripe sweep. |
| 7 | `stripes[S]` | padded `sync.Mutex` array | **read stripes.** A Get locks any one. A sweep locks all of them. |
| 8 | `shardMu[64]` | padded `sync.Mutex` | one sub-table of the active memtable and its counters. |
| 9 | leaf mutexes | `sync.Mutex` | `walMu` (the MEMWAL spill buffer; see Put), `vlogMu` (the VLOG write buffer), the VLOG's `syncMu`, interval-cache partitions, `pendingMu`. Where two are held together the order is `syncMu` before `vlogMu`, `walMu` before `vlogMu`, and `pendingMu` before a cache partition. |

`W` is the smallest power of two that is at least GOMAXPROCS, and `S` is
twice that. A reader can hold its stripe through a disk read, so there are
enough read stripes that a few probes nearly always find a free one. A
writer holds its stripe for microseconds, and every View, ordered Find and
rotation sweeps all the write stripes.

Three flags, all atomic:

- `wsweepPending`, `sweepPending`: set by a sweeper before it starts
  locking stripes, cleared when it releases them. A goroutine that sees the
  flag waits on the matching gate before choosing a stripe. Not needed for
  safety; without it a sweep can be starved (section 9).
- `flushWaiting`: set by the flusher before it locks `flushMu`, cleared
  when it has it. No View opens or joins a group, and no maintenance
  operation takes `flushMu`, while it is set; one that finds it set just
  after taking `flushMu` releases and retries.

Three counters, all atomic, none on a fast path:

- `gateWaiters`: the readers that found `sweepPending` set and do not yet
  hold a stripe (rule R1).
- `flushAwaited`: the Views and maintenance operations blocked on
  `flushMu`. The flusher reads it between chunks (section 6).
- `flushAdmits`: how many Views and maintenance operations have been
  admitted to `flushMu`. A flusher that has let `flushMu` go waits for it
  to change.

### Lock rules

- **L1 (order).** Locks are acquired in strictly increasing rank. Stripes
  in increasing index during a sweep.
- **L2 (who sweeps).** Only the holder of `flushMu` sweeps the read
  stripes. Only the holder of `writeMu` sweeps the write stripes. So each
  array has at most one sweeper.
- **L3 (condition waits).** A goroutine holds no lock while it waits for
  room in the active memtable or for `flushWaiting` to clear.
- **L4 (leaves).** A goroutine holds at most one `shardMu` and at most one
  leaf mutex. While holding a leaf it acquires nothing.
- **L5 (view exit).** A View leaving its group locks `viewMu` while the
  group still holds `flushMu`, `writeMu` and the write stripes. This is
  safe because nothing blocks while holding `viewMu` once a group is open:
  a joiner or leaver only changes the count.
- **T1 (turnstile).** A View locks and unlocks `viewTurn` before it touches
  `viewMu`. A Put that cannot take a write stripe at once, and any
  operation whose first lock is `writeMu`, or `flushMu` for maintenance,
  holds `viewTurn` until it has that lock.
- **R1 (readers' turn).** A reader that finds `sweepPending` set adds
  itself to `gateWaiters` before it waits at `sweepGate`, and takes itself
  off when it holds a stripe. A sweeper of the read stripes waits for
  `gateWaiters` to be zero before it locks `sweepGate`. So the readers that
  one sweep held up each get a stripe before the next sweep starts. None
  registers while no sweep is announced, so the sweeper's wait ends.
  Without R1 a reader let go at the end of a sweep has to wake before the
  sweeper starts its next one, and loses; only the fairness of the mutex
  then gets it in, which in Go acts after a millisecond of waiting.
- **O1 (per-key order).** A writer holds its key's `shardMu` while it
  assigns the HLC, appends the MEMWAL record and inserts into the
  memtable. So for one key the HLC order, the MEMWAL order and the order
  of inserts are the same. Across keys the MEMWAL need not be in HLC
  order.

## 5. What each operation takes

| Operation | Locks, in order | Held for |
|---|---|---|
| Put, Delete | for a large value, first one read stripe for the VLOG append and its fsync, released; then one write stripe; then `shardMu[h(key)]` | the write stripe for the MEMWAL append and the insert; the shard for the same |
| Merge | one write stripe, one read stripe, `shardMu[h(key)]` | the shard for the read, the callback, the append and the insert |
| Get, exact Find | one read stripe, then `shardMu[h(key)]` if that sub-table is non-empty | the Get; the shard only for the table lookup |
| Ordered Find, `LenExact`, `LenBigSmallExact`, metrics (`LenApprox` takes no lock) | `viewTurn`, `writeMu`, write-stripe sweep, one read stripe | the operation |
| Writing out a full MEMWAL buffer | `viewTurn`, `writeMu`, write-stripe sweep | the write |
| View, `BeginView`…`Close` | `viewTurn` (pass through), `viewMu`; the first View in also takes `flushMu`, `writeMu` and a write-stripe sweep on behalf of the group | the group's locks until the last View leaves |
| Rotate (flusher only) | `flushMu`, `writeMu`, write-stripe sweep, read-stripe sweep | the swap; the outgoing MEMWAL is fsynced after the write-stripe sweep |
| Flush install chunk | `flushMu`, read-stripe sweep | one chunk |
| Drop frozen memtable | `flushMu`, read-stripe sweep | the pointer clear |
| Maintenance: `Sync`, `Update`/WriteTx, Batch commit, vacuum, `MergeFrom`, snapshots, `Clear`, `DeleteRange`, `CheckIntegrity`, `Close`, everything before `AllowReads` | `viewTurn`, `flushMu`, `writeMu`, both sweeps | the operation |

What excludes what:

- **Put against Put:** only the shard mutex of a shared sub-table. The
  MEMWAL append takes no mutex unless the buffer is full.
- **Put against Get:** only the shard mutex.
- **Put against View, ordered Find, Len, rotation, maintenance:**
  the write stripe it holds against their sweep.
- **Get against rotation, install, drop, maintenance:** the read stripe it
  holds against their sweep.
- **View against flush and maintenance:** `flushMu`. A View holds no read
  stripe, so Gets run during a View and a read-stripe sweep never waits
  for a View.
- **View against View:** nothing.
- **Flush against Put:** nothing, except at rotation.

Maintenance operations start by finishing any frozen flush and flushing
the active memtable inline. After that the state is exactly today's state
under the exclusive `topMutRW`, and the existing maintenance code runs
unchanged.

## 6. Protocols

### Put

1. If the value is large: lock one read stripe; append the value to the
   VLOG under `vlogMu`; wait for an fsync that covers it (one fsync serves
   every writer whose entry it covers); note the exclusive-lock epoch;
   unlock the stripe. A write stripe held through an fsync would keep
   every View waiting for it. A read stripe keeps out only the flush's
   installs and maintenance.
2. Fast path: if `wsweepPending` is clear, `TryLock` a write stripe
   (pseudo-random start, a few probes). Slow path otherwise: lock
   `viewTurn`; lock and unlock `wsweepGate`; lock a write stripe; unlock
   `viewTurn`.
3. If the active memtable is at capacity: unlock the stripe, flush it
   under the maintenance lock (which waits for a flush that is under way),
   go to 2 (rule L3).
4. If the exclusive-lock epoch has changed since step 1, maintenance may
   have rewritten the VLOG: append the value again.
5. Lock `shardMu[h(key)]`.
6. Assign the HLC. Encode the MEMWAL record in a buffer that belongs to
   the write stripe. Append it by moving the buffer's length with a
   compare-and-swap and copying the record into the bytes obtained. If it
   does not fit, close the buffer and append to the spill buffer under
   `walMu`; every later record then goes there too, so the order of the
   records is the order of the appends.
7. Insert into the sub-table. Count the write (section 8); this tests and
   updates the key bloom filter, which is safe for concurrent use.
8. Unlock the shard. Unlock the stripe. If step 6 spilled: stop the
   writers (`writeMu`, write-stripe sweep) and write the buffer to the
   MEMWAL file.

A Put reads nothing from the frozen or lower layers. Everything else that
touches the MEMWAL buffer does so with the writers stopped, when it is an
ordinary buffer again.

### Get

1. If `sweepPending`: add one to `gateWaiters`, then lock and unlock
   `sweepGate`.
2. Lock one read stripe (pseudo-random start, probe with `TryLock`, then
   block). If step 1 added to `gateWaiters`, take one off (R1).
3. If the key's sub-table is non-empty: lock its `shardMu`, look up,
   unlock. If found, return it.
4. Look up in the frozen memtable, then the lower layer.
5. Unlock the stripe.

The Get's linearization point is step 3. Nothing but a Put can change any
layer while the stripe is held, and a Put changes only the active layer,
so what step 4 reads is what was below the active layer at step 3.

### View

1. Lock and unlock `viewTurn`.
2. Lock `viewMu`.
3. If `flushWaiting`: unlock `viewMu`, wait for the flush, go to 1.
4. If `viewCount > 0`: increment it, unlock `viewMu`, go to 7.
5. Otherwise open the group, still holding `viewMu`: lock `flushMu` (if
   `flushWaiting` is now set, unlock both and go to 1); lock `writeMu`;
   sweep the write stripes.
6. Set `viewCount = 1`; unlock `viewMu`.
7. Run the callback. Nothing can change any layer. The first ordered read
   of the active memtable sorts each sub-table under its `shardMu` (a Get
   may be reading it); after that, reads take no shard lock.
8. Lock `viewMu`; decrement `viewCount`; if it is now zero, release the
   write stripes, `writeMu` and `flushMu`; unlock `viewMu`.

The goroutine that releases the group's locks need not be the one that
took them. Go's `sync.Mutex` permits that.

### Flush (the flusher goroutine)

1. Set `flushWaiting`; lock `flushMu`; clear `flushWaiting`.
2. If there is no frozen memtable and the active one is non-empty,
   **rotate**: lock `writeMu`; sweep the write stripes; flush and fsync
   the active MEMWAL; sweep the read stripes; make the active memtable the
   frozen one and install an empty active memtable with a new MEMWAL
   file (the old one is renamed); release both sweeps and `writeMu`.
3. Build the sorted order of the frozen memtable without modifying it.
4. For each chunk (one or more anchor groups, bounded by a time budget,
   and ended at the next group once `flushAwaited` is not zero):
   prepare it, then sweep the read stripes (after R1's wait, as for every
   sweep of them), install it into the lower layer, apply its counter
   corrections, release the stripes. Between two chunks the flusher holds
   `flushMu` and nothing else, and then:
   - **Yield.** If `flushAwaited` is not zero, a View or a maintenance
     operation is waiting for `flushMu`. The flusher unlocks `flushMu`,
     waits, holding nothing, until `flushAdmits` changes (one of them has
     it and has passed its `flushWaiting` check, which it does pass,
     since the flag is clear), and then goes back to step 1. The View
     reads the partly installed frozen memtable, which reads the same as
     the whole one (`view_install` in `Layers.lean`); a maintenance
     operation installs the rest itself, and step 2 then finds no frozen
     memtable. After step 1 the flusher installs at least one chunk
     before it can yield again, so a stream of Views cannot stop a flush.
   - **Readers' turn.** Otherwise, if the chunk held readers up (a stripe
     was held when the sweep began, or `gateWaiters` is not zero when it
     ends), the flusher waits as long as the chunk took before the next
     one: R1 alone gives each waiting reader one read for each chunk, and
     this gives them half the time. A View or maintenance operation that
     starts waiting for `flushMu` cuts the wait short, and when it ends
     the flusher yields as above if anyone is waiting (`FPause`). So a
     View that arrives during the readers' turn waits for no chunk at all
     (`ViewFromPauseWaitsNoChunk`), and one that arrives during a chunk
     waits for the group being installed.
   - Otherwise it goes straight on.
5. Sweep the read stripes; flush dirty pages and sync the lower layer;
   clear the frozen pointer; release the stripes.
6. Empty, fsync and delete the frozen generation's MEMWAL, so that a lost
   unlink leaves an empty file and never a stale generation.
7. Keep the memtable for the next rotation.
8. Unlock `flushMu`.

If a chunk fails, the flusher unlocks `flushMu` and retries later from the
recorded progress (`flushCorrectedThrough`). A partly installed frozen
memtable is safe: readers find its keys in the frozen layer first, and an
installed entry is identical to the frozen entry it came from.

## 7. Data rules

- **D1.** Readers search active, then frozen, then lower.
- **D2.** A frozen memtable is never modified.
- **D3.** Only a flush installs into the lower layer, only entries copied
  from the frozen memtable, and only during a read-stripe sweep.
- **D4.** The frozen memtable is dropped only when every entry is
  installed, and only during a read-stripe sweep.
- **D5.** Rotation happens only when there is no frozen memtable, under
  `writeMu` and both sweeps.

Durability rules:

- **W1.** One MEMWAL file per generation: `FLEXDB.MEMWAL` for the active
  one, `FLEXDB.MEMWAL.FROZEN` for the frozen one.
- **W2.** The outgoing MEMWAL is completely durable before the swap: the
  rotation fsyncs it, unless nothing was written to it since its last
  fsync (a write transaction's commit, say, has just synced it). So a
  frozen memtable's MEMWAL is always completely durable. The new
  memtable takes the file retired at the rotation before, whose header
  of a new generation was written and fsynced when it was retired; it
  is used as it is, with no write and no fsync (`logAdoptGeneration`).
- **W3.** A generation's MEMWAL is deleted only after a lower-layer sync
  that includes every one of its entries.
- **W4.** Recovery replays the frozen MEMWAL, then the active one.

The write history is the order of records in the MEMWAL. Rule O1 makes
that order agree, key by key, with the order of memtable inserts, so
readers see exactly that history. After a crash, the recovered contents
are the result of applying a prefix of it, and the prefix includes every
write whose MEMWAL record had been fsynced.

## 8. Live-key counters

The stored counter is a sum of one term per layer entry. For a weight `w`
(1 for a live value and 0 for a tombstone gives the live count; the big,
small and byte counters use other weights):

- **C1.** A Put of a key absent from the active memtable adds `w(new)`.
  A Put that replaces an active entry adds `w(new) − w(replaced)`. Neither
  looks below the active memtable.
- **C2.** Installing a frozen entry subtracts `w(lower entry it replaces)`.
- **C3.** Rotation and dropping the frozen memtable change nothing.
- **C4.** A reader computes the true count as the stored counter minus the
  pending corrections: for each active key, `w` of the entry below it
  (frozen if present, else lower); for each not-yet-installed frozen key,
  `w` of its lower entry. `Len` stops the writers and holds a read stripe
  to read these consistently.

The stored counters are atomics: concurrent writers and the flush's
installs both add to them. Each sub-table keeps, under its `shardMu`, the
list of its keys that still owe a correction and its share of the
memtable's size; both are gathered into the memtable each time the writers
are stopped, so everyone who reads them sees all of them.

## 9. Contention and liveness

- A read-stripe sweep waits only for Gets that already hold a stripe. A
  write-stripe sweep waits only for Puts already in flight. New arrivals
  stand aside while the sweep's flag is set.
- Gets stall for one chunk install at a time, and a Get that a chunk held
  up runs before the next chunk (R1). While a background flush runs and
  nobody waits for it to finish, readers have about half the time.
- Puts stall for a rotation (one write-stripe sweep, one MEMWAL fsync, one
  read-stripe sweep), for an open view group, for an ordered Find, `Len`
  or Batch, and for maintenance. They do not stall for the flush.
- A blocked Put holds `viewTurn`, so no new View joins the open group; the
  group drains and the Put proceeds. Views queued at the turnstile enter
  together when it is released. Views and Puts therefore alternate in
  phases, and neither starves the other.
- A Get on a sub-table waits while a Put or Merge on the same sub-table
  holds its `shardMu`. For a Merge that includes a lower-layer read.
- A View waits for at most one chunk of a flush (or for a rotation, or
  for the final sync of the lower layer), and holds only `viewMu` while it
  waits for `flushMu`, so Puts continue.
- The flusher waits only for the view group or maintenance operation that
  was already admitted when it set `flushWaiting`.
- Writers share the MEMWAL buffer's length (one compare-and-swap each),
  the HLC (one atomic add each), and the single flusher (about 1.3 million distinct keys per
  second on one core). Those are the remaining ceilings on write
  throughput.

## 10. Formal models

See `formal/README.md` for how to run them and for the results.

| File | Covers |
|---|---|
| `formal/tla/RWLock.tla`, `StripedLock.tla` | a stripe array refines a reader-writer lock; a sweep completes under weak fairness with its flag, and can starve without it; with R1 a registered reader is passed by at most one more sweep and reads with no strong fairness against sweepers, and without R1 it can be passed for ever |
| `formal/tla/NewLocking.tla` | the protocol of sections 5–8 with interleaved concurrent writers, getters, a view group, an ordered Find, the flusher, maintenance and a crash |
| `formal/lean/NewLocking/LockOrder.lean` | L1 with the L5 exception implies no deadlocked set of goroutines; every row of section 5 obeys L1, with R1's wait as a ranked lock between the write stripes and `sweepGate` |
| `formal/lean/NewLocking/Striped.lean` | a sweep excludes stripe holders, for any number of stripes |
| `formal/lean/NewLocking/Layers.lean` | rotation, install and drop never change what readers see; the two-step Get is correct |
| `formal/lean/NewLocking/Order.lean` | O1: per-key agreement between MEMWAL order and insert order is enough |
| `formal/lean/NewLocking/Counters.lean` | C1–C4 give the exact count, for any weight |
| `formal/lean/NewLocking/Recovery.lean` | W1–W4 give prefix-consistent recovery |

## 11. API contract changes

(Superseded in part by SESSIONS.md: calls are made on a per-goroutine
`SessionPerGoro`; a session's nested Views rejoin the view group and
never deadlock; Puts inside a View are allowed; a call that would wait
for its own session's transaction returns `ErrNestedTx`.)

- A View opened inside another View on the same goroutine can deadlock
  (when a writer is waiting, as with `sync.RWMutex` today).
- `db.Get` inside a View no longer risks deadlock. `db.Put` inside a View
  still deadlocks.
- Ordered `Find`, `Len` and metrics stop the writers and wait for an open
  view group.
- Two Puts to different keys may reach the MEMWAL in one order and become
  visible in the other. Two Puts to the same key never do.
- A Merge callback runs while its key's `shardMu` is held, and must not
  call back into the database.

## 12. Not covered by the models

- The internals of a chunk install and of the maintenance operations.
- Snapshot mode, bulk load before `AllowReads`, and the auto-vacuum lock
  hand-off: all are maintenance-class and keep today's logic.
- Go memory-model questions inside one component. Each needs its own leaf
  mutex or atomic, checked with the race detector.
- The lock-free MEMWAL append and the VLOG group commit of section 6.
  Both are inside what the models treat as one atomic append; they are
  checked by `TestSharedWAL_ReplayMatchesMemtable` and the race detector.
- A parallel flush.
- How long anything takes. The models have no clock: they show that the
  flusher's wait between chunks is safe (it is the flusher not having
  taken its next step) and that R1 gets a waiting reader in, not what
  share of the time readers get. `TestFlushFairness_ReadersRunDuringFlush`
  measures that.
- Performance. The stripe counts, the `TryLock` probe count, the chunk
  time budget and the rotation trigger (the 5s timer, plus a size
  threshold so a flush can start while Puts are still arriving) are to be
  measured.

## 13. Implementation order

Each step is shippable and keeps the full test suite green.

1. Two memtables and a chunked flush, still under `topMutRW`.
2. Split the active memtable into 64 sub-tables, still under `topMutRW`.
3. Replace `topMutRW` with the locks of section 4, with every writer
   taking `writeMu` and a write-stripe sweep (one writer at a time). The
   convoy table in section 1 is the acceptance test.
4. Let Put, Delete and Merge take a single write stripe instead: concurrent
   writers. YCSB workloads A, E and F are the acceptance test.

All four steps are done.

## 14. As implemented

### Measurements

48 CPUs, Go 1.27. "Before" is commit 67a33c9, the last one with the
`sync.RWMutex`.

Hot Puts against hot Gets, 100,000 keys, 32-byte values, 3 seconds
(the convoy of section 1; `TestLockingConvoyTable`):

| Writers | Readers | Puts/s before | Puts/s now | Gets/s before | Gets/s now |
|---|---|---|---|---|---|
| 1 | 0 | 2.92M | 2.73M | | |
| 1 | 4 | 232k | 1.52M | 0.97M | 9.2M |
| 1 | 47 | 12k | 1.10M | 1.2M | 50.1M |
| 8 | 0 | 1.35M | 4.59M | | |
| 8 | 4 | 184k | 4.40M | 0.80M | 8.2M |
| 8 | 47 | 12k | 3.17M | 1.18M | 40.3M |
| 47 | 0 | 1.30M | 4.57M | | |
| 24 | 24 | 28k | 4.51M | 1.02M | 27.9M |

The same with 4,000,000 keys for 16 seconds, so that every 5-second flush
installs millions of entries: 8 writers and 47 readers did 10.9k Puts/s
and 0.86M Gets/s before, and do 3.09M Puts/s and 21.6M Gets/s now. With
no writer the 47 readers do 53M Gets/s.

`yogabench ycsb`, 48 threads, 5,000,000 keys, `udb` sizes (127-byte values,
so every Put appends to the VLOG and waits for its fsync):

| Workload | ops/s before | ops/s now |
|---|---|---|
| A: 50% Get, 50% Put | 6.4k | 64k to 91k |
| B: 95% Get, 5% Put | 50k | 370k to 400k |
| C: Get | 837k | 815k to 841k |
| D: 95% Get, 5% Put, latest keys | 326k | 3.1M to 3.4M |
| E: 95% scan in a View, 5% Put | 16k | 58k to 61k |
| F: 50% Get, 50% Merge | 6.4k | 41k to 45k |

The ranges are over three or four runs.

A, B and F are bounded by the VLOG fsync, which concurrent Puts now share.
F shares less: a Merge fsyncs while it holds its key's `shardMu`, so Merges
of one sub-table do not share. E is bounded by the alternation of section
9: each Put drains the open view group.

### Where the code is more conservative than the design

- Batch commit and WriteTx take the maintenance lock, so they hold
  everyone out, and wait for a chunk of a background flush. Section 5 once
  listed Batch commit with ordered Find. Maintenance operations that work
  on FlexSpace directly (`lockMaint`) install the rest of the frozen
  memtable themselves, with everyone held out.
- With auto-vacuum configured, and during a snapshot or a restore, Put,
  Delete and Merge take the maintenance lock too. The auto-vacuum trigger
  is evaluated, and the lock handed to the vacuum, by an exclusive holder.
- A full active memtable is flushed inline under the maintenance lock. The
  design has the writer wait for the flusher instead.
- A chunk of the flush is made of groups: the memtable entries of one
  interval of the lower layer, at most 256 of them (`flushGroupMax`; a
  whole interval of 2,000 keys takes a millisecond or two). The 500
  microsecond budget, and whether a View is waiting, are looked at
  between groups, so a View waits for one group. There is no rotation trigger by size
  yet.

