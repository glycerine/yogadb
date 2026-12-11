# NEW_LOCKING: replacing `topMutRW`

Status: design, formally modelled (section 10 and `formal/README.md`). No
Go code has been changed. This document is the specification the TLA+ and
Lean work in `formal/` is written against.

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
| Flush once started | finishes all its chunks before any View runs |
| `sync.RWMutex` | not used anywhere on these paths |

## 3. State

Three layers, searched top-down. The first layer that has the key wins.

| Layer | Contents | Mutated by |
|---|---|---|
| Active memtable | 64 sub-tables, key assigned by hash | Put, Delete, Batch, Merge |
| Frozen memtable | at most one; a former active memtable | nobody (immutable from rotation until dropped) |
| Lower | FlexSpace: sparse index, anchors, cached pages, FlexTree, key bloom | flush install, maintenance |

Each memtable has a generation number and its own MEMWAL file
(`FLEXDB.MEMWAL.<generation>`).

## 4. Locks

Ranks give the only permitted acquisition order: a goroutine may acquire a
lock only if its rank is higher than every lock it already holds. There is
one exception, the view group's exit (rule L5).

| Rank | Lock | Type | Guards |
|---|---|---|---|
| 0 | `viewTurn` | `sync.Mutex` | the turnstile. A View passes through it. Anyone else on a slow path holds it until they have the lock they are waiting for, which keeps new Views out. |
| 1 | `viewMu` | `sync.Mutex` | `viewCount`, the number of open Views. |
| 2 | `flushMu` | `sync.Mutex` | the right to change the frozen and lower layers. Held for a whole flush, by an open view group, and by maintenance. |
| 3 | `writeMu` | `sync.Mutex` | the right to stop all writers. Held by an open view group, by rotation, by ordered Find, `Len` and Batch, and by maintenance. A Put does not take it. |
| 4 | `wsweepGate` | `sync.Mutex` | held for the duration of a write-stripe sweep. |
| 5 | `wstripes[W]` | padded `sync.Mutex` array | **write stripes.** A writer locks any one for the length of its Put. A sweep locks all of them, in index order, and so waits for every in-flight Put. |
| 6 | `sweepGate` | `sync.Mutex` | held for the duration of a read-stripe sweep. |
| 7 | `stripes[S]` | padded `sync.Mutex` array | **read stripes.** A Get locks any one. A sweep locks all of them. |
| 8 | `shardMu[64]` | padded `sync.Mutex` | one sub-table of the active memtable and its counters. |
| 9 | leaf mutexes | `sync.Mutex` | `walMu` (the MEMWAL buffer and the HLC), `vlogMu` (the VLOG write buffer), interval-cache partitions, `pendingMu`. |

`W` and `S` are powers of two, at least 2×GOMAXPROCS.

Three flags, all atomic:

- `wsweepPending`, `sweepPending`: set by a sweeper before it starts
  locking stripes, cleared when it releases them. A goroutine that sees the
  flag waits on the matching gate before choosing a stripe. Not needed for
  safety; without it a sweep can be starved (section 9).
- `flushWaiting`: set by the flusher before it locks `flushMu`, cleared
  when it has it. No View opens or joins a group, and no maintenance
  operation takes `flushMu`, while it is set; one that finds it set just
  after taking `flushMu` releases and retries.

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
- **O1 (per-key order).** A writer holds its key's `shardMu` from its
  MEMWAL append through its memtable insert. The HLC is assigned under
  `walMu`, at the append.

## 5. What each operation takes

| Operation | Locks, in order | Held for |
|---|---|---|
| Put, Delete | one write stripe; then `shardMu[h(key)]`, then `walMu` | the stripe for the Put; the shard for the append and insert |
| Merge | one write stripe, one read stripe, `shardMu[h(key)]`, then `walMu` | the shard for the read, the callback, the append and the insert |
| Get, exact Find | one read stripe, then `shardMu[h(key)]` if that sub-table is non-empty | the Get; the shard only for the table lookup |
| Ordered Find, `Len`, `LenBigSmall`, metrics, Batch commit | `viewTurn`, `writeMu`, write-stripe sweep, one read stripe | the operation |
| View, `BeginView`…`Close` | `viewTurn` (pass through), `viewMu`; the first View in also takes `flushMu`, `writeMu` and a write-stripe sweep on behalf of the group | the group's locks until the last View leaves |
| Rotate (flusher only) | `flushMu`, `writeMu`, write-stripe sweep, read-stripe sweep | the swap; the outgoing MEMWAL is fsynced after the write-stripe sweep |
| Flush install chunk | `flushMu`, read-stripe sweep | one chunk |
| Drop frozen memtable | `flushMu`, read-stripe sweep | the pointer clear |
| Maintenance: `Sync`, `Update`/WriteTx, vacuum, `MergeFrom`, snapshots, `Clear`, `DeleteRange`, `CheckIntegrity`, `Close`, everything before `AllowReads` | `viewTurn`, `flushMu`, `writeMu`, both sweeps | the operation |

What excludes what:

- **Put against Put:** only the shard mutex of a shared sub-table, and
  `walMu` for the length of one append.
- **Put against Get:** only the shard mutex.
- **Put against View, ordered Find, Len, Batch, rotation, maintenance:**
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

1. Fast path: if `wsweepPending` is clear, `TryLock` a write stripe
   (pseudo-random start, a few probes). Slow path otherwise: lock
   `viewTurn`; lock and unlock `wsweepGate`; lock a write stripe; unlock
   `viewTurn`.
2. If the active memtable is at capacity: unlock the stripe, signal the
   flusher, wait until there is room, go to 1 (rule L3). With background
   flush disabled, do a `Sync` instead of waiting.
3. If the value is large, append it to the VLOG under `vlogMu`.
4. Lock `shardMu[h(key)]`.
5. Under `walMu`: assign the HLC and append the record to the active
   MEMWAL buffer.
6. Insert into the sub-table; update its counters (section 8).
7. Unlock the shard. If this Put must be durable, fsync the MEMWAL under
   `walMu`. Unlock the stripe.

A Put reads nothing from the frozen or lower layers. The bloom-filter test
that today decides whether to record a pending key moves to the code that
resolves pending keys, which holds a read stripe.

### Get

1. If `sweepPending`: lock and unlock `sweepGate`.
2. Lock one read stripe (pseudo-random start, probe with `TryLock`, then
   block).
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
   frozen one and install an empty active memtable with a new generation
   and a new MEMWAL file; release both sweeps and `writeMu`; wake writers
   waiting for room.
3. Build the sorted order of the frozen memtable without modifying it.
4. For each chunk (one or more anchor groups, bounded by a time budget):
   prepare it, then sweep the read stripes, install it into the lower
   layer, apply its counter corrections, release the stripes.
5. Flush dirty pages and sync the lower layer.
6. Sweep the read stripes; clear the frozen pointer; release them.
7. Delete the frozen generation's MEMWAL.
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

- **W1.** One MEMWAL file per generation.
- **W2.** Rotation fsyncs the outgoing MEMWAL before the swap. So a frozen
  memtable's MEMWAL is always completely durable.
- **W3.** A generation's MEMWAL is deleted only after a lower-layer sync
  that includes every one of its entries.
- **W4.** Recovery replays MEMWAL files in increasing generation order.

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

Each sub-table of the active memtable keeps its own share of the stored
counter under its `shardMu`.

## 9. Contention and liveness

- A read-stripe sweep waits only for Gets that already hold a stripe. A
  write-stripe sweep waits only for Puts already in flight. New arrivals
  stand aside while the sweep's flag is set.
- Gets stall for one chunk install at a time.
- Puts stall for a rotation (one write-stripe sweep, one MEMWAL fsync, one
  read-stripe sweep), for an open view group, for an ordered Find, `Len`
  or Batch, and for maintenance. They do not stall for the flush.
- A blocked Put holds `viewTurn`, so no new View joins the open group; the
  group drains and the Put proceeds. Views queued at the turnstile enter
  together when it is released. Views and Puts therefore alternate in
  phases, and neither starves the other.
- A Get on a sub-table waits while a Put or Merge on the same sub-table
  holds its `shardMu`. For a Merge that includes a lower-layer read.
- A View waits for at most one whole flush, and holds only `viewMu` while
  it waits for `flushMu`, so Puts continue.
- The flusher waits only for the view group or maintenance operation that
  was already admitted when it set `flushWaiting`.
- Every writer appends under one `walMu`. That, and the single flusher
  (about 1.3 million distinct keys per second on one core), are the
  remaining ceilings on write throughput.

## 10. Formal models

See `formal/README.md` for how to run them and for the results.

| File | Covers |
|---|---|
| `formal/tla/RWLock.tla`, `StripedLock.tla` | a stripe array refines a reader-writer lock; a sweep completes under weak fairness with its flag, and can starve without it |
| `formal/tla/NewLocking.tla` | the protocol of sections 5–8 with interleaved concurrent writers, getters, a view group, an ordered Find, the flusher, maintenance and a crash |
| `formal/lean/NewLocking/LockOrder.lean` | L1 with the L5 exception implies no deadlocked set of goroutines; every row of section 5 obeys L1 |
| `formal/lean/NewLocking/Striped.lean` | a sweep excludes stripe holders, for any number of stripes |
| `formal/lean/NewLocking/Layers.lean` | rotation, install and drop never change what readers see; the two-step Get is correct |
| `formal/lean/NewLocking/Order.lean` | O1: per-key agreement between MEMWAL order and insert order is enough |
| `formal/lean/NewLocking/Counters.lean` | C1–C4 give the exact count, for any weight |
| `formal/lean/NewLocking/Recovery.lean` | W1–W4 give prefix-consistent recovery |

## 11. API contract changes

- A View opened inside another View on the same goroutine can deadlock
  (when a writer is waiting, as with `sync.RWMutex` today).
- `db.Get` inside a View no longer risks deadlock. `db.Put` inside a View
  still deadlocks.
- Ordered `Find`, `Len`, metrics and Batch commits stop the writers and
  wait for an open view group.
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
- Group commit for fsynced Puts. A durable Put fsyncs under `walMu`, so
  durable Puts still serialize at the fsync.
- A parallel flush.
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
