# MVCC: writers never block readers

Status: steps 1 to 4 and 6 built on branch `mvcc`, step 5 in part
(section 8.1, "As built so far"); steps 7 and 8 not begun. This
document is the specification that `formal/lean/NewLocking/MVCC.lean` and
`formal/tla/MVCC.tla` are written against (section 12). It replaces the
reader side of NEW_LOCKING.md; the writer side mostly stays.

## 1. Goal

**Writers never block readers.** A reader is a Get, an exact or ordered
Find, a View (`ReadOnlyTx`), an iterator, `Len`. A writer is a Put, Delete,
Merge, Batch commit, WriteTx (`Update`), the rotation of the memtable, and
the flush.

Precisely, a reader:

- takes no lock that a writer, the rotator or the flusher ever holds, and
  never waits for a condition one of them controls;
- touches only two kinds of mutex: leaf mutexes whose every critical
  section is a bounded amount of in-memory work with no I/O and no nested
  lock (listed in section 6), and the maintenance gate, which only the
  exclusive maintenance operations of section 4.8 close.

`readers_never_wait` (Lean) proves the first point for the protocol: from
every state, whatever every other thread is doing, each reader has a next
step that changes only its own state, and every lookup has an answer.

The opposite direction is allowed and documented: a long-running reader
can delay the flush of the memtables frozen after it started (section 4.6),
and if memory then runs out, writers wait (section 9).

All locking is `sync.Mutex` and `sync/atomic`. No `sync.RWMutex`.

## 2. What changes

The current design (NEW_LOCKING.md) gives a View a frozen world by stopping
everything else: it holds `flushMu`, `writeMu` and every write stripe for
its whole length. A Get holds a read stripe, and the flush sweeps the read
stripes for every chunk it installs. MVCC replaces stopping the world with
a snapshot.

| | Now | MVCC |
|---|---|---|
| What a reader sees | the state while it holds its locks | the state at its snapshot HLC `S` |
| Get | read stripe, then `shardMu` | registration counter, `S`, published version; no lock |
| View, iterator | `flushMu`, `writeMu`, write-stripe sweep, for its whole length | the same as a Get, for its whole length |
| A Put during a View | waits for the View | runs |
| The flush during a View | waits for the View | runs; only the install of a memtable frozen after the View started waits (grace period) |
| The flush against Gets | each chunk sweeps the read stripes | publishes each interval atomically; readers never wait |
| Memtable entries | one per key, overwritten in place | a version chain per key, appended to; nothing overwritten |
| Batch commit, WriteTx | the maintenance lock: everyone waits | writers only; readers see the batch all at once or not at all |

Removed: `viewTurn` and rule T1, `viewMu`, `viewCount` and rule L5, the read
stripes, `sweepGate`, `sweepPending`, `gateWaiters` and rule R1, and the
flusher's yield and pause machinery (`flushWaiting`, `flushAwaited`,
`flushAdmits`, `flushWake`): nothing that waits for the flusher is a reader
any more.

This list is the target design, not the code as built. All of it is
still in `locks.go` and still in use (status in section 13): Views pass
`viewTurn` and count themselves under `viewMu` to take and release
`viewGate`; a Get takes a read stripe for an interval moved since its
last publish, and the stripe also carries the reader counters of 3.4;
the flusher and maintenance still sweep the read stripes; and Sync,
WriteTx and maintenance still take `flushMu` from the flusher through
`flushWaiting`, `flushAwaited`, `flushAdmits` and `flushWake`. (The
wormhole memtable, and with it the pre-MVCC View path that stopped the
writers, `viewStopsWriters`, and rule T1 for writers, is gone.) The
removal waits on step 7 (the maintenance gate), which
needs Tier 2 (step 8, 8.1 part 3).

Kept, now for writers only: `writeMu`, the write stripes with `wsweepGate`
and `wsweepPending`, `shardMu[64]`, `flushMu` (flusher against
maintenance), and the leaf mutexes.

New: per-writer HLC reservations and the visibility watermark (section
3.1), the published version (3.3), reader registration with epoch counters
(3.4), and the maintenance gate (4.8).

## 3. State

### 3.1 The visibility watermark

Every write already carries an HLC, and a Batch's entries share one. Writers
take HLCs in one order and finish applying them in another, so a reader
cannot take "the current HLC" as its snapshot: a write below it might still
be half applied. It takes `visible` instead:

- `pend[i]`, one atomic slot per write stripe (`W` of them): 0, or the
  reservation of the writer holding stripe `i`.
- `visible`, an atomic: every write with HLC at or below it is completely
  applied (**VisibleComplete**).

A writer reserves before it takes its HLC: `pend[i] = hlc.Load()`, then
`h = hlc.Next()`. So the reservation is below `h`, and a reservation made
after some HLC `h` was taken is at or above `h`.

**Raising the watermark: the targeted commit wait.** A writer that has
applied its write at `h` and cleared its own reservation reads each slot
once. For each slot it finds holding a reservation `p < h`, it waits until
that slot changes. Then it raises `visible` to `h` (CAS-max). That is
sound:

- a writer with an HLC at or below `h` reserved before `h` was taken, so
  the read of its slot found its reservation, below `h`, unless it had
  already finished;
- a slot that held `p < h` and has changed was cleared, or holds a
  reservation made after `h` was taken (so at or above `h`), and either way
  the writer of `p` is done.

So when the wait ends, every write at or below `h` is applied. The wait
reads only the slots of the writers it waits for, each written by one
writer, and nothing that every writer writes. A writer whose HLC another
writer's raise has already covered stops early. `ScanOK` in the Lean proof
is the precise form of the argument.

A stripe's slot is reused by successive writers. Comparing the slot's value,
not its writer, is what makes that safe: the next writer's reservation is
at or above `h`, so it never equals the `p` being waited on.

(The first version computed `min(clock, every reservation)` in each
writer, and every writer then contended on one publish flag and rescanned
every slot. That was about a third of a Put's CPU. The targeted wait is 4
to 9% faster, as measured with `TestLockingConvoyTable`.)

### 3.2 The multi-version memtable

The key-stable memtable keeps its slots (one per key, in arrival order, so
the ordered index `ord` is unchanged), and each slot gets a version chain:

- `versions []version` per sub-table, append only. A version is the KV
  plus the index of the version it replaced.
- `head[slot]`, an atomic index: the key's newest version.
- The sub-table's arrays are reached through one `atomic.Pointer`. When
  they grow, the writer copies them, publishes the new pointer, and the old
  arrays stay valid for readers still using them (Go's GC frees them).

A write appends a version and then stores `head` (publication). A reader
loads `head` and walks back to the first version at or below `S`. Versions
are never modified once published, so the walk is safe with no lock. Rule
O1 (NEW_LOCKING.md: one key's writers hold its `shardMu` from taking the
HLC to inserting) keeps each chain in HLC order, so the first version at
or below `S` is the newest one.

The ordered index (`ord`) is built by readers, as now, but published as an
immutable array through an atomic pointer instead of being sorted in
place. Two readers that both find it stale both build; the second build is
discarded (`ordMu` becomes a reader-reader leaf: one builds, the other
uses the old index plus its own merge of the new keys, never waiting).

**Dropping versions: the floor.** Keeping every version until the memtable
is flushed made Puts on an overwrite-heavy workload (the convoy table) 40%
slower: the memtable filled and rotated far sooner. Almost none of those
versions can ever be read. The rule:

- The **floor** `F` is at or below the watermark and at or below the
  snapshot of every reader holding one. Every snapshot taken from then on
  is too, since a snapshot is the watermark when taken, and the watermark
  only rises.
- A version `v` of a key may be dropped from its memtable when a newer
  version `v'` of that key in the same memtable, still kept, has
  `v'.hlc <= F`. Every snapshot is at or above `v'`, so every reader stops
  at `v'` or an even newer version, and none can want `v`.

So an overwrite keeps one old version per key, not all of them, as long
as no reader is old. (`vDrop` in the Lean model; `newest_kept` proves that
the version a reader's chain walk stops at is never dropped.)

**Moving the floor: grace periods.** Readers' snapshots are not recorded
one by one. The epoch counters (3.4) give the floor instead:

1. A grace period records `cand = visible` and flips the epoch, in that
   order.
2. A reader that registers in the new epoch takes its snapshot after
   seeing the flip, so its snapshot is at or above `cand`.
3. When the old parity's counters drain, every reader holding a snapshot
   registered in the new epoch. Then `floor = max(floor, cand)`.

The flush's grace period (4.7) does this. So does a **reclaim grace
period**: the same flip and drain with no install after it. Writers move
it on, and never wait for it (`mvccState.advanceGrace`):

- A writer that keeps a version because the floor is below it sets
  `lagging`.
- A writer that sees `lagging` as it finishes (at the end of `endWrite`,
  or of a sweep of the writers, for Batch commits) tries to take
  `graceBusy`, an atomic flag, and goes on its way if it can't.
- Holding it, it ends the grace period under way if one pass reads every
  counter of the old parity as zero (raising the floor), and then, if the
  floor is still below the watermark, starts the next: read the
  watermark into `fcand`, then flip the epoch.

So the floor trails the writers by about one write each, and no thread
waits for a reader. Grace periods run one at a time, under `graceBusy`,
which readers never touch. In step 3 the flusher still holds Gets out
with the read stripes rather than with a grace period; when it gets one,
it takes `graceBusy` too. A reader that keeps its
snapshot for a long time holds the floor back, and so keeps versions in
memory. That is MVCC's usual cost of a long reader, and nothing else waits
for it. (`floor_ok`, `cand_cur`, `fRStart` .. `fRDone` in the Lean model.)

**What dropping means for lock-free readers.** Section 3.2's chain walk
reads versions with no lock. A dropped version's storage must therefore not
be overwritten while a reader might be on it. A writer unlinks a dropped
version (the newer version's `prev` skips it) and puts its storage on a
free list, which is reused only after a grace period (section 7).

**Status of the code.** Step 2 put the versions in place: `kvs[slot]`
holds the newest, and `olds` holds the replaced ones as a chain (`prevOf`,
`ksOld.prev`). The writers order themselves on `keyMu`, and `ks.mu` is
held only for the in-memory change. Step 2 used the watermark itself as
the floor, which was correct only because Gets read the newest version.

Step 3 (first part, done): a Get takes the fast path of section 4.4, and
otherwise registers (its counter is on its read stripe, which it holds
alone), takes `S = visible`, and reads the newest version at or below `S`
in each memtable (`memGetAt`), still under `ks.mu`. The floor is `mvccState.floor`, moved by the reclaim grace period
above. `setHV` looks up to four versions down the chain for one at or
below the floor and drops every version older than it; the dropped
entries go on `oldFree` and are reused at once, which is safe while
readers hold `ks.mu`. Views, iterators and exact Find still read the
newest version under their old locks, which dropping never affects.

The watermark is not a floor for a reader with a snapshot, and dropping
alone (before any reuse) gives such a reader a wrong answer.
`TestGetReadsAtItsSnapshot` and `TestGetsRacingOverwritesNeverGoBack`
fail this way with the watermark as the floor:

1. A Get takes `S = visible`. Key `k` has versions `v < S < v'`, and `v'`
   is still being applied, so `visible` has not reached it.
2. `v'` is applied and the watermark passes it.
3. The next overwrite of `k` drops `v`, since `v'` is now at or below the
   floor.
4. The Get reaches `k` and walks its chain for the newest version at or
   below `S`: `v` is gone, and it returns an older version or none.

So the floor must come from grace periods over registered readers
(above), and readers must register before any of them reads at a
snapshot without `ks.mu`. That is why step 3 (registration, grace periods,
the floor) comes before step 4 (lock-free memtable reads) in section 13.
Step 4 also replaces the in-place reuse with unlink and deferred reuse.

### 3.3 The published version

`cur`, an `atomic.Pointer[dbVersion]`:

    dbVersion { active *memtable; frozen []*memtable (oldest first); }

Rotation and the drop of a flushed memtable each publish a new
`dbVersion`; nothing else changes it. A reader loads it once, after it has
taken `S`, and searches active, then frozen newest first, then the lower
layer.

### 3.4 Reader registration

Readers count themselves in `rcnt[2][P]`: two parities, and `P` padded
shards (`P` = a power of two at least GOMAXPROCS), so that readers do not
share a cache line. `epoch` is an atomic counter, advanced only by the
flusher.

### 3.5 The lower layer

The lower layer (FlexSpace, the sparse index, the interval cache) stays
single-version. What changes is how an install becomes visible:

- An interval-cache entry's contents (`kvs`, `count`) become an immutable
  `intervalView`, reached through an `atomic.Pointer` in the entry. An
  install builds a new view and publishes it; a reader keeps the view it
  loaded. The append-in-place optimisation stays: it writes past the old
  view's `count`, which no reader of the old view reads.
- The sparse index, the FlexTree and FlexSpace's block map are changed and
  read under `lowerMu`, a leaf mutex held for one interval's worth of
  in-memory work (Tier 1), and later replaced by copy-on-write roots so
  that readers take no mutex there at all (Tier 2, section 8).
- Physical bytes (FlexSpace blocks, the log buffer, VLOG files) are never
  reused while a reader might read them: see section 7.

## 4. Protocols

### 4.1 Put, Delete

1. If the value is large: append it to the VLOG and wait for its fsync, as
   now. Holds no lock a reader takes.
2. Take a write stripe `i` (as now: fast path `TryLock`; slow path waits at
   `wsweepGate`). No turnstile.
3. If the active memtable is full: release the stripe, wait for room
   (section 9), go to 2.
4. Lock `shardMu[h(key)]`.
5. **Reserve, then take the HLC:** `pend[i] = hlc.Load()`; `h = hlc.Next()`.
6. Append the MEMWAL record (as now).
7. Append the version; publish `head`.
8. Unlock the shard. **Clear the reservation** (`pend[i] = 0`). Release
   the stripe.
9. **Commit wait** (section 3.1): unless `visible >= h` already, read each
   `pend[j]` once, and wait (spin, then yield) for each one found below `h`
   to change, stopping early if `visible` reaches `h`.
10. **Publish:** CAS-max `visible` up to `h`. Return.

Steps 9 and 10 are what make a write that has returned visible to every
reader that starts afterwards (**read-after-return**). They wait for
writers only: the ones that reserved below `h` and are still applying.

### 4.2 Batch commit

As a Put, with every key of the batch under one HLC: lock the shard
mutexes of its keys in sub-table index order, reserve once, append every
version, publish every head, clear the reservation once. A reader whose `S`
is at or above the batch's HLC sees all of it; any other reader sees none
of it (this follows from snapshot reads, since every key in the batch has
the same HLC). A batch over more than a quarter of the sub-tables takes
`writeMu` and stops the writers instead of locking shards one at a time.
Readers are not involved either way.

### 4.3 Merge, WriteTx

**Merge** holds its key's `shardMu` from its read to its write, as now.
That excludes other writers of the key only. It reads the newest applied
version (not `S`), then writes as a Put from step 5.

**WriteTx** (`Update`, `BeginUpdate`) holds `flushMu` and stops the
writers for its whole length; readers continue throughout. It is one writer
in the sense of the model: a long `applying` phase over many keys.

1. **Begin.** Flush as the flusher does, writers running. Then take
   `flushMu`, stop the writers, and flush what came in meanwhile (rotate,
   grace period, install), so the active memtable is empty. Reserve on
   stripe 0's slot. If `viewGate` is held at the time, the transaction
   does not wait for a grace period, which may be waiting for the
   caller's own View: it rotates and leaves the frozen memtable to be
   installed after it. `viewGate` is held by an open View, and also by a
   maintenance operation or the flusher inside `Lock`, waiting for the
   `flushMu` that the transaction has. So a transaction may run over
   three layers: its active memtable, a frozen one, FlexSpace.
2. **Body.** Its writes go into the active memtable under the sub-table
   locks, each with its own HLC, all above the watermark, which nothing
   raises while the writers are stopped and the flusher is out. Its reads
   are at `hlcLatest`, so it reads its own writes. The lower layer does not
   change under it (`flushMu`). The memtable may grow past its cap: a flush
   would make part of the transaction durable on its own. DeleteRange and
   Clear tombstone key by key (the reinitializing fast path needs the
   database to itself). A key's newest version decides whether it gets a
   tombstone: the one in the active memtable, else the one in the frozen
   memtable, else the one in FlexSpace (`tombstoneMemRange`).
3. **Commit.** Append the COMMIT record, fsync the MEMWAL, clear the
   reservation; resuming the writers raises the watermark to the clock, so
   every reader that starts after Commit returns sees all of it.
4. **Rollback** (`wAbort` in the Lean model, proved by `inv_wAbort`). The
   active memtable holds only the transaction's versions, none of them seen
   by any reader, floor or install. A new empty memtable takes over the
   MEMWAL file (restarted, as before MVCC) and replaces it under a read
   sweep. The old one becomes the spare, reused only after a grace period
   that began after this (`reuse_safe`), so a View that loaded it keeps
   reading it intact.

States that need the database to itself (snapshots, auto-vacuum, a
database before AllowReads) keep the exclusive path.
Optimistic or serializable snapshot transactions are possible later; they
are not needed to keep writers from blocking readers.

### 4.4 Get, exact Find

1. **Register:** `e = epoch.Load()`; `rcnt[e&1][p].Add(1)` (p: the
   goroutine's shard); if `epoch.Load() != e`, undo and go to 1. If the
   maintenance flag is set, undo and wait at the gate (4.8), then go to 1.
2. **Snapshot:** `S = visible.Load()`.
3. **Version:** `V = cur.Load()`.
4. Look the key up in `V.active`, then `V.frozen` newest first, then the
   lower layer. In each memtable: the newest version at or below `S`.
5. **Unregister:** `rcnt[e&1][p].Add(-1)`.

The order of 1, 2, 3 is part of the design. Each seeded bug in section 12
that gets one of them wrong is caught.

**The fast path.** Most Gets need no snapshot. A Get first reads the key's
newest version, as before MVCC: the newest version in the newest memtable
that has the key, or the lower layer's entry if none has it. If that
version is at or below `c`, a watermark some reader read earlier, the Get
returns it, and does not register, read `visible` or walk a chain. Only a
key written in the last moments, newer than `c`, takes steps 1 to 5.

Why it is right (`fast_newest`, `visible_mono` in the Lean model): the
watermark never goes down, so `c <= visible`. The newest version `h` is
then at or below `visible`, and every write of the key at or below
`visible` is in a memtable or installed below them (`VisibleComplete`),
so `h` is what the key held at `visible`: what a Get taking its snapshot
at that moment would return. A key in no memtable: everything it held at
`visible` was installed, and the lower layer has the newest of it. The
fast path reads no old version, so no floor need cover it, and it needs no
registration.

The cache: `c` lives on the read stripe's cache line (`readStripe.vis`),
next to its mutex and the reader counters, and a Get that reads `visible`
stores it there. Before it, every Get loaded `visible`, which every Put
writes, and that line went back and forth between the writers and every
reader: with one writer and 47 readers, Puts fell by a third.

The proof takes the fast path's reads as one step. In the code that is
the read stripe's doing: a Get holds one from start to end, and rotations,
installs and drops of memtables hold all of them, so only the active
memtable can change during a Get, and it is read once, under its
sub-table's mutex. Step 5, which takes the read stripes away, must prove
the fast path again with its reads as separate steps.

### 4.5 View, iterators, ordered Find, Len

A View registers, takes `S` and `V` (steps 1 to 3 above), runs its
callback reading everything at `S` through `V`, and unregisters. Gets
inside it use its `S` and `V`. A Put inside a View is now allowed (it used
to deadlock); it is not visible to the View.

An iterator does the same for its lifetime, `NewIter` to `Close`. It merges
the memtables of `V` (multi-version, at `S`) with the lower layer as it is
now, as the merged scan path does today. At an interval boundary it finds
the next interval by key in the current index (under `lowerMu` in Tier 1),
never by a remembered anchor pointer. Section 4.6 is why reading the lower
layer as it is now gives the right answer.

`LenApprox` and `LenApproxBigSmall` read the live-key counters with no
lock and without the pending corrections (C4): an estimate, never below
the true count, exact after a flush. `LenExact` and `LenBigSmallExact`
give the exact count as `Len` did: they stop the writers for it.

### 4.6 Rotation

1. Stop the writers: `writeMu`, write-stripe sweep. Every reservation is
   now clear.
2. Fsync the outgoing MEMWAL (W2), unless nothing was written to it
   since its last fsync.
3. **Publish the watermark:** `visible = max(visible, hlc.Load())`.
4. **Publish the version:** `cur.Store({active: new, frozen: old.frozen +
   old.active})`.
5. Release the writers.

Step 3 must come before step 4 (rule **G1**). Our first draft had them the
other way round, and TLC found the result. A writer at step 9 of 4.1 has
cleared its reservation but not yet published the watermark. The rotator
publishes the new frozen memtable, and the flusher starts on it at once. A
reader then registers after the flusher's epoch flip with a stale `S`, and
reads the lower layer while it is being installed with versions above
`S`.

### 4.7 Flush

For the oldest frozen memtable `F` in `cur`:

1. Lock `flushMu`.
2. **Grace period:** `old = epoch`; `epoch.Store(old + 1)`; then read every
   `rcnt[old&1][p]` one at a time, starting again from the first whenever
   one is non-zero, until a pass reads them all as zero (rule **G2**).
   After this, every registered reader registered after the flip, so its
   snapshot is at or above every version in `F` (G1).
3. **Install**, interval by interval, as now, except that each interval is
   published atomically (3.5) and nothing sweeps the readers.
4. Sync the lower layer; delete `F`'s MEMWAL generation (W3, unchanged).
5. **Drop:** publish `cur` without `F`. Unlock `flushMu`.
6. Reuse `F`'s memory only after another grace period (section 7).

Why the grace period. A reader whose snapshot is below some of `F`'s
versions can find a key in `F` with every version above `S`. It then reads
the lower layer, which must still hold what it held at `S`. Once every
reader's `S` covers all of `F`, a reader always finds `F`'s keys in `F`
first. Installing `F` then changes nothing that reader sees: that is
`view_install` of NEW_LOCKING.md, generalised in `lookup_newest`.

What the grace period waits for: readers that registered before the flip,
and no others. It ends once those finish. A stream of new readers does
not hold it up, because they register in the new parity
(`MVCC_Live_readers`).

### 4.8 Maintenance

Operations that rewrite the lower layer or the VLOG in place, or replace
the database (vacuum, `Clear`, `DeleteRange`, `MergeFrom`, snapshots and
restore, `CheckIntegrity` with repair, `Close`, everything before
`AllowReads`), keep exclusive access:

1. Lock `exclMu`. Set the flag `excl`.
2. Lock `flushMu`; stop the writers.
3. Wait until every `rcnt[*][*]` reads zero, one at a time.
4. Do the operation.
5. Clear `excl`; release everything; unlock `exclMu`.

A reader counts itself and then looks at `excl` (rule **X1**). If it is
set, it uncounts and waits at the gate (`exclMu.Lock(); exclMu.Unlock()`).
Counting first is what makes the drain see it; the other order is a seeded
bug. These are the only operations a reader ever waits for. Vacuum,
`Clear` and `DeleteRange` can later become copy-on-write operations with a
grace period instead.

## 5. Rules

| Rule | Statement | Checked by |
|---|---|---|
| V1 | reserve (`pend = clock`) before taking the HLC | `visible_complete`; `MVCC_Bug_reserve` |
| V2 | clear the reservation only after the last version is published | `hist_done`, `pend_h` |
| V3 | a writer raises the watermark to its own HLC only after every slot it read below its HLC has changed | `ScanOK`, `inv_wPub`; `MVCC_Bug_commitwait` |
| V4 | a write returns only once `visible >= h` | `read_after_return` |
| M1 | versions are appended and never changed | `vis_stable`; `MVCC_Bug_inplace` |
| O1 | one key's writers hold its `shardMu` from HLC to publication (unchanged) | `PerKeyOrder` (TLA), `Order.lean` |
| R1 | a reader registers, re-reads the epoch, then takes `S`, then loads `V` | `passed_e`, `ready_v`; `MVCC_Bug_norecheck`, `MVCC_Bug_versionfirst` |
| G1 | rotation publishes the watermark before the new version | `frozen_vis`; `MVCC_Bug_rotorder` |
| G2 | the flusher flips the epoch and waits for the old parity before installing | `grace_cur`, `grace_all`; `MVCC_Bug_nograce` |
| G3 | frozen memtables are installed oldest first, dropped only when installed | `lower_some`, `gen_order` |
| X1 | a reader counts itself before it looks at the maintenance flag | `MVCC_Bug_maintorder` |

## 6. Locks

Ranks, lowest first, acquired in increasing rank only.

| Rank | Lock | Held by | Guards |
|---|---|---|---|
| 0 | `exclMu` | maintenance | the gate; readers lock and unlock it only when `excl` is set |
| 1 | `flushMu` | the flusher, maintenance | the frozen memtables and the lower layer's writers |
| 2 | `writeMu` | rotation, WriteTx, large Batch, `Len`, MEMWAL buffer write-out, maintenance | the right to stop all writers |
| 3 | `wsweepGate` | a writer-stopper | |
| 4 | `wstripes[W]` | a writer, for its write; a sweep holds all | |
| 5 | `shardMu[64]` | a writer of that sub-table | its slots, chains, and HLC order (O1) |
| 6 | leaves | see below | |

Leaves (no lock taken while holding one): `walMu`, `vlogMu`, the VLOG's
`syncMu`, `pendingMu`, `ordMu` (reader-reader), the interval-cache
partition mutexes (LRU bookkeeping only: a pointer swap or a counter, never
a load from disk), and `lowerMu` (Tier 1 only: one interval's index,
FlexTree and block-map update or lookup, never I/O).

A reader takes only `exclMu` (when maintenance holds it), `ordMu`, a cache
partition, and `lowerMu`. Each holder of each of those holds it for a
bounded in-memory critical section. Tier 2 removes `lowerMu` from readers.

## 7. Reclamation

Go's GC frees what readers might still reference on the heap: old version
arrays, old `dbVersion`s, old interval views, dropped memtables. Some
things are reused rather than freed, and those wait for a grace period
(the same flip-and-drain as 4.7, step 2):

- a dropped memtable's arrays, before they are recycled for the next
  rotation (or don't recycle them);
- a dropped version's entry (section 3.2), before it holds another version;
- FlexSpace blocks freed by its GC, before they are written again;
- the FlexSpace log buffer, before it is reused;
- FlexTree arena slots, before reuse (Tier 2);
- VLOG files after vacuum (maintenance holds readers out, so none);
- the VLOG mapping, which already has its own reference count.

## 8. The lower layer: two tiers

**Tier 1 (first).** `lowerMu` is a leaf held for in-memory index work only.
The flusher writes an interval's bytes (to the log buffer, or to disk
outside the lock), then takes `lowerMu` to update the FlexTree, the sparse
index and the block map, then publishes the interval view. A reader that
misses the cache takes `lowerMu` to turn an anchor into physical extents,
releases it, and reads the bytes. Those cannot be reused until a grace
period passes (section 7). A reader never waits for a load the flusher
started. It loads its own copy instead.

**Tier 2 (if Tier 1's numbers call for it).** Path-copying FlexTree and
sparse index: the flusher copies the nodes on the path it changes (at most
7 nodes of 1 KB), publishes a new root, and retires the old nodes to an
epoch-reclaimed free list. Readers then take no mutex in the lower layer.
The flusher is the only writer of these structures, so the copying needs
no locking among writers.

### 8.1 Step 5 as built: straight to copy-on-write

Tier 1's `lowerMu` would be taken by every Get that misses the memtables,
cache hit or not, since even a hit starts with the sparse index: one mutex
line shared by every reader, the convoy step 4 removed from the memtable.
So step 5 goes to copy-on-write directly, in this order, each part with
the read stripes still in place until the last:

1. **Interval views.** An interval-cache entry's contents (`kvs`,
   `count`, `size`) become an immutable view behind an atomic pointer
   (section 3.5). The flusher builds a new view and publishes it; a
   reader reads the view it loaded. Appending in place past the old
   view's `count` stays.
2. **The sparse index** becomes a persistent tree: immutable anchors and
   nodes, no parent pointers or leaf links for readers (a reader keeps
   its own path). The flusher copies the path it changes, publishes the
   new root, and retires the replaced nodes and anchors. Go's GC frees
   them; nothing is reused, so retiring needs no grace period.
3. **The FlexTree**, in its arena: the same path copying, nodes filled
   from free arena slots, replaced slots retired to limbo with the epoch
   and reused only after a grace period (`Cow.lean`). The arena slices
   and the root are published together, so a reader that loaded them
   walks the arrays it loaded.
4. **Physical bytes.** Freed FlexSpace blocks and the log buffer are
   reused only after a grace period (section 7). An interval rewritten
   in place (`writeDirtyPagesInPlace`) is rewritten only when no reader
   that could read its old bytes from disk is registered; otherwise it
   goes to new space.
5. **No read stripes.** A Get registers, reads the memtables, then the
   lower layer at the roots it loads. The flusher installs a chunk by
   publishing new roots, with no sweep. Maintenance holds readers out at
   the gate (rule X1, step 7) instead of with the stripes.

**As built so far.** (1) Interval views are as above (`publish`; an
append past the view goes in place). A view is two (pointer, length)
slots in the cache entry, not a header object: a publish announces the
slot it fills (`vbeg`), fills it, then makes it current (`vseq`). When the
array changes it announces the next slot before clearing its pointer so
that an idle entry releases its previous array. A reader checks that
no publish began rewriting the slot it read
(`formal/tla/ViewSlots.tla`). (2) The sparse index stays as it was for its writer; the
readers get their own index instead: the anchors by key in a persistent
B+tree (`readerindex.go`), kept up to date as anchors are
inserted (never removed) and published as an `IsoCopy` when each read
sweep ends. Since 9b60e19 the tree is `ridxtree.go`, a copy-on-write
B+tree built for a cold lookup (keys inline, an 8-byte window per key
after the node's common prefix), in place of tidwall/btree (`publishLower`, in `beforeUnsweepR`). A reader finds the
anchor at or below its key (`floor`) and reads its view (`lowerHit`); a
split holds its left view's moved rows (`holdView`) until the index
with the new anchor is published, and a reader that finds a newer index
published after its read reads again. Readers need no loff, psize or
shift: a cached interval is read from its view. (3) Gets take no read
stripe when the key is in a memtable or a cached interval (`getFast`):
the memtables are published together, after the lower layer
(`publishMemSet`; the reader takes them in one step, as `rVer` does),
and maintenance closes a gate (`fastGate`, in `Lock`) and waits for the
fast Gets under way before it sweeps. A Get whose interval is not
cached still takes a stripe and reads FlexSpace under it, unless its
page has a published location (below).

(4) **Pages on disk with no lock** (`lowerMiss`). Rather than make the
FlexTree copy-on-write (part 3), a reader skips it: each anchor carries
`seq`, bumped whenever its interval is rewritten (`storeFce` of a dirty
entry, which also clears `loc`), and `loc`, the page's physical extents
stamped with the `seq` and FlexSpace's `gcGen` (bumped by each GC) they
were computed at. The extents are computed under the writer's lock, at
the end of a sweep (`publishLocs`), for anchors evicted from the cache
or read in place: never for bytes still in the log buffer or in an
unwritten block. A reader checks seq, gcGen and the stamp, preads, and
checks seq and gcGen again; if any changed it falls back to a stripe.
Physical bytes are rewritten only by a rewrite of the interval (seq) or
by GC (gcGen), so a read whose checks hold read the page as it was when
published (`Seq.lean`, `accepted_reads_published`). When the cache has
room the reader declines, so the striped path caches the interval.
A GC makes every location stale at once; the writer's next publish
(`publishLower`, which sees `gcGen` moved) queues every located anchor
with no cache entry and locates it again. Before e8dddc9 nothing did,
and every cold read after a GC took a stripe until its interval was
cached and evicted once more (`TestLocationsAfterGC`).

(5) **A View's iterators** read the lower layer with no stripe
(`iter_lockfree.go`): the cursor finds intervals in the published index
and reads each interval's rows as a slice (a view, or a page read as in
(4)), never written while held, since every change to an interval's rows
is copy-on-write. It keeps an iterator over the published index at its
interval's anchor and steps it to the next interval; if a new index was
published while it read an interval, it seeks again by key, past the
last row it read, in the index published then (a split's shorter left
view read with the older index, which lacks the right anchor, would skip
the right interval's rows: `TestLockFreeScanAcrossSplit`,
`TestLockFreeStepAcrossSplit`). A seek by key for every interval, the
first version, cost unified_bench's prefix scan two thirds of its rate
(7.6M to 2.3M items/s); the step brought it back. Only an interval
neither cached nor located is loaded under a stripe. A full scan against
a flush no longer pauses the flusher (563 pauses to none in one flush);
the flush still waits for a View begun before the rotation (G2).

(6) **Views, Finds and FetchLarge with no stripe.** A View loads its
memtables from the published set in one step after registering, as
`getFast` does (`rVer`), not under a stripe. An ordered `db.Find` runs
in a View. `Find(Exact)`, `GetKV` and `FetchLarge` read as `getFast`
does, in the fast gate (`findExactFast`). So do the writers' two
reads that held a stripe: a large-value Put's VLOG append
(`putValueAhead`, as batch commits already append during sweeps) and
Merge's read of the old value (`sharedMergeOldFast`: the key's lock
for the active memtable, then the published frozen one and the lower
layer as getFast reads them). Iterators outside a View are a WriteTx's,
which holds flushMu, so no sweep runs under them. What still takes a
stripe: an interval neither cached nor located (loaded through the
FlexTree), LAZY_SMALL's pinned result, and `Len`'s count (which stops
the flusher's installs to read the counters). The flusher's sweeps
remain for these; the first is why: it needs part 3, the
copy-on-write FlexTree (Tier 2), to go.
`stripeReads` counts the reads that fell back to a stripe: with an 8MB
cache over 30MB of intervals, 8 readers and a writer forcing a flush
every 100K Puts, 72 of 67.7M Gets did (50 flushes, no FlexSpace GC,
which runs only below 64 free blocks and makes every location stale).
So dropping the sweeps, and step 7's gate for readers, would change
little that readers see now. Again on 2026-12-14, after e8dddc9 and 58b6a4a,
with a 2MB cache over 1.5M keys, 8 readers and a writer syncing every
100K Puts: 0 of about 61M Gets per 20s run fell back, in four runs (one
earlier run had 73 stripe reads, which did not recur and did not come
through `lowerMiss`). What would still take a stripe: an interval
evicted with no writer to publish its location since, a page still in
the write buffer, and the reads named above.

Proofs: `Split.lean`, `split_lookup_newest`: a reader that found nothing
visible in its memtables and reads the lower layer any number of steps
later, with writers, rotations, installs and drops in between, gets the
newest version at or below its snapshot. `Cow.lean`: a reader walking a
copy-on-write tree while the writer fills, publishes, retires and
reclaims never reads a node that is free or refilled (`reads_safe`), and
reads the tree as published when it loaded the root (`reads_published`).
Reclaiming in the epoch the grace period ended, retiring a node still
reachable from the root, or publishing a root with a node not yet
filled, each breaks the proof.

### 8.2 The last stripe: what a cold read needs, two ways to get it

After 8.1, a read takes a stripe only for an interval that is neither
cached nor located: evicted with no publish since, written but still in
the write buffer, or moved by a GC not yet followed by a publish (e8dddc9
re-locates at the next one). Measured, that is almost never (8.1; 0 of
about 244M Gets in four stress runs). To make it never, a reader with no
lock must be able to do, for such an interval, what it does now under a
stripe:

1. find the interval's logical offset: the anchor's `loff` plus the
   shifts on its path in the writer's sparse index, which an insert or a
   delete changes in place;
2. map it to physical extents: the FlexTree, changed in place by every
   install, split, delete and GC;
3. read the bytes, which may be in the write buffer (appended to, and
   reused once written) or in a pending block.

**Option A: copy-on-write all three (8.1 parts 2-4).** The sparse index
becomes persistent with absolute offsets readers can use; the FlexTree
copies the path it changes into free arena slots and publishes a new
root, retiring the old slots to a grace period (`Cow.lean`); the write
buffer and freed blocks are reused only after a grace period. Cost:
the FlexTree's in-place leaf list, free lists, append cursor and CoW
disk persistence (`SlotID`, `Dirty`, `ChildSlotIDs`, pages.go) all have
to learn that a node's in-memory copy moves; every insert copies up to 7
nodes of 1KB; and the reader needs a proof that the offset, tree and
bytes it loaded belong together (a new Lean model: the three published
together, as `rVer` does for the memtables).

**Option B: total locations.** Keep the FlexTree as it is and make 8.1's
locations cover every interval at every publish: (i) the writer computes
a cache entry's location when its page reaches disk and keeps it in the
entry, and eviction publishes it rather than queueing; (ii) an entry
whose page is not yet on disk is not evicted; (iii) GC stamps locations
per block rather than globally, so a GC invalidates only the pages it
moves, and the writer publishes their new places as it writes them; (iv)
the write buffer, once written, is reused only after a grace period, so
a location may name bytes still in memory. `Seq.lean` already proves a
reader's read through a location; what is new is an invariant, every
published uncached anchor has a current location, kept by the writer.
Cost: far less code than A, and no change to the FlexTree or its
persistence.

**Model and check.** `formal/tla/TotalLocs.tla` checks B's invariant
(an anchor not cached has a location good at its seq, naming its
contents on disk) under installs, edits, buffered writes, the buffer
reaching disk, place reuse and eviction, given rules (i) and (ii); each
rule dropped breaks it. `TestTotalLocs` checks the invariant on a
database at rest after reopen, scans, writes, a flush and Gets, and it
holds already: evictions happen in the writer's installs, which publish
the evicted anchors' locations when their sweep ends (`publishLower`),
and a reader's install (`installRead`) never evicts. So what B would
still close is the window inside one sweep, between an eviction and the
sweep's end, and the time a GC's moves wait for that publish.

**Rule (i), built (8727075).** A cache entry a reader installs from a
location keeps it (`eloc`, restamped with the new seq), and eviction
publishes it at once instead of queueing the anchor. A write that may
move a page (`updateAnchorPage`, an insert) first calls `pageWrite`,
which bumps the anchor's seq, so no kept location outlives the move; a
write in place (`Overwrite`) keeps the page where it was, with the
entry's contents, so its location stays good, and eviction takes the
anchor's current `unsorted`. (Readers never see a page mid-write: a page
is written only while its entry is cached, and installing it bumped seq
and cleared `loc`.) `TestEvictionPublishes` checks that evicted entries
are located with no publish in between, after moves and after writes in
place, and that a moved page's old location is never read.
`TotalLocs.tla` models this code (`TotalLocs_code`: only a reader's
install keeps a location, the writer locates the rest later) and checks
that a published location good at its seq always names the anchor's
contents (514,248 states); without the bump on a move it does not
(`TotalLocs_Bug_nobump`). What is
left: entries the writer installs (from FlexSpace, not a location) are
still queued at eviction, and a GC's moves wait for the next publish.
Entries the writer loads, built next: the load reads the page through
the FlexTree anyway, so `ReadLocated` returns the extents it read when
all are on disk (`onDisk`, the test `publishLocs` uses), and the entry
keeps them as its location. A first try that instead had `publishLocs`
stamp every cached entry the writer loaded or moved cost a flush 1.15
allocations per key against 0.19 (it re-queried pages still in the write
buffer at every publish); this one costs none measurable. Left: a page
the writer moves keeps no location until a publish after it reaches
disk, and a GC's moves. Closing the first would mean the entry keeping
the moved page's new extents (known at the write, which appends to the
write buffer) and eviction checking they have reached disk; but
eviction also runs in a reader holding a stripe, and `writePending`
marks a full block written after the readers are let go, so that check
would race unless the pending block's state gets its own
synchronization. Not done: no read has been seen to wait in either
window.

**Recommendation.** B, if any. A's only gain over B is reads of the
FlexTree itself with no lock, which no reader needs once locations are
total. But as measured, neither changes what readers see today; the
case for either is the guarantee, not a number.

## 9. Contention and liveness

- **Readers** never wait (except the maintenance gate). A reader retries
  registration only if the epoch moves between its two reads of it: once
  per flush at most.
- **Writers** wait for: another writer of the same sub-table (`shardMu`); a
  writer-stopper (rotation, WriteTx, large Batch, `Len`); earlier writers
  still applying (commit wait); room in the memtable.
- **Room.** Writers wait only when the active memtable is full and the
  frozen list is at its limit (`MaxFrozen`, default 4). The flusher drains
  the list. It waits only for readers that started before the newest
  rotation it is flushing. A reader can therefore hold writers up only
  through memory: by being older than the oldest frozen memtable when the
  list is full.
- **A Put inside a View** waits for that View if and only if the list is
  full and the flusher is waiting for that View: a deadlock. To make it
  impossible, let the active memtable grow past its target (to a hard cap)
  when the frozen list is full, and fail the Put with `ErrMemoryFull`
  rather than wait at the hard cap. Built in fefd7d5: with a View open (`viewsOpen`: `viewGate` is held), a
  Put or Batch commit that finds the memtable full writes past the target
  and wakes the flusher (`kickFlush`), up to `memtableHardCap`, twice the
  target, where it fails with `ErrMemoryFull`; with no View open, room is
  made as before. Before, room was made under the maintenance lock, which
  waits for every View, so a write inside a View never returned
  (`TestPutInsideViewFullMemtable`). This brings the code to the model,
  whose writers never wait for room. `Update` inside a View still waits:
  a WriteTx first flushes the memtable, which waits for the Views open
  before it (as on master, where it waits on the View's read lock).
- **The flush** waits for `flushMu` (maintenance only) and for its grace
  period. It never waits for a reader that started after the flip.

TLC checks under weak fairness, with readers that loop for ever: every
write returns, every read finishes, every frozen memtable is eventually
installed and dropped, and maintenance finishes (section 12).

## 10. Costs

- **Get:** two atomic adds on a padded counter, two loads of `epoch`, one
  of `visible`, one of `cur`, and a chain walk. That replaces a stripe
  `TryLock` and `Unlock` plus a `shardMu` lock and unlock. Expected about
  the same, and no reader-writer cache-line sharing.
- **Put:** a reservation store and clear on the writer's own stripe slot,
  one read of each of the `W` slots, a wait for the writers still applying
  below it, and one CAS. Measured (convoy table, 8 writers): Puts 3.2M/s
  against 4.2M/s before MVCC. The profile puts most of the remaining cost in
  the wait itself, that is, in writers below still applying; the CAS is
  about 5%. A count of reservations held, letting the last writer to clear
  publish without a scan, was tried and was slower: the count is one more
  line every writer writes, and under load it rarely reaches zero.

  After step 3c (convoy table, means of 3 to 5 runs of 2s, against
  master): one writer 2.22M/s against 2.87M/s, 8 writers 2.98M/s against
  4.15M/s, 47 writers 3.18M/s against 3.44M/s. With one writer, about
  45ns of the gap was a `time.Now` per Put in `advanceGrace`, now timed by
  the Put's HLC; the rest is the version kept on each overwrite. With 8
  writers, `commitWait` is 29% of the CPU: the scan's loads of slots
  other writers have just written, the CAS on `visible`, and the wait for
  writers below. Three changes were tried and gave nothing: packing the
  slots into 4 cache lines instead of one each; raising `visible` past
  `h`, to the least of the clock and the reservations at or above `h`, so
  that later writers find themselves covered; and one scanner at a time,
  the others spinning on `visible`, which was slower (2.69M/s).

  Per Put with one writer (CPU profiles, convoy row 1,0; mvcc 2.18M/s,
  master 2.93M/s, so about 460ns against 340ns): `setHV` 170ns against
  `setH` 84ns, of which about 50ns is keeping the old version (a build
  that keeps none runs 2.45M/s); the lookup `findSlotByString` +25ns;
  `endWrite` +26ns (the reservation clear and the floor check);
  `commitWait` 24ns, its scan of the W slots with nobody to wait for;
  `beginWrite` and `lockWrite` +20ns; the memtable's `spinLock` and
  `raise` +16ns. Merging `hashes`, `nextSameHash` and `prevOf` into one
  16-byte slot record, so that the chain head sits on a line the lookup
  has already fetched, changed nothing measurable: the stall attributed
  to the `prevOf` store is the 80-byte `olds` write before it.

  Readers and writers pick their stripe by the P they run on
  (`procHint`), not at random: a random stripe's line was last written
  by another core, and taking it cost a Get about 100ns, on master too.
  Gets, 8 readers: 30.2M/s against master's 21.1M/s; with 8 writers too,
  25.0M/s against 15.0M/s.

  End to end, `yogabench ycsb`, 16 threads, 1M keys, zipf, udb values
  (127 bytes, so in the VLOG), single runs, Mops, mvcc against master:

  | | fill | A | B | C | D | E | F |
  |---|---|---|---|---|---|---|---|
  | `-omit-wal-sync` | 1.33 / 1.45 | 1.00 / 0.96 | 1.29 / 1.25 | 1.59 / 1.57 | 2.09 / 2.11 | 0.114 / 0.097 | 0.73 / 0.65 |
  | VLOG fsync per write | 0.86 / 0.87 | 0.0192 / 0.0199 | 0.179 / 0.171 | 1.61 / 1.59 | 0.214 / 0.205 | 0.119 / 0.104 | 0.0148 / 0.0142 |

  Single runs move by 5 to 10% (fill by more: 1.74 / 1.45 in another
  run), so within that the two are even on writes and mvcc is ahead on
  reads and scans. Before `getVisH` (a Get of a hot key registering
  inside its first lookup) A ran 7% behind with `-omit-wal-sync`.

  With the fsync, three things had made mvcc slower than master (A
  0.0118, F 0.0106). `putValueAhead` held a read stripe through its VLOG
  fsync, and so did a Merge, which reads the old value under a read
  stripe. The flush's sweep waited for those stripes, and every Get
  queued behind the announced sweep waited with it. Now the fsync holds
  no read stripe. Finally, with stripes picked by P, the goroutines that
  took over the Ps of writers blocked in an fsync got those writers'
  held stripes as hints, missed all their probes, and queued on the
  turnstile; a second round of probes at random stripes comes first.
- **Memory:** versions until the memtable is flushed; old intervals until
  readers let go of them.
- **Long readers:** memory, as above. Nothing else.

## 11. API and behaviour changes

- A View and an iterator are snapshots: they do not see writes made after
  they started, including their own goroutine's Puts.
- `Put` inside a View is allowed (section 9 for the one case it can wait).
- Batch commit and WriteTx no longer stop readers.
- A WriteTx's Commit makes it durable by syncing the MEMWAL; it no longer
  flushes the memtable (the next transaction's begin does). Inside a WriteTx
  that runs with readers going on, `Clear(true)` and a DeleteRange over
  every key tombstone each key and report `allGone` false, rather than
  reinitialize the database.
- `Sync` flushes as the flusher does, with readers going on between its
  install chunks: it waits for the rotation of the memtable it started
  with and that memtable's install, and for no later one. It names the
  memtables it started with (the active and the frozen one, each by its
  identity and its `clearGen`), returns when neither is active or frozen
  any more, however that came about, and takes `flushMu` counted among
  the waiters (`lockFlushAhead`), so that a flusher waiting out a View
  before the install of a later memtable lets it through. It still goes
  ahead of the waiters, as that flusher does: as a waiter only it gave
  way to every WriteTx begin, and against four goroutines in a loop of
  Updates took 32ms on average where it had taken 10ms
  (`TestSyncNotPassedByLaterLockFlush`). Before, it took "nothing frozen" for
  "mine is installed", and with its own writes in FlexSpace waited for a
  View that only a later memtable's install waited for
  (`TestSyncDoesNotWaitForLaterRotation`; found by `ViewGate.tla`,
  `SyncReturnsWhenDone`). FlexSpace's fsyncs at the end of an
  install run outside the read sweep (`FlexSpace.syncIO`), which only
  covers `truncateTrailingBlocks`. A state that needs the database to
  itself (as for a WriteTx, and with `PiggybackGC_on_SyncOrFlush`) keeps
  the exclusive Sync. After a rotating Sync the MEMWAL file in use is the
  one retired by the rotation before; it is written over in place.
- The end of a flush no longer holds the read sweep for long. Before,
  with a 500,000-key memtable flushed over a million keys, a Get waited
  up to 199ms. Three holds made that up: the first install chunk sorted
  the frozen memtable; then every dirty interval page was encoded and
  written in one hold; and the pages that grew were moved in one hold.
  Now the sort (`ensureOrdered`) and the in-place page writes
  (`writeDirtyPagesInPlace`) run with readers going. A dirty page's
  cache entry is never evicted, so no reader reads its bytes on disk.
  The rest of `flushDirtyPages` (tag clears, moving the pages that grew)
  runs in 500us chunks (`flushDirtyPagesFrom`). The worst Get is now
  2.4ms (zz_bigflush_test.go).
- A FlexSpace block (4 MB) that fills up during an install chunk is no
  longer written to disk with the readers stopped (about 1.1ms). It
  becomes the pending block (`blockManager.pend`), and readers still
  read it from memory. The flusher writes it once it lets the readers
  go, before it can give up `flushMu`. A second full block, GC, a sync
  and every other caller of `nextBlock` write it first, and its place on
  disk is not handed out again until it is written. The worst Get during
  the 500,000-key flush is now 0.75 to 1.1ms; p999 is one chunk, 520us.
  When an install fills FlexSpace's in-memory redo log (8 MB), the sync
  this calls for (fsyncs, and a FlexTree checkpoint once the log file
  reaches 2 GB) was run inside the chunk too. It held the readers for
  up to 319ms. It is now put off the same way (`syncLogFull`,
  `finishDeferred`); the log buffer has eight times that room. This is
  the first part of Tier 1 (section 8): the flusher does no I/O with the
  readers stopped, apart from GC. With the Go GC off, the worst Get
  during a 2,000,000-key flush is 1.2 to 1.5ms (the chunks run past
  their 500us budget by up to that); with it on, 3ms.
- With auto-vacuum on (`AutoVacuumPct > 0`), Puts, Deletes, Merges, Batch
  commits and Sync take the shared paths too; they used to take the
  database to themselves, so every write stopped every reader (Get p99
  with a writer running: 444us, now 15us). They check the trigger with
  two atomic loads (`maybeKickAutoVacuum`); when it may fire, one
  goroutine checks it fully with the writers stopped, and only if it
  holds takes the exclusive lock for the vacuum. A WriteTx keeps the
  exclusive path with auto-vacuum on, so that its Commit can hand the
  lock straight to the vacuum.
- `Len` and `LenBigSmall` are now `LenApprox` and `LenApproxBigSmall`,
  estimates read with no lock (never below the true count, exact after
  a flush), so they never wait for a writer. The exact count is
  `LenExact` and `LenBigSmallExact`, which stop the writers as `Len`
  did: inside a View, `LenExact` waits for a WriteTx in progress.
- `Close` waits for registered readers; a leaked iterator makes it wait
  for ever (as `sync.WaitGroup` would). Use `CloseWithTimeout` if needed.

## 12. Formal verification

Two tools, as for NEW_LOCKING.md:

- **Lean 4** (`formal/lean/NewLocking/MVCC.lean`, core Lean, no Mathlib, no
  `sorry`) proves safety for **any number** of writers, readers, keys,
  counter shards, generations and steps. It does not depend on a state-space
  bound.
- **TLA+/TLC** (`formal/tla/MVCC.tla`) checks liveness under fairness on
  small instances, finds bugs quickly, and checks, through seeded bugs,
  that each rule in section 5 is needed.

### 12.1 What the Lean proof covers

The state machine has 36 steps:

- **Writers:** start, reserve-and-HLC, apply one key, finish, read a slot
  with nothing to wait for, read a slot to wait for, see that slot change,
  stop early (watermark already past), raise the watermark, return.
- **Readers:** load the epoch, count, re-check pass or fail, snapshot, load
  the version, look up one key, unregister.
- **Rotator:** stop the writers, wait, publish the watermark, swap, release.
- **Flusher:** start, flip (recording the floor candidate), read one
  counter shard as zero, restart the scan, end the grace period (raising
  the floor), install one key, finish installing, drop.
- **Reclaim grace period:** flip (recording the candidate), read one shard
  as zero, restart, end (raising the floor).
- **Any writer:** drop a version below the floor.

`Inv` is a 27-part inductive invariant. `inv_init` and `inv_step` show
that it holds initially and that every one of the 36 steps keeps it. The
parts for version dropping: `gone_ok` (every dropped version has a newer,
kept version in the same memtable at or below the floor), `floor_ok` (the
floor is at or below the watermark and every snapshot held), and
`cand_vis`/`cand_cur` (the candidate recorded at the flip is at or below
the watermark and the snapshot of every reader registered since).
`reach_inv` then gives it in every reachable state.

| Theorem | Statement |
|---|---|
| `snapshot_reads` | every lookup a reader has made returned the write of its key with the greatest HLC at or below the reader's snapshot, among all writes that have taken an HLC, finished or not; so a batch is seen whole or not at all |
| `lookup_newest` | from the invariant, a lookup (memtables newest first, then the lower layer as it is now) returns exactly that |
| `read_after_return` | a snapshot includes every write that returned before it was taken |
| `visible_complete` | no write at or below `visible` is still being applied |
| `vis_stable` | while a reader holds its snapshot, no version at or below it appears in any memtable |
| `newest_kept` | ...and the newest version at or below it in each memtable is never dropped; with `vis_stable`, a chain walk may take many steps and still find the same version |
| `fast_newest` | the fast path's result (the newest version, at or below a cached watermark `c <= visible`, or the lower layer's entry for a key in no memtable) is what the key held at `visible` |
| `visible_mono` | the watermark never goes down, so a cached watermark is at or below it |
| `scan_complete`, `scan_sound` | a key has a value at a reader's snapshot exactly when it is a candidate for a scan: it has a version at or below the snapshot in a loaded memtable, or the lower layer has it |
| `cand_stable` | a candidate stays one through every step while the reader holds its snapshot, installs included, so a scan finds it whenever it gets there |
| `reuse_safe` | a dropped memtable is in no ready reader's loaded version once a grace period begun after its drop has ended, so its memory may then be reused (`Inv2`: readers past their check registered no earlier than the last grace period's end; a ready reader holding a dropped generation registered no later than its drop) |
| `inv_wAbort` | a writer still applying, with no other writer applying (a WriteTx holds every write stripe), may take back every version at its HLC: no snapshot, lookup, floor witness or install can have used them, being above the watermark (`pend_h`) and in the active memtable (`pend_newer`); `vis_stable` and `newest_kept` cover the step too |
| `readers_never_wait` | from every state, each reader has a step that changes only its own state |
| `lookup_exists` | every lookup has an answer |

`snapshot_reads` depends only on the standard axioms (`propext`,
`Classical.choice`, `Quot.sound`); `readers_never_wait` on `propext` only.
`lake build` checks the proof in about 2 seconds.

Abstractions in the Lean model: a reader counter shard is read as "no
reader counted there" (the counter's value is the number of readers
counted, each changing it by one for itself). Lookups take the newest
version at or below `S` by HLC rather than walking a chain, which is the
same thing under O1. O1 itself is in `PerKeyOrder` (TLA) and in
`Order.lean`.

The chain walk itself, for step 4 (lock-free memtable reads), is in
`Chain.lean`. It models one slot's versions as records of an arena, newest
first. Writers push a version into a free record and make it the head. A
writer unlinks a record that follows one at or below the floor; the
unlinked record goes to limbo, tagged with the epoch. A record in limbo
is freed for reuse only after a grace period that ended after that
epoch. Readers register, take `S`, load the head and walk back one record
per step, with no lock, while all of that goes on. For any number of
readers and any interleaving:

| Theorem | Statement |
|---|---|
| `reads_safe` | a walking reader's record is not free, and has the generation it had when the reader got to it: no record is refilled while a reader may read it |
| `result_newest` | a reader that finishes returns the newest version at or below `S` of every version ever pushed, or none if there is none |

Removing the floor condition from the unlink, or freeing a record in the
epoch the last grace period ended at, breaks the proof.

### 12.2 TLC results

`cd formal/tla; ./run_mvcc.sh`. Safety configs use symmetry; liveness
configs cannot.

| Config | Instance | Distinct states | Result |
|---|---|---|---|
| `MVCC_Commit` | 2 writers, 1 reader, 3 writes (Puts and Batches), no rotation | 2,446,978 | pass |
| `MVCC_Grace` | 1 writer, 1 reader, 3 writes, 2 rotations | 15,063,699 | pass |
| `MVCC_Live` | 2 writers, 1 looping reader, 2 writes, 2 rotations | 1,506,143 | pass: `WritesReturn`, `ReadsFinish`, `FlushDrains` |
| `MVCC_Live_readers` | 1 writer, 2 looping readers, 2 rotations | see README | liveness |
| `MVCC_Live_maint` | 1 writer, 1 looping reader, 1 maintenance | 35,770 | pass, including `WritesReturn` and `MaintDone` |

Liveness properties: `WritesReturn`, `ReadsFinish`, `FlushDrains` (every
frozen memtable is eventually dropped), `MaintDone`.

The TLA+ model does not model version dropping or reclaim grace periods:
its memtables keep every version. Their safety is proved in Lean only
(`gone_ok`, `floor_ok`, `newest_kept`). They add no waiting: a writer
drops a version or doesn't, and a reclaim grace period waits only on
readers' counters, as the flush's does, so the liveness argument is the
flush's.

### 12.3 Seeded bugs

Each switch turns one rule off. Every one is caught.

| Config | Rule off | TLC reports |
|---|---|---|
| `MVCC_Bug_reserve` | V1 | `VisibleComplete`: the watermark passes a write still being applied |
| `MVCC_Bug_commitwait` | V3 | `VisibleComplete`: a writer raises the watermark to its HLC without waiting, past a write below it still being applied |
| `MVCC_Bug_inplace` | M1 | `SnapshotReads`: a reader loses the version its snapshot needs |
| `MVCC_Bug_versionfirst` | R1, order of `S` and `V` | `SnapshotReads`: a write in a memtable the reader never loaded |
| `MVCC_Bug_norecheck` | R1, the epoch re-check | `SnapshotReads`, after two rotations: a reader counted in the wrong parity is not waited for |
| `MVCC_Bug_rotorder` | G1 | `SnapshotReads`: the bug of section 4.6 |
| `MVCC_Bug_nograce` | G2 | `SnapshotReads`: an old reader reads an install above its snapshot |
| `MVCC_Bug_maintorder` | X1 | `SnapshotReads`: a reader reads in the middle of a rewrite |

### 12.4 Not covered

- Crash recovery. The MEMWAL protocol is unchanged, and the
  NEW_LOCKING.md models (W1 to W4) still apply. (VacuumKV's: section
  12.5.)
- Go memory-model questions inside one component: the race detector checks
  those.
- The inside of an interval install, of `lowerMu`'s critical sections, and
  of maintenance operations.
- The live-key counters (C1 to C4). `Len` keeps stopping the writers.
- Merge: writer against writer, unchanged by MVCC. (WriteTx: section
  12.5.)
- How long anything takes.

### 12.5 The lock protocol as built

The models above are of the design of sections 2 to 5. The code kept the
view group and its turnstile (step 3c) and added to them: `flushAwaited`
and the flusher's yield, `viewsOpen`, the WriteTx and the Sync that run
with readers going on. A run of bugs came out of those parts, which
nothing modelled. `formal/tla/ViewGate.tla` now does, from `locks.go`,
`doFlush`, `beginSharedTx` and `syncShared`, function by function; and
`TxRange.tla`, `RollbackRead.tla`, `KsLookup.tla` and `VacuumCrash.tla`
model four other places a bug was found in (a WriteTx's range delete over
a frozen memtable; a read against a Rollback; the lock-free lookup against
a writer adding records; VacuumKV against a crash). In Lean,
`RangeDelete.lean` proves the range delete for any number of keys and
`LockOrder3c.lean` the lock order with `viewGate`, and which lock guards
the lower layer's working copy.

`cd formal/tla; ./run_step3c.sh` runs 56 configs: 20 of the code as it
is, which pass (the largest: `ViewGate`, 2 Views, a writer, a WriteTx, the
flusher and a Sync, 60,818,060 states); 32 with a bug put back, each
caught; 4 that state a known limit, and fail as stated.
`formal/README.md`, "The lock protocol as built", has the properties, the
tables and what the models leave out.

Two changes to the code came from it. `SyncReturnsWhenDone` failed: with
its own memtable installed by someone else, a Sync waited for a View that
only a later memtable's install waited for (08e7850). And a liveness
counterexample, a stream of callers of `lockFlush` that holds a waiter off
`flushMu` for ever, led to measuring how long a waiter waits; that showed
what the first fix cost a Sync under a loop of Updates (10ms to 32ms), and
Sync now goes ahead of the waiters while counted among them (e06650c).

The known limits:

- `viewsOpen()` says yes while maintenance holds `viewGate` with no View
  open (`ViewGate_Known_maintprobe`).
- A WriteTx that needs the exclusive lock, begun inside a View, waits for
  that View (`ViewGate_Known_txexclusive`). Since SESSIONS.md, an Update
  inside a View of its own session returns `ErrNestedTx`, and one that a
  View waits for on another goroutine is a user error (SESSIONS.md 8).
- A View opened inside a View, and waited for there, never opened if a
  maintenance operation asked for the database in between: it waited for
  the outer View and held the turnstile, which kept the inner one out
  (D-9, `ViewGate_Bug_nestturn_live`). Since SESSIONS.md 4.4 a session's
  nested Views rejoin the view group past the turnstile (`rejoinView`,
  `ViewGate_Live_nested`), at any depth. The cost: a goroutine that always
  opens its next View before it closes its last keeps maintenance out, as
  one View left open does (`FairAll` in ViewGate.tla assumes it does not).
- Whoever takes `flushMu` ahead of the waiters, in a stream that never
  lets up, holds a waiter off for ever: an Update inside a View by Syncs
  and ticks in turn (`ViewGate_Known_storm_live`), a maintenance operation
  by ticks that each land between two instructions of `Lock`
  (`ViewGate_Known_tickstorm_live`). With a bound on how many start, the
  waiter gets in. The tick is 5 seconds apart; against four goroutines in
  a loop of Updates a VacuumKV waited 42ms at most.

## 13. Implementation plan

Each step keeps the full test suite and the race detector green, and is
measured against the previous one with: the convoy table
(`TestLockingConvoyTable`), YCSB A, B, E and F (`yogabench ycsb`), full
scan against flush (`zz_fullscan_test.go`, made permanent), and Get p99
latency while a flush installs.

1. **Watermark and commit wait.** `pend[]`, `visible`, steps 5 and 8 to 10
   of 4.1. Readers keep today's locks and also check `visible`. Tests: a
   torture test with N writers and batches, asserting every reader sees
   whole batches and every returned write.
2. **Multi-version memtable** (done). Version chains (`olds`, `prevOf`),
   versions dropped below the floor, the key lock split from `ks.mu`.
   Gets still take `ks.mu` and read the newest version.
3. **Reader registration and the floor**, in three parts.

   **3a (done).** Gets: the fast path, else register and read at `S`
   (4.4). The floor from reclaim grace periods (3.2). Tests:
   `mvcc_snapshot_test.go`.

   **3b (done). Views stop stopping the writers.** A View registers (on a read
   stripe's counter, picked at random, without its mutex), takes `S`, and
   reads every memtable at `S` while writers go on. It still holds
   `flushMu`, shared by the view group, so no rotation, install or drop
   runs under it: the memtable set and the lower layer are fixed for its
   lifetime. Ordered Find does the same for one search, under a read
   stripe instead of `flushMu`. What changes:

   - *Keys readable while writers run.* A key lives only in
     `kvs[slot].Key`, which an overwrite rewrites. Each entry of the
     ordered index (`memOrdEnt`) carries its key, copied under the
     sub-table's `ks.mu` when the entry is made.
   - *An immutable ordered index.* An array of entries, once published in
     `ord`, is never written inside the published length again: the
     builder (still one at a time, under `ordMu`) appends past the end
     when the new keys all sort after the old, and merges into a new array
     otherwise. `ensureOrdered` returns the slice, and a cursor keeps the
     one it started with. (Step 4 publishes it through an atomic pointer
     and drops `ordMu`.)
   - *No lost keys.* A writer adding a key sets `ordDirty`. The builder
     clears `ordDirty` *before* it reads the sub-tables, so a key added
     during a build leaves it set, and the next reader builds again.
   - *Reading at `S`.* Memtable cursors and seeks skip keys with no
     version at or below `S`, and read each key's version at `S` under its
     `ks.mu` (copied out). A key the memtables skip is then read from the
     lower layer, as `Lookup` reads it.
     A cursor at a snapshot reads ahead a window of up to 512 index
     entries, grouped by sub-table, one `ks.mu` per sub-table per window:
     a key read at `S` does not change later (`cand_stable`), so this is
     what reading each in turn gives. (A mutex a key cost a scan 2-3x.)
     At `hlcLatest`, a WriteTx's iterator, it reads one key at a time.
   - *Iterators.* A read-only iterator stops watching the HLC to detect
     change: what it can see at `S` does not change (`vis_stable`,
     `newest_kept`, `cand_stable`), and in 3b the lower layer is fixed. A
     WriteTx iterator, which sees its own writes, keeps the check.

   Why a scan is right (`scan_complete`, `scan_sound`, `cand_stable` in
   the Lean model): the keys a scan finds (those with a version at or
   below `S` in a loaded memtable, and the lower layer's) are exactly the
   keys with a value at `S`, each read as a lookup at `S` reads it, and a
   key found once stays found while the scan holds `S`. The ordered index
   a cursor uses covers every key with a version at or below `S`, because
   it is taken after `S`, and every write at or below `S` was applied, its
   slot allocated, before `S` was taken (`visible_complete`).

   Not yet: a Put inside a View can wait for room in the memtable, which
   needs `flushMu`, which the View holds. So, until 3c, no Put inside a
   View. `Len` and the counters stop the writers for the count (as the
   flusher does). A Batch commit still takes the exclusive lock, which
   includes `flushMu` and the read stripes, so it waits for open Views and
   Finds; the ordered index's in-place appends on that path rely on it.
   The wormhole memtable keeps one version of a key, so with it a View and
   an ordered Find still stop the writers (`viewStopsWriters`). (Since
   removed, with the wormhole memtable.)

   Tests (`mvcc_view_test.go`), red first: a Put returns while a View is
   open, and the View does not see it; a scan under concurrent writers
   (new keys, overwrites, deletes, Batches) is the same twice in one
   View, has every Batch whole or not at all, and has every write that
   returned before the View began; an ordered Find under a writer returns
   the right key, and what a reader sees by Find and then Get never goes
   back. Mutations caught: a View reading the newest version, and an
   ordered Find reading the newest version.

   Acceptance (4 writers doing Puts, 2 goroutines scanning 200K keys in
   Views, back to back): Puts go from 0.01M/s at 3a to 1.45M/s (1.75M/s
   with no scans); the scans from 11M to 10M rows/s. Scans with no
   writers are as before (20-39M rows/s), except while the flusher works
   off a backlog: a View waits for `flushMu` (3c).

   **3c (done). Views stop holding `flushMu`.** A View no longer keeps the
   flusher out: rotations, installs and drops run while it is open. What
   it reads, and why that stays right:

   - *The view gate.* The view group's lock becomes `viewGate`, a mutex
     of its own (the first View in takes it, the last one out lets it
     go, as with `flushMu` now). Maintenance and everything else that
     takes the exclusive lock takes `viewGate` first (rank 0, where
     `exclMu` is in section 6), so it still has the database to itself.
     The flusher never takes it, and no longer yields to Views. This is
     in place of the maintenance flag and counter drain of 4.8 (X1): it
     keeps the exclusion a lock. (The exception is a flush in a state
     that keeps the exclusive path, section 4.3: the flusher then is a
     maintenance operation, and takes the exclusive lock. As first
     built it did so on every tick that found the memtable empty too.
     The exclusive lock waits for the open Views, holding the turnstile,
     so with nothing to flush one open View kept every new View and
     Batch commit waiting until it closed. Now such a tick takes no
     exclusive lock: `flushExclusiveIdle`,
     `TestIdleFlusherLeavesViewsAlone`.) Step 3c also left rule T1 in
     the writers' slow path and in `stopWriters`: a Put that waited for
     a write stripe, and a Batch commit, ordered Find or `LenExact` that
     waited for `writeMu`, held the turnstile while it waited, which 4.1
     says it does not. What they wait for under MVCC is another writer
     or a WriteTx, never a View, so the turnstile did nothing for them
     and kept every new View out until that WriteTx ended. Now they take
     it only where the view group stops the writers (the wormhole
     memtable): `holdsTurnWaiting`, `TestViewOpensWhileWritersWait`.
     With the wormhole memtable removed, they never take it.
     Both are in `formal/tla/ViewGate.tla`.
   - *The flusher's grace period* (4.7, G2). After a rotation, before it
     installs the frozen memtable, the flusher flips the epoch and waits
     until the old parity's counters all read zero (`fFlip`, `fScan`,
     `fWaitDone`). Writers' reclaim grace periods (`advanceGrace`) share
     the epoch: `graceBusy` makes them one at a time, as `fl` does in the
     model, and the flusher first ends one in progress. The flusher's
     grace period moves the floor up as a reclaim one does.
   - *A View's memtables.* A View registers, takes `S`, then loads `V`,
     the active and frozen memtables, under a read stripe (R1: `rVer`).
     Its Gets and iterators read the memtables of `V` at `S` and the
     lower layer as it is now. That is `Lookup` with the loaded version,
     and `lk_ok`/`lookup_newest` hold in every reachable state, through
     installs and drops: so a lookup, or a scan's step, gives what the
     key held at `S` whenever it is made (`cand_stable` for a scan).
   - *`V`'s memtables stay intact.* A dropped memtable is now reused (as
     the next active one) only after a grace period whose flip followed
     its drop; otherwise the rotation allocates a new one and the GC
     takes the old. Proved: `reuse_safe` (no ready reader has a dropped
     generation in its version once a grace period begun after the drop
     has ended).
   - *The lower layer, one operation at a time.* An iterator, or a Get in
     a View, reads the lower layer under a read stripe held for that
     operation only, so an install (which sweeps the read stripes) never
     runs under it and never waits for it between operations. Each
     change to the lower layer bumps `lowerGen`, under the sweep. An
     iterator operation that finds it moved re-seeks the lower-layer
     cursor from its current key, by key (4.5), and drops its prefetch.
   - *What an iterator keeps between operations* is its own, or does not
     change: its memtable cursors (ordered index slices, never written
     inside their length; `V`'s memtables, intact), and the prefetch
     spans, slices of interval-cache entries it has pinned (`refcnt`).
     An install changes a pinned entry copy-on-write: a new `kvs` array,
     never the one an iterator may hold. Serving a row from a span, the
     hot path, takes no lock; it loads `lowerGen` to know whether to
     re-seek. Reading an entry's fields (`kvs`, `count`) and moving to the
     next interval take the read stripe.

   Not changed: a Batch commit, WriteTx, Merge's exclusive path, an inline
   flush at a full (1 GB) memtable, and maintenance take the exclusive
   lock, so they wait for open Views (as in 3b), and one of them inside a
   View deadlocks (as before MVCC). Puts and Deletes inside a View are
   allowed. A View opened before a rotation holds up that memtable's
   install until it ends (its snapshot may be below the memtable's
   versions); writers go on until the active memtable is full.

   In order, each with its tests: (i) the flusher's grace period and the
   reuse rule, with the Views still holding `flushMu`; (ii) Views load and
   keep `V`; (iii) copy-on-write of pinned entries, `lowerGen`, iterator
   operations under a read stripe, re-seek; (iv) `viewGate` in place of
   `flushMu`. Tests: a scan running through rotations and installs gives
   its snapshot; a Put inside a View; a View opened during a flush starts
   at once. Acceptance: YCSB E; a scan running through a flush; View
   start latency while the flusher works off a backlog.
4. **Lock-free memtable reads.** Atomic heads and chain links, sub-table
   arrays published through an atomic pointer, immutable `ord`. Dropped
   versions are unlinked, and their entries reused only after a grace
   period (section 7). Gets stop taking `ks.mu`. Tests: Gets racing
   overwrites and slot growth under the race detector.
   (Get done; proved in `Chain.lean`.) A sub-table keeps its versions in
   an arena of records that never move: a KV array, 64 bytes a record,
   so one cache line, and beside it `prev`, `trimF` and `pinfo`. A write
   fills a new record and makes it the head with one atomic store; the
   old head stays where it was. The index is open addressing, and holds
   each slot's head in its entry, so a lookup reads the entry and then
   the head's KV, two dependent loads. A bigger index is built whole and
   published; a reader that probed an index replaced since looks again,
   and the head it read is safe to read meanwhile, being current after
   it registered. Every Get registers before it reads. Unlinked records
   wait in limbo, tagged with the epoch, until a grace period has ended
   after it. Every version shares its slot's first key string, so a
   reader's key compare reads bytes nobody writes. Convoy table (Gets/s,
   8 writers and 8 readers): master 15.0M, before 26.4M, now 27.5M.
   A slot finds its head through its index entry, so a write changes
   one index line and its new record. Puts lost about 10% (1 writer:
   2.0M/s, against 2.22M/s) to the record a write now fills.
   unified_bench (2026-12-13, 1M keys, durable): Batch Write alone,
   each from a fresh memtable, mvcc 1.08M/s against master's 946K.
   After Batch Random and a checkpoint, mvcc 0.86-0.94M against
   master's 1.15-1.25M: master's Sync flushes the replayed memtable in
   place under the exclusive lock and clears it, so Batch Write fills a
   memtable whose index and arrays are already grown (no memtable
   allocation at all in its heap profile); mvcc's Sync rotates, keeping
   readers going, and Batch Write fills a fresh memtable (about 400MB
   of index and arena growth, a live heap of 1.1GB against 0.66GB, and
   the GC marking it). So a Sync that leaves the active memtable empty
   and a spare with four times its room rotates once more
   (`swapToSpare`), after the spare's grace period: the spare, its
   arrays, index (which `clear` now keeps, emptied) and ordered index
   kept, becomes the active memtable, and the empty one is dropped. It
   is a rotation, so the rotation and reuse rules cover it. Batch Write
   after a checkpoint: 1.13-1.16M against master's 1.23-1.25M.

   Against master, same day, unified_bench's sequence (2 runs each):
   Batch Write 1.17-1.19M against 1.23-1.24M; Random Read 1.12-1.15M
   against 1.23-1.24M (but 24 goroutines of random Gets in one warm
   process: mvcc 6.8-7.1M, master 6.2-6.6M); Full Scan within noise;
   Prefix Scan 5.9-6.0M against 7.6M (local repro, 100-key scans each
   in its own View: 15M against 18M). The prefix-scan gap is spread
   thin: per scan, the lock-free cursor's seek (+0.18s per 600K), its
   prefetch, one more pointer hop per interval (anchor, entry, view
   header, rows: +0.17s), and resetting a larger Iter (2408 bytes, up
   from 1824, mostly the cursor's btree iterator: +0.15s). Tried and
   measured no better, so reverted: the reader index as a tidwall Map
   (no less-function calls); a seek by floor, with the iterator made
   only on a step; the first view header inside the cache entry, on
   the line with rows and loading.

   Then three that helped. A fresh Iter misses on each line it first
   touches, and Seek's first store (pfSpanCount) sat past the 960-byte
   span array: moved ahead of the cursor, +9% (8b18597). A View's Next
   now serves the next prefetched entry inline, as master's does, +3%
   (bd61bba). The reader index's B-tree went from degree 16 to 64,
   closer to the sparse index's 122 anchors a leaf, +4% (498d5d3). And
   for Gets, the reader fields of a cache entry share one line, with
   the first view header inside the entry, +6% cold (5b2e919).
   unified_bench after these (2 runs each, master in brackets): Batch
   Random 0.93-0.95M (1.03-1.05M), Batch Write 1.12-1.23M (1.22-1.25M),
   Random Read 1.18M (1.20-1.21M), Full Scan 3.43-3.49M (3.18-3.62M),
   Prefix Scan 6.42-6.52M (7.38-7.48M).

   Batch Random's gap is the multi-version memtable's memory, not its
   code: in a local repro (1M random keys, batches of 8000) the commit
   path is the same code as master's and takes the same CPU, but the
   memtable allocates 284MB (slots 119MB, version records 80MB, index
   rebuilds 85MB) against master's 218MB, and the process faults in
   200K pages against 139K (RSS 685MB against 503MB): 0.2s more system
   time. That is the version record cost noted in step 4.
   Keeping each slot's key in its slot, not in a slice of its own that
   doubled and copied, took RSS to 607MB (d2d53e2): Batch Random
   0.95-0.96M against master's 1.01-1.03M.

   Prefix scan, after zeroing an Iter's memtable cursors only after a
   merged seek (and allocating the gather cursor on first use, which
   brings Iter to 2048 bytes; fa4f331): the local repro is 16.6-17.3M
   items/s against master's 17.7-18.6M, interleaved, from 15-20%
   behind to about 5%. What is left is spread thin: the btree
   iterator's seek and its 128-byte allocation (tidwall's Iter returns
   by value with its stack pointing into itself), the step to the next
   interval through lfRows, and a cold line per interval entry. A
   reader index of degree 128 measured 2% better than 64, for twice the
   flusher's copying per anchor inserted; not taken.

   Sizing the memtable index at 2n entries, not 4n, cut the Batch
   Random repro's live heap by 33MB and RSS to 575MB, about 2.5% faster
   (c6b77f2; memtable Get and Set unchanged). Making the sub-table's
   key-ordered list lazy (only tests read it) measured no better and
   is not taken.

   unified_bench's Prefix Scan measures 200 queries, about 3ms, in a
   fresh process, and there mvcc stays 20-30% behind (6.3-6.6M against
   8.3-9.1M): per query, BeginView, NewIter and Seek take 6-8us against
   4.3-4.6us, and the 100 Nexts 6.6-7.1us against 5.7-5.8us
   (-treedb-iter-debug). The same database, the same keys and Views,
   the same config, run by a test binary that opens it in a fresh
   process does not show it: 200 or 2000 queries, after a Sync or a
   full scan or neither, come out within noise of master or about 5%
   behind (16.7M against 17.5M over eight alternating runs), with no
   stripe fallbacks and nothing blocking. Part of the cause: with
   -isolate-db-processes the whole sequence still runs in one process
   (one GC trace), so prefix_scan ran with mvcc's live heap at
   1.0-1.13GB against master's 0.57-0.66GB. Most of that difference
   was rows arrays pinned by view headers: an entry's first header
   lived in the entry, and the rest came eight to a block, so every
   array replaced (a split's right side, an insert that reallocated)
   stayed live for the entry's life. A block now holds headers of one
   array (8f127cf, TestPublishDropsOldRows): the Batch Random repro's
   live heap went from 572MB to 508MB (master 468MB), the benchmark's
   live heap at the read tests to 620-730MB, and its prefix scan from
   6.4-6.6M to 6.9-7.6M (master 7.8-8.8M). Random Read itself
   allocates 70MB in all; the GC cycles around it are the untimed
   checkpoint flush before it.

   The rest of the prefix-scan gap was cold misses. unified_bench's
   prefix_scan is 200 queries, each a fresh View, iterator and Seek on
   a random key, so it measures a cold seek. Three changes:
   - 419831b: an interval's view is two (pointer, length) slots in the
     cache entry, not a header object (ViewSlots.tla checks the
     protocol; TestViewNeverTorn catches the mutant).
   - 15a8e68: a View keeps its memtables and first iterator in the
     transaction, three allocations instead of five.
   - 9b60e19: the reader index is ridxtree.go, a copy-on-write B+tree
     with keys inline and an 8-byte window per key after the node's
     common prefix. A cold floor lookup went from 5.9us to 2.5us
     (master's sparse index: 4.1us); a cold seek is 6.5us against
     master's 7.1us.
   unified_bench, three runs each, after these: Random Read 1.43-1.47M
   against master's 1.20-1.29M, Prefix Scan 7.4-8.7M against 7.1-8.5M,
   Full Scan and Batch Write level, Batch Random 0.95-0.97M against
   1.01-1.03M.

   Batch Random then:
   - 6d78d68: a batch committed with readers running locked a
     memtable shard once a put; its puts now go by shard, the lock
     taken once per run of 32 (a reader waits for 32 puts at most).
   - b2d1efb, bd8f90b: the old state a batch looks up for each large
     value's key (for the live counts) is used only if the put
     replaces nothing in the active memtable. The lookups now run after
     the one-step insert, only for such keys, below the active
     memtable; master looks every key up in the active memtable first,
     a hash probe and a miss each. (Looking up below the active
     memtable before the insert, b2d1efb alone, loaded intervals of
     keys already in the active memtable into the cache for nothing:
     the later prefix scan iterated 15% slower.)
   unified_bench, three runs each, at bd8f90b: Batch Random
   1.01-1.03M against 1.02-1.04M, Random Read 1.33-1.49M against
   1.20-1.23M, Prefix Scan 8.5-8.7M against 7.1-8.5M, Batch Write
   1.16-1.20M against 1.17-1.24M, Full Scan 3.19-3.60M against
   3.46-3.74M (both noisy).
   Tried and dropped: presizing the memtable index (zeroing a big one
   per memtable costs more than the rebuilds), rebuilding it from the
   old index in order (no gain), touching index entries ahead in a
   batch (3ms of 150).
   Those runs all checkpointed between tests, so scans read FlexSpace.
   Without checkpoints (unified_bench's default sequence), the keys stay
   in the memtables and a scan reads memtable rows: there prefix scan was
   2.35M items/s against master's 6.1M. Bisected over git worktrees, it
   fell at 50efd06 (versions in an arena; 5.2M to 3.3M) and 44d365c
   (heads in the index only; to 2.4M): a row cost slot, index entry and
   head version, three dependent misses, where master's costs one.
   - 8bc40a9: each slot keeps a copy of its head (2.35M to 3.2M).
   - 1ad3dbb: a View's memtable cursor reads with no lock, as a Get
     does, rather than per-window under the sub-table mutex (3.6M).
   - f020f24: each ordered entry records its slot's head and its
     sub-table's count of head changes; while the count is unchanged
     the cursor goes to the head directly, one miss (5.2M). The sort
     keeps a 32-byte key type (a 40-byte one cost full scan 10%).
   - 6514a1c: a version keeps its write's own key string, not the
     first version's, so keys rewritten in order are laid out in order
     (5.5M).
   - ae193f4: the cursor copies each row once (about 3%).
   Without checkpoints, three pairs at 6514a1c: Prefix Scan 5.4-5.6M
   against 6.17-6.26M, Full Scan 0.82-0.84M against 0.73M, Random Read
   1.80-1.86M against 1.89-2.13M, Batch Random and Batch Write at
   parity.
   - 58b6a4a: random read's gap was not the memtable: 905K of its 1M
     Gets were of keys in no memtable, with the lower layer one empty
     interval whose cache entry never published its (empty) view, so
     each fell back to the stripe and read the memtables twice. The
     empty view is published now.
   At 58b6a4a, three pairs without checkpoints: Random Read 2.32-2.77M
   against 1.93-2.14M, Prefix Scan 5.73-5.83M against 5.84-6.21M, Full
   Scan 0.83-0.86M against 0.69-0.72M, Batch Random and Batch Write at
   parity; with checkpoints (two pairs) Random Read 1.39-1.48M against
   1.23M, Prefix Scan 7.4-8.5M against 7.4-7.6M, Full Scan 3.37-3.53M
   against 3.59-3.82M.
   - 8727075 (evicted intervals located at once), with checkpoints,
     three rounds interleaved with master, 58b6a4a, e8dddc9 and fefd7d5:
     Random Read 1.39-1.48M against 1.19-1.22M, Full Scan 3.50-3.85M
     against 3.35-3.50M, Prefix Scan 7.88-7.96M against 7.49-8.71M
     (master's own spread; no commit since 58b6a4a moves it). Without
     checkpoints, three pairs: Random Read 2.31-2.57M against
     1.96-1.99M, Full Scan 0.80-0.83M against 0.70-0.73M, Prefix Scan
     5.59-5.90M against 3.79-6.23M, Batch Random and Batch Write at
     parity. A run of two pairs that showed Prefix Scan 7% low with
     checkpoints did not repeat.
   - 568ec0b (loaded intervals keep their location), three pairs each.
     Without checkpoints: Random Read 2.57-2.90M against 1.99-2.17M,
     Full Scan 0.80-0.85M against 0.72-0.73M, Prefix Scan 5.63-5.93M
     against 4.84-6.11M, Batch Random and Batch Write at parity. With
     checkpoints: Random Read 1.37-1.47M against 1.02-1.29M, Full Scan
     3.52-3.66M against 3.40-3.70M, Batch Write at parity, Prefix Scan
     7.16-8.15M against 7.58-8.47M and Batch Random 0.92-1.00M against
     1.00-1.02M, each one low run in master's spread.
   - Batch Random, pooled over every run since 8727075 (it is the first
     test, so checkpoints do not touch it): 4 of 20 of ours under 0.97M
     (0.89-0.97M), none of master's 20 under 1.00M; the rest of ours at
     1.00-1.04M against master's 1.00-1.04M. Its workload (1M random
     keys, batches of 1000, 256-byte values, an fsynced commit each, no
     background flush, all in the 1 GB memtable) run in-process six
     times on each: no commit over 20 ms on either; 431-480K/s against
     442-519K/s synced, 577-651K/s against 558-727K/s not synced (means
     2-4% apart, inside each side's spread); the batch commit is 22% of
     ours's CPU samples against 33% of master's. No stall or cost found.
   - A newer unified_bench (gomap `recent`, b66b508e6) scans 100 keys
     per Prefix Scan query, one iterator each, and showed 2,717 B/op on
     mvcc and 2,716 on master: each iterator whose VLOG read-ahead window
     grew allocated a 256KB buffer. 20a3152 keeps read-ahead buffers on a
     mutex-guarded free list on the value log (up to 32, surviving GC;
     sync.Pool loses them at each GC and under -race): 271KB per
     100-value query became 8.6KB.
5. **Lower layer, Tier 1.** Interval views, `lowerMu`, no read sweeps; the
   read stripes go. Acceptance: full scan against flush. A scan running
   through a flush should no longer delay it or be delayed by it.
6. **Batch commit and WriteTx** move off the maintenance lock (4.2, 4.3)
   (done). A batch or transaction in a state that needs the database to
   itself (section 4.3) keeps the exclusive path. On the way, `Lock()` had
   a lock-order deadlock from step 3c: retrying, it held `viewGate` and
   took the turnstile `viewTurn`, which ranks below it, while another
   caller held the turnstile and waited for `viewGate`. Concurrent
   WriteTx, whose begin can fall back to it, made it show; a retry no
   longer takes the turnstile.
7. **The maintenance gate** replaces `dbLocks.Lock`.
8. **Tier 2**, only if step 5's measurements show `lowerMu` in profiles.

**Status, 2026-12-14.** Steps 1-6 are done; step 5 closes at Tier 1
plus total-enough locations (8.1, 8.2): a read takes a stripe only for
an interval the writer moved, or a GC moved, since its last publish,
and none did in about 244M Gets under stress. Steps 7 and 8 are not
triggered: step 7's gate takes the stripes' place only once no read
needs them, which needs Tier 2 (8.1 part 3), and step 8's condition is
not met (no stripe or lower-layer lock in read profiles; Random Read
runs 20-30% ahead of master, Full Scan ahead or even, writes and Prefix
Scan at parity within master's spread, in both unified_bench
configurations). They stay designed and unbuilt; the windows they would
close are recorded in 8.2. `Update` inside a View's fn, which waited
for that View (as on master), now returns: with a View open, a WriteTx
begins by rotating the active memtable and leaves the frozen one for a
later install instead of flushing (installing waits for the Views open
before the rotation). A WriteTx needs only an empty active memtable
(4.3); the install is the flusher's own step, which the model lets wait.
It still waits in one case: a frozen memtable pending and the active one
not empty, where rotating needs the frozen slot. Closing it means the code's frozen
memtable becoming the model's frozen list (`MaxFrozen` in MVCC.tla,
checked at 2): `memSet`, `memView{a, f}` and the iterators' merge, Get's
memtable walk (`memGetIn`), the pending key counts (`pending_keystate`),
and install with its grace period per frozen memtable, oldest first.
It also needs a MEMWAL file per frozen memtable (there is one
name, `FLEXDB.MEMWAL.FROZEN`) and recovery replaying them oldest first.
Not built: it reworks every read path and crash recovery for one case.
And the list alone would not do: the case arises when the background
flusher rotates while a View is open, and then the flusher waits out the
View in its grace period (`flushGrace`) holding `flushMu`, so `Update`
waits at `lockFlush` before it sees the frozen slot (zz test, goroutine
dump: flushWorker in `waitDrained`, Update in `lockFlush`). That wait
also holds every WriteTx and Sync, from any goroutine, behind the oldest
View for as long as it lives. Closing it needs the flusher to yield
`flushMu` during the grace period, as it already does between install
chunks (`flushAwaited`, `yieldFlush`, FYield in NewLocking.tla), which
needs the grace period to be suspendable (`graceBusy` is held across the
wait) and the second frozen slot; that is a change to the locking
protocol, to be modeled in NewLocking.tla first. Modeled in `GraceYield.tla`
(aa60d9f) and built: the flusher's grace period tries
`graceEndedSince` (polling it then; blocked between tries now, below) and yields `flushMu` to a waiter (`lockFlushWaiter`,
which a WriteTx begun with a View open uses); a WriteTx that must
install a frozen memtable whose grace period has not ended fails with
`ErrMemoryFull` instead of waiting, as a Put at the hard cap does. One
frozen slot suffices; a second without the failure would still hang
(`GraceYield_Bug_twowait`). `TestUpdateWhileViewOpenBehindFlush`.

**The waits block: no sleep, yield or spin (af9afdc).** The grace period,
`commitWait`, the lock waits of locks.go and the interval cache's wait for
a load all polled: `runtime.Gosched`, then `time.Sleep`. A sleep needs the
clock, and under `testing/synctest` the clock moves only when every
goroutine of the bubble is durably blocked; one waiting for a `sync.Mutex`
is not. A caller that held its own mutex across `Sync`, with another
goroutine waiting for that mutex, stopped the clock, and the flusher's
sleep in its grace period never ended (brief, `TestDST_PerDocLinearizable`;
here `TestSyncUnderCallerMutexInBubble`). Now each of these waits is a
`waker` (wake.go): a `sync.Cond`, whose `Wait` is durably blocking, and a
generation counter. The waiter counts itself, takes the generation, checks
its condition with no lock held, and blocks until the generation has
moved; whoever changes the condition stores the change, then moves the
generation and broadcasts, if a waiter is counted. `TestNoPollingInTheDatabase`
scans the production source for `time.Sleep`, `runtime.Gosched` and
empty-bodied loops. Three timers remain, and none is a wait for a
condition: `flusherPause` (the turn a flush leaves the readers between two
chunks), the flusher's ticker, and `graceViewWait`, 2ms, after which a
WriteTx's begin gives up on a View in its way and returns `ErrMemoryFull`
(giving up at once refused 97% of the Updates of a mixed workload; the
View's closing wakes the waiter whatever the clock does).

What wakes a grace period's waiter: a reader whose decrement empties its
counter, if the epoch has moved since it registered (`unregister`), and
always on `register`'s retry; whoever lets `graceBusy` go, if a waiter's
try failed on it meanwhile (`missed`); `awaitFlush`; the timer. Views are
counted by parity (`views`) before they count as readers, so that the
waiter that must not wait long for one can tell. Modeled: `Wake.tla` is
the waker alone, `GraceWake.tla` the grace period's two waiters, the
flusher (`graceWait`) and a WriteTx's begin (`graceWaitReads`); each rule
has a switch, and with it off a waiter sleeps for good (`Returns`,
`WaitersReturn`).

| Config | Instance | Distinct states | Result |
|---|---|---|---|
| `Wake` | 3 waiters, 2 changers, 4 changes | 24,207 | pass |
| `Wake_Bug_token` | a wake that wakes one waiter, not all | 12,879 | `Returns` violated |
| `Wake_Bug_checkfirst` | the condition checked before the generation is taken | 24,778 | `Returns` violated |
| `Wake_Bug_countlate` | the waiter counted after its check | 70,569 | `Returns` violated |
| `Wake_Bug_wakefirst` | the wake before the store | 25,878 | `Returns` violated |
| `GraceYield_Bug_noclosewake` | no wake when the View closes | 9,055 | `FlushCompletes` violated |
| `GraceYield_Bug_noawaitwake` | no wake when an Update starts to wait for `flushMu` | 9,919 | `UpdatesReturn`, `FlushCompletes` violated |
| `GraceWake_flusher` | the flusher, 2 readers (one a View), 2 stripes, an advancing writer | 4,709,636 | pass |
| `GraceWake_reads` | a WriteTx's begin, the same, with the timer | 4,322,121 | pass |
| `GraceWake_reads_atonce` | as `GraceWake_reads`, giving up on a View at once | 1,691,161 | pass |
| `GraceWake_Bug_tryfirst` | the try before the generation is taken | | `WaitersReturn` violated |
| `GraceWake_Bug_noleavewake` | no wake by the reader that empties its counter | | `WaitersReturn` violated |
| `GraceWake_Bug_noretrywake` | no wake on `register`'s retry | | `WaitersReturn` violated |
| `GraceWake_Bug_noreleasewake` | no wake when `graceBusy` is let go | | `WaitersReturn` violated |
| `GraceWake_Bug_nomissrecheck` | `graceBusy` not read again after `missed` is set | | `WaitersReturn` violated |
| `GraceWake_Bug_noawaitwake` | no wake by `awaitFlush` | | `WaitersReturn` violated |
| `GraceWake_Bug_noviewcheck` | the WriteTx's begin does not look for a View | | `WaitersReturn` violated |
| `GraceWake_Bug_viewcountlate` | a View counted in `views` after it counts as a reader | | `WaitersReturn` violated |
| `GraceWake_Bug_notimeoutwake` | the timer sets its flag and wakes no one | | `WaitersReturn` violated |

`GraceWake_free` (every wake source, both waiters free to wait at once)
is proved in Lean rather than checked: `formal/lean/NewLocking/GraceWake.lean`
(`grace_safe`) and `GraceWakeLive.lean` (`waiters_return`), for any number
of readers, Views, stripes, rounds and runs of advanceGrace. The proof's
inductive invariant states the no-lost-wakeup rule outright: every waiter
blocked with its generation open has a wake on its way.

**Fail-stop (b4ec998, c5dcbf2 and the commit after; failstop.go).** A
write to the disk that fails inside the database panics. A flush that
panicked kept `flushMu`, and at times the read stripes and the writers;
so did a WriteTx's begin that installs what is frozen (`beginSharedTx`).
`lockMaint`, and Update, BeginUpdate, DeleteRange and Clear on the
exclusive path, finish the flush under way before their defer of the
unlock is in place, and kept the exclusive lock. A caller that recovered
the panic and called `Close` waited for a lock that no one held (tube's
backend fault matrix, an hour at its first failed block write). Now the
panic stops the database (`failStop`) and lets every lock go before it
goes on; a stopped database writes nothing more: a session's calls return
a `FailStopError`, the flusher does nothing, no auto-vacuum starts from
the defer of the panicking call, and `Close` closes the files without
flushing, so that the directory reopens as after a crash at the failed
write (what was written with no Sync after it and was still in the
MEMWAL's buffer is lost, as in a crash). `TestCloseAfterFlushPanic`,
`TestLockMaintPanicLetsGo`, `TestCloseAfterExclusivePanic`,
`TestExclusiveBeginPanicLetsGo`, `TestSharedTxBeginPanicLetsGo`. A read
that fails (`iterIOErr`) stops nothing: its caller returns it as an
error. Not covered: a panic inside a WriteTx that its caller began with
BeginUpdate (the caller rolls it back), and the snapshot calls, which
turn panics into errors themselves (`snapshotIOError`).

**Newer unified_bench (gomap `recent`, b66b508e6), 20a3152 against
master, 3 rounds a configuration.** Prefix Scan 2.0-2.9M keys/s against
1.0-1.5M (92 B/op against 2,716), Random Read +8-12%, Full Scan even to
+16%, Batch Random at parity; Batch Write 3-8% below master. The newer
bench writes Batch Write's keys disjoint from Batch Random's, so every
key is new, where the older one mostly overwrote. Profiled in-process
(zz test, 4x1M keys, no fsync): the insert costs `setHVLocked` 2.25s
against master's `setH` 1.47s. The difference: the sub-table hash
index's rebuilds as it doubles (0.47s), each key's version record and
its copy (about 0.5s), and the ordered index merged into a new array
each build, which lock-free readers need (0.89GB allocated against
0.32GB). Tried and reverted, no measurable change: reserving index room
for a batch's keys up front, growing a large index 4x instead of 2x,
and buffer reuse (`ensureOrdered`'s scratch is already kept). Left
open: a key's first version stored in its slot, no version record until
a second version, which saves the record's bookkeeping and one key
pointer but not the KV's pointers the GC scans, and changes what
lock-free readers rely on (new proofs first). Its most possible gain,
measured with a throwaway hack that gave every new key one shared dummy
record (no `newVer`, no copy): 1.51M keys/s against 1.46M, about 3% and
inside the noise, against master's 1.62M. Not worth new proofs; not
built. 06118f1 stopped production appending each new key to its
sub-table's `sorted` slice, which only tests read (`testKeepSorted`,
set by `makeTestKeyStable` in a test file): in-process the gap went from
about 9% to 6%. Most of what is left is the first run in a fresh
process, which is what unified_bench measures (`-isolate-db-processes`):
there Batch Write runs about 12-15% below master, and later runs in the
same process near parity. It is fresh memory: about 310K minor page
faults against 217K, peak RSS about 980MB against 775MB, live heap at
the last GC 685MB against 607MB (gctrace). The version record is 80 bytes
a key (a 64-byte KV, its 16-byte ksVer) beside the 32-byte slot; in a
fresh process the dummy-record hack gains 7% (1.44M keys/s against
1.35M, master 1.53M), about half the gap, so the 3% above was the warm
process. Shrinking the record (the KV's Key duplicates the slot's: 16
bytes) is the lever left; every reader that returns a version's KV
would fill the key from its slot. Timed by stage in a fresh process (temporary
timers, reverted): of the first run's 90ms more for 1M keys, the
memtable insert (`putBatchX`) is 33ms; the rest of the commit and
`Batch.Set`, the same code on both branches, are 57ms, slowed by the GC:
the version records add live pointer-holding memory, so marking runs
longer and its write barriers and assist overlap more of the phase.

Reverting is per step: each is a commit, or a few, on `mvcc`.

## 14. Open questions

- The cost of the watermark under many writers: if `visible` becomes a
  hot line, compute it every N microseconds in one goroutine, and make the
  commit wait a park on that goroutine's broadcast.
- An exact count at a View's snapshot, with no wait. `LenApprox`
  estimates with no lock; `LenExact` still stops the writers. A
  snapshot count needs C1 to C4 redone with versions. (Ordered Find
  already reads at a View's snapshot.)
- Range tombstones would turn `DeleteRange` and `Clear` into writes and
  take them out of the maintenance class.
