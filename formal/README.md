# Formal models for NEW_LOCKING.md

Two tools, used for what each does well:

- **TLA+ / TLC** explores every interleaving of the protocol for a small
  number of threads, keys and writes, including a crash at any point.
- **Lean 4** proves the parts that must hold for any number of keys,
  stripes, shards and threads: lock ordering, the layered store, the
  counters and recovery. Core Lean only, no Mathlib, no `sorry`.

Neither covers the Go code. They cover the design in `../NEW_LOCKING.md`.

## Running

```
cd formal/tla
./run_all.sh                                # every config but the large one
./check.sh MCNewLocking Safety_all.cfg      # the large one
./check.sh NewLocking Live_views.cfg -lncheck final

cd formal/lean
lake build
```

`check.sh` needs Java and `tla2tools.jar` (set `TLA2TOOLS`). TLC's state
files go to a temporary directory (set `TLC_META`); the larger runs write
several GB. Lean needs the toolchain named in `lean-toolchain` (4.36.0).

## TLA+ modules

| Module | What it is |
|---|---|
| `RWLock.tla` | an abstract reader-writer lock |
| `StripedLock.tla` | an array of stripe mutexes with its `pending` flag, its gate and the count of readers registered there (rule R1): three readers, two sweepers, three stripes. Both stripe arrays of the design are instances of it; only the read stripes use R1. |
| `NewLocking.tla` | the protocol: concurrent writers (some doing Merge), getters, a view group, an ordered finder, the flusher, maintenance, a crash |
| `MCNewLocking.tla` | adds symmetry for the safety runs |

In `NewLocking.tla` each stripe array is the abstract lock that
`StripedLock.tla` is shown to implement. Each key is its own memtable
shard. The locks of an open view group are held by one model value,
`Group`, whichever View took them.

### Properties checked in `StripedLock.tla`

| Property | Meaning |
|---|---|
| `Refines` | it is a reader-writer lock (`RWLock.tla`) |
| `Exclusion`, `ExclOwnsAll`, `SweeperHoldsOuter`, `PendingUnderGate`, `RegOK` | a sweep excludes readers and other sweeps; the sweeper holds the outer mutex and, while the flag is set, the gate; a reader is registered exactly from registering to holding a stripe |
| `ReaderPassedOnce` | once a reader has registered, at most one more sweep is announced before it reads (R1). The one is a sweeper that looked for registered readers just before this one registered. |
| `SweepCompletes` (liveness) | a sweep that has been announced gets every stripe, under weak fairness |
| `SweeperGetsIn` (liveness) | R1 does not hold a sweeper off for ever |
| `ReaderGetsIn` (liveness) | a registered reader reads, with no strong fairness against a sweeper |

### Properties checked in `NewLocking.tla`

| Property | Meaning |
|---|---|
| `StripeExclusion`, `WStripeExclusion` | a sweep excludes stripe holders; only the `flushMu` holder sweeps the read stripes and only the `writeMu` holder the write stripes (L2) |
| `GroupOK` | the view group holds its locks exactly while `viewCount > 0` |
| `PhysExclusion` | no rotation, install, drop or maintenance step while any Get, ordered Find or View is reading, and no rotation while a Put is in flight |
| `SnapshotStable` | no layer changes during a View or an ordered Find |
| `GetLinearizable` | a Get returns a value its key held at some moment during the Get |
| `ViewMatchesHistory` | for every key with no Put in flight, readers see the MEMWAL history applied to an empty map (O1) |
| `MergeAtomic` | nobody changes a key between a Merge's read and its insert |
| `LayerOK` | an installed frozen entry equals its lower entry; no frozen entries without a frozen memtable |
| `FrozenWalDurable` | a frozen memtable's MEMWAL is completely fsynced (W2) |
| `CounterStored`, `CounterExact` | the stored counter is the sum of layer entries; stored minus pending is the true live count (C1 to C4) |
| `RecoveryOK` | after a crash at any step, recovery yields a prefix of the write history that includes every write reported durable |
| `NoOvertake` | nobody is admitted to `flushMu` while the flusher waits for it |
| `NoViewMidFlush` | with no flush failures and `ViewsBetweenChunks` off, a View never finds a partly installed frozen memtable |
| `ViewWaitsOneChunk` | a View waiting to open its group waits for at most one chunk of a flush to be installed |
| `ViewFromPauseWaitsNoChunk` | a View that starts waiting while the flusher pauses between chunks waits for no more chunks of that flush |
| `ReaderNotPassed`, `GateWaitOK` | no read-stripe sweep is announced while a thread is registered at the read gate (R1); only a thread about to take a read stripe is registered |
| `BetweenChunks` | between two chunks the flusher holds `flushMu` and nothing else, and no sweep is announced; yielding to a View it holds nothing. This is what makes its waits there safe: see below. |
| `FlusherGetsIn` (liveness) | the flusher gets `flushMu`, with only weak fairness on its own lock step |
| `FlushCompletes` (liveness) | a frozen memtable is eventually flushed and dropped |
| `AllFinish` (liveness) | every operation that starts, finishes |
| `GateWaiterGetsIn` (liveness) | a thread registered at the read gate gets its stripe, checked with `GateLiveSpec`, which makes it only weakly fair there |

### Results

Safety runs: 2 keys, 3 writes, capacity 2 writes per memtable, and a flush
may fail between chunks and retry (except `Safety_noabort`). Liveness runs:
1 key, 2 writes, capacity 1, no flush failures. Every run has the flusher.

| Config | Threads | Distinct states | Result |
|---|---|---|---|
| `StripedLock.cfg` | 3 readers, 2 sweepers, 3 stripes | 1,476,150 | pass, including refinement of `RWLock`, sweep liveness and reader progress |
| `Safety_core.cfg` | 2 writers, 1 getter | 2,982,804 | pass |
| `Safety_merge.cfg` | 2 writers (one merging), 1 getter | 6,041,944 | pass |
| `Safety_views.cfg` | 2 writers, 2 viewers | 5,063,546 | pass |
| `Safety_readers.cfg` | 1 writer, 1 getter, 1 viewer, 1 finder | 65,092,060 | pass |
| `Safety_maint.cfg` | 1 writer, 1 getter, 1 viewer, 1 maintenance | 47,790,564 | pass |
| `Safety_noabort.cfg` | as `Safety_readers`, with no flush failures | 48,281,804 | pass |
| `Safety_all.cfg` | 2 writers (one merging), 1 getter, 2 viewers, 1 finder, 1 maintenance | 1,306,982,216 | pass (depth 98; 5,076,956,216 states generated in 21h11m with 24 workers on 24 cores, paused part of that time; TLC's estimate that a fingerprint collision hid some states: 0.25-0.27) |
| `Live_views.cfg` | 1 writer, 2 viewers | 90,464 | pass |
| `Live_finder.cfg` | 1 writer, 1 viewer, 1 finder | 95,604 | pass |
| `Live_maint.cfg` | 1 writer, 1 getter, 1 viewer, 1 maintenance | 616,652 | pass |
| `Live_gate.cfg` | 1 writer, 1 getter, 1 finder, 1 maintenance; weakly fair at the read gate | 358,802 | pass, including `GateWaiterGetsIn` |
| `Live_gate_merge.cfg` | 1 merging writer, 1 getter, 1 maintenance; weakly fair at the read gate | 112,782 | pass, including `GateWaiterGetsIn` |

### Seeded bugs

Each switch in `NewLocking.tla` turns one design rule off. Every one is
caught, which is the evidence that the properties above are not vacuous.

| Config | Rule turned off | TLC reports |
|---|---|---|
| `StripedLock_nopending.cfg` | the `pending` flag | `SweepCompletes` violated: readers re-take a stripe forever |
| `StripedLock_noturn.cfg`, `StripedLock_noturn_live.cfg` | R1: a sweeper does not wait for registered readers | `ReaderPassedOnce` violated; `ReaderGetsIn` violated: one sweep after another passes a reader waiting at the gate |
| `Bug_readerturn.cfg`, `Bug_readerturn_live.cfg` | R1, in the protocol | `ReaderNotPassed` violated; `GateWaiterGetsIn` violated: maintenance operations pass a Get at the read gate for ever |
| `Bug_walrotate.cfg` | W2: rotation does not fsync the outgoing MEMWAL | `RecoveryOK` violated: a later write survives a crash and an earlier one does not |
| `Bug_waldelete.cfg` | W3: the frozen MEMWAL is deleted before the lower sync | `RecoveryOK` violated |
| `Bug_counter.cfg` | C1: a Put also subtracts a frozen entry it shadows | `CounterStored` violated |
| `Bug_walorder.cfg` | O1: a writer drops the shard lock between its MEMWAL append and its insert | `ViewMatchesHistory` violated: two writers of one key insert in the opposite order to their log records |
| `Bug_rotwriters.cfg` | rotation does not sweep the write stripes | `RecoveryOK` violated: a write lands in the frozen memtable after its MEMWAL was fsynced |
| `Bug_merge.cfg` | a Merge drops the shard lock between its read and its write | `MergeAtomic` violated: a lost update |
| `Bug_viewflush.cfg` | a view group does not take `flushMu` | `PhysExclusion` violated: an install runs during the View |
| `Bug_priority.cfg`, `Bug_priority_live.cfg` | the `flushWaiting` flag | `NoOvertake` violated; `FlusherGetsIn` violated |
| `Bug_midflush.cfg` | none: asserts a View never sees a partly installed frozen memtable even when a flush fails | `ViewSeesWholeFlush` violated, which is why readers search the frozen layer |
| `Bug_viewwaits.cfg` | `ViewsBetweenChunks`: the flusher does not let a waiting View in | `ViewWaitsOneChunk` violated: the View waits for the whole flush |
| `Bug_pausewait.cfg` | `PauseYields`: the flusher does not let in a View that arrived during its pause | `ViewFromPauseWaitsNoChunk` violated: the View waits through the next chunk |
| `Reach_viewmidflush.cfg` | none: with no flush failures, asserts a View never sees a partly installed frozen memtable | `ViewSeesWholeFlush` violated: with `ViewsBetweenChunks` a View does run part-way through a flush |
| `Bug_waitroom.cfg` | L3: a writer waits for room while holding its write stripe | `AllFinish` violated: the flusher can never rotate |
| `Bug_turnstile.cfg` | T1: the turnstile | `AllFinish` violated: two Views keep the group open and a writer never runs |

`Bug_waitroom` and `Bug_turnstile` are not caught by TLC's built-in
deadlock check, because other threads can still move. They take the
liveness property. For the same reason "no deadlock" below always means
`AllFinish`, not the built-in check.

### The flusher's waits between chunks

`doFlush` waits between two chunks in two cases.

**Readers' turn.** When the last chunk held readers up and nobody waits
for `flushMu`, it waits as long as the chunk took. The model has no step
for that, and needs none: the flusher at `f_chunk` takes its next step
when it likes, so every behavior with a wait there, of any length, is
already explored, and `BetweenChunks` says what it holds meanwhile. What a
model without a clock cannot say is how much of the time readers get; that
is measured, in `TestFlushFairness_ReadersRunDuringFlush`.

**Yield to a View** (constant `ViewsBetweenChunks`). When a View or a
maintenance operation is waiting for `flushMu` and there is more to
install, the flusher lets `flushMu` go as it installs a chunk (`FInstall`),
waits holding nothing until one of them has taken it and passed its
`flushWaiting` check (`FYield`, on `yieldDone`), and then wants it back
with priority, as at the start of a flush. This is a real step, and the
model has it. A flush that fails between chunks (`AllowAbort`) already let
anyone in part-way, so the safety properties had been checked against a
View that reads a partly installed frozen memtable all along; what is new
is the hand-off itself. It is checked for deadlock and starvation by the
liveness runs: the flusher installs a chunk before it can yield again, so
Views arriving one after another cannot stop a flush (`FlushCompletes`).

**Yield after the readers' turn** (constant `PauseYields`). A View or a
maintenance operation that starts waiting for `flushMu` while the flusher
pauses between chunks, including one that cuts the pause short, is let in
when the pause ends (`FPause`), in the same way as at `FInstall`, rather
than after the next chunk. `ViewFromPauseWaitsNoChunk` checks it, and
`Bug_pausewait` shows that without it such a View waits through one more
chunk.

## Lean theorems

| File | Theorem | Statement |
|---|---|---|
| `LockOrder.lean` | `no_deadlock_except` | for any locks, threads and rank function: if every blocked thread holds only lower-ranked locks, or waits on a lock whose holder is not blocked, no set of threads is deadlocked |
| | `plan_sorted` | every operation in section 5 takes its locks in strictly increasing rank, for any number of stripes and shards. R1's wait is in the plans as a lock, `readTurn`, ranked between the write stripes and `sweepGate`: a reader holds it from registering until it has its stripe, and a sweeper of the read stripes waits for it. |
| | `yoga_no_deadlock` | the two combined, with the view group's exit (L5) as the one exception |
| `Striped.lean` | `sweep_excludes_readers`, `sweep_unique`, `sweep_blocks_lock` | for any number of stripes: a sweep excludes every reader and every other sweep |
| `Layers.lean` | `view_rotate`, `view_install`, `view_drop` | rotation, install and drop do not change what a reader sees |
| | `view_eq_history` | in every reachable state, readers see exactly the write history applied to an empty map |
| | `get_miss`, `get_hit` | the two-step Get returns the value the key held at its first step |
| | `install_idem` | a retried install changes nothing |
| `Order.lean` | `replay_per_key` | two logs that agree key by key replay to the same map |
| | `memtable_eq_wal_replay` | under O1 the active memtable is the replay of its own MEMWAL |
| `Counters.lean` | `exact_one` | per key, stored minus pending equals the weight of what a reader sees |
| | `inv_put`, `inv_install`, `inv_rotate` | each step keeps the stored counter equal to the sum of layer entries |
| | `reachable_count_exact` | in every reachable state the reader's count is exact, for any weight with `w none = 0` |
| `Recovery.lean` | `recovery_is_history_prefix` | replaying the frozen MEMWAL then a prefix of the active one, over a lower layer that may hold any part of the frozen memtable, yields a prefix of the write history |
| | `recovery_after_sync_crash` | the same for a crash part-way through a maintenance flush |

`#print axioms` on these reports only `propext`, `Quot.sound` and (for
`yoga_no_deadlock`) `Classical.choice`.

## What the modelling changed in the design

- **W2 was added.** Without an fsync of the outgoing MEMWAL at rotation, a
  later write in the new generation can be made durable while earlier
  writes in the frozen generation are not.
- **L3 was made a rule.** A writer that waits for room while holding its
  write stripe blocks the rotation that would make room.
- **O1 was added** when writers became concurrent: without it two writers
  of one key can log in one order and insert in the other, and recovery
  then disagrees with what readers saw.
- **Rotation sweeps the write stripes** before it fsyncs the outgoing
  MEMWAL, so no write is still on its way into that generation.
- **T1 was added** with the view group: without the turnstile, overlapping
  Views keep the group open forever and writers starve.
- **R1 was added** after the implementation showed what the fairness
  assumption below was hiding: during a background flush the readers got
  in about once a millisecond. The models had every reader strongly fair,
  so no run could show a reader passed by one sweep after another.
  `StripedLock.tla` now states reader progress without that assumption,
  fails it with R1 off, and passes it with R1 on.
- **Batches do not hold several shard locks.** Only Views and ordered Finds
  read several keys atomically, and they stop the writers.

## Limits

- TLC results are for the thread, key and write counts in the table.
- The Lean proofs are about the data rules and lock ranks, not about
  interleavings; the two are connected by the rules they share (D1 to D5,
  W1 to W4, C1 to C4, L1 to L5, O1), not by a mechanical refinement proof.
- Fairness is assumed for mutex acquisition (Go's mutex hands off to a
  waiter that has waited 1ms) everywhere except the flusher's own wait for
  `flushMu` and, since R1, a reader's wait at the read gate. Wherever it
  is still assumed, a waiter can be passed for a millisecond at a time by
  a goroutine that takes the same mutex in a loop. One case was measured
  and not looked into further: with one goroutine looping on Get and one
  on ordered Find, an exclusive operation got in about 2,000 times a
  second.
- The models have no clock. They say who gets in, not how soon or how
  often.
- See section 12 of `NEW_LOCKING.md` for what is out of scope.

## MVCC (`../MVCC.md`)

The design in which writers never block readers. Two parts:

- `lean/NewLocking/MVCC.lean` proves safety for any number of writers,
  readers, keys, counter shards, generations and steps: an inductive
  invariant (`Inv`, 23 parts) kept by each of the 27 steps of the protocol,
  and from it `snapshot_reads`, `read_after_return`, `visible_complete`,
  `vis_stable`, `readers_never_wait` and `lookup_exists`. `lake build`
  checks it.
- `tla/MVCC.tla` is the same protocol for TLC, plus maintenance and the
  shard mutexes. It checks liveness and the seeded bugs, and was where the
  rotation-order bug (MVCC.md section 4.6) was found. `tla/run_mvcc.sh` runs
  the configs; `MVCC_Bug_*` are expected to fail and `MVCC_Live*` take
  `-lncheck final`.

See MVCC.md section 12 for the results.
