# Formal models for NEW_LOCKING.md

Two tools, used for what each does well:

- **TLA+ / TLC** explores every interleaving of the protocol for a small
  number of threads, keys and writes, including a crash at any point.
- **Lean 4** proves the parts that must hold for any number of keys,
  stripes, shards and threads: lock ordering, the layered store, the
  counters and recovery. Core Lean only, no Mathlib, no `sorry`.

Neither covers the Go code. They cover the design in `../NEW_LOCKING.md`
and, in the last two sections, the design of `../MVCC.md` and the lock
protocol the code has now, modelled from the code.

## Running

```
cd formal/tla
./run_all.sh                                # every config but the large one
./check.sh MCNewLocking Safety_all.cfg      # the large one
./check.sh NewLocking Live_views.cfg -lncheck final
./run_mvcc.sh                               # MVCC.tla
./run_step3c.sh                             # the lock protocol as built (last section)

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

## The lock protocol as built (`../MVCC.md`, step 3c)

`NewLocking.tla` and `MVCC.tla` model two designs. The code has parts of
both (the view group and its turnstile from the first; snapshots and the
grace period from the second) and things neither has: `flushAwaited` and
the flusher's yield, `viewsOpen`, the WriteTx that runs with readers going
on, the Sync that does. A run of bugs came out of exactly those parts, and
no model could have shown them. The modules here follow the code, function
by function; each one's header names the functions it models, the commit
of each bug it has a switch for, and what it leaves out.

| Module | What it is |
|---|---|
| `ViewGate.tla` | `locks.go` from `viewTurn` down to `writeMu`, and the grace period: Views, writers, stoppers, maintenance (`Lock`), `doFlush`, `beginSharedTx`, `syncShared` |
| `MCViewGate.tla` | adds symmetry for the safety runs |
| `TxRange.tla`, `MCTxRange.tla` | a WriteTx's Put, Delete, DeleteRange and Clear over the active memtable, the frozen one and FlexSpace |
| `RollbackRead.tla`, `MCRollbackRead.tla` | a View and a lock-free Get against a WriteTx that rolls back, and the reuse of the memtable it swapped out |
| `KsLookup.tla` | the lock-free lookup of a memtable sub-table against a writer that adds a chunk of records |
| `VacuumCrash.tla` | VacuumKV with a crash at any step, and at any step of the recovery |
| `lean/NewLocking/RangeDelete.lean` | the range delete, for any number of keys |
| `lean/NewLocking/LockOrder3c.lean` | the lock order with `viewGate`, for any number of stripes and shards, and which lock guards the lower layer's working copy |

```
cd formal/tla
TLC_WORKERS=24 TLC_HEAP=40g ./run_step3c.sh     # every config; exit 1 if one is not as expected
./run_step3c.sh ViewGate_LiveTx_sync KsLookup   # only these
```

A config named `Bug_*` or `Known_*` must report a violation, and every
other must pass; the script says which did not. A run gets 30 minutes
(`TLC_CAP`). The longest here: `ViewGate_Live_sync` and
`ViewGate_LiveTx_two`, 17 minutes each, `ViewGate_Known_storm_live`, 13,
and `ViewGate`, 7.5; a liveness check uses one core for most of its time.
All 56 configs came out as the table says: 20 pass, 32 seeded bugs are
each caught, 4 known limits fail as stated.

### Properties

`ViewGate.tla`, safety: `GroupOK`, `LocksOK`, `Exclusive`,
`WritersStopped`, `RoomToRotate`, `GraceOK`; `G2` (no frozen memtable is
installed under a View open at its rotation); `GateHeldForCause`
(`viewGate` is held by the view group or by maintenance with work to do,
which is what `viewsOpen` rests on); `ViewWaitsOnlyForMaint` (a View waits
to open only while maintenance is pending); `ViewExitNeverWaits` (rule L5's
side condition); `TxNotFooled`; `NoGraceWaitHoldingLocks` (nobody waits out
a grace period holding `flushMu` with no yield, or with the writers
stopped).

`ViewGate.tla`, liveness, under three fairness assumptions. Views need not
close and a WriteTx need not end: `ViewsOpen`, `TxBegins` (an Update begins
or fails though another goroutine's View stays open), `WritersRun` (a writer
waits for a WriteTx to end, and for no View). Views need not close, WriteTxs
end: `SyncReturnsWhenDone` (a Sync returns once what was written before it
is in FlexSpace, whatever Views stay open). Everything ends: `ViewsFinish`,
`WritersFinish`, `MaintsFinish`, `TxsFinish`, `FlushersFinish`,
`MaintGetsIn` (the turnstile).

`TxRange.tla`: `ViewMatches` (what the transaction reads is what a map with
its writes applied holds), `CountExact` (a range delete returns the number
of keys it removed), `LowerMatches`. `RollbackRead.tla`: `NoRolledBackRead`,
`OnlyCommittedRead`, `NoStaleRead`, `ReuseSafe`, `WatermarkOK`.
`KsLookup.tla`: `InDirectory` (no lookup indexes past the end of the
directory it loaded), `HeadPublished`. `VacuumCrash.tla`: `Consistent` (with
the database open, and after any crash once recovery is done, the tree on
disk is whole and describes the file that has the name), `Opens`,
`DurableConsistent`.

### Results

Safety configs use symmetry; liveness configs cannot. The configs that
bound the starts have no writer, and start with or without writes in the
active memtable (`InitActive`).

| Config | Instance | Distinct states | Result |
|---|---|---|---|
| `ViewGate` | 2 Views, a writer, a WriteTx, the flusher, a Sync | 60,818,060 | pass |
| `ViewGate_maint` | 2 Views, a writer, a stopper, a maintenance operation, a WriteTx, the flusher | 15,433,776 | pass |
| `ViewGate_nested` | as `ViewGate_maint`, each View's goroutine opening up to 2 more inside it, which rejoin the group (SESSIONS.md 4.4) | 201,400,066 | pass |
| `ViewGate_two` | a View, two WriteTxs, the flusher | 4,356,582 | pass |
| `ViewGate_twosync` | two WriteTxs, the flusher, a Sync | 7,764,783 | pass |
| `ViewGate_syncmaint` | a View, a writer, a maintenance operation, the flusher, two Syncs | 33,436,410 | pass |
| `ViewGate_Live` | liveness, Views need not close and a WriteTx need not end: a View, a writer, a WriteTx, the flusher | 41,993 | pass |
| `ViewGate_Live_sync` | liveness, Views need not close and a WriteTx need not end; 3 ticks, Syncs and WriteTxs start, over a memtable that may hold writes: a View, a WriteTx, the flusher, a Sync | 198,557 | pass |
| `ViewGate_Live_views` | liveness, Views need not close and a WriteTx need not end: 2 Views, a writer, a WriteTx | 34,858 | pass |
| `ViewGate_LiveTx_sync` | liveness, Views need not close; WriteTxs end: a View, a writer, the flusher, a Sync | 21,165 | pass |
| `ViewGate_LiveTx_two` | liveness, Views need not close; WriteTxs end; 3 ticks and WriteTxs start, over a memtable that may hold writes: a View, two WriteTxs, the flusher | 279,123 | pass |
| `ViewGate_LiveAll` | liveness, everything ends; 2 ticks and WriteTxs start, over a memtable that may hold writes: a View, a maintenance operation, a WriteTx, the flusher | 101,664 | pass |
| `ViewGate_LiveAll_views` | liveness, everything ends: 2 Views and a maintenance operation (the turnstile) | 309 | pass |
| `ViewGate_Live_nested` | liveness, Views need not close: 2 Views, each opening up to 2 more inside it, a writer, a maintenance operation | 14,172 | pass |
| `ViewGate_LiveAll_nested` | liveness, everything ends, and every goroutine at times has no View open: 2 Views, each opening up to 2 more inside it, a maintenance operation | 2,369 | pass |
| `ViewGate_LiveAll_writer` | liveness, everything ends: a View, a writer, a maintenance operation | 332 | pass |
| `TxRange` | 2 keys, 3 operations, every frozen memtable and lower layer | 21,331 | pass |
| `TxRange_three` | 3 keys, 2 operations | 124,662 | pass |
| `TxRange_old_nofrozen` | the code before 63d2b49, with no frozen memtable under a transaction: it was right then | 2,641 | pass |
| `RollbackRead_small` | 2 readers, 3 memtables, 2 writes, 2 grace periods | 3,670,140 | pass |
| `RollbackRead` | 2 readers, 3 memtables, 3 writes, 2 grace periods | 18,386,271 | pass |
| `KsLookup` | 2 readers, chunks of 2 records, 5 records | 9,142 | pass |
| `VacuumCrash` | 2 vacuums, 4 checkpoints, a crash at any step | 1,140 | pass |

### Seeded bugs

Each is the code as it was, or the code now with one part of a fix left
out, set by one constant. The state count is where TLC stopped; it varies
with the number of workers.

| Config | What is put back or left out | TLC reports |
|---|---|---|
| `ViewGate_Bug_idletick` | an idle tick takes the exclusive lock (before 8f0f57b): a View waits with no maintenance pending | `ViewWaitsOnlyForMaint`, 4,797 states |
| `ViewGate_Bug_idletick_gate` | an idle tick takes the exclusive lock: viewGate held for nothing | `GateHeldForCause`, 4,845 states |
| `ViewGate_Bug_idletick_tx` | an idle tick takes the exclusive lock: a WriteTx takes the flusher for a View | `TxNotFooled`, 34,761 states |
| `ViewGate_Bug_writerturn` | waiting writers hold the turnstile (before 1e9974c): a View waits for a WriteTx | `ViewWaitsOnlyForMaint`, 1,462 states |
| `ViewGate_Bug_txgrace` | a WriteTx begin waits out a grace period, writers stopped (before 429866a) | `NoGraceWaitHoldingLocks`, 15,608 states |
| `ViewGate_Bug_sparegrace` | swapToSpare waits out a grace period holding flushMu (before 429866a) | `NoGraceWaitHoldingLocks`, 542 states |
| `ViewGate_Bug_idletick_live` | an idle tick takes the exclusive lock: with one View open, no other opens | `ViewsOpen`, 564 states |
| `ViewGate_Bug_writerturn_live` | waiting writers hold the turnstile: no View opens while a WriteTx runs | `ViewsOpen`, 6,771 states |
| `ViewGate_Bug_waiter_live` | a waiter counts itself after flushWaiting clears (before 429866a): an Update inside a View waits for that View, with a tick queued behind a Sync's own flush | `TxBegins`, 181,935 states |
| `ViewGate_Bug_waiter_two_live` | a waiter counts itself after flushWaiting clears (before 429866a): an Update inside a View waits for that View, with a WriteTx begun before the View queued | `TxBegins`, 228,004 states |
| `ViewGate_Bug_txgrace_live` | a WriteTx begin waits out a grace period (before 429866a): a writer waits for a View | `WritersRun`, 36,499 states |
| `ViewGate_Bug_sparegrace_live` | swapToSpare waits out a grace period holding flushMu (before 429866a): an Update inside a View waits for that View | `TxBegins`, 83,838 states |
| `ViewGate_Bug_emptygrace_live` | the empty memtable swapToSpare rotates needs a grace period (before 73a35da): a Sync with nothing to flush waits for a View | `SyncReturnsWhenDone`, 185 states |
| `ViewGate_Bug_syncrot_live` | Sync waits for a rotation (before 73a35da): none comes after a maintenance operation flushed in place | `SyncReturnsWhenDone`, 3,014 states |
| `ViewGate_Bug_synclater_live` | Sync takes "nothing frozen" for "mine is installed", flushMu by lockFlush (before 08e7850): it waits for a View that a later memtable waits for | `SyncReturnsWhenDone`, 14,626 states |
| `ViewGate_Bug_maintnoturn_live` | Lock without the turnstile: Views that keep opening hold maintenance off | `MaintGetsIn`, 258 states |
| `ViewGate_Bug_nestturn_live` | a nested View takes the turnstile (lockView), as before SESSIONS.md 4.4: it never opens while maintenance waits for the outer one (D-9) | `NestedOpens`, 22,932 states |
| `TxRange_Bug_old` | the code before 63d2b49, over a frozen memtable | `ViewMatches`, 363 states |
| `TxRange_Bug_shadow` | phase 2 asks the active memtable only | `CountExact`, 630 states |
| `TxRange_Bug_shadow_view` | phase 2 asks the active memtable only: a wrong result, not only a wrong count | `ViewMatches`, 870 states |
| `TxRange_Bug_frozenall` | the frozen scan does not leave out what the active memtable holds | `CountExact`, 1,932 states |
| `TxRange_Bug_frozenall_view` | the frozen scan does not leave out what the active memtable holds: a wrong result | `ViewMatches`, 2,132 states |
| `TxRange_Bug_noscan` | phase 1 does not scan the frozen memtable | `ViewMatches`, 320 states |
| `RollbackRead_Bug_noflag` | Rollback does not mark the memtable (before 0e99fa8): a Get returns a rolled-back value | `NoRolledBackRead`, 15,538 states |
| `RollbackRead_Bug_raisefirst` | the watermark rises before the swap: a View reads the rolled-back version | `NoRolledBackRead`, 10,416 states |
| `RollbackRead_Bug_epoch0` | a spare dropped at epoch 0 is taken for a fresh one (before 8134121): reused under a reader | `ReuseSafe`, 3,670 states |
| `RollbackRead_Bug_epoch0_read` | a spare dropped at epoch 0 is taken for a fresh one: a Get returns a rolled-back value | `NoRolledBackRead`, 33,946 states |
| `KsLookup_Bug_dirfirst` | the lookup loads the directory before its probe (before 14e8063): it indexes past its end | `InDirectory`, 206 states |
| `KsLookup_Bug_headfirst` | the writer stores the head before it publishes the directory | `InDirectory`, 181 states |
| `VacuumCrash_Bug_norensync` | the rename, then the checkpoint, the directory synced later (before d7f27d1): the new tree over the old file | `Consistent`, 199 states |
| `VacuumCrash_Bug_renamefirst` | the rename made durable, then the checkpoint (before c4018d0): the old tree over the new file | `Consistent`, 222 states |
| `VacuumCrash_Bug_slotzero` | the new tree's pages written over the old tree's (before c4018d0): no tree after a crash inside the checkpoint | `Consistent`, 479 states |
| `VacuumCrash_Bug_discard` | recovery drops the new file and the marker without a sync of the directory: a later checkpoint has the version the marker names | `Consistent`, 1,173 states |

### Known limits, stated as configs that fail

| Config | The limit | TLC reports |
|---|---|---|
| `ViewGate_Known_maintprobe` | viewsOpen() is true while maintenance holds viewGate with no View open | `ProbeMeansView`, 9,063 states |
| `ViewGate_Known_txexclusive` | a WriteTx that needs the exclusive lock, begun inside a View, waits for that View | `TxBegins`, 3,532 states |
| `ViewGate_Known_storm_live` | Syncs and ticks that never let up hold an Update inside a View off flushMu | `TxBegins`, 525,989 states |
| `ViewGate_Known_tickstorm_live` | ticks that never let up, each between a Lock's look at flushWaiting and its count, hold maintenance off | `MaintGetsIn`, 387 states |

The two storms are what taking `flushMu` ahead of the waiters means: a
waiter gets it when nobody who goes ahead wants it. With a bound on how
many ticks, Syncs and WriteTxs start (`MaxStarts`), the waiter gets in
whatever the ones ahead do and wherever they stop (`ViewGate_Live_sync`,
`ViewGate_LiveTx_two`, `ViewGate_LiveAll`). In the code the stream has
gaps. The flusher's tick comes 5 seconds apart. Measured with fsync off,
3 seconds each: against four goroutines in a loop of Updates, a VacuumKV
waited 42ms at most and a Sync 28ms; against one, 22ms and 9ms.

### What it found

- `SyncReturnsWhenDone` failed on the code: with its own memtable installed
  by someone else, a Sync waited for a View that only a later memtable's
  install waited for (08e7850).
- The first fix for that made Sync a waiter at `flushMu`. The storm
  counterexample above asked how long a waiter waits in practice, and the
  measurement showed the fix's cost: a Sync against four goroutines in a
  loop of Updates took 32ms on average where it had taken 10ms. Sync now
  goes ahead of the waiters and is counted among them (e06650c).
- Found while `ViewGate.tla` was checked against the code step by step,
  before any run: three waits for a View by someone holding `flushMu` or
  the writers (429866a).
- The other seeded configs were written after their bugs, which tests or
  a reading of the code had found, so that a model of each part now exists
  and is known to catch it: `KsLookup.tla` (14e8063), `VacuumCrash.tla`
  (d7f27d1, c4018d0), `TxRange.tla` (63d2b49), `RollbackRead.tla` (0e99fa8,
  8134121), and in `ViewGate.tla` 8f0f57b, 1e9974c and 73a35da.

### Lean

| File | Theorem | Statement |
|---|---|---|
| `RangeDelete.lean` | `rangeDelImpl_eq` | the three phases of the code write exactly the tombstones of the specification, for any number of keys |
| | `view_rangeDel`, `rangeDel_removes`, `rangeDel_keeps` | after it every key it was to remove reads as a tombstone, and every other key reads as before |
| | `written_iff_doomed`, `written_once` | one tombstone for each key removed and none for any other: the count returned is the number removed |
| | `rangeDelOld_eq_of_no_frozen` | the code before 63d2b49 was right when no transaction ran over a frozen memtable |
| | `old_wrong`, `shadow_wrong`, `frozen_scan_wrong`, `shadow_overcounts` | with a frozen memtable it was wrong, and so is the fix with either of its other two parts left out |
| `LockOrder3c.lean` | `plan3_sorted` | every operation of `locks.go` takes its locks in strictly increasing rank, `viewGate` included, for any number of stripes and shards |
| | `yoga3_no_deadlock` | no deadlock among them, with the view group's exit (L5) as the one exception |
| | `writer_holds_flushMu`, `writer_holds_stripes`, `reader_holds_guard`, `lower_guarded` | whoever changes the lower layer's working copy holds `flushMu` and every read stripe; whoever reads it in place holds `flushMu` or a read stripe; so no two such operations run at once |
| | `viewFindLazy_old_unguarded` | the bug of 30258a8: a View's Find(LAZY_SMALL) read the working copy holding neither |
| `GraceWake.lean` | `grace_safe` | `GraceSafe` of `GraceWake.tla` (config `GraceWake_free`): a waiter is done only once every reader registered at or before `e0` has left; for any number of readers, Views among them, stripes, rounds and runs of advanceGrace |
| `GraceWakeLive.lean` | `reach_linv` | in every reachable state, no lost wakeup: a waiter blocked with its generation open has a wake on its way (a reader about to wake, a counter whose last reader will, `missed` with a swap to come, or for S an armed timer when a View is what it waits for) |
| | `waiters_return` | `WaitersReturn`: under `Fair`, in every behavior F and S each return, and stay returned; for the same parameters, unbounded. TLC's run of `GraceWake_free` (2 readers, 2 stripes, 1 round, 1 run) did not finish |

### Limits of these models

- They follow the code by reading it, not by a tool. A change to
  `locks.go`, `doFlush`, `beginSharedTx`, `syncShared`, `vacuumKVLocked`,
  `recoverVacuumKV` or `keyStable.lookup` needs the matching change here.
- `ViewGate.tla` has no data: `active` and `frozen` say only whether each
  memtable holds anything. It has no read stripes and no fast gate
  (`NewLocking.tla`, `MVCC.tla`), and no Close.
  The states that need the exclusive lock (a snapshot, a restore, an
  auto-vacuum that is due) are one nondeterministic choice each
  (`FlusherMayNeedX`, `TxMayNeedX`).
- `Lock` looks at `flushWaiting` and then counts itself: two steps, as in
  the code. The tick storm needs a tick between them every time, which a
  tick 5 seconds apart does not do. `lockFlushWaiter` counts itself first;
  its look and its wait for `flushMu` are one step, for nothing of its
  state changes between them.
- Its Views nest, to `MaxNest` deep per goroutine, only by rejoining the
  view group (`rejoinView`, SESSIONS.md 4.4): `NStart`, `NMu`, `NClose`,
  `NExit`, and `VRejoin` for a goroutine whose nested Views outlived its
  first. A goroutine's Views are one MVCC reader, gone when all have
  closed: grace periods wait for it at least as long as for any of them.
  With `NestedRejoins` FALSE a nested View takes the turnstile, as before
  SESSIONS.md, and never opens while maintenance waits for the outer one
  (D-9, `ViewGate_Bug_nestturn_live`). `FairAll` assumes every goroutine
  at times has no View open: one that always opens its next View before
  closing its last keeps maintenance out, as a View left open does.
- `VacuumCrash.tla` has the crash and no other error, no passive open
  (`TestRecovery_PassiveOpenAfterCrashInsideVacuumKV`), and neither
  VacuumVLOG nor a merge's install of its tree. The merge was read
  through instead: it appends to the data file and cuts it only past its
  own end, and writes its tree into free slots and after the old tree's
  last page (`TestRecovery_CrashInsideMergeCheckpoint`). The reading found
  that it left the old tree's pages unused (fixed).
- `KsLookup.tla` has one key and no replacement of the index.
- No clock, as before: who gets in, not how soon.
