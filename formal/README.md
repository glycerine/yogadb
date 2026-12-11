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
| `StripedLock.tla` | an array of stripe mutexes with its `pending` flag, three readers, two sweepers, three stripes. Both stripe arrays of the design are instances of it. |
| `NewLocking.tla` | the protocol: concurrent writers (some doing Merge), getters, a view group, an ordered finder, the flusher, maintenance, a crash |
| `MCNewLocking.tla` | adds symmetry for the safety runs |

In `NewLocking.tla` each stripe array is the abstract lock that
`StripedLock.tla` is shown to implement. Each key is its own memtable
shard. The locks of an open view group are held by one model value,
`Group`, whichever View took them.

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
| `NoViewMidFlush` | with no flush failures, a View never finds a partly installed frozen memtable |
| `FlusherGetsIn` (liveness) | the flusher gets `flushMu`, with only weak fairness on its own lock step |
| `FlushCompletes` (liveness) | a frozen memtable is eventually flushed and dropped |
| `AllFinish` (liveness) | every operation that starts, finishes |

### Results

Safety runs: 2 keys, 3 writes, capacity 2 writes per memtable, and a flush
may fail between chunks and retry (except `Safety_noabort`). Liveness runs:
1 key, 2 writes, capacity 1, no flush failures. Every run has the flusher.

| Config | Threads | Distinct states | Result |
|---|---|---|---|
| `StripedLock.cfg` | 3 readers, 2 sweepers, 3 stripes | 17,112 | pass, including refinement of `RWLock` and sweep liveness |
| `Safety_core.cfg` | 2 writers, 1 getter | 2,789,644 | pass |
| `Safety_merge.cfg` | 2 writers (one merging), 1 getter | 5,450,992 | pass |
| `Safety_views.cfg` | 2 writers, 2 viewers | 1,594,206 | pass |
| `Safety_readers.cfg` | 1 writer, 1 getter, 1 viewer, 1 finder | 20,897,446 | pass |
| `Safety_maint.cfg` | 1 writer, 1 getter, 1 viewer, 1 maintenance | 17,605,806 | pass |
| `Safety_noabort.cfg` | as `Safety_readers`, adds `NoViewMidFlush` | 14,424,742 | pass |
| `Safety_all.cfg` | 2 writers (one merging), 1 getter, 2 viewers, 1 finder, 1 maintenance | over 128 million | not finished when this was written; no violation so far |
| `Live_views.cfg` | 1 writer, 2 viewers | 32,112 | pass |
| `Live_finder.cfg` | 1 writer, 1 viewer, 1 finder | 34,950 | pass |
| `Live_maint.cfg` | 1 writer, 1 getter, 1 viewer, 1 maintenance | 241,994 | pass |

### Seeded bugs

Each switch in `NewLocking.tla` turns one design rule off. Every one is
caught, which is the evidence that the properties above are not vacuous.

| Config | Rule turned off | TLC reports |
|---|---|---|
| `StripedLock_nopending.cfg` | the `pending` flag | `SweepCompletes` violated: readers re-take a stripe forever |
| `Bug_walrotate.cfg` | W2: rotation does not fsync the outgoing MEMWAL | `RecoveryOK` violated: a later write survives a crash and an earlier one does not |
| `Bug_waldelete.cfg` | W3: the frozen MEMWAL is deleted before the lower sync | `RecoveryOK` violated |
| `Bug_counter.cfg` | C1: a Put also subtracts a frozen entry it shadows | `CounterStored` violated |
| `Bug_walorder.cfg` | O1: a writer drops the shard lock between its MEMWAL append and its insert | `ViewMatchesHistory` violated: two writers of one key insert in the opposite order to their log records |
| `Bug_rotwriters.cfg` | rotation does not sweep the write stripes | `RecoveryOK` violated: a write lands in the frozen memtable after its MEMWAL was fsynced |
| `Bug_merge.cfg` | a Merge drops the shard lock between its read and its write | `MergeAtomic` violated: a lost update |
| `Bug_viewflush.cfg` | a view group does not take `flushMu` | `PhysExclusion` violated: an install runs during the View |
| `Bug_priority.cfg`, `Bug_priority_live.cfg` | the `flushWaiting` flag | `NoOvertake` violated; `FlusherGetsIn` violated |
| `Bug_midflush.cfg` | none: asserts a View never sees a partly installed frozen memtable even when a flush fails | `ViewSeesWholeFlush` violated, which is why readers search the frozen layer |
| `Bug_waitroom.cfg` | L3: a writer waits for room while holding its write stripe | `AllFinish` violated: the flusher can never rotate |
| `Bug_turnstile.cfg` | T1: the turnstile | `AllFinish` violated: two Views keep the group open and a writer never runs |

`Bug_waitroom` and `Bug_turnstile` are not caught by TLC's built-in
deadlock check, because other threads can still move. They take the
liveness property. For the same reason "no deadlock" below always means
`AllFinish`, not the built-in check.

## Lean theorems

| File | Theorem | Statement |
|---|---|---|
| `LockOrder.lean` | `no_deadlock_except` | for any locks, threads and rank function: if every blocked thread holds only lower-ranked locks, or waits on a lock whose holder is not blocked, no set of threads is deadlocked |
| | `plan_sorted` | every operation in section 5 takes its locks in strictly increasing rank, for any number of stripes and shards |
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
- **Batches do not hold several shard locks.** Only Views and ordered Finds
  read several keys atomically, and they stop the writers.

## Limits

- TLC results are for the thread, key and write counts in the table.
- The Lean proofs are about the data rules and lock ranks, not about
  interleavings; the two are connected by the rules they share (D1 to D5,
  W1 to W4, C1 to C4, L1 to L5, O1), not by a mechanical refinement proof.
- Fairness is assumed for mutex acquisition (Go's mutex hands off to a
  waiter that has waited 1ms) everywhere except the flusher's own wait for
  `flushMu`.
- See section 12 of `NEW_LOCKING.md` for what is out of scope.
