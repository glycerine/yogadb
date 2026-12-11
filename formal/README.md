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
./check.sh StripedLock StripedLock.cfg
./check.sh MCNewLocking Safety_all.cfg
./check.sh NewLocking Live.cfg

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
| `StripedLock.tla` | the array of stripe mutexes with the `sweepPending` flag, three readers, two sweepers, three stripes |
| `NewLocking.tla` | the protocol: writers, getters, a viewer, an ordered finder, the flusher, maintenance, a crash |
| `MCNewLocking.tla` | adds symmetry for the safety runs |

In `NewLocking.tla` the stripes are the abstract lock that `StripedLock.tla`
is shown to implement, and `sweepGate` is the wait for `sweepPending` to
clear. Each key is its own memtable shard.

### Properties checked in `NewLocking.tla`

| Property | Meaning |
|---|---|
| `StripeExclusion` | a sweep excludes stripe holders; only the `flushMu` holder sweeps (L2) |
| `PhysExclusion` | no rotation, install, drop or maintenance step while any Get, ordered Find or View is reading |
| `SnapshotStable` | no layer changes during a View or an ordered Find |
| `GetLinearizable` | a Get returns a value its key held at some moment during the Get |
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

All runs: 2 keys unless noted, capacity 2 writes per memtable, a flush may
fail between chunks and retry (except where noted).

| Config | Threads | Writes | Distinct states | Result |
|---|---|---|---|---|
| `StripedLock.cfg` | 3 readers, 2 sweepers, 3 stripes | n/a | 17,112 | pass, including refinement of `RWLock` and sweep liveness |
| `Safety_core.cfg` | 2 writers, 1 getter, flusher | 3 | 1,315,472 | pass |
| `Safety_readers.cfg` | 1 writer, 1 getter, 1 viewer, 1 finder, flusher | 3 | 2,861,384 | pass |
| `Safety_maint.cfg` | 1 writer, 1 getter, 1 viewer, 1 maintenance, flusher | 3 | 2,632,876 | pass |
| `Safety_all.cfg` | 2 writers, 1 getter, 1 viewer, 1 finder, 1 maintenance, flusher | 3 | 6,118,144 | pass |
| `Safety_noabort.cfg` | as `Safety_all`, no flush failures, adds `NoViewMidFlush` | 3 | 3,032,152 | pass |
| `Live.cfg` | 1 writer, 1 getter, 1 viewer, 1 maintenance, flusher; 1 key, capacity 1 | 2 | 32,692 | pass |
| `Live_mid.cfg` | 1 writer, 1 getter, 1 viewer, 1 finder, 1 maintenance, flusher; capacity 1 | 2 | 268,198 | pass (liveness check takes about 5 minutes) |
| `Safety_big.cfg` | 2 writers, 2 getters, 1 viewer, 1 finder, 1 maintenance, flusher | 4 | over 151 million | not finished when this was written; no violation so far |

### Seeded bugs

Each switch in `NewLocking.tla` turns one design rule off. Every one is
caught, which is the evidence that the properties above are not vacuous.

| Config | Rule turned off | TLC reports |
|---|---|---|
| `StripedLock_nopending.cfg` | the `sweepPending` flag | `SweepCompletes` violated: readers re-take a stripe forever |
| `Bug_waitroom.cfg` | L3: a writer waits for room while holding `writeMu` | `AllFinish` violated: the flusher can never rotate |
| `Bug_walrotate.cfg` | W2: rotation does not fsync the outgoing MEMWAL | `RecoveryOK` violated: a later write survives a crash and an earlier one does not |
| `Bug_waldelete.cfg` | W3: the frozen MEMWAL is deleted before the lower sync | `RecoveryOK` violated |
| `Bug_viewflush.cfg` | a View takes only `writeMu` | `PhysExclusion` violated: an install runs during the View |
| `Bug_priority.cfg`, `Bug_priority_live.cfg` | the `flushWaiting` flag | `NoOvertake` violated; `FlusherGetsIn` violated |
| `Bug_counter.cfg` | C1: a Put also subtracts a frozen entry it shadows | `CounterStored` violated |
| `Bug_midflush.cfg` | a flush gives up `flushMu` part-way | `ViewSeesWholeFlush` violated |

`Bug_waitroom` is not caught by TLC's built-in deadlock check, because the
getters can still move. It takes the liveness property. For the same
reason "no deadlock" below always means `AllFinish`, not the built-in check.

## Lean theorems

| File | Theorem | Statement |
|---|---|---|
| `LockOrder.lean` | `no_deadlock` | for any locks, threads and rank function: if every blocked thread holds only lower-ranked locks, no set of threads is deadlocked |
| | `plan_sorted` | every operation in section 5 takes its locks in strictly increasing rank, for any number of stripes and shards |
| | `yoga_no_deadlock` | the two combined |
| `Striped.lean` | `sweep_excludes_readers`, `sweep_unique`, `sweep_blocks_lock` | for any number of stripes: a sweep excludes every reader and every other sweep |
| `Layers.lean` | `view_rotate`, `view_install`, `view_drop` | rotation, install and drop do not change what a reader sees |
| | `view_eq_history` | in every reachable state, readers see exactly the write history applied to an empty map |
| | `get_miss`, `get_hit` | the two-step Get returns the value the key held at its first step |
| | `install_idem` | a retried install changes nothing |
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
- **L3 was made a rule.** A writer that waits for room while holding
  `writeMu` blocks the rotation that would make room.
- **Batches do not hold several shard locks.** Only Views and ordered Finds
  read several keys atomically, and they hold `writeMu`.
- **The Put-time bloom test moves to resolve time**, so a Put reads nothing
  that a flush writes.

## Limits

- TLC results are for the thread, key and write counts in the table.
- The Lean proofs are about the data rules and lock ranks, not about
  interleavings; the two are connected by the rules they share (D1 to D5,
  W1 to W4, C1 to C4, L1 to L4), not by a mechanical refinement proof.
- Fairness is assumed for mutex acquisition (Go's mutex hands off to a
  waiter that has waited 1ms) everywhere except the flusher's own wait for
  `flushMu`.
- See section 12 of `NEW_LOCKING.md` for what is out of scope.
