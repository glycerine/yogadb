# Sessions: one handle per goroutine (`SessionPerGoro`)

Status: built (steps 1 to 7 of section 10: 160fc9b through bc9924d). Still to do: only what is marked later (the watchdog of section 7, section 9).

## 1. The problem

Every recent deadlock found by the audits has the same shape. A goroutine
holds something the database gives it, and then calls back into the
database for something that waits for that same thing to be released:

- A View, held by the caller, against a call that waits for every View
  to close: Sync, the maintenance operations, any path that takes the
  exclusive `Lock()`.
- A WriteTx (flushMu, writeMu and every write stripe), against a call that
  waits for writers or for flushMu.
- A Merge callback (one write stripe and the key lock), against a call
  that sweeps the write stripes.

The code cannot see the cycle. `*FlexDB` does not know which goroutine is
calling, or what that goroutine already holds. Go has no goroutine-local
storage, and a callback can always capture `db` and call it again. The
lock code has grown escape hatches for some of these cases: the
GraceYield handoff, counted `flushAwaited` waiters, `memtableHardCap` with
`ErrMemoryFull`. The model checking keeps finding more.

A **session** gives the database the missing fact. Its type is
`SessionPerGoro`, made by `db.NewSessionPerGoro()`: the name says that it
belongs to one goroutine. The rest of this document says "Session" for
short. Each goroutine gets its own Session from the database, and every
data operation is a method on it.
The Session records what its goroutine has open: a View, a WriteTx, or a
Merge callback that is running. A call that would wait for one of those
returns `ErrNestedTx` at once, instead of hanging.

Enforcement is honor-based. The rule "each goroutine uses its own Session,
never another goroutine's" is a strongly worded doc comment. A debug mode,
switched on by `YOGADB_SESSION_DEBUG=1`, checks the rule itself (section 7).

## 2. Evidence: which nested calls hang today

### 2.1 Measured

A throwaway test (`zz_nest_test.go`, kept at
`/mnt/oldrog/tmp/claude-1000/s/627738340644/scratchpad/zz_nest_test.go`) ran
each inner call inside each outer context on a fresh database. It used the
default Config and 50 keys with 300-byte values already put. A call that
took more than 3 s counted as a hang. Nothing else was running. In
particular, no maintenance call was pending from another goroutine. The
cases that hang only under concurrency are listed in 2.2.

The outer contexts:
- `ViewAfterPut` is a View whose fn Puts first.
- `Update` is a shared WriteTx whose fn Puts through `rw` first.
- `MergeCB` is inside `db.Merge`'s callback.
- `OpenIter` is a `BeginView` with an iterator open.

| inner call (on `db`) | View | ViewAfterPut | Update | MergeCB | OpenIter |
|---|---|---|---|---|---|
| Get | ok | ok | ok | ok | ok |
| GetKV+Close | ok | ok | ok | ok | ok |
| Find Exact | ok | ok | ok | ok | ok |
| Find GTE (ordered) | ok | ok | ok | ok | ok |
| Put | ok | ok | **hang** | ok | ok |
| Put large value | ok | ok | **hang** | ok | ok |
| Delete | ok | ok | **hang** | ok | ok |
| Merge (another key) | ok | ok | **hang** | ok | ok |
| Batch.Commit | ok | ok | **hang** | **hang** | ok |
| Batch.Commit, batch holds an error | **hang** | **hang** | **hang** | **hang** | **hang** |
| Batch.CommitGetMetrics | **hang** | **hang** | **hang** | **hang** | **hang** |
| View | ok | ok | ok | ok | ok |
| BeginView + Close | ok | ok | ok | ok | ok |
| Update | ok | ok | **hang** | **hang** | ok |
| Sync | **hang** | **hang** | **hang** | **hang** | **hang** |
| LenApprox | ok | ok | ok | ok | ok |
| LenExact | ok | ok | **hang** | **hang** | ok |
| SessionMetrics | **hang** | **hang** | **hang** | **hang** | **hang** |
| CumulativeMetrics | ok | ok | **hang** | **hang** | ok |
| CheckIntegrity | **hang** | **hang** | **hang** | **hang** | **hang** |
| DeleteRange | **hang** | **hang** | **hang** | **hang** | **hang** |
| Clear | **hang** | **hang** | **hang** | **hang** | **hang** |
| VacuumVLOG | **hang** | **hang** | **hang** | **hang** | **hang** |
| VacuumKV | **hang** | **hang** | **hang** | **hang** | **hang** |

Sync hangs in every row: 50 keys were already in the memtable. With an
empty memtable and nothing frozen, Sync in a View can return.

### 2.2 Conditional hangs (modeling brief, `~/trash/modeling-brief.md`)

These cells read "ok" above, but hang when something else happens at the
same time:

- **D-2: View or ordered Find inside an Update, while any `Lock()` caller
  is pending.** The Update holds flushMu. The `Lock()` caller holds
  viewTurn and viewGate and waits for flushMu. The nested View waits at
  viewTurn. The whole database deadlocks.
- **D-9 and the rule documented at `tx.go:1140`: a nested View or ordered
  Find inside a View, while a maintenance call is pending.** The
  maintenance call holds viewTurn and waits for the outer View, and the
  inner View waits at viewTurn. D-9 has the View's own Put kick
  auto-vacuum, which is then the maintenance call.
- **D-3: Put, Delete, Merge or Batch.Commit inside a View while a snapshot
  or restore is active.** `writerNeedsExclusive` routes the write to
  `lockSnapshotWriter`, which takes `Lock()` and so waits for the caller's
  own View.
- **A Put with the memtable full and no View open takes `makeRoom` →
  `lockMaint`.** That is fine for a lone caller, but inside an Update it
  hangs (the Update row above). Inside a View it gets `ErrMemoryFull` past
  `memtableHardCap` (fefd7d5).
- **D-8: a Merge callback that Puts or Merges the same key.** The key lock
  is a spin lock, already held by the caller.
- **The exclusive WriteTx** (taken when `AutoVacuumPct > 0`, a snapshot is
  active, and so on) holds the full `Lock()`. Inside it, even a `db.Get`
  that falls back to the stripe path waits.

### 2.3 Misuse of a handle, the same class (brief)

- D-28: `ReadOnlyTx.Close` twice drives the epoch counter to -1, and then
  grace periods can end under a live reader.
- D-31: a `ReadOnlyTx` used after Close reads outside its snapshot, and
  races memtable reuse.
- D-30: a `KVcloser` from inside a View, Fetched after the View closed,
  reads the VLOG with no gate.
- D-7: a Merge callback that panics and is recovered leaks the write
  stripe.

A Session tracks open handles anyway, so it gives these a natural home:
"closed" flags and owner checks.

## 3. The API

```go
// A SessionPerGoro is one goroutine's handle on the database. Every
// read, write, transaction and maintenance call is a method on it.
//
// EACH GOROUTINE MUST USE ITS OWN SESSION. Never share a Session between
// goroutines, never hand one to another goroutine, and never use two
// Sessions in one goroutine to get around the nesting rules below. If
// you do, you will get deadlocks: the database learns from the Session
// what its goroutine already holds, and with a borrowed Session it cannot
// know, and will wait for you. Set YOGADB_SESSION_DEBUG=1 (or
// yogadb.SessionDebug = true) to check this at run time.
type SessionPerGoro struct { ... }

func (db *FlexDB) NewSessionPerGoro() *SessionPerGoro
func (s *SessionPerGoro) Close() error   // errors if a tx is still open
```

**On `*FlexDB`:** `OpenFlexDB`, `AllowReads`, `NewSessionPerGoro`, `Close`.
Nothing else. No back compatibility: every data and maintenance method
moves onto `*SessionPerGoro`.

**On `*SessionPerGoro`:**
- Reads: `Get`, `GetKV`, `Find`, `FetchLarge`, `LenApprox`,
  `LenApproxBigSmall`, `LenExact`, `LenBigSmallExact`.
- Writes: `Put`, `Delete`, `Merge`, `NewBatch`.
- Transactions: `View`, `BeginView`, `Update`, `BeginUpdate`.
- Durability and maintenance: `Sync`, `DeleteRange`, `Clear`,
  `VacuumVLOG`, `VacuumKV`, `CheckIntegrity`.
- Snapshots: `BeginSnapshot`, `EndSnapshot`, `InjestSnapshotWAL`.
- `MergeFrom`, `MergeFromWithOptions`: the destination's Session; the
  source `*FlexDB` is read through internal calls.
- Metrics: `CumulativeMetrics`, and `SessionMetrics` **renamed to
  `MetricsSinceOpen`**, because "session" now means the handle.

**Transactions, batches, iterators and closers carry their Session.**
`ReadOnlyTx`, `WriteTx`, `Batch`, `Iter` and `KVcloser` record the Session
that made them. Their methods change Session state (open/closed) and check
it.

**`db.Close()` stays on `*FlexDB`.** Close takes the full lock. Called
from a goroutine whose Session has a transaction open, it waits for
itself, as it does today. The Session cannot help there without a
registry, so: it is documented, and debug mode checks it (section 7).
Close marks the database closed. Every Session call after that returns
`ErrClosed`, which also closes the use-after-Close class (D-62, D-65) at
the API boundary.

**Session lifetime.** `NewSessionPerGoro` is cheap: it allocates a small
struct and touches no lock and no registry outside debug mode. A server
that starts a goroutine per request makes a Session per request.
`SessionPerGoro.Close` marks the Session done; later calls return
`ErrClosed`. If a transaction is still open it returns an error naming it
(debug mode panics). Outside debug mode, a Session that is never closed costs only its memory.

## 4. Session state and the nesting rules

```go
type sessOp uint8 // opView, opBeginView, opFind, opTxView, opUpdate,
                  // opBeginUpdate, opMerge, opKinds

type SessionPerGoro struct {
	db     *FlexDB
	open   [opKinds]int32 // what is open, counted by kind: any depth
	wtx    *WriteTx       // the open WriteTx, if any
	closed bool
	dbg    *sessionDebug  // debug mode only: goid, and the open
	                      // operations in order with their stacks
	// later: preferred read and write stripe, scratch buffers (section 9)
}
```

The fields are plain, not atomic: one goroutine owns the Session. A check
on the hot path is a load of one counter (`open[opMerge]` on every call),
and costs no allocation (`TestSessionNoAllocs`). Counts, not a stack:
Views nest to any depth, as helper functions open them, and a
`BeginView` may close out of order. Only debug mode keeps the order, for
its messages ("Sync inside View > Update > Merge callback").

### 4.1 The rules

There are two kinds of wait behind every hang in section 2:

- **Waits for Views:** the exclusive `Lock()`, `lockMaint`,
  `lockSnapshotWriter`, and the flush grace period that Sync runs
  (`doFlushHeld`'s G2 loop).
- **Waits for writers:** a write stripe (`lockWrite`), a sweep of the
  writers (`lockStopWriters`, `sweepW`), and flushMu (a WriteTx begin).

| Session holds | allowed | `ErrNestedTx` |
|---|---|---|
| nothing | everything | nothing |
| a View (or several) | reads; Find, ordered too; nested View/BeginView (4.4); Put, Delete, Merge, Batch.Commit, unless the write would need the exclusive lock (4.2) | Update, BeginUpdate, Sync, CommitGetMetrics, MetricsSinceOpen, CheckIntegrity, DeleteRange, Clear, Vacuum*, snapshot calls, MergeFrom; a write that would need the exclusive lock |
| a WriteTx | View and BeginView, backed by the WriteTx (4.3); the calls the WriteTx offers, handed to it (4.3): Get, GetKV, Find, FetchLarge, Put, Delete, Merge, DeleteRange, Clear, LenApprox, LenExact and their BigSmall forms | Update, BeginUpdate, Batch commit, Sync, metrics, CheckIntegrity, Vacuum*, snapshot calls, MergeFrom |
| a Merge callback | nothing: the callback is a function of the old value | every Session call |

Two decisions are built into this table:

- **Update inside a View becomes an error.** Today it works, through the
  GraceYield handoff (aa60d9f, ae2adfb, 429866a). You never intended it.
  Making it an error in the same Session costs nothing. Across two
  goroutines it is a user error (section 8), so the machinery that makes
  it work can go (step 7 of section 10).
- **Inside a WriteTx, the Session hands its calls to the WriteTx.** The
  WriteTx already holds what those calls would wait for: writeMu and every
  write stripe, or the whole lock in exclusive mode. Its own methods know
  that. `WriteTx.LenExact` (`tx.go:574`) reads `liveCounts()` with no lock,
  where `FlexDB.LenExact` takes `lockStopWriters` and so waits for its own
  tx. Only calls that would really nest stay errors (4.3).

### 4.2 Where the checks go

**Static checks, at API entry.** The table above, per method: a View-held
Session calling Sync gets `ErrNestedTx` before anything is locked.

**Dynamic checks, at the lock.** Some calls wait for Views only in some
states:
- a Put while a snapshot is active (`lockSnapshotWriter`);
- an exclusive WriteTx or Sync (`sharedTxOK`, `sharedSyncOK`);
- a full memtable (`makeRoom`);
- CommitGetMetrics;
- a Batch with an error.

The Session is passed down to the internal function that decides, and
`s.mayWaitForViews()` is called just before the exclusive lock. It returns
`ErrNestedTx` if the Session holds a View, a WriteTx or a Merge callback.
The survey found these sites taking a view-waiting or writer-waiting lock
on behalf of a caller:

- `lockSnapshotWriter`: `db.go:500, 4490, 5351, 5394, 5536, 6143`;
  `tx.go:1046, 1174`; `snapshot.go:551, 560`.
- `lockMaint`: `db.go:2407, 3083, 3456, 3890, 4196, 8100`;
  `memtable_shared.go:374` (makeRoom), `720` (auto-vacuum);
  `snapshot.go:470`; `snapshot_lifecycle.go:672, 815`.
- `topMutRW.Lock()`: `db.go:2624, 6789, 7156`; `memtable_frozen.go:162`;
  `merge.go:700-701`; `snapshot_lifecycle.go:676, 755`.
- `lockStopWriters`: `db.go:1043` (Batch), `1984` (LenExact), `2779`
  (CumulativeMetrics); `memtable_shared.go:707`.
- `syncShared`: `db.go:4190`. `beginSharedTx`: `tx.go:1041, 1171`.

Those in the flusher, auto-vacuum goroutine or Close run with no Session,
and pass `nil`: they never return `ErrNestedTx`.

**Two fixes that need no Session, done on the way:**
- A Batch that holds an error returns it before taking any lock (D-4).
  Today it takes the exclusive lock only to return the error.
- The shared Merge defers `endWrite`, so a callback panic no longer leaks
  the write stripe (D-7). The Merge count is taken off by defer too.

### 4.3 A Session with a WriteTx open behaves like a connection in a transaction

While `s.wtx != nil`, `s.Get(k)` is `s.wtx.Get(k)`, `s.Put(k, v, t)` is
`s.wtx.Put(k, v, t)`, and so on for every call that `WriteTx` offers.
Reads see the transaction's own writes. Writes become part of the
transaction, and are rolled back with it. This works the same in shared
and exclusive mode, because the WriteTx methods already deal with both.
This is how a SQL connection behaves with an open transaction, so it
should surprise nobody. It also removes a class of mistakes: a Put
through the Session instead of `rw` no longer hangs, and is not lost.

**View and BeginView are allowed, as a read-only face of the WriteTx.**
A real View here would be the D-2 cycle. The WriteTx holds flushMu, a
pending `Lock()` caller holds viewTurn and viewGate and waits for
flushMu, and the new View waits at viewTurn: the whole database
deadlocks. So the View opens no real View. `s.View(fn)` and
`s.BeginView()` return a `ReadOnlyTx` backed by the WriteTx (a field
`w *WriteTx`; its methods call the WriteTx's read methods). It takes no
viewTurn or viewGate, and registers no MVCC reader. It needs none of
them: the WriteTx already reads consistently, with the writers stopped,
and sees its own writes. So the View sees the transaction's writes up to
each read, as every other read through the Session does. It does not see
a frozen snapshot of the moment it opened. Code that wants that snapshot
should take its View before the Update.
- **Lifetime:** a backed `ReadOnlyTx` is closed with its WriteTx, as its
  iterators are: Commit or Rollback closes it, and later use returns
  `ErrTxClosed`. Closing it first changes nothing in the WriteTx.
- **Inside such a View,** the Session still holds the WriteTx, so the
  WriteTx rules apply: reads and writes go to the WriteTx. A View nested
  in it is backed by the same WriteTx.

Calls with no WriteTx counterpart return `ErrNestedTx`:
- **Update, BeginUpdate:** transactions do not nest.
- **Batch commit:** forbidden in a WriteTx Session. Alternative: apply
  the Batch's writes to the WriteTx. It's possible, but nobody needs it
  yet.
- **Sync:** `Commit` makes the tx durable.
- **Metrics, CheckIntegrity, Vacuum*, snapshot calls, MergeFrom.**

None of these have a void result, so nothing has to panic (section 6).

### 4.4 A nested View rejoins the group (replaces the "no nested View" rule)

Today a View inside a View can deadlock (2.2, D-9). The inner one passes
the turnstile, `viewTurn`, and a maintenance call waiting for the outer
View holds the turnstile. With a Session the database knows the caller is
already in the view group: `s.viewsOpen() > 0` (its View, BeginView and
Find counts) means `viewCount > 0` and
`viewGate` is held on the group's behalf, and it cannot be released before
the outer View closes. So the inner View skips the turnstile:

```go
func (l *dbLocks) rejoinView() { // caller's Session already holds a View
	l.viewMu.Lock()
	l.viewCount++ // > 1: viewGate is already held for the group
	l.viewMu.Unlock()
}
```

This is safe for three reasons:
- The group cannot be empty while the outer View is open.
- The nested View adds no new wait for the waiting maintenance call: it
  is in the same goroutine as the outer View, and opened inside it.
- Its MVCC registration (`beginSnapshot`) never blocks.

A `BeginView` handle may outlive the outer View. The count stays correct,
because rejoining is decided at entry only, and each View still
decrements once.

The same applies to `SessionPerGoro.Find` with an ordered modifier. It
opens a View internally, so it rejoins when the Session holds one. That answers
the internal-`BeginView` question: **Find needs no bypass.** It is a
Session method, it opens its internal View through the Session
(`s.beginView`), and it gets the rejoin for free. Only goroutines with no
user Session (the flusher, auto-vacuum, the snapshot builder, `MergeFrom`'s
reads of its source) call the unexported functions directly, as they do
today.

Checked in the models (built): `ViewGate.tla`'s Views nest to `MaxNest`
per goroutine, by `NMu` and `VRejoin` (viewMu, count + 1, no turnstile).
`ViewGate_Live_nested` passes; `ViewGate_Bug_nestturn_live`, nested Views
through the turnstile as before, fails `NestedOpens` (D-9); the invariants
`NestedNeverWaits` and `RejoinInGroup` hold in `ViewGate_nested`, with
every other ViewGate invariant (201,400,066 states). This is
the one change to the lock protocol in this plan.

Its cost, found by `ViewGate_LiveAll_nested`: a goroutine that always
opens its next View before it closes its last never leaves the group, and
keeps maintenance out for as long as it does, as one View left open does.
Other goroutines' new Views still wait at the turnstile. `FairAll` assumes
every goroutine at times has no View open.

## 5. Handles: closed flags and owner links

- **`ReadOnlyTx`** gets `s *SessionPerGoro` and `done bool`.
  - `Close` is idempotent (D-28): the second call does nothing (debug mode
    panics, since it is a bug).
  - Every method checks `done` and returns `ErrTxClosed` (D-31). Methods
    that cannot return an error (`Len*`, `NewIter`, Ascend/Descend) panic
    with a clear message, as `WriteTx.checkOpen` already does
    (`tx.go:295`).
  - `View` and `BeginView` count 1 in `s.open`; Close (or the end of
    `View`) takes it off.
- **`WriteTx`**: `s.wtx` is set at begin and cleared at Commit or
  Rollback. `checkOpen` exists already.
- **`KVcloser` with `lockHeld`** links to its tx. `Fetch` after the tx
  closed returns `ErrTxClosed` (D-30), instead of reading the VLOG with no
  gate.
- **`Iter`** links to its tx. The tx's Close already closes its
  iterators. Debug mode checks the owner.
- **`Batch`** links to its Session. `Commit` runs the Session checks.
- **Merge**: `opMerge` counted around the callback, taken off by defer,
  so a callback that panics leaves the session clean (4.2).

## 6. Errors

```go
var ErrNestedTx = errors.New("yogadb: call would wait for this session's own open transaction")
var ErrTxClosed = errors.New("yogadb: transaction is closed")
var ErrClosed   = errors.New("yogadb: database or session is closed")
```

`ErrNestedTx` is wrapped with what was called and what is open:
`fmt.Errorf("%w: Sync inside View", ErrNestedTx)`. In debug mode the
message adds the stack where the open transaction began.

No Session method needs to panic for nesting. The calls with no error
result (`LenApprox`, `LenExact` and their BigSmall forms) are allowed in
every state: lock-free with a View open, handed to the WriteTx with one
open. Inside a Merge callback every call is refused, so those four get an
error result too: the callback holds a write stripe, and `LenExact`
would wait for it. The tx-level methods that panic on a closed tx today
(`WriteTx.checkOpen`) keep doing so.

## 7. Debug mode

```go
// SessionDebug turns on run-time checks of Session use. It is set from
// YOGADB_SESSION_DEBUG=1 at init; tests may set it directly. A Session
// reads it once, at NewSessionPerGoro.
var SessionDebug bool

func init() { SessionDebug = os.Getenv("YOGADB_SESSION_DEBUG") == "1" }
```

`s.debug` is copied at `NewSessionPerGoro`, so a test that flips the variable
does not tear Sessions that already exist. With it on:

1. **Owner.** `s.goid = goroNumber()` at `NewSessionPerGoro`. Every method of a
   Session, tx, Batch, Iter or KVcloser compares `goroNumber()` with it
   and panics with both goroutine numbers on a mismatch. This catches a
   Session or handle passed to another goroutine. `goroNumber` costs about
   1 µs (`runtime.Stack`), acceptable in debug mode only.
2. **One goroutine, two Sessions.** A registry (mutex-guarded map from
   goid to Sessions; entries removed at `SessionPerGoro.Close`, and by
   `runtime.AddCleanup` if a Session is dropped unclosed). At every check
   of 4.2, the check runs over all of this goroutine's Sessions, not just
   the caller's. This catches a second Session opened to get around the
   rules.
3. **Where it opened.** Each open View or WriteTx records `thisStack()`,
   which goes into `ErrNestedTx` messages and the panics above.
4. **`db.Close` from a goroutine holding a transaction.** Close looks up
   its own goroutine's Sessions in the registry and panics if any has
   something open.
5. **Watchdog (optional, later).** A wait for Views that lasts more than
   N seconds logs the open Views' stacks, from the registry. This is the
   only help for the cross-goroutine case, which no identity check can
   see: a View's fn starts a goroutine, which Updates on its own Session,
   and the fn waits for it.

## 8. Waits across goroutines: a user error

**Decided (2026-12-14): a transaction that waits for another goroutine's
database call is a user error.** A View's fn that starts a goroutine, and
waits for it while that goroutine runs Update, Sync or maintenance on its
own Session, waits for itself through the other goroutine. No identity
check can see that. The Session and View documentation says so: inside a
transaction, do not wait for another goroutine's database call.

**What this was to allow: removing the WriteTx part of the GraceYield
machinery. Surveyed in step 7 (2026-12-15), and kept.** The plan's
premise was that the WriteTx's counted-waiter path in `beginSharedTx`
(`lockFlushWaiter` with a View open, the flusher's yield to it, the
`ErrMemoryFull` failure when a frozen memtable waits for a View) exists
only for an Update inside its own goroutine's View. It does not. It also
lets an Update on one goroutine begin while another goroutine's View is
open and the flusher is waiting out that View's grace period. With the
path turned off, `TestUpdateWhileViewOpenBehindFlush` and
`TestUpdateWhileViewOpenWithSyncWaiting` hang: their goroutine holds the
View until the Update returns. A program that does not wait would not
hang, but its Update would wait for as long as the other goroutine kept
its View open, against MVCC.md's "writers never wait for readers". So it
stays, and step 7 restated why: the comments, the tests (renamed from
`TestUpdateInsideView*`) and `ViewGate.tla`'s `TxBegins` now speak of
another goroutine's View, not the Update's own.

The survey also checked the audit findings (~/trash/modeling-brief.md)
against the rules. Fixed with tests: D-2, D-3, D-4, D-7, D-9, D-28, D-30,
D-31. Now `ErrNestedTx`: D-1, D-5, D-6, D-8. D-65: calls after Close
return `ErrClosed`; calls in flight during Close still race. The others
(lock fairness, durability, crash safety, data races) are outside this
plan.

## 9. Later, once Sessions exist

- **Stripe affinity.** A Session can remember the read and write stripes
  it last used and try them first, which saves probes under contention
  (`stripeProbes`).
- **Scratch buffers.** Reused per Session, for `GetAnySizeAppend`-style
  calls and Batch encoding.
- **Per-Session metrics.**

## 10. Build order

1. **Mechanical move.** Add `SessionPerGoro` and `NewSessionPerGoro`/`Close`. Move every
   public method of section 3 onto `*SessionPerGoro`, the body staying a
   `*FlexDB` method (unexported) that takes `s`. Rename `SessionMetrics` →
   `MetricsSinceOpen`.
   - Update the callers: 17 non-test sites in the root package, about
     1,500 test call sites (mostly `db.Put(`/`db.Get(`/`db.View(`; a
     script rewrites them to a Session made at the top of each test), and
     the packages that import yogadb: `cmd/{yload,yview,ymerge_into,yogabench}`,
     `load_yogadb`, `ramflextree`. `bench/` is its own module with its own
     copy, and is left alone.
   - Tests that start goroutines get one Session per goroutine. Running
     the suite with `YOGADB_SESSION_DEBUG=1` finds the ones the script got
     wrong, once step 4 exists. So step 4's owner check is built early, in
     this step.
   - No behaviour changes in this step. The full suite is green.
2. **State and checks.** The Session fields, the static table (4.1), the
   dynamic `mayWaitForViews` at the sites of 4.2, `ErrNestedTx`, and the
   two fixes (D-4, D-7). Handles (section 5): idempotent Close, closed
   checks, owner links.
3. **Nested Views.** Rejoin (4.4), and the View backed by a WriteTx
   (4.3). `rejoinView` for nested View, BeginView and ordered
   Find, after the TLA change to `ViewGate.tla` passes.
4. **Debug mode (section 7)**, items 1 to 4.
5. **Tests.**
   - The matrix of 2.1 becomes a permanent test. Every cell must be "ok"
     or `ErrNestedTx`, never a hang. Each conditional case of 2.2 gets a
     test that forces its condition: a pending maintenance call (D-2,
     D-9), an active snapshot (D-3), a full memtable, an exclusive
     WriteTx.
   - Debug-mode tests: a Session used from another goroutine; a second
     Session in one goroutine; Close with a transaction open.
   - Existing tests that nest on purpose (`TestUpdateWhileViewOpen*`,
     `TestPutInsideViewFullMemtable`) are rewritten: either to expect
     `ErrNestedTx`, or to use two goroutines where the cross-goroutine
     path is the point.
6. **Docs.** README API section; the View and Update doc comments (D-69's
   stale ones go); MVCC.md and NEW_LOCKING.md where they state the
   nesting rules; `formal/README.md` (Views nest only by rejoining).

7. **Remove the WriteTx yield machinery (section 8).** Survey first, then
   change the code and the TLA models together, and re-run the model
   checks. One commit. Done as a survey and a restatement: the machinery
   is kept (section 8).

Step 1 is large but mechanical. Steps 2 and 3 are the substance. Each
step is its own commit, with the suite green after each.
