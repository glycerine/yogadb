------------------------------ MODULE ViewGate ------------------------------
(***************************************************************************)
(* The top of the lock order as the code has it since MVCC.md step 3c      *)
(* (locks.go), where Views read the memtable at a snapshot: the turnstile  *)
(* viewTurn, viewMu with viewCount, viewGate, flushMu with flushWaiting,   *)
(* flushAwaited and the yield of whoever is flushing, writeMu with the     *)
(* write-stripe sweep, and the grace period that a frozen memtable's       *)
(* install waits for.                                                      *)
(*                                                                         *)
(* MVCC.tla models the design of MVCC.md section 2, which removed the     *)
(* turnstile and the view group: there maintenance sets a flag and        *)
(* readers back out. The code kept them (step 3c: "it keeps the exclusion *)
(* a lock"), and until this module nothing modelled what it kept.         *)
(* GraceYield.tla has the grace period's yield, with one flusher and      *)
(* nobody else at flushMu. Each constant below is a bug that lived in the *)
(* gap; the value given is the bug, the other one is the code now.        *)
(*                                                                         *)
(*   IdleTickExclusive = TRUE. The flusher took the exclusive lock on     *)
(*   every tick that found nothing to rotate (cd419e7 to 8f0f57b; in      *)
(*   snapshot mode until 7fd0427). Lock holds the turnstile while it      *)
(*   waits for viewGate, so with one View open no View opened until that  *)
(*   one closed. Parked there it held viewGate with no View open and no   *)
(*   maintenance to do, which a WriteTx's begin takes for a View          *)
(*   (viewsOpen is a TryLock of viewGate): the transaction began over a   *)
(*   frozen memtable (TxRange.tla has what that broke).                   *)
(*                                                                         *)
(*   WritersHoldTurn = TRUE. Rule T1 of NEW_LOCKING.md: a Put that waits  *)
(*   for a write stripe, and an operation that waits for writeMu, holds   *)
(*   the turnstile while it waits. Right when a view group stopped the    *)
(*   writers. Here it made every View wait for whoever the writer waited  *)
(*   for: a WriteTx, for its whole length (fixed in 1e9974c).             *)
(*                                                                         *)
(*   WaiterCountsFirst = FALSE. A WriteTx begun with a View open takes    *)
(*   flushMu as a waiter, counted in flushAwaited, and whoever is waiting *)
(*   out that View in a grace period lets it in. It counted itself only   *)
(*   after flushWaiting cleared, and a second caller of lockFlush queued  *)
(*   behind the grace period keeps flushWaiting set (a Sync then; now a   *)
(*   tick behind a Sync's own flush, or a WriteTx begun with no View      *)
(*   open): an Update inside a View waited for its own View (fixed in     *)
(*   429866a).                                                            *)
(*                                                                         *)
(*   TxWaitsGrace = TRUE. A WriteTx's begin, told no View was open,       *)
(*   installed what it found or made frozen after a grace period it       *)
(*   waited for (flushGrace), holding flushMu and with the writers        *)
(*   stopped. A View opened since it asked is a reader that grace period  *)
(*   waits for (429866a).                                                 *)
(*                                                                         *)
(*   SpareWaitsGrace = TRUE. Sync's swapToSpare waited out a grace period *)
(*   holding flushMu, with no yield (429866a).                            *)
(*                                                                         *)
(*   EmptyNeedsGrace = TRUE. The empty memtable that swapToSpare rotates  *)
(*   was dropped only after a grace period, which there is nothing for    *)
(*   (73a35da).                                                           *)
(*                                                                         *)
(*   SyncNeedsRotation = TRUE. Sync waited for a rotation after its call. *)
(*   If a maintenance operation flushed the memtable in place first, no   *)
(*   rotation came, and Sync did not return (73a35da).                    *)
(*                                                                         *)
(*   SyncCountsOwn = FALSE. Sync took "nothing frozen" for "what I       *)
(*   started with is installed", and took flushMu with lockFlush. With   *)
(*   its own memtable installed by someone else, and a flusher waiting   *)
(*   out a View before the install of the next one, it queued behind     *)
(*   that flusher, which lets flushMu go to a counted waiter only, and   *)
(*   returned when the View closed (SyncReturnsWhenDone). Now it is      *)
(*   counted, and takes flushMu ahead of the waiters still, as that      *)
(*   flusher does (lockFlushAhead); it knows its own memtables (ydata:   *)
(*   their identity and clearGen in the code), and flushes no other.     *)
(*                                                                         *)
(* MaxStarts bounds how many operations that take flushMu ahead of the    *)
(* waiters start: the flusher's ticks, the Syncs, the WriteTxs. 0 is no   *)
(* bound. Ahead means what it says: a waiter (a maintenance operation, an *)
(* Update begun with a View open) gets flushMu when nobody ahead wants   *)
(* it, and a stream of those that never lets up holds it off for ever.    *)
(* ViewGate_Known_storm_live.cfg and ViewGate_Known_tickstorm_live.cfg    *)
(* state that. With a bound the waiter gets in whatever the ones ahead    *)
(* do and wherever they are when they stop. In the code the stream has    *)
(* gaps: the tick comes 5 seconds apart, and against four goroutines in a *)
(* loop of Updates a VacuumKV waited 42ms at most.                        *)
(*                                                                        *)
(* InitActive lets a run start with writes in the active memtable: what a *)
(* writer would have put there, without the writer, for the configs that  *)
(* bound the starts and have none.                                        *)
(*                                                                         *)
(* MaintHoldsTurn is the turnstile's remaining use: FALSE lets Views that *)
(* keep joining hold maintenance off for ever. TxMayNeedX = TRUE admits   *)
(* the states in which a WriteTx needs the exclusive lock (sharedTxOK     *)
(* false): inside a View it then waits for that View, a limit of the      *)
(* design that ViewGate_Known_txexclusive.cfg states.                     *)
(*                                                                         *)
(* Threads: Views (open, stay open as long as the caller likes, close),   *)
(* writers (Put), stoppers (Batch commit, LenExact: stop the writers),    *)
(* maintenance operations (dbLocks.Lock), WriteTxs (beginSharedTx to      *)
(* endSharedTx), flushers (doFlush on a tick) and Syncs (syncShared).     *)
(* doFlush is run by all of the last three. The write stripes are the     *)
(* abstract lock that StripedLock.tla implements. Not here: the read      *)
(* stripes and the fast gate, and the data (MVCC.tla, TxRange.tla):       *)
(* active and frozen say only whether each memtable holds anything.       *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS Views, Writers, Stoppers, Maints, Txs, Flushers, Syncers, Group, None,
          IdleTickExclusive,   \* a tick that finds nothing to flush takes the exclusive lock
          WritersHoldTurn,     \* a waiting writer or stopper holds the turnstile (T1)
          MaintHoldsTurn,      \* Lock holds the turnstile while it waits for viewGate
          FlusherMayNeedX,     \* the database may be in a state that keeps the exclusive
                               \* path (a snapshot's root to publish, a memtable that
                               \* cannot rotate, an auto-vacuum that is due)
          TxMayNeedX,          \* a WriteTx may find that it needs the exclusive lock
          WritersAdvanceGrace, \* the writers' reclaim starts and ends grace periods too
          WaiterCountsFirst,   \* lockFlushWaiter counts itself before it waits for flushWaiting
          TxWaitsGrace,        \* a WriteTx that saw no View waits out a grace period, writers stopped
          SpareWaitsGrace,     \* swapToSpare waits out a grace period holding flushMu
          EmptyNeedsGrace,     \* an empty frozen memtable is dropped only after a grace period
          SyncNeedsRotation,   \* Sync is done only after a rotation
          SyncCountsOwn,       \* Sync waits for its own memtables only, counted in flushAwaited
          MaxStarts,           \* at most so many ticks, Syncs and WriteTxs start; 0: any number
          InitActive,          \* the active memtable may hold writes at the start
          MaxNest,             \* a View's goroutine may open up to so many more Views inside
                               \* it (helper functions nest them to any depth); 0: none
          NestedRejoins        \* ... which rejoin the view group, past the turnstile (SESSIONS.md 4.4)

DoFl  == Flushers \cup Syncers \cup Txs        \* callers of doFlush
Xers  == Maints \cup DoFl                      \* callers of dbLocks.Lock
Procs == Views \cup Writers \cup Stoppers \cup Maints \cup Txs \cup Flushers \cup Syncers

VARIABLES
  pc,
  turn,      \* viewTurn's holder
  vmu,       \* viewMu's holder
  vcount,    \* viewCount
  gate,      \* viewGate's holder: Group for the open view group
  fmu,       \* flushMu's holder
  wmu,       \* writeMu's holder, who also sweeps the write stripes
  wh,        \* writers holding a write stripe
  fwaiting,  \* flushWaiting: one flag, set by every caller of lockFlush
  fawaited,  \* flushAwaited
  yielders,  \* in yieldFlush: flushMu let go, waiting for flushAdmits to move
  active,    \* the active memtable holds writes
  frozen,    \* there is a frozen memtable
  gOn,       \* mvcc.graceOn: a grace period is in progress
  gSet,      \* the readers it waits for: the Views open when the epoch flipped
  gAfter,    \* it began after the frozen memtable's rotation
  gdone,     \* doneE > frozenE, or frozenGraced: the frozen memtable may be installed
  rotOpen,   \* (ghost) the Views open at the frozen memtable's rotation, still open
  g2bad,     \* (ghost) a frozen memtable was installed under one of them
  fx,        \* [DoFl -> this pass of doFlush has work for the exclusive lock]
  tex,       \* [Txs -> it runs with the exclusive lock (sharedTxOK was false)]
  txw,       \* [Txs -> it takes flushMu as a waiter: viewsOpen() said yes once]
  txv,       \* [Txs -> what viewsOpen() told it, the second time]
  tsaw,      \* [Txs -> who held viewGate then] (ghost)
  tbusy,     \* [Txs -> a memtable held something when it looked]
  tph,       \* [Txs -> "peek" | "lock": which of its two acquisitions of flushMu]
  need,      \* [Syncers -> the active memtable it started with has yet to rotate]
  swapped,   \* [Syncers -> its swapToSpare rotated]
  sold,      \* [Syncers -> the Views that swapToSpare's grace period waits for]
  ydata,     \* [Syncers -> where what was written before it still is: "A", "F"; and
             \*  "E": the empty memtable its swapToSpare rotated is still frozen]
  ylook,     \* [Syncers -> which of its acquisitions of flushMu]
  starts,    \* ticks, Syncs and WriteTxs started, if MaxStarts bounds them
  npc,       \* [Views -> its goroutine's nested View opening or closing, if one is:
             \*  "n_none", "n_turn", "n_mu", "n_xmu"]
  nest       \* [Views -> the number of nested Views its goroutine has open]

L1 == <<turn, vmu, vcount, gate>>
L2 == <<fmu, wmu, wh>>
L3 == <<fwaiting, fawaited, yielders>>
M  == <<active, frozen>>
GV == <<gOn, gSet, gAfter, gdone, rotOpen, g2bad>>
TXa == <<fx, tex>>
TXb == <<txw, txv, tsaw, tbusy, tph>>
SY == <<need, swapped, sold, ydata, ylook>>
vars == <<pc, L1, L2, L3, M, GV, TXa, TXb, SY, starts, npc, nest>>

(* starts changes when an operation that goes ahead at flushMu starts, and *)
(* in no other step. The steps below say nothing of it: Begin and NS do.   *)
NS(A) == A /\ UNCHANGED <<starts, npc, nest>>
Begin(A) == /\ MaxStarts = 0 \/ starts < MaxStarts
            /\ A
            /\ starts' = IF MaxStarts = 0 THEN starts ELSE starts + 1
            /\ UNCHANGED <<npc, nest>>
\* A step of a nested View: it changes npc or nest.
NN(A) == A /\ UNCHANGED starts

Rel(p, l) == IF l = p THEN None ELSE l
\* The registered Views. A goroutine with several Views open is one reader
\* here, gone when all have closed: grace periods wait for it at least as
\* long as they wait for any of its Views (each is an ordinary reader to
\* MVCC.tla).
Open == {v \in Views : pc[v] = "v_open" \/ nest[v] > 0}
Goto(p, l) == pc' = [pc EXCEPT ![p] = l]

Init ==
  /\ pc = [p \in Procs |->
            IF p \in Views THEN "v_idle"
            ELSE IF p \in Writers THEN "w_idle"
            ELSE IF p \in Stoppers THEN "s_idle"
            ELSE IF p \in Maints THEN "m_idle"
            ELSE IF p \in Txs THEN "t_idle"
            ELSE IF p \in Syncers THEN "y_idle" ELSE "f_idle"]
  /\ turn = None /\ vmu = None /\ vcount = 0 /\ gate = None
  /\ fmu = None /\ wmu = None /\ wh = {}
  /\ fwaiting = FALSE /\ fawaited = 0 /\ yielders = {}
  /\ active \in (IF InitActive THEN BOOLEAN ELSE {FALSE}) /\ frozen = FALSE
  /\ gOn = FALSE /\ gSet = {} /\ gAfter = FALSE /\ gdone = FALSE
  /\ rotOpen = {} /\ g2bad = FALSE
  /\ fx = [p \in DoFl |-> FALSE] /\ tex = [t \in Txs |-> FALSE]
  /\ txw = [t \in Txs |-> FALSE] /\ txv = [t \in Txs |-> FALSE]
  /\ tsaw = [t \in Txs |-> "none"] /\ tbusy = [t \in Txs |-> FALSE]
  /\ tph = [t \in Txs |-> "peek"]
  /\ need = [y \in Syncers |-> FALSE] /\ swapped = [y \in Syncers |-> FALSE]
  /\ sold = [y \in Syncers |-> {}] /\ ydata = [y \in Syncers |-> {}]
  /\ ylook = [y \in Syncers |-> "first"]
  /\ starts = 0
  /\ npc = [v \in Views |-> "n_none"] /\ nest = [v \in Views |-> 0]

-----------------------------------------------------------------------------
(* The grace period (mvcc.go). A reader registers in the current epoch's   *)
(* parity; a grace period begins when the epoch flips and ends when the    *)
(* readers of the old parity are gone. A frozen memtable may be installed  *)
(* once a grace period that began after its rotation has ended             *)
(* (graceEndedSince(frozenE)): no reader is left that may read FlexSpace   *)
(* at a snapshot below its versions (G2).                                   *)

GEnd  == gOn /\ gSet = {}                     \* the one in progress has drained
GFlip == ~gdone /\ ~(GEnd /\ gAfter) /\ (~gOn \/ GEnd)

\* graceEndedSince(frozenE): its answer, and what it leaves.
PollDone  == gdone \/ (GEnd /\ gAfter) \/ (GFlip /\ Open = {})
PollOn    == IF gdone THEN gOn ELSE IF GFlip THEN Open # {} ELSE gOn /\ ~GEnd
PollSet   == IF gdone THEN gSet ELSE IF GFlip THEN Open ELSE gSet
PollAfter == IF gdone THEN gAfter ELSE IF GFlip THEN Open # {} ELSE gAfter /\ ~GEnd

\* It said no.
PollKeep ==
  /\ gOn' = PollOn /\ gSet' = PollSet /\ gAfter' = PollAfter /\ gdone' = PollDone
  /\ UNCHANGED <<rotOpen, g2bad>>

\* It said yes, and the frozen memtable is installed and dropped.
PollInstall ==
  /\ gOn' = PollOn /\ gSet' = PollSet /\ gAfter' = FALSE /\ gdone' = FALSE
  /\ rotOpen' = {} /\ g2bad' = (g2bad \/ rotOpen # {})
  /\ frozen' = FALSE
  /\ ydata' = [y \in Syncers |-> ydata[y] \ {"F", "E"}]

\* A rotation: the active memtable becomes the frozen one. Every Sync
\* that waited for one has it (db.rotations).
RotBy(empty, who) ==
  /\ frozen' = TRUE /\ active' = FALSE
  /\ gdone' = (empty /\ ~EmptyNeedsGrace) /\ gAfter' = FALSE
  /\ rotOpen' = (IF empty THEN {} ELSE Open)
  /\ UNCHANGED <<gOn, gSet, g2bad>>
  /\ need' = [y \in Syncers |-> FALSE]
  /\ ydata' = [y \in Syncers |->
                 (IF "A" \in ydata[y] THEN (ydata[y] \ {"A"}) \cup {"F"} ELSE ydata[y])
                   \cup (IF y = who THEN {"E"} ELSE {})]

Rot(empty) == RotBy(empty, None)

\* With the exclusive lock: both memtables are flushed where they are,
\* with no rotation and no grace period (no reader is left).
FlushInPlace(a) ==
  /\ frozen' = FALSE /\ active' = a
  /\ gdone' = FALSE /\ gAfter' = FALSE /\ rotOpen' = {}
  /\ UNCHANGED <<gOn, gSet, g2bad>>
  /\ ydata' = [y \in Syncers |-> IF a THEN ydata[y] \ {"F", "E"} ELSE {}]

\* The writers' reclaim (advanceGrace): it ends a grace period that has
\* drained, and begins one.
GAdvance ==
  /\ WritersAdvanceGrace
  /\ \/ /\ gOn /\ gSet = {}
        /\ gOn' = FALSE /\ gdone' = (gdone \/ gAfter) /\ gAfter' = FALSE
        /\ UNCHANGED gSet
     \/ /\ ~gOn
        /\ gOn' = (Open # {}) /\ gSet' = Open
        /\ gAfter' = (frozen /\ ~gdone /\ Open # {})
        /\ gdone' = (gdone \/ (frozen /\ Open = {}))
  /\ UNCHANGED <<rotOpen, g2bad, pc, L1, L2, L3, M, TXa, TXb, SY>>

-----------------------------------------------------------------------------
(* Views: lockView, unlockView. A View passes the turnstile; the first one *)
(* in takes viewGate for the group, holding viewMu while it waits for it.  *)
(* Open, it is a registered reader until it closes.                        *)

(* A goroutine is busy while one of its Views is opening or closing: it   *)
(* can start nothing else then.                                             *)
VBusy(v) == \/ pc[v] \in {"v_turn", "v_mu", "v_cnt", "v_gate", "v_xmu", "v_xcnt", "v_rj"}
            \/ npc[v] \in {"n_turn", "n_mu", "n_xmu"}

(* A goroutine whose nested Views are still open (BeginViews that outlived *)
(* the first) rejoins the group with its next View, as nested ones do.     *)
VStart(v) ==
  /\ pc[v] = "v_idle" /\ ~VBusy(v)
  /\ Goto(v, IF nest[v] > 0 /\ NestedRejoins THEN "v_rj" ELSE "v_turn")
  /\ UNCHANGED <<L1, L2, L3, M, GV, TXa, TXb, SY>>

\* rejoinView: viewMu, the count, no turnstile; viewGate is the group's.
VRejoin(v) ==
  /\ pc[v] = "v_rj" /\ vmu = None
  /\ vcount' = vcount + 1 /\ Goto(v, "v_open")
  /\ UNCHANGED <<turn, vmu, gate, L2, L3, M, GV, TXa, TXb, SY>>

VTurn(v) ==
  /\ pc[v] = "v_turn" /\ turn = None /\ Goto(v, "v_mu")
  /\ UNCHANGED <<L1, L2, L3, M, GV, TXa, TXb, SY>>

VMu(v) ==
  /\ pc[v] = "v_mu" /\ vmu = None
  /\ vmu' = v /\ Goto(v, "v_cnt")
  /\ UNCHANGED <<turn, vcount, gate, L2, L3, M, GV, TXa, TXb, SY>>

VCnt(v) ==
  /\ pc[v] = "v_cnt"
  /\ IF vcount > 0
       THEN /\ vcount' = vcount + 1 /\ vmu' = None /\ Goto(v, "v_open")
       ELSE /\ Goto(v, "v_gate") /\ UNCHANGED <<vcount, vmu>>
  /\ UNCHANGED <<turn, gate, L2, L3, M, GV, TXa, TXb, SY>>

VGate(v) ==
  /\ pc[v] = "v_gate" /\ gate = None
  /\ gate' = Group /\ vcount' = 1 /\ vmu' = None /\ Goto(v, "v_open")
  /\ UNCHANGED <<turn, L2, L3, M, GV, TXa, TXb, SY>>

\* The caller's fn returns, or its ReadOnlyTx is closed: when it likes.
\* Its registration ends (ReadOnlyTx.end).
VClose(v) ==
  /\ pc[v] = "v_open" /\ ~VBusy(v) /\ Goto(v, "v_xmu")
  /\ LET gone == IF nest[v] > 0 THEN {} ELSE {v} IN
       /\ gSet' = gSet \ gone /\ rotOpen' = rotOpen \ gone
       /\ sold' = [y \in Syncers |-> sold[y] \ gone]
  /\ UNCHANGED <<L1, L2, L3, M, gOn, gAfter, gdone, g2bad, TXa, TXb, need, swapped, ydata, ylook>>

\* Rule L5: it waits for viewMu while the group holds viewGate.
VExitMu(v) ==
  /\ pc[v] = "v_xmu" /\ vmu = None
  /\ vmu' = v /\ Goto(v, "v_xcnt")
  /\ UNCHANGED <<turn, vcount, gate, L2, L3, M, GV, TXa, TXb, SY>>

VExit(v) ==
  /\ pc[v] = "v_xcnt"
  /\ vcount' = vcount - 1
  /\ gate' = IF vcount = 1 THEN None ELSE gate
  /\ vmu' = None /\ Goto(v, "v_idle")
  /\ UNCHANGED <<turn, L2, L3, M, GV, TXa, TXb, SY>>

\* Every step of a View but the two its caller decides on.
VMove(v) == VTurn(v) \/ VMu(v) \/ VCnt(v) \/ VGate(v) \/ VExitMu(v) \/ VExit(v) \/ VRejoin(v)
ViewNext(v) == VStart(v) \/ VClose(v) \/ VMove(v)

(* A View opened while the goroutine has one open: View or BeginView      *)
(* inside a View, an ordered Find inside a View, at any depth. With        *)
(* NestedRejoins it rejoins the group (rejoinView); without, it takes      *)
(* lockView's way, past the turnstile, as before SESSIONS.md (D-9). The    *)
(* goroutine does one thing at a time, so one nested View at most is       *)
(* opening or closing; they close in any order (a BeginView may outlive    *)
(* the View it was opened in). viewMu is held for a count change only,     *)
(* with no wait, so its steps are taken as one.                            *)
NStart(v) ==
  /\ nest[v] < MaxNest /\ (pc[v] = "v_open" \/ nest[v] > 0) /\ ~VBusy(v)
  /\ npc' = [npc EXCEPT ![v] = IF NestedRejoins THEN "n_mu" ELSE "n_turn"]
  /\ UNCHANGED <<pc, L1, L2, L3, M, GV, TXa, TXb, SY, nest>>

NTurn(v) ==
  /\ npc[v] = "n_turn" /\ turn = None
  /\ npc' = [npc EXCEPT ![v] = "n_mu"]
  /\ UNCHANGED <<pc, L1, L2, L3, M, GV, TXa, TXb, SY, nest>>

NMu(v) ==
  /\ npc[v] = "n_mu" /\ vmu = None
  /\ vcount' = vcount + 1
  /\ nest' = [nest EXCEPT ![v] = @ + 1] /\ npc' = [npc EXCEPT ![v] = "n_none"]
  /\ UNCHANGED <<pc, turn, vmu, gate, L2, L3, M, GV, TXa, TXb, SY>>

NClose(v) ==
  /\ nest[v] > 0 /\ ~VBusy(v)
  /\ nest' = [nest EXCEPT ![v] = @ - 1] /\ npc' = [npc EXCEPT ![v] = "n_xmu"]
  /\ LET gone == IF pc[v] = "v_open" \/ nest[v] > 1 THEN {} ELSE {v} IN
       /\ gSet' = gSet \ gone /\ rotOpen' = rotOpen \ gone
       /\ sold' = [y \in Syncers |-> sold[y] \ gone]
  /\ UNCHANGED <<pc, L1, L2, L3, M, gOn, gAfter, gdone, g2bad, TXa, TXb, need, swapped, ydata, ylook>>

NExit(v) ==
  /\ npc[v] = "n_xmu" /\ vmu = None
  /\ vcount' = vcount - 1
  /\ gate' = IF vcount = 1 THEN None ELSE gate
  /\ npc' = [npc EXCEPT ![v] = "n_none"]
  /\ UNCHANGED <<pc, turn, vmu, L2, L3, M, GV, TXa, TXb, SY, nest>>

NMove(v) == NTurn(v) \/ NMu(v) \/ NExit(v)
NestedNext(v) == NStart(v) \/ NClose(v) \/ NMove(v)

-----------------------------------------------------------------------------
(* Writers: lockWrite. A stripe at once if no sweep is announced; else the *)
(* slow path, which waits for the sweep to end.                            *)

WStart(w) ==
  /\ pc[w] = "w_idle"
  /\ IF wmu = None
       THEN /\ wh' = wh \cup {w} /\ Goto(w, "w_write")
       ELSE /\ Goto(w, IF WritersHoldTurn THEN "w_turn" ELSE "w_gate") /\ UNCHANGED wh
  /\ UNCHANGED <<L1, fmu, wmu, L3, M, GV, TXa, TXb, SY>>

WTurn(w) ==
  /\ pc[w] = "w_turn" /\ turn = None
  /\ turn' = w /\ Goto(w, "w_gate")
  /\ UNCHANGED <<vmu, vcount, gate, L2, L3, M, GV, TXa, TXb, SY>>

WGate(w) ==
  /\ pc[w] = "w_gate" /\ wmu = None
  /\ wh' = wh \cup {w} /\ turn' = Rel(w, turn) /\ Goto(w, "w_write")
  /\ UNCHANGED <<vmu, vcount, gate, fmu, wmu, L3, M, GV, TXa, TXb, SY>>

WWrite(w) ==
  /\ pc[w] = "w_write"
  /\ active' = TRUE /\ wh' = wh \ {w} /\ Goto(w, "w_idle")
  /\ UNCHANGED <<L1, fmu, wmu, L3, frozen, GV, TXa, TXb, SY>>

WMove(w) == WTurn(w) \/ WGate(w) \/ WWrite(w)
WriterNext(w) == WStart(w) \/ WMove(w)

-----------------------------------------------------------------------------
(* Stoppers: stopWriters (Batch commit, LenExact).                         *)

SStart(s) ==
  /\ pc[s] = "s_idle" /\ Goto(s, IF WritersHoldTurn THEN "s_turn" ELSE "s_wmu")
  /\ UNCHANGED <<L1, L2, L3, M, GV, TXa, TXb, SY>>

STurn(s) ==
  /\ pc[s] = "s_turn" /\ turn = None
  /\ turn' = s /\ Goto(s, "s_wmu")
  /\ UNCHANGED <<vmu, vcount, gate, L2, L3, M, GV, TXa, TXb, SY>>

SWmu(s) ==
  /\ pc[s] = "s_wmu" /\ wmu = None
  /\ wmu' = s /\ turn' = Rel(s, turn) /\ Goto(s, "s_wait")
  /\ UNCHANGED <<vmu, vcount, gate, fmu, wh, L3, M, GV, TXa, TXb, SY>>

SWait(s) ==
  /\ pc[s] = "s_wait" /\ wh = {} /\ Goto(s, "s_work")
  /\ UNCHANGED <<L1, L2, L3, M, GV, TXa, TXb, SY>>

\* A Batch commit writes; a Len does not.
SWork(s) ==
  /\ pc[s] = "s_work"
  /\ active' \in {active, TRUE}
  /\ wmu' = None /\ Goto(s, "s_idle")
  /\ UNCHANGED <<L1, fmu, wh, L3, frozen, GV, TXa, TXb, SY>>

SMove(s) == STurn(s) \/ SWmu(s) \/ SWait(s) \/ SWork(s)
StopperNext(s) == SStart(s) \/ SMove(s)

-----------------------------------------------------------------------------
(* dbLocks.Lock, for a maintenance operation, for doFlush's exclusive path *)
(* and for a WriteTx that needs everyone out. It holds the turnstile from  *)
(* before viewGate until it has flushMu once, and tries flushMu again,     *)
(* keeping viewGate, whenever it finds flushWaiting set.                   *)

XWnf(p) ==
  /\ pc[p] = "x_wnf" /\ ~fwaiting
  /\ Goto(p, IF gate = p THEN "x_await" ELSE IF MaintHoldsTurn THEN "x_turn" ELSE "x_gate")
  /\ UNCHANGED <<L1, L2, L3, M, GV, TXa, TXb, SY>>

XTurn(p) ==
  /\ pc[p] = "x_turn" /\ turn = None
  /\ turn' = p /\ Goto(p, "x_gate")
  /\ UNCHANGED <<vmu, vcount, gate, L2, L3, M, GV, TXa, TXb, SY>>

XGate(p) ==
  /\ pc[p] = "x_gate" /\ gate = None
  /\ gate' = p /\ Goto(p, "x_await")
  /\ UNCHANGED <<turn, vmu, vcount, L2, L3, M, GV, TXa, TXb, SY>>

XAwait(p) ==
  /\ pc[p] = "x_await"
  /\ fawaited' = fawaited + 1 /\ Goto(p, "x_fmu")
  /\ UNCHANGED <<L1, L2, fwaiting, yielders, M, GV, TXa, TXb, SY>>

XFmuAdmit(p) ==
  /\ pc[p] = "x_fmu" /\ fmu = None /\ ~fwaiting
  /\ fmu' = p /\ fawaited' = fawaited - 1 /\ turn' = Rel(p, turn)
  /\ yielders' = {} /\ Goto(p, "x_wmu")
  /\ UNCHANGED <<vmu, vcount, gate, wmu, wh, fwaiting, M, GV, TXa, TXb, SY>>

\* It got flushMu and found flushWaiting set: it lets go and goes round.
XFmuAway(p) ==
  /\ pc[p] = "x_fmu" /\ fmu = None /\ fwaiting
  /\ fawaited' = fawaited - 1 /\ turn' = Rel(p, turn) /\ Goto(p, "x_wnf")
  /\ UNCHANGED <<vmu, vcount, gate, L2, fwaiting, yielders, M, GV, TXa, TXb, SY>>

XWmu(p) ==
  /\ pc[p] = "x_wmu" /\ wmu = None
  /\ wmu' = p /\ Goto(p, "x_wait")
  /\ UNCHANGED <<L1, fmu, wh, L3, M, GV, TXa, TXb, SY>>

XWait(p) ==
  /\ pc[p] = "x_wait" /\ wh = {} /\ Goto(p, "x_work")
  /\ UNCHANGED <<L1, L2, L3, M, GV, TXa, TXb, SY>>

XLock(p) == XWnf(p) \/ XTurn(p) \/ XGate(p) \/ XAwait(p) \/ XFmuAdmit(p) \/ XFmuAway(p)
            \/ XWmu(p) \/ XWait(p)
XPcs == {"x_wnf", "x_turn", "x_gate", "x_await", "x_fmu", "x_wmu", "x_wait", "x_work"}

(* A maintenance operation: lockMaint drains the frozen memtable, with no  *)
(* grace period (no reader is left under the exclusive lock); many flush   *)
(* the active one where it is, with no rotation.                           *)
MStart(m) ==
  /\ pc[m] = "m_idle" /\ Goto(m, "x_wnf")
  /\ UNCHANGED <<L1, L2, L3, M, GV, TXa, TXb, SY>>

MWork(m) ==
  /\ pc[m] = "x_work" /\ m \in Maints
  /\ \E a \in {active, FALSE} : FlushInPlace(a)
  /\ gate' = None /\ fmu' = None /\ wmu' = None /\ Goto(m, "m_idle")
  /\ UNCHANGED <<turn, vmu, vcount, wh, L3, TXa, TXb, need, swapped, sold, ylook>>

MMove(m) == XLock(m) \/ MWork(m)
MaintNext(m) == MStart(m) \/ MMove(m)

-----------------------------------------------------------------------------
(* doFlush, run by the flusher on each tick, by Sync, and by a WriteTx's   *)
(* begin that saw no View open.                                             *)

\* Where doFlush returns to.
Done(p) == IF p \in Flushers THEN "f_idle"
           ELSE IF p \in Syncers THEN (IF swapped[p] THEN "y_loop" ELSE "y_peek")
           ELSE "t_acq"

(* Sync, with flushMu: is what it started with in FlexSpace? And has the  *)
(* empty memtable its swapToSpare rotated been dropped? Before, in both:   *)
(* is nothing frozen?                                                       *)
SyncDone(y) ==
  IF SyncCountsOwn
    THEN (~frozen /\ ~active) \/ ydata[y] \cap {"A", "F"} = {}
    ELSE ~frozen /\ (~need[y] \/ (~SyncNeedsRotation /\ ~active))
SwapDone(y) == IF SyncCountsOwn THEN "E" \notin ydata[y] ELSE ~frozen
\* doFlushHeld's stop: asked each time it has flushMu, before it flushes.
StopNow(p) == p \in Syncers /\ SyncCountsOwn /\ (IF swapped[p] THEN SwapDone(p) ELSE SyncDone(p))

\* The flusher's tick.
FIdle(f) ==
  /\ pc[f] = "f_idle" /\ Goto(f, "f_tick")
  /\ UNCHANGED <<L1, L2, L3, M, GV, TXa, TXb, SY>>

\* lockFlush.
FTick(p) ==
  /\ pc[p] = "f_tick"
  /\ fwaiting' = TRUE /\ Goto(p, "f_fmu")
  /\ UNCHANGED <<L1, L2, fawaited, yielders, M, GV, TXa, TXb, SY>>

FFmu(p) ==
  /\ pc[p] = "f_fmu" /\ fmu = None
  /\ fwaiting' = FALSE
  /\ IF StopNow(p)
       THEN Goto(p, Done(p)) /\ UNCHANGED fmu
       ELSE fmu' = p /\ Goto(p, IF frozen THEN "f_inst" ELSE "f_wmu")
  /\ UNCHANGED <<L1, wmu, wh, fawaited, yielders, M, GV, TXa, TXb, SY>>

FWmu(p) ==
  /\ pc[p] = "f_wmu" /\ wmu = None
  /\ wmu' = p /\ Goto(p, "f_wait")
  /\ UNCHANGED <<L1, fmu, wh, L3, M, GV, TXa, TXb, SY>>

FWait(p) ==
  /\ pc[p] = "f_wait" /\ wh = {} /\ Goto(p, "f_look")
  /\ UNCHANGED <<L1, L2, L3, M, GV, TXa, TXb, SY>>

(* With the writers stopped: can the memtable rotate (canRotateXLocked)?   *)
(* If not, is there anything for the exclusive lock to do                  *)
(* (flushExclusiveIdle)? Before 8f0f57b that was not asked.                *)
FLook(p) ==
  /\ pc[p] = "f_look"
  /\ \E x \in (IF FlusherMayNeedX THEN BOOLEAN ELSE {FALSE}) :
       IF x \* a state that keeps the exclusive path
         THEN /\ fx' = [fx EXCEPT ![p] = TRUE] /\ wmu' = None /\ fmu' = None
              /\ Goto(p, "x_wnf")
              /\ UNCHANGED <<M, GV, need, ydata>>
         ELSE IF active
         THEN /\ Rot(FALSE)
              /\ wmu' = None /\ Goto(p, "f_inst")
              /\ UNCHANGED <<fmu, fx>>
         ELSE /\ wmu' = None /\ fmu' = None
              /\ Goto(p, IF IdleTickExclusive THEN "x_wnf" ELSE Done(p))
              /\ UNCHANGED <<M, GV, fx, need, ydata>>
  /\ UNCHANGED <<L1, wh, L3, tex, TXb, swapped, sold, ylook>>

(* doFlushExclusive: it looks again, flushes what there is where it is     *)
(* (the frozen memtable first), and lets everything go.                    *)
FXWork(p) ==
  /\ pc[p] = "x_work" /\ p \in DoFl /\ ~(p \in Txs /\ tex[p])
  /\ IF fx[p] THEN FlushInPlace(FALSE) ELSE UNCHANGED <<M, GV, ydata>>
  /\ fx' = [fx EXCEPT ![p] = FALSE]
  /\ gate' = None /\ fmu' = None /\ wmu' = None /\ Goto(p, Done(p))
  /\ UNCHANGED <<turn, vmu, vcount, wh, L3, tex, TXb, need, swapped, sold, ylook>>

(* The grace period and the install, holding flushMu. In both, whoever is  *)
(* flushing lets flushMu go to a counted waiter (yieldFlush). The install  *)
(* begins once the grace period has ended.                                  *)
FInst(p) ==
  /\ pc[p] = "f_inst"
  /\ \/ /\ fawaited > 0
        /\ fmu' = None /\ yielders' = yielders \cup {p} /\ Goto(p, "f_yield")
        /\ UNCHANGED <<M, GV, ydata>>
     \/ /\ PollDone /\ PollInstall
        /\ fmu' = None /\ Goto(p, Done(p))
        /\ UNCHANGED <<yielders, active>>
     \/ /\ ~PollDone /\ PollKeep
        /\ UNCHANGED <<pc, fmu, yielders, M, ydata>>
  /\ UNCHANGED <<L1, wmu, wh, fwaiting, fawaited, TXa, TXb, need, swapped, sold, ylook>>

\* A waiter has been admitted: take flushMu back, ahead of the others.
FYield(p) ==
  /\ pc[p] = "f_yield" /\ p \notin yielders
  /\ fwaiting' = TRUE /\ Goto(p, "f_fmu")
  /\ UNCHANGED <<L1, L2, fawaited, yielders, M, GV, TXa, TXb, SY>>

DoFlush(p) == FTick(p) \/ FFmu(p) \/ FWmu(p) \/ FWait(p) \/ FLook(p) \/ FInst(p) \/ FYield(p)
              \/ XLock(p) \/ FXWork(p)

FMove(f) == Begin(FIdle(f)) \/ NS(DoFlush(f))
FlusherNext(f) == FMove(f)

-----------------------------------------------------------------------------
(* Sync with readers going on: syncShared. It looks, flushes until what it *)
(* started with is in FlexSpace, and then may swap the empty active        *)
(* memtable for the spare (swapToSpare), a rotation of an empty memtable,  *)
(* which it then drops with one more flush. Each look is a lockFlush.      *)

\* Sync asks for flushMu, ahead of the waiters: counted among them
\* (lockFlushAhead), or, before, not (lockFlush).
YAsk(y, look) ==
  /\ ylook' = [ylook EXCEPT ![y] = look]
  /\ fwaiting' = TRUE /\ Goto(y, "y_fmu")
  /\ fawaited' = IF SyncCountsOwn THEN fawaited + 1 ELSE fawaited
  /\ UNCHANGED <<L1, L2, yielders, M, GV, TXa, TXb, need, sold, ydata>>

\* It has flushMu. Counted, it is the waiter a yielding flusher let in.
YGot(y, look) ==
  /\ ylook[y] = look /\ pc[y] = "y_fmu" /\ fmu = None
  /\ fwaiting' = FALSE
  /\ IF SyncCountsOwn
       THEN fawaited' = fawaited - 1 /\ yielders' = {}
       ELSE UNCHANGED <<fawaited, yielders>>

YStart(y) ==
  /\ pc[y] = "y_idle" /\ YAsk(y, "first")
  /\ swapped' = [swapped EXCEPT ![y] = FALSE]

\* The first look: what there is in the memtables.
YFirst(y) ==
  /\ YGot(y, "first") /\ Goto(y, "y_peek")
  /\ need' = [need EXCEPT ![y] = active]
  /\ ydata' = [ydata EXCEPT ![y] = (IF active THEN {"A"} ELSE {}) \cup (IF frozen THEN {"F"} ELSE {})]
  /\ UNCHANGED <<L1, L2, M, GV, TXa, TXb, swapped, sold, ylook>>

YPeek(y) ==
  /\ pc[y] = "y_peek" /\ YAsk(y, "peek") /\ UNCHANGED swapped

(* Not done: doFlush. Now it is entered counted (doFlushHeld), with        *)
(* flushMu let go in between (the test hook is there).                     *)
YPeeked(y) ==
  /\ YGot(y, "peek")
  /\ Goto(y, IF SyncDone(y) THEN "y_spare" ELSE IF SyncCountsOwn THEN "y_flush" ELSE "f_tick")
  /\ UNCHANGED <<L1, L2, M, GV, TXa, TXb, SY>>

YFlush(y) ==
  /\ pc[y] = "y_flush" /\ YAsk(y, "flush") /\ UNCHANGED swapped

YFlushGot(y) ==
  /\ YGot(y, "flush")
  /\ IF StopNow(y)
       THEN Goto(y, Done(y)) /\ UNCHANGED fmu
       ELSE fmu' = y /\ Goto(y, IF frozen THEN "f_inst" ELSE "f_wmu")
  /\ UNCHANGED <<L1, wmu, wh, M, GV, TXa, TXb, SY>>

YSpare(y) ==
  /\ pc[y] = "y_spare" /\ YAsk(y, "spare") /\ UNCHANGED swapped

(* It has flushMu. Is there a spare worth swapping in, and nothing in the  *)
(* memtables? Then: may the spare be reused? Whether its grace period has  *)
(* ended is not waited for (graceEndsSoon): no swap if not. Before 429866a *)
(* it was waited for, here.                                                 *)
YSpareFmu(y) ==
  /\ YGot(y, "spare")
  /\ \/ /\ ~active /\ ~frozen
        /\ fmu' = y
        /\ IF SpareWaitsGrace
             THEN sold' = [sold EXCEPT ![y] = Open] /\ Goto(y, "y_grace")
             ELSE UNCHANGED sold /\ Goto(y, "y_swmu")
     \/ /\ Goto(y, "y_final") /\ UNCHANGED <<fmu, sold>>
  /\ UNCHANGED <<L1, wmu, wh, M, GV, TXa, TXb, need, swapped, ydata, ylook>>

YGrace(y) ==
  /\ pc[y] = "y_grace" /\ sold[y] = {} /\ Goto(y, "y_swmu")
  /\ UNCHANGED <<L1, L2, L3, M, GV, TXa, TXb, SY>>

YSwmu(y) ==
  /\ pc[y] = "y_swmu" /\ wmu = None
  /\ wmu' = y /\ Goto(y, "y_swait")
  /\ UNCHANGED <<L1, fmu, wh, L3, M, GV, TXa, TXb, SY>>

YSwait(y) ==
  /\ pc[y] = "y_swait" /\ wh = {} /\ Goto(y, "y_swap")
  /\ UNCHANGED <<L1, L2, L3, M, GV, TXa, TXb, SY>>

\* With the writers stopped: still empty? Then the rotation.
YSwap(y) ==
  /\ pc[y] = "y_swap"
  /\ fmu' = None /\ wmu' = None
  /\ IF ~active
       THEN /\ RotBy(TRUE, y)
            /\ swapped' = [swapped EXCEPT ![y] = TRUE] /\ Goto(y, "y_loop")
       ELSE /\ Goto(y, "y_final") /\ UNCHANGED <<M, GV, need, swapped, ydata>>
  /\ UNCHANGED <<L1, wh, L3, TXa, TXb, sold, ylook>>

YLoop(y) ==
  /\ pc[y] = "y_loop" /\ YAsk(y, "loop") /\ UNCHANGED swapped

YLooked(y) ==
  /\ YGot(y, "loop")
  /\ Goto(y, IF SwapDone(y) THEN "y_final" ELSE IF SyncCountsOwn THEN "y_flush" ELSE "f_tick")
  /\ UNCHANGED <<L1, L2, M, GV, TXa, TXb, SY>>

\* The last acquisition: the dirty pages, the directory.
YFinal(y) ==
  /\ pc[y] = "y_final" /\ YAsk(y, "final") /\ UNCHANGED swapped

YFin(y) ==
  /\ YGot(y, "final") /\ Goto(y, "y_idle")
  /\ ydata' = [ydata EXCEPT ![y] = {}]
  /\ UNCHANGED <<L1, L2, M, GV, TXa, TXb, need, swapped, sold, ylook>>

\* It is admitted to flushMu.
YGotStep(y) == YFirst(y) \/ YPeeked(y) \/ YFlushGot(y) \/ YSpareFmu(y) \/ YLooked(y) \/ YFin(y)

YMove(y) == YGotStep(y)
            \/ YPeek(y) \/ YFlush(y) \/ YSpare(y) \/ YGrace(y)
            \/ YSwmu(y) \/ YSwait(y) \/ YSwap(y) \/ YLoop(y) \/ YFinal(y)
            \/ DoFlush(y)
SyncNext(y) == Begin(YStart(y)) \/ NS(YMove(y))

-----------------------------------------------------------------------------
(* A WriteTx: beginSharedTx to endSharedTx. It asks viewsOpen(), a TryLock *)
(* of viewGate, twice. Told a View is open it takes flushMu as a waiter,   *)
(* and neither flushes first nor installs a frozen memtable it can leave.  *)

TxReset(t) ==
  /\ txw' = [txw EXCEPT ![t] = FALSE] /\ txv' = [txv EXCEPT ![t] = FALSE]
  /\ tsaw' = [tsaw EXCEPT ![t] = "none"] /\ tbusy' = [tbusy EXCEPT ![t] = FALSE]
  /\ tph' = [tph EXCEPT ![t] = "peek"]

TStart(t) ==
  /\ pc[t] = "t_idle" /\ Goto(t, "t_probe1")
  /\ UNCHANGED <<L1, L2, L3, M, GV, TXa, TXb, SY>>

TProbe1(t) ==
  /\ pc[t] = "t_probe1"
  /\ txw' = [txw EXCEPT ![t] = gate # None]
  /\ tph' = [tph EXCEPT ![t] = "peek"]
  /\ Goto(t, "t_acq")
  /\ UNCHANGED <<L1, L2, L3, M, GV, TXa, txv, tsaw, tbusy, SY>>

\* lockFlush, or lockFlushWaiter.
TAcq(t) ==
  /\ pc[t] = "t_acq"
  /\ IF ~txw[t]
       THEN /\ fwaiting' = TRUE /\ Goto(t, "t_fmu") /\ UNCHANGED fawaited
       ELSE IF WaiterCountsFirst
       THEN /\ fawaited' = fawaited + 1 /\ Goto(t, "t_wflag") /\ UNCHANGED fwaiting
       ELSE /\ ~fwaiting
            /\ fawaited' = fawaited + 1 /\ Goto(t, "t_wfmu") /\ UNCHANGED fwaiting
  /\ UNCHANGED <<L1, L2, yielders, M, GV, TXa, TXb, SY>>

TWFlag(t) ==
  /\ pc[t] = "t_wflag" /\ ~fwaiting /\ Goto(t, "t_wfmu")
  /\ UNCHANGED <<L1, L2, L3, M, GV, TXa, TXb, SY>>

Got(t) == IF tph[t] = "peek" THEN "t_peeked" ELSE "t_wmu"

TFmu(t) ==
  /\ pc[t] = "t_fmu" /\ fmu = None
  /\ fmu' = t /\ fwaiting' = FALSE /\ Goto(t, Got(t))
  /\ UNCHANGED <<L1, wmu, wh, fawaited, yielders, M, GV, TXa, TXb, SY>>

TWFmuAdmit(t) ==
  /\ pc[t] = "t_wfmu" /\ fmu = None /\ ~fwaiting
  /\ fmu' = t /\ fawaited' = fawaited - 1 /\ yielders' = {} /\ Goto(t, Got(t))
  /\ UNCHANGED <<L1, wmu, wh, fwaiting, M, GV, TXa, TXb, SY>>

TWFmuAway(t) ==
  /\ pc[t] = "t_wfmu" /\ fmu = None /\ fwaiting
  /\ fawaited' = fawaited - 1 /\ Goto(t, "t_acq")
  /\ UNCHANGED <<L1, L2, fwaiting, yielders, M, GV, TXa, TXb, SY>>

\* The first look, under flushMu: may it run with readers going on
\* (sharedTxOK)? Does a memtable hold anything?
TPeeked(t) ==
  /\ pc[t] = "t_peeked"
  /\ fmu' = None
  /\ \E ok \in (IF TxMayNeedX THEN BOOLEAN ELSE {TRUE}) :
       IF ok
         THEN /\ tbusy' = [tbusy EXCEPT ![t] = active \/ frozen]
              /\ Goto(t, "t_probe2") /\ UNCHANGED tex
         ELSE /\ tex' = [tex EXCEPT ![t] = TRUE]
              /\ Goto(t, "x_wnf") /\ UNCHANGED tbusy
  /\ UNCHANGED <<L1, wmu, wh, L3, M, GV, fx, txw, txv, tsaw, tph, SY>>

GateForCause ==
  gate \in Maints \cup {Group, None}
  \/ (gate \in DoFl /\ fx[gate])
  \/ (gate \in Txs /\ tex[gate])

\* The second probe decides. With no View seen, and something to flush,
\* doFlush first, with the writers going.
TProbe2(t) ==
  /\ pc[t] = "t_probe2"
  /\ txv' = [txv EXCEPT ![t] = gate # None]
  /\ tsaw' = [tsaw EXCEPT ![t] = IF gate = None THEN "none"
                                 ELSE IF gate = Group THEN "group"
                                 ELSE IF GateForCause THEN "maint" ELSE "idle"]
  /\ txw' = [txw EXCEPT ![t] = txw[t] \/ gate # None]
  /\ tph' = [tph EXCEPT ![t] = "lock"]
  /\ Goto(t, IF tbusy[t] /\ gate = None THEN "f_tick" ELSE "t_acq")
  /\ UNCHANGED <<L1, L2, L3, M, GV, TXa, tbusy, SY>>

TWmu(t) ==
  /\ pc[t] = "t_wmu" /\ wmu = None
  /\ wmu' = t /\ Goto(t, "t_wait")
  /\ UNCHANGED <<L1, fmu, wh, L3, M, GV, TXa, TXb, SY>>

TWait(t) ==
  /\ pc[t] = "t_wait" /\ wh = {} /\ Goto(t, "t_begin")
  /\ UNCHANGED <<L1, L2, L3, M, GV, TXa, TXb, SY>>

TRelease(t, l) ==
  /\ fmu' = None /\ wmu' = None /\ Goto(t, l)

(* With the writers stopped: what is frozen. It is installed to make room  *)
(* to rotate, and, with no View seen, so that the transaction has a layer  *)
(* less to read: but only if its grace period has ended (graceEndsSoon).   *)
(* If not, and it is in the way of a rotation, the transaction fails (a    *)
(* View was seen: ErrMemoryFull) or starts again (none was: one has opened *)
(* since). Before 429866a, with no View seen, it waited here.              *)
TBeginA(t) ==
  /\ pc[t] = "t_begin"
  /\ \/ /\ ~(frozen /\ (~txv[t] \/ active))
        /\ Goto(t, "t_rot") /\ UNCHANGED <<fmu, wmu, M, GV, ydata, TXb>>
     \/ /\ frozen /\ (~txv[t] \/ active) /\ PollDone
        /\ PollInstall
        /\ Goto(t, "t_rot") /\ UNCHANGED <<fmu, wmu, active, TXb>>
     \/ /\ frozen /\ (~txv[t] \/ active) /\ ~PollDone
        /\ PollKeep /\ UNCHANGED <<M, ydata>>
        /\ IF TxWaitsGrace /\ ~txv[t]
             THEN Goto(t, "t_grace") /\ UNCHANGED <<fmu, wmu, TXb>>
             ELSE IF ~active THEN Goto(t, "t_rot") /\ UNCHANGED <<fmu, wmu, TXb>>
             ELSE IF txv[t] THEN TRelease(t, "t_idle") /\ TxReset(t)
             ELSE TRelease(t, "t_probe1") /\ UNCHANGED TXb
  /\ UNCHANGED <<L1, wh, L3, TXa, need, swapped, sold, ylook>>

\* flushGrace, as the code no longer calls it here.
TGrace(t) ==
  /\ pc[t] = "t_grace"
  /\ \/ /\ PollDone /\ PollInstall
        /\ Goto(t, "t_rot") /\ UNCHANGED active
     \/ /\ ~PollDone /\ PollKeep
        /\ UNCHANGED <<pc, M, ydata>>
  /\ UNCHANGED <<L1, L2, L3, TXa, TXb, need, swapped, sold, ylook>>

\* What the writers wrote meanwhile is rotated out.
TBeginB(t) ==
  /\ pc[t] = "t_rot"
  /\ \/ /\ active /\ Rot(FALSE)
        /\ Goto(t, IF txv[t] THEN "t_body" ELSE "t_inst")
     \/ /\ ~active
        /\ Goto(t, "t_body") /\ UNCHANGED <<M, GV, need, ydata>>
  /\ UNCHANGED <<L1, L2, L3, TXa, TXb, swapped, sold, ylook>>

\* With no View seen, it is installed, if that needs no wait.
TBeginC(t) ==
  /\ pc[t] = "t_inst"
  /\ \/ /\ PollDone /\ PollInstall
        /\ Goto(t, "t_body") /\ UNCHANGED active
     \/ /\ ~PollDone /\ PollKeep
        /\ Goto(t, IF TxWaitsGrace THEN "t_grace" ELSE "t_body")
        /\ UNCHANGED <<M, ydata>>
  /\ UNCHANGED <<L1, L2, L3, TXa, TXb, need, swapped, sold, ylook>>

\* Commit or Rollback, when the caller likes.
TEnd(t) ==
  /\ pc[t] = "t_body"
  /\ active' \in BOOLEAN
  /\ TRelease(t, "t_idle") /\ TxReset(t)
  /\ UNCHANGED <<L1, wh, L3, frozen, GV, TXa, SY>>

\* The whole transaction with the exclusive lock.
TXWork(t) ==
  /\ pc[t] = "x_work" /\ t \in Txs /\ tex[t]
  /\ \E a \in BOOLEAN : FlushInPlace(a)
  /\ tex' = [tex EXCEPT ![t] = FALSE] /\ TxReset(t)
  /\ gate' = None /\ fmu' = None /\ wmu' = None /\ Goto(t, "t_idle")
  /\ UNCHANGED <<turn, vmu, vcount, wh, L3, fx, need, swapped, sold, ylook>>

TBeginSteps(t) == TBeginA(t) \/ TBeginB(t) \/ TBeginC(t) \/ TGrace(t)
TMove(t) == TProbe1(t) \/ TAcq(t) \/ TWFlag(t) \/ TFmu(t) \/ TWFmuAdmit(t) \/ TWFmuAway(t)
            \/ TPeeked(t) \/ TProbe2(t) \/ TWmu(t) \/ TWait(t) \/ TBeginSteps(t)
            \/ DoFlush(t) \/ TXWork(t)
TxNext(t) == Begin(TStart(t)) \/ NS(TEnd(t) \/ TMove(t))

-----------------------------------------------------------------------------

Next ==
  \/ \E v \in Views : NS(ViewNext(v))
  \/ \E v \in Views : NN(NestedNext(v))
  \/ \E w \in Writers : NS(WriterNext(w))
  \/ \E s \in Stoppers : NS(StopperNext(s))
  \/ \E m \in Maints : NS(MaintNext(m))
  \/ \E t \in Txs : TxNext(t)
  \/ \E f \in Flushers : FlusherNext(f)
  \/ \E y \in Syncers : SyncNext(y)
  \/ NS(GAdvance)

Spec == Init /\ [][Next]_vars

(* Fairness for what the code does of its own accord: every step but the   *)
(* ones a caller decides on (to start an operation; to close a View; to    *)
(* end a WriteTx). Strong, for the mutexes (Go's hands a mutex to a waiter *)
(* that has waited 1ms), and for a waiter's getting flushMu with           *)
(* flushWaiting clear, between two callers of lockFlush.                   *)
Fair ==
  /\ \A v \in Views : SF_vars(NS(VMove(v))) /\ SF_vars(NN(NMove(v)))
  /\ \A w \in Writers : SF_vars(NS(WMove(w)))
  /\ \A s \in Stoppers : SF_vars(NS(SMove(s)))
  /\ \A m \in Maints : SF_vars(NS(MMove(m))) /\ SF_vars(NS(XFmuAdmit(m)))
  /\ \A t \in Txs : SF_vars(NS(TMove(t))) /\ SF_vars(NS(TWFmuAdmit(t))) /\ SF_vars(NS(XFmuAdmit(t)))
  /\ \A f \in Flushers : SF_vars(FMove(f)) /\ SF_vars(NS(XFmuAdmit(f)))
  /\ \A y \in Syncers : SF_vars(NS(YMove(y))) /\ SF_vars(NS(YGotStep(y))) /\ SF_vars(NS(XFmuAdmit(y)))

\* A View may stay open for ever, and a WriteTx may never end.
LiveSpec == Spec /\ Fair

\* A View may stay open for ever; every WriteTx ends.
LiveTxSpec == Spec /\ Fair /\ \A t \in Txs : WF_vars(NS(TEnd(t)))

(* Every View closes and every WriteTx ends. A View's goroutine may be    *)
(* busy opening or closing a nested View at times, hence strong fairness. *)
(* And every goroutine at times has no View open: one that always opens   *)
(* its next View before it closes its last, nested Views rejoining the     *)
(* group past the turnstile, keeps maintenance out as one View left open   *)
(* does (ViewGate_LiveAll_nested.cfg fails without this).                  *)
FairAll ==
  /\ Fair
  /\ \A v \in Views : SF_vars(NS(VClose(v))) /\ SF_vars(NN(NClose(v)))
  /\ \A v \in Views : []<>(pc[v] \notin {"v_open", "v_xmu", "v_xcnt", "v_rj"} /\ nest[v] = 0 /\ npc[v] = "n_none")
  /\ \A t \in Txs : WF_vars(NS(TEnd(t)))
LiveAllSpec == Spec /\ FairAll

-----------------------------------------------------------------------------
(* Safety                                                                   *)

TypeOK ==
  /\ turn \in Procs \cup {None}
  /\ vmu \in Views \cup {None}
  /\ vcount \in 0..(Cardinality(Views) * (1 + MaxNest))
  /\ npc \in [Views -> {"n_none", "n_turn", "n_mu", "n_xmu"}]
  /\ nest \in [Views -> 0..MaxNest]
  /\ gate \in Xers \cup {Group, None}
  /\ fmu \in Xers \cup {None}
  /\ wmu \in Xers \cup Stoppers \cup {None}
  /\ wh \subseteq Writers
  /\ fawaited \in 0..Cardinality(Procs)
  /\ yielders \subseteq DoFl
  /\ gSet \subseteq Views /\ rotOpen \subseteq Views
  /\ ylook \in [Syncers -> {"first", "peek", "flush", "spare", "loop", "final"}]
  /\ starts \in 0..MaxStarts
  /\ npc \in [Views -> {"n_none", "n_turn", "n_mu", "n_xmu"}]
  /\ nest \in [Views -> 0..MaxNest]
  /\ \A y \in Syncers : ydata[y] \subseteq {"A", "F", "E"}

InGroupPcs == {"v_open", "v_xmu", "v_xcnt"}

\* The nested Views open, over all goroutines.
SumNest ==
  LET S[X \in SUBSET Views] ==
        IF X = {} THEN 0 ELSE LET x == CHOOSE y \in X : TRUE IN nest[x] + S[X \ {x}]
  IN S[Views]

\* The view group holds viewGate exactly while it has members.
GroupOK ==
  /\ (gate = Group) <=> (vcount > 0)
  /\ vcount = Cardinality({v \in Views : pc[v] \in InGroupPcs})
             + SumNest + Cardinality({v \in Views : npc[v] = "n_xmu"})

FmuPcs == {"f_wmu", "f_wait", "f_look", "f_inst", "x_wmu", "x_wait", "x_work",
           "t_peeked", "t_wmu", "t_wait", "t_begin", "t_rot", "t_inst", "t_grace", "t_body",
           "y_grace", "y_swmu", "y_swait", "y_swap"}
WmuPcs == {"f_wait", "f_look", "x_wait", "x_work", "s_wait", "s_work",
           "t_wait", "t_begin", "t_rot", "t_inst", "t_grace", "t_body", "y_swait", "y_swap"}
GatePcs == {"x_await", "x_fmu", "x_wmu", "x_wait", "x_work"}
StoppedPcs == {"f_look", "x_work", "s_work", "t_begin", "t_rot", "t_inst", "t_grace", "t_body", "y_swap"}

\* Each lock has the holder that the program counters say it has.
LocksOK ==
  \A p \in Procs : /\ pc[p] \in FmuPcs => fmu = p
                   /\ pc[p] \in WmuPcs => wmu = p
                   /\ pc[p] \in GatePcs => gate = p

TxHeldPcs == {"t_begin", "t_rot", "t_inst", "t_grace", "t_body"}

\* Whoever has the exclusive lock has the database to itself.
Exclusive ==
  \A p \in Xers : pc[p] = "x_work" => gate = p /\ fmu = p /\ wmu = p /\ wh = {} /\ vcount = 0

\* Nobody writes while the writers are stopped.
WritersStopped ==
  \A p \in Procs : pc[p] \in StoppedPcs => wh = {}

\* One frozen memtable: a rotation finds none.
RoomToRotate ==
  /\ \A t \in Txs : pc[t] = "t_rot" /\ active => ~frozen
  /\ \A p \in DoFl : pc[p] = "f_look" => ~frozen
  /\ \A y \in Syncers : pc[y] \in {"y_grace", "y_swmu", "y_swait"} => ~frozen

\* The grace period's state, and G2: no frozen memtable is installed
\* under a View that was open when it was rotated.
GraceOK ==
  /\ gSet \subseteq Open /\ rotOpen \subseteq Open
  /\ gdone => frozen
  /\ gAfter => gOn /\ frozen
  /\ rotOpen # {} => frozen
G2 == ~g2bad

\* A maintenance operation is asked for, a doFlush has one's work, or a
\* WriteTx needs everyone out.
MaintPending ==
  \/ \E m \in Maints : pc[m] # "m_idle"
  \/ \E p \in DoFl : fx[p] /\ pc[p] \in XPcs
  \/ \E t \in Txs : tex[t]

(* viewGate is held by the view group or by maintenance, and by nobody     *)
(* else. viewsOpen() rests on it: a WriteTx or a writer that finds viewGate *)
(* held takes it that a View is open, perhaps its caller's own, and does   *)
(* not wait for one.                                                        *)
GateHeldForCause == GateForCause

\* What a View waits for, if it waits.
VWaitsFor(v) ==
  IF pc[v] = "v_turn" THEN turn
  ELSE IF pc[v] \in {"v_mu", "v_xmu", "v_rj"} THEN vmu
  ELSE IF pc[v] = "v_gate" THEN gate
  ELSE None

(* Readers never wait, except at the maintenance gate (MVCC.md, section    *)
(* 9): a View waits to open only while maintenance is pending, or for      *)
(* another View's count to change, which that View does at once.           *)
ViewWaitsOnlyForMaint ==
  \A v \in Views :
    LET h == VWaitsFor(v) IN
    h # None => \/ MaintPending
                \/ h \in Views /\ VWaitsFor(h) = None

\* What a goroutine's second View waits for, if it waits.
NWaitsFor(v) ==
  IF npc[v] = "n_turn" THEN turn
  ELSE IF npc[v] \in {"n_mu", "n_xmu"} THEN vmu
  ELSE None

(* A View that rejoins never waits for maintenance: only for viewMu, held  *)
(* by a View that is not itself waiting. That is what makes a View inside  *)
(* a View safe while maintenance waits at viewGate for the outer one.      *)
NestedNeverWaits ==
  \A v \in Views :
    LET h == NWaitsFor(v) IN
    /\ npc[v] \in {"n_mu", "n_xmu"} /\ h # None => h \in Views /\ VWaitsFor(h) = None
    /\ pc[v] = "v_rj" /\ vmu # None => VWaitsFor(vmu) = None

\* A View rejoins a group that has viewGate: it is never empty then.
RejoinInGroup ==
  \A v \in Views : (npc[v] = "n_mu" \/ pc[v] = "v_rj") => vcount > 0 /\ gate = Group

(* Rule L5's side condition, for the Lean no-deadlock theorem: a View      *)
(* leaving its group waits for viewMu while the group holds viewGate, and  *)
(* whoever holds viewMu then is not itself waiting.                        *)
ViewExitNeverWaits ==
  \A v \in Views : pc[v] = "v_xmu" /\ vmu # None => VWaitsFor(vmu) = None

\* No WriteTx begins having taken an idle flusher for a View.
TxNotFooled ==
  \A t \in Txs : pc[t] \in TxHeldPcs => tsaw[t] # "idle"

(* Nobody waits out a grace period while it holds flushMu with no yield,   *)
(* or with the writers stopped: a grace period is a wait for a View, which *)
(* may stay open as long as its caller likes, and whose caller may be      *)
(* waiting for flushMu or for a writer.                                    *)
NoGraceWaitHoldingLocks ==
  \A p \in Procs : pc[p] \notin {"t_grace", "y_grace"}

(* Known to fail, and kept as the statement of what viewsOpen() is not:    *)
(* told a View is open, a WriteTx may have seen maintenance holding        *)
(* viewGate with no View open (ViewGate_Known_maintprobe.cfg).             *)
ProbeMeansView ==
  \A t \in Txs : pc[t] \in TxHeldPcs => tsaw[t] # "maint"

-----------------------------------------------------------------------------
(* Liveness                                                                 *)

(* Under LiveSpec, where a View need not close and a WriteTx need not end. *)

\* A View that starts to open, opens, unless maintenance is pending.
ViewsOpen ==
  \A v \in Views : pc[v] = "v_turn" ~> (pc[v] = "v_open" \/ MaintPending)

(* A View inside a View opens, though maintenance waits for the outer     *)
(* one (D-9 without NestedRejoins), and closes.                             *)
NestedOpens ==
  /\ \A v \in Views : npc[v] \in {"n_turn", "n_mu"} ~> npc[v] = "n_none"
  /\ \A v \in Views : pc[v] = "v_rj" ~> pc[v] = "v_open"
NestedCloses ==
  \A v \in Views : npc[v] = "n_xmu" ~> npc[v] = "n_none"

(* An Update begins, or fails, though a View stays open: a WriteTx that    *)
(* starts with a view group open has begun or failed by the time that     *)
(* group closes, if it ever does. Writers do not wait for readers. Since   *)
(* SESSIONS.md the View is another goroutine's (an Update inside its own  *)
(* session's View returns ErrNestedTx); one that waits for the Update     *)
(* would deadlock without this, and one that does not would hold it up    *)
(* for as long as it stays open.                                           *)
TxBegins ==
  \A t \in Txs : (pc[t] = "t_probe1" /\ gate = Group)
                   ~> (pc[t] \in {"t_body", "t_idle"} \/ gate # Group)

\* A writer waits for a WriteTx to end, and for no View.
WritersRun ==
  \A w \in Writers : pc[w] \in {"w_turn", "w_gate"}
                       ~> (pc[w] = "w_idle" \/ \E t \in Txs : pc[t] = "t_body")

(* Under LiveTxSpec, where a View need not close. A Sync returns once what *)
(* was written before it is in FlexSpace: it waits for the Views that its  *)
(* own writes' install waits for (G2), and for no other.                   *)
YStarting(y) == pc[y] = "y_idle"
                \/ (ylook[y] = "first" /\ pc[y] = "y_fmu")
SyncReturnsWhenDone ==
  \A y \in Syncers : (~YStarting(y) /\ ydata[y] \cap {"A", "F"} = {}) ~> pc[y] = "y_idle"

(* Under LiveAllSpec: everything that starts, finishes. Maintenance gets   *)
(* in although Views keep opening (the turnstile). One property for each   *)
(* kind of process, for TLC refuses a property that is TRUE because its    *)
(* set is empty.                                                            *)
ViewsFinish ==
  /\ \A v \in Views : pc[v] = "v_turn" ~> pc[v] = "v_open"
  /\ \A v \in Views : pc[v] = "v_xmu" ~> pc[v] = "v_idle"
WritersFinish == \A w \in Writers : pc[w] \in {"w_turn", "w_gate"} ~> pc[w] = "w_idle"
StoppersFinish == \A s \in Stoppers : pc[s] \in {"s_turn", "s_wmu"} ~> pc[s] = "s_idle"
MaintsFinish == \A m \in Maints : pc[m] = "x_wnf" ~> pc[m] = "m_idle"
TxsFinish == \A t \in Txs : pc[t] = "t_probe1" ~> pc[t] \in {"t_body", "t_idle"}
FlushersFinish == \A f \in Flushers : pc[f] = "f_tick" ~> pc[f] = "f_idle"
SyncsFinish == \A y \in Syncers : pc[y] # "y_idle" ~> pc[y] = "y_idle"

MaintGetsIn == \A m \in Maints : pc[m] = "x_wnf" ~> pc[m] = "x_work"
=============================================================================
