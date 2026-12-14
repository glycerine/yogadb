------------------------------ MODULE ViewGate ------------------------------
(***************************************************************************)
(* The top of the lock order as the code has it since MVCC.md step 3c     *)
(* (locks.go): the turnstile viewTurn, viewMu with viewCount, viewGate,   *)
(* flushMu with flushWaiting, flushAwaited and the flusher's yield, and   *)
(* writeMu with the write-stripe sweep.                                    *)
(*                                                                         *)
(* MVCC.tla models the design of MVCC.md section 2, which removed the     *)
(* turnstile and the view group: there maintenance sets a flag and        *)
(* readers back out. The code kept them (step 3c: "it keeps the exclusion *)
(* a lock"), and until this module nothing modelled what it kept. Three   *)
(* bugs lived there:                                                       *)
(*                                                                         *)
(*   IdleTickExclusive. The flusher took the exclusive lock on every tick *)
(*   that found nothing to rotate (db.go doFlush, from cd419e7 to         *)
(*   8f0f57b). Lock holds the turnstile while it waits for viewGate, so   *)
(*   with one View open no View opened and no Batch committed until that  *)
(*   View closed. Parked there it also held viewGate with no View open    *)
(*   and no maintenance to do, which a WriteTx's begin takes for a View   *)
(*   (viewsOpen is a TryLock of viewGate): the transaction then began     *)
(*   over a frozen memtable (TxRange.tla has what that broke).            *)
(*                                                                         *)
(*   WritersHoldTurn. Rule T1 of NEW_LOCKING.md: a Put that waits for a   *)
(*   write stripe, and an operation that waits for writeMu, holds the     *)
(*   turnstile while it waits. Right when a view group stopped the        *)
(*   writers. Under MVCC it made every View wait for whoever the writer   *)
(*   waited for: a WriteTx, for its whole length.                         *)
(*                                                                         *)
(* TRUE in either constant is the bug; FALSE is the code now. A third     *)
(* switch, MaintHoldsTurn, is the turnstile's remaining use: FALSE lets   *)
(* Views that keep joining hold maintenance off for ever.                 *)
(*                                                                         *)
(* Threads: Views (open, stay open as long as the caller likes, close),   *)
(* writers (Put), stoppers (Batch commit, ordered Find, LenExact: stop    *)
(* the writers), maintenance operations (dbLocks.Lock), WriteTxs          *)
(* (beginSharedTx to its end) and the flusher (doFlush: rotate, install   *)
(* with its yield, the tick that finds nothing, and the states in which   *)
(* it flushes under the exclusive lock). The write stripes are the        *)
(* abstract lock that StripedLock.tla implements; the read stripes, the   *)
(* grace period (GraceYield.tla, MVCC.tla) and the data (MVCC.tla,        *)
(* TxRange.tla) are not here: active and frozen say only whether each     *)
(* memtable holds anything.                                                *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS Views, Writers, Stoppers, Maints, Txs, F, Group, None,
          IdleTickExclusive,   \* a tick that finds nothing to flush takes the exclusive lock
          WritersHoldTurn,     \* a waiting writer or stopper holds the turnstile (T1)
          MaintHoldsTurn,      \* Lock holds the turnstile while it waits for viewGate
          FlusherMayNeedX      \* the database may be in a state that keeps the exclusive
                               \* path (a snapshot, a memtable that cannot rotate,
                               \* an auto-vacuum that is due): doFlushExclusive has work

Xers  == Maints \cup {F}                       \* callers of dbLocks.Lock
Procs == Views \cup Writers \cup Stoppers \cup Maints \cup Txs \cup {F}

VARIABLES
  pc,
  turn,      \* viewTurn's holder
  vmu,       \* viewMu's holder
  vcount,    \* viewCount
  gate,      \* viewGate's holder: Group for the open view group
  fmu,       \* flushMu's holder
  wmu,       \* writeMu's holder, who also sweeps the write stripes
  wh,        \* writers holding a write stripe
  fwaiting,  \* flushWaiting
  fawaited,  \* flushAwaited
  yielding,  \* the flusher let flushMu go and waits for a waiter to be admitted
  active,    \* the active memtable holds writes
  frozen,    \* there is a frozen memtable
  fx,        \* this pass of the flusher has work for the exclusive lock
  txv,       \* [tx -> what viewsOpen() told it]
  txidle     \* [tx -> viewGate was then held by a flusher with nothing to do] (ghost)

vars == <<pc, turn, vmu, vcount, gate, fmu, wmu, wh, fwaiting, fawaited, yielding,
          active, frozen, fx, txv, txidle>>

Rel(p, l) == IF l = p THEN None ELSE l

Init ==
  /\ pc = [p \in Procs |->
            IF p \in Views THEN "v_idle"
            ELSE IF p \in Writers THEN "w_idle"
            ELSE IF p \in Stoppers THEN "s_idle"
            ELSE IF p \in Maints THEN "m_idle"
            ELSE IF p \in Txs THEN "t_idle" ELSE "f_idle"]
  /\ turn = None /\ vmu = None /\ vcount = 0 /\ gate = None
  /\ fmu = None /\ wmu = None /\ wh = {}
  /\ fwaiting = FALSE /\ fawaited = 0 /\ yielding = FALSE
  /\ active = FALSE /\ frozen = FALSE /\ fx = FALSE
  /\ txv = [t \in Txs |-> FALSE] /\ txidle = [t \in Txs |-> FALSE]

Goto(p, l) == pc' = [pc EXCEPT ![p] = l]

-----------------------------------------------------------------------------
(* Views: lockView, unlockView. A View passes the turnstile; the first one *)
(* in takes viewGate for the group, holding viewMu while it waits for it.  *)

VStart(v) ==
  /\ pc[v] = "v_idle" /\ Goto(v, "v_turn")
  /\ UNCHANGED <<turn, vmu, vcount, gate, fmu, wmu, wh, fwaiting, fawaited, yielding, active, frozen, fx, txv, txidle>>

VTurn(v) ==
  /\ pc[v] = "v_turn" /\ turn = None /\ Goto(v, "v_mu")
  /\ UNCHANGED <<turn, vmu, vcount, gate, fmu, wmu, wh, fwaiting, fawaited, yielding, active, frozen, fx, txv, txidle>>

VMu(v) ==
  /\ pc[v] = "v_mu" /\ vmu = None
  /\ vmu' = v /\ Goto(v, "v_cnt")
  /\ UNCHANGED <<turn, vcount, gate, fmu, wmu, wh, fwaiting, fawaited, yielding, active, frozen, fx, txv, txidle>>

VCnt(v) ==
  /\ pc[v] = "v_cnt"
  /\ IF vcount > 0
       THEN /\ vcount' = vcount + 1 /\ vmu' = None /\ Goto(v, "v_open")
       ELSE /\ Goto(v, "v_gate") /\ UNCHANGED <<vcount, vmu>>
  /\ UNCHANGED <<turn, gate, fmu, wmu, wh, fwaiting, fawaited, yielding, active, frozen, fx, txv, txidle>>

VGate(v) ==
  /\ pc[v] = "v_gate" /\ gate = None
  /\ gate' = Group /\ vcount' = 1 /\ vmu' = None /\ Goto(v, "v_open")
  /\ UNCHANGED <<turn, fmu, wmu, wh, fwaiting, fawaited, yielding, active, frozen, fx, txv, txidle>>

\* The caller's fn returns, or its ReadOnlyTx is closed: when it likes.
VClose(v) ==
  /\ pc[v] = "v_open" /\ Goto(v, "v_xmu")
  /\ UNCHANGED <<turn, vmu, vcount, gate, fmu, wmu, wh, fwaiting, fawaited, yielding, active, frozen, fx, txv, txidle>>

\* Rule L5: it waits for viewMu while the group holds viewGate.
VExitMu(v) ==
  /\ pc[v] = "v_xmu" /\ vmu = None
  /\ vmu' = v /\ Goto(v, "v_xcnt")
  /\ UNCHANGED <<turn, vcount, gate, fmu, wmu, wh, fwaiting, fawaited, yielding, active, frozen, fx, txv, txidle>>

VExit(v) ==
  /\ pc[v] = "v_xcnt"
  /\ vcount' = vcount - 1
  /\ gate' = IF vcount = 1 THEN None ELSE gate
  /\ vmu' = None /\ Goto(v, "v_idle")
  /\ UNCHANGED <<turn, fmu, wmu, wh, fwaiting, fawaited, yielding, active, frozen, fx, txv, txidle>>

\* Every step of a View but the two its caller decides on.
VMove(v) == VTurn(v) \/ VMu(v) \/ VCnt(v) \/ VGate(v) \/ VExitMu(v) \/ VExit(v)
ViewNext(v) == VStart(v) \/ VClose(v) \/ VMove(v)

-----------------------------------------------------------------------------
(* Writers: lockWrite. A stripe at once if no sweep is announced; else the *)
(* slow path, which waits for the sweep to end.                            *)

WStart(w) ==
  /\ pc[w] = "w_idle"
  /\ IF wmu = None
       THEN /\ wh' = wh \cup {w} /\ Goto(w, "w_write")
       ELSE /\ Goto(w, IF WritersHoldTurn THEN "w_turn" ELSE "w_gate") /\ UNCHANGED wh
  /\ UNCHANGED <<turn, vmu, vcount, gate, fmu, wmu, fwaiting, fawaited, yielding, active, frozen, fx, txv, txidle>>

WTurn(w) ==
  /\ pc[w] = "w_turn" /\ turn = None
  /\ turn' = w /\ Goto(w, "w_gate")
  /\ UNCHANGED <<vmu, vcount, gate, fmu, wmu, wh, fwaiting, fawaited, yielding, active, frozen, fx, txv, txidle>>

WGate(w) ==
  /\ pc[w] = "w_gate" /\ wmu = None
  /\ wh' = wh \cup {w} /\ turn' = Rel(w, turn) /\ Goto(w, "w_write")
  /\ UNCHANGED <<vmu, vcount, gate, fmu, wmu, fwaiting, fawaited, yielding, active, frozen, fx, txv, txidle>>

WWrite(w) ==
  /\ pc[w] = "w_write"
  /\ active' = TRUE /\ wh' = wh \ {w} /\ Goto(w, "w_idle")
  /\ UNCHANGED <<turn, vmu, vcount, gate, fmu, wmu, fwaiting, fawaited, yielding, frozen, fx, txv, txidle>>

WMove(w) == WTurn(w) \/ WGate(w) \/ WWrite(w)
WriterNext(w) == WStart(w) \/ WMove(w)

-----------------------------------------------------------------------------
(* Stoppers: stopWriters (Batch commit, ordered Find, LenExact).           *)

SStart(s) ==
  /\ pc[s] = "s_idle" /\ Goto(s, IF WritersHoldTurn THEN "s_turn" ELSE "s_wmu")
  /\ UNCHANGED <<turn, vmu, vcount, gate, fmu, wmu, wh, fwaiting, fawaited, yielding, active, frozen, fx, txv, txidle>>

STurn(s) ==
  /\ pc[s] = "s_turn" /\ turn = None
  /\ turn' = s /\ Goto(s, "s_wmu")
  /\ UNCHANGED <<vmu, vcount, gate, fmu, wmu, wh, fwaiting, fawaited, yielding, active, frozen, fx, txv, txidle>>

SWmu(s) ==
  /\ pc[s] = "s_wmu" /\ wmu = None
  /\ wmu' = s /\ turn' = Rel(s, turn) /\ Goto(s, "s_wait")
  /\ UNCHANGED <<vmu, vcount, gate, fmu, wh, fwaiting, fawaited, yielding, active, frozen, fx, txv, txidle>>

SWait(s) ==
  /\ pc[s] = "s_wait" /\ wh = {} /\ Goto(s, "s_work")
  /\ UNCHANGED <<turn, vmu, vcount, gate, fmu, wmu, wh, fwaiting, fawaited, yielding, active, frozen, fx, txv, txidle>>

\* A Batch commit writes; a Find or a Len does not.
SWork(s) ==
  /\ pc[s] = "s_work"
  /\ active' \in {active, TRUE}
  /\ wmu' = None /\ Goto(s, "s_idle")
  /\ UNCHANGED <<turn, vmu, vcount, gate, fmu, wh, fwaiting, fawaited, yielding, frozen, fx, txv, txidle>>

SMove(s) == STurn(s) \/ SWmu(s) \/ SWait(s) \/ SWork(s)
StopperNext(s) == SStart(s) \/ SMove(s)

-----------------------------------------------------------------------------
(* dbLocks.Lock, for a maintenance operation and for the flusher's         *)
(* exclusive path. It holds the turnstile from before viewGate until it    *)
(* has flushMu once, and tries flushMu again, keeping viewGate, whenever   *)
(* it finds flushWaiting set.                                               *)

XWnf(p) ==
  /\ pc[p] = "x_wnf" /\ ~fwaiting
  /\ Goto(p, IF gate = p THEN "x_await" ELSE IF MaintHoldsTurn THEN "x_turn" ELSE "x_gate")
  /\ UNCHANGED <<turn, vmu, vcount, gate, fmu, wmu, wh, fwaiting, fawaited, yielding, active, frozen, fx, txv, txidle>>

XTurn(p) ==
  /\ pc[p] = "x_turn" /\ turn = None
  /\ turn' = p /\ Goto(p, "x_gate")
  /\ UNCHANGED <<vmu, vcount, gate, fmu, wmu, wh, fwaiting, fawaited, yielding, active, frozen, fx, txv, txidle>>

XGate(p) ==
  /\ pc[p] = "x_gate" /\ gate = None
  /\ gate' = p /\ Goto(p, "x_await")
  /\ UNCHANGED <<turn, vmu, vcount, fmu, wmu, wh, fwaiting, fawaited, yielding, active, frozen, fx, txv, txidle>>

XAwait(p) ==
  /\ pc[p] = "x_await"
  /\ fawaited' = fawaited + 1 /\ Goto(p, "x_fmu")
  /\ UNCHANGED <<turn, vmu, vcount, gate, fmu, wmu, wh, fwaiting, yielding, active, frozen, fx, txv, txidle>>

XFmuAdmit(p) ==
  /\ pc[p] = "x_fmu" /\ fmu = None /\ ~fwaiting
  /\ fmu' = p /\ fawaited' = fawaited - 1 /\ turn' = Rel(p, turn)
  /\ yielding' = FALSE /\ Goto(p, "x_wmu")
  /\ UNCHANGED <<vmu, vcount, gate, wmu, wh, fwaiting, active, frozen, fx, txv, txidle>>

\* It got flushMu and found flushWaiting set: it lets go and goes round.
XFmuAway(p) ==
  /\ pc[p] = "x_fmu" /\ fmu = None /\ fwaiting
  /\ fawaited' = fawaited - 1 /\ turn' = Rel(p, turn) /\ Goto(p, "x_wnf")
  /\ UNCHANGED <<vmu, vcount, gate, fmu, wmu, wh, fwaiting, yielding, active, frozen, fx, txv, txidle>>

XWmu(p) ==
  /\ pc[p] = "x_wmu" /\ wmu = None
  /\ wmu' = p /\ Goto(p, "x_wait")
  /\ UNCHANGED <<turn, vmu, vcount, gate, fmu, wh, fwaiting, fawaited, yielding, active, frozen, fx, txv, txidle>>

XWait(p) ==
  /\ pc[p] = "x_wait" /\ wh = {} /\ Goto(p, "x_work")
  /\ UNCHANGED <<turn, vmu, vcount, gate, fmu, wmu, wh, fwaiting, fawaited, yielding, active, frozen, fx, txv, txidle>>

XLock(p) == XWnf(p) \/ XTurn(p) \/ XGate(p) \/ XAwait(p) \/ XFmuAdmit(p) \/ XFmuAway(p)
            \/ XWmu(p) \/ XWait(p)
XPcs == {"x_wnf", "x_turn", "x_gate", "x_await", "x_fmu", "x_wmu", "x_wait", "x_work"}

(* A maintenance operation (lockMaint drains the frozen memtable; many     *)
(* flush the active one).                                                   *)
MStart(m) ==
  /\ pc[m] = "m_idle" /\ Goto(m, "x_wnf")
  /\ UNCHANGED <<turn, vmu, vcount, gate, fmu, wmu, wh, fwaiting, fawaited, yielding, active, frozen, fx, txv, txidle>>

MWork(m) ==
  /\ pc[m] = "x_work"
  /\ frozen' = FALSE /\ active' \in {active, FALSE}
  /\ gate' = None /\ fmu' = None /\ wmu' = None /\ Goto(m, "m_idle")
  /\ UNCHANGED <<turn, vmu, vcount, wh, fwaiting, fawaited, yielding, fx, txv, txidle>>

MMove(m) == XLock(m) \/ MWork(m)
MaintNext(m) == MStart(m) \/ MMove(m)

-----------------------------------------------------------------------------
(* The flusher: doFlush, once a tick.                                       *)

FTick ==
  /\ pc[F] = "f_idle"
  /\ fwaiting' = TRUE /\ Goto(F, "f_fmu")
  /\ UNCHANGED <<turn, vmu, vcount, gate, fmu, wmu, wh, fawaited, yielding, active, frozen, fx, txv, txidle>>

FFmu ==
  /\ pc[F] = "f_fmu" /\ fmu = None
  /\ fmu' = F /\ fwaiting' = FALSE
  /\ Goto(F, IF frozen THEN "f_inst" ELSE "f_wmu")
  /\ UNCHANGED <<turn, vmu, vcount, gate, wmu, wh, fawaited, yielding, active, frozen, fx, txv, txidle>>

FWmu ==
  /\ pc[F] = "f_wmu" /\ wmu = None
  /\ wmu' = F /\ Goto(F, "f_wait")
  /\ UNCHANGED <<turn, vmu, vcount, gate, fmu, wh, fwaiting, fawaited, yielding, active, frozen, fx, txv, txidle>>

FWait ==
  /\ pc[F] = "f_wait" /\ wh = {} /\ Goto(F, "f_look")
  /\ UNCHANGED <<turn, vmu, vcount, gate, fmu, wmu, wh, fwaiting, fawaited, yielding, active, frozen, fx, txv, txidle>>

(* With the writers stopped: can the memtable rotate (canRotateXLocked)?   *)
(* If not, is there anything for the exclusive lock to do                  *)
(* (flushExclusiveIdle)? Before 8f0f57b that was not asked.                *)
FLook ==
  /\ pc[F] = "f_look"
  /\ \E x \in (IF FlusherMayNeedX THEN BOOLEAN ELSE {FALSE}) :
       IF x \* a state that keeps the exclusive path
         THEN /\ fx' = TRUE /\ wmu' = None /\ fmu' = None /\ Goto(F, "x_wnf")
              /\ UNCHANGED <<active, frozen>>
         ELSE IF active
         THEN /\ frozen' = TRUE /\ active' = FALSE /\ wmu' = None /\ Goto(F, "f_inst")
              /\ UNCHANGED <<fmu, fx>>
         ELSE /\ wmu' = None /\ fmu' = None
              /\ Goto(F, IF IdleTickExclusive THEN "x_wnf" ELSE "f_idle")
              /\ UNCHANGED <<active, frozen, fx>>
  /\ UNCHANGED <<turn, vmu, vcount, gate, wh, fwaiting, fawaited, yielding, txv, txidle>>

\* doFlushExclusive: it flushes if there is work, and lets everything go.
FXWork ==
  /\ pc[F] = "x_work"
  /\ active' = IF fx THEN FALSE ELSE active
  /\ fx' = FALSE /\ gate' = None /\ fmu' = None /\ wmu' = None /\ Goto(F, "f_idle")
  /\ UNCHANGED <<turn, vmu, vcount, wh, fwaiting, fawaited, yielding, frozen, txv, txidle>>

(* The grace period and the install, holding flushMu: at any point in it   *)
(* the flusher lets flushMu go to a waiter (yieldFlush), or finishes and   *)
(* drops the frozen memtable.                                               *)
FInst ==
  /\ pc[F] = "f_inst"
  /\ \/ /\ fawaited > 0
        /\ fmu' = None /\ yielding' = TRUE /\ Goto(F, "f_yield")
        /\ UNCHANGED frozen
     \/ /\ frozen' = FALSE /\ fmu' = None /\ Goto(F, "f_idle")
        /\ UNCHANGED yielding
  /\ UNCHANGED <<turn, vmu, vcount, gate, wmu, wh, fwaiting, fawaited, active, fx, txv, txidle>>

\* A waiter has been admitted: take flushMu back, ahead of the others.
FYield ==
  /\ pc[F] = "f_yield" /\ ~yielding
  /\ fwaiting' = TRUE /\ Goto(F, "f_fmu")
  /\ UNCHANGED <<turn, vmu, vcount, gate, fmu, wmu, wh, fawaited, yielding, active, frozen, fx, txv, txidle>>

FlusherNext == FTick \/ FFmu \/ FWmu \/ FWait \/ FLook \/ FInst \/ FYield
               \/ XLock(F) \/ FXWork

-----------------------------------------------------------------------------
(* A WriteTx: beginSharedTx to endSharedTx. It asks viewsOpen(), a TryLock *)
(* of viewGate. If a View is open it takes flushMu as a waiter, and does   *)
(* not install a frozen memtable that it can leave: that would wait for    *)
(* the View, which may be its caller's own.                                *)

TStart(t) ==
  /\ pc[t] = "t_idle" /\ Goto(t, "t_probe")
  /\ UNCHANGED <<turn, vmu, vcount, gate, fmu, wmu, wh, fwaiting, fawaited, yielding, active, frozen, fx, txv, txidle>>

TProbe(t) ==
  /\ pc[t] = "t_probe"
  /\ txv' = [txv EXCEPT ![t] = gate # None]
  /\ txidle' = [txidle EXCEPT ![t] = gate = F /\ ~fx]
  /\ IF gate # None
       THEN /\ Goto(t, "t_wnf") /\ UNCHANGED fwaiting
       ELSE /\ fwaiting' = TRUE /\ Goto(t, "t_fmu")     \* lockFlush
  /\ UNCHANGED <<turn, vmu, vcount, gate, fmu, wmu, wh, fawaited, yielding, active, frozen, fx>>

TFmu(t) ==
  /\ pc[t] = "t_fmu" /\ fmu = None
  /\ fmu' = t /\ fwaiting' = FALSE /\ Goto(t, "t_wmu")
  /\ UNCHANGED <<turn, vmu, vcount, gate, wmu, wh, fawaited, yielding, active, frozen, fx, txv, txidle>>

\* lockFlushWaiter.
TWnf(t) ==
  /\ pc[t] = "t_wnf" /\ ~fwaiting
  /\ fawaited' = fawaited + 1 /\ Goto(t, "t_wfmu")
  /\ UNCHANGED <<turn, vmu, vcount, gate, fmu, wmu, wh, fwaiting, yielding, active, frozen, fx, txv, txidle>>

TWFmuAdmit(t) ==
  /\ pc[t] = "t_wfmu" /\ fmu = None /\ ~fwaiting
  /\ fmu' = t /\ fawaited' = fawaited - 1 /\ yielding' = FALSE /\ Goto(t, "t_wmu")
  /\ UNCHANGED <<turn, vmu, vcount, gate, wmu, wh, fwaiting, active, frozen, fx, txv, txidle>>

TWFmuAway(t) ==
  /\ pc[t] = "t_wfmu" /\ fmu = None /\ fwaiting
  /\ fawaited' = fawaited - 1 /\ Goto(t, "t_wnf")
  /\ UNCHANGED <<turn, vmu, vcount, gate, fmu, wmu, wh, fwaiting, yielding, active, frozen, fx, txv, txidle>>

TWmu(t) ==
  /\ pc[t] = "t_wmu" /\ wmu = None
  /\ wmu' = t /\ Goto(t, "t_wait")
  /\ UNCHANGED <<turn, vmu, vcount, gate, fmu, wh, fwaiting, fawaited, yielding, active, frozen, fx, txv, txidle>>

TWait(t) ==
  /\ pc[t] = "t_wait" /\ wh = {} /\ Goto(t, "t_begin")
  /\ UNCHANGED <<turn, vmu, vcount, gate, fmu, wmu, wh, fwaiting, fawaited, yielding, active, frozen, fx, txv, txidle>>

(* With the writers stopped. Told no View is open, it installs what is     *)
(* frozen, rotates and installs again: it begins over FlexSpace alone.     *)
(* Told one is open, it installs a frozen memtable only to make room to    *)
(* rotate, and only if that one's grace period has ended, else it fails    *)
(* (ErrMemoryFull; GraceYield.tla, TFail); and what it rotates it leaves   *)
(* frozen: it begins over a frozen memtable.                               *)
TBegin(t) ==
  /\ pc[t] = "t_begin"
  /\ \/ /\ frozen' = IF active THEN txv[t]
                     ELSE IF txv[t] THEN frozen ELSE FALSE
        /\ active' = FALSE /\ Goto(t, "t_body")
        /\ UNCHANGED <<fmu, wmu, txv, txidle>>
     \/ /\ txv[t] /\ frozen /\ active
        /\ fmu' = None /\ wmu' = None /\ Goto(t, "t_idle")
        /\ txv' = [txv EXCEPT ![t] = FALSE] /\ txidle' = [txidle EXCEPT ![t] = FALSE]
        /\ UNCHANGED <<active, frozen>>
  /\ UNCHANGED <<turn, vmu, vcount, gate, wh, fwaiting, fawaited, yielding, fx>>

\* Commit or Rollback, when the caller likes.
TEnd(t) ==
  /\ pc[t] = "t_body"
  /\ active' \in BOOLEAN
  /\ fmu' = None /\ wmu' = None /\ Goto(t, "t_idle")
  /\ txv' = [txv EXCEPT ![t] = FALSE] /\ txidle' = [txidle EXCEPT ![t] = FALSE]
  /\ UNCHANGED <<turn, vmu, vcount, gate, wh, fwaiting, fawaited, yielding, frozen, fx>>

TMove(t) == TProbe(t) \/ TFmu(t) \/ TWnf(t) \/ TWFmuAdmit(t) \/ TWFmuAway(t)
            \/ TWmu(t) \/ TWait(t) \/ TBegin(t)
TxNext(t) == TStart(t) \/ TEnd(t) \/ TMove(t)

-----------------------------------------------------------------------------

Next ==
  \/ \E v \in Views : ViewNext(v)
  \/ \E w \in Writers : WriterNext(w)
  \/ \E s \in Stoppers : StopperNext(s)
  \/ \E m \in Maints : MaintNext(m)
  \/ \E t \in Txs : TxNext(t)
  \/ FlusherNext

Spec == Init /\ [][Next]_vars

(* Fairness for what the code does of its own accord: every step but the   *)
(* ones a caller decides on (to start an operation; to close a View; to    *)
(* end a WriteTx). Strong, for the mutexes (Go's hands a mutex to a waiter *)
(* that has waited 1ms), and for getting flushMu between two ticks of the  *)
(* flusher (XFmuAdmit, TWFmuAdmit: a tick comes once an interval).         *)
Fair ==
  /\ \A v \in Views : SF_vars(VMove(v))
  /\ \A w \in Writers : SF_vars(WMove(w))
  /\ \A s \in Stoppers : SF_vars(SMove(s))
  /\ \A m \in Maints : SF_vars(MMove(m)) /\ SF_vars(XFmuAdmit(m))
  /\ \A t \in Txs : SF_vars(TMove(t)) /\ SF_vars(TWFmuAdmit(t))
  /\ SF_vars(FlusherNext) /\ SF_vars(XFmuAdmit(F))

\* A View may stay open for ever, and a WriteTx may never end.
LiveSpec == Spec /\ Fair

\* Every View closes and every WriteTx ends.
FairAll ==
  /\ Fair
  /\ \A v \in Views : WF_vars(VClose(v))
  /\ \A t \in Txs : WF_vars(TEnd(t))
LiveAllSpec == Spec /\ FairAll

-----------------------------------------------------------------------------
(* Safety                                                                   *)

TypeOK ==
  /\ turn \in Procs \cup {None}
  /\ vmu \in Views \cup {None}
  /\ vcount \in 0..Cardinality(Views)
  /\ gate \in Xers \cup {Group, None}
  /\ fmu \in Xers \cup Txs \cup {None}
  /\ wmu \in Xers \cup Txs \cup Stoppers \cup {None}
  /\ wh \subseteq Writers
  /\ fawaited \in 0..Cardinality(Procs)

InGroupPcs == {"v_open", "v_xmu", "v_xcnt"}

\* The view group holds viewGate exactly while it has members.
GroupOK ==
  /\ (gate = Group) <=> (vcount > 0)
  /\ vcount = Cardinality({v \in Views : pc[v] \in InGroupPcs})

\* Whoever has the exclusive lock has the database to itself.
Exclusive ==
  \A p \in Xers : pc[p] = "x_work" =>
    /\ gate = p /\ fmu = p /\ wmu = p /\ wh = {} /\ vcount = 0
    /\ \A t \in Txs : pc[t] \notin {"t_begin", "t_body"}
    /\ \A s \in Stoppers : pc[s] # "s_work"
    /\ \A q \in Xers \ {p} : pc[q] # "x_work"
    /\ pc[F] \notin {"f_look", "f_inst"}

\* A WriteTx has flushMu and has stopped the writers, for its whole length.
TxOwns ==
  \A t \in Txs : pc[t] \in {"t_begin", "t_body"} =>
    fmu = t /\ wmu = t /\ wh = {} /\ pc[F] \notin {"f_look", "f_inst"}

\* Nobody writes while the writers are stopped.
WritersStopped ==
  \A p \in Procs : pc[p] \in {"s_work", "f_look", "t_begin", "t_body", "x_work"} => wh = {}

\* A maintenance operation is asked for, or the flusher has one's work.
MaintPending ==
  \/ \E m \in Maints : pc[m] # "m_idle"
  \/ fx /\ pc[F] \in XPcs

(* viewGate is held by the view group or by maintenance, and by nobody     *)
(* else. viewsOpen() rests on it: a WriteTx or a writer that finds viewGate *)
(* held takes it that a View is open, perhaps its caller's own, and does   *)
(* not wait for one.                                                        *)
GateHeldForCause ==
  gate \in Maints \cup {Group, None} \/ (gate = F /\ fx)

\* What a View waits for, if it waits.
VWaitsFor(v) ==
  IF pc[v] = "v_turn" THEN turn
  ELSE IF pc[v] \in {"v_mu", "v_xmu"} THEN vmu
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

(* Rule L5's side condition, for the Lean no-deadlock theorem: a View      *)
(* leaving its group waits for viewMu while the group holds viewGate, and  *)
(* whoever holds viewMu then is not itself waiting.                        *)
ViewExitNeverWaits ==
  \A v \in Views : pc[v] = "v_xmu" /\ vmu # None => VWaitsFor(vmu) = None

(* A WriteTx runs over a frozen memtable only because a View was open, or  *)
(* maintenance was waiting, when it began: never because an idle flusher   *)
(* held viewGate.                                                           *)
TxOverFrozenForCause ==
  \A t \in Txs : pc[t] = "t_body" /\ frozen => txv[t] /\ ~txidle[t]

-----------------------------------------------------------------------------
(* Liveness                                                                 *)

(* Under LiveSpec, where open Views need not close and a WriteTx need not  *)
(* end: a View that starts to open, opens, unless maintenance is pending.  *)
ViewsOpen ==
  \A v \in Views : pc[v] = "v_turn" ~> (pc[v] = "v_open" \/ MaintPending)

(* Under LiveAllSpec: everything that starts, finishes. Maintenance gets   *)
(* in although Views keep opening (the turnstile).                         *)
AllFinish ==
  /\ \A v \in Views : pc[v] = "v_turn" ~> pc[v] = "v_open"
  /\ \A v \in Views : pc[v] = "v_xmu" ~> pc[v] = "v_idle"
  /\ \A w \in Writers : pc[w] \in {"w_turn", "w_gate"} ~> pc[w] = "w_idle"
  /\ \A s \in Stoppers : pc[s] \in {"s_turn", "s_wmu"} ~> pc[s] = "s_idle"
  /\ \A m \in Maints : pc[m] = "x_wnf" ~> pc[m] = "m_idle"
  /\ \A t \in Txs : pc[t] = "t_probe" ~> pc[t] \in {"t_body", "t_idle"}
  /\ frozen ~> ~frozen

MaintGetsIn == \A m \in Maints : pc[m] = "x_wnf" ~> pc[m] = "x_work"
=============================================================================
