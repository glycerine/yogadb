---------------------------- MODULE GraceYield ----------------------------
(***************************************************************************)
(* Does an Update called inside a View always return? (MVCC.md 4.3, 9.)  *)
(*                                                                         *)
(* A View registers; a flush's grace period waits for every View          *)
(* registered before its rotation (G2). The flusher takes flushMu,        *)
(* rotates the active memtable onto the frozen list, waits out the grace  *)
(* period, and installs the oldest frozen memtable. A WriteTx (Update)    *)
(* takes flushMu and needs an empty active memtable: it rotates if the    *)
(* frozen list has room, else installs the oldest frozen memtable, which  *)
(* waits for that one's grace period. Writers fill the active memtable    *)
(* at any time.                                                            *)
(*                                                                         *)
(* GraceYields: the flusher, waiting in a grace period, lets flushMu go   *)
(* to a WriteTx waiting for it (as it does between install chunks) and    *)
(* resumes the grace period later. MaxFrozen: the frozen list's length    *)
(* (the code has 1). Property UpdatesReturn: every View that calls Update *)
(* sees it return and closes.                                              *)
(*                                                                         *)
(* The flusher does not watch the grace period: it sleeps (FSleep) when    *)
(* the period has not ended and no WriteTx waits, and moves on only when   *)
(* woken (FWake). It used to poll with time.Sleep, which needs a clock    *)
(* that testing/synctest may never move. A View closing wakes it          *)
(* (WakeOnClose: its reader count may have reached zero), and so does a   *)
(* WriteTx starting to wait for flushMu (WakeOnAwait: awaitFlush). That   *)
(* the code's wake loses none of these is GraceWake.tla.                  *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS Views, MaxFrozen, GraceYields, FailNotWait, None,
          WakeOnClose, WakeOnAwait

VARIABLES
  vs,       \* view -> "idle" | "open" | "closed"
  up,       \* view -> its Update: "none" | "wait" | "lock" | "begun" | "done"
  reg,      \* the Views registered
  active,   \* the active memtable holds writes
  frozen,   \* frozen memtables, oldest first: each the Views its grace waits for
  mu,       \* flushMu's holder: None, "F", or the View whose Update holds it
  fpc,      \* the flusher: "idle" | "grace" | "sleep" | "install"
  woke      \* the flusher has been woken since it last slept

vars == <<vs, up, reg, active, frozen, mu, fpc, woke>>

Init ==
  /\ vs = [v \in Views |-> "idle"]
  /\ up = [v \in Views |-> "none"]
  /\ reg = {}
  /\ active = FALSE
  /\ frozen = <<>>
  /\ mu = None
  /\ fpc = "idle"
  /\ woke = FALSE

GraceDone(f) == f \cap reg = {}

(* ---- Views ---- *)
VOpen(v) ==
  /\ vs[v] = "idle"
  /\ vs' = [vs EXCEPT ![v] = "open"]
  /\ reg' = reg \cup {v}
  /\ UNCHANGED <<up, active, frozen, mu, fpc, woke>>

(* Inside its fn, the View calls Update (or does not: then up stays none). *)
VCallUpdate(v) ==
  /\ vs[v] = "open" /\ up[v] = "none"
  /\ up' = [up EXCEPT ![v] = "wait"]
  /\ woke' = (woke \/ WakeOnAwait)        \* awaitFlush
  /\ UNCHANGED <<vs, reg, active, frozen, mu, fpc>>

VClose(v) ==
  /\ vs[v] = "open" /\ up[v] \in {"none", "done"}
  /\ vs' = [vs EXCEPT ![v] = "closed"]
  /\ reg' = reg \ {v}
  /\ woke' = (woke \/ WakeOnClose)        \* its count may have reached zero
  /\ UNCHANGED <<up, active, frozen, mu, fpc>>

(* ---- the WriteTx of View v ---- *)
TLock(v) ==
  /\ up[v] = "wait" /\ mu = None
  /\ mu' = v
  /\ up' = [up EXCEPT ![v] = "lock"]
  /\ UNCHANGED <<vs, reg, active, frozen, fpc, woke>>

TBegin(v) ==
  /\ up[v] = "lock"
  /\ \/ /\ ~active
        /\ up' = [up EXCEPT ![v] = "begun"]
        /\ UNCHANGED <<frozen, active, woke>>
     \/ /\ active /\ Len(frozen) < MaxFrozen
        /\ frozen' = Append(frozen, reg)
        /\ active' = FALSE
        /\ up' = [up EXCEPT ![v] = "begun"]
     \/ /\ active /\ Len(frozen) = MaxFrozen
        /\ GraceDone(Head(frozen))      \* install the oldest: its grace first
        /\ frozen' = Tail(frozen)
        /\ UNCHANGED <<up, active, woke>>
  /\ UNCHANGED <<vs, reg, mu, fpc, woke>>

(* With a View open, a WriteTx does not wait for one (as a Put does not:  *)
(* ErrMemoryFull): it needs the frozen slot, and the oldest frozen        *)
(* memtable's grace period waits for a View, so it fails.                 *)
TFail(v) ==
  /\ FailNotWait
  /\ up[v] = "lock" /\ active /\ Len(frozen) = MaxFrozen
  /\ ~GraceDone(Head(frozen)) /\ reg # {}
  /\ mu' = None
  /\ up' = [up EXCEPT ![v] = "done"]
  /\ UNCHANGED <<vs, reg, active, frozen, fpc, woke>>

TCommit(v) ==
  /\ up[v] = "begun"
  /\ active' = TRUE
  /\ mu' = None
  /\ up' = [up EXCEPT ![v] = "done"]
  /\ UNCHANGED <<vs, reg, frozen, fpc, woke>>

(* ---- writers ---- *)
Put ==
  /\ ~active /\ \E v \in Views : vs[v] # "closed"   \* bounded: while work remains
  /\ active' = TRUE
  /\ UNCHANGED <<vs, up, reg, frozen, mu, fpc, woke>>

(* ---- the flusher ---- *)
FStart ==
  /\ fpc = "idle" /\ mu = None /\ (active \/ frozen # <<>>)
  /\ mu' = "F"
  /\ IF frozen = <<>>
       THEN /\ frozen' = <<reg>> /\ active' = FALSE
       ELSE UNCHANGED <<frozen, active, woke>>
  /\ fpc' = "grace"
  /\ UNCHANGED <<vs, up, reg, woke>>

FGraceDone ==
  /\ fpc = "grace" /\ frozen # <<>> /\ GraceDone(Head(frozen))
  /\ fpc' = "install"
  /\ UNCHANGED <<vs, up, reg, active, frozen, mu, woke>>

(* Nothing to do yet: sleep until woken. The waiter's check and its sleep *)
(* are one step here; in the code it takes the wake's generation before   *)
(* it checks (GraceWake.tla), which comes to the same.                    *)
FSleep ==
  /\ fpc = "grace" /\ frozen # <<>> /\ ~GraceDone(Head(frozen))
  /\ ~(GraceYields /\ \E v \in Views : up[v] = "wait")
  /\ fpc' = "sleep" /\ woke' = FALSE
  /\ UNCHANGED <<vs, up, reg, active, frozen, mu>>

FWake ==
  /\ fpc = "sleep" /\ woke
  /\ fpc' = "grace"
  /\ UNCHANGED <<vs, up, reg, active, frozen, mu, woke>>

(* A WriteTx waits for flushMu: hand it over (yieldFlush waits until a   *)
(* waiter is admitted); the grace period resumes later.                   *)
FYieldGrace ==
  /\ GraceYields
  /\ fpc = "grace" /\ \E v \in Views : up[v] = "wait"
  /\ \E v \in Views :
       /\ up[v] = "wait"
       /\ mu' = v
       /\ up' = [up EXCEPT ![v] = "lock"]
  /\ fpc' = "idle"
  /\ UNCHANGED <<vs, reg, active, frozen, woke>>

(* A WriteTx installed it meanwhile: nothing left to wait for. *)
FGraceGone ==
  /\ fpc = "grace" /\ frozen = <<>>
  /\ mu' = None /\ fpc' = "idle"
  /\ UNCHANGED <<vs, up, reg, active, frozen, woke>>

FInstall ==
  /\ fpc = "install"
  /\ frozen' = Tail(frozen)
  /\ mu' = None /\ fpc' = "idle"
  /\ UNCHANGED <<vs, up, reg, active, woke>>

Next ==
  \/ \E v \in Views : VOpen(v) \/ VCallUpdate(v) \/ VClose(v)
                      \/ TLock(v) \/ TBegin(v) \/ TCommit(v) \/ TFail(v)
  \/ Put \/ FStart \/ FGraceDone \/ FYieldGrace \/ FGraceGone \/ FInstall
  \/ FSleep \/ FWake

Fair == /\ \A v \in Views : WF_vars(VOpen(v)) /\ WF_vars(VClose(v))
                            /\ WF_vars(TLock(v)) /\ WF_vars(TBegin(v))
                            /\ WF_vars(TCommit(v)) /\ WF_vars(TFail(v))
        /\ WF_vars(FGraceDone) /\ WF_vars(FYieldGrace) /\ WF_vars(FGraceGone)
        /\ WF_vars(FInstall) /\ WF_vars(FStart) /\ WF_vars(FWake)

Spec == Init /\ [][Next]_vars /\ Fair

TypeOK == /\ Len(frozen) <= MaxFrozen
          /\ mu \in Views \cup {None, "F"}

(* Every View, Update or not, gets to close. *)
UpdatesReturn == <>(\A v \in Views : vs[v] = "closed")

(* The flusher is not left asleep: once the Views have closed it installs *)
(* what was frozen and written, and stops. (With UpdatesReturn alone the  *)
(* Views could all close and leave it sleeping: nothing they wait for     *)
(* needs it.)                                                              *)
FlushCompletes == <>[](fpc = "idle" /\ frozen = <<>> /\ ~active)

(* Safety: an install never starts before its grace period ends (FInstall *)
(* follows FGraceDone with flushMu held; a View cannot register into an    *)
(* older frozen memtable's set).                                           *)
InstallAfterGrace == fpc = "install" => GraceDone(Head(frozen))
=============================================================================
