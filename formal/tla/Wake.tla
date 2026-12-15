------------------------------- MODULE Wake -------------------------------
(***************************************************************************)
(* The waker of wake.go: waiting, with no clock, for a condition that     *)
(* other goroutines make true.                                             *)
(*                                                                         *)
(* yogadb's waits used to poll: runtime.Gosched a few times, then          *)
(* time.Sleep. A sleep needs the clock. Under testing/synctest the clock  *)
(* moves only when every goroutine of the bubble is durably blocked, and  *)
(* one waiting on a sync.Mutex is not: if the sleeper, or its caller,     *)
(* holds that mutex, the sleep never ends (GraceWake.tla has the case     *)
(* that was hit). So no wait sleeps. A waiter blocks on a channel, which  *)
(* is durable, and whoever makes its condition true closes the channel.   *)
(*                                                                         *)
(*   waiter:  waiters++                  (enter)                           *)
(*            loop: ch := the current generation's channel   (prep)       *)
(*                  if the condition holds: break            (check)      *)
(*                  <-ch                                     (block)      *)
(*            waiters--                                                    *)
(*   changer: make the condition true (an atomic store)                   *)
(*            if waiters > 0: close the current generation   (wake)       *)
(*                                                                         *)
(* The atomics are sequentially consistent: the changer reads waiters     *)
(* after its store, and the waiter reads the condition after counting     *)
(* itself and taking the generation, so one of the two sees the other.    *)
(* A wake closes the generation for every waiter that took it: one        *)
(* condition may have many waiters (commitWait), and a wake may be for    *)
(* another's condition, so a woken waiter checks again.                   *)
(*                                                                         *)
(* The instances, each a condition c, with who makes it true:             *)
(*   commitWait          a reservation slot no longer holds p: its writer *)
(*                       (mvccState.clear)                                 *)
(*   waitReadersIn       gateWaiters = 0: the reader that got its stripe  *)
(*                       (lockRead)                                        *)
(*   waitNoFlushWaiting  flushWaiting is clear: whoever got flushMu by    *)
(*                       lockFlush or lockFlushAhead                       *)
(*   yieldFlush          flushAdmits has moved: the waiter admitted to    *)
(*                       flushMu                                           *)
(* Some of these may turn false again (flushWaiting); here c may too      *)
(* (Clear), with no wake. Returns: a waiter returns if c stays true from  *)
(* some time on.                                                           *)
(*                                                                         *)
(* The switches each break one rule; every such config must violate       *)
(* Returns.                                                                *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS Waiters, Changers, MaxChanges,
          Broadcast,    \* FALSE: a one-shot token one waiter consumes
          PrepFirst,    \* FALSE: check the condition, then take the generation
          CountFirst,   \* FALSE: check the condition, then count itself
          WakeAfter     \* FALSE: the changer wakes, then stores

VARIABLES c, changes, cpc, wpc, wk, tok, waiters,
          cnt     \* cnt[w]: waiter w has counted itself in waiters

vars == <<c, changes, cpc, wpc, wk, tok, waiters, cnt>>

Init ==
  /\ c = FALSE /\ changes = 0
  /\ cpc = [x \in Changers |-> "idle"]
  /\ wpc = [w \in Waiters |-> "start"]
  /\ wk = [w \in Waiters |-> "none"]
  /\ tok = FALSE /\ waiters = 0
  /\ cnt = [w \in Waiters |-> FALSE]

Wake == IF waiters > 0
          THEN IF Broadcast
                 THEN /\ wk' = [w \in Waiters |-> IF wk[w] = "open" THEN "closed" ELSE wk[w]]
                      /\ UNCHANGED tok
                 ELSE tok' = TRUE /\ UNCHANGED wk
          ELSE UNCHANGED <<wk, tok>>

(* ---- changers ---- *)
CBegin(x) ==
  /\ cpc[x] = "idle" /\ changes < MaxChanges
  /\ changes' = changes + 1
  /\ IF WakeAfter
       THEN c' = TRUE /\ cpc' = [cpc EXCEPT ![x] = "wake"] /\ UNCHANGED <<wk, tok>>
       ELSE Wake /\ cpc' = [cpc EXCEPT ![x] = "store"] /\ UNCHANGED c
  /\ UNCHANGED <<wpc, waiters, cnt>>

CWake(x) ==
  /\ cpc[x] = "wake"
  /\ Wake
  /\ cpc' = [cpc EXCEPT ![x] = "idle"]
  /\ UNCHANGED <<c, changes, wpc, waiters, cnt>>

CStore(x) ==      \* the wrong order's second step
  /\ cpc[x] = "store"
  /\ c' = TRUE
  /\ cpc' = [cpc EXCEPT ![x] = "idle"]
  /\ UNCHANGED <<changes, wpc, wk, tok, waiters, cnt>>

(* The condition turns false again: no one is woken for that. *)
Clear(x) ==
  /\ cpc[x] = "idle" /\ changes < MaxChanges /\ c
  /\ changes' = changes + 1
  /\ c' = FALSE
  /\ UNCHANGED <<cpc, wpc, wk, tok, waiters, cnt>>

(* ---- waiters ---- *)
WSet(w, pc) == wpc' = [wpc EXCEPT ![w] = pc]

WStart(w) ==
  /\ wpc[w] = "start"
  /\ IF CountFirst THEN waiters' = waiters + 1 /\ cnt' = [cnt EXCEPT ![w] = TRUE]
                   ELSE UNCHANGED <<waiters, cnt>>
  /\ WSet(w, IF PrepFirst THEN "prep" ELSE "check")
  /\ UNCHANGED <<c, changes, cpc, wk, tok>>

WPrep(w) ==
  /\ wpc[w] = "prep"
  /\ wk' = [wk EXCEPT ![w] = "open"]
  /\ WSet(w, IF PrepFirst THEN "check" ELSE "block")
  /\ UNCHANGED <<c, changes, cpc, tok, waiters, cnt>>

WCheck(w) ==
  /\ wpc[w] = "check"
  /\ WSet(w, IF c THEN "finish"
             ELSE IF ~cnt[w] THEN "count"
             ELSE IF PrepFirst THEN "block" ELSE "prep")
  /\ UNCHANGED <<c, changes, cpc, wk, tok, waiters, cnt>>

WCount(w) ==      \* the wrong order: counted only after a failed check
  /\ wpc[w] = "count"
  /\ waiters' = waiters + 1 /\ cnt' = [cnt EXCEPT ![w] = TRUE]
  /\ WSet(w, IF PrepFirst THEN "block" ELSE "prep")
  /\ UNCHANGED <<c, changes, cpc, wk, tok>>

WBlock(w) ==
  /\ wpc[w] = "block"
  /\ IF Broadcast THEN wk[w] = "closed" /\ UNCHANGED tok
                  ELSE tok /\ tok' = FALSE
  /\ WSet(w, IF PrepFirst THEN "prep" ELSE "check")
  /\ UNCHANGED <<c, changes, cpc, wk, waiters, cnt>>

WFinish(w) ==
  /\ wpc[w] = "finish"
  /\ IF cnt[w] THEN waiters' = waiters - 1 ELSE UNCHANGED waiters
  /\ WSet(w, "done")
  /\ UNCHANGED <<c, changes, cpc, wk, tok, cnt>>

WSteps(w) == WStart(w) \/ WPrep(w) \/ WCheck(w) \/ WCount(w) \/ WBlock(w) \/ WFinish(w)

Next ==
  \/ \E x \in Changers : CBegin(x) \/ CWake(x) \/ CStore(x) \/ Clear(x)
  \/ \E w \in Waiters : WSteps(w)

(* A changer need not change anything; one that has finishes its wake.   *)
(* No step waits for time: a blocked waiter moves only when woken.       *)
Fair ==
  /\ \A w \in Waiters : WF_vars(WSteps(w))
  /\ \A x \in Changers : WF_vars(CWake(x)) /\ WF_vars(CStore(x))

Spec == Init /\ [][Next]_vars /\ Fair

TypeOK ==
  /\ waiters \in 0..Cardinality(Waiters)
  /\ c \in BOOLEAN

(* Safety: a waiter is done only if it saw the condition hold: by        *)
(* construction (WCheck). Liveness: if the condition holds from some     *)
(* time on, every waiter returns.                                        *)
Returns == \A w \in Waiters : (<>[]c) => <>(wpc[w] = "done")
=============================================================================
