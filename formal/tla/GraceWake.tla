---------------------------- MODULE GraceWake ----------------------------
(***************************************************************************)
(* Does a goroutine waiting out a grace period always wake, with no clock? *)
(* (MVCC.md 4.7; mvcc.go graceWait, graceWaitReads; wake.go.)              *)
(*                                                                         *)
(* A grace period waits for the readers counted, before its epoch flip,   *)
(* in the old parity's counters (rs[i].rc[par]). The wait used to poll:   *)
(* runtime.Gosched, then time.Sleep. A sleep needs the clock, and under   *)
(* testing/synctest the clock moves only when every goroutine is durably  *)
(* blocked: one waiting on a sync.Mutex that the sleeper's caller holds   *)
(* is not, so the sleep never ended (brief held Shard.mu across Sync:     *)
(* TestDST_PerDocLinearizable hung). Now no wait needs the clock. The     *)
(* waiter blocks in sync.Cond.Wait until the waker's generation moves,    *)
(* and whatever could end its wait moves it: a broadcast. Here wk[w] is   *)
(* the generation waiter w read: "open", or "closed" by a wake since.     *)
(*                                                                         *)
(* The waiter (graceWait): count itself in waiters, then loop: take the   *)
(* current generation (prep); try graceEndedSince(e0), which fails if     *)
(* graceBusy is held or a counter of the old parity, read one at a time,  *)
(* is not zero; if it failed, see whether to stop (below); else block     *)
(* until the generation it took is closed.                                *)
(*                                                                         *)
(* The wakers close the current generation, if waiters > 0:               *)
(*   - a reader whose decrement brings its counter to zero, if the epoch  *)
(*     has moved since it registered (it was in the old parity; a reader  *)
(*     of the new parity wakes no one, or every Get would while a flusher *)
(*     waits out a View), and always when register retries: it counted    *)
(*     itself in the old parity, and a waiter may have read that;         *)
(*   - whoever lets graceBusy go, if a waiter's try failed on it          *)
(*     meanwhile (missed): the waiter sets missed, then reads graceBusy   *)
(*     again and tries again if it is free; the holder clears graceBusy,  *)
(*     then swaps missed. A release that woke every waiter would wake the *)
(*     waiter whose own failed try it ends: a busy loop;                  *)
(*   - awaitFlush, when a WriteTx starts waiting for flushMu.             *)
(* A waker reads waiters after its change, and the waiter its condition   *)
(* after counting itself and taking the generation: with sequentially     *)
(* consistent atomics, one of the two sees the other.                     *)
(*                                                                         *)
(* Two waiters. "F", the flusher (doFlushHeld), waits for every reader,   *)
(* Views too, and stops to yield flushMu to a WriteTx that waits for it   *)
(* (GraceYield.tla). "S" (graceWaitReads: a WriteTx begin, swapToSpare)   *)
(* holds a lock a View's goroutine may need, and must not wait long for   *)
(* a View: it waits for the point reads without bound, and for a View in  *)
(* its way only until a timer runs out (graceViewWait), then gives up.    *)
(* It used to poll for a few milliseconds whatever was in its way         *)
(* (graceEndsSoon); now Views are counted, by parity (views), before      *)
(* they count themselves as readers, and S reads views after a try        *)
(* failed: with one counted it arms the timer (tout), which wakes it      *)
(* (STimeout). The timer is the one step here that is time passing: it    *)
(* is fair, and only S's giving up on a View that stays needs it. With    *)
(* Patience = FALSE S gives up at once, with no timer; that is live too,  *)
(* but refuses every WriteTx begun beside a View however short. In the    *)
(* code both hold flushMu, so never wait at once; here they may           *)
(* (Coupled = FALSE), which the protocol must not depend on.              *)
(*                                                                         *)
(* e0 is the epoch when the memtable waited for was frozen (Freeze): the  *)
(* wait is for a grace period begun after it. One may be under way then.  *)
(* A: advanceGrace and reclaim, by writers: they hold graceBusy and never *)
(* wait.                                                                   *)
(*                                                                         *)
(* Coupled: reader r1, a View, may call Update. Its WriteTx waits for     *)
(* flushMu (T), which F yields; then, holding it, it is S; the View       *)
(* closes when its Update has returned. Not Coupled: a View closes only   *)
(* once S has returned, so S must not wait for one.                       *)
(*                                                                         *)
(* The switches turn off one wake source each, or make the channel a      *)
(* one-shot token, or reorder two steps: each such config must violate    *)
(* WaitersReturn.                                                          *)
(***************************************************************************)
EXTENDS Naturals, Integers, FiniteSets

CONSTANTS Readers, ViewReaders, Stripes, Waiters, MaxRounds, MaxAdvRuns, None,
          Coupled,        \* r1's Update is T, then S
          Broadcast,      \* FALSE: a one-shot token one waiter consumes
          PrepFirst,      \* FALSE: try first, take the generation after
          WakeOnLeave, WakeOnRetry, WakeOnRelease, WakeOnAwait,
          MissRecheck,    \* FALSE: a waiter that missed graceBusy blocks at once
          ViewCountFirst, \* FALSE: a View counts itself in views after it registers
          ViewCheck,      \* FALSE: S waits for Views too
          Patience,       \* FALSE: S gives up on a View at once, with no timer
          TimeoutWake     \* FALSE: the timer sets its flag and wakes no one

ASSUME Waiters \subseteq {"F", "S"} /\ Waiters # {} /\ ViewReaders \subseteq Readers

VARIABLES
  epoch, doneE, graceOn, busy, missed,   \* the grace period
  rc, views,                             \* reader and View counts
  e0,                                    \* -1: not frozen yet
  rpc, rep, rst, rounds,                 \* readers
  wpc, wscan, wpar, wres, waiters,       \* waiters
  wk, tok,                               \* the wake
  awaited, tpc,                          \* r1's WriteTx waiting for flushMu
  tout,                                  \* S's patience: "none", "armed", "out"
  apc, aruns                             \* advanceGrace

gvars == <<epoch, doneE, graceOn, busy, missed>>
cvars == <<rc, views>>
rvars == <<rpc, rep, rst, rounds>>
wvars == <<wpc, wscan, wpar, wres, waiters>>
kvars == <<wk, tok>>
tvars == <<awaited, tpc, tout>>
avars == <<apc, aruns>>
vars == <<gvars, cvars, e0, rvars, wvars, kvars, tvars, avars>>

Term == {"done", "yield", "gaveup"}
STerm == \A w \in Waiters \ {"F"} : wpc[w] \in Term   \* S has returned, if there is one

Init ==
  /\ epoch = 0 /\ doneE = 0 /\ graceOn = FALSE /\ busy = None /\ missed = FALSE
  /\ rc = [s \in Stripes, p \in {0, 1} |-> 0] /\ views = [p \in {0, 1} |-> 0]
  /\ e0 = -1
  /\ rpc = [r \in Readers |-> "idle"] /\ rep = [r \in Readers |-> 0]
  /\ rst = [r \in Readers |-> CHOOSE s \in Stripes : TRUE]
  /\ rounds = [r \in Readers |-> 0]
  /\ wpc = [w \in Waiters |-> "start"] /\ wk = [w \in Waiters |-> "none"]
  /\ wscan = [w \in Waiters |-> {}] /\ wpar = [w \in Waiters |-> 0]
  /\ wres = [w \in Waiters |-> "scan"] /\ waiters = 0
  /\ tok = FALSE
  /\ awaited = FALSE /\ tpc = "none" /\ tout = "none"
  /\ apc = "idle" /\ aruns = 0

(* waker.wake: close the current generation, if anyone waits. *)
Wake == IF waiters > 0
          THEN IF Broadcast
                 THEN /\ wk' = [w \in Waiters |-> IF wk[w] = "open" THEN "closed" ELSE wk[w]]
                      /\ UNCHANGED tok
                 ELSE tok' = TRUE /\ UNCHANGED wk
          ELSE UNCHANGED kvars
WakeIf(on) == IF on THEN Wake ELSE UNCHANGED kvars

OldPar == (epoch + 1) % 2
Drained == \A s \in Stripes : rc[s, OldPar] = 0

(* The memtable is frozen: its grace period is one begun after now. *)
Freeze ==
  /\ e0 = -1
  /\ e0' = epoch
  /\ UNCHANGED <<gvars, cvars, rvars, wvars, kvars, tvars, avars>>

(* ---- readers (register, unregister; a View: beginSnapshot, endSnapshot) ---- *)
RSet(r, pc) == rpc' = [rpc EXCEPT ![r] = pc]
IsView(r) == r \in ViewReaders
RC(r) == <<rst[r], rep[r] % 2>>

RStart(r) ==
  /\ rpc[r] = "idle" /\ rounds[r] < MaxRounds
  /\ \E s \in Stripes : rst' = [rst EXCEPT ![r] = s]
  /\ rep' = [rep EXCEPT ![r] = epoch]
  /\ rounds' = [rounds EXCEPT ![r] = @ + 1]
  /\ RSet(r, IF IsView(r) /\ ViewCountFirst THEN "vinc" ELSE "inc")
  /\ UNCHANGED <<gvars, cvars, e0, wvars, kvars, tvars, avars>>

RVInc(r) ==
  /\ rpc[r] = "vinc"
  /\ views' = [views EXCEPT ![rep[r] % 2] = @ + 1]
  /\ RSet(r, "inc")
  /\ UNCHANGED <<gvars, rc, e0, rep, rst, rounds, wvars, kvars, tvars, avars>>

RInc(r) ==
  /\ rpc[r] = "inc"
  /\ rc' = [rc EXCEPT ![RC(r)] = @ + 1]
  /\ RSet(r, "recheck")
  /\ UNCHANGED <<gvars, views, e0, rep, rst, rounds, wvars, kvars, tvars, avars>>

RRecheck(r) ==
  /\ rpc[r] = "recheck"
  /\ RSet(r, IF epoch # rep[r] THEN "retrydec"
             ELSE IF IsView(r) /\ ~ViewCountFirst THEN "vlate" ELSE "in")
  /\ UNCHANGED <<gvars, cvars, e0, rep, rst, rounds, wvars, kvars, tvars, avars>>

RVLate(r) ==    \* the wrong order: counted as a View only once registered
  /\ rpc[r] = "vlate"
  /\ views' = [views EXCEPT ![rep[r] % 2] = @ + 1]
  /\ RSet(r, "in")
  /\ UNCHANGED <<gvars, rc, e0, rep, rst, rounds, wvars, kvars, tvars, avars>>

(* The epoch moved while it counted itself: uncount, wake if that emptied *)
(* the counter (a waiter may have read it), and register again.           *)
RRetryDec(r) ==
  /\ rpc[r] = "retrydec"
  /\ rc' = [rc EXCEPT ![RC(r)] = @ - 1]
  /\ RSet(r, IF rc[RC(r)] = 1 THEN "retrywake" ELSE "retryv")
  /\ UNCHANGED <<gvars, views, e0, rep, rst, rounds, wvars, kvars, tvars, avars>>

RRetryWake(r) ==
  /\ rpc[r] = "retrywake"
  /\ WakeIf(WakeOnRetry)
  /\ RSet(r, "retryv")
  /\ UNCHANGED <<gvars, cvars, e0, rep, rst, rounds, wvars, tvars, avars>>

RRetryV(r) ==
  /\ rpc[r] = "retryv"
  /\ IF IsView(r) /\ ViewCountFirst
       THEN views' = [views EXCEPT ![rep[r] % 2] = @ - 1]
       ELSE UNCHANGED views
  /\ rounds' = [rounds EXCEPT ![r] = @ - 1]   \* not a read: it registers again
  /\ RSet(r, "idle")
  /\ UNCHANGED <<gvars, rc, e0, rep, rst, wvars, kvars, tvars, avars>>

(* r1, a View, calls Update: its WriteTx counts itself in flushAwaited,   *)
(* then wakes (awaitFlush).                                                *)
TCount ==
  /\ Coupled /\ "r1" \in Readers /\ rpc["r1"] = "in" /\ tpc = "none"
  /\ awaited' = TRUE /\ tpc' = "wake"
  /\ UNCHANGED <<gvars, cvars, e0, rvars, wvars, kvars, tout, avars>>

TWake ==
  /\ tpc = "wake"
  /\ WakeIf(WakeOnAwait)
  /\ tpc' = "wait"
  /\ UNCHANGED <<gvars, cvars, e0, rvars, wvars, awaited, tout, avars>>

(* The flusher has finished its wait: the WriteTx gets flushMu after it. *)
TAdmit ==
  /\ tpc = "wait" /\ wpc["F"] = "done"
  /\ tpc' = "done" /\ awaited' = FALSE
  /\ UNCHANGED <<gvars, cvars, e0, rvars, wvars, kvars, tout, avars>>

(* A View closes when its caller likes; here, once what its goroutine     *)
(* waits for has returned.                                                 *)
MayLeave(r) ==
  IF ~IsView(r) THEN TRUE
  ELSE IF Coupled THEN (r # "r1" \/ tpc = "none" \/ (tpc = "done" /\ STerm))
  ELSE STerm

(* endSnapshot: a View uncounts itself as a View first. *)
RLeaveV(r) ==
  /\ rpc[r] = "in" /\ IsView(r) /\ MayLeave(r)
  /\ views' = [views EXCEPT ![rep[r] % 2] = @ - 1]
  /\ RSet(r, "ldec")
  /\ UNCHANGED <<gvars, rc, e0, rep, rst, rounds, wvars, kvars, tvars, avars>>

(* unregister: decrement; if that emptied the counter, wake if a waiter  *)
(* is there and the epoch has moved. The code reads waiters, then the    *)
(* epoch, then wakes (which reads waiters again): three reads at three   *)
(* times. One step stands for them: the epoch only rises, so a wake the  *)
(* code does is this step taken at the time of the wake, and a wake it   *)
(* skips is this step taken when it read the zero or the unmoved epoch.  *)
RLeave(r) ==
  /\ \/ rpc[r] = "in" /\ ~IsView(r)
     \/ rpc[r] = "ldec"
  /\ rc' = [rc EXCEPT ![RC(r)] = @ - 1]
  /\ RSet(r, IF rc[RC(r)] = 1 /\ WakeOnLeave THEN "lwake" ELSE "idle")
  /\ UNCHANGED <<gvars, views, e0, rep, rst, rounds, wvars, kvars, tvars, avars>>

RLwake(r) ==
  /\ rpc[r] = "lwake"
  /\ WakeIf(epoch # rep[r])
  /\ RSet(r, "idle")
  /\ UNCHANGED <<gvars, cvars, e0, rep, rst, rounds, wvars, tvars, avars>>

(* ---- graceBusy's release: clear it, then wake if a try missed it ---- *)
SwapMissed ==
  IF WakeOnRelease /\ missed THEN missed' = FALSE /\ Wake
                             ELSE UNCHANGED missed /\ UNCHANGED kvars

(* ---- advanceGrace, reclaim (writers; hold graceBusy, never wait) ---- *)
AStart ==
  /\ apc = "idle" /\ busy = None /\ aruns < MaxAdvRuns
  /\ busy' = "A" /\ apc' = "held" /\ aruns' = aruns + 1
  /\ UNCHANGED <<epoch, doneE, graceOn, missed, cvars, e0, rvars, wvars, kvars, tvars>>

(* End the grace period under way if it has drained; then start one, or *)
(* not (the floor is not behind). One step: it holds graceBusy, and what *)
(* matters here is that it holds it for a while and lets it go.          *)
AWork ==
  /\ apc = "held"
  /\ IF graceOn /\ ~Drained
       THEN UNCHANGED <<epoch, doneE, graceOn>>
       ELSE /\ doneE' = IF graceOn THEN epoch ELSE doneE
            /\ \/ epoch' = epoch + 1 /\ graceOn' = TRUE
               \/ UNCHANGED epoch /\ graceOn' = FALSE
  /\ apc' = "release"
  /\ UNCHANGED <<busy, missed, cvars, e0, rvars, wvars, kvars, tvars, aruns>>

ARelease ==
  /\ apc = "release"
  /\ busy' = None /\ apc' = "swap"
  /\ UNCHANGED <<epoch, doneE, graceOn, missed, cvars, e0, rvars, wvars, kvars, tvars, aruns>>

ASwap ==
  /\ apc = "swap"
  /\ SwapMissed
  /\ apc' = "idle"
  /\ UNCHANGED <<epoch, doneE, graceOn, busy, cvars, e0, rvars, wvars, tvars, aruns>>

(* ---- waiters (graceWait, graceWaitReads) ---- *)
WSet(w, pc) == wpc' = [wpc EXCEPT ![w] = pc]
AfterFail == IF PrepFirst THEN "block" ELSE "prep"

WStart(w) ==
  /\ wpc[w] = "start" /\ e0 >= 0
  /\ (w = "S" /\ Coupled) => tpc = "done"   \* S is r1's WriteTx, holding flushMu
  /\ waiters' = waiters + 1
  /\ WSet(w, IF PrepFirst THEN "prep" ELSE "try")
  /\ UNCHANGED <<gvars, cvars, e0, rvars, wscan, wpar, wres, kvars, tvars, avars>>

WPrep(w) ==
  /\ wpc[w] = "prep"
  /\ wk' = [wk EXCEPT ![w] = "open"]
  /\ WSet(w, IF PrepFirst THEN "try" ELSE "block")
  /\ UNCHANGED <<gvars, cvars, e0, rvars, wscan, wpar, wres, waiters, tok, tvars, avars>>

(* graceEndedSince(e0), first step: done already; or graceBusy is held;   *)
(* or take it, and flip if no grace period is under way.                  *)
WTry(w) ==
  /\ wpc[w] = "try"
  /\ IF doneE > e0
       THEN /\ WSet(w, "finish")
            /\ UNCHANGED <<busy, epoch, graceOn, wscan, wpar, wres>>
       ELSE IF busy # None
         THEN /\ WSet(w, "check") /\ wres' = [wres EXCEPT ![w] = "busy"]
              /\ UNCHANGED <<busy, epoch, graceOn, wscan, wpar>>
         ELSE /\ busy' = w
              /\ IF graceOn THEN UNCHANGED <<epoch, graceOn>>
                            ELSE epoch' = epoch + 1 /\ graceOn' = TRUE
              /\ wpar' = [wpar EXCEPT ![w] = (IF graceOn THEN epoch + 1 ELSE epoch) % 2]
              /\ wscan' = [wscan EXCEPT ![w] = Stripes]
              /\ wres' = [wres EXCEPT ![w] = "scan"]
              /\ WSet(w, "scan")
  /\ UNCHANGED <<doneE, missed, cvars, e0, rvars, waiters, kvars, tvars, avars>>

(* drained: the old parity's counters, read one at a time. All zero: the  *)
(* grace period ends; if it began before e0, another must follow.         *)
WScan(w) ==
  /\ wpc[w] = "scan"
  /\ IF wscan[w] = {}
       THEN /\ graceOn' = FALSE /\ doneE' = epoch
            /\ WSet(w, IF epoch > e0 THEN "release" ELSE "flip")
            /\ UNCHANGED wscan
       ELSE LET s == CHOOSE x \in wscan[w] : \A y \in wscan[w] : x <= y IN
              IF rc[s, wpar[w]] # 0
                THEN WSet(w, "releasefail") /\ UNCHANGED <<wscan, graceOn, doneE>>
                ELSE /\ wscan' = [wscan EXCEPT ![w] = @ \ {s}]
                     /\ UNCHANGED <<wpc, graceOn, doneE>>
  /\ UNCHANGED <<epoch, busy, missed, cvars, e0, rvars, wpar, wres, waiters,
                 kvars, tvars, avars>>

WFlip(w) ==
  /\ wpc[w] = "flip"
  /\ epoch' = epoch + 1 /\ graceOn' = TRUE
  /\ wpar' = [wpar EXCEPT ![w] = epoch % 2]
  /\ wscan' = [wscan EXCEPT ![w] = Stripes]
  /\ WSet(w, "scan")
  /\ UNCHANGED <<doneE, busy, missed, cvars, e0, rvars, wres, waiters,
                 kvars, tvars, avars>>

WRelease(w) ==
  /\ wpc[w] \in {"release", "releasefail"}
  /\ busy' = None
  /\ WSet(w, IF wpc[w] = "release" THEN "swapdone" ELSE "swapfail")
  /\ UNCHANGED <<epoch, doneE, graceOn, missed, cvars, e0, rvars, wscan, wpar,
                 wres, waiters, kvars, tvars, avars>>

WSwap(w) ==
  /\ wpc[w] \in {"swapdone", "swapfail"}
  /\ SwapMissed
  /\ WSet(w, IF wpc[w] = "swapdone" THEN "finish" ELSE "check")
  /\ UNCHANGED <<epoch, doneE, graceOn, busy, cvars, e0, rvars, wscan, wpar,
                 wres, waiters, tvars, avars>>

(* A View that the grace period waited for must wait for: one counted in  *)
(* e0's parity, or, while the grace period begun before e0 is under way,  *)
(* in the other.                                                           *)
ViewInWay == views[e0 % 2] # 0 \/ (epoch = e0 /\ views[(e0 + 1) % 2] # 0)

(* The try failed. F stops for a WriteTx waiting for flushMu, which then  *)
(* has it. S, with a View in its way, arms its timer the first time, and  *)
(* gives up once the timer has run out. Else: block, after saying so if   *)
(* graceBusy was why.                                                      *)
SView(w) == w # "F" /\ ViewCheck /\ ViewInWay
WCheck(w) ==
  /\ wpc[w] = "check"
  /\ IF w = "F" /\ awaited
       THEN /\ WSet(w, "yield") /\ waiters' = waiters - 1
            /\ tpc' = "done" /\ awaited' = FALSE /\ UNCHANGED tout
       ELSE IF SView(w) /\ (~Patience \/ tout = "out")
         THEN /\ WSet(w, "gaveup") /\ waiters' = waiters - 1
              /\ UNCHANGED tvars
         ELSE /\ WSet(w, IF wres[w] = "busy" THEN "missed" ELSE AfterFail)
              /\ tout' = IF SView(w) /\ tout = "none" THEN "armed" ELSE tout
              /\ UNCHANGED <<waiters, awaited, tpc>>
  /\ UNCHANGED <<gvars, cvars, e0, rvars, wscan, wpar, wres, kvars, avars>>

(* The timer: time passes. It sets its flag, then wakes, as every changer. *)
(* S stops it when it returns.                                             *)
STimeout ==
  /\ tout = "armed" /\ \E w \in Waiters \ {"F"} : wpc[w] \notin Term
  /\ tout' = "out"
  /\ WakeIf(TimeoutWake)
  /\ UNCHANGED <<gvars, cvars, e0, rvars, wvars, awaited, tpc, avars>>

WMissed(w) ==
  /\ wpc[w] = "missed"
  /\ missed' = TRUE
  /\ WSet(w, "busyagain")
  /\ UNCHANGED <<epoch, doneE, graceOn, busy, cvars, e0, rvars, wscan, wpar,
                 wres, waiters, kvars, tvars, avars>>

WBusyAgain(w) ==
  /\ wpc[w] = "busyagain"
  /\ WSet(w, IF MissRecheck /\ busy = None THEN "try" ELSE AfterFail)
  /\ UNCHANGED <<gvars, cvars, e0, rvars, wscan, wpar, wres, waiters, kvars,
                 tvars, avars>>

WBlock(w) ==
  /\ wpc[w] = "block"
  /\ IF Broadcast THEN wk[w] = "closed" /\ UNCHANGED tok
                  ELSE tok /\ tok' = FALSE
  /\ WSet(w, IF PrepFirst THEN "prep" ELSE "try")
  /\ UNCHANGED <<gvars, cvars, e0, rvars, wscan, wpar, wres, waiters, wk,
                 tvars, avars>>

WFinish(w) ==
  /\ wpc[w] = "finish"
  /\ waiters' = waiters - 1
  /\ WSet(w, "done")
  /\ UNCHANGED <<gvars, cvars, e0, rvars, wscan, wpar, wres, kvars, tvars, avars>>

RSteps(r) == RVInc(r) \/ RInc(r) \/ RRecheck(r) \/ RVLate(r) \/ RRetryDec(r)
             \/ RRetryWake(r) \/ RRetryV(r) \/ RLeaveV(r) \/ RLeave(r)
             \/ RLwake(r)
WSteps(w) == WStart(w) \/ WPrep(w) \/ WTry(w) \/ WScan(w) \/ WFlip(w)
             \/ WRelease(w) \/ WSwap(w) \/ WCheck(w) \/ WMissed(w)
             \/ WBusyAgain(w) \/ WBlock(w) \/ WFinish(w)
ASteps == AWork \/ ARelease \/ ASwap

Next ==
  \/ \E r \in Readers : RStart(r) \/ RSteps(r)
  \/ \E w \in Waiters : WSteps(w)
  \/ Freeze \/ TCount \/ TWake \/ TAdmit \/ AStart \/ ASteps \/ STimeout

(* Every step is fair but starting one: a reader need not read again, a  *)
(* writer need not advance the grace period, a View need not call Update.*)
(* No step but STimeout waits for time: a blocked waiter moves only when *)
(* woken. (Where time does not pass, a synctest bubble with a goroutine  *)
(* waiting for a mutex, S waits for the View to close.)                  *)
Fair ==
  /\ \A r \in Readers : WF_vars(RSteps(r))
  /\ \A w \in Waiters : WF_vars(WSteps(w))
  /\ WF_vars(Freeze) /\ WF_vars(TWake) /\ WF_vars(TAdmit) /\ WF_vars(ASteps)
  /\ WF_vars(STimeout)

Spec == Init /\ [][Next]_vars /\ Fair

TypeOK ==
  /\ busy \in Waiters \cup {"A", None}
  /\ waiters \in 0..Cardinality(Waiters)
  /\ \A s \in Stripes, p \in {0, 1} : rc[s, p] \in 0..Cardinality(Readers)
  /\ \A p \in {0, 1} : views[p] \in 0..Cardinality(ViewReaders)
  /\ tout \in {"none", "armed", "out"}

(* Safety: a waiter is done only once every reader registered up to e0   *)
(* has left: no early wake ends a grace period.                          *)
Counted(r) == rpc[r] \in {"in", "ldec"}
GraceSafe ==
  \A w \in Waiters : wpc[w] = "done" => \A r \in Readers : ~(Counted(r) /\ rep[r] <= e0)

(* Liveness: the flusher finishes its wait or yields, with no clock; S,  *)
(* once it has begun, finishes or gives up.                               *)
WaitersReturn ==
  /\ "F" \in Waiters => <>(wpc["F"] \in Term)
  /\ \A w \in Waiters : [](wpc[w] # "start" => <>(wpc[w] \in Term))
=============================================================================
