---------------------------- MODULE StripedLock ----------------------------
(* An array of NStripes mutexes used as a reader-writer lock               *)
(* (NEW_LOCKING.md section 4).                                             *)
(*                                                                         *)
(*   reader:  if sweepPending is not set, lock any one stripe; read;       *)
(*            unlock. If it is set: register as held up, lock and unlock   *)
(*            the gate, lock a stripe, and only then unregister.           *)
(*   sweeper: lock the outer mutex (flushMu); wait until no reader is      *)
(*            registered (rule R1); lock the gate; set sweepPending; lock  *)
(*            every stripe in index order; work; unlock all; clear         *)
(*            sweepPending; unlock the gate.                               *)
(*                                                                         *)
(* Checked: it refines RWLock, it cannot deadlock, a sweep completes under *)
(* weak fairness, and a reader that has registered is passed by at most    *)
(* one more sweep before it reads.                                         *)
(*                                                                         *)
(* With UsePending = FALSE a sweep need not complete: readers can re-take  *)
(* a stripe forever. With SweepWaitsForReaders = FALSE (no rule R1) a      *)
(* reader held up by one sweep can be passed by every later one: nothing   *)
(* but the fairness of the mutexes then lets it in, and Go's mutex is fair *)
(* only to a waiter that has waited a millisecond.                         *)
EXTENDS Naturals, FiniteSets

CONSTANTS Readers, Sweepers, NStripes, None,
          UsePending,            \* TRUE = the design
          SweepWaitsForReaders   \* TRUE = the design (rule R1)

VARIABLES owner,     \* [1..NStripes -> thread or None]
          outer,     \* holder of the outer mutex, or None
          gate,      \* holder of the gate mutex, or None
          pending,   \* the sweepPending flag
          pc,        \* [thread -> control state]
          want,      \* [reader -> stripe it chose]
          idx,       \* [sweeper -> next stripe to lock]
          reg,       \* [reader -> registered as held up by a sweep]
          passed     \* [reader -> sweeps announced since it registered, up to 2]

vars == <<owner, outer, gate, pending, pc, want, idx, reg, passed>>
Stripes == 1..NStripes
Threads == Readers \cup Sweepers

Init == /\ owner = [i \in Stripes |-> None]
        /\ outer = None
        /\ gate = None
        /\ pending = FALSE
        /\ pc = [t \in Threads |-> "idle"]
        /\ want = [r \in Readers |-> 1]
        /\ idx = [s \in Sweepers |-> 1]
        /\ reg = [r \in Readers |-> FALSE]
        /\ passed = [r \in Readers |-> 0]

---------------------------------------------------------------------------
\* No sweep announced: straight to a stripe.
RChoose(r) == /\ pc[r] = "idle"
              /\ (UsePending => ~pending)
              /\ \E i \in Stripes : want' = [want EXCEPT ![r] = i]
              /\ pc' = [pc EXCEPT ![r] = "want"]
              /\ UNCHANGED <<owner, outer, gate, pending, idx, reg, passed>>

\* A sweep is announced. Seeing the flag and registering are two steps.
RSee(r) == /\ pc[r] = "idle"
           /\ UsePending /\ pending
           /\ pc' = [pc EXCEPT ![r] = "saw"]
           /\ UNCHANGED <<owner, outer, gate, pending, want, idx, reg, passed>>

RRegister(r) == /\ pc[r] = "saw"
                /\ reg' = [reg EXCEPT ![r] = TRUE]
                /\ passed' = [passed EXCEPT ![r] = 0]
                /\ pc' = [pc EXCEPT ![r] = "gate"]
                /\ UNCHANGED <<owner, outer, gate, pending, want, idx>>

\* Lock and unlock the gate: it is free. The reader does not look at the
\* flag again.
RGate(r) == /\ pc[r] = "gate"
            /\ gate = None
            /\ \E i \in Stripes : want' = [want EXCEPT ![r] = i]
            /\ pc' = [pc EXCEPT ![r] = "want"]
            /\ UNCHANGED <<owner, outer, gate, pending, idx, reg, passed>>

RLock(r) == /\ pc[r] = "want"
            /\ owner[want[r]] = None
            /\ owner' = [owner EXCEPT ![want[r]] = r]
            /\ reg' = [reg EXCEPT ![r] = FALSE]
            /\ pc' = [pc EXCEPT ![r] = "reading"]
            /\ UNCHANGED <<outer, gate, pending, want, idx, passed>>

RUnlock(r) == /\ pc[r] = "reading"
              /\ owner' = [owner EXCEPT ![want[r]] = None]
              /\ pc' = [pc EXCEPT ![r] = "idle"]
              /\ UNCHANGED <<outer, gate, pending, want, idx, reg, passed>>

SOuter(s) == /\ pc[s] = "idle"
             /\ outer = None
             /\ outer' = s
             /\ pc' = [pc EXCEPT ![s] = "wait"]
             /\ UNCHANGED <<owner, gate, pending, want, idx, reg, passed>>

\* Rule R1: no reader is registered.
SWait(s) == /\ pc[s] = "wait"
            /\ (SweepWaitsForReaders => \A r \in Readers : ~reg[r])
            /\ pc' = [pc EXCEPT ![s] = "gate"]
            /\ UNCHANGED <<owner, outer, gate, pending, want, idx, reg, passed>>

SGate(s) == /\ pc[s] = "gate"
            /\ gate = None
            /\ gate' = s
            /\ pc' = [pc EXCEPT ![s] = "flag"]
            /\ UNCHANGED <<owner, outer, pending, want, idx, reg, passed>>

\* Announce the sweep. Every registered reader has been passed once more.
SFlag(s) == /\ pc[s] = "flag"
            /\ pending' = TRUE
            /\ idx' = [idx EXCEPT ![s] = 1]
            /\ passed' = [r \in Readers |->
                            IF reg[r]
                              THEN (IF passed[r] < 2 THEN passed[r] + 1 ELSE 2)
                              ELSE passed[r]]
            /\ pc' = [pc EXCEPT ![s] = "sweep"]
            /\ UNCHANGED <<owner, outer, gate, want, reg>>

STake(s) == /\ pc[s] = "sweep"
            /\ owner[idx[s]] = None
            /\ owner' = [owner EXCEPT ![idx[s]] = s]
            /\ IF idx[s] = NStripes
                 THEN pc' = [pc EXCEPT ![s] = "excl"] /\ UNCHANGED idx
                 ELSE idx' = [idx EXCEPT ![s] = idx[s] + 1] /\ UNCHANGED pc
            /\ UNCHANGED <<outer, gate, pending, want, reg, passed>>

SRelease(s) == /\ pc[s] = "excl"
               /\ owner' = [i \in Stripes |-> None]
               /\ pending' = FALSE
               /\ pc' = [pc EXCEPT ![s] = "rel"]
               /\ UNCHANGED <<outer, gate, want, idx, reg, passed>>

SGateRel(s) == /\ pc[s] = "rel"
               /\ gate' = None
               /\ pc' = [pc EXCEPT ![s] = "orel"]
               /\ UNCHANGED <<owner, outer, pending, want, idx, reg, passed>>

SOuterRel(s) == /\ pc[s] = "orel"
                /\ outer' = None
                /\ pc' = [pc EXCEPT ![s] = "idle"]
                /\ UNCHANGED <<owner, gate, pending, want, idx, reg, passed>>

Next == \/ \E r \in Readers : RChoose(r) \/ RSee(r) \/ RRegister(r) \/ RGate(r)
                                 \/ RLock(r) \/ RUnlock(r)
        \/ \E s \in Sweepers : SOuter(s) \/ SWait(s) \/ SGate(s) \/ SFlag(s)
                                  \/ STake(s) \/ SRelease(s) \/ SGateRel(s)
                                  \/ SOuterRel(s)

\* A reader that has started goes on, and a sweeper keeps going. Readers
\* are never obliged to start. Nothing between a reader and a sweeper is
\* strongly fair. The one strongly fair step is a registered reader's lock
\* of its stripe: no sweep can start while it is registered, so only other
\* readers can be holding that stripe, and that much is left to the mutex.
Fairness == /\ \A r \in Readers : /\ WF_vars(RRegister(r)) /\ WF_vars(RGate(r))
                                  /\ WF_vars(RLock(r)) /\ WF_vars(RUnlock(r))
                                  /\ SF_vars(reg[r] /\ RLock(r))
            /\ \A s \in Sweepers : /\ WF_vars(SWait(s)) /\ WF_vars(SGate(s))
                                   /\ WF_vars(SFlag(s)) /\ WF_vars(STake(s))
                                   /\ WF_vars(SRelease(s)) /\ WF_vars(SGateRel(s))
                                   /\ WF_vars(SOuterRel(s))

Spec == Init /\ [][Next]_vars /\ Fairness

---------------------------------------------------------------------------
TypeOK == /\ owner \in [Stripes -> Threads \cup {None}]
          /\ outer \in Sweepers \cup {None}
          /\ gate \in Sweepers \cup {None}
          /\ pending \in BOOLEAN
          /\ want \in [Readers -> Stripes]
          /\ idx \in [Sweepers -> Stripes]
          /\ reg \in [Readers -> BOOLEAN]
          /\ passed \in [Readers -> 0..2]

\* The refinement mapping to RWLock.
ReadersIn == {r \in Readers : pc[r] = "reading"}
SweepersIn == {s \in Sweepers : pc[s] = "excl"}
RW == INSTANCE RWLock WITH rd <- ReadersIn, wr <- SweepersIn
Refines == RW!Spec

Exclusion == /\ (SweepersIn # {} => ReadersIn = {})
             /\ Cardinality(SweepersIn) <= 1

\* A sweeper in "excl" owns every stripe.
ExclOwnsAll == \A s \in Sweepers : pc[s] = "excl" =>
                   \A i \in Stripes : owner[i] = s

\* Rule L2: whoever is sweeping holds the outer mutex.
SweeperHoldsOuter == \A s \in Sweepers :
                        pc[s] \in {"wait", "gate", "flag", "sweep", "excl", "rel", "orel"}
                          => outer = s

\* The flag is set only by the gate's holder.
PendingUnderGate == pending => gate # None

\* A reader is registered exactly from RRegister to RLock.
RegOK == \A r \in Readers : reg[r] => pc[r] \in {"gate", "want"}

\* Rule R1's guarantee. Once a reader has registered, at most one more
\* sweep is announced before it reads: that of a sweeper which looked for
\* registered readers just before this one registered. (A reader that has
\* seen the flag and not yet registered is one instruction from doing so;
\* nothing is promised to a thread that does not take its own step.)
ReaderPassedOnce == \A r \in Readers : passed[r] <= 1

SweepCompletes == \A s \in Sweepers : (pc[s] = "sweep") ~> (pc[s] = "excl")
\* A sweeper is not held off for ever by rule R1.
SweeperGetsIn == \A s \in Sweepers : (pc[s] = "wait") ~> (pc[s] = "excl")
\* A registered reader reads, with no strong fairness against a sweeper.
ReaderGetsIn == \A r \in Readers : reg[r] ~> (pc[r] = "reading")
=============================================================================
