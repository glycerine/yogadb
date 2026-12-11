---------------------------- MODULE StripedLock ----------------------------
(* An array of NStripes mutexes used as a reader-writer lock               *)
(* (NEW_LOCKING.md section 4, ranks 3 and 4).                              *)
(*                                                                         *)
(*   reader:  wait while sweepPending; lock any one stripe; read; unlock.  *)
(*   sweeper: lock the outer mutex (flushMu); set sweepPending; lock every *)
(*            stripe in index order; work; unlock all; clear sweepPending. *)
(*                                                                         *)
(* Checked: it refines RWLock, it cannot deadlock, and a sweep completes   *)
(* under weak fairness. With UsePending = FALSE the last property fails:   *)
(* readers can re-take a stripe forever.                                   *)
EXTENDS Naturals, FiniteSets

CONSTANTS Readers, Sweepers, NStripes, None,
          UsePending     \* TRUE = the design

VARIABLES owner,     \* [1..NStripes -> thread or None]
          outer,     \* holder of the outer mutex, or None
          pending,   \* the sweepPending flag
          pc,        \* [thread -> control state]
          want,      \* [reader -> stripe it chose]
          idx        \* [sweeper -> next stripe to lock]

vars == <<owner, outer, pending, pc, want, idx>>
Stripes == 1..NStripes
Threads == Readers \cup Sweepers

Init == /\ owner = [i \in Stripes |-> None]
        /\ outer = None
        /\ pending = FALSE
        /\ pc = [t \in Threads |-> "idle"]
        /\ want = [r \in Readers |-> 1]
        /\ idx = [s \in Sweepers |-> 1]

---------------------------------------------------------------------------
RChoose(r) == /\ pc[r] = "idle"
              /\ (UsePending => ~pending)
              /\ \E i \in Stripes : want' = [want EXCEPT ![r] = i]
              /\ pc' = [pc EXCEPT ![r] = "want"]
              /\ UNCHANGED <<owner, outer, pending, idx>>

RLock(r) == /\ pc[r] = "want"
            /\ owner[want[r]] = None
            /\ owner' = [owner EXCEPT ![want[r]] = r]
            /\ pc' = [pc EXCEPT ![r] = "reading"]
            /\ UNCHANGED <<outer, pending, want, idx>>

RUnlock(r) == /\ pc[r] = "reading"
              /\ owner' = [owner EXCEPT ![want[r]] = None]
              /\ pc' = [pc EXCEPT ![r] = "idle"]
              /\ UNCHANGED <<outer, pending, want, idx>>

SOuter(s) == /\ pc[s] = "idle"
             /\ outer = None
             /\ outer' = s
             /\ pc' = [pc EXCEPT ![s] = "flag"]
             /\ UNCHANGED <<owner, pending, want, idx>>

SFlag(s) == /\ pc[s] = "flag"
            /\ pending' = TRUE
            /\ idx' = [idx EXCEPT ![s] = 1]
            /\ pc' = [pc EXCEPT ![s] = "sweep"]
            /\ UNCHANGED <<owner, outer, want>>

STake(s) == /\ pc[s] = "sweep"
            /\ owner[idx[s]] = None
            /\ owner' = [owner EXCEPT ![idx[s]] = s]
            /\ IF idx[s] = NStripes
                 THEN pc' = [pc EXCEPT ![s] = "excl"] /\ UNCHANGED idx
                 ELSE idx' = [idx EXCEPT ![s] = idx[s] + 1] /\ UNCHANGED pc
            /\ UNCHANGED <<outer, pending, want>>

SRelease(s) == /\ pc[s] = "excl"
               /\ owner' = [i \in Stripes |-> None]
               /\ pending' = FALSE
               /\ pc' = [pc EXCEPT ![s] = "rel"]
               /\ UNCHANGED <<outer, want, idx>>

SOuterRel(s) == /\ pc[s] = "rel"
                /\ outer' = None
                /\ pc' = [pc EXCEPT ![s] = "idle"]
                /\ UNCHANGED <<owner, pending, want, idx>>

Next == \/ \E r \in Readers : RChoose(r) \/ RLock(r) \/ RUnlock(r)
        \/ \E s \in Sweepers : SOuter(s) \/ SFlag(s) \/ STake(s)
                                  \/ SRelease(s) \/ SOuterRel(s)

\* A reader that holds a stripe finishes; a sweeper keeps going. Readers
\* are never obliged to start, and nothing here is strongly fair.
Fairness == /\ \A r \in Readers : WF_vars(RLock(r)) /\ WF_vars(RUnlock(r))
            /\ \A s \in Sweepers : WF_vars(SFlag(s)) /\ WF_vars(STake(s))
                                   /\ WF_vars(SRelease(s)) /\ WF_vars(SOuterRel(s))

Spec == Init /\ [][Next]_vars /\ Fairness

---------------------------------------------------------------------------
TypeOK == /\ owner \in [Stripes -> Threads \cup {None}]
          /\ outer \in Sweepers \cup {None}
          /\ pending \in BOOLEAN
          /\ want \in [Readers -> Stripes]
          /\ idx \in [Sweepers -> Stripes]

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
                        pc[s] \in {"flag", "sweep", "excl", "rel"} => outer = s

SweepCompletes == \A s \in Sweepers : (pc[s] = "sweep") ~> (pc[s] = "excl")
=============================================================================
