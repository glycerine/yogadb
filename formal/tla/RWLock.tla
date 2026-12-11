------------------------------ MODULE RWLock ------------------------------
(* The abstract reader-writer lock that the striped lock must implement.   *)
(* Any number of readers, or one sweeper, never both.                      *)
EXTENDS Naturals, FiniteSets

CONSTANTS Readers, Sweepers

VARIABLES rd,   \* readers holding the lock shared
          wr    \* sweepers holding the lock exclusively

Init == rd = {} /\ wr = {}

RAcq(r) == r \notin rd /\ wr = {} /\ rd' = rd \cup {r} /\ UNCHANGED wr
RRel(r) == r \in rd /\ rd' = rd \ {r} /\ UNCHANGED wr
WAcq(s) == wr = {} /\ rd = {} /\ wr' = {s} /\ UNCHANGED rd
WRel(s) == s \in wr /\ wr' = {} /\ UNCHANGED rd

Next == \/ \E r \in Readers : RAcq(r) \/ RRel(r)
        \/ \E s \in Sweepers : WAcq(s) \/ WRel(s)

Spec == Init /\ [][Next]_<<rd, wr>>

Exclusion == /\ (wr # {} => rd = {})
             /\ Cardinality(wr) <= 1
=============================================================================
