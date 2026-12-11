---------------------------- MODULE MCNewLocking ----------------------------
(* Model-checking wrapper: symmetry for the safety runs.                   *)
EXTENDS NewLocking, TLC
Symm == Permutations(Writers) \cup Permutations(Getters)
        \cup Permutations(Viewers) \cup Permutations(Keys)
=============================================================================
