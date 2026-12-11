---------------------------- MODULE MCNewLocking ----------------------------
(* Model-checking wrapper: symmetry for the safety runs.                   *)
EXTENDS NewLocking, TLC
Symm == Permutations(Writers \ Mergers) \cup Permutations(Mergers)
        \cup Permutations(Getters) \cup Permutations(Viewers)
        \cup Permutations(Keys)
=============================================================================
