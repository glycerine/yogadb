----------------------------- MODULE MCViewGate -----------------------------
(* Model-checking wrapper: symmetry for the safety runs.                   *)
EXTENDS ViewGate, TLC
Sym == Permutations(Views) \cup Permutations(Writers) \cup Permutations(Stoppers)
       \cup Permutations(Txs) \cup Permutations(Flushers) \cup Permutations(Syncers)
       \cup Permutations(Maints)
=============================================================================
