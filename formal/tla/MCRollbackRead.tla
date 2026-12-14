--------------------------- MODULE MCRollbackRead ---------------------------
(* Model-checking wrapper: symmetry.                                       *)
EXTENDS RollbackRead, TLC
Sym == Permutations(Readers) \cup Permutations(Mems)
=============================================================================
