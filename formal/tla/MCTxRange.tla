------------------------------ MODULE MCTxRange ------------------------------
(* Model-checking wrapper: symmetry over the keys.                         *)
EXTENDS TxRange, TLC
Sym == Permutations(Keys)
=============================================================================
