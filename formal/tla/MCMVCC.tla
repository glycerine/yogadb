------------------------------- MODULE MCMVCC -------------------------------
EXTENDS MVCC, TLC
Sym == Permutations(Readers) \cup Permutations(Writers)
=============================================================================
