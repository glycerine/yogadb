------------------------------- MODULE TxRange -------------------------------
(***************************************************************************)
(* A WriteTx's writes over the layers it reads: Put, Delete, DeleteRange  *)
(* and Clear, each done as the code does it, against one map that says    *)
(* what every key holds.                                                   *)
(*                                                                         *)
(* A WriteTx that runs with readers going on holds flushMu and has        *)
(* stopped the writers, so nothing but the transaction changes any layer. *)
(* It begins with an empty active memtable. Below it there is FlexSpace,  *)
(* and, if viewGate was held when it began (ViewGate.tla, TBegin), a      *)
(* frozen memtable that was not installed, or only partly: three layers.  *)
(* A reader takes a key from the first layer that holds it, a tombstone   *)
(* included.                                                               *)
(*                                                                         *)
(* DeleteRange and Clear write a tombstone, in the active memtable, for   *)
(* each key of the range that is live (and inline, unless includeLarge).  *)
(* They find those keys layer by layer (db.go):                            *)
(*                                                                         *)
(*   phase 1   tombstoneMemRange: the active memtable's live keys; then,  *)
(*             ScanFrozen, the frozen memtable's, FrozenSkipsActive       *)
(*             leaving out those the active memtable holds;                *)
(*   phase 2   deleteRangeFlexSpace: FlexSpace's live keys that no        *)
(*             memtable holds (memtableShadowsKeyLocked): ShadowBoth      *)
(*             asks both memtables, else the active one only.             *)
(*                                                                         *)
(* Until 63d2b49 the code was ScanFrozen = FALSE and ShadowBoth = FALSE,  *)
(* right as long as no transaction ran over a frozen memtable             *)
(* (AllowFrozen = FALSE passes with them). The three constants are the    *)
(* three parts of the fix: turning any one off is caught.                 *)
(*                                                                         *)
(* No model had a write that reads the layers first: Layers.lean and      *)
(* MVCC.tla have Put alone.                                                *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS Keys, None,
          MaxOps,             \* operations in the transaction
          AllowFrozen,        \* a transaction may begin over a frozen memtable
          ScanFrozen,         \* phase 1 scans the frozen memtable too
          FrozenSkipsActive,  \* ... but not the keys the active memtable holds
          ShadowBoth          \* phase 2 skips the keys either memtable holds

\* An entry: a tombstone, a live inline value, a live large value (VLOG).
Entries == {"T", "S", "L"}
Slot    == Entries \cup {None}
Empty   == [k \in Keys |-> None]

VARIABLES
  active, frozen, lower,   \* [Keys -> Slot]
  abs,        \* what each key holds: None (absent), "S" or "L" (ghost)
  abs0,       \* ... when the transaction began
  n, expN,    \* the last DeleteRange's count, and the number of keys it deleted
  ops,        \* operations done
  phase       \* "tx", then after Commit: "flush" | "rotated" | "done"; or "rolledback"

vars == <<active, frozen, lower, abs, abs0, n, expN, ops, phase>>

Live(e)       == e \in {"S", "L"}
Elig(e, incl) == e = "S" \/ (e = "L" /\ incl)
Val(e)        == IF Live(e) THEN e ELSE None

\* The first layer that holds k decides it (D1).
Top(a, f, l, k) == IF a[k] # None THEN a[k] ELSE IF f[k] # None THEN f[k] ELSE l[k]
View(k)         == Val(Top(active, frozen, lower, k))

Init ==
  /\ active = Empty
  /\ frozen \in (IF AllowFrozen THEN [Keys -> Slot] ELSE {Empty})
  \* Any lower layer: one that holds part of the frozen memtable already
  \* (an install that yielded to the transaction) is among them.
  /\ lower \in [Keys -> Slot]
  /\ abs = [k \in Keys |-> Val(Top(Empty, frozen, lower, k))]
  /\ abs0 = abs
  /\ n = 0 /\ expN = 0 /\ ops = 0
  /\ phase = "tx"

-----------------------------------------------------------------------------
(* The transaction                                                          *)

Put(k, e) ==
  /\ phase = "tx" /\ ops < MaxOps
  /\ active' = [active EXCEPT ![k] = e]
  /\ abs' = [abs EXCEPT ![k] = e]
  /\ ops' = ops + 1
  /\ UNCHANGED <<frozen, lower, abs0, n, expN, phase>>

Delete(k) ==
  /\ phase = "tx" /\ ops < MaxOps
  /\ active' = [active EXCEPT ![k] = "T"]
  /\ abs' = [abs EXCEPT ![k] = None]
  /\ ops' = ops + 1
  /\ UNCHANGED <<frozen, lower, abs0, n, expN, phase>>

\* Tombstones for the keys of S.
Tomb(a, S) == [k \in Keys |-> IF k \in S THEN "T" ELSE a[k]]

(* DeleteRange over the keys R (any set: each key is decided alone), and   *)
(* Clear, which is R = Keys.                                                *)
DeleteRange(R, incl) ==
  /\ phase = "tx" /\ ops < MaxOps
  /\ LET \* phase 1, the active memtable
         A1 == {k \in R : Live(active[k]) /\ Elig(active[k], incl)}
         a1 == Tomb(active, A1)
         \* phase 1, the frozen memtable
         F1 == IF ScanFrozen
                 THEN {k \in R : /\ Live(frozen[k]) /\ Elig(frozen[k], incl)
                                 /\ (FrozenSkipsActive => a1[k] = None)}
                 ELSE {}
         a2 == Tomb(a1, F1)
         \* phase 2, FlexSpace
         Shadowed(k) == a2[k] # None \/ (ShadowBoth /\ frozen[k] # None)
         L1 == {k \in R : Live(lower[k]) /\ Elig(lower[k], incl) /\ ~Shadowed(k)}
         a3 == Tomb(a2, L1)
         \* what it has to do
         D  == {k \in R : abs[k] # None /\ Elig(abs[k], incl)}
     IN /\ active' = a3
        /\ n' = Cardinality(A1) + Cardinality(F1) + Cardinality(L1)
        /\ expN' = Cardinality(D)
        /\ abs' = [k \in Keys |-> IF k \in D THEN None ELSE abs[k]]
  /\ ops' = ops + 1
  /\ UNCHANGED <<frozen, lower, abs0, phase>>

Commit ==
  /\ phase = "tx"
  /\ phase' = "flush"
  /\ UNCHANGED <<active, frozen, lower, abs, abs0, n, expN, ops>>

\* The active memtable holds the transaction's versions alone: it goes.
Rollback ==
  /\ phase = "tx"
  /\ active' = Empty /\ abs' = abs0
  /\ phase' = "rolledback"
  /\ UNCHANGED <<frozen, lower, abs0, n, expN, ops>>

-----------------------------------------------------------------------------
(* After it: the flusher installs the frozen memtable and drops it,        *)
(* rotates the transaction's memtable, installs and drops that.            *)

Install(k) ==
  /\ phase \in {"flush", "rotated"} /\ frozen[k] # None /\ lower[k] # frozen[k]
  /\ lower' = [lower EXCEPT ![k] = frozen[k]]
  /\ UNCHANGED <<active, frozen, abs, abs0, n, expN, ops, phase>>

Installed == \A k \in Keys : frozen[k] # None => lower[k] = frozen[k]

Drop ==
  /\ phase \in {"flush", "rotated"} /\ Installed
  /\ IF phase = "flush"
       THEN /\ frozen' = active /\ active' = Empty /\ phase' = "rotated"   \* drop, then rotate
       ELSE /\ frozen' = Empty /\ phase' = "done" /\ UNCHANGED active
  /\ UNCHANGED <<lower, abs, abs0, n, expN, ops>>

Next ==
  \/ \E k \in Keys, e \in {"S", "L"} : Put(k, e)
  \/ \E k \in Keys : Delete(k)
  \/ \E R \in (SUBSET Keys) \ {{}}, incl \in BOOLEAN : DeleteRange(R, incl)
  \/ Commit \/ Rollback
  \/ \E k \in Keys : Install(k)
  \/ Drop

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------

TypeOK ==
  /\ active \in [Keys -> Slot] /\ frozen \in [Keys -> Slot] /\ lower \in [Keys -> Slot]
  /\ abs \in [Keys -> {None, "S", "L"}]

(* The transaction reads its own writes, and every reader after it reads   *)
(* what it left: at every step, through the installs too, each key reads   *)
(* as what it holds. After a DeleteRange no key of the range that it was   *)
(* to delete is left.                                                       *)
ViewMatches == \A k \in Keys : View(k) = abs[k]

\* DeleteRange returns the number of keys it deleted: one tombstone each.
CountExact == n = expN

\* In the end FlexSpace alone holds it.
LowerMatches == phase = "done" => \A k \in Keys : Val(lower[k]) = abs[k]
=============================================================================
