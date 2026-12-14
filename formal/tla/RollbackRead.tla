---------------------------- MODULE RollbackRead ----------------------------
(***************************************************************************)
(* A reader against a WriteTx that rolls back (writetx_shared.go,          *)
(* rollbackShared; db.go, memGetIn and getFastIn; memtable_frozen.go,      *)
(* takeSpare).                                                              *)
(*                                                                         *)
(* A WriteTx writes its versions into the active memtable, above the       *)
(* watermark, which it holds down while it runs (mvcc.reserve). A Rollback *)
(* keeps the versions where they are and swaps the memtable out for an     *)
(* empty one; the transaction's end then lets the watermark rise over      *)
(* them. Two kinds of reader:                                               *)
(*                                                                         *)
(*   A View takes its snapshot S and then loads the memtables. One that    *)
(*   loaded the memtable swapped out took S before the swap, so before the *)
(*   watermark rose: it reads below the rolled-back versions.              *)
(*                                                                         *)
(*   A Get with no read stripe loads the memtables first, and reads at the *)
(*   read stripe's cached watermark or at one it takes then. Loaded before *)
(*   the swap and read after the transaction's end, the memtable swapped   *)
(*   out shows it the rolled-back versions below the watermark. So the     *)
(*   Rollback marks that memtable (rolledBack) before the swap, and a Get  *)
(*   that finds a key in a marked memtable takes it not to be there        *)
(*   (0e99fa8; SetFlag = FALSE is the code before).                        *)
(*                                                                         *)
(* The memtable swapped out is kept as the spare and used again, emptied   *)
(* and unmarked, only after a grace period: when no reader registered      *)
(* before the epoch flipped after the swap is left. Whether the spare      *)
(* needed that was told by its drop epoch not being 0, and the epoch is 0  *)
(* until the first grace period (8134121; SpareByEpoch = TRUE is the code  *)
(* before).                                                                 *)
(*                                                                         *)
(* One key. A version's value is its HLC; 0 is the value before any write. *)
(* Not here: the frozen memtable and its install (MVCC.tla, TxRange.tla);  *)
(* a rotation installs the active memtable at once.                        *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS Readers, Mems, None, MaxClock, MaxEpoch,
          SetFlag,        \* Rollback marks the memtable it swaps out
          SwapBeforeEnd,  \* the swap comes before the transaction's end raises the watermark
          SpareByEpoch    \* a spare dropped at epoch 0 is taken for one no reader had

VARIABLES
  clock,      \* the HLC
  W,          \* the watermark (visibleHLC): versions at or below it are visible
  vis,        \* the read stripe's cached watermark
  mem,        \* [Mems -> the versions of the key in that memtable]
  flag,       \* [Mems -> rolledBack]
  mt,         \* the active memtable
  low,        \* the key's version below the memtables
  spare, spareE, spareFresh,
  unused,     \* memtables never used
  epoch, doneE, gOn, gSet,      \* the grace period (mvcc.go)
  tpc, th,    \* the WriteTx, and the version it wrote
  xpc, xm,    \* a rotation, and the memtable it takes
  comm,       \* (ghost) the committed versions
  rolled,     \* (ghost) the versions rolled back
  pc, kind, rm, rS, rv, res, floor,   \* the readers
  bad         \* (ghost) a memtable was reused under a reader that had loaded it

vars == <<clock, W, vis, mem, flag, mt, low, spare, spareE, spareFresh, unused,
          epoch, doneE, gOn, gSet, tpc, th, xpc, xm, comm, rolled,
          pc, kind, rm, rS, rv, res, floor, bad>>

Max(S) == CHOOSE x \in S : \A y \in S : y <= x
Registered == {r \in Readers : pc[r] # "idle"}

Init ==
  /\ clock = 0 /\ W = 0 /\ vis = 0
  /\ mem = [m \in Mems |-> {}] /\ flag = [m \in Mems |-> FALSE]
  /\ mt \in Mems /\ unused = Mems \ {mt}
  /\ low = 0
  /\ spare = None /\ spareE = 0 /\ spareFresh = FALSE
  /\ epoch = 0 /\ doneE = 0 /\ gOn = FALSE /\ gSet = {}
  /\ tpc = "idle" /\ th = 0 /\ xpc = "idle" /\ xm = None
  /\ comm = {0} /\ rolled = {}
  /\ pc = [r \in Readers |-> "idle"] /\ kind = [r \in Readers |-> "get"]
  /\ rm = [r \in Readers |-> None] /\ rS = [r \in Readers |-> 0]
  /\ rv = [r \in Readers |-> 0] /\ res = [r \in Readers |-> 0]
  /\ floor = [r \in Readers |-> 0]
  /\ bad = FALSE

Quiet == tpc \in {"idle", "done"} /\ xpc = "idle"

-----------------------------------------------------------------------------
(* A writer: a Put, committed at once. Not while a WriteTx runs (it has    *)
(* stopped the writers), nor during a rotation.                            *)
Put ==
  /\ Quiet /\ clock < MaxClock
  /\ clock' = clock + 1 /\ W' = clock + 1
  /\ mem' = [mem EXCEPT ![mt] = @ \cup {clock + 1}]
  /\ comm' = comm \cup {clock + 1}
  /\ UNCHANGED <<vis, flag, mt, low, spare, spareE, spareFresh, unused, epoch, doneE, gOn, gSet,
                 tpc, th, xpc, xm, rolled, pc, kind, rm, rS, rv, res, floor, bad>>

(* The WriteTx. It begins over an empty active memtable (beginSharedTx     *)
(* rotates what the writers wrote), writes above the watermark, and ends.  *)
TBegin ==
  /\ tpc = "idle" /\ xpc = "idle" /\ mem[mt] = {} /\ clock < MaxClock
  /\ tpc' = "write"
  /\ UNCHANGED <<clock, W, vis, mem, flag, mt, low, spare, spareE, spareFresh, unused, epoch, doneE,
                 gOn, gSet, th, xpc, xm, comm, rolled, pc, kind, rm, rS, rv, res, floor, bad>>

TWrite ==
  /\ tpc = "write"
  /\ clock' = clock + 1 /\ th' = clock + 1
  /\ mem' = [mem EXCEPT ![mt] = @ \cup {clock + 1}]
  /\ tpc' = "end"
  /\ UNCHANGED <<W, vis, flag, mt, low, spare, spareE, spareFresh, unused, epoch, doneE, gOn, gSet,
                 xpc, xm, comm, rolled, pc, kind, rm, rS, rv, res, floor, bad>>

TCommit ==
  /\ tpc = "end"
  /\ W' = clock /\ comm' = comm \cup {th} /\ tpc' = "done"
  /\ UNCHANGED <<clock, vis, mem, flag, mt, low, spare, spareE, spareFresh, unused, epoch, doneE,
                 gOn, gSet, th, xpc, xm, rolled, pc, kind, rm, rS, rv, res, floor, bad>>

\* Rollback: the mark, then the swap, then the end; or, SwapBeforeEnd
\* FALSE, the end before the swap.
TMark ==
  /\ tpc = "end" /\ unused # {}
  /\ flag' = [flag EXCEPT ![mt] = SetFlag]
  /\ rolled' = rolled \cup {th}
  /\ tpc' = IF SwapBeforeEnd THEN "swap" ELSE "raise"
  /\ UNCHANGED <<clock, W, vis, mem, mt, low, spare, spareE, spareFresh, unused, epoch, doneE,
                 gOn, gSet, th, xpc, xm, comm, pc, kind, rm, rS, rv, res, floor, bad>>

TSwap ==
  /\ tpc = "swap" \/ (tpc = "swap2" /\ ~SwapBeforeEnd)
  /\ \E nm \in unused :
       /\ mt' = nm /\ unused' = unused \ {nm}
  /\ spare' = mt /\ spareE' = epoch /\ spareFresh' = FALSE
  /\ tpc' = IF SwapBeforeEnd THEN "raise" ELSE "done"
  /\ UNCHANGED <<clock, W, vis, mem, flag, low, epoch, doneE, gOn, gSet, th, xpc, xm, comm, rolled,
                 pc, kind, rm, rS, rv, res, floor, bad>>

\* endSharedTx: the watermark rises over what the transaction wrote.
TRaise ==
  /\ tpc = "raise"
  /\ W' = clock
  /\ tpc' = IF SwapBeforeEnd THEN "done" ELSE "swap2"
  /\ UNCHANGED <<clock, vis, mem, flag, mt, low, spare, spareE, spareFresh, unused, epoch, doneE,
                 gOn, gSet, th, xpc, xm, comm, rolled, pc, kind, rm, rS, rv, res, floor, bad>>

-----------------------------------------------------------------------------
(* The grace period: the epoch flips; it ends when the readers registered  *)
(* before the flip are gone.                                                *)
Flip ==
  /\ ~gOn /\ epoch < MaxEpoch    \* (a bound for the model checker)
  /\ epoch' = epoch + 1 /\ gOn' = TRUE /\ gSet' = Registered
  /\ UNCHANGED <<clock, W, vis, mem, flag, mt, low, spare, spareE, spareFresh, unused, doneE,
                 tpc, th, xpc, xm, comm, rolled, pc, kind, rm, rS, rv, res, floor, bad>>

GEnd ==
  /\ gOn /\ gSet = {}
  /\ doneE' = epoch /\ gOn' = FALSE
  /\ UNCHANGED <<clock, W, vis, mem, flag, mt, low, spare, spareE, spareFresh, unused, epoch, gSet,
                 tpc, th, xpc, xm, comm, rolled, pc, kind, rm, rS, rv, res, floor, bad>>

\* takeSpare's test: no reader had it, or a grace period begun after it
\* was dropped has ended.
SpareUsable ==
  /\ spare # None
  /\ \/ spareFresh
     \/ doneE > spareE
     \/ SpareByEpoch /\ spareE = 0

(* A rotation: it takes the spare if it may, else a memtable never used;   *)
(* unmarks and empties it (takeSpare, in that order); installs the active  *)
(* memtable below and swaps. The memtable swapped out is the next spare.   *)
XTake ==
  /\ Quiet
  /\ IF SpareUsable
       THEN /\ xm' = spare /\ spare' = None
            /\ flag' = [flag EXCEPT ![spare] = FALSE]
            /\ bad' = (bad \/ \E r \in Readers : pc[r] # "idle" /\ rm[r] = spare)
            /\ UNCHANGED unused
       ELSE /\ unused # {}
            /\ \E nm \in unused : xm' = nm /\ unused' = unused \ {nm}
            /\ UNCHANGED <<spare, flag, bad>>
  /\ xpc' = "clear"
  /\ UNCHANGED <<clock, W, vis, mem, mt, low, spareE, spareFresh, epoch, doneE, gOn, gSet,
                 tpc, th, comm, rolled, pc, kind, rm, rS, rv, res, floor>>

XClear ==
  /\ xpc = "clear"
  /\ mem' = [mem EXCEPT ![xm] = {}]
  /\ xpc' = "swap"
  /\ UNCHANGED <<clock, W, vis, flag, mt, low, spare, spareE, spareFresh, unused, epoch, doneE,
                 gOn, gSet, tpc, th, xm, comm, rolled, pc, kind, rm, rS, rv, res, floor, bad>>

XSwap ==
  /\ xpc = "swap"
  /\ low' = IF mem[mt] = {} THEN low ELSE Max(mem[mt])
  /\ mt' = xm /\ xm' = None
  /\ spare' = mt /\ spareE' = epoch /\ spareFresh' = FALSE
  /\ xpc' = "idle"
  /\ UNCHANGED <<clock, W, vis, mem, flag, unused, epoch, doneE, gOn, gSet, tpc, th, comm, rolled,
                 pc, kind, rm, rS, rv, res, floor, bad>>

-----------------------------------------------------------------------------
(* Readers. Each registers first.                                           *)

RStart(r) ==
  /\ pc[r] = "idle"
  /\ \E k \in {"get", "view"} :
       /\ kind' = [kind EXCEPT ![r] = k]
       /\ pc' = [pc EXCEPT ![r] = IF k = "get" THEN "g_load" ELSE "v_snap"]
  /\ floor' = [floor EXCEPT ![r] = Max(comm)]
  /\ UNCHANGED <<clock, W, vis, mem, flag, mt, low, spare, spareE, spareFresh, unused, epoch, doneE,
                 gOn, gSet, tpc, th, xpc, xm, comm, rolled, rm, rS, rv, res, bad>>

\* A Get: the memtable set, then the watermark.
GLoad(r) ==
  /\ pc[r] = "g_load"
  /\ rm' = [rm EXCEPT ![r] = mt] /\ pc' = [pc EXCEPT ![r] = "g_read"]
  /\ UNCHANGED <<clock, W, vis, mem, flag, mt, low, spare, spareE, spareFresh, unused, epoch, doneE,
                 gOn, gSet, tpc, th, xpc, xm, comm, rolled, kind, rS, rv, res, floor, bad>>

(* getVis: the newest version, if the cached watermark covers it; else at  *)
(* a watermark taken now, which the stripe then caches.                    *)
GRead(r) ==
  /\ pc[r] = "g_read"
  /\ LET vs == mem[rm[r]] IN
       IF vs = {}
         THEN /\ pc' = [pc EXCEPT ![r] = "low"] /\ UNCHANGED <<vis, rv>>
         ELSE IF Max(vs) <= vis
         THEN /\ rv' = [rv EXCEPT ![r] = Max(vs)]
              /\ pc' = [pc EXCEPT ![r] = "g_flag"] /\ UNCHANGED vis
         ELSE /\ vis' = W
              /\ LET at == {h \in vs : h <= W} IN
                   IF at = {}
                     THEN pc' = [pc EXCEPT ![r] = "low"] /\ UNCHANGED rv
                     ELSE rv' = [rv EXCEPT ![r] = Max(at)] /\ pc' = [pc EXCEPT ![r] = "g_flag"]
  /\ UNCHANGED <<clock, W, mem, flag, mt, low, spare, spareE, spareFresh, unused, epoch, doneE,
                 gOn, gSet, tpc, th, xpc, xm, comm, rolled, kind, rm, rS, res, floor, bad>>

\* memGetIn: a key found in a memtable marked rolled back is not there.
GFlag(r) ==
  /\ pc[r] = "g_flag"
  /\ IF flag[rm[r]]
       THEN pc' = [pc EXCEPT ![r] = "low"] /\ UNCHANGED res
       ELSE res' = [res EXCEPT ![r] = rv[r]] /\ pc' = [pc EXCEPT ![r] = "done"]
  /\ rv' = [rv EXCEPT ![r] = 0]
  /\ UNCHANGED <<clock, W, vis, mem, flag, mt, low, spare, spareE, spareFresh, unused, epoch, doneE,
                 gOn, gSet, tpc, th, xpc, xm, comm, rolled, kind, rm, rS, floor, bad>>

\* A View: the snapshot, then the memtable set.
VSnap(r) ==
  /\ pc[r] = "v_snap"
  /\ rS' = [rS EXCEPT ![r] = W] /\ pc' = [pc EXCEPT ![r] = "v_load"]
  /\ UNCHANGED <<clock, W, vis, mem, flag, mt, low, spare, spareE, spareFresh, unused, epoch, doneE,
                 gOn, gSet, tpc, th, xpc, xm, comm, rolled, kind, rm, rv, res, floor, bad>>

VLoad(r) ==
  /\ pc[r] = "v_load"
  /\ rm' = [rm EXCEPT ![r] = mt] /\ pc' = [pc EXCEPT ![r] = "v_read"]
  /\ UNCHANGED <<clock, W, vis, mem, flag, mt, low, spare, spareE, spareFresh, unused, epoch, doneE,
                 gOn, gSet, tpc, th, xpc, xm, comm, rolled, kind, rS, rv, res, floor, bad>>

VRead(r) ==
  /\ pc[r] = "v_read"
  /\ LET at == {h \in mem[rm[r]] : h <= rS[r]} IN
       IF at = {}
         THEN pc' = [pc EXCEPT ![r] = "low"] /\ UNCHANGED res
         ELSE res' = [res EXCEPT ![r] = Max(at)] /\ pc' = [pc EXCEPT ![r] = "done"]
  /\ UNCHANGED <<clock, W, vis, mem, flag, mt, low, spare, spareE, spareFresh, unused, epoch, doneE,
                 gOn, gSet, tpc, th, xpc, xm, comm, rolled, kind, rm, rS, rv, floor, bad>>

\* Below the memtables.
RLow(r) ==
  /\ pc[r] = "low"
  /\ res' = [res EXCEPT ![r] = low] /\ pc' = [pc EXCEPT ![r] = "done"]
  /\ UNCHANGED <<clock, W, vis, mem, flag, mt, low, spare, spareE, spareFresh, unused, epoch, doneE,
                 gOn, gSet, tpc, th, xpc, xm, comm, rolled, kind, rm, rS, rv, floor, bad>>

\* It returns, and unregisters.
RDone(r) ==
  /\ pc[r] = "done"
  /\ pc' = [pc EXCEPT ![r] = "idle"] /\ rm' = [rm EXCEPT ![r] = None]
  /\ kind' = [kind EXCEPT ![r] = "get"] /\ rS' = [rS EXCEPT ![r] = 0]
  /\ rv' = [rv EXCEPT ![r] = 0] /\ res' = [res EXCEPT ![r] = 0]
  /\ floor' = [floor EXCEPT ![r] = 0]
  /\ gSet' = gSet \ {r}
  /\ UNCHANGED <<clock, W, vis, mem, flag, mt, low, spare, spareE, spareFresh, unused, epoch, doneE,
                 gOn, tpc, th, xpc, xm, comm, rolled, bad>>

Next ==
  \/ Put \/ TBegin \/ TWrite \/ TCommit \/ TMark \/ TSwap \/ TRaise
  \/ Flip \/ GEnd \/ XTake \/ XClear \/ XSwap
  \/ \E r \in Readers : RStart(r) \/ GLoad(r) \/ GRead(r) \/ GFlag(r)
                          \/ VSnap(r) \/ VLoad(r) \/ VRead(r) \/ RLow(r) \/ RDone(r)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
TypeOK ==
  /\ clock \in 0..MaxClock /\ W \in 0..MaxClock /\ vis \in 0..MaxClock
  /\ epoch \in 0..MaxEpoch /\ doneE \in 0..MaxEpoch
  /\ mt \in Mems /\ spare \in Mems \cup {None} /\ unused \subseteq Mems
  /\ gSet \subseteq Readers

\* No reader returns a version that was rolled back.
NoRolledBackRead ==
  \A r \in Readers : pc[r] = "done" => res[r] \notin rolled

\* Nor one not committed.
OnlyCommittedRead ==
  \A r \in Readers : pc[r] = "done" /\ res[r] \notin rolled => res[r] \in comm

\* Nor one older than what was committed when it began.
NoStaleRead ==
  \A r \in Readers : pc[r] = "done" /\ res[r] \notin rolled => res[r] >= floor[r]

\* No memtable is unmarked and emptied under a reader that loaded it
\* (reuse_safe, formal/lean/NewLocking/MVCC.lean).
ReuseSafe == ~bad

\* The watermark covers no version in flight: only committed ones and
\* those rolled back.
WatermarkOK ==
  \A m \in Mems : \A h \in mem[m] : h <= W => h \in comm \cup rolled
=============================================================================
