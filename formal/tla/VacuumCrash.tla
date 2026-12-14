---------------------------- MODULE VacuumCrash ----------------------------
(***************************************************************************)
(* VacuumKV against a crash at any step (db.go, vacuumKVLocked;            *)
(* flexspace.go, recoverVacuumKV; pages.go, SyncCoW).                      *)
(*                                                                         *)
(* VacuumKV replaces two things that must change together: the file of    *)
(* intervals, by a rename of a new file over it, and the FlexTree, which  *)
(* says where in that file each interval is, by a checkpoint: new pages   *)
(* in FLEXTREE.PAGES, then a commit record. What a crash leaves is what   *)
(* was made durable: a file's content by its fsync, a directory entry (a  *)
(* file created, renamed, removed) by a sync of the directory, and until  *)
(* that sync either the old entry or the new one.                         *)
(*                                                                         *)
(* The steps now, each durable before the next: the new file; a marker    *)
(* naming the version the new tree's checkpoint will have; the            *)
(* checkpoint, in slots the old tree does not use; the rename; the        *)
(* marker's removal. Recovery, before anything else checkpoints the tree: *)
(* with the new file and the marker both there, it finishes the rename if *)
(* the tree has the marker's version and drops the new file if not.       *)
(*                                                                         *)
(* The switches are the code as it was:                                    *)
(*                                                                         *)
(*   RenameFirst = TRUE, SyncAfterRename = FALSE. The rename, then the    *)
(*   checkpoint, and the directory synced by the next Sync: a crash after *)
(*   VacuumKV had returned left the new tree over the old file (d7f27d1). *)
(*                                                                         *)
(*   RenameFirst = TRUE, SyncAfterRename = TRUE. The rename made durable, *)
(*   then the checkpoint: a crash between them left the old tree over the *)
(*   new file (c4018d0).                                                  *)
(*                                                                         *)
(*   SlotZero = TRUE. The new tree's pages were written from slot 0, over *)
(*   the old tree's, before the commit record: a crash between the two    *)
(*   left the old commit record over the new tree's pages (c4018d0).      *)
(*                                                                         *)
(*   DiscardDurably = FALSE. Recovery drops the new file and the marker   *)
(*   and does not sync the directory. The redo of the log then gives the  *)
(*   old tree the version the marker names, and after one more crash the  *)
(*   marker and the new file are back: recovery takes the tree for the    *)
(*   vacuum's. (Never the code: why recoverVacuumKV syncs.)                *)
(*                                                                         *)
(* Not here: a passive open; errors other than a crash; the block         *)
(* manager and the MEMWAL (recovery_vacuum_test.go).                      *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS MaxVac, MaxVer,
          RenameFirst, SyncAfterRename, SlotZero, DiscardDurably

NoMark == <<0, 0>>

VARIABLES
  pc,
  k,          \* vacuums begun; the k-th writes data file generation k
  data,       \* the generation of the file named FLEXSPACE.KV.SLOT_BLOCKS
  vac,        \* the generation of the file named .vacuum (0: none)
  dData, dVac,\* as the directory was last synced
  pairHist,   \* every <<data, vac>> since then: any may be what a crash leaves
  vacSynced,  \* the .vacuum file's content is complete and fsynced
  marker,     \* <<tree version, generation>>, or NoMark
  dMarker, markHist,
  tver,       \* the tree in memory
  dver,       \* the newest commit record on disk
  pages,      \* the tree versions whose pages are whole on disk
  gen,        \* [tree version -> the data generation it describes]
  fwd,        \* recovery: finish the rename
  err         \* recovery refused to open

vars == <<pc, k, data, vac, dData, dVac, pairHist, vacSynced, marker, dMarker, markHist,
          tver, dver, pages, gen, fwd, err>>
Tree == <<tver, dver, pages, gen>>
Dur  == <<dData, dVac, dMarker>>

Init ==
  /\ pc = "idle" /\ k = 0
  /\ data = 0 /\ vac = 0 /\ dData = 0 /\ dVac = 0 /\ pairHist = {<<0, 0>>}
  /\ vacSynced = FALSE
  /\ marker = NoMark /\ dMarker = NoMark /\ markHist = {NoMark}
  /\ tver = 0 /\ dver = 0 /\ pages = {0} /\ gen = [v \in 0..MaxVer |-> 0]
  /\ fwd = FALSE /\ err = FALSE

\* The directory's entries as they are become what a crash leaves.
DirSync ==
  /\ dData' = data /\ dVac' = vac /\ dMarker' = marker
  /\ pairHist' = {<<data, vac>>} /\ markHist' = {marker}

SetPair(d, v) == data' = d /\ vac' = v /\ pairHist' = pairHist \cup {<<d, v>>}
SetMark(m) == marker' = m /\ markHist' = markHist \cup {m}
Step(from, to) == pc = from /\ pc' = to

-----------------------------------------------------------------------------
(* VacuumKV.                                                                *)

VStart ==
  /\ pc = "idle" /\ k < MaxVac /\ tver < MaxVer
  /\ k' = k + 1 /\ pc' = "clean"
  /\ UNCHANGED <<data, vac, Dur, pairHist, vacSynced, marker, markHist, Tree, fwd, err>>

\* Nothing of an earlier vacuum is left.
VClean ==
  /\ pc = "clean"
  /\ IF marker # NoMark
       THEN SetMark(NoMark) /\ pc' = "cleansync"
       ELSE UNCHANGED <<marker, markHist>> /\ pc' = "write"
  /\ UNCHANGED <<k, data, vac, Dur, pairHist, vacSynced, Tree, fwd, err>>

VCleanSync ==
  /\ Step("cleansync", "write") /\ DirSync
  /\ UNCHANGED <<k, data, vac, vacSynced, marker, Tree, fwd, err>>

\* The live extents, written to a new file.
VWrite ==
  /\ Step("write", "fsync")
  /\ SetPair(data, k) /\ vacSynced' = FALSE
  /\ UNCHANGED <<k, Dur, marker, markHist, Tree, fwd, err>>

VFsync ==
  /\ Step("fsync", IF RenameFirst THEN "o_rename" ELSE "mark")
  /\ vacSynced' = TRUE
  /\ UNCHANGED <<k, data, vac, Dur, pairHist, marker, markHist, Tree, fwd, err>>

\* The marker, written and fsynced; then the directory.
VMark ==
  /\ Step("mark", "marksync")
  /\ SetMark(<<tver + 1, k>>)
  /\ UNCHANGED <<k, data, vac, Dur, pairHist, vacSynced, Tree, fwd, err>>

VMarkSync ==
  /\ Step("marksync", "pages") /\ DirSync
  /\ UNCHANGED <<k, data, vac, vacSynced, marker, Tree, fwd, err>>

\* The new tree's checkpoint: its pages are written, ...
VPages ==
  /\ Step("pages", "psync")
  /\ pages' = IF SlotZero THEN pages \ {tver} ELSE pages
  /\ UNCHANGED <<k, data, vac, Dur, pairHist, vacSynced, marker, markHist, tver, dver, gen, fwd, err>>

\* ... are fsynced, ...
VPagesSync ==
  /\ Step("psync", "commit")
  /\ pages' = pages \cup {tver + 1}
  /\ gen' = [gen EXCEPT ![tver + 1] = IF RenameFirst THEN data ELSE vac]
  /\ UNCHANGED <<k, data, vac, Dur, pairHist, vacSynced, marker, markHist, tver, dver, fwd, err>>

\* ... and the commit record makes it the tree.
VCommit ==
  /\ Step("commit", IF RenameFirst THEN "idle" ELSE "rename")
  /\ dver' = tver + 1 /\ tver' = tver + 1
  /\ UNCHANGED <<k, data, vac, Dur, pairHist, vacSynced, marker, markHist, pages, gen, fwd, err>>

VRename ==
  /\ Step("rename", "rensync")
  /\ SetPair(vac, 0)
  /\ UNCHANGED <<k, Dur, vacSynced, marker, markHist, Tree, fwd, err>>

VRenameSync ==
  /\ Step("rensync", "unmark") /\ DirSync
  /\ UNCHANGED <<k, data, vac, vacSynced, marker, Tree, fwd, err>>

VUnmark ==
  /\ Step("unmark", "unsync")
  /\ SetMark(NoMark)
  /\ UNCHANGED <<k, data, vac, Dur, pairHist, vacSynced, Tree, fwd, err>>

VUnmarkSync ==
  /\ Step("unsync", "idle") /\ DirSync
  /\ UNCHANGED <<k, data, vac, vacSynced, marker, Tree, fwd, err>>

\* As it was: the rename first.
ORename ==
  /\ Step("o_rename", IF SyncAfterRename THEN "o_rensync" ELSE "pages")
  /\ SetPair(vac, 0)
  /\ UNCHANGED <<k, Dur, vacSynced, marker, markHist, Tree, fwd, err>>

ORenameSync ==
  /\ Step("o_rensync", "pages") /\ DirSync
  /\ UNCHANGED <<k, data, vac, vacSynced, marker, Tree, fwd, err>>

-----------------------------------------------------------------------------
(* The rest of the database, between vacuums: a Sync, which syncs the      *)
(* directory if that is owed; and a checkpoint of the tree (a flush, or    *)
(* the redo of the log after a crash), which is copy-on-write.             *)
IdleDirSync ==
  /\ pc = "idle" /\ DirSync
  /\ UNCHANGED <<pc, k, data, vac, vacSynced, marker, Tree, fwd, err>>

Checkpoint ==
  /\ pc = "idle" /\ tver < MaxVer
  /\ pages' = pages \cup {tver + 1} /\ gen' = [gen EXCEPT ![tver + 1] = gen[tver]]
  /\ dver' = tver + 1 /\ tver' = tver + 1
  /\ UNCHANGED <<pc, k, data, vac, Dur, pairHist, vacSynced, marker, markHist, fwd, err>>

-----------------------------------------------------------------------------
(* A crash, at any step, recovery's included: of each directory entry     *)
(* changed since the last sync, the old one or the new one is left.        *)
Crash ==
  /\ \E p \in pairHist, m \in markHist :
       /\ data' = p[1] /\ vac' = p[2] /\ dData' = p[1] /\ dVac' = p[2] /\ pairHist' = {p}
       /\ marker' = m /\ dMarker' = m /\ markHist' = {m}
  /\ tver' = dver /\ pc' = "r_start" /\ fwd' = FALSE
  /\ UNCHANGED <<k, vacSynced, dver, pages, gen, err>>

(* Recovery (recoverVacuumKV), with the tree open and the log not yet      *)
(* replayed. As it was: a .vacuum file is removed, and that is all.        *)
RStart ==
  /\ pc = "r_start"
  /\ IF RenameFirst
       THEN /\ SetPair(data, 0) /\ pc' = "idle" /\ UNCHANGED <<fwd, err>>
       ELSE LET f == vac # 0 /\ marker # NoMark /\ marker[1] = dver IN
            /\ fwd' = f
            /\ err' = (err \/ (f /\ ~vacSynced))   \* the new file is not whole
            /\ pc' = IF f THEN "r_rename" ELSE "r_drop"
            /\ UNCHANGED <<data, vac, pairHist>>
  /\ UNCHANGED <<k, Dur, vacSynced, marker, markHist, Tree>>

RRename ==
  /\ Step("r_rename", "r_sync1")
  /\ SetPair(vac, 0)
  /\ UNCHANGED <<k, Dur, vacSynced, marker, markHist, Tree, fwd, err>>

RSync1 ==
  /\ Step("r_sync1", "r_drop") /\ DirSync
  /\ UNCHANGED <<k, data, vac, vacSynced, marker, Tree, fwd, err>>

\* The marker goes, and a new file that is not the tree's.
RDrop ==
  /\ Step("r_drop", IF DiscardDurably THEN "r_sync2" ELSE "idle")
  /\ SetMark(NoMark)
  /\ IF fwd THEN UNCHANGED <<data, vac, pairHist>> ELSE SetPair(data, 0)
  /\ UNCHANGED <<k, Dur, vacSynced, Tree, fwd, err>>

RSync2 ==
  /\ Step("r_sync2", "idle") /\ DirSync
  /\ UNCHANGED <<k, data, vac, vacSynced, marker, Tree, fwd, err>>

Next ==
  \/ VStart \/ VClean \/ VCleanSync \/ VWrite \/ VFsync \/ VMark \/ VMarkSync
  \/ VPages \/ VPagesSync \/ VCommit \/ VRename \/ VRenameSync \/ VUnmark \/ VUnmarkSync
  \/ ORename \/ ORenameSync \/ IdleDirSync \/ Checkpoint
  \/ Crash \/ RStart \/ RRename \/ RSync1 \/ RDrop \/ RSync2

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
TypeOK ==
  /\ k \in 0..MaxVac /\ data \in 0..MaxVac /\ vac \in 0..MaxVac
  /\ tver \in 0..MaxVer /\ dver \in 0..MaxVer /\ pages \subseteq 0..MaxVer

(* With the database open (and after any crash, once recovery is done):    *)
(* the tree on disk is whole, and it describes the file that has the       *)
(* name.                                                                    *)
Consistent ==
  pc = "idle" => (dver \in pages /\ gen[dver] = data)

\* Recovery always opens.
Opens == ~err

\* The same of what a crash would leave now, with no vacuum under way.
DurableConsistent ==
  pc = "idle" => \A p \in pairHist : gen[dver] = p[1]
=============================================================================
