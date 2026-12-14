------------------------------ MODULE KsLookup ------------------------------
(***************************************************************************)
(* The lock-free lookup of a memtable sub-table against a writer that adds *)
(* records (keystable.go: lookup, newVer, setHVLocked).                    *)
(*                                                                         *)
(* A version's record is in a chunk, and the chunks are found through a   *)
(* directory. A writer that needs a new chunk copies the directory with   *)
(* the chunk added and publishes the copy (versP); then it stores the     *)
(* record's number as the key's head, which is what makes it reachable.   *)
(* A reader holds no lock: whatever directory it loaded stays as it was.  *)
(*                                                                         *)
(* A lookup reads a head and then the record it names, to compare the     *)
(* key. It loaded the directory once, before its probe, on the ground     *)
(* that the directory published when the index was has every head's      *)
(* record: true of the heads stored until then, and not of one stored     *)
(* after. Such a head may name a record in a chunk the lookup's directory *)
(* has not, and the lookup indexed past the end of that directory: Get    *)
(* panicked (14e8063; DirBeforeProbe = TRUE is the code before). Now the  *)
(* directory is loaded after each head.                                    *)
(*                                                                         *)
(* PublishBeforeHead = FALSE is a writer that stores the head first: then *)
(* no order of the reader's two loads is safe.                             *)
(*                                                                         *)
(* One key, one writer, any number of readers. Not here: records reused   *)
(* after a grace period and the version chain (Chain.lean, MVCC.lean),    *)
(* and the index being replaced (the lookup then starts again).           *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS Readers, ChunkSize, MaxRecords,
          DirBeforeProbe,     \* the lookup loads the directory once, before it reads a head
          PublishBeforeHead   \* the writer publishes the directory before it stores the head

VARIABLES
  nrec,     \* records allocated: 1..nrec
  dir,      \* chunks in the directory that is published
  head,     \* the key's head: a record's number, 0 for none
  wpc, wrec,            \* the writer, and the record it is adding
  rpc, rdir, rhead,     \* the readers: the directory and the head each loaded
  bad       \* (ghost) a reader indexed past the end of its directory

vars == <<nrec, dir, head, wpc, wrec, rpc, rdir, rhead, bad>>

\* The chunk of record e (1-based), and the chunks that nrec records need.
ChunkOf(e) == (e - 1) \div ChunkSize
Need(n) == IF n = 0 THEN 0 ELSE ChunkOf(n) + 1

Init ==
  /\ nrec = 0 /\ dir = 0 /\ head = 0
  /\ wpc = "idle" /\ wrec = 0
  /\ rpc = [r \in Readers |-> "idle"]
  /\ rdir = [r \in Readers |-> 0] /\ rhead = [r \in Readers |-> 0]
  /\ bad = FALSE

-----------------------------------------------------------------------------
(* The writer: a new version of the key. newVer takes the next record,    *)
(* adding a chunk to the directory if the record is the first of one;     *)
(* setHVLocked fills the record in and stores it as the head.             *)
WAlloc ==
  /\ wpc = "idle" /\ nrec < MaxRecords
  /\ nrec' = nrec + 1 /\ wrec' = nrec + 1
  /\ wpc' = IF PublishBeforeHead THEN "publish" ELSE "head"
  /\ UNCHANGED <<dir, head, rpc, rdir, rhead, bad>>

WPublish ==
  /\ wpc = "publish"
  /\ dir' = Need(nrec)
  /\ wpc' = IF PublishBeforeHead THEN "head" ELSE "idle"
  /\ UNCHANGED <<nrec, head, wrec, rpc, rdir, rhead, bad>>

WHead ==
  /\ wpc = "head"
  /\ head' = wrec
  /\ wpc' = IF PublishBeforeHead THEN "idle" ELSE "publish"
  /\ UNCHANGED <<nrec, dir, wrec, rpc, rdir, rhead, bad>>

-----------------------------------------------------------------------------
(* A reader: the index (not modelled: one key), the directory, the head,  *)
(* the record.                                                             *)
RStart(r) ==
  /\ rpc[r] = "idle"
  /\ rpc' = [rpc EXCEPT ![r] = IF DirBeforeProbe THEN "dir" ELSE "head"]
  /\ UNCHANGED <<nrec, dir, head, wpc, wrec, rdir, rhead, bad>>

RDir(r) ==
  /\ rpc[r] = "dir"
  /\ rdir' = [rdir EXCEPT ![r] = dir]
  /\ rpc' = [rpc EXCEPT ![r] = IF DirBeforeProbe THEN "head" ELSE "rec"]
  /\ UNCHANGED <<nrec, dir, head, wpc, wrec, rhead, bad>>

RHead(r) ==
  /\ rpc[r] = "head"
  /\ rhead' = [rhead EXCEPT ![r] = head]
  /\ rpc' = [rpc EXCEPT ![r] = IF head = 0 THEN "idle" ELSE IF DirBeforeProbe THEN "rec" ELSE "dir"]
  /\ UNCHANGED <<nrec, dir, head, wpc, wrec, rdir, bad>>

\* The record the head names, in the directory the reader has.
RRec(r) ==
  /\ rpc[r] = "rec"
  /\ bad' = (bad \/ ChunkOf(rhead[r]) >= rdir[r])
  /\ rpc' = [rpc EXCEPT ![r] = "idle"]
  /\ UNCHANGED <<nrec, dir, head, wpc, wrec, rdir, rhead>>

Next ==
  \/ WAlloc \/ WPublish \/ WHead
  \/ \E r \in Readers : RStart(r) \/ RDir(r) \/ RHead(r) \/ RRec(r)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
TypeOK ==
  /\ nrec \in 0..MaxRecords /\ dir \in 0..Need(MaxRecords) /\ head \in 0..MaxRecords
  /\ wpc \in {"idle", "publish", "head"}

\* No reader indexes past the end of the directory it holds.
InDirectory == ~bad

\* The directory that is published has the record of the head that is.
HeadPublished == head = 0 \/ ChunkOf(head) < dir
=============================================================================
