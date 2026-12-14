----------------------------- MODULE TotalLocs -----------------------------
(***************************************************************************)
(* MVCC.md section 8.2, option B: every interval not in the cache has a   *)
(* published location that names its current contents on disk, so a       *)
(* reader with no lock never needs the FlexTree or a read stripe.          *)
(*                                                                         *)
(* An anchor's interval has contents cv (a version number). Its page sits  *)
(* at a place; places hold versions once on disk. The writer (the lower    *)
(* layer's) installs entries, edits them (dirty), writes dirty pages to    *)
(* the write buffer at fresh places, and writes the buffer to disk, at     *)
(* which point it records each written entry's location in the entry       *)
(* (eloc). Anyone may evict a clean entry whose page is on disk, and       *)
(* eviction publishes eloc as the anchor's location (loc). Installing an   *)
(* entry bumps seq and clears loc (8.1 (4)); a location is good only at    *)
(* the seq it was stamped with. Places are reused: a freed place can be    *)
(* written with anything.                                                  *)
(*                                                                         *)
(* Invariant TotalLoc: an anchor with no entry has a location stamped with *)
(* its seq, whose place on disk holds its contents. Bug configurations     *)
(* drop rule (ii), an entry is evicted only once its page is on disk, or   *)
(* rule (i), eviction publishes the entry's location.                      *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS Anchors, Places, MaxVer, MaxSeq,
          EvictNeedsDisk,  \* rule (ii)
          EvictPublishes   \* rule (i)

None == [place |-> 0, seq |-> 0]   \* no location (places are 1..)

VARIABLES
  cached,   \* anchor -> has a cache entry
  dirty,    \* anchor -> its entry differs from its page
  cv,       \* anchor -> current contents (version)
  seq,      \* anchor -> install count
  pl,       \* anchor -> place of its newest page (0: none yet)
  onDisk,   \* anchor -> its newest page has reached disk
  eloc,     \* anchor -> location kept in its entry (None: not yet known)
  loc,      \* anchor -> published location (None: none)
  disk,     \* place -> version on disk there (0: garbage)
  owner     \* place -> anchor whose newest page is there, or "free"

vars == <<cached, dirty, cv, seq, pl, onDisk, eloc, loc, disk, owner>>

Init ==
  \* Every anchor starts on disk, uncached, located (as after an open
  \* that locates every interval), each at its own place.
  /\ \E f \in [Anchors -> Places] :
       /\ \A a, b \in Anchors : a # b => f[a] # f[b]
       /\ pl = f
       /\ owner = [p \in Places |-> IF \E a \in Anchors : f[a] = p
                                     THEN CHOOSE a \in Anchors : f[a] = p
                                     ELSE "free"]
       /\ disk = [p \in Places |-> IF \E a \in Anchors : f[a] = p THEN 1 ELSE 0]
       /\ loc = [a \in Anchors |-> [place |-> f[a], seq |-> 0]]
  /\ cached = [a \in Anchors |-> FALSE]
  /\ dirty = [a \in Anchors |-> FALSE]
  /\ cv = [a \in Anchors |-> 1]
  /\ seq = [a \in Anchors |-> 0]
  /\ onDisk = [a \in Anchors |-> TRUE]
  /\ eloc = [a \in Anchors |-> None]

(* Install a clean entry, read from disk: seq bumps, loc clears. The page *)
(* is unchanged, so the entry keeps the location, stamped anew.            *)
Install(a) ==
  /\ ~cached[a] /\ seq[a] < MaxSeq
  /\ cached' = [cached EXCEPT ![a] = TRUE]
  /\ seq' = [seq EXCEPT ![a] = @ + 1]
  /\ eloc' = [eloc EXCEPT ![a] = [place |-> loc[a].place, seq |-> seq[a] + 1]]
  /\ loc' = [loc EXCEPT ![a] = None]
  /\ UNCHANGED <<dirty, cv, pl, onDisk, disk, owner>>

(* Change the entry: its page is now stale, and so is its location.       *)
Edit(a) ==
  /\ cached[a] /\ cv[a] < MaxVer
  /\ cv' = [cv EXCEPT ![a] = @ + 1]
  /\ dirty' = [dirty EXCEPT ![a] = TRUE]
  /\ eloc' = [eloc EXCEPT ![a] = None]
  /\ UNCHANGED <<cached, seq, pl, onDisk, loc, disk, owner>>

(* Write the dirty page to the buffer, at a free place. The old place is  *)
(* freed. The bytes are not on disk yet.                                   *)
WriteBuf(a, p) ==
  /\ cached[a] /\ dirty[a] /\ owner[p] = "free"
  /\ owner' = [q \in Places |-> IF q = p THEN a
                               ELSE IF q = pl[a] THEN "free" ELSE owner[q]]
  /\ pl' = [pl EXCEPT ![a] = p]
  /\ onDisk' = [onDisk EXCEPT ![a] = FALSE]
  /\ dirty' = [dirty EXCEPT ![a] = FALSE]
  /\ UNCHANGED <<cached, cv, seq, eloc, loc, disk>>

(* The buffer reaches disk for anchor a's page: the writer records the    *)
(* entry's location, stamped with its seq.                                 *)
FlushBuf(a) ==
  /\ ~onDisk[a] /\ cached[a]
  /\ disk' = [disk EXCEPT ![pl[a]] = cv[a]]
  /\ onDisk' = [onDisk EXCEPT ![a] = TRUE]
  /\ eloc' = [eloc EXCEPT ![a] = IF dirty[a] THEN None
                                  ELSE [place |-> pl[a], seq |-> seq[a]]]
  /\ UNCHANGED <<cached, dirty, cv, seq, pl, loc, owner>>

(* A free place is written with anything (another file's block, GC).      *)
Scribble(p) ==
  /\ owner[p] = "free" /\ disk[p] # 0
  /\ disk' = [disk EXCEPT ![p] = 0]
  /\ UNCHANGED <<cached, dirty, cv, seq, pl, onDisk, eloc, loc, owner>>

(* Evict a clean entry. Rule (ii): only once its page is on disk. Rule    *)
(* (i): publish the location the entry kept.                               *)
Evict(a) ==
  /\ cached[a] /\ ~dirty[a]
  /\ EvictNeedsDisk => onDisk[a]
  /\ cached' = [cached EXCEPT ![a] = FALSE]
  /\ loc' = [loc EXCEPT ![a] = IF EvictPublishes THEN eloc[a] ELSE None]
  /\ UNCHANGED <<dirty, cv, seq, pl, onDisk, eloc, disk, owner>>

Next ==
  \/ \E a \in Anchors : Install(a) \/ Edit(a) \/ FlushBuf(a) \/ Evict(a)
  \/ \E a \in Anchors, p \in Places : WriteBuf(a, p)
  \/ \E p \in Places : Scribble(p)

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ cached \in [Anchors -> BOOLEAN] /\ dirty \in [Anchors -> BOOLEAN]
  /\ onDisk \in [Anchors -> BOOLEAN]

(* What a reader with no lock relies on: an anchor not cached has a        *)
(* location good at its seq, and the disk there holds its contents.        *)
TotalLoc ==
  \A a \in Anchors : ~cached[a] =>
     /\ loc[a] # None
     /\ loc[a].seq = seq[a]
     /\ disk[loc[a].place] = cv[a]

(* Seq.lean's side: a published location good at its anchor's seq always  *)
(* names that anchor's contents (so a reader's seq check suffices).        *)
LocIntact ==
  \A a \in Anchors : (loc[a] # None /\ loc[a].seq = seq[a]) =>
     disk[loc[a].place] = cv[a]
=============================================================================
