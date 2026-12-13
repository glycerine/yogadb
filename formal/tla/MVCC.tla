-------------------------------- MODULE MVCC --------------------------------
(* The MVCC locking of MVCC.md: writers never block readers.               *)
(*                                                                         *)
(* Threads: concurrent writers (Put of one key, or a Batch of every key    *)
(* under one HLC), readers (a Get or a View: register, take a snapshot,    *)
(* read every key, leave; readers loop for ever), the rotator, the         *)
(* flusher, and maintenance (an operation that rewrites the lower layer in *)
(* place, such as vacuum).                                                 *)
(*                                                                         *)
(* What is modelled, step by step as the design does it:                   *)
(*   - the visibility watermark: a writer reserves (pend[w] := clock)      *)
(*     before it takes its HLC, applies, clears its reservation, computes  *)
(*     min(clock, every reservation) one slot at a time and publishes it   *)
(*     with a CAS-max into `visible`, then waits until visible >= its HLC  *)
(*     (commit wait) before it returns;                                    *)
(*   - multi-version memtables: a write appends a version, never replaces  *)
(*     one; a reader finds the newest version at or below its snapshot;    *)
(*   - the published version pubV = (active memtable, frozen list), which  *)
(*     a reader loads once, after taking its snapshot;                     *)
(*   - reader registration in parity counters (sharded), with the epoch    *)
(*     re-check, and the flusher's grace period: flip the epoch, then wait *)
(*     for the old parity's counters to read zero, one shard at a time;    *)
(*   - rotation (writers stopped: the write stripes as the abstract lock   *)
(*     StripedLock.tla implements), which publishes the watermark;        *)
(*   - the flusher: grace, install of the oldest frozen memtable key by    *)
(*     key into the single-version lower layer, then drop;                 *)
(*   - maintenance: the exclusive flag, then drain every reader counter,   *)
(*     then the in-place rewrite. A reader that finds the flag set backs   *)
(*     out and waits at the gate: the one place a reader waits.            *)
(*                                                                         *)
(* Each key is its own memtable shard. The BOOLEAN constants are switches; *)
(* TRUE is the design, FALSE seeds a bug.                                  *)
EXTENDS Integers, Sequences, FiniteSets

CONSTANTS Writers, Readers, Maints, Rot, Flusher,
          Keys, Shards, MaxWrites, MaxRot, MaxFrozen, AllowBatch, None,
          Reserve,              \* reserve pend[w] before taking the HLC
          CommitWait,           \* a write waits for the lower reservations before
                                \* raising visible to its HLC and returning
          AppendVersions,       \* a write appends a version (FALSE: overwrites in place)
          SnapshotBeforeVersion,\* a reader takes S, then loads pubV
          RotVisBeforeSwap,     \* rotation publishes the watermark before the new version (FALSE: after)
          UseGrace,             \* the flusher waits out old readers before installing
          RecheckEpoch,         \* a reader re-reads the epoch after counting itself
          CountBeforeExclCheck  \* a reader counts itself before it looks at the excl flag

Procs == Writers \cup Readers \cup Maints \cup {Rot, Flusher}
Gens  == 0..MaxRot
Inf   == 1000

VARIABLES
  pc,
  \* writer side
  wx,        \* Rot while it holds every write stripe (or is waiting for them), else None
  wh,        \* writers holding one write stripe
  shard,     \* [key -> writer holding its shard mutex, or None]
  clock,     \* the HLC
  pend,      \* [writer -> reservation, or None]
  visible,   \* the watermark
  wk,        \* [writer -> keys of its operation]
  wleft,     \* [writer -> keys still to lock, then still to apply]
  th,        \* [writer -> its HLC]
  wid,       \* [writer -> value it writes]
  wwp, wwx, wscan, \* the commit wait: value seen in the slot watched, the
                   \* slot watched (None), the slots still to read
  started, retMax,
  \* data
  mem,       \* [gen -> [key -> Seq of [v, h]]]
  pubV,      \* [act |-> gen, frozen |-> Seq of gens, oldest first]
  nrot,
  lower,     \* [key -> [v, h] or None]
  phys,      \* "ok" or "rewriting"
  hist,      \* every write that has taken its HLC: [k, v, h] (ghost)
  \* grace
  epoch, cnt, fg, fscan, fleft, flushMu,
  \* readers
  re, rsh, rS, rmin, rV, rkeys, rk, rlay, rres,
  \* maintenance
  excl, mscan

vars == <<pc, wx, wh, shard, clock, pend, visible, wk, wleft, th, wid, wwp, wwx, wscan,
          started, retMax, mem, pubV, nrot, lower, phys, hist,
          epoch, cnt, fg, fscan, fleft, flushMu,
          re, rsh, rS, rmin, rV, rkeys, rk, rlay, rres, excl, mscan>>

wvars == <<wx, wh, shard, clock, pend, visible, wk, wleft, th, wid, wwp, wwx, wscan, started, retMax>>
rvars == <<re, rsh, rS, rmin, rV, rkeys, rk, rlay, rres>>
gvars == <<epoch, cnt, fg, fscan, fleft, flushMu>>
dvars == <<mem, pubV, nrot, lower, phys, hist>>

Pick(S) == CHOOSE x \in S : TRUE
Min(a, b) == IF a <= b THEN a ELSE b
Max(a, b) == IF a >= b THEN a ELSE b
SetMax(S) == CHOOSE x \in S : \A y \in S : y <= x
Par(e) == e % 2
Pairs == {0, 1} \X Shards

\* The newest version of seq at or below S.
VisIn(seq, S) ==
  LET I == {i \in 1..Len(seq) : seq[i].h <= S}
  IN IF I = {} THEN None ELSE seq[SetMax(I)]

\* What a snapshot at S must read for k: the write with the greatest HLC
\* at or below S.
Expected(k, S) ==
  LET E == {e \in hist : e.k = k /\ e.h <= S}
  IN IF E = {} THEN None ELSE (CHOOSE e \in E : \A f \in E : f.h <= e.h).v

MaxH(g) ==
  LET H == (UNION { { mem[g][k][i].h : i \in 1..Len(mem[g][k]) } : k \in Keys }) \cup {0}
  IN SetMax(H)

Reverse(s) == [i \in 1..Len(s) |-> s[Len(s) - i + 1]]

Ops == {{k} : k \in Keys} \cup (IF AllowBatch THEN {Keys} ELSE {})

Init ==
  /\ pc = [p \in Procs |->
            IF p \in Writers THEN "w_idle"
            ELSE IF p \in Readers THEN "r_idle"
            ELSE IF p \in Maints THEN "m_idle"
            ELSE IF p = Rot THEN "rt_idle" ELSE "f_idle"]
  /\ wx = None /\ wh = {} /\ shard = [k \in Keys |-> None]
  /\ clock = 0 /\ pend = [w \in Writers |-> None] /\ visible = 0
  /\ wk = [w \in Writers |-> {}] /\ wleft = [w \in Writers |-> {}]
  /\ th = [w \in Writers |-> 0] /\ wid = [w \in Writers |-> 0]
  /\ wwp = [w \in Writers |-> 0] /\ wwx = [w \in Writers |-> None]
  /\ wscan = [w \in Writers |-> {}]
  /\ started = 0 /\ retMax = 0
  /\ mem = [g \in Gens |-> [k \in Keys |-> <<>>]]
  /\ pubV = [act |-> 0, frozen |-> <<>>]
  /\ nrot = 0
  /\ lower = [k \in Keys |-> None]
  /\ phys = "ok"
  /\ hist = {}
  /\ epoch = 0 /\ cnt = [p \in Pairs |-> 0]
  /\ fg = 0 /\ fscan = {} /\ fleft = {} /\ flushMu = None
  /\ re = [r \in Readers |-> 0] /\ rsh = [r \in Readers |-> Pick(Shards)]
  /\ rS = [r \in Readers |-> 0] /\ rmin = [r \in Readers |-> 0]
  /\ rV = [r \in Readers |-> [act |-> 0, frozen |-> <<>>]]
  /\ rkeys = [r \in Readers |-> {}] /\ rk = [r \in Readers |-> Pick(Keys)]
  /\ rlay = [r \in Readers |-> <<>>] /\ rres = [r \in Readers |-> None]
  /\ excl = FALSE /\ mscan = {}

-----------------------------------------------------------------------------
(* Writers: Put, Delete, Batch commit.                                      *)

WStart(w) ==
  /\ pc[w] = "w_idle" /\ started < MaxWrites
  /\ \E K \in Ops :
       /\ wk' = [wk EXCEPT ![w] = K]
       /\ wleft' = [wleft EXCEPT ![w] = K]
  /\ started' = started + 1
  /\ wid' = [wid EXCEPT ![w] = started + 1]
  /\ pc' = [pc EXCEPT ![w] = "w_stripe"]
  /\ UNCHANGED <<wx, wh, shard, clock, pend, visible, th, wwp, wwx, wscan, retMax>>
  /\ UNCHANGED <<dvars, gvars, rvars, excl, mscan>>

\* One write stripe. Writers only: nobody but a writer-stopper holds them.
WStripe(w) ==
  /\ pc[w] = "w_stripe" /\ wx = None
  /\ wh' = wh \cup {w}
  /\ pc' = [pc EXCEPT ![w] = "w_shard"]
  /\ UNCHANGED <<wx, shard, clock, pend, visible, wk, wleft, th, wid, wwp, wwx, wscan, started, retMax>>
  /\ UNCHANGED <<dvars, gvars, rvars, excl, mscan>>

\* The shard mutexes of the operation's keys, in key order (O1). For a
\* model with each key its own shard, any fixed order serves.
WShard(w) ==
  /\ pc[w] = "w_shard"
  /\ IF wleft[w] = {}
       THEN /\ pc' = [pc EXCEPT ![w] = "w_res"]
            /\ wleft' = [wleft EXCEPT ![w] = wk[w]]
            /\ UNCHANGED shard
       ELSE LET k == Pick(wleft[w]) IN
            /\ shard[k] = None
            /\ shard' = [shard EXCEPT ![k] = w]
            /\ wleft' = [wleft EXCEPT ![w] = @ \ {k}]
            /\ UNCHANGED pc
  /\ UNCHANGED <<wx, wh, clock, pend, visible, wk, th, wid, wwp, wwx, wscan, started, retMax>>
  /\ UNCHANGED <<dvars, gvars, rvars, excl, mscan>>

\* Reserve, then take the HLC. With Reserve off, the HLC is taken first
\* and the reservation stored in a later step.
WReserve(w) ==
  /\ pc[w] = "w_res"
  /\ clock' = clock + 1
  /\ th' = [th EXCEPT ![w] = clock + 1]
  /\ pend' = IF Reserve THEN [pend EXCEPT ![w] = clock] ELSE pend
  /\ hist' = hist \cup {[k |-> k, v |-> wid[w], h |-> clock + 1] : k \in wk[w]}
  /\ pc' = [pc EXCEPT ![w] = IF Reserve THEN "w_apply" ELSE "w_res2"]
  /\ UNCHANGED <<wx, wh, shard, visible, wk, wleft, wid, wwp, wwx, wscan, started, retMax>>
  /\ UNCHANGED <<mem, pubV, nrot, lower, phys, gvars, rvars, excl, mscan>>

WReserveLate(w) ==
  /\ pc[w] = "w_res2"
  /\ pend' = [pend EXCEPT ![w] = th[w] - 1]
  /\ pc' = [pc EXCEPT ![w] = "w_apply"]
  /\ UNCHANGED <<wx, wh, shard, clock, visible, wk, wleft, th, wid, wwp, wwx, wscan, started, retMax>>
  /\ UNCHANGED <<dvars, gvars, rvars, excl, mscan>>

\* Append one key's version to the active memtable (the writer holds a
\* stripe, so no rotation can change which memtable that is).
WApply(w) ==
  /\ pc[w] = "w_apply"
  /\ IF wleft[w] = {}
       THEN /\ pc' = [pc EXCEPT ![w] = "w_done"]
            /\ UNCHANGED <<mem, wleft>>
       ELSE \E k \in wleft[w] : LET
                g == pubV.act
                ver == [v |-> wid[w], h |-> th[w]]
            IN /\ mem' = [mem EXCEPT ![g][k] =
                            IF AppendVersions THEN Append(@, ver) ELSE <<ver>>]
               /\ wleft' = [wleft EXCEPT ![w] = @ \ {k}]
               /\ UNCHANGED pc
  /\ UNCHANGED <<wx, wh, shard, clock, pend, visible, wk, th, wid, wwp, wwx, wscan, started, retMax>>
  /\ UNCHANGED <<pubV, nrot, lower, phys, hist, gvars, rvars, excl, mscan>>

\* Clear the reservation, unlock the shards, let the stripe go.
WDone(w) ==
  /\ pc[w] = "w_done"
  /\ pend' = [pend EXCEPT ![w] = None]
  /\ shard' = [k \in Keys |-> IF shard[k] = w THEN None ELSE shard[k]]
  /\ wh' = wh \ {w}
  /\ pc' = [pc EXCEPT ![w] = "w_vis"]
  /\ UNCHANGED <<wx, clock, visible, wk, wleft, th, wid, wwp, wwx, wscan, started, retMax>>
  /\ UNCHANGED <<dvars, gvars, rvars, excl, mscan>>

\* The commit wait (MVCC.md, section 3.1). Read each reservation slot once;
\* for one below this writer's HLC, wait until it changes; then raise visible
\* to the HLC. With CommitWait off, raise it at once and return: the bug of
\* not waiting for the writers below.
WVisStart(w) ==
  /\ pc[w] = "w_vis"
  /\ IF CommitWait
       THEN /\ wscan' = [wscan EXCEPT ![w] = Writers]
            /\ pc' = [pc EXCEPT ![w] = "w_scan"]
            /\ UNCHANGED <<visible, wk, wid, th, retMax>>
       ELSE /\ visible' = Max(visible, th[w])
            /\ retMax' = Max(retMax, th[w])
            /\ th' = [th EXCEPT ![w] = 0]
            /\ wk' = [wk EXCEPT ![w] = {}]
            /\ wid' = [wid EXCEPT ![w] = 0]
            /\ pc' = [pc EXCEPT ![w] = "w_idle"]
            /\ UNCHANGED wscan
  /\ UNCHANGED <<wx, wh, shard, clock, pend, wleft, wwp, wwx, started>>
  /\ UNCHANGED <<dvars, gvars, rvars, excl, mscan>>

\* Leave the scan for the wait at the end, resetting what it kept.
WScanOver(w) ==
  /\ wk' = [wk EXCEPT ![w] = {}]
  /\ wid' = [wid EXCEPT ![w] = 0]
  /\ wscan' = [wscan EXCEPT ![w] = {}]
  /\ wwx' = [wwx EXCEPT ![w] = None]
  /\ wwp' = [wwp EXCEPT ![w] = 0]
  /\ pc' = [pc EXCEPT ![w] = "w_wait"]

WVisScan(w) ==
  /\ pc[w] = "w_scan"
  /\ \/ \* another writer has raised visible past this one
        /\ visible >= th[w]
        /\ WScanOver(w)
        /\ UNCHANGED visible
     \/ \* every slot read and none to wait for: CAS-max
        /\ wwx[w] = None /\ wscan[w] = {}
        /\ visible' = Max(visible, th[w])
        /\ WScanOver(w)
     \/ \* read one slot
        /\ wwx[w] = None
        /\ \E x \in wscan[w] :
             /\ wscan' = [wscan EXCEPT ![w] = @ \ {x}]
             /\ IF pend[x] # None /\ pend[x] < th[w]
                  THEN /\ wwx' = [wwx EXCEPT ![w] = x]
                       /\ wwp' = [wwp EXCEPT ![w] = pend[x]]
                  ELSE UNCHANGED <<wwx, wwp>>
        /\ UNCHANGED <<visible, pc, wk, wid>>
     \/ \* the slot watched has changed
        /\ wwx[w] # None /\ pend[wwx[w]] # wwp[w]
        /\ wwx' = [wwx EXCEPT ![w] = None]
        /\ wwp' = [wwp EXCEPT ![w] = 0]
        /\ UNCHANGED <<visible, pc, wk, wid, wscan>>
  /\ UNCHANGED <<wx, wh, shard, clock, pend, wleft, th, started, retMax>>
  /\ UNCHANGED <<dvars, gvars, rvars, excl, mscan>>

\* Commit wait: waits for other writers only.
WWait(w) ==
  /\ pc[w] = "w_wait" /\ visible >= th[w]
  /\ retMax' = Max(retMax, th[w])
  /\ th' = [th EXCEPT ![w] = 0]
  /\ pc' = [pc EXCEPT ![w] = "w_idle"]
  /\ UNCHANGED <<wx, wh, shard, clock, pend, visible, wk, wleft, wid, wwp, wwx, wscan, started>>
  /\ UNCHANGED <<dvars, gvars, rvars, excl, mscan>>

WriterNext(w) ==
  WStart(w) \/ WStripe(w) \/ WShard(w) \/ WReserve(w) \/ WReserveLate(w) \/ WApply(w)
  \/ WDone(w) \/ WVisStart(w) \/ WVisScan(w) \/ WWait(w)

-----------------------------------------------------------------------------
(* Readers: Get, View, iterators. No lock; the gate only when maintenance  *)
(* has the database.                                                       *)

RStart(r) ==
  /\ pc[r] = "r_idle"
  /\ pc' = [pc EXCEPT ![r] = "r_load"]
  /\ UNCHANGED <<wvars, dvars, gvars, rvars, excl, mscan>>

RLoad(r) ==
  /\ pc[r] = "r_load"
  /\ re' = [re EXCEPT ![r] = epoch]
  /\ IF ~CountBeforeExclCheck /\ excl
       THEN pc' = [pc EXCEPT ![r] = "r_gate"]
       ELSE pc' = [pc EXCEPT ![r] = "r_inc"]
  /\ UNCHANGED <<wvars, dvars, gvars, rsh, rS, rmin, rV, rkeys, rk, rlay, rres, excl, mscan>>

RInc(r) ==
  /\ pc[r] = "r_inc"
  /\ \E s \in Shards :
       /\ rsh' = [rsh EXCEPT ![r] = s]
       /\ cnt' = [cnt EXCEPT ![<<Par(re[r]), s>>] = @ + 1]
  /\ pc' = [pc EXCEPT ![r] = "r_chk"]
  /\ UNCHANGED <<wvars, dvars, epoch, fg, fscan, fleft, flushMu>>
  /\ UNCHANGED <<re, rS, rmin, rV, rkeys, rk, rlay, rres, excl, mscan>>

\* Re-read the epoch, and (in the design) the excl flag. On either,
\* uncount and go back.
RCheck(r) ==
  /\ pc[r] = "r_chk"
  /\ IF RecheckEpoch /\ epoch # re[r]
       THEN /\ cnt' = [cnt EXCEPT ![<<Par(re[r]), rsh[r]>>] = @ - 1]
            /\ pc' = [pc EXCEPT ![r] = "r_load"]
            /\ rsh' = [rsh EXCEPT ![r] = Pick(Shards)]
       ELSE IF CountBeforeExclCheck /\ excl
       THEN /\ cnt' = [cnt EXCEPT ![<<Par(re[r]), rsh[r]>>] = @ - 1]
            /\ pc' = [pc EXCEPT ![r] = "r_gate"]
            /\ rsh' = [rsh EXCEPT ![r] = Pick(Shards)]
       ELSE /\ pc' = [pc EXCEPT ![r] = IF SnapshotBeforeVersion THEN "r_S" ELSE "r_V"]
            /\ UNCHANGED <<cnt, rsh>>
  /\ UNCHANGED <<wvars, dvars, epoch, fg, fscan, fleft, flushMu, re, rS, rmin, rV, rkeys, rk, rlay, rres, excl, mscan>>

\* The only place a reader waits: maintenance holds the database.
RGate(r) ==
  /\ pc[r] = "r_gate" /\ ~excl
  /\ pc' = [pc EXCEPT ![r] = "r_load"]
  /\ UNCHANGED <<wvars, dvars, gvars, rvars, excl, mscan>>

RSnap(r) ==
  /\ pc[r] = "r_S"
  /\ rS' = [rS EXCEPT ![r] = visible]
  /\ rmin' = [rmin EXCEPT ![r] = retMax]
  /\ pc' = [pc EXCEPT ![r] = IF SnapshotBeforeVersion THEN "r_V" ELSE "r_keys"]
  /\ UNCHANGED <<wvars, dvars, gvars, re, rsh, rV, rkeys, rk, rlay, rres, excl, mscan>>

RVersion(r) ==
  /\ pc[r] = "r_V"
  /\ rV' = [rV EXCEPT ![r] = pubV]
  /\ rkeys' = [rkeys EXCEPT ![r] = Keys]
  /\ pc' = [pc EXCEPT ![r] = IF SnapshotBeforeVersion THEN "r_keys" ELSE "r_S"]
  /\ UNCHANGED <<wvars, dvars, gvars, re, rsh, rS, rmin, rk, rlay, rres, excl, mscan>>

\* Next key: the layers to search are the active memtable, the frozen ones
\* newest first, then the lower layer.
RKey(r) ==
  /\ pc[r] = "r_keys"
  /\ IF rkeys[r] = {}
       THEN /\ pc' = [pc EXCEPT ![r] = "r_unreg"]
            /\ UNCHANGED <<rkeys, rk, rlay>>
       ELSE \E k \in rkeys[r] :
            /\ rk' = [rk EXCEPT ![r] = k]
            /\ rkeys' = [rkeys EXCEPT ![r] = @ \ {k}]
            /\ rlay' = [rlay EXCEPT ![r] =
                          <<rV[r].act>> \o Reverse(rV[r].frozen) \o <<-1>>]
            /\ pc' = [pc EXCEPT ![r] = "r_look"]
  /\ UNCHANGED <<wvars, dvars, gvars, re, rsh, rS, rmin, rV, rres, excl, mscan>>

\* One layer per step. A memtable read loads the key's newest version and
\* walks back to the first at or below S: versions once published are
\* immutable, so that walk is one step. The lower layer is read as it is
\* now; in the middle of an in-place rewrite it reads torn.
RLook(r) ==
  /\ pc[r] = "r_look"
  /\ LET g == Head(rlay[r]) IN
     IF g = -1
       THEN /\ rres' = [rres EXCEPT ![r] =
                          IF phys = "rewriting" THEN "torn"
                          ELSE IF lower[rk[r]] = None THEN None ELSE lower[rk[r]].v]
            /\ pc' = [pc EXCEPT ![r] = "r_got"]
            /\ UNCHANGED rlay
       ELSE LET found == VisIn(mem[g][rk[r]], rS[r]) IN
            IF found # None
              THEN /\ rres' = [rres EXCEPT ![r] = found.v]
                   /\ pc' = [pc EXCEPT ![r] = "r_got"]
                   /\ UNCHANGED rlay
              ELSE /\ rlay' = [rlay EXCEPT ![r] = Tail(@)]
                   /\ UNCHANGED <<rres, pc>>
  /\ UNCHANGED <<wvars, dvars, gvars, re, rsh, rS, rmin, rV, rkeys, rk, excl, mscan>>

\* (The per-key locals go back to their initial values, so that states
\* differing only in a finished read are the same state.)
RGot(r) ==
  /\ pc[r] = "r_got"
  /\ pc' = [pc EXCEPT ![r] = "r_keys"]
  /\ rres' = [rres EXCEPT ![r] = None]
  /\ rk' = [rk EXCEPT ![r] = Pick(Keys)]
  /\ rlay' = [rlay EXCEPT ![r] = <<>>]
  /\ UNCHANGED <<wvars, dvars, gvars, re, rsh, rS, rmin, rV, rkeys, excl, mscan>>

RUnreg(r) ==
  /\ pc[r] = "r_unreg"
  /\ cnt' = [cnt EXCEPT ![<<Par(re[r]), rsh[r]>>] = @ - 1]
  /\ pc' = [pc EXCEPT ![r] = "r_idle"]
  /\ re' = [re EXCEPT ![r] = 0]
  /\ rsh' = [rsh EXCEPT ![r] = Pick(Shards)]
  /\ rS' = [rS EXCEPT ![r] = 0]
  /\ rmin' = [rmin EXCEPT ![r] = 0]
  /\ rV' = [rV EXCEPT ![r] = [act |-> 0, frozen |-> <<>>]]
  /\ UNCHANGED <<wvars, dvars, epoch, fg, fscan, fleft, flushMu, rkeys, rk, rlay, rres, excl, mscan>>

ReaderNext(r) ==
  RStart(r) \/ RLoad(r) \/ RInc(r) \/ RCheck(r) \/ RGate(r) \/ RSnap(r)
  \/ RVersion(r) \/ RKey(r) \/ RLook(r) \/ RGot(r) \/ RUnreg(r)

-----------------------------------------------------------------------------
(* The rotator: stops the writers (writers only), makes the active         *)
(* memtable the newest frozen one, publishes the watermark, lets the       *)
(* writers go. Readers are not involved.                                   *)

ActiveNonEmpty == \E k \in Keys : mem[pubV.act][k] # <<>>

RotStart ==
  /\ pc[Rot] = "rt_idle"
  /\ nrot < MaxRot /\ Len(pubV.frozen) < MaxFrozen /\ ActiveNonEmpty
  /\ wx = None
  /\ wx' = Rot
  /\ pc' = [pc EXCEPT ![Rot] = "rt_wait"]
  /\ UNCHANGED <<wh, shard, clock, pend, visible, wk, wleft, th, wid, wwp, wwx, wscan, started, retMax>>
  /\ UNCHANGED <<dvars, gvars, rvars, excl, mscan>>

RotWait ==
  /\ pc[Rot] = "rt_wait" /\ wh = {}
  /\ pc' = [pc EXCEPT ![Rot] = IF RotVisBeforeSwap THEN "rt_vis" ELSE "rt_swap"]
  /\ UNCHANGED <<wvars, dvars, gvars, rvars, excl, mscan>>

RotSwap ==
  /\ pc[Rot] = "rt_swap"
  /\ pubV' = [act |-> nrot + 1, frozen |-> Append(pubV.frozen, pubV.act)]
  /\ nrot' = nrot + 1
  /\ pc' = [pc EXCEPT ![Rot] = IF RotVisBeforeSwap THEN "rt_rel" ELSE "rt_vis"]
  /\ UNCHANGED <<wvars, mem, lower, phys, hist, gvars, rvars, excl, mscan>>

\* With the writers stopped no reservation is held, so the watermark may
\* go to the clock. It must be published before the new version: the
\* flusher may start on the new frozen memtable as soon as it sees it, and
\* a reader that registers after its epoch flip must have a snapshot that
\* covers the whole of it (InstallAfterGrace).
RotVis ==
  /\ pc[Rot] = "rt_vis"
  /\ visible' = Max(visible, clock)
  /\ pc' = [pc EXCEPT ![Rot] = IF RotVisBeforeSwap THEN "rt_swap" ELSE "rt_rel"]
  /\ UNCHANGED <<wx, wh, shard, clock, pend, wk, wleft, th, wid, wwp, wwx, wscan, started, retMax>>
  /\ UNCHANGED <<dvars, gvars, rvars, excl, mscan>>

RotRel ==
  /\ pc[Rot] = "rt_rel"
  /\ wx' = None
  /\ pc' = [pc EXCEPT ![Rot] = "rt_idle"]
  /\ UNCHANGED <<wh, shard, clock, pend, visible, wk, wleft, th, wid, wwp, wwx, wscan, started, retMax>>
  /\ UNCHANGED <<dvars, gvars, rvars, excl, mscan>>

RotNext == RotStart \/ RotWait \/ RotSwap \/ RotVis \/ RotRel

-----------------------------------------------------------------------------
(* The flusher: grace period, install, drop. flushMu keeps it and          *)
(* maintenance apart; no reader or writer takes it.                         *)

FStart ==
  /\ pc[Flusher] = "f_idle"
  /\ Len(pubV.frozen) > 0 /\ flushMu = None
  /\ flushMu' = Flusher
  /\ fg' = Head(pubV.frozen)
  /\ pc' = [pc EXCEPT ![Flusher] = IF UseGrace THEN "f_flip" ELSE "f_inst"]
  /\ fleft' = IF UseGrace THEN fleft ELSE Keys
  /\ UNCHANGED <<wvars, dvars, epoch, cnt, fscan, rvars, excl, mscan>>

FFlip ==
  /\ pc[Flusher] = "f_flip"
  /\ epoch' = epoch + 1
  /\ fscan' = Shards
  /\ pc' = [pc EXCEPT ![Flusher] = "f_wait"]
  /\ UNCHANGED <<wvars, dvars, cnt, fg, fleft, flushMu, rvars, excl, mscan>>

\* Read the old parity's counters one shard at a time; any non-zero one
\* starts the scan again.
FWait ==
  /\ pc[Flusher] = "f_wait"
  /\ IF fscan = {}
       THEN /\ pc' = [pc EXCEPT ![Flusher] = "f_inst"]
            /\ fleft' = Keys
            /\ UNCHANGED fscan
       ELSE \E s \in fscan :
            /\ fscan' = IF cnt[<<Par(epoch - 1), s>>] = 0 THEN fscan \ {s} ELSE Shards
            /\ UNCHANGED <<pc, fleft>>
  /\ UNCHANGED <<wvars, dvars, epoch, cnt, fg, flushMu, rvars, excl, mscan>>

\* One key at a time (one interval at a time in the design): the newest
\* version of the key in the frozen memtable replaces the lower entry.
FInstall ==
  /\ pc[Flusher] = "f_inst"
  /\ IF fleft = {}
       THEN /\ pc' = [pc EXCEPT ![Flusher] = "f_drop"]
            /\ UNCHANGED <<fleft, lower>>
       ELSE \E k \in fleft :
            /\ lower' = IF mem[fg][k] = <<>> THEN lower
                        ELSE [lower EXCEPT ![k] = mem[fg][k][Len(mem[fg][k])]]
            /\ fleft' = fleft \ {k}
            /\ UNCHANGED pc
  /\ UNCHANGED <<wvars, mem, pubV, nrot, phys, hist, epoch, cnt, fg, fscan, flushMu, rvars, excl, mscan>>

FDrop ==
  /\ pc[Flusher] = "f_drop"
  /\ pubV' = [pubV EXCEPT !.frozen = Tail(@)]
  /\ flushMu' = None
  /\ fg' = 0
  /\ pc' = [pc EXCEPT ![Flusher] = "f_idle"]
  /\ UNCHANGED <<wvars, mem, nrot, lower, phys, hist, epoch, cnt, fscan, fleft, rvars, excl, mscan>>

FlusherNext == FStart \/ FFlip \/ FWait \/ FInstall \/ FDrop

-----------------------------------------------------------------------------
(* Maintenance that rewrites the lower layer in place.                      *)

MExcl(m) ==
  /\ pc[m] = "m_idle"
  /\ excl' = TRUE
  /\ pc' = [pc EXCEPT ![m] = "m_flush"]
  /\ UNCHANGED <<wvars, dvars, gvars, rvars, mscan>>

MFlush(m) ==
  /\ pc[m] = "m_flush" /\ flushMu = None
  /\ flushMu' = m
  /\ mscan' = Pairs
  /\ pc' = [pc EXCEPT ![m] = "m_drain"]
  /\ UNCHANGED <<wvars, dvars, epoch, cnt, fg, fscan, fleft, rvars, excl>>

MDrain(m) ==
  /\ pc[m] = "m_drain"
  /\ IF mscan = {}
       THEN /\ pc' = [pc EXCEPT ![m] = "m_rw"]
            /\ UNCHANGED mscan
       ELSE \E p \in mscan :
            /\ mscan' = IF cnt[p] = 0 THEN mscan \ {p} ELSE Pairs
            /\ UNCHANGED pc
  /\ UNCHANGED <<wvars, dvars, gvars, rvars, excl>>

MRewrite(m) ==
  /\ pc[m] = "m_rw"
  /\ phys' = "rewriting"
  /\ pc' = [pc EXCEPT ![m] = "m_fin"]
  /\ UNCHANGED <<wvars, mem, pubV, nrot, lower, hist, gvars, rvars, excl, mscan>>

MFinish(m) ==
  /\ pc[m] = "m_fin"
  /\ phys' = "ok"
  /\ flushMu' = None
  /\ excl' = FALSE
  /\ pc' = [pc EXCEPT ![m] = "m_end"]
  /\ UNCHANGED <<wvars, mem, pubV, nrot, lower, hist, epoch, cnt, fg, fscan, fleft, rvars, mscan>>

MaintNext(m) == MExcl(m) \/ MFlush(m) \/ MDrain(m) \/ MRewrite(m) \/ MFinish(m)

-----------------------------------------------------------------------------

Next ==
  \/ \E w \in Writers : WriterNext(w)
  \/ \E r \in Readers : ReaderNext(r)
  \/ \E m \in Maints : MaintNext(m)
  \/ RotNext
  \/ FlusherNext

Spec == Init /\ [][Next]_vars

Fairness ==
  /\ \A w \in Writers : WF_vars(WriterNext(w))
  /\ \A r \in Readers : WF_vars(ReaderNext(r))
  /\ \A m \in Maints : WF_vars(MaintNext(m))
  /\ WF_vars(RotNext)
  /\ WF_vars(FlusherNext)

LiveSpec == Spec /\ Fairness

-----------------------------------------------------------------------------
(* Safety                                                                   *)

TypeOK ==
  /\ visible \in 0..clock
  /\ \A p \in Pairs : cnt[p] >= 0
  /\ phys \in {"ok", "rewriting"}

\* Snapshot reads: every key a reader reads is what that key held at the
\* reader's snapshot. A Batch shares one HLC, so this is also atomicity:
\* a reader sees all of a batch or none of it.
SnapshotReads ==
  \A r \in Readers : pc[r] = "r_got" => rres[r] = Expected(rk[r], rS[r])

\* A reader's snapshot includes every write that had returned when it took it.
ReadAfterReturn ==
  \A r \in Readers : pc[r] \in {"r_keys", "r_look", "r_got", "r_unreg"} => rS[r] >= rmin[r]

\* Nothing at or below the watermark is still being applied.
VisibleComplete ==
  \A w \in Writers : pc[w] \in {"w_res2", "w_apply", "w_done"} => th[w] > visible

\* Per key, the versions in a memtable are in HLC order (O1).
PerKeyOrder ==
  \A g \in Gens, k \in Keys :
    \A i \in 1..(Len(mem[g][k]) - 1) : mem[g][k][i].h < mem[g][k][i + 1].h

\* While a frozen memtable is being installed, every reader that has its
\* snapshot sees all of that memtable.
InstallAfterGrace ==
  pc[Flusher] \in {"f_inst", "f_drop"} =>
    \A r \in Readers : pc[r] \in {"r_keys", "r_look", "r_got"} => rS[r] >= MaxH(fg)

\* Writers never block readers: wherever a reader is, its next step is
\* enabled, except at the gate, which only maintenance closes.
ReadersNeverWait ==
  \A r \in Readers : pc[r] # "r_gate" => ENABLED ReaderNext(r)

\* The gate is closed only while maintenance holds the database.
GateOnlyForMaint ==
  \A r \in Readers : pc[r] = "r_gate" /\ ~excl => ENABLED ReaderNext(r)

(* Liveness                                                                 *)

WritesReturn == \A w \in Writers : pc[w] = "w_stripe" ~> pc[w] = "w_idle"
ReadsFinish  == \A r \in Readers : pc[r] = "r_load" ~> pc[r] = "r_idle"
InFrozen(g)  == \E i \in 1..Len(pubV.frozen) : pubV.frozen[i] = g
FlushDrains  == \A g \in Gens : InFrozen(g) ~> ~InFrozen(g)
MaintDone    == \A m \in Maints : pc[m] = "m_flush" ~> pc[m] = "m_end"
=============================================================================
