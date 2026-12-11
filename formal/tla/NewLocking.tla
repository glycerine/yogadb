----------------------------- MODULE NewLocking -----------------------------
(* The locking protocol of NEW_LOCKING.md, sections 5 to 8.                *)
(*                                                                         *)
(* Threads: concurrent writers (Put/Delete, and Merge for the writers in   *)
(* Mergers), getters (Get), viewers                                        *)
(* (View, sharing a view group), finders (ordered Find, Len, and every     *)
(* other short operation that stops the writers), one flusher,             *)
(* maintenance (Sync and every other take-everything operation), and one   *)
(* crash.                                                                  *)
(*                                                                         *)
(* Both stripe arrays are modelled as the abstract reader-writer lock that *)
(* StripedLock.tla is shown to implement. For the read stripes: stripeR is *)
(* the set of threads holding one stripe, stripeX the thread holding all   *)
(* of them. For the write stripes: wstripeR and wstripeX. The MEMWAL       *)
(* mutex is a leaf held for one step, so it is the atomicity of that step. *)
(*                                                                         *)
(* A view group holds its locks collectively; their holder is then the     *)
(* constant Group.                                                         *)
(*                                                                         *)
(* Each key is its own memtable shard. Sharing a shard between keys only   *)
(* adds exclusion.                                                         *)
(*                                                                         *)
(* The BOOLEAN constants are switches. TRUE is the design. Setting one to  *)
(* FALSE seeds a bug, to confirm that the model can see it.                *)
EXTENDS Integers, Sequences, FiniteSets

CONSTANTS Writers, Mergers, Getters, Viewers, Finders, Maints, Flusher, Group,
          Keys, MaxPuts, Cap, None,
          WaitRoomReleasesStripe,  \* L3: hold nothing while waiting for room
          SyncWalAtRotate,         \* W2: fsync the outgoing MEMWAL at rotation
          WalDeleteAfterLowerSync, \* W3: sync lower before deleting a MEMWAL
          ViewTakesFlushMu,        \* a view group holds flushMu
          UseFlushPriority,        \* the flushWaiting flag
          CountAgainstActiveOnly,  \* C1: a Put never counts against the frozen layer
          HoldShardAcrossWal,      \* O1: shard lock held from MEMWAL append to insert
          RotateSweepsWriters,     \* rotation waits for in-flight writers
          MergeHoldsShard,         \* a Merge keeps its shard lock from read to insert
          UseTurnstile,            \* T1: the viewTurn mutex
          SweepWaitsForReaders,    \* R1: no read-stripe sweep while a reader waits at the gate
          ViewsBetweenChunks,      \* the flusher lets a waiting View in between chunks
          PauseYields,             \* ... also when it arrives while the flusher pauses
          AllowAbort               \* a flush may fail between chunks and retry

VARIABLES
  pc,            \* [thread -> control state]
  viewTurn,      \* the turnstile: holder or None
  viewMu,        \* guards viewCount: holder or None
  viewCount,     \* open Views
  flushMu,       \* holder, Group, or None
  writeMu,       \* holder, Group, or None
  wstripeR,      \* writers holding one write stripe
  wstripeX,      \* holder of every write stripe, Group, or None
  wsweepPending,
  stripeR,       \* threads holding one read stripe
  stripeX,       \* thread holding every read stripe, or None
  sweepPending,
  flushWaiting,
  shardMu,       \* [key -> holder or None]
  active,        \* [key -> entry]; NoEnt when absent
  activeN,       \* writes into the active memtable since the last rotation
  frozen,        \* [key -> entry]
  frozenPresent, \* a frozen memtable exists
  frozenLeft,    \* frozen keys not yet installed in the lower layer
  lower,         \* [key -> entry]: FlexSpace, in memory
  C,             \* the stored live-key counter
  walA, walASynced,  \* active MEMWAL: records, and how many are fsynced
  walF, walFSynced,  \* frozen MEMWAL
  lowerDur,      \* the lower layer as of its last sync
  pendingInst,   \* installs since the last lower sync, in order
  hist,          \* every write, in MEMWAL order (ghost)
  acked,         \* highest write reported durable to a caller (ghost)
  started,       \* writes started (bounds the model)
  tkey, tent,    \* per-thread key and entry
  tread,         \* [writer -> what its Merge read]
  gseen,         \* [getter -> values its key held during the Get] (ghost)
  snap,          \* [viewer or finder -> layers as first read] (ghost)
  crashed, recovered,
  overtook,      \* somebody was admitted to flushMu while the flusher waited (ghost)
  gateWait,      \* threads registered at the read gate: a sweep held them up
  rpassed,       \* a read-stripe sweep was announced while one waited there (ghost)
  yieldDone,     \* since the flusher last let flushMu go, somebody waiting took it
  vwait,         \* [viewer -> chunks installed while it waited for flushMu] (ghost)
  vpause         \* [viewer -> it began waiting while the flusher paused] (ghost)

GateVars  == <<viewTurn, viewMu, viewCount>>
BigVars   == <<flushMu, writeMu>>
WSVars    == <<wstripeR, wstripeX, wsweepPending>>
RSVars    == <<stripeR, stripeX, sweepPending>>
MiscVars  == <<flushWaiting, shardMu>>
DataVars  == <<active, activeN, frozen, frozenPresent, frozenLeft, lower, C>>
DurVars   == <<walA, walASynced, walF, walFSynced, lowerDur, pendingInst>>
GhostVars == <<hist, acked, gseen, snap, recovered, overtook>>
LocalVars == <<started, tkey, tent, tread>>
TurnVars  == <<gateWait, rpassed, yieldDone, vwait, vpause>>

vars == <<pc, crashed, GateVars, BigVars, WSVars, RSVars, MiscVars, DataVars,
          DurVars, GhostVars, LocalVars, TurnVars>>

Threads == Writers \cup Getters \cup Viewers \cup Finders \cup Maints \cup {Flusher}

NoEnt == [ver |-> 0, live |-> FALSE]
Present(e) == e.ver > 0
Empty == [k \in Keys |-> NoEnt]

W(e) == IF e.live THEN 1 ELSE 0

\* D1: what a reader sees for key k.
View(k) == IF Present(active[k]) THEN active[k]
           ELSE IF Present(frozen[k]) THEN frozen[k]
           ELSE lower[k]

Below(k) == IF k \in frozenLeft THEN frozen[k] ELSE lower[k]

Phys == <<active, frozen, frozenPresent, lower>>

\* The sum of f[k] over k in S.
RECURSIVE SumOver(_, _)
SumOver(S, f) == IF S = {} THEN 0
                 ELSE LET k == CHOOSE x \in S : TRUE
                      IN f[k] + SumOver(S \ {k}, f)

RECURSIVE ApplySeq(_, _)
ApplySeq(m, s) == IF s = <<>> THEN m
                  ELSE ApplySeq([m EXCEPT ![Head(s)[1]] = Head(s)[2]], Tail(s))

Prefix(s, n) == SubSeq(s, 1, n)
Max(a, b) == IF a >= b THEN a ELSE b

Init ==
  /\ pc = [t \in Threads |-> "idle"]
  /\ viewTurn = None /\ viewMu = None /\ viewCount = 0
  /\ flushMu = None /\ writeMu = None
  /\ wstripeR = {} /\ wstripeX = None /\ wsweepPending = FALSE
  /\ stripeR = {} /\ stripeX = None /\ sweepPending = FALSE
  /\ flushWaiting = FALSE
  /\ shardMu = [k \in Keys |-> None]
  /\ active = Empty /\ activeN = 0
  /\ frozen = Empty /\ frozenPresent = FALSE /\ frozenLeft = {}
  /\ lower = Empty /\ C = 0
  /\ walA = <<>> /\ walASynced = 0 /\ walF = <<>> /\ walFSynced = 0
  /\ lowerDur = Empty /\ pendingInst = <<>>
  /\ hist = <<>> /\ acked = 0 /\ started = 0
  /\ tkey = [t \in Threads |-> None]
  /\ tent = [t \in Threads |-> NoEnt]
  /\ tread = [w \in Writers |-> NoEnt]
  /\ gseen = [g \in Getters |-> {}]
  /\ snap = [t \in Viewers \cup Finders |-> <<>>]
  /\ crashed = FALSE /\ recovered = Empty
  /\ overtook = FALSE
  /\ gateWait = {} /\ rpassed = FALSE
  /\ yieldDone = FALSE /\ vwait = [v \in Viewers |-> 0]
  /\ vpause = [v \in Viewers |-> FALSE]

Goto(t, s) == pc' = [pc EXCEPT ![t] = s]

\* A reader takes one read stripe: no sweep in progress or announced.
CanShare == stripeX = None /\ ~sweepPending
\* A writer takes one write stripe.
CanShareW == wstripeX = None /\ ~wsweepPending

FlusherWaits == pc[Flusher] = "f_lock"

\* Waiting for flushMu: the opener of a view group, and maintenance.
Awaiting == {t \in Viewers \cup Maints : pc[t] \in {"v_open_f", "m_f"}}
MustYield == ViewsBetweenChunks /\ Awaiting # {}
Min2(n) == IF n > 2 THEN 2 ELSE n

\* A thread about to take a read stripe finds a sweep announced, and
\* registers at the gate. (StripedLock.tla has the two steps this is.)
AtGate(t) == /\ sweepPending /\ t \notin gateWait
             /\ gateWait' = gateWait \cup {t}
\* Rule R1: a read-stripe sweep is not announced while a thread is
\* registered at the gate.
MayAnnounce == SweepWaitsForReaders => gateWait = {}

-----------------------------------------------------------------------------
(* Writer: Put or Delete. Any number run at once.                          *)

\* Fast path: TryLock a write stripe. Otherwise the slow path, through the
\* turnstile (taken when a sweep is announced or the TryLock failed).
WStart(w) ==
  /\ pc[w] = "idle" /\ started < MaxPuts
  /\ started' = started + 1
  /\ \/ /\ CanShareW
        /\ wstripeR' = wstripeR \cup {w}
        /\ Goto(w, "w_have")
     \/ /\ ~CanShareW \/ wstripeR # {}
        /\ wstripeR' = wstripeR
        /\ Goto(w, "w_turn")
  /\ UNCHANGED <<crashed, TurnVars, GateVars, BigVars, wstripeX, wsweepPending, RSVars,
                 MiscVars, DataVars, DurVars, GhostVars, tkey, tent, tread>>

WTurn(w) ==
  /\ pc[w] = "w_turn"
  /\ IF UseTurnstile THEN viewTurn = None /\ viewTurn' = w
                     ELSE viewTurn' = viewTurn
  /\ Goto(w, "w_gate")
  /\ UNCHANGED <<crashed, TurnVars, viewMu, viewCount, BigVars, WSVars, RSVars,
                 MiscVars, DataVars, DurVars, GhostVars, LocalVars>>

\* Holding the turnstile, wait for the write stripes to be free; take one.
WGate(w) ==
  /\ pc[w] = "w_gate" /\ CanShareW
  /\ wstripeR' = wstripeR \cup {w}
  /\ viewTurn' = IF UseTurnstile THEN None ELSE viewTurn
  /\ Goto(w, "w_have")
  /\ UNCHANGED <<crashed, TurnVars, viewMu, viewCount, BigVars, wstripeX,
                 wsweepPending, RSVars, MiscVars, DataVars, DurVars,
                 GhostVars, LocalVars>>

WCheck(w) ==
  /\ pc[w] = "w_have"
  /\ IF activeN >= Cap
       THEN /\ IF WaitRoomReleasesStripe
                 THEN /\ wstripeR' = wstripeR \ {w}
                      /\ started' = started - 1
                      /\ Goto(w, "w_room")
                 ELSE /\ wstripeR' = wstripeR
                      /\ started' = started
                      /\ Goto(w, "w_roomheld")
            /\ UNCHANGED <<tkey, tent>>
       ELSE /\ \E k \in Keys, lv \in BOOLEAN :
                 /\ tkey' = [tkey EXCEPT ![w] = k]
                 /\ tent' = [tent EXCEPT ![w] = [ver |-> 0, live |-> lv]]
            /\ Goto(w, IF w \in Mergers THEN "w_rstripe"
                        ELSE IF HoldShardAcrossWal THEN "w_shard" ELSE "w_wal")
            /\ UNCHANGED <<wstripeR, started>>
  /\ UNCHANGED <<crashed, TurnVars, GateVars, BigVars, wstripeX, wsweepPending, RSVars,
                 MiscVars, DataVars, DurVars, GhostVars, tread>>

WRoom(w) ==
  /\ activeN < Cap
  /\ \/ pc[w] = "w_room" /\ Goto(w, "idle")
     \/ pc[w] = "w_roomheld" /\ Goto(w, "w_have")
  /\ UNCHANGED <<crashed, TurnVars, GateVars, BigVars, WSVars, RSVars, MiscVars,
                 DataVars, DurVars, GhostVars, LocalVars>>

\* A Merge reads the lower layer, so it also takes a read stripe.
WRGate(w) ==
  /\ pc[w] = "w_rstripe" /\ AtGate(w)
  /\ UNCHANGED <<pc, crashed, yieldDone, vwait, vpause, rpassed, GateVars, BigVars, WSVars, RSVars,
                 MiscVars, DataVars, DurVars, GhostVars, LocalVars>>

WRStripe(w) ==
  /\ pc[w] = "w_rstripe" /\ CanShare
  /\ stripeR' = stripeR \cup {w}
  /\ gateWait' = gateWait \ {w}
  /\ Goto(w, "w_shard")
  /\ UNCHANGED <<crashed, yieldDone, vwait, vpause, rpassed, GateVars, BigVars, WSVars, stripeX, sweepPending,
                 MiscVars, DataVars, DurVars, GhostVars, LocalVars>>

WShard(w) ==
  /\ pc[w] \in {"w_shard", "w_shard2"}
  /\ shardMu[tkey[w]] = None
  /\ shardMu' = [shardMu EXCEPT ![tkey[w]] = w]
  /\ Goto(w, IF pc[w] = "w_shard" /\ w \in Mergers THEN "w_mread"
              ELSE IF HoldShardAcrossWal THEN "w_wal" ELSE "w_ins")
  /\ UNCHANGED <<crashed, TurnVars, GateVars, BigVars, WSVars, RSVars, flushWaiting,
                 DataVars, DurVars, GhostVars, LocalVars>>

\* A Merge reads its key's current value under the shard lock. The bug
\* variant drops the shard lock between this read and the write.
WMRead(w) ==
  /\ pc[w] = "w_mread"
  /\ tread' = [tread EXCEPT ![w] = View(tkey[w])]
  /\ IF MergeHoldsShard
       THEN shardMu' = shardMu /\ Goto(w, "w_wal")
       ELSE shardMu' = [shardMu EXCEPT ![tkey[w]] = None] /\ Goto(w, "w_shard2")
  /\ UNCHANGED <<crashed, TurnVars, GateVars, BigVars, WSVars, RSVars, flushWaiting,
                 DataVars, DurVars, GhostVars, started, tkey, tent>>

\* Under the MEMWAL mutex: assign the version (the HLC) and append.
\* O1: in the design the writer already holds its shard lock here.
WWal(w) ==
  LET e == [ver |-> Len(hist) + 1, live |-> tent[w].live] IN
  /\ pc[w] = "w_wal"
  /\ tent' = [tent EXCEPT ![w] = e]
  /\ walA' = Append(walA, <<tkey[w], e>>)
  /\ hist' = Append(hist, <<tkey[w], e>>)
  /\ Goto(w, IF HoldShardAcrossWal THEN "w_ins" ELSE "w_shard")
  /\ UNCHANGED <<crashed, TurnVars, GateVars, BigVars, WSVars, RSVars, MiscVars,
                 DataVars, walASynced, walF, walFSynced, lowerDur,
                 pendingInst, acked, gseen, snap, recovered, overtook,
                 started, tkey, tread>>

\* C1. The bug variant also subtracts a frozen entry it replaces.
PutDelta(k, e) ==
  W(e) - (IF Present(active[k]) THEN W(active[k])
          ELSE IF ~CountAgainstActiveOnly /\ k \in frozenLeft THEN W(frozen[k])
          ELSE 0)

WInsert(w) ==
  LET k == tkey[w]  e == tent[w] IN
  /\ pc[w] = "w_ins"
  /\ active' = [active EXCEPT ![k] = e]
  /\ activeN' = activeN + 1
  /\ C' = C + PutDelta(k, e)
  /\ gseen' = [g \in Getters |->
                 IF pc[g] # "idle" /\ tkey[g] = k THEN gseen[g] \cup {e} ELSE gseen[g]]
  /\ shardMu' = [shardMu EXCEPT ![k] = None]
  /\ Goto(w, "w_rel")
  /\ UNCHANGED <<crashed, TurnVars, GateVars, BigVars, WSVars, RSVars, flushWaiting,
                 frozen, frozenPresent, frozenLeft, lower, DurVars, hist,
                 acked, snap, recovered, overtook, LocalVars>>

\* Release the write stripe, with or without an fsync of the MEMWAL first.
WRelease(w) ==
  /\ pc[w] = "w_rel"
  /\ \/ UNCHANGED <<walASynced, acked>>
     \/ walASynced' = Len(walA) /\ acked' = Max(acked, tent[w].ver)
  /\ wstripeR' = wstripeR \ {w}
  /\ stripeR' = stripeR \ {w}
  /\ tkey' = [tkey EXCEPT ![w] = None] /\ tent' = [tent EXCEPT ![w] = NoEnt]
  /\ tread' = [tread EXCEPT ![w] = NoEnt]
  /\ Goto(w, "idle")
  /\ UNCHANGED <<crashed, TurnVars, GateVars, BigVars, wstripeX, wsweepPending,
                 stripeX, sweepPending, MiscVars, DataVars, walA, walF,
                 walFSynced, lowerDur, pendingInst, hist, gseen, snap,
                 recovered, overtook, started>>

WriterNext(w) == WRGate(w) \/ WStart(w) \/ WTurn(w) \/ WGate(w) \/ WCheck(w) \/ WRoom(w)
                 \/ WRStripe(w) \/ WShard(w) \/ WMRead(w) \/ WWal(w)
                 \/ WInsert(w) \/ WRelease(w)

-----------------------------------------------------------------------------
(* Getter.                                                                 *)

GGate(g) ==
  /\ pc[g] = "idle" /\ AtGate(g)
  /\ Goto(g, "g_gate")
  /\ UNCHANGED <<crashed, yieldDone, vwait, vpause, rpassed, GateVars, BigVars, WSVars, RSVars, MiscVars,
                 DataVars, DurVars, GhostVars, LocalVars>>

GStart(g) ==
  /\ pc[g] \in {"idle", "g_gate"} /\ CanShare
  /\ stripeR' = stripeR \cup {g}
  /\ gateWait' = gateWait \ {g}
  /\ \E k \in Keys :
       /\ tkey' = [tkey EXCEPT ![g] = k]
       /\ gseen' = [gseen EXCEPT ![g] = {View(k)}]
  /\ Goto(g, "g_shard")
  /\ UNCHANGED <<crashed, yieldDone, vwait, vpause, rpassed, GateVars, BigVars, WSVars, stripeX, sweepPending,
                 MiscVars, DataVars, DurVars, hist, acked, snap, recovered,
                 overtook, started, tent, tread>>

GShard(g) ==
  /\ pc[g] = "g_shard"
  /\ shardMu[tkey[g]] = None
  /\ shardMu' = [shardMu EXCEPT ![tkey[g]] = g]
  /\ Goto(g, "g_read")
  /\ UNCHANGED <<crashed, TurnVars, GateVars, BigVars, WSVars, RSVars, flushWaiting,
                 DataVars, DurVars, GhostVars, LocalVars>>

GRead(g) ==
  /\ pc[g] = "g_read"
  /\ tent' = [tent EXCEPT ![g] = active[tkey[g]]]
  /\ shardMu' = [shardMu EXCEPT ![tkey[g]] = None]
  /\ Goto(g, "g_below")
  /\ UNCHANGED <<crashed, TurnVars, GateVars, BigVars, WSVars, RSVars, flushWaiting,
                 DataVars, DurVars, GhostVars, started, tkey, tread>>

GBelow(g) ==
  LET k == tkey[g] IN
  /\ pc[g] = "g_below"
  /\ tent' = [tent EXCEPT ![g] =
                IF Present(tent[g]) THEN tent[g]
                ELSE IF Present(frozen[k]) THEN frozen[k] ELSE lower[k]]
  /\ stripeR' = stripeR \ {g}
  /\ Goto(g, "g_done")
  /\ UNCHANGED <<crashed, TurnVars, GateVars, BigVars, WSVars, stripeX, sweepPending,
                 MiscVars, DataVars, DurVars, GhostVars, started, tkey,
                 tread>>

GDone(g) ==
  /\ pc[g] = "g_done"
  /\ tkey' = [tkey EXCEPT ![g] = None] /\ tent' = [tent EXCEPT ![g] = NoEnt]
  /\ gseen' = [gseen EXCEPT ![g] = {}]
  /\ Goto(g, "idle")
  /\ UNCHANGED <<crashed, TurnVars, GateVars, BigVars, WSVars, RSVars, MiscVars,
                 DataVars, DurVars, hist, acked, snap, recovered, overtook,
                 started, tread>>

GetterNext(g) == GGate(g) \/ GStart(g) \/ GShard(g) \/ GRead(g) \/ GBelow(g) \/ GDone(g)

-----------------------------------------------------------------------------
(* Viewer. Open Views form a group that holds flushMu, writeMu and every   *)
(* write stripe: the first one in takes them, the last one out releases.   *)

\* Pass through the turnstile.
VTurn(v) ==
  /\ pc[v] = "idle"
  /\ UseTurnstile => viewTurn = None
  /\ Goto(v, "v_mu")
  /\ UNCHANGED <<crashed, TurnVars, GateVars, BigVars, WSVars, RSVars, MiscVars,
                 DataVars, DurVars, GhostVars, LocalVars>>

VMu(v) ==
  /\ pc[v] = "v_mu" /\ viewMu = None
  /\ viewMu' = v
  /\ Goto(v, "v_in")
  /\ UNCHANGED <<crashed, TurnVars, viewTurn, viewCount, BigVars, WSVars, RSVars,
                 MiscVars, DataVars, DurVars, GhostVars, LocalVars>>

\* Holding viewMu: back off for a waiting flusher, join an open group, or
\* start opening one.
VIn(v) ==
  /\ pc[v] = "v_in"
  /\ IF UseFlushPriority /\ flushWaiting
       THEN /\ viewMu' = None /\ Goto(v, "idle")
            /\ UNCHANGED <<viewCount, snap, overtook>>
       ELSE IF viewCount > 0
         THEN /\ viewCount' = viewCount + 1
              /\ snap' = [snap EXCEPT ![v] = Phys]
              /\ overtook' = (overtook \/ FlusherWaits)
              /\ viewMu' = None
              /\ Goto(v, "v_read")
         ELSE /\ Goto(v, IF ViewTakesFlushMu THEN "v_open_f" ELSE "v_open_w")
              /\ UNCHANGED <<viewMu, viewCount, snap, overtook>>
  /\ vwait' = [vwait EXCEPT ![v] = 0]
  /\ vpause' = [vpause EXCEPT ![v] = pc'[v] = "v_open_f" /\ pc[Flusher] = "f_pause"]
  /\ UNCHANGED <<crashed, gateWait, rpassed, yieldDone, viewTurn, BigVars, WSVars,
                 RSVars, MiscVars, DataVars, DurVars, hist, acked, gseen,
                 recovered, LocalVars>>

VOpenF(v) ==
  /\ pc[v] = "v_open_f" /\ flushMu = None
  /\ flushMu' = Group
  /\ Goto(v, "v_open_chk")
  /\ UNCHANGED <<crashed, TurnVars, GateVars, writeMu, WSVars, RSVars, MiscVars,
                 DataVars, DurVars, GhostVars, LocalVars>>

VOpenChk(v) ==
  /\ pc[v] = "v_open_chk"
  /\ IF UseFlushPriority /\ flushWaiting
       THEN /\ flushMu' = None /\ viewMu' = None /\ Goto(v, "idle")
            /\ UNCHANGED overtook
       ELSE /\ UNCHANGED <<flushMu, viewMu>> /\ Goto(v, "v_open_w")
            /\ overtook' = (overtook \/ FlusherWaits)
  /\ yieldDone' = (yieldDone \/ ~(UseFlushPriority /\ flushWaiting))
  /\ UNCHANGED <<crashed, gateWait, rpassed, vwait, vpause, viewTurn, viewCount, writeMu,
                 WSVars, RSVars, MiscVars, DataVars, DurVars, hist, acked,
                 gseen, snap, recovered, LocalVars>>

VOpenW(v) ==
  /\ pc[v] = "v_open_w" /\ writeMu = None
  /\ writeMu' = Group
  /\ wsweepPending' = TRUE
  /\ Goto(v, "v_open_s")
  /\ UNCHANGED <<crashed, TurnVars, GateVars, flushMu, wstripeR, wstripeX, RSVars,
                 MiscVars, DataVars, DurVars, GhostVars, LocalVars>>

\* The write-stripe sweep completes: the group is open.
VOpenS(v) ==
  /\ pc[v] = "v_open_s" /\ wstripeR = {} /\ wstripeX = None
  /\ wstripeX' = Group
  /\ viewCount' = 1
  /\ snap' = [snap EXCEPT ![v] = Phys]
  /\ viewMu' = None
  /\ Goto(v, "v_read")
  /\ UNCHANGED <<crashed, TurnVars, viewTurn, BigVars, wstripeR, wsweepPending, RSVars,
                 MiscVars, DataVars, DurVars, hist, acked, gseen, recovered,
                 overtook, LocalVars>>

VRead(v) ==
  /\ pc[v] = "v_read"
  /\ Goto(v, "v_read2")
  /\ UNCHANGED <<crashed, TurnVars, GateVars, BigVars, WSVars, RSVars, MiscVars,
                 DataVars, DurVars, GhostVars, LocalVars>>

\* Leave, under viewMu. The last one out releases the group's locks.
VExit(v) ==
  /\ pc[v] = "v_read2" /\ viewMu = None
  /\ viewCount' = viewCount - 1
  /\ snap' = [snap EXCEPT ![v] = <<>>]
  /\ IF viewCount = 1
       THEN /\ wstripeX' = None /\ wsweepPending' = FALSE /\ writeMu' = None
            /\ flushMu' = IF ViewTakesFlushMu THEN None ELSE flushMu
       ELSE UNCHANGED <<wstripeX, wsweepPending, writeMu, flushMu>>
  /\ Goto(v, "idle")
  /\ UNCHANGED <<crashed, TurnVars, viewTurn, viewMu, wstripeR, RSVars, MiscVars,
                 DataVars, DurVars, hist, acked, gseen, recovered, overtook,
                 LocalVars>>

ViewerNext(v) == VTurn(v) \/ VMu(v) \/ VIn(v) \/ VOpenF(v) \/ VOpenChk(v)
                 \/ VOpenW(v) \/ VOpenS(v) \/ VRead(v) \/ VExit(v)

-----------------------------------------------------------------------------
(* Finder: writeMu, a write-stripe sweep, then one read stripe. Ordered    *)
(* Find, Len, a Batch commit.                                              *)

FiTurn(f) ==
  /\ pc[f] = "idle"
  /\ IF UseTurnstile THEN viewTurn = None /\ viewTurn' = f
                     ELSE viewTurn' = viewTurn
  /\ Goto(f, "fi_w")
  /\ UNCHANGED <<crashed, TurnVars, viewMu, viewCount, BigVars, WSVars, RSVars,
                 MiscVars, DataVars, DurVars, GhostVars, LocalVars>>

FiWrite(f) ==
  /\ pc[f] = "fi_w" /\ writeMu = None
  /\ writeMu' = f
  /\ viewTurn' = IF UseTurnstile THEN None ELSE viewTurn
  /\ wsweepPending' = TRUE
  /\ Goto(f, "fi_ws")
  /\ UNCHANGED <<crashed, TurnVars, viewMu, viewCount, flushMu, wstripeR, wstripeX,
                 RSVars, MiscVars, DataVars, DurVars, GhostVars, LocalVars>>

FiWSweep(f) ==
  /\ pc[f] = "fi_ws" /\ wstripeR = {} /\ wstripeX = None
  /\ wstripeX' = f
  /\ Goto(f, "fi_stripe")
  /\ UNCHANGED <<crashed, TurnVars, GateVars, BigVars, wstripeR, wsweepPending, RSVars,
                 MiscVars, DataVars, DurVars, GhostVars, LocalVars>>

FiGate(f) ==
  /\ pc[f] = "fi_stripe" /\ AtGate(f)
  /\ UNCHANGED <<pc, crashed, yieldDone, vwait, vpause, rpassed, GateVars, BigVars, WSVars, RSVars,
                 MiscVars, DataVars, DurVars, GhostVars, LocalVars>>

FiStripe(f) ==
  /\ pc[f] = "fi_stripe" /\ CanShare
  /\ stripeR' = stripeR \cup {f}
  /\ gateWait' = gateWait \ {f}
  /\ snap' = [snap EXCEPT ![f] = Phys]
  /\ Goto(f, "fi_read")
  /\ UNCHANGED <<crashed, yieldDone, vwait, vpause, rpassed, GateVars, BigVars, WSVars, stripeX, sweepPending,
                 MiscVars, DataVars, DurVars, hist, acked, gseen, recovered,
                 overtook, LocalVars>>

FiDone(f) ==
  /\ pc[f] = "fi_read"
  /\ stripeR' = stripeR \ {f}
  /\ wstripeX' = None /\ wsweepPending' = FALSE /\ writeMu' = None
  /\ snap' = [snap EXCEPT ![f] = <<>>]
  /\ Goto(f, "idle")
  /\ UNCHANGED <<crashed, TurnVars, GateVars, flushMu, wstripeR, stripeX, sweepPending,
                 MiscVars, DataVars, DurVars, hist, acked, gseen, recovered,
                 overtook, LocalVars>>

FinderNext(f) == FiTurn(f) \/ FiWrite(f) \/ FiWSweep(f) \/ FiGate(f) \/ FiStripe(f)
                 \/ FiDone(f)

-----------------------------------------------------------------------------
(* Read-stripe sweep steps, shared by the flusher and maintenance.         *)

SweepAnnounce(t, here, next) ==
  /\ pc[t] = here /\ MayAnnounce
  /\ sweepPending' = TRUE
  /\ rpassed' = (rpassed \/ gateWait # {})
  /\ Goto(t, next)
  /\ UNCHANGED <<crashed, yieldDone, vwait, vpause, gateWait, GateVars, BigVars, WSVars, stripeR, stripeX,
                 MiscVars, DataVars, DurVars, GhostVars, LocalVars>>

SweepTake(t, here, next) ==
  /\ pc[t] = here
  /\ stripeR = {} /\ stripeX = None
  /\ stripeX' = t
  /\ Goto(t, next)
  /\ UNCHANGED <<crashed, TurnVars, GateVars, BigVars, WSVars, stripeR, sweepPending,
                 MiscVars, DataVars, DurVars, GhostVars, LocalVars>>

\* Install frozen entry k into the lower layer (D3, C2).
InstallFrozen(k) ==
  /\ lower' = [lower EXCEPT ![k] = frozen[k]]
  /\ C' = C - W(lower[k])
  /\ frozenLeft' = frozenLeft \ {k}
  /\ pendingInst' = Append(pendingInst, <<k, frozen[k]>>)

-----------------------------------------------------------------------------
(* Flusher.                                                                *)

FWant ==
  /\ pc[Flusher] = "idle"
  /\ frozenPresent \/ active # Empty
  /\ flushWaiting' = TRUE
  /\ Goto(Flusher, "f_lock")
  /\ UNCHANGED <<crashed, TurnVars, GateVars, BigVars, WSVars, RSVars, shardMu,
                 DataVars, DurVars, GhostVars, LocalVars>>

FLock ==
  /\ pc[Flusher] = "f_lock"
  /\ flushMu = None /\ flushMu' = Flusher
  /\ flushWaiting' = FALSE
  /\ Goto(Flusher, "f_have")
  /\ UNCHANGED <<crashed, TurnVars, GateVars, writeMu, WSVars, RSVars, shardMu,
                 DataVars, DurVars, GhostVars, LocalVars>>

FHave ==
  /\ pc[Flusher] = "f_have"
  /\ IF frozenPresent THEN Goto(Flusher, "f_chunk") /\ flushMu' = flushMu
     ELSE IF active # Empty THEN Goto(Flusher, "f_rot_w") /\ flushMu' = flushMu
     ELSE Goto(Flusher, "idle") /\ flushMu' = None
  /\ UNCHANGED <<crashed, TurnVars, GateVars, writeMu, WSVars, RSVars, MiscVars,
                 DataVars, DurVars, GhostVars, LocalVars>>

\* Rotation, step 1: take writeMu and announce a write-stripe sweep.
FRotWrite ==
  /\ pc[Flusher] = "f_rot_w" /\ writeMu = None
  /\ writeMu' = Flusher
  /\ IF RotateSweepsWriters
       THEN wsweepPending' = TRUE /\ Goto(Flusher, "f_rot_ws")
       ELSE wsweepPending' = wsweepPending /\ Goto(Flusher, "f_rot_sync")
  /\ UNCHANGED <<crashed, TurnVars, GateVars, flushMu, wstripeR, wstripeX, RSVars,
                 MiscVars, DataVars, DurVars, GhostVars, LocalVars>>

\* Rotation, step 2: every in-flight writer has finished.
FRotWSweep ==
  /\ pc[Flusher] = "f_rot_ws" /\ wstripeR = {} /\ wstripeX = None
  /\ wstripeX' = Flusher
  /\ Goto(Flusher, "f_rot_sync")
  /\ UNCHANGED <<crashed, TurnVars, GateVars, BigVars, wstripeR, wsweepPending, RSVars,
                 MiscVars, DataVars, DurVars, GhostVars, LocalVars>>

\* Rotation, step 3: fsync the outgoing MEMWAL (W2).
FRotSync ==
  /\ pc[Flusher] = "f_rot_sync"
  /\ walASynced' = IF SyncWalAtRotate THEN Len(walA) ELSE walASynced
  /\ Goto(Flusher, "f_rot_ann")
  /\ UNCHANGED <<crashed, TurnVars, GateVars, BigVars, WSVars, RSVars, MiscVars,
                 DataVars, walA, walF, walFSynced, lowerDur, pendingInst,
                 GhostVars, LocalVars>>

\* Rotation, step 4, under the read-stripe sweep: swap (D5).
FRotate ==
  /\ pc[Flusher] = "f_rot_in"
  /\ frozen' = active /\ frozenPresent' = TRUE
  /\ frozenLeft' = {k \in Keys : Present(active[k])}
  /\ active' = Empty /\ activeN' = 0
  /\ walF' = walA /\ walFSynced' = walASynced
  /\ walA' = <<>> /\ walASynced' = 0
  /\ stripeX' = None /\ sweepPending' = FALSE
  /\ wstripeX' = None /\ wsweepPending' = FALSE /\ writeMu' = None
  /\ vwait' = [v \in Viewers |-> 0]     \* counted per flush
  /\ vpause' = [v \in Viewers |-> FALSE]
  /\ Goto(Flusher, "f_chunk")
  /\ UNCHANGED <<crashed, gateWait, rpassed, yieldDone, GateVars, flushMu, wstripeR, stripeR, MiscVars,
                 lower, C, lowerDur, pendingInst, GhostVars, LocalVars>>

\* Between two chunks the flusher holds flushMu and nothing else
\* (BetweenChunks). It takes this step when it likes: the turn it leaves
\* the readers in doFlush is the flusher not taking it yet, and adds no
\* behavior to the model. What it may not do is take it while a reader its
\* last chunk held up is still at the gate (R1).
FChunk ==
  /\ pc[Flusher] = "f_chunk"
  /\ \/ /\ frozenLeft = {}
        /\ Goto(Flusher, "f_sync")
        /\ UNCHANGED <<flushMu, sweepPending, rpassed>>
     \/ /\ frozenLeft # {} /\ MayAnnounce
        /\ sweepPending' = TRUE
        /\ rpassed' = (rpassed \/ gateWait # {})
        /\ Goto(Flusher, "f_chunk_take")
        /\ UNCHANGED flushMu
     \/ /\ frozenLeft # {} /\ AllowAbort    \* the flush fails; retry later
        /\ flushMu' = None
        /\ Goto(Flusher, "idle")
        /\ UNCHANGED <<sweepPending, rpassed>>
  /\ UNCHANGED <<crashed, yieldDone, vwait, vpause, gateWait, GateVars, writeMu, WSVars, stripeR, stripeX,
                 MiscVars, DataVars, DurVars, GhostVars, LocalVars>>

\* Install one chunk and release the sweep. With ViewsBetweenChunks, if a
\* View or a maintenance operation is waiting for flushMu and there is more
\* to install, let flushMu go as well (doFlush's yield).
FInstall ==
  /\ pc[Flusher] = "f_chunk_in"
  /\ \E k \in frozenLeft : InstallFrozen(k)
  /\ stripeX' = None /\ sweepPending' = FALSE
  /\ vwait' = [v \in Viewers |-> IF pc[v] = "v_open_f" THEN Min2(vwait[v] + 1)
                                                      ELSE vwait[v]]
  /\ IF MustYield /\ frozenLeft' # {}
       THEN /\ flushMu' = None /\ yieldDone' = FALSE
            /\ Goto(Flusher, "f_yield")
       ELSE /\ UNCHANGED <<flushMu, yieldDone>>
            /\ Goto(Flusher, IF frozenLeft' # {} THEN "f_pause" ELSE "f_chunk")
  /\ UNCHANGED vpause
  /\ UNCHANGED <<crashed, gateWait, rpassed, GateVars, writeMu, WSVars, stripeR,
                 MiscVars, active, activeN, frozen, frozenPresent, walA,
                 walASynced, walF, walFSynced, lowerDur, GhostVars, LocalVars>>

\* The readers' turn between two chunks (doFlush's pause), holding
\* flushMu alone, for as long as the flusher likes. With PauseYields, a
\* View or a maintenance operation that is waiting when the pause ends,
\* including one that cut it short, is let in before the next chunk.
FPause ==
  /\ pc[Flusher] = "f_pause"
  /\ IF PauseYields /\ MustYield
       THEN /\ flushMu' = None /\ yieldDone' = FALSE
            /\ Goto(Flusher, "f_yield")
       ELSE /\ UNCHANGED <<flushMu, yieldDone>>
            /\ Goto(Flusher, "f_chunk")
  /\ UNCHANGED <<crashed, gateWait, rpassed, vwait, vpause, GateVars, writeMu, WSVars, RSVars,
                 MiscVars, DataVars, DurVars, GhostVars, LocalVars>>

\* Holding nothing, wait until one that was waiting has taken flushMu and
\* passed its check; then want flushMu back, with priority, as at the
\* start of a flush.
FYield ==
  /\ pc[Flusher] = "f_yield" /\ yieldDone
  /\ flushWaiting' = TRUE
  /\ Goto(Flusher, "f_lock")
  /\ UNCHANGED <<crashed, TurnVars, GateVars, BigVars, WSVars, RSVars, shardMu,
                 DataVars, DurVars, GhostVars, LocalVars>>

\* Sync the lower layer. The bug variant deletes the frozen MEMWAL first.
FSync ==
  /\ \/ /\ pc[Flusher] = "f_sync" /\ WalDeleteAfterLowerSync
        /\ lowerDur' = lower /\ pendingInst' = <<>>
        /\ UNCHANGED <<walF, walFSynced>>
        /\ Goto(Flusher, "f_drop_ann")
     \/ /\ pc[Flusher] = "f_sync" /\ ~WalDeleteAfterLowerSync
        /\ walF' = <<>> /\ walFSynced' = 0
        /\ UNCHANGED <<lowerDur, pendingInst>>
        /\ Goto(Flusher, "f_sync_late")
     \/ /\ pc[Flusher] = "f_sync_late"
        /\ lowerDur' = lower /\ pendingInst' = <<>>
        /\ UNCHANGED <<walF, walFSynced>>
        /\ Goto(Flusher, "f_drop_ann")
  /\ UNCHANGED <<crashed, TurnVars, GateVars, BigVars, WSVars, RSVars, MiscVars,
                 DataVars, walA, walASynced, GhostVars, LocalVars>>

\* Under the sweep: drop the frozen memtable (D4).
FDrop ==
  /\ pc[Flusher] = "f_drop_in"
  /\ frozen' = Empty /\ frozenPresent' = FALSE
  /\ stripeX' = None /\ sweepPending' = FALSE
  /\ Goto(Flusher, "f_del")
  /\ UNCHANGED <<crashed, TurnVars, GateVars, BigVars, WSVars, stripeR, MiscVars,
                 active, activeN, frozenLeft, lower, C, DurVars, GhostVars,
                 LocalVars>>

\* Delete the frozen MEMWAL (W3) and release flushMu.
FDel ==
  /\ pc[Flusher] = "f_del"
  /\ walF' = <<>> /\ walFSynced' = 0
  /\ flushMu' = None
  /\ Goto(Flusher, "idle")
  /\ UNCHANGED <<crashed, TurnVars, GateVars, writeMu, WSVars, RSVars, MiscVars,
                 DataVars, walA, walASynced, lowerDur, pendingInst,
                 GhostVars, LocalVars>>

FlusherRest ==
  \/ FWant \/ FHave \/ FRotWrite \/ FRotWSweep \/ FRotSync
  \/ SweepAnnounce(Flusher, "f_rot_ann", "f_rot_take")
  \/ SweepTake(Flusher, "f_rot_take", "f_rot_in")
  \/ FRotate \/ FChunk
  \/ SweepTake(Flusher, "f_chunk_take", "f_chunk_in")
  \/ FInstall \/ FPause \/ FYield \/ FSync
  \/ SweepAnnounce(Flusher, "f_drop_ann", "f_drop_take")
  \/ SweepTake(Flusher, "f_drop_take", "f_drop_in")
  \/ FDrop \/ FDel

FlusherNext == FLock \/ FlusherRest

-----------------------------------------------------------------------------
(* Maintenance, modelled as Sync: take everything, finish the frozen       *)
(* flush, flush the active memtable, sync, delete both MEMWALs.            *)

MTurn(m) ==
  /\ pc[m] = "idle"
  /\ UseFlushPriority => ~flushWaiting
  /\ IF UseTurnstile THEN viewTurn = None /\ viewTurn' = m
                     ELSE viewTurn' = viewTurn
  /\ Goto(m, "m_f")
  /\ UNCHANGED <<crashed, TurnVars, viewMu, viewCount, BigVars, WSVars, RSVars,
                 MiscVars, DataVars, DurVars, GhostVars, LocalVars>>

MFlush(m) ==
  /\ pc[m] = "m_f" /\ flushMu = None
  /\ flushMu' = m
  /\ viewTurn' = IF UseTurnstile THEN None ELSE viewTurn
  /\ Goto(m, "m_chk")
  /\ UNCHANGED <<crashed, TurnVars, viewMu, viewCount, writeMu, WSVars, RSVars,
                 MiscVars, DataVars, DurVars, GhostVars, LocalVars>>

MChk(m) ==
  /\ pc[m] = "m_chk"
  /\ IF UseFlushPriority /\ flushWaiting
       THEN flushMu' = None /\ Goto(m, "idle") /\ UNCHANGED overtook
       ELSE /\ flushMu' = flushMu /\ Goto(m, "m_write")
            /\ overtook' = (overtook \/ FlusherWaits)
  /\ yieldDone' = (yieldDone \/ ~(UseFlushPriority /\ flushWaiting))
  /\ UNCHANGED <<crashed, gateWait, rpassed, vwait, vpause, GateVars, writeMu, WSVars, RSVars, MiscVars,
                 DataVars, DurVars, hist, acked, gseen, snap, recovered,
                 LocalVars>>

MWrite(m) ==
  /\ pc[m] = "m_write" /\ writeMu = None
  /\ writeMu' = m
  /\ wsweepPending' = TRUE
  /\ Goto(m, "m_ws")
  /\ UNCHANGED <<crashed, TurnVars, GateVars, flushMu, wstripeR, wstripeX, RSVars,
                 MiscVars, DataVars, DurVars, GhostVars, LocalVars>>

MWSweep(m) ==
  /\ pc[m] = "m_ws" /\ wstripeR = {} /\ wstripeX = None
  /\ wstripeX' = m
  /\ Goto(m, "m_ann")
  /\ UNCHANGED <<crashed, TurnVars, GateVars, BigVars, wstripeR, wsweepPending, RSVars,
                 MiscVars, DataVars, DurVars, GhostVars, LocalVars>>

\* fsync both MEMWALs before anything is installed.
MWalSync(m) ==
  /\ pc[m] = "m_in"
  /\ walASynced' = Len(walA) /\ walFSynced' = Len(walF)
  /\ Goto(m, "m_frozen")
  /\ UNCHANGED <<crashed, TurnVars, GateVars, BigVars, WSVars, RSVars, MiscVars,
                 DataVars, walA, walF, lowerDur, pendingInst, GhostVars,
                 LocalVars>>

MFrozen(m) ==
  /\ pc[m] = "m_frozen"
  /\ IF frozenLeft # {}
       THEN /\ \E k \in frozenLeft : InstallFrozen(k)
            /\ UNCHANGED <<frozen, frozenPresent, pc>>
       ELSE /\ frozen' = Empty /\ frozenPresent' = FALSE
            /\ Goto(m, "m_active")
            /\ UNCHANGED <<lower, C, frozenLeft, pendingInst>>
  /\ UNCHANGED <<crashed, TurnVars, GateVars, BigVars, WSVars, RSVars, MiscVars,
                 active, activeN, walA, walASynced, walF, walFSynced,
                 lowerDur, GhostVars, LocalVars>>

MActive(m) ==
  /\ pc[m] = "m_active"
  /\ IF active # Empty
       THEN /\ \E k \in {x \in Keys : Present(active[x])} :
                 /\ lower' = [lower EXCEPT ![k] = active[k]]
                 /\ C' = C - W(lower[k])
                 /\ active' = [active EXCEPT ![k] = NoEnt]
                 /\ pendingInst' = Append(pendingInst, <<k, active[k]>>)
            /\ UNCHANGED <<activeN, pc>>
       ELSE /\ activeN' = 0
            /\ Goto(m, "m_sync")
            /\ UNCHANGED <<lower, C, active, pendingInst>>
  /\ UNCHANGED <<crashed, TurnVars, GateVars, BigVars, WSVars, RSVars, MiscVars,
                 frozen, frozenPresent, frozenLeft, walA, walASynced, walF,
                 walFSynced, lowerDur, GhostVars, LocalVars>>

MSync(m) ==
  /\ pc[m] = "m_sync"
  /\ lowerDur' = lower /\ pendingInst' = <<>>
  /\ Goto(m, "m_rel")
  /\ UNCHANGED <<crashed, TurnVars, GateVars, BigVars, WSVars, RSVars, MiscVars,
                 DataVars, walA, walASynced, walF, walFSynced, GhostVars,
                 LocalVars>>

MRelease(m) ==
  /\ pc[m] = "m_rel"
  /\ walA' = <<>> /\ walASynced' = 0 /\ walF' = <<>> /\ walFSynced' = 0
  /\ acked' = Len(hist)
  /\ stripeX' = None /\ sweepPending' = FALSE
  /\ wstripeX' = None /\ wsweepPending' = FALSE
  /\ writeMu' = None /\ flushMu' = None
  /\ Goto(m, "idle")
  /\ UNCHANGED <<crashed, TurnVars, GateVars, wstripeR, stripeR, MiscVars, DataVars,
                 lowerDur, pendingInst, hist, gseen, snap, recovered,
                 overtook, LocalVars>>

MaintNext(m) ==
  \/ MTurn(m) \/ MFlush(m) \/ MChk(m) \/ MWrite(m) \/ MWSweep(m)
  \/ SweepAnnounce(m, "m_ann", "m_take") \/ SweepTake(m, "m_take", "m_in")
  \/ MWalSync(m) \/ MFrozen(m) \/ MActive(m) \/ MSync(m) \/ MRelease(m)

-----------------------------------------------------------------------------
(* Crash and recovery (W4). What survives: the lower layer as last synced  *)
(* plus any prefix of the installs since, and the fsynced prefix of each   *)
(* MEMWAL. Recovery replays the frozen MEMWAL, then the active one.        *)

Crash ==
  /\ ~crashed
  /\ \E n \in 0..Len(pendingInst) :
       recovered' = ApplySeq(ApplySeq(lowerDur, Prefix(pendingInst, n)),
                             Prefix(walF, walFSynced) \o Prefix(walA, walASynced))
  /\ crashed' = TRUE
  /\ UNCHANGED <<pc, TurnVars, GateVars, BigVars, WSVars, RSVars, MiscVars,
                 DataVars, DurVars, hist, acked, gseen, snap, overtook, LocalVars>>

Next ==
  \/ /\ ~crashed
     /\ \/ \E w \in Writers : WriterNext(w)
        \/ \E g \in Getters : GetterNext(g)
        \/ \E v \in Viewers : ViewerNext(v)
        \/ \E f \in Finders : FinderNext(f)
        \/ \E m \in Maints : MaintNext(m)
        \/ FlusherNext
  \/ Crash
  \/ crashed /\ UNCHANGED vars

Spec == Init /\ [][Next]_vars

\* Go's mutex does not starve a waiter, so every thread that has started an
\* operation is strongly fair. The exception is the flusher's wait for
\* flushMu, which is only weakly fair: the flushWaiting flag, not the
\* mutex, has to get it in.
Fairness ==
  /\ \A w \in Writers : SF_vars(~crashed /\ pc[w] # "idle" /\ WriterNext(w))
  /\ \A g \in Getters : SF_vars(~crashed /\ pc[g] # "idle" /\ GetterNext(g))
  /\ \A v \in Viewers : SF_vars(~crashed /\ pc[v] # "idle" /\ ViewerNext(v))
  /\ \A f \in Finders : SF_vars(~crashed /\ pc[f] # "idle" /\ FinderNext(f))
  /\ \A m \in Maints : SF_vars(~crashed /\ pc[m] # "idle" /\ MaintNext(m))
  /\ SF_vars(~crashed /\ FlusherRest)
  /\ WF_vars(~crashed /\ FLock)

LiveSpec == Spec /\ Fairness

\* The same, except that a thread registered at the read gate is only
\* weakly fair about taking its stripe: if sweeps keep being announced it
\* can wait for ever. With rule R1 they are not, and it does not.
GateFairness ==
  /\ \A w \in Writers : /\ SF_vars(~crashed /\ pc[w] # "idle" /\ w \notin gateWait /\ WriterNext(w))
                        /\ WF_vars(~crashed /\ w \in gateWait /\ WRStripe(w))
  /\ \A g \in Getters : /\ SF_vars(~crashed /\ pc[g] \notin {"idle", "g_gate"} /\ GetterNext(g))
                        /\ WF_vars(~crashed /\ pc[g] = "g_gate" /\ GStart(g))
  /\ \A v \in Viewers : SF_vars(~crashed /\ pc[v] # "idle" /\ ViewerNext(v))
  /\ \A f \in Finders : /\ SF_vars(~crashed /\ pc[f] # "idle" /\ f \notin gateWait /\ FinderNext(f))
                        /\ WF_vars(~crashed /\ f \in gateWait /\ FiStripe(f))
  /\ \A m \in Maints : SF_vars(~crashed /\ pc[m] # "idle" /\ MaintNext(m))
  /\ SF_vars(~crashed /\ FlusherRest)
  /\ WF_vars(~crashed /\ FLock)

GateLiveSpec == Spec /\ GateFairness

-----------------------------------------------------------------------------
(* Invariants.                                                             *)

Owners == Threads \cup {None, Group}
Entries == [ver : 0..MaxPuts, live : BOOLEAN]

TypeOK ==
  /\ viewTurn \in Owners /\ viewMu \in Owners /\ viewCount \in 0..Cardinality(Viewers)
  /\ flushMu \in Owners /\ writeMu \in Owners
  /\ wstripeX \in Owners /\ stripeX \in Owners
  /\ wstripeR \subseteq Writers /\ stripeR \subseteq Threads
  /\ shardMu \in [Keys -> Owners]
  /\ active \in [Keys -> Entries] /\ frozen \in [Keys -> Entries]
  /\ lower \in [Keys -> Entries]
  /\ frozenLeft \subseteq Keys
  /\ walASynced \in 0..Len(walA) /\ walFSynced \in 0..Len(walF)
  /\ acked \in 0..Len(hist)
  /\ gateWait \subseteq Threads /\ rpassed \in BOOLEAN
  /\ vpause \in [Viewers -> BOOLEAN]

\* The read stripes, and rule L2: only the flushMu holder sweeps them.
StripeExclusion ==
  /\ stripeX # None => stripeR = {}
  /\ stripeX # None => flushMu = stripeX
  /\ sweepPending => flushMu # None

\* The write stripes, and rule L2: only the writeMu holder sweeps them.
WStripeExclusion ==
  /\ wstripeX # None => wstripeR = {}
  /\ wstripeX # None => writeMu = wstripeX
  /\ wsweepPending => writeMu # None

\* The view group holds its locks exactly while a View is open.
ViewersIn == {v \in Viewers : pc[v] \in {"v_read", "v_read2"}}
GroupOK ==
  /\ viewCount = Cardinality(ViewersIn)
  /\ viewCount > 0 => /\ writeMu = Group /\ wstripeX = Group
                      /\ (ViewTakesFlushMu => flushMu = Group)
  /\ wstripeX = Group => viewCount > 0

\* Nothing changes the frozen or lower layers, or swaps a memtable, while a
\* thread is reading them.
Mutating == {t \in Threads : pc[t] \in {"f_rot_in", "f_chunk_in", "f_drop_in",
                                        "m_in", "m_frozen", "m_active"}}
Reading == stripeR \cup ViewersIn
PhysExclusion == Mutating # {} => Reading = {}

\* A View, and an ordered Find, see no layer change.
SnapshotStable ==
  /\ \A v \in ViewersIn : snap[v] = Phys
  /\ \A f \in Finders : pc[f] = "fi_read" => snap[f] = Phys

\* A flush, once started, finishes every chunk before a View runs: a View
\* never finds a partly installed frozen memtable. (Holds only when a flush
\* cannot fail part-way, so it is checked with AllowAbort = FALSE.)
ViewSeesWholeFlush ==
  ViewersIn # {} =>
     \/ frozenLeft = {}
     \/ frozenLeft = {k \in Keys : Present(frozen[k])}
NoViewMidFlush == ~AllowAbort /\ ~ViewsBetweenChunks => ViewSeesWholeFlush

\* A View waits for at most one chunk of each flush, not for all of it.
\* (It can wait for the last chunk of one flush and then for the first of
\* the next: the flusher takes flushMu back with priority to start a new
\* flush, and yields only after a chunk.)
ViewWaitsOneChunk == \A v \in Viewers : vwait[v] <= 1
\* A View that began waiting while the flusher paused between chunks
\* waits for no more chunks of that flush: it, or a maintenance operation
\* that finishes the flush, is let in before the next one. (A flush that
\* starts later, the flusher taking flushMu back with priority, counts
\* afresh, as for ViewWaitsOneChunk.)
ViewFromPauseWaitsNoChunk == \A v \in Viewers : vpause[v] => vwait[v] = 0

\* A Get returns a value its key held at some moment during the Get.
GetLinearizable == \A g \in Getters : pc[g] = "g_done" => tent[g] \in gseen[g]

\* O1: for every key no writer is in the middle of writing, readers see
\* exactly the MEMWAL-order history. So MEMWAL order and memtable order
\* agree, and what recovery replays is what readers saw.
MidPut(k) == \E w \in Writers :
                tkey[w] = k /\ Present(tent[w]) /\ pc[w] \in {"w_shard", "w_ins"}

ViewMatchesHistory ==
  LET h == ApplySeq(Empty, hist) IN
  \A k \in Keys : ~MidPut(k) => View(k) = h[k]

\* A Merge is atomic: from its read to its insert, nobody else changes what
\* readers see for its key. No lost update.
MergeAtomic == \A w \in Mergers :
                 pc[w] \in {"w_wal", "w_ins"} => View(tkey[w]) = tread[w]

\* Layer structure.
LayerOK ==
  /\ frozenLeft \subseteq {k \in Keys : Present(frozen[k])}
  /\ ~frozenPresent => frozen = Empty
  /\ \A k \in Keys : Present(frozen[k]) /\ k \notin frozenLeft => lower[k] = frozen[k]
  /\ activeN < Cap + Cardinality(Writers)

\* W2: a frozen MEMWAL is completely durable.
FrozenWalDurable == walFSynced = Len(walF)

\* Counters (C1 to C4).
SumC == SumOver(Keys, [k \in Keys |-> W(active[k]) + W(lower[k])
                         + (IF k \in frozenLeft THEN W(frozen[k]) ELSE 0)])
Pend == SumOver(Keys, [k \in Keys |-> (IF Present(active[k]) THEN W(Below(k)) ELSE 0)
                         + (IF k \in frozenLeft THEN W(lower[k]) ELSE 0)])
RealLive == SumOver(Keys, [k \in Keys |-> W(View(k))])
CounterStored == C = SumC
CounterExact == C - Pend = RealLive

\* Recovery yields a prefix of the write history that contains every
\* write reported durable.
RecoveryOK ==
  crashed => \E n \in acked..Len(hist) :
                recovered = ApplySeq(Empty, Prefix(hist, n))

\* Strict priority: no View opens or joins, and no maintenance operation
\* is admitted, while the flusher waits for flushMu.
NoOvertake == ~overtook

\* Rule R1: no read-stripe sweep is announced while a thread waits at the
\* gate for the last one to be over.
ReaderNotPassed == ~rpassed
\* Only a thread about to take a read stripe is registered at the gate.
GateWaitOK == \A t \in gateWait : pc[t] \in {"g_gate", "w_rstripe", "fi_stripe"}
\* Between two chunks the flusher holds flushMu alone, and no sweep is
\* announced: whatever it does there, for however long, it is in nobody's
\* way but that of a View or a maintenance operation.
BetweenChunks ==
  /\ pc[Flusher] \in {"f_chunk", "f_pause"} =>
        /\ flushMu = Flusher /\ stripeX = None /\ ~sweepPending
        /\ writeMu # Flusher /\ wstripeX # Flusher
  \* Yielding to a View, the flusher holds nothing (L3).
  /\ pc[Flusher] = "f_yield" =>
        /\ flushMu # Flusher /\ stripeX # Flusher /\ ~flushWaiting
        /\ writeMu # Flusher /\ wstripeX # Flusher

-----------------------------------------------------------------------------
(* Liveness (checked with LiveSpec).                                       *)

\* The flusher gets flushMu.
FlusherGetsIn == flushWaiting ~> (~flushWaiting \/ crashed)
\* A frozen memtable is eventually flushed and dropped.
FlushCompletes == frozenPresent ~> (~frozenPresent \/ crashed)
\* Every operation that starts, finishes. TLC's own deadlock check cannot
\* see a stuck subset of threads while any other thread can still move;
\* this property can.
AllFinish == \A t \in Threads : (pc[t] # "idle") ~> (pc[t] = "idle" \/ crashed)
\* A thread registered at the read gate gets its stripe (checked with
\* GateLiveSpec, which gives it no strong fairness there).
GateWaiterGetsIn == \A t \in Threads : (t \in gateWait) ~> (t \in stripeR \/ crashed)
=============================================================================
