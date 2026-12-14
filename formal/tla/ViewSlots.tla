---------------------------- MODULE ViewSlots ----------------------------
\* An interval-cache entry's view in two slots (intervalcache.go, publish
\* and view). One writer publishes (pointer, length) pairs; publish k
\* writes the pair <<k, k>>, so a pair is whole iff its fields are equal.
\* Publish k sets beg to k, writes slot k%2 one field at a time, then sets
\* seq to k. A reader reads seq (s), slot s%2 field by field, then beg,
\* and takes the pair if beg <= s+1; else it starts again. It never waits
\* for the writer.
\*
\* Safe: a pair a reader takes is whole, and is publish s's.
\* With Announce = FALSE (publish skips setting beg) Safe fails.
EXTENDS Naturals

CONSTANTS MaxPub, Readers, Announce

VARIABLES seq, beg, ptr, len, wpc, \* writer
          rpc, rs, rp, rn, took      \* readers

vars == <<seq, beg, ptr, len, wpc, rpc, rs, rp, rn, took>>

Init ==
  /\ seq = 0 /\ beg = 0
  /\ ptr = [i \in 0..1 |-> 0] /\ len = [i \in 0..1 |-> 0]
  /\ wpc = "beg"
  /\ rpc = [r \in Readers |-> "seq"]
  /\ rs = [r \in Readers |-> 0] /\ rp = [r \in Readers |-> 0]
  /\ rn = [r \in Readers |-> 0]
  /\ took = [r \in Readers |-> <<>>]

k == seq + 1   \* the publish under way
i == k % 2     \* the slot it fills

WBeg == /\ wpc = "beg" /\ seq < MaxPub
        /\ beg' = IF Announce THEN k ELSE beg
        /\ wpc' = "ptr"
        /\ UNCHANGED <<seq, ptr, len, rpc, rs, rp, rn, took>>
WPtr == /\ wpc = "ptr" /\ ptr' = [ptr EXCEPT ![i] = k] /\ wpc' = "len"
        /\ UNCHANGED <<seq, beg, len, rpc, rs, rp, rn, took>>
WLen == /\ wpc = "len" /\ len' = [len EXCEPT ![i] = k] /\ wpc' = "seq"
        /\ UNCHANGED <<seq, beg, ptr, rpc, rs, rp, rn, took>>
WSeq == /\ wpc = "seq" /\ seq' = k /\ wpc' = "beg"
        /\ UNCHANGED <<beg, ptr, len, rpc, rs, rp, rn, took>>

RSeq(r) == /\ rpc[r] = "seq" /\ seq > 0
           /\ rs' = [rs EXCEPT ![r] = seq] /\ rpc' = [rpc EXCEPT ![r] = "ptr"]
           /\ UNCHANGED <<seq, beg, ptr, len, wpc, rp, rn, took>>
RPtr(r) == /\ rpc[r] = "ptr"
           /\ rp' = [rp EXCEPT ![r] = ptr[rs[r] % 2]]
           /\ rpc' = [rpc EXCEPT ![r] = "len"]
           /\ UNCHANGED <<seq, beg, ptr, len, wpc, rs, rn, took>>
RLen(r) == /\ rpc[r] = "len"
           /\ rn' = [rn EXCEPT ![r] = len[rs[r] % 2]]
           /\ rpc' = [rpc EXCEPT ![r] = "check"]
           /\ UNCHANGED <<seq, beg, ptr, len, wpc, rs, rp, took>>
RCheck(r) == /\ rpc[r] = "check"
             /\ IF beg <= rs[r] + 1
                  THEN took' = [took EXCEPT ![r] = <<rs[r], rp[r], rn[r]>>]
                  ELSE UNCHANGED took
             /\ rpc' = [rpc EXCEPT ![r] = "seq"]
             /\ UNCHANGED <<seq, beg, ptr, len, wpc, rs, rp, rn>>

Next == \/ WBeg \/ WPtr \/ WLen \/ WSeq
        \/ \E r \in Readers : RSeq(r) \/ RPtr(r) \/ RLen(r) \/ RCheck(r)

Spec == Init /\ [][Next]_vars

\* A pair taken is whole, and is the publish the reader read seq for.
Safe == \A r \in Readers :
          took[r] # <<>> => (took[r][2] = took[r][1] /\ took[r][3] = took[r][1])
=============================================================================
