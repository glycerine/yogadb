#!/bin/bash
# Runs every config except the large one (Safety_all) and prints one line
# each. Configs named Bug_*, *_nopending and *_noturn* are expected to
# report a violation (ViewSlots_Bug_*, TotalLocs_Bug_*, GraceYield_Bug_*, Wake_Bug_* and GraceWake_Bug_* too), and so is Reach_viewmidflush: it shows that a View
# does run part-way through a flush. The liveness configs take a few minutes each.
cd "$(dirname "$0")"
run() { # module config [extra TLC args]
  m=$1; c=$2; shift; shift
  out=$(./check.sh "$m" "$c.cfg" "$@" 2>&1)
  if echo "$out" | grep -q "No error has been found"; then r=pass
  else r="VIOLATION: $(echo "$out" | grep -m1 -E 'is violated|was violated|were violated|Deadlock|rror' | sed 's/^Error: //')"; fi
  n=$(echo "$out" | grep -oE '[0-9]+ distinct states found, 0 states' | grep -oE '^[0-9]+' | tail -1)
  printf '%-22s %-10s %s\n' "$c" "${n:--}" "$r"
}
run StripedLock StripedLock
run StripedLock StripedLock_nopending
run StripedLock StripedLock_noturn
run StripedLock StripedLock_noturn_live
for c in Safety_core Safety_merge Safety_views Safety_readers Safety_maint Safety_noabort \
         Bug_walrotate Bug_waldelete Bug_counter Bug_walorder Bug_rotwriters Bug_merge \
         Bug_viewflush Bug_priority Bug_midflush Bug_readerturn Bug_viewwaits Bug_pausewait \
         Reach_viewmidflush; do
  run MCNewLocking $c
done
for c in Live_views Live_finder Live_maint Live_gate Live_gate_merge \
         Bug_waitroom Bug_priority_live Bug_turnstile Bug_readerturn_live; do
  run NewLocking $c -lncheck final
done
# The interval view's two slots (intervalcache.go publish/view).
run ViewSlots ViewSlots
run ViewSlots ViewSlots_Bug_noannounce
# Total page locations (MVCC.md 8.2, option B): eviction publishes.
run TotalLocs TotalLocs
run TotalLocs TotalLocs_code
run TotalLocs TotalLocs_Bug_evictbuffered
run TotalLocs TotalLocs_Bug_nopublish
run TotalLocs TotalLocs_Bug_nobump
# Update inside a View returns: the flusher yields during grace, a WriteTx fails rather than wait.
run GraceYield GraceYield
run GraceYield GraceYield_two
run GraceYield GraceYield_Bug_noyield
run GraceYield GraceYield_Bug_wait
run GraceYield GraceYield_Bug_twowait
run GraceYield GraceYield_Bug_noclosewake
run GraceYield GraceYield_Bug_noawaitwake
# A blocked waiter is always woken, with no clock (wake.go): count, take the generation, check, block; store, then wake.
run Wake Wake
for c in token checkfirst countlate wakefirst; do
  run Wake Wake_Bug_$c
done
# The waiters of a grace period (mvcc.go graceWait, graceWaitReads), one at a time: the flusher, and a WriteTx's
# begin, which gives up on a View once its timer runs out. A few minutes each. The three with both waiters at once
# (GraceWake, GraceWake_free, GraceWake_Bug_token) are larger, and left to ./check.sh.
run GraceWake GraceWake_flusher
run GraceWake GraceWake_reads
run GraceWake GraceWake_reads_atonce
for c in tryfirst noleavewake noretrywake noreleasewake nomissrecheck noawaitwake noviewcheck viewcountlate notimeoutwake; do
  run GraceWake GraceWake_Bug_$c
done
