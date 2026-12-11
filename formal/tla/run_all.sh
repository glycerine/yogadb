#!/bin/bash
# Runs every config except the two large ones (Safety_big, Live_mid) and
# prints one line each. Configs named Bug_* and *_nopending are expected to
# report a violation.
cd "$(dirname "$0")"
run() { # module config
  out=$(./check.sh "$1" "$2.cfg" 2>&1)
  if echo "$out" | grep -q "No error has been found"; then r=pass
  else r="VIOLATION: $(echo "$out" | grep -m1 -E 'is violated|was violated|were violated|Deadlock' | sed 's/^Error: //')"; fi
  n=$(echo "$out" | grep -oE '[0-9]+ distinct states found, 0 states' | grep -oE '^[0-9]+' | tail -1)
  printf '%-26s %-12s %s\n' "$2" "${n:--}" "$r"
}
run StripedLock StripedLock
run StripedLock StripedLock_nopending
for c in Safety_core Safety_readers Safety_maint Safety_all Safety_noabort \
         Bug_walrotate Bug_waldelete Bug_viewflush Bug_priority Bug_counter Bug_midflush; do
  run MCNewLocking $c
done
for c in Live Bug_waitroom Bug_priority_live; do run NewLocking $c; done
