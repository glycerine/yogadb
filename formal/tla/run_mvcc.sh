#!/bin/bash
# Runs the MVCC.tla configs and prints one line each. MVCC_Bug_* configs
# are expected to report a violation.
cd "$(dirname "$0")"
run() { # module config [extra TLC args]
  m=$1; c=$2; shift; shift
  out=$(./check.sh "$m" "$c.cfg" "$@" 2>&1)
  if echo "$out" | grep -q "No error has been found"; then r=pass
  else r="VIOLATION: $(echo "$out" | grep -m1 -E 'is violated|was violated|were violated|Deadlock|rror' | sed 's/^Error: //')"; fi
  n=$(echo "$out" | grep -oE '[0-9]+ distinct states found, 0 states' | grep -oE '^[0-9]+' | tail -1)
  printf '%-28s %-12s %s\n' "$c" "${n:--}" "$r"
}
all="MVCC_Commit MVCC_Grace MVCC_Mixed MVCC_Maint MVCC_Live MVCC_Live_readers MVCC_Live_maint
     MVCC_Bug_reserve MVCC_Bug_commitwait MVCC_Bug_inplace MVCC_Bug_versionfirst
     MVCC_Bug_rotorder MVCC_Bug_nograce MVCC_Bug_norecheck MVCC_Bug_maintorder"
for c in ${@:-$all}; do
  case $c in *_Live*) run MVCC $c -lncheck final ;; *) run MCMVCC $c ;; esac
done
