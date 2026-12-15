#!/bin/bash
# Runs the models of the lock protocol since MVCC.md step 3c: ViewGate.tla
# (the view gate, the grace period, doFlush, Sync, the WriteTx begin),
# TxRange.tla (a WriteTx's range delete over the three layers),
# RollbackRead.tla (a reader against a WriteTx that rolls back),
# KsLookup.tla (the lock-free lookup against a writer that adds records)
# and VacuumCrash.tla (VacuumKV against a crash at any step). Prints one
# line each, and whether that is what the config is for: a config named
# Bug_* or Known_* must report a violation, the others must pass.
# Arguments: config names, to run only those.
# TLC_WORKERS and TLC_HEAP are passed on to check.sh; the largest config
# (ViewGate) wants 24 workers and 40g. A run is given TLC_CAP seconds
# (1800) and counts as not expected if it is not done by then.
cd "$(dirname "$0")"
bad=0
run() { # module config [extra TLC args]
  m=$1; c=$2; shift; shift
  out=$(timeout ${TLC_CAP:-1800} ./check.sh "$m" "$c.cfg" "$@" 2>&1)
  if [ $? = 124 ]; then got=timeout; r="NOT DONE in ${TLC_CAP:-1800}s"
  elif echo "$out" | grep -q "No error has been found"; then r=pass; got=pass
  else got=fail; r="VIOLATION: $(echo "$out" | grep -m1 -E 'is violated|was violated|were violated|Deadlock|rror' | sed 's/^Error: //')"; fi
  case $c in *_Bug_*|*_Known_*) want=fail ;; *) want=pass ;; esac
  if [ $got = $want ]; then ok="as expected"; else ok="NOT EXPECTED"; bad=1; fi
  n=$(echo "$out" | grep -oE '[0-9,]+ distinct states found' | grep -oE '^[0-9,]+' | tail -1 | tr -d ,)
  printf '%-32s %-11s %-13s %s\n' "$c" "${n:--}" "$ok" "$r"
}
all="ViewGate ViewGate_maint ViewGate_two ViewGate_twosync ViewGate_syncmaint ViewGate_nested
     ViewGate_Live_nested ViewGate_LiveAll_nested ViewGate_Bug_nestturn_live
     ViewGate_Bug_idletick ViewGate_Bug_idletick_gate ViewGate_Bug_idletick_tx
     ViewGate_Bug_writerturn ViewGate_Bug_txgrace ViewGate_Bug_sparegrace
     ViewGate_Known_maintprobe
     ViewGate_Live ViewGate_Live_sync ViewGate_Live_views ViewGate_LiveTx_sync ViewGate_LiveTx_two
     ViewGate_LiveAll ViewGate_LiveAll_views ViewGate_LiveAll_writer
     ViewGate_Bug_idletick_live ViewGate_Bug_writerturn_live
     ViewGate_Bug_waiter_live ViewGate_Bug_waiter_two_live
     ViewGate_Bug_txgrace_live ViewGate_Bug_sparegrace_live ViewGate_Bug_emptygrace_live
     ViewGate_Bug_syncrot_live ViewGate_Bug_synclater_live ViewGate_Bug_maintnoturn_live
     ViewGate_Known_txexclusive ViewGate_Known_storm_live ViewGate_Known_tickstorm_live
     TxRange TxRange_three TxRange_old_nofrozen
     TxRange_Bug_old TxRange_Bug_shadow TxRange_Bug_shadow_view
     TxRange_Bug_frozenall TxRange_Bug_frozenall_view TxRange_Bug_noscan
     RollbackRead_small RollbackRead
     RollbackRead_Bug_noflag RollbackRead_Bug_raisefirst
     RollbackRead_Bug_epoch0 RollbackRead_Bug_epoch0_read
     KsLookup KsLookup_Bug_dirfirst KsLookup_Bug_headfirst
     VacuumCrash VacuumCrash_Bug_norensync VacuumCrash_Bug_renamefirst
     VacuumCrash_Bug_slotzero VacuumCrash_Bug_discard"
for c in ${@:-$all}; do
  case $c in
    ViewGate_Live*|ViewGate_*_live|ViewGate_Known_txexclusive) run ViewGate $c -lncheck final ;;
    ViewGate*) run MCViewGate $c ;;
    TxRange*) run MCTxRange $c ;;
    RollbackRead*) run MCRollbackRead $c ;;
    KsLookup*) run KsLookup $c ;;
    VacuumCrash*) run VacuumCrash $c ;;
  esac
done
exit $bad
