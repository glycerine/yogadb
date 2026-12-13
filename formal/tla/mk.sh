mk () 
{ 
    cat > $1.cfg <<EOF
\* $2
CONSTANTS
  Writers = ${WR:-{w1, w2\}}
  Readers = ${RD:-{r1\}}
  Maints = ${MT:-{\}}
  Rot = Rot
  Flusher = Flusher
  None = None
  Keys = {k1, k2}
  Shards = {0, 1}
  MaxWrites = ${MW:-3}
  MaxRot = ${MR:-2}
  MaxFrozen = 2
  AllowBatch = TRUE
  Reserve = ${Reserve:-TRUE}
  CommitWait = ${CommitWait:-TRUE}
  AppendVersions = ${AppendVersions:-TRUE}
  SnapshotBeforeVersion = ${SnapshotBeforeVersion:-TRUE}
  RotVisBeforeSwap = ${RotVisBeforeSwap:-TRUE}
  UseGrace = ${UseGrace:-TRUE}
  RecheckEpoch = ${RecheckEpoch:-TRUE}
  CountBeforeExclCheck = ${CountBeforeExclCheck:-TRUE}
SPECIFICATION Spec
SYMMETRY Sym
CHECK_DEADLOCK FALSE
INVARIANTS
  TypeOK
  SnapshotReads
  ReadAfterReturn
  VisibleComplete
  PerKeyOrder
  InstallAfterGrace
  ReadersNeverWait
  GateOnlyForMaint
EOF

}
