#!/bin/bash
# Usage: ./check.sh Module config.cfg [extra TLC args]
# TLA2TOOLS may point at tla2tools.jar. TLC_META is where TLC keeps its
# state files (they can reach many GB); it defaults to a temp directory.
cd "$(dirname "$0")"
JAR=${TLA2TOOLS:-$HOME/.cache/specular-lite/tla2tools-1.8.0.jar}
mod=$1; cfg=$2; shift; shift
meta=${TLC_META:-${TMPDIR:-/tmp}/yogadb-tlc}/$(basename "$cfg" .cfg)
rm -rf "$meta"; mkdir -p "$meta"
java -XX:+UseParallelGC -Xmx${TLC_HEAP:-24g} -cp "$JAR" tlc2.TLC \
  -workers ${TLC_WORKERS:-auto} -metadir "$meta" -noGenerateSpecTE \
  -config "$cfg" "$@" "$mod.tla"
rc=$?
rm -rf "$meta"
exit $rc
