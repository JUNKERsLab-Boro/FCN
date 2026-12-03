#!/bin/sh
# Reproducible FCN vs raw benchmark (loopback, simulated data).
# Usage: scripts/bench.sh [runs]   (default 3). Raw outputs go to bench-results/.
set -e
RUNS=${1:-3}
cd "$(dirname "$0")/.."
go build -o bin/fcnctl ./cmd/fcnctl
OUT=bench-results
run() { name=$1; shift
  i=1
  while [ "$i" -le "$RUNS" ]; do
    ./bin/fcnctl bench -mode both "$@" > "$OUT/$name.run$i.txt"
    i=$((i+1))
  done
}
run repeat_identical -size 1048576 -repeat 20
run unique_random   -size 20971520 -repeat 1
run partial_change  -size 1048576 -repeat 20 -mutate 65536
echo "done: $OUT/"
