#!/bin/sh
# Full M7F4 matrix: 4 variants x 2 compression settings x 3 repetitions.
# Order rotates between repetitions to reduce drift. Logs to results/matrix.log.
cd "$(dirname "$0")/.."
LOG=results/matrix.log
run() { # mode chunking chunk threshold rep
  out="results/${1}-${2}-c${3}-t${4}-r${5}.json"
  echo "$(date +%H:%M:%S) start $out" >> "$LOG"
  node bench/run.mjs --mode "$1" --chunking "$2" --chunk "$3" --threshold "$4" --out "$out" >> results/run-stderr.log 2>&1
  echo "$(date +%H:%M:%S) exit $? $out" >> "$LOG"
}
for thr in 256 -1; do
  for rep in 1 2 3; do
    case $rep in
      1) order="raw:fixed:16384 fcn:fixed:16384 fcn:cdc:16384 fcn:cdc:2048" ;;
      2) order="fcn:cdc:2048 raw:fixed:16384 fcn:fixed:16384 fcn:cdc:16384" ;;
      3) order="fcn:cdc:16384 fcn:cdc:2048 raw:fixed:16384 fcn:fixed:16384" ;;
    esac
    for v in $order; do
      IFS=: read mode ck chunk <<EOV
$v
EOV
      run "$mode" "$ck" "$chunk" "$thr" "$rep"
    done
  done
done
echo "$(date +%H:%M:%S) MATRIX DONE" >> "$LOG"
