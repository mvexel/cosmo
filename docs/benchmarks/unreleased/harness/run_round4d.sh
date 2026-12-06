#!/bin/bash
P=$HOME/cosmo-perf; R=$P/results/round4d.jsonl
while pgrep -f "run_round4.sh|run_round4b.sh|run_round4c.sh" > /dev/null; do sleep 10; done
cp -r $P/cand8/target $P/cand10/target
(cd $P/cand10 && cargo build --release > $P/results/build-cand10.log 2>&1) || exit 1
cd $P
b() { python3 $P/bench.py --results $R "$@"; }
BASE=$P/cand8/target/release/cosmo; NEW=$P/cand10/target/release/cosmo
for rep in 1 2; do
  b --binary $BASE --label i-base-r$rep --regions us --workloads areas --jobs 8 --timeout 1800
  b --binary $NEW --label i-parts-r$rep --regions us --workloads areas --jobs 8 --timeout 1800
done
b --binary $BASE --label i-base --regions us --workloads areas --jobs 4 --memory-max 16G --prlimit-data 4294967296 --timeout 1800
b --binary $NEW --label i-parts --regions us --workloads areas --jobs 4 --memory-max 16G --prlimit-data 4294967296 --timeout 1800
b --binary $NEW --label i-parts --regions us --workloads roads buildings --jobs 8 --timeout 1800
b --binary $BASE --label i-base --regions california --workloads areas --jobs 8 --timeout 600
b --binary $NEW --label i-parts --regions california --workloads areas --jobs 8 --timeout 600
echo done-4d
