#!/bin/bash
P=$HOME/cosmo-perf; R=$P/results/round4e.jsonl
while pgrep -f "run_round4.sh|run_round4b.sh|run_round4c.sh|run_round4d.sh" > /dev/null; do sleep 10; done
cp -r $P/cand10/target $P/cand11/target
(cd $P/cand11 && cargo build --release > $P/results/build-cand11.log 2>&1) || exit 1
cd $P
b() { python3 $P/bench.py --results $R "$@"; }
BASE=$P/cand8/target/release/cosmo; NEW=$P/cand11/target/release/cosmo
for rep in 1 2; do
  b --binary $BASE --label j-base-r$rep --regions us --workloads areas --jobs 8 --timeout 1800
  b --binary $NEW --label j-new-r$rep --regions us --workloads areas --jobs 8 --timeout 1800
done
b --binary $BASE --label j-base --regions us --workloads areas --jobs 4 --memory-max 16G --prlimit-data 4294967296 --timeout 1800
b --binary $NEW --label j-new --regions us --workloads areas --jobs 4 --memory-max 16G --prlimit-data 4294967296 --timeout 1800
for w in roads buildings; do
  b --binary $BASE --label j-base --regions us --workloads $w --jobs 8 --timeout 1800
  b --binary $NEW --label j-new --regions us --workloads $w --jobs 8 --timeout 1800
done
b --binary $BASE --label j-base --regions california --workloads areas --jobs 8 --timeout 600
b --binary $NEW --label j-new --regions california --workloads areas --jobs 8 --timeout 600
echo done-4e
