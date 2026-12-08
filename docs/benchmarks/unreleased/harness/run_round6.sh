#!/bin/bash
P=$HOME/cosmo-perf; R=$P/results/round6.jsonl
cp -r $P/cand12/target $P/cand13/target; (cd $P/cand13 && cargo build --release > $P/results/build-cand13.log 2>&1) || exit 1
cp -r $P/cand13/target $P/cand14/target; (cd $P/cand14 && cargo build --release > $P/results/build-cand14.log 2>&1) || exit 1
cd $P
b() { python3 $P/bench.py --results $R "$@"; sleep 20; }
OLD=$P/cand11/target/release/cosmo; TIP=$P/cand13/target/release/cosmo; MI=$P/cand14/target/release/cosmo
b --binary $TIP --label m-warmup --regions us --workloads roads --jobs 8 --timeout 1800
# allocator on the final tip, CPU seconds recorded
for rep in 1 2; do
  for w in roads buildings areas; do
    b --binary $TIP --label m-tip-r$rep --regions us --workloads $w --jobs 8 --timeout 1800
    b --binary $MI --label m-mi-r$rep --regions us --workloads $w --jobs 8 --timeout 1800
  done
done
# scaling with thread count: old tip (single writer) vs final tip
for j in 1 2 4 8; do
  b --binary $OLD --label m-old --regions us --workloads buildings --jobs $j --timeout 3600
  b --binary $TIP --label m-tip --regions us --workloads buildings --jobs $j --timeout 3600
done
for j in 2 4; do
  b --binary $TIP --label m-tip --regions us --workloads areas --jobs $j --timeout 3600
  b --binary $MI --label m-mi --regions us --workloads areas --jobs $j --timeout 3600
done
for w in roads buildings areas; do
  b --binary $TIP --label m-tip --regions us --workloads $w --jobs 4 --memory-max 16G --prlimit-data 4294967296 --timeout 1800
  b --binary $MI --label m-mi --regions us --workloads $w --jobs 4 --memory-max 16G --prlimit-data 4294967296 --timeout 1800
done
echo done-6
