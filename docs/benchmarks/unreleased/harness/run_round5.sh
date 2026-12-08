#!/bin/bash
P=$HOME/cosmo-perf; R=$P/results/round5.jsonl
cp -r $P/cand11/target $P/cand12/target
(cd $P/cand12 && cargo build --release > $P/results/build-cand12.log 2>&1) || exit 1
cd $P
b() { python3 $P/bench.py --results $R "$@"; }
BASE=$P/cand11/target/release/cosmo; NEW=$P/cand12/target/release/cosmo
b --binary $BASE --label k-warmup --regions us --workloads roads --jobs 8 --timeout 1800
for rep in 1 2; do
  for w in roads buildings areas; do
    b --binary $BASE --label k-base-r$rep --regions us --workloads $w --jobs 8 --timeout 1800
    b --binary $NEW --label k-rg-r$rep --regions us --workloads $w --jobs 8 --timeout 1800
  done
done
for w in roads buildings areas; do
  b --binary $BASE --label k-base --regions us --workloads $w --jobs 4 --memory-max 16G --prlimit-data 4294967296 --timeout 1800
  b --binary $NEW --label k-rg --regions us --workloads $w --jobs 4 --memory-max 16G --prlimit-data 4294967296 --timeout 1800
done
b --binary $BASE --label k-base --regions california utah --workloads roads buildings areas --jobs 8 --timeout 600
b --binary $NEW --label k-rg --regions california utah --workloads roads buildings areas --jobs 8 --timeout 600
echo done-5
