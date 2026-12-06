#!/bin/bash
P=$HOME/cosmo-perf; R=$P/results/round4c.jsonl
while pgrep -f "run_round4.sh|run_round4b.sh" > /dev/null; do sleep 10; done
(cd $P/cand9 && cargo build --release > $P/results/build-cand9.log 2>&1) || exit 1
(cd $P/cand9l && CARGO_PROFILE_RELEASE_LTO=fat CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 cargo build --release > $P/results/build-cand9l.log 2>&1) || exit 1
cd $P
b() { python3 $P/bench.py --results $R "$@"; }
BASE=$P/cand8/target/release/cosmo; MI=$P/cand9/target/release/cosmo; MIL=$P/cand9l/target/release/cosmo
# allocator / LTO trial on 4de074f: interleaved, 8 threads uncapped and 4 threads under the service limits
for rep in 1 2; do
  for w in roads buildings areas; do
    b --binary $BASE --label h-base-r$rep --regions us --workloads $w --jobs 8 --timeout 1800
    b --binary $MI --label h-mi-r$rep --regions us --workloads $w --jobs 8 --timeout 1800
    b --binary $MIL --label h-milto-r$rep --regions us --workloads $w --jobs 8 --timeout 1800
  done
done
for w in roads buildings areas; do
  b --binary $BASE --label h-base --regions us --workloads $w --jobs 4 --memory-max 16G --prlimit-data 4294967296 --timeout 1800
  b --binary $MI --label h-mi --regions us --workloads $w --jobs 4 --memory-max 16G --prlimit-data 4294967296 --timeout 1800
  b --binary $MIL --label h-milto --regions us --workloads $w --jobs 4 --memory-max 16G --prlimit-data 4294967296 --timeout 1800
done
for rep in 1 2; do
  b --binary $BASE --label h-base-r$rep --regions california utah --workloads roads buildings areas --jobs 8 --timeout 600
  b --binary $MI --label h-mi-r$rep --regions california utah --workloads roads buildings areas --jobs 8 --timeout 600
  b --binary $MIL --label h-milto-r$rep --regions california utah --workloads roads buildings areas --jobs 8 --timeout 600
done
echo done-4c
