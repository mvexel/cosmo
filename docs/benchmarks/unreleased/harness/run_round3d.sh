#!/bin/bash
# Round 3d: build c9207a2 (ordered output, node-block skipping, sampled auto rule).
set -u
P=$HOME/cosmo-perf
C=$P/cand5/target/release/cosmo
R=$P/results/round3d.jsonl
stamp() { echo "== $(date -Is) $*"; }
while pgrep -f run_round3c.sh > /dev/null; do sleep 20; done
cd $P/cand5 && cargo build --release > $P/results/build-cand5.log 2>&1 || exit 1
cd $P
bench() { python3 $P/bench.py --results $R --binary $C "$@"; }
export COSMO_SELECTIVE=off
stamp "A: cache-less compact, 4 threads, 16G, cold: single jobs"
bench --label d-compact --extra "--node-cache-mode compact" --regions us --workloads roads buildings areas --jobs 4 --memory-max 16G --cold --timeout 1800
stamp "B: persisted FOR cache, 4 threads, 16G, cold: single jobs"
bench --label d-forcache --cache --layout for --regions us --workloads roads buildings areas --jobs 4 --memory-max 16G --cold --timeout 1800
stamp "C: cache-less compact, 4 threads per job, 16G each, cold: 2 concurrent"
bench --label d-compact-x2 --extra "--node-cache-mode compact" --regions us --workloads buildings areas --jobs 4 --memory-max 16G --cold --concurrent 2 --timeout 2400
stamp "D: persisted FOR cache, 2 concurrent, same settings"
bench --label d-forcache-x2 --cache --layout for --regions us --workloads buildings --jobs 4 --memory-max 16G --cold --concurrent 2 --timeout 2400
stamp "E: cache-less compact, 4 concurrent (exceeds this host's RAM: 4 x 9.1 GB of scratch on 30 GB)"
bench --label d-compact-x4 --extra "--node-cache-mode compact" --regions us --workloads buildings --jobs 4 --memory-max 16G --cold --concurrent 4 --timeout 1500
unset COSMO_SELECTIVE
stamp "F: default (auto) strategy under RLIMIT_DATA 4G, cache-less compact, 4 threads, 16G"
bench --label d-auto-data4G --extra "--node-cache-mode compact" --regions us --workloads roads buildings areas --jobs 4 --memory-max 16G --prlimit-data 4294967296 --timeout 1800
stamp "G: default (auto) vs off on the newest build, 8 threads, utah and california"
bench --label d-auto --regions utah california --workloads trees roads buildings areas --jobs 8 --timeout 600
COSMO_SELECTIVE=off bench --label d-off --regions utah california --workloads trees roads buildings areas --jobs 8 --timeout 600
stamp "round3d done"
