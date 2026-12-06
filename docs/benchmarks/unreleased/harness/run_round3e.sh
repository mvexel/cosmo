#!/bin/bash
P=$HOME/cosmo-perf; C=$P/cand6/target/release/cosmo; R=$P/results/round3e.jsonl
cd $P/cand6 && cargo build --release > $P/results/build-cand6.log 2>&1 || exit 1
cd $P
b() { python3 $P/bench.py --results $R --binary $C "$@"; }
b --label e-default --regions us --workloads roads buildings areas --jobs 8 --timeout 1800
b --label e-default --regions us --workloads roads buildings --jobs 4 --memory-max 16G --cold --timeout 1800
b --label e-default --regions california --workloads roads buildings areas --jobs 8 --timeout 600
COSMO_SELECTIVE=off b --label e-off --regions california --workloads roads buildings areas --jobs 8 --timeout 600
b --label e-default2 --regions california --workloads roads buildings areas --jobs 8 --timeout 600
b --label e-compact --extra "--node-cache-mode compact" --regions california --workloads roads buildings areas --jobs 8 --timeout 600
b --label e-sparse --extra "--node-cache-mode sparse" --regions california --workloads roads buildings areas --jobs 8 --timeout 600
b --label e-compact2 --extra "--node-cache-mode compact" --regions california --workloads roads buildings areas --jobs 8 --timeout 600
b --label e-default --regions utah --workloads trees roads buildings areas --jobs 8 --timeout 600
echo done-3e
