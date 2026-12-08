#!/bin/bash
P=$HOME/cosmo-perf; C=$P/cand7/target/release/cosmo; R=$P/results/round4.jsonl
cd $P/cand7 && cargo build --release > $P/results/build-cand7.log 2>&1 || exit 1
cd $P
b() { python3 $P/bench.py --results $R --binary $C "$@"; }
b --label f-default --regions us --workloads roads buildings areas trees --jobs 8 --timeout 1800
b --label f-default --regions us --workloads roads buildings areas --jobs 4 --memory-max 16G --cold --timeout 1800
b --label f-default --regions california --workloads roads buildings areas --jobs 8 --timeout 600
b --label f-default --regions utah --workloads trees roads buildings areas --jobs 8 --timeout 600
echo done-4
