#!/bin/bash
P=$HOME/cosmo-perf; R=$P/results/round8.jsonl
while pgrep -f "run_round7.sh" > /dev/null; do sleep 10; done
cp -r $P/cand15/target $P/cand16/target; (cd $P/cand16 && cargo build --release > $P/results/build-cand16.log 2>&1) || exit 1
cd $P
b() { python3 $P/bench.py --results $R "$@"; sleep 20; }
PREV=$P/cand13/target/release/cosmo; FIN=$P/cand16/target/release/cosmo
b --binary $FIN --label p-warmup --regions us --workloads roads --jobs 8 --timeout 1800
for rep in 1 2; do
  for w in buildings roads areas; do
    b --binary $PREV --label p-prev-r$rep --regions us --workloads $w --jobs 8 --timeout 1800
    b --binary $FIN --label p-fin1m-r$rep --regions us --workloads $w --jobs 8 --timeout 1800 --extra="--parquet-row-group-rows=1048576"
    b --binary $FIN --label p-fin-r$rep --regions us --workloads $w --jobs 8 --timeout 1800
  done
done
for j in 1 2 4; do
  b --binary $FIN --label p-fin --regions us --workloads buildings --jobs $j --timeout 3600
done
for w in roads buildings areas; do
  b --binary $FIN --label p-fin --regions us --workloads $w --jobs 4 --memory-max 16G --prlimit-data 4294967296 --timeout 1800
done
b --binary $FIN --label p-fin --regions us --workloads trees --jobs 8 --timeout 1800
for rep in 1 2; do
  b --binary $PREV --label p-prev-r$rep --regions california utah --workloads roads buildings areas --jobs 8 --timeout 600
  b --binary $FIN --label p-fin-r$rep --regions california utah --workloads roads buildings areas --jobs 8 --timeout 600
done
echo done-8
