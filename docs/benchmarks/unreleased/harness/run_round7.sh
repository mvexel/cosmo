#!/bin/bash
P=$HOME/cosmo-perf; R=$P/results/round7.jsonl
while pgrep -f "run_round6.sh" > /dev/null; do sleep 10; done
cp -r $P/cand13/target $P/cand15/target; (cd $P/cand15 && cargo build --release > $P/results/build-cand15.log 2>&1) || exit 1
cd $P
b() { python3 $P/bench.py --results $R "$@"; sleep 20; }
RG=$P/cand15/target/release/cosmo
b --binary $RG --label n-warmup --regions us --workloads roads --jobs 8 --timeout 1800
for n in 1048576 131072 65536; do
  for w in buildings areas roads; do
    b --binary $RG --label n-rg$n --regions us --workloads $w --jobs 8 --timeout 1800 --extra="--parquet-row-group-rows=$n"
  done
done
for n in 1048576 131072; do
  b --binary $RG --label n-rg$n --regions us --workloads areas --jobs 4 --memory-max 16G --prlimit-data 4294967296 --timeout 1800 --extra="--parquet-row-group-rows=$n"
done
echo done-7
