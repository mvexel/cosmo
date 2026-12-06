#!/bin/bash
P=$HOME/cosmo-perf; R=$P/results/round9.jsonl
while pgrep -f "run_round8.sh" > /dev/null; do sleep 10; done
cp -r $P/cand16/target $P/cand17/target; (cd $P/cand17 && cargo build --release > $P/results/build-cand17.log 2>&1) || exit 1
cp -r $P/cand17/target $P/cand18/target; (cd $P/cand18 && cargo build --release > $P/results/build-cand18.log 2>&1) || exit 1
cd $P
b() { python3 $P/bench.py --results $R "$@"; sleep 20; }
FIN=$P/cand16/target/release/cosmo; SORT=$P/cand17/target/release/cosmo; TWO=$P/cand18/target/release/cosmo
b --binary $FIN --label q-warmup --regions us --workloads roads --jobs 8 --timeout 1800
for rep in 1 2; do
  for w in roads buildings areas; do
    b --binary $FIN --label q-base-r$rep --regions us --workloads $w --jobs 8 --timeout 1800
    b --binary $SORT --label q-sorted-r$rep --regions us --workloads $w --jobs 8 --timeout 1800
    b --binary $TWO --label q-twopass-r$rep --regions us --workloads $w --jobs 8 --timeout 1800
  done
done
echo done-9
