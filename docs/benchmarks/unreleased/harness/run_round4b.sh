#!/bin/bash
P=$HOME/cosmo-perf; C=$P/cand8/target/release/cosmo; R=$P/results/round4b.jsonl
while pgrep -f run_round4.sh > /dev/null; do sleep 10; done
cp -r $P/cand7/target $P/cand8/target
cd $P/cand8 && cargo build --release > $P/results/build-cand8.log 2>&1 || exit 1
cd $P
b() { python3 $P/bench.py --results $R "$@"; }
# A/B on the same warm state, interleaved: ee25edb (cand7) vs 4de074f (cand8, hinted node lookups)
for rep in 1 2; do
  for w in roads buildings areas; do
    b --binary $P/cand7/target/release/cosmo --label g-base-r$rep --regions us --workloads $w --jobs 8 --timeout 1800
    b --binary $C --label g-hint-r$rep --regions us --workloads $w --jobs 8 --timeout 1800
  done
done
echo done-4b
