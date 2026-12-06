#!/bin/bash
# Round 3c on the benchmark host: needed-nodes strategy on vs off (no cache), build cand4 (9bf682f: adds worker-side serialization, blob-level decode, deadlock fix).
set -u
P=$HOME/cosmo-perf
C=$P/cand4/target/release/cosmo
R=$P/results/round3c.jsonl
cd $P/cand4 && cargo build --release > $P/results/build-cand4.log 2>&1 || exit 1
cd $P
echo "== out-of-memory record check under RLIMIT_DATA (9bf682f)"
ST=$HOME/cosmo-stress
for lim in 268435456; do
  O=$(mktemp -d $P/work/oomXXXX)
  prlimit --data=$lim $C --json-events convert --input $ST/data/states/california-261130.osm.pbf --filters $ST/workloads/areas.yaml --output $O/out.parquet --format parquet --manifest $O/manifest.json --jobs 4 --node-cache-file $P/caches/california.for.nodecache 2> $P/results/oom-check.stderr; echo "exit=$?" > $P/results/oom-check.exit
  tail -c 600 $P/results/oom-check.stderr > $P/results/oom-check.tail; ls $O >> $P/results/oom-check.exit; rm -rf $O
done
stamp() { echo "== $(date -Is) $*"; }
for mode in off on; do
  stamp "selective $mode"
  for j in 8 4; do
    COSMO_SELECTIVE=$mode python3 $P/bench.py --results $R --binary $C --label sel-$mode --regions utah california --workloads trees roads buildings areas --jobs $j --timeout 600
  done
  COSMO_SELECTIVE=$mode python3 $P/bench.py --results $R --binary $C --label sel-$mode --regions us --workloads roads buildings --jobs 8 --timeout 1800
done
stamp "in-run cache: sparse vs compact, strategy off, 8 threads, 24G"
for mode in sparse compact; do
  COSMO_SELECTIVE=off python3 $P/bench.py --results $R --binary $C --label inrun-$mode --extra "--node-cache-mode $mode" --regions california us --workloads roads buildings areas --jobs 8 --timeout 1800
done
stamp "in-run cache under caps: US roads, 4 threads, strategy off"
for mem in 16G 12G; do
  for mode in compact sparse; do
    COSMO_SELECTIVE=off python3 $P/bench.py --results $R --binary $C --label inrun-$mode --extra "--node-cache-mode $mode" --regions us --workloads roads --jobs 4 --memory-max $mem --timeout 900
  done
done
stamp "parquet compression, FOR cache, 4 and 8 threads"
for codec in none snappy zstd:1 zstd:3; do
  for j in 4 8; do
    python3 $P/bench.py --results $R --binary $C --label pq-$codec --extra "--parquet-compression $codec" --cache --layout for --regions california us --workloads buildings --jobs $j --timeout 1800
  done
done
stamp "round3c done"
