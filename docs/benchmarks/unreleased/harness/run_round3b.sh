#!/bin/bash
# Round 3b: anon bound via RLIMIT_DATA, cold floor for MemoryMax, state-sized caps.
set -u
P=$HOME/cosmo-perf
C=$P/cand3/target/release/cosmo
R=$P/results/round3b.jsonl
D=$HOME/cosmo-stress/data
cd $P
bench() { python3 $P/bench.py --results $R --binary $C "$@"; }
stamp() { echo "== $(date -Is) $*"; }

stamp "1: RLIMIT_DATA as anon bound, US areas, FOR cache, 4 threads, MemoryMax 24G"
bench --label b --cache --layout for --regions us --workloads areas --jobs 4 --prewarm --timeout 1800
bench --label b --cache --layout for --regions us --workloads areas --jobs 4 --prewarm --timeout 1800 --prlimit-data 4294967296
bench --label b --cache --layout for --regions us --workloads areas --jobs 4 --prewarm --timeout 1800 --prlimit-data 1073741824
bench --label b --cache --layout for --regions california --workloads areas --jobs 4 --prlimit-data 268435456 --timeout 600

stamp "2: cold floor, US roads and areas, FOR cache, 4 threads"
for mem in 24G 16G 12G; do
  bench --label b --cache --layout for --regions us --workloads roads areas --jobs 4 --memory-max $mem --cold --timeout 900
done

stamp "3: state-sized, cold, FOR cache, 4 threads"
for region in utah rhode-island; do
  out=$P/caches/$region.for.nodecache
  [ -f $out ] || $C index-nodes --input $D/states/$region-261130.osm.pbf --output $out --layout compressed --jobs 8 >/dev/null 2>&1
  ls -l $out $D/states/$region-261130.osm.pbf | awk '{print $5, $9}'
done
ls -l $P/caches/california.for.nodecache $D/states/california-261130.osm.pbf | awk '{print $5, $9}'
for mem in 6G 4G 2G; do
  bench --label b --cache --layout for --regions california --workloads roads areas --jobs 4 --memory-max $mem --cold --timeout 600
done
for mem in 2G 1G; do
  bench --label b --cache --layout for --regions utah --workloads roads areas --jobs 4 --memory-max $mem --cold --timeout 300
done
stamp "round3b done"
