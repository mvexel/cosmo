#!/bin/bash
# Round 3 on the benchmark host: integration build 03f35e0 (adds parallel sparse indexing, hot path, needed-nodes strategy, --verify --full).
set -u
P=$HOME/cosmo-perf
C=$P/cand3/target/release/cosmo
R=$P/results/round3.jsonl
D=$HOME/cosmo-stress/data
cd $P
bench() { python3 $P/bench.py --results $R --binary $C "$@"; }
stamp() { echo "== $(date -Is) $*"; }

stamp "A: single jobs, no cache, 8 threads"
bench --label c3 --regions utah california --workloads trees roads buildings areas
bench --label c3 --regions us --workloads trees roads buildings areas

stamp "B: full verification and rebuild with digest"
for l in for sparse; do
  /usr/bin/time -f "verify-full us $l %es %MkB" $C --json-events index-nodes --input $D/us-261130.osm.pbf --verify $P/caches/us.$l.nodecache --full --jobs 8 2>&1 | tail -2 | cut -c1-300
done
/usr/bin/time -f "build us for (with digest) %es %MkB" $C --json-events index-nodes --input $D/us-261130.osm.pbf --output $P/caches/us.for3.nodecache --layout compressed --jobs 8 2>&1 | tail -2 | cut -c1-400
cmp $P/caches/us.for.nodecache $P/caches/us.for3.nodecache && echo "FOR cache byte-identical to round 2 build"
rm -f $P/caches/us.for3.nodecache

stamp "C: single jobs with FOR cache, 8 threads, 24G"
bench --label c3-cache --cache --layout for --regions california us --workloads roads buildings areas

stamp "D: memory cap experiment, US roads, 4 threads, 8G cap, 15 min timeout: cold vs prewarmed"
bench --label c3-cache --cache --layout for --regions us --workloads roads --jobs 4 --memory-max 8G --cold --timeout 900
bench --label c3-cache --cache --layout for --regions us --workloads roads --jobs 4 --memory-max 8G --prewarm --timeout 900
bench --label c3-cache --cache --layout for --regions us --workloads roads --jobs 4 --memory-max 16G --cold --timeout 900
bench --label c3-cache --cache --layout sparse --regions us --workloads roads --jobs 4 --memory-max 8G --prewarm --timeout 900

stamp "E: 4 threads per job, 1/2/4 concurrent, FOR, prewarmed, 8G cap"
for n in 1 2 4; do
  bench --label c3-cache --cache --layout for --regions us --workloads buildings areas --jobs 4 --concurrent $n --memory-max 8G --prewarm --timeout 1800
done
bench --label c3-cache --cache --layout for --regions us --workloads roads --jobs 4 --concurrent 2 --memory-max 8G --prewarm --timeout 1800
bench --label c3-cache --cache --layout for --regions us --workloads roads --jobs 4 --concurrent 4 --memory-max 8G --prewarm --timeout 1800

stamp "F: no cache under an 8G cap (needed-nodes strategy or normal path), 4 threads"
bench --label c3 --regions california --workloads roads buildings --jobs 4 --memory-max 8G --timeout 900
bench --label c3 --regions us --workloads roads --jobs 4 --memory-max 8G --timeout 1800
stamp "round3 done"
