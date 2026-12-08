#!/bin/bash
# Round 1 on the benchmark host: integration build (perf/engine-speedups @ 8972100) versus the f5b90bd baseline numbers
# recorded in ~/cosmo-stress/logs/phase2.jsonl. Sequential; resumable (bench.py skips keys already recorded).
set -u
P=$HOME/cosmo-perf
C=$P/candidate/target/release/cosmo
B=$HOME/cosmo-stress/cosmo/target/release/cosmo
R=$P/results/round1.jsonl
D=$HOME/cosmo-stress/data
mkdir -p $P/results $P/caches
cd $P
bench() { python3 $P/bench.py --results $R "$@"; }
stamp() { echo "== $(date -Is) $*"; }

stamp "A: candidate, no cache"
bench --binary $C --label cand --regions rhode-island utah colorado california --workloads trees roads buildings areas
bench --binary $C --label cand --regions colorado --workloads buildings --jobs 2 4
bench --binary $C --label cand --regions us --workloads roads buildings areas trees

stamp "B: build caches"
for region in utah california us; do
  case $region in us) f=$D/us-261130.osm.pbf;; *) f=$D/states/$region-261130.osm.pbf;; esac
  out=$P/caches/$region.sparse.nodecache
  if [ ! -f $out ]; then
    /usr/bin/time -v -o $P/results/build-$region.time $C --json-events index-nodes --input $f --output $out --jobs 8 2> $P/results/build-$region.events
    tail -1 $P/results/build-$region.events
    grep -E "Elapsed|Maximum resident" $P/results/build-$region.time
    ls -l $out
  fi
  /usr/bin/time -f "verify $region %es" $C --json-events index-nodes --input $f --verify $out 2>&1 | tail -2
done

stamp "C: candidate with cache, warm then cold"
bench --binary $C --label cand-cache --cache --regions utah california us --workloads roads buildings areas
bench --binary $C --label cand-cache --cache --cold --regions california us --workloads roads buildings areas
bench --binary $C --label cand-cache --cache --regions california --workloads buildings --jobs 2 4
bench --binary $C --label cand-cache --cache --regions us --workloads buildings --jobs 2 4

stamp "D: concurrent US jobs sharing one cache, capped"
for mem in 16G 8G; do
  for n in 2 4; do
    bench --binary $C --label cand-cache --cache --regions us --workloads roads --concurrent $n --memory-max $mem
  done
done

stamp "E: read-only cache dir + empty TMPDIR check"
chmod 0444 $P/caches/utah.sparse.nodecache
mkdir -p $P/work/ro && rm -rf $P/work/ro/* && mkdir -p $P/work/ro/tmp
TMPDIR=$P/work/ro/tmp $C --json-events convert --input $D/states/utah-261130.osm.pbf --filters $HOME/cosmo-stress/workloads/roads.yaml --output $P/work/ro/out.parquet --format parquet --node-cache-file $P/caches/utah.sparse.nodecache 2>&1 | tail -1 | cut -c1-200
echo "TMPDIR entries: $(ls -A $P/work/ro/tmp | wc -l)"

stamp "F: equality spot check vs baseline (geojsonl, sorted hash)"
for w in roads areas; do
  for bin in base cand candcache; do
    case $bin in base) X=$B; extra=;; cand) X=$C; extra=;; candcache) X=$C; extra="--node-cache-file $P/caches/california.sparse.nodecache";; esac
    rm -rf $P/work/eq && mkdir -p $P/work/eq/tmp
    TMPDIR=$P/work/eq/tmp $X convert --input $D/states/california-261130.osm.pbf --filters $HOME/cosmo-stress/workloads/$w.yaml --output $P/work/eq/out.geojsonl --format geojsonl --jobs 8 $extra >/dev/null 2>&1
    echo "eq california $w $bin exit=$? lines=$(wc -l < $P/work/eq/out.geojsonl) sha=$(LC_ALL=C sort -S 8G $P/work/eq/out.geojsonl | sha256sum | cut -c1-16)"
  done
done
rm -rf $P/work/eq
stamp "round1 done"
