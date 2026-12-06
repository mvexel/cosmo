#!/bin/bash
# Round 2 on the benchmark host: integration build dcb0ef9 (section skip, dense rewrite, compressed layout, prefilter).
set -u
P=$HOME/cosmo-perf
C=$P/cand2/target/release/cosmo
R=$P/results/round2.jsonl
D=$HOME/cosmo-stress/data
cd $P
bench() { python3 $P/bench.py --results $R --binary $C "$@"; }
stamp() { echo "== $(date -Is) $*"; }

stamp "A: single jobs, no cache"
bench --label c2 --regions utah california --workloads trees roads buildings areas
bench --label c2 --regions us --workloads trees roads
bench --label c2 --regions us --workloads trees

stamp "B: single jobs, sparse cache"
bench --label c2-cache --cache --regions california us --workloads roads buildings areas

stamp "C: build FOR caches"
for region in california us; do
  case $region in us) f=$D/us-261130.osm.pbf;; *) f=$D/states/$region-261130.osm.pbf;; esac
  out=$P/caches/$region.for.nodecache
  if [ ! -f $out ]; then
    /usr/bin/time -v -o $P/results/build-for-$region.time $C --json-events index-nodes --input $f --output $out --layout compressed --jobs 8 2> $P/results/build-for-$region.events
    tail -1 $P/results/build-for-$region.events | cut -c1-400
    grep -E "Elapsed|Maximum resident" $P/results/build-for-$region.time
    ls -l $out
  fi
done

stamp "D: single jobs, FOR cache"
bench --label c2-cache --cache --layout for --regions california us --workloads roads buildings areas

stamp "E: concurrent buildings/areas, sparse then FOR, 8 threads"
for layout in sparse for; do
  for n in 2 4; do
    bench --label c2-cache --cache --layout $layout --regions us --workloads buildings areas --concurrent $n --memory-max 8G
  done
done

stamp "F: 4 threads per job, 1/2/4 concurrent, sparse then FOR"
for layout in sparse for; do
  for n in 1 2 4; do
    bench --label c2-cache --cache --layout $layout --regions us --workloads roads buildings --jobs 4 --concurrent $n --memory-max 8G
  done
done

stamp "G: equality spot check FOR vs sparse (geojsonl, sorted hash)"
for l in sparse for; do
  rm -rf $P/work/eq && mkdir -p $P/work/eq/tmp
  TMPDIR=$P/work/eq/tmp $C convert --input $D/states/california-261130.osm.pbf --filters $HOME/cosmo-stress/workloads/areas.yaml --output $P/work/eq/out.geojsonl --format geojsonl --jobs 8 --node-cache-file $P/caches/california.$l.nodecache >/dev/null 2>&1
  echo "eq california areas $l exit=$? lines=$(wc -l < $P/work/eq/out.geojsonl) sha=$(LC_ALL=C sort -S 8G $P/work/eq/out.geojsonl | sha256sum | cut -c1-16)"
done
rm -rf $P/work/eq
stamp "round2 done"
