#!/usr/bin/env bash
# Read and write benchmarks against osmium and the osmpbf crate.
#
#   bench-read-write.sh <mosaic binary> <input.osm.pbf> <file.mosaic> <work dir> [rounds] [pause s]
#
# Every command runs once per round, in a new random order each round, after
# a pause. Results: <work dir>/read.tsv and <work dir>/write.tsv with columns
# round, name, wall s, user s, system s, peak RSS KiB, exit status.
#
# Reads are from the page cache: each input is read once before the rounds.
# Writes end with a sync on both sides (mosaic's commit, osmium --fsync).
set -euo pipefail
bin=$1; pbf=$2; mosaic=$3; work=$4; rounds=${5:-3}; pause=${6:-20}
here=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$work"
rm -f "$work/read.tsv" "$work/write.tsv"
cat "$pbf" "$mosaic" > /dev/null

bash "$here/bench.sh" "$work/read.tsv" "$rounds" "$pause" \
  "mosaic-all=$bin scan $mosaic" \
  "mosaic-geometry=$bin scan $mosaic --what geometry" \
  "osmpbf=$bin scan-pbf $pbf" \
  "osmium-fileinfo=osmium fileinfo -e --no-progress $pbf"

bash "$here/bench.sh" "$work/write.tsv" "$rounds" "$pause" \
  "mosaic-build=$bin build $pbf $work/bench.mosaic --tmp $work" \
  "osmium-altw-all-nodes=osmium add-locations-to-ways --keep-untagged-nodes --fsync --no-progress --overwrite -o $work/altw-all.osm.pbf $pbf" \
  "osmium-altw=osmium add-locations-to-ways --fsync --no-progress --overwrite -o $work/altw.osm.pbf $pbf"

ls -l "$work"/bench.mosaic "$work"/altw-all.osm.pbf "$work"/altw.osm.pbf
echo "== read"; cat "$work/read.tsv"
# mosaic maps its file, so the file's pages are in its peak RSS above; the
# last round's own memory, for comparison with the PBF readers:
grep -H "memory of the reader" "$work"/read.tsv.mosaic-*.log || true
echo "== write"; cat "$work/write.tsv"
