#!/usr/bin/env bash
# Compare `mosaic extract` with `osmium extract -s complete_ways` on the same
# data for several boxes.
#   extract-test.sh <mosaic binary> <file.mosaic> <source.osm.pbf> <out dir>
set -euo pipefail
M=$1; FILE=$2; PBF=$3; OUT=$4
mkdir -p "$OUT"
run() {
  local name=$1 bbox=$2
  echo "== $name  bbox $bbox"
  /usr/bin/time -f "mosaic: %e s wall, %U+%S s cpu, %M KiB RSS" \
    "$M" extract "$FILE" "$OUT/$name-mosaic.pbf" --bbox="$bbox" | grep -E "read |extract:|wrote"
  /usr/bin/time -f "osmium: %e s wall, %U+%S s cpu, %M KiB RSS" \
    osmium extract -b "$bbox" -s complete_ways --overwrite -o "$OUT/$name-osmium.pbf" "$PBF" 2>&1 | grep -v "^\[" || true
  if osmium diff -q "$OUT/$name-osmium.pbf" "$OUT/$name-mosaic.pbf"; then
    echo "osmium diff: identical"
  else
    echo "osmium diff: DIFFERENT"
    "$M" pbf-diff "$OUT/$name-osmium.pbf" "$OUT/$name-mosaic.pbf" --show 10 || true
  fi
}
run city    -122.52,37.70,-122.35,37.83
run county  -118.95,33.70,-117.65,34.82
run region  -124.50,37.00,-119.00,42.00
