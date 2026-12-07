#!/usr/bin/env bash
# Apply a week of planet diffs to a regional Mosaic file and compare the
# result with `osmium apply-changes` on the source PBF.
#
#   week-test.sh <mosaic binary> <base.mosaic> <base.osm.pbf> <region.poly> \
#                <hourly diff dir> <minutely diff dir> <work dir>
#
# Each planet diff is cut down to the region (regional-apply writes the
# regional diff) and applied as one commit. osmium is then given the same
# regional diffs. Hourly diffs are applied 24 to a process, so every day
# the file is closed and opened again.
set -euo pipefail
M=$1; BASE=$2; PBF=$3; POLY=$4; HOURS=$5; MINUTES=$6; W=$7
TIME=${GNU_TIME:-/usr/bin/time}
mkdir -p "$W"
F="$W/week.mosaic"
if [ ! -f "$W/applied.done" ]; then
  cp "$BASE" "$F"
  rm -rf "$W/regional" "$W"/apply-*.tsv
  ls "$HOURS"/*.osc.gz | xargs -n 24 "$M" regional-apply "$F" \
      --region-poly "$POLY" --out-dir "$W/regional/hour" --stats "$W/apply-hour.tsv"
  ls -la "$F" | awk '{print "after hourly diffs: " $5 " bytes"}'
  ls "$MINUTES"/*.osc.gz | xargs -n 360 "$M" regional-apply "$F" \
      --region-poly "$POLY" --out-dir "$W/regional/minute" --stats "$W/apply-minute.tsv"
  ls -la "$F" | awk '{print "after minutely diffs: " $5 " bytes"}'
  touch "$W/applied.done"
fi
echo "== verify"
"$M" verify "$F"
echo "== reference: osmium apply-changes"
if [ ! -f "$W/reference.osm.pbf" ]; then
  "$TIME" -f "osmium apply-changes: %e s wall, %U+%S s cpu, %M KiB RSS" \
    osmium apply-changes "$PBF" "$W"/regional/hour/*.osc.gz "$W"/regional/minute/*.osc.gz \
      -o "$W/reference.osm.pbf.tmp" -f pbf --overwrite
  mv "$W/reference.osm.pbf.tmp" "$W/reference.osm.pbf"
fi
ls -la "$W/reference.osm.pbf" "$F" | awk '{print $5, $9}'
echo "== compare elements (digest)"
"$M" check "$F" "$W/reference.osm.pbf"
echo "== compare elements (export, osmium diff)"
"$M" export "$F" "$W/export.osm.pbf" | tail -2
if osmium diff -q "$W/reference.osm.pbf" "$W/export.osm.pbf"; then
  echo "osmium diff: identical"
else
  echo "osmium diff: DIFFERENT"
  exit 1
fi
