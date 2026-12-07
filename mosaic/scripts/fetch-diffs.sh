#!/usr/bin/env bash
# Download OSM planet replication diffs.
#   fetch-diffs.sh state <hour|minute> <sequence>        print the state file
#   fetch-diffs.sh get   <hour|minute> <first> <last> <dir>
# Files are saved as <dir>/<sequence, 9 digits>.osc.gz.
set -euo pipefail
BASE=${MOSAIC_REPLICATION_URL:-https://planet.openstreetmap.org/replication}
path() { printf '%03d/%03d/%03d' $(( $1 / 1000000 )) $(( $1 / 1000 % 1000 )) $(( $1 % 1000 )); }
case "$1" in
  state)
    curl -fsSL "$BASE/$2/$(path "$3").state.txt"
    ;;
  get)
    kind=$2; first=$3; last=$4; dir=$5
    mkdir -p "$dir"
    # Not `seq`: BSD seq prints large numbers in exponent notation.
    for ((n = first; n <= last; n++)); do
      f=$(printf '%s/%09d.osc.gz' "$dir" "$n")
      [ -s "$f" ] || echo "$BASE/$kind/$(path "$n").osc.gz $f"
    done | xargs -P 6 -n 2 sh -c 'curl -fsSL --retry 5 -o "$1.part" "$0" && mv "$1.part" "$1"'
    ls "$dir" | wc -l
    ;;
  *) echo "usage: fetch-diffs.sh state|get ..." >&2; exit 2 ;;
esac
