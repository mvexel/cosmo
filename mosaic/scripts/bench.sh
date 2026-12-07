#!/usr/bin/env bash
# Run commands in rounds, in a new random order each round, with a pause
# before each run, and record wall time, CPU time and peak memory.
#
#   bench.sh <out.tsv> <rounds> <pause seconds> name=command [name=command ...]
#
# Output columns: round, name, wall s, user s, system s, peak RSS KiB, exit.
set -uo pipefail
out=$1; rounds=$2; pause=$3; shift 3
for r in $(seq 1 "$rounds"); do
  printf '%s\n' "$@" | shuf | while IFS= read -r spec; do
    name=${spec%%=*}; cmd=${spec#*=}
    sleep "$pause"
    /usr/bin/time -f '%e\t%U\t%S\t%M' -o "$out.time" bash -c "$cmd" > "$out.$name.log" 2>&1
    code=$?
    printf '%s\t%s\t%s\t%s\n' "$r" "$name" "$(tail -1 "$out.time")" "$code" >> "$out"
  done
done
