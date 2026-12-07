#!/usr/bin/env bash
# Run commands in rounds, in a new random order each round, with a pause
# before each run, and record wall time, CPU time and peak memory.
#
#   bench.sh <out.tsv> <rounds> <pause seconds> name=command [name=command ...]
#
# Output columns: round, name, wall s, user s, system s, peak RSS KiB, exit.
# BENCH_BEFORE, if set, is a command that runs before the pause of every
# run and is not timed: for removing what the run before left behind.
# Needs GNU time (GNU_TIME names it if it is not /usr/bin/time) and shuf.
set -uo pipefail
TIME=${GNU_TIME:-/usr/bin/time}
out=$1; rounds=$2; pause=$3; shift 3
for r in $(seq 1 "$rounds"); do
  printf '%s\n' "$@" | shuf | while IFS= read -r spec; do
    name=${spec%%=*}; cmd=${spec#*=}
    [ -z "${BENCH_BEFORE:-}" ] || bash -c "$BENCH_BEFORE"
    sleep "$pause"
    "$TIME" -f '%e\t%U\t%S\t%M' -o "$out.time" bash -c "$cmd" > "$out.$name.log" 2>&1
    code=$?
    printf '%s\t%s\t%s\t%s\n' "$r" "$name" "$(tail -1 "$out.time")" "$code" >> "$out"
  done
done
