#!/usr/bin/env bash
# Produce the measurements of docs/report.md, one stage after another.
#
#   evidence.sh <stage>...        stages: inputs ca extracts crash week bench pinned
#                                         sims us uswrite usdiffs uspinned uslowmem
#                                         planet planetread sample diffs
#
# Each stage writes $WORK/logs/<stage>.log and is skipped if
# $WORK/logs/<stage>.done exists. Paths come from the environment:
#
#   MOSAIC  the binary                      WORK    scratch directory
#   CA_PBF  regional extract                CA_POLY its boundary (.poly)
#   US_PBF  a larger extract                US_POLY its boundary
#   PLANET  planet PBF (read only)          HOURS, MINUTES  planet diffs
#   CITY_BOX  box of the crash test (default: San Francisco)
#   EXTRACTS  boxes of the extract test, as name=bbox words (default: see
#             extract-test.sh)
#   SAMPLE_BOX  box that the sample stage cuts from the planet (default:
#             Germany and its surroundings)
#   FAST_CPUS  the cores of the pinned stage, as taskset takes them (default:
#             the cores within a tenth of the highest maximum frequency)
#   LOWMEM_GIB, LOWMEM_TIMEOUT  memory limit and time limit in seconds of the
#             uslowmem stage (default: 10 and 3600)
#
# The us and usdiffs stages need about 85 GB of disk for a 14 GB input: the
# file, the build's temporary files or osmium's reference, and osmium's
# output with way locations and its node index. usdiffs applies the diffs
# to the file of the us stage, which is gone afterwards.
#
# Needs osmium, GNU time (GNU_TIME names it if it is not /usr/bin/time) and
# shuf; the pinned stages also taskset, and uslowmem a systemd of the user
# that may limit memory (systemd-run --user).
set -uo pipefail
: "${MOSAIC:?}" "${WORK:?}"
here=$(cd "$(dirname "$0")" && pwd)
L="$WORK/logs"; mkdir -p "$L"
TIME=${GNU_TIME:-/usr/bin/time}
CITY_BOX=${CITY_BOX:--122.52,37.70,-122.35,37.83}
T() { "$TIME" -f "$1: %e s wall, %U+%S s cpu, %M KiB RSS" "${@:2}"; }

# What the measurements were made on and with.
stage_inputs() {
  local f
  for f in "$CA_PBF" "$US_PBF" "$PLANET"; do
    ls -l "$f"
    osmium fileinfo --no-progress "$f" | grep -E "^ +(Bounding|With history|osmosis_replication|generator|pbf_|timestamp)|^ +\\(" || true
  done
  echo "hourly diffs: $(find "$HOURS" -name '*.osc.gz' | wc -l), minutely diffs: $(find "$MINUTES" -name '*.osc.gz' | wc -l)"
  osmium --version | head -2
  rustc --version 2>/dev/null || true
  uname -sr
  grep -m1 "model name" /proc/cpuinfo 2>/dev/null || true
  echo "cores: $(nproc), memory: $(awk '/MemTotal/ {printf "%.1f GiB", $2 / 1048576}' /proc/meminfo 2>/dev/null)"
  df -h --output=fstype,size,avail "$WORK" 2>/dev/null | tail -1
}

stage_ca() {
  mkdir -p "$WORK/ca"
  T "mosaic build" "$MOSAIC" build "$CA_PBF" "$WORK/ca/ca.mosaic" --tmp "$WORK/ca" || return 1
  "$MOSAIC" stats "$WORK/ca/ca.mosaic" || return 1
  "$MOSAIC" verify "$WORK/ca/ca.mosaic" || return 1
  "$MOSAIC" check "$WORK/ca/ca.mosaic" "$CA_PBF" || return 1
  "$MOSAIC" rings "$WORK/ca/ca.mosaic" || return 1
  T "mosaic export" "$MOSAIC" export "$WORK/ca/ca.mosaic" "$WORK/ca/export.osm.pbf" --tmp "$WORK/ca" | tail -2
  osmium diff -q "$CA_PBF" "$WORK/ca/export.osm.pbf" && echo "export, osmium diff: identical" || { echo "export, osmium diff: DIFFERENT"; return 1; }
  rm -f "$WORK/ca/export.osm.pbf"
  # Way geometry against osmium's.
  T "osmium add-locations-to-ways" osmium add-locations-to-ways --keep-untagged-nodes --no-progress --overwrite \
    -o "$WORK/ca/locations.osm.pbf" "$CA_PBF" || return 1
  "$MOSAIC" check "$WORK/ca/ca.mosaic" "$WORK/ca/locations.osm.pbf" || return 1
  rm -f "$WORK/ca/locations.osm.pbf"
  # Block size against file size.
  for bw in 32768 131072 262144; do
    echo "== block weight $bw"
    "$MOSAIC" build "$CA_PBF" "$WORK/ca/bw.mosaic" --block-weight "$bw" --tmp "$WORK/ca" 2>/dev/null | grep -E "^blocks:|^file:|^time:"
  done
  rm -f "$WORK/ca/bw.mosaic"
}

stage_extracts() {
  # shellcheck disable=SC2086
  bash "$here/extract-test.sh" "$MOSAIC" "$WORK/ca/ca.mosaic" "$CA_PBF" "$WORK/extracts" ${EXTRACTS:-} || return 1
  rm -rf "$WORK/extracts"
}

stage_crash() {
  local d="$WORK/crash"; rm -rf "$d"; mkdir -p "$d"
  osmium extract -b "$CITY_BOX" -s complete_ways --overwrite -o "$d/city.osm.pbf" "$CA_PBF" || return 1
  "$MOSAIC" build "$d/city.osm.pbf" "$d/city.mosaic" --tmp "$d" 2>/dev/null | grep -E "^file:" || return 1
  # Every hourly diff: most of them change nothing in a city.
  local diffs; diffs=$(ls "$HOURS"/*.osc.gz)
  cp "$d/city.mosaic" "$d/probe.mosaic"
  # Regional diffs for the city; the crash test uses the one with most changes.
  # shellcheck disable=SC2086
  "$MOSAIC" regional-apply "$d/probe.mosaic" $diffs --region="$CITY_BOX" --out-dir "$d/regional" --filter-only | tail -1
  local diff; diff=$(ls -S "$d"/regional/*.osc.gz | head -1)
  echo "diff: $diff ($(wc -c < "$diff") bytes)"
  bash "$here/crash-test.sh" "$MOSAIC" "$d/city.mosaic" "$diff" "$d/run" 400 || return 1
  rm -rf "$d"
}

stage_week() {
  rm -rf "$WORK/week"
  bash "$here/week-test.sh" "$MOSAIC" "$WORK/ca/ca.mosaic" "$CA_PBF" "$CA_POLY" "$HOURS" "$MINUTES" "$WORK/week" || return 1
  "$MOSAIC" stats "$WORK/week/week.mosaic" || return 1
  "$MOSAIC" rings "$WORK/week/week.mosaic" || return 1
  # Way geometry after the week against osmium's on the reference.
  osmium add-locations-to-ways --keep-untagged-nodes --no-progress --overwrite \
    -o "$WORK/week/locations.osm.pbf" "$WORK/week/reference.osm.pbf" || return 1
  "$MOSAIC" check "$WORK/week/week.mosaic" "$WORK/week/locations.osm.pbf" || return 1
  rm -f "$WORK/week/locations.osm.pbf" "$WORK/week/export.osm.pbf"
  # The same data converted afresh, for the size comparison.
  "$MOSAIC" build "$WORK/week/reference.osm.pbf" "$WORK/week/fresh.mosaic" --tmp "$WORK/week" 2>/dev/null | grep -E "^file:"
  ls -l "$WORK/week/reference.osm.pbf" "$WORK/week/week.mosaic" "$WORK/week/fresh.mosaic" | awk '{print $5, $9}'
  rm -f "$WORK/week/fresh.mosaic"
}

stage_bench() {
  bash "$here/bench-read-write.sh" "$MOSAIC" "$CA_PBF" "$WORK/ca/ca.mosaic" "$WORK/bench" "${BENCH_ROUNDS:-5}" "${BENCH_PAUSE:-30}" || return 1
  rm -f "$WORK/bench/bench.mosaic" "$WORK"/bench/altw*.osm.pbf
}

stage_sims() {
  for f in "$CA_PBF" "$US_PBF"; do
    echo "== $f"
    "$MOSAIC" sim-relations "$f" 2>/dev/null || return 1
    "$MOSAIC" sim-idmap "$f" 2>/dev/null || return 1
  done
}

# The conversion again, every command held to the fast cores and to as many
# threads. Where cores differ in speed, the CPU time of a program depends on
# how many of them it keeps busy, and the three commands differ in that.
#   pinned_write <input.osm.pbf> <rounds> <work dir> [osmium index option]
pinned_write() {
  local pbf=$1 rounds=$2 d=$3 idx=${4:-} cpus n
  cpus=${FAST_CPUS:-$(for c in /sys/devices/system/cpu/cpu[0-9]*; do
    echo "${c##*cpu} $(cat "$c/cpufreq/cpuinfo_max_freq")"; done | sort -n |
    awk '{id[NR] = $1; f[NR] = $2; if ($2 > top) top = $2}
         END {for (i = 1; i <= NR; i++) if (f[i] >= 0.9 * top) printf "%s%s", (n++ ? "," : ""), id[i]}')}
  [ -n "$cpus" ] || { echo "no cpufreq information; set FAST_CPUS"; return 1; }
  n=$(( $(echo "$cpus" | tr ',' '\n' | wc -l) ))
  echo "cores $cpus, $n threads, input $(basename "$pbf")"
  mkdir -p "$d"; rm -f "$d/write.tsv"
  # Every command starts without the output and the index file of the one
  # before it: osmium starts with an empty index, and the disk in use is
  # that of one command.
  BENCH_BEFORE="rm -f $d/p.mosaic $d/a.osm.pbf $d/osmium-nodes.idx" \
  bash "$here/bench.sh" "$d/write.tsv" "$rounds" "${BENCH_PAUSE:-30}" \
    "mosaic-build=taskset -c $cpus $MOSAIC --jobs $n build $pbf $d/p.mosaic --tmp $d" \
    "osmium-altw-all-nodes=taskset -c $cpus osmium add-locations-to-ways --keep-untagged-nodes --fsync --no-progress --overwrite $idx -o $d/a.osm.pbf $pbf" \
    "osmium-altw=taskset -c $cpus osmium add-locations-to-ways --fsync --no-progress --overwrite $idx -o $d/a.osm.pbf $pbf" || return 1
  cat "$d/write.tsv"
  rm -rf "$d"
}

stage_pinned() {
  pinned_write "$CA_PBF" "${PINNED_ROUNDS:-3}" "$WORK/pinned"
}

# Once on the larger extract. osmium keeps its node locations in a file
# here, as in the us stage: in memory they would not fit.
stage_uspinned() {
  pinned_write "$US_PBF" 1 "$WORK/uspinned" "-i sparse_file_array,$WORK/uspinned/osmium-nodes.idx"
}

# The build of the larger extract with less memory than its table of node
# coordinates takes: what happens on a machine too small for an input. The
# limit is a control group of the user's systemd; mapped file pages count
# against it.
stage_uslowmem() {
  local d="$WORK/uslowmem" gib=${LOWMEM_GIB:-10} code
  mkdir -p "$d"
  T "mosaic build within $gib GiB" systemd-run --user --scope -q -p MemoryMax="${gib}G" -p MemorySwapMax=0 \
    timeout "${LOWMEM_TIMEOUT:-3600}" "$MOSAIC" build "$US_PBF" "$d/us.mosaic" --tmp "$d"
  code=$?
  echo "exit status $code (124: stopped at the time limit; 137: killed for memory)"
  rm -rf "$d"
}

stage_us() {
  mkdir -p "$WORK/us"
  T "mosaic build" "$MOSAIC" build "$US_PBF" "$WORK/us/us.mosaic" --tmp "$WORK/us" || return 1
  "$MOSAIC" stats "$WORK/us/us.mosaic" || return 1
  T "mosaic check" "$MOSAIC" check "$WORK/us/us.mosaic" "$US_PBF" || return 1
  "$MOSAIC" rings "$WORK/us/us.mosaic" || return 1
  cat "$US_PBF" > /dev/null
  T "mosaic scan all" "$MOSAIC" scan "$WORK/us/us.mosaic" || return 1
  T "mosaic scan geometry" "$MOSAIC" scan "$WORK/us/us.mosaic" --what geometry || return 1
  T "osmpbf scan" "$MOSAIC" scan-pbf "$US_PBF" || return 1
  T "osmium fileinfo" osmium fileinfo -e --no-progress "$US_PBF" > /dev/null || return 1
  T "osmium add-locations-to-ways" osmium add-locations-to-ways --keep-untagged-nodes --no-progress --overwrite --fsync \
    -i "sparse_file_array,$WORK/us/osmium-nodes.idx" -o "$WORK/us/locations.osm.pbf" "$US_PBF" || return 1
  rm -f "$WORK/us/osmium-nodes.idx"
  T "mosaic check (way geometry)" "$MOSAIC" check "$WORK/us/us.mosaic" "$WORK/us/locations.osm.pbf" || return 1
  rm -f "$WORK/us/locations.osm.pbf"
  # shellcheck disable=SC2086
  bash "$here/extract-test.sh" "$MOSAIC" "$WORK/us/us.mosaic" "$US_PBF" "$WORK/us/extracts" ${EXTRACTS:-} || return 1
  rm -rf "$WORK/us/extracts"
}

# osmium's conversion as it runs by default, which drops untagged nodes.
stage_uswrite() {
  mkdir -p "$WORK/us"
  T "osmium add-locations-to-ways, default" osmium add-locations-to-ways --no-progress --overwrite --fsync \
    -i "sparse_file_array,$WORK/us/osmium-nodes.idx" -o "$WORK/us/locations-default.osm.pbf" "$US_PBF" || return 1
  ls -l "$WORK/us/locations-default.osm.pbf"
  rm -f "$WORK/us/osmium-nodes.idx" "$WORK/us/locations-default.osm.pbf"
}

stage_usdiffs() {
  local d="$WORK/us"
  rm -rf "$d/regional" "$d/apply-hour.tsv"
  # In place, to stay inside the disk budget: the file of the us stage is
  # consumed, and a second run needs that stage again.
  mv "$d/us.mosaic" "$d/day.mosaic" || { echo "no $d/us.mosaic: remove $L/us.done and run the us stage again"; return 1; }
  rm -f "$L/us.done"
  ls "$HOURS"/*.osc.gz | head -24 | xargs "$MOSAIC" regional-apply "$d/day.mosaic" \
    --region-poly "$US_POLY" --out-dir "$d/regional" --stats "$d/apply-hour.tsv" || return 1
  "$MOSAIC" stats "$d/day.mosaic" || return 1
  T "osmium apply-changes" osmium apply-changes "$US_PBF" "$d"/regional/*.osc.gz -o "$d/reference.osm.pbf" -f pbf --overwrite || return 1
  T "mosaic check" "$MOSAIC" check "$d/day.mosaic" "$d/reference.osm.pbf" || return 1
  "$MOSAIC" rings "$d/day.mosaic" || return 1
  # Extracts after the diffs, against osmium on the reference.
  # shellcheck disable=SC2086
  bash "$here/extract-test.sh" "$MOSAIC" "$d/day.mosaic" "$d/reference.osm.pbf" "$d/extracts" ${EXTRACTS:-} || return 1
  rm -rf "$d/extracts"
  # Way geometry after the diffs against osmium's on the reference.
  T "osmium add-locations-to-ways" osmium add-locations-to-ways --keep-untagged-nodes --no-progress --overwrite \
    -i "sparse_file_array,$d/osmium-nodes.idx" -o "$d/locations.osm.pbf" "$d/reference.osm.pbf" || return 1
  rm -f "$d/osmium-nodes.idx" "$d/reference.osm.pbf"
  T "mosaic check (way geometry)" "$MOSAIC" check "$d/day.mosaic" "$d/locations.osm.pbf" || return 1
  rm -f "$d/locations.osm.pbf" "$d/day.mosaic"
}

stage_planet() {
  "$MOSAIC" sim-relations "$PLANET" 2>/dev/null || return 1
  "$MOSAIC" sim-idmap "$PLANET" 2>/dev/null || return 1
}

# How many element versions the planet diffs hold: what "a minute's worth
# of changes" is.
stage_diffs() {
  local d f
  for d in "$HOURS" "$MINUTES"; do
    echo "== $(basename "$d")"
    for f in "$d"/*.osc.gz; do
      gzip -dc "$f" | grep -c -E '<(node|way|relation) ' || true
    done | sort -n | awk '{a[NR] = $1; s += $1}
      END {printf "%d diffs, %d element versions; per diff: mean %.0f, median %d, 95%% %d, largest %d\n",
           NR, s, s / NR, a[int((NR + 1) / 2)], a[int(NR * 0.95)], a[NR]}'
  done
}

# A full decode of the planet PBF by the two PBF readers: the base line of
# the read projection, and a test of how their cost grows from the larger
# extract to the planet on this machine.
stage_planetread() {
  T "osmium fileinfo" osmium fileinfo -e --no-progress "$PLANET" > /dev/null || return 1
  T "osmpbf scan" "$MOSAIC" scan-pbf "$PLANET" || return 1
}

# A region with other mapping habits than the United States, cut from the
# planet: do the bytes per element of the projection hold there?
stage_sample() {
  local d="$WORK/sample" box=${SAMPLE_BOX:-5.8,47.2,15.1,55.1}
  mkdir -p "$d"
  T "osmium extract" osmium extract --no-progress --overwrite -s complete_ways -b "$box" \
    -o "$d/sample.osm.pbf" "$PLANET" || return 1
  ls -l "$d/sample.osm.pbf"
  T "mosaic build" "$MOSAIC" build "$d/sample.osm.pbf" "$d/sample.mosaic" --tmp "$d" || return 1
  "$MOSAIC" stats "$d/sample.mosaic" || return 1
  T "mosaic check" "$MOSAIC" check "$d/sample.mosaic" "$d/sample.osm.pbf" || return 1
  "$MOSAIC" rings "$d/sample.mosaic" || return 1
  T "mosaic scan all" "$MOSAIC" scan "$d/sample.mosaic" || return 1
  T "osmium fileinfo" osmium fileinfo -e --no-progress "$d/sample.osm.pbf" > /dev/null || return 1
  rm -rf "$d"
}

for s in "$@"; do
  if [ -f "$L/$s.done" ]; then echo "$s: already done"; continue; fi
  echo "$s: start $(date -u +%H:%M:%S)"
  if "stage_$s" > "$L/$s.log" 2>&1; then
    touch "$L/$s.done"; echo "$s: done $(date -u +%H:%M:%S)"
  else
    echo "$s: FAILED $(date -u +%H:%M:%S); see $L/$s.log"; exit 1
  fi
done
