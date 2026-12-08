# Performance

What Cosmo's speed and memory use have been measured to be, release by release: the measurements, the changes behind them, why each change works, and what was tried and left out.

This is one document, extended with each release. Raw results, the harness and the workload configurations for each release are in [`docs/benchmarks/`](benchmarks/).

## How to read this document

- **Each release section compares two builds measured together**: the previous release and the new one, on the same machine and inputs, in the same round. Numbers from different sections were taken on different machines, inputs or methods and must not be compared with each other.
- **CPU-seconds and memory are reported beside wall time.** Wall time depends on the machine's core count and power limits; CPU-seconds (user plus system) and bytes transfer better to other hardware.
- **The per-change lists do not add up to the release totals.** Effects overlap and depend on order: a change that makes workers faster shows nothing while a single writer thread is the limit, and shows fully once that limit is gone. Each change carries a mark for how it was measured:
  - **A**: measured alone, at scale (whole-US extract), in shuffled order with pauses.
  - **B**: measured alone, on a small or medium extract, or by a hardware-independent count (allocations, bytes, per-thread CPU).
  - **C**: measured only together with other changes, or in rounds whose run order was fixed (see [Method](#method)).
- **"Not built" entries are results too.** They record what a measurement showed an idea could gain at most, so that it is not tried again without a new reason.

## Summary

| Release | Compared with | Headline | Section |
|---|---|---|---|
| Unreleased | 0.3.0 | Whole-US extracts to GeoParquet 14 to 16 times faster at 8 threads, on about a fifth of the CPU time, half the memory or less, and about a third of the scratch space | [Unreleased](#unreleased) |
| 0.3.0 | (first measured release) | City extract to GeoJSONL in 0.1 to 1.8 s; no earlier build to compare with | [0.3.0](#030) |

## Method

The method below is the one used from the Unreleased section on. Earlier sections describe their own.

- **Runs.** One conversion per run, the only job on the machine, input in the operating system's file cache. Each run is in its own cgroup (`systemd-run --scope`) with a memory limit, so memory is the job's own. The harness is [`bench.py`](benchmarks/unreleased/harness/bench.py).
- **Order and pauses.** Builds are compared in the same round, in shuffled order, with 60 s between whole-US runs. This matters on the laptop used here: with 20 s pauses and a fixed order, the same binary alternated between 36 s and 44 s depending on what ran before it, and two wrong conclusions were drawn from such rounds before the cause was found. With shuffling and 60 s pauses, repeats agree within about 2%.
- **What is recorded.** Wall time; CPU-seconds from `/proc/<pid>/stat`; peak own memory (anonymous resident memory, `RssAnon`), which excludes the page cache of the input and of the node cache file; time per phase from Cosmo's `--json-events`.
- **Identity.** A change described as leaving output unchanged was checked by comparing output bytes with the build before it, over a matrix of inputs, filters, formats and thread counts.
- **Limits of this method.** One machine. No cold-cache runs in the comparison tables. The machine is a laptop with a power limit and two kinds of cores, so wall time at 8 threads understates what 8 equal cores would do, and CPU-seconds rise with thread count because the slower cores do part of the work.

## Unreleased

Compared with 0.3.0. Measured on 2026-12-05.

### Setup

- **Machine:** Lenovo ThinkPad X1 Carbon Gen 13, Intel Core Ultra 7 258V (8 cores: 4 performance and 4 efficiency, no hyper-threading), 30 GiB RAM, NVMe SSD, Linux 6.17, Rust 1.99.0.
- **Builds:** "0.3.0" is commit `f5b90bd`: the 0.3.0 release plus the two commits that add the `--json-events` reporting the harness needs. They change no processing code. "Unreleased" is `main` at `67f31e0`.
- **Inputs:** Geofabrik extracts of 2026-11-30, as downloaded (sorted, `Sort.Type_then_ID`): United States (13.7 GB, 1,616 million nodes), California (1.47 GB, 168 million nodes), Utah (188 MB, 26 million nodes).
- **Workloads** ([configurations](benchmarks/unreleased/workloads/)), all to GeoParquet with default options:
  - **roads**: ways with `highway`, as lines (52.3 million features on the US extract).
  - **buildings**: closed ways with `building`, as polygons (79.4 million).
  - **areas**: land use, natural and similar areas from closed ways and multipolygon relations (86.7 million).
  - **trees**: nodes tagged `natural=tree`, as points (4.4 million); needs no node cache.

### Results

Two runs per cell unless noted, shown as a range. Round 16 in the [raw results](benchmarks/unreleased/results/).

**Whole United States, 8 threads**

| Workload | Build | Wall s | CPU-s | Peak own memory | Node indexing s | Extraction s |
|---|---|---:|---:|---:|---:|---:|
| roads | 0.3.0 | 438 to 443 | 1,159 to 1,179 | 1.04 GB | 150 to 154 | 141 to 144 |
| roads | Unreleased | 28.1 to 28.5 | 205 to 207 | 0.50 GB | 8.5 to 9.2 | 19.1 to 19.5 |
| buildings | 0.3.0 | 457 to 461 | 936 to 960 | 0.73 GB | 150 to 152 | 162 to 165 |
| buildings | Unreleased | 27.4 to 31.2 | 198 to 207 | 0.31 GB | 8.5 to 10.3 | 18.7 to 19.4 |
| areas | 0.3.0 | 612 to 622 | 1,459 to 1,470 | 2.35 GB | 165 to 166 | 277 to 287 |
| areas | Unreleased | 41.5 to 44.2 | 288 to 296 | 1.15 to 1.28 GB | 12.3 to 13.4 | 28.5 to 28.8 |
| trees | 0.3.0 | 31.9 to 32.9 | 235 to 237 | 0.10 GB | none | 31.8 to 32.8 |
| trees | Unreleased | 10.1 to 10.9 | 59 to 63 | 0.05 GB | none | 10.1 to 10.9 |

As ratios: wall time 15.6 times less for roads, 15.7 for buildings, 14.4 for areas and 3.1 for trees; CPU time 5.7, 4.7, 5.0 and 3.9 times less. The wall ratio is larger than the CPU ratio because 0.3.0 left most cores idle for much of a run (about 2 to 2.7 CPU-seconds per second of wall on 8 cores, against about 7 now).

The node cache on disk is 24.1 GiB in 0.3.0 (sparse) and 8.9 GiB in the Unreleased build (compact) for this input.

Wall time in 0.3.0 is more than node indexing plus extraction. The rest is a single-threaded pre-scan of every node (146 s on roads; 0.02 s now, when a sample replaces it) and, on areas, a relation scan that read the whole file (24 s; 0.3 s now, reading only the relation section).

**Whole United States under service limits** (4 threads, 16 GiB memory limit for the job including its page cache, 4 GiB limit on its own memory), one run each

| Workload | Build | Wall s | CPU-s | Peak own memory |
|---|---|---:|---:|---:|
| roads | 0.3.0 | 1,634 | 4,249 | 0.47 GB |
| roads | Unreleased | 40.8 | 184 | 0.39 GB |
| buildings | 0.3.0 | 525 | 1,162 | 0.66 GB |
| buildings | Unreleased | 39.1 | 183 | 0.21 GB |
| areas | 0.3.0 | 721 | 1,910 | 2.28 GB |
| areas | Unreleased | 55.4 | 256 | 1.07 GB |

Under the memory limit the 24.1 GiB cache of 0.3.0 does not fit in the page cache, and node lookups wait on the disk: roads, whose ways are spread across the whole node range, takes 27 minutes. The 8.9 GiB compact cache fits.

**Thread scaling, whole-US buildings**, one run each except 8 threads

| Threads | 0.3.0 wall s | 0.3.0 CPU-s | Unreleased wall s | Unreleased CPU-s |
|---:|---:|---:|---:|---:|
| 1 | 744 | 879 | 115 | 158 |
| 2 | 578 | 995 | 61.6 | 157 |
| 4 | 524 | 1,012 | 35.3 | 176 |
| 8 | 457 to 461 | 936 to 960 | 27.4 to 31.2 | 198 to 207 |

0.3.0 gained 1.6 times from 1 to 8 threads; the Unreleased build gains about 4 times. On this machine threads 5 to 8 are efficiency cores, which is why CPU-seconds rise and the last doubling gains little. With one thread the Unreleased build needs 158 CPU-seconds where 0.3.0 needed 879: that 5.6 times is the part of the gain that does not come from parallelism.

**Smaller inputs, 8 threads**

| Input | Workload | 0.3.0 wall s | Unreleased wall s | 0.3.0 CPU-s | Unreleased CPU-s |
|---|---|---:|---:|---:|---:|
| California (1.47 GB) | roads | 40.4 to 41.1 | 2.6 to 3.0 | 83 to 84 | 12 to 15 |
| California | buildings | 48.1 to 51.6 | 3.5 | 98 to 104 | 22 |
| California | areas | 62.8 to 64.7 | 4.4 to 4.5 | 139 to 143 | 29 to 30 |
| Utah (188 MB) | roads | 5.6 | 0.57 to 0.58 | 9.3 | under 1 s of wall; not resolved |
| Utah | buildings | 5.5 to 5.7 | 0.50 to 0.51 | 9.5 | not resolved |
| Utah | areas | 6.6 to 6.8 | 0.66 to 0.70 | 13.7 | not resolved |

The harness samples CPU and memory once a second, so runs shorter than a second have no CPU or memory figure.

**One planet query.** A query for one mapper's edits on a 96 GB planet file (2,109 features) took 3,858 s on 0.3.0 and 76 s on the Unreleased build, with a peak resident memory of 0.74 GB. Single runs on a different machine (Apple M1 Pro, 16 GiB); not part of the paired round.

### What changed, and what each change is worth

Output is byte-identical before and after every change in the first three tables. The changes that alter output are listed separately below them.

#### Reading less of the input

| Change | Effect | Why it works | Caveats | Measured |
|---|---|---|---|---|
| Section index: each pass reads only the node, way or relation blocks it needs | Planet relation scan no longer inflates the 99% of the file that holds no relations; pre-scan on Utah 3.0 s to 0.3 s | A sorted file holds nodes, then ways, then relations. A header-only walk and a binary search find the boundaries, and each pass seeks to its section | Needs `Sort.Type_then_ID` in the header; otherwise whole-file reads as before. A file that declares the order and violates it between the sampled points would be misread | C |
| Section index built in parallel | Planet (96 GB) start-up 7 to 9 s to about 1 s | The probes are independent reads | Uses up to 16 threads briefly | B |
| Sampled pre-scan | `auto` no longer reads every node of a large sorted input to pick a cache mode | 256 evenly spaced node blocks estimate node count and ID density closely enough to choose | Only for inputs with at least 512 node blocks; an estimate near the dense/sparse break-even falls back to the full scan | C |
| Block prefilter | Blocks whose string table cannot satisfy any table's filter are skipped without parsing | A filter on `highway` cannot match in a block whose string table lacks the string `highway` | Gains depend on how selective the filter is; nothing for a filter that matches in every block | C |
| Way blocks reduced to candidate ways before parsing | Fewer ways parsed on selective filters | A cheap walk over the block finds which ways carry a string the filter needs | Same as above | C |
| Needed-nodes strategy | A planet query for one mapper's edits: 3,858 s to 76 s | When filters select few ways, Cosmo first collects the node IDs those ways use, then reads only node blocks whose ID range holds one of them, and keeps those coordinates in memory. No node cache is written | Sorted inputs only; chosen automatically from a sampled estimate, with a memory budget (`--selective-memory-mb`); falls back to the normal path when the filter is not selective | B (single runs on the planet file, on a different machine) |

#### Less work per element

| Change | Effect | Why it works | Caveats | Measured |
|---|---|---|---|---|
| Minimal node decoder, libdeflate inflate, parallel sparse indexing | Node indexing is the largest part of the 0.3.0 to Unreleased gain on roads and buildings (see phase table) | Node blocks are read for IDs and coordinates only, without building `osmpbf` messages; indexing ran on one thread before | Not measured alone at scale | C |
| Filters evaluated on borrowed tags; untagged elements skipped | Fewer allocations per element | Tags are read from the block's string table in place | | C |
| Rows read tag columns from borrowed tags | About 15 fewer allocations per feature; about 10% less CPU on roads and buildings (Alberta) | The owned copy of every tag was only ever read | Not measured alone at scale | B |
| Way blocks indexed in place | 10 to 12% less CPU on US roads, buildings and areas (for example roads 255 to 225 CPU-s) | The `osmpbf` parse of way blocks was 10 to 13% of CPU, mostly allocation: four per way, one per string. The index reads the inflated bytes directly | A block with unusual encoding is parsed the old way. Relation blocks are not covered. Equivalence with `osmpbf` rests on differential tests | A |
| Rows carry column values by position | 7 to 10% less CPU on US roads and buildings (buildings 229 to 205 CPU-s) | A hash map keyed by column name per row cost an allocation, a string clone and two hashes per column | Sinks rely on the table's columns being sorted by name | A |
| Node lookups start from the previous position | 2 to 8% less CPU (Alberta) | Consecutive nodes of a way are often near each other in the cache | | B |
| Relation assembly on all threads, cheaper ring assembly, compact member-way store | Alberta areas: extraction 1.86 s to 1.4 s, 11% less CPU; peak own memory on US areas 2.3 GB to 1.5 GB | Relation blocks were assembled by one thread each; member ways are stored as delta-encoded refs in shared buffers | Wall time at US scale unchanged at the time, because the GeoParquet writer was the limit | B |

#### Removing serial bottlenecks

| Change | Effect | Why it works | Caveats | Measured |
|---|---|---|---|---|
| Features serialized on worker threads | The writer thread only appends | Encoding was done by the single writer | | C |
| GeoParquet row groups encoded on their own threads | Removed the limit on large jobs: before it, one writer thread sat at 99.5% CPU with workers at 25 to 35% and the disk idle | About 77% of the writer's time was zstd page compression, which is independent per row group | Up to 4 encoder threads per table beyond `--jobs`, and up to about 256 MiB more memory at 8 jobs. Never measured alone at scale in a sound round | C |
| Workers encode compact cache blocks | US node indexing at 1/2/4/8 threads: 34.1 / 18.1 / 15.0 / 15.0 s to 47.1 / 23.7 / 13.3 / 9.1 s | One thread encoded every block (about 10 ns per node), so indexing stopped scaling after 2 threads | At 1 and 2 threads the phase is slower: the encoder used to be an extra core beyond `--jobs`. Total CPU is unchanged | A |

#### Memory and the node cache

| Change | Effect | Why it works | Caveats | Measured |
|---|---|---|---|---|
| Compact node cache | Cache file about 6 bytes per node, not 16 (US: 8.9 GiB, not 24.1 GiB) | Sorted nodes are bit-packed in blocks of 64 behind a block index | Sorted input only | A |
| `auto` uses compact from 512 MiB | California: roads 21.1 to 14.4 CPU-s, buildings 28.3 to 22.1, areas equal; cache file 2.2 GB to 0.8 GB | A lookup costs about one memory miss per scattered node, so more nodes per cache line and page means fewer misses | The floor is a judgement between Utah (0.4 GiB sparse; equal within noise) and Alberta (0.7 GiB; 1 to 10% less CPU) | A |
| Dense cache stores only touched blocks | Utah in dense mode: indexing 82 s to 1 to 2 s | The flat array spent its time on a sparse file as large as the highest node ID | | B |
| GeoParquet row groups of 131,072 rows (was 1,048,576) | Peak own memory 60 to 75% lower (US roads 1.5 GB to 0.6 GB, buildings 1.25 GB to 0.34 GB) for 1 to 3% more CPU | A row group is buffered whole before it is written | Changes file bytes; see below | A |
| Persisted node cache (`index-nodes`, `--node-cache-file`) | A job on an input whose cache already exists skips node indexing | The cache is built once and opened read-only | The cache must match the input; it is verified before outputs are created | C |

#### Changes that alter output bytes

None of these changes rows, their order or their values, except where stated.

| Change | Effect on output | Performance effect | Measured |
|---|---|---|---|
| Output in input order at any `--jobs` | Same bytes on every run and thread count | Blocks pass an order gate with a bounded backlog; no measurable cost | C |
| GeoParquet compressed with zstd level 1 by default | US buildings file 36% smaller than uncompressed | Same or less wall time | C |
| Row groups of 131,072 rows | Different row group boundaries | See above | A |
| Geometry and ID columns written without a dictionary | Files 1.7 to 2.0% smaller at 131,072 rows, 0.3 to 0.4% at 1,048,576 | CPU unchanged within noise; in DuckDB an ID range query 8 ms to 6 ms | B |
| Coordinates as integers end to end | A point feature's coordinates can differ in the last digits from 0.3.0; a node now has the same coordinates as a point and as a way vertex | None measurable | n/a |
| JSON columns written in GeoParquet (were NULL) | `tags`, `meta`, `refs` columns hold JSON text | Not measured; only tables with such columns are affected | n/a |

### Measured and not built

| Idea | What the measurement showed | Decision |
|---|---|---|
| Sort or batch a way's node lookups; touch cache blocks before decoding (prefetch) | No gain at US scale in four shuffled repeats; 0 to 3% slower | Closed |
| A search index, a radix table, or pre-faulting for the sparse cache | Within noise (2% or less). The cost of a lookup is the memory miss on the target, not the search | Closed |
| Other compact codecs (SIMD unpacking, byte-aligned) | Ceiling 2 to 4% of CPU, compact mode only, and a cache file format change | Not worth it now |
| mimalloc or jemalloc as allocator | Less CPU on macOS, none on Linux in CPU-seconds: the gain is macOS's allocator | Not built; a macOS-only option is possible |
| LTO, `codegen-units = 1` | No CPU gain | Closed |
| Borrowed decoder for relation blocks | Parse is 0.6 to 1.0% of CPU plus allocations: ceiling about 1.5%, relation tables only | Not worth it now |
| Reuse the inflated way blocks of the member-way pass in extraction | 3 to 7% of CPU on relation tables, none elsewhere; costs memory | Open |
| Workers read their own blocks in node indexing; workers lay out sparse cache entries | No wall-time gain at 8 threads. The single cache writer becomes the limit from about 16 threads | Built, not merged (branch `exp/pass1-indexed-reads`); revisit for machines with 16 or more threads |
| DELTA_BINARY_PACKED for ID columns | A further 0.6 to 0.9% smaller files; asks more of Parquet readers | Not built |

### Where the time goes now

From a sampling profile of the Unreleased build (Alberta and Utah extracts, 8 threads, GeoParquet, on an Apple M1 Pro), as share of process CPU:

| Area | Share | Can it shrink? |
|---|---|---|
| zlib inflate of the input (nodes, ways, and ways again for relation members) | 17 to 26% | Only by reading fewer blocks |
| zstd compression of the output | 11 to 18% | Only by a lower level or none |
| Kernel: reads, writes | 5 to 10% | Little |
| Node cache lookups | 9 to 27% | By density only (see above) |
| Node decode | 4 to 10% | Already a minimal decoder |
| Row building, Arrow building, Parquet encode | 6 to 16% | Partly done since (positional rows) |
| Way block index | 3 to 5% | Done |
| Allocator | 5 to 9% | Mostly rows and Arrow builders |
| Geometry assembly, validity, WKB | 1 to 11% (highest on relation tables) | Small |
| Filters and block prefilter | 1 to 3% | Done |
| Channels, locks | about 1% | Negligible |

About half of CPU is inflate, zstd and kernel I/O.

### Caveats for this section

- One machine, a laptop. Treat ratios as more reliable than seconds, and CPU-seconds as more portable than wall time.
- The "0.3.0" build includes two reporting commits that 0.3.0 itself lacks.
- Changes marked C were not isolated in a sound round. Their combined effect is in the results tables; their individual effects are not known more precisely than stated.
- Rounds 1 to 9 in the raw results used a fixed run order and 20 s pauses. They are kept for the record; differences under about 25% between builds in those rounds are not evidence.
- The planet figures come from single runs on a different machine (Apple M1 Pro, 16 GiB) and one query.
- No comparison with other tools was made for this release.

## 0.3.0

The first release with recorded measurements. It has no earlier build to compare with; it was timed against two other tools on one small input. Full notes, method and validation files: [`benchmarks/release-0.3.0/`](benchmarks/release-0.3.0/README.md).

### Setup

Apple M1 Pro, 10 logical CPUs, 16 GiB RAM, macOS; Salt Lake City extract (39 MiB); three workloads written as newline-delimited GeoJSON; one warm-up and three measured runs per tool, in rotating order. Measured on 2026-12-04.

### Results

Median wall seconds (minimum to maximum of three runs):

| Workload | Features | Cosmo 0.3.0 | osmium filter + export | osm2pgsql import + export |
|---|---:|---:|---:|---:|
| trees | 36,404 | 0.125 (0.120 to 0.126) | 0.161 (0.151 to 0.180) | 0.779 (0.762 to 0.787) |
| roads | 217,218 | 1.532 (1.508 to 1.597) | 1.805 (1.705 to 2.097) | 3.467 (3.368 to 3.475) |
| buildings | 401,050 | 1.801 (1.789 to 1.873) | 2.915 (2.805 to 2.939) | 5.931 (5.772 to 6.195) |

### Caveats

- One city extract. It says nothing about large inputs, memory use or relations.
- Wall time only; no CPU-seconds or memory were recorded.
- The tools do different amounts of work: osm2pgsql imports into a database first.
- Sub-second differences are not a stable ranking.

## Adding a release

1. Build the previous release and the new one on the same machine. Run them in one round, in shuffled order, with pauses long enough that a repeat of the same binary agrees with itself; record wall time, CPU-seconds and peak own memory.
2. Put the raw results, the harness and the workload configurations in `docs/benchmarks/<release>/`.
3. Add a section above the previous one with the same parts: setup, results, what changed (with why, caveats and the A/B/C mark), measured and not built, caveats.
4. Add a row to the summary table. State the headline as a ratio from the paired round.
5. Keep one headline figure per entry in `CHANGELOG.md` and link here for the rest.
