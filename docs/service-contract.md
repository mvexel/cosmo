# Subprocess integration contract (schema version 1)

Cosmo remains a standalone converter. A service owns datasets, job IDs, queues,
retries, resource limits, cancellation, and publishing artifacts. Run a pinned
Cosmo executable in a fresh directory for each attempt. Cosmo is currently a
binary crate, not an importable Rust library.

```sh
cosmo --json-events validate filters.yaml
cosmo --json-events convert --input region.osm.pbf --filters filters.yaml \
  --output result.parquet --format parquet --jobs 2 --manifest manifest.json
cosmo --json-events index-nodes --input region.osm.pbf --output region.nodecache
```

On Unix, `convert` accepts a Mosaic 1.0 snapshot as `--input region.mosaic`.
The reader pins the generation it opens. For snapshots in a read-only
directory, `MOSAIC_LOCK_DIR` can name a writable directory shared by the
reader and any Mosaic writer. If the reader cannot pin the snapshot and the
generation changes before it finishes, the job fails as `environment`.
Mosaic conversions reject `--node-cache-file` and use the coordinates in
the snapshot.

`--json-events` is global and opt-in. Stderr contains newline-delimited JSON,
including diagnostics; stdout remains reserved for output data. Validation in
this mode writes its result to stderr and leaves stdout empty. Normal human
output is unchanged. Help and version requests retain Clap's ordinary output
(stdout, exit 0, no events).

**Drain stderr continuously.** Events are written synchronously; if the consumer
stops reading and the pipe fills, Cosmo blocks on the next record and the
conversion stalls. The same applies to stdout when streaming output with
`--output -`: read both pipes concurrently. Each record is written with a single
write of one complete line.

## Events

Every event has `schema_version: 1`, `cosmo_version`, and `event`. Consumers must
ignore unknown events/fields and reject unsupported schema versions.

### `validated`

`tables`: sorted table names, after successful configuration compilation.
Terminal record of a successful `validate`.

### `phase`

`phase` is one of the following, listed in emission order. Phases are skipped
when the input/configuration does not need them.

1. `initializing_outputs`
2. `prescanning_nodes` (only with `--node-cache-mode auto`, the default, when ways or relations are extracted; a large input that declares `Sort.Type_then_ID` is sampled here instead of read in full, so the phase can be very short and emit no `prescanned_nodes` progress)
3. `scanning_relations` (only when a table enables relation geometry)
4. `indexing_nodes` (only when ways or relations are extracted)
5. `extracting_features`
6. `finalizing_outputs`

With `convert --node-cache-file`, `prescanning_nodes` and `indexing_nodes` are
never emitted (and no phase at all when the file is rejected). `scanning_relations` then also covers reading the member ways of
the selected relations (which otherwise happens during `indexing_nodes`).
`index-nodes` emits only `indexing_nodes` and accepts PBF inputs.

Mosaic conversions emit `initializing_outputs`, `extracting_features`, and
`finalizing_outputs`. The extraction counter measures decoded Mosaic
feature blocks. Its total comes from the tile directory after any
bounding-box pruning. Lookups of member ways for relation topology are
separate from this count. Missing-node counters cover the tiles selected for
feature extraction.

Under the needed-nodes strategy (see below) the phases and their order are
unchanged. `indexing_nodes` then covers the scan of the way section that finds
the needed nodes, followed by one read of the node section that keeps their
coordinates in memory and already writes node features; `extracting_features`
processes only the blocks that can hold a selected way or relation. If the scan
exceeds the memory budget, `indexing_nodes` simply continues with the ordinary
node indexing: the phase is not emitted a second time.

### `progress`

```json
{"event":"progress","counter_id":"indexed_nodes","counter":"Pass 1/2: indexing","unit":"nodes","count":3119,"total":3119,"schema_version":1,"cosmo_version":"0.3.0"}
```

- `counter_id`: stable identifier (table below). New ids may be added.
- `unit`: what `count` and `total` count.
- `count`: work observed so far by that counter (integer).
- `total`: the final value `count` will reach, or `null` when Cosmo does not know
  it. Cosmo reports totals it can establish from an input index or an earlier
  pass. When `total` is a number, the counter's last record on a successful
  run has `count == total`.
- `counter`: human-readable label. Informational only; not a stable identifier.

| `counter_id` | `unit` | Phase | Counts | `total` |
|---|---|---|---|---|
| `prescanned_nodes` | `nodes` | `prescanning_nodes` | nodes read by the auto-mode pre-scan; absent when the input was sampled instead | always `null` |
| `selected_relations` | `relations` | `scanning_relations` | relations matched by a relation-enabled table (not all relations read) | always `null` |
| `indexed_nodes` | `nodes` | `indexing_nodes` | node coordinates written to the node cache | node count from the pre-scan when it read every node, else `null` (explicit cache mode, a sampled input, or `index-nodes`). Under the needed-nodes strategy the store is in memory, only needed coordinates are written, and `total` is `null` |
| `scanned_way_blocks` | `blocks` | `scanning_relations` | only with `--node-cache-file`, and only when a relation was selected: data blocks read to collect the member ways of selected relations | number of blocks in the way section when the input is sorted by type (`Sort.Type_then_ID`), else `null` |
| `processed_blocks` | `blocks` | `extracting_features` | decoded input data blocks handed to extraction | selected feature-block count for Mosaic; data block count from `indexing_nodes` when that phase ran; with `--node-cache-file`, the block count of a type-sorted input, or the count established by `scanned_way_blocks` when that read the whole input; under the needed-nodes strategy, the number of blocks that hold a way its scan took or a relation (established by that scan), which is all it hands to extraction; else `null` |

On a type-sorted input, extraction reads only the sections its tables can emit
features from, so damage in a section a job skips is not detected by that job.
The same holds inside a block: extraction does not parse a way whose own
strings (tag keys, tag values, user name) cannot satisfy any way-taking
table's filter, so damage confined to such a way is not detected either. A
block counts in `processed_blocks` whether or not ways were left out of it.
Validate a snapshot once at ingest (an `index-nodes` build plus one conversion
that reads every element type with a filter that requires no tag, such as
`meta:version>=1`) rather than relying on each job to notice.

Each counter emits a record at `count: 0`, at counter-specific intervals, and a
final record when its phase ends. Parallel updates may arrive out of count
order; take the maximum. `count / total` is a fraction of that phase's work, not
of the whole run, and not an ETA: blocks differ widely in cost.

### Needed-nodes strategy

Where node coordinates come from, in order of preference:

1. `--node-cache-file`: a supplied persisted node cache always wins; the
   strategy is not attempted.
2. The needed-nodes strategy, when it applies and fits its memory budget.
3. A node cache built by `indexing_nodes`.

The strategy applies only to inputs whose header declares `Sort.Type_then_ID`
and whose layout Cosmo verified, when a table extracts ways or relations, and
not when `--node-cache <PATH>` or `--node-cache-file` is given. Output is the
same set of features as with a node cache. It writes no scratch file.

The scan does not parse the way blocks. It walks them and takes the node
references of every way whose own strings (tag keys, tag values, user name)
satisfy what the filters of the way-taking tables require of a block's string
table: every way a table selects, and possibly a few it does not (for
`highway=motorway`, a way that has a `highway` key and the value `motorway` on
some other tag). Extraction evaluates the filters themselves, so such a way
costs the coordinates kept for its nodes and nothing else. A way filter that
requires no string (`meta:version>=2`, `!name`), a way filter that tests
metadata while Cosmo is still establishing which metadata the input carries,
and a block that is not plainly encoded are scanned by parsing, as before.

By default it is attempted only where it is expected to be faster than
building a node cache: it reads the way section twice and gains what it does
not read of the node section. Before the scan Cosmo reads up to 32 evenly
spaced way blocks and, when no table emits node features and the first rule
below does not already decide, the first node ID of up to 256 evenly spaced
node blocks. It attempts the strategy when

- at most a quarter of the sampled way blocks can hold a way that some table's
  filter selects, judged by their string tables, or, when no table emits node
  features, that share of the way section's bytes is at most one eighth of the
  node section's bytes; or
- no table emits node features, the nodes of the candidate ways in the sampled
  blocks, scaled to the whole way section, fit the memory budget, and the node
  blocks estimated to hold none of them have at least 5/4 of the way section's
  bytes. The node blocks are estimated by placing the sampled ways' node IDs
  between the sampled first node IDs, and by assuming that each doubling of
  the number of way blocks adds node blocks at the rate seen between half the
  sample and all of it.

It is always attempted when no table takes ways by their own tags and only
relation member ways need nodes, and never when a way filter names no tag key
or value a block could lack. Nothing else is read before the decision: a
filter that is not attempted costs those samples, not a way scan. The decision
depends on the input, the filters and the memory budget only, not on the host
or on timing, and one `INFO` diagnostic states it with the counts, the section
sizes and the estimates. The estimates decide whether to try, never whether
the result is correct: the budget is enforced on what the scan measures.

When no table emits node features, the read of the node section decodes only
the node blocks that can hold a needed node: a block is left undecoded when no
needed ID lies between its first node ID and the first node ID of the next
block. `indexed_nodes` still counts coordinates kept, and is re-emitted with an
unchanged `count` while blocks are passed over. An `INFO` diagnostic gives the
number of blocks skipped.

This changes what is checked on an input that declares `Sort.Type_then_ID` but
is not sorted. The first node ID of every node block, and every node ID of
every decoded block (the last node block always is), are still checked to be
in ascending order, and a violation is handled as before: the same `input`
failure when the node cache Cosmo would otherwise have built requires sorted
IDs, otherwise every node block is read. Node IDs out of order strictly inside
a skipped block are not seen. With such a file a run without the strategy
fails with that `input` error while a run with it completes; a way node hidden
by such disorder is then counted in `missing_node_refs` and
`ways_with_missing_nodes` like any other absent node, never dropped silently.
Likewise the dense cache's "node ID exceeds `--node-cache-max-nodes`" failure
is reproduced from the IDs that were read, which on a sorted file include the
largest.

It runs after the pre-scan (which on such inputs is normally a short sample)
and after `scanning_relations`, whose result it uses, so the counters of those
phases keep their meaning. A run that abandons the strategy repeats neither.

`--selective-memory-mb <MiB>` (`COSMO_SELECTIVE_MEMORY_MB`, default 256) is the
budget for the memory the strategy itself holds. It is a fixed number, never
derived from host RAM, and it is anonymous memory: it counts in full against a
container memory limit. Counted against it:

- 17 bytes per distinct node referenced by a way the scan takes (a selected
  way, or one that only carries the strings the filters require, see above) or
  by a member way of a selected relation (ID, coordinates, presence bit), and
- the store of the member ways of selected relations, as allocated: the node
  refs of each way in a compact encoding (one to two bytes per ref for most
  ways, in buffers of up to 1 MiB) and about 20 to 40 bytes per way for the
  index.

Not counted: block decode buffers and feature batches in flight (as in every
run, proportional to `--jobs`), and the set of member way IDs from the relation
scan (the normal path holds the same set), and 8 bytes per way block holding a
way the scan takes.

The 17 bytes per node are what the strategy holds once the scan is over (the
ID and the coordinate store that the node read fills), so the budget is
checked against the final footprint before the coordinate store is allocated.
During the scan only the ID list exists, with duplicates: it is deduplicated
whenever it has doubled, so its contents stay within the counted node bytes
plus 2 MiB, and it grows by a quarter at a time, so the memory it occupies
stays within 1.25 times that plus 2 MiB, or about 2.25 times while it is being
reallocated. At the moment the strategy is abandoned it therefore holds at
most about 2.25 times the budget plus 5 MiB, all of which is released before
node indexing starts.

The decision is made from these measured counts only. As soon as they exceed
the budget the scan stops, nothing has been written to any output, and the run
continues with the node cache as if the strategy did not exist; an `INFO`
diagnostic says so. The hidden option `--selective <auto|on|off>`
(`COSMO_SELECTIVE`) forces the strategy off, or on with no budget (and
regardless of `--node-cache`), for benchmarking and comparison. A supplied
`--node-cache-file` wins even over `on`.

### `diagnostic`

`level` (`ERROR`, `WARN`, `INFO`, `DEBUG`, `TRACE`) and `fields` from tracing,
respecting `--verbose`/`RUST_LOG`. `fields` is an object; `fields.message` is
normally present. Numeric and boolean log fields are JSON numbers and booleans,
string fields are strings, and anything else is its debug rendering as a string.
Field names and message text are not an API and may contain local paths.

An invalid `RUST_LOG` directive does not fail the run and does not print plain
text: each rejected directive is reported as a `WARN` diagnostic with
`fields.directive`, and the remaining directives apply.

Not to be confused with `failed.diagnostics` below.

### `completed`

Terminal record of a successful `convert`; nothing is emitted after it.

- `format`: string, the canonical format name (`geojson`, `geojsonl`,
  `geoparquet`, `csv`, `maproulette`, `pmtiles`), which is not always the
  `--format` spelling: `--format parquet` reports `geoparquet` and
  `--format mvt` reports `pmtiles`.
- `elapsed_seconds`: number (fractional), processing and finalization time.
- `artifacts`: array with one entry per table, sorted by table name, including
  empty tables. Each has `table` (string), `path` (string or null), `features`
  (integer), and `bytes` (integer or null: size on disk after the writer
  closed). Paths retain the supplied path's relative/absolute convention.
  Streamed artifacts (`--output -`) have null `path` and `bytes`.
- `missing_node_refs`, `ways_with_missing_nodes`: integers, always present, both
  `0` for a run in which every way node was found. See
  [Missing way nodes](#missing-way-nodes).
- `missing_nodes`: `"shorten"`, `"drop"` or `"drop-areas"`, always present: the
  `--missing-nodes` policy the run used. `ways_dropped_missing_nodes`: integer,
  always present, `0` under `shorten`. See
  [Missing way nodes](#missing-way-nodes).
- `resources`: an object, always present, with the peak memory of the cosmo
  process. See [Peak memory](#peak-memory).

- `min_zoom`, `max_zoom`: integers, present only when `format` is `pmtiles`:
  the zoom range the run was asked to tile, from `convert --min-zoom` and
  `--max-zoom` (`COSMO_MIN_ZOOM`, `COSMO_MAX_ZOOM`; defaults 0 and 14, at most
  16). An archive's own header states the zooms that have tiles, which can
  start higher: see "PMTiles" in the README.
- `parquet_compression`: present only when `format` is `geoparquet`. The page
  compression of every table, in canonical spelling: `none`, `snappy`, or
  `zstd:<level>`. The default is `zstd:1`; a bare `--parquet-compression zstd`
  reports `zstd:3`.
  Set with `convert --parquet-compression none|snappy|zstd[:LEVEL]` or
  `COSMO_PARQUET_COMPRESSION`; levels are 1-22.
- `parquet_row_group_rows`: integer, present only when `format` is
  `geoparquet`. The most rows a row group of any table holds: every row group
  of a file has exactly this many rows, except the last one. The default is
  `131072`. Set with `convert --parquet-row-group-rows N` or
  `COSMO_PARQUET_ROW_GROUP_ROWS`; `N` is at least 1000. The value changes how
  the rows are divided into row groups, and with that the bytes of the file;
  the rows, their order and their values do not depend on it. A `completed`
  record of a GeoParquet run without this field was written by a development
  build from before the option, which always used `1048576`, as Cosmo 0.3.0
  did. `--parquet-row-group-rows 1048576` gives that row group layout, not
  those bytes: the default compression and the column encodings changed as
  well (the geometry and ID columns are stored without a dictionary), so
  every GeoParquet file differs in its bytes from those of 0.3.0 for any
  options, with identical rows.

```json
{"event":"completed","schema_version":1,"cosmo_version":"0.3.0","format":"geoparquet","elapsed_seconds":12.8,"artifacts":[{"table":"roads","path":"out/roads.parquet","features":39850,"bytes":4521984}],"missing_node_refs":0,"ways_with_missing_nodes":0,"missing_nodes":"drop","ways_dropped_missing_nodes":0,"parquet_compression":"zstd:1","parquet_row_group_rows":131072,"resources":{"peak_rss_bytes":63438848,"peak_rss_anon_bytes":41943040,"peak_rss_file_bytes":20971520,"peak_rss_shmem_bytes":0}}
```

A successful `index-nodes` also ends with `completed`, carrying
`elapsed_seconds`, `resources` and a `node_cache` object instead of
`format`/`artifacts`; see [Persisted node cache](#persisted-node-cache).

#### Peak memory

`resources` reports how much memory the process used, so that a caller can
size memory limits from real jobs. All values are bytes of resident memory of
the cosmo process itself.

| Field | Meaning |
|-------|---------|
| `peak_rss_bytes` | The highest resident set size the process reached: the kernel's own high-water mark (`VmHWM` in `/proc/self/status`), read once at the end. Not sampled, so no spike is missed. |
| `peak_rss_anon_bytes` | Highest sampled anonymous resident memory (`RssAnon`): heap and stacks, the part that cannot be reclaimed without swap. |
| `peak_rss_file_bytes` | Highest sampled file-backed resident memory (`RssFile`): the executable and any mapped files, including the pages of a memory-mapped node cache (`dense` mode, or a `--node-cache-file`) that were resident at the time. The kernel can reclaim these under memory pressure. |
| `peak_rss_shmem_bytes` | Highest sampled shared-memory resident memory (`RssShmem`); normally `0`. |

- The three `anon`/`file`/`shmem` values are **sampled** once a second and once
  more at the end, each keeping its own maximum. A spike shorter than a second
  can be missed, and a run shorter than a second is described by very few
  samples. The three maxima need not occur at the same moment, so their sum can
  exceed `peak_rss_bytes`.
- Every field is an integer or `null`. All four are `null` on platforms other
  than Linux. On Linux a field is `null` if it could not be read (for example a
  kernel that does not report the `Rss*` breakdown); reading memory never fails
  a run.
- The same object is in the manifest, which is the `completed` record.
- Memory of other processes is not included, and neither is page cache that is
  not mapped into the process (ordinary reads of the input, written outputs).

**Feature order.** Features are written to each output in input file order,
whatever the number of threads: the same input, configuration and Cosmo
version give the same bytes at any `--jobs`, on every run, in every output
format. Worker threads finish blocks out of order; the writer holds a block
back until the blocks before it are written. Order is the order of elements
in the PBF (nodes, then ways, then relations in a sorted file), not sorted by
any column.

There are **no checksums** of outputs in `completed` or the manifest. The service computes
digests of the artifacts it publishes.

#### Missing way nodes

An input can contain ways that reference nodes it does not contain (an extract
cut without complete ways, typically). Cosmo does not fail on them. What it
writes for such a way is chosen with
`convert --missing-nodes drop|shorten|drop-areas` (`COSMO_MISSING_NODES`); any
other value is `invalid_arguments`. The default is `drop`.

- `shorten`: a way is written from the nodes that were found, in
  order, or not at all when fewer than two remain or the remaining nodes no
  longer form a geometry its table accepts. Open or closed is judged from what
  remains (first coordinate equal to the last): a closed way that loses an
  inner node is still closed and is written with that corner missing; one that
  loses its closing node is an open way, written by a table that takes open
  ways and by no other.
- `drop`, the default: a way with at least one unresolved node reference is
  written to no table, whatever the table's geometry settings (lines,
  polygons, centroids).
- `drop-areas`: decided per table. A way with at least one unresolved node
  reference is not written to a table when (a) the way is closed, by its node
  references as they are in the input (first reference equal to the last, at
  least 4 references) or by what remains of it (first remaining coordinate
  equal to the last), and (b) the table's `closed_way` is not `linestring`
  (it is `polygon`, `centroid` or `false`). In every other case the way is
  written to that table exactly as under `shorten`. Consequences: no polygon
  and no closed-way centroid is built from a way with a missing node; a closed
  way that lost its closing node is not written as a line by a table's `way`
  setting unless that table has `closed_way: linestring`; an open way is
  shortened, also when the table writes its centroid (`way: centroid`). The
  second half of (a) covers an open way that passes through its first node
  again and loses the nodes after it: what remains is a ring, which `shorten`
  writes as a polygon and `drop-areas` does not.

- `missing_nodes`: the policy the run used, `"shorten"`, `"drop"` or
  `"drop-areas"`.
- `ways_with_missing_nodes`: the number of ways selected by at least one table's
  filter that had one or more node references Cosmo could not resolve. A way
  counts once, however many tables selected it, and whether it was then written
  shortened, dropped, or excluded by `--bbox`. The same under every policy.
- `missing_node_refs`: the unresolved node references of those ways, summed. A
  missing node that a way visits twice counts twice, and one that two ways
  share counts for each. The same under every policy.
- `ways_dropped_missing_nodes`: under `drop` and `drop-areas`, the number of
  those ways that the policy kept out of at least one table to which `shorten`
  would have written them (two or more nodes remain, they form a geometry the
  table accepts, and it passes `--bbox`): the features the policy cost,
  counted per way, not per table. Under `drop-areas` such a way can still be
  in another table, one with `closed_way: linestring`. Always `0` under
  `shorten`. Under `drop`,
  `ways_with_missing_nodes - ways_dropped_missing_nodes` is the number of
  affected ways that no policy writes.

Ways no table selected are never looked up and are not counted. Relations are
not part of these totals and do not depend on the policy: under each, a
relation is skipped whole when a member way with role `outer`, `inner` or no
role is not in the input, or has a node that is not in the input, and the
number of skipped relations is reported per reason (`missing way`, `missing
node`, ...) as `WARN` diagnostics. Member ways with any other role are not
part of the geometry and are not looked up.

When the totals are non-zero, exactly one `WARN` diagnostic summarizing them is
emitted at the end of `extracting_features`; its message contains the two
totals (under `drop` and `drop-areas` also `ways_dropped_missing_nodes`) and no path. (The first
few affected ways are also reported one by one, with their IDs, as before.)
Prefer the fields to parsing the message.

The totals and the output do not depend on the node cache: sparse, compact,
dense, memory, a persisted cache (`--node-cache-file`) and the needed-nodes
strategy all report a node that is not in the input as missing, so the same
input, filters and policy give the same numbers and the same output bytes in
every mode, at any `--jobs`. A nodes-only run looks up no way nodes and reports
`0` for the three counts.

`missing_node_refs` and `ways_with_missing_nodes`, and later `missing_nodes`
and `ways_dropped_missing_nodes`, were added within schema version 1; consumers
ignore unknown fields, so a consumer that predates them is unaffected.

Before the option existed every run behaved as `shorten` does. The default is
now `drop`, so a run without `--missing-nodes` on an input with missing way
nodes writes fewer features than it did (`ways_dropped_missing_nodes` says how
many ways); on an input without them the output is the same bytes. A service
that needs the earlier output passes `--missing-nodes shorten`, and one that
depends on a particular policy passes it explicitly and checks `missing_nodes`
in `completed`.

A service that must work with engines from before the option can detect it:
`cosmo convert --help` lists `--missing-nodes` at the start of a line when the
engine supports it. That listing is part of this contract; the option will not
be hidden or renamed within schema version 1.

### `failed`

Terminal record of an unsuccessful run.

```json
{"event":"failed","code":"validation_failed","class":"input","retryable":false,"message":"CLI: Failed to compile filter config: Unknown mapping: nope","diagnostics":[{"message":"Unknown mapping: nope","table":"trees","column":"kind"}],"schema_version":1,"cosmo_version":"0.3.0"}
```

- `code`: which stage reported the failure (table below).
- `class`: why it failed, for retry decisions.
- `retryable`: `true` exactly when `class` is `environment`. It says the cause
  is a condition of the machine, not that an unchanged retry will succeed.
  **Codes that must not be retried unchanged**, although `retryable` is
  `true`: `node_cache_unusable` (rebuild or drop the cache file first) and
  `out_of_memory` (raise the memory limit, lower `--jobs`, or change the node
  cache mode first). This list is complete for schema version 1; a code added
  to it later is announced in the changelog. Key retry policy for these on
  `code`, not on `retryable`.
- `message`: human-readable. Not an API; may contain local paths. Do not relay
  it to end users of a hosted service.
- `diagnostics`: present only when the filter configuration is invalid; see
  below.

| `class` | Meaning | Retry guidance |
|---|---|---|
| `input` | Deterministic for the same arguments, configuration, and input file: rejected arguments, invalid configuration, malformed, truncated, or unsupported PBF or Mosaic content, input that the chosen options cannot process (e.g. unsorted node IDs with `--node-cache-mode sparse` or `compact`). | Never retry unchanged. Report to whoever supplied the request. |
| `environment` | A condition of the machine: I/O errors, disk full, permissions, missing files or directories, temp/cache directory problems, manifest publication. | Retry may succeed once the condition is fixed. Use a fresh attempt directory, back off, and bound the number of attempts: a path that never appears stays `environment` forever. |
| `internal` | Unclassified, including panics. Treat as a Cosmo bug. | Do not retry automatically. Capture the message and the pinned executable version. |

Classification is derived from typed errors, never from message text. Anything
Cosmo cannot positively classify is `internal`, so `internal` does not prove a
bug, but `input` and `environment` are deliberate.

| `code` | Exit | When | `class` |
|---|---|---|---|
| `invalid_arguments` | 2 | Clap rejected the command line (unknown option, missing/invalid value). | always `input` |
| `validation_failed` | 1 | `validate` failed. | `input`, with `diagnostics`; `environment` when the filters file is missing or cannot be read |
| `conversion_failed` | 1 | `convert` failed at any point after argument parsing. | any |
| `indexing_failed` | 1 | `index-nodes` failed at any point after argument parsing. | any |
| `node_cache_unusable` | 1 | The persisted node cache file given to `convert --node-cache-file` or `index-nodes --verify` cannot be used: missing, unreadable, truncated, corrupt, unsupported version or layout, or built from a different input. Takes precedence over the two codes above. | always `environment` |
| `internal_error` | 101 | A panic. | always `internal` |
| `out_of_memory` | killed by `SIGABRT` | An allocation failed and the process aborted. Best effort; see [Out of memory](#out-of-memory). | always `environment` |

`conversion_failed` covers several things that `class` distinguishes:

- Usage errors that are only detectable after parsing are `input`: output format
  not detectable from the extension, `--geoparquet-version`, `--parquet-compression` or
  `--parquet-row-group-rows` with a non-GeoParquet
  format, a format that cannot be written to stdout, multi-table output to
  stdout, an output path that is not valid UTF-8, a manifest that is `-`, already
  exists, or aliases a path this run writes. All are rejected before any output
  is created.
- An invalid filter configuration is `input` and carries `diagnostics`, exactly
  as `validate` would report it.
- A configuration that is valid in general but not for the requested output is
  `input` with `diagnostics` too, although `validate` (which does not know the
  format) accepts it. Today that is a GeoParquet column named `geometry`, or
  `properties` together with `--all-tags`.
- A missing input file, a missing or unreadable filters file, a missing or
  unwritable output or manifest directory, an output path that exists but is not
  a directory, and running out of disk space while a node cache or an output
  is written are `environment`.
- A `--node-cache-file` that is missing, unreadable, truncated, corrupt, of an
  unsupported version, or built from a different input is not
  `conversion_failed` but `node_cache_unusable`, class `environment`: the file
  is provisioned by the operator, not by the request. The run fails before any
  output is created (an existing output file is not touched) and before any
  pass over the input, and never falls back to building a cache. Retrying
  cannot succeed until the file is rebuilt, so treat this code as "this input's
  cache is unavailable" rather than backing off and retrying.

#### `failed.diagnostics`

An array of objects describing what is wrong with the filter configuration,
intended to be shown to the person who wrote the YAML. Cosmo stops at the first
problem, so today the array has one entry; consumers must accept more.

| Field | Type | Presence |
|---|---|---|
| `message` | string | always |
| `table` | string | when the problem belongs to a table |
| `column` | string | when the problem belongs to an output column (its `name`) |
| `mapping` | string | when the problem belongs to a named mapping |
| `line` | integer, 1-based | YAML syntax/structure errors only |
| `column_number` | integer, 1-based | YAML syntax/structure errors only |

Fields that do not apply are omitted, not null. `line`/`column_number` locate a
position in the filters file; filter-expression and column errors currently
carry `table`/`column` but no position.

**Guarantee:** `diagnostics[].message` never contains the filters file path or
any other filesystem path of the machine Cosmo ran on. It is built only from
parser/compiler output and from the configuration's own content (it may quote
table names, expressions, and values the author wrote). The top-level `message`
makes no such promise.

## Exit status and terminal records

Exit codes: 0 = success, 1 = validation/conversion failure, 2 = CLI usage error,
101 = panic; death by `SIGABRT` after a failed allocation (below). A successful run ends with `validated` or `completed`; a failed run
ends with exactly one `failed`, and nothing is emitted after a terminal record.

With `--json-events` a panic on any thread is reported as `failed`/
`internal_error` instead of Rust's plain-text panic message, and the process
then exits immediately with status 101 without unwinding. Because nothing is
cleaned up on that path, a panic may leave behind temporary files (node cache
files in the temp directory, the `--node-cache` file, a `.cosmo-nodecache-*`
file next to the `index-nodes` output) and partial outputs. The
caller owns scratch cleanup: give each attempt its own output directory and
`TMPDIR`, and remove both after a failed attempt.

### Out of memory

When an allocation fails (typically under a memory limit that refuses the
request, such as `RLIMIT_DATA`/`RLIMIT_AS`), the Rust runtime aborts the
process. With `--json-events` Cosmo then writes, on a best-effort basis, this
record immediately before it dies:

```json
{"event":"failed","code":"out_of_memory","class":"environment","retryable":true,"message":"memory allocation failed; the process aborted","schema_version":1,"cosmo_version":"0.3.0"}
```

What a consumer can rely on, and what it cannot:

- **The exit status is unchanged: the process is killed by `SIGABRT`** (a shell
  reports 134), not exit 1. There is no `completed` record and no manifest;
  partial outputs and scratch files may remain, as after a panic.
- The record is fixed text prepared at build time and written from a signal
  handler with one `write(2)`; it carries no size or location. `message` is
  always the text above.
- **It is preceded by a newline**, so a line another thread had only partly
  written does not run into it. Expect an empty line, or one truncated line,
  directly before the record. The Rust runtime's own plain-text line
  (`memory allocation of N bytes failed`, followed on some platforms by a
  `note: run with RUST_BACKTRACE=1 ...` line) and, on some platforms, lines
  from the C allocator are written before it as well. Skip lines that do not
  parse, as for any other stray output.
- It is normally the last line of stderr. A record that another thread was
  already writing at that instant can land after it; when the process died by
  `SIGABRT`, treat an `out_of_memory` record among the last lines as the
  terminal record.
- `retryable` is `true` because the class is `environment` and `retryable` is
  derived from the class. **A retry under the same memory limit will fail
  again**: raise the limit, lower `--jobs`, or change the node cache mode
  first. Treat this code like `node_cache_unusable`: do not back off and
  retry unchanged.
- Absence of the record proves nothing. It is **not** emitted when
  - the kernel kills the process (`SIGKILL` from a cgroup or system OOM
    killer): nothing can be written then, and this is the usual outcome under
    a container memory limit, where allocations succeed and touching the
    memory is what fails;
  - the failure is not a failed heap allocation of Rust code: a memory map
    that cannot be created or grown, or an I/O error on one (these are ordinary
    `failed` records or a bus error), a stack overflow (`SIGSEGV`), a thread
    that cannot be started, or an allocation inside a C library (zlib, zstd,
    libdeflate), which reports an error to its caller instead;
  - Rust code handles the failed allocation itself instead of aborting;
  - stderr is closed, or the platform is not Unix.
- A `SIGABRT` with any other cause is not reported as `out_of_memory`, with
  one imprecision: Cosmo remembers the thread whose allocation last failed
  and reports when that same thread aborts. If that thread survived a failed
  allocation (a fallible request) and aborts later for another reason, or an
  external `kill -ABRT` happens to be delivered to it, the record is written
  although memory was not the cause. Nothing in Cosmo's own code allocates
  fallibly today, so this needs a dependency to do so first.

Without `--json-events` nothing is installed and the behaviour is the Rust
default: the plain-text line and `SIGABRT`.

This code was added within schema version 1; a consumer that predates it sees
an unknown `code` with a known `class` and the same signal exit as before.

Process termination by signal, aborts, or a closed
stderr pipe may prevent a terminal record. Always inspect the exit status; event
delivery alone is not proof of success. The worker should map signals, timeouts,
and missing manifests to its own job errors.

Known limitation: Cosmo routes its own output through the event stream, but does
not audit third-party libraries. A dependency that writes directly to stderr
would produce a non-JSON line. Consumers should skip lines that do not parse
rather than fail the job on them. One case is known and deliberate: an
`out_of_memory` abort is always preceded by the Rust runtime's plain-text line
`memory allocation of N bytes failed` (see [Out of memory](#out-of-memory)).

## Manifest

`--manifest PATH` publishes the same `completed` object as a JSON file after all
sinks finalize and close. The file holds the same fields and values as the
record (including `event`, `schema_version` and `cosmo_version`), but
pretty-printed over several lines and ending in a newline: parse the whole
file as one JSON document. `--manifest` does not need `--json-events`. The
path is validated before any work starts:

- it must not be `-` and must not already exist;
- its parent directory must exist and be writable;
- after resolving symlinks, it must not equal an output file, the output path
  itself (the multi-table output directory), or the `--node-cache` path.

A dangling symlink at the manifest path counts as "already exists". In a
fresh-directory-per-attempt model the caller must create the manifest's parent
directory before starting Cosmo; a missing parent is an `environment` failure.

Other aliases are not detected up front and surface late, at publication, after
the conversion has run: a hard link, a name that differs from an output only by
case on a case-insensitive filesystem, or a file something else created at the
manifest path during the run. Publication then finds the destination occupied
and fails with class `input` (the same command would collide again); any other
publication failure is `environment`. Publication writes a temporary file
(`.cosmo-manifest-*`) in the manifest's directory only after the conversion has
succeeded, then persists it atomically without clobbering. No temporary file
exists during the conversion, so a killed process leaves none behind unless it
is killed during publication itself. The manifest is created with ordinary file
permissions (`0666` filtered by the umask), like the outputs.

Failed conversions have no new manifest, but may leave partial output files. Do
not reuse attempt directories. A manifest publication failure makes the command
fail even if data files exist.

The manifest is a completion record, not a durability proof: the manifest file
itself is synced before it is published, but output data files are not
fsynced. A service that needs durability across power loss must sync or
re-verify the artifacts itself.

## Paths and table names

Multi-table output uses a directory containing `<table>.<extension>`; a single
table uses the supplied file and its name is never used as a file name. When a
configuration defines more than one table, names are validated at compile time
(`validate` and `convert`): a name must be non-empty, must not be `.` or `..`,
must not contain `/`, `\`, or NUL, and no two names may differ only by simple
case (compared after Unicode lowercasing). This keeps every table's file inside
the output directory. It does not predict every filesystem's folding rules:
names that collide only under Unicode normalization or full case folding (for
example `straße`/`STRASSE`, or NFC vs NFD forms) can still share one file on a
case-insensitive or normalizing filesystem, and the run reports success.
Single-table configurations have no name restriction. Other characters are
allowed; a service with stricter filename rules should apply them itself.
Column names must be unique within a table. Pass an argument vector
rather than a shell command, and control all filesystem paths. Output paths must
be valid UTF-8 whenever `--json-events` or `--manifest` is used.

Dataset timestamps, checksums, storage URLs, and retention belong to the service.
The service should pin both executable version and digest: development builds
may share a package version while implementing different contracts.

## Input integrity

Cosmo does not verify that the input is complete. PBF is a plain sequence of
blobs with no trailer or total count, so a file truncated exactly at a blob
boundary, or an empty file, converts "successfully" with fewer (or zero)
features and a normal `completed` record. Only truncation inside a blob body is
detected (class `input`). The service must verify the input's size or digest
against its source before trusting the result.

## Coordinate precision

Mosaic stores point and vertex coordinates at 1e-7 degrees. Cosmo uses that
precision for both. PBF input may encode finer coordinates.

Coordinates are converted from the PBF's integers (nanodegrees: `offset +
granularity x raw`) and never pass through a lossy intermediate:

- A point feature gets the double nearest to its nanodegree value (one
  correctly rounded division by 1e9).
- Node caches (every `--node-cache-mode`, a `--node-cache-file`, and the
  needed-nodes strategy) hold integers in units of 1e-7 degrees, computed from
  the PBF's integers in integer arithmetic. A way or relation vertex is the
  double nearest to that value.

At the default granularity (100, with offsets that are multiples of 100
nanodegrees: every ordinary OSM extract and planet file) both are the double
nearest to the same decimal number with at most 7 decimals. The same node
therefore has bit-identical coordinates as a point and as a vertex, and text
formats write at most 7 decimals.

A block whose granularity or offsets are not multiples of 100 nanodegrees can
hold coordinates finer than 1e-7 degrees. Point features keep them. For way
and relation geometry they are rounded to the nearest 1e-7 degrees (a
coordinate exactly halfway goes away from zero), so a vertex can differ from
the point feature of the same node by up to 5e-8 degrees. The run that reads
the node coordinates emits exactly one `WARN` diagnostic whose message contains
`coordinates finer than 1e-7 degrees are rounded for way and relation
geometry`: a `convert` that builds its own cache or uses the needed-nodes
strategy, or the `index-nodes` that builds a persisted cache. A `convert` that
only opens a `--node-cache-file` does not repeat it.

## Persisted node cache

For PBF inputs, Cosmo can build a node cache in scratch space to extract ways
and relations. Build the cache once to reuse it across runs on the same
immutable PBF:

```sh
cosmo --json-events index-nodes --input region.osm.pbf --output region.nodecache
cosmo --json-events convert --input region.osm.pbf --node-cache-file region.nodecache ...
```

### Building: `index-nodes`

- `--input PATH`: the PBF. Its node IDs must not decrease in file order (any
  `osmium sort`ed file; class `input` otherwise).
- `--output PATH`: the cache file. It is written to a temporary sibling
  (`.cosmo-nodecache-*`, same directory, so that directory must be writable and
  have room for the file), synced, and renamed into place. The destination never
  holds a partial file. An existing destination is replaced atomically;
  processes that have the old file open keep reading the old file. The file
  gets ordinary permissions (`0666` filtered by the umask).
- `--input-sha256`: also compute the SHA-256 of the whole input (as `sha256sum`
  prints it), store it in the file, and report it. Opt-in because it reads the
  entire input once more; it is for the operator's own bookkeeping and is never
  checked by `convert`.
- `--jobs N`: worker threads.
- `--layout sparse|compressed` (default `sparse`): how the file stores nodes.
  `sparse` is a sorted array of 16 bytes per node. `compressed` packs nodes in
  blocks behind a block index; the file is roughly a third of the size (it
  depends on the data) and every lookup returns exactly the coordinates the
  sparse layout returns, so job output does not depend on the layout. The
  compressed layout additionally requires node IDs to be strictly increasing:
  an input in which a node ID repeats is class `input`.
- `--codec for|delta` (default `for`) and `--block-size NODES` (default `64`,
  1 to 1024): the block encoding of the compressed layout. `for` (frame of
  reference) reads a node directly inside its block; `delta` is smaller and
  decodes a block from its start on every lookup, so lookups cost more. Both
  need `--layout compressed`; given without it the build fails with
  `indexing_failed`, class `input`. They are recorded in the file: `convert`
  takes no layout options.

The sparse file is 4096 bytes plus 16 bytes per node. A file in either layout
contains no timestamps or paths: the same input and options give identical
bytes with the same Cosmo version. While a compressed file is being built, a
second, unnamed temporary file holds its block index in the same directory
(16 bytes per block). The build emits the `indexing_nodes` phase,
`indexed_nodes` progress with a `null` total, and ends with:

```json
{"event":"completed","elapsed_seconds":41.2,"node_cache":{"path":"region.nodecache","bytes":49908096,"format_version":1,"layout":"sparse","codec":null,"block_size":null,"file_sha256":"<64 hex>","node_count":3119000,"max_node_id":12345678901,"input_bytes":123456789,"input_sample_digest":"<64 hex>","input_sha256":null},"resources":{"peak_rss_bytes":212860928,"peak_rss_anon_bytes":158334976,"peak_rss_file_bytes":52428800,"peak_rss_shmem_bytes":0},"schema_version":1,"cosmo_version":"0.3.0"}
```

`path` is the `--output` path as given, `bytes` the size of the cache file,
`format_version` the version of the file format (integer, currently `1`),
`node_count` the number of nodes stored and `max_node_id` the largest node ID
(integers). `layout` is `sparse` or `compressed`; `codec` (`for` or `delta`)
and `block_size` (integer) describe a compressed file and are `null` for a
sparse one.
`file_sha256` is the SHA-256 of the published cache file, as `sha256sum`
prints it: store it at ingest and compare it later with any tool. (The build
reads the finished file back once to compute it, before the rename.)
`input_bytes` and `input_sample_digest` are the identity recorded in the file
(below); `input_sha256` is `null` unless `--input-sha256` was given. Without
`--json-events` the `node_cache` object is printed to stdout. Failures use code
`indexing_failed` with the usual classes.

### Checking: `index-nodes --verify FILE`

```sh
cosmo --json-events index-nodes --input region.osm.pbf --verify region.nodecache
```

Runs exactly the verification `convert --node-cache-file` performs before a job
(below), and nothing else: both files are opened read-only, nothing is created
or written anywhere, and the cost does not depend on file size. `--verify`
replaces `--output` and cannot be combined with it, with `--input-sha256`, or
with the layout options (the layout is read from the file).

On success it emits no phases or progress and ends with the same `completed`
record as a build: `node_cache` describes the file as its header records it
(`path` is the `--verify` path; `input_sha256` is the digest stored at build
time, or `null`; it is reported, not recomputed; `file_sha256` is `null`,
because the file is not read). On failure it ends with
`failed`, code `node_cache_unusable`, class `environment`, and the same message
a job would get. A missing input file is `indexing_failed`/`environment`.

### Full verification: `index-nodes --verify FILE --full`

```sh
cosmo --json-events index-nodes --input region.osm.pbf --verify region.nodecache --full
```

For ingest and after copying a cache file between hosts, not per job: it reads
the whole file (through a read-only mapping, on `--jobs` threads), so its cost
is proportional to the file size. Nothing is created or written. It

1. runs the check above;
2. walks the payload. Sparse: node IDs strictly increase from entry to entry.
   Compressed: every block decodes to exactly the node count and byte length
   the block index and header give it; node IDs strictly increase within and
   across blocks, starting at the header's minimum and ending at its maximum;
   every block index entry, top-level index entry and the index sentinel agree
   with the blocks they point at; the bytes the writer leaves zero after the
   data are zero; and the stored nodes are found again by the lookup code
   jobs use;
3. computes the SHA-256 of the whole cache file.

On success the `completed` record is the one the build emitted, including
`file_sha256` (now computed from the file as it is, not read from anywhere:
the file does not contain its own digest). On failure it ends with `failed`,
code `node_cache_unusable`, class `environment`; the message is
`... failed full verification: ` followed by what is wrong and where, e.g.
`block 19: its offsets in the block index are out of order or beyond the data`
or `entry 1001: its node ID is not above the previous entry's`. Blocks and
entries are numbered from 0; no node IDs or coordinates are printed. No digest
is reported for a file that fails. `--full` is only valid with `--verify`.

A sparse file built from an input in which a node ID repeats builds and works
(as before) but fails `--full`: its entries are not strictly increasing.

### Using: `convert --node-cache-file PATH`

- The file is opened read-only and memory-mapped shared; Cosmo never writes,
  locks, or creates anything at or next to it, so it can live on a read-only
  mount. Concurrent runs mapping the same file share its pages in the page
  cache.
- No node cache is built: nothing is written under `TMPDIR` for nodes, and the
  `prescanning_nodes` and `indexing_nodes` phases do not run.
  `--node-cache-mode`, `--node-cache`, and `--node-cache-max-nodes` are ignored.
- Output is the same as with `--node-cache-mode sparse`, whatever the layout
  of the file (lookups return the same coordinates, and a node missing from
  the input is missing, as in every other mode).
- When a table enables relation geometry, the member ways of the selected
  relations are still read from the input and held in memory, as before. On an
  input sorted by type only the way section is read for this.
- The file is verified whenever the option is given, even if the configured
  tables turn out not to need node coordinates.

**Verification at open** costs the same for any input size (a few MiB of reads)
and happens before any output is created. The run fails with code
`node_cache_unusable`, class `environment`, unless all of the following hold:

1. the file starts with the cache magic, has a supported format version and
   layout, and its header checksum matches (a compressed file has a second
   checksum over its layout fields, and a supported codec and block size);
2. its length is exactly header plus the payload the header describes (so a
   truncated or over-long file is rejected); for a compressed file the sections
   must also be exactly where the node count and block size put them;
3. sparse: its first and last entries agree with the header's maximum node ID;
   compressed: the first and last block index entries agree with the header,
   and the minimum and maximum node IDs are found in their blocks;
4. the input has the recorded byte length;
5. the input has the recorded sample digest: SHA-256 over the input length and
   a fixed sample of its bytes: the whole file up to 8 MiB, otherwise the first
   1 MiB, 64 windows of 64 KiB spread evenly over the interior, and the last
   1 MiB.

Neither modification times nor paths are part of the identity; a copy or rename
of the same input matches. The failure `message` states the expected and found
length and sample digest. It is for operator logs only.

**What each level of checking catches.**

| Check | Cost | Catches | Does not catch |
|---|---|---|---|
| Open (`convert --node-cache-file`, `--verify`) | O(1), a few MiB of reads | truncation or extra bytes, a damaged or foreign header, an unsupported version/layout/codec, a cache built from another input, damage to the first or last entry or to the ends of the block index | anything else inside the payload |
| `--verify --full` | reads the whole file | additionally, structural damage anywhere: entries or blocks out of order, a block whose length, field widths or ID encoding contradict the index, damaged index or top-level entries | damage that leaves the structure valid: a flipped bit inside a coordinate, or inside a node ID that still sorts between its neighbours |
| `file_sha256` from `--full` (or `sha256sum`) compared with the value the build reported | same read | any change to the file at all | nothing, provided the stored digest is trustworthy |

So the complete check after a copy is `--verify --full` plus comparing its
`file_sha256` with the stored one; `--full` alone cannot see a coordinate that
changed. Jobs run only the first row.

**Late failure.** A corrupt block found by a lookup during a job (compressed
layout only, next paragraph) ends the run with `failed`, code
`node_cache_unusable`, class `environment`, after the `extracting_features`
phase: there is no `finalizing_outputs` phase, no `completed` record and no
manifest, and output files written so far may exist and are not valid results
(remove the attempt directory, as for any failed attempt).

**What this does not prove.** The sample digest is not a content hash: an input
of identical length that differs only outside the sampled windows is accepted.
Snapshots from different days differ in length and throughout, so they are
caught; an input corrupted in place may not be. Payload bytes of the cache are
not read at open, so bit rot inside a cache file of the right length is not
detected then. With the sparse layout it is never detected. With the compressed
layout a lookup checks the block it reads against the block index and the
block's own header; a contradiction (not every flipped bit is one) makes that
lookup answer "node missing", is logged once, and fails the run after
extraction with `node_cache_unusable`, class `environment`: outputs written so
far are incomplete, are not finalized, and no manifest is written. This is the
one case in which `node_cache_unusable` arrives after phases have run and
output files exist. The service should run `--verify --full` and compare
`file_sha256` wherever it stores or receives a cache file, verify the input's
full digest likewise, and must never modify or truncate a cache file that running jobs
may have mapped (replace by rename instead): truncating a mapped file kills its
readers with a bus error.

A cache file is tied to its format version. A Cosmo that does not support the
file's version rejects it (`node_cache_unusable`); rebuild caches when upgrading across
a format change. Version 1 has two layouts: `sparse` (sorted array, binary
search) and `compressed` (bit-packed blocks, block index), told apart by a
header field. A Cosmo that predates the compressed layout rejects such a file
(`node_cache_unusable`, "unsupported node cache layout kind 3") rather than
misreading it, so build compressed files only once every Cosmo that will read
them supports the layout. Sparse files are unchanged and readable by both.

### Per-run cache modes: `--node-cache-mode sparse|compact`

Without `--node-cache-file`, a run that extracts ways or relations builds its
own node cache during `indexing_nodes` and deletes it when it ends. For a
sorted input that is a temporary file under `TMPDIR`, in one of two forms:

- `sparse`: 16 bytes per node.
- `compact`: the compressed layout of the persisted cache file (frame of
  reference, blocks of 64 nodes; about 6 bytes per node, depending on the
  data), without a header or input identity. While it is written, a second,
  unnamed temporary file under `TMPDIR` holds its block index (16 bytes per
  64 nodes).

Both give the same output, phases, and counters (`indexed_nodes` counts every
node read, in either mode). The file's pages are charged to the job that wrote
it, so the smaller file is also the smaller working set under a memory limit.
`auto` selects `compact` instead of `sparse` when the sparse file would be
512 MiB or more (about 33.5 million nodes), and `sparse` below that; the choice
depends only on the input, never on the host. Size a memory limit for a
cache-less job from the mode `auto` will pick: 16 bytes per node for `sparse`,
about 6 bytes per node for `compact` (measured 5.9 on a United States
extract), plus the job's own memory.

Both need node IDs that do not decrease in file order; the first node that does
fails the run with `conversion_failed`, class `input` ("Node IDs are out of
order for compact cache; run `osmium sort` ..."). A node ID that repeats is
accepted by both. `compact` then keeps the coordinates of its last occurrence;
`sparse` keeps all occurrences and answers with one of them, not predictably
the first or the last, so for such an input (not a valid OSM extract) the two
modes may place that node differently.

A lookup in the compact cache checks the block it reads against the block
index, as for a compressed cache file. A contradiction there means the
temporary file changed after this process wrote it: the run ends after
`extracting_features` with `conversion_failed`, class `environment` (not
`node_cache_unusable`: there is no file to rebuild), no `finalizing_outputs`,
no `completed`, no manifest. Retry with a fresh scratch directory.

### `--node-cache PATH` is not this

`--node-cache PATH` only chooses where a per-run *dense* cache is placed:

- It is ignored by the sparse, compact and memory modes (including when `auto`
  selects them).
- The file at that path is created or truncated at the start of every run and
  fully rewritten during `indexing_nodes`. An existing file is never read.
- The file has no header, version, or record of which input produced it, and it
  is not deleted when the run ends. It holds 8 bytes per node ID in blocks
  of 256 consecutive IDs, and only the blocks that contain a node are stored
  (the table locating them is kept in memory, so the file cannot be read back
  on its own). Free space is not checked up front, because the size of the
  file depends on which blocks receive nodes; running out of space is a
  write error during `indexing_nodes`, class `environment`. A node ID above
  the dense limit (`--node-cache-max-nodes`, or the pre-scanned maximum node
  ID in auto mode) is class `input`.
- Without `--node-cache`, per-run caches are temporary files that are removed
  on exit.

Consequently, do not share a `--node-cache` path between concurrent runs, and
do not treat a leftover `--node-cache` file as valid for any input.
