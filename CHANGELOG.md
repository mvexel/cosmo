# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project follows pre-1.0 semantic versioning.

## [Unreleased]

Entries marked **BREAKING** change what a default run writes; entries marked **Output change** change output bytes but not the rows, their order or their values, or change them only as described.

### Added

- `convert --input FILE.mosaic` reads Mosaic 1.0 snapshots directly on Unix.
  The reader pins one snapshot generation, uses inline coordinates, and writes
  features in tile order. Existing YAML filters and all output formats work with
  Mosaic input. `--bbox` skips disjoint tiles when the configuration omits
  closed-way centroids. Node-cache options are for PBF runs, and Mosaic
  inputs reject `--node-cache-file`. With `--json-events`, the
  `processed_blocks` counter tracks decoded Mosaic feature blocks.
- PMTiles output: `--format pmtiles` (alias `mvt`; detected from `.pmtiles`) writes a PMTiles v3 archive of Mapbox Vector Tiles per table, with one layer named after the table and the table's columns as attributes. `--min-zoom` and `--max-zoom` (`COSMO_MIN_ZOOM`, `COSMO_MAX_ZOOM`; defaults 0 and 14, at most 16) set the zoom range, reported as `min_zoom` and `max_zoom` in the `completed` record and the manifest. Features are written in full at the maximum zoom and generalized below it; there is no tile size limit. Tile records are sorted in compressed files in the temporary directory, so a run needs scratch space there, about the size of the archive. See "PMTiles" in the README.
- Subprocess integration contract for running Cosmo from a service or worker, documented in `docs/service-contract.md`:
  - `--json-events` writes versioned newline-delimited JSON to stderr: `phase`, `progress`, `diagnostic`, and a terminal `validated`, `completed`, or `failed` record.
  - `convert --manifest PATH` atomically publishes the `completed` record as a file, without clobbering, after all outputs are closed.
  - `failed` records carry a stable `code`, a `class` (`input`, `environment`, `internal`) derived from typed errors, and `retryable`.
  - Invalid filter configurations add path-free `diagnostics` with `table`, `column`, `mapping`, and YAML `line`/`column_number` where known.
  - `progress` records carry a stable `counter_id`, a `unit`, and a `total` when an earlier pass already established it.
  - `completed` and the manifest carry a `resources` object with the peak memory of the process (`peak_rss_bytes` and its anonymous, file-backed and shared parts; `null` on platforms other than Linux).
  - With `--json-events`, a panic is reported as a `failed` record with code `internal_error` and the process exits immediately with status 101.
  - With `--json-events`, an allocation failure that aborts the process is reported, on a best-effort basis, as a `failed` record with code `out_of_memory`, class `environment`, written just before the process dies by `SIGABRT` as before. Not possible when the kernel kills the process (`SIGKILL`).
- Persisted node cache. `cosmo index-nodes --input FILE --output CACHE` builds a node cache file for a sorted input once, and `convert --node-cache-file CACHE` (`COSMO_NODE_CACHE_FILE`) opens it read-only instead of building a cache for every run. The file records the length and a sampled digest of its input; `convert` verifies it before creating any output and fails with the new code `node_cache_unusable` (class `environment`) rather than rebuilding. `index-nodes --layout compressed` (with `--codec for|delta` and `--block-size`) writes a file about a third of the size with the same lookups; `--input-sha256` records the digest of the whole input; `index-nodes --verify CACHE` runs the check `convert` runs and `--verify CACHE --full` reads the whole file and reports its SHA-256. See "Persisted node cache" in `docs/service-contract.md`.
- `--node-cache-mode compact`: a per-run node cache with the input rules and answers of `sparse` (sorted node IDs) in a temporary file about a third of the size, about 6 bytes per node instead of 16.
- Needed-nodes strategy for inputs whose header declares `Sort.Type_then_ID`: when the filters select few enough ways, Cosmo keeps only the coordinates of the nodes those ways and relation members use in memory, reads only the node blocks that can hold them, and builds no node cache and no scratch file. It is attempted automatically where a sample of the input shows it to be cheaper than a node cache, within a fixed memory budget set by `convert --selective-memory-mb MiB` (`COSMO_SELECTIVE_MEMORY_MB`, default 256); when the budget is exceeded the run continues with a node cache before anything is written. Output is the same as with a node cache. Consequence for an input that declares the sort order but is not sorted: node IDs out of order strictly inside a node block the strategy skips go undetected, so such a run can complete where a run with a node cache fails with an input error, and a way node hidden that way is reported as missing. The rules are in "Needed-nodes strategy" in `docs/service-contract.md`.
- `convert --missing-nodes drop|shorten|drop-areas` (`COSMO_MISSING_NODES`) chooses what happens to a way that references nodes the input does not contain, as in an extract cut without complete ways. `drop`, the default (see Changed), writes no feature for such a way, in any table and for any geometry setting. `shorten` is the behaviour and output of earlier versions: the way is built from the nodes that remain. `drop-areas` shortens lines and withholds areas: a way with a missing node is not written to a table when the way is closed (by its node references in the input: first equal to last, at least four; or by what remains of it) and the table's `closed_way` is not `linestring`, and is written as under `shorten` otherwise. Multipolygon relations with a missing member way or node are skipped whole under every policy, as before. See "Ways with missing nodes" in the README.
- Missing way nodes are reported per run: one summary warning at the end of extraction, and in the `completed` record and the manifest the fields `ways_with_missing_nodes` and `missing_node_refs` (the same under every policy), `missing_nodes` (the policy used) and `ways_dropped_missing_nodes` (ways that `drop` or `drop-areas` left out of at least one table to which `shorten` would have written them; `0` under `shorten`). All four are always present.
- `convert --parquet-compression none|snappy|zstd|zstd:LEVEL` (`COSMO_PARQUET_COMPRESSION`; levels 1-22, bare `zstd` is level 3) sets the page compression of GeoParquet output, for every table. The default is `zstd:1` (see Changed). The `completed` record and the manifest report it as `parquet_compression`, for GeoParquet output only.
- `convert --parquet-row-group-rows N` (`COSMO_PARQUET_ROW_GROUP_ROWS`) sets the most rows a GeoParquet row group holds, for every table. The default is 131,072 (see Changed); `N` must be at least 1000. The rows, their order and their values do not depend on `N`. The `completed` record and the manifest report it as `parquet_row_group_rows`, for GeoParquet output only.
- `skills/cosmo-filters`: an agent skill for writing Cosmo filter configurations, with a configuration reference, worked examples and a script that validates its examples against a Cosmo binary. The repository is also a Claude Code plugin marketplace (`.claude-plugin/`), so the skill can be installed with `/plugin install cosmo-filters --marketplace mvexel/cosmo`.
- A warning when the node IDs of an input are not sorted, and a note when they are sorted but the header does not declare it (such inputs cannot use the section-ranged reads listed under Performance).

### Changed

- **BREAKING: ways with missing nodes are no longer written by default.** A way that references a node the input does not contain (typical of an extract cut without complete ways, such as `osmium extract --strategy simple`) used to be built from the nodes that remained: a road with a jump or a shorter road, a building with a corner cut off. The default of the new `--missing-nodes` option is `drop`, which writes no feature for such a way. Default output therefore changes for inputs that have such ways: those features are absent, in every format, and the end-of-run warning and `ways_dropped_missing_nodes` say how many ways were left out. On a clipped Salt Lake City extract that is 57 of 14,614 road features and 94 of 378,468 building features. Inputs in which every way node is present (a whole planet, country or region file, or an extract cut with complete ways) give the same features as before. Pass `--missing-nodes shorten` (or set `COSMO_MISSING_NODES=shorten`) for the previous behaviour, or `--missing-nodes drop-areas` to keep shortened lines and leave out only incomplete areas.
- **Output change: features are written in input file order, whatever `--jobs` is.** The same input, configuration and Cosmo version give the same output bytes on every run and at any thread count, in every format. Before, the order of features within an output depended on which worker thread finished first when more than one thread was used.
- **Output change: GeoParquet output is compressed with Zstandard level 1 by default** (previously uncompressed). On a United States buildings extract the file is 36% smaller than uncompressed in the same or less wall time. Pass `--parquet-compression none` for uncompressed pages.
- **Output change: GeoParquet row groups hold 131,072 rows by default**, no longer 1,048,576 (the Parquet writer's default). A reader holds one row group in memory at a time and can scan the row groups of a file in parallel, 131,072 is in line with what DuckDB and GDAL write, and Cosmo itself holds less while writing: on whole-US roads and buildings extracts at 8 threads, 60 to 75% less peak memory (0.3 to 0.6 GB instead of 1.25 to 1.5 GB) for 2 to 3% more CPU time. With the column encodings of this version (next entry) files are about 0.1% larger than with 1,048,576 rows. The row groups of every table with more than 131,072 rows change; the rows, their order and their values are identical. Pass `--parquet-row-group-rows 1048576` (or set `COSMO_PARQUET_ROW_GROUP_ROWS=1048576`) for the earlier row group layout.
- **Output change: GeoParquet columns that are different in every row are no longer dictionary-encoded.** The `geometry` column and columns whose source makes them distinct by construction (`meta:id`, `meta`, `refs`) are stored as plain values (`PLAIN`, without a dictionary page). Every other column is written as before: a dictionary per row group (`RLE_DICTIONARY`), which the Parquet writer gives up for plain values once the dictionary page reaches 1 MiB. The choice depends on the configuration alone, not on the data, so output stays deterministic and independent of `--jobs`. The bytes of every GeoParquet file change, for every `--parquet-row-group-rows`, `--parquet-compression` and `--geoparquet-version`; the rows, their order, their values (nulls included), the schema, the `geo` metadata, the row groups and the column statistics are identical. On an Alberta extract (roads and buildings, Zstandard level 1) files are 1.7 to 2.0% smaller at the default row group size and 0.3 to 0.4% smaller at 1,048,576 rows. Nothing new is asked of readers: data pages are version 1 pages in the `PLAIN` or `RLE_DICTIONARY` encoding, as before. There is no option for the previous encodings, so no combination of options reproduces the GeoParquet bytes of 0.3.0.
- `--node-cache-mode auto` writes the per-run cache in the `compact` layout instead of `sparse` when the sparse file would be 512 MiB or more (about 33.5 million nodes). Output is unchanged. On a United States extract the cache is 8.9 GiB instead of 24.1 GiB; on a California extract it is about a third of the size and roads and buildings conversions use 22 to 32% less CPU time. Smaller inputs keep `sparse`, where the two perform alike. Ask for `--node-cache-mode sparse` to get the previous behaviour.
- `--node-cache-mode auto` no longer reads every node of a large input to choose a mode: for an input whose header declares `Sort.Type_then_ID` and that has at least 512 node blocks, it decodes 256 evenly spaced node blocks instead. A wrong declaration that the sample does not reveal fails node indexing with an input error. For such inputs the `prescanning_nodes` phase is short, emits no `prescanned_nodes` progress, and `indexed_nodes` has no total.
- The dense node cache stores only the blocks of 256 node IDs that receive nodes, written sequentially, instead of a flat array in a sparse file. On a Utah extract in dense mode, node indexing takes 1 to 2 s instead of 82 s and the cache occupies 856 MB instead of 4.4 GB. The up-front free-space check for the full ID range is gone; running out of disk is a write error (class `environment`).
- On an input that declares `Sort.Type_then_ID`, each pass reads only the node, way or relation section it needs, and extraction skips blocks and ways that no table filter can select (see Performance). Damage in a part of the file that a job does not read or parse is therefore no longer detected by that job. Validate an input once when it is received rather than relying on each conversion; see the note under the progress counters in `docs/service-contract.md`.
- GeoParquet row groups are encoded on their own threads: up to 4 encoder threads per table being written, in addition to `--jobs`, and up to about 256 MiB more memory at 8 jobs. Node indexing into the compact cache no longer uses a core beyond `--jobs`, so at `--jobs 1` and `--jobs 2` that phase takes longer than before.
- Configurations with more than one table now reject table names that cannot be distinct output files: empty names, `.`, `..`, names containing `/`, `\`, or NUL, and names that differ only by case. Single-table configurations are unaffected.
- Duplicate column names within a table are now a configuration error for every output format and are reported by `validate`. Previously only GeoParquet rejected them, when the output was created.
- When several tables are invalid, the error reported is for the first table in sorted name order rather than an arbitrary one.
- For sink implementers: a `FeatureRow` carries its column values by position, in the order of the table's columns (by name), not in a map keyed by column name, and the GeoJSON, GeoJSONL and MapRoulette sinks are created with the column names. See `docs/sinks.md`.

### Fixed

- **Output change: JSON columns were empty in GeoParquet.** A column with source `tags`, `meta` or `refs`, or a `const:` of `type: json`, was NULL in every row of GeoParquet output, in all earlier versions including 0.3.0; GeoJSON, GeoJSONL, MapRoulette and CSV output had the values. The GeoParquet column now holds the compact JSON text of the value, byte for byte what GeoJSONL embeds, with object keys sorted, in the UTF-8 string column the file already declared (the schema is unchanged, and there is no Parquet JSON annotation). It is NULL only when the element has no such value, such as `refs` of a node. The `properties` column of `--all-tags` was not affected.
- **Output change: a node has the same coordinates as a point feature and as a vertex of a way or relation.** A node emitted as a point feature now gets the double nearest to its coordinate; before, the conversion from the PBF's integers (a multiplication by `1e-9`) was one bit off (at most 1.4e-14 degrees) for about 40% of coordinate values, and such a point differed from the same node as a way vertex. Roughly two thirds of point features therefore change in at least one coordinate, in every output format: the value moves by one unit in the last place, GeoJSON, GeoJSONL and CSV text gets shorter (`40.7127753` instead of `40.712775300000004`, at most 7 decimals), and GeoParquet files with point features differ in those bytes. Way and relation geometry is unchanged, and so are node cache files.
- Node coordinates reach the node caches (every `--node-cache-mode`, `index-nodes`, and the needed-nodes strategy) as integers computed from the PBF's integers, no longer through a floating-point value that was truncated. For ordinary inputs (granularity 100) the stored values are identical to before. For an input that declares coordinates finer than 1e-7 degrees (a block granularity or offset that is not a multiple of 100 nanodegrees), way and relation vertices are now rounded to the nearest 1e-7 degrees instead of truncated toward zero, and one `WARN` diagnostic per run says that such coordinates are rounded for way and relation geometry; point features keep the full precision. See "Coordinate precision" in `docs/service-contract.md`.
- In dense node cache mode, a way node that was not in the input was placed at latitude 0, longitude 0. It is now reported as missing, as in the other modes, and is subject to `--missing-nodes`.
- In dense node cache mode, running out of disk space while indexing could kill the process with a bus error.
- A multi-table table name such as `../x` could place an output file outside the output directory.
- Two tables whose names differ only by simple case (such as `a` and `A`) silently wrote the same file on case-insensitive filesystems. Names that collide only under Unicode normalization or full case folding are not yet detected.

### Performance

Output is unchanged by every entry in this group. Measured together against 0.3.0 on one 8-core laptop, a whole-US extract to GeoParquet takes 28 s instead of 440 s for roads, 29 s instead of 459 s for buildings and 43 s instead of 617 s for areas with multipolygon relations, on about a fifth of the CPU time. The tables, the method, the effect and caveats of each change, and what was measured and not built are in [docs/performance.md](docs/performance.md).

- For inputs whose header declares `Sort.Type_then_ID`, the pre-scan, the relation scan, node indexing and extraction read only the node, way or relation sections they need instead of the whole file. The sections are located from blob headers and a few dozen decoded blocks; if those contradict the declared order, Cosmo warns and reads the whole file in every pass as before. Inputs that do not declare the order are read as before. The node pre-scan decodes blocks on all cores and no longer iterates ways and relations. On a Utah extract (157 MB) the pre-scan takes about 0.3 s instead of 3 s and the relation scan 0.01 to 0.03 s instead of 0.33 to 0.66 s.
- Locating those sections, which every conversion of a sorted input does first (during `initializing_outputs`), uses up to 16 threads and no longer decodes the probed blocks in full. On a 96 GB planet file it takes about 1 s instead of 7 to 9 s with a cold page cache and 0.2 s instead of 1.2 s with a warm one.
- Feature extraction and the relation scan skip a block without iterating its elements when the block's string table shows that no table filter can match in it, and extraction does not parse a way whose own strings rule it out. A filter requires a string when it tests for a tag key (`key`, `key=...`, `key>=n`), an exact tag value, or an exact `meta:user` name, combined with `&` and `|`; negations, globs, `*` and all other metadata tests never cause anything to be skipped. `RUST_LOG=cosmo=debug` reports how many blocks were skipped.
- Node blocks are decoded by a decoder that reads only IDs and coordinates and are inflated with libdeflate; indexing into the sparse cache runs on all cores; the memory node store hashes IDs cheaply.
- Filters are evaluated on tags borrowed from the block, untagged elements are skipped before filter evaluation where no filter can match them, and rows read their tag columns from the same borrowed tags instead of a copy of every tag, which removes about 15 allocations per feature and 10 to 14% of the CPU time for roads and buildings on Alberta and Utah extracts.
- Features are serialized on the worker threads; the writer thread only appends. GeoParquet row groups are encoded and compressed on their own threads (see Changed): on an Alberta extract (350 MB) at 8 threads, buildings take 0.93 s instead of 1.06 s.
- Workers encode the blocks of the compact node cache, so node indexing scales with threads: for a whole-US extract at 8 threads, 9.1 s instead of 15.0 s.
- Node coordinate lookups during extraction start from where the previous lookup ended instead of searching the whole node cache each time. On an Alberta extract total CPU time drops by 2 to 8%, depending on the filter and cache layout.
- Multipolygon relations: blocks of relations are assembled by all worker threads and written 256 relations at a time instead of one thread per block; ring assembly hashes IDs cheaply and moves rings instead of copying them; and the node refs of member ways are kept delta-encoded in shared buffers (the needed-nodes budget counts that store as allocated). On an Alberta extract with three polygon tables that take relations, at 8 threads, extraction takes about 1.4 s instead of 1.86 s, total CPU time is about 11% lower and peak memory is 1,254 MB instead of 1,665 MB.
- Extraction reads the ways of a block from the block's inflated bytes instead of parsing them into messages first; a block that is not encoded the way writers encode ways is parsed as before. About 10 to 12% less CPU time on whole-US roads, buildings and areas extracts.
- Rows carry their column values by position instead of in a map keyed by column name: 7 to 10% less CPU time on whole-US roads and buildings extracts.

## [0.3.0] - 2026-12-04

### Added

- `--geoparquet-version 1.1.0` (or `COSMO_GEOPARQUET_VERSION=1.1.0`) for compatibility with readers that do not support GeoParquet 2.0. The option applies to single-table and multi-table exports.
- Project landing page with a runnable MapRoulette survey example combining tag/metadata filters, centroids, and computed review notes.
- Reproducible Cosmo, osmium, and osm2pgsql benchmarks, including environment details, tool configurations, raw timings, and output checks.
- Release checklist covering validation, tagging, and publication.

### Changed

- Move CI to GitHub Actions and point project metadata and documentation links to GitHub.
- **BREAKING:** GeoParquet output now defaults to version 2.0.0 with the native Parquet `GEOMETRY` logical type. Readers must support GeoParquet 2.0 / Parquet geometry logical types; use `--geoparquet-version 1.1.0` for older readers.
- Relation pre-scanning now applies table tag and metadata filters before caching member ways, reducing memory use for selective exports.
- Assemble each selected relation once and reuse its geometry across matching tables; report failed relations once with a summary by reason.

### Fixed

- Preserve nested polygon ring topology and assign inner rings to their containing outer rings.
- Reject incomplete or invalid relation rings instead of inventing closing edges or emitting partial geometry.
- Record the actual geometry types written in GeoParquet metadata, including multipolygons and geometry collections.
- Reject reserved or duplicate GeoParquet column names before creating output files.
- Stabilize the dense-cache free-space test against concurrent disk usage changes.

### Removed

- Outdated hosting migration notice from the README.

## [0.2.0] - 2026-07-04

### Added

- **MapRoulette output format** (`--format maproulette`): RFC 7464 line-by-line GeoJSON with record separator prefix and FeatureCollection wrapping, ready for direct upload to MapRoulette challenges.
- **Multipolygon and boundary relation support** (`relation: true` in geometry config): assembles outer/inner way members into polygon/multipolygon geometries for `type=multipolygon` and `type=boundary` relations.
- **3-pass architecture** for planet-scale relation processing: pass 0 scans relation member way IDs, pass 1 collects only those ways, pass 2 processes all elements. Skipped when no table enables relations.
- **Constant column source** (`source: const:<value>`): emits typed literal values without compiling/evaluating CEL per feature.
- **Bounding box output filter** (`--bbox min_lon,min_lat,max_lon,max_lat`): emits only features whose resolved geometry intersects the bbox, without clipping geometry or replacing `osmium extract` for topology-preserving PBF cuts.
- **Metadata filter predicates**: filter on OSM metadata fields such as `meta:id`, `meta:type`, `meta:version`, `meta:timestamp`, `meta:uid`, and `meta:user`.
- Added warnings when filters or columns depend on `meta:user`/`meta:uid` but the input PBF appears to have stripped user metadata.
- Added example filters for MapRoulette challenges, building extraction with relations, landuse, recent buildings, and user edit time ranges.
- Added `closed_way: false` support to exclude closed ways independently from open ways.
- Added regression coverage for `way: false` combined with `closed_way: polygon`, ensuring closed-way polygons are still emitted.
- Added validation coverage for rejected geometry forms:
  - `way: polygon` is rejected because open ways cannot form valid polygons.
  - `way: true` is rejected because geometry modes must be explicit.
- Added coverage for the documented `filter: {}` match-all shorthand.
- Added coverage that open-way `centroid` uses the line centroid instead of treating the open line as a polygon.
- Added 11 pipeline unit tests for `build_way_geometry`, `build_feature_row`, and bbox filtering.
- Added relation integration tests.

### Changed

- Simplified filter configuration loading to parse the single YAML file directly with `serde_yaml` instead of routing through the multi-source `config` crate.
- Standardized the public filter interface on the string DSL, while keeping `filter: {}` as the documented match-all shorthand.
- Kept the raw-config to compiled-config phase split so filters, mappings, and CEL expressions are parsed once before PBF processing.
- Replaced the `winnow`-based tokenizer with a small purpose-built Rust lexer for the existing filter DSL.
- Metadata support now includes the element `type` field for column sources, all-metadata JSON output, filter predicates, and CEL metadata context.
- Updated open-way geometry semantics so `way` only accepts valid open-way outputs: `linestring`, `centroid`, or `false`.

  The `centroid` mode now means a line centroid for open ways and an area centroid for closed ways.
- Replaced `auto` node cache selection's fixed 5 GiB file-size cutoff with a node pre-scan that chooses from real node count, max node ID, and node ID sortedness.
- GeoParquet now omits the always-empty `properties` column by default; it is included only when `--all-tags` adds the extra tag payload.
- Updated documentation to distinguish open-way handling from closed-way handling and to remove open-way polygon examples.
- **BREAKING:** Updated the declared Rust minimum version to 1.88.0 to match the current dependency graph.
- Eliminated `coords.clone()` allocation on the way-processing hot path.
- Produce typed `ColumnValue::Integer`/`Float` from the pipeline instead of re-parsing at sink time.
- Enforce CCW winding order on polygon exterior rings per GeoJSON RFC 7946.
- Warn (rate-limited) on missing node references in ways instead of silent data loss.

### Removed

- **BREAKING:** Removed the undocumented structured YAML filter forms; configs must migrate to the filter DSL:
  - `filter: { tag: ... }`, `filter: { any: ... }`, `filter: { all: ... }`, `filter: { not: ... }`, and arbitrary simple tag maps such as `filter: { highway: primary }`.
  - Migration: `filter: { tag: "highway" }` → `filter: "highway"`; `filter: { tag: "natural", value: "tree" }` → `filter: "natural=tree"`.
- **BREAKING:** Removed `way: polygon` support for open ways; configs must choose a valid open-way behavior:
  - Use `way: linestring` for linear features, `way: centroid` for point output, or `way: false` with `closed_way: polygon` for area-only extracts.
- **BREAKING:** Removed the undocumented boolean `true` shorthand for `way` and `closed_way`; configs must use explicit modes:
  - Use `way: linestring` instead of `way: true`, and `closed_way: polygon` instead of `closed_way: true`.
- Removed direct dependencies on `config`, `winnow`, and `proj` (PROJJSON embedded as a static string).

### Fixed

- Fixed node-store detection and way processing to consider `closed_way` independently from `way`, so disabling open ways no longer suppresses closed-way output.
- Fixed open-way centroid calculation to use the `LineString` itself rather than an invalid polygon shell.
- Fixed docs that previously implied open ways could safely be emitted as polygons.
- Fixed `relation` geometry config defaulting to `true` — now defaults to `false` so existing configs are unaffected.
- Fixed dense node cache SIGBUS on large inputs when the temporary mmap cache landed on tmpfs-backed `/tmp`: dense temp caches now default to `/var/tmp` unless `TMPDIR` is set, and dense cache creation fails fast when the target filesystem lacks enough free space.
- Fixed `meta:*` column sources ignoring the declared column `type`: `integer` and `float` meta columns (e.g. `meta:version`, `meta:id`) now emit typed values instead of strings, matching tag column behavior.
- Fixed flaky integration tests caused by parallel test threads colliding on the temp filter file name.

[Unreleased]: https://github.com/mvexel/cosmo/compare/v0.3.0...main
[0.3.0]: https://github.com/mvexel/cosmo/compare/a0632deecf90f52e17c32f7948e2bad8d4fb1846...v0.3.0
[0.2.0]: https://github.com/mvexel/cosmo/compare/v0.1.0...v0.2.0
