# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project follows pre-1.0 semantic versioning.

## [Unreleased]

### Added

- Subprocess integration contract for running Cosmo from a service or worker, documented in `docs/service-contract.md`:
  - `--json-events` writes versioned newline-delimited JSON to stderr: `phase`, `progress`, `diagnostic`, and a terminal `validated`, `completed`, or `failed` record.
  - `convert --manifest PATH` atomically publishes the `completed` record as a file, without clobbering, after all outputs are closed.
  - `failed` records carry a stable `code`, a `class` (`input`, `environment`, `internal`) derived from typed errors, and `retryable`.
  - Invalid filter configurations add path-free `diagnostics` with `table`, `column`, `mapping`, and YAML `line`/`column_number` where known.
  - `progress` records carry a stable `counter_id`, a `unit`, and a `total` when an earlier pass already established it.
  - With `--json-events`, a panic is reported as a `failed` record with code `internal_error` and the process exits immediately with status 101.
  - With `--json-events`, an allocation failure that aborts the process is reported, on a best-effort basis, as a `failed` record with code `out_of_memory`, class `environment`, written just before the process dies by `SIGABRT` as before. Not possible when the kernel kills the process (`SIGKILL`).

- `convert --missing-nodes shorten|drop|drop-areas` (`COSMO_MISSING_NODES`) chooses what happens to a way that references nodes the input does not contain, as in an extract cut without complete ways. `shorten` is the behaviour and output of earlier versions: the way is built from the nodes that remain. `drop`, the new default (see Changed), writes no feature for such a way, in any table and for any geometry setting. `drop-areas` shortens lines and withholds areas: a way with a missing node is not written to a table when the way is closed (by its node references in the input: first equal to last, at least four; or by what remains of it) and the table's `closed_way` is not `linestring`, and is written as under `shorten` otherwise, so no polygon or closed-way centroid is built from an incomplete ring and a ring that lost its closing node is not written as a line. The `completed` record and the manifest gain `missing_nodes` (the policy used) and `ways_dropped_missing_nodes` (ways that `drop` or `drop-areas` left out of at least one table and `shorten` would have written there; `0` under `shorten`), both always present; `ways_with_missing_nodes` and `missing_node_refs` count the same under every policy. Multipolygon relations with a missing member way or node are skipped whole under every policy, as before. See "Ways with missing nodes" in the README.

- `convert --parquet-row-group-rows N` (`COSMO_PARQUET_ROW_GROUP_ROWS`) sets the most rows a GeoParquet row group holds, for every table. The default is 131,072 rows (see Changed); earlier versions always wrote 1,048,576. `N` must be at least 1000. The rows, their order and their values do not depend on `N`, and for a given `N` the file's bytes do not depend on `--jobs`. The `completed` record and the manifest gain `parquet_row_group_rows` (integer, present only for GeoParquet output, like `parquet_compression`).

### Changed

- **Ways with missing nodes are no longer written by default.** A way that references a node the input does not contain (typical of an extract cut without complete ways, such as `osmium extract --strategy simple`) used to be built from the nodes that remained: a road with a jump or a shorter road, a building with a corner cut off. The default of the new `--missing-nodes` option is `drop`, which writes no feature for such a way. Default output therefore changes for inputs that have such ways: those features are absent, in every format, and the end-of-run warning and `ways_dropped_missing_nodes` in the `completed` record say how many ways were left out. Inputs in which every way node is present (a whole planet, country or region file, or an extract cut with complete ways) give the same output bytes as before. Pass `--missing-nodes shorten` (or set `COSMO_MISSING_NODES=shorten`) for the previous behaviour and output, or `--missing-nodes drop-areas` to keep shortened lines and leave out only incomplete areas.
- **GeoParquet row groups hold 131,072 rows by default**, no longer 1,048,576 (the Parquet writer's default). A reader holds one row group in memory at a time and can scan the row groups of a file in parallel, so smaller ones cost it less memory and use more of its threads; 131,072 is in line with what DuckDB and GDAL write; and Cosmo itself holds less while writing. The cost is size: with the column encodings of this version (next entry) files are about 0.1% larger than with 1,048,576 rows. The row groups of every table with more than 131,072 rows therefore change, while the rows, their order and their values are identical. Pass `--parquet-row-group-rows 1048576` (or set `COSMO_PARQUET_ROW_GROUP_ROWS=1048576`) for the earlier layout. The `completed` record and the manifest report the size used as `parquet_row_group_rows`.
- **GeoParquet columns that are different in every row are no longer dictionary-encoded.** The output bytes of every GeoParquet file change, for every `--parquet-row-group-rows`, `--parquet-compression` and `--geoparquet-version`; the rows, their order, their values (nulls included), the schema, the `geo` metadata, the row groups and the column statistics are identical. The `geometry` column and columns whose source makes them distinct by construction (`meta:id`, `meta`, `refs`) are now stored as plain values (`PLAIN`, without a dictionary page). Every other column is written as before: a dictionary per row group (`RLE_DICTIONARY`), which the Parquet writer gives up for plain values once the dictionary page reaches 1 MiB. Before, that applied to every column, which for a distinct column only cost: every ID was hashed into a dictionary that saved nothing, and a row group of 131,072 rows (the new default) never reached the limit (131,072 eight-byte IDs are exactly 1 MiB), so an ID column was stored as a dictionary plus an index per row, twice the bytes after compression; each geometry chunk began with about 1 MiB of dictionary. The choice depends on the configuration alone, not on the data, so output stays deterministic and independent of `--jobs`. On regional extracts (roads, buildings, land cover; Zstandard level 1) files are 0.3 to 2% smaller at the default row group size (the ID column 60% smaller) and 0.1 to 0.5% smaller at 1,048,576 rows, and a conversion takes about 1% less CPU time; DuckDB reads the files as fast as before or slightly faster. Nothing new is asked of readers: data pages are version 1 pages in the `PLAIN` or `RLE_DICTIONARY` encoding, as before. Consumers that compare GeoParquet outputs byte for byte across Cosmo versions will see every file differ; there is no option for the previous encodings.
- **Point coordinates change in the last bit.** A node emitted as a point feature now gets the double nearest to its coordinate; before, the conversion from the PBF's integers (a multiplication by `1e-9`) was one bit off (at most 1.4e-14 degrees) for about 40% of coordinate values, and such a point differed from the same node as a way vertex. Roughly two thirds of point features therefore change in at least one coordinate, in every output format: the value moves by one unit in the last place, GeoJSON, GeoJSONL and CSV text gets shorter (`40.7127753` instead of `40.712775300000004`, at most 7 decimals), and GeoParquet files with point features differ in those bytes. Way and relation geometry is unchanged, and so are node cache files. Consumers that compare outputs byte for byte across Cosmo versions will see point tables differ.
- Node coordinates reach the node caches (every `--node-cache-mode`, `index-nodes`, and the needed-nodes strategy) as integers computed from the PBF's integers, no longer through a floating-point value that was truncated. For ordinary inputs (granularity 100) the stored values, and persisted cache files, are identical to before. For an input that declares coordinates finer than 1e-7 degrees (a block granularity or offset that is not a multiple of 100 nanodegrees), way and relation vertices are now rounded to the nearest 1e-7 degrees instead of truncated toward zero, and one `WARN` diagnostic per run says that such coordinates are rounded for way and relation geometry; point features keep the full precision. See "Coordinate precision" in `docs/service-contract.md`.
- GeoParquet output is now compressed with Zstandard level 1 by default (previously uncompressed). On a United States buildings extract the file is 36% smaller at no cost in conversion time. Pass `--parquet-compression none` for the previous output.
- `--node-cache-mode auto` now writes the per-run cache in the `compact` layout instead of `sparse` when the sparse file would be 512 MiB or more (about 33.5 million nodes). Output is unchanged. On a United States extract the cache is 9.1 GiB instead of 24.7 GiB and conversion is 15 to 20% faster; on a California extract it is a third of the size and conversion uses up to 30% less CPU; smaller inputs keep `sparse`, where the two are equal. Ask for `--node-cache-mode sparse` to get the previous behaviour.
- The dense node cache stores only the blocks of node IDs that receive nodes, written sequentially. Indexing is much faster on extracts, the cache file is smaller, a node that was never stored is reported as missing (as in sparse and memory mode) instead of being placed at 0,0, and running out of disk is a write error instead of a bus error. The up-front free-space check for the full ID range is gone.
- Configurations with more than one table now reject table names that cannot be distinct output files: empty names, `.`, `..`, names containing `/`, `\`, or NUL, and names that differ only by case. Single-table configurations are unaffected.
- Duplicate column names within a table are now a configuration error for every output format and are reported by `validate`. Previously only GeoParquet rejected them, when the output was created.
- When several tables are invalid, the error reported is for the first table in sorted name order rather than an arbitrary one.
- The node pre-scan used by `--node-cache-mode auto` now decodes blocks on all cores and no longer iterates ways and relations. Its statistics, and therefore the cache mode chosen, are unchanged.
- For inputs whose header declares `Sort.Type_then_ID`, the pre-scan, the relation scan and node indexing read only the node, way or relation section of the file they need instead of the whole file. The sections are located from blob headers and a few dozen decoded blocks; if those contradict the declared order, Cosmo warns and reads the whole file in every pass as before. Inputs that do not declare the order are read as before.
- Locating the sections of a sorted input, which every conversion does before anything else (during `initializing_outputs`), is several times faster on large inputs. The blob headers are walked by up to 16 threads instead of one (each read waits for the disk when the file is not in the page cache), and the blocks probed for their element types are no longer decoded in full. On a 96 GB planet file this step takes about 1 s instead of 7 to 9 s with a cold page cache and 0.2 s instead of 1.2 s with a warm one; on a 350 MB extract 0.15 s instead of 0.5 s cold. The sections found are the same.
- Blocks of multipolygon relations are assembled by all worker threads together and written as they are assembled, 256 relations at a time, instead of one thread per block with the whole block's output held until its turn. Such a block takes a hundred times as long as a block of ways, and the other threads used to wait behind it with their own finished blocks. Output is unchanged. On a 350 MB extract with three polygon tables that take relations, extraction is 23 to 27% faster at 8 threads and peak memory is 250 MB lower; conversions without relation tables are unaffected.
- Assembling a multipolygon relation does less work around the node lookups: the per-ring node sets use a hash made for IDs and are built once instead of twice, and rings are no longer copied on their way to the output geometry. Output is unchanged. Total CPU time of a conversion with relation tables drops by about 11% on a 350 MB extract.
- The node refs of the member ways of selected relations, kept in memory from node indexing until the relations are assembled, are stored as differences between consecutive refs in a variable-length encoding (one to two bytes per ref for most ways) in a few large buffers, instead of one list of 8-byte IDs per way. This was the largest structure in memory during a conversion with relation tables. Output is unchanged. Peak memory on a 350 MB extract with three relation tables drops by 150 MB. The needed-nodes budget (`--selective-memory-mb`) now counts this store as allocated rather than 8 bytes per ref plus 64 bytes per way, so the strategy fits inputs with several times as many member ways as before.
- Node coordinate lookups during feature extraction start from where the previous lookup of the same block ended instead of searching the whole node cache each time: the refs of a way are mostly neighbours in the cache. This applies to the sparse and compact per-run caches, `--node-cache-file` caches and the needed-nodes strategy. Output is unchanged. On a 350 MB extract total CPU time drops by 2 to 8% depending on the filter and cache layout; the saving grows with the size of the cache.
- Feature extraction and the relation scan skip a block without iterating its elements when the block's string table shows that no table filter can match in it. A filter requires a string when it tests for a tag key (`key`, `key=...`, `key>=n`), an exact tag value, or an exact `meta:user` name, combined with `&` and `|`; negations, globs, `*` and all other metadata tests never cause a block to be skipped. Outputs, counts and warnings are unchanged. `RUST_LOG=cosmo=debug` reports how many blocks were skipped.
- The needed-nodes strategy (sorted inputs, see `docs/service-contract.md`) is now attempted by default only when a sample of way-block string tables shows that at most a quarter of the way blocks can hold a selected way (or, when no table emits node features, that this share of the way section is at most an eighth of the node section); broad way filters go straight to the node cache, where they are faster. The decision is logged at `INFO`. When no table emits node features, the strategy no longer decodes node blocks whose ID range holds no needed node. Consequence for inputs that declare `Sort.Type_then_ID` but are not sorted: node IDs out of order strictly inside such a skipped block go undetected, so the run completes where a run with a node cache fails with an input error, and a way node hidden that way is reported through `missing_node_refs` / `ways_with_missing_nodes`. Block first IDs and all decoded blocks are still checked.
- Feature extraction no longer parses the ways that no table can select. A way is left out of what is parsed when its own strings (tag keys, tag values, user name) cannot satisfy what the filters of the way-taking tables require, the same test that skips whole blocks, applied to one way; everything else in the block is parsed as before. This applies to every conversion (with or without a node cache file, sorted input or not) whose way-taking tables all require some tag key, exact tag value or exact user name, and not while Cosmo is still establishing which metadata an input carries for a filter that tests metadata. Outputs, counts and warnings are unchanged. On a Utah extract, `highway=motorway` takes 22% less CPU time with the node cache path (parks with multipolygons 28% less, a node and way POI filter 21% less, broad road and building filters 8 to 12% less). Damage confined to a way that is left out is no longer detected by that job.
- The needed-nodes strategy finds the nodes it needs without parsing the way section: it walks each way block for the ways the same test admits and reads only their node references, which makes its scan about three times cheaper. It may therefore keep coordinates for a few ways that no table selects in the end (they count against `--selective-memory-mb`), and `processed_blocks` then has the number of blocks that can hold a selected way as its total. By default the strategy is now also attempted when a sample shows that the selected ways need few enough nodes, in few enough node blocks, for the unread part of the node section to outweigh the extra read of the way section (see `docs/service-contract.md`); that covers filters such as `highway=motorway` that select a few ways from most way blocks. On a Utah extract such a conversion takes half the CPU time and 40% less wall time than before. Broad filters are still declined from the sample alone.
- Feature extraction reads the ways of a block from the block's inflated bytes instead of parsing them into messages first: tags and metadata are read where they are when a filter or a column asks for them, and the node refs of a block's ways are decoded into one list. Parsing took four allocations for every way a table can select and one for every string of every block's string table. Output is unchanged. On Alberta and Utah extracts, roads and buildings take 5 to 9% less CPU time, a configuration that mostly assembles multipolygons 2 to 5%. A block that is stored uncompressed, that holds nodes or relations beside its ways, or that is not encoded the way writers encode ways is parsed as before, so unusual and damaged inputs behave and fail as they did.

### Fixed

- **JSON columns were empty in GeoParquet.** A column with source `tags`, `meta` or `refs`, or a `const:` of `type: json`, was NULL in every row of GeoParquet output, in this and all earlier versions including 0.3.0; GeoJSON, GeoJSONL, MapRoulette and CSV output had the values. The GeoParquet column now holds the compact JSON text of the value, byte for byte what GeoJSONL embeds, with object keys sorted, in the UTF-8 string column the file already declared (the schema is unchanged, and there is no Parquet JSON annotation). It is NULL only when the element has no such value, such as `refs` of a node. GeoParquet files of tables with such columns therefore change; files of tables without them are the same bytes as before. The `properties` column of `--all-tags` was not affected.
- A multi-table table name such as `../x` could place an output file outside the output directory.
- Two tables whose names differ only by simple case (such as `a` and `A`) silently wrote the same file on case-insensitive filesystems. Names that collide only under Unicode normalization or full case folding are not yet detected.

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

[0.3.0]: https://github.com/mvexel/cosmo/compare/a0632deecf90f52e17c32f7948e2bad8d4fb1846...v0.3.0
[0.2.0]: https://github.com/mvexel/cosmo/compare/v0.1.0...v0.2.0
