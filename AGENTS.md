# AGENTS.md - Cosmo Project Overview

> A Rust CLI that converts OpenStreetMap PBF and Mosaic files to GeoJSON, GeoJSONL, GeoParquet, CSV, PMTiles (vector tiles) and MapRoulette task formats, with declarative YAML filtering and CEL expressions.

`CLAUDE.md` is a symlink to this file.

## Project Summary

**Cosmo** reads one OpenStreetMap PBF or Mosaic snapshot and writes filtered features to one or more tables. A YAML config says which elements to keep, what geometry each becomes and which columns to output. Processing is parallel (Rayon), output follows PBF file order or Mosaic tile order, and a supervising service can run it as a subprocess through a versioned contract.

Commands: `convert`, `validate`, `index-nodes`.

## Directory Structure

```
cosmo/
├── src/
│   ├── main.rs              # CLI entrypoint, global allocator wrapper
│   ├── events.rs            # Subprocess contract: --json-events records, completion manifest
│   ├── failure.rs           # Failure classification (input/environment/internal), config diagnostics
│   ├── oom.rs               # Best-effort out_of_memory record before an allocation-failure abort
│   ├── resources.rs         # Peak memory reporting
│   ├── metadata.rs          # Element metadata fields
│   ├── multipolygon.rs      # Ring assembly for multipolygon/boundary relations
│   ├── utils.rs
│   ├── app/
│   │   ├── cli.rs           # clap argument definitions
│   │   ├── runner.rs        # PBF conversion
│   │   ├── mosaic_input.rs  # Input detection and Mosaic snapshot extraction
│   │   ├── cache.rs         # Node cache mode selection (auto rules)
│   │   ├── sections.rs      # SectionIndex: where nodes/ways/relations sit in the file
│   │   ├── section_walk.rs  # Parallel header walk that builds the index
│   │   ├── passes.rs        # Indexing and extraction passes, ordered commit of blocks
│   │   ├── nodeblock.rs     # Minimal node block decoder (no osmpbf parse)
│   │   ├── wayblock.rs      # Way block walk and block reduction before parsing
│   │   ├── waydecode.rs     # Index of a way block: ways read from the inflated bytes, no osmpbf parse
│   │   ├── selective.rs     # Needed-nodes strategy and its auto decision rule
│   │   ├── node_cache_file.rs # index-nodes and --node-cache-file
│   │   ├── sink_setup.rs    # init_sink / init_sinks, column order and cardinality
│   │   ├── sink_writer.rs   # Writer thread, order gate, SinkSender
│   │   └── reporting.rs     # Run summaries and warnings
│   ├── pipeline/
│   │   ├── mod.rs           # Per-block element processing, way geometry, missing-node policy
│   │   ├── mosaic.rs        # Mosaic elements, inline coordinates and relation topology
│   │   ├── prefilter.rs     # Block prefilter from the string table
│   │   ├── way_block.rs     # Borrowed view of an indexed way block for extraction
│   │   └── way_store.rs     # Compact store of relation member ways
│   ├── config/mod.rs        # YAML config types, NodeCacheMode, policies
│   ├── dsl/                 # Filter language: lexer, parser, AST, evaluation
│   ├── expr/                # CEL expressions for computed columns
│   ├── mapping/             # Named tag-to-category mappings
│   ├── sinks/
│   │   ├── mod.rs           # OutputFormat, SINK_FORMATS, DataSink trait, FeatureRow, ColumnSpec, batch encoding
│   │   ├── geojson.rs       # GeoJSON FeatureCollection
│   │   ├── geojsonl.rs      # Newline-delimited GeoJSON (can stream to stdout)
│   │   ├── geoparquet.rs    # GeoParquet; row groups encoded on their own threads, per-column encodings
│   │   ├── csv_wkt.rs       # CSV with a WKT geometry column
│   │   ├── maproulette.rs   # MapRoulette task output
│   │   └── pmtiles.rs       # PMTiles archive of vector tiles (MVT): slicing on workers, assembly in finish
│   └── storage/
│       ├── mod.rs           # NodeStoreWriter/Reader: sparse, dense, memory; coordinate packing
│       ├── compact.rs       # Compact mode (about 6 bytes per node)
│       ├── compressed.rs    # Block layouts shared by compact mode and persisted caches
│       └── persisted.rs     # Read-only node cache files
├── tests/
│   ├── pbf_integration.rs   # Integration tests using the fixture PBF
│   ├── mosaic_integration.rs # PBF parity, tile pruning and Mosaic input failures
│   └── service_contract.rs  # Subprocess contract tests (events, manifest, failure classes)
├── examples/                # Example filter YAML files
├── fixture/                 # PBF and Mosaic test snapshots
├── skills/cosmo-filters/    # Agent skill for writing filter configs; its examples are validated by a script
├── docs/
│   ├── filter_yaml_guide.md # User guide to the config format
│   ├── service-contract.md  # Versioned subprocess contract (--json-events, --manifest)
│   ├── sinks.md             # How to implement a sink
│   ├── releasing.md         # Release procedure
│   ├── adr/                 # Architecture decision records
│   ├── performance.md       # Measurements per release, what each change is worth, what was not built
│   └── benchmarks/          # Raw results, harness and workloads per release
├── CHANGELOG.md
├── Cargo.toml
└── README.md
```

Tests that are too large for their module live beside it as `*_tests.rs` (`nodeblock_tests.rs`, `wayblock_tests.rs`, `waydecode_tests.rs`, `prefilter_tests.rs`, `storage/*_tests.rs`).

## Core Architecture

### Processing a PBF conversion

1. **Configuration**: parse the YAML into `FiltersConfig`; compile filters, mappings and expressions.
2. **Section index**: locate the node, way and relation sections of the input (sorted inputs).
3. **Strategy**: with `auto`, decide between the normal path and the needed-nodes strategy (`src/app/selective.rs`), and pick a node cache mode (`src/app/cache.rs`).
4. **Relation scan**: if any table has `relation: true`, collect the member way IDs.
5. **Node indexing**: fill the node cache (skipped with `--node-cache-file`, and for node-only configs).
6. **Extraction**: workers decode blocks, apply filters, build geometry and encode rows; blocks are committed in input order. Way blocks are indexed in place (`src/app/waydecode.rs`); a block the index declines is parsed by `osmpbf`, and both paths share `process_way`.
7. **Output**: the writer thread appends encoded batches to each table's sink, then finishes them.

Output bytes do not depend on `--jobs`. The contract test `output_bytes_do_not_depend_on_jobs` guards this; any change to concurrency must keep it passing.

### Processing a Mosaic conversion

`src/app/mosaic_input.rs` opens a snapshot using `mosaic-osm`, selects tile
blocks, and decodes the frames needed by the configured element types.
Workers use inline way and relation coordinates. For selected relations,
the member ways supply node IDs for the common multipolygon assembler.
The sink writer commits blocks in tile order, independent of `--jobs`.
Bounding-box runs can skip disjoint tiles if closed-way centroids are disabled.

### Key Abstractions

| Abstraction | Location | Purpose |
|-------------|----------|---------|
| `DataSink` trait, `BatchEncoder` | `src/sinks/mod.rs` | Output format interface; encoding on workers, appending on the writer |
| `OutputFormat` | `src/sinks/mod.rs` | Formats and their file extensions |
| `FeatureRow` | `src/sinks/mod.rs` | One feature; column values by position, in the table's column order |
| `ColumnSpec`, `Cardinality` | `src/sinks/mod.rs` | A table column as sinks see it; cardinality picks the GeoParquet encoding |
| `NodeStoreWriter/Reader` | `src/storage/mod.rs` | Node coordinate caches |
| `SectionIndex` | `src/app/sections.rs` | Byte ranges of each element type in the input |
| `SinkSender`, order gate | `src/app/sink_writer.rs` | Ordered, memory-bounded hand-off to the writer |
| `WayStore` | `src/pipeline/way_store.rs` | Refs of relation member ways |
| `FiltersConfig` | `src/config/mod.rs` | Parsed configuration |
| Filter AST | `src/dsl/` | Filter expression tree and evaluation |

### PBF Node Cache Modes

- **auto** (default): chooses from the input's node statistics. Small inputs use memory; sorted inputs use sparse, or compact once the sparse cache would reach 512 MiB (`AUTO_COMPACT_MIN_SPARSE_BYTES`); unsorted inputs use dense.
- **sparse**: sorted array, 16 bytes per node. Requires node IDs sorted in the input.
- **compact**: block-compressed, about 6 bytes per node. Requires sorted input.
- **dense**: file indexed by node ID in blocks of 256 IDs; only blocks that receive nodes are stored. Works for unsorted input.
- **memory**: in-memory map. No disk use, high RAM.

A cache built once with `index-nodes` can be reused across runs with `--node-cache-file`.

Coordinates are stored as 1e-7 degree integers taken from the PBF integers without a floating-point round trip. A node has the same coordinates as a point feature and as a way vertex.

A way that references a node the input does not contain is handled by `--missing-nodes`: `drop` (default), `drop-areas` or `shorten`.

## Dependencies

Key dependencies (see `Cargo.toml`):

| Crate | Purpose |
|-------|---------|
| `osmpbf` | PBF parsing |
| `mosaic-osm` | Mosaic snapshot access and block decoding on Unix |
| `libdeflater`, `flate2` | Block inflate outside osmpbf |
| `rayon` | Worker pool |
| `crossbeam-channel` | Bounded channels between workers and writer |
| `arrow-array`, `arrow-schema`, `arrow-select`, `parquet` | GeoParquet output |
| `geo`, `geo-types`, `geozero`, `geojson` | Geometry types, WKB/WKT, GeoJSON |
| `csv` | CSV output |
| `clap` | CLI parsing with env var support |
| `serde`, `serde_yaml`, `serde_json` | Config and record serialization |
| `memmap2` | Memory-mapped caches |
| `cel` | Common Expression Language for computed columns |
| `sha2` | Input and cache file hashes |
| `libc` (unix) | SIGABRT handler for the out-of-memory record |

`libdeflater` and zstd build bundled C sources, so a C compiler is needed.

## Configuration Reference

`docs/filter_yaml_guide.md` is the authoritative guide. Shape:

```yaml
mappings:                # optional
  <mapping_name>:
    rules:
      - match: '<filter expression>'
        value: <category>
    default: <category>

table:                   # one table; or `tables:` keyed by name for several
  name: <table_name>
  filter: '<filter expression>'   # e.g. 'name & amenity=cafe|restaurant'
  geometry:
    node: true | false
    way: linestring | centroid | false
    closed_way: polygon | linestring | centroid | false
    relation: true | false        # multipolygon and boundary relations only
  columns:
    - name: "<output_column>"
      source: "tag:<key>" | "meta:<field>" | "tags" | "meta" | "refs" | "expr:<cel expression>" | "const:<value>" | "mapping:<name>"
      type: "string" | "integer" | "float" | "json"
```

Unknown YAML keys are ignored, so a misspelt key validates. `cosmo validate` checks syntax and references only.

## Coding Conventions

### Error Handling
- Use `anyhow::Result` with `.context()` for error chains.
- No `unwrap()` in production code; use `?`.
- Failures are classified in `src/failure.rs`. A new failure path needs a class and, if a service should react to it, a stable code documented in `docs/service-contract.md`.

### Parallelism
- Rayon for worker parallelism; crossbeam channels between workers and the writer.
- Never call into Rayon while holding a lock. `HoldsScanState` in `src/app/selective.rs` is a debug guard for this.
- Output order is input order. Work that is committed out of order must go through the order gate.

### Output compatibility
- A table's columns are sorted by name in `CompiledTable::new`; rows and sinks rely on that order. Do not build a table's column list any other way.
- Changes that alter output bytes, a default, or a contract field need a CHANGELOG entry that says so plainly.
- Contract changes within a schema version must be additive.

### Testing
- Unit tests inline in each module (`#[cfg(test)] mod tests`), or in a sibling `*_tests.rs` when large.
- Integration tests in `tests/`.
- Use `tempfile` for test file I/O.
- Performance claims need interleaved before/after runs, judged on CPU-seconds and memory as well as wall time, in shuffled order with pauses on machines whose speed depends on the previous run; identity claims need a byte comparison of outputs.
- A decoder that replaces an `osmpbf` parse needs a differential test against that parse and a test with truncated and corrupted input.

## Adding Features

### New Output Format (Sink)

See `docs/sinks.md`.

1. Create `src/sinks/<format>.rs` and implement `DataSink` (`add_feature`, `finish`; optionally `batch_encoder` and `write_encoded` so rows are encoded on worker threads).
2. Add the module and re-export in `src/sinks/mod.rs`.
3. Add a variant to `OutputFormat` in `src/sinks/mod.rs`, with its extension metadata.
4. Add the constructor case in `init_sink()` and `init_sinks()` in `src/app/sink_setup.rs`.

### New Node Cache Mode

1. Add a variant to `NodeCacheMode` in `src/config/mod.rs` (and its `FromStr`).
2. Implement the `NodeStoreWriterImpl` and `NodeStoreReaderImpl` variants in `src/storage/mod.rs`.
3. Add a constructor in `NodeStoreWriter`.
4. Update `resolve_node_cache_mode()` in `src/app/cache.rs` if `auto` should select it.
5. Add the mode's initialization in `process_pbf()` in `src/app/runner.rs`.
6. Cover it in the contract tests that run every node store.

## Testing

```bash
# Run all tests
cargo test

# Run with output
cargo test -- --nocapture

# Run one test
cargo test extracts_tree_nodes

# Integration or contract tests only
cargo test --test pbf_integration
cargo test --test mosaic_integration
cargo test --test service_contract

# Exhaustive coordinate check (slow in debug; about 8 s in release)
cargo test --release every_fixed_point_value -- --ignored

# Before committing
cargo fmt --check && cargo clippy --all-targets
```

## CLI Usage

```bash
cosmo convert --input <file.osm.pbf or file.mosaic> \
      --output <file or directory | -> \
      --filters <filters.yaml> \
      [--format <geojson|geojsonl|geoparquet|csv|maproulette>] \
      [--jobs <n>] \
      [--bbox <min_lon,min_lat,max_lon,max_lat>] \
      [--node-cache-mode <auto|sparse|compact|dense|memory>] \
      [--node-cache-file <file>] \
      [--missing-nodes <drop|drop-areas|shorten>] \
      [--selective-memory-mb <n>] \
      [--parquet-compression <codec>] [--parquet-row-group-rows <n>] \
      [--geoparquet-version <version>] \
      [--all-tags] [--manifest <file>]

cosmo validate [--verbose] <filters.yaml>
cosmo index-nodes --input <file.osm.pbf> --output <cache file> [--layout <sparse|compressed>]
cosmo index-nodes --input <file.osm.pbf> --verify <cache file> [--full]
```

Global options: `--verbose`, `--json-events`. The format is taken from the output extension when `--format` is omitted. Most options have a `COSMO_*` environment variable (`--manifest` and `--json-events` do not); run `cosmo convert --help` for the full list.

## Performance Notes

- GeoJSONL with `--output -` streams to stdout, enabling `cosmo | tippecanoe` pipelines.
- Sparse and compact caches, the section index and the needed-nodes strategy require sorted input (`osmium sort`).
- GeoParquet: rows are handed to the writer in batches of 10,000; row groups hold 131,072 rows by default (`--parquet-row-group-rows`), encoded and compressed on their own threads. Default compression is zstd level 1. The geometry column and columns distinct by construction (`meta:id`, `meta`, `refs`) are written without a dictionary. JSON columns are written as JSON text.
- Dense mode writes 2 KiB per touched block of 256 node IDs: about 8 bytes per node on a planet, more on extracts whose IDs are scattered.
- When profiling, check per-thread CPU before optimizing worker code: large jobs have been limited by a single serial thread more than once (the GeoParquet writer, the compact cache encoder).
- On the current code about half of CPU is zlib inflate, zstd and kernel I/O. Node cache lookups are the largest remaining part, and their cost is one memory miss per scattered node: search structures, prefetching and batching were measured and do not help; a denser cache does.
