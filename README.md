```
     ______   ______   ______   ___ __ __   ______      
    /_____/\ /_____/\ /_____/\ /__//_//_/\ /_____/\     
    \:::__\/ \:::_ \ \\::::_\/_\::\| \| \ \\:::_ \ \    
     \:\ \  __\:\ \ \ \\:\/___/\\:.      \ \\:\ \ \ \   
      \:\ \/_/\\:\ \ \ \\_::._\:\\:.\-/\  \ \\:\ \ \ \  
       \:\_\ \ \\:\_\ \ \ /____\:\\. \  \  \ \\:\_\ \ \ 
        \_____\/ \_____\/ \_____\/ \__\/ \__\/ \_____\/ 
```

Your favorite drink, now as a command line tool! This one won't give you a buzz, but it will convert your OpenStreetMap PBF and Mosaic files into a bunch of other formats with really good filtering, which is arguably more useful.

Why not use...

- **osmium**: Equally fast. Filtering is very basic. Only OSM output formats.
- **osm2pgsql**: Arguably better filtering with Lua scripting, but output limited to PostgreSQL
- **gdal**: swiss army knife of geospatial data manipulation, but not great at working with the OSM file format at scale.

There are many tools that fill the niche "I have OSM data but I want it in another format and transformed". Compare them and use what best fits your needs.

For a sense of speed: on an 8-core laptop, extracting all roads or all buildings of the United States to GeoParquet takes about half a minute (0.3.0 took over seven minutes; measurements are in [docs/performance.md](docs/performance.md)).

## Quick Start

> `just` commands are available for some common operations, see the [Justfile](Justfile) for details.

### Installation

```bash
cargo install --path .
```

### Basic Usage

```bash
cosmo convert \
  --input city.osm.pbf \
  --filters config.yaml \
  --output output.geojson
```

On Linux and macOS, the same command accepts a [Mosaic 1.0 snapshot](https://github.com/mvexel/mosaic):

```bash
cosmo convert -i city.mosaic -f config.yaml -o output.geojson
```

Cosmo reads Mosaic's inline way and relation geometry in tile order. With
`--bbox`, it tests completed feature geometries for intersection and skips
disjoint tiles when the configuration has no closed-way centroids. Area relations use
inline coordinates and the node IDs from their member ways. Node cache settings
apply to PBF inputs, and Mosaic inputs reject `--node-cache-file`.

### Example Filter Configuration

Extract named restaurants and cafes as points:

```yaml
table:
  name: pois
  filter: 'name & (amenity=restaurant|cafe)'
  geometry:
    node: true
    way: centroid      # Convert open ways to points
    closed_way: centroid
  columns:
    - name: name
      source: tag:name
    - name: cuisine
      source: tag:cuisine
    - name: osm_id
      source: meta:id
      type: integer
```

**See [examples/](examples/) for more filter configurations and the [Filter YAML Guide](docs/filter_yaml_guide.md) for a step by step guide and reference documentation.**

## Command Line Interface

### Convert Command

Convert and filter an OpenStreetMap PBF or Mosaic file.

```bash
cosmo convert [OPTIONS]
```

#### Required Options

| Option | Short | Description | Environment variable |
|--------|-------|-------------|----------------------|
| `--input <PATH>` | `-i` | Input OSM PBF or Mosaic file | `COSMO_INPUT` |
| `--filters <PATH>` | `-f` | Filter configuration (YAML) | `COSMO_FILTERS` |
| `--output <PATH>` | `-o` | Output file (`.geojson`, `.geojsonl`, `.parquet`, `.csv`, `.pmtiles`), or `-` for stdout in streaming formats (`geojsonl`, `csv`, `maproulette`) | `COSMO_OUTPUT` |

A configuration with several tables writes one file per table, `<table>.<extension>`, into the directory given as `--output`. Pass `--format` then, since a directory name usually has no extension to detect the format from; stdout is not available.

#### Common Options

| Option | Short | Description | Default | Environment variable |
|--------|-------|-------------|---------|----------------------|
| `--format <FORMAT>` | | Override format detection: `geojson`, `geojsonl`, `geoparquet`/`parquet`, `csv`, `pmtiles`/`mvt`, `maproulette` (`maproulette` is never detected and must be named) | Auto-detect from extension | `COSMO_FORMAT` |
| `--bbox <BBOX>` | | Filter by bounding box: `min_lon,min_lat,max_lon,max_lat` | None | `COSMO_BBOX` |
| `--all-tags` | | Include all OSM tags as JSON in addition to configured columns: a `tags` object in the properties of GeoJSON, GeoJSONL and MapRoulette features, a `properties` column in GeoParquet; CSV does not write them | false | `COSMO_ALL_TAGS` |
| `--missing-nodes <POLICY>` | | What to do with a way that references nodes the input does not contain: `drop`, `shorten` or `drop-areas` (see [Ways with missing nodes](#ways-with-missing-nodes)) | `drop` | `COSMO_MISSING_NODES` |
| `--jobs <N>` | `-j` | Parallel processing threads | All CPUs | `COSMO_JOBS` |
| `--verbose` | `-v` | Enable detailed logging | false | `COSMO_VERBOSE` |
| `--geoparquet-version <VERSION>` | | GeoParquet version to write: `2.0.0` or `1.1.0` (see [GeoParquet](#geoparquet)) | `2.0.0` | `COSMO_GEOPARQUET_VERSION` |
| `--parquet-compression <CODEC>` | | GeoParquet page compression: `none`, `snappy`, `zstd` or `zstd:LEVEL` (1-22; bare `zstd` is level 3) | `zstd:1` | `COSMO_PARQUET_COMPRESSION` |
| `--parquet-row-group-rows <ROWS>` | | Most rows in a GeoParquet row group (at least 1000) | 131072 | `COSMO_PARQUET_ROW_GROUP_ROWS` |
| `--manifest <PATH>` | | Write a completion manifest (JSON) after all outputs are finalized; the file must not exist (see [Service integrations](#service-integrations)) | None | none |
| `--json-events` | | Write progress and results as JSON lines on stderr (see [Service integrations](#service-integrations)) | false | none |

The three GeoParquet options are rejected for any other output format.

`--bbox` filters completed output geometries by intersection. It does not clip geometries, produce smaller PBF extracts, or preserve topology outside the input; use `osmium extract` before Cosmo when you need those guarantees.

#### Node Cache Options

OSM ways reference nodes by ID, so Cosmo needs a way to look up node coordinates when building way geometries. The node cache is built during the first pass through the PBF file, used during the second pass, and deleted when the run ends.

| Option | Description | Default | Environment variable |
|--------|-------------|---------|----------------------|
| `--node-cache-mode <MODE>` | Cache strategy: `auto`, `sparse`, `compact`, `dense`, `memory` | `auto` | `COSMO_NODE_CACHE_MODE` |
| `--node-cache <PATH>` | Custom cache file path (dense mode only; the file is rewritten by every run and kept afterwards) | Temp file in `$TMPDIR` if set, otherwise `/var/tmp` | `COSMO_NODE_CACHE` |
| `--node-cache-file <PATH>` | Read-only node cache built by `cosmo index-nodes` from the same input; no cache is built and the other node cache options are ignored | None | `COSMO_NODE_CACHE_FILE` |
| `--node-cache-max-nodes <N>` | Node IDs must be below this in a dense cache (explicit dense mode) | 16,000,000,000 | `COSMO_NODE_CACHE_MAX_NODES` |
| `--selective-memory-mb <MiB>` | On sorted inputs, memory budget for skipping the node cache when the filters need few nodes (see below) | 256 | `COSMO_SELECTIVE_MEMORY_MB` |

**Cache Modes:**
- **auto** - Runs a node ID pre-scan, then selects `memory` for inputs with at most 1,000,000 nodes, `sparse` for sorted sparse ID distributions (`compact` instead once the sparse cache would reach 512 MiB, about 33.5 million nodes), or `dense` when direct indexing is smaller or the node IDs are not sorted. Large inputs whose header declares `Sort.Type_then_ID` (anything written by `osmium sort`, Geofabrik and planet files) are sampled instead of pre-scanned. For a PBF that is unsorted or does not declare its order, Cosmo says so; sort it with `osmium sort`, or set `--node-cache-mode` explicitly to avoid the initial node pre-scan.
- **sparse** - Sorted array with binary search (O(log n)), a temporary file of 16 bytes per node. Best for regional extracts with sparse node ID coverage. **Requires sorted input** - PBF files from OSM/Geofabrik are sorted; use `osmium sort` if unsure
- **compact** - The same sorted nodes as `sparse`, bit-packed in blocks of 64 behind a block index: a temporary file roughly a third of the size (about 6 bytes per node instead of 16, depending on the data), so less scratch space and less memory for the same lookups. Same output as `sparse`. **Requires sorted input**, like `sparse`. Selected by `auto` from a sparse cache size of 512 MiB; below that the two perform alike, above it `compact` is faster as well as smaller
- **dense** - Direct array indexing by node ID (O(1)). File of 8 bytes per node ID, stored in blocks of 256 IDs; blocks without any node take no space. Best for dense node ID coverage or unsorted inputs that do not fit memory. Auto mode sizes dense caches from the pre-scanned maximum node ID; explicit dense mode uses `--node-cache-max-nodes`. Use `--node-cache` to place it on a large disk
- **memory** - In-memory HashMap (O(1)). No disk I/O but high RAM usage (~24+ bytes per node), so it is not an option for country or planet files. Auto mode only selects it for inputs with at most 1,000,000 nodes

**Why these options?** OSM node IDs are globally assigned, so even a small city extract can have IDs scattered across the global range. Auto mode uses real node count, max node ID, and sortedness instead of compressed file size: small inputs avoid disk with memory mode, sorted extracts use a sorted lookup file, and dense ID ranges use O(1) lookup.

**Skipping the cache.** On an input that declares `Sort.Type_then_ID`, when the filters select few enough ways (motorways, say, rather than all roads), Cosmo holds only the coordinates of the nodes those ways use in memory and builds no cache at all. This needed-nodes strategy is tried automatically where it is expected to be faster, stays within `--selective-memory-mb`, falls back to a node cache when it does not fit, and gives the same output. The rules are in the [service contract](docs/service-contract.md#needed-nodes-strategy).

**Reusing a node cache across runs.** When the same (unchanged, sorted) PBF is converted many times, build its node cache once with `cosmo index-nodes` and let every run open it read-only:

```bash
cosmo index-nodes --input utah-latest.osm.pbf --output utah-latest.nodecache
cosmo convert --input utah-latest.osm.pbf --node-cache-file utah-latest.nodecache \
  --filters examples/buildings.yaml --output buildings.parquet
```

The file is 16 bytes per node, or about a third of that with `index-nodes --layout compressed`. It records the length and a sampled digest of the input it was built from, and `convert` refuses a cache that is truncated, corrupt, or built from a different input instead of rebuilding one; `cosmo index-nodes --input FILE --verify CACHE` runs the same check on its own. Output is the same as with `--node-cache-mode sparse`. See [docs/service-contract.md](docs/service-contract.md#persisted-node-cache) for the other options and the format guarantees.

#### Example: Extract POIs from a Region

```bash
cosmo convert \
  --input utah-latest.osm.pbf \
  --filters examples/pois_simple.yaml \
  --output pois.geojsonl \
  --bbox -112.1,40.5,-111.8,40.8 \
  --node-cache-mode sparse \
  --verbose
```

### Validate Command

Validate a filter configuration without processing data:

```bash
cosmo validate <config.yaml> [--verbose]
```

### Ways with missing nodes

An extract that was cut without complete ways (for example `osmium extract --strategy simple`, or a rectangle cut from a larger file) contains ways that reference nodes outside the cut, which are not in the file. `--missing-nodes` (or `COSMO_MISSING_NODES`) chooses what Cosmo does with a way that some table selects and that has at least one such node:

- `drop` (default): the way is not written, in any table and whatever the geometry setting (including centroids). Every geometry Cosmo writes is then built from all the nodes of its way; the price is that ways crossing the edge of a clipped extract are absent from the output.
- `shorten`: the way is built from the nodes that were found, in their order, and is not written when fewer than two remain. Whether it is open or closed is judged from what remains. So a road is written with a straight jump across the gap, a building that loses a corner is written as a polygon with that corner cut off, and a building that loses the node it starts and ends at becomes a line (or nothing, in a table with `way: false`). Use it when a road that stops at the edge of the extract is better than no road. This was the only behaviour up to 0.3.0.
- `drop-areas`: lines are shortened, areas are not written. A shortened road is a shorter road, but a building without a corner is a wrong shape. A way with a missing node is left out of a table when the way is closed (in the input, or in what remains of it) and the table's `closed_way` is anything but `linestring`; in every other case it is written as under `shorten`. No polygon and no closed-way centroid is then built from an incomplete ring.

Multipolygon relations do not depend on the option: a relation is skipped whole when one of its `outer`/`inner` member ways is not in the input or has a node that is not in the input.

Cosmo warns about the first few affected ways and prints one summary at the end. With `--manifest` (or `--json-events`) the completion record has the numbers: `ways_with_missing_nodes`, `missing_node_refs`, the policy used (`missing_nodes`), and `ways_dropped_missing_nodes`, the number of ways that `drop` or `drop-areas` left out of at least one table that `shorten` would have written them to. The exact rules are in [docs/service-contract.md](docs/service-contract.md#missing-way-nodes).

```bash
cosmo convert -i clipped.osm.pbf -f examples/roads.yaml -o roads.parquet \
  --missing-nodes shorten --manifest manifest.json
```

### Environment Variables

Most options can also be set through an environment variable with the `COSMO_` prefix, listed in the option tables above (`--manifest` and `--json-events` have none); an option on the command line wins:

```bash
export COSMO_INPUT=city.osm.pbf
export COSMO_FILTERS=config.yaml
export COSMO_OUTPUT=output.geojsonl
cosmo convert
```

## Filter Configuration

Filters are defined in YAML and consist of:

1. **Filter DSL** - Which features to extract
2. **Geometry configuration** - How to handle nodes/ways/relations
3. **Columns** - Which tags/metadata to include

### Filter DSL Quick Reference

| Syntax | Description | Example |
|--------|-------------|---------|
| `key` | Tag exists | `highway` |
| `key=value` | Exact match | `highway=primary` |
| `key=v1\|v2` | Match any value | `amenity=cafe\|restaurant` |
| `expr1 & expr2` | Logical AND | `highway & name` |
| `expr1 \| expr2` | Logical OR | `amenity \| shop` |
| `key=*pattern*` | Glob matching | `highway=*_link` |
| `key>=value` | Numeric comparison | `lanes>=2` |
| `meta:version >= 2`, `meta:timestamp >= "2024-01-01"` | OSM metadata comparison | Matches by version, timestamp, user, uid, changeset, visibility, id, or element type |

**See the [Filter YAML Guide](docs/filter_yaml_guide.md) for complete syntax and examples**

### Column Sources

Extract data from OSM features:

| Source | Description | Example |
|--------|-------------|---------|
| `tag:key` | OSM tag value | `source: tag:name` |
| `meta:field` | Metadata field (id, type, version, timestamp, uid, user, changeset, visible) | `source: meta:id` |
| `tags` | All tags as JSON | `source: tags` (with `type: json`) |
| `meta` | All metadata as JSON | `source: meta` (with `type: json`) |
| `refs` | Way node IDs as JSON array | `source: refs` (with `type: json`) |
| `mapping:name` | Apply categorization mapping | `source: mapping:poi_class` |
| `const:value` | Literal value typed by the column's `type` | `source: const:buildings-v1` |
| `expr:CEL` | Compute with CEL expression | `source: 'expr:has(tags.name_en) ? tags.name_en : tags.name'` |

**Column Types:** `string` (default), `integer`, `float`, `json`

**See the [Filter YAML Guide](docs/filter_yaml_guide.md#column-sources) for details and advanced features**

### Spatial Filtering

In addition to tag-based filtering, the `--bbox min_lon,min_lat,max_lon,max_lat` option restricts output to features whose resolved geometry intersects a bounding box (see [Common Options](#common-options)). It filters by intersection only — it does not clip geometries or produce a smaller PBF; use `osmium extract` first when you need a topology-preserving cut.

```bash
cosmo convert -i utah-latest.osm.pbf -f config.yaml -o pois.geojsonl \
  --bbox -112.1,40.5,-111.8,40.8
```

## Output Formats

Features are written in input file order. The output does not depend on `--jobs`: the same input and configuration give the same bytes on every run.

**Coordinate precision.** OSM stores coordinates as integers in units of 1e-7 degrees (about 1 cm). Cosmo writes each as the double nearest to that decimal value, so text formats show at most 7 decimals (`40.7127753`, never `40.712775300000004`), and a node has exactly the same coordinates as a point feature and as a vertex of a way or relation. A PBF may declare a finer resolution (a block `granularity` or offset that is not a multiple of 100 nanodegrees; ordinary OSM extracts and planet files do not). Point features then keep the full precision, while coordinates finer than 1e-7 degrees are rounded to the nearest 1e-7 for way and relation geometry, because node caches store 1e-7 degrees; one warning per run says so.

### GeoJSON
Complete FeatureCollection in a single file. Best for small extracts and web mapping.

### GeoJSONL (Newline-Delimited GeoJSON)
One Feature per line. Supports streaming to stdout (`--output -`) for piping to other tools:
```bash
cosmo convert -i data.osm.pbf -f config.yaml -o - | tippecanoe
```

### GeoParquet
Columnar format with spatial metadata, written according to [GeoParquet 2.0.0](https://geoparquet.org/releases/v2.0.0/). Geometry uses WKB with the native Parquet `GEOMETRY` logical type, WGS 84 longitude/latitude coordinates, and planar edges. The file metadata records the geometry types actually written, including multipolygons and geometry collections. Readers must support GeoParquet 2.0 / Parquet geometry logical types. For older readers, pass `--geoparquet-version 1.1.0` (or set `COSMO_GEOPARQUET_VERSION=1.1.0`) to write legacy WKB without the native logical type. Both versions include accurate geometry-type metadata; the option applies to every table in multi-table exports.

Pages are compressed with Zstandard level 1 by default: about a third smaller than uncompressed at no measurable cost in conversion time. Pass `--parquet-compression none`, `snappy`, `zstd` or `zstd:LEVEL` (1-22; bare `zstd` is level 3), or set `COSMO_PARQUET_COMPRESSION`, to choose another; the option applies to every table.

Row groups hold 131,072 rows by default, about what DuckDB and GDAL write. Pass `--parquet-row-group-rows N` (at least 1000), or set `COSMO_PARQUET_ROW_GROUP_ROWS`, for another size; the option applies to every table. Smaller row groups need less memory while writing and while reading, and a reader that gives each row group a thread scans the file in parallel, for a slightly larger file. The rows, their order and their values are the same for every size.

The `geometry` column and the columns that are different in every row by construction (`meta:id`, `meta`, `refs`) are stored as plain values; every other column is dictionary-encoded per row group, falling back to plain values where a dictionary would grow past 1 MiB. All data pages are version 1 pages in the `PLAIN` or `RLE_DICTIONARY` encoding, which every Parquet reader reads.

Up to 0.3.0, files were uncompressed, had row groups of 1,048,576 rows and wrote every column with a dictionary first, so GeoParquet files differ byte for byte from those of earlier versions while holding the same rows; the [changelog](CHANGELOG.md) has the details.

Optional bounding boxes, covering columns, and geospatial statistics are not currently emitted.

GeoParquet writes only declared columns plus `geometry` by default. When `--all-tags` is enabled, it also writes a `properties` JSON column containing the extra tag payload. A `type: json` column (`tags`, `meta`, `refs`, a JSON `const:`) is a UTF-8 string column holding the compact JSON text of the value, the same text GeoJSONL embeds, with object keys sorted; it is NULL only when the element has no such value (`refs` of a node). Parse it in the reader, for example `tags::JSON` in DuckDB.

**Note:** GeoParquet output is not spatially sorted. For best performance, sort with DuckDB's Hilbert function. See [CloudNativeGeo best practices](https://cloudnativegeo.org/blog/2025/01/using-duckdbs-hilbert-function-with-geoparquet/).

### CSV
CSV with declared columns plus a WKT `geometry` column. Supports streaming to stdout (`--output -`).

### PMTiles (vector tiles)

`--format pmtiles` (or an output path ending in `.pmtiles`) writes a [PMTiles](https://docs.protomaps.com/pmtiles/) v3 archive of Mapbox Vector Tiles: a single file a web map can read over HTTP range requests, with no tile server.

```sh
cosmo convert -i utah.osm.pbf -f examples/buildings.yaml -o buildings.pmtiles --max-zoom 14
```

- **One archive per table**, with one layer named after the table. A configuration with several tables writes `<table>.pmtiles` files into the output directory, like the other formats.
- **Attributes** are the table's columns: strings, integers and floats as such, JSON columns as their scalar value or as JSON text. With `--all-tags` the tags are one `tags` attribute holding JSON text.
- **Zooms**: `--min-zoom` (default 0) and `--max-zoom` (default 14, at most 16). At the maximum zoom every feature is written in full detail, so clients can overzoom from it. Below it, geometry is simplified to the tile grid, lines and polygons too small to see are left out, and points are thinned to one per 64 tile units. The archive's header states the zooms that actually have tiles: buildings, for example, only start to appear around zoom 9.
- **No tile size limit.** Nothing is dropped by importance, so dense data makes large tiles at middle zooms (all roads of a US state: up to about 2 MB per tile around zoom 8 to 10). Filter the table to what a zoom range should show, or raise `--min-zoom`.
- Tiles are 4096 units with a 64-unit buffer, gzip-compressed, and written in tile ID order (a clustered archive). The same input, filters and options give the same bytes whatever `--jobs` is.
- Tile records are sorted on disk before the archive is assembled, in compressed `cosmo-tiles-*` files in the temporary directory (`TMPDIR`) that are removed at the end: expect scratch use of about the size of the archive, on top of the node cache. Measured on 4 threads: all roads of the United States take a little over 5 minutes and make an 8.0 GB archive with 9.5 GB of tile records on scratch; the buildings of California take 25 seconds for 0.6 GB. Output to stdout is not supported.
- An archive for a table without features has no tiles; `pmtiles verify` rejects such an archive, readers accept it.

### MapRoulette

MapRoulette is a platform for creating and managing OSM mapping tasks. Cosmo's `maproulette` format writes RFC 7464 records: each line starts with the record-separator byte and contains a FeatureCollection with one task feature, ready for MapRoulette's [line-by-line GeoJSON](https://learn.maproulette.org/en-US/documentation/line-by-line-geojson/) challenge upload.

## Service integrations

For asynchronous workers and other automation, see the [versioned subprocess contract](docs/service-contract.md). Use `--json-events` for JSON Lines on stderr (phases, progress counters, diagnostics, and one terminal record) and `convert --manifest PATH` for an atomic completion manifest with per-table feature counts, file sizes and peak memory. A failure record carries a stable code and a class (`input`, `environment`, `internal`) for retry decisions. The contract also covers building and verifying reusable node caches with `cosmo index-nodes`.

## Agent skill

`skills/cosmo-filters` is an [Agent Skill](https://agentskills.io) that teaches a coding agent to write, translate (from Overpass QL) and explain Cosmo filter configurations.

In Claude Code, install it as a plugin from this repository:

```
/plugin install cosmo-filters --marketplace mvexel/cosmo
```

On Claude Code older than 2.1.275, use two steps: `/plugin marketplace add mvexel/cosmo`, then `/plugin install cosmo-filters@cosmo`.

For other agents that read Agent Skills, copy the `skills/cosmo-filters` directory into the agent's skills directory.

## Documentation

- **[Filter YAML Guide](docs/filter_yaml_guide.md)** - Complete reference for filter syntax, mappings, CEL expressions, and examples
- **[Sink Development Guide](docs/sinks.md)** - How to implement new output formats
- **[Subprocess Contract](docs/service-contract.md)** - Machine-readable events, failure classes, and completion manifests
- **[Examples Directory](examples/)** - Sample filter configurations for common use cases
- **[Changelog](CHANGELOG.md)** - What changed in each release, including output and compatibility changes

## License

ISC
