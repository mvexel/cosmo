```
     ______   ______   ______   ___ __ __   ______      
    /_____/\ /_____/\ /_____/\ /__//_//_/\ /_____/\     
    \:::__\/ \:::_ \ \\::::_\/_\::\| \| \ \\:::_ \ \    
     \:\ \  __\:\ \ \ \\:\/___/\\:.      \ \\:\ \ \ \   
      \:\ \/_/\\:\ \ \ \\_::._\:\\:.\-/\  \ \\:\ \ \ \  
       \:\_\ \ \\:\_\ \ \ /____\:\\. \  \  \ \\:\_\ \ \ 
        \_____\/ \_____\/ \_____\/ \__\/ \__\/ \_____\/ 
```

Your favorite drink, now as a command line tool! This one won't give you a buzz, but it will convert your OSM PBF files into a bunch of other formats with really good filtering, which is arguably more useful.

Why not use...

- **osmium**: Equally fast. Filtering is very basic. Only OSM output formats.
- **osm2pgsql**: Arguably better filtering with Lua scripting, but output limited to PostgreSQL
- **gdal**: swiss army knife of geospatial data manipulation, but not great at working with the OSM file format at scale.

There are many tools that fill the niche "I have OSM data but I want it in another format and transformed". Compare them and use what best fits your needs.

## Quick Start

> `just` commands are available for some common operations, see [justfile](justfile) for details.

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

Convert and filter an OSM PBF file.

```bash
cosmo convert [OPTIONS]
```

#### Required Options

| Option | Short | Description |
|--------|-------|-------------|
| `--input <PATH>` | `-i` | Input OSM PBF file |
| `--filters <PATH>` | `-f` | Filter configuration (YAML) |
| `--output <PATH>` | `-o` | Output file (`.geojson`, `.geojsonl`, `.parquet`, `.csv`) or `-` for stdout in streaming formats (`geojsonl`, `csv`, `maproulette`) |

#### Common Options

| Option | Short | Description | Default |
|--------|-------|-------------|---------|
| `--format <FORMAT>` | | Override format detection: `geojson`, `geojsonl`, `geoparquet`/`parquet`, `csv`, `maproulette` | Auto-detect from extension |
| `--bbox <BBOX>` | | Filter by bounding box: `min_lon,min_lat,max_lon,max_lat` | None |
| `--all-tags` | | Include all OSM tags as JSON in addition to configured columns | false |
| `--verbose` | `-v` | Enable detailed logging | false |
| `--jobs <N>` | `-j` | Parallel processing threads | All CPUs |
| `--missing-nodes <POLICY>` | | What to do with a way that references nodes the input does not contain: `drop`, `shorten` or `drop-areas` (see [Ways with missing nodes](#ways-with-missing-nodes)) | `drop` |

`--bbox` filters completed output geometries by intersection. It does not clip geometries, produce smaller PBF extracts, or preserve topology outside the input; use `osmium extract` before Cosmo when you need those guarantees.

#### Node Cache Options

OSM ways reference nodes by ID, so Cosmo needs a way to look up node coordinates when building way geometries. The node cache is built during the first pass through the PBF file and used during the second pass.

| Option | Description | Default |
|--------|-------------|---------|
| `--node-cache-mode <MODE>` | Cache strategy: `auto`, `sparse`, `compact`, `dense`, `memory` | `auto` |
| `--node-cache <PATH>` | Custom cache file path (dense mode only) | Temp file in `$TMPDIR` if set, otherwise `/var/tmp` |
| `--node-cache-file <PATH>` | Read-only node cache built by `cosmo index-nodes` from the same input; skips node pre-scan and indexing | none |
| `--node-cache-max-nodes <N>` | Maximum node ID to allocate address space for (dense mode) | 16,000,000,000 |
| `--selective-memory-mb <MiB>` | On sorted inputs, skip the node cache when the nodes the filters need fit this much RAM (see [service contract](docs/service-contract.md#needed-nodes-strategy)) | 256 |

**Cache Modes:**
- **auto** - Runs a node ID pre-scan, then selects `memory` for small inputs, `sparse` for sorted sparse ID distributions (`compact` instead once the sparse cache would reach 512 MiB, about 33.5 million nodes), or `dense` when direct indexing is smaller or sparse is unavailable. Large inputs whose header declares `Sort.Type_then_ID` (anything written by `osmium sort`, Geofabrik and planet files) are sampled instead of pre-scanned. For a large PBF that is unsorted or does not declare its order, Cosmo says so; sort it with `osmium sort`, or set `--node-cache-mode` explicitly to avoid the initial node pre-scan.
- **sparse** - Sorted array with binary search (O(log n)). Low memory, best for regional extracts with sparse node ID coverage. **Requires sorted input** - PBF files from OSM/GeoFabrik are sorted; use `osmium sort` if unsure
- **compact** - The same sorted nodes as `sparse`, bit-packed in blocks of 64 behind a block index: a temporary file roughly a third of the size (about 5.5 bytes per node instead of 16, depending on the data), so less scratch space and less page cache for the same lookups. Same output as `sparse`. **Requires sorted input**, like `sparse`. Selected by `auto` for large sorted inputs (sparse cache of 4 GiB or more); slightly slower than `sparse` when everything fits in memory, faster and far smaller when it does not
- **dense** - Direct array indexing by node ID (O(1)). File of 8 bytes per node ID, stored in blocks of 256 IDs; blocks without any node take no space. Best for dense node ID coverage or unsorted inputs that do not fit memory. Auto mode sizes dense caches from the pre-scanned maximum node ID; explicit dense mode uses `--node-cache-max-nodes`. Use `--node-cache` to place it on a large disk
- **memory** - In-memory HashMap (O(1)). No disk I/O but high RAM usage (~24+ bytes per node). Auto mode only selects it for inputs with at most 1,000,000 nodes; for planet processing you'd need 384GB+ RAM

**Why these options?** OSM node IDs are globally assigned, so even a small city extract can have IDs scattered across the global range. Auto mode uses real node count, max node ID, and sortedness instead of compressed file size: small inputs avoid disk with memory mode, sorted sparse extracts use compact sparse lookup, and dense ID ranges use O(1) mmap lookup.

**Reusing a node cache across runs.** When the same (unchanged, sorted) PBF is converted many times, build its node cache once and let every run open it read-only:

```bash
cosmo index-nodes --input utah-latest.osm.pbf --output utah-latest.nodecache
cosmo convert --input utah-latest.osm.pbf --node-cache-file utah-latest.nodecache \
  --filters examples/buildings.yaml --output buildings.parquet
```

The file is 16 bytes per node. It records the length and a sampled digest of the input it was built from, and `convert` refuses a cache that is truncated, corrupt, or built from a different input instead of rebuilding one. Output is the same as with `--node-cache-mode sparse`. See [docs/service-contract.md](docs/service-contract.md#persisted-node-cache) for the format guarantees.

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
- `shorten`: the way is built from the nodes that were found, in their order, as if the others had never been part of it. It is not written when fewer than two nodes remain. What remains is treated like any other way: if its first and last remaining coordinates are equal it is a closed way (`closed_way` applies), otherwise an open way (`way` applies). So a road is written with a straight jump across the gap; a building that loses a corner is written as a polygon with that corner cut off; and a building that loses the node it starts and ends at is no longer closed, and becomes a line (or nothing, in a table with `way: false`). Use it when a road that stops at the edge of the extract is better than no road. This was the only behaviour before the option existed.
- `drop-areas`: lines are shortened, areas are not written. A shortened road is a shorter road, but a building without a corner is a wrong shape. The decision is made per table, since tables can set `closed_way` differently. A way with a missing node is not written to a table when both hold:
  1. the way is closed, judged by its node references as they are in the input (the first equals the last, and there are at least four), or what remains of it is closed (the first remaining coordinate equals the last);
  2. the table's `closed_way` is `polygon`, `centroid` or `false`, that is, anything but `linestring`.

  In every other case the way is written as under `shorten`: an open way in any table, and a closed way in a table with `closed_way: linestring`. So under `drop-areas` no polygon and no closed-way centroid is built from a way with a missing node; a building that lost the node it starts and ends at is not written as a line by the table's `way:` rule; and a table with `closed_way: false`, which asked for no closed ways, does not get the rest of one as a line either. The centroid of an open way (`way: centroid`) is still computed from the nodes that remain.

Multipolygon relations do not depend on the option: a relation is skipped whole under either choice when one of its `outer`/`inner` member ways is not in the input or has a node that is not in the input.

Cosmo warns about the first few affected ways and prints one summary at the end. With `--manifest` (or `--json-events`) the completion record has the numbers: `ways_with_missing_nodes`, `missing_node_refs`, the policy used (`missing_nodes`), and `ways_dropped_missing_nodes`, the number of ways that `drop` or `drop-areas` left out of at least one table that `shorten` would have written them to. See [docs/service-contract.md](docs/service-contract.md#missing-way-nodes).

```bash
cosmo convert -i clipped.osm.pbf -f examples/roads.yaml -o roads.parquet \
  --missing-nodes shorten --manifest manifest.json
```

### Environment Variables

All options support environment variables with the `COSMO_` prefix:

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
| `tags` | All tags as JSON | `source: tags` (requires `type: json`) |
| `meta` | All metadata as JSON | `source: meta` (requires `type: json`) |
| `refs` | Way node IDs as JSON array | `source: refs` (requires `type: json`) |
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

Row groups hold 131,072 rows by default, about what DuckDB and GDAL write. Pass `--parquet-row-group-rows N` (at least 1000), or set `COSMO_PARQUET_ROW_GROUP_ROWS`, for another size; the option applies to every table. Smaller row groups need less memory while writing and while reading, and a reader that gives each row group a thread scans the file in parallel; the file gets slightly larger (0.1 to 0.3% at 16,384 rows on regional roads and buildings extracts, compared with 1,048,576 rows). Before this version every row group held 1,048,576 rows: `--parquet-row-group-rows 1048576` gives that layout. The rows, their order and their values are the same for every size, only the bytes of the file differ, and for a given size they do not depend on `--jobs`.

How a column is encoded follows from what it holds, as the configuration says it, never from the data. The `geometry` column and the columns that are different in every row by construction (`meta:id`, `meta`, `refs`) are stored as plain values. Every other column (tags, mappings, constants, expressions, the other metadata fields, and `properties`) starts each row group with a dictionary, which suits values that repeat, such as a `highway` or `building` tag; where a column's dictionary would grow past 1 MiB within a row group (names in a large table, for instance) the Parquet writer continues with plain values. All data pages are version 1 pages in the `PLAIN` or `RLE_DICTIONARY` encoding, which every Parquet reader reads. Before this version every column was written with a dictionary first, the geometry and the IDs too, so the bytes of every GeoParquet file differ from those of earlier versions (files are 0.1 to 2% smaller); the rows, their order and their values are the same.

Optional bounding boxes, covering columns, and geospatial statistics are not currently emitted.

GeoParquet writes only declared columns plus `geometry` by default. When `--all-tags` is enabled, it also writes a `properties` JSON column containing the extra tag payload. A `type: json` column (`tags`, `meta`, `refs`, a JSON `const:`) is a UTF-8 string column holding the compact JSON text of the value, the same text GeoJSONL embeds, with object keys sorted; it is NULL only when the element has no such value (`refs` of a node). Parse it in the reader, for example `tags::JSON` in DuckDB.

**Note:** GeoParquet output is not spatially sorted. For best performance, sort with DuckDB's Hilbert function. See [CloudNativeGeo best practices](https://cloudnativegeo.org/blog/2025/01/using-duckdbs-hilbert-function-with-geoparquet/).

### CSV
CSV with declared columns plus a WKT `geometry` column. Supports streaming to stdout (`--output -`).

### MapRoulette

MapRoulette is a platform for creating and managing OSM mapping tasks. Cosmo's `maproulette` format writes RFC 7464 records: each line starts with the record-separator byte and contains a FeatureCollection with one task feature, ready for MapRoulette's [line-by-line GeoJSON](https://learn.maproulette.org/en-US/documentation/line-by-line-geojson/) challenge upload.

## Service integrations

For asynchronous workers and other automation, see the [versioned subprocess contract](docs/service-contract.md). Use `--json-events` for JSONL progress on stderr and `convert --manifest PATH` for an atomic completion manifest.

## Documentation

- **[Filter YAML Guide](docs/filter_yaml_guide.md)** - Complete reference for filter syntax, mappings, CEL expressions, and examples
- **[Sink Development Guide](docs/sinks.md)** - How to implement new output formats
- **[Subprocess Contract](docs/service-contract.md)** - Machine-readable events, failure classes, and completion manifests
- **[Examples Directory](examples/)** - Sample filter configurations for common use cases

## License

ISC
