# OSM Data Transformation Tools: A Comparative Analysis

This document compares tools for transforming OpenStreetMap PBF data into analytical formats, with a focus on filtering capabilities, use cases, and how Cosmo fits into this ecosystem.

## Executive Summary

| Tool               | Primary Use Case                                | Filtering Approach            | Output Formats                | Scale             |
| ------------------ | ----------------------------------------------- | ----------------------------- | ----------------------------- | ----------------- |
| **Cosmo**          | Extract filtered OSM data to analytical formats | Declarative YAML DSL + CEL    | GeoJSON, GeoJSONL, GeoParquet | City to planet    |
| **Planetiler**     | Generate vector tiles for rendering             | YAML schema + CEL expressions | MBTiles, PMTiles              | Extract to planet |
| **GDAL/ogr2ogr**   | General format conversion                       | SQL-like `-where` clauses     | 80+ formats                   | Small to medium   |
| **DuckDB Spatial** | Ad-hoc SQL analysis                             | SQL queries                   | Parquet, CSV, etc.            | Small to region   |
| **osm2pgsql**      | Load OSM into PostgreSQL                        | Lua flex scripts              | PostgreSQL/PostGIS            | City to planet    |
| **osmium**         | OSM file manipulation                           | Tag filter expressions        | PBF, XML, OPL                 | Any size          |

## Tool Profiles

### Cosmo

**What it is**: A Rust CLI tool for extracting filtered, transformed geospatial data from OSM PBF files to analytical formats.

**Primary use case**: Repeatable, declarative extraction of specific OSM features for data analysis, ML pipelines, or downstream processing.

**Strengths**:

- Declarative YAML configuration (version-controllable, CI/CD friendly)
- Automatic geometry construction (ways, closed polygons, centroids)
- Parallel processing with optimized node caching
- Single command execution, no intermediate database
- CEL expressions for computed columns
- First-match-wins mappings for categorization
- Memory-efficient at scale (sparse/dense node caching)

**Limitations**:

- No real-time updates (batch processing only)
- Relations support limited
- No SQL flexibility for ad-hoc queries
- No vector tile output (use with tippecanoe for tiles)

**Best for**: Repeatable ETL pipelines, CI/CD workflows, ML feature extraction, GeoParquet generation

---

### Planetiler

**What it is**: A Java-based vector tile generator that creates MBTiles/PMTiles from OSM and other sources.

**Primary use case**: Generate vector tiles for web map rendering at multiple zoom levels.

**Strengths**:

- Extremely fast (planet in ~30 minutes on high-end hardware)
- YAML configurable schemas with CEL expressions
- Tile-level post-processing (merge lines, simplify polygons)
- Zoom-level aware filtering and styling
- Built-in OpenMapTiles schema support
- Handles Natural Earth, shapefiles, and GeoPackage sources

**Limitations**:

- Output is vector tiles only (not analytical formats)
- No real-time updates (full imports only)
- Requires Java 21+
- Complex cross-tile feature joining is difficult

**Best for**: Generating basemaps, creating PMTiles for serverless hosting, OpenMapTiles-compatible tiles

---

### GDAL/ogr2ogr

**What it is**: The Swiss Army knife of geospatial format conversion.

**Primary use case**: Convert between geospatial formats with optional filtering and transformation.

**Strengths**:

- Supports 80+ vector formats
- SQL-like filtering with `-where` and `-sql`
- Mature, well-documented, widely available
- Can reproject, clip, and transform on the fly
- Works with any spatial database

**Limitations**:

- OSM driver is single-threaded and slow for large files
- Documentation explicitly warns against using OSM driver for large files
- Limited tag-based filtering compared to specialized tools
- No parallel processing for OSM
- Predefined layers (points, lines, multipolygons) may not match desired output

**Best for**: Small extracts, format conversion, integration with existing GDAL workflows

---

### DuckDB Spatial

**What it is**: An embedded analytical database with spatial extensions.

**Primary use case**: Ad-hoc SQL analysis of geospatial data.

**Strengths**:

- Full SQL flexibility for complex queries
- Can join OSM with other datasets
- Fast analytical queries on loaded data
- Arrow/Parquet integration
- No separate database server needed

**Limitations**:

- `ST_ReadOSM`: Fast but no geometry construction (must manually join nodes to ways)
- `ST_Read` (GDAL): Automatic geometry but very slow for files >10MB
- Way geometry construction requires memory-intensive joins (OOM risk)
- No parallel PBF block processing
- Relations handling is complex

**Best for**: Ad-hoc analysis, joining OSM with census/demographic data, one-off queries

---

### osm2pgsql

**What it is**: The standard tool for loading OSM data into PostgreSQL/PostGIS.

**Primary use case**: Load OSM into PostgreSQL for rendering or analysis with full SQL access.

**Strengths**:

- Lua flex mode for full transformation control
- Real-time updates via replication
- Full SQL access after loading
- Industry standard for tile rendering backends
- Handles relations well

**Limitations**:

- Requires PostgreSQL database setup
- Initial import is slow (hours to days for planet)
- High disk and memory requirements
- Two-step process (load, then query)
- Lua scripting requires programming knowledge

**Best for**: Production tile rendering, real-time updated maps, complex SQL analysis

---

### osmium

**What it is**: A toolkit for working with OSM data files.

**Primary use case**: Filter, sort, merge, and manipulate OSM files.

**Strengths**:

- Blazing fast for file operations
- Tag filter expressions for extraction
- Can sort unsorted PBF files
- Merge and diff operations
- Export to various formats

**Limitations**:

- Limited transformation capabilities
- No geometry construction for export
- Not designed for analytical output
- Tag filters are simpler than Cosmo's DSL

**Best for**: Pre-processing PBF files, extracting regions, sorting for downstream tools

---

## Filtering Capabilities Comparison

### Filter Expression Syntax

| Feature              | Cosmo                   | Planetiler                        | GDAL                        | DuckDB                           | osm2pgsql                 | osmium             |
| -------------------- | ----------------------- | --------------------------------- | --------------------------- | -------------------------------- | ------------------------- | ------------------ |
| Tag exists           | `name`                  | `natural: __any__`                | `name IS NOT NULL`          | `tags->>'name' IS NOT NULL`      | `object.tags.name`        | `name`             |
| Tag equals           | `highway=primary`       | `highway: primary`                | `highway='primary'`         | `tags->>'highway'='primary'`     | `tags.highway=='primary'` | `highway=primary`  |
| Multiple values      | `amenity=cafe\|bar`     | `amenity: [cafe, bar]`            | `amenity IN ('cafe','bar')` | `tags->>'amenity' IN (...)`      | `tags.amenity in {...}`   | `amenity=cafe,bar` |
| Glob patterns        | `highway=*_link`        | `highway: "%_link"`               | `highway LIKE '%_link'`     | `tags->>'highway' LIKE '%_link'` | Lua patterns              | N/A                |
| Numeric comparison   | `lanes>=2`              | CEL: `int(feature.tags.lanes)>=2` | `lanes >= 2`                | `(tags->>'lanes')::int >= 2`     | `tonumber(tags.lanes)>=2` | N/A                |
| Boolean AND          | `highway & name`        | `__all__: [...]`                  | `highway AND name`          | `... AND ...`                    | `and` operator            | `highway name`     |
| Boolean OR           | `highway \| railway`    | `__any__: {...}`                  | `highway OR railway`        | `... OR ...`                     | `or` operator             | `highway,railway`  |
| Boolean NOT          | `!building=residential` | `__not__: {...}`                  | `NOT building='res'`        | `NOT ...`                        | `not` operator            | N/A                |
| Computed expressions | CEL: `has(tags.x)?...`  | CEL: `${...}`                     | Limited                     | Full SQL                         | Full Lua                  | N/A                |

### Categorization/Mapping

| Tool           | Approach                                       | Example                                                |
| -------------- | ---------------------------------------------- | ------------------------------------------------------ |
| **Cosmo**      | First-match-wins `mappings:` with filter rules | `mapping:poi_class` returns "restaurant", "cafe", etc. |
| **Planetiler** | Match expressions with `value:` + conditions   | Inline value matching in attributes                    |
| **GDAL**       | SQL CASE statements                            | `CASE WHEN amenity='cafe' THEN 'food' END`             |
| **DuckDB**     | SQL CASE statements                            | Same as GDAL                                           |
| **osm2pgsql**  | Lua functions                                  | Custom Lua classification functions                    |

### Geometry Handling

| Feature                 | Cosmo               | Planetiler       | GDAL OSM    | DuckDB       |
| ----------------------- | ------------------- | ---------------- | ----------- | ------------ |
| Node to Point           | Yes                 | Yes              | Yes         | Yes          |
| Way to LineString       | Yes                 | Yes              | Yes         | Manual joins |
| Closed way to Polygon   | Yes                 | Yes              | Yes         | Manual joins |
| Way/Polygon to Centroid | Yes                 | Yes              | ST_Centroid | Manual       |
| Relation to Geometry    | Limited             | Yes              | Yes         | Complex      |
| Geometry simplification | No (use tippecanoe) | Yes (tile-level) | Yes         | Yes          |

---

## Use Case Decision Matrix

| Your Need                                  | Best Tool           | Why                                                   |
| ------------------------------------------ | ------------------- | ----------------------------------------------------- |
| **Repeatable POI extraction to Parquet**   | Cosmo               | Declarative config, single command, GeoParquet native |
| **Generate basemap vector tiles**          | Planetiler          | Purpose-built, zoom-aware, OpenMapTiles schema        |
| **Ad-hoc "how many cafes in Paris?"**      | DuckDB              | SQL flexibility, quick exploration                    |
| **Real-time updated tile server**          | osm2pgsql + pg_tile | Database + replication support                        |
| **Convert small extract to Shapefile**     | ogr2ogr             | Simple, standard tool                                 |
| **Pre-filter PBF before processing**       | osmium              | Fast file-level filtering                             |
| **ML feature engineering pipeline**        | Cosmo               | Version-controlled config, CI/CD integration          |
| **Complex spatial joins with census data** | DuckDB or PostGIS   | Full SQL capabilities                                 |
| **Generate PMTiles for static hosting**    | Planetiler          | Direct PMTiles output                                 |
| **Extract buildings with computed area**   | Cosmo               | CEL expressions in declarative config                 |

---

## Performance Comparison

### Processing Speed (Approximate)

| Tool                  | Small Extract (<100MB) | Country (~5GB)    | Planet (~70GB)       |
| --------------------- | ---------------------- | ----------------- | -------------------- |
| **Cosmo**             | Seconds                | Minutes           | Hours                |
| **Planetiler**        | Seconds                | Minutes           | 30-60 min (high-end) |
| **GDAL OSM**          | Minutes                | Hours             | Not recommended      |
| **DuckDB ST_ReadOSM** | Seconds (no geom)      | Minutes (no geom) | OOM risk             |
| **osm2pgsql**         | Minutes                | Hours             | Days                 |
| **osmium**            | Seconds                | Minutes           | 10-30 min            |

### Memory Requirements

| Tool           | Memory Model                                            |
| -------------- | ------------------------------------------------------- |
| **Cosmo**      | Configurable: sparse (low), dense (mmap), memory (high) |
| **Planetiler** | Requires ~0.5x PBF size as RAM                          |
| **GDAL**       | Unbounded (can OOM on large files)                      |
| **DuckDB**     | High for way geometry construction                      |
| **osm2pgsql**  | Requires ~1-2x PBF size, or slim mode with database     |

---

## Workflow Examples

### Cosmo: Extract Named POIs to GeoParquet

```bash
# Single command, declarative config
cosmo convert --input region.osm.pbf \
      --output pois.parquet \
      --format parquet \
      --filters pois.yaml
```

```yaml
# pois.yaml - version controlled
tables:
  pois:
    filter: "name & (amenity | shop | tourism)"
    geometry:
      node: true
      way: centroid
      closed_way: centroid
    columns:
      - name: name
        source: tag:name
        type: string
      - name: class
        source: mapping:poi_class
        type: string
      - name: tags
        source: tags
        type: json

mappings:
  poi_class:
    rules:
      - match: "amenity=restaurant|cafe"
        value: food
      - match: "shop=*"
        value: retail
    default: other
```

### Planetiler: Generate Vector Tiles

```bash
java -jar planetiler.jar generate-custom \
  --schema=custom.yml \
  --osm-path=region.osm.pbf \
  --output=tiles.pmtiles
```

```yaml
# custom.yml
schema_name: Custom POIs
sources:
  osm:
    type: osm
    local_path: region.osm.pbf
layers:
  - id: pois
    features:
      - source: osm
        geometry: point
        include_when:
          amenity: __any__
        attributes:
          - key: name
            tag_value: name
          - key: class
            value:
              restaurant: { amenity: restaurant }
              cafe: { amenity: cafe }
              other: otherwise
```

### DuckDB: Ad-hoc Analysis

```sql
-- Quick count query (no geometry needed)
SELECT tags->>'amenity' as type, COUNT(*)
FROM ST_ReadOSM('region.osm.pbf', 'nodes')
WHERE tags->>'amenity' IS NOT NULL
GROUP BY 1 ORDER BY 2 DESC;
```

### GDAL: Simple Conversion

```bash
# Small file only!
ogr2ogr -f "GPKG" output.gpkg region.osm.pbf \
  -sql "SELECT * FROM points WHERE amenity IS NOT NULL"
```

---

## Positioning Cosmo

Cosmo occupies a specific niche in the OSM tooling ecosystem:

```
                    ┌─────────────────────────────────────────┐
                    │           Output Format                  │
                    │                                          │
                    │   Vector Tiles ◄─── Planetiler           │
                    │        │                                 │
                    │        │                                 │
                    │        ▼                                 │
    Complexity      │   ┌─────────┐                            │
    of Config       │   │ Cosmo   │◄── Analytical Formats      │
         │          │   │         │    (Parquet, GeoJSON)      │
         │          │   └─────────┘                            │
         │          │        │                                 │
         ▼          │        ▼                                 │
                    │   osm2pgsql ◄─── Database + SQL          │
                    │        │                                 │
                    │        ▼                                 │
                    │   DuckDB/GDAL ◄── Ad-hoc Queries         │
                    │                                          │
                    └─────────────────────────────────────────┘
```

**Cosmo is the right choice when you need:**

- Declarative, version-controlled extraction configs
- GeoParquet/GeoJSONL for data science workflows
- Repeatable pipelines (CI/CD, scheduled jobs)
- Single-command execution without database setup
- Memory-efficient processing of large files

**Cosmo is NOT the right choice when you need:**

- Vector tiles for rendering (use Planetiler)
- Real-time updates (use osm2pgsql)
- Complex SQL joins with other datasets (use DuckDB/PostGIS)
- One-off exploratory queries (use DuckDB)

---

## Migration Paths

### From osm2pgsql to Cosmo

See [switching_from_osm2pgsql.md](../docs/switching_from_osm2pgsql.md) for detailed migration guidance.

Key differences:

- No Lua runtime in Cosmo (declarative YAML only)
- Tags are read-only (no `grab_tag` equivalent)
- Use mappings instead of Lua classification functions
- CEL expressions replace Lua conditionals

### From DuckDB to Cosmo

If you find yourself repeatedly running the same DuckDB queries:

1. Translate SQL `WHERE` clauses to Cosmo filter DSL
2. Replace `CASE WHEN` with Cosmo mappings
3. Replace `COALESCE(tags->>'name:en', tags->>'name')` with CEL expressions
4. Configure geometry handling instead of manual joins

See [duckdb_comparison.md](duckdb_comparison.md) for a detailed comparison.

### From Cosmo to Planetiler

If your workflow evolves to need vector tiles:

1. Cosmo filters translate to Planetiler `include_when`
2. Cosmo mappings translate to Planetiler match expressions
3. Add zoom-level configurations
4. Add tile post-processing (merge, simplify)

---

## Conclusion

The OSM transformation tooling ecosystem offers specialized tools for different use cases:

| If you're building...         | Start with...    |
| ----------------------------- | ---------------- |
| A data pipeline for analytics | **Cosmo**        |
| A web map application         | **Planetiler**   |
| A production tile server      | **osm2pgsql**    |
| An exploratory analysis       | **DuckDB**       |
| A format conversion script    | **GDAL/ogr2ogr** |

Cosmo fills the gap between ad-hoc SQL tools and complex database-backed systems by providing a declarative, single-command approach to OSM feature extraction optimized for analytical outputs like GeoParquet.
