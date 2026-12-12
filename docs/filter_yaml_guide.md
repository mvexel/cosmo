# Your Guide to `cosmo`

`cosmo` is a conversion tool for OpenStreetMap data. In this guide, you will learn how to use it by example.

Happy learning and please send me your feedback and questions,
Martijn

## Why `cosmo`?

Fair question. There are a lot of tools out there that can read OSM data and write it into some other format. None of them did what I want in an efficient way, so I decided to take the opportunity to fill that gap and learn something new in the process.

Before you proceed, you should appreciate what cosmo can and cannot do, so you can choose the right tool for the job. I designed cosmo to do one thing ande do it well: **converting and curating OSM data to GIS-friendly format in a reproducible, analysis data pipeline friendly way**.

For anything else, you're likely better off with osm2pgsql, tilemaker, QGIS, osmium or one of the many other tools that can import and filter OSM data.

In the rest of this guide, I will walk you through a typical cosmo usage scenario. You will find a complete reference guide below the guide.

## Using Cosmo, step by step.

### Download and build

Cosmo is currently not on crates.io, so you will need to build it yourself or get a release from the [GitHub releases page](https://github.com/mvexel/cosmo/releases).

If you want to build yourself, you will need the rust compiler. This is beyond the scope of this guide, but if you have the latest stable rust, it will compile.

```bash
cargo build --release
```

then copy the binary to a directory in your path, for example `~/.local/bin`:

```bash
cp target/release/cosmo ~/.local/bin
```

Then try `cosmo --help` to confirm it runs.

## Let's build a toilet dataset!

cosmo is not a straight up conversion tool. You will have to define a **filter declaration** to use it. A filter declaration is a yaml file that tells cosmo what to do with the data. Let's work through this.

### Toilets v1

Let's say we want to extract all toilets from an OSM file. In OSM, toilets [can be](https://wiki.openstreetmap.org/wiki/Tag:amenity%3Dtoilets#How_to_map) either a node with `amenity=toilets` or a closed way with `building=toilets` or `amenity=toilets` tags. Toilets can have a variety of useful attributes, like `toilets:paper_supplied=yes/no`, `toilets:handwashing=yes/no` and `toilets:menstrual_products=yes/limited/no`. You can find a full list of (100+) attributes that mappers have used in combination with `amenity=toilets` on [TagInfo](https://taginfo.openstreetmap.org/tags/amenity=toilets#combinations).

This is a bit overwhelming, so let's start simple and extract just the features `amenity=toilets`:

```yaml
table:
  name: toilets
  filter: "amenity=toilets"
  columns: []
```

This is pretty much the minimally viable declaration. It contains one table with one filter, and no columns yet.

- **table**: A `table` is the top level element, and defines one data table. A `table` has a name. With a single table, the output is the file you name with `--output`. To define more than one table in a declaration, use a `tables:` map keyed by table name instead (see [`examples/pois_multiple_tables.yaml`](../examples/pois_multiple_tables.yaml)); `--output` is then a directory, and each table becomes a separate file in it, named after the table.
- **filter**: A `table` has exactly one `filter`. The `filter` defines which OSM features will be in the output. A filter can be as simple as `amenity=toilets`, which would match any OSM feature that has exactly this tag key and value.
- **columns**: This is the declaration of the properties, or fields, of the output object. It is always a list, or [sequence](https://yaml.org/spec/1.2.2/#sequence) in YAML lingo. In our simple example, it is an empty sequence! That means that we will not get any properties in the output, just the geometry.

Let's make sure this is a valid filter declaration:

```bash
cosmo validate examples/guide/toilets_v1.yaml
```

This will output `✓ Configuration is valid`: the filter declaration is good to go! (If you want more detail, you can add `--verbose`)

now we run this on a Salt Lake City OSM PBF file I just extracted using [OSM Slice](https://slice.openstreetmap.us/slice/?uuid=693aafc7-a660-4de9-8c88-3652b2937f82#10.39/40.6535/-111.9335):

```bash
cosmo convert -i saltlakecity.osm.pbf -f examples/guide/toilets_v1.yaml -o toilets_v1.geojson
```

On Linux and macOS, you can also pass a Mosaic 1.0 snapshot as
`-i saltlakecity.mosaic`. Use the same YAML and output options.

This will take just a fraction of a second to run on your computer. And look! We have toilets!

<img src="https://images.osm.lol/SCR-20260205-miz.png" aria-label="map with toilet features" width=800>
[GeoJSON.io](https://geojson.io/#data=data:text/x-url,https%3A%2F%2Fimages.osm.lol%2Ftoilets_v1.geojson)

### Toilets v2: buildings to nodes

Scroll and clicking around on this map, you will notice that the features indeed have no properties. You will also notice that there both points (nodes) and polygons (closed ways). This is because the simple filter will match **any** OSM feature with the `amenity=toilets` tag.

If you are like me, you probably prefer to have cosmo just output nodes, even if the tag was used on a building. cosmo has you covered! You can add a `geometry` section in the table declaration to tell cosmo exactly what to do with individual geometry types. If you omit the `geometry` section, it will include nodes as points, ways as linestrings, closed ways as polygons, and omit relations.

If you want to include closed ways as points, you can declare the geometry section like this:

```yaml
table:
  name: toilets
  filter: amenity=toilets
  geometry:
    closed_way: centroid
  columns: []
```

Now we have an output file with just points.

<img src="https://images.osm.lol/SCR-20260206-g4k.png" aria-label="map of toilets as closed ways and nodes" witdh=800 />
[GeoJSON.io](https://geojson.io/#data=data:text/x-url,https%3A%2F%2Fimages.osm.lol%2Ftoilets_v2.geojson)

### Toilets v3: Introducing Properties

We still have no properties on our output features. OSM potentially has many, as we have seen, so let's try adding a few as columns:

```yaml
table:
  name: toilets
  filter: amenity=toilets
  geometry:
    closed_way: centroid
  columns:
    - name: name
      source: tag:name
    - name: paper_supplied
      source: tag:toilets:paper_supplied
    - name: handwashing
      source: tag:toilets:handwashing
    - name: wheelchair_accessible
      source: tag:wheelchair
    - name: fee
      source: tag:fee
    - name: opening_hours
      source: tag:opening_hours
```

What we did here is add a handful of `column` declarations. Each `column` has a `name` and a `source`. In this example, the `source` specifies which OSM tag will populate the column (using the `tag:` prefix). But sources can also be metadata fields (`meta:`), literal constants (`const:`), expressions (`expr:`), mappings (`mapping:`), or aggregate data like `tags`, `meta`, or `refs`. See the [Column Sources](#column-sources) section below for all the options.

[GeoJSON.io](https://geojson.io/#data=data:text/x-url,https%3A%2F%2Fimages.osm.lol%2Ftoilets_v3.geojson)

Let's do one more example where we introduce...mappings!

### Toilets v4: Categorizing with Mappings

Looking at our toilet data, we might want to categorize toilets based on their accessibility and cost. Instead of writing complex conditional logic, we can use **mappings** to classify features into categories.

Mappings use a "first match wins" approach: they check each rule in order and return the value for the first rule that matches.

```yaml
mappings:
  toilet_category:
    rules:
      - match: 'toilets:wheelchair=yes & fee=no'
        value: accessible_free
      - match: 'toilets:wheelchair=yes'
        value: accessible
      - match: 'fee=no'
        value: free
      - match: 'fee=yes'
        value: paid
    default: unknown

table:
  name: toilets
  filter: amenity=toilets
  geometry:
    closed_way: centroid
  columns:
    - name: name
      source: tag:name
    - name: category
      source: mapping:toilet_category
    - name: wheelchair
      source: tag:toilets:wheelchair
    - name: fee
      source: tag:fee
    - name: paper_supplied
      source: tag:toilets:paper_supplied
```

Now when you run this:

```bash
cosmo convert -i saltlakecity.osm.pbf -f examples/guide/toilets_v4.yaml -o toilets_v4.geojson
```

Each toilet feature will have a `category` property with values like `accessible_free`, `accessible`, `free`, `paid`, or `unknown`. 

[GeoJSON.io](https://geojson.io/#data=data:text/x-url,https%3A%2F%2Fimages.osm.lol%2Ftoilets_v4.geojson)


For more details on mappings including advanced patterns, see the [Mappings](#mappings) section below.

---

# Filter YAML Guide

This guide provides a comprehensive reference for writing filter configurations in Cosmo. Filters determine which OSM features are included in the output and how they are transformed.

## Table of Contents

- [Filter DSL Syntax](#filter-dsl-syntax)
- [Column Sources](#column-sources)
- [Mappings](#mappings)
- [CEL Expressions](#cel-expressions)
- [Geometry Configuration](#geometry-configuration)
- [Complete Examples](#complete-examples)
- [Best Practices](#best-practices)
- [Additional Resources](#additional-resources)
- [Troubleshooting](#troubleshooting)
- [Known Limitations](#known-limitations)

## Filter DSL Syntax

The filter DSL is a string-based expression language for matching OSM tags and metadata, configured via YAML.

### Basic Tag Operations

| Syntax           | Description                         | Example                                           |
| ---------------- | ----------------------------------- | ------------------------------------------------- |
| `key`            | Tag exists (any value)              | `name` matches any feature with a `name` tag      |
| `!key`           | Tag does not exist                  | `!name` matches features without a `name` tag     |
| `key=value`      | Exact value match                   | `highway=primary` matches only `highway=primary`  |
| `key=v1\|v2\|v3` | Match any of multiple values        | `amenity=cafe\|restaurant\|bar`                   |
| `key=*`          | Tag exists with any non-empty value | `shop=*` matches any shop                         |

**Note:** To exclude a specific tag value, use negation with parentheses: `!(highway=residential)` instead of `highway!=residential`. The `!=` operator is reserved for numeric comparisons only (see below).

### Glob Patterns

Glob patterns allow wildcard matching within values:

| Pattern         | Description      | Example                                                      |
| --------------- | ---------------- | ------------------------------------------------------------ |
| `key=*_link`    | Suffix wildcard  | `highway=*_link` matches `motorway_link`, `trunk_link`, etc. |
| `key=primary_*` | Prefix wildcard  | `name=primary_*` matches `primary_school`, `primary_care`    |
| `key=*middle*`  | Contains pattern | `name=*hospital*` matches any name containing "hospital"     |

Note: The standalone `*` (as in `key=*`) means "any value", while wildcards within strings (like `*_link`) are glob patterns.

### Numeric Comparisons

Compare tag values numerically:

| Operator     | Description           | Example            |
| ------------ | --------------------- | ------------------ |
| `key<value`  | Less than             | `lanes<3`          |
| `key<=value` | Less than or equal    | `maxspeed<=50`     |
| `key>value`  | Greater than          | `population>10000` |
| `key>=value` | Greater than or equal | `height>=100`      |
| `key!=value` | Not equal (numbers only) | `lanes!=2`      |

**Note:** Numeric comparisons automatically extract leading numeric values from strings. For example, `maxspeed>=50` will match tags like `maxspeed=50`, `maxspeed=60`, and even `maxspeed=50 mph` or `maxspeed=60 km/h` (the numeric part is extracted automatically). Non-numeric values or tags without leading numbers are treated as non-matching.

### Logical Operators

Combine expressions using boolean logic:

| Operator         | Description                   | Example                    |
| ---------------- | ----------------------------- | -------------------------- |
| `expr1 & expr2`  | Logical AND (both must match) | `highway=primary & name`   |
| `expr1 \| expr2` | Logical OR (either can match) | `amenity \| shop`          |
| `!expr`          | Logical NOT (negation)        | `!(highway=residential)`   |
| `(expr)`         | Grouping                      | `(amenity \| shop) & name` |

### Operator Precedence

Operators are evaluated in this order (highest to lowest):

1. `!` (NOT / negation)
2. `&` (AND)
3. `|` (OR)

Use parentheses `()` to override precedence and make complex expressions clear.

### Complex Filter Examples

```yaml
# Named restaurants or cafes
filter: 'name & (amenity=restaurant|cafe)'

# Major roads with 2+ lanes
filter: 'highway=motorway|trunk|primary & lanes>=2'

# Any shop except convenience stores
filter: 'shop=* & !shop=convenience'

# Highway links (motorway_link, trunk_link, etc.)
filter: 'highway=*_link'

# Buildings that are not residential
filter: 'building & !building=residential'

# Complex nested logic
filter: '(highway=primary | highway=secondary) & (lanes>=2 | name)'

# Features with a name but no English name
filter: 'name & !name:en'
```

### Empty Filters

An empty filter matches all features:

```yaml
filter: ""
# or
filter: {}
```

**Note:** Empty filters match ALL features including untagged nodes (way vertices). This creates very large output files where 70-80% of features typically have empty tags. For most use cases, filter by specific tags instead.

### Metadata Filtering

In addition to filtering by OSM tags, you can filter by OSM metadata fields using the `meta:` prefix:

| Field | Kind | Examples |
|---|---|---|
| `meta:id` | integer | `meta:id=123`, `meta:id>1000` |
| `meta:type` | string | `meta:type=node`, `meta:type=way|relation` |
| `meta:visible` | boolean | `meta:visible=true` |
| `meta:version` | integer | `meta:version>=2` |
| `meta:changeset` | integer | `meta:changeset>100000000` |
| `meta:timestamp` | timestamp | `meta:timestamp>="2024-01-01"` |
| `meta:uid` | integer | `meta:uid=12345` |
| `meta:user` | string | `meta:user="Jane Doe"` |

Rules:

- `meta:<field>` checks existence (e.g., `meta:version` matches elements that have version info).
- `!meta:<field>` matches elements missing the field.
- `=` uses existing exact, wildcard, glob, and `|` alternative matching.
- Quoted values are supported for both tag and metadata equality.
- `<`, `<=`, `>`, `>=`, and `!=` work for integer fields and `meta:timestamp`.
- String/boolean inequality uses negation: `!(meta:user="Jane Doe")`, `!(meta:visible=true)`.
- Timestamp values must be quoted RFC3339 date-times or `YYYY-MM-DD`; date-only means midnight UTC.

```yaml
# Only features edited on or after 2024
filter: 'meta:timestamp >= "2024-01-01"'

# Buildings with version 3+
filter: 'building & meta:version >= 3'

# Exclude deleted/invisible features
filter: 'meta:visible=true'

# Specific user's edits to restaurants
filter: 'amenity=restaurant & meta:user="Jane Doe"'

# Ways and relations only (exclude nodes)
filter: 'meta:type=way|relation'
```

## Column Sources

Columns define what data is extracted from OSM features and how it's formatted in the output. The `source` field specifies where the data comes from.

Column names must be unique within a table. Columns are written in the order of their names, not in the order of the YAML: GeoParquet has `geometry` first and then the columns by name, CSV the columns by name and then `geometry`, and the `properties` of a GeoJSON feature have their keys in sorted order.

### Tag Sources

Extract values from OSM tags:

```yaml
columns:
  # Explicit tag: prefix (type defaults to string)
  - name: name
    source: tag:name

  # Implicit (no prefix defaults to tag, type defaults to string)
  - name: highway_type
    source: highway

  # Tags that might be numeric (must specify type)
  - name: lanes
    source: tag:lanes
    type: integer

  - name: maxspeed
    source: tag:maxspeed
    type: float
```

### Metadata Sources

Extract OSM metadata fields:

```yaml
columns:
  # OSM element ID
  - name: osm_id
    source: meta:id
    type: integer

  # Element type (node, way, or relation)
  - name: osm_type
    source: meta:type

  # Element visibility flag
  - name: visible
    source: meta:visible

  # Version number
  - name: version
    source: meta:version
    type: integer

  # Changeset ID
  - name: changeset
    source: meta:changeset
    type: integer

  # Last edit timestamp (ISO 8601 format)
  - name: timestamp
    source: meta:timestamp

  # User ID who made the last edit
  - name: user_id
    source: meta:uid
    type: integer

  # Username who made the last edit
  - name: user_name
    source: meta:user
```

### Constant Sources

Add fixed literal values without running a CEL expression per feature:

```yaml
columns:
  - name: dataset
    source: const:buildings-v1

  - name: priority
    source: const:3
    type: integer

  - name: score
    source: const:2.5
    type: float

  - name: payload
    source: 'const:{"source":"manual"}'
    type: json
```

`const:` values are parsed once when the config is loaded, using the column's declared `type`.

### JSON Aggregate Sources

Export multiple fields as JSON objects or arrays:

```yaml
columns:
  # All tags as JSON object
  - name: tags
    source: tags
    type: json

  # All metadata as JSON object
  - name: meta
    source: meta
    type: json

  # Way node references as JSON array (ways only)
  - name: refs
    source: refs
    type: json
```

Example output, the `properties` of a GeoJSON feature for a way (shown on several lines; Cosmo writes compact JSON):

```json
{
  "meta": { "changeset": 146500000, "id": 12345, "timestamp": "2024-01-15T10:30:00Z", "type": "way", "uid": 1001, "user": "mapper", "version": 3, "visible": true },
  "refs": [101, 102, 103, 104],
  "tags": { "highway": "primary", "lanes": "2", "name": "Main Street" }
}
```

Keys are in sorted order at every level. `meta` always has these eight keys; one the input does not carry (user names in an extract without them, for example) is `null`.

For GeoParquet output, these declared columns are written as first-class Parquet columns. The sink omits the extra `properties` JSON column unless `--all-tags` is enabled.

How a `json` column is written depends on the format:

| Format | A `json` column holds |
| ------ | --------------------- |
| GeoJSON, GeoJSONL, MapRoulette | The JSON value itself, nested in the feature's `properties`. |
| GeoParquet | The compact JSON text of the value (`{"highway":"primary","name":"Main Street"}`, `[101,102,103]`) in a UTF-8 string column, without a Parquet JSON annotation: parse it in the reader, for example `tags::JSON` or `json_extract_string(tags, '$.name')` in DuckDB. |
| CSV | The same compact JSON text, in one cell. |

The text is byte for byte what GeoJSONL embeds for the same value. Object keys are sorted by their UTF-8 bytes (`Zebra` before `addr:street` before `name`), not in the order of the OSM element, so the text is the same on every run and for every `--jobs`. A value is NULL in GeoParquet (empty in CSV, absent in GeoJSON) only when the element has none: `refs` of a node. An element without tags gives `{}`.

Declare `tags`, `meta` and `refs` as `type: json`. Left at the default `string` type they give the same JSON text in GeoParquet; as `integer` or `float` they are NULL there. A `json` column over another source (`tag:`, `expr:`, `mapping:`) holds that source's string as it is, not quoted as a JSON string, in GeoParquet and CSV.

### Mapping Sources

Use named mappings for categorization (see [Mappings](#mappings)):

```yaml
columns:
  - name: class
    source: mapping:poi_class
    type: string
```

### Expression Sources

Compute values using CEL expressions (see [CEL Expressions](#cel-expressions)):

```yaml
columns:
  # Localized name with fallback
  - name: name_en
    source: "expr:has(tags.name_en) ? tags.name_en : tags.name"

  # Conditional logic
  - name: road_importance
    source: 'expr:tags.highway == "motorway" ? "high" : "normal"'
```

### Column Types

Specify how values are stored in the output. The `type` field is **optional** and defaults to `string` if not specified.

| Type      | Description           | Example Use Cases                      |
| --------- | --------------------- | -------------------------------------- |
| `string`  | Text values (default) | Names, descriptions, classification    |
| `integer` | Whole numbers         | IDs, version numbers, counts           |
| `float`   | Decimal numbers       | Measurements, coordinates              |
| `json`    | JSON objects/arrays   | All tags, metadata, complex structures |

**Note**: You only need to specify `type` when it's NOT a string. For most tag sources, you can omit the `type` field entirely.

## Mappings

Mappings provide first-match-wins categorization of features based on filter rules. They're useful for classifying features into higher-level categories.

### Basic Mapping Structure

```yaml
mappings:
  mapping_name:
    rules:
      - match: "filter_expression"
        value: category_name
      - match: "another_filter"
        value: another_category
    default: default_value # Optional, null if omitted
```

### How Mappings Work

1. Rules are evaluated in order from top to bottom
2. The first matching rule's `value` is returned
3. If no rules match, the `default` value is used (or `null`)
4. The `match` field uses the same filter DSL syntax as table filters

### Mapping Example

```yaml
mappings:
  poi_class:
    rules:
      - match: "amenity=restaurant|food_court|diner"
        value: restaurant
      - match: "amenity=cafe|coffee_shop"
        value: cafe
      - match: "amenity=bar|pub|biergarten"
        value: bar
      - match: "shop=supermarket|convenience|grocery"
        value: grocery
      - match: "shop=*"
        value: retail
      - match: "amenity=bank|atm"
        value: finance
      - match: "amenity | shop"
        value: misc
    default: null

table:
  name: pois
  filter: "name & (amenity | shop)"
  columns:
    - name: name
      source: tag:name
      type: string
    - name: class
      source: mapping:poi_class
      type: string
```

In this example:

- A cafe gets classified as `cafe`
- A supermarket gets classified as `grocery`
- A clothing shop matches `shop=*` and gets `retail`
- A feature with `amenity=library` (not in any rule) gets `misc` from the last catch-all
- A feature with neither amenity nor shop would get `null` but wouldn't match the table filter anyway

### Multiple Mappings

You can define multiple mappings for different classification schemes:

```yaml
mappings:
  road_class:
    rules:
      - match: "highway=motorway|trunk"
        value: major
      - match: "highway=primary|secondary"
        value: arterial
      - match: "highway=tertiary|residential"
        value: local
    default: other

  road_surface:
    rules:
      - match: "surface=asphalt|paved|concrete"
        value: paved
      - match: "surface=gravel|unpaved|dirt"
        value: unpaved
      - match: "!surface"
        value: unknown
    default: other

table:
  name: roads
  filter: "highway"
  columns:
    - name: name
      source: tag:name
      type: string
    - name: class
      source: mapping:road_class
      type: string
    - name: surface_type
      source: mapping:road_surface
      type: string
```

## CEL Expressions

[CEL (Common Expression Language)](https://github.com/google/cel-spec) is a powerful expression language for computing derived values. Use CEL when you need conditional logic, string manipulation, or calculations.

### Basic CEL Syntax

```yaml
columns:
  - name: computed_value
    source: "expr:CEL_EXPRESSION_HERE"
    type: string
```

### Available Variables

CEL expressions have access to two variables:

- `tags`: A map (dictionary) of all OSM tags (keys and values are strings)
- `meta`: A map of metadata fields with the following keys:
  - `id` - OSM element ID (string)
  - `type` - Element type: `node`, `way`, or `relation` (string)
  - `version` - Version number (string, may be absent)
  - `timestamp` - Last edit timestamp in ISO 8601 format (string, may be absent)

**Note:** Other metadata fields like `uid`, `user`, `changeset`, and `visible` are available via `meta:` column sources but are not currently included in the CEL `meta` variable.

### Common CEL Patterns

#### Conditional with Fallback

```yaml
# Use localized name if available, otherwise use default name
- name: name_en
  source: "expr:has(tags.name_en) ? tags.name_en : tags.name"
  type: string

# Use alternative tag names
- name: street_name
  source: 'expr:has(tags.name) ? tags.name : (has(tags.alt_name) ? tags.alt_name : "")'
  type: string
```

#### Tag Existence Checks

```yaml
# Check if a tag exists
- name: has_name
  source: "expr:has(tags.name)"
  type: string

# Check for multiple tags
- name: is_named_building
  source: "expr:has(tags.building) && has(tags.name)"
  type: string
```

#### Value Comparisons

```yaml
# String comparison
- name: is_primary_road
  source: 'expr:tags.highway == "primary"'
  type: string

# Numeric comparison (note: tags are strings, so convert first)
- name: is_wide_road
  source: "expr:has(tags.lanes) && int(tags.lanes) >= 4"
  type: string

# Multiple conditions
- name: is_major_highway
  source: 'expr:tags.highway in ["motorway", "trunk", "primary"]'
  type: string
```

#### String Manipulation

```yaml
# Concatenate strings
- name: full_ref
  source: 'expr:has(tags.ref) ? "Route " + tags.ref : "No ref"'
```

**Note:** Cosmo uses the `cel` crate (the cel-rust project, v0.11) which has limited standard library support. String methods like `.upperAscii()`, `.toLowerCase()`, etc. may not be available. For string manipulation beyond concatenation, consider using mappings or post-processing the output data.

#### Ternary Expressions

```yaml
# Simple ternary
- name: road_type
  source: 'expr:tags.highway == "motorway" ? "highway" : "road"'
  type: string

# Nested ternary
- name: importance
  source: 'expr:tags.highway == "motorway" ? "high" : (tags.highway == "primary" ? "medium" : "low")'
  type: string

# With tag existence check
- name: display_name
  source: 'expr:has(tags.name) ? tags.name : (has(tags.ref) ? tags.ref : "Unnamed")'
  type: string
```

#### Accessing Metadata

```yaml
# Use metadata in expressions
- name: is_recent
  source: 'expr:has(meta.timestamp) && timestamp(meta.timestamp) > timestamp("2024-01-01T00:00:00Z")'
  type: string

# Combine tags and metadata
- name: info
  source: 'expr:tags.name + " (v" + string(meta.version) + ")"'
  type: string
```

#### Map Operations

```yaml
# Check if key exists in tags
- name: has_multilingual
  source: 'expr:"name:en" in tags || "name:es" in tags || "name:fr" in tags'
  type: string

# Count number of name translations (approximation)
- name: is_international
  source: 'expr:("name:en" in tags ? 1 : 0) + ("name:es" in tags ? 1 : 0) >= 2'
  type: string
```

### CEL Type Conversions

When working with tag values (which are always strings), you may need type conversions:

| Function    | Description        | Example                |
| ----------- | ------------------ | ---------------------- |
| `int(x)`    | Convert to integer | `int(tags.lanes)`      |
| `double(x)` | Convert to float   | `double(tags.height)`  |
| `string(x)` | Convert to string  | `string(meta.version)` |

### CEL Limitations

- CEL expressions can only access `tags` and `meta` variables
- Complex looping or iteration is not supported
- Keep expressions relatively simple for maintainability
- For very complex logic, consider using mappings instead

## Geometry Configuration

Control how OSM elements are converted to geometries. Each element type (nodes, ways, relations) can be handled differently.

### Geometry Configuration Structure

```yaml
table:
  geometry:
    node: true|false
    way: linestring|centroid|false
    closed_way: polygon|linestring|centroid|false
    relation: true|false
```

### Node Geometry

```yaml
geometry:
  node: true   # Include nodes as Point geometries
  # or
  node: false  # Exclude nodes
```

Use `node: true` for point features like POIs, trees, or street furniture.

### Way Geometry

Open ways (where first and last nodes are different):

```yaml
geometry:
  way: linestring  # Default: linear features (roads, rivers, walls)
  # or
  way: centroid    # Convert open ways to point centroids
  # or
  way: false       # Exclude open ways
```

`way` controls **open ways only**. It is independent of `closed_way`: setting
`way: false` excludes open ways but leaves closed ways governed by `closed_way`.

For open ways, `way: centroid` computes the centroid of the line geometry. It
does not turn the open way into an area.

### Closed Way Geometry

Closed ways (where first and last nodes are the same):

```yaml
geometry:
  closed_way: polygon     # Default: area features (buildings, parks)
  # or
  closed_way: linestring  # Keep as linear (e.g., circular roads)
  # or
  closed_way: centroid    # Convert to point (e.g., building centroids)
  # or
  closed_way: false       # Exclude closed ways
```

To emit closed-way polygons while dropping open ways, set `way: false` and
`closed_way: polygon`. To exclude all ways (e.g. a node-only extract), set both
`way: false` and `closed_way: false`.

In an extract that was cut without complete ways, a way can reference nodes
that are not in the file. By default such a way is not written to any table
(`cosmo convert --missing-nodes drop`). With `--missing-nodes shorten` it is
built from the nodes that remain, and whether it is open or closed is then
judged from those: a closed way that loses the node it starts and ends at is
handled by `way`, not `closed_way`, and one that loses another node keeps its
type with a corner cut off. `--missing-nodes drop-areas` shortens open ways
and leaves out the closed ones: with it, a closed way that has a missing node
is written only by a table with `closed_way: linestring` (not with `polygon`,
`centroid` or `false`, and not by the `way` setting when it lost the node it
starts and ends at). See
[Ways with missing nodes](../README.md#ways-with-missing-nodes).

### Relation Geometry

```yaml
geometry:
  relation: true   # Include multipolygon and boundary relations
  # or
  relation: false  # Exclude relations
```

**Note:** Cosmo processes `type=multipolygon` and `type=boundary` relations. Member ways are assembled into polygon rings with correct winding order. Inner rings (holes) belong to the smallest containing outer ring. Rings whose ways all have empty roles are classified by nesting depth, including islands inside holes. Explicit roles are preserved. Route relations (`type=route`) are not yet supported.

### Common Geometry Configurations

#### Point Features (POIs)

```yaml
geometry:
  node: true # Points like shops, amenities
  way: centroid # Buildings as centroids
  closed_way: centroid # Closed ways as centroids
  relation: false
```

#### Linear Features (Roads, Rivers)

```yaml
geometry:
  node: false
  way: linestring
  closed_way: linestring # Treat roundabouts as lines
  relation: false
```

#### Area Features (Buildings, Landuse)

```yaml
geometry:
  node: false
  way: false          # Open ways cannot form valid polygons
  closed_way: polygon # Closed ways become polygons
  relation: true      # Multipolygon relations
```

#### Mixed (Transportation Network)

```yaml
geometry:
  node: true # Bus stops, traffic signals
  way: linestring # Roads
  closed_way: linestring # Roundabouts
  relation: false
```

## Complete Examples

### Example 1: Point of Interest (POI) Extraction

A comprehensive POI extraction with classification:

```yaml
mappings:
  poi_class:
    rules:
      - match: "amenity=restaurant|food_court|diner|bbq"
        value: restaurant
      - match: "amenity=cafe|coffee_shop|tea"
        value: cafe
      - match: "amenity=bar|pub|biergarten"
        value: bar
      - match: "shop=supermarket|convenience|grocery"
        value: grocery
      - match: "shop=*"
        value: retail
      - match: "amenity=bank|atm|bureau_de_change"
        value: finance
      - match: "tourism=hotel|guest_house|hostel|motel"
        value: lodging
      - match: "amenity=hospital|clinic|doctors|pharmacy"
        value: healthcare
      - match: "amenity | shop | tourism"
        value: misc
    default: null

table:
  name: pois
  filter: "name & (amenity | shop | leisure | tourism)"
  geometry:
    node: true
    way: centroid
    closed_way: centroid
    relation: false
  columns:
    - name: name
      source: tag:name
    - name: name_en
      source: "expr:has(tags.name_en) ? tags.name_en : tags.name"
    - name: class
      source: mapping:poi_class
    - name: tags
      source: tags
      type: json
    - name: osm_id
      source: meta:id
      type: integer
```

### Example 2: Road Network

Extract roads with classification and attributes:

```yaml
mappings:
  road_class:
    rules:
      - match: "highway=motorway|trunk"
        value: major
      - match: "highway=primary|secondary"
        value: arterial
      - match: "highway=tertiary|residential|unclassified"
        value: local
      - match: "highway=service|track"
        value: service
    default: other

table:
  name: roads
  filter: "highway=motorway|trunk|primary|secondary|tertiary|residential|unclassified|service|*_link"
  geometry:
    node: false
    way: linestring
    closed_way: linestring
    relation: false
  columns:
    - name: name
      source: tag:name
    - name: ref
      source: tag:ref
    - name: highway_type
      source: tag:highway
    - name: road_class
      source: mapping:road_class
    - name: lanes
      source: tag:lanes
      type: integer
    - name: maxspeed
      source: tag:maxspeed
    - name: oneway
      source: tag:oneway
    - name: surface
      source: tag:surface
```

### Example 3: Building Footprints

Extract buildings with metadata:

```yaml
table:
  name: buildings
  filter: "building"
  geometry:
    node: false
    way: false
    closed_way: polygon
    relation: true
  columns:
    - name: building_type
      source: tag:building
    - name: name
      source: tag:name
    - name: addr_housenumber
      source: tag:addr:housenumber
    - name: addr_street
      source: tag:addr:street
    - name: height
      source: tag:height
      type: float
    - name: levels
      source: tag:building:levels
      type: integer
    - name: osm_id
      source: meta:id
      type: integer
    - name: version
      source: meta:version
      type: integer
```

### Example 4: Complex Filtering

Advanced filter with multiple conditions:

```yaml
table:
  name: complex_pois
  # Named features that are either:
  # - Restaurants with outdoor seating, OR
  # - Any tourism feature, OR
  # - Shops with wheelchair access
  filter: "name & ((amenity=restaurant & outdoor_seating=yes) | tourism | (shop & wheelchair=yes))"
  geometry:
    node: true
    way: centroid
    closed_way: centroid
    relation: false
  columns:
    - name: name
      source: tag:name
    - name: category
      source: "expr:has(tags.amenity) ? tags.amenity : (has(tags.tourism) ? tags.tourism : tags.shop)"
    - name: accessibility
      source: 'expr:has(tags.wheelchair) ? tags.wheelchair : "unknown"'
    - name: outdoor_seating
      source: tag:outdoor_seating
```

## Best Practices

### Filter Design

1. **Start simple, add complexity**: Begin with basic tag existence checks, then add value matching and logic
2. **Test incrementally**: Test each part of complex filters separately before combining
3. **Use parentheses**: Make complex logic explicit with grouping, even when not strictly required
4. **Consider performance**: Very broad filters (like empty `""`) process all features, which is slower

### Column Configuration

1. **Only extract what you need**: Extra columns increase output size and processing time
2. **Use appropriate types**: Store IDs as integers, measurements as floats, text as strings
3. **Leverage mappings**: Use mappings for categorization instead of complex CEL expressions
4. **Document CEL expressions**: Complex expressions benefit from YAML comments explaining the logic

### Geometry Handling

1. **Match geometry to use case**: Points for POIs, lines for roads, polygons for areas
2. **Consider closed ways carefully**: Decide whether circular features should be polygons or linestrings
3. **Use centroids for mixed features**: When extracting both buildings (ways) and POIs (nodes), use centroids for buildings

### Mapping Strategy

1. **Order matters**: Put most specific rules first, general rules last
2. **Use catch-all carefully**: A final catch-all rule (like `amenity | shop`) ensures everything matches something
3. **Set meaningful defaults**: Use `null` when no category applies, or a default like `other` or `misc`
4. **Keep mappings focused**: Create separate mappings for different classification schemes rather than one giant mapping

## Additional Resources

- [CEL Language Specification](https://github.com/google/cel-spec)
- [OpenStreetMap Tag Documentation](https://wiki.openstreetmap.org/wiki/Map_Features)
- [OSM Tag Info (usage statistics)](https://taginfo.openstreetmap.org/)

## Troubleshooting

### No features in output

- Check that your filter matches features in your input data
- Verify geometry settings allow the feature types you want (nodes/ways/relations)
- Test with an empty filter `""` to see if data flows through
- In an extract that was cut without complete ways, ways that reference nodes outside the cut are not written by default; see [Ways with missing nodes](../README.md#ways-with-missing-nodes) and `--missing-nodes`

### Unexpected filtering results

- Test filter components separately
- Watch for ambiguous `|` operators (use parentheses to clarify)
- Check that glob patterns use `*` correctly

### CEL expression errors

- Verify variable names: `tags.key` not `tag.key`
- Use `has(tags.key)` before accessing optional tags
- Remember tags are strings: convert with `int()` or `double()` for numeric operations

### Mapping not categorizing correctly

- Check rule order: first match wins
- Test each match expression separately as a filter
- Verify the mapping is referenced correctly in the column: `source: mapping:name`

## Known Limitations

### Tag Value Inequality (`key!=value`) Not Supported

The `!=` operator only works for numeric comparisons, not for tag value matching.

```yaml
# ❌ This does NOT work
filter: 'highway!=residential'

# use instead
filter: '!(highway=residential)'
```

### Limited Metadata in CEL Context

Only `id`, `type`, `version`, and `timestamp` are available in the CEL `meta` variable. Other metadata fields (`uid`, `user`, `changeset`, `visible`) are not included. Use `meta:` column sources instead of CEL expressions for metadata fields if possible.

### Limited String Functions

Cosmo uses the `cel` crate (cel-rust) v0.11, which has limited standard library support compared to the full CEL specification. String methods like `.upperAscii()`, `.toLowerCase()`, `.contains()`, `.startsWith()`, etc. may not be available. I have not tested this much.

### Relation Limitations

Only `type=multipolygon` and `type=boundary` relations are processed. Route relations (`type=route`), which would produce line geometries, are not yet supported. Relations with missing member ways or nodes, unclosed or ambiguous rings, or unmatched inner rings are skipped as a whole; Cosmo does not invent closing edges. Skipped relations are summarized by reason after extraction; run with verbose logging for individual relation details. Ring crossings are not currently validated.
