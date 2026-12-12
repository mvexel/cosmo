# Cosmo config reference (condensed)

What a Cosmo YAML file can contain, as implemented by the engine (checked against Cosmo 0.3.0 by validating and running configs).

Contents

1. File structure
2. Filter expressions
3. Geometry
4. Columns and types
5. Mappings
6. CEL expressions
7. Run options that are not in the YAML

## 1. File structure

Three top-level keys are read: `table` (one table), `tables` (several, keyed by name) and `mappings`.

```yaml
table:
  name: drinking_water
  filter: 'amenity=drinking_water'
  columns:
    - name: osm_id
      source: meta:id
      type: integer
```

```yaml
mappings:
  kind:
    rules:
      - match: 'amenity=cafe|restaurant|fast_food'
        value: food
      - match: 'shop'
        value: retail
    default: other

tables:
  pois:
    filter: 'name & (amenity | shop)'
    geometry:
      way: false
      closed_way: centroid
    columns:
      - name: name
        source: tag:name
      - name: kind
        source: mapping:kind
  parks:
    filter: 'leisure=park'
    geometry:
      node: false
      way: false
      closed_way: polygon
      relation: true
    columns:
      - name: name
        source: tag:name
```

Per table:

- `name`: required under `table:`. Under `tables:` the key is the name.
- `filter`: a filter string. Omitted, `''` or `{}` all mean "match everything", which outputs every element including untagged way vertices; this is almost never wanted.
- `columns`: required, may be `[]` (geometry only).
- `geometry`: optional; see section 3 for defaults.

One table writes to the output path you give. Several tables write `<table>.<ext>` into an output directory, so with more than one table the names must be usable as file names: no `/` or `\`, not exactly `.` or `..`, and no two names differing only by case. The output format must then be given explicitly (`--format`), since a directory has no extension to detect it from.

Unknown keys are ignored without any message. A misspelt `geometry`, `filter` or `mappings` key validates and silently falls back to the default, so check spelling and indentation when a config validates but behaves as if a block were absent.

## 2. Filter expressions

Always write the filter as a single-quoted YAML string. Filters routinely contain `|`, `!`, `*`, `&`, `"` and `:`, several of which mean something to YAML at the start of an unquoted value (`filter: !name` and `filter: *` both fail to load). For long filters use a folded block (`filter: >-`); whitespace and line breaks inside a filter are ignored.

```text
key                     tag exists
!key                    tag absent
key=value               exact value
key=a|b|c               any of the values
key=*                   tag exists (same as key)
key=prefix*             value starts with
key=*suffix             value ends with
key=*part*              value contains
key="any text"          exact value containing spaces or punctuation
key<n  key<=n  key>n  key>=n  key!=n     numeric comparison (leading number of the value; missing or non-numeric never matches)
meta:field ...          metadata, see below
a & b                   and
a | b                   or
!(a)                    not (always parenthesise what is negated, except for a bare !key)
( ... )                 grouping
```

Precedence: `!` binds tightest, then `&`, then `|`.

Things that bite:

- `|` after `key=value` extends the value list when the next thing is a bare word: `amenity=cafe | shop` means amenity is `cafe` or `shop`. Put the bare key first, or write `shop=*`, or parenthesise the left side.
- `key!=text` is an error; write `!(key=text)`. It matches elements without the key too.
- Matching is exact and case-sensitive. No regex. Globs only at the ends of a bare value.
- Bare words (keys and unquoted values) may contain letters, digits, `_`, `:`, `-`. A bare value starting with a digit is a number: `lanes=2` is fine, `ref=1A` is an error, `ref=015` matches `15`. Quote such values.
- Keys cannot be quoted, so keys starting with a digit or containing other characters cannot be filtered on.

Metadata in filters:

```text
meta:id  meta:version  meta:changeset  meta:uid     integers:  =  !=  <  <=  >  >=   and value lists with =
meta:timestamp                                      quoted "YYYY-MM-DD" or RFC 3339:  =  !=  <  <=  >  >=
meta:type                                           node | way | relation, with = only
meta:user                                           string, with = only (quote names with spaces)
meta:visible                                        true | false, with = only
meta:field  /  !meta:field                          field present / absent
```

## 3. Geometry

```text
node:        true | false                               default true    -> Point
way:         linestring | centroid | false              default linestring (open ways only)
closed_way:  polygon | linestring | centroid | false    default polygon (ways whose first and last node are the same)
relation:    true | false                               default false   -> Polygon or MultiPolygon
```

- With no `geometry` block a table outputs nodes as points, open ways as lines, closed ways as polygons, and no relations.
- `way` and `closed_way` are independent. `way: false` does not disable closed ways.
- Only `type=multipolygon` and `type=boundary` relations are assembled. Those that cannot be assembled (missing members, unclosed or ambiguous rings) are skipped and counted in the log by reason.
- Coordinates are WGS 84 longitude/latitude. There is no reprojection, clipping, simplification or length/area computation.
- Typical blocks: points of interest `{node: true, way: false, closed_way: centroid}`; lines `{node: false, way: linestring, closed_way: linestring}`; areas `{node: false, way: false, closed_way: polygon, relation: true}`.

## 4. Columns and types

Each column has `name`, `source` and optionally `type` (`string` default, `integer`, `float`, `json`). Column names must be unique within a table. Do not name a column `geometry`: `validate` accepts it, but GeoParquet conversion fails (`Duplicate or reserved GeoParquet column name: geometry`) and CSV ends up with two `geometry` headers. In GeoParquet, `properties` is likewise reserved when all-tags output is on.

```text
tag:<key>         one tag's value. A source with no recognised prefix is treated as a tag key.
meta:<field>      id, type, version, changeset, timestamp (RFC 3339 string), uid, user, visible
tags              all tags, JSON object            -> type: json
meta              all metadata, JSON object        -> type: json
refs              way node ids / relation member ids, JSON array  -> type: json
mapping:<name>    value from a named mapping (string)
const:<value>     literal; must parse as the declared type (checked by validate)
expr:<CEL>        CEL expression; result is always written as a string
```

A missing tag, a mapping with no match and no default, or an expression that fails for a feature leaves that column without a value for the row: null in GeoParquet, an empty cell in CSV, and the property key absent (not `null`) in GeoJSON and GeoJSONL.

Type behaviour worth knowing:

- `type: integer` / `float` on a tag column parses the whole value. `lanes=2` becomes the number 2. A value that does not parse, such as `maxspeed=25 mph`, is written as the original string in GeoJSON, GeoJSONL and CSV, and as null in GeoParquet (the column is numeric there). Use `string` for tags with units and parse downstream.
- `expr:` results are strings in every format (`"true"`, `"26"`). Declaring `type: integer` on an `expr:` column gives null in GeoParquet. Leave `expr:` columns as `string`.
- Columns are written in alphabetical order by name in GeoParquet and CSV, not in the order listed. `geometry` comes first in GeoParquet and last in CSV.

## 5. Mappings

A mapping turns tags into one category string. Rules are tried top to bottom; the first whose `match` filter is true supplies the value; otherwise `default` (or null if there is none).

- `match` uses the filter syntax of section 2, tags only. A `meta:` condition in a rule is a validation error.
- Put specific rules above general ones (`shop=supermarket` before `shop`).
- A mapping does not select features. An element that matches no rule is still output, with the default or null.
- Reference it from a column as `source: mapping:<name>`. An unknown name is a validation error (`Unknown mapping: <name>`).

## 6. CEL expressions

`expr:` columns evaluate a CEL expression per output feature with two variables:

- `tags`: map of tag key to value, all strings. `tags.name`, or `tags["addr:street"]` for keys that are not plain identifiers.
- `meta`: map with string values `id`, `type`, and when present `version` and `timestamp`. `user`, `uid`, `changeset` and `visible` are not available here; use `meta:<field>` columns for those.

Confirmed to work:

```text
has(tags.name)   "addr:street" in tags          presence
has(tags.name) ? tags.name : tags.ref            conditional
tags.highway == "primary"   tags.building in ["yes", "house"]
&&  ||  !                                        boolean logic
"Route " + tags.ref                              string concatenation
tags.name.contains("x")  .startsWith("x")  .endsWith("x")
tags.name.matches("(?i)^pond$")                  regex search (unanchored unless you anchor)
size(tags)   size(tags.name)                     tag count / string length
int(tags.lanes)  double(tags.height)  string(x)  conversions
timestamp(meta.timestamp) > timestamp("2024-01-01T00:00:00Z")
```

Not available: `lowerAscii()` / `upperAscii()` (the expression compiles but yields nothing).

Accessing a missing key (`tags.cuisine` on a feature without `cuisine`) is an evaluation error for that feature, and the column is left empty without any warning. Guard with `has(...)` when a default is wanted. A syntax error in the expression is caught by `validate`; a runtime error is not.

## 7. Run options that are not in the YAML

These belong to the command line (or the service request), not the config file:

- Input region is determined by the PBF or Mosaic file, or by the selected service region.
- `--bbox min_lon,min_lat,max_lon,max_lat` keeps whole features whose output geometry intersects the box. Mosaic can skip disjoint tiles when the config has no closed-way centroids.
- Output format: from the output file extension, or `--format geojson|geojsonl|geoparquet|csv`. Needed with several tables, because the output path is then a directory.
- `--all-tags`: additionally carries every tag of each feature (a `tags` object in GeoJSON/GeoJSONL properties, a `properties` JSON column in GeoParquet; CSV ignores it). A `tags` column in the config is the more explicit way to get the same thing, and works in every format.
