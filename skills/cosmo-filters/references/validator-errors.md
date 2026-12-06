# Common mistakes and what the validator says

Messages are quoted from the engine. `cosmo validate` stops at the first problem, so fix and re-run. On the command line the message is prefixed with the file path or `CLI: Failed to compile filter config:`; the hosted service returns only the diagnostic (`message` plus `table`, `column`, `mapping`, or `line` / `column_number` where known).

Contents

1. Filter mistakes
2. Geometry mistakes
3. Column and mapping mistakes
4. Table and file structure mistakes
5. Mistakes the validator does not catch

## 1. Filter mistakes

```text
highway!=residential
    Filter error in table 't': Expected number after Ne, got Ident("residential")
    Fix: !(highway=residential)

name~"^Mc"
    Filter error in table 't': Lexer error at '~"^Mc"': unexpected character '~'
    Fix: no regex. name=Mc* for a prefix; see the translation table, section 3

"addr:street"="Main Street"
    Filter error in table 't': Unexpected token: String("addr:street")
    Fix: keys are never quoted: addr:street="Main Street"

website=https://example.org        source=survey;gps
    Filter error in table 't': Lexer error at '//example.org': unexpected character '/'
    Fix: quote the value: website="https://example.org"

ref=1A        start_date=2020-01-01
    Filter error in table 't': Unexpected token after expression: Ident("A")
    Fix: a bare value starting with a digit is read as a number; quote it: ref="1A"

amenity=cafe | (shop & name)        amenity=cafe | !shop
    Filter error in table 't': Expected value, got LParen        (or: got Not)
    Fix: the | is being read as a value separator. (amenity=cafe) | (shop & name)

meta:timestamp>=2024-01-01
    Filter error in table 't': Expected quoted timestamp after meta:timestamp>=, got Number(2024.0)
    Fix: meta:timestamp >= "2024-01-01"

meta:user!="someone"
    Filter error in table 't': Operator != is not supported for this metadata field; use !(meta:<field>="value") around an equality expression

meta:created>"2024-01-01"
    Filter error in table 't': Unknown metadata field 'meta:created'; supported fields: id, type, visible, version, changeset, timestamp, uid, user

filter: !name            (unquoted in YAML)
    table.filter: untagged and internally tagged enums do not support enum input at line 3 column 11
    Fix: quote the whole filter: filter: '!name'

filter: *                (unquoted in YAML)
    did not find expected alphabetic or numeric character ... while scanning an alias
    Fix: an empty filter is filter: '' ; but you almost certainly want a tag condition

filter:                  (a YAML list or map instead of a string)
  - amenity
    table: data did not match any variant of untagged enum FilterInput
    Fix: the filter is one string: filter: 'amenity | shop'
```

## 2. Geometry mistakes

```text
way: polygon
    table.geometry.way: unknown variant `polygon`, expected `linestring` or `centroid`
    Fix: open ways cannot be polygons. Use closed_way: polygon (and way: false to drop open ways)

way: true        closed_way: true
    table.geometry.way: true is not valid for way; use linestring, centroid, or false
    table.geometry.closed_way: true is not valid for closed_way; use polygon, centroid, linestring, or false

relation: centroid
    table.geometry.relation: invalid type: string "centroid", expected a boolean
    Fix: relations are true or false only, and always come out as polygons
```

## 3. Column and mapping mistakes

```text
two columns with the same name
    Duplicate column name 'name' in table 'pois'            (diagnostic carries table and column)

type: int        type: text        type: number
    table.columns[0].type: unknown variant `int`, expected one of `string`, `integer`, `float`, `json`

source: mapping:road_clas   (no such mapping)
    Unknown mapping: road_clas                               (diagnostic carries table and column)

source: meta:created
    Unknown metadata field 'meta:created'; supported fields: id, type, visible, version, changeset, timestamp, uid, user

source: const:abc with type: integer
    Invalid integer const value: abc: invalid digit found in string

source: 'expr:tags.name +'
    CEL compile error ... (a parser message pointing at the position)

mapping rule with match: 'meta:version>2'
    Mapping 'm' rule 'meta:version>2' uses metadata filters; mapping rules can only match tags
    Fix: put metadata conditions in the table filter; mappings classify by tags

mapping rule with a broken filter
    Error parsing rule 2 in mapping 'kind': ...             (diagnostic carries mapping)
```

## 4. Table and file structure mistakes

```text
table without columns
    table: missing field `columns` at line 2 column 3
    Fix: columns is required; use columns: [] for geometry only

table: without name
    Single table must have a name field

no table at all
    Config must define at least one table (use 'table:' or 'tables:')

same name under table: and tables:
    Duplicate table name 'x' in both 'table:' and 'tables:' syntax

tables: with names Roads and roads
    Table names 'Roads' and 'roads' differ only by case and would share an output file

tables: with a name like osm/roads
    Invalid table name 'osm/roads': must not contain path separators or NUL
    (also rejected with several tables: an empty name, '.' and '..')

tabs for indentation
    found character that cannot start any token at line 3 column 1, while scanning for the next token
```

The table-name rules apply only when the config has more than one table, because only then are names used as file names. A single table may be called anything.

## 5. Mistakes the validator does not catch

These validate cleanly and then produce the wrong output. Check for them when reading a config.

- `amenity=cafe | shop` means amenity is `cafe` or `shop`, not "cafes or anything with a shop tag". Look for a bare word after `|` that follows a `key=value`.
- A misspelt key (`geomtry:`, `colums:` next to a valid `columns:`, `mapping:` for `mappings:`) is ignored. The table then uses defaults: nodes, lines and polygons all at once, no relations.
- `relation: true` with a filter that only non-area relations satisfy (`route=bus`, `type=restriction`) outputs nothing. Only multipolygon and boundary relations are output.
- A filter on `meta:user` or `meta:uid` against a PBF without user metadata outputs nothing. Cosmo warns at run time only.
- `type: integer` on a tag that carries units (`maxspeed`, `height`, `width`) gives null in GeoParquet for values like `25 mph`.
- `type: integer` or `float` on an `expr:` column gives null in GeoParquet; `expr:` always produces strings.
- `expr:tags.cuisine` without `has(tags.cuisine)` leaves the column empty on features lacking the tag, silently.
- `ref=015` matches `15`. Quote number-like strings.
- `highway=*_link` style globs are case-sensitive and only work at the ends of a bare value; `name="*Park*"` looks for literal asterisks.
- A column named `geometry` passes validation but breaks GeoParquet output.
- Polygons from `closed_way: polygon` include every closed way that matches, such as roundabouts and closed barriers. Set `closed_way: linestring` or tighten the filter.
- A dangling operator is accepted: `amenity=cafe &` validates and behaves as `amenity=cafe`.
- An empty or missing filter matches every element in the file.
