# Overpass QL to Cosmo: translation table

Every Cosmo form on this page was checked against the engine (`cosmo validate`, and where behaviour matters, a real conversion). Rows are written as `overpass  =>  cosmo` in plain text blocks rather than Markdown tables, because Cosmo filters use `|` and escaping it in a table invites copying a stray backslash.

Contents

1. Element types and geometry
2. Tag conditions
3. Regular expressions
4. Combining conditions
5. Metadata conditions
6. Spatial filters
7. Evaluators `(if: ...)`
8. Output statements
9. Settings and Overpass Turbo macros
10. No equivalent

## 1. Element types and geometry

Overpass picks element types in the statement (`node`, `way`, `relation`, `nwr`). Cosmo picks them in the table's `geometry` block, and decides at the same time what geometry each becomes.

```text
node[...]       geometry: {node: true,  way: false,      closed_way: false,   relation: false}
way[...]        geometry: {node: false, way: linestring, closed_way: polygon, relation: false}      (areas and mixed)
way[...]        geometry: {node: false, way: linestring, closed_way: linestring, relation: false}   (roads, rivers, other lines)
relation[...]   geometry: {node: false, way: false,      closed_way: false,   relation: true}
nwr[...]        geometry: {node: true,  way: linestring, closed_way: polygon, relation: true}
nw[...]         geometry: {node: true,  way: linestring, closed_way: polygon, relation: false}   (the default when geometry is omitted)
wr[...]         geometry: {node: false, way: linestring, closed_way: polygon, relation: true}
```

Allowed values:

- `node`: `true` or `false`. Default `true`.
- `way` (open ways only): `linestring`, `centroid` or `false`. Default `linestring`. `true` and `polygon` are rejected.
- `closed_way` (first node equals last node): `polygon`, `linestring`, `centroid` or `false`. Default `polygon`. `true` is rejected.
- `relation`: `true` or `false`. Default `false`.

Differences from Overpass:

- An Overpass `way` statement returns open and closed ways alike. Cosmo splits them so that you can say what a closed way means. A closed way becomes a polygon purely because it is closed; there is no tag-based area test. For roads, set `closed_way: linestring` so roundabouts stay lines.
- `relation: true` only ever outputs relations tagged `type=multipolygon` or `type=boundary`, assembled into a Polygon or MultiPolygon. Route, restriction, site and all other relation types are never output, whatever the filter says.
- The filter is tested against the relation's own tags. A multipolygon that carries only `type=multipolygon` and whose tags live on the outer way is not matched through the relation (the outer way itself, if closed, is matched as a way).
- A relation that cannot be assembled is skipped whole and counted in the log by reason, e.g. `Skipped 13 relation(s): missing way`. Reasons seen in practice: `missing way` (common at the edge of an extract), `unclosed ring`, `no outer ring`, `unmatched inner ring`, `branching ways`, `self-touching ring`. Non-area relations are not counted or mentioned at all.
- Whether to set `relation: true` for an `nwr` query is a judgement: yes when the features can be multipolygons and polygons are acceptable in the output, no for a pure point layer.
- There is no centroid for relations. With `closed_way: centroid` and `relation: true`, the relations still come out as polygons.
- To restrict one tag condition to one element type inside a single table, use `meta:type` in the filter:

```text
(node[amenity=restaurant]; way[building=retail];)   =>  filter: '(meta:type=node & amenity=restaurant) | (meta:type=way & building=retail)'
way[highway]; relation[highway];  (not nodes)       =>  filter: 'highway & meta:type=way|relation'
```

`meta:type` values are `node`, `way`, `relation`. This only filters; the element type must also be enabled in `geometry`.

## 2. Tag conditions

```text
[amenity]                          =>  filter: 'amenity'
[!name]                            =>  filter: '!name'
[amenity=cafe]                     =>  filter: 'amenity=cafe'
["addr:street"]                    =>  filter: 'addr:street'
[name="6th Avenue"]                =>  filter: 'name="6th Avenue"'
[opening_hours="24/7"]             =>  filter: 'opening_hours="24/7"'
["addr:postcode"="08115"]          =>  filter: 'addr:postcode="08115"'
[highway!=footway]                 =>  filter: '!(highway=footway)'
[highway][highway!=footway]        =>  filter: 'highway & !(highway=footway)'
[lanes=2]                          =>  filter: 'lanes=2'
```

- Keys are written bare, including colons. A key cannot be quoted. Keys may contain letters, digits, `_`, `:` and `-`, and must not start with a digit. A key such as `4wd_only` or `source.date` cannot be used in a filter (it can still be a column: `source: tag:4wd_only`).
- Values may be bare if they consist of letters, digits, `_`, `:` and `-` and do not start with a digit. Anything else (spaces, `/`, `;`, `.`, `'`, `(`) needs double quotes inside the filter string.
- A bare value that starts with a digit is read as a number. Plain numbers are fine (`lanes=2`, `width=2.5`, `layer=-1`), but `ref=1A` and `start_date=2020-01-01` fail validation (`Unexpected token after expression`); write `ref="1A"`, `start_date="2020-01-01"`.
- An unquoted number is normalised before matching, so `ref=015` matches the value `15`, not `015`, and `width=2.50` matches `2.5`. Plain integers without leading zeros (`lanes=2`, `addr:postcode=84101`) are unaffected. When the string form matters, quote it: `ref="015"`.
- `key!=value` with a text value is a validation error (`Expected number after Ne`). Use `!(key=value)`. Like Overpass `!=`, this also matches elements that lack the key; add `key &` in front to require the key.
- `key=*` means "has the key", the same as `key` on its own.

Numeric comparison of a tag against a constant has no Overpass tag-filter equivalent (Overpass needs an evaluator), but Cosmo has it built in:

```text
(if: number(t["lanes"]) >= 3)      =>  filter: 'lanes>=3'
(if: number(t["height"]) > 30)     =>  filter: 'height>30'
(if: number(t["layer"]) < 0)       =>  filter: 'layer<0'
(if: number(t["lanes"]) != 2)      =>  filter: 'lanes!=2'
```

Operators: `<`, `<=`, `>`, `>=`, `!=` followed by a number. The leading number of the value is used, so `maxspeed>=50` matches `50`, `60 mph` and `50 km/h` (units are ignored, not converted). A missing or non-numeric tag never matches, including for `!=`.

## 3. Regular expressions

Cosmo filters have no regular expressions. They have value lists and three glob shapes. Most Overpass regexes in the wild are one of these:

```text
[highway~"^(primary|secondary|tertiary)$"]    =>  filter: 'highway=primary|secondary|tertiary'
[highway~"_link$"]                            =>  filter: 'highway=*_link'
[ref~"^B"]                                    =>  filter: 'ref=B*'
[name~"Park"]                                 =>  filter: 'name=*Park*'
[building~"."]                                =>  filter: 'building'
[highway!~"^(footway|path)$"]                 =>  filter: '!(highway=footway|path)'
[highway~"^(motorway|trunk)(_link)?$"]        =>  filter: 'highway=motorway|trunk|motorway_link|trunk_link'
```

Rules:

- A glob is a bare value with `*` at the start, the end, or both: suffix, prefix, contains. A `*` in the middle (`ref=I*15`) is not a wildcard; it is matched literally.
- Globs cannot be quoted (`name="*Main St*"` matches a literal asterisk), so the fixed part of a glob can only contain letters, digits, `_`, `:` and `-`. A "contains" match on text with a space is not expressible.
- Lists and globs mix: `highway=motorway|trunk|*_link`.
- Matching is case-sensitive. There is no equivalent of the `,i` flag.
- Remember that an unanchored Overpass regex is a substring match. `["amenity"!~"school|bench"]` also excludes `driving_school`. The faithful translation is `!(amenity=*school*|*bench*)`; the exact-value form `!(amenity=school|bench)` is narrower. The same holds for a positive match: `[highway~"primary|secondary"]` also matches `primary_link`. When the alternatives are evidently meant as whole values (a list of highway classes), the exact list is usually what the author intended. Pick deliberately and say which you picked.

```text
[~"^addr:"~"."]            regex on the key: not supported. List the keys:  =>  filter: 'addr:street | addr:housenumber | addr:city'
[name~"^pond$",i]          case-insensitive: not supported. List variants:  =>  filter: 'name=pond|Pond|POND'
[name~"[[:blank:]]$"]      character classes, alternation inside text, quantifiers: not supported in a filter
```

For a regex that cannot be expressed, the workaround is to filter broadly, add an `expr:` column that evaluates the regex, and post-filter the output. CEL `matches()` is an unanchored regex search like Overpass `~`; `(?i)` and POSIX classes such as `[[:blank:]]` both work:

```text
columns:
  - name: is_pond
    source: 'expr:tags.name.matches("(?i)^pond$")'
```

The column holds the string `true` or `false`. See worked example 7.

## 4. Combining conditions

```text
[amenity=cafe][name]                               =>  filter: 'amenity=cafe & name'
(nwr[amenity]; nwr[shop];)                         =>  filter: 'amenity | shop'
(nwr[amenity=cafe]; nwr[shop=bakery];)             =>  filter: 'amenity=cafe | shop=bakery'
(nwr[amenity=cafe]; nwr[shop];)                    =>  filter: 'shop | amenity=cafe'
(nwr[amenity=cafe][name]; nwr[shop][name];)        =>  filter: 'name & (amenity=cafe | shop=*)'
(nwr[building]; - nwr[building][name];)            =>  filter: 'building & !name'
```

- Precedence, highest first: `!`, `&`, `|`. Use parentheses whenever `&` and `|` are mixed.
- Trap: after `key=value`, a `|` followed by a bare word continues the value list. `amenity=cafe | shop` validates, but it means "amenity is cafe or amenity is shop". Write `shop | amenity=cafe`, or `amenity=cafe | shop=*`, or `(amenity=cafe) | shop`. For the same reason `amenity=cafe | (shop & name)` and `amenity=cafe | !shop` fail validation with `Expected value, got LParen` / `got Not`; wrap the left side in parentheses.
- A union whose statements differ only in tags becomes one filter with `|`. A union whose statements want different geometry or different columns becomes several tables (`tables:`), each written to its own file.
- Set difference translates only when both sides are conditions on the same element's tags or metadata, as `a & !(b)`. Differences between sets reached through recursion or `around` have no equivalent.
- An element that matches several tables is written to each of them.

## 5. Metadata conditions

Supported fields: `meta:id`, `meta:type`, `meta:version`, `meta:changeset`, `meta:timestamp`, `meta:uid`, `meta:user`, `meta:visible`.

```text
(newer:"2024-01-01T00:00:00Z")                     =>  filter: 'meta:timestamp > "2024-01-01T00:00:00Z"'
not newer than a date (Overpass needs a difference)  =>  filter: 'meta:timestamp <= "2020-04-01"'
(changed:"2024-01-01","2024-07-01")                =>  filter: 'meta:timestamp >= "2024-01-01" & meta:timestamp <= "2024-07-01"'
(user:"Jane Doe")                                  =>  filter: 'meta:user="Jane Doe"'
(user:alice,bob)                                   =>  filter: 'meta:user=alice|bob'
not by these users                                 =>  filter: '!(meta:user=alice|bob)'
(uid:12345)                                        =>  filter: 'meta:uid=12345'
(if: version() == 1)                               =>  filter: 'meta:version=1'
(if: version() > 5)                                =>  filter: 'meta:version>5'
node(123456)                                       =>  filter: 'meta:type=node & meta:id=123456'
way(id:111,222)                                    =>  filter: 'meta:type=way & meta:id=111|222'
```

- Timestamps must be double-quoted and be either `YYYY-MM-DD` (midnight UTC) or a full RFC 3339 date-time. An unquoted date is a validation error (`Expected quoted timestamp`).
- `<`, `<=`, `>`, `>=`, `!=` work on the integer fields and on `meta:timestamp`. For `meta:user`, `meta:type` and `meta:visible` use `=` and negate with `!( ... )`; `meta:user!="x"` is a validation error.
- A PBF holds one version of each element, so every metadata condition is about the latest version: last edit time, last editor. `(user_touched:...)`, `[date:...]`, `[adiff:...]`, `timeline` and `retro` have no equivalent. `changed:` degrades to "last edited within the range".
- Metadata must be present in the input. Many public extracts have timestamps and versions but no user names or ids. In that case filters on `meta:user` / `meta:uid` match nothing and Cosmo warns: `Filter/output references user metadata, but this PBF appears to have no element metadata.`
- Mapping rules cannot use `meta:` conditions (validation error: `mapping rules can only match tags`).

## 6. Spatial filters

```text
({{bbox}})  /  (south,west,north,east)  /  [bbox:...]     run option, not YAML:  --bbox min_lon,min_lat,max_lon,max_lat
(area.x)  /  {{geocodeArea:Name}}  /  area[name=...]     not supported: choose an input file or service region that covers the area
(around:r)  /  (around.set:r)                             not supported
(poly:"...")                                              not supported
is_in  /  map_to_area  /  (pivot.x)                       not supported
```

- The bounding box is not part of the YAML. On the command line it is `--bbox`; in the hosted service it is the optional `bbox` field of the request.
- The coordinate order differs. Overpass is `south,west,north,east` (lat, lon, lat, lon). Cosmo is `min_lon,min_lat,max_lon,max_lat` (west, south, east, north). Overpass `(50.6,7.0,50.8,7.3)` becomes `--bbox 7.0,50.6,7.3,50.8`.
- The box is tested against the finished output geometry by intersection. A feature is kept whole if any part of it touches the box; nothing is clipped. For a table that outputs centroids, the centroid is what gets tested.
- The whole input is still scanned. A bounding box does not make the run faster.
- For anything other than a rectangle, cut the PBF first (`osmium extract --polygon`) or filter the output afterwards (for example a spatial join in DuckDB or QGIS).

## 7. Evaluators `(if: ...)`

```text
(if: is_closed())                way: false with closed_way: polygon (or linestring / centroid)
(if: !is_closed())               closed_way: false with way: linestring
(if: number(t["k"]) > n)         numeric comparison in the filter, see section 2
(if: version() > n)              meta:version, see section 5
(if: count_tags() == 0)          not supported in a filter. As a column: 'expr:size(tags)' (a string), then post-filter
(if: t["a"] != t["b"])           not supported in a filter. As a column: 'expr:tags.a != tags.b', then post-filter
(if: count_members() ...)        not supported. A `refs` column gives the member ids to count downstream
(if: count_by_role(...) ...)     not supported (roles are not exposed)
(if: length() > n)               not supported. Compute length from the output geometry
(if: id() == n)                  meta:id, see section 5
```

An `expr:` column runs CEL over `tags` and `meta` for each output feature. It cannot remove features; it can only label them so a later step can.

## 8. Output statements

Overpass returns elements; Cosmo returns rows with one geometry and the columns you list. There is no "everything" default: `columns: []` gives geometry only.

```text
out geom;          the geometry block (section 1). Geometry is always written.
out center;        closed_way: centroid (and way: centroid for open ways). Relations stay polygons.
out bb;            not supported
out ids;           columns: meta:id and meta:type
out tags; / out body;   a column with source: tags, type: json (all tags), or one tag:<key> column per tag you need
out meta;          a column with source: meta, type: json, or individual meta:<field> columns
out skel;          columns: [] (geometry only). Node references of a way: source: refs, type: json
out count;         not supported. Count rows in the output
out qt; / out asc; / out 100;   not supported. There is no ordering or limit option; sort or limit downstream
[out:csv(::id, ::type, name)]   CSV output format with columns meta:id, meta:type, tag:name. Columns come out in alphabetical order, not the
                                order listed, followed by a WKT geometry column that is always added. No header row if there are no results
[out:json] / [out:xml]          the output format is chosen at run time (GeoJSON, GeoJSONL, GeoParquet, CSV), not in the YAML
(._;>;); out;      not needed. Cosmo resolves way nodes and relation members itself to build geometry
```

Column sources and types are listed in `config-reference.md`, section 4. Geometry-less output does not exist, and neither does outputting the member nodes or ways of a matched element as separate rows.

## 9. Settings and Overpass Turbo macros

```text
[timeout:25]  [maxsize:...]      drop. There is no query budget; the run reads the whole file
{{bbox}}                         --bbox / service bbox, or drop it and let the region define the extent
{{geocodeArea:X}}  {{nominatimArea:X}}   choose a region
{{date:365days}}                 write the date out: meta:timestamp < "2025-12-04"
{{style: ...}}                   drop. Styling happens in whatever displays the output; a mapping column can carry the class to style by
```

## 10. No equivalent

Say so plainly when a query depends on one of these, and offer the alternative. Where the right-hand side says "not output" or "not available" with no alternative, do not write a config for that part; the query belongs on Overpass.

```text
area lookup, geocodeArea, is_in, map_to_area, pivot     pick a region; for an exact boundary cut the PBF with osmium or spatially filter the output (see note)
around                                                   export both feature sets (two tables) and do the distance test downstream
recursion  > >> < <<  (w) (bn) (bw) (r) (br)            geometry is resolved automatically; member/parent traversal is not available
relation member roles, way_link, way_cnt                not available
set intersection and difference across statements       only as boolean logic on one element's own tags/metadata
foreach, for, complete, if blocks, make, convert         no control flow or aggregation; aggregate the output downstream
out count, statistics (sum, count, length)               compute from the output
history: date, adiff, timeline, retro, user_touched      use a PBF from that date; only the latest version is in a file
route and other non-area relations                       not output at all
regex on keys, case-insensitive match, general regex     list alternatives, or expr column plus post-filter (section 3)
untagged elements by count_tags()                        not filterable; an empty filter outputs every element, which is rarely what you want
```

Note on areas: the boundary polygon for a downstream spatial filter can sometimes come from the same run, as an extra table (`relation: true`, `closed_way: polygon`, filter on the boundary's tags such as `boundary=administrative & name="..."`). This only works if the boundary exists in the file as a multipolygon/boundary relation or closed way that assembles completely, which often fails at the edge of an extract. Run it and check the table is not empty before relying on it; otherwise the polygon has to come from elsewhere.
