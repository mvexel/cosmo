---
name: cosmo-filters
description: Write, translate and explain Cosmo YAML filter configs (the declarative files that tell the Cosmo OpenStreetMap converter which features to extract from an OpenStreetMap snapshot and which columns to output), especially for people who know Overpass QL or Overpass Turbo. Use this whenever someone wants to turn an Overpass query into a Cosmo config, asks what the Cosmo equivalent of an Overpass feature is (nwr, out center, regex, around, area, newer, user), pastes a Cosmo YAML file with table / tables / filter / geometry / columns / mappings keys and wants to know what it selects or why it fails validation or returns nothing, or needs a new Cosmo config for an OSM extraction (POIs, roads, buildings, landuse) for the Cosmo CLI or the hosted Cosmo extraction service, even if they do not mention Overpass.
---

# Cosmo filter configs for Overpass users

Cosmo converts OpenStreetMap PBF or Mosaic files into formats including GeoParquet, GeoJSON, GeoJSONL and CSV. A YAML config says which elements to keep (`filter`), what geometry each becomes (`geometry`) and which attributes to output (`columns`). People arrive with an Overpass query and need one of two things:

- **Translate**: turn an Overpass QL query into a Cosmo config, and be told honestly what does not carry over.
- **Interpret**: read an existing Cosmo config and explain what it selects and outputs, or why it does not do what they expected.

Cosmo is much smaller than Overpass QL. A good answer is accurate about that: it gives a config that validates, and it names every part of the original query that was dropped or approximated. Do not invent syntax to cover a gap; the validator is strict about some things and silently lenient about others (see "Sharp edges").

## The mental model shift

Explain these first when the person is new to Cosmo. They account for most confusion.

1. **A file, not a database.** Cosmo reads one local PBF or Mosaic snapshot, or a region offered by the hosted service. There is no live planet to query and no per-query extent. The data is as old as the file.
2. **One pass of per-element tests.** Each node, way and relation is tested on its own tags and metadata. There are no sets, no variables, and nothing that relates one element to another: no `area` lookup, `around`, `is_in`, recursion (`>`, `<`, `>>`, `<<`), member roles, `foreach` or set algebra between statements. When a query needs those, the workable routes are to choose a region that already is the area, use the bounding-box option, or export the ingredients as tables and finish the job on the output (DuckDB, QGIS, GeoPandas).
3. **Tables with typed columns, not raw elements.** Output is one row per feature: a geometry plus exactly the columns the config lists. Tags you do not list are not in the output (unless you add an all-tags JSON column). A config can define several tables; each becomes its own file.
4. **Geometry is declared, not requested.** Instead of `out geom` / `out center`, each table states what to do with nodes, open ways, closed ways and relations: point, linestring, polygon, centroid, or leave out. Way nodes and relation members are resolved automatically; you never recurse to get them.
5. **Relations are areas only.** Multipolygon and boundary relations become polygons. Route, restriction and all other relations are never output, in any form.
6. **The bounding box is a result filter.** It is a run option, not part of the YAML. It keeps whole features whose finished geometry intersects the box. Mosaic input can skip disjoint tiles when the config has no closed-way centroids. Its order is `min_lon,min_lat,max_lon,max_lat`, not Overpass's `south,west,north,east`.
7. **Latest version only.** Metadata filters (last edit time, last editor, version) work if the input carries metadata. History queries do not exist.

## Config shape

```yaml
mappings:                        # optional: named tag-to-category lookups
  venue_type:
    rules:
      - match: 'amenity=cafe|restaurant|fast_food'
        value: food
      - match: 'amenity=bar|pub'
        value: drinks
    default: other

table:                           # one table; use `tables:` keyed by name for several
  name: venues
  filter: 'name & amenity=cafe|restaurant|fast_food|bar|pub'
  geometry:
    node: true                   # true | false
    way: false                   # open ways: linestring | centroid | false
    closed_way: centroid         # closed ways: polygon | linestring | centroid | false
    relation: false              # multipolygon/boundary relations: true | false
  columns:
    - name: osm_id
      source: meta:id            # meta:<field>
      type: integer              # string (default) | integer | float | json
    - name: name
      source: tag:name           # tag:<key>
    - name: venue_type
      source: mapping:venue_type
    - name: has_website
      source: 'expr:has(tags.website)'   # CEL; result is a string
    - name: dataset
      source: const:venues-v1
    - name: tags
      source: tags               # all tags as JSON
      type: json
```

Filter syntax in one breath: `key` (exists), `!key` (absent), `key=value`, `key=a|b|c`, globs `key=pre*` / `key=*suf` / `key=*mid*`, `key="text with spaces"`, numeric `key>=3`, metadata `meta:timestamp >= "2024-01-01"` / `meta:user="name"` / `meta:version>1` / `meta:type=way`, combined with `&`, `|`, `!( )` and parentheses. Defaults when `geometry` is omitted: nodes as points, open ways as lines, closed ways as polygons, no relations.

## Translating an Overpass query

Work through the query in this order.

1. **Strip what has no meaning here**: `[out:json]`, `[timeout:..]`, `[maxsize:..]`, `{{bbox}}`, `{{style:..}}`. Note the extent the query used (bbox, area name) so you can tell the person which region or bounding box to run against.
2. **List the selection statements** and for each: element type(s), tag conditions, metadata conditions.
3. **Check for untranslatable parts** against "No equivalent" below. If the core of the query is one of them (an intersection, a distance test, a count per area), say so before writing YAML, and offer the partial route: the tag selections as tables, the rest downstream. If no part of the result can come out of Cosmo (the query is about route relations, history, or pure topology), do not hand over a config that validates and returns nothing. Say that Cosmo is the wrong tool for it and that the query should stay on Overpass (or osmium for raw OSM extracts).
4. **Decide the tables.** Statements that share geometry handling and columns merge into one table with `|` between their conditions. Statements that want different geometry (points versus polygons) or different attributes become separate tables.
5. **Write the filter.** `[a][b]` becomes `a & b`. `!=` becomes `!(key=value)`. An anchored alternation regex becomes a value list; prefix, suffix and substring regexes become globs; anything else is not expressible. Quote the whole filter in single quotes in YAML and use double quotes inside for values with spaces or punctuation.
6. **Set the geometry** from the element types and the `out` mode: `node` only, `way` as lines, `out center` as `closed_way: centroid`, and so on. For roads and other linear features set `closed_way: linestring`. For `nwr` / `relation`, turn on `relation: true` when the features are areas that are sometimes mapped as multipolygons (buildings, landuse, water, parks, large venues) and polygons are acceptable in the output; leave it off for a pure point layer, and say which you chose.
7. **Choose columns.** Overpass returns all tags by default; Cosmo returns none. Ask what the person needs, or default to `meta:id`, `meta:type`, the tags the query filtered on, `name`, and a `tags` JSON column so nothing is lost.
8. **Validate**, and run it if a PBF or Mosaic snapshot is at hand (see "Checking work").
9. **Report the differences**: a short list of what was dropped, approximated or changed in meaning.

Read `references/translation-table.md` for the construct-by-construct mapping (element types, tag tests, regex, unions, metadata, spatial filters, evaluators, `out` modes, and the list of things with no equivalent). Read it whenever the query uses anything beyond plain `[key=value]` tests; the details there (quoting, `!=`, glob limits, bbox order) are easy to get wrong from memory.

Read `references/worked-examples.md` for eight full conversions of queries from the OSM wiki's "Overpass API by Example" page, each with its behavioural differences, and a triage of which kinds of wiki query translate fully, partly or not at all. Use it as a pattern source when the request resembles one of them (points, centroids, roads, buildings with relations, a multi-arm union with a category column, editor/time filters, a regex workaround, multiple tables).

Read `references/config-reference.md` when you need exact rules: filter grammar, geometry defaults, column sources and how types behave per output format, mappings, and which CEL functions are confirmed to work.

### No equivalent, and what to do instead

| Overpass feature | In Cosmo |
|---|---|
| `area[...]`, `{{geocodeArea:X}}`, `(area.a)` | Choose a region that covers the area. For an exact boundary, cut the PBF with osmium first, or spatially filter the output against a boundary polygon. Without that step the config selects from the whole region, which may be a very different result; say so. |
| `({{bbox}})`, `(s,w,n,e)`, `[bbox:...]` | The run's bounding-box option (`--bbox`, or the service's `bbox`), reordered to `min_lon,min_lat,max_lon,max_lat`. |
| `(around:...)`, `is_in`, `map_to_area` | Not available. Export each feature set as a table and do the spatial test on the output. |
| Recursion `>`, `<`, `(w)`, `(bn)`, `(r)`; member roles | Not available. Geometry is assembled for you; `refs` gives way node ids or relation member ids as a JSON column. |
| Set intersection or difference between statements | Only as `&` and `!( )` on a single element's own tags and metadata. |
| General regex, key regex, case-insensitive `,i` | Value lists and prefix/suffix/contains globs only, case-sensitive. Otherwise: broad filter, `expr:` column using `matches()`, post-filter. |
| `(if: ...)` on tag counts, tag-to-tag comparison, length, member counts | Not in a filter. Some can be an `expr:` flag column; none can remove rows. Tag-versus-number comparisons (`lanes>=3`) are supported directly. |
| `out count`, `make`, `convert`, `foreach`, `complete` | Not available. Aggregate the output. |
| `[date:]`, `[adiff:]`, `timeline`, `user_touched` | Not available. The input snapshot has one version per element; use an older file for an older state. |
| Route, restriction and other non-area relations | Never output. No workaround inside Cosmo; keep such queries on Overpass. |

## Sharp edges

These validate but do not mean what an Overpass user expects, or fail in ways that are not obvious. Check every config you write or read against them.

- **`|` after `key=value` continues the value list.** `amenity=cafe | shop` means amenity is `cafe` or `shop`. Write `shop | amenity=cafe`, `amenity=cafe | shop=*`, or `(amenity=cafe) | shop`.
- **`key!=value` is numeric only.** For text use `!(key=value)`, which, like Overpass, also matches elements without the key.
- **No regex.** `~` is a syntax error. Globs work only at the ends of an unquoted value and only over letters, digits, `_`, `:`, `-`.
- **Quote awkward values**: spaces, `/`, `;`, `.`, a leading digit followed by other characters (`ref="1A"`), and numbers with leading zeros (`ref=015` matches `15`). Plain integers such as `lanes=2` or `addr:postcode=84101` are safe unquoted.
- **Unknown YAML keys are ignored.** A typo such as `geomtry:` validates and the table silently uses default geometry.
- **Closed means polygon.** With the default `closed_way: polygon`, every matching closed way becomes a polygon, roundabouts included. There is no `area=yes` logic.
- **`relation: true` adds polygons even to a centroid table**, and skips relations that cannot be assembled (members missing from the extract, unclosed rings). A filter that only route or other non-area relations satisfy returns nothing, with no message at all.
- **`expr:` columns are strings and cannot filter.** A failed evaluation (for example reading a missing tag without `has()`) leaves the cell empty without warning.
- **Numeric column types are strict in GeoParquet.** `type: integer` on `maxspeed` gives null for `25 mph`.
- **Mapping rules see tags only**, and a mapping labels rows; it does not select them.

## Interpreting an existing config

Read the file top to bottom and explain it per table, in plain language. Use this order so nothing is skipped.

1. **Tables**: how many, their names, and that each becomes one output file (one table: the given output path; several: `<name>.<ext>` in an output directory).
2. **Selection**: restate the filter as a sentence. Expand `&` / `|` / `!` with their precedence (`!` then `&` then `|`), say whether value matches are exact, list or glob, and call out metadata conditions and what they need from the input (timestamps, user names).
3. **Element types and geometry**: from the `geometry` block, or the defaults if it is missing or partial. State it as "nodes as points; open ways dropped; closed ways as centroids; relations not included". Mention consequences: mixed geometry types in one file, roundabouts as polygons, relations limited to multipolygons and boundaries.
4. **Columns**: for each, the name, where the value comes from (tag, metadata field, all tags, mapping, constant, expression) and its type. For a mapping column, summarise the rules in order and the default. For an `expr:` column, say what it computes and that the result is text.
5. **What is not in the output**: tags that were filtered on but not listed as columns, element types that are disabled, relations if `relation` is false.
6. **Problems**: run through "Sharp edges", and validate the file if you can. Distinguish errors the validator reports from silent ones.

A compact format that works well:

```text
Table `<name>` -> <file>
  Selects:  <sentence>
  From:     <element types and resulting geometry>
  Columns:  <name> (<type>) = <source in words>; ...
  Notes:    <differences from what an Overpass user would assume; problems>
```

If it helps the person, add the nearest Overpass query, clearly marked as approximate.

Read `references/validator-errors.md` when a config fails validation or validates but returns nothing or the wrong thing. It lists the exact messages for common mistakes (including duplicate column names, and table names with path separators or differing only by case in multi-table configs) and the mistakes the validator does not catch.

## Checking work

Never hand over a config you have not validated when a `cosmo` binary is available.

```bash
cosmo validate config.yaml                 # prints "✓ Configuration is valid" or the first error
cosmo validate --verbose config.yaml       # also lists tables, column counts, and whether nodes/ways/relations are on
```

Validation checks syntax and references only. A quick local run on a small extract is the only way to catch silent mistakes (empty output, a misspelt `geometry` key showing up as unexpected geometry types, empty columns):

```bash
# one table: the output extension picks the format
cosmo convert -i extract.osm.pbf -f config.yaml -o out.geojsonl
wc -l out.geojsonl && head -n 3 out.geojsonl      # one feature per line

# several tables: output is a directory and the format must be named
cosmo convert -i extract.osm.pbf -f config.yaml -o out_dir --format geoparquet

# narrow to a box (min_lon,min_lat,max_lon,max_lat)
cosmo convert -i extract.osm.pbf -f config.yaml -o out.geojsonl --bbox -111.90,40.75,-111.87,40.78
```

Zero features usually means one of: the tag is not in that extract, the element type that carries it is disabled in `geometry`, the filter relies on user metadata the file lacks (Cosmo logs a warning), or a relation filter matches only non-area relations (nothing is logged; they are simply never output). Area relations that could not be assembled are logged as `Skipped N relation(s): <reason>`. An empty CSV or GeoJSONL result is a zero-byte file, without a CSV header.

To re-check every example bundled with this skill against a binary (useful after a Cosmo upgrade): `python3 scripts/validate_examples.py --cosmo path/to/cosmo [--pbf extract.osm.pbf]`.

**Hosted service.** The person pastes the YAML, picks a region and an output format, and optionally gives a bounding box. The service validates with the same engine before queuing. An invalid config is rejected with a list of diagnostics; each has a `message` and, where known, the `table`, `column` or `mapping` it belongs to, or a `line` and `column_number` for YAML syntax errors. The engine stops at the first problem, so expect one diagnostic at a time: fix it and resubmit. When someone pastes a diagnostic, find the named table and column in their YAML and look the message up in `references/validator-errors.md`.

## Output formats

The format is chosen when running, not in the YAML, but people ask, and the choice affects how column types behave.

| Format | Choose it when | Notes |
|---|---|---|
| GeoParquet (`.parquet`) | Analysis in DuckDB, GeoPandas, QGIS; large results | Typed columns, compact. Written as GeoParquet 2.0 by default; older readers may need the CLI's `--geoparquet-version 1.1.0`. Unparseable numbers become null. Cosmo 0.3.0 and earlier write `tags`, `meta` and `refs` columns empty (null) in GeoParquet; later versions write them as JSON text. With an older version, use GeoJSONL for those columns. |
| GeoJSONL (`.geojsonl`) | Streaming, line-by-line processing, piping into tippecanoe | One feature per line. Can stream to stdout (`-o -`) for a single table. |
| GeoJSON (`.geojson`) | Small results to drop into a web map or geojson.io | One FeatureCollection; gets unwieldy for large results. |
| CSV (`.csv`) | Spreadsheets, or as the nearest thing to Overpass `[out:csv]` | Declared columns in alphabetical order (not the order listed), then a WKT `geometry` column. |

All formats use WGS 84 longitude/latitude. A table can contain mixed geometry types (points and polygons together) if its `geometry` block allows it; split into separate tables when the consumer wants one type per file.
