# Worked conversions: Overpass QL to Cosmo YAML

The Overpass queries are taken from the OpenStreetMap wiki page "Overpass API by Example" (section names given with each). Every YAML config here passes `cosmo validate` and was run against a city extract to confirm that it produces features.

Contents

1. Amenities as points (nodes only)
2. POIs that may be nodes or areas, as centre points
3. Roads by class, as lines
4. Buildings as polygons, with a "recently modified" filter
5. A union of several tag conditions, with a derived category column
6. A filter on editor and edit time
7. A regex Cosmo cannot express: filter broadly, flag, post-filter
8. Several tables in one config
9. How the rest of the wiki page fares

In all of them, `({{bbox}})` and `[bbox:...]` disappear from the query: the extent comes from the region you run against, optionally narrowed by `--bbox` (or the service's `bbox` field). `[out:json]` and `[timeout:...]` disappear too.

## 1. Amenities as points (nodes only)

Wiki: "The Taginfo Example".

```
node["amenity"="post_box"]({{bbox}});
out;
```

```yaml
table:
  name: post_boxes
  filter: 'amenity=post_box'
  geometry:
    node: true
    way: false
    closed_way: false
  columns:
    - name: osm_id
      source: meta:id
      type: integer
    - name: ref
      source: tag:ref
    - name: operator
      source: tag:operator
    - name: collection_times
      source: tag:collection_times
```

Difference: Overpass `out;` returns every tag of each node. Cosmo returns only the listed columns. Add `{name: tags, source: tags, type: json}` to keep all tags.

## 2. POIs that may be nodes or areas, as centre points

Wiki: "Some Standard Features".

```
[bbox:{{bbox}}];
nwr["amenity"="restaurant"];
out center;
```

```yaml
table:
  name: restaurants
  filter: 'amenity=restaurant'
  geometry:
    node: true
    way: false
    closed_way: centroid
    relation: true
  columns:
    - name: osm_type
      source: meta:type
    - name: osm_id
      source: meta:id
      type: integer
    - name: name
      source: tag:name
    - name: cuisine
      source: tag:cuisine
```

Differences: `closed_way: centroid` is a true polygon centroid, while Overpass `center` is the centre of the bounding box, so points differ slightly. Relations cannot be reduced to a point; multipolygon restaurants come out as Polygon/MultiPolygon rows in the same file (set `relation: false` for a pure point layer, at the cost of dropping them). Open ways are dropped here (`way: false`) because an open way tagged as a restaurant is a mapping error; use `way: centroid` to keep them.

## 3. Roads by class, as lines

Wiki: "Search for specific street intersections" (the statement that selects the major roads).

```
way[highway~"^(motorway|trunk|primary|secondary|tertiary|(motorway|trunk|primary|secondary)_link)$"];
out geom;
```

```yaml
mappings:
  road_class:
    rules:
      - match: 'highway=motorway|trunk|motorway_link|trunk_link'
        value: highway
      - match: 'highway=primary|secondary|primary_link|secondary_link'
        value: arterial
    default: collector

table:
  name: major_roads
  filter: 'highway=motorway|trunk|primary|secondary|tertiary|motorway_link|trunk_link|primary_link|secondary_link'
  geometry:
    node: false
    way: linestring
    closed_way: linestring
  columns:
    - name: osm_id
      source: meta:id
      type: integer
    - name: highway
      source: tag:highway
    - name: road_class
      source: mapping:road_class
    - name: name
      source: tag:name
    - name: ref
      source: tag:ref
    - name: lanes
      source: tag:lanes
      type: integer
```

Differences: an anchored alternation regex becomes a value list. `highway=*_link` would be shorter but also matches `tertiary_link`, which the regex excludes. `closed_way: linestring` keeps roundabouts as lines; with the default they would become polygons. The wiki query goes on to intersect two way sets by shared nodes (`node(w.major)(w.minor)`); that step has no Cosmo equivalent.

## 4. Buildings as polygons, with a "recently modified" filter

Wiki: "Recently modified objects".

```
nwr[building]({{bbox}})(newer:"2026-04-01T00:00:00Z");
out geom;
```

```yaml
table:
  name: recent_buildings
  filter: 'building & meta:timestamp > "2026-04-01T00:00:00Z"'
  geometry:
    node: false
    way: false
    closed_way: polygon
    relation: true
  columns:
    - name: osm_type
      source: meta:type
    - name: osm_id
      source: meta:id
      type: integer
    - name: building
      source: tag:building
    - name: levels
      source: tag:building:levels
      type: integer
    - name: edited_at
      source: meta:timestamp
    - name: version
      source: meta:version
      type: integer
```

Differences: `relation: true` adds multipolygon buildings (courtyards become holes). Nodes tagged `building` (usually entrances or mistakes) are dropped, where `nwr` would return them. The wiki's companion query "Old objects" needs a set difference in Overpass, `(.all; - nwr.all(newer:"2020-04-01T00:00:00Z");)`; in Cosmo it is just the opposite comparison: `filter: 'building & meta:timestamp <= "2020-04-01"'`.

## 5. A union of several tag conditions, with a derived category column

Wiki: "Objects with outdated or missing opening hours and collection times" (the exclusion list is shortened here).

```
nwr[opening_hours][opening_hours!="24/7"]({{bbox}})->.oh_all;
(.oh_all; - nwr.oh_all(newer:"2019-04-01T00:00:00Z");)->.oh_old;
nwr[collection_times]({{bbox}})->.ct_all;
(.ct_all; - nwr.ct_all(newer:"2019-04-01T00:00:00Z");)->.ct_old;
(
  .oh_old;
  .ct_old;
  nwr[amenity][!"opening_hours"]["access"!="private"]["amenity"!~"waste_basket|bench|vending_machine|post_box|fountain|shelter|drinking_water|school|bicycle_parking"]({{bbox}});
  nwr[shop][!"opening_hours"]({{bbox}});
  nwr["amenity"="post_box"][!"collection_times"]({{bbox}});
);
out center meta qt;
```

```yaml
mappings:
  problem:
    rules:
      - match: 'amenity=post_box & !collection_times'
        value: missing_collection_times
      - match: '!opening_hours & !collection_times'
        value: missing_opening_hours
      - match: 'collection_times'
        value: old_collection_times
    default: old_opening_hours

table:
  name: hours_to_review
  filter: >-
    (opening_hours & !(opening_hours="24/7") & meta:timestamp <= "2019-04-01")
    | (collection_times & meta:timestamp <= "2019-04-01")
    | (amenity & !opening_hours & !(access=private)
       & !(amenity=*waste_basket*|*bench*|*vending_machine*|*post_box*|*fountain*|*shelter*|*drinking_water*|*school*|*bicycle_parking*))
    | (shop & !opening_hours)
    | (amenity=post_box & !collection_times)
  geometry:
    node: true
    way: false
    closed_way: centroid
  columns:
    - name: osm_type
      source: meta:type
    - name: osm_id
      source: meta:id
      type: integer
    - name: problem
      source: mapping:problem
    - name: name
      source: tag:name
    - name: opening_hours
      source: tag:opening_hours
    - name: collection_times
      source: tag:collection_times
    - name: edited_at
      source: meta:timestamp
    - name: tags
      source: tags
      type: json
```

Differences: the five statements of the union become five parenthesised arms joined by `|`, and each "all minus newer" difference becomes `meta:timestamp <= ...`. The unanchored `!~` is a substring test, so it is translated with `*...*` globs; the stricter exact-value form would be `!(amenity=waste_basket|bench|...)`. The `problem` column is new information Overpass does not give you, but mapping rules see tags only, never metadata, so the label is inferred from which tags are present (first matching rule wins) and is an approximation where an element matches more than one arm. `out meta` becomes explicit metadata columns; `qt` ordering has no equivalent. Relations are left out (`relation` defaults to `false`) to keep this a pure point layer, although the query says `nwr`; set `relation: true` to include multipolygon venues as polygons.

## 6. A filter on editor and edit time

Wiki: "Find newbies mapping railway signals".

```
node[railway=signal](newer:"2022-01-01T07:00:00Z")({{bbox}})->.newnodes;
(.newnodes; - node.newnodes(user:Nakaner, "Nakaner-repair", bigbug21, mapper999);)->.newnodes;
.newnodes out meta;
```

```yaml
table:
  name: signals_by_other_mappers
  filter: 'railway=signal & meta:timestamp > "2022-01-01T07:00:00Z" & !(meta:user=Nakaner|"Nakaner-repair"|bigbug21|mapper999)'
  geometry:
    node: true
    way: false
    closed_way: false
  columns:
    - name: osm_id
      source: meta:id
      type: integer
    - name: user
      source: meta:user
    - name: uid
      source: meta:uid
      type: integer
    - name: version
      source: meta:version
      type: integer
    - name: changeset
      source: meta:changeset
      type: integer
    - name: edited_at
      source: meta:timestamp
    - name: tags
      source: tags
      type: json
```

Differences: the set difference on users is a negated value list. Both tools test the last edit, not creation; add `& meta:version=1` for "created and untouched since". This only works on a PBF that carries user metadata. On an extract without it the output is empty and Cosmo prints a warning.

## 7. A regex Cosmo cannot express: filter broadly, flag, post-filter

Wiki: "Case-insensitive search for suspicious names".

```
nwr[natural=water]['name'~'^pond$',i];
out meta;
```

```yaml
table:
  name: water_named_pond
  filter: 'natural=water & name'
  geometry:
    node: true
    way: false
    closed_way: centroid
    relation: true
  columns:
    - name: osm_type
      source: meta:type
    - name: osm_id
      source: meta:id
      type: integer
    - name: name
      source: tag:name
    - name: is_pond
      source: 'expr:tags.name.matches("(?i)^pond$")'
```

Difference: this outputs every named water feature with a string column `is_pond` holding `true` or `false`; the selection is finished downstream (`WHERE is_pond = 'true'`). An `expr:` column can label rows but cannot remove them. If the spellings are few, the filter can do it alone: `natural=water & name=pond|Pond|POND`.

The same pattern covers the wiki's "Find deviating tagging" query, `nwr[name]["name:en"]["name:ga"](if:(t["name"] != t["name:en"]) && (t["name"] != t["name:ga"]))`: filter on `name & name:en & name:ga` and add the column `expr:tags.name != tags["name:en"] && tags.name != tags["name:ga"]`.

## 8. Several tables in one config

Wiki: "Nodes shared by building and tertiary highway" (Building Blocks).

```
way["building"="yes"]({{bbox}});
node(w)->.b;
way["highway"="tertiary"]({{bbox}});
node(w)->.t;
node.b.t;
out;
```

```yaml
tables:
  buildings:
    filter: 'building=yes'
    geometry:
      node: false
      way: false
      closed_way: polygon
      relation: true
    columns:
      - name: osm_id
        source: meta:id
        type: integer
      - name: node_ids
        source: refs
        type: json
  tertiary_roads:
    filter: 'highway=tertiary'
    geometry:
      node: false
      way: linestring
      closed_way: linestring
    columns:
      - name: osm_id
        source: meta:id
        type: integer
      - name: name
        source: tag:name
      - name: node_ids
        source: refs
        type: json
```

Difference: this is a partial translation, and it should be presented as one. Cosmo can produce the two way sets, each as its own file (`buildings.<ext>` and `tertiary_roads.<ext>` in the output directory), but it cannot compute the shared nodes. Do that downstream: a spatial join on the two outputs, or a join on the `node_ids` arrays, which hold each way's node ids. (For relation rows, `refs` holds member ids instead.)

## 9. How the rest of the wiki page fares

A quick map of which kinds of query on that page translate, so expectations are set early.

Translate directly:

- Tag selections with `out`, `out geom`, `out center`, `out meta`: "The Taginfo Example", "Some Standard Features", "Rare Tags", "Objects with addr:street but without addr:postcode" (`filter: 'addr:street & !addr:postcode'`), "Boundary relations with admin_level=9" (`relation: true`, boundary relations only).
- "Old objects" and "Recently modified objects": a `meta:timestamp` comparison.
- "Find all objects edited by a specific mapper", last-editor form `nwr(user:"...")`: `meta:user="..."`.
- "Limit results to closed ways and multipolygons" (`way[man_made=pier](if: is_closed()==1)` plus multipolygon relations): `filter: 'man_made=pier'` with `way: false`, `closed_way: polygon`, `relation: true`.

Translate in part (tag selection in Cosmo, the rest downstream):

- Anything scoped by `area[...]` or `{{geocodeArea:...}}` ("List of streets", "Count number of addr:housenumber in an area"): pick the matching region, and count or de-duplicate the output yourself.
- `(if: ...)` comparisons between tags or tag counts ("Find deviating tagging", "Ways with just area=yes", "Nodes with exactly one specific tag"): `expr:` flag column and post-filter, as in example 7.
- `out count` and `make stat ...` queries ("Count Pharmacies per County", "Count number of ways and length"): export the features, aggregate downstream.
- Two-set comparisons ("Banks far away from police stations", "Highway around schools with inappropriate maxspeed", "Isolated Buildings"): one table per set, distance logic downstream.

Do not translate. For these, give no config; a config would validate and return nothing or something unrelated. The query should stay on Overpass:

- Topology and recursion: street intersections, dead ends, `way_link`, orphaned nodes, untagged ways not in a relation, "Nodes belonging to exactly 3 ways".
- Relation structure: member roles, `count_by_role`, `count_members`, relations of relations, bus routes and route masters, hiking routes (route relations are never output).
- History: "OSM data at a certain date", `timeline` / `retro`, `user_touched`.
- `is_in` geocoding of results, `complete` loops ("Pub tour in Dublin"), Overpass Turbo `{{style:...}}` blocks.
