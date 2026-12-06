# Cosmo 0.3.0 local export timings

Measured on 2026-12-04. These are end-to-end wall-clock export benchmarks, not a CPU profiler trace or a general ranking of the tools.

> Note (2026-12-05): these are timings of Cosmo 0.3.0 and are not updated. Later changes, with their own measurements, are listed in the [changelog](../../../CHANGELOG.md).

## Environment

- Apple M1 Pro, 10 logical CPUs, 16 GiB RAM; macOS Darwin 27.2.0, arm64.
- Cosmo 0.3.0 release build using Rust 1.88.0, based on `db50c6c` plus release metadata/docs changes. Default job count and automatic node cache selection; the node-only case needs no cache.
- osmium 1.19.1 / libosmium 2.23.1; osm2pgsql 2.3.1 Release.
- PostgreSQL 18.7 (Postgres.app), PostGIS 3.6.3, isolated temporary cluster, default settings and durability; osm2pgsql non-slim one-off import with default parallelism. Each run recreates its own output table, including osm2pgsql's default indexes.
- Local `saltlakecity.osm.pbf`, 40,898,362 bytes (39.0 MiB), header timestamp `2026-02-05T19:54:20Z`.
- Input SHA-256: `2eaf595dbfdd78393c373833b70a637e1418e29c1084f96e638b3bc543cdef35`.

## Method

Three tasks export WGS84 geometry, OSM ID, and optional name to newline-delimited GeoJSON:

1. Nodes tagged `natural=tree` → points.
2. Ways with `highway`, excluding `area=yes` → lines, including other closed ways.
3. Closed ways with `building` → polygons. Relations are excluded in all three tasks.

Cosmo reads the original PBF directly. Osmium runs `tags-filter` to retain selected objects and required nodes, then `export`; both steps count toward the total. osm2pgsql imports the original PBF through a minimal Lua flex configuration, then a timed `psql` query serializes the resulting rows as GeoJSON features. Database initialization and extension creation are one-time setup and are excluded; per-run table/index creation and export are included. This does not measure repeated queries against an already-populated database.

Each workload has one unreported warmup and three measured runs; tool order rotates between runs. All runs use the OS file cache without flushing it, and run sequentially. `timings.json` retains every stage, including warmups. Python's monotonic `perf_counter` measures process startup through successful completion. Files are written to local temporary storage; no forced output-file fsync is added. PostgreSQL retains its default durability settings. Output sizes differ due to whitespace, omitted versus null names, floating-point formatting, and geometry wrappers.

## Results

See the table below and [raw timings](timings.json). Output checks are recorded for [trees](trees-validation.json), [roads](roads-validation.json), and [buildings](buildings-validation.json). Small differences, especially sub-second node exports, should not be treated as a stable speed ranking. This single city extract does not establish planet-scale performance, memory efficiency, or relation performance. Peak memory was not measured: measuring only the osm2pgsql client would omit PostgreSQL server memory.

Median seconds, with min–max of three measured runs in parentheses.

| Workload | Features | Cosmo | Osmium filter + export | osm2pgsql import + export |
|---|---:|---:|---:|---:|
| trees | 36,404 | 0.125 (0.120–0.126) | 0.161 (0.151–0.180) | 0.779 (0.762–0.787) |
| roads | 217,218 | 1.532 (1.508–1.597) | 1.805 (1.705–2.097) | 3.467 (3.368–3.475) |
| buildings | 401,050 | 1.801 (1.789–1.873) | 2.915 (2.805–2.939) | 5.931 (5.772–6.195) |

Stage medians in seconds (median stages may not sum to median totals):

| Workload | Osmium filter | Osmium export | osm2pgsql import | SQL/GeoJSON export |
|---|---:|---:|---:|---:|
| trees | 0.101 | 0.057 | 0.633 | 0.141 |
| roads | 0.848 | 0.957 | 3.000 | 0.457 |
| buildings | 0.973 | 1.942 | 5.186 | 0.745 |

## Output checks and limitations

Validation records feature counts, unique OSM IDs, SHA-256 of sorted IDs, geometry type counts, and aggregate bounds for each output. This checks selection and broad geometry agreement, not full per-coordinate topological equivalence. Osmium writes building geometries as MultiPolygon while Cosmo and osm2pgsql write Polygon. Bounds agree to the input's seven-decimal coordinate precision.

The initial road trial exposed a semantic difference: osmium treats `area=yes` ways as areas even when configured to export lines. The final road configurations exclude these from Cosmo and osm2pgsql too. Osmium's filtered intermediate still contains those ways, but its line-only export excludes them. Do not compare timings from the initial all-highways trial as if its outputs were identical.

The richer website MapRoulette example was separately smoke-tested against the same SLC extract and produced 279 tasks. It is not one of the comparative benchmarks: equivalent osmium/osm2pgsql pipelines would require additional task formatting and centroid/expression processing.

## Reproduce

The [Python benchmark script](run.py) uses only the Python 3 standard library. Its YAML, Lua, and JSON configurations are included in this directory.

Install the three tools and PostgreSQL with PostGIS. From the repository root, build the binary and initialize an isolated cluster (choose another port/path if these are in use):

```sh
CARGO_TARGET_DIR=target/release-check cargo +1.88.0 build --release --locked
mkdir -p /tmp/cosmo-bench-pg/socket
initdb -D /tmp/cosmo-bench-pg/data -A trust --no-locale -E UTF8
pg_ctl -D /tmp/cosmo-bench-pg/data -l /tmp/cosmo-bench-pg/server.log \
  -o '-k /tmp/cosmo-bench-pg/socket -p 55439 -c listen_addresses=' start
psql -h /tmp/cosmo-bench-pg/socket -p 55439 -d postgres \
  -c 'CREATE EXTENSION postgis;'
python3 docs/benchmarks/release-0.3.0/run.py \
  --input saltlakecity.osm.pbf --work /tmp/cosmo-benchmark-final
pg_ctl -D /tmp/cosmo-bench-pg/data stop
```

The harness includes commands and configs, writes raw timings/validation to `--work`, and leaves outputs there for inspection. Use `--cases trees roads buildings` to select cases, and `--repeats` to change measured repetitions. The input extract is not committed; reproducing the exact dataset requires the checksum above, while another extract can be passed with `--input`.

The workflow choices follow the [osmium export manual](https://docs.osmcode.org/osmium/latest/osmium-export.html) and [osm2pgsql flex manual](https://osm2pgsql.org/doc/manual.html).
