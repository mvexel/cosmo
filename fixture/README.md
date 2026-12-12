# Mosaic fixture

`library_square.mosaic` is the same OpenStreetMap snapshot as `library_square.osm.pbf`, written with Mosaic v0.1.0. Its small block weight gives the parallel reader several blocks to process.

```sh
mosaic build --jobs 2 --block-weight 4096 fixture/library_square.osm.pbf fixture/library_square.mosaic
```

The fixture contains OpenStreetMap data © OpenStreetMap contributors,
licensed under the [ODbL](https://www.openstreetmap.org/copyright).
