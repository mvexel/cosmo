# Adding Sinks

This project uses a column-first sink contract so all formats share the same data model.

## Data Model

Sinks receive a `FeatureRow`:

- `geometry`: `geo_types::Geometry<f64>`
- `columns`: typed values from the filters YAML, one per column of the table in the order of the table's columns (by name), `None` where the element has none; a row carries no column names, so a sink is created with the names or `ColumnSpec`s in that order
- `extras`: a JSON map for any fields not mapped to columns (e.g., `tags`)

Types are defined in `src/sinks/mod.rs`:

- `ColumnValue` (`String`, `Integer`, `Float`, `Json`)
- `FeatureRow`
- `DataSink` trait

## DataSink trait

Implement:

```rust
fn add_feature(&mut self, row: FeatureRow) -> Result<()>;
fn finish(&mut self) -> Result<()>;
```

That is a complete sink: rows are passed to `add_feature` one at a time on the
single writer thread, in input order.

### Encoding off the writer thread (optional)

Serializing every row on one thread caps throughput at roughly two worker
threads. A sink can move the expensive part to the workers by also implementing:

```rust
fn batch_encoder(&self) -> Option<Arc<dyn BatchEncoder>>;      // default: None
fn write_encoded(&mut self, batch: EncodedBatch) -> Result<()>; // default: error
```

```rust
pub trait BatchEncoder: Send + Sync {
    fn encode(&self, rows: Vec<FeatureRow>) -> Result<EncodedBatch>;
}
```

- `batch_encoder` is asked for once per pass. The encoder is shared by all
  worker threads, so it carries only immutable configuration (column specs,
  schema).
- Each worker calls `encode` with the rows one input block produced for the
  sink's table, in block order, and sends the result to the writer thread.
- The writer thread calls `write_encoded` for each batch. The output must be
  what `add_feature` would have produced for the same rows in the same order:
  anything that depends on the position in the file (a header, the separator
  between features, row-group boundaries) belongs in `write_encoded`, not in
  the encoder.
- `EncodedBatch { rows, bytes, payload }`: `rows` feeds the per-table feature
  counts and must be exact. `bytes` is the approximate memory the payload
  holds; it bounds how much finished output may wait for its turn to be
  written. `payload` is `EncodedPayload::Bytes(Vec<u8>)` for text
  formats (appended verbatim; `expect_bytes` unwraps it) or
  `EncodedPayload::Other(Box<dyn Any + Send>)` for a sink-private type.
- `add_feature` must keep working (tests and sinks used without the pipeline
  call it); implement it with the same encoding function so there is one
  serialization path.

All built-in sinks do this:

| Sink | Worker (`encode`) | Writer (`write_encoded`) |
|------|-------------------|--------------------------|
| GeoJSONL, MapRoulette | finished lines for the block | `write_all` through a 128 KiB buffer (64 KiB for stdout) |
| GeoJSON | features joined by `,\n` | separator before every batch but the first, then the bytes |
| CSV | CSV records | header before the first batch, then the bytes |
| GeoParquet | WKB + Arrow `RecordBatch` | re-chunks batches to 10,000 rows and queues them for the row group's encoder thread |

A byte batch is never split across buffer flushes, so every `write` to the
output (including stdout) starts and ends on a record boundary.

The channel between workers and the writer holds two batches per worker
thread; workers block when the writer falls behind, which bounds memory.

### GeoParquet: row groups on their own threads

Encoding and compressing Parquet pages is serial within a row group (a page
depends on the pages before it) and is most of the cost of writing the file,
so the writer thread does not do it. Every row group (131,072 rows by default,
`DEFAULT_ROW_GROUP_ROWS`; `--parquet-row-group-rows` sets another size) has
its own column writers on its own thread; the
writer thread only cuts the 10,000-row batches and hands them over. A
finished row group is appended to the file by its encoder thread when the
ones before it are in (so the writer thread does not wait for the disk
either), and the footer is written by `finish`. The column writers see the
calls `ArrowWriter::write` would make, so the file is byte for byte what a
single `ArrowWriter` produces, whatever the number of threads (see
`row_groups_encoded_side_by_side_match_a_serial_arrow_writer`).

Column encodings are part of the writer properties (`writer_properties`) and
depend only on the columns of the table, so they are the same for every row
group and every thread. The geometry column and the columns declared
`Cardinality::Distinct` in their `ColumnSpec` are written plain, without a
dictionary; every other column keeps the Parquet writer's default, a
dictionary per column chunk that falls back to plain values when its page
reaches 1 MiB. `Cardinality` is derived from the column's source in
`source_cardinality` (`src/app/sink_setup.rs`): `Distinct` is only for what
is different in every row by construction (`meta:id`, `meta`, `refs`). A new
column source belongs there only if that holds for every input; when in
doubt leave it `Repeating`, which costs a distinct column a few percent and
costs a repeating column nothing. Do not decide by looking at the data: the
bytes of a file must follow from its rows and the configuration.

Bounds, in `src/sinks/geoparquet.rs`:

- at most `--jobs / 2` row groups of a file are not yet in the file, never more than 4
  (`MAX_ROW_GROUP_ENCODERS`);
- batches waiting for an encoder: 64 MiB of Arrow data per encoder thread
  (256 MiB at 8 jobs), shared by all tables (`BACKLOG_BYTES_PER_ENCODER`); the
  writer thread waits when it is full, and the workers behind it as before;
- a second row group of a file is started only while the unfinished ones were
  handed less than four times that (`IN_FLIGHT_BACKLOGS`): a row group keeps
  its encoded pages in memory until it is complete, as it always did, so row
  groups of large rows are encoded one at a time.

A row group that fails on its thread (encoding, or appending to the file)
fails the next call into the sink, or `finish`, with the same error; what was
queued for it is dropped and nothing waits for it.

The writer thread and its queue live in `src/app/sink_writer.rs`. Any pass that
produces rows on worker threads should use it rather than its own writer loop:
`SinkWriter::spawn(sinks, label)`, `writer.sender().send_block(rows)` from the
workers (it encodes on the calling thread), then `writer.finish(workers_failed)`
for the per-table feature counts.

## Behavior

- The core builds `FeatureRow` from tags/columns and optional `meta:*` sources.
- Sinks choose how to materialize `columns` and `extras`.
  - GeoJSON merges both into `properties`.
  - Parquet writes explicit columns and stores `extras` in a JSON `properties` column.

## Adding a new sink

1) Create a new file in `src/sinks/` (e.g., `flatgeobuf.rs`).
2) Implement `DataSink` for your type.
3) Register the module + re-export in `src/sinks/mod.rs`.
4) Update `OutputFormat` in `src/app/mod.rs` and add a constructor in `init_sink`.

Keep output deterministic and avoid side effects in `add_feature` beyond writing.
