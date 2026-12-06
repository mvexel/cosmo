# Adding Sinks

This project uses a column-first sink contract so all formats share the same data model.

## Data Model

Sinks receive a `FeatureRow`:

- `geometry`: `geo_types::Geometry<f64>`
- `columns`: typed values from the filters YAML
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
| GeoParquet | WKB + Arrow `RecordBatch` | re-chunks batches to 10,000 rows and calls `ArrowWriter::write` |

A byte batch is never split across buffer flushes, so every `write` to the
output (including stdout) starts and ends on a record boundary.

The channel between workers and the writer holds two batches per worker
thread; workers block when the writer falls behind, which bounds memory.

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
