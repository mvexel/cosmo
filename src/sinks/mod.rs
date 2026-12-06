use anyhow::{anyhow, Context, Result};
use clap::{builder::PossibleValue, ValueEnum};
use geo_types::Geometry;
use serde_json::{Map, Value};
use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

pub mod csv_wkt;
pub mod geojson;
pub mod geojsonl;
pub mod geoparquet;
pub mod maproulette;

pub use self::csv_wkt::CsvWktSink;
pub use self::geojson::GeoJsonSink;
pub use self::geojsonl::GeoJsonlSink;
pub use self::geoparquet::{
    parse_row_group_rows, GeoParquetSink, GeoParquetVersion, ParquetCompression,
    DEFAULT_ROW_GROUP_ROWS,
};
pub use self::maproulette::MapRouletteSink;

#[derive(Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Debug)]
#[allow(clippy::enum_variant_names)]
pub enum OutputFormat {
    GeoJson,
    GeoJsonl,
    GeoParquet,
    Csv,
    MapRoulette,
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct SinkFormatMetadata {
    pub format: OutputFormat,
    pub canonical_name: &'static str,
    pub aliases: &'static [&'static str],
    pub extensions: &'static [&'static str],
    pub default_extension: &'static str,
}

impl SinkFormatMetadata {
    fn matches_extension(&self, extension: &str) -> bool {
        self.extensions
            .iter()
            .any(|candidate| candidate.eq_ignore_ascii_case(extension))
    }
}

pub const SINK_FORMATS: &[SinkFormatMetadata] = &[
    SinkFormatMetadata {
        format: OutputFormat::GeoJson,
        canonical_name: "geojson",
        aliases: &[],
        extensions: &["geojson"],
        default_extension: "geojson",
    },
    SinkFormatMetadata {
        format: OutputFormat::GeoJsonl,
        canonical_name: "geojsonl",
        aliases: &[],
        extensions: &["geojsonl", "jsonl", "json"],
        default_extension: "geojsonl",
    },
    SinkFormatMetadata {
        format: OutputFormat::GeoParquet,
        canonical_name: "geoparquet",
        aliases: &["parquet"],
        extensions: &["parquet"],
        default_extension: "parquet",
    },
    SinkFormatMetadata {
        format: OutputFormat::Csv,
        canonical_name: "csv",
        aliases: &[],
        extensions: &["csv"],
        default_extension: "csv",
    },
    SinkFormatMetadata {
        format: OutputFormat::MapRoulette,
        canonical_name: "maproulette",
        aliases: &[],
        extensions: &[],
        default_extension: "geojson",
    },
];

static OUTPUT_FORMAT_VARIANTS: [OutputFormat; 5] = [
    OutputFormat::GeoJson,
    OutputFormat::GeoJsonl,
    OutputFormat::GeoParquet,
    OutputFormat::Csv,
    OutputFormat::MapRoulette,
];

impl OutputFormat {
    pub fn metadata(self) -> &'static SinkFormatMetadata {
        SINK_FORMATS
            .iter()
            .find(|metadata| metadata.format == self)
            .expect("output format should be registered")
    }

    pub fn from_extension(extension: &str) -> Option<Self> {
        SINK_FORMATS
            .iter()
            .find(|metadata| metadata.matches_extension(extension))
            .map(|metadata| metadata.format)
    }
}

impl ValueEnum for OutputFormat {
    fn value_variants<'a>() -> &'a [Self] {
        &OUTPUT_FORMAT_VARIANTS
    }

    fn to_possible_value(&self) -> Option<PossibleValue> {
        let metadata = self.metadata();
        let mut value = PossibleValue::new(metadata.canonical_name);
        for alias in metadata.aliases {
            value = value.alias(*alias);
        }
        Some(value)
    }
}

#[derive(Clone, Debug)]
pub enum ColumnValue {
    String(String),
    Integer(i64),
    Float(f64),
    Json(serde_json::Value),
}

pub use crate::config::ColumnType;

/// What a column's source says about how often its values repeat. Known
/// from the configuration alone, never from the data, so a sink that chooses
/// an encoding by it writes the same bytes for the same rows.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Cardinality {
    /// Values may repeat: tags, mappings, constants, expressions and every
    /// metadata field but the ID.
    #[default]
    Repeating,
    /// A different value in every row, or nearly, by construction: the
    /// element ID (`meta:id`), and what contains it or is as particular to
    /// the element (`meta`, `refs`).
    Distinct,
}

#[derive(Clone, Debug)]
pub struct ColumnSpec {
    pub name: String,
    pub col_type: ColumnType,
    pub cardinality: Cardinality,
}

#[derive(Clone, Debug)]
pub struct FeatureRow {
    pub geometry: Geometry<f64>,
    pub columns: HashMap<String, ColumnValue>,
    pub extras: Map<String, Value>,
}

/// Output for one table, produced by a worker thread from one block's rows and
/// ready to be appended by the writer thread.
pub struct EncodedBatch {
    /// Number of features in the batch (reported in per-table counts).
    pub rows: usize,
    /// Approximate memory the payload holds, for bounding what waits to be
    /// written.
    pub bytes: usize,
    pub payload: EncodedPayload,
}

pub enum EncodedPayload {
    /// Finished output bytes; the sink appends them verbatim.
    Bytes(Vec<u8>),
    /// Any other pre-built representation, private to the sink that made it.
    Other(Box<dyn Any + Send>),
}

/// The expensive, order-independent half of a sink: turns rows into an
/// [`EncodedBatch`]. Shared by all worker threads, so it holds no mutable state.
pub trait BatchEncoder: Send + Sync {
    fn encode(&self, rows: Vec<FeatureRow>) -> Result<EncodedBatch>;
}

pub trait DataSink: Send {
    fn add_feature(&mut self, row: FeatureRow) -> Result<()>;
    fn finish(&mut self) -> Result<()>;

    /// An encoder that worker threads use to serialize rows off the writer
    /// thread. The default (`None`) keeps the simple contract: every row is
    /// passed to [`DataSink::add_feature`] on the writer thread.
    fn batch_encoder(&self) -> Option<Arc<dyn BatchEncoder>> {
        None
    }

    /// Append a batch made by this sink's [`DataSink::batch_encoder`]. The
    /// result must be the same as calling `add_feature` for each of its rows
    /// in order. Only called when `batch_encoder` returns `Some`.
    fn write_encoded(&mut self, _batch: EncodedBatch) -> Result<()> {
        Err(anyhow!("Sink: this sink does not accept encoded batches"))
    }
}

/// One table's share of a block, as sent from a worker to the writer thread.
pub enum TableBatch {
    Encoded(EncodedBatch),
    /// The sink has no encoder: the writer calls `add_feature` per row.
    Rows(Vec<FeatureRow>),
}

/// Guess at the memory of a row that was not encoded.
const UNENCODED_ROW_BYTES: usize = 512;

impl TableBatch {
    /// Approximate memory held until the batch is written.
    pub fn held_bytes(&self) -> usize {
        match self {
            TableBatch::Encoded(batch) => batch.bytes,
            TableBatch::Rows(rows) => rows.len() * UNENCODED_ROW_BYTES,
        }
    }
}

/// Per-table encoders, looked up by table name. A table without an entry (or
/// with `None`) is written row by row.
pub type EncoderMap = HashMap<String, Option<Arc<dyn BatchEncoder>>>;

/// Split a block's rows by table (keeping their order within each table) and
/// encode each group with its table's encoder. Runs on worker threads.
pub fn encode_block(
    rows: Vec<(String, FeatureRow)>,
    encoders: &EncoderMap,
) -> Result<Vec<(String, TableBatch)>> {
    let mut groups: Vec<(String, Vec<FeatureRow>)> = Vec::new();
    let mut current = 0;
    for (table, row) in rows {
        if groups.get(current).is_none_or(|(name, _)| *name != table) {
            current = match groups.iter().position(|(name, _)| *name == table) {
                Some(index) => index,
                None => {
                    groups.push((table, Vec::new()));
                    groups.len() - 1
                }
            };
        }
        groups[current].1.push(row);
    }

    groups
        .into_iter()
        .map(|(table, rows)| {
            let batch = match encoders.get(&table) {
                Some(Some(encoder)) => TableBatch::Encoded(
                    encoder
                        .encode(rows)
                        .with_context(|| format!("Sink: failed to encode table '{table}'"))?,
                ),
                _ => TableBatch::Rows(rows),
            };
            Ok((table, batch))
        })
        .collect()
}

/// Append one table's batch to its sink; returns the number of features
/// written. Runs on the writer thread.
pub fn write_table_batch(sink: &mut dyn DataSink, batch: TableBatch) -> Result<u64> {
    match batch {
        TableBatch::Encoded(encoded) => {
            let rows = encoded.rows as u64;
            sink.write_encoded(encoded)?;
            Ok(rows)
        }
        TableBatch::Rows(rows) => {
            let count = rows.len() as u64;
            for row in rows {
                sink.add_feature(row)?;
            }
            Ok(count)
        }
    }
}

/// Buffer size for sinks that append pre-encoded bytes. Batches at least this
/// large go straight to the file; smaller ones are coalesced. A batch is never
/// split across flushes, so every `write` starts and ends on a record boundary.
/// Allocated once per table, so kept modest for multi-table outputs.
pub(crate) const BYTE_SINK_BUFFER: usize = 128 << 10;
/// Smaller buffer for stdout so a downstream consumer is fed promptly.
pub(crate) const STDOUT_SINK_BUFFER: usize = 64 << 10;

/// `Bytes` payload of a batch, or an error for a foreign payload.
pub(crate) fn expect_bytes(batch: EncodedBatch) -> Result<Vec<u8>> {
    match batch.payload {
        EncodedPayload::Bytes(bytes) => Ok(bytes),
        EncodedPayload::Other(_) => Err(anyhow!("Sink: expected an encoded byte batch")),
    }
}

/// Merge typed columns into the extras map: the `properties` of a GeoJSON
/// feature. Extras win over a column of the same name.
pub(crate) fn merge_properties(
    extras: Map<String, Value>,
    columns: HashMap<String, ColumnValue>,
) -> Map<String, Value> {
    let mut properties = extras;
    for (name, value) in columns {
        if properties.contains_key(&name) {
            continue;
        }
        let json_value = match value {
            ColumnValue::String(val) => Value::String(val),
            ColumnValue::Integer(val) => Value::from(val),
            ColumnValue::Float(val) => Value::from(val),
            ColumnValue::Json(val) => val,
        };
        properties.insert(name, json_value);
    }
    properties
}

/// Serialize one row as a GeoJSON `Feature` object (no trailing newline).
pub(crate) fn write_geojson_feature(out: &mut Vec<u8>, row: FeatureRow) -> Result<()> {
    let geometry = ::geojson::Geometry::from(&row.geometry);
    let feature = ::geojson::Feature {
        bbox: None,
        geometry: Some(geometry),
        id: None,
        properties: Some(merge_properties(row.extras, row.columns)),
        foreign_members: None,
    };
    serde_json::to_writer(out, &::geojson::GeoJson::Feature(feature))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use geo_types::{LineString, Point, Polygon};
    use tempfile::NamedTempFile;

    fn row(index: usize) -> FeatureRow {
        let x = index as f64 * 0.25;
        let geometry: Geometry<f64> = match index % 3 {
            0 => Point::new(x, -x).into(),
            1 => LineString::from(vec![(x, 0.0), (x + 1.0, 1.5)]).into(),
            _ => Polygon::new(
                LineString::from(vec![(x, 0.0), (x + 1.0, 0.0), (x, 1.0), (x, 0.0)]),
                vec![],
            )
            .into(),
        };
        let mut columns = HashMap::new();
        if index % 4 != 0 {
            columns.insert(
                "name".to_string(),
                ColumnValue::String(format!("n\"{index}\", é\n")),
            );
        }
        columns.insert("value".to_string(), ColumnValue::Integer(index as i64));
        let mut extras = Map::new();
        extras.insert("tags".to_string(), serde_json::json!({ "k": index }));
        FeatureRow {
            geometry,
            columns,
            extras,
        }
    }

    fn columns() -> Vec<ColumnSpec> {
        vec![
            ColumnSpec {
                name: "name".to_string(),
                col_type: ColumnType::String,
                cardinality: Cardinality::Repeating,
            },
            ColumnSpec {
                name: "value".to_string(),
                col_type: ColumnType::Integer,
                cardinality: Cardinality::Repeating,
            },
        ]
    }

    /// Row by row on one side, worker-encoded batches of uneven sizes
    /// (including an empty one) on the other: the files must be identical.
    fn assert_batches_match_rows(make: impl Fn(&std::path::Path) -> Box<dyn DataSink>) {
        const ROWS: usize = 23;
        // Enough single-row batches to exercise merging of pending batches.
        const TOTAL: usize = ROWS + 64 * 64 + 200;
        let by_row = NamedTempFile::new().unwrap();
        let mut sink = make(by_row.path());
        for index in 0..TOTAL {
            sink.add_feature(row(index)).unwrap();
        }
        sink.finish().unwrap();
        drop(sink);

        let by_batch = NamedTempFile::new().unwrap();
        let mut sink = make(by_batch.path());
        let encoder = sink.batch_encoder().expect("built-in sinks have encoders");
        let mut total = 0;
        let ranges = [0..1, 1..1, 1..9, 9..10, 10..ROWS];
        for range in ranges.into_iter().chain((ROWS..TOTAL).map(|i| i..i + 1)) {
            let batch = encoder.encode(range.map(row).collect()).unwrap();
            total += write_table_batch(sink.as_mut(), TableBatch::Encoded(batch)).unwrap();
        }
        sink.finish().unwrap();
        drop(sink);

        assert_eq!(total, TOTAL as u64);
        let expected = std::fs::read(by_row.path()).unwrap();
        assert!(!expected.is_empty());
        assert!(expected == std::fs::read(by_batch.path()).unwrap());
    }

    #[test]
    fn encoded_batches_write_the_same_bytes_as_rows() {
        assert_batches_match_rows(|path| Box::new(GeoJsonlSink::new(path).unwrap()));
        assert_batches_match_rows(|path| Box::new(GeoJsonSink::new(path).unwrap()));
        assert_batches_match_rows(|path| Box::new(MapRouletteSink::new(path).unwrap()));
        assert_batches_match_rows(|path| Box::new(CsvWktSink::new(path, columns()).unwrap()));
        for properties in [false, true] {
            assert_batches_match_rows(|path| {
                Box::new(
                    GeoParquetSink::new_with_version(
                        path,
                        columns(),
                        properties,
                        GeoParquetVersion::default(),
                    )
                    .unwrap()
                    .with_batch_size(4),
                )
            });
        }
        // Default batch size: thousands of pending single-row batches.
        assert_batches_match_rows(|path| {
            Box::new(GeoParquetSink::new_with_properties(path, columns(), true).unwrap())
        });
    }

    struct RowsOnly(Vec<i64>);

    impl DataSink for RowsOnly {
        fn add_feature(&mut self, row: FeatureRow) -> Result<()> {
            if let Some(ColumnValue::Integer(value)) = row.columns.get("value") {
                self.0.push(*value);
            }
            Ok(())
        }

        fn finish(&mut self) -> Result<()> {
            Ok(())
        }
    }

    #[test]
    fn encode_block_groups_rows_by_table_in_order() {
        let jsonl = NamedTempFile::new().unwrap();
        let mut encoded_sink = GeoJsonlSink::new(jsonl.path()).unwrap();
        let mut plain_sink = RowsOnly(Vec::new());
        assert!(plain_sink.batch_encoder().is_none());
        let encoders: EncoderMap = HashMap::from([
            ("a".to_string(), encoded_sink.batch_encoder()),
            ("b".to_string(), plain_sink.batch_encoder()),
        ]);

        let rows = [("a", 0), ("b", 1), ("b", 2), ("a", 3), ("b", 4)]
            .map(|(table, index)| (table.to_string(), row(index)))
            .to_vec();
        let batches = encode_block(rows, &encoders).unwrap();
        assert_eq!(batches.len(), 2);
        for (table, batch) in batches {
            match table.as_str() {
                "a" => {
                    assert!(matches!(batch, TableBatch::Encoded(_)));
                    assert_eq!(write_table_batch(&mut encoded_sink, batch).unwrap(), 2);
                }
                _ => {
                    assert!(matches!(batch, TableBatch::Rows(_)));
                    assert_eq!(write_table_batch(&mut plain_sink, batch).unwrap(), 3);
                }
            }
        }
        encoded_sink.finish().unwrap();
        assert_eq!(plain_sink.0, [1, 2, 4]);
        let written = std::fs::read_to_string(jsonl.path()).unwrap();
        let values: Vec<i64> = written
            .lines()
            .map(|line| {
                serde_json::from_str::<Value>(line).unwrap()["properties"]["value"]
                    .as_i64()
                    .unwrap()
            })
            .collect();
        assert_eq!(values, [0, 3]);
    }
}
