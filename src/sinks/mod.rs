use anyhow::{anyhow, Context, Result};
use clap::{builder::PossibleValue, ValueEnum};
use geo_types::Geometry;
use serde::ser::{Serialize, SerializeMap, Serializer};
use serde_json::{Map, Value};
use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

pub mod csv_wkt;
pub mod geojson;
pub mod geojsonl;
pub mod geoparquet;
pub mod maproulette;
pub mod pmtiles;

pub use self::csv_wkt::CsvWktSink;
pub use self::geojson::GeoJsonSink;
pub use self::geojsonl::GeoJsonlSink;
pub use self::geoparquet::{
    parse_row_group_rows, GeoParquetSink, GeoParquetVersion, ParquetCompression,
    DEFAULT_ROW_GROUP_ROWS,
};
pub use self::maproulette::MapRouletteSink;
pub use self::pmtiles::{PmtilesOptions, PmtilesSink};

#[derive(Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Debug)]
#[allow(clippy::enum_variant_names)]
pub enum OutputFormat {
    GeoJson,
    GeoJsonl,
    GeoParquet,
    Csv,
    MapRoulette,
    Pmtiles,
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
    SinkFormatMetadata {
        format: OutputFormat::Pmtiles,
        canonical_name: "pmtiles",
        aliases: &["mvt"],
        extensions: &["pmtiles"],
        default_extension: "pmtiles",
    },
];

static OUTPUT_FORMAT_VARIANTS: [OutputFormat; 6] = [
    OutputFormat::GeoJson,
    OutputFormat::GeoJsonl,
    OutputFormat::GeoParquet,
    OutputFormat::Csv,
    OutputFormat::MapRoulette,
    OutputFormat::Pmtiles,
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

/// The name of the table a row belongs to. Shared by the rows of a block,
/// so that naming the table of a row allocates nothing.
pub type TableName = Arc<str>;

#[derive(Clone, Debug)]
pub struct FeatureRow {
    pub geometry: Geometry<f64>,
    /// One value for each column of the row's table, in the order of the
    /// table's columns (`CompiledTable::columns`, which is the order of the
    /// [`ColumnSpec`]s or names its sink was created with); `None` where
    /// the element has no value. The names are the sink's: a row carries
    /// none.
    pub columns: Vec<Option<ColumnValue>>,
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
    rows: Vec<(TableName, FeatureRow)>,
    encoders: &EncoderMap,
) -> Result<Vec<(String, TableBatch)>> {
    let mut groups: Vec<(TableName, Vec<FeatureRow>)> = Vec::new();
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
            let table = String::from(&*table);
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

/// The column names of a table, for the sinks that write a row's columns as
/// the `properties` of a GeoJSON feature. Made once per sink.
#[derive(Debug, Default)]
pub struct PropertyNames {
    /// In row order: `names[i]` is the name of `FeatureRow::columns[i]`.
    names: Vec<String>,
    /// Indices into `names`, sorted by name: the order of the keys of a JSON
    /// object as `serde_json` writes one. Names are distinct (the
    /// configuration rejects duplicates).
    sorted: Vec<usize>,
}

impl PropertyNames {
    pub fn new(names: Vec<String>) -> Self {
        let mut sorted: Vec<usize> = (0..names.len()).collect();
        sorted.sort_by(|&a, &b| names[a].cmp(&names[b]));
        Self { names, sorted }
    }
}

impl Serialize for ColumnValue {
    /// As the JSON value of the same content: a float that is not finite is
    /// `null`.
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        match self {
            ColumnValue::String(value) => serializer.serialize_str(value),
            ColumnValue::Integer(value) => serializer.serialize_i64(*value),
            ColumnValue::Float(value) if value.is_finite() => serializer.serialize_f64(*value),
            ColumnValue::Float(_) => serializer.serialize_unit(),
            ColumnValue::Json(value) => value.serialize(serializer),
        }
    }
}

/// The `properties` of a GeoJSON feature: the extras and the typed columns
/// that have a value, as one object with its keys in order. Extras win over
/// a column of the same name. Written from the row as it is: no map of the
/// merged properties is built.
struct Properties<'a> {
    names: &'a PropertyNames,
    row: &'a FeatureRow,
}

impl Serialize for Properties<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        // Both sides are sorted by key: a merge keeps the object sorted.
        let mut extras = self.row.extras.iter().peekable();
        for &index in &self.names.sorted {
            let Some(Some(value)) = self.row.columns.get(index) else {
                continue;
            };
            let name = self.names.names[index].as_str();
            while let Some((key, extra)) = extras.next_if(|(key, _)| key.as_str() < name) {
                map.serialize_entry(key, extra)?;
            }
            if extras.peek().is_some_and(|(key, _)| key.as_str() == name) {
                continue;
            }
            map.serialize_entry(name, value)?;
        }
        for (key, extra) in extras {
            map.serialize_entry(key, extra)?;
        }
        map.end()
    }
}

/// A GeoJSON `Feature` of one row: what `geojson::Feature` writes for the
/// row's geometry and properties, and nothing else.
pub(crate) struct RowFeature<'a> {
    geometry: ::geojson::Geometry,
    properties: Properties<'a>,
}

impl<'a> RowFeature<'a> {
    pub(crate) fn new(names: &'a PropertyNames, row: &'a FeatureRow) -> Self {
        Self {
            geometry: ::geojson::Geometry::from(&row.geometry),
            properties: Properties { names, row },
        }
    }
}

impl Serialize for RowFeature<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("type", "Feature")?;
        map.serialize_entry("geometry", &self.geometry)?;
        map.serialize_entry("properties", &self.properties)?;
        map.end()
    }
}

/// Serialize one row as a GeoJSON `Feature` object (no trailing newline).
pub(crate) fn write_geojson_feature(
    out: &mut Vec<u8>,
    names: &PropertyNames,
    row: &FeatureRow,
) -> Result<()> {
    serde_json::to_writer(out, &RowFeature::new(names, row))?;
    Ok(())
}

/// For tests: the values of a row given by name, in the order of `names`
/// (the order of the columns its sink was created with).
#[cfg(test)]
pub(crate) fn positional<S: AsRef<str>>(
    names: &[S],
    mut named: HashMap<String, ColumnValue>,
) -> Vec<Option<ColumnValue>> {
    let values = names
        .iter()
        .map(|name| named.remove(name.as_ref()))
        .collect();
    assert!(named.is_empty(), "values of unknown columns: {named:?}");
    values
}

/// For tests: owned column names.
#[cfg(test)]
pub(crate) fn owned_names(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| name.to_string()).collect()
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
            columns: positional(NAMES, columns),
            extras,
        }
    }

    /// The columns of [`row`], in row order.
    const NAMES: &[&str] = &["name", "value"];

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
        assert_batches_match_rows(|path| {
            Box::new(GeoJsonlSink::new(path, owned_names(NAMES)).unwrap())
        });
        assert_batches_match_rows(|path| {
            Box::new(GeoJsonSink::new(path, owned_names(NAMES)).unwrap())
        });
        assert_batches_match_rows(|path| {
            Box::new(MapRouletteSink::new(path, owned_names(NAMES)).unwrap())
        });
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

    /// What the sinks wrote before rows were positional: the columns merged
    /// into the extras as a JSON map (extras win), inside a
    /// `geojson::Feature`.
    fn feature_by_map(names: &[&str], row: &FeatureRow) -> Vec<u8> {
        let mut properties = row.extras.clone();
        for (name, value) in names.iter().zip(&row.columns) {
            let Some(value) = value else { continue };
            if properties.contains_key(*name) {
                continue;
            }
            let value = match value.clone() {
                ColumnValue::String(value) => Value::String(value),
                ColumnValue::Integer(value) => Value::from(value),
                ColumnValue::Float(value) => Value::from(value),
                ColumnValue::Json(value) => value,
            };
            properties.insert(name.to_string(), value);
        }
        let feature = ::geojson::Feature {
            bbox: None,
            geometry: Some(::geojson::Geometry::from(&row.geometry)),
            id: None,
            properties: Some(properties),
            foreign_members: None,
        };
        serde_json::to_vec(&::geojson::GeoJson::Feature(feature)).unwrap()
    }

    #[test]
    fn a_feature_written_from_the_row_is_the_feature_of_the_merged_map() {
        // Not in name order; `tags` and `a` are also extras in some rows.
        let names = [
            "tags", "zeta", "a", "name", "Name", "é", "n", "ratio", "json",
        ];
        let property_names = PropertyNames::new(owned_names(&names));
        let values = |seed: usize| -> Vec<Option<ColumnValue>> {
            let all = [
                ColumnValue::String("from column".to_string()),
                ColumnValue::String(format!("z\"{seed}\"\n\u{1}")),
                ColumnValue::Integer(-(seed as i64)),
                ColumnValue::String("é, ü".to_string()),
                ColumnValue::Integer(i64::MIN),
                ColumnValue::Float(seed as f64 / 7.0),
                ColumnValue::Float([f64::NAN, f64::INFINITY, -0.0, 1e300][seed % 4]),
                ColumnValue::Float(-1.5e-9),
                ColumnValue::Json(serde_json::json!({"b": [1, null, {"k": "v"}], "a": 2.5})),
            ];
            all.into_iter()
                .enumerate()
                // Every subset of the columns over the seeds.
                .map(|(index, value)| (seed >> index & 1 == 1).then_some(value))
                .collect()
        };
        for seed in 0..512 {
            let mut extras = Map::new();
            match seed % 5 {
                0 => {}
                1 => {
                    extras.insert("tags".to_string(), serde_json::json!({ "k": seed }));
                }
                2 => {
                    extras.insert("a".to_string(), Value::Null);
                    extras.insert("zz".to_string(), Value::from(seed));
                }
                3 => {
                    extras.insert("B".to_string(), Value::Bool(true));
                    extras.insert("m".to_string(), Value::from("between"));
                }
                _ => {
                    extras.insert("é".to_string(), Value::from(1.25));
                    extras.insert("0".to_string(), Value::from("first"));
                }
            }
            let row = FeatureRow {
                geometry: row(seed).geometry,
                columns: values(seed),
                extras,
            };
            let mut written = Vec::new();
            write_geojson_feature(&mut written, &property_names, &row).unwrap();
            let expected = feature_by_map(&names, &row);
            assert_eq!(
                String::from_utf8(written).unwrap(),
                String::from_utf8(expected).unwrap(),
                "seed {seed}"
            );
        }

        // A row with fewer values than names, or more, is written as far as
        // both go.
        let short = FeatureRow {
            geometry: row(0).geometry,
            columns: vec![None, Some(ColumnValue::Integer(1))],
            extras: Map::new(),
        };
        let mut written = Vec::new();
        write_geojson_feature(&mut written, &property_names, &short).unwrap();
        assert_eq!(written, feature_by_map(&names, &short));
        let mut written = Vec::new();
        write_geojson_feature(&mut written, &PropertyNames::default(), &short).unwrap();
        assert_eq!(written, feature_by_map(&[], &short));
    }

    struct RowsOnly(Vec<i64>);

    impl DataSink for RowsOnly {
        fn add_feature(&mut self, row: FeatureRow) -> Result<()> {
            if let Some(Some(ColumnValue::Integer(value))) = row.columns.get(1) {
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
        let mut encoded_sink = GeoJsonlSink::new(jsonl.path(), owned_names(NAMES)).unwrap();
        let mut plain_sink = RowsOnly(Vec::new());
        assert!(plain_sink.batch_encoder().is_none());
        let encoders: EncoderMap = HashMap::from([
            ("a".to_string(), encoded_sink.batch_encoder()),
            ("b".to_string(), plain_sink.batch_encoder()),
        ]);

        let rows = [("a", 0), ("b", 1), ("b", 2), ("a", 3), ("b", 4)]
            .map(|(table, index)| (TableName::from(table), row(index)))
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
