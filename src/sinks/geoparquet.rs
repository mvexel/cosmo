use super::{
    BatchEncoder, ColumnSpec, ColumnType, ColumnValue, DataSink, EncodedBatch, EncodedPayload,
    FeatureRow,
};
use anyhow::{anyhow, Context, Result};
use arrow_array::builder::{BinaryBuilder, StringBuilder};
use arrow_array::{Array, Float64Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use arrow_select::concat::concat_batches;
use geozero::wkb::{WkbDialect, WkbWriter};
use geozero::{CoordDimensions, GeozeroGeometry};
use parquet::arrow::{arrow_writer::ArrowWriterOptions, ArrowSchemaConverter, ArrowWriter};
use parquet::basic::{Compression, LogicalType, Repetition, Type as PhysicalType, ZstdLevel};
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;
use parquet::schema::types::{SchemaDescriptor, Type};
use std::collections::{BTreeSet, VecDeque};
use std::fs::File;
use std::path::Path;
use std::sync::Arc;

/// PROJJSON for EPSG:4326 (WGS 84). Static constant extracted from libproj.
/// This is a well-known, stable definition — embedding it removes the runtime
/// dependency on libproj (the `proj` crate) which was only used for this string.
const EPSG_4326_PROJJSON: &str = r#"{"$schema":"https://proj.org/schemas/v0.7/projjson.schema.json","type":"GeographicCRS","name":"WGS 84","datum_ensemble":{"name":"World Geodetic System 1984 ensemble","members":[{"name":"World Geodetic System 1984 (Transit)","id":{"authority":"EPSG","code":1166}},{"name":"World Geodetic System 1984 (G730)","id":{"authority":"EPSG","code":1152}},{"name":"World Geodetic System 1984 (G873)","id":{"authority":"EPSG","code":1153}},{"name":"World Geodetic System 1984 (G1150)","id":{"authority":"EPSG","code":1154}},{"name":"World Geodetic System 1984 (G1674)","id":{"authority":"EPSG","code":1155}},{"name":"World Geodetic System 1984 (G1762)","id":{"authority":"EPSG","code":1156}},{"name":"World Geodetic System 1984 (G2139)","id":{"authority":"EPSG","code":1309}},{"name":"World Geodetic System 1984 (G2296)","id":{"authority":"EPSG","code":1383}}],"ellipsoid":{"name":"WGS 84","semi_major_axis":6378137,"inverse_flattening":298.257223563},"accuracy":"2.0","id":{"authority":"EPSG","code":6326}},"coordinate_system":{"subtype":"ellipsoidal","axis":[{"name":"Geodetic latitude","abbreviation":"Lat","direction":"north","unit":"degree"},{"name":"Geodetic longitude","abbreviation":"Lon","direction":"east","unit":"degree"}]},"scope":"Horizontal component of 3D system.","area":"World.","bbox":{"south_latitude":-90,"west_longitude":-180,"north_latitude":90,"east_longitude":180},"id":{"authority":"EPSG","code":4326}}"#;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, clap::ValueEnum)]
pub enum GeoParquetVersion {
    #[value(name = "1.1.0")]
    V1_1,
    #[default]
    #[value(name = "2.0.0")]
    V2_0,
}

impl GeoParquetVersion {
    fn as_str(self) -> &'static str {
        match self {
            Self::V1_1 => "1.1.0",
            Self::V2_0 => "2.0.0",
        }
    }
}

/// Page compression for GeoParquet output (`--parquet-compression`).
/// The default is Zstandard level 1: on a United States buildings extract it
/// made the file 36% smaller than uncompressed at no cost in wall time
/// (level 3 cost 20 to 30% more time for another 4%).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParquetCompression {
    None,
    Snappy,
    /// Zstandard at the given level (1-22).
    Zstd(i32),
}

impl Default for ParquetCompression {
    fn default() -> Self {
        Self::Zstd(1)
    }
}

impl ParquetCompression {
    /// Level used for a bare `zstd`.
    pub const DEFAULT_ZSTD_LEVEL: i32 = 3;

    fn codec(self) -> Result<Compression> {
        Ok(match self {
            Self::None => Compression::UNCOMPRESSED,
            Self::Snappy => Compression::SNAPPY,
            Self::Zstd(level) => Compression::ZSTD(ZstdLevel::try_new(level)?),
        })
    }
}

/// Canonical spelling, as reported in the `completed` record: `none`,
/// `snappy`, or `zstd:<level>`.
impl std::fmt::Display for ParquetCompression {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::None => f.write_str("none"),
            Self::Snappy => f.write_str("snappy"),
            Self::Zstd(level) => write!(f, "zstd:{level}"),
        }
    }
}

impl std::str::FromStr for ParquetCompression {
    type Err = String;

    fn from_str(value: &str) -> std::result::Result<Self, Self::Err> {
        const EXPECTED: &str = "expected none, snappy, zstd or zstd:<level 1-22>";
        match value.to_ascii_lowercase().as_str() {
            "none" => Ok(Self::None),
            "snappy" => Ok(Self::Snappy),
            "zstd" => Ok(Self::Zstd(Self::DEFAULT_ZSTD_LEVEL)),
            other => {
                let level = other
                    .strip_prefix("zstd:")
                    .and_then(|level| level.parse::<i32>().ok())
                    .filter(|level| ZstdLevel::try_new(*level).is_ok() && *level >= 1)
                    .ok_or_else(|| format!("invalid compression '{value}': {EXPECTED}"))?;
                Ok(Self::Zstd(level))
            }
        }
    }
}

pub struct GeoParquetSink {
    writer: Option<ArrowWriter<File>>,
    encoder: Arc<GeoParquetEncoder>,
    /// Rows from `add_feature`, encoded `batch_size` at a time.
    rows_buf: Vec<FeatureRow>,
    /// Encoded batches not yet handed to the Parquet writer.
    pending: VecDeque<RecordBatch>,
    pending_rows: usize,
    /// Leading entries of `pending` that are already merged runs.
    compacted: usize,
    /// Every `ArrowWriter::write` call gets exactly this many rows (the last
    /// one the remainder), whatever the size of the incoming batches, so the
    /// page layout of the file depends only on the row order.
    batch_size: usize,
    version: GeoParquetVersion,
    /// Bit `i` set: `GEOMETRY_TYPE_NAMES[i]` occurs in the output.
    geometry_types: u8,
}

/// Pending batches merged at a time; see `compact_pending`.
const COMPACT_PIECES: usize = 64;

/// WKB geometry type names as they appear in the `geo` metadata.
const GEOMETRY_TYPE_NAMES: [&str; 7] = [
    "Point",
    "LineString",
    "Polygon",
    "MultiPoint",
    "MultiLineString",
    "MultiPolygon",
    "GeometryCollection",
];

/// Bit in the geometry type mask. The names describe the WKB representation,
/// including geo-types' convenience types that geozero converts to
/// linestrings or polygons.
fn geometry_type_bit(geometry: &geo_types::Geometry<f64>) -> u8 {
    use geo_types::Geometry;
    let index = match geometry {
        Geometry::Point(_) => 0,
        Geometry::Line(_) | Geometry::LineString(_) => 1,
        Geometry::Polygon(_) | Geometry::Rect(_) | Geometry::Triangle(_) => 2,
        Geometry::MultiPoint(_) => 3,
        Geometry::MultiLineString(_) => 4,
        Geometry::MultiPolygon(_) => 5,
        Geometry::GeometryCollection(_) => 6,
    };
    1 << index
}

/// Builds Arrow record batches from rows. Stateless, so worker threads share
/// one per sink.
struct GeoParquetEncoder {
    schema: Arc<Schema>,
    columns: Vec<ColumnSpec>,
    include_properties: bool,
}

/// What a worker hands to the sink: one block's rows as a record batch.
struct ArrowPayload {
    batch: RecordBatch,
    geometry_types: u8,
}

enum ColumnBuilder {
    String(StringBuilder),
    Integer(Vec<Option<i64>>),
    Float(Vec<Option<f64>>),
}

impl GeoParquetEncoder {
    fn encode_rows(&self, rows: &[FeatureRow]) -> Result<ArrowPayload> {
        let count = rows.len();
        let mut geometry_types = 0u8;

        // WKB is written straight into the array's value buffer. Same bytes
        // as `ToWkb::to_wkb(CoordDimensions::xy())`, without a Vec per row.
        let mut geometry = BinaryBuilder::with_capacity(count, count * 128);
        for row in rows {
            let mut wkb = WkbWriter::with_opts(
                &mut geometry,
                WkbDialect::Wkb,
                CoordDimensions::xy(),
                None,
                Vec::new(),
            );
            row.geometry
                .process_geom(&mut wkb)
                .context("Failed to convert geometry to WKB")?;
            geometry.append_value(b"");
            geometry_types |= geometry_type_bit(&row.geometry);
        }

        let mut arrays: Vec<Arc<dyn Array>> = Vec::with_capacity(self.columns.len() + 2);
        arrays.push(Arc::new(geometry.finish()));

        let mut builders: Vec<ColumnBuilder> = self
            .columns
            .iter()
            .map(|col| match col.col_type {
                ColumnType::String | ColumnType::Json => {
                    ColumnBuilder::String(StringBuilder::with_capacity(count, count * 16))
                }
                ColumnType::Integer => ColumnBuilder::Integer(Vec::with_capacity(count)),
                ColumnType::Float => ColumnBuilder::Float(Vec::with_capacity(count)),
            })
            .collect();
        for row in rows {
            for (col, builder) in self.columns.iter().zip(&mut builders) {
                let value = row.columns.get(&col.name);
                match builder {
                    ColumnBuilder::String(values) => values.append_option(value_as_string(value)),
                    ColumnBuilder::Integer(values) => values.push(value_as_i64(value)),
                    ColumnBuilder::Float(values) => values.push(value_as_f64(value)),
                }
            }
        }
        for builder in builders {
            arrays.push(match builder {
                ColumnBuilder::String(mut values) => Arc::new(values.finish()),
                ColumnBuilder::Integer(values) => Arc::new(Int64Array::from(values)),
                ColumnBuilder::Float(values) => Arc::new(Float64Array::from(values)),
            });
        }

        if self.include_properties {
            let mut properties = StringBuilder::with_capacity(count, count * 64);
            let mut json = Vec::new();
            for row in rows {
                json.clear();
                serde_json::to_writer(&mut json, &row.extras)?;
                properties.append_value(
                    std::str::from_utf8(&json).context("Properties JSON is not UTF-8")?,
                );
            }
            arrays.push(Arc::new(properties.finish()));
        }

        Ok(ArrowPayload {
            batch: RecordBatch::try_new(self.schema.clone(), arrays)?,
            geometry_types,
        })
    }
}

impl BatchEncoder for GeoParquetEncoder {
    fn encode(&self, rows: Vec<FeatureRow>) -> Result<EncodedBatch> {
        let payload = self.encode_rows(&rows)?;
        Ok(EncodedBatch {
            rows: rows.len(),
            bytes: payload.batch.get_array_memory_size(),
            payload: EncodedPayload::Other(Box::new(payload)),
        })
    }
}

impl GeoParquetSink {
    #[cfg(test)]
    pub fn new<P: AsRef<Path>>(path: P, columns: Vec<ColumnSpec>) -> Result<Self> {
        Self::new_with_properties(path, columns, false)
    }

    #[cfg(test)]
    pub fn new_with_properties<P: AsRef<Path>>(
        path: P,
        columns: Vec<ColumnSpec>,
        include_properties: bool,
    ) -> Result<Self> {
        Self::new_with_version(
            path,
            columns,
            include_properties,
            GeoParquetVersion::default(),
        )
    }

    #[cfg(test)]
    pub fn new_with_version<P: AsRef<Path>>(
        path: P,
        columns: Vec<ColumnSpec>,
        include_properties: bool,
        version: GeoParquetVersion,
    ) -> Result<Self> {
        Self::new_with_options(
            path,
            columns,
            include_properties,
            version,
            ParquetCompression::default(),
        )
    }

    pub fn new_with_options<P: AsRef<Path>>(
        path: P,
        columns: Vec<ColumnSpec>,
        include_properties: bool,
        version: GeoParquetVersion,
        compression: ParquetCompression,
    ) -> Result<Self> {
        // Validated before the output file is created.
        let codec = compression.codec()?;
        let mut names = BTreeSet::from(["geometry"]);
        if include_properties {
            names.insert("properties");
        }
        for column in &columns {
            // Deterministic for the configuration (and --all-tags): a config failure,
            // not an internal one. Duplicates are also rejected at compile time.
            if !names.insert(&column.name) {
                let message = format!(
                    "Duplicate or reserved GeoParquet column name: {}",
                    column.name
                );
                return Err(crate::failure::config(
                    crate::failure::Diagnostic::new(message.clone()).column(&column.name),
                    anyhow::anyhow!(message),
                ));
            }
        }

        let file = File::create(path.as_ref())
            .with_context(|| format!("Failed to create geoparquet file {:?}", path.as_ref()))?;

        let mut fields = vec![Field::new("geometry", DataType::Binary, false)];
        for col in &columns {
            let data_type = match col.col_type {
                ColumnType::String => DataType::Utf8,
                ColumnType::Integer => DataType::Int64,
                ColumnType::Float => DataType::Float64,
                ColumnType::Json => DataType::Utf8,
            };
            fields.push(Field::new(&col.name, data_type, true));
        }
        if include_properties {
            fields.push(Field::new("properties", DataType::Utf8, false));
        }

        let schema = Arc::new(Schema::new(fields));

        // GeoParquet 2 requires a native GEOMETRY annotation. Keep Arrow's
        // binary representation while supplying the physical Parquet schema.
        let converted = ArrowSchemaConverter::new().convert(&schema)?;
        let mut parquet_fields = converted.root_schema().get_fields().to_vec();
        if version == GeoParquetVersion::V2_0 {
            parquet_fields[0] = Arc::new(
                Type::primitive_type_builder("geometry", PhysicalType::BYTE_ARRAY)
                    .with_repetition(Repetition::REQUIRED)
                    .with_logical_type(Some(LogicalType::Geometry {
                        crs: Some(EPSG_4326_PROJJSON.to_owned()),
                    }))
                    .build()?,
            );
        }
        let parquet_schema = SchemaDescriptor::new(Arc::new(
            Type::group_type_builder("schema")
                .with_fields(parquet_fields)
                .build()?,
        ));
        // `none` uses exactly the writer's default properties.
        let properties = match compression {
            ParquetCompression::None => WriterProperties::builder().build(),
            _ => WriterProperties::builder().set_compression(codec).build(),
        };
        let options = ArrowWriterOptions::new()
            .with_properties(properties)
            .with_parquet_schema(parquet_schema);
        let writer = ArrowWriter::try_new_with_options(file, schema.clone(), options)?;

        Ok(Self {
            writer: Some(writer),
            encoder: Arc::new(GeoParquetEncoder {
                schema,
                columns,
                include_properties,
            }),
            rows_buf: Vec::new(),
            pending: VecDeque::new(),
            pending_rows: 0,
            compacted: 0,
            batch_size: 10_000,
            version,
            geometry_types: 0,
        })
    }

    #[cfg(test)]
    pub(crate) fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size;
        self
    }

    /// Encode the rows buffered by `add_feature`.
    fn encode_buffered_rows(&mut self) -> Result<()> {
        if self.rows_buf.is_empty() {
            return Ok(());
        }
        let payload = self.encoder.encode_rows(&self.rows_buf)?;
        self.rows_buf.clear();
        self.enqueue(payload)
    }

    fn enqueue(&mut self, payload: ArrowPayload) -> Result<()> {
        self.geometry_types |= payload.geometry_types;
        self.pending_rows += payload.batch.num_rows();
        self.pending.push_back(payload.batch);
        if self.pending_rows >= self.batch_size {
            while self.pending_rows >= self.batch_size {
                self.write_rows(self.batch_size)?;
            }
            self.compacted = 0;
        } else {
            self.compact_pending()?;
        }
        Ok(())
    }

    /// A table that matches a few rows per block would otherwise hold
    /// thousands of tiny batches, each with its own minimum-size buffers,
    /// until 10,000 rows are pending. Merge them in runs: every row is copied
    /// at most twice more, and the rows and their order do not change.
    fn compact_pending(&mut self) -> Result<()> {
        if self.pending.len() - self.compacted >= COMPACT_PIECES {
            let tail: Vec<RecordBatch> = self.pending.drain(self.compacted..).collect();
            self.pending
                .push_back(concat_batches(&self.encoder.schema, &tail)?);
            self.compacted += 1;
        }
        if self.compacted >= COMPACT_PIECES {
            let all: Vec<RecordBatch> = self.pending.drain(..).collect();
            self.pending
                .push_back(concat_batches(&self.encoder.schema, &all)?);
            self.compacted = 1;
        }
        Ok(())
    }

    /// Hand the first `rows` pending rows to the Parquet writer in one call.
    fn write_rows(&mut self, rows: usize) -> Result<()> {
        let mut pieces: Vec<RecordBatch> = Vec::new();
        let mut needed = rows;
        while needed > 0 {
            let Some(batch) = self.pending.pop_front() else {
                break;
            };
            if batch.num_rows() <= needed {
                needed -= batch.num_rows();
                pieces.push(batch);
            } else {
                pieces.push(batch.slice(0, needed));
                self.pending
                    .push_front(batch.slice(needed, batch.num_rows() - needed));
                needed = 0;
            }
        }
        self.pending_rows -= rows - needed;

        let batch = match pieces.len() {
            0 => return Ok(()),
            1 => pieces.swap_remove(0),
            _ => concat_batches(&self.encoder.schema, &pieces)?,
        };
        if batch.num_rows() == 0 {
            return Ok(());
        }
        if let Some(writer) = self.writer.as_mut() {
            writer.write(&batch)?;
        }
        Ok(())
    }
}

impl DataSink for GeoParquetSink {
    fn add_feature(&mut self, row: FeatureRow) -> Result<()> {
        self.rows_buf.push(row);
        if self.rows_buf.len() >= self.batch_size {
            self.encode_buffered_rows()?;
        }
        Ok(())
    }

    fn batch_encoder(&self) -> Option<Arc<dyn BatchEncoder>> {
        Some(self.encoder.clone())
    }

    fn write_encoded(&mut self, batch: EncodedBatch) -> Result<()> {
        let EncodedPayload::Other(payload) = batch.payload else {
            return Err(anyhow!("Sink: expected an Arrow record batch"));
        };
        let payload = payload
            .downcast::<ArrowPayload>()
            .map_err(|_| anyhow!("Sink: expected an Arrow record batch"))?;
        // Keep rows in arrival order if both entry points are used.
        self.encode_buffered_rows()?;
        self.enqueue(*payload)
    }

    fn finish(&mut self) -> Result<()> {
        self.encode_buffered_rows()?;
        self.write_rows(self.pending_rows)?;
        if let Some(mut writer) = self.writer.take() {
            let crs: serde_json::Value = serde_json::from_str(EPSG_4326_PROJJSON)
                .context("Invalid embedded CRS definition")?;
            let geometry_types: BTreeSet<&'static str> = GEOMETRY_TYPE_NAMES
                .iter()
                .enumerate()
                .filter(|(index, _)| self.geometry_types & (1 << index) != 0)
                .map(|(_, name)| *name)
                .collect();
            let metadata = serde_json::json!({
                "version": self.version.as_str(),
                "primary_column": "geometry",
                "columns": {
                    "geometry": {
                        "encoding": "WKB",
                        "geometry_types": geometry_types,
                        "crs": crs
                    }
                }
            });
            writer.append_key_value_metadata(KeyValue::new("geo".to_owned(), metadata.to_string()));
            writer.close()?;
        }
        Ok(())
    }
}

fn value_as_string(value: Option<&ColumnValue>) -> Option<&str> {
    match value {
        Some(ColumnValue::String(s)) => Some(s),
        _ => None,
    }
}

fn value_as_i64(value: Option<&ColumnValue>) -> Option<i64> {
    match value {
        Some(ColumnValue::Integer(n)) => Some(*n),
        _ => None,
    }
}

fn value_as_f64(value: Option<&ColumnValue>) -> Option<f64> {
    match value {
        Some(ColumnValue::Float(n)) => Some(*n),
        Some(ColumnValue::Integer(n)) => Some(*n as f64),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::BinaryArray;
    use geo_types::{LineString, Point, Polygon};
    use serde_json::Map;
    use std::collections::HashMap;
    use tempfile::NamedTempFile;

    use parquet::file::reader::{FileReader, SerializedFileReader};
    use std::fs::File;

    fn parquet_column_names(path: &std::path::Path) -> Vec<String> {
        let file = File::open(path).unwrap();
        let reader = SerializedFileReader::new(file).unwrap();
        reader
            .metadata()
            .file_metadata()
            .schema_descr()
            .columns()
            .iter()
            .map(|column| column.name().to_string())
            .collect()
    }

    fn geo_metadata(reader: &SerializedFileReader<File>) -> serde_json::Value {
        let entries: Vec<_> = reader
            .metadata()
            .file_metadata()
            .key_value_metadata()
            .unwrap()
            .iter()
            .filter(|kv| kv.key == "geo")
            .collect();
        assert_eq!(entries.len(), 1);
        serde_json::from_str(entries[0].value.as_ref().unwrap()).unwrap()
    }

    #[test]
    fn geoparquet_schema_metadata_and_wkb_roundtrip() {
        for version in [GeoParquetVersion::V1_1, GeoParquetVersion::V2_0] {
            check_geoparquet_roundtrip(version);
        }
    }

    fn check_geoparquet_roundtrip(version: GeoParquetVersion) {
        use geo_types::{Geometry, GeometryCollection, MultiLineString, MultiPoint, MultiPolygon};
        use geozero::ToGeo;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        let polygon = Polygon::new(
            LineString::from(vec![
                (-112.0, 40.0),
                (-111.0, 40.0),
                (-111.0, 41.0),
                (-112.0, 40.0),
            ]),
            vec![],
        );
        let point = Point::new(-111.9, 40.7);
        let line = LineString::from(vec![(-112.0, 40.0), (-111.0, 41.0)]);
        let geometries: Vec<Geometry<f64>> = vec![
            point.into(),
            line.clone().into(),
            polygon.clone().into(),
            MultiPoint::new(vec![point]).into(),
            MultiLineString::new(vec![line]).into(),
            MultiPolygon::new(vec![polygon]).into(),
            Geometry::GeometryCollection(GeometryCollection::new_from(vec![point.into()])),
            point.into(),
        ];
        let file = NamedTempFile::with_suffix(".parquet").unwrap();
        let mut sink =
            GeoParquetSink::new_with_version(file.path(), vec![], false, version).unwrap();
        sink.batch_size = 2; // Metadata must survive multiple buffer flushes.
        for geometry in &geometries {
            sink.add_feature(FeatureRow {
                geometry: geometry.clone(),
                columns: HashMap::new(),
                extras: Map::new(),
            })
            .unwrap();
        }
        sink.finish().unwrap();
        let reader = SerializedFileReader::new(File::open(file.path()).unwrap()).unwrap();
        let meta = geo_metadata(&reader);
        assert_eq!(meta["version"], version.as_str());
        assert_eq!(meta["primary_column"], "geometry");
        assert_eq!(meta["columns"]["geometry"]["encoding"], "WKB");
        assert_eq!(
            meta["columns"]["geometry"]["geometry_types"],
            serde_json::json!([
                "GeometryCollection",
                "LineString",
                "MultiLineString",
                "MultiPoint",
                "MultiPolygon",
                "Point",
                "Polygon"
            ])
        );
        let schema = reader.metadata().file_metadata().schema_descr();
        assert_eq!(schema.root_schema().get_fields().len(), 1);
        let column = schema.column(0);
        assert_eq!(column.physical_type(), PhysicalType::BYTE_ARRAY);
        assert_eq!(column.max_rep_level(), 0);
        assert_eq!(column.max_def_level(), 0);
        if version == GeoParquetVersion::V2_0 {
            let Some(LogicalType::Geometry { crs: Some(crs) }) = column.logical_type_ref() else {
                panic!("missing GEOMETRY/CRS annotation")
            };
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(crs).unwrap(),
                meta["columns"]["geometry"]["crs"]
            );
        } else {
            assert_eq!(column.logical_type_ref(), None);
        }
        let batches = ParquetRecordBatchReaderBuilder::try_new(File::open(file.path()).unwrap())
            .unwrap()
            .build()
            .unwrap();
        let mut decoded = Vec::new();
        for batch in batches {
            let batch = batch.unwrap();
            let array = batch
                .column(0)
                .as_any()
                .downcast_ref::<BinaryArray>()
                .unwrap();
            for bytes in array.iter() {
                decoded.push(geozero::wkb::Wkb(bytes.unwrap()).to_geo().unwrap());
            }
        }
        assert_eq!(decoded, geometries);
    }

    #[test]
    fn rejects_reserved_and_duplicate_columns_before_creating_file() {
        for (names, properties) in [
            (vec!["geometry"], false),
            (vec!["properties"], true),
            (vec!["name", "name"], false),
        ] {
            let file = NamedTempFile::new().unwrap();
            std::fs::write(file.path(), b"existing data").unwrap();
            let columns = names
                .into_iter()
                .map(|name| ColumnSpec {
                    name: name.into(),
                    col_type: ColumnType::String,
                })
                .collect();
            assert!(GeoParquetSink::new_with_properties(file.path(), columns, properties).is_err());
            assert_eq!(std::fs::read(file.path()).unwrap(), b"existing data");
        }
    }

    // ============================================
    // Type coercion tests
    // ============================================

    #[test]
    fn value_as_string_accepts_only_string_values() {
        assert_eq!(
            value_as_string(Some(&ColumnValue::String("hello".to_string()))),
            Some("hello")
        );
        assert_eq!(value_as_string(Some(&ColumnValue::Integer(42))), None);
        assert_eq!(value_as_string(None), None);
    }

    #[test]
    fn value_as_i64_accepts_only_integer_values() {
        assert_eq!(value_as_i64(Some(&ColumnValue::Integer(42))), Some(42));
        assert_eq!(value_as_i64(Some(&ColumnValue::Float(3.9))), None);
        assert_eq!(
            value_as_i64(Some(&ColumnValue::String("123".to_string()))),
            None
        );
        assert_eq!(value_as_i64(None), None);
    }

    #[test]
    fn value_as_f64_accepts_float_and_integer_values() {
        assert_eq!(value_as_f64(Some(&ColumnValue::Float(3.1))), Some(3.1));
        assert_eq!(value_as_f64(Some(&ColumnValue::Integer(42))), Some(42.0));
        assert_eq!(
            value_as_f64(Some(&ColumnValue::String("3.1".to_string()))),
            None
        );
        assert_eq!(value_as_f64(None), None);
    }

    // ============================================
    // GeoParquetSink creation and basic operations
    // ============================================

    #[test]
    fn creates_parquet_file_with_schema() {
        let temp_file = NamedTempFile::with_suffix(".parquet").unwrap();
        let columns = vec![
            ColumnSpec {
                name: "name".to_string(),
                col_type: ColumnType::String,
            },
            ColumnSpec {
                name: "population".to_string(),
                col_type: ColumnType::Integer,
            },
        ];

        let sink = GeoParquetSink::new(temp_file.path(), columns);
        assert!(sink.is_ok());
    }

    #[test]
    fn omits_properties_column_by_default() {
        let temp_file = NamedTempFile::with_suffix(".parquet").unwrap();
        let mut sink = GeoParquetSink::new(temp_file.path(), Vec::new()).unwrap();

        let row = FeatureRow {
            geometry: geo_types::Geometry::Point(Point::new(0.0, 0.0)),
            columns: HashMap::new(),
            extras: Map::new(),
        };

        sink.add_feature(row).unwrap();
        sink.finish().unwrap();

        assert_eq!(parquet_column_names(temp_file.path()), vec!["geometry"]);
    }

    #[test]
    fn includes_properties_column_when_requested() {
        let temp_file = NamedTempFile::with_suffix(".parquet").unwrap();
        let mut sink =
            GeoParquetSink::new_with_properties(temp_file.path(), Vec::new(), true).unwrap();

        let mut extras = Map::new();
        extras.insert(
            "custom_field".to_string(),
            serde_json::Value::String("custom_value".to_string()),
        );
        let row = FeatureRow {
            geometry: geo_types::Geometry::Point(Point::new(0.0, 0.0)),
            columns: HashMap::new(),
            extras,
        };

        sink.add_feature(row).unwrap();
        sink.finish().unwrap();

        assert_eq!(
            parquet_column_names(temp_file.path()),
            vec!["geometry", "properties"]
        );
    }

    #[test]
    fn writes_point_feature() {
        let temp_file = NamedTempFile::with_suffix(".parquet").unwrap();
        let columns = vec![ColumnSpec {
            name: "name".to_string(),
            col_type: ColumnType::String,
        }];

        let mut sink = GeoParquetSink::new(temp_file.path(), columns).unwrap();

        let point = Point::new(-0.1, 51.5);
        let mut col_map = HashMap::new();
        col_map.insert(
            "name".to_string(),
            ColumnValue::String("London".to_string()),
        );

        let row = FeatureRow {
            geometry: geo_types::Geometry::Point(point),
            columns: col_map,
            extras: Map::new(),
        };

        assert!(sink.add_feature(row).is_ok());
        assert!(sink.finish().is_ok());

        // Verify file was created with content
        let metadata = std::fs::metadata(temp_file.path()).unwrap();
        assert!(metadata.len() > 0);
    }

    #[test]
    fn writes_linestring_feature() {
        let temp_file = NamedTempFile::with_suffix(".parquet").unwrap();
        let columns = vec![ColumnSpec {
            name: "highway".to_string(),
            col_type: ColumnType::String,
        }];

        let mut sink = GeoParquetSink::new(temp_file.path(), columns).unwrap();

        let line = LineString::from(vec![(0.0, 0.0), (1.0, 1.0), (2.0, 0.0)]);
        let mut col_map = HashMap::new();
        col_map.insert(
            "highway".to_string(),
            ColumnValue::String("primary".to_string()),
        );

        let row = FeatureRow {
            geometry: geo_types::Geometry::LineString(line),
            columns: col_map,
            extras: Map::new(),
        };

        assert!(sink.add_feature(row).is_ok());
        assert!(sink.finish().is_ok());
    }

    #[test]
    fn writes_polygon_feature() {
        let temp_file = NamedTempFile::with_suffix(".parquet").unwrap();
        let columns = vec![ColumnSpec {
            name: "building".to_string(),
            col_type: ColumnType::String,
        }];

        let mut sink = GeoParquetSink::new(temp_file.path(), columns).unwrap();

        let polygon = Polygon::new(
            LineString::from(vec![
                (0.0, 0.0),
                (1.0, 0.0),
                (1.0, 1.0),
                (0.0, 1.0),
                (0.0, 0.0),
            ]),
            vec![],
        );
        let mut col_map = HashMap::new();
        col_map.insert(
            "building".to_string(),
            ColumnValue::String("yes".to_string()),
        );

        let row = FeatureRow {
            geometry: geo_types::Geometry::Polygon(polygon),
            columns: col_map,
            extras: Map::new(),
        };

        assert!(sink.add_feature(row).is_ok());
        assert!(sink.finish().is_ok());
    }

    #[test]
    fn handles_multiple_column_types() {
        let temp_file = NamedTempFile::with_suffix(".parquet").unwrap();
        let columns = vec![
            ColumnSpec {
                name: "name".to_string(),
                col_type: ColumnType::String,
            },
            ColumnSpec {
                name: "population".to_string(),
                col_type: ColumnType::Integer,
            },
            ColumnSpec {
                name: "area".to_string(),
                col_type: ColumnType::Float,
            },
        ];

        let mut sink = GeoParquetSink::new(temp_file.path(), columns).unwrap();

        let point = Point::new(0.0, 0.0);
        let mut col_map = HashMap::new();
        col_map.insert("name".to_string(), ColumnValue::String("Test".to_string()));
        col_map.insert("population".to_string(), ColumnValue::Integer(1000));
        col_map.insert("area".to_string(), ColumnValue::Float(123.4));

        let row = FeatureRow {
            geometry: geo_types::Geometry::Point(point),
            columns: col_map,
            extras: Map::new(),
        };

        assert!(sink.add_feature(row).is_ok());
        assert!(sink.finish().is_ok());
    }

    #[test]
    fn handles_missing_column_values() {
        let temp_file = NamedTempFile::with_suffix(".parquet").unwrap();
        let columns = vec![
            ColumnSpec {
                name: "name".to_string(),
                col_type: ColumnType::String,
            },
            ColumnSpec {
                name: "population".to_string(),
                col_type: ColumnType::Integer,
            },
        ];

        let mut sink = GeoParquetSink::new(temp_file.path(), columns).unwrap();

        let point = Point::new(0.0, 0.0);
        // Only provide "name", not "population"
        let mut col_map = HashMap::new();
        col_map.insert("name".to_string(), ColumnValue::String("Test".to_string()));

        let row = FeatureRow {
            geometry: geo_types::Geometry::Point(point),
            columns: col_map,
            extras: Map::new(),
        };

        assert!(sink.add_feature(row).is_ok());
        assert!(sink.finish().is_ok());
    }

    #[test]
    fn writes_extras_as_json_properties() {
        let temp_file = NamedTempFile::with_suffix(".parquet").unwrap();
        let columns = vec![];

        let mut sink = GeoParquetSink::new(temp_file.path(), columns).unwrap();

        let point = Point::new(0.0, 0.0);
        let mut extras = Map::new();
        extras.insert(
            "custom_field".to_string(),
            serde_json::Value::String("custom_value".to_string()),
        );

        let row = FeatureRow {
            geometry: geo_types::Geometry::Point(point),
            columns: HashMap::new(),
            extras,
        };

        assert!(sink.add_feature(row).is_ok());
        assert!(sink.finish().is_ok());
    }

    #[test]
    fn handles_empty_file() {
        let temp_file = NamedTempFile::with_suffix(".parquet").unwrap();
        let columns = vec![ColumnSpec {
            name: "name".to_string(),
            col_type: ColumnType::String,
        }];

        let mut sink = GeoParquetSink::new(temp_file.path(), columns).unwrap();
        // Don't add any features
        assert!(sink.finish().is_ok());
        let reader = SerializedFileReader::new(File::open(temp_file.path()).unwrap()).unwrap();
        assert_eq!(reader.metadata().file_metadata().num_rows(), 0);
        let metadata = geo_metadata(&reader);
        assert_eq!(metadata["version"], "2.0.0");
        assert_eq!(
            metadata["columns"]["geometry"]["geometry_types"],
            serde_json::json!([])
        );
    }
}
