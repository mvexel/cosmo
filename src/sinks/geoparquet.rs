use super::{
    BatchEncoder, Cardinality, ColumnSpec, ColumnType, ColumnValue, DataSink, EncodedBatch,
    EncodedPayload, FeatureRow,
};
use anyhow::{anyhow, Context, Result};
use arrow_array::builder::{BinaryBuilder, StringBuilder};
use arrow_array::{Array, Float64Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use arrow_select::concat::concat_batches;
use crossbeam_channel::{unbounded, Sender};
use geozero::wkb::{WkbDialect, WkbWriter};
use geozero::{CoordDimensions, GeozeroGeometry};
use parquet::arrow::arrow_writer::{
    compute_leaves, ArrowColumnChunk, ArrowColumnWriter, ArrowRowGroupWriterFactory,
    ArrowWriterOptions,
};
use parquet::arrow::{ArrowSchemaConverter, ArrowWriter};
use parquet::basic::{
    Compression, Encoding, LogicalType, Repetition, Type as PhysicalType, ZstdLevel,
};
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::types::{ColumnPath, SchemaDescriptor, Type};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs::File;
use std::path::Path;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError};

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

/// Rows per row group unless `--parquet-row-group-rows` says otherwise.
/// Cosmo's own choice, not the Parquet writer's default (1,048,576): a reader
/// holds a row group at a time and scans row groups in parallel, the writer
/// holds fewer encoded pages, and it is about what DuckDB and GDAL write.
pub const DEFAULT_ROW_GROUP_ROWS: usize = 128 * 1024;

/// Smallest `--parquet-row-group-rows`. Every row group costs a thread
/// start, a set of column writers and footer metadata for each column; below
/// about a thousand rows that is most of the work and of the file.
pub const MIN_ROW_GROUP_ROWS: usize = 1_000;

/// Parser of `--parquet-row-group-rows`.
pub fn parse_row_group_rows(value: &str) -> std::result::Result<usize, String> {
    value
        .parse::<usize>()
        .ok()
        .filter(|rows| *rows >= MIN_ROW_GROUP_ROWS)
        .ok_or_else(|| {
            format!(
                "invalid row group size '{value}': expected a whole number of rows, at least {MIN_ROW_GROUP_ROWS}"
            )
        })
}

pub struct GeoParquetSink {
    writer: Option<RowGroupPipeline>,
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

/// Name of the geometry column.
const GEOMETRY_COLUMN: &str = "geometry";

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
        let mut json = Vec::new();
        for row in rows {
            // A row's values are in the order of the sink's columns.
            for (index, (col, builder)) in self.columns.iter().zip(&mut builders).enumerate() {
                let value = row.columns.get(index).and_then(Option::as_ref);
                match builder {
                    // A JSON value (`tags`, `meta`, `refs`, a JSON `const:`)
                    // is written as its compact text: what GeoJSON embeds.
                    ColumnBuilder::String(values) => match value {
                        Some(ColumnValue::Json(value)) => {
                            json.clear();
                            serde_json::to_writer(&mut json, value).with_context(|| {
                                format!("Failed to serialize JSON column {}", col.name)
                            })?;
                            values.append_value(std::str::from_utf8(&json).with_context(|| {
                                format!("JSON of column {} is not UTF-8", col.name)
                            })?);
                        }
                        value => values.append_option(value_as_string(value)),
                    },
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

/// Arrow schema and Parquet schema of an output file.
fn output_schema(
    columns: &[ColumnSpec],
    include_properties: bool,
    version: GeoParquetVersion,
) -> Result<(Arc<Schema>, SchemaDescriptor)> {
    let mut fields = vec![Field::new(GEOMETRY_COLUMN, DataType::Binary, false)];
    for col in columns {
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
            Type::primitive_type_builder(GEOMETRY_COLUMN, PhysicalType::BYTE_ARRAY)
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
    Ok((schema, parquet_schema))
}

/// Parquet writer properties of an output file with at most `row_group_rows`
/// rows per row group: the page compression and the encoding of each column.
///
/// The Parquet writer starts every column chunk with a dictionary and gives
/// it up for plain values once the dictionary page reaches 1 MiB. That suits
/// a column whose values repeat (a `highway` or `building` tag: a few dozen
/// values and one or two bits per row) and it is harmless where they repeat
/// less (names, timestamps, tag objects: the chunk falls back). For a column
/// that is different in every row it only costs: every value is hashed into
/// a dictionary that saves nothing, and a chunk that ends before the limit
/// (131,072 eight-byte IDs are exactly 1 MiB) is stored as that dictionary
/// plus an index per row, about a quarter larger than the values alone and
/// worse for the page compression. So the columns known to be distinct are
/// written plain: the geometry, and the columns of [`Cardinality::Distinct`].
///
/// The choice follows from the configuration, never from the data, so it is
/// the same for every row group and does not depend on `--jobs`. Plain
/// values in version 1 data pages are what every Parquet reader reads;
/// `DELTA_BINARY_PACKED` would make an ID column smaller still (by under 1%
/// of a file with geometry), which is not worth a file that some readers
/// reject.
fn writer_properties(
    columns: &[ColumnSpec],
    compression: ParquetCompression,
    row_group_rows: usize,
) -> Result<WriterProperties> {
    // The builder panics on a row group size of zero.
    if row_group_rows == 0 {
        return Err(anyhow!("Parquet: a row group holds at least one row"));
    }
    let mut properties = match compression {
        ParquetCompression::None => WriterProperties::builder(),
        _ => WriterProperties::builder().set_compression(compression.codec()?),
    }
    .set_max_row_group_size(row_group_rows);
    let distinct = columns
        .iter()
        .filter(|col| col.cardinality == Cardinality::Distinct)
        .map(|col| col.name.as_str());
    for name in std::iter::once(GEOMETRY_COLUMN).chain(distinct) {
        // A path of one part, whatever characters the name has.
        let path = ColumnPath::new(vec![name.to_owned()]);
        properties = properties
            .set_column_dictionary_enabled(path.clone(), false)
            .set_column_encoding(path, Encoding::PLAIN);
    }
    Ok(properties.build())
}

/// Arrow schema and Parquet writer options of an output file with at most
/// `row_group_rows` rows per row group.
fn writer_options(
    columns: &[ColumnSpec],
    include_properties: bool,
    version: GeoParquetVersion,
    compression: ParquetCompression,
    row_group_rows: usize,
) -> Result<(Arc<Schema>, ArrowWriterOptions)> {
    let (schema, parquet_schema) = output_schema(columns, include_properties, version)?;
    let options = ArrowWriterOptions::new()
        .with_properties(writer_properties(columns, compression, row_group_rows)?)
        .with_parquet_schema(parquet_schema);
    Ok((schema, options))
}

/// Most row groups of one file that are encoded at the same time.
const MAX_ROW_GROUP_ENCODERS: usize = 4;

/// Record batches that may wait for a row-group encoder, in bytes of Arrow
/// data, per encoder thread of a file. The limit is shared by all GeoParquet
/// files of the process.
const BACKLOG_BYTES_PER_ENCODER: usize = 64 << 20;

/// Row groups of one file are encoded side by side only while the Arrow data
/// handed to the unfinished ones is below this many times the backlog limit:
/// each holds its encoded pages until it is appended to the file, so groups
/// of large rows are encoded one after the other, as a single writer would.
const IN_FLIGHT_BACKLOGS: usize = 4;

/// Row-group encoder threads per file for a run on `threads` worker threads.
/// Encoding and compressing a row group is serial (a page depends on the
/// pages before it), and one thread keeps up with about two workers.
fn row_group_encoders(threads: usize) -> usize {
    (threads / 2).clamp(1, MAX_ROW_GROUP_ENCODERS)
}

/// Bytes of record batches queued for, or being encoded by, row-group
/// encoders. The thread that feeds them waits while the budget is exceeded.
struct Backlog {
    held: Mutex<usize>,
    freed: Condvar,
    budget: usize,
}

impl Backlog {
    fn new(budget: usize) -> Arc<Self> {
        Arc::new(Self {
            held: Mutex::new(0),
            freed: Condvar::new(),
            budget,
        })
    }

    /// The backlog shared by the files of this process.
    fn shared() -> Arc<Self> {
        static SHARED: OnceLock<Arc<Backlog>> = OnceLock::new();
        Arc::clone(SHARED.get_or_init(|| {
            let encoders = row_group_encoders(rayon::current_num_threads());
            Backlog::new(encoders * BACKLOG_BYTES_PER_ENCODER)
        }))
    }

    /// Wait until `bytes` fit. A batch is never made to wait for an empty
    /// backlog, so one larger than the budget passes, and whatever is held
    /// is released by an encoder thread that needs nothing from the caller.
    fn acquire(self: &Arc<Self>, bytes: usize) -> Permit {
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        while *held > 0 && *held + bytes > self.budget {
            held = self
                .freed
                .wait(held)
                .unwrap_or_else(PoisonError::into_inner);
        }
        *held += bytes;
        Permit {
            backlog: Arc::clone(self),
            bytes,
        }
    }
}

/// A batch's share of the backlog, given back when it is dropped: after the
/// batch was encoded, or with the queue of an encoder that failed.
struct Permit {
    backlog: Arc<Backlog>,
    bytes: usize,
}

impl Drop for Permit {
    fn drop(&mut self) {
        let mut held = self
            .backlog
            .held
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *held = held.saturating_sub(self.bytes);
        drop(held);
        self.backlog.freed.notify_all();
    }
}

/// The output file and the encoded row groups that wait for their turn.
/// Locked by encoder threads while they append, and for the footer.
struct OutputFile {
    writer: SerializedFileWriter<File>,
    /// Index of the row group the file gets next.
    next: usize,
    /// Encoded row groups that wait for an earlier one.
    finished: BTreeMap<usize, Vec<ArrowColumnChunk>>,
}

/// What the thread that feeds the encoders needs to know. Never locked
/// during I/O, so that thread does not wait for the disk.
#[derive(Default)]
struct Progress {
    /// Arrow bytes handed to each row group that is not yet in the file.
    in_flight: BTreeMap<usize, usize>,
    /// What stopped an encoder thread or an append to the file, until it is
    /// reported.
    error: Option<anyhow::Error>,
    failed: bool,
    /// Most row groups that were in flight at the same time.
    #[cfg(test)]
    peak_in_flight: usize,
}

impl Progress {
    /// Keep the first error.
    fn fail(&mut self, error: anyhow::Error) {
        if !self.failed {
            self.failed = true;
            self.error = Some(error);
        }
    }

    /// The error of a failed file, once; a reminder after that.
    fn check(&mut self) -> Result<()> {
        if !self.failed {
            return Ok(());
        }
        Err(self
            .error
            .take()
            .unwrap_or_else(|| anyhow!("Parquet: the file failed earlier")))
    }
}

struct SharedFile {
    output: Mutex<OutputFile>,
    progress: Mutex<Progress>,
    /// A row group reached the file, or something failed.
    changed: Condvar,
}

impl SharedFile {
    fn progress(&self) -> MutexGuard<'_, Progress> {
        self.progress.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn wait<'a>(&self, progress: MutexGuard<'a, Progress>) -> MutexGuard<'a, Progress> {
        self.changed
            .wait(progress)
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Row group `index` is encoded: append it and the finished ones after
    /// it, if it is its turn. Runs on the encoder threads.
    fn complete(&self, index: usize, encoded: Result<Vec<ArrowColumnChunk>>) {
        let mut appended = Vec::new();
        let result = encoded.and_then(|chunks| {
            // Nothing is appended to a file that failed.
            if self.progress().failed {
                return Ok(());
            }
            let mut output = self.output.lock().unwrap_or_else(PoisonError::into_inner);
            output.finished.insert(index, chunks);
            while let Some(chunks) = {
                let next = output.next;
                output.finished.remove(&next)
            } {
                let mut row_group = output.writer.next_row_group()?;
                for chunk in chunks {
                    chunk.append_to_row_group(&mut row_group)?;
                }
                row_group.close()?;
                appended.push(output.next);
                output.next += 1;
            }
            Ok(())
        });
        let mut progress = self.progress();
        for index in appended {
            progress.in_flight.remove(&index);
        }
        if let Err(error) = result {
            progress.fail(error);
        }
        drop(progress);
        self.changed.notify_all();
    }

    fn fail(&self, error: anyhow::Error) {
        self.progress().fail(error);
        self.changed.notify_all();
    }
}

/// Reports a row group's encoder thread as failed if it ends without
/// reporting a result (a panic), so that nothing waits for it.
struct EncoderExit<'a> {
    shared: &'a SharedFile,
    index: usize,
    reported: bool,
}

impl Drop for EncoderExit<'_> {
    fn drop(&mut self) {
        if !self.reported {
            let error = anyhow!("Parquet row group encoder thread panicked");
            self.shared.complete(self.index, Err(error));
        }
    }
}

/// Writes record batches to a Parquet file like [`ArrowWriter`], byte for
/// byte, with the row groups encoded and compressed on threads of their own.
///
/// A row group's pages depend only on the batches written to it, in order:
/// every row group has its own column writers, which see exactly the calls
/// `ArrowWriter::write` would make for the same sequence of batches. So a
/// group can be encoded while the next ones are filled, and the finished
/// column chunks are appended to the file in row group order.
///
/// Memory: at most `encoders` row groups are not yet in the file, the
/// batches waiting to be encoded are bounded by the [`Backlog`], and the
/// encoded pages by [`IN_FLIGHT_BACKLOGS`] (beyond the one row group any
/// writer buffers).
///
/// None of these bounds depends on the row group size. A row group has an
/// encoder thread from its first row until it is in the file, so there are
/// never more than `encoders` such threads, however small the groups: a
/// file of small groups starts many threads, one after the other. A batch
/// that straddles row groups is sent in slices that share its buffers; each
/// slice is counted with the size of the whole batch, which errs on the side
/// of waiting (the buffers are freed with the last slice).
struct RowGroupPipeline {
    shared: Arc<SharedFile>,
    factory: ArrowRowGroupWriterFactory,
    schema: Arc<Schema>,
    row_group_rows: usize,
    encoders: usize,
    backlog: Arc<Backlog>,
    /// Feeds the encoder thread of the row group that is receiving rows.
    open: Option<Sender<(RecordBatch, Permit)>>,
    /// Rows in that row group.
    open_rows: usize,
    /// Row groups started so far.
    started: usize,
    /// Row group whose encoder thread fails, and whether it panics.
    #[cfg(test)]
    fail_row_group: Option<(usize, bool)>,
}

impl RowGroupPipeline {
    fn new(file: File, schema: Arc<Schema>, options: ArrowWriterOptions) -> Result<Self> {
        // `ArrowWriter` sets up the file (schema, embedded Arrow schema) and
        // is then taken apart into the pieces it is made of.
        let (file, factory) = ArrowWriter::try_new_with_options(file, schema.clone(), options)?
            .into_serialized_writer()?;
        let row_group_rows = file.properties().max_row_group_size();
        Ok(Self {
            shared: Arc::new(SharedFile {
                output: Mutex::new(OutputFile {
                    writer: file,
                    next: 0,
                    finished: BTreeMap::new(),
                }),
                progress: Mutex::default(),
                changed: Condvar::new(),
            }),
            factory,
            schema,
            row_group_rows,
            encoders: row_group_encoders(rayon::current_num_threads()),
            backlog: Backlog::shared(),
            open: None,
            open_rows: 0,
            started: 0,
            #[cfg(test)]
            fail_row_group: None,
        })
    }

    /// `ArrowWriter::write`: rows go to the open row group until it is full.
    fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        let mut offset = 0;
        while offset < batch.num_rows() {
            if self.open.is_none() {
                self.start_row_group()?;
            }
            let rows = (batch.num_rows() - offset).min(self.row_group_rows - self.open_rows);
            let part = if rows == batch.num_rows() {
                batch.clone()
            } else {
                batch.slice(offset, rows)
            };
            offset += rows;
            self.send(part)?;
        }
        Ok(())
    }

    fn start_row_group(&mut self) -> Result<()> {
        let index = self.started;
        let mut writers = self.factory.create_column_writers(index)?;
        let in_flight_limit = self.backlog.budget.saturating_mul(IN_FLIGHT_BACKLOGS);
        {
            // Every row group in flight has all its rows, so each of them
            // reaches the file without anything from this thread.
            let mut progress = self.shared.progress();
            while !progress.failed
                && (progress.in_flight.len() >= self.encoders
                    || progress.in_flight.values().sum::<usize>() > in_flight_limit)
            {
                progress = self.shared.wait(progress);
            }
            progress.check()?;
            progress.in_flight.insert(index, 0);
            #[cfg(test)]
            {
                progress.peak_in_flight = progress.peak_in_flight.max(progress.in_flight.len());
            }
        }

        let schema = self.schema.clone();
        let shared = Arc::clone(&self.shared);
        #[cfg(test)]
        let fail = self.fail_row_group.filter(|(failing, _)| *failing == index);
        let (batches, queue) = unbounded::<(RecordBatch, Permit)>();
        let spawned = std::thread::Builder::new()
            .name(format!("parquet-row-group-{index}"))
            .spawn(move || {
                let mut exit = EncoderExit {
                    shared: &shared,
                    index,
                    reported: false,
                };
                let encode = || -> Result<Vec<ArrowColumnChunk>> {
                    for (batch, permit) in queue {
                        #[cfg(test)]
                        match fail {
                            Some((_, true)) => panic!("injected row group panic"),
                            Some(_) => return Err(anyhow!("injected row group failure")),
                            None => {}
                        }
                        encode_batch(&schema, &mut writers, &batch)?;
                        drop(batch);
                        drop(permit);
                    }
                    writers
                        .into_iter()
                        .map(|writer| Ok(writer.close()?))
                        .collect()
                };
                // The queue is gone when `encode` returns: what was left in
                // it after an error gave its share of the backlog back.
                let encoded = encode();
                shared.complete(index, encoded);
                exit.reported = true;
            })
            .context("Failed to start a Parquet row group encoder thread");
        if let Err(error) = spawned {
            // Nothing will report this row group; do not wait for it.
            self.shared.fail(error);
            return self.shared.progress().check();
        }
        self.open = Some(batches);
        self.started += 1;
        self.open_rows = 0;
        Ok(())
    }

    /// Queue `batch` for the open row group, which has room for it.
    fn send(&mut self, batch: RecordBatch) -> Result<()> {
        let rows = batch.num_rows();
        let bytes = batch.get_array_memory_size();
        let permit = self.backlog.acquire(bytes);
        let sent = match &self.open {
            Some(batches) => batches.send((batch, permit)).is_ok(),
            None => false,
        };
        let mut progress = self.shared.progress();
        if !sent {
            // The encoder thread ended early: it reports what ended it.
            while !progress.failed {
                progress = self.shared.wait(progress);
            }
        }
        progress.check()?;
        if let Some(in_flight) = progress.in_flight.get_mut(&(self.started - 1)) {
            *in_flight += bytes;
        }
        drop(progress);

        self.open_rows += rows;
        if self.open_rows >= self.row_group_rows {
            self.open = None;
        }
        Ok(())
    }

    /// Wait for the row groups to reach the file and write the footer.
    fn finish(mut self, metadata: KeyValue) -> Result<()> {
        self.open = None;
        let mut progress = self.shared.progress();
        while !progress.failed && !progress.in_flight.is_empty() {
            progress = self.shared.wait(progress);
        }
        progress.check()?;
        drop(progress);
        let mut output = self
            .shared
            .output
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        output.writer.append_key_value_metadata(metadata);
        output.writer.finish()?;
        Ok(())
    }
}

/// `ArrowRowGroupWriter::write`: every column's leaves to its writer.
fn encode_batch(
    schema: &Schema,
    writers: &mut [ArrowColumnWriter],
    batch: &RecordBatch,
) -> Result<()> {
    let mut writers = writers.iter_mut();
    for (field, column) in schema.fields().iter().zip(batch.columns()) {
        for leaf in compute_leaves(field.as_ref(), column)? {
            writers
                .next()
                .ok_or_else(|| anyhow!("Parquet: more leaf columns than column writers"))?
                .write(&leaf)?;
        }
    }
    Ok(())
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
            DEFAULT_ROW_GROUP_ROWS,
        )
    }

    /// `row_group_rows`: the most rows of a row group, at least
    /// [`MIN_ROW_GROUP_ROWS`].
    pub fn new_with_options<P: AsRef<Path>>(
        path: P,
        columns: Vec<ColumnSpec>,
        include_properties: bool,
        version: GeoParquetVersion,
        compression: ParquetCompression,
        row_group_rows: usize,
    ) -> Result<Self> {
        if row_group_rows < MIN_ROW_GROUP_ROWS {
            return Err(anyhow!(
                "Parquet: {row_group_rows} rows per row group is below the minimum of {MIN_ROW_GROUP_ROWS}"
            ));
        }
        Self::create(
            path,
            columns,
            include_properties,
            version,
            compression,
            row_group_rows,
        )
    }

    /// [`Self::new_with_options`] without the minimum row group size (tests).
    fn create<P: AsRef<Path>>(
        path: P,
        columns: Vec<ColumnSpec>,
        include_properties: bool,
        version: GeoParquetVersion,
        compression: ParquetCompression,
        row_group_rows: usize,
    ) -> Result<Self> {
        // Validated before the output file is created.
        compression.codec()?;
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
        let (schema, options) = writer_options(
            &columns,
            include_properties,
            version,
            compression,
            row_group_rows,
        )?;
        let writer = RowGroupPipeline::new(file, schema.clone(), options)?;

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

    /// A sink with small row groups (`row_group_rows`), `encoders` encoder
    /// threads and a backlog of its own of `backlog_bytes`.
    #[cfg(test)]
    pub(crate) fn for_pipeline_test(
        path: &Path,
        columns: Vec<ColumnSpec>,
        row_group_rows: usize,
        encoders: usize,
        backlog_bytes: usize,
    ) -> Result<Self> {
        let mut sink = Self::create(
            path,
            columns,
            true,
            GeoParquetVersion::default(),
            ParquetCompression::default(),
            row_group_rows,
        )?;
        if let Some(writer) = sink.writer.as_mut() {
            writer.encoders = encoders;
            writer.backlog = Backlog::new(backlog_bytes);
        }
        Ok(sink)
    }

    /// The encoder thread of row group `index` fails at its first batch.
    #[cfg(test)]
    pub(crate) fn failing_at_row_group(mut self, index: usize) -> Self {
        if let Some(writer) = self.writer.as_mut() {
            writer.fail_row_group = Some((index, false));
        }
        self
    }

    /// The encoder thread of row group `index` panics at its first batch.
    #[cfg(test)]
    fn panicking_at_row_group(mut self, index: usize) -> Self {
        if let Some(writer) = self.writer.as_mut() {
            writer.fail_row_group = Some((index, true));
        }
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
        if let Some(writer) = self.writer.take() {
            writer.finish(geo_key_value(self.version, self.geometry_types)?)?;
        }
        Ok(())
    }
}

/// The file's `geo` metadata entry. Bit `i` of `geometry_types` set:
/// `GEOMETRY_TYPE_NAMES[i]` occurs in the output.
fn geo_key_value(version: GeoParquetVersion, geometry_types: u8) -> Result<KeyValue> {
    let crs: serde_json::Value =
        serde_json::from_str(EPSG_4326_PROJJSON).context("Invalid embedded CRS definition")?;
    let geometry_types: BTreeSet<&'static str> = GEOMETRY_TYPE_NAMES
        .iter()
        .enumerate()
        .filter(|(index, _)| geometry_types & (1 << index) != 0)
        .map(|(_, name)| *name)
        .collect();
    let metadata = serde_json::json!({
        "version": version.as_str(),
        "primary_column": "geometry",
        "columns": {
            "geometry": {
                "encoding": "WKB",
                "geometry_types": geometry_types,
                "crs": crs
            }
        }
    });
    Ok(KeyValue::new("geo".to_owned(), metadata.to_string()))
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
    use crate::sinks::positional;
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
                columns: Vec::new(),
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
                    cardinality: Cardinality::Repeating,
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

    /// The values of string column `name`, read back from the file.
    fn read_string_column(path: &std::path::Path, name: &str) -> Vec<Option<String>> {
        let batches = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
            File::open(path).unwrap(),
        )
        .unwrap()
        .build()
        .unwrap();
        let mut values = Vec::new();
        for batch in batches {
            let batch = batch.unwrap();
            let array = batch
                .column_by_name(name)
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .unwrap();
            values.extend(array.iter().map(|value| value.map(str::to_owned)));
        }
        values
    }

    #[test]
    fn json_values_are_written_as_compact_json_text() {
        use serde_json::json;

        let spec = |name: &str, col_type| ColumnSpec {
            name: name.to_string(),
            col_type,
            cardinality: Cardinality::Repeating,
        };
        let columns = vec![
            spec("tags", ColumnType::Json),
            spec("meta", ColumnType::Json),
            spec("refs", ColumnType::Json),
            spec("payload", ColumnType::Json),
            // A JSON value under a column declared `string` is text as well.
            spec("tags_text", ColumnType::String),
            // A string under a column declared `json` stays the string itself.
            spec("raw", ColumnType::Json),
        ];
        // Tags reach the pipeline in a `HashMap`; the value it hands the
        // sinks is a `serde_json` map, which keeps its keys sorted.
        let tag_value = |pairs: &[(&str, &str)]| {
            let map: HashMap<String, String> = pairs
                .iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect();
            serde_json::to_value(&map).unwrap()
        };
        let way_tags = tag_value(&[
            ("name", "Café \"Zürich\" 東京 😀"),
            ("highway", "primary"),
            ("note", "back\\slash, tab\there, line\nbreak"),
            ("addr:street", "Main Street"),
            ("Zebra", "upper case sorts first"),
            ("école", "non-ASCII key sorts last"),
        ]);
        let way_meta = json!({
            "id": 12345,
            "type": "way",
            "version": 3,
            "timestamp": "2024-01-15T10:30:00Z",
            "user": "måns \"q\"",
            "uid": 7,
            "changeset": 99,
            "visible": true
        });
        let nested = json!({"b": [1, 2.5, {"z": null, "a": [true, "x"]}], "a": {"k": {}}});

        let names: Vec<String> = columns.iter().map(|column| column.name.clone()).collect();
        let row = |values: Vec<(&str, ColumnValue)>| FeatureRow {
            geometry: geo_types::Geometry::Point(Point::new(0.0, 0.0)),
            columns: positional(
                &names,
                values
                    .into_iter()
                    .map(|(name, value)| (name.to_string(), value))
                    .collect(),
            ),
            extras: Map::new(),
        };
        let rows = vec![
            // A way: tags, metadata and node references.
            row(vec![
                ("tags", ColumnValue::Json(way_tags.clone())),
                ("meta", ColumnValue::Json(way_meta.clone())),
                ("refs", ColumnValue::Json(json!([101, 102, -3, 101]))),
                ("payload", ColumnValue::Json(nested.clone())),
                ("tags_text", ColumnValue::Json(way_tags.clone())),
                ("raw", ColumnValue::String("yes".to_string())),
            ]),
            // A node without tags: an empty object, and no `refs` at all.
            row(vec![
                ("tags", ColumnValue::Json(tag_value(&[]))),
                ("payload", ColumnValue::Json(json!([]))),
            ]),
            // Nothing: every column is NULL.
            row(Vec::new()),
        ];

        let file = NamedTempFile::with_suffix(".parquet").unwrap();
        let mut sink = GeoParquetSink::new(file.path(), columns).unwrap();
        for row in rows {
            sink.add_feature(row).unwrap();
        }
        sink.finish().unwrap();

        let tags_text = concat!(
            r#"{"Zebra":"upper case sorts first","addr:street":"Main Street","#,
            r#""highway":"primary","name":"Café \"Zürich\" 東京 😀","#,
            r#""note":"back\\slash, tab\there, line\nbreak","#,
            r#""école":"non-ASCII key sorts last"}"#
        )
        .to_string();
        let column = |name: &str| read_string_column(file.path(), name);
        assert_eq!(
            column("tags"),
            vec![Some(tags_text.clone()), Some("{}".to_string()), None]
        );
        assert_eq!(
            column("meta"),
            vec![
                Some(
                    concat!(
                        r#"{"changeset":99,"id":12345,"timestamp":"2024-01-15T10:30:00Z","#,
                        r#""type":"way","uid":7,"user":"måns \"q\"","version":3,"visible":true}"#
                    )
                    .to_string()
                ),
                None,
                None
            ]
        );
        assert_eq!(
            column("refs"),
            vec![Some("[101,102,-3,101]".to_string()), None, None]
        );
        assert_eq!(
            column("payload"),
            vec![
                Some(r#"{"a":{"k":{}},"b":[1,2.5,{"a":[true,"x"],"z":null}]}"#.to_string()),
                Some("[]".to_string()),
                None
            ]
        );
        assert_eq!(column("tags_text"), vec![Some(tags_text), None, None]);
        assert_eq!(column("raw"), vec![Some("yes".to_string()), None, None]);

        // The text is the JSON that GeoJSON output embeds for the same value.
        for (name, value) in [
            ("tags", &way_tags),
            ("meta", &way_meta),
            ("payload", &nested),
        ] {
            let text = column(name)[0].clone().unwrap();
            assert_eq!(text, serde_json::to_string(value).unwrap());
            assert_eq!(
                &serde_json::from_str::<serde_json::Value>(&text).unwrap(),
                value
            );
        }

        // Still a plain UTF-8 string column, as before.
        let reader = SerializedFileReader::new(File::open(file.path()).unwrap()).unwrap();
        let schema = reader.metadata().file_metadata().schema_descr();
        for index in 1..schema.num_columns() {
            let column = schema.column(index);
            assert_eq!(column.physical_type(), PhysicalType::BYTE_ARRAY);
            assert_eq!(column.logical_type_ref(), Some(&LogicalType::String));
        }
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
                cardinality: Cardinality::Repeating,
            },
            ColumnSpec {
                name: "population".to_string(),
                col_type: ColumnType::Integer,
                cardinality: Cardinality::Repeating,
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
            columns: Vec::new(),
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
            columns: Vec::new(),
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
            cardinality: Cardinality::Repeating,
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
            columns: positional(&["name"], col_map),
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
            cardinality: Cardinality::Repeating,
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
            columns: positional(&["highway"], col_map),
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
            cardinality: Cardinality::Repeating,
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
            columns: positional(&["building"], col_map),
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
                cardinality: Cardinality::Repeating,
            },
            ColumnSpec {
                name: "population".to_string(),
                col_type: ColumnType::Integer,
                cardinality: Cardinality::Repeating,
            },
            ColumnSpec {
                name: "area".to_string(),
                col_type: ColumnType::Float,
                cardinality: Cardinality::Repeating,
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
            columns: positional(&["name", "population", "area"], col_map),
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
                cardinality: Cardinality::Repeating,
            },
            ColumnSpec {
                name: "population".to_string(),
                col_type: ColumnType::Integer,
                cardinality: Cardinality::Repeating,
            },
        ];

        let mut sink = GeoParquetSink::new(temp_file.path(), columns).unwrap();

        let point = Point::new(0.0, 0.0);
        // Only provide "name", not "population"
        let mut col_map = HashMap::new();
        col_map.insert("name".to_string(), ColumnValue::String("Test".to_string()));

        let row = FeatureRow {
            geometry: geo_types::Geometry::Point(point),
            columns: positional(&["name", "population"], col_map),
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
            columns: Vec::new(),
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
            cardinality: Cardinality::Repeating,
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

    // ============================================
    // Row groups encoded on their own threads
    // ============================================

    fn pipeline_columns() -> Vec<ColumnSpec> {
        [
            ("name", ColumnType::String),
            ("kind", ColumnType::String),
            ("id", ColumnType::Integer),
            ("height", ColumnType::Float),
        ]
        .into_iter()
        .map(|(name, col_type)| ColumnSpec {
            name: name.to_string(),
            col_type,
            // As the pipeline declares a `meta:id` column.
            cardinality: match name {
                "id" => Cardinality::Distinct,
                _ => Cardinality::Repeating,
            },
        })
        .collect()
    }

    /// Rows whose geometry column fills several data pages within one test
    /// row group: unique names, a repeated kind, nulls.
    fn pipeline_row(index: usize) -> FeatureRow {
        let (geometry, columns, extras) = pipeline_values(index);
        FeatureRow {
            geometry,
            columns: positional(&["name", "kind", "id", "height"], columns),
            extras,
        }
    }

    /// The geometry, the values by column name and the extras of
    /// [`pipeline_row`].
    fn pipeline_values(
        index: usize,
    ) -> (
        geo_types::Geometry<f64>,
        HashMap<String, ColumnValue>,
        Map<String, serde_json::Value>,
    ) {
        let x = index as f64 * 1e-4;
        let points = 40 + (index * 37) % 160;
        let line: Vec<(f64, f64)> = (0..points)
            .map(|k| (x + k as f64 * 1e-5, 51.0 + ((index + k) % 97) as f64 * 1e-5))
            .collect();
        let geometry: geo_types::Geometry<f64> = match index % 5 {
            0 => Point::new(x, 51.0).into(),
            1 | 2 => LineString::from(line).into(),
            _ => {
                let mut ring = line;
                ring.push(ring[0]);
                Polygon::new(LineString::from(ring), vec![]).into()
            }
        };
        let mut columns = HashMap::new();
        if index % 3 != 0 {
            columns.insert(
                "name".to_string(),
                ColumnValue::String(format!("name {index}")),
            );
        }
        let kind = ["yes", "house", "garage"][index % 3];
        columns.insert("kind".to_string(), ColumnValue::String(kind.to_string()));
        columns.insert("id".to_string(), ColumnValue::Integer(index as i64 * 7));
        if index % 4 == 0 {
            columns.insert("height".to_string(), ColumnValue::Float(index as f64 / 8.0));
        }
        let mut extras = Map::new();
        extras.insert("tags".to_string(), serde_json::json!({ "ref": index }));
        (geometry, columns, extras)
    }

    /// The same rows through a plain `ArrowWriter`, `batch` rows per call.
    fn arrow_writer_reference(
        rows: &[FeatureRow],
        batch: usize,
        row_group_rows: usize,
        version: GeoParquetVersion,
        compression: ParquetCompression,
    ) -> Vec<u8> {
        let file = NamedTempFile::with_suffix(".parquet").unwrap();
        let columns = pipeline_columns();
        let (schema, options) =
            writer_options(&columns, true, version, compression, row_group_rows).unwrap();
        let mut writer =
            ArrowWriter::try_new_with_options(file.reopen().unwrap(), schema.clone(), options)
                .unwrap();
        let encoder = GeoParquetEncoder {
            schema,
            columns,
            include_properties: true,
        };
        let mut geometry_types = 0;
        for chunk in rows.chunks(batch) {
            let payload = encoder.encode_rows(chunk).unwrap();
            geometry_types |= payload.geometry_types;
            writer.write(&payload.batch).unwrap();
        }
        writer.append_key_value_metadata(geo_key_value(version, geometry_types).unwrap());
        writer.close().unwrap();

        // The reference has what the tests are about: several row groups,
        // a plain geometry column chunk of several data pages, plain IDs,
        // and column chunks with a dictionary.
        let reader = SerializedFileReader::new(file.reopen().unwrap()).unwrap();
        let metadata = reader.metadata();
        assert_eq!(
            metadata.num_row_groups(),
            rows.len().div_ceil(row_group_rows)
        );
        if row_group_rows == 1_000 {
            let group = metadata.row_group(0);
            let geometry = group.column(0);
            assert!(geometry.dictionary_page_offset().is_none());
            assert!(geometry.uncompressed_size() > 1 << 20);
            let dictionary: Vec<bool> = group
                .columns()
                .iter()
                .map(|column| column.dictionary_page_offset().is_some())
                .collect();
            // geometry, name, kind, id, height, properties
            assert_eq!(dictionary, [false, true, true, false, true, true]);
        }
        std::fs::read(file.path()).unwrap()
    }

    #[test]
    fn row_groups_encoded_side_by_side_match_a_serial_arrow_writer() {
        // Written 300 rows at a time. 1,000 rows per row group: every row
        // group boundary splits a batch, and the last row group is partial.
        // 100 and 250: several row groups per batch. 700 and 2,100: a
        // boundary within a batch and at its end. 6,300: one full row
        // group. The default: one partial row group.
        const ROWS: usize = 6_300;
        const BATCH: usize = 300;
        let rows: Vec<FeatureRow> = (0..ROWS).map(pipeline_row).collect();

        for (version, compression) in [
            (GeoParquetVersion::V2_0, ParquetCompression::Zstd(1)),
            (GeoParquetVersion::V1_1, ParquetCompression::Snappy),
            (GeoParquetVersion::V2_0, ParquetCompression::None),
        ] {
            for group in [1_000, 100, 250, 700, 2_100, ROWS, DEFAULT_ROW_GROUP_ROWS] {
                let expected = arrow_writer_reference(&rows, BATCH, group, version, compression);
                // Encoder threads, and a backlog that makes the feeding
                // thread wait for every batch, for some, or never.
                for (encoders, backlog_bytes) in [(1, 1), (2, 1), (3, 400 << 10), (4, 64 << 20)] {
                    let file = NamedTempFile::with_suffix(".parquet").unwrap();
                    let mut sink = GeoParquetSink::create(
                        file.path(),
                        pipeline_columns(),
                        true,
                        version,
                        compression,
                        group,
                    )
                    .unwrap()
                    .with_batch_size(BATCH);
                    let writer = sink.writer.as_mut().unwrap();
                    writer.encoders = encoders;
                    writer.backlog = Backlog::new(backlog_bytes);
                    let shared = Arc::clone(&writer.shared);
                    // Worker batches of uneven sizes, as the pipeline sends
                    // them.
                    let encoder = sink.batch_encoder().unwrap();
                    let mut start = 0;
                    let mut size = 1;
                    while start < ROWS {
                        let end = (start + size).min(ROWS);
                        let batch = encoder.encode(rows[start..end].to_vec()).unwrap();
                        sink.write_encoded(batch).unwrap();
                        start = end;
                        size = size * 3 % 1_117 + 1;
                    }
                    sink.finish().unwrap();
                    let written = std::fs::read(file.path()).unwrap();
                    let case = format!(
                        "{version:?} {compression}, {group} rows per row group, {encoders} encoders, backlog {backlog_bytes}"
                    );
                    assert!(written == expected, "{case}");
                    // However many row groups there are, no more than
                    // `encoders` of them (and their threads) exist at once.
                    let peak = shared.progress().peak_in_flight;
                    assert!((1..=encoders).contains(&peak), "{case}: {peak} in flight");
                }
            }
        }
    }

    // ============================================
    // Column encodings
    // ============================================

    /// A column of every type and cardinality, with nulls in each.
    fn encoding_columns() -> Vec<ColumnSpec> {
        use Cardinality::{Distinct, Repeating};
        [
            ("name", ColumnType::String, Repeating),
            ("kind", ColumnType::String, Repeating),
            ("id", ColumnType::Integer, Distinct),
            ("id.text", ColumnType::String, Distinct),
            ("levels", ColumnType::Integer, Repeating),
            ("height", ColumnType::Float, Repeating),
            ("score", ColumnType::Float, Distinct),
            ("meta", ColumnType::Json, Distinct),
            ("tags", ColumnType::Json, Repeating),
        ]
        .into_iter()
        .map(|(name, col_type, cardinality)| ColumnSpec {
            name: name.to_string(),
            col_type,
            cardinality,
        })
        .collect()
    }

    fn encoding_row(index: usize) -> FeatureRow {
        let (geometry, mut columns, extras) = pipeline_values(index);
        // Some IDs are missing, one repeats, and they are not all ascending.
        columns.remove("id");
        if index % 11 != 0 {
            let id = match index % 50 {
                7 => -(index as i64),
                8 => 42,
                _ => 1_000_000_007 * index as i64,
            };
            columns.insert("id".to_string(), ColumnValue::Integer(id));
        }
        if index % 7 != 0 {
            columns.insert(
                "id.text".to_string(),
                ColumnValue::String(format!("way/{index}")),
            );
        }
        if index % 2 == 0 {
            columns.insert(
                "levels".to_string(),
                ColumnValue::Integer((index % 5) as i64),
            );
        }
        if index % 3 != 1 {
            columns.insert(
                "score".to_string(),
                ColumnValue::Float(index as f64 * 0.37 - 100.0),
            );
        }
        // A JSON column holds what the pipeline hands it as text.
        if index % 4 != 0 {
            columns.insert(
                "meta".to_string(),
                ColumnValue::String(format!(r#"{{"id":{index},"version":{}}}"#, index % 9)),
            );
        }
        if index % 5 != 0 {
            let building = ["yes", "house"][index % 2];
            columns.insert(
                "tags".to_string(),
                ColumnValue::String(format!(r#"{{"building":"{building}"}}"#)),
            );
        }
        let names: Vec<String> = encoding_columns()
            .into_iter()
            .map(|column| column.name)
            .collect();
        FeatureRow {
            geometry,
            columns: positional(&names, columns),
            extras,
        }
    }

    /// The rows as the writer's own default encodings store them, which is
    /// how every column was written before the encodings followed the
    /// columns: a dictionary for each column chunk until it is too large.
    fn write_with_default_encodings(
        path: &Path,
        rows: &[FeatureRow],
        version: GeoParquetVersion,
        compression: ParquetCompression,
        row_group_rows: usize,
    ) {
        let columns = encoding_columns();
        let (schema, parquet_schema) = output_schema(&columns, true, version).unwrap();
        let properties = match compression {
            ParquetCompression::None => WriterProperties::builder(),
            _ => WriterProperties::builder().set_compression(compression.codec().unwrap()),
        }
        .set_max_row_group_size(row_group_rows)
        .build();
        let options = ArrowWriterOptions::new()
            .with_properties(properties)
            .with_parquet_schema(parquet_schema);
        let mut writer =
            ArrowWriter::try_new_with_options(File::create(path).unwrap(), schema.clone(), options)
                .unwrap();
        let encoder = GeoParquetEncoder {
            schema,
            columns,
            include_properties: true,
        };
        let mut geometry_types = 0;
        for chunk in rows.chunks(10_000) {
            let payload = encoder.encode_rows(chunk).unwrap();
            geometry_types |= payload.geometry_types;
            writer.write(&payload.batch).unwrap();
        }
        writer.append_key_value_metadata(geo_key_value(version, geometry_types).unwrap());
        writer.close().unwrap();
    }

    fn read_all(path: &Path) -> RecordBatch {
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
            File::open(path).unwrap(),
        )
        .unwrap()
        .build()
        .unwrap();
        let batches: Vec<RecordBatch> = reader.map(|batch| batch.unwrap()).collect();
        concat_batches(&batches[0].schema(), &batches).unwrap()
    }

    /// Encodings of the data pages of a column chunk, and whether it has a
    /// dictionary page.
    fn chunk_encodings(
        reader: &SerializedFileReader<File>,
        row_group: usize,
        column: usize,
    ) -> (BTreeSet<Encoding>, bool) {
        use parquet::column::page::Page;
        let group = reader.get_row_group(row_group).unwrap();
        let mut pages = group.get_column_page_reader(column).unwrap();
        let mut encodings = BTreeSet::new();
        let mut dictionary = false;
        while let Some(page) = pages.get_next_page().unwrap() {
            match page {
                Page::DictionaryPage { .. } => dictionary = true,
                // Version 1 data pages, which every reader reads.
                Page::DataPage { encoding, .. } => {
                    encodings.insert(encoding);
                }
                Page::DataPageV2 { .. } => panic!("version 2 data page"),
            }
        }
        (encodings, dictionary)
    }

    #[test]
    fn distinct_columns_are_plain_and_read_back_as_with_default_encodings() {
        // Three row groups, the last one partial.
        const ROWS: usize = 2_600;
        const GROUP: usize = 1_000;
        let rows: Vec<FeatureRow> = (0..ROWS).map(encoding_row).collect();
        let columns = encoding_columns();
        let plain_columns: Vec<bool> = std::iter::once(true)
            .chain(
                columns
                    .iter()
                    .map(|column| column.cardinality == Cardinality::Distinct),
            )
            .chain([false])
            .collect();

        for version in [GeoParquetVersion::V1_1, GeoParquetVersion::V2_0] {
            for compression in [
                ParquetCompression::None,
                ParquetCompression::Snappy,
                ParquetCompression::Zstd(1),
                ParquetCompression::Zstd(ParquetCompression::DEFAULT_ZSTD_LEVEL),
                ParquetCompression::Zstd(22),
            ] {
                let case = format!("{version:?} {compression}");
                let before = NamedTempFile::with_suffix(".parquet").unwrap();
                write_with_default_encodings(before.path(), &rows, version, compression, GROUP);
                let after = NamedTempFile::with_suffix(".parquet").unwrap();
                let mut sink = GeoParquetSink::create(
                    after.path(),
                    columns.clone(),
                    true,
                    version,
                    compression,
                    GROUP,
                )
                .unwrap();
                for row in &rows {
                    sink.add_feature(row.clone()).unwrap();
                }
                sink.finish().unwrap();

                // Every value of every column, nulls included, and the
                // Arrow schema.
                let (old, new) = (read_all(before.path()), read_all(after.path()));
                assert_eq!(new.num_rows(), ROWS, "{case}");
                assert_eq!(new.schema(), old.schema(), "{case}");
                assert_eq!(new, old, "{case}");
                for column in new.columns() {
                    if column.is_nullable() {
                        assert!(column.null_count() > 0, "{case}");
                    }
                    assert!(column.null_count() < ROWS, "{case}");
                }

                // The same Parquet schema, `geo` metadata, row groups and
                // column statistics.
                let old = SerializedFileReader::new(before.reopen().unwrap()).unwrap();
                let new = SerializedFileReader::new(after.reopen().unwrap()).unwrap();
                let (old_meta, new_meta) = (old.metadata(), new.metadata());
                assert_eq!(
                    new_meta.file_metadata().schema_descr().root_schema(),
                    old_meta.file_metadata().schema_descr().root_schema(),
                    "{case}"
                );
                assert_eq!(
                    new_meta.file_metadata().key_value_metadata(),
                    old_meta.file_metadata().key_value_metadata(),
                    "{case}"
                );
                assert_eq!(geo_metadata(&new)["version"], version.as_str());
                assert_eq!(new_meta.num_row_groups(), 3, "{case}");
                assert_eq!(old_meta.num_row_groups(), 3, "{case}");
                for group in 0..3 {
                    let (old_group, new_group) =
                        (old_meta.row_group(group), new_meta.row_group(group));
                    assert_eq!(new_group.num_rows(), old_group.num_rows(), "{case}");
                    for (index, plain) in plain_columns.iter().enumerate() {
                        let (old_chunk, new_chunk) =
                            (old_group.column(index), new_group.column(index));
                        let name = new_chunk.column_path().string();
                        let case = format!("{case}, row group {group}, column {name}");
                        assert_eq!(new_chunk.statistics(), old_chunk.statistics(), "{case}");
                        assert_eq!(new_chunk.num_values(), old_chunk.num_values(), "{case}");
                        assert_eq!(new_chunk.compression(), old_chunk.compression(), "{case}");

                        // Before, every chunk started with a dictionary.
                        let (_, dictionary) = chunk_encodings(&old, group, index);
                        assert!(dictionary, "{case}");
                        // Now only the columns whose values may repeat.
                        let (encodings, dictionary) = chunk_encodings(&new, group, index);
                        assert_eq!(dictionary, !plain, "{case}");
                        let expected = if *plain {
                            Encoding::PLAIN
                        } else {
                            Encoding::RLE_DICTIONARY
                        };
                        assert_eq!(encodings, BTreeSet::from([expected]), "{case}");
                    }
                }
                assert_ne!(
                    std::fs::read(after.path()).unwrap(),
                    std::fs::read(before.path()).unwrap(),
                    "{case}"
                );
            }
        }
    }

    #[test]
    fn a_distinct_column_never_gets_a_dictionary_whatever_the_row_group_size() {
        // 131,072 eight-byte IDs are exactly the dictionary page limit: with
        // a dictionary, a row group of that size never left it.
        let columns = vec![
            ColumnSpec {
                name: "id".to_string(),
                col_type: ColumnType::Integer,
                cardinality: Cardinality::Distinct,
            },
            ColumnSpec {
                name: "kind".to_string(),
                col_type: ColumnType::String,
                cardinality: Cardinality::Repeating,
            },
        ];
        let file = NamedTempFile::with_suffix(".parquet").unwrap();
        let mut sink = GeoParquetSink::new(file.path(), columns).unwrap();
        const ROWS: usize = DEFAULT_ROW_GROUP_ROWS + 10;
        for index in 0..ROWS {
            let mut columns = HashMap::new();
            columns.insert("id".to_string(), ColumnValue::Integer(index as i64 * 3));
            let kind = ["residential", "service"][index % 2].to_string();
            columns.insert("kind".to_string(), ColumnValue::String(kind));
            sink.add_feature(FeatureRow {
                geometry: Point::new(index as f64 * 1e-5, 51.0).into(),
                columns: positional(&["id", "kind"], columns),
                extras: Map::new(),
            })
            .unwrap();
        }
        sink.finish().unwrap();
        let reader = SerializedFileReader::new(file.reopen().unwrap()).unwrap();
        assert_eq!(reader.metadata().num_row_groups(), 2);
        for group in 0..2 {
            for (column, plain) in [(0, true), (1, true), (2, false)] {
                let (encodings, dictionary) = chunk_encodings(&reader, group, column);
                let expected = if plain {
                    Encoding::PLAIN
                } else {
                    Encoding::RLE_DICTIONARY
                };
                assert_eq!(encodings, BTreeSet::from([expected]));
                assert_eq!(dictionary, !plain);
            }
        }
        // Eight bytes a value and nothing else, but for the page headers.
        let ids = reader.metadata().row_group(0).column(1);
        let values = DEFAULT_ROW_GROUP_ROWS as i64 * 8;
        assert!((values..values + values / 100).contains(&ids.uncompressed_size()));
    }

    #[test]
    fn row_group_rows_are_validated() {
        assert_eq!(parse_row_group_rows("1000"), Ok(1_000));
        assert_eq!(parse_row_group_rows("131072"), Ok(DEFAULT_ROW_GROUP_ROWS));
        assert_eq!(parse_row_group_rows("1048576"), Ok(1_048_576));
        for bad in ["0", "999", "-1", "1e6", "65536 ", "", "many"] {
            assert!(parse_row_group_rows(bad).is_err(), "{bad:?}");
        }
        // The sink does not create a file for a size it rejects.
        let file = NamedTempFile::new().unwrap();
        std::fs::write(file.path(), b"existing data").unwrap();
        for bad in [0, MIN_ROW_GROUP_ROWS - 1] {
            assert!(GeoParquetSink::new_with_options(
                file.path(),
                Vec::new(),
                false,
                GeoParquetVersion::default(),
                ParquetCompression::default(),
                bad,
            )
            .is_err());
            assert_eq!(std::fs::read(file.path()).unwrap(), b"existing data");
        }
        // Zero is an error, not the builder's panic, for the tests' entry
        // point too.
        assert!(writer_options(
            &[],
            false,
            GeoParquetVersion::default(),
            ParquetCompression::default(),
            0
        )
        .is_err());
    }

    #[test]
    fn default_row_groups_hold_131072_rows_not_the_parquet_default() {
        assert_eq!(DEFAULT_ROW_GROUP_ROWS, 131_072);
        // The Parquet writer's own default is another size (1,048,576 at
        // the time of writing): Cosmo's is set, not inherited.
        assert_ne!(
            DEFAULT_ROW_GROUP_ROWS,
            parquet::file::properties::DEFAULT_MAX_ROW_GROUP_SIZE
        );

        // A sink that is given no size: its writer properties carry 131,072.
        let file = NamedTempFile::with_suffix(".parquet").unwrap();
        let columns = vec![ColumnSpec {
            name: "id".to_string(),
            col_type: ColumnType::Integer,
            cardinality: Cardinality::Repeating,
        }];
        let mut sink = GeoParquetSink::new(file.path(), columns).unwrap();
        let writer = sink.writer.as_ref().unwrap();
        assert_eq!(writer.row_group_rows, 131_072);
        assert_eq!(
            writer
                .shared
                .output
                .lock()
                .unwrap()
                .writer
                .properties()
                .max_row_group_size(),
            131_072
        );

        // And a table with more rows than that has row groups of exactly
        // 131,072 rows, except the last.
        const ROWS: usize = 2 * 131_072 + 5_000;
        for index in 0..ROWS {
            let mut columns = HashMap::new();
            columns.insert("id".to_string(), ColumnValue::Integer(index as i64));
            sink.add_feature(FeatureRow {
                geometry: Point::new(index as f64 * 1e-5, 51.0).into(),
                columns: positional(&["id"], columns),
                extras: Map::new(),
            })
            .unwrap();
        }
        sink.finish().unwrap();
        let reader = SerializedFileReader::new(file.reopen().unwrap()).unwrap();
        let groups: Vec<i64> = reader
            .metadata()
            .row_groups()
            .iter()
            .map(|group| group.num_rows())
            .collect();
        assert_eq!(groups, [131_072, 131_072, 5_000]);
        // The rows are in order across the row group boundaries.
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
            file.reopen().unwrap(),
        )
        .unwrap()
        .build()
        .unwrap();
        let mut next = 0i64;
        for batch in reader {
            let batch = batch.unwrap();
            let ids = batch
                .column(1)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .unwrap();
            for id in ids.values() {
                assert_eq!(*id, next);
                next += 1;
            }
        }
        assert_eq!(next as usize, ROWS);
    }

    #[test]
    fn a_failing_row_group_encoder_fails_the_sink_without_hanging() {
        // A backlog of one byte: the feeding thread waits for the encoders
        // after every batch, also for the one that failed.
        for (failing, panics) in [(0, false), (2, false), (4, false), (0, true), (3, true)] {
            let file = NamedTempFile::with_suffix(".parquet").unwrap();
            let sink =
                GeoParquetSink::for_pipeline_test(file.path(), pipeline_columns(), 100, 2, 1)
                    .unwrap()
                    .with_batch_size(30);
            let mut sink = if panics {
                sink.panicking_at_row_group(failing)
            } else {
                sink.failing_at_row_group(failing)
            };
            // 450 rows: row groups 0 to 4, the last one partial.
            let fed = (0..450).try_for_each(|index| sink.add_feature(pipeline_row(index)));
            let error = match fed.and_then(|()| sink.finish()) {
                Ok(()) => panic!("row group {failing} failed but the sink did not"),
                Err(error) => error,
            };
            let expected = if panics {
                "row group encoder thread panicked"
            } else {
                "injected row group failure"
            };
            assert!(format!("{error:#}").contains(expected), "{error:#}");
            // A sink that failed does not wait for the row groups it lost.
            let _ = sink.finish();
        }
    }

    #[test]
    fn backlog_lets_an_oversized_batch_pass_and_bounds_the_rest() {
        let backlog = Backlog::new(100);
        let big = backlog.acquire(1_000);
        assert_eq!(*backlog.held.lock().unwrap(), 1_000);
        let waiter = {
            let backlog = Arc::clone(&backlog);
            std::thread::spawn(move || drop(backlog.acquire(10)))
        };
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(!waiter.is_finished(), "a batch passed a full backlog");
        drop(big);
        waiter.join().unwrap();
        assert_eq!(*backlog.held.lock().unwrap(), 0);
        // Within the budget nothing waits.
        let (a, b) = (backlog.acquire(60), backlog.acquire(40));
        assert_eq!(*backlog.held.lock().unwrap(), 100);
        drop((a, b));
    }

    #[test]
    fn encoder_threads_follow_the_worker_threads() {
        assert_eq!(
            [1, 2, 3, 4, 6, 8, 10, 64].map(row_group_encoders),
            [1, 1, 1, 2, 3, 4, 4, 4]
        );
    }
}
