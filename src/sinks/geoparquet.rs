use super::{ColumnSpec, ColumnType, ColumnValue, DataSink, FeatureRow};
use anyhow::{Context, Result};
use arrow_array::{BinaryArray, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use geozero::{CoordDimensions, ToWkb};
use parquet::arrow::{arrow_writer::ArrowWriterOptions, ArrowSchemaConverter, ArrowWriter};
use parquet::basic::{LogicalType, Repetition, Type as PhysicalType};
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;
use parquet::schema::types::{SchemaDescriptor, Type};
use std::collections::BTreeSet;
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

pub struct GeoParquetSink {
    writer: Option<ArrowWriter<File>>,
    schema: Arc<Schema>,
    columns: Vec<ColumnSpec>,
    column_buffers: Vec<ColumnBuffer>,
    geometry_buf: Vec<Vec<u8>>,
    properties_buf: Option<Vec<String>>,
    batch_size: usize,
    version: GeoParquetVersion,
    geometry_types: BTreeSet<&'static str>,
}

enum ColumnBuffer {
    String(Vec<Option<String>>),
    Integer(Vec<Option<i64>>),
    Float(Vec<Option<f64>>),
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

    pub fn new_with_version<P: AsRef<Path>>(
        path: P,
        columns: Vec<ColumnSpec>,
        include_properties: bool,
        version: GeoParquetVersion,
    ) -> Result<Self> {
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
        let options = ArrowWriterOptions::new()
            .with_properties(WriterProperties::builder().build())
            .with_parquet_schema(parquet_schema);
        let writer = ArrowWriter::try_new_with_options(file, schema.clone(), options)?;

        let column_buffers = columns
            .iter()
            .map(|col| match col.col_type {
                ColumnType::String => ColumnBuffer::String(Vec::new()),
                ColumnType::Integer => ColumnBuffer::Integer(Vec::new()),
                ColumnType::Float => ColumnBuffer::Float(Vec::new()),
                ColumnType::Json => ColumnBuffer::String(Vec::new()),
            })
            .collect();

        Ok(Self {
            writer: Some(writer),
            schema,
            columns,
            column_buffers,
            geometry_buf: Vec::new(),
            properties_buf: include_properties.then(Vec::new),
            batch_size: 10_000,
            version,
            geometry_types: BTreeSet::new(),
        })
    }

    fn flush(&mut self) -> Result<()> {
        if self.geometry_buf.is_empty() {
            return Ok(());
        }

        let geometry_array = BinaryArray::from_iter_values(self.geometry_buf.iter().cloned());
        let mut arrays: Vec<Arc<dyn arrow_array::Array>> = Vec::new();
        arrays.push(Arc::new(geometry_array));

        for buffer in &self.column_buffers {
            match buffer {
                ColumnBuffer::String(values) => {
                    arrays.push(Arc::new(StringArray::from(values.clone())));
                }
                ColumnBuffer::Integer(values) => {
                    arrays.push(Arc::new(Int64Array::from(values.clone())));
                }
                ColumnBuffer::Float(values) => {
                    arrays.push(Arc::new(Float64Array::from(values.clone())));
                }
            }
        }

        if let Some(properties_buf) = &self.properties_buf {
            let properties_array = StringArray::from_iter_values(properties_buf.iter().cloned());
            arrays.push(Arc::new(properties_array));
        }

        let batch = RecordBatch::try_new(self.schema.clone(), arrays)?;

        if let Some(writer) = self.writer.as_mut() {
            writer.write(&batch)?;
        }
        self.geometry_buf.clear();
        if let Some(properties_buf) = &mut self.properties_buf {
            properties_buf.clear();
        }
        for buffer in &mut self.column_buffers {
            match buffer {
                ColumnBuffer::String(values) => values.clear(),
                ColumnBuffer::Integer(values) => values.clear(),
                ColumnBuffer::Float(values) => values.clear(),
            }
        }

        Ok(())
    }
}

impl DataSink for GeoParquetSink {
    fn add_feature(&mut self, row: FeatureRow) -> Result<()> {
        let wkb = row
            .geometry
            .to_wkb(CoordDimensions::xy())
            .context("Failed to convert geometry to WKB")?;
        if let Some(properties_buf) = &mut self.properties_buf {
            let properties_json = serde_json::to_string(&row.extras)?;
            properties_buf.push(properties_json);
        }

        // These names describe the WKB representation, including geo-types'
        // convenience types that geozero converts to linestrings or polygons.
        use geo_types::Geometry;
        self.geometry_types.insert(match &row.geometry {
            Geometry::Point(_) => "Point",
            Geometry::Line(_) | Geometry::LineString(_) => "LineString",
            Geometry::Polygon(_) | Geometry::Rect(_) | Geometry::Triangle(_) => "Polygon",
            Geometry::MultiPoint(_) => "MultiPoint",
            Geometry::MultiLineString(_) => "MultiLineString",
            Geometry::MultiPolygon(_) => "MultiPolygon",
            Geometry::GeometryCollection(_) => "GeometryCollection",
        });
        self.geometry_buf.push(wkb);
        self.append_columns(&row);

        if self.geometry_buf.len() >= self.batch_size {
            self.flush()?;
        }

        Ok(())
    }

    fn finish(&mut self) -> Result<()> {
        self.flush()?;
        if let Some(mut writer) = self.writer.take() {
            let crs: serde_json::Value = serde_json::from_str(EPSG_4326_PROJJSON)
                .context("Invalid embedded CRS definition")?;
            let metadata = serde_json::json!({
                "version": self.version.as_str(),
                "primary_column": "geometry",
                "columns": {
                    "geometry": {
                        "encoding": "WKB",
                        "geometry_types": self.geometry_types,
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

impl GeoParquetSink {
    fn append_columns(&mut self, row: &FeatureRow) {
        for (index, col) in self.columns.iter().enumerate() {
            match &mut self.column_buffers[index] {
                ColumnBuffer::String(values) => {
                    values.push(value_as_string(row.columns.get(&col.name)));
                }
                ColumnBuffer::Integer(values) => {
                    values.push(value_as_i64(row.columns.get(&col.name)));
                }
                ColumnBuffer::Float(values) => {
                    values.push(value_as_f64(row.columns.get(&col.name)));
                }
            }
        }
    }
}

fn value_as_string(value: Option<&ColumnValue>) -> Option<String> {
    match value {
        Some(ColumnValue::String(s)) => Some(s.clone()),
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
            Some("hello".to_string())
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
