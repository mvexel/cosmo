use super::{
    expect_bytes, write_geojson_feature, BatchEncoder, DataSink, EncodedBatch, EncodedPayload,
    FeatureRow, PropertyNames, BYTE_SINK_BUFFER,
};
use anyhow::Result;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::Arc;

pub struct GeoJsonSink {
    writer: BufWriter<File>,
    names: Arc<PropertyNames>,
    first_feature: bool,
    scratch: Vec<u8>,
}

/// Features separated by `,\n`; the sink writes the separator between batches.
struct GeoJsonEncoder {
    names: Arc<PropertyNames>,
}

impl BatchEncoder for GeoJsonEncoder {
    fn encode(&self, rows: Vec<FeatureRow>) -> Result<EncodedBatch> {
        let count = rows.len();
        let mut out = Vec::new();
        for (index, row) in rows.iter().enumerate() {
            if index > 0 {
                out.extend_from_slice(b",\n");
            }
            write_geojson_feature(&mut out, &self.names, row)?;
        }
        Ok(EncodedBatch {
            rows: count,
            bytes: out.len(),
            payload: EncodedPayload::Bytes(out),
        })
    }
}

impl GeoJsonSink {
    /// `columns` names the values of a row, in row order.
    pub fn new<P: AsRef<Path>>(path: P, columns: Vec<String>) -> Result<Self> {
        let file = File::create(path)?;
        let mut writer = BufWriter::with_capacity(BYTE_SINK_BUFFER, file);

        // Write the header of the FeatureCollection
        writeln!(writer, "{{")?;
        writeln!(writer, "  \"type\": \"FeatureCollection\",")?;
        writeln!(writer, "  \"features\": [")?;

        Ok(Self {
            writer,
            names: Arc::new(PropertyNames::new(columns)),
            first_feature: true,
            scratch: Vec::new(),
        })
    }

    /// Append one or more already-separated features.
    fn write_features(&mut self, bytes: &[u8]) -> Result<()> {
        if !self.first_feature {
            self.writer.write_all(b",\n")?;
        }
        self.first_feature = false;
        self.writer.write_all(bytes)?;
        Ok(())
    }
}

impl DataSink for GeoJsonSink {
    fn add_feature(&mut self, row: FeatureRow) -> Result<()> {
        let mut scratch = std::mem::take(&mut self.scratch);
        scratch.clear();
        write_geojson_feature(&mut scratch, &self.names, &row)?;
        self.write_features(&scratch)?;
        self.scratch = scratch;
        Ok(())
    }

    fn batch_encoder(&self) -> Option<Arc<dyn BatchEncoder>> {
        Some(Arc::new(GeoJsonEncoder {
            names: Arc::clone(&self.names),
        }))
    }

    fn write_encoded(&mut self, batch: EncodedBatch) -> Result<()> {
        if batch.rows == 0 {
            return Ok(());
        }
        let bytes = expect_bytes(batch)?;
        self.write_features(&bytes)
    }

    fn finish(&mut self) -> Result<()> {
        // Close the array and object
        writeln!(self.writer)?;
        writeln!(self.writer, "  ]")?;
        writeln!(self.writer, "}}")?;
        self.writer.flush()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sinks::{owned_names, positional, ColumnValue};
    use geo_types::{LineString, Point, Polygon};
    use serde_json::Map;
    use std::collections::HashMap;
    use tempfile::NamedTempFile;

    /// The columns of the rows these tests write, in row order.
    const NAMES: &[&str] = &["name", "population", "area"];

    fn create_point_row(name: &str, lon: f64, lat: f64) -> FeatureRow {
        let point = Point::new(lon, lat);
        let mut columns = HashMap::new();
        columns.insert("name".to_string(), ColumnValue::String(name.to_string()));
        FeatureRow {
            geometry: geo_types::Geometry::Point(point),
            columns: positional(NAMES, columns),
            extras: Map::new(),
        }
    }

    #[test]
    fn creates_valid_geojson_structure() {
        let temp_file = NamedTempFile::with_suffix(".geojson").unwrap();
        let mut sink = GeoJsonSink::new(temp_file.path(), owned_names(NAMES)).unwrap();

        sink.add_feature(create_point_row("Test", 0.0, 0.0))
            .unwrap();
        sink.finish().unwrap();

        let content = std::fs::read_to_string(temp_file.path()).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&content).unwrap();

        assert_eq!(parsed["type"], "FeatureCollection");
        assert!(parsed["features"].is_array());
        assert_eq!(parsed["features"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn writes_multiple_features_with_commas() {
        let temp_file = NamedTempFile::with_suffix(".geojson").unwrap();
        let mut sink = GeoJsonSink::new(temp_file.path(), owned_names(NAMES)).unwrap();

        sink.add_feature(create_point_row("First", 0.0, 0.0))
            .unwrap();
        sink.add_feature(create_point_row("Second", 1.0, 1.0))
            .unwrap();
        sink.add_feature(create_point_row("Third", 2.0, 2.0))
            .unwrap();
        sink.finish().unwrap();

        let content = std::fs::read_to_string(temp_file.path()).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&content).unwrap();

        assert_eq!(parsed["features"].as_array().unwrap().len(), 3);
    }

    #[test]
    fn writes_empty_feature_collection() {
        let temp_file = NamedTempFile::with_suffix(".geojson").unwrap();
        let mut sink = GeoJsonSink::new(temp_file.path(), owned_names(NAMES)).unwrap();
        sink.finish().unwrap();

        let content = std::fs::read_to_string(temp_file.path()).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&content).unwrap();

        assert_eq!(parsed["type"], "FeatureCollection");
        assert!(parsed["features"].as_array().unwrap().is_empty());
    }

    #[test]
    fn includes_geometry_in_feature() {
        let temp_file = NamedTempFile::with_suffix(".geojson").unwrap();
        let mut sink = GeoJsonSink::new(temp_file.path(), owned_names(NAMES)).unwrap();

        sink.add_feature(create_point_row("Test", -0.1, 51.5))
            .unwrap();
        sink.finish().unwrap();

        let content = std::fs::read_to_string(temp_file.path()).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&content).unwrap();

        let feature = &parsed["features"][0];
        assert_eq!(feature["type"], "Feature");
        assert_eq!(feature["geometry"]["type"], "Point");

        let coords = &feature["geometry"]["coordinates"];
        assert!((coords[0].as_f64().unwrap() - (-0.1)).abs() < 1e-10);
        assert!((coords[1].as_f64().unwrap() - 51.5).abs() < 1e-10);
    }

    #[test]
    fn includes_properties_from_columns() {
        let temp_file = NamedTempFile::with_suffix(".geojson").unwrap();
        let mut sink = GeoJsonSink::new(temp_file.path(), owned_names(NAMES)).unwrap();

        let point = Point::new(0.0, 0.0);
        let mut columns = HashMap::new();
        columns.insert("name".to_string(), ColumnValue::String("Test".to_string()));
        columns.insert("population".to_string(), ColumnValue::Integer(1000));
        columns.insert("area".to_string(), ColumnValue::Float(123.45));

        let row = FeatureRow {
            geometry: geo_types::Geometry::Point(point),
            columns: positional(NAMES, columns),
            extras: Map::new(),
        };

        sink.add_feature(row).unwrap();
        sink.finish().unwrap();

        let content = std::fs::read_to_string(temp_file.path()).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&content).unwrap();

        let props = &parsed["features"][0]["properties"];
        assert_eq!(props["name"], "Test");
        assert_eq!(props["population"], 1000);
        assert!((props["area"].as_f64().unwrap() - 123.45).abs() < 1e-10);
    }

    #[test]
    fn extras_take_precedence_over_columns() {
        let temp_file = NamedTempFile::with_suffix(".geojson").unwrap();
        let mut sink = GeoJsonSink::new(temp_file.path(), owned_names(NAMES)).unwrap();

        let point = Point::new(0.0, 0.0);
        let mut columns = HashMap::new();
        columns.insert(
            "name".to_string(),
            ColumnValue::String("FromColumn".to_string()),
        );

        let mut extras = Map::new();
        extras.insert(
            "name".to_string(),
            serde_json::Value::String("FromExtras".to_string()),
        );

        let row = FeatureRow {
            geometry: geo_types::Geometry::Point(point),
            columns: positional(NAMES, columns),
            extras,
        };

        sink.add_feature(row).unwrap();
        sink.finish().unwrap();

        let content = std::fs::read_to_string(temp_file.path()).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&content).unwrap();

        // extras should take precedence
        assert_eq!(parsed["features"][0]["properties"]["name"], "FromExtras");
    }

    #[test]
    fn writes_linestring_geometry() {
        let temp_file = NamedTempFile::with_suffix(".geojson").unwrap();
        let mut sink = GeoJsonSink::new(temp_file.path(), owned_names(NAMES)).unwrap();

        let line = LineString::from(vec![(0.0, 0.0), (1.0, 1.0), (2.0, 0.0)]);
        let row = FeatureRow {
            geometry: geo_types::Geometry::LineString(line),
            columns: Vec::new(),
            extras: Map::new(),
        };

        sink.add_feature(row).unwrap();
        sink.finish().unwrap();

        let content = std::fs::read_to_string(temp_file.path()).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&content).unwrap();

        assert_eq!(parsed["features"][0]["geometry"]["type"], "LineString");
    }

    #[test]
    fn writes_polygon_geometry() {
        let temp_file = NamedTempFile::with_suffix(".geojson").unwrap();
        let mut sink = GeoJsonSink::new(temp_file.path(), owned_names(NAMES)).unwrap();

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
        let row = FeatureRow {
            geometry: geo_types::Geometry::Polygon(polygon),
            columns: Vec::new(),
            extras: Map::new(),
        };

        sink.add_feature(row).unwrap();
        sink.finish().unwrap();

        let content = std::fs::read_to_string(temp_file.path()).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&content).unwrap();

        assert_eq!(parsed["features"][0]["geometry"]["type"], "Polygon");
    }
}
