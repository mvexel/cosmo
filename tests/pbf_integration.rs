use serde_json::Value;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::process::Command;

// =============================================================================
// Test Helpers
// =============================================================================

fn fixture_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("fixture")
        .join("library_square.osm.pbf")
}

fn write_temp_filters(contents: &str) -> PathBuf {
    // Parallel test threads share the pid and can observe identical clock
    // readings, so a monotonic counter is required for unique filenames.
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let mut path = std::env::temp_dir();
    let pid = std::process::id();
    let seq = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    path.push(format!("cosmo_filters_{pid}_{seq}.yaml"));
    std::fs::write(&path, contents).expect("write filters yaml");
    path
}

fn run_cosmo(filters_yaml: &str) -> Vec<String> {
    let filters_path = write_temp_filters(filters_yaml);
    let exe = env!("CARGO_BIN_EXE_cosmo");

    let output = Command::new(exe)
        .arg("convert")
        .arg("--input")
        .arg(fixture_path())
        .arg("--output")
        .arg("-")
        .arg("--format")
        .arg("geojsonl")
        .arg("--filters")
        .arg(&filters_path)
        .arg("--node-cache-mode")
        .arg("memory")
        .output()
        .expect("run cosmo");

    let _ = std::fs::remove_file(&filters_path);

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        panic!("cosmo failed: {stderr}");
    }

    let stdout = String::from_utf8_lossy(&output.stdout);
    stdout
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| line.to_string())
        .collect()
}

fn run_cosmo_to_file(filters_yaml: &str, format: &str, output_path: &Path) {
    let filters_path = write_temp_filters(filters_yaml);
    let exe = env!("CARGO_BIN_EXE_cosmo");

    let output = Command::new(exe)
        .arg("convert")
        .arg("--input")
        .arg(fixture_path())
        .arg("--output")
        .arg(output_path)
        .arg("--format")
        .arg(format)
        .arg("--filters")
        .arg(&filters_path)
        .arg("--node-cache-mode")
        .arg("memory")
        .output()
        .expect("run cosmo");

    let _ = std::fs::remove_file(&filters_path);

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        panic!("cosmo failed: {stderr}");
    }
}

fn run_cosmo_expect_failure(filters_yaml: &str, args: &[&str]) -> String {
    let filters_path = write_temp_filters(filters_yaml);
    let exe = env!("CARGO_BIN_EXE_cosmo");

    let output = Command::new(exe)
        .arg("convert")
        .arg("--input")
        .arg(fixture_path())
        .arg("--output")
        .arg("-")
        .arg("--format")
        .arg("geojsonl")
        .arg("--filters")
        .arg(&filters_path)
        .args(args)
        .output()
        .expect("run cosmo");

    let _ = std::fs::remove_file(&filters_path);

    assert!(!output.status.success(), "expected failure");
    String::from_utf8_lossy(&output.stderr).to_string()
}

#[test]
fn extracts_tree_nodes() {
    let filters = r#"
table:
  name: trees
  filter: 'natural=tree'
  geometry:
    node: true
    way: false
    relation: false
  columns:
    - name: "id"
      source: "meta:id"
      type: "integer"
"#;
    let lines = run_cosmo(filters);
    assert_eq!(lines.len(), 261);
}

#[test]
fn extracts_lanes_tagged_ways() {
    let filters = r#"
table:
  name: lanes
  filter: 'lanes'
  geometry:
    node: false
    way: "linestring"
    relation: false
  columns:
    - name: "lanes"
      source: "tag:lanes"
      type: "string"
"#;
    let lines = run_cosmo(filters);
    assert_eq!(lines.len(), 49);
}

#[test]
fn auto_node_cache_uses_prescan_stats() {
    let filters = r#"
table:
  name: lanes
  filter: 'lanes'
  geometry:
    node: false
    way: "linestring"
    relation: false
  columns:
    - name: "lanes"
      source: "tag:lanes"
      type: "string"
"#;
    let filters_path = write_temp_filters(filters);
    let exe = env!("CARGO_BIN_EXE_cosmo");

    let output = Command::new(exe)
        .arg("-v")
        .arg("convert")
        .arg("--input")
        .arg(fixture_path())
        .arg("--output")
        .arg("-")
        .arg("--format")
        .arg("geojsonl")
        .arg("--filters")
        .arg(&filters_path)
        .output()
        .expect("run cosmo");

    let _ = std::fs::remove_file(&filters_path);

    assert!(output.status.success(), "cosmo should succeed");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let lines = stdout
        .lines()
        .filter(|line| !line.trim().is_empty())
        .count();
    assert_eq!(lines, 49);

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("Pre-scan: collecting node cache statistics"),
        "auto mode should run node cache pre-scan; stderr: {stderr}"
    );
    assert!(
        stderr.contains("Node cache: memory (auto-selected"),
        "fixture should auto-select memory from pre-scan stats; stderr: {stderr}"
    );
}

#[test]
fn writes_parquet_output() {
    let filters = r#"
table:
  name: lanes
  filter: 'lanes'
  geometry:
    node: false
    way: "linestring"
    relation: false
  columns:
    - name: "lanes"
      source: "tag:lanes"
      type: "string"
"#;
    let mut output_path = std::env::temp_dir();
    let pid = std::process::id();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    output_path.push(format!("cosmo_test_{pid}_{nanos}.parquet"));

    run_cosmo_to_file(filters, "parquet", &output_path);

    let metadata = std::fs::metadata(&output_path).expect("parquet exists");
    assert!(metadata.len() > 0, "parquet output should not be empty");
    use parquet::file::reader::{FileReader, SerializedFileReader};
    let reader = SerializedFileReader::new(std::fs::File::open(&output_path).unwrap()).unwrap();
    let file_metadata = reader.metadata().file_metadata();
    assert!(file_metadata.num_rows() > 0);
    let geo = file_metadata
        .key_value_metadata()
        .unwrap()
        .iter()
        .find(|entry| entry.key == "geo")
        .unwrap();
    let geo: serde_json::Value = serde_json::from_str(geo.value.as_ref().unwrap()).unwrap();
    assert_eq!(geo["version"], "2.0.0");
    assert_eq!(
        geo["columns"]["geometry"]["geometry_types"],
        serde_json::json!(["LineString"])
    );
    assert!(matches!(
        file_metadata.schema_descr().column(0).logical_type_ref(),
        Some(parquet::basic::LogicalType::Geometry { .. })
    ));
    let _ = std::fs::remove_file(&output_path);
}

/// The values of string column `name` of a Parquet file, in row order.
fn parquet_string_column(path: &Path, name: &str) -> Vec<Option<String>> {
    use arrow_array::{Array, StringArray};
    let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        std::fs::File::open(path).expect("open parquet"),
    )
    .expect("parquet reader")
    .build()
    .expect("parquet batches");
    let mut values = Vec::new();
    for batch in reader {
        let batch = batch.expect("parquet batch");
        let column = batch.column_by_name(name).expect("column exists");
        let column = column
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("string column");
        values.extend(column.iter().map(|value| value.map(str::to_owned)));
    }
    values
}

#[test]
fn parquet_json_columns_hold_the_json_that_geojsonl_embeds() {
    let filters = r#"
tables:
  features:
    filter: "amenity | highway | building"
    geometry:
      node: true
      way: linestring
      closed_way: polygon
      relation: true
    columns:
      - name: tags
        source: tags
        type: json
      - name: meta
        source: meta
        type: json
      - name: refs
        source: refs
        type: json
      - name: payload
        source: 'const:{"b":[1,{"z":null}],"a":"é"}'
        type: json
      - name: tags_text
        source: tags
"#;
    let features = parse_features(&run_cosmo(filters));
    let mut output_path = std::env::temp_dir();
    output_path.push(format!("cosmo_test_json_{}.parquet", std::process::id()));
    run_cosmo_to_file(filters, "parquet", &output_path);

    let mut seen_refs = 0;
    let mut seen_without_refs = 0;
    for name in ["tags", "meta", "refs", "payload", "tags_text"] {
        let texts = parquet_string_column(&output_path, name);
        assert_eq!(texts.len(), features.len(), "{name}: one value per feature");
        assert!(!texts.is_empty());
        for (text, feature) in texts.iter().zip(&features) {
            let property = get_property(feature, name);
            match (text, property) {
                (Some(text), Some(property)) => {
                    let parsed: Value = serde_json::from_str(text).expect("valid JSON text");
                    assert_eq!(&parsed, property, "{name}");
                    // Byte for byte what GeoJSONL embeds: compact, keys sorted.
                    assert_eq!(text, &serde_json::to_string(property).unwrap(), "{name}");
                    if name == "refs" {
                        seen_refs += 1;
                    }
                }
                // NULL exactly where GeoJSONL has no such property.
                (None, None) => {
                    assert_eq!(name, "refs", "only refs can be absent");
                    seen_without_refs += 1;
                }
                (text, property) => {
                    panic!("{name}: parquet {text:?} but geojsonl {property:?}")
                }
            }
        }
    }
    assert!(seen_refs > 0, "ways have refs");
    assert!(seen_without_refs > 0, "nodes have no refs");
    let _ = std::fs::remove_file(&output_path);
}

#[test]
fn legacy_geoparquet_flag_applies_to_single_and_multiple_tables() {
    use parquet::file::reader::{FileReader, SerializedFileReader};
    let table = "  filter: 'natural=tree'\n  geometry:\n    node: true\n    way: false\n    relation: false\n  columns: []\n";
    for multiple in [false, true] {
        let yaml = if multiple {
            format!(
                "tables:\n  trees:\n{}  trees_copy:\n{}",
                table
                    .lines()
                    .map(|line| format!("  {line}\n"))
                    .collect::<String>(),
                table
                    .lines()
                    .map(|line| format!("  {line}\n"))
                    .collect::<String>()
            )
        } else {
            format!("table:\n  name: trees\n{table}")
        };
        let dir = tempfile::tempdir().unwrap();
        let filters = dir.path().join("filters.yaml");
        std::fs::write(&filters, yaml).unwrap();
        let output = dir
            .path()
            .join(if multiple { "tables" } else { "trees.parquet" });
        let result = Command::new(env!("CARGO_BIN_EXE_cosmo"))
            .arg("convert")
            .arg("--input")
            .arg(fixture_path())
            .arg("--filters")
            .arg(&filters)
            .arg("--output")
            .arg(&output)
            .args([
                "--format",
                "parquet",
                "--geoparquet-version",
                "1.1.0",
                "--all-tags",
                "--node-cache-mode",
                "memory",
            ])
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let paths = if multiple {
            vec![
                output.join("trees.parquet"),
                output.join("trees_copy.parquet"),
            ]
        } else {
            vec![output]
        };
        for path in paths {
            let reader = SerializedFileReader::new(std::fs::File::open(path).unwrap()).unwrap();
            let metadata = reader.metadata().file_metadata();
            assert!(metadata.num_rows() > 0);
            assert_eq!(metadata.schema_descr().column(0).logical_type_ref(), None);
            let geo = metadata
                .key_value_metadata()
                .unwrap()
                .iter()
                .find(|kv| kv.key == "geo")
                .unwrap();
            let geo: Value = serde_json::from_str(geo.value.as_ref().unwrap()).unwrap();
            assert_eq!(geo["version"], "1.1.0");
            assert_eq!(
                geo["columns"]["geometry"]["geometry_types"],
                serde_json::json!(["Point"])
            );
            assert!(metadata
                .schema_descr()
                .columns()
                .iter()
                .any(|col| col.name() == "properties"));
        }
    }
}

#[test]
fn mmap_cache_errors_on_small_size() {
    let filters = r#"
table:
  name: lanes
  filter: 'lanes'
  geometry:
    node: false
    way: "linestring"
    relation: false
  columns:
    - name: "lanes"
      source: "tag:lanes"
      type: "string"
"#;
    let stderr = run_cosmo_expect_failure(
        filters,
        &[
            "--node-cache-mode",
            "mmap",
            "--node-cache-max-nodes",
            "1000",
        ],
    );
    assert!(
        stderr.contains("exceeds node_cache_max_nodes"),
        "unexpected stderr: {stderr}"
    );
}

// =============================================================================
// Feature Parsing Helpers
// =============================================================================

fn parse_features(lines: &[String]) -> Vec<Value> {
    lines
        .iter()
        .map(|line| serde_json::from_str(line).expect("valid GeoJSON feature"))
        .collect()
}

fn geometry_type(feature: &Value) -> &str {
    feature["geometry"]["type"]
        .as_str()
        .expect("geometry.type should be a string")
}

fn get_property<'a>(feature: &'a Value, key: &str) -> Option<&'a Value> {
    feature["properties"].get(key)
}

fn get_osm_id(feature: &Value) -> Option<&str> {
    get_property(feature, "osm_id").and_then(|v| v.as_str())
}

// =============================================================================
// Geometry Mode Tests
// =============================================================================

#[test]
fn closed_way_centroid_outputs_only_points() {
    // This test verifies that when closed_way: centroid is set,
    // buildings (closed ways) are converted to Point geometries.
    let filters = r#"
table:
  name: buildings
  filter: 'building'
  geometry:
    node: false
    way: centroid
    closed_way: centroid
    relation: false
  columns:
    - name: osm_id
      source: meta:id
      type: string
    - name: name
      source: tag:name
      type: string
"#;
    let lines = run_cosmo(filters);
    let features = parse_features(&lines);

    assert!(!features.is_empty(), "should extract some buildings");

    // ALL features should be Points (from centroid conversion)
    let non_point_features: Vec<_> = features
        .iter()
        .filter(|f| geometry_type(f) != "Point")
        .collect();

    assert!(
        non_point_features.is_empty(),
        "closed_way: centroid should produce only Points, but found {} non-Point features: {:?}",
        non_point_features.len(),
        non_point_features
            .iter()
            .map(|f| format!(
                "osm_id={} type={}",
                get_osm_id(f).unwrap_or("?"),
                geometry_type(f)
            ))
            .collect::<Vec<_>>()
    );
}

#[test]
fn closed_way_polygon_outputs_polygons() {
    // This test verifies that when closed_way: polygon is set (default),
    // buildings are output as Polygon geometries.
    let filters = r#"
table:
  name: buildings
  filter: 'building'
  geometry:
    node: false
    way: linestring
    closed_way: polygon
    relation: false
  columns:
    - name: osm_id
      source: meta:id
      type: string
"#;
    let lines = run_cosmo(filters);
    let features = parse_features(&lines);

    assert!(!features.is_empty(), "should extract some buildings");

    // ALL features should be Polygons
    let non_polygon_features: Vec<_> = features
        .iter()
        .filter(|f| geometry_type(f) != "Polygon")
        .collect();

    assert!(
        non_polygon_features.is_empty(),
        "closed_way: polygon should produce only Polygons, but found {} non-Polygon features",
        non_polygon_features.len()
    );
}

#[test]
fn closed_way_polygon_with_open_ways_disabled_still_outputs_polygons() {
    // Regression for issue #1: `way: false` combined with `closed_way: polygon`
    // must still emit closed-way polygons instead of an empty file.
    let filters = r#"
table:
  name: buildings
  filter: 'building'
  geometry:
    node: false
    way: false
    closed_way: polygon
    relation: false
  columns:
    - name: osm_id
      source: meta:id
      type: string
"#;
    let lines = run_cosmo(filters);
    let features = parse_features(&lines);

    assert!(
        !features.is_empty(),
        "way: false with closed_way: polygon should still extract closed-way polygons"
    );

    let non_polygon_features: Vec<_> = features
        .iter()
        .filter(|f| geometry_type(f) != "Polygon")
        .collect();

    assert!(
        non_polygon_features.is_empty(),
        "all emitted features should be Polygons, found {} non-Polygon",
        non_polygon_features.len()
    );
}

#[test]
fn way_linestring_outputs_linestrings() {
    // Open ways (like roads) with way: linestring should output LineStrings
    let filters = r#"
table:
  name: roads
  filter: 'highway'
  geometry:
    node: false
    way: linestring
    closed_way: linestring
    relation: false
  columns:
    - name: osm_id
      source: meta:id
      type: string
"#;
    let lines = run_cosmo(filters);
    let features = parse_features(&lines);

    assert!(!features.is_empty(), "should extract some roads");

    // Should have LineStrings (open ways remain LineStrings)
    let linestring_count = features
        .iter()
        .filter(|f| geometry_type(f) == "LineString")
        .count();

    assert!(
        linestring_count > 0,
        "way: linestring should produce some LineString features"
    );
}

// =============================================================================
// Single-Table Tests
// =============================================================================

#[test]
fn single_table_no_duplicates() {
    // A single table should never produce duplicate osm_ids for the same geometry type
    let filters = r#"
table:
  name: restaurants
  filter: 'amenity=restaurant'
  geometry:
    node: true
    way: centroid
    closed_way: centroid
    relation: false
  columns:
    - name: osm_id
      source: meta:id
      type: string
"#;
    let lines = run_cosmo(filters);
    let features = parse_features(&lines);

    let osm_ids: Vec<&str> = features.iter().filter_map(get_osm_id).collect();
    let unique_ids: HashSet<&str> = osm_ids.iter().copied().collect();

    assert_eq!(
        osm_ids.len(),
        unique_ids.len(),
        "single table should not produce duplicate osm_ids"
    );
}

// =============================================================================
// Metadata Column Tests
// =============================================================================

#[test]
fn metadata_columns_are_populated() {
    let filters = r#"
table:
  name: pois
  filter: 'amenity=restaurant'
  geometry:
    node: true
    way: centroid
    closed_way: centroid
    relation: false
  columns:
    - name: osm_id
      source: meta:id
      type: string
    - name: version
      source: meta:version
      type: integer
    - name: timestamp
      source: meta:timestamp
      type: string
"#;
    let lines = run_cosmo(filters);
    let features = parse_features(&lines);

    assert!(!features.is_empty(), "should extract some restaurants");

    // Check that metadata columns are populated
    for feature in &features {
        let osm_id = get_property(feature, "osm_id");
        let version = get_property(feature, "version");
        let timestamp = get_property(feature, "timestamp");

        assert!(
            osm_id.is_some() && !osm_id.unwrap().is_null(),
            "osm_id should be populated"
        );
        assert!(
            version.is_some() && !version.unwrap().is_null(),
            "version should be populated for feature with osm_id {osm_id:?}"
        );
        assert!(
            timestamp.is_some() && !timestamp.unwrap().is_null(),
            "timestamp should be populated for feature with osm_id {osm_id:?}"
        );
    }
}

#[test]
fn metadata_id_matches_osm_id_column() {
    let filters = r#"
table:
  name: pois
  filter: 'amenity'
  geometry:
    node: true
    way: false
    relation: false
  columns:
    - name: osm_id
      source: meta:id
      type: string
"#;
    let lines = run_cosmo(filters);
    let features = parse_features(&lines);

    assert!(!features.is_empty(), "should extract some amenities");

    // All osm_ids should be valid integers (as strings)
    for feature in &features {
        let osm_id = get_property(feature, "osm_id")
            .and_then(|v| v.as_str())
            .expect("osm_id should be a string");

        assert!(
            osm_id.parse::<i64>().is_ok(),
            "osm_id '{osm_id}' should be a valid integer"
        );
    }
}

#[test]
fn metadata_timestamp_filter_excludes_future_features() {
    let filters = r#"
table:
  name: pois
  filter: 'amenity=restaurant & meta:timestamp>"2999-01-01T00:00:00Z"'
  geometry:
    node: true
    way: centroid
    closed_way: centroid
    relation: false
  columns:
    - name: osm_id
      source: meta:id
      type: string
"#;
    let lines = run_cosmo(filters);
    assert!(
        lines.is_empty(),
        "future timestamp filter should exclude all fixture restaurants"
    );
}

#[test]
fn metadata_version_filter_keeps_versioned_features() {
    let baseline = r#"
table:
  name: pois
  filter: 'amenity=restaurant'
  geometry:
    node: true
    way: centroid
    closed_way: centroid
    relation: false
  columns:
    - name: osm_id
      source: meta:id
      type: string
"#;
    let filtered = r#"
table:
  name: pois
  filter: 'amenity=restaurant & meta:version>=1'
  geometry:
    node: true
    way: centroid
    closed_way: centroid
    relation: false
  columns:
    - name: osm_id
      source: meta:id
      type: string
"#;
    let baseline_lines = run_cosmo(baseline);
    let filtered_lines = run_cosmo(filtered);
    assert!(
        !baseline_lines.is_empty(),
        "fixture should contain restaurant amenities"
    );
    assert_eq!(filtered_lines.len(), baseline_lines.len());
}

#[test]
fn metadata_type_filter_matches_nodes() {
    let baseline = r#"
table:
  name: trees
  filter: 'natural=tree'
  geometry:
    node: true
    way: false
    relation: false
  columns:
    - name: osm_id
      source: meta:id
      type: string
"#;
    let filtered = r#"
table:
  name: trees
  filter: 'natural=tree & meta:type=node'
  geometry:
    node: true
    way: false
    relation: false
  columns:
    - name: osm_id
      source: meta:id
      type: string
"#;
    assert_eq!(run_cosmo(filtered).len(), run_cosmo(baseline).len());
}

#[test]
fn metadata_visible_filter_matches_visible_fixture_features() {
    let filters = r#"
table:
  name: trees
  filter: 'natural=tree & meta:visible=true'
  geometry:
    node: true
    way: false
    relation: false
  columns:
    - name: visible
      source: meta:visible
"#;
    let lines = run_cosmo(filters);
    let features = parse_features(&lines);
    assert!(!features.is_empty(), "fixture should contain visible trees");
    assert!(features.iter().all(|feature| {
        get_property(feature, "visible") == Some(&Value::String("true".to_string()))
    }));
}

#[test]
fn const_column_sources_emit_typed_values() {
    let filters = r#"
table:
  name: trees
  filter: 'natural=tree'
  geometry:
    node: true
    way: false
    relation: false
  columns:
    - name: source
      source: const:cosmo
      type: string
    - name: priority
      source: const:7
      type: integer
    - name: score
      source: const:2.5
      type: float
    - name: payload
      source: 'const:{"kind":"fixed"}'
      type: json
"#;
    let lines = run_cosmo(filters);
    let features = parse_features(&lines);
    let first = features.first().expect("fixture should contain trees");

    assert_eq!(
        get_property(first, "source"),
        Some(&Value::String("cosmo".to_string()))
    );
    assert_eq!(
        get_property(first, "priority"),
        Some(&Value::Number(7.into()))
    );
    assert_eq!(
        get_property(first, "score").and_then(Value::as_f64),
        Some(2.5)
    );
    assert_eq!(
        get_property(first, "payload").and_then(|value| value.get("kind")),
        Some(&Value::String("fixed".to_string()))
    );
}

// =============================================================================
// DSL Filter Tests
// =============================================================================

#[test]
fn dsl_filter_with_or_operator() {
    let filters = r#"
table:
  name: food
  filter: 'amenity=restaurant | amenity=cafe'
  geometry:
    node: true
    way: false
    relation: false
  columns:
    - name: osm_id
      source: meta:id
      type: string
    - name: amenity
      source: tag:amenity
      type: string
"#;
    let lines = run_cosmo(filters);
    let features = parse_features(&lines);

    assert!(!features.is_empty(), "should extract restaurants or cafes");

    // All features should have amenity=restaurant or amenity=cafe
    for feature in &features {
        let amenity = get_property(feature, "amenity")
            .and_then(|v| v.as_str())
            .expect("amenity should be present");

        assert!(
            amenity == "restaurant" || amenity == "cafe",
            "amenity should be 'restaurant' or 'cafe', got '{amenity}'"
        );
    }
}

#[test]
fn dsl_filter_with_and_operator() {
    let filters = r#"
table:
  name: named_restaurants
  filter: 'amenity=restaurant & name'
  geometry:
    node: true
    way: centroid
    closed_way: centroid
    relation: false
  columns:
    - name: osm_id
      source: meta:id
      type: string
    - name: name
      source: tag:name
      type: string
"#;
    let lines = run_cosmo(filters);
    let features = parse_features(&lines);

    // All features should have a name
    for feature in &features {
        let name = get_property(feature, "name");
        assert!(
            name.is_some() && !name.unwrap().is_null(),
            "all features should have a name (filter requires it)"
        );
    }
}

#[test]
fn dsl_filter_with_pipe_separated_values() {
    // Note: shops in the fixture are mostly closed ways (buildings), not nodes
    let filters = r#"
table:
  name: shops
  filter: 'shop=bakery|books|florist'
  geometry:
    node: true
    way: centroid
    closed_way: centroid
    relation: false
  columns:
    - name: osm_id
      source: meta:id
      type: string
    - name: shop
      source: tag:shop
      type: string
"#;
    let lines = run_cosmo(filters);
    let features = parse_features(&lines);

    assert!(
        !features.is_empty(),
        "should find bakery, books, or florist shops"
    );

    // All features should have shop in the allowed values
    for feature in &features {
        let shop = get_property(feature, "shop")
            .and_then(|v| v.as_str())
            .expect("shop should be present");

        assert!(
            shop == "bakery" || shop == "books" || shop == "florist",
            "shop should be 'bakery', 'books', or 'florist', got '{shop}'"
        );
    }
}

// =============================================================================
// Regression Tests - Bugs Found in Production
// =============================================================================

#[test]
fn missing_closed_way_defaults_to_polygon() {
    // REGRESSION TEST: When closed_way is not specified, it defaults to polygon.
    // This test verifies the DEFAULT behavior so we know what to expect.
    let filters = r#"
table:
  name: buildings
  filter: 'building'
  geometry:
    node: false
    way: centroid
    # closed_way NOT specified - defaults to polygon!
    relation: false
  columns:
    - name: osm_id
      source: meta:id
      type: string
"#;
    let lines = run_cosmo(filters);
    let features = parse_features(&lines);

    assert!(!features.is_empty(), "should extract some buildings");

    // Without closed_way specified, closed ways become Polygons (the default)
    let polygon_count = features
        .iter()
        .filter(|f| geometry_type(f) == "Polygon")
        .count();

    assert!(
        polygon_count > 0,
        "closed_way defaults to polygon, so we should see Polygon features"
    );
}

#[test]
fn pois_annotated_yaml_integration() {
    // Integration test using the actual pois_annotated.yaml config file.
    // This is the config that originally exposed the bugs.
    let filters_path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("examples")
        .join("pois_annotated.yaml");

    let exe = env!("CARGO_BIN_EXE_cosmo");

    let output = Command::new(exe)
        .arg("convert")
        .arg("--input")
        .arg(fixture_path())
        .arg("--output")
        .arg("-")
        .arg("--format")
        .arg("geojsonl")
        .arg("--filters")
        .arg(&filters_path)
        .arg("--node-cache-mode")
        .arg("memory")
        .output()
        .expect("run cosmo");

    assert!(output.status.success(), "cosmo should succeed");

    let stdout = String::from_utf8_lossy(&output.stdout);
    let lines: Vec<String> = stdout
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| l.to_string())
        .collect();

    let features = parse_features(&lines);
    assert!(!features.is_empty(), "should extract POIs");

    // Count geometry types
    let point_count = features
        .iter()
        .filter(|f| geometry_type(f) == "Point")
        .count();
    let polygon_count = features
        .iter()
        .filter(|f| geometry_type(f) == "Polygon")
        .count();

    // Document current behavior - we expect both Points and Polygons
    // because pois_localized doesn't have closed_way: centroid
    println!(
        "pois_annotated.yaml output: {} Points, {} Polygons, {} total",
        point_count,
        polygon_count,
        features.len()
    );

    // This is a documentation test - if the YAML is fixed, this will need updating
    // Currently: pois has closed_way: centroid, pois_localized defaults to polygon
    // So we expect both geometry types
}

// =============================================================================
// Mapping Tests
// =============================================================================

#[test]
fn all_tags_flag_includes_tags_object() {
    // Test that --all-tags flag adds a "tags" object to properties
    let filters = r#"
table:
  name: amenities
  filter: 'amenity'
  geometry:
    node: true
    way: false
    relation: false
  columns:
    - name: osm_id
      source: meta:id
      type: string
"#;
    let filters_path = write_temp_filters(filters);
    let exe = env!("CARGO_BIN_EXE_cosmo");

    let output = Command::new(exe)
        .arg("convert")
        .arg("--input")
        .arg(fixture_path())
        .arg("--output")
        .arg("-")
        .arg("--format")
        .arg("geojsonl")
        .arg("--filters")
        .arg(&filters_path)
        .arg("--node-cache-mode")
        .arg("memory")
        .arg("--all-tags")
        .output()
        .expect("run cosmo");

    let _ = std::fs::remove_file(&filters_path);

    assert!(output.status.success(), "cosmo should succeed");

    let stdout = String::from_utf8_lossy(&output.stdout);
    let lines: Vec<String> = stdout
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| l.to_string())
        .collect();

    let features = parse_features(&lines);
    assert!(!features.is_empty(), "should extract some amenities");

    // With --all-tags, every feature should have a "tags" object in properties
    for feature in &features {
        let tags = get_property(feature, "tags");
        assert!(
            tags.is_some() && tags.unwrap().is_object(),
            "with --all-tags, properties should contain a 'tags' object"
        );

        // The tags object should contain the amenity key
        let tags_obj = tags.unwrap().as_object().unwrap();
        assert!(
            tags_obj.contains_key("amenity"),
            "tags object should contain 'amenity' key"
        );
    }
}

#[test]
fn geojson_output_is_valid_feature_collection() {
    let filters = r#"
table:
  name: trees
  filter: 'natural=tree'
  geometry:
    node: true
    way: false
    relation: false
  columns:
    - name: "id"
      source: "meta:id"
      type: "integer"
"#;
    let mut output_path = std::env::temp_dir();
    let pid = std::process::id();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    output_path.push(format!("cosmo_test_{pid}_{nanos}.geojson"));

    run_cosmo_to_file(filters, "geojson", &output_path);

    let content = std::fs::read_to_string(&output_path).expect("read geojson");
    let _ = std::fs::remove_file(&output_path);

    let geojson: Value = serde_json::from_str(&content).expect("valid JSON");

    // Verify it's a FeatureCollection
    assert_eq!(
        geojson["type"].as_str(),
        Some("FeatureCollection"),
        "should be a FeatureCollection"
    );

    // Verify it has features array
    assert!(geojson["features"].is_array(), "should have features array");

    let features = geojson["features"].as_array().unwrap();
    assert!(!features.is_empty(), "should have features");

    // Verify each feature has required GeoJSON properties
    for feature in features {
        assert_eq!(
            feature["type"].as_str(),
            Some("Feature"),
            "each element should be a Feature"
        );
        assert!(feature["geometry"].is_object(), "should have geometry");
        assert!(feature["properties"].is_object(), "should have properties");
    }
}

#[test]
fn empty_filter_matches_nothing() {
    // An impossible filter should produce no output
    let filters = r#"
table:
  name: impossible
  filter: 'nonexistent_tag_xyz123=impossible_value_abc789'
  geometry:
    node: true
    way: false
    relation: false
  columns:
    - name: osm_id
      source: meta:id
      type: string
"#;
    let lines = run_cosmo(filters);
    assert!(lines.is_empty(), "impossible filter should match nothing");
}

#[test]
fn tag_exists_filter_works() {
    // Filter for "just tag exists" (no value constraint)
    let filters = r#"
table:
  name: named
  filter: 'name'
  geometry:
    node: true
    way: false
    relation: false
  columns:
    - name: osm_id
      source: meta:id
      type: string
    - name: name
      source: tag:name
      type: string
"#;
    let lines = run_cosmo(filters);
    let features = parse_features(&lines);

    assert!(!features.is_empty(), "should find nodes with names");

    // All features should have a name
    for feature in &features {
        let name = get_property(feature, "name");
        assert!(
            name.is_some() && !name.unwrap().is_null(),
            "all features should have a name (filter requires tag exists)"
        );
    }
}

#[test]
fn nodes_only_mode_skips_ways() {
    // When both way and closed_way are disabled, we should only get nodes even
    // if ways match the filter. (closed_way: false is required because
    // closed_way governs closed ways independently of the open-way setting.)
    let filters = r#"
table:
  name: amenities
  filter: 'amenity'
  geometry:
    node: true
    way: false
    closed_way: false
    relation: false
  columns:
    - name: osm_id
      source: meta:id
      type: string
"#;
    let lines = run_cosmo(filters);
    let features = parse_features(&lines);

    assert!(!features.is_empty(), "should find amenity nodes");

    // All features should be Points (from nodes only)
    for feature in &features {
        assert_eq!(
            geometry_type(feature),
            "Point",
            "with way: false and closed_way: false, all features should be Points"
        );
    }
}

// =============================================================================
// Mapping Tests
// =============================================================================

#[test]
fn mapping_column_is_populated() {
    let filters = r#"
mappings:
  poi_type:
    rules:
      - match: 'amenity=restaurant'
        value: dining
      - match: 'amenity=cafe'
        value: coffee
      - match: 'shop'
        value: retail
    default: other

table:
  name: pois
  filter: 'amenity=restaurant | amenity=cafe | shop'
  geometry:
    node: true
    way: false
    relation: false
  columns:
    - name: osm_id
      source: meta:id
      type: string
    - name: category
      source: mapping:poi_type
      type: string
"#;
    let lines = run_cosmo(filters);
    let features = parse_features(&lines);

    assert!(!features.is_empty(), "should extract some POIs");

    // All features should have a category from the mapping
    let valid_categories = ["dining", "coffee", "retail", "other"];
    for feature in &features {
        let category = get_property(feature, "category")
            .and_then(|v| v.as_str())
            .expect("category should be present");

        assert!(
            valid_categories.contains(&category),
            "category should be one of {valid_categories:?}, got '{category}'"
        );
    }
}

// =============================================================================
// Relation / Multipolygon Tests
// =============================================================================

#[test]
fn relation_multipolygon_outputs_polygons() {
    // r7702932 is a building with outer + inner (hole)
    let yaml = r#"
tables:
  buildings:
    filter: "building"
    geometry:
      node: false
      way: false
      closed_way: false
      relation: true
    columns:
      - name: name
        source: "tag:name"
      - name: building
        source: "tag:building"
"#;
    let lines = run_cosmo(yaml);
    assert!(
        !lines.is_empty(),
        "should extract at least one multipolygon relation"
    );

    for line in &lines {
        let feature: Value = serde_json::from_str(line).expect("valid JSON");
        let geom_type = feature["geometry"]["type"].as_str().unwrap();
        assert!(
            geom_type == "Polygon" || geom_type == "MultiPolygon",
            "relation geometry should be Polygon or MultiPolygon, got {geom_type}"
        );
    }
}

#[test]
fn relation_with_inner_ring_has_hole() {
    // r7702932: Mountain Courtyard Apartments — outer ring + inner courtyard
    let yaml = r#"
tables:
  buildings:
    filter: "building=apartments"
    geometry:
      node: false
      way: false
      closed_way: false
      relation: true
    columns:
      - name: name
        source: "tag:name"
"#;
    let lines = run_cosmo(yaml);
    assert_eq!(
        lines.len(),
        1,
        "should match exactly one apartments relation"
    );

    let feature: Value = serde_json::from_str(&lines[0]).expect("valid JSON");
    let geom = &feature["geometry"];
    assert_eq!(geom["type"].as_str().unwrap(), "Polygon");

    let coords = geom["coordinates"].as_array().unwrap();
    assert!(
        coords.len() >= 2,
        "polygon should have exterior + at least one interior ring (hole), got {} ring(s)",
        coords.len()
    );
}

#[test]
fn relation_default_false_skips_relations() {
    // Default geometry config has relation: false.
    let yaml = r#"
tables:
  buildings:
    filter: "building"
    geometry:
      node: false
      way: false
      closed_way: false
    columns:
      - name: name
        source: "tag:name"
"#;
    let lines = run_cosmo(yaml);
    // With node, way, and closed_way all disabled and relation defaulting to false,
    // nothing should match
    assert!(
        lines.is_empty(),
        "with all geometry modes disabled (relation defaults to false), no output expected"
    );
}

#[test]
fn relation_multi_way_outer_ring_assembles() {
    // r13211139: natural=water with 2 outer ways forming one ring
    let yaml = r#"
tables:
  water:
    filter: "natural=water"
    geometry:
      node: false
      way: false
      closed_way: false
      relation: true
    columns:
      - name: natural
        source: "tag:natural"
"#;
    let lines = run_cosmo(yaml);
    assert_eq!(lines.len(), 1, "should match exactly one water relation");

    let feature: Value = serde_json::from_str(&lines[0]).expect("valid JSON");
    let geom_type = feature["geometry"]["type"].as_str().unwrap();
    // Two outer ways should be assembled into a single polygon ring
    assert_eq!(
        geom_type, "Polygon",
        "two-way outer ring should assemble into a Polygon"
    );
}

#[test]
fn relation_metadata_is_populated() {
    let yaml = r#"
tables:
  buildings:
    filter: "building=apartments"
    geometry:
      node: false
      way: false
      closed_way: false
      relation: true
    columns:
      - name: name
        source: "tag:name"
      - name: osm_id
        source: "meta:id"
"#;
    let lines = run_cosmo(yaml);
    assert_eq!(lines.len(), 1);

    let feature: Value = serde_json::from_str(&lines[0]).expect("valid JSON");
    let props = &feature["properties"];
    assert_eq!(
        props["name"].as_str().unwrap(),
        "Mountain Courtyard Apartments"
    );
    // Relation ID should be populated from metadata
    let osm_id = props["osm_id"].as_str().unwrap();
    assert_eq!(osm_id, "7702932");
}

#[test]
fn incomplete_relation_is_skipped_without_inventing_a_closing_edge() {
    // r13211173 has an open outer way. It must not be closed synthetically.
    let lines = run_cosmo(
        r#"
 tables:
   pedestrian:
     filter: 'meta:id=13211173'
     geometry:
       node: false
       way: false
       closed_way: false
       relation: true
     columns:
       - name: osm_id
         source: meta:id
 "#,
    );
    assert!(lines.is_empty(), "an incomplete relation must be skipped");
}

#[test]
fn selected_relation_keeps_metadata_refs_and_multiple_table_output() {
    let dir = tempfile::tempdir().unwrap();
    run_cosmo_to_file(
        r#"
tables:
  first:
    filter: 'building=apartments & meta:id=7702932 & meta:type=relation'
    geometry: {node: false, way: false, closed_way: false, relation: true}
    columns:
      - {name: osm_id, source: 'meta:id', type: integer}
      - {name: refs, source: refs, type: json}
      - {name: table_name, source: 'const:first'}
  second:
    filter: 'meta:id=7702932'
    geometry: {node: false, way: false, closed_way: false, relation: true}
    columns:
      - {name: osm_id, source: 'meta:id', type: integer}
      - {name: refs, source: refs, type: json}
      - {name: table_name, source: 'const:second'}
"#,
        "geojsonl",
        dir.path(),
    );
    let lines: Vec<String> = ["first", "second"]
        .iter()
        .flat_map(|table| {
            std::fs::read_to_string(dir.path().join(format!("{table}.geojsonl")))
                .unwrap()
                .lines()
                .map(str::to_owned)
                .collect::<Vec<_>>()
        })
        .collect();
    let features = parse_features(&lines);
    assert_eq!(features.len(), 2);
    assert_eq!(features[0]["geometry"], features[1]["geometry"]);
    for feature in &features {
        assert_eq!(feature["properties"]["osm_id"], 7702932);
        assert!(!feature["properties"]["refs"].as_array().unwrap().is_empty());
        assert_eq!(feature["geometry"]["type"], "Polygon");
    }
    let names: HashSet<_> = features
        .iter()
        .map(|f| f["properties"]["table_name"].as_str().unwrap())
        .collect();
    assert_eq!(names, HashSet::from(["first", "second"]));
}

#[test]
fn rejected_relation_is_reported_once_across_selecting_tables() {
    let filters = r#"
tables:
  first:
    filter: 'meta:id=13211173'
    geometry: {node: false, way: false, closed_way: false, relation: true}
    columns: []
  second:
    filter: 'meta:id=13211173'
    geometry: {node: false, way: false, closed_way: false, relation: true}
    columns: []
"#;
    let mut file = tempfile::NamedTempFile::new().unwrap();
    std::io::Write::write_all(&mut file, filters.as_bytes()).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_cosmo"))
        .arg("convert")
        .arg("--input")
        .arg(fixture_path())
        .arg("--output")
        .arg(dir.path())
        .args(["--format", "geojsonl", "--node-cache-mode", "memory"])
        .arg("--filters")
        .arg(file.path())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    for table in ["first", "second"] {
        assert!(std::fs::read(dir.path().join(format!("{table}.geojsonl")))
            .unwrap()
            .is_empty());
    }
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("Skipped 1 relation(s): unclosed ring"),
        "{stderr}"
    );
    assert!(!stderr.contains("Skipped 2 relation(s)"), "{stderr}");
}

/// `fixture/missing_node.osm.pbf`: way 10 references nodes 1, 2, 3, 4 and
/// way 11 references nodes 4, 5, 400, 700. Nodes 3 and 400 are not in the
/// file; node 5 really is at lat 0, lon 0. Under `--missing-nodes shorten`
/// both ways are written from the nodes that were found.
#[test]
fn missing_way_nodes_are_dropped_the_same_way_by_every_node_cache() {
    let filters_path = write_temp_filters(
        r#"
tables:
  roads:
    filter: 'highway'
    geometry: {node: false, way: linestring, closed_way: linestring, relation: false}
    columns:
      - {name: osm_id, source: 'meta:id', type: integer}
"#,
    );
    let input = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("fixture")
        .join("missing_node.osm.pbf");

    let run = |mode: &str| -> Vec<Value> {
        let output = Command::new(env!("CARGO_BIN_EXE_cosmo"))
            .arg("convert")
            .arg("--input")
            .arg(&input)
            .arg("--output")
            .arg("-")
            .args(["--format", "geojsonl", "--node-cache-mode", mode])
            .args(["--node-cache-max-nodes", "1000"])
            .args(["--missing-nodes", "shorten"])
            .arg("--filters")
            .arg(&filters_path)
            .output()
            .expect("run cosmo");
        assert!(
            output.status.success(),
            "cosmo failed in {mode} mode: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let lines: Vec<String> = String::from_utf8_lossy(&output.stdout)
            .lines()
            .filter(|line| !line.trim().is_empty())
            .map(str::to_string)
            .collect();
        let mut features = parse_features(&lines);
        features.sort_by_key(|feature| feature["properties"]["osm_id"].as_i64());
        features
    };

    let memory = run("memory");
    let sparse = run("sparse");
    let dense = run("dense");
    let _ = std::fs::remove_file(&filters_path);

    assert_eq!(memory.len(), 2);
    assert_eq!(
        memory[0]["geometry"]["coordinates"],
        serde_json::json!([[-111.89, 40.76], [-111.891, 40.761], [-111.893, 40.763]]),
        "the missing node must be dropped, not placed at 0,0"
    );
    assert_eq!(
        memory[1]["geometry"]["coordinates"],
        serde_json::json!([[-111.893, 40.763], [0.0, 0.0], [-111.894, 40.764]]),
        "a node stored at 0,0 must be kept"
    );
    assert_eq!(sparse, memory, "sparse differs from memory");
    assert_eq!(dense, memory, "dense differs from memory");
}
