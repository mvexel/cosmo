use serde_json::Value;
use std::collections::HashSet;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;
use tempfile::NamedTempFile;

// =============================================================================
// Test Helpers
// =============================================================================

fn fixture_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("fixture")
        .join("library_square.osm.pbf")
}

fn write_temp_filters(contents: &str) -> NamedTempFile {
    let mut file = NamedTempFile::with_suffix(".yaml").expect("create temp filter file");
    file.write_all(contents.as_bytes())
        .expect("write filters yaml");
    file
}

fn run_cosmo(filters_yaml: &str) -> Vec<String> {
    let filters_file = write_temp_filters(filters_yaml);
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
        .arg(filters_file.path())
        .arg("--node-cache-mode")
        .arg("memory")
        .output()
        .expect("run cosmo");

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        panic!("cosmo failed: {}", stderr);
    }

    let stdout = String::from_utf8_lossy(&output.stdout);
    stdout
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| line.to_string())
        .collect()
}

fn run_cosmo_to_file(filters_yaml: &str, format: &str, output_path: &Path) {
    let filters_file = write_temp_filters(filters_yaml);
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
        .arg(filters_file.path())
        .arg("--node-cache-mode")
        .arg("memory")
        .output()
        .expect("run cosmo");

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        panic!("cosmo failed: {}", stderr);
    }
}

fn run_cosmo_expect_failure(filters_yaml: &str, args: &[&str]) -> String {
    let filters_file = write_temp_filters(filters_yaml);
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
        .arg(filters_file.path())
        .args(args)
        .output()
        .expect("run cosmo");

    assert!(!output.status.success(), "expected failure");
    String::from_utf8_lossy(&output.stderr).to_string()
}

#[test]
fn extracts_tree_nodes() {
    let filters = r#"
table:
  name: trees
  filter:
    tag: "natural"
    value: "tree"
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
  filter:
    tag: "lanes"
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
fn writes_parquet_output() {
    let filters = r#"
table:
  name: lanes
  filter:
    tag: "lanes"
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
    let _ = std::fs::remove_file(&output_path);
}

#[test]
fn mmap_cache_errors_on_small_size() {
    let filters = r#"
table:
  name: lanes
  filter:
    tag: "lanes"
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
        stderr.contains("exceeds node_cache_max_nodes")
            || stderr.contains("exceeds dense node limit"),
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
            "version should be populated for feature with osm_id {:?}",
            osm_id
        );
        assert!(
            timestamp.is_some() && !timestamp.unwrap().is_null(),
            "timestamp should be populated for feature with osm_id {:?}",
            osm_id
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
            "osm_id '{}' should be a valid integer",
            osm_id
        );
    }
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
            "amenity should be 'restaurant' or 'cafe', got '{}'",
            amenity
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
            "shop should be 'bakery', 'books', or 'florist', got '{}'",
            shop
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
    let filters_file = write_temp_filters(filters);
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
        .arg(filters_file.path())
        .arg("--node-cache-mode")
        .arg("memory")
        .arg("--all-tags")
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
  filter:
    tag: "natural"
    value: "tree"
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
    // When way: false, we should only get nodes even if ways match the filter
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
    let lines = run_cosmo(filters);
    let features = parse_features(&lines);

    assert!(!features.is_empty(), "should find amenity nodes");

    // All features should be Points (from nodes only)
    for feature in &features {
        assert_eq!(
            geometry_type(feature),
            "Point",
            "with way: false, all features should be Points"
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
            "category should be one of {:?}, got '{}'",
            valid_categories,
            category
        );
    }
}

// =============================================================================
// Relations (type=multipolygon / type=boundary)
// =============================================================================
//
// The fixture's area relations, as assembled:
// - 19968225 amenity=parking: one outer way and one inner way (a hole).
// - 13211139 natural=water: two outer ways joined into one ring.
// - 17883918 landuse=residential: many outer ways joined into one ring.
// - 19581309 solar panels: 15 separate outer rings.
// - 3172265, 7702932: building multipolygons.
// - 13211173 highway=pedestrian: its outer way is open, so it can't be
//   assembled and is skipped.

const PARKING: &str = "19968225";
const WATER: &str = "13211139";
const RESIDENTIAL: &str = "17883918";
const SOLAR: &str = "19581309";
const PEDESTRIAN: &str = "13211173";

/// Run cosmo on the fixture writing geojsonl to stdout, with `args` added;
/// returns the features and stderr.
fn run_cosmo_with_args(filters_yaml: &str, args: &[&str]) -> (Vec<Value>, String) {
    let filters_file = write_temp_filters(filters_yaml);
    let output = Command::new(env!("CARGO_BIN_EXE_cosmo"))
        .arg("convert")
        .arg("--input")
        .arg(fixture_path())
        .arg("--output")
        .arg("-")
        .arg("--format")
        .arg("geojsonl")
        .arg("--filters")
        .arg(filters_file.path())
        .args(args)
        .output()
        .expect("run cosmo");
    let stderr = String::from_utf8_lossy(&output.stderr).to_string();
    assert!(output.status.success(), "cosmo failed: {stderr}");
    let lines: Vec<String> = String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(str::to_string)
        .collect();
    (parse_features(&lines), stderr)
}

fn relation_table(filter: &str, closed_way: &str) -> String {
    format!(
        r#"
table:
  name: areas
  filter: '{filter}'
  geometry:
    node: false
    way: false
    closed_way: {closed_way}
    relation: true
  columns:
    - name: osm_id
      source: meta:id
    - name: name
      source: tag:name
"#
    )
}

fn ids_of(features: &[Value]) -> Vec<String> {
    let mut ids: Vec<String> = features
        .iter()
        .filter_map(get_osm_id)
        .map(str::to_string)
        .collect();
    ids.sort();
    ids
}

fn feature_by_id<'a>(features: &'a [Value], id: &str) -> &'a Value {
    features
        .iter()
        .find(|f| get_osm_id(f) == Some(id))
        .unwrap_or_else(|| panic!("no feature with osm_id {id}"))
}

/// Polygons of a MultiPolygon feature, each a list of rings of [lon, lat].
fn multipolygon_coords(feature: &Value) -> &Vec<Value> {
    assert_eq!(geometry_type(feature), "MultiPolygon");
    feature["geometry"]["coordinates"].as_array().unwrap()
}

/// Shoelace signed area of a ring of [lon, lat] pairs: positive when
/// counter-clockwise.
fn signed_area(ring: &Value) -> f64 {
    let pts: Vec<(f64, f64)> = ring
        .as_array()
        .unwrap()
        .iter()
        .map(|p| (p[0].as_f64().unwrap(), p[1].as_f64().unwrap()))
        .collect();
    pts.windows(2)
        .map(|w| w[0].0 * w[1].1 - w[1].0 * w[0].1)
        .sum::<f64>()
        / 2.0
}

#[test]
fn relation_with_inner_way_becomes_multipolygon_with_hole() {
    let (features, stderr) = run_cosmo_with_args(
        &relation_table("amenity=parking", "polygon"),
        &["--node-cache-mode", "memory"],
    );
    assert_eq!(ids_of(&features), vec![PARKING]);
    assert!(
        !stderr.contains("Relations:"),
        "no warning when all assembled: {stderr}"
    );
    let polygons = multipolygon_coords(&features[0]);
    assert_eq!(polygons.len(), 1);
    let rings = polygons[0].as_array().unwrap();
    assert_eq!(rings.len(), 2, "outer ring and one hole");
    for ring in rings {
        let pts = ring.as_array().unwrap();
        assert!(pts.len() >= 4);
        assert_eq!(pts.first(), pts.last(), "rings are closed");
    }
    // RFC 7946: exterior counter-clockwise, holes clockwise.
    assert!(signed_area(&rings[0]) > 0.0);
    assert!(signed_area(&rings[1]) < 0.0);
    assert!(signed_area(&rings[0]).abs() > signed_area(&rings[1]).abs());
}

#[test]
fn relation_outer_split_over_several_ways_is_joined() {
    let (features, _) = run_cosmo_with_args(
        &relation_table("natural=water", "polygon"),
        &["--node-cache-mode", "memory"],
    );
    assert_eq!(ids_of(&features), vec![WATER]);
    let polygons = multipolygon_coords(&features[0]);
    assert_eq!(polygons.len(), 1);
    assert_eq!(polygons[0].as_array().unwrap().len(), 1);

    let (features, _) = run_cosmo_with_args(
        &relation_table("landuse", "polygon"),
        &["--node-cache-mode", "memory"],
    );
    assert_eq!(ids_of(&features), vec![RESIDENTIAL]);
    assert_eq!(multipolygon_coords(&features[0]).len(), 1);
}

#[test]
fn relation_with_many_outer_rings_keeps_them_all() {
    let (features, _) = run_cosmo_with_args(
        &relation_table("generator:source=solar", "polygon"),
        &["--node-cache-mode", "memory"],
    );
    assert_eq!(ids_of(&features), vec![SOLAR]);
    assert_eq!(multipolygon_coords(&features[0]).len(), 15);
}

#[test]
fn unassemblable_relation_is_skipped_and_reported() {
    let (features, stderr) = run_cosmo_with_args(
        &relation_table("highway=pedestrian", "polygon"),
        &["--node-cache-mode", "memory"],
    );
    assert!(features.is_empty(), "the open outer way can't make a ring");
    assert!(
        stderr.contains("0 assembled, 1 skipped (unclosed ring: 1)"),
        "stderr: {stderr}"
    );
}

#[test]
fn all_assemblable_multipolygons_are_output_once_each() {
    let (features, stderr) = run_cosmo_with_args(
        &relation_table("type=multipolygon", "polygon"),
        &["--node-cache-mode", "memory"],
    );
    let ids = ids_of(&features);
    assert_eq!(
        ids,
        vec!["13211139", "17883918", "19581309", "19968225", "3172265", "7702932"]
    );
    assert!(!ids.contains(&PEDESTRIAN.to_string()));
    assert!(
        stderr.contains("6 assembled, 1 skipped"),
        "stderr: {stderr}"
    );
}

#[test]
fn non_area_relations_are_not_output() {
    // Routes, restrictions, stop areas, networks: none are areas.
    let (features, _) = run_cosmo_with_args(
        &relation_table(
            "type=route | type=restriction | type=public_transport",
            "polygon",
        ),
        &["--node-cache-mode", "memory"],
    );
    assert!(features.is_empty());
}

#[test]
fn relation_false_outputs_no_relations() {
    let filters = r#"
table:
  name: areas
  filter: 'type=multipolygon'
  geometry:
    node: false
    way: false
    relation: false
  columns:
    - name: osm_id
      source: meta:id
"#;
    let (features, stderr) = run_cosmo_with_args(filters, &["--node-cache-mode", "memory"]);
    assert!(features.is_empty());
    assert!(!stderr.contains("Relations:"), "no relation work at all");
}

#[test]
fn omitted_geometry_section_excludes_relations() {
    let filters = r#"
table:
  name: parking
  filter: 'amenity=parking'
  columns:
    - name: osm_id
      source: meta:id
"#;
    let (features, _) = run_cosmo_with_args(filters, &["--node-cache-mode", "memory"]);
    assert!(!features.is_empty(), "parking nodes and ways still match");
    assert!(!ids_of(&features).contains(&PARKING.to_string()));
    assert!(features.iter().all(|f| geometry_type(f) != "MultiPolygon"));
}

#[test]
fn geometry_section_without_relation_key_includes_relations() {
    // `relation` defaults to true once a geometry section is given.
    let filters = r#"
table:
  name: parking
  filter: 'amenity=parking'
  geometry:
    node: false
    way: false
  columns:
    - name: osm_id
      source: meta:id
"#;
    let (features, _) = run_cosmo_with_args(filters, &["--node-cache-mode", "memory"]);
    assert_eq!(ids_of(&features), vec![PARKING]);
}

#[test]
fn relation_centroid_mode_outputs_a_point_inside_the_relation_bbox() {
    let (features, _) = run_cosmo_with_args(
        &relation_table("amenity=parking", "centroid"),
        &["--node-cache-mode", "memory"],
    );
    assert_eq!(features.len(), 1);
    assert_eq!(geometry_type(&features[0]), "Point");
    let c = &features[0]["geometry"]["coordinates"];
    let (lon, lat) = (c[0].as_f64().unwrap(), c[1].as_f64().unwrap());
    assert!((-111.8879788..=-111.8856126).contains(&lon), "lon {lon}");
    assert!((40.7564873..=40.7583022).contains(&lat), "lat {lat}");
}

#[test]
fn relation_linestring_mode_outputs_every_ring_as_a_line() {
    let (features, _) = run_cosmo_with_args(
        &relation_table("amenity=parking", "linestring"),
        &["--node-cache-mode", "memory"],
    );
    assert_eq!(features.len(), 1);
    assert_eq!(geometry_type(&features[0]), "MultiLineString");
    let lines = features[0]["geometry"]["coordinates"].as_array().unwrap();
    assert_eq!(lines.len(), 2, "outer ring and hole");
}

#[test]
fn relation_columns_and_all_tags_are_filled() {
    let (features, _) = run_cosmo_with_args(
        &relation_table("amenity=parking", "polygon"),
        &["--node-cache-mode", "memory", "--all-tags"],
    );
    let parking = feature_by_id(&features, PARKING);
    let tags = get_property(parking, "tags")
        .and_then(Value::as_object)
        .unwrap();
    assert_eq!(
        tags.get("type").and_then(Value::as_str),
        Some("multipolygon")
    );
    assert_eq!(tags.get("amenity").and_then(Value::as_str), Some("parking"));
}

#[test]
fn relation_meta_columns_come_from_the_relation() {
    let filters = r#"
table:
  name: water
  filter: 'natural=water'
  geometry:
    node: false
    way: false
    relation: true
  columns:
    - name: osm_id
      source: meta:id
    - name: version
      source: meta:version
    - name: user
      source: meta:user
"#;
    let (features, _) = run_cosmo_with_args(filters, &["--node-cache-mode", "memory"]);
    let water = feature_by_id(&features, WATER);
    assert_eq!(
        get_property(water, "version").and_then(Value::as_str),
        Some("1")
    );
    assert_eq!(
        get_property(water, "user").and_then(Value::as_str),
        Some("mvexel")
    );
}

#[test]
fn relations_and_ways_share_a_table() {
    let filters = r#"
table:
  name: buildings
  filter: 'building'
  geometry:
    node: false
    way: polygon
    closed_way: polygon
    relation: true
  columns:
    - name: osm_id
      source: meta:id
"#;
    let (features, _) = run_cosmo_with_args(filters, &["--node-cache-mode", "memory"]);
    let relation_ids: Vec<String> = ids_of(
        &features
            .iter()
            .filter(|f| geometry_type(f) == "MultiPolygon")
            .cloned()
            .collect::<Vec<_>>(),
    );
    assert_eq!(relation_ids, vec!["3172265", "7702932"]);
    assert!(
        features.iter().any(|f| geometry_type(f) == "Polygon"),
        "building ways are still output"
    );
}

#[test]
fn relations_go_to_each_table_that_selects_them() {
    let filters = r#"
tables:
  parking:
    filter: 'amenity=parking'
    geometry: {node: false, way: false, relation: true}
    columns:
      - {name: osm_id, source: meta:id}
  parking_points:
    filter: 'amenity=parking'
    geometry: {node: false, way: false, closed_way: centroid, relation: true}
    columns:
      - {name: osm_id, source: meta:id}
  water:
    filter: 'natural=water'
    geometry: {node: false, way: false, relation: true}
    columns:
      - {name: osm_id, source: meta:id}
"#;
    let dir = tempfile::tempdir().expect("temp dir");
    run_cosmo_to_file(filters, "geojsonl", dir.path());
    let read = |table: &str| -> Vec<Value> {
        let text = std::fs::read_to_string(dir.path().join(format!("{table}.geojsonl")))
            .expect("table output");
        let lines: Vec<String> = text.lines().map(str::to_string).collect();
        parse_features(&lines)
    };
    let parking = read("parking");
    assert_eq!(ids_of(&parking), vec![PARKING]);
    assert_eq!(geometry_type(&parking[0]), "MultiPolygon");
    let points = read("parking_points");
    assert_eq!(ids_of(&points), vec![PARKING]);
    assert_eq!(geometry_type(&points[0]), "Point");
    assert_eq!(ids_of(&read("water")), vec![WATER]);
}

#[test]
fn bbox_filters_relations() {
    let table = relation_table("type=multipolygon", "polygon");
    // A box around the water relation only.
    let (features, _) = run_cosmo_with_args(
        &table,
        &[
            "--node-cache-mode",
            "memory",
            "--bbox",
            "-111.8849,40.7595,-111.8841,40.7599",
        ],
    );
    let ids = ids_of(&features);
    assert!(ids.contains(&WATER.to_string()), "ids: {ids:?}");
    assert!(!ids.contains(&PARKING.to_string()), "ids: {ids:?}");
    // A box far away: nothing.
    let (features, _) = run_cosmo_with_args(
        &table,
        &["--node-cache-mode", "memory", "--bbox", "0,0,1,1"],
    );
    assert!(features.is_empty());
}

#[test]
fn every_node_cache_mode_assembles_the_same_relations() {
    let table = relation_table("type=multipolygon", "polygon");
    let (memory, _) = run_cosmo_with_args(&table, &["--node-cache-mode", "memory"]);
    for mode in ["sparse", "dense"] {
        let (other, _) = run_cosmo_with_args(&table, &["--node-cache-mode", mode]);
        assert_eq!(ids_of(&other), ids_of(&memory), "mode {mode}");
        for f in &memory {
            let id = get_osm_id(f).unwrap();
            assert_eq!(
                feature_by_id(&other, id)["geometry"],
                f["geometry"],
                "geometry of {id} in mode {mode}"
            );
        }
    }
}

#[test]
fn relation_output_order_is_stable() {
    let table = relation_table("type=multipolygon", "polygon");
    let (first, _) = run_cosmo_with_args(&table, &["--node-cache-mode", "memory"]);
    let order = |fs: &[Value]| -> Vec<String> {
        fs.iter()
            .filter_map(get_osm_id)
            .map(str::to_string)
            .collect()
    };
    for _ in 0..3 {
        let (again, _) = run_cosmo_with_args(&table, &["--node-cache-mode", "memory"]);
        assert_eq!(order(&again), order(&first));
    }
}

#[test]
fn relations_are_written_by_every_output_format() {
    let filters = relation_table("amenity=parking", "polygon");
    let dir = tempfile::tempdir().expect("temp dir");

    let geojson = dir.path().join("out.geojson");
    run_cosmo_to_file(&filters, "geojson", &geojson);
    let fc: Value = serde_json::from_str(&std::fs::read_to_string(&geojson).unwrap()).unwrap();
    let features = fc["features"].as_array().unwrap();
    assert_eq!(features.len(), 1);
    assert_eq!(features[0]["geometry"]["type"], "MultiPolygon");

    let csv = dir.path().join("out.csv");
    run_cosmo_to_file(&filters, "csv", &csv);
    let text = std::fs::read_to_string(&csv).unwrap();
    assert!(text.contains("MULTIPOLYGON"), "csv: {text}");
    assert!(text.contains(PARKING));

    let parquet = dir.path().join("out.parquet");
    run_cosmo_to_file(&filters, "parquet", &parquet);
    use parquet::file::reader::{FileReader, SerializedFileReader};
    let reader = SerializedFileReader::new(std::fs::File::open(&parquet).unwrap()).unwrap();
    assert_eq!(reader.metadata().file_metadata().num_rows(), 1);
}
