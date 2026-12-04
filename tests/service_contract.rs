use serde_json::Value;
use std::{
    fs,
    path::Path,
    process::{Command, Output},
};

const FILTERS: &str = "tables:\n  trees:\n    filter: 'natural=tree'\n    geometry:\n      node: true\n    columns: []\n";
fn command() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_cosmo"));
    command.arg("--json-events");
    command
}
fn events(output: &Output) -> Vec<Value> {
    String::from_utf8(output.stderr.clone())
        .unwrap()
        .lines()
        .map(|line| {
            let value: Value = serde_json::from_str(line).expect("every stderr line is JSON");
            assert_eq!(value["schema_version"], 1);
            value
        })
        .collect()
}
fn convert(filters: &Path, output: &Path, manifest: &Path) -> Command {
    let mut command = command();
    command
        .args(["convert", "--input"])
        .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("fixture/library_square.osm.pbf"))
        .arg("--filters")
        .arg(filters)
        .arg("--output")
        .arg(output)
        .args(["--format", "geojsonl", "--node-cache-mode", "memory"])
        .arg("--manifest")
        .arg(manifest);
    command
}
#[test]
fn validation_and_argument_errors_are_machine_readable() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("filters.yaml");
    fs::write(&path, FILTERS).unwrap();
    let valid = command().arg("validate").arg(&path).output().unwrap();
    assert!(valid.status.success());
    assert!(valid.stdout.is_empty());
    assert_eq!(
        events(&valid).last().unwrap()["tables"],
        serde_json::json!(["trees"])
    );
    fs::write(&path, "tables: {}").unwrap();
    let invalid = command().arg("validate").arg(&path).output().unwrap();
    assert_eq!(invalid.status.code(), Some(1));
    assert_eq!(
        events(&invalid).last().unwrap()["code"],
        "validation_failed"
    );
    let usage = command()
        .args(["convert", "--bad-option"])
        .output()
        .unwrap();
    assert_eq!(usage.status.code(), Some(2));
    assert_eq!(events(&usage).last().unwrap()["code"], "invalid_arguments");
}
#[test]
fn streamed_data_is_separate_from_events_and_manifest() {
    let dir = tempfile::tempdir().unwrap();
    let filters = dir.path().join("filters.yaml");
    let manifest = dir.path().join("manifest.json");
    fs::write(&filters, FILTERS).unwrap();
    let output = convert(&filters, Path::new("-"), &manifest)
        .output()
        .unwrap();
    assert!(output.status.success(), "{:?}", events(&output));
    let rows: Vec<Value> = String::from_utf8(output.stdout.clone())
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert!(!rows.is_empty());
    assert!(rows.iter().all(|row| row["type"] == "Feature"));
    let manifest: Value = serde_json::from_slice(&fs::read(manifest).unwrap()).unwrap();
    assert_eq!(manifest["artifacts"][0]["features"], rows.len());
    assert!(manifest["artifacts"][0]["path"].is_null());
    assert_eq!(events(&output).last().unwrap(), &manifest);
}
#[test]
fn manifest_lists_all_tables_including_empty_outputs_and_never_clobbers() {
    let dir = tempfile::tempdir().unwrap();
    let filters = dir.path().join("filters.yaml");
    let manifest = dir.path().join("manifest.json");
    let outputs = dir.path().join("outputs");
    fs::write(&filters, format!("{FILTERS}  empty:\n    filter: 'natural=does_not_exist'\n    geometry:\n      node: true\n    columns: []\n")).unwrap();
    let result = convert(&filters, &outputs, &manifest).output().unwrap();
    assert!(result.status.success(), "{:?}", events(&result));
    let before = fs::read(&manifest).unwrap();
    let value: Value = serde_json::from_slice(&before).unwrap();
    assert_eq!(value["artifacts"].as_array().unwrap().len(), 2);
    assert_eq!(value["artifacts"][0]["features"], 0);
    for artifact in value["artifacts"].as_array().unwrap() {
        assert_eq!(
            artifact["bytes"],
            fs::metadata(artifact["path"].as_str().unwrap())
                .unwrap()
                .len()
        );
    }
    let retry = convert(&filters, &outputs, &manifest).output().unwrap();
    assert!(!retry.status.success());
    assert_eq!(before, fs::read(manifest).unwrap());
}
#[test]
fn failed_conversion_has_no_manifest_and_output_collision_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let filters = dir.path().join("filters.yaml");
    let manifest = dir.path().join("manifest.json");
    fs::write(&filters, "tables: {}").unwrap();
    let failure = convert(&filters, Path::new("-"), &manifest)
        .output()
        .unwrap();
    assert_eq!(
        events(&failure).last().unwrap()["code"],
        "conversion_failed"
    );
    assert!(!manifest.exists());
    fs::write(&filters, FILTERS).unwrap();
    let collision = convert(&filters, &manifest, &manifest).output().unwrap();
    assert!(!collision.status.success());
    assert!(!manifest.exists());
}
