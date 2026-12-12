#![cfg(unix)]

use std::collections::BTreeMap;
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use serde_json::Value;

const FILTERS: &str = r#"
table:
  name: mixed
  filter: '(natural=tree) | (highway) | (building) | (type=multipolygon)'
  geometry:
    node: true
    way: linestring
    closed_way: polygon
    relation: true
  columns:
    - name: id
      source: meta:id
      type: integer
    - name: kind
      source: meta:type
    - name: version
      source: meta:version
      type: integer
    - name: tags
      source: tags
      type: json
    - name: refs
      source: refs
      type: json
"#;

fn fixture(extension: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("fixture")
        .join(format!("library_square.{extension}"))
}

fn convert(input: &Path, dir: &Path, args: &[&str]) -> Output {
    let filters = dir.join("mixed.yaml");
    std::fs::write(&filters, FILTERS).unwrap();
    Command::new(env!("CARGO_BIN_EXE_cosmo"))
        .args([
            "--json-events",
            "convert",
            "--format",
            "geojsonl",
            "-o",
            "-",
        ])
        .arg("--input")
        .arg(input)
        .arg("--filters")
        .arg(filters)
        .env("MOSAIC_LOCK_DIR", dir)
        .args(args)
        .output()
        .unwrap()
}

fn records(bytes: &[u8]) -> impl Iterator<Item = Value> + '_ {
    std::str::from_utf8(bytes)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
}

fn features(output: &Output) -> BTreeMap<(String, i64), Value> {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr),
    );
    records(&output.stdout)
        .map(|row| {
            let properties = &row["properties"];
            let key = (
                properties["kind"].as_str().unwrap().to_owned(),
                properties["id"].as_i64().unwrap(),
            );
            (key, row)
        })
        .collect()
}

#[test]
fn mosaic_features_match_pbf_and_output_order_is_stable() {
    let dir = tempfile::tempdir().unwrap();
    // An extension-free snapshot exercises format detection by signature.
    let mosaic = dir.path().join("snapshot");
    std::fs::copy(fixture("mosaic"), &mosaic).unwrap();

    let pbf = convert(&fixture("osm.pbf"), dir.path(), &["--jobs", "1"]);
    let single = convert(&mosaic, dir.path(), &["--jobs", "1"]);
    let parallel = convert(&mosaic, dir.path(), &["--jobs", "4"]);
    let expected = features(&pbf);
    let actual = features(&single);
    for kind in ["node", "way", "relation"] {
        assert!(
            expected.keys().any(|(element, _)| element == kind),
            "{kind}"
        );
    }
    assert_eq!(expected.len(), actual.len());
    for (key, row) in expected {
        assert_eq!(actual.get(&key), Some(&row), "feature {key:?}");
    }
    assert!(
        parallel.status.success(),
        "{}",
        String::from_utf8_lossy(&parallel.stderr)
    );
    assert_eq!(single.stdout, parallel.stdout);

    let events: Vec<_> = records(&parallel.stderr).collect();
    let phases: Vec<_> = events
        .iter()
        .filter_map(|event| event["phase"].as_str())
        .collect();
    assert_eq!(
        phases,
        [
            "initializing_outputs",
            "extracting_features",
            "finalizing_outputs"
        ]
    );
    assert_eq!(events.last().unwrap()["event"], "completed");
}

#[test]
fn mosaic_bbox_matches_pbf_and_prunes_tiles() {
    let dir = tempfile::tempdir().unwrap();
    let mosaic = dir.path().join("snapshot.mosaic");
    std::fs::copy(fixture("mosaic"), &mosaic).unwrap();
    let bbox = ["--bbox", "-111.886,40.759,-111.884,40.761", "--jobs", "2"];
    let expected = features(&convert(&fixture("osm.pbf"), dir.path(), &bbox));
    let clipped = convert(&mosaic, dir.path(), &bbox);
    assert!(!expected.is_empty());
    assert_eq!(features(&clipped), expected);

    let full = convert(&mosaic, dir.path(), &["--jobs", "2"]);
    let block_total = |output: &Output| {
        records(&output.stderr)
            .filter(|event| event["counter_id"] == "processed_blocks")
            .last()
            .unwrap()["total"]
            .as_u64()
            .unwrap()
    };
    assert!(block_total(&clipped) < block_total(&full));
}

#[test]
fn mosaic_corruption_and_pbf_cache_options_fail_as_input_errors() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data.mosaic");
    std::fs::write(&path, b"\x89MOSAIC\n").unwrap();
    let broken = convert(&path, dir.path(), &[]);
    assert!(!broken.status.success());
    assert!(broken.stdout.is_empty());
    let terminal = records(&broken.stderr).last().unwrap();
    assert_eq!(terminal["event"], "failed");
    assert_eq!(terminal["class"], "input");

    std::fs::copy(fixture("mosaic"), &path).unwrap();
    let block_offset = {
        let store = mosaic::store::Store::open(&path, false).unwrap();
        store.dir.iter().unwrap()[0].1.off
    };
    let mut file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    file.seek(SeekFrom::Start(block_offset)).unwrap();
    file.write_all(&[0]).unwrap();
    drop(file);
    let broken_block = convert(&path, dir.path(), &["--jobs", "4"]);
    assert!(!broken_block.status.success());
    assert_eq!(
        records(&broken_block.stderr).last().unwrap()["class"],
        "input"
    );

    std::fs::copy(fixture("mosaic"), &path).unwrap();
    let cache = convert(&path, dir.path(), &["--node-cache-file", "unused"]);
    assert!(!cache.status.success());
    assert_eq!(records(&cache.stderr).last().unwrap()["class"], "input");

    let index = Command::new(env!("CARGO_BIN_EXE_cosmo"))
        .args(["--json-events", "index-nodes", "-i"])
        .arg(&path)
        .arg("-o")
        .arg(dir.path().join("cache"))
        .output()
        .unwrap();
    assert!(!index.status.success());
    assert_eq!(records(&index.stderr).last().unwrap()["class"], "input");
    assert!(!dir.path().join("cache").exists());
}
