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
fn fixture() -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("fixture/library_square.osm.pbf")
}
fn convert(filters: &Path, output: &Path, manifest: &Path) -> Command {
    let mut command = command();
    command
        .args(["convert", "--input"])
        .arg(fixture())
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
fn parquet_compression_is_optional_recorded_and_applied() {
    use parquet::basic::Compression;
    use parquet::file::reader::{FileReader, SerializedFileReader};

    let dir = tempfile::tempdir().unwrap();
    let filters = dir.path().join("filters.yaml");
    fs::write(&filters, FILTERS).unwrap();
    let run = |name: &str, option: Option<&str>, env: Option<&str>| {
        let output = dir.path().join(format!("{name}.parquet"));
        let mut command = convert_plain(&fixture(), &filters, &output);
        command.env_remove("COSMO_PARQUET_COMPRESSION");
        if let Some(option) = option {
            command.args(["--parquet-compression", option]);
        }
        if let Some(env) = env {
            command.env("COSMO_PARQUET_COMPRESSION", env);
        }
        let result = command.output().unwrap();
        assert!(result.status.success(), "{:?}", events(&result));
        let completed = events(&result).last().unwrap().clone();
        let reader = SerializedFileReader::new(fs::File::open(&output).unwrap()).unwrap();
        let codec = reader.metadata().row_group(0).column(0).compression();
        (completed, codec, fs::read(&output).unwrap())
    };

    // Default: Zstandard level 1, and the same bytes as an explicit `zstd:1`.
    let (completed, codec, default_bytes) = run("default", None, None);
    assert_eq!(completed["parquet_compression"], "zstd:1");
    assert!(matches!(codec, Compression::ZSTD(_)));
    let (completed, _, explicit_bytes) = run("zstd1", Some("zstd:1"), None);
    assert_eq!(completed["parquet_compression"], "zstd:1");
    assert!(default_bytes == explicit_bytes);
    let (completed, codec, _) = run("none", Some("none"), None);
    assert_eq!(completed["parquet_compression"], "none");
    assert_eq!(codec, Compression::UNCOMPRESSED);

    let (completed, codec, _) = run("snappy", Some("snappy"), None);
    assert_eq!(completed["parquet_compression"], "snappy");
    assert_eq!(codec, Compression::SNAPPY);

    // The record carries the canonical spelling, level included.
    let (completed, codec, _) = run("zstd", Some("zstd"), None);
    assert_eq!(completed["parquet_compression"], "zstd:3");
    assert!(matches!(codec, Compression::ZSTD(_)));
    let (completed, codec, _) = run("zstd-env", None, Some("zstd:9"));
    assert_eq!(completed["parquet_compression"], "zstd:9");
    assert!(matches!(codec, Compression::ZSTD(_)));

    // Bad values are usage errors and create no output.
    for bad in ["gzip", "zstd:0", "zstd:23", "zstd:x"] {
        let output = dir.path().join("bad.parquet");
        let result = convert_plain(&fixture(), &filters, &output)
            .args(["--parquet-compression", bad])
            .output()
            .unwrap();
        assert_eq!(failure(&result, 2)["code"], "invalid_arguments", "{bad}");
        assert!(!output.exists());
    }

    // Other formats do not carry the field.
    let output = dir.path().join("plain.geojsonl");
    let result = convert_plain(&fixture(), &filters, &output)
        .output()
        .unwrap();
    assert!(result.status.success());
    assert!(events(&result)
        .last()
        .unwrap()
        .get("parquet_compression")
        .is_none());
}
/// `--parquet-row-group-rows` changes how the rows are divided into row
/// groups and nothing else: the default is 131,072 rows, and for another
/// size the file has the same rows in the same order, in bytes that
/// do not depend on `--jobs`.
/// PMTiles output: the zoom options are optional, validated as input errors,
/// refused for other formats, and reported in `completed`.
#[test]
fn pmtiles_zoom_range_is_optional_recorded_and_validated() {
    let dir = tempfile::tempdir().unwrap();
    let filters = dir.path().join("filters.yaml");
    fs::write(&filters, FILTERS).unwrap();
    let run = |name: &str, extension: &str, options: &[&str]| {
        let output = dir.path().join(format!("{name}.{extension}"));
        let mut command = convert_plain(&fixture(), &filters, &output);
        command
            .env_remove("COSMO_MIN_ZOOM")
            .env_remove("COSMO_MAX_ZOOM")
            .args(options);
        let result = command.output().unwrap();
        let last = events(&result).last().unwrap().clone();
        (result.status.success(), last, output)
    };

    let (ok, completed, output) = run("default", "pmtiles", &[]);
    assert!(ok, "{completed}");
    assert_eq!(completed["format"], "pmtiles");
    assert_eq!(
        (&completed["min_zoom"], &completed["max_zoom"]),
        (&0.into(), &14.into())
    );
    assert_eq!(
        completed["artifacts"][0]["bytes"],
        fs::metadata(&output).unwrap().len()
    );
    assert!(completed["artifacts"][0]["features"].as_u64().unwrap() > 0);
    // "PMTiles" magic and spec version 3.
    assert_eq!(&fs::read(&output).unwrap()[..8], b"PMTiles\x03");

    let (ok, completed, _) = run(
        "ranged",
        "pmtiles",
        &["--min-zoom", "8", "--max-zoom", "12"],
    );
    assert!(ok, "{completed}");
    assert_eq!(
        (&completed["min_zoom"], &completed["max_zoom"]),
        (&8.into(), &12.into())
    );

    for (name, extension, options) in [
        ("too-high", "pmtiles", &["--max-zoom", "17"][..]),
        (
            "reversed",
            "pmtiles",
            &["--min-zoom", "9", "--max-zoom", "8"][..],
        ),
        ("other-format", "geojsonl", &["--max-zoom", "8"][..]),
    ] {
        let (ok, failed, _) = run(name, extension, options);
        assert!(!ok);
        assert_eq!(failed["event"], "failed", "{name}");
        assert_eq!(failed["class"], "input", "{name}");
    }
    // No zoom fields for other formats.
    let (ok, completed, _) = run("plain", "geojsonl", &[]);
    assert!(ok && completed.get("min_zoom").is_none() && completed.get("max_zoom").is_none());
}

#[test]
fn parquet_row_group_rows_is_optional_recorded_and_applied() {
    use arrow_array::RecordBatch;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::file::reader::{FileReader, SerializedFileReader};

    const EVERYTHING: &str = "tables:\n  features:\n    filter: {}\n    geometry:\n      node: true\n      way: linestring\n    columns:\n      - name: id\n        source: 'meta:id'\n        type: integer\n      - name: highway\n        source: 'tag:highway'\n        type: string\n";
    let dir = tempfile::tempdir().unwrap();
    let filters = filters_in(dir.path(), EVERYTHING);

    // 96 blocks of 50 to 400 nodes, then ways over them: blocks reach the
    // sink out of input order on most runs with several jobs.
    let mut next_id = 1i64;
    let node_blocks: Vec<Vec<i64>> = (0..96)
        .map(|block| {
            let count = 50 + (block * 37 % 8) * 50;
            let ids: Vec<i64> = (next_id..next_id + count).collect();
            next_id += count;
            ids
        })
        .collect();
    let node_blocks: Vec<&[i64]> = node_blocks.iter().map(Vec::as_slice).collect();
    let way_refs: Vec<Vec<i64>> = (0..200i64)
        .map(|way| vec![1 + way * 7, 2 + way * 11, 3 + way * 13])
        .collect();
    let ways: Vec<(i64, bool, &[i64])> = way_refs
        .iter()
        .enumerate()
        .map(|(index, refs)| (index as i64 + 1, true, refs.as_slice()))
        .collect();
    let input = dir.path().join("generated.osm.pbf");
    fs::write(&input, test_pbf(true, &node_blocks, &ways)).unwrap();
    let features = (next_id - 1) as usize + ways.len();

    let run = |name: &str, option: Option<&str>, env: Option<&str>, jobs: &str| {
        let output = dir.path().join(format!("{name}.parquet"));
        let mut command = convert_plain(&input, &filters, &output);
        command
            .env_remove("COSMO_PARQUET_ROW_GROUP_ROWS")
            .args(["--jobs", jobs]);
        if let Some(option) = option {
            command.args(["--parquet-row-group-rows", option]);
        }
        if let Some(env) = env {
            command.env("COSMO_PARQUET_ROW_GROUP_ROWS", env);
        }
        let result = command.output().unwrap();
        assert!(result.status.success(), "{:?}", events(&result));
        let completed = events(&result).last().unwrap().clone();
        assert_eq!(completed["artifacts"][0]["features"], features);
        (completed, fs::read(&output).unwrap())
    };
    // Rows of each row group, and all rows of the file as one batch.
    let read = |name: &str| -> (Vec<i64>, RecordBatch) {
        let open = || fs::File::open(dir.path().join(format!("{name}.parquet"))).unwrap();
        let reader = SerializedFileReader::new(open()).unwrap();
        let groups = reader
            .metadata()
            .row_groups()
            .iter()
            .map(|group| group.num_rows())
            .collect();
        let reader = ParquetRecordBatchReaderBuilder::try_new(open()).unwrap();
        let schema = reader.schema().clone();
        let batches: Vec<RecordBatch> = reader.build().unwrap().map(Result::unwrap).collect();
        let rows = arrow_select::concat::concat_batches(&schema, &batches).unwrap();
        (groups, rows)
    };

    // Default: 131,072 rows, and the same bytes as asking for that size.
    // This input has fewer rows, so it is one row group (a table with more
    // rows than the default is covered by the sink's unit tests).
    assert!(features < 131_072);
    let (completed, default_bytes) = run("default", None, None, "4");
    assert_eq!(completed["parquet_row_group_rows"], 131_072);
    let (default_groups, default_rows) = read("default");
    assert_eq!(default_groups, [features as i64]);
    assert_eq!(default_rows.num_rows(), features);
    let (completed, explicit_bytes) = run("explicit", Some("131072"), None, "4");
    assert_eq!(completed["parquet_row_group_rows"], 131_072);
    assert!(explicit_bytes == default_bytes);
    // The default of earlier versions is still accepted and reported. The
    // size is not stored in the file, so one row group is the same bytes.
    let (completed, earlier_bytes) = run("earlier", Some("1048576"), None, "4");
    assert_eq!(completed["parquet_row_group_rows"], 1_048_576);
    assert!(earlier_bytes == default_bytes);

    // Sizes that divide the sink's 10,000-row batches, that do not, and one
    // from the environment.
    for (size, from_env) in [
        (1_000usize, false),
        (2_500, false),
        (4_096, true),
        (7_001, false),
    ] {
        let text = size.to_string();
        let (option, env) = if from_env {
            (None, Some(text.as_str()))
        } else {
            (Some(text.as_str()), None)
        };
        let single_name = format!("rows-{size}-j1");
        let (completed, single) = run(&single_name, option, env, "1");
        assert_eq!(completed["parquet_row_group_rows"], size);
        for jobs in ["4", "4", "10"] {
            let (completed, bytes) = run(&format!("rows-{size}-j{jobs}"), option, env, jobs);
            assert_eq!(completed["parquet_row_group_rows"], size);
            assert!(
                bytes == single,
                "{size} rows per row group: --jobs {jobs} differs from --jobs 1"
            );
        }
        assert!(single != default_bytes);
        let (groups, rows) = read(&single_name);
        assert_eq!(groups.len(), features.div_ceil(size), "{size}");
        let (last, full) = groups.split_last().unwrap();
        assert!(full.iter().all(|rows| *rows == size as i64), "{groups:?}");
        assert_eq!(*last as usize, features - full.len() * size);
        // The same rows in the same order as the default output.
        assert!(rows == default_rows, "{size} rows per row group");
    }

    // Bad values are usage errors and create no output.
    for bad in ["0", "999", "-1", "many", "1e6", ""] {
        let output = dir.path().join("bad.parquet");
        let result = convert_plain(&input, &filters, &output)
            .args(["--parquet-row-group-rows", bad])
            .output()
            .unwrap();
        assert_eq!(failure(&result, 2)["code"], "invalid_arguments", "{bad}");
        assert!(!output.exists());
    }

    // Other formats do not carry the field.
    let output = dir.path().join("plain.geojsonl");
    let result = convert_plain(&input, &filters, &output).output().unwrap();
    assert!(result.status.success());
    assert!(events(&result)
        .last()
        .unwrap()
        .get("parquet_row_group_rows")
        .is_none());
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
    assert_eq!(failure.status.code(), Some(1));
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

/// The terminal record of a failed run, with the invariants every failure shares.
fn failure(output: &Output, exit: i32) -> Value {
    assert_eq!(output.status.code(), Some(exit));
    let events = events(output);
    let failed = events.last().unwrap().clone();
    assert_eq!(failed["event"], "failed", "{events:?}");
    assert_eq!(
        events.iter().filter(|e| e["event"] == "failed").count(),
        1,
        "exactly one terminal record"
    );
    assert_eq!(
        failed["retryable"],
        failed["class"] == "environment",
        "retryable is derived from class"
    );
    assert!(failed["message"].is_string());
    failed
}
fn filters_in(dir: &Path, yaml: &str) -> std::path::PathBuf {
    let path = dir.join("filters.yaml");
    fs::write(&path, yaml).unwrap();
    path
}
/// Output is written in input order: the bytes do not depend on `--jobs`, on
/// the default path and with the needed-nodes strategy turned off or forced
/// on. (By default the strategy is not attempted for the filters here, which
/// select every way; forcing it covers its node read and extraction.)
///
/// The fixture has three data blocks, too few for threads to finish them out
/// of order often, so the same is asked of a generated file with many small
/// node blocks, where arrival order differs from input order on most runs,
/// and of a copy of it whose ways miss nodes, under every `--missing-nodes`
/// policy.
#[test]
fn output_bytes_do_not_depend_on_jobs() {
    const FIXTURE_FILTERS: &str = "tables:\n  features:\n    filter: 'natural=tree | highway | building'\n    geometry:\n      node: true\n      way: linestring\n      closed_way: polygon\n      relation: true\n    columns:\n      - name: id\n        source: 'meta:id'\n        type: integer\n";
    // JSON columns: their text must not depend on the thread count either.
    const JSON_COLUMNS: &str = "      - name: tags\n        source: tags\n        type: json\n      - name: meta\n        source: meta\n        type: json\n      - name: refs\n        source: refs\n        type: json\n";
    const EVERYTHING: &str = "tables:\n  features:\n    filter: {}\n    geometry:\n      node: true\n      way: linestring\n    columns:\n      - name: id\n        source: 'meta:id'\n        type: integer\n";
    let dir = tempfile::tempdir().unwrap();

    // 96 blocks of 50 to 400 nodes, then ways over them.
    let mut next_id = 1i64;
    let node_blocks: Vec<Vec<i64>> = (0..96)
        .map(|block| {
            let count = 50 + (block * 37 % 8) * 50;
            let ids: Vec<i64> = (next_id..next_id + count).collect();
            next_id += count;
            ids
        })
        .collect();
    let node_blocks: Vec<&[i64]> = node_blocks.iter().map(Vec::as_slice).collect();
    let way_refs: Vec<Vec<i64>> = (0..200i64)
        .map(|way| vec![1 + way * 7, 2 + way * 11, 3 + way * 13])
        .collect();
    let ways: Vec<(i64, bool, &[i64])> = way_refs
        .iter()
        .enumerate()
        .map(|(index, refs)| (index as i64 + 1, true, refs.as_slice()))
        .collect();
    let generated = dir.path().join("generated.osm.pbf");
    fs::write(&generated, test_pbf(true, &node_blocks, &ways)).unwrap();

    // The same, with every third way missing a node in the middle and every
    // tenth left with a single node. Of the others, one in ten is closed
    // and complete, one in ten closed with a node missing in the middle and
    // one in ten closed with its closing node missing.
    let clipped_refs: Vec<Vec<i64>> = (0..200i64)
        .map(|way| {
            let (a, b, c) = (1 + way * 7, 2 + way * 11, 3 + way * 13);
            match (way % 10, way % 3) {
                (0, _) => vec![800_000 + way, b],
                (_, 0) => vec![a, 900_000 + way, c],
                (4, _) => vec![a, b, c, a],
                (5, _) => vec![a, b, 900_000 + way, c, a],
                (7, _) => vec![800_000 + way, a, b, c, 800_000 + way],
                _ => vec![a, b, c],
            }
        })
        .collect();
    let clipped_ways: Vec<(i64, bool, &[i64])> = clipped_refs
        .iter()
        .enumerate()
        .map(|(index, refs)| (index as i64 + 1, true, refs.as_slice()))
        .collect();
    let clipped = dir.path().join("clipped.osm.pbf");
    fs::write(&clipped, test_pbf(true, &node_blocks, &clipped_ways)).unwrap();

    let everything = dir.path().join("everything.yaml");
    fs::write(&everything, EVERYTHING).unwrap();
    let json_dir = tempfile::tempdir().unwrap();
    let everything_json = dir.path().join("everything-json.yaml");
    fs::write(&everything_json, format!("{EVERYTHING}{JSON_COLUMNS}")).unwrap();
    let inputs: [(&str, _, _, &[Option<&str>]); 5] = [
        (
            "fixture",
            fixture(),
            filters_in(dir.path(), FIXTURE_FILTERS),
            &[None],
        ),
        (
            "fixture-json",
            fixture(),
            filters_in(json_dir.path(), &format!("{FIXTURE_FILTERS}{JSON_COLUMNS}")),
            &[None],
        ),
        ("generated", generated.clone(), everything.clone(), &[None]),
        ("generated-json", generated, everything_json, &[None]),
        (
            "clipped",
            clipped,
            everything,
            &[Some("shorten"), Some("drop"), Some("drop-areas")],
        ),
    ];
    let mut clipped_outputs = Vec::new();
    for (name, input, filters, policies) in &inputs {
        for policy in *policies {
            for selective in [None, Some("off"), Some("on")] {
                for extension in ["geojsonl", "parquet", "pmtiles"] {
                    let run = |jobs: &str| {
                        let output = dir.path().join(format!(
                            "{name}-{}-j{jobs}.{extension}",
                            selective.unwrap_or("default")
                        ));
                        let mut command = convert_plain(input, filters, &output);
                        command
                            .env_remove("COSMO_SELECTIVE")
                            .env_remove("COSMO_MISSING_NODES")
                            .args(["--jobs", jobs]);
                        if let Some(selective) = selective {
                            command.args(["--selective", selective]);
                        }
                        if let Some(policy) = policy {
                            command.args(["--missing-nodes", policy]);
                        }
                        let result = command.output().unwrap();
                        assert!(result.status.success(), "{:?}", events(&result));
                        let bytes = fs::read(&output).unwrap();
                        fs::remove_file(&output).unwrap();
                        bytes
                    };
                    let single = run("1");
                    assert!(!single.is_empty());
                    for jobs in ["4", "4", "4", "8"] {
                        assert!(
                            run(jobs) == single,
                            "{name} {extension} at --jobs {jobs} differs from --jobs 1 (selective: {selective:?}, missing nodes: {policy:?})"
                        );
                    }
                    if let Some(policy) = policy {
                        clipped_outputs.push((*policy, extension, selective, single));
                    }
                }
            }
        }
    }
    // The policy changes the output, and the needed-nodes strategy does not.
    for (policy, extension, selective, bytes) in &clipped_outputs {
        let (.., reference) = clipped_outputs
            .iter()
            .find(|(p, e, s, _)| p == policy && e == extension && s.is_none())
            .unwrap();
        assert!(
            bytes == reference,
            "{policy} {extension}: --selective {selective:?} differs from the default"
        );
        for (other_policy, .., other) in clipped_outputs
            .iter()
            .filter(|(p, e, s, _)| p != policy && e == extension && s == selective)
        {
            assert!(
                bytes != other,
                "{extension}: {policy} and {other_policy} agree"
            );
        }
    }
    assert_eq!(clipped_outputs.len(), 3 * 3 * 3);
}

/// A convert command with no manifest and explicit input/output.
fn convert_plain(input: &Path, filters: &Path, output: &Path) -> Command {
    let mut command = command();
    command
        .args(["convert", "--input"])
        .arg(input)
        .arg("--filters")
        .arg(filters)
        .arg("--output")
        .arg(output);
    command
}

#[test]
fn failures_are_classified_for_retry_decisions() {
    let dir = tempfile::tempdir().unwrap();
    let filters = filters_in(dir.path(), FILTERS);
    let out = dir.path().join("out.geojsonl");

    // A flag form Clap rejects is still reported as JSON.
    let flag = Command::new(env!("CARGO_BIN_EXE_cosmo"))
        .args(["--json-events=true", "validate"])
        .arg(&filters)
        .output()
        .unwrap();
    assert_eq!(failure(&flag, 2)["code"], "invalid_arguments");

    // Clap usage errors: deterministic, exit 2.
    let usage = failure(&command().args(["convert", "--nope"]).output().unwrap(), 2);
    assert_eq!(
        (&usage["code"], &usage["class"]),
        (&"invalid_arguments".into(), &"input".into())
    );
    assert_eq!(usage["retryable"], false);

    // Usage errors only detectable after parsing keep `conversion_failed` but are `input`.
    let no_format = dir.path().join("out.unknown");
    let cases: Vec<Command> = vec![
        convert_plain(&fixture(), &filters, &no_format),
        {
            let mut c = convert_plain(&fixture(), &filters, &out);
            c.args(["--geoparquet-version", "1.1.0"]);
            c
        },
        {
            let mut c = convert_plain(&fixture(), &filters, &out);
            c.args(["--parquet-compression", "zstd"]);
            c
        },
        {
            let mut c = convert_plain(&fixture(), &filters, &out);
            c.args(["--parquet-row-group-rows", "65536"]);
            c
        },
        {
            let mut c = convert_plain(&fixture(), &filters, Path::new("-"));
            c.args(["--format", "parquet"]);
            c
        },
        {
            let mut c = convert_plain(&fixture(), &filters, &out);
            c.arg("--manifest").arg(&filters); // already exists
            c
        },
    ];
    for mut case in cases {
        let failed = failure(&case.output().unwrap(), 1);
        assert_eq!(failed["code"], "conversion_failed");
        assert_eq!(failed["class"], "input", "{failed}");
    }
    assert!(!out.exists(), "usage errors are rejected before any output");

    // Environment: nothing wrong with the request itself.
    let missing_input = dir.path().join("missing.osm.pbf");
    let missing_parent = dir.path().join("no/such/dir/out.geojsonl");
    let missing_filters = dir.path().join("missing.yaml");
    for mut case in [
        convert_plain(&missing_input, &filters, &out),
        convert_plain(&fixture(), &filters, &missing_parent),
        convert_plain(&fixture(), &missing_filters, &out),
    ] {
        let failed = failure(&case.output().unwrap(), 1);
        assert_eq!(failed["code"], "conversion_failed");
        assert_eq!(failed["class"], "environment", "{failed}");
        assert_eq!(failed["retryable"], true);
        assert!(failed.get("diagnostics").is_none());
    }
    let unreadable = failure(
        &command()
            .arg("validate")
            .arg(&missing_filters)
            .output()
            .unwrap(),
        1,
    );
    assert_eq!(
        (&unreadable["code"], &unreadable["class"]),
        (&"validation_failed".into(), &"environment".into())
    );

    // Malformed input content is deterministic for that file.
    let corrupt = dir.path().join("corrupt.osm.pbf");
    fs::write(&corrupt, b"this is not an OSM PBF file, not even close").unwrap();
    let failed = failure(
        &convert_plain(&corrupt, &filters, &out).output().unwrap(),
        1,
    );
    assert_eq!(failed["class"], "input", "{failed}");
    let truncated = dir.path().join("truncated.osm.pbf");
    fs::write(&truncated, &fs::read(fixture()).unwrap()[..3000]).unwrap();
    let failed = failure(
        &convert_plain(&truncated, &filters, &out).output().unwrap(),
        1,
    );
    assert_eq!(failed["class"], "input", "{failed}");
}

#[test]
fn validation_diagnostics_are_structured_and_path_free() {
    let dir = tempfile::tempdir().unwrap();
    let dir_text = dir.path().to_str().unwrap();
    let path_free = |failed: &Value| {
        let diagnostics = failed["diagnostics"].as_array().expect("diagnostics");
        assert!(!diagnostics.is_empty());
        for diagnostic in diagnostics {
            let message = diagnostic["message"].as_str().unwrap();
            assert!(!message.is_empty());
            assert!(!message.contains(dir_text), "{message}");
            assert!(!message.contains("filters.yaml"), "{message}");
        }
        diagnostics[0].clone()
    };

    // YAML syntax: position, no table. The top-level message still names the file.
    let filters = filters_in(dir.path(), "tables:\n  trees:\n    geometry: [oops\n");
    let failed = failure(
        &command().arg("validate").arg(&filters).output().unwrap(),
        1,
    );
    assert_eq!(
        (&failed["code"], &failed["class"]),
        (&"validation_failed".into(), &"input".into())
    );
    assert!(failed["message"].as_str().unwrap().contains(dir_text));
    let diagnostic = path_free(&failed);
    assert!(diagnostic["line"].as_u64().unwrap() >= 1);
    assert!(diagnostic["column_number"].as_u64().unwrap() >= 1);
    assert!(diagnostic.get("table").is_none());

    // Filter DSL error: table.
    let filters = filters_in(
        dir.path(),
        "tables:\n  trees:\n    filter: 'natural='\n    columns: []\n",
    );
    let failed = failure(
        &command().arg("validate").arg(&filters).output().unwrap(),
        1,
    );
    assert_eq!(path_free(&failed)["table"], "trees");

    // Column error: table and column, which the human message does not name.
    let yaml = "tables:\n  trees:\n    filter: 'natural=tree'\n    columns:\n      - {name: kind, source: 'mapping:nope'}\n";
    let filters = filters_in(dir.path(), yaml);
    let failed = failure(
        &command().arg("validate").arg(&filters).output().unwrap(),
        1,
    );
    let diagnostic = path_free(&failed);
    assert_eq!(
        diagnostic,
        serde_json::json!({"message": "Unknown mapping: nope", "table": "trees", "column": "kind"})
    );

    // The same diagnostics accompany a convert that fails on its configuration.
    let out = dir.path().join("out.geojsonl");
    let failed = failure(
        &convert_plain(&fixture(), &filters, &out).output().unwrap(),
        1,
    );
    assert_eq!(
        (&failed["code"], &failed["class"]),
        (&"conversion_failed".into(), &"input".into())
    );
    assert_eq!(path_free(&failed), diagnostic);

    // Table names are file names in multi-table output and must not escape it
    // or collide on a case-insensitive filesystem.
    let table = "\n    filter: 'natural=tree'\n    columns: []\n";
    let filters = filters_in(
        dir.path(),
        &format!("tables:\n  '../escape':{table}  other:{table}"),
    );
    let failed = failure(
        &command().arg("validate").arg(&filters).output().unwrap(),
        1,
    );
    assert_eq!(path_free(&failed)["table"], "../escape");
    let filters = filters_in(dir.path(), &format!("tables:\n  a:{table}  A:{table}"));
    let failed = failure(
        &command().arg("validate").arg(&filters).output().unwrap(),
        1,
    );
    assert!(path_free(&failed)["message"]
        .as_str()
        .unwrap()
        .contains("differ only by case"));
    // A single table goes to the supplied output file, so its name is unrestricted.
    let filters = filters_in(
        dir.path(),
        "table:\n  name: 'osm/trees'\n  filter: 'natural=tree'\n  columns: []\n",
    );
    let output = convert_plain(&fixture(), &filters, &out).output().unwrap();
    assert!(output.status.success(), "{:?}", events(&output));
    assert_eq!(
        events(&output).last().unwrap()["artifacts"][0]["table"],
        "osm/trees"
    );

    // Duplicate column names fail validation, whatever the output format.
    let yaml = "tables:\n  trees:\n    filter: 'natural=tree'\n    columns:\n      - {name: kind, source: 'tag:a'}\n      - {name: kind, source: 'tag:b'}\n";
    let filters = filters_in(dir.path(), yaml);
    let failed = failure(
        &command().arg("validate").arg(&filters).output().unwrap(),
        1,
    );
    let diagnostic = path_free(&failed);
    assert_eq!(
        (&diagnostic["table"], &diagnostic["column"]),
        (&"trees".into(), &"kind".into())
    );

    // A column name reserved by one format passes `validate` but is still an
    // input failure with a diagnostic when that format is requested.
    let yaml = "tables:\n  trees:\n    filter: 'natural=tree'\n    columns:\n      - {name: geometry, source: 'tag:a'}\n";
    let filters = filters_in(dir.path(), yaml);
    assert!(command()
        .arg("validate")
        .arg(&filters)
        .output()
        .unwrap()
        .status
        .success());
    let parquet = dir.path().join("reserved.parquet");
    let failed = failure(
        &convert_plain(&fixture(), &filters, &parquet)
            .output()
            .unwrap(),
        1,
    );
    assert_eq!(failed["class"], "input");
    let diagnostic = path_free(&failed);
    assert_eq!(
        (&diagnostic["table"], &diagnostic["column"]),
        (&"trees".into(), &"geometry".into())
    );
    assert!(!parquet.exists());
}

const WAYS: &str = "tables:\n  roads:\n    filter: 'highway'\n    geometry:\n      way: linestring\n    columns: []\n";

#[test]
fn progress_events_have_stable_ids_units_and_truthful_totals() {
    let dir = tempfile::tempdir().unwrap();
    let filters = filters_in(dir.path(), WAYS);
    let out = dir.path().join("out.geojsonl");
    // Default auto mode: the pre-scan runs, so later passes know their totals.
    let output = convert_plain(&fixture(), &filters, &out).output().unwrap();
    assert!(output.status.success(), "{:?}", events(&output));
    let events = events(&output);
    let progress: Vec<&Value> = events.iter().filter(|e| e["event"] == "progress").collect();
    for event in &progress {
        assert!(event["counter_id"].is_string() && event["unit"].is_string());
        assert!(event["counter"].is_string() && event["count"].is_u64());
        assert!(event["total"].is_null() || event["total"].is_u64());
        if let Some(total) = event["total"].as_u64() {
            assert!(event["count"].as_u64().unwrap() <= total);
        }
    }
    let last = |id: &str| {
        *progress
            .iter()
            .rfind(|e| e["counter_id"] == id)
            .unwrap_or_else(|| panic!("no {id} progress in {progress:?}"))
    };
    let prescan = last("prescanned_nodes");
    assert_eq!(prescan["unit"], "nodes");
    assert!(prescan["total"].is_null());
    let indexed = last("indexed_nodes");
    assert_eq!(indexed["unit"], "nodes");
    assert_eq!(indexed["total"], prescan["count"]);
    assert_eq!(indexed["count"], indexed["total"]);
    let blocks = last("processed_blocks");
    assert_eq!(blocks["unit"], "blocks");
    assert_eq!(blocks["count"], blocks["total"]);
    let ids: std::collections::BTreeSet<&str> = progress
        .iter()
        .map(|e| e["counter_id"].as_str().unwrap())
        .collect();
    assert_eq!(
        ids.into_iter().collect::<Vec<_>>(),
        ["indexed_nodes", "prescanned_nodes", "processed_blocks"]
    );

    // Without an earlier pass over the input there is no total to report.
    let nodes_only = "tables:\n  trees:\n    filter: 'natural=tree'\n    geometry:\n      node: true\n      way: false\n      closed_way: false\n    columns: []\n";
    let filters = filters_in(dir.path(), nodes_only);
    let output = convert_plain(&fixture(), &filters, Path::new("-"))
        .args(["--format", "geojsonl"])
        .output()
        .unwrap();
    assert!(output.status.success());
    for event in self::events(&output) {
        if event["event"] == "progress" {
            assert_eq!(event["counter_id"], "processed_blocks");
            assert!(event["total"].is_null());
        }
    }
}

#[test]
fn verbose_runs_stay_ndjson_and_completed_is_last() {
    let dir = tempfile::tempdir().unwrap();
    let filters = filters_in(dir.path(), WAYS);
    let out = dir.path().join("out.parquet");
    let manifest = dir.path().join("manifest.json");
    let output = convert_plain(&fixture(), &filters, &out)
        .arg("-v")
        .arg("--manifest")
        .arg(&manifest)
        .env("RUST_LOG", "info,cosmo=not_a_level,=,cosmo=debug")
        .output()
        .unwrap();
    assert!(output.status.success());
    let events = events(&output); // every stderr line parsed as JSON
    let last = events.last().unwrap();
    assert_eq!(last["event"], "completed");
    assert_eq!(
        events.iter().filter(|e| e["event"] == "completed").count(),
        1
    );
    // The canonical format name, not the flag/extension spelling.
    assert_eq!(last["format"], "geoparquet");
    let artifact = &last["artifacts"][0];
    assert_eq!(artifact["path"], out.to_str().unwrap());
    assert_eq!(artifact["bytes"], fs::metadata(&out).unwrap().len());
    assert!(artifact["features"].as_u64().unwrap() > 0);
    assert_eq!(
        last,
        &serde_json::from_slice::<Value>(&fs::read(&manifest).unwrap()).unwrap()
    );
    // -v diagnostics were emitted, all before `completed`.
    assert!(events.iter().any(|e| e["event"] == "diagnostic"
        && e["fields"]["message"]
            .as_str()
            .is_some_and(|m| m.starts_with("Done!"))));
    // Invalid RUST_LOG directives are reported as events and otherwise ignored.
    let ignored: Vec<&Value> = events
        .iter()
        .filter(|e| e["event"] == "diagnostic" && e["fields"]["directive"].is_string())
        .collect();
    assert_eq!(ignored.len(), 2, "{ignored:?}");
    assert_eq!(ignored[0]["fields"]["directive"], "cosmo=not_a_level");
    assert_eq!(ignored[0]["level"], "WARN");
    // Only the attempt's own files exist: no manifest temp file survives.
    let mut names: Vec<_> = fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    assert_eq!(names, ["filters.yaml", "manifest.json", "out.parquet"]);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = |p: &Path| fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&manifest), mode(&out), "manifest mode matches outputs");
    }
}

#[test]
fn help_and_version_keep_clap_output() {
    for flag in ["--help", "--version"] {
        let output = command().arg(flag).output().unwrap();
        assert_eq!(output.status.code(), Some(0));
        assert!(output.stderr.is_empty());
        assert!(String::from_utf8(output.stdout).unwrap().contains("cosmo"));
    }
    let output = command().args(["convert", "--help"]).output().unwrap();
    assert_eq!(output.status.code(), Some(0));
    assert!(output.stderr.is_empty());
    assert!(String::from_utf8(output.stdout)
        .unwrap()
        .contains("--manifest"));
}

#[test]
fn failures_after_manifest_validation_leave_no_manifest_or_temp_file() {
    let dir = tempfile::tempdir().unwrap();
    let attempt = dir.path().join("attempt");
    fs::create_dir(&attempt).unwrap();
    let filters = filters_in(dir.path(), FILTERS);
    let manifest = attempt.join("manifest.json");
    let corrupt = dir.path().join("corrupt.osm.pbf");
    fs::write(&corrupt, b"this is not an OSM PBF file, not even close").unwrap();
    for (input, output) in [
        (corrupt.clone(), attempt.join("out.geojsonl")),
        (fixture(), dir.path().join("missing/out.geojsonl")),
    ] {
        let failed = failure(
            &convert_plain(&input, &filters, &output)
                .arg("--manifest")
                .arg(&manifest)
                .output()
                .unwrap(),
            1,
        );
        assert_eq!(failed["code"], "conversion_failed");
        let left: Vec<_> = fs::read_dir(&attempt)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .filter(|name| name != "out.geojsonl") // partial outputs are documented
            .collect();
        assert!(left.is_empty(), "{left:?}");
    }
}

#[test]
fn manifest_aliases_of_run_outputs_are_rejected_up_front() {
    let dir = tempfile::tempdir().unwrap();
    let filters = filters_in(dir.path(), FILTERS);
    let rejected = |command: &mut Command| {
        let failed = failure(&command.output().unwrap(), 1);
        assert_eq!(failed["class"], "input", "{failed}");
        assert!(
            !events(&command.output().unwrap())
                .iter()
                .any(|e| e["event"] == "phase"),
            "rejected before any work"
        );
    };

    // Multi-table output directory (not yet created).
    let two = dir.path().join("two.yaml");
    fs::write(&two, format!("{FILTERS}  other:\n    filter: 'amenity'\n    geometry:\n      node: true\n    columns: []\n")).unwrap();
    let outputs = dir.path().join("outputs");
    rejected(&mut convert(&two, &outputs, &outputs));
    assert!(!outputs.exists());

    // Explicit node cache path.
    let cache = dir.path().join("nodes.cache");
    let out = dir.path().join("out.geojsonl");
    rejected(
        convert(&filters, &out, &cache)
            .arg("--node-cache")
            .arg(&cache),
    );
    assert!(!cache.exists() && !out.exists());

    // The same file reached through a symlinked directory.
    #[cfg(unix)]
    {
        let real = dir.path().join("real");
        fs::create_dir(&real).unwrap();
        let link = dir.path().join("link");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        rejected(&mut convert(
            &filters,
            &real.join("same.geojsonl"),
            &link.join("same.geojsonl"),
        ));
        assert_eq!(fs::read_dir(&real).unwrap().count(), 0);
    }
}

#[test]
fn human_mode_output_is_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let human = || Command::new(env!("CARGO_BIN_EXE_cosmo"));
    let filters = filters_in(dir.path(), "tables: {}");
    let invalid = human().arg("validate").arg(&filters).output().unwrap();
    assert_eq!(invalid.status.code(), Some(1));
    assert!(invalid.stdout.is_empty());
    assert_eq!(
        String::from_utf8(invalid.stderr).unwrap(),
        "Error: CLI: Failed to compile filter config: Config must define at least one table (use 'table:' or 'tables:')\n"
    );

    fs::write(&filters, "tables:\n  trees: [oops\n").unwrap();
    let invalid = human().arg("validate").arg(&filters).output().unwrap();
    let stderr = String::from_utf8(invalid.stderr).unwrap();
    assert!(
        stderr.starts_with(&format!(
            "Error: Failed to load filter configuration from {filters:?}: failed to parse filter configuration {} as YAML: ",
            filters.display()
        )),
        "{stderr}"
    );

    fs::write(&filters, FILTERS).unwrap();
    let valid = human().arg("validate").arg(&filters).output().unwrap();
    assert_eq!(
        String::from_utf8(valid.stdout).unwrap(),
        "✓ Configuration is valid\n"
    );
    assert!(valid.stderr.is_empty());

    let out = dir.path().join("out.geojsonl");
    let converted = human()
        .args(["convert", "--node-cache-mode", "memory", "--input"])
        .arg(fixture())
        .arg("--filters")
        .arg(&filters)
        .arg("--output")
        .arg(&out)
        .output()
        .unwrap();
    assert!(converted.status.success());
    assert!(converted.stdout.is_empty());
    assert_eq!(
        String::from_utf8(converted.stderr).unwrap(),
        "\rPass 1/2: indexing: 0\rPass 1/2: indexing: 3119\n\rPass 2/2: blocks: 0\rPass 2/2: blocks: 3\n"
    );
}

/// A panic must end the event stream and the process at once: a worker-thread
/// panic is otherwise only re-raised after the remaining input has been drained.
#[cfg(debug_assertions)]
#[test]
fn panic_is_the_terminal_record_and_stops_the_run() {
    let dir = tempfile::tempdir().unwrap();
    let filters = filters_in(dir.path(), WAYS);
    // PBF is a sequence of blobs, so repeating the fixture gives a valid input with
    // enough data blocks (300) for several progress records after the first block.
    let input = dir.path().join("repeated.osm.pbf");
    fs::write(&input, fs::read(fixture()).unwrap().repeat(100)).unwrap();
    let out = dir.path().join("out.geojsonl");
    let manifest = dir.path().join("manifest.json");
    let run = |panic_at: Option<&str>| {
        let _ = fs::remove_file(&out);
        let mut command = convert_plain(&input, &filters, &out);
        command
            .args(["--node-cache-mode", "memory", "--manifest"])
            .arg(&manifest);
        if let Some(block) = panic_at {
            command.env("COSMO_DEBUG_PANIC_AT_BLOCK", block);
        }
        command.output().unwrap()
    };

    let output = run(Some("1"));
    let failed = failure(&output, 101);
    assert_eq!(
        (&failed["code"], &failed["class"], &failed["retryable"]),
        (&"internal_error".into(), &"internal".into(), &false.into())
    );
    let events = events(&output); // also: no plain-text panic report on stderr
    let blocks: Vec<u64> = events
        .iter()
        .filter(|e| e["counter_id"] == "processed_blocks")
        .map(|e| e["count"].as_u64().unwrap())
        .collect();
    assert_eq!(blocks, [0], "no extraction progress after the panic");
    assert!(!events.iter().any(|e| e["phase"] == "finalizing_outputs"));
    assert!(!manifest.exists());

    // The same input without the trigger does report those later records, so the
    // assertions above are about the panic and not about the input.
    let output = run(None);
    assert!(output.status.success());
    let counts: Vec<u64> = self::events(&output)
        .iter()
        .filter(|e| e["counter_id"] == "processed_blocks")
        .map(|e| e["count"].as_u64().unwrap())
        .collect();
    assert!(counts.contains(&100) && counts.contains(&300), "{counts:?}");
}

/// An allocation failure aborts the process; with `--json-events` the last
/// thing on stderr is then the preformatted `out_of_memory` record, and the
/// process still dies by SIGABRT. The trigger asks the system allocator for
/// more than any address space holds, so the real failure path runs.
#[cfg(all(unix, debug_assertions))]
#[test]
fn allocation_failure_abort_is_reported_as_out_of_memory() {
    use std::os::unix::process::ExitStatusExt;
    const SIGABRT: i32 = 6;

    let dir = tempfile::tempdir().unwrap();
    let filters = filters_in(dir.path(), WAYS);
    let input = dir.path().join("repeated.osm.pbf");
    fs::write(&input, fs::read(fixture()).unwrap().repeat(100)).unwrap();
    let out = dir.path().join("out.geojsonl");
    let manifest = dir.path().join("manifest.json");

    let output = convert_plain(&input, &filters, &out)
        .args(["--node-cache-mode", "memory", "--manifest"])
        .arg(&manifest)
        .env("COSMO_DEBUG_OOM_AT_BLOCK", "2")
        .output()
        .unwrap();
    assert_eq!(output.status.signal(), Some(SIGABRT), "{output:?}");
    assert_eq!(output.status.code(), None);
    assert!(!manifest.exists());

    let stderr = String::from_utf8(output.stderr).unwrap();
    // The runtime's own report (and, on macOS, the C allocator's) is plain
    // text; consumers skip lines that are not JSON.
    assert!(stderr.contains("memory allocation of"), "{stderr}");
    let records: Vec<Value> = stderr
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect();
    assert!(records.iter().any(|e| e["phase"] == "extracting_features"));
    assert!(!records.iter().any(|e| e["event"] == "completed"));
    assert!(!records.iter().any(|e| e["phase"] == "finalizing_outputs"));
    assert_eq!(
        records.iter().filter(|e| e["event"] == "failed").count(),
        1,
        "exactly one terminal record"
    );
    assert_eq!(
        records.last().unwrap(),
        &serde_json::json!({
            "event": "failed", "code": "out_of_memory", "class": "environment",
            "retryable": true,
            "message": "memory allocation failed; the process aborted",
            "schema_version": 1, "cosmo_version": env!("CARGO_PKG_VERSION")
        })
    );
    // The record is the last line, and starts on a line of its own: the
    // newline written in front of it leaves an empty line after complete output.
    let lines: Vec<&str> = stderr.lines().collect();
    let [.., before, last] = lines.as_slice() else {
        panic!("{stderr}")
    };
    assert_eq!(*before, "");
    assert!(last.starts_with(r#"{"event":"failed","code":"out_of_memory""#));
    assert!(stderr.ends_with("}\n"));

    // Without --json-events nothing changes: the same abort, no record.
    let human = Command::new(env!("CARGO_BIN_EXE_cosmo"))
        .args(["convert", "--node-cache-mode", "memory", "--input"])
        .arg(&input)
        .arg("--filters")
        .arg(&filters)
        .arg("--output")
        .arg(dir.path().join("human.geojsonl"))
        .env("COSMO_DEBUG_OOM_AT_BLOCK", "2")
        .output()
        .unwrap();
    assert_eq!(human.status.signal(), Some(SIGABRT));
    let stderr = String::from_utf8(human.stderr).unwrap();
    assert!(stderr.contains("memory allocation of"), "{stderr}");
    assert!(!stderr.contains("out_of_memory"), "{stderr}");
}

const RELATIONS: &str = "tables:\n  buildings:\n    filter: 'building'\n    geometry:\n      way: false\n      closed_way: polygon\n      relation: true\n    columns: []\n";

fn index_nodes(input: &Path, cache: &Path) -> Command {
    let mut command = command();
    command
        .args(["index-nodes", "--input"])
        .arg(input)
        .arg("--output")
        .arg(cache);
    command
}
fn index_nodes_verify(input: &Path, cache: &Path) -> Command {
    let mut command = command();
    command
        .args(["index-nodes", "--input"])
        .arg(input)
        .arg("--verify")
        .arg(cache);
    command
}
fn phases(events: &[Value]) -> Vec<&str> {
    events
        .iter()
        .filter(|e| e["event"] == "phase")
        .map(|e| e["phase"].as_str().unwrap())
        .collect()
}
fn counter_ids(events: &[Value]) -> std::collections::BTreeSet<&str> {
    events
        .iter()
        .filter(|e| e["event"] == "progress")
        .map(|e| e["counter_id"].as_str().unwrap())
        .collect()
}
fn sorted_lines(path: &Path) -> Vec<String> {
    let mut lines: Vec<String> = fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    lines.sort();
    lines
}

#[test]
fn node_cache_file_is_built_once_and_replaces_node_indexing() {
    let dir = tempfile::tempdir().unwrap();
    let cache = dir.path().join("fixture.nodecache");

    let built = index_nodes(&fixture(), &cache)
        .arg("--input-sha256")
        .output()
        .unwrap();
    assert!(built.status.success(), "{:?}", events(&built));
    assert!(built.stdout.is_empty());
    let build_events = events(&built);
    assert_eq!(phases(&build_events), ["indexing_nodes"]);
    assert_eq!(
        counter_ids(&build_events).into_iter().collect::<Vec<_>>(),
        ["indexed_nodes"]
    );
    let completed = build_events.last().unwrap();
    assert_eq!(completed["event"], "completed");
    assert!(completed["elapsed_seconds"].is_f64());
    let report = &completed["node_cache"];
    assert_eq!(report["path"], cache.to_str().unwrap());
    assert_eq!(report["bytes"], fs::metadata(&cache).unwrap().len());
    assert_eq!(report["bytes"], 4096 + 16 * 3119);
    assert_eq!(
        (&report["format_version"], &report["layout"]),
        (&1.into(), &"sparse".into())
    );
    assert_eq!(report["node_count"], 3119);
    assert!(report["max_node_id"].as_u64().unwrap() > 0);
    assert_eq!(
        report["input_bytes"],
        fs::metadata(fixture()).unwrap().len()
    );
    for digest in ["input_sample_digest", "input_sha256"] {
        let hex = report[digest].as_str().unwrap();
        assert!(hex.len() == 64 && hex.bytes().all(|b| b.is_ascii_hexdigit()));
    }
    let last_indexed = build_events
        .iter()
        .rfind(|e| e["counter_id"] == "indexed_nodes")
        .unwrap();
    assert_eq!(last_indexed["count"], 3119);
    assert!(last_indexed["total"].is_null());

    // Rebuilding replaces the file with identical bytes and leaves no temp file;
    // without --input-sha256 the full digest is null, the sample digest is the same.
    let first = fs::read(&cache).unwrap();
    let again = index_nodes(&fixture(), &cache)
        .arg("--input-sha256")
        .output()
        .unwrap();
    assert!(again.status.success());
    assert_eq!(first, fs::read(&cache).unwrap());
    let plain = dir.path().join("plain.nodecache");
    let plain_built = index_nodes(&fixture(), &plain).output().unwrap();
    let plain_report = events(&plain_built).last().unwrap()["node_cache"].clone();
    assert!(plain_report["input_sha256"].is_null());
    assert_eq!(
        plain_report["input_sample_digest"],
        report["input_sample_digest"]
    );
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 2);

    // The cache is used strictly read-only, and nothing is written to TMPDIR.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&cache, fs::Permissions::from_mode(0o444)).unwrap();
    }
    let scratch = dir.path().join("scratch");
    for (name, yaml, relations) in [("ways", WAYS, false), ("relations", RELATIONS, true)] {
        let work = dir.path().join(name);
        fs::create_dir(&work).unwrap();
        let filters = filters_in(&work, yaml);
        let reference = work.join("reference.geojsonl");
        let output = convert_plain(&fixture(), &filters, &reference)
            .output()
            .unwrap();
        assert!(output.status.success(), "{:?}", events(&output));

        let _ = fs::remove_dir_all(&scratch);
        fs::create_dir(&scratch).unwrap();
        let cached = work.join("cached.geojsonl");
        let output = convert_plain(&fixture(), &filters, &cached)
            .arg("--node-cache-file")
            .arg(&cache)
            .env("TMPDIR", &scratch)
            .output()
            .unwrap();
        assert!(output.status.success(), "{:?}", events(&output));
        assert_eq!(
            fs::read_dir(&scratch).unwrap().count(),
            0,
            "{name}: scratch"
        );
        let run = events(&output);
        assert_eq!(run.last().unwrap()["event"], "completed");
        let lines = sorted_lines(&cached);
        assert!(!lines.is_empty(), "{name}");
        assert_eq!(lines, sorted_lines(&reference), "{name}");

        let mut expected_phases = vec!["initializing_outputs"];
        let mut expected_counters = vec!["processed_blocks"];
        if relations {
            expected_phases.push("scanning_relations");
            expected_counters = vec![
                "processed_blocks",
                "scanned_way_blocks",
                "selected_relations",
            ];
        }
        expected_phases.extend(["extracting_features", "finalizing_outputs"]);
        assert_eq!(phases(&run), expected_phases, "{name}");
        assert_eq!(
            counter_ids(&run).into_iter().collect::<Vec<_>>(),
            expected_counters,
            "{name}"
        );
        for event in run.iter().filter(|e| e["event"] == "progress") {
            assert!(event["count"].is_u64() && event["unit"].is_string());
            if let Some(total) = event["total"].as_u64() {
                assert!(event["count"].as_u64().unwrap() <= total);
            }
        }
        // The fixture has no section index. With relations the member-way read
        // covered the whole input and so established the block total; without
        // it nothing read the input before extraction.
        let blocks = run
            .iter()
            .rfind(|e| e["counter_id"] == "processed_blocks")
            .unwrap();
        if relations {
            assert_eq!(blocks["count"], blocks["total"]);
        } else {
            assert!(blocks["total"].is_null());
        }
    }
}

#[test]
fn unusable_node_cache_files_fail_fast_as_environment() {
    let dir = tempfile::tempdir().unwrap();
    let filters = filters_in(dir.path(), WAYS);
    let cache = dir.path().join("fixture.nodecache");
    assert!(index_nodes(&fixture(), &cache)
        .output()
        .unwrap()
        .status
        .success());
    let good = fs::read(&cache).unwrap();

    // PBF is a sequence of blobs, so the fixture twice is a valid, different input.
    let other_input = dir.path().join("other.osm.pbf");
    fs::write(&other_input, fs::read(fixture()).unwrap().repeat(2)).unwrap();

    let truncated = dir.path().join("truncated.nodecache");
    fs::write(&truncated, &good[..good.len() - 16]).unwrap();
    let headerless = dir.path().join("headerless.nodecache");
    fs::write(&headerless, &good[..100]).unwrap();
    let garbage = dir.path().join("garbage.nodecache");
    fs::write(&garbage, vec![7u8; good.len()]).unwrap();
    let future = dir.path().join("future.nodecache");
    let mut bytes = good.clone();
    bytes[8] = 2;
    fs::write(&future, bytes).unwrap();
    let missing = dir.path().join("missing.nodecache");
    let fixture = fixture();

    let cases: [(&str, &Path, &Path, &str); 6] = [
        ("mismatch", &other_input, &cache, "different input"),
        ("truncated", &fixture, &truncated, "truncated"),
        ("headerless", &fixture, &headerless, "truncated"),
        ("garbage", &fixture, &garbage, "bad magic"),
        (
            "future",
            &fixture,
            &future,
            "unsupported node cache format version 2",
        ),
        ("missing", &fixture, &missing, "failed to open"),
    ];
    for (name, input, cache_file, expected) in cases {
        let out = dir.path().join(format!("{name}.geojsonl"));
        fs::write(&out, "an earlier result\n").unwrap();
        let manifest = dir.path().join(format!("{name}.json"));
        let output = convert_plain(input, &filters, &out)
            .arg("--node-cache-file")
            .arg(cache_file)
            .arg("--manifest")
            .arg(&manifest)
            .output()
            .unwrap();
        let failed = failure(&output, 1);
        assert_eq!(failed["code"], "node_cache_unusable", "{name}");
        assert_eq!(failed["class"], "environment", "{name}: {failed}");
        assert_eq!(failed["retryable"], true, "{name}");
        assert!(failed.get("diagnostics").is_none(), "{name}");
        let message = failed["message"].as_str().unwrap();
        assert!(message.contains(expected), "{name}: {message}");
        // Rejected before any output is created or any pass reads the input,
        // and never silently rebuilt.
        let run = events(&output);
        assert!(phases(&run).is_empty(), "{name}: {:?}", phases(&run));
        assert!(counter_ids(&run).is_empty(), "{name}");
        assert!(!manifest.exists(), "{name}");
        assert_eq!(
            fs::read_to_string(&out).unwrap(),
            "an earlier result\n",
            "{name}: an existing output is left alone"
        );

        // `index-nodes --verify` is the same check with the same verdict.
        let verified = index_nodes_verify(input, cache_file).output().unwrap();
        let verify_failed = failure(&verified, 1);
        assert_eq!(verify_failed["code"], "node_cache_unusable", "{name}");
        assert_eq!(verify_failed["class"], "environment", "{name}");
        assert_eq!(verify_failed["message"], failed["message"], "{name}");
    }

    // The mismatch message names both identities for the operator.
    let output = convert_plain(&other_input, &filters, &dir.path().join("m.geojsonl"))
        .arg("--node-cache-file")
        .arg(&cache)
        .output()
        .unwrap();
    let message = failure(&output, 1)["message"].as_str().unwrap().to_owned();
    let expected_len = fs::metadata(&fixture).unwrap().len();
    assert!(
        message.contains(&format!("cache expects {expected_len} bytes"))
            && message.contains(&format!("input has {} bytes", expected_len * 2)),
        "{message}"
    );

    // A supplied file is verified even when the tables need no node cache.
    let nodes_only = dir.path().join("nodes");
    fs::create_dir(&nodes_only).unwrap();
    let yaml = FILTERS.replace(
        "node: true",
        "node: true\n      way: false\n      closed_way: false",
    );
    let filters = filters_in(&nodes_only, &yaml);
    let output = convert_plain(&fixture, &filters, &nodes_only.join("out.geojsonl"))
        .arg("--node-cache-file")
        .arg(&truncated)
        .output()
        .unwrap();
    let failed = failure(&output, 1);
    assert_eq!(
        (&failed["code"], &failed["class"]),
        (&"node_cache_unusable".into(), &"environment".into())
    );
    assert!(!nodes_only.join("out.geojsonl").exists());
    let output = convert_plain(&fixture, &filters, &nodes_only.join("ok.geojsonl"))
        .arg("--node-cache-file")
        .arg(&cache)
        .output()
        .unwrap();
    assert!(output.status.success(), "{:?}", events(&output));
}

#[test]
fn index_nodes_failures_are_classified_and_publish_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let cache = dir.path().join("out.nodecache");

    let missing_input = index_nodes(&dir.path().join("absent.osm.pbf"), &cache)
        .output()
        .unwrap();
    let failed = failure(&missing_input, 1);
    assert_eq!(
        (&failed["code"], &failed["class"]),
        (&"indexing_failed".into(), &"environment".into())
    );

    let no_dir = index_nodes(&fixture(), &dir.path().join("absent/out.nodecache"))
        .output()
        .unwrap();
    assert_eq!(failure(&no_dir, 1)["class"], "environment");

    let stdout = index_nodes(&fixture(), Path::new("-")).output().unwrap();
    assert_eq!(failure(&stdout, 1)["class"], "input");

    // Not a PBF: nothing is published and no temporary file is left behind.
    let junk = dir.path().join("junk.osm.pbf");
    fs::write(&junk, b"this is not a pbf file at all").unwrap();
    let failed = failure(&index_nodes(&junk, &cache).output().unwrap(), 1);
    assert_eq!(failed["class"], "input", "{failed}");
    assert!(!cache.exists());
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);

    let usage = command().args(["index-nodes", "--nope"]).output().unwrap();
    assert_eq!(failure(&usage, 2)["code"], "invalid_arguments");

    // Human mode: the result is printed as JSON on stdout.
    let human = Command::new(env!("CARGO_BIN_EXE_cosmo"))
        .args(["index-nodes", "--input"])
        .arg(fixture())
        .arg("--output")
        .arg(&cache)
        .output()
        .unwrap();
    assert!(human.status.success());
    let report: Value = serde_json::from_slice(&human.stdout).unwrap();
    assert_eq!(report["node_count"], 3119);
}

/// A minimal PBF of plain nodes, one uncompressed data block per entry of
/// `blocks`, optionally declaring `Sort.Type_then_ID`.
fn node_pbf(declare_sorted: bool, blocks: &[&[i64]]) -> Vec<u8> {
    test_pbf(declare_sorted, blocks, &[])
}

/// [`node_pbf`] followed by one block of ways. Each way is (id, tagged, node
/// refs); a tagged way carries `highway=road`.
fn test_pbf(declare_sorted: bool, blocks: &[&[i64]], ways: &[(i64, bool, &[i64])]) -> Vec<u8> {
    let blocks: Vec<Vec<(i64, i64, i64)>> = blocks
        .iter()
        .map(|ids| ids.iter().map(|&id| (id, id * 1000, -id * 1000)).collect())
        .collect();
    let blocks: Vec<&[(i64, i64, i64)]> = blocks.iter().map(Vec::as_slice).collect();
    test_pbf_of(declare_sorted, &blocks, ways, None)
}

/// [`test_pbf`] with each node given as (id, raw lat, raw lon) and,
/// optionally, the node blocks' (granularity, lat_offset, lon_offset) in
/// nanodegrees. Without it the blocks leave the defaults (100, 0, 0), under
/// which a raw value is in units of 1e-7 degrees.
fn test_pbf_of(
    declare_sorted: bool,
    blocks: &[&[(i64, i64, i64)]],
    ways: &[(i64, bool, &[i64])],
    scale: Option<(i64, i64, i64)>,
) -> Vec<u8> {
    fn varint(out: &mut Vec<u8>, mut value: u64) {
        while value >= 0x80 {
            out.push((value as u8 & 0x7f) | 0x80);
            value >>= 7;
        }
        out.push(value as u8);
    }
    fn bytes(out: &mut Vec<u8>, field: u64, payload: &[u8]) {
        varint(out, field << 3 | 2);
        varint(out, payload.len() as u64);
        out.extend_from_slice(payload);
    }
    fn sint(out: &mut Vec<u8>, field: u64, value: i64) {
        varint(out, field << 3);
        varint(out, ((value << 1) ^ (value >> 63)) as u64);
    }
    fn blob(out: &mut Vec<u8>, blob_type: &str, payload: &[u8]) {
        let mut blob = Vec::new();
        bytes(&mut blob, 1, payload); // raw
        let mut header = Vec::new();
        bytes(&mut header, 1, blob_type.as_bytes());
        varint(&mut header, 3 << 3);
        varint(&mut header, blob.len() as u64);
        out.extend_from_slice(&(header.len() as u32).to_be_bytes());
        out.extend_from_slice(&header);
        out.extend_from_slice(&blob);
    }

    let mut header = Vec::new();
    bytes(&mut header, 4, b"OsmSchema-V0.6");
    if declare_sorted {
        bytes(&mut header, 5, b"Sort.Type_then_ID");
    }
    let mut out = Vec::new();
    blob(&mut out, "OSMHeader", &header);
    for nodes in blocks {
        let mut strings = Vec::new();
        bytes(&mut strings, 1, b"");
        let mut group = Vec::new();
        for &(id, lat, lon) in *nodes {
            let mut node = Vec::new();
            sint(&mut node, 1, id);
            sint(&mut node, 8, lat);
            sint(&mut node, 9, lon);
            bytes(&mut group, 1, &node);
        }
        let mut block = Vec::new();
        bytes(&mut block, 1, &strings);
        bytes(&mut block, 2, &group);
        if let Some((granularity, lat_offset, lon_offset)) = scale {
            for (field, value) in [(17, granularity), (19, lat_offset), (20, lon_offset)] {
                varint(&mut block, field << 3);
                varint(&mut block, value as u64);
            }
        }
        blob(&mut out, "OSMData", &block);
    }
    if !ways.is_empty() {
        let mut strings = Vec::new();
        for string in ["", "highway", "road"] {
            bytes(&mut strings, 1, string.as_bytes());
        }
        let mut group = Vec::new();
        for &(id, tagged, refs) in ways {
            let mut way = Vec::new();
            varint(&mut way, 1 << 3);
            varint(&mut way, id as u64);
            if tagged {
                bytes(&mut way, 2, &[1]); // keys: "highway"
                bytes(&mut way, 3, &[2]); // vals: "road"
            }
            let mut deltas = Vec::new();
            let mut previous = 0;
            for &node in refs {
                let delta: i64 = node - previous;
                varint(&mut deltas, ((delta << 1) ^ (delta >> 63)) as u64);
                previous = node;
            }
            bytes(&mut way, 8, &deltas);
            bytes(&mut group, 3, &way);
        }
        let mut block = Vec::new();
        bytes(&mut block, 1, &strings);
        bytes(&mut block, 2, &group);
        blob(&mut out, "OSMData", &block);
    }
    out
}

#[test]
fn missing_way_nodes_are_totalled_in_completed_and_summarized_once() {
    const SUMMARY: &str = "2 way(s) reference 3 node(s) that are not in the input";
    let dir = tempfile::tempdir().unwrap();
    // Two tables select the same ways: a way must still count once.
    let filters = filters_in(
        dir.path(),
        &format!("{WAYS}  again:\n    filter: 'highway'\n    geometry:\n      way: linestring\n    columns: []\n"),
    );
    let input = dir.path().join("clipped.osm.pbf");
    let ways: &[(i64, bool, &[i64])] = &[
        (10, true, &[1, 2, 3]),      // complete
        (11, true, &[1, 99, 2, 98]), // two refs missing: nodes 1 and 2 left, withheld
        (12, true, &[97, 3]),        // one ref missing: one node left, never written
        (13, false, &[96, 95]),      // selected by no table: never looked up
    ];
    fs::write(&input, test_pbf(true, &[&[1, 2], &[3, 4]], ways)).unwrap();
    let cache = dir.path().join("clipped.nodecache");
    let built = index_nodes(&input, &cache).output().unwrap();
    assert!(built.status.success(), "{:?}", events(&built));

    let summaries = |events: &[Value]| -> Vec<String> {
        events
            .iter()
            .filter(|e| e["event"] == "diagnostic")
            .filter_map(|e| e["fields"]["message"].as_str())
            .filter(|message| message.contains("way(s) reference"))
            .map(str::to_owned)
            .collect()
    };

    // Every node store reports the same totals, and so does the needed-nodes
    // strategy (`--selective on`) as the passes it replaces (`off`).
    let store_options: [&[&str]; 8] = [
        &[],
        &["--selective", "on"],
        &["--selective", "on", "--node-cache-mode", "dense"],
        &["--selective", "off"],
        &["--node-cache-mode", "memory"],
        &["--node-cache-mode", "sparse"],
        &["--node-cache-mode", "dense"],
        &["--node-cache-file", cache.to_str().unwrap()],
    ];
    for (run, options) in store_options.iter().enumerate() {
        let outputs = dir.path().join(format!("out-{run}"));
        let manifest = dir.path().join(format!("manifest-{run}.json"));
        // No `--missing-nodes`: the default policy, `drop`.
        let output = convert_plain(&input, &filters, &outputs)
            .env_remove("COSMO_MISSING_NODES")
            .args(["--format", "geojsonl", "--manifest"])
            .arg(&manifest)
            .args(*options)
            .output()
            .unwrap();
        let events = events(&output);
        assert!(output.status.success(), "{options:?}: {events:?}");

        let completed = events.last().unwrap();
        assert_eq!(completed["event"], "completed");
        assert_eq!(completed["ways_with_missing_nodes"], 2, "{options:?}");
        assert_eq!(completed["missing_node_refs"], 3, "{options:?}");
        // The default policy, recorded; it withholds way 11, which two
        // tables selected and which counts once.
        assert_eq!(completed["missing_nodes"], "drop", "{options:?}");
        assert_eq!(completed["ways_dropped_missing_nodes"], 1, "{options:?}");
        let manifest: Value = serde_json::from_slice(&fs::read(&manifest).unwrap()).unwrap();
        assert_eq!(completed, &manifest);

        // Per table, the complete way and nothing else.
        for artifact in completed["artifacts"].as_array().unwrap() {
            assert_eq!(artifact["features"], 1, "{options:?}");
            let lines = sorted_lines(Path::new(artifact["path"].as_str().unwrap()));
            let lengths: Vec<usize> = lines
                .iter()
                .map(|line| {
                    let feature: Value = serde_json::from_str(line).unwrap();
                    feature["geometry"]["coordinates"].as_array().unwrap().len()
                })
                .collect();
            assert_eq!(lengths, [3], "{options:?}: {lines:?}");
        }

        let seen = summaries(&events);
        assert_eq!(seen.len(), 1, "{options:?}: {seen:?}");
        assert!(seen[0].starts_with(SUMMARY), "{}", seen[0]);
        assert!(!seen[0].contains('/') && !seen[0].contains("clipped"));
        let warn = events
            .iter()
            .find(|e| e["fields"]["message"] == seen[0].as_str())
            .unwrap();
        assert_eq!(warn["level"], "WARN");
    }

    // A clean run: both totals present as the number 0, and no summary.
    let manifest = dir.path().join("clean.json");
    let clean = convert(&filters, &dir.path().join("clean"), &manifest)
        .env_remove("COSMO_MISSING_NODES")
        .output()
        .unwrap();
    let events = events(&clean);
    assert!(clean.status.success(), "{events:?}");
    let completed = events.last().unwrap();
    assert_eq!(completed["missing_node_refs"].as_u64(), Some(0));
    assert_eq!(completed["ways_with_missing_nodes"].as_u64(), Some(0));
    assert_eq!(completed["ways_dropped_missing_nodes"].as_u64(), Some(0));
    assert_eq!(completed["missing_nodes"], "drop");
    assert!(summaries(&events).is_empty());
    let manifest: Value = serde_json::from_slice(&fs::read(&manifest).unwrap()).unwrap();
    assert_eq!(completed, &manifest);

    // Nodes only: no way node is looked up, and the fields are still there.
    let nodes_only = filters_in(dir.path(), FILTERS);
    let output = convert_plain(&fixture(), &nodes_only, &dir.path().join("trees.geojsonl"))
        .output()
        .unwrap();
    let events = self::events(&output);
    assert!(output.status.success(), "{events:?}");
    let completed = events.last().unwrap();
    assert_eq!(completed["missing_node_refs"].as_u64(), Some(0));
    assert_eq!(completed["ways_with_missing_nodes"].as_u64(), Some(0));
}

/// `--missing-nodes`: what is written, counted and recorded under each
/// policy, identically whatever supplies the node coordinates.
#[test]
fn missing_nodes_policy_decides_what_is_written_and_is_recorded() {
    // Open ways as lines and closed ways as polygons in one table, every
    // way as a centroid in the second, every way as a line in the third.
    const TABLES: &str = "tables:\n  shapes:\n    filter: 'highway'\n    geometry:\n      way: linestring\n      closed_way: polygon\n    columns:\n      - name: id\n        source: 'meta:id'\n        type: integer\n  centres:\n    filter: 'highway'\n    geometry:\n      way: centroid\n      closed_way: centroid\n    columns:\n      - name: id\n        source: 'meta:id'\n        type: integer\n  lines:\n    filter: 'highway'\n    geometry:\n      way: linestring\n      closed_way: linestring\n    columns:\n      - name: id\n        source: 'meta:id'\n        type: integer\n";
    let dir = tempfile::tempdir().unwrap();
    let filters = filters_in(dir.path(), TABLES);
    let input = dir.path().join("clipped.osm.pbf");
    let ways: &[(i64, bool, &[i64])] = &[
        (10, true, &[1, 2, 3]),         // complete
        (11, true, &[1, 99, 2, 98]),    // two refs missing, nodes 1 and 2 left
        (12, true, &[97, 3]),           // one node left: never written
        (13, false, &[96, 95]),         // selected by no table: never looked up
        (14, true, &[1, 2, 4, 1]),      // complete, closed
        (15, true, &[1, 2, 94, 4, 1]),  // closed, an inner node missing
        (16, true, &[93, 2, 3, 4, 93]), // closed, its closing node missing
    ];
    fs::write(&input, test_pbf(true, &[&[1, 2], &[3, 4]], ways)).unwrap();
    let cache = dir.path().join("clipped.nodecache");
    let built = index_nodes(&input, &cache).output().unwrap();
    assert!(built.status.success(), "{:?}", events(&built));

    // (id, geometry type, number of positions) of each feature of a table.
    let features = |path: &str| -> Vec<(i64, String, usize)> {
        fs::read_to_string(path)
            .unwrap()
            .lines()
            .map(|line| {
                let feature: Value = serde_json::from_str(line).unwrap();
                let geometry = &feature["geometry"];
                let coordinates = &geometry["coordinates"];
                let positions = match geometry["type"].as_str().unwrap() {
                    "Point" => 1,
                    "Polygon" => coordinates[0].as_array().unwrap().len(),
                    _ => coordinates.as_array().unwrap().len(),
                };
                (
                    feature["properties"]["id"].as_i64().unwrap(),
                    geometry["type"].as_str().unwrap().to_owned(),
                    positions,
                )
            })
            .collect()
    };
    let shape = |id: i64, kind: &str, positions: usize| (id, kind.to_owned(), positions);

    let mut outputs_by_store: Vec<(String, Vec<u8>)> = Vec::new();
    for policy in ["shorten", "drop", "drop-areas"] {
        for (run, options) in node_store_options(&cache).iter().enumerate() {
            for (format, by_env) in [("geojsonl", false), ("geojsonl", true), ("parquet", false)] {
                let outputs = dir.path().join(format!("{policy}-{run}-{format}-{by_env}"));
                let manifest = dir
                    .path()
                    .join(format!("{policy}-{run}-{format}-{by_env}.json"));
                let mut command = convert_plain(&input, &filters, &outputs);
                command
                    .env_remove("COSMO_SELECTIVE")
                    .env_remove("COSMO_MISSING_NODES")
                    .args(["--format", format, "--manifest"])
                    .arg(&manifest)
                    .args(options);
                if by_env {
                    command.env("COSMO_MISSING_NODES", policy);
                } else {
                    command.args(["--missing-nodes", policy]);
                }
                let output = command.output().unwrap();
                let events = events(&output);
                let context = format!("{policy} {options:?} {format}");
                assert!(output.status.success(), "{context}: {events:?}");

                let completed = events.last().unwrap();
                assert_eq!(completed["event"], "completed");
                assert_eq!(completed["missing_nodes"], policy, "{context}");
                // Counted the same under both policies: ways 11, 12, 15, 16.
                assert_eq!(completed["ways_with_missing_nodes"], 4, "{context}");
                assert_eq!(completed["missing_node_refs"], 6, "{context}");
                // Written by `shorten` and withheld by `drop`: 11, 15, 16; by
                // `drop-areas`, from the tables that do not take closed ways
                // as lines: 15, 16.
                let dropped = match policy {
                    "drop" => 3,
                    "drop-areas" => 2,
                    _ => 0,
                };
                assert_eq!(
                    completed["ways_dropped_missing_nodes"], dropped,
                    "{context}"
                );
                let manifest: Value =
                    serde_json::from_slice(&fs::read(&manifest).unwrap()).unwrap();
                assert_eq!(completed, &manifest);

                let summary: Vec<&str> = events
                    .iter()
                    .filter_map(|e| e["fields"]["message"].as_str())
                    .filter(|message| message.contains("way(s) reference"))
                    .collect();
                assert_eq!(summary.len(), 1, "{context}: {summary:?}");
                assert!(
                    summary[0]
                        .starts_with("4 way(s) reference 6 node(s) that are not in the input"),
                    "{}",
                    summary[0]
                );
                assert_eq!(
                    summary[0].contains(
                        "None of those ways was written (--missing-nodes drop); 3 of them"
                    ),
                    policy == "drop",
                    "{}",
                    summary[0]
                );
                assert_eq!(
                    summary[0].contains(
                        "2 of those ways are closed ways that were not written as areas \
                         (--missing-nodes drop-areas)"
                    ),
                    policy == "drop-areas",
                    "{}",
                    summary[0]
                );

                let artifacts = completed["artifacts"].as_array().unwrap();
                let path_of = |table: &str| {
                    let artifact = artifacts.iter().find(|a| a["table"] == table).unwrap();
                    (
                        artifact["path"].as_str().unwrap().to_owned(),
                        artifact["features"].as_u64().unwrap(),
                    )
                };
                let (shapes, shape_count) = path_of("shapes");
                let (centres, centre_count) = path_of("centres");
                let (lines, line_count) = path_of("lines");
                // The areas table and the centroid table agree; the table
                // that takes closed ways as lines differs under `drop-areas`.
                let (written, written_lines) = match policy {
                    "drop" => (2, 2),
                    "drop-areas" => (3, 5),
                    _ => (5, 5),
                };
                assert_eq!(
                    (shape_count, centre_count, line_count),
                    (written, written, written_lines),
                    "{context}"
                );
                if format == "geojsonl" {
                    let expected_shapes = match policy {
                        "drop" => vec![shape(10, "LineString", 3), shape(14, "Polygon", 4)],
                        // The open way is shortened; of the closed ways only
                        // the complete one is written.
                        "drop-areas" => vec![
                            shape(10, "LineString", 3),
                            shape(11, "LineString", 2),
                            shape(14, "Polygon", 4),
                        ],
                        _ => vec![
                            shape(10, "LineString", 3),
                            // What is left of each way with missing nodes:
                            shape(11, "LineString", 2),
                            shape(14, "Polygon", 4),
                            // still closed, so a polygon with one corner less;
                            shape(15, "Polygon", 4),
                            // no longer closed, so a line.
                            shape(16, "LineString", 3),
                        ],
                    };
                    assert_eq!(features(&shapes), expected_shapes, "{context}");
                    let ids: Vec<i64> = features(&centres).iter().map(|f| f.0).collect();
                    let expected_ids: Vec<i64> = expected_shapes.iter().map(|f| f.0).collect();
                    assert_eq!(ids, expected_ids, "{context}");
                    assert!(features(&centres).iter().all(|f| f.1 == "Point"));
                    // `closed_way: linestring`: `drop-areas` is `shorten`.
                    let expected_lines = if policy == "drop" {
                        vec![shape(10, "LineString", 3), shape(14, "LineString", 4)]
                    } else {
                        vec![
                            shape(10, "LineString", 3),
                            shape(11, "LineString", 2),
                            shape(14, "LineString", 4),
                            shape(15, "LineString", 4),
                            shape(16, "LineString", 3),
                        ]
                    };
                    assert_eq!(features(&lines), expected_lines, "{context}");
                }
                if !by_env {
                    for (table, path) in [
                        ("shapes", &shapes),
                        ("centres", &centres),
                        ("lines", &lines),
                    ] {
                        outputs_by_store.push((
                            format!("{policy} {format} {table}"),
                            fs::read(path).unwrap(),
                        ));
                    }
                }
            }
        }
    }
    // Every policy gives the same bytes with every node cache mode, with the
    // needed-nodes strategy off and on, and with a persisted cache.
    assert_eq!(
        outputs_by_store.len(),
        3 * node_store_options(&cache).len() * 2 * 3
    );
    for (label, bytes) in &outputs_by_store {
        let (_, first) = outputs_by_store.iter().find(|(l, _)| l == label).unwrap();
        assert!(bytes == first, "{label} differs between node stores");
    }
    // Under `drop-areas` the table of lines is the one `shorten` writes.
    for format in ["geojsonl", "parquet"] {
        let of = |policy: &str| {
            let label = format!("{policy} {format} lines");
            &outputs_by_store
                .iter()
                .find(|(l, _)| *l == label)
                .unwrap()
                .1
        };
        assert!(of("drop-areas") == of("shorten"), "{format}");
        assert!(of("drop-areas") != of("drop"), "{format}");
    }

    // Anything else is rejected by argument parsing.
    let output = convert_plain(&input, &filters, &dir.path().join("never"))
        .args(["--missing-nodes", "polygons"])
        .output()
        .unwrap();
    assert_eq!(failure(&output, 2)["code"], "invalid_arguments");
}

/// Every node as a point and every way as a line; no columns.
const POINTS_AND_LINES: &str =
    "tables:\n  features:\n    filter: {}\n    geometry:\n      node: true\n      way: linestring\n    columns: []\n";
const FINER_THAN_CACHE: &str =
    "coordinates finer than 1e-7 degrees are rounded for way and relation geometry";

/// The text of the `coordinates` member of each GeoJSONL line: numbers are
/// written in their shortest form that reads back as the same `f64`, so equal
/// text is equal bits.
fn coordinate_texts(path: &Path) -> Vec<String> {
    fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| {
            let (_, rest) = line.split_once("\"coordinates\":").expect(line);
            rest.chars()
                .take_while(|c| "[]-+.,e0123456789".contains(*c))
                .collect()
        })
        .collect()
}

/// The options of every way node coordinates reach a way: each node cache
/// mode, the needed-nodes strategy, and a persisted cache.
fn node_store_options(cache: &Path) -> Vec<Vec<&str>> {
    vec![
        vec![],
        vec!["--selective", "off"],
        vec!["--selective", "on"],
        vec!["--selective", "off", "--node-cache-mode", "sparse"],
        vec!["--selective", "off", "--node-cache-mode", "compact"],
        vec!["--selective", "off", "--node-cache-mode", "dense"],
        vec!["--selective", "off", "--node-cache-mode", "memory"],
        vec!["--node-cache-file", cache.to_str().unwrap()],
    ]
}

#[test]
fn a_node_has_the_same_coordinates_as_a_point_and_as_a_way_vertex() {
    // (lat, lon) in the PBF's units of 1e-7 degrees, and the text of the
    // nearest f64 of each. `1e-9 * nanodegrees` is one bit off for most of
    // these (1e-7 would be written 1.0000000000000001e-7, 40.7127753 as
    // 40.712775300000004), and truncating into the node cache instead of
    // rounding would move several by a whole 1e-7.
    type Node = ((i64, i64), (&'static str, &'static str));
    let nodes: [Node; 10] = [
        ((1, -1), ("1e-7", "-1e-7")),
        ((3, 7), ("3e-7", "7e-7")),
        ((1_000_000, -1_000_000), ("0.1", "-0.1")),
        ((3_000_000, 407_127_753), ("0.3", "40.7127753")),
        ((450_000_000, 1_799_999_999), ("45.0", "179.9999999")),
        ((-900_000_000, -1_800_000_000), ("-90.0", "-180.0")),
        ((899_999_999, 0), ("89.9999999", "0.0")),
        ((0, 1_234_567), ("0.0", "0.1234567")),
        ((515_073_509, -1_277_583), ("51.5073509", "-0.1277583")),
        (
            (-338_688_197, 1_512_092_955),
            ("-33.8688197", "151.2092955"),
        ),
    ];
    let raw: Vec<(i64, i64, i64)> = nodes
        .iter()
        .enumerate()
        .map(|(index, ((lat, lon), _))| (index as i64 + 1, *lat, *lon))
        .collect();
    let refs: Vec<i64> = (1..=nodes.len() as i64).collect();
    let points: Vec<String> = nodes
        .iter()
        .map(|(_, (lat, lon))| format!("[{lon},{lat}]"))
        .collect();
    let line = format!("[{}]", points.join(","));

    let dir = tempfile::tempdir().unwrap();
    let filters = filters_in(dir.path(), POINTS_AND_LINES);
    let input = dir.path().join("grid.osm.pbf");
    fs::write(
        &input,
        test_pbf_of(true, &[&raw[..4], &raw[4..]], &[(100, true, &refs)], None),
    )
    .unwrap();
    let cache = dir.path().join("grid.nodecache");
    let built = index_nodes(&input, &cache).output().unwrap();
    assert!(built.status.success(), "{:?}", events(&built));

    for (run, options) in node_store_options(&cache).iter().enumerate() {
        let output = dir.path().join(format!("out-{run}.geojsonl"));
        let result = convert_plain(&input, &filters, &output)
            .env_remove("COSMO_SELECTIVE")
            .args(options)
            .output()
            .unwrap();
        let events = events(&result);
        assert!(result.status.success(), "{options:?}: {events:?}");
        let mut expected = points.clone();
        expected.push(line.clone());
        assert_eq!(coordinate_texts(&output), expected, "{options:?}");
        // Default granularity: nothing is rounded, nothing to say.
        assert!(
            !events.iter().any(|e| e["fields"]["message"]
                .as_str()
                .is_some_and(|m| m.contains(FINER_THAN_CACHE))),
            "{options:?}"
        );
    }
}

#[test]
fn fixture_coordinates_have_at_most_seven_decimals() {
    const FEATURES: &str = "tables:\n  features:\n    filter: {}\n    geometry:\n      node: true\n      way: linestring\n      closed_way: polygon\n      relation: true\n    columns: []\n";
    let dir = tempfile::tempdir().unwrap();
    let filters = filters_in(dir.path(), FEATURES);
    let output = dir.path().join("features.geojsonl");
    let result = convert_plain(&fixture(), &filters, &output)
        .output()
        .unwrap();
    assert!(result.status.success(), "{:?}", events(&result));
    let lines = fs::read_to_string(&output).unwrap();
    let (mut points, mut numbers) = (0, 0);
    for (line, coordinates) in lines.lines().zip(coordinate_texts(&output)) {
        points += usize::from(line.contains("\"type\":\"Point\""));
        for number in coordinates
            .split(|c| "[],".contains(c))
            .filter(|n| !n.is_empty())
        {
            numbers += 1;
            // The fixture is nowhere near 0, so no exponent form.
            let decimals = number.split_once('.').map_or(0, |(_, d)| d.len());
            assert!(decimals <= 7 && !number.contains('e'), "{number} in {line}");
        }
    }
    assert!(points > 100 && numbers > 2 * points, "{points} {numbers}");
}

#[test]
fn coordinates_finer_than_the_node_cache_are_rounded_for_ways_with_one_warning() {
    // Nanodegrees. Points keep them; way vertices are the nearest 1e-7
    // degrees (truncation would give 0.1234567, -0.1234567, 1e-7, -1e-7, 1.0).
    let nodes: [(i64, i64, i64); 3] = [
        (1, 123_456_751, -123_456_789),
        (2, 151, -189),
        (3, 1_000_000_051, 211),
    ];
    let points = [
        "[-0.123456789,0.123456751]",
        "[-1.89e-7,1.51e-7]",
        "[2.11e-7,1.000000051]",
    ];
    let line = "[[-0.1234568,0.1234568],[-2e-7,2e-7],[2e-7,1.0000001]]";

    let dir = tempfile::tempdir().unwrap();
    let filters = filters_in(dir.path(), POINTS_AND_LINES);
    let warnings = |events: &[Value]| -> Vec<Value> {
        events
            .iter()
            .filter(|e| {
                e["fields"]["message"]
                    .as_str()
                    .is_some_and(|m| m.contains(FINER_THAN_CACHE))
            })
            .cloned()
            .collect()
    };
    // The same coordinates at granularity 1, and at the default granularity
    // with offsets that are not multiples of 100 nanodegrees.
    let by_offset: Vec<(i64, i64, i64)> = nodes
        .iter()
        .map(|&(id, lat, lon)| (id, (lat - 51) / 100, (lon - 11).div_euclid(100)))
        .collect();
    assert!(by_offset
        .iter()
        .zip(&nodes)
        .all(|(raw, node)| raw.1 * 100 + 51 == node.1 && raw.2 * 100 + 11 == node.2));
    let inputs = [
        ("granularity", nodes.to_vec(), (1, 0, 0)),
        ("offsets", by_offset, (100, 51, 11)),
    ];
    for (name, raw, scale) in inputs {
        let input = dir.path().join(format!("{name}.osm.pbf"));
        // Two node blocks: still one warning.
        fs::write(
            &input,
            test_pbf_of(
                true,
                &[&raw[..2], &raw[2..]],
                &[(100, true, &[1, 2, 3])],
                Some(scale),
            ),
        )
        .unwrap();
        let cache = dir.path().join(format!("{name}.nodecache"));
        let built = index_nodes(&input, &cache).output().unwrap();
        let built_events = events(&built);
        assert!(built.status.success(), "{built_events:?}");
        assert_eq!(warnings(&built_events).len(), 1, "{name}: {built_events:?}");

        for (run, options) in node_store_options(&cache).iter().enumerate() {
            let output = dir.path().join(format!("{name}-{run}.geojsonl"));
            let result = convert_plain(&input, &filters, &output)
                .env_remove("COSMO_SELECTIVE")
                .args(options)
                .output()
                .unwrap();
            let events = events(&result);
            assert!(result.status.success(), "{name} {options:?}: {events:?}");
            let mut expected: Vec<&str> = points.to_vec();
            expected.push(line);
            assert_eq!(coordinate_texts(&output), expected, "{name} {options:?}");

            // Whoever reads the node coordinates says so, once: with a
            // persisted cache that was `index-nodes`, above.
            let seen = warnings(&events);
            let reads_nodes = !options.contains(&"--node-cache-file");
            assert_eq!(seen.len(), usize::from(reads_nodes), "{name} {options:?}");
            assert!(seen.iter().all(|warning| warning["level"] == "WARN"));
        }
    }
}

#[test]
fn input_order_problems_are_reported_as_diagnostics() {
    const UNSORTED: &str = "Input node IDs are not sorted.";
    const UNDECLARED: &str = "Input node IDs are sorted, but the file header does not declare";
    let dir = tempfile::tempdir().unwrap();
    let filters = filters_in(dir.path(), WAYS);
    // Diagnostics about the input's order, as (level, message), from a
    // default-mode (auto) run that needs the node cache.
    let run = |name: &str, declare_sorted: bool, blocks: &[&[i64]], verbose: bool| {
        let input = dir.path().join(name);
        fs::write(&input, node_pbf(declare_sorted, blocks)).unwrap();
        let mut command = convert_plain(&input, &filters, &dir.path().join("out.geojsonl"));
        if verbose {
            command.arg("-v");
        }
        let output = command.output().unwrap();
        let events = events(&output);
        assert!(output.status.success(), "{events:?}");
        events
            .iter()
            .filter(|e| e["event"] == "diagnostic")
            .filter_map(|e| {
                let message = e["fields"]["message"].as_str()?;
                (message.starts_with(UNSORTED) || message.starts_with(UNDECLARED))
                    .then(|| (e["level"].as_str().unwrap().to_owned(), message.to_owned()))
            })
            .collect::<Vec<_>>()
    };

    // Unsorted node IDs: a warning, without -v, whatever the header claims.
    for declare_sorted in [false, true] {
        let seen = run(
            "unsorted.osm.pbf",
            declare_sorted,
            &[&[1, 2], &[5, 3]],
            false,
        );
        assert_eq!(seen.len(), 1, "{seen:?}");
        let (level, message) = &seen[0];
        assert_eq!(level, "WARN");
        assert!(message.starts_with(UNSORTED) && message.contains("osmium sort"));
        // Forwardable: no input path, no slowdown figure.
        assert!(!message.contains("unsorted.osm.pbf") && !message.contains('/'));
        assert!(!message.chars().any(|c| c.is_ascii_digit()), "{message}");
    }

    // Sorted but undeclared: informational only, so silent without -v.
    let sorted: &[&[i64]] = &[&[1, 2], &[3, 5]];
    assert!(run("undeclared.osm.pbf", false, sorted, false).is_empty());
    let seen = run("undeclared.osm.pbf", false, sorted, true);
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert_eq!(seen[0].0, "INFO");
    assert!(seen[0].1.starts_with(UNDECLARED) && seen[0].1.contains("osmium sort"));
    assert!(!seen[0].1.contains("undeclared.osm.pbf") && !seen[0].1.contains('/'));

    // Sorted and declared: nothing to say, even with -v.
    assert!(run("sorted.osm.pbf", true, sorted, true).is_empty());
    assert!(run("sorted.osm.pbf", true, sorted, false).is_empty());
}

#[test]
fn index_nodes_verify_runs_the_job_check_and_writes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let store = dir.path().join("store");
    fs::create_dir(&store).unwrap();
    let cache = store.join("fixture.nodecache");
    let built = index_nodes(&fixture(), &cache)
        .arg("--input-sha256")
        .output()
        .unwrap();
    assert!(built.status.success(), "{:?}", events(&built));
    let mut build_report = events(&built).last().unwrap()["node_cache"].clone();
    let bytes = fs::read(&cache).unwrap();
    // The build reports the digest of the file it published; a plain --verify
    // does not read the file and reports null.
    assert_eq!(build_report["file_sha256"], sha256_hex(&bytes));
    build_report["file_sha256"] = Value::Null;

    // Read-only file in a read-only directory, and an empty scratch directory.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&cache, fs::Permissions::from_mode(0o444)).unwrap();
        fs::set_permissions(&store, fs::Permissions::from_mode(0o555)).unwrap();
    }
    let scratch = dir.path().join("scratch");
    fs::create_dir(&scratch).unwrap();

    let verified = index_nodes_verify(&fixture(), &cache)
        .env("TMPDIR", &scratch)
        .current_dir(&scratch)
        .output()
        .unwrap();
    assert!(verified.status.success(), "{:?}", events(&verified));
    assert!(verified.stdout.is_empty());
    let run = events(&verified);
    assert!(phases(&run).is_empty() && counter_ids(&run).is_empty());
    let completed = run.last().unwrap();
    assert_eq!(completed["event"], "completed");
    assert!(completed["elapsed_seconds"].is_f64());
    // The same object the build reported, including the recorded full digest.
    assert_eq!(completed["node_cache"], build_report);
    assert!(completed["node_cache"]["input_sha256"].is_string());

    assert_eq!(fs::read(&cache).unwrap(), bytes);
    assert_eq!(fs::read_dir(&store).unwrap().count(), 1);
    assert_eq!(fs::read_dir(&scratch).unwrap().count(), 0);

    // Human mode prints the same object on stdout.
    let human = Command::new(env!("CARGO_BIN_EXE_cosmo"))
        .args(["index-nodes", "--input"])
        .arg(fixture())
        .arg("--verify")
        .arg(&cache)
        .output()
        .unwrap();
    assert!(human.status.success());
    assert!(human.stderr.is_empty());
    let report: Value = serde_json::from_slice(&human.stdout).unwrap();
    assert_eq!(report, build_report);

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&store, fs::Permissions::from_mode(0o755)).unwrap();
    }

    // A missing input is not the cache's fault.
    let no_input = index_nodes_verify(&dir.path().join("absent.osm.pbf"), &cache)
        .output()
        .unwrap();
    let failed = failure(&no_input, 1);
    assert_eq!(
        (&failed["code"], &failed["class"]),
        (&"indexing_failed".into(), &"environment".into())
    );

    // Building and verifying are separate invocations; one of them is required.
    for extra in [vec!["--output", "x.nodecache"], vec!["--input-sha256"]] {
        let usage = index_nodes_verify(&fixture(), &cache)
            .args(&extra)
            .output()
            .unwrap();
        assert_eq!(failure(&usage, 2)["code"], "invalid_arguments", "{extra:?}");
    }
    let neither = command()
        .args(["index-nodes", "--input"])
        .arg(fixture())
        .output()
        .unwrap();
    assert_eq!(failure(&neither, 2)["code"], "invalid_arguments");
}

#[test]
fn compressed_node_cache_layouts_are_reported_and_give_identical_output() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = fixture();
    let sparse = dir.path().join("sparse.nodecache");
    let built = index_nodes(&fixture, &sparse).output().unwrap();
    let sparse_report = events(&built).last().unwrap()["node_cache"].clone();
    assert_eq!(sparse_report["layout"], "sparse");
    assert!(sparse_report["codec"].is_null() && sparse_report["block_size"].is_null());

    let references: Vec<_> = [("ways", WAYS), ("relations", RELATIONS)]
        .into_iter()
        .map(|(name, yaml)| {
            let work = dir.path().join(name);
            fs::create_dir(&work).unwrap();
            let filters = filters_in(&work, yaml);
            let reference = work.join("reference.geojsonl");
            let output = convert_plain(&fixture, &filters, &reference)
                .arg("--node-cache-file")
                .arg(&sparse)
                .output()
                .unwrap();
            assert!(output.status.success(), "{:?}", events(&output));
            (work, filters, sorted_lines(&reference))
        })
        .collect();

    let variants: [(&str, &[&str], &str, u64); 4] = [
        ("default", &[], "for", 64),
        ("for", &["--codec", "for"], "for", 64),
        ("delta", &["--codec", "delta"], "delta", 64),
        (
            "delta32",
            &["--codec", "delta", "--block-size", "32"],
            "delta",
            32,
        ),
    ];
    for (name, options, codec, block_size) in variants {
        let cache = dir.path().join(format!("{name}.nodecache"));
        let build = || {
            index_nodes(&fixture, &cache)
                .args(["--layout", "compressed"])
                .args(options)
                .output()
                .unwrap()
        };
        let built = build();
        assert!(built.status.success(), "{name}: {:?}", events(&built));
        let build_events = events(&built);
        assert_eq!(phases(&build_events), ["indexing_nodes"], "{name}");
        let report = build_events.last().unwrap()["node_cache"].clone();
        assert_eq!(
            (&report["format_version"], &report["layout"]),
            (&1.into(), &"compressed".into()),
            "{name}"
        );
        assert_eq!(report["codec"], codec, "{name}");
        assert_eq!(report["block_size"], block_size, "{name}");
        assert_eq!(report["bytes"], fs::metadata(&cache).unwrap().len());
        assert!(
            report["bytes"].as_u64().unwrap() < sparse_report["bytes"].as_u64().unwrap(),
            "{name}: {report}"
        );
        for key in [
            "node_count",
            "max_node_id",
            "input_bytes",
            "input_sample_digest",
        ] {
            assert_eq!(report[key], sparse_report[key], "{name} {key}");
        }
        // Deterministic, atomic replacement.
        let bytes = fs::read(&cache).unwrap();
        assert!(build().status.success());
        assert_eq!(bytes, fs::read(&cache).unwrap(), "{name}");

        // --verify reports the same object, read from the file.
        let verified = index_nodes_verify(&fixture, &cache).output().unwrap();
        assert!(verified.status.success(), "{name}");
        let mut unhashed = report.clone();
        unhashed["file_sha256"] = Value::Null;
        assert_eq!(events(&verified).last().unwrap()["node_cache"], unhashed);
        // --verify --full walks the file and reports the digest the build did.
        assert_eq!(report["file_sha256"], sha256_hex(&bytes), "{name}");
        let full = index_nodes_verify(&fixture, &cache)
            .arg("--full")
            .output()
            .unwrap();
        assert!(full.status.success(), "{name}: {:?}", events(&full));
        assert_eq!(events(&full).last().unwrap()["node_cache"], report);

        for (work, filters, reference) in &references {
            let out = work.join(format!("{name}.geojsonl"));
            let output = convert_plain(&fixture, filters, &out)
                .arg("--node-cache-file")
                .arg(&cache)
                .output()
                .unwrap();
            assert!(output.status.success(), "{name}: {:?}", events(&output));
            assert_eq!(&sorted_lines(&out), reference, "{name}");
        }

        // Truncation is caught at open, like the sparse layout.
        let truncated = dir.path().join("truncated.nodecache");
        fs::write(&truncated, &bytes[..bytes.len() - 8]).unwrap();
        let verified = index_nodes_verify(&fixture, &truncated).output().unwrap();
        let failed = failure(&verified, 1);
        assert_eq!(failed["code"], "node_cache_unusable", "{name}");
        assert!(failed["message"].as_str().unwrap().contains("truncated"));

        // A block index entry damaged where the O(1) open check does not
        // look: the job fails after extraction instead of dropping vertices.
        let index_offset = u64::from_le_bytes(bytes[192..200].try_into().unwrap()) as usize;
        let mut damaged = bytes.clone();
        let entry = index_offset + 20 * 16 + 8;
        damaged[entry..entry + 8].copy_from_slice(&u64::MAX.to_le_bytes());
        let damaged_cache = dir.path().join("damaged.nodecache");
        fs::write(&damaged_cache, damaged).unwrap();
        assert!(index_nodes_verify(&fixture, &damaged_cache)
            .output()
            .unwrap()
            .status
            .success());
        // ... but the full verification finds it and says where.
        full_verify_fails(&fixture, &damaged_cache, "block 19: its offsets");
        // So does a flipped bit in a block header's field width.
        let block_20 =
            4096 + u64::from_le_bytes(bytes[entry..entry + 8].try_into().unwrap()) as usize;
        let mut damaged = bytes.clone();
        damaged[block_20 + 8] ^= 1;
        let header_damaged = dir.path().join("header-damaged.nodecache");
        fs::write(&header_damaged, damaged).unwrap();
        assert!(index_nodes_verify(&fixture, &header_damaged)
            .output()
            .unwrap()
            .status
            .success());
        full_verify_fails(&fixture, &header_damaged, "block 20: it does not decode");
        let (work, filters, _) = &references[0];
        let manifest = work.join(format!("{name}-damaged.json"));
        let output = convert_plain(&fixture, filters, &work.join("damaged.geojsonl"))
            .arg("--node-cache-file")
            .arg(&damaged_cache)
            .arg("--manifest")
            .arg(&manifest)
            .output()
            .unwrap();
        let failed = failure(&output, 1);
        assert_eq!(
            (&failed["code"], &failed["class"]),
            (&"node_cache_unusable".into(), &"environment".into()),
            "{name}"
        );
        assert!(failed["message"].as_str().unwrap().contains("corrupt"));
        assert!(!manifest.exists(), "{name}");
        // The late failure: extraction ran, nothing was finalized or completed.
        let run = events(&output);
        assert!(phases(&run).contains(&"extracting_features"), "{name}");
        assert!(!phases(&run).contains(&"finalizing_outputs"), "{name}");
        assert!(!run.iter().any(|e| e["event"] == "completed"), "{name}");
    }

    // Codec options describe the compressed layout only.
    for options in [vec!["--codec", "delta"], vec!["--block-size", "32"]] {
        let target = dir.path().join("never.nodecache");
        let output = index_nodes(&fixture, &target)
            .args(&options)
            .output()
            .unwrap();
        let failed = failure(&output, 1);
        assert_eq!(
            (&failed["code"], &failed["class"]),
            (&"indexing_failed".into(), &"input".into()),
            "{options:?}"
        );
        assert!(!target.exists());
    }
    let target = dir.path().join("never.nodecache");
    let output = index_nodes(&fixture, &target)
        .args(["--layout", "compressed", "--block-size", "5000"])
        .output()
        .unwrap();
    assert_eq!(failure(&output, 1)["class"], "input");
    assert!(!target.exists());
    for options in [vec!["--layout", "dense"], vec!["--codec", "zstd"]] {
        let output = index_nodes(&fixture, &target)
            .args(&options)
            .output()
            .unwrap();
        assert_eq!(failure(&output, 2)["code"], "invalid_arguments");
    }
    let output = index_nodes_verify(&fixture, &sparse)
        .args(["--layout", "compressed"])
        .output()
        .unwrap();
    assert_eq!(failure(&output, 2)["code"], "invalid_arguments");
}

fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// `index-nodes --verify FILE --full` must fail with `node_cache_unusable`
/// and a message that locates the damage without naming IDs.
fn full_verify_fails(input: &Path, cache: &Path, expected: &str) {
    let output = index_nodes_verify(input, cache)
        .arg("--full")
        .output()
        .unwrap();
    let failed = failure(&output, 1);
    assert_eq!(
        (&failed["code"], &failed["class"]),
        (&"node_cache_unusable".into(), &"environment".into()),
        "{expected}"
    );
    let message = failed["message"].as_str().unwrap();
    assert!(
        message.contains("failed full verification") && message.contains(expected),
        "expected {expected:?} in {message:?}"
    );
    assert!(!events(&output).iter().any(|e| e["event"] == "completed"));
}

#[test]
fn full_verification_walks_the_file_and_reports_its_digest() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = fixture();
    let cache = dir.path().join("sparse.nodecache");
    let built = index_nodes(&fixture, &cache).output().unwrap();
    assert!(built.status.success(), "{:?}", events(&built));
    let report = events(&built).last().unwrap()["node_cache"].clone();
    let bytes = fs::read(&cache).unwrap();
    assert_eq!(report["file_sha256"], sha256_hex(&bytes));

    // Read-only, like the plain check: nothing is created anywhere.
    let scratch = dir.path().join("scratch");
    fs::create_dir(&scratch).unwrap();
    let full = index_nodes_verify(&fixture, &cache)
        .arg("--full")
        .env("TMPDIR", &scratch)
        .current_dir(&scratch)
        .output()
        .unwrap();
    assert!(full.status.success(), "{:?}", events(&full));
    let run = events(&full);
    assert!(phases(&run).is_empty() && counter_ids(&run).is_empty());
    assert_eq!(run.last().unwrap()["event"], "completed");
    assert_eq!(run.last().unwrap()["node_cache"], report);
    assert_eq!(fs::read_dir(&scratch).unwrap().count(), 0);
    assert_eq!(fs::read(&cache).unwrap(), bytes);

    // Two neighbouring entries swapped in the middle of a sparse file: the
    // right length, the right first and last entry, so the plain check passes.
    let mut swapped = bytes.clone();
    let (a, b) = (4096 + 1000 * 16, 4096 + 1001 * 16);
    swapped.copy_within(b..b + 16, a);
    swapped[b..b + 16].copy_from_slice(&bytes[a..a + 16]);
    let swapped_cache = dir.path().join("swapped.nodecache");
    fs::write(&swapped_cache, swapped).unwrap();
    let plain = index_nodes_verify(&fixture, &swapped_cache)
        .output()
        .unwrap();
    assert!(plain.status.success());
    assert!(events(&plain).last().unwrap()["node_cache"]["file_sha256"].is_null());
    full_verify_fails(&fixture, &swapped_cache, "entry 1001:");

    // A flipped coordinate bit is structurally valid: --full passes, and the
    // digest it reports no longer matches the one stored at build time.
    let mut flipped = bytes.clone();
    flipped[4096 + 500 * 16 + 9] ^= 1;
    let flipped_cache = dir.path().join("flipped.nodecache");
    fs::write(&flipped_cache, &flipped).unwrap();
    let full = index_nodes_verify(&fixture, &flipped_cache)
        .arg("--full")
        .output()
        .unwrap();
    assert!(full.status.success());
    let digest = events(&full).last().unwrap()["node_cache"]["file_sha256"].clone();
    assert_eq!(digest, sha256_hex(&flipped));
    assert_ne!(digest, report["file_sha256"]);

    // --full is a mode of --verify.
    let usage = index_nodes(&fixture, &dir.path().join("x.nodecache"))
        .arg("--full")
        .output()
        .unwrap();
    assert_eq!(failure(&usage, 2)["code"], "invalid_arguments");
}

/// The `resources` object of a `completed` record: all four fields, numbers
/// on Linux and null elsewhere.
fn assert_resources(completed: &Value) {
    let resources = completed["resources"]
        .as_object()
        .unwrap_or_else(|| panic!("no resources object: {completed}"));
    let fields = [
        "peak_rss_bytes",
        "peak_rss_anon_bytes",
        "peak_rss_file_bytes",
        "peak_rss_shmem_bytes",
    ];
    assert_eq!(resources.len(), fields.len(), "{resources:?}");
    for field in fields {
        assert!(resources.contains_key(field), "{field}: {resources:?}");
    }
    if cfg!(target_os = "linux") {
        let bytes = |field: &str| {
            resources[field]
                .as_u64()
                .unwrap_or_else(|| panic!("{field} is not an integer: {resources:?}"))
        };
        let peak = bytes("peak_rss_bytes");
        let (anon, file) = (bytes("peak_rss_anon_bytes"), bytes("peak_rss_file_bytes"));
        assert!(peak > 0 && anon > 0 && file > 0, "{resources:?}");
        assert!(peak >= anon.max(file), "{resources:?}");
        // Shared memory is normally not used at all: zero is a real value.
        assert!(bytes("peak_rss_shmem_bytes") <= peak, "{resources:?}");
    } else {
        for field in fields {
            assert!(resources[field].is_null(), "{field}: {resources:?}");
        }
    }
}

#[test]
fn completed_and_manifest_report_peak_memory() {
    let dir = tempfile::tempdir().unwrap();
    let filters = filters_in(dir.path(), FILTERS);
    let manifest = dir.path().join("manifest.json");
    let output = convert(&filters, &dir.path().join("out.geojsonl"), &manifest)
        .output()
        .unwrap();
    let records = events(&output);
    assert!(output.status.success(), "{records:?}");
    let completed = records.last().unwrap();
    assert_eq!(completed["event"], "completed");
    assert_resources(completed);
    let manifest: Value = serde_json::from_slice(&fs::read(&manifest).unwrap()).unwrap();
    assert_eq!(completed["resources"], manifest["resources"]);
    assert_eq!(completed, &manifest);

    // The manifest carries it without --json-events too.
    let plain_manifest = dir.path().join("plain.json");
    let plain = Command::new(env!("CARGO_BIN_EXE_cosmo"))
        .args(["convert", "--format", "geojsonl", "--input"])
        .arg(fixture())
        .arg("--filters")
        .arg(&filters)
        .arg("--output")
        .arg(dir.path().join("plain.geojsonl"))
        .arg("--manifest")
        .arg(&plain_manifest)
        .output()
        .unwrap();
    assert!(plain.status.success());
    let plain_manifest: Value =
        serde_json::from_slice(&fs::read(&plain_manifest).unwrap()).unwrap();
    assert_resources(&plain_manifest);

    // index-nodes ends with the same object.
    let built = index_nodes(&fixture(), &dir.path().join("fixture.nodecache"))
        .output()
        .unwrap();
    let records = events(&built);
    assert!(built.status.success(), "{records:?}");
    let completed = records.last().unwrap();
    assert_eq!(completed["event"], "completed");
    assert_resources(completed);

    // A failed run has no resources and is not held up by the sampler.
    let started = std::time::Instant::now();
    let failed = convert(
        &filters,
        &dir.path().join("missing-dir/out.geojsonl"),
        &dir.path().join("never.json"),
    )
    .output()
    .unwrap();
    assert!(!failed.status.success());
    let records = events(&failed);
    let last = records.last().unwrap();
    assert_eq!(last["event"], "failed");
    assert!(last.get("resources").is_none());
    assert!(started.elapsed() < std::time::Duration::from_secs(30));
}

#[test]
fn compact_node_cache_mode_matches_sparse_and_rejects_unsorted_input() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = fixture();
    for (name, yaml) in [("ways", WAYS), ("relations", RELATIONS)] {
        let work = dir.path().join(name);
        fs::create_dir(&work).unwrap();
        let filters = filters_in(&work, yaml);
        // `--selective off`: build the node cache instead of reading only the
        // needed nodes, which would bypass the mode under test.
        let run = |mode: &str| {
            let scratch = work.join(format!("scratch-{mode}"));
            fs::create_dir(&scratch).unwrap();
            let out = work.join(format!("{mode}.geojsonl"));
            let output = convert_plain(&fixture, &filters, &out)
                .args(["--node-cache-mode", mode, "--selective", "off"])
                .env("TMPDIR", &scratch)
                .output()
                .unwrap();
            assert!(output.status.success(), "{mode}: {:?}", events(&output));
            // The temporary cache file is gone when the run ends.
            assert_eq!(fs::read_dir(&scratch).unwrap().count(), 0, "{mode}");
            (events(&output), sorted_lines(&out))
        };
        let (sparse_events, sparse_lines) = run("sparse");
        let (compact_events, compact_lines) = run("compact");
        assert!(!sparse_lines.is_empty(), "{name}");
        assert_eq!(compact_lines, sparse_lines, "{name}");
        // Same phases and counters as any other mode.
        assert!(
            phases(&compact_events).contains(&"indexing_nodes"),
            "{name}"
        );
        assert_eq!(phases(&compact_events), phases(&sparse_events), "{name}");
        assert_eq!(
            counter_ids(&compact_events),
            counter_ids(&sparse_events),
            "{name}"
        );
        assert!(counter_ids(&compact_events).contains("indexed_nodes"));
        let indexed = |events: &[Value]| {
            events
                .iter()
                .rfind(|e| e["counter_id"] == "indexed_nodes")
                .unwrap()["count"]
                .clone()
        };
        assert_eq!(indexed(&compact_events), indexed(&sparse_events), "{name}");
        assert_eq!(compact_events.last().unwrap()["event"], "completed");
    }

    // Unsorted node IDs fail exactly as they do for sparse: class `input`,
    // the same message shape, with and without the needed-nodes strategy.
    let filters = filters_in(dir.path(), WAYS);
    let unsorted = dir.path().join("unsorted.osm.pbf");
    fs::write(&unsorted, node_pbf(false, &[&[1, 2], &[5, 3]])).unwrap();
    for selective in ["off", "auto"] {
        let mut messages = Vec::new();
        for mode in ["sparse", "compact"] {
            let output = convert_plain(&unsorted, &filters, &dir.path().join("u.geojsonl"))
                .args(["--node-cache-mode", mode, "--selective", selective])
                .output()
                .unwrap();
            let failed = failure(&output, 1);
            assert_eq!(
                (&failed["code"], &failed["class"]),
                (&"conversion_failed".into(), &"input".into()),
                "{mode} {selective}"
            );
            let message = failed["message"].as_str().unwrap().to_owned();
            assert!(
                message.contains(&format!("out of order for {mode} cache")),
                "{mode} {selective}: {message}"
            );
            messages.push(message.replace(mode, "MODE"));
        }
        assert_eq!(messages[0], messages[1], "{selective}");
    }

    // The mode is an ordinary value of --node-cache-mode.
    let output = convert_plain(&fixture, &filters, &dir.path().join("x.geojsonl"))
        .args(["--node-cache-mode", "compacted"])
        .output()
        .unwrap();
    assert_eq!(failure(&output, 2)["code"], "invalid_arguments");
}
