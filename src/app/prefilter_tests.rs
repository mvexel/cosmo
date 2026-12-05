//! The block prefilter must not change anything observable: these tests run
//! the relation scan, indexing and extraction over the fixture with and
//! without it and compare the results.

use osmpbf::{BlobDecode, BlobReader};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use crate::config::RuntimeConfig;
use crate::metadata::MetadataAvailability;
use crate::pipeline::{process_block_collect, process_block_nodes_only_collect, BlockPrefilter};
use crate::sinks::FeatureRow;

use super::passes::{
    pass0_scan_relations, pass1_index_nodes, pass2_process, pass_nodes_only, ExtractionInput,
};
use super::sections::SectionIndex;
use super::sink_setup::SinkMap;

#[derive(Debug, PartialEq)]
struct Extraction {
    rows: Vec<String>,
    node_rows: Vec<String>,
    relation_ways: Vec<i64>,
    relation_failures: BTreeMap<&'static str, u64>,
    /// Whether any element / timestamp / user name / non-zero uid was
    /// observed: all that the metadata warnings depend on.
    availability: [bool; 4],
}

fn normalized(table: String, row: FeatureRow) -> String {
    let mut columns: Vec<String> = row
        .columns
        .iter()
        .map(|(name, value)| format!("{name}={value:?}"))
        .collect();
    columns.sort();
    format!(
        "{table}|{:?}|{columns:?}|{}",
        row.geometry,
        Value::Object(row.extras)
    )
}

/// Run the relation scan, indexing and extraction over the fixture.
/// Returns what is observable and how many blocks extraction skipped.
fn extract(tables: &[(&str, bool)], prefilter: bool) -> (Extraction, u64) {
    let mut yaml = String::from("tables:\n");
    for (index, (filter, relation)) in tables.iter().enumerate() {
        yaml.push_str(&format!(
            "  t{index}:\n    filter: '{filter}'\n    geometry:\n      relation: {relation}\n    columns:\n      - name: tags\n        source: tags\n        type: json\n      - name: meta\n        source: meta\n        type: json\n"
        ));
    }
    let parsed: crate::config::FiltersConfig = serde_yaml::from_str(&yaml).unwrap();
    let mut config = parsed.compile().unwrap();
    if !prefilter {
        config.block_prefilter = BlockPrefilter::default();
    }

    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("fixture/library_square.osm.pbf");
    let availability = MetadataAvailability::default();
    let way_ids = pass0_scan_relations(&path, None, &config, Some(&availability)).unwrap();
    let mut relation_ways: Vec<i64> = way_ids.iter().copied().collect();
    relation_ways.sort_unstable();
    let indexed = pass1_index_nodes(
        &path,
        None,
        crate::storage::NodeStoreWriter::new_memory(),
        true,
        Some(Arc::new(way_ids)),
        None,
    )
    .unwrap();
    let node_store = indexed.node_store.finalize().unwrap();
    let runtime = RuntimeConfig {
        all_tags: true,
        ..RuntimeConfig::default()
    };
    let failures = Mutex::default();

    let mut rows = Vec::new();
    let mut node_rows = Vec::new();
    for blob in BlobReader::from_path(&path).unwrap() {
        let block = match blob.unwrap().decode().unwrap() {
            BlobDecode::OsmData(block) => block,
            _ => continue,
        };
        let nodes_only =
            process_block_nodes_only_collect(block.clone(), &config, &runtime, Some(&availability))
                .unwrap();
        node_rows.extend(nodes_only.into_iter().map(|(t, row)| normalized(t, row)));
        let standard = process_block_collect(
            block,
            &config,
            &runtime,
            &node_store,
            &indexed.way_store,
            Some(&availability),
            &failures,
        )
        .unwrap();
        rows.extend(standard.into_iter().map(|(t, row)| normalized(t, row)));
    }
    rows.sort();
    node_rows.sort();

    let snapshot = availability.snapshot();
    let (_, skipped) = config.block_prefilter.extraction_stats();
    (
        Extraction {
            rows,
            node_rows,
            relation_ways,
            relation_failures: failures.into_inner().unwrap(),
            availability: [
                snapshot.inspected > 0,
                snapshot.with_timestamp > 0,
                snapshot.with_user_name > 0,
                snapshot.with_nonzero_uid > 0,
            ],
        },
        skipped,
    )
}

#[test]
fn prefiltered_extraction_equals_unfiltered_extraction() {
    // (tables as (filter, relation enabled), whether blocks may be skipped)
    type Case = (&'static [(&'static str, bool)], bool);
    let cases: &[Case] = &[
        // Selective tag filters.
        (&[("amenity=cafe", false)], true),
        (&[("amenity=cafe|restaurant|library", true)], true),
        (&[("amenity=no_such_value", false)], true),
        (&[("no_such_key", true)], true),
        (&[("no_such_key=a|b|c|d|e|f|g|h|i|j", true)], true),
        (&[("building & name", true)], true),
        (&[("lanes>=2", false)], true),
        (&[("highway=*_link", false)], false),
        (&[("no_such_key=*_link", false)], true),
        (&[("type=multipolygon", true)], true),
        (&[("building=apartments", true)], true),
        // User names: present in the fixture, absent, and combined.
        (&[("meta:user=mvexel", true)], true),
        (&[("meta:user=nobody_at_all", true)], true),
        (&[("meta:user=mvexel|troysalt & building", true)], true),
        (
            &[(
                r#"meta:timestamp>="2025-01-01" & meta:user=HashFerret"#,
                true,
            )],
            true,
        ),
        (&[("no_such_key | meta:user=nobody_at_all", true)], true),
        (&[("amenity=cafe | meta:user=dknelson9876", true)], true),
        // Several tables: skipped only when none can match.
        (
            &[("amenity=cafe", false), ("meta:user=troysalt", true)],
            true,
        ),
        (&[("no_such_key", false), ("highway=primary", true)], true),
        // Conservative shapes: nothing may be skipped.
        (&[("!name", true)], false),
        (&[("meta:version>=2", true)], false),
        (&[("meta:user=*", true)], false),
        (&[("meta:uid=17469637", true)], false),
        (&[("!(meta:user=mvexel)", true)], false),
        (&[("!building | amenity=cafe", true)], false),
        (
            &[("amenity=cafe", false), ("meta:type=relation", true)],
            false,
        ),
    ];

    let mut matched_cases = 0;
    let mut skipping_cases = 0;
    let mut skipping_and_matched_cases = 0;
    for (tables, may_skip) in cases {
        let (expected, baseline_skipped) = extract(tables, false);
        let (actual, skipped) = extract(tables, true);
        assert_eq!(baseline_skipped, 0);
        assert_eq!(actual, expected, "{tables:?}");
        assert!(*may_skip || skipped == 0, "{tables:?} skipped {skipped}");
        let matched = !expected.rows.is_empty();
        matched_cases += usize::from(matched);
        skipping_cases += usize::from(skipped > 0);
        skipping_and_matched_cases += usize::from(matched && skipped > 0);
    }
    // Most cases must produce features, or equality proves little.
    assert!(matched_cases >= 15, "only {matched_cases} cases matched");
    // The prefilter must actually have been exercised, including on inputs
    // where some blocks are skipped and others hold the matches.
    assert!(skipping_cases >= 10, "only {skipping_cases} cases skipped");
    assert!(
        skipping_and_matched_cases >= 4,
        "only {skipping_and_matched_cases} cases skipped and matched"
    );
}

#[test]
fn skipped_blocks_still_record_metadata_availability() {
    // Nothing matches and every block is skipped, yet the run must still
    // learn that the input carries timestamps, user names and uids.
    let (extraction, skipped) = extract(&[("meta:user=nobody_at_all", true)], true);
    assert!(skipped > 0);
    assert!(extraction.rows.is_empty());
    assert_eq!(extraction.availability, [true; 4]);

    // A filter without metadata never inspected non-matching elements.
    let (extraction, skipped) = extract(&[("no_such_key", true)], true);
    assert!(skipped > 0);
    assert_eq!(extraction.availability, [false; 4]);
}

/// Sink that records every row it is given.
struct Recorder(Arc<Mutex<Vec<String>>>);

impl crate::sinks::DataSink for Recorder {
    fn add_feature(&mut self, row: FeatureRow) -> anyhow::Result<()> {
        self.0.lock().unwrap().push(normalized(String::new(), row));
        Ok(())
    }

    fn finish(&mut self) -> anyhow::Result<()> {
        Ok(())
    }
}

/// What the extraction passes themselves produce: rows of the standard pass
/// and of the nodes-only pass, what each learned about metadata, and how
/// many blocks the standard pass skipped.
#[derive(Debug, PartialEq)]
struct PassOutput {
    rows: Vec<String>,
    node_rows: Vec<String>,
    availability: [[bool; 4]; 2],
}

fn availability_flags(availability: &MetadataAvailability) -> [bool; 4] {
    let snapshot = availability.snapshot();
    [
        snapshot.inspected > 0,
        snapshot.with_timestamp > 0,
        snapshot.with_user_name > 0,
        snapshot.with_nonzero_uid > 0,
    ]
}

fn run_passes(filter: &str, prefilter: bool) -> (PassOutput, u64) {
    let yaml = format!(
        "tables:\n  t:\n    filter: '{filter}'\n    geometry:\n      node: true\n      way: linestring\n      relation: true\n    columns:\n      - name: tags\n        source: tags\n        type: json\n"
    );
    let parsed: crate::config::FiltersConfig = serde_yaml::from_str(&yaml).unwrap();
    let mut config = parsed.compile().unwrap();
    if !prefilter {
        config.block_prefilter = BlockPrefilter::default();
    }
    let config = Arc::new(config);
    let runtime = Arc::new(RuntimeConfig::default());

    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("fixture/library_square.osm.pbf");
    // The fixture does not declare a sort order, so there is no section
    // index: the passes read the whole file.
    assert!(SectionIndex::try_build(&path).is_none());
    let sections = None;

    let recording = || {
        let rows = Arc::new(Mutex::new(Vec::new()));
        let sink: Box<dyn crate::sinks::DataSink> = Box::new(Recorder(Arc::clone(&rows)));
        let mut sinks = SinkMap::new();
        sinks.insert("t".to_string(), Arc::new(Mutex::new(sink)));
        (sinks, rows)
    };
    let sorted = |rows: Arc<Mutex<Vec<String>>>| {
        let mut rows = rows.lock().unwrap().clone();
        rows.sort();
        rows
    };

    let availability = Arc::new(MetadataAvailability::default());
    let way_ids = pass0_scan_relations(&path, sections, &config, Some(&availability)).unwrap();
    let indexed = pass1_index_nodes(
        &path,
        sections,
        crate::storage::NodeStoreWriter::new_memory(),
        true,
        Some(Arc::new(way_ids)),
        None,
    )
    .unwrap();
    let (sinks, rows) = recording();
    pass2_process(
        ExtractionInput {
            path: &path,
            sections,
            data_blocks: Some(indexed.data_blocks),
        },
        Arc::clone(&config),
        Arc::clone(&runtime),
        Arc::new(indexed.node_store.finalize().unwrap()),
        Arc::new(indexed.way_store),
        sinks,
        Some(Arc::clone(&availability)),
    )
    .unwrap();
    let (_, skipped) = config.block_prefilter.extraction_stats();

    let node_availability = Arc::new(MetadataAvailability::default());
    let (sinks, node_rows) = recording();
    pass_nodes_only(
        &path,
        Arc::clone(&config),
        runtime,
        sinks,
        Some(Arc::clone(&node_availability)),
    )
    .unwrap();

    (
        PassOutput {
            rows: sorted(rows),
            node_rows: sorted(node_rows),
            availability: [
                availability_flags(&availability),
                availability_flags(&node_availability),
            ],
        },
        skipped,
    )
}

/// The passes decide from the string table of a block they have not parsed.
/// That must give the rows, the metadata observations and the skip count of
/// the decision taken on the parsed block.
#[test]
fn passes_skip_unparsed_blocks_without_changing_anything() {
    // (filter, whether blocks may be skipped)
    let cases = [
        ("amenity=cafe", true),
        ("amenity=cafe|restaurant|library", true),
        ("amenity=no_such_value", true),
        ("no_such_key", true),
        ("building & name", true),
        ("type=multipolygon", true),
        ("highway=primary", true),
        ("meta:user=mvexel", true),
        ("meta:user=nobody_at_all", true),
        ("amenity=cafe | meta:user=dknelson9876", true),
        ("!name", false),
        ("meta:version>=2", false),
    ];
    let mut skipping = 0;
    let mut matching = 0;
    for (filter, may_skip) in cases {
        let (expected, baseline_skipped) = run_passes(filter, false);
        let (actual, skipped) = run_passes(filter, true);
        assert_eq!(baseline_skipped, 0, "{filter}");
        assert!(actual == expected, "{filter}");
        assert!(may_skip || skipped == 0, "{filter}");
        skipping += usize::from(skipped > 0);
        matching += usize::from(!expected.rows.is_empty());
    }
    assert!(skipping >= 7, "only {skipping} runs skipped blocks");
    assert!(matching >= 7, "only {matching} runs matched anything");

    // With nothing to observe, a block the prefilter rules out is counted as
    // skipped whether or not it was parsed: the same count as the decision
    // on parsed blocks, taken here block by block.
    for filter in ["amenity=no_such_value", "no_such_key"] {
        let (_, on_parsed_blocks) = extract(&[(filter, true)], true);
        // `extract` runs two processors over every block.
        let (_, in_the_pass) = run_passes(filter, true);
        assert_eq!(in_the_pass * 2, on_parsed_blocks, "{filter}");
        assert!(in_the_pass > 0, "{filter}");
    }
}
