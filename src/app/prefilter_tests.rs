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

use super::passes::{pass0_scan_relations, pass1_index_nodes};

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
