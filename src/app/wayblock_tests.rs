//! Tests of the minimal way walk: everything is checked against what
//! `osmpbf` produces for the same bytes.
//!
//! `way_section_costs` is ignored: it times the stages of member-way
//! collection on real files. Run it in release mode:
//!
//! ```sh
//! COSMO_TEST_PBF=utah-latest.osm.pbf cargo test --release -- --ignored --nocapture \
//!     way_section_costs
//! ```

use super::*;
use crate::app::nodeblock::NodeBlobs;
use crate::app::sections::testpbf::{
    self, deltas, field_bytes, field_varint, packed, varint, zigzag, Elem,
};
use osmpbf::BlobReader;
use std::io::Write;
use std::path::{Path, PathBuf};

/// The ways `osmpbf` finds in each data blob of a file, or the error text
/// when it rejects the blob.
fn osmpbf_ways(path: &Path) -> Vec<Result<Vec<MemberWay>, String>> {
    let mut blocks = Vec::new();
    for blob in BlobReader::from_path(path).unwrap() {
        match blob.unwrap().decode() {
            Ok(BlobDecode::OsmData(block)) => blocks.push(Ok(block
                .groups()
                .flat_map(|group| group.ways())
                .map(|way| (way.id(), way.refs().collect()))
                .collect())),
            Ok(_) => {}
            Err(error) => blocks.push(Err(error.to_string())),
        }
    }
    blocks
}

fn raw_data_blobs(path: &Path) -> Vec<RawBlob> {
    NodeBlobs::from_path(path)
        .unwrap()
        .filter_map(|blob| match blob.unwrap() {
            NodeBlob::Raw(raw) if raw.is_data() => Some(raw),
            NodeBlob::Raw(_) => None,
            NodeBlob::Osmpbf(_) => panic!("raw reader stepped aside"),
        })
        .collect()
}

fn walk(raw: &RawBlob, wanted: &HashSet<i64>) -> Option<Vec<MemberWay>> {
    // Whatever was found before must survive, also when the walk declines.
    let mut found = vec![(-1, vec![7])];
    let walked = raw.member_ways(wanted, &mut found);
    assert_eq!(found[0], (-1, vec![7]));
    if walked.is_none() {
        assert_eq!(found.len(), 1, "a declined block left ways behind");
    }
    walked.map(|()| found.split_off(1))
}

/// Check every data blob of a file against osmpbf, for all ways, every
/// second way and no way wanted, through the walk and through
/// [`member_ways_of_blob`]. Returns (ways seen, blocks the walk declined).
fn assert_matches_osmpbf(path: &Path, label: &str) -> (usize, usize) {
    let expected = osmpbf_ways(path);
    let raw = raw_data_blobs(path);
    assert_eq!(raw.len(), expected.len(), "{label}: block count");
    let (mut ways, mut declined) = (0, 0);
    for (block, (raw, expected)) in raw.into_iter().zip(expected).enumerate() {
        let all: HashSet<i64> = expected
            .iter()
            .flatten()
            .map(|(id, _)| *id)
            .collect::<HashSet<i64>>();
        let mut sorted: Vec<i64> = all.iter().copied().collect();
        sorted.sort_unstable();
        let half: HashSet<i64> = sorted.iter().copied().step_by(2).collect();
        for wanted in [&all, &half, &HashSet::new()] {
            let context = format!("{label}: block {block}, {} wanted", wanted.len());
            let walked = walk(&raw, wanted);
            let mut through_fallback = Vec::new();
            let combined = member_ways_of_blob(
                NodeBlob::Raw(RawBlob {
                    frame: raw.frame.clone(),
                    body_start: raw.body_start,
                    is_data: raw.is_data,
                }),
                wanted,
                &mut through_fallback,
            );
            match &expected {
                Ok(expected) => {
                    let expected: Vec<MemberWay> = expected
                        .iter()
                        .filter(|(id, _)| wanted.contains(id))
                        .cloned()
                        .collect();
                    if let Some(walked) = &walked {
                        assert_eq!(walked, &expected, "{context}");
                    }
                    assert!(combined.unwrap(), "{context}: a data block");
                    assert_eq!(through_fallback, expected, "{context}");
                }
                Err(_) => {
                    assert!(walked.is_none(), "{context}: walked a block osmpbf rejects");
                    assert!(combined.is_err(), "{context}");
                }
            }
            if std::ptr::eq(wanted, &all) {
                declined += usize::from(walked.is_none());
                ways += expected.as_ref().map_or(0, Vec::len);
            }
        }
    }
    (ways, declined)
}

fn fixture() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("fixture/library_square.osm.pbf")
}

#[test]
fn fixture_ways_match_osmpbf() {
    let (ways, declined) = assert_matches_osmpbf(&fixture(), "fixture");
    assert_eq!(ways, 431);
    assert_eq!(declined, 0);
}

// ---- synthetic blocks

fn string_table() -> Vec<u8> {
    let mut table = Vec::new();
    for s in ["", "highway", "road", "user"] {
        field_bytes(&mut table, 1, s.as_bytes());
    }
    table
}

/// An `Info` message, to be hopped over.
fn info() -> Vec<u8> {
    let mut info = Vec::new();
    field_varint(&mut info, 1, 3);
    field_varint(&mut info, 2, 1_700_000_000);
    field_varint(&mut info, 3, 12345);
    field_varint(&mut info, 4, 42);
    field_varint(&mut info, 5, 3);
    info
}

#[derive(Clone, Copy, PartialEq)]
enum Shape {
    /// id, tags, info, refs: the order every writer uses.
    Usual,
    /// refs first, id last.
    Reversed,
    /// id and refs only.
    Bare,
    /// With the LocationsOnWays arrays (fields 9 and 10) after the refs.
    WithLocations,
}

fn way(id: i64, refs: &[i64], shape: Shape) -> Vec<u8> {
    let mut msg = Vec::new();
    let refs_field = |msg: &mut Vec<u8>| {
        if !refs.is_empty() {
            field_bytes(msg, 8, &deltas(refs));
        }
    };
    if shape == Shape::Reversed {
        refs_field(&mut msg);
    } else {
        field_varint(&mut msg, 1, id as u64);
    }
    if shape != Shape::Bare {
        field_bytes(&mut msg, 2, &packed([1]));
        field_bytes(&mut msg, 3, &packed([2]));
        field_bytes(&mut msg, 4, &info());
    }
    if shape == Shape::Reversed {
        field_varint(&mut msg, 1, id as u64);
    } else {
        refs_field(&mut msg);
    }
    if shape == Shape::WithLocations {
        let coordinates: Vec<i64> = refs.iter().map(|node| node % 1000).collect();
        field_bytes(&mut msg, 9, &deltas(&coordinates));
        field_bytes(&mut msg, 10, &deltas(&coordinates));
    }
    msg
}

fn group_of_ways(ways: &[Vec<u8>]) -> Vec<u8> {
    let mut group = Vec::new();
    for way in ways {
        field_bytes(&mut group, 3, way);
    }
    group
}

fn dense_group(ids: &[i64]) -> Vec<u8> {
    let mut dense = Vec::new();
    field_bytes(&mut dense, 1, &deltas(ids));
    field_bytes(&mut dense, 8, &deltas(ids));
    field_bytes(&mut dense, 9, &deltas(ids));
    let mut group = Vec::new();
    field_bytes(&mut group, 2, &dense);
    group
}

fn relation_group(id: i64) -> Vec<u8> {
    let mut relation = Vec::new();
    field_varint(&mut relation, 1, id as u64);
    field_bytes(&mut relation, 9, &packed([zigzag(5)]));
    let mut group = Vec::new();
    field_bytes(&mut group, 4, &relation);
    group
}

fn block(groups: &[Vec<u8>]) -> Vec<u8> {
    let mut block = Vec::new();
    field_bytes(&mut block, 1, &string_table());
    for group in groups {
        field_bytes(&mut block, 2, group);
    }
    field_varint(&mut block, 17, 100);
    block
}

#[derive(Clone, Copy)]
enum Packing {
    Raw,
    Zlib,
    /// zlib without the optional `raw_size` hint.
    ZlibNoSize,
}

fn zlib(data: &[u8]) -> Vec<u8> {
    let mut encoder = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(data).unwrap();
    encoder.finish().unwrap()
}

fn pbf(blocks: &[Vec<u8>], packing: Packing) -> tempfile::NamedTempFile {
    let mut bytes = testpbf::header_blob(false);
    for block in blocks {
        let mut blob = Vec::new();
        match packing {
            Packing::Raw => field_bytes(&mut blob, 1, block),
            Packing::Zlib => {
                field_varint(&mut blob, 2, block.len() as u64);
                field_bytes(&mut blob, 3, &zlib(block));
            }
            Packing::ZlibNoSize => field_bytes(&mut blob, 3, &zlib(block)),
        }
        testpbf::write_blob_message(&mut bytes, "OSMData", &blob);
    }
    testpbf::file_from_bytes(&bytes)
}

/// Compare with osmpbf under every packing; returns (ways, declined blocks).
fn assert_blocks_match(blocks: &[Vec<u8>], label: &str) -> (usize, usize) {
    let mut result = (0, 0);
    for packing in [Packing::Raw, Packing::Zlib, Packing::ZlibNoSize] {
        let file = pbf(blocks, packing);
        result = assert_matches_osmpbf(file.path(), label);
    }
    result
}

#[test]
fn ways_in_every_shape_and_among_other_elements() {
    let blocks = vec![
        // Negative deltas, a way without refs, a way whose refs repeat.
        block(&[group_of_ways(&[
            way(10, &[5, 3, 900, -4, 3], Shape::Usual),
            way(11, &[], Shape::Usual),
            way(12, &[1, 1, 1], Shape::Bare),
            way(13, &[i64::MAX / 2, i64::MIN / 2, 0], Shape::Usual),
        ])]),
        block(&[group_of_ways(&[
            way(20, &[8, 9], Shape::Reversed),
            way(21, &[1 << 40, (1 << 40) + 1], Shape::WithLocations),
            way(-22, &[2, 4], Shape::Bare),
        ])]),
        // Boundary blocks: nodes before the ways, relations after them, and
        // ways spread over several groups.
        block(&[
            dense_group(&[1, 2, 3]),
            group_of_ways(&[way(30, &[1, 2], Shape::Usual)]),
            group_of_ways(&[way(31, &[2, 3], Shape::Usual)]),
            relation_group(40),
        ]),
        // No ways at all.
        block(&[dense_group(&[4, 5])]),
        block(&[relation_group(41)]),
        block(&[]),
        block(&[Vec::new(), group_of_ways(&[])]),
    ];
    let (ways, declined) = assert_blocks_match(&blocks, "shapes");
    assert_eq!(ways, 9);
    assert_eq!(declined, 0);
}

#[test]
fn pseudo_random_way_blocks_match_osmpbf() {
    // Small deterministic generator; no need for a dependency.
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    let mut next = move |bound: u64| -> u64 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state % bound
    };
    let shapes = [
        Shape::Usual,
        Shape::Usual,
        Shape::Bare,
        Shape::Reversed,
        Shape::WithLocations,
    ];
    let mut blocks = Vec::new();
    let mut expected = 0;
    let mut id = 0i64;
    for _ in 0..40 {
        let mut groups = Vec::new();
        for _ in 0..next(4) {
            let mut ways = Vec::new();
            for _ in 0..next(60) {
                id += 1 + next(1000) as i64;
                let refs: Vec<i64> = (0..next(40))
                    .map(|_| next(1 << 36) as i64 - (1 << 20))
                    .collect();
                ways.push(way(id, &refs, shapes[next(5) as usize]));
                expected += 1;
            }
            groups.push(group_of_ways(&ways));
        }
        blocks.push(block(&groups));
    }
    assert!(expected > 1000);
    let (ways, declined) = assert_blocks_match(&blocks, "random");
    assert_eq!(ways, expected);
    assert_eq!(declined, 0);
}

// ---- inputs the walk must leave to osmpbf

/// A block with one good way and one way built by `odd`.
fn block_with(odd: Vec<u8>) -> Vec<u8> {
    block(&[group_of_ways(&[way(1, &[1, 2, 3], Shape::Usual), odd])])
}

#[test]
fn unusual_encodings_are_declined_and_decoded_by_osmpbf() {
    // Refs not packed: one varint field per ref.
    let mut unpacked = Vec::new();
    field_varint(&mut unpacked, 1, 2);
    for delta in [5i64, 1, -2] {
        field_varint(&mut unpacked, 8, zigzag(delta));
    }
    // Refs in two packed chunks, which protobuf concatenates.
    let mut split = Vec::new();
    field_varint(&mut split, 1, 2);
    field_bytes(&mut split, 8, &deltas(&[5, 6]));
    field_bytes(&mut split, 8, &packed([zigzag(1)]));
    // Two id fields: protobuf keeps the last.
    let mut two_ids = Vec::new();
    field_varint(&mut two_ids, 1, 2);
    field_varint(&mut two_ids, 1, 3);
    field_bytes(&mut two_ids, 8, &deltas(&[5, 6]));
    // The id as a length-delimited field.
    let mut id_as_bytes = Vec::new();
    field_bytes(&mut id_as_bytes, 1, &[2]);
    field_bytes(&mut id_as_bytes, 8, &deltas(&[5, 6]));
    // No id: a required field.
    let mut no_id = Vec::new();
    field_bytes(&mut no_id, 8, &deltas(&[5, 6]));
    // Refs that end inside a varint.
    let mut cut_refs = Vec::new();
    field_varint(&mut cut_refs, 1, 2);
    field_bytes(&mut cut_refs, 8, &[0x02, 0x80]);
    // A way that ends inside a field.
    let mut cut_way = Vec::new();
    field_varint(&mut cut_way, 1, 2);
    varint(&mut cut_way, 8 << 3 | 2);
    varint(&mut cut_way, 5);
    cut_way.push(0x02);

    for (label, odd) in [
        ("unpacked refs", unpacked),
        ("split refs", split),
        ("two ids", two_ids),
        ("id as bytes", id_as_bytes),
        ("no id", no_id),
        ("cut refs", cut_refs),
        ("cut way", cut_way),
    ] {
        let (_, declined) = assert_blocks_match(&[block_with(odd)], label);
        assert_eq!(declined, 1, "{label}: the walk must not decide this");
    }

    // Block-level oddities.
    let mut no_stringtable = Vec::new();
    field_bytes(
        &mut no_stringtable,
        2,
        &group_of_ways(&[way(1, &[1, 2], Shape::Usual)]),
    );
    let mut huge_granularity = block(&[group_of_ways(&[way(1, &[1, 2], Shape::Usual)])]);
    field_varint(&mut huge_granularity, 17, 1 << 40);
    let mut cut_group = block(&[]);
    varint(&mut cut_group, 2 << 3 | 2);
    varint(&mut cut_group, 9);
    cut_group.push(0x1A);
    for (label, block) in [
        ("no string table", no_stringtable),
        ("granularity beyond int32", huge_granularity),
        ("cut group", cut_group),
    ] {
        let (_, declined) = assert_blocks_match(&[block], label);
        assert_eq!(declined, 1, "{label}: the walk must not decide this");
    }
}

#[test]
fn unknown_fields_are_skipped_like_osmpbf_does() {
    let mut odd_way = way(2, &[4, 5, 6], Shape::Usual);
    field_varint(&mut odd_way, 50, 7);
    field_bytes(&mut odd_way, 51, b"future");
    let mut group = group_of_ways(&[way(1, &[1, 2], Shape::Usual), odd_way]);
    field_bytes(&mut group, 60, b"future");
    let mut block = block(&[group]);
    field_varint(&mut block, 70, 1);
    let (ways, declined) = assert_blocks_match(&[block], "unknown fields");
    assert_eq!(ways, 2);
    assert_eq!(declined, 0);
}

#[test]
fn a_damaged_stream_is_reported_by_osmpbf() {
    let good = block(&[group_of_ways(&[way(1, &[1, 2], Shape::Usual)])]);
    let mut stream = zlib(&good);
    let middle = stream.len() / 2;
    stream[middle] ^= 0xFF;
    let mut blob = Vec::new();
    field_varint(&mut blob, 2, good.len() as u64);
    field_bytes(&mut blob, 3, &stream);
    let mut bytes = testpbf::header_blob(false);
    testpbf::write_blob_message(&mut bytes, "OSMData", &blob);
    let file = testpbf::file_from_bytes(&bytes);

    let raw = raw_data_blobs(file.path());
    let wanted: HashSet<i64> = [1].into();
    assert!(walk(&raw[0], &wanted).is_none());
    let mut found = Vec::new();
    let raw = raw.into_iter().next().unwrap();
    assert!(member_ways_of_blob(NodeBlob::Raw(raw), &wanted, &mut found).is_err());
    assert!(found.is_empty());
}

#[test]
fn the_header_blob_is_not_a_data_block() {
    let file = testpbf::file(true, &[vec![Elem::Way(1, vec![1, 2])]]);
    let header = NodeBlobs::from_path(file.path())
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let mut found = Vec::new();
    assert!(!member_ways_of_blob(header, &[1].into(), &mut found).unwrap());
    assert!(found.is_empty());
}

// ---- the collection over a section index

/// Member ways as the whole-file `osmpbf` read finds them.
fn expected_store(path: &Path, wanted: &HashSet<i64>) -> WayStore {
    osmpbf_ways(path)
        .into_iter()
        .flat_map(Result::unwrap)
        .filter(|(id, _)| wanted.contains(id))
        .collect()
}

#[test]
fn collection_reads_the_way_section_once_and_finds_every_member_way() {
    for mixed in [false, true] {
        let blocks = testpbf::sorted_blocks(200, 900, 30, 16, mixed);
        let file = testpbf::file(true, &blocks);
        let index = SectionIndex::build(file.path())
            .unwrap()
            .expect("sorted file should be indexed");
        for wanted in [
            (1..=900).collect::<HashSet<i64>>(),
            (1..=900).filter(|id| id % 7 == 0).collect(),
            [5000].into(),
            HashSet::new(),
        ] {
            let blocks_done = std::sync::atomic::AtomicU64::new(0);
            let store = collect_member_ways(&index, &wanted, || {
                blocks_done.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            })
            .unwrap();
            assert_eq!(
                store,
                expected_store(file.path(), &wanted),
                "mixed={mixed}, {} wanted",
                wanted.len()
            );
            // Every block of the way section, each exactly once.
            assert_eq!(
                blocks_done.into_inner(),
                index.ways().len() as u64,
                "mixed={mixed}"
            );
        }
    }
}

#[test]
fn collection_fails_like_osmpbf_on_a_block_it_cannot_read() {
    // A sorted file whose last way block is cut short inside the blob body.
    let blocks = testpbf::sorted_blocks(40, 60, 0, 16, false);
    let mut bytes = testpbf::bytes(true, &blocks);
    let index = {
        let file = testpbf::file_from_bytes(&bytes);
        SectionIndex::build(file.path()).unwrap().unwrap().ways()
    };
    assert!(!index.is_empty());
    bytes.truncate(bytes.len() - 3);
    let file = testpbf::file_from_bytes(&bytes);
    // The index is built from blob headers, so it may still accept the file;
    // if it does, reading the last way block must be an error, not a short
    // result.
    if let Ok(Some(index)) = SectionIndex::build(file.path()) {
        let wanted: HashSet<i64> = (1..=60).collect();
        assert!(collect_member_ways(&index, &wanted, || {}).is_err());
    }
}

// ---- measurement on real files

/// Where the time of member-way collection goes, per stage, on one thread:
/// reading the way section, inflating it, the full `osmpbf` decode and
/// iteration that used to be done, and the minimal walk. Also how many way
/// blocks hold a member way of an area relation at all.
#[test]
#[ignore = "timing on real files: set COSMO_TEST_PBF and run with --release --nocapture"]
fn way_section_costs() {
    use std::time::{Duration, Instant};

    let paths = std::env::var("COSMO_TEST_PBF")
        .expect("set COSMO_TEST_PBF to one or more PBF paths separated by ':'");
    for path in paths.split(':').map(PathBuf::from) {
        let index = SectionIndex::build(&path)
            .unwrap()
            .expect("a type-sorted input");
        // Member ways of every multipolygon/boundary relation: an upper
        // bound for what a relation-enabled table selects.
        let mut wanted: HashSet<i64> = HashSet::new();
        for blob in index.blobs(index.relations()).unwrap() {
            if let BlobDecode::OsmData(block) = blob.unwrap().decode().unwrap() {
                for relation in block.groups().flat_map(|group| group.relations()) {
                    let area = relation.tags().any(|(key, value)| {
                        key == "type" && matches!(value, "multipolygon" | "boundary")
                    });
                    if area {
                        wanted.extend(
                            relation
                                .members()
                                .filter(|member| member.member_type == osmpbf::RelMemberType::Way)
                                .map(|member| member.member_id),
                        );
                    }
                }
            }
        }

        let ways = index.ways();
        let bytes = index.byte_range(&ways).unwrap();
        let timed = |f: &mut dyn FnMut()| -> Duration {
            let start = Instant::now();
            f();
            start.elapsed()
        };

        let mut raw = Vec::new();
        let read = timed(&mut || {
            raw = NodeBlobs::from_section(&index, ways.clone())
                .unwrap()
                .map(|blob| match blob.unwrap() {
                    NodeBlob::Raw(raw) => raw,
                    NodeBlob::Osmpbf(_) => panic!("raw reader stepped aside"),
                })
                .collect();
        });

        let mut inflated_bytes = 0usize;
        let inflate = timed(&mut || {
            for blob in &raw {
                inflated_bytes += blob.with_block(|block| Some(block.len())).unwrap();
            }
        });

        let mut blocks = Vec::new();
        let osmpbf_decode = timed(&mut || {
            for blob in &raw {
                match blob.to_osmpbf().unwrap().decode().unwrap() {
                    BlobDecode::OsmData(block) => blocks.push(block),
                    _ => panic!("a data block"),
                }
            }
        });

        let mut way_count = 0u64;
        let mut old_found = Vec::new();
        let mut blocks_with_member = 0usize;
        let osmpbf_iterate = timed(&mut || {
            for block in &blocks {
                let before = old_found.len();
                for way in block.groups().flat_map(|group| group.ways()) {
                    way_count += 1;
                    let id = way.id();
                    if wanted.contains(&id) {
                        old_found.push((id, way.refs().collect::<Vec<i64>>()));
                    }
                }
                blocks_with_member += usize::from(old_found.len() > before);
            }
        });
        drop(blocks);

        let mut new_found = Vec::new();
        let walk = timed(&mut || {
            for blob in &raw {
                blob.member_ways(&wanted, &mut new_found).unwrap();
            }
        });
        assert_eq!(new_found, old_found);

        let none = HashSet::new();
        let mut nothing = Vec::new();
        let walk_no_members = timed(&mut || {
            for blob in &raw {
                blob.member_ways(&none, &mut nothing).unwrap();
            }
        });

        let ms = |d: Duration| d.as_secs_f64() * 1e3;
        println!("{}", path.display());
        println!(
            "  way section: {} blocks, {:.1} MB compressed, {:.1} MB inflated, {} ways",
            ways.len(),
            (bytes.end - bytes.start) as f64 / 1e6,
            inflated_bytes as f64 / 1e6,
            way_count
        );
        println!(
            "  member ways wanted {} / found {} ({} refs); way blocks holding one: {} of {}",
            wanted.len(),
            old_found.len(),
            old_found.iter().map(|(_, refs)| refs.len()).sum::<usize>(),
            blocks_with_member,
            ways.len()
        );
        println!("  read raw frames            {:8.1} ms", ms(read));
        println!("  inflate (libdeflate)       {:8.1} ms", ms(inflate));
        println!(
            "  osmpbf decode              {:8.1} ms  (inflate + full parse)",
            ms(osmpbf_decode)
        );
        println!(
            "  osmpbf iterate + collect   {:8.1} ms  (old total {:.1} ms)",
            ms(osmpbf_iterate),
            ms(osmpbf_decode + osmpbf_iterate)
        );
        println!(
            "  minimal walk               {:8.1} ms  (inflate + walk + collect)",
            ms(walk)
        );
        println!(
            "  minimal walk, none wanted  {:8.1} ms  (inflate + walk)",
            ms(walk_no_members)
        );
    }
}
