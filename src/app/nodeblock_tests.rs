//! Tests of the minimal node block decoder: everything is checked against
//! what `osmpbf` produces for the same bytes.

use super::*;
use crate::app::sections::testpbf::{
    self, deltas, field_bytes, field_varint, packed, varint, zigzag,
};
use osmpbf::{BlobDecode, Element};
use std::io::Write;
use std::path::PathBuf;

/// `(id, lat, lon)`, the coordinates in units of 1e-7 degrees.
type Nodes = Vec<(i64, i32, i32)>;

/// What a node cache has to hold for `osmpbf`'s integer nanodegrees: the
/// nearest 1e-7 degrees. For a block of the default granularity the decoder
/// gets there without the nanodegrees, as `offset / 100 + raw`.
fn fixed(nano: i64) -> i32 {
    crate::storage::nanodegrees_to_fixed(nano)
}

/// What `osmpbf` yields for each data blob of a file.
fn osmpbf_nodes(path: &Path) -> Vec<Nodes> {
    let mut blocks = Vec::new();
    for blob in BlobReader::from_path(path).unwrap() {
        if let BlobDecode::OsmData(block) = blob.unwrap().decode().unwrap() {
            let mut nodes = Nodes::new();
            for element in block.elements() {
                match element {
                    Element::Node(node) => {
                        nodes.push((node.id(), fixed(node.nano_lat()), fixed(node.nano_lon())))
                    }
                    Element::DenseNode(node) => {
                        nodes.push((node.id(), fixed(node.nano_lat()), fixed(node.nano_lon())))
                    }
                    _ => {}
                }
            }
            blocks.push(nodes);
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

fn decode(raw: &RawBlob, need_ways: bool) -> Option<(Nodes, BlockSummary)> {
    let mut nodes = Nodes::new();
    let summary = raw.decode_nodes(need_ways, |id, lat, lon| nodes.push((id, lat, lon)))?;
    Some((nodes, summary))
}

fn ids(raw: &RawBlob) -> Option<Vec<i64>> {
    let mut ids = Vec::new();
    raw.node_ids(|id| ids.push(id))?;
    Some(ids)
}

/// The minimal decoder must agree with osmpbf on every data blob of `path`.
/// Returns the number of nodes compared.
fn assert_matches_osmpbf(path: &Path, label: &str) -> usize {
    let expected = osmpbf_nodes(path);
    let raw = raw_data_blobs(path);
    assert_eq!(raw.len(), expected.len(), "{label}: data blob count");
    let mut total = 0;
    for (index, (raw, expected)) in raw.iter().zip(&expected).enumerate() {
        let (nodes, summary) =
            decode(raw, false).unwrap_or_else(|| panic!("{label}: block {index} fell back"));
        assert_eq!(&nodes, expected, "{label}: block {index}");
        assert_eq!(
            summary.nodes,
            expected.len() as u64,
            "{label}: block {index}"
        );
        let expected_ids: Vec<i64> = expected.iter().map(|node| node.0).collect();
        assert_eq!(ids(raw), Some(expected_ids), "{label}: block {index} ids");
        total += nodes.len();
    }
    total
}

fn fixture() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("fixture/library_square.osm.pbf")
}

#[test]
fn fixture_nodes_match_osmpbf_bit_for_bit() {
    assert!(assert_matches_osmpbf(&fixture(), "fixture") > 0);
}

#[test]
fn need_ways_declines_exactly_the_blocks_holding_ways() {
    let path = fixture();
    let mut with_ways = 0;
    let mut blobs = BlobReader::from_path(&path).unwrap();
    for raw in raw_data_blobs(&path) {
        let block = loop {
            if let BlobDecode::OsmData(block) = blobs.next().unwrap().unwrap().decode().unwrap() {
                break block;
            }
        };
        let has_ways = block.groups().any(|group| group.ways().next().is_some());
        with_ways += usize::from(has_ways);
        assert_eq!(decode(&raw, true).is_none(), has_ways);
        assert_eq!(decode(&raw, false).unwrap().1.has_ways, has_ways);
    }
    assert!(with_ways > 0);
}

// ---- synthetic blocks

#[derive(Clone, Copy)]
enum Packing {
    Raw,
    Zlib,
    /// zlib without the optional `raw_size` hint.
    ZlibNoSize,
}

const PACKINGS: [Packing; 3] = [Packing::Raw, Packing::Zlib, Packing::ZlibNoSize];

fn string_table() -> Vec<u8> {
    let mut table = Vec::new();
    for s in ["", "amenity", "cafe", "user"] {
        field_bytes(&mut table, 1, s.as_bytes());
    }
    table
}

/// A `DenseNodes` message. With `extras` it also carries the DenseInfo and
/// tag arrays that the decoder has to hop over.
fn dense(ids: &[i64], lats: &[i64], lons: &[i64], extras: bool) -> Vec<u8> {
    let mut msg = Vec::new();
    field_bytes(&mut msg, 1, &deltas(ids));
    if extras {
        let n = ids.len() as i64;
        let mut info = Vec::new();
        field_bytes(&mut info, 1, &packed((0..n).map(|i| i as u64 % 5 + 1)));
        field_bytes(&mut info, 2, &packed((0..n).map(|i| zigzag(i * 977 - 400))));
        field_bytes(&mut info, 3, &packed((0..n).map(|i| zigzag(3 - i))));
        field_bytes(&mut info, 4, &packed((0..n).map(|i| zigzag(i % 7 - 3))));
        field_bytes(&mut info, 5, &packed((0..n).map(|_| zigzag(0))));
        field_bytes(&mut msg, 5, &info);
    }
    field_bytes(&mut msg, 8, &deltas(lats));
    field_bytes(&mut msg, 9, &deltas(lons));
    if extras {
        // Every third node is tagged amenity=cafe; 0 ends a node's tags.
        let mut keys_vals = Vec::new();
        for i in 0..ids.len() {
            if i % 3 == 0 {
                keys_vals.extend([1, 2]);
            }
            keys_vals.push(0);
        }
        field_bytes(&mut msg, 10, &packed(keys_vals));
    }
    msg
}

fn group_of(dense: &[u8]) -> Vec<u8> {
    let mut group = Vec::new();
    field_bytes(&mut group, 2, dense);
    group
}

fn dense_group(ids: &[i64], lats: &[i64], lons: &[i64], extras: bool) -> Vec<u8> {
    group_of(&dense(ids, lats, lons, extras))
}

fn plain_node(id: i64, lat: i64, lon: i64, tagged: bool) -> Vec<u8> {
    let mut msg = Vec::new();
    field_varint(&mut msg, 1, zigzag(id));
    if tagged {
        field_bytes(&mut msg, 2, &packed([1]));
        field_bytes(&mut msg, 3, &packed([2]));
        let mut info = Vec::new();
        field_varint(&mut info, 1, 3);
        field_varint(&mut info, 2, 1_700_000_000);
        field_bytes(&mut msg, 4, &info);
    }
    field_varint(&mut msg, 8, zigzag(lat));
    field_varint(&mut msg, 9, zigzag(lon));
    msg
}

fn way(id: i64, refs: &[i64]) -> Vec<u8> {
    let mut msg = Vec::new();
    field_varint(&mut msg, 1, id as u64);
    field_bytes(&mut msg, 8, &deltas(refs));
    msg
}

#[derive(Clone, Copy)]
struct Scale {
    granularity: Option<i64>,
    lat_offset: Option<i64>,
    lon_offset: Option<i64>,
    /// Write the scalar fields before the groups instead of after.
    scalars_first: bool,
}

const DEFAULT_SCALE: Scale = Scale {
    granularity: None,
    lat_offset: None,
    lon_offset: None,
    scalars_first: false,
};

fn scalars(out: &mut Vec<u8>, scale: Scale) {
    if let Some(granularity) = scale.granularity {
        field_varint(out, 17, granularity as u64);
    }
    field_varint(out, 18, 1000); // date_granularity
    if let Some(offset) = scale.lat_offset {
        field_varint(out, 19, offset as u64);
    }
    if let Some(offset) = scale.lon_offset {
        field_varint(out, 20, offset as u64);
    }
}

fn block(groups: &[Vec<u8>], scale: Scale) -> Vec<u8> {
    let mut block = Vec::new();
    field_bytes(&mut block, 1, &string_table());
    if scale.scalars_first {
        scalars(&mut block, scale);
    }
    for group in groups {
        field_bytes(&mut block, 2, group);
    }
    if !scale.scalars_first {
        scalars(&mut block, scale);
    }
    block
}

fn zlib(data: &[u8]) -> Vec<u8> {
    let mut encoder = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(data).unwrap();
    encoder.finish().unwrap()
}

fn blob_message(block: &[u8], packing: Packing) -> Vec<u8> {
    let mut blob = Vec::new();
    match packing {
        Packing::Raw => field_bytes(&mut blob, 1, block),
        Packing::Zlib => {
            field_varint(&mut blob, 2, block.len() as u64);
            field_bytes(&mut blob, 3, &zlib(block));
        }
        Packing::ZlibNoSize => field_bytes(&mut blob, 3, &zlib(block)),
    }
    blob
}

/// A file with the usual header blob and one data blob per `Blob` message.
fn pbf_of_blobs(blobs: &[Vec<u8>]) -> tempfile::NamedTempFile {
    let mut bytes = testpbf::header_blob(false);
    for blob in blobs {
        testpbf::write_blob_message(&mut bytes, "OSMData", blob);
    }
    testpbf::file_from_bytes(&bytes)
}

fn pbf(blocks: &[Vec<u8>], packing: Packing) -> tempfile::NamedTempFile {
    let blobs: Vec<Vec<u8>> = blocks
        .iter()
        .map(|block| blob_message(block, packing))
        .collect();
    pbf_of_blobs(&blobs)
}

/// Decode a single block with the minimal decoder.
fn decode_block(block: &[u8], need_ways: bool) -> Option<(Nodes, BlockSummary)> {
    let file = pbf(&[block.to_vec()], Packing::Raw);
    let raw = raw_data_blobs(file.path());
    assert_eq!(raw.len(), 1);
    let decoded = decode(&raw[0], need_ways);
    if !need_ways {
        // The ID-only walk must take the same decision.
        let decoded_ids = decoded
            .as_ref()
            .map(|(nodes, _)| nodes.iter().map(|node| node.0).collect::<Vec<i64>>());
        assert_eq!(ids(&raw[0]), decoded_ids);
    }
    decoded
}

/// Compare with osmpbf under every packing; returns the node count.
fn assert_blocks_match(blocks: &[Vec<u8>], label: &str) -> usize {
    let mut total = 0;
    for packing in PACKINGS {
        let file = pbf(blocks, packing);
        total = assert_matches_osmpbf(file.path(), label);
    }
    total
}

#[test]
fn dense_nodes_with_negative_deltas_and_metadata() {
    // Descending and repeated IDs, negative IDs, coordinates of both signs at
    // the edges of the valid range.
    let ids = [900, 5, 5, 7, -3, 12_000_000_000, 1, 0];
    let lats = [
        900_000_000,
        -900_000_000,
        0,
        1,
        -1,
        123_456_789,
        -123_456_789,
        407_000_001,
    ];
    let lons = [
        -1_800_000_000,
        1_800_000_000,
        0,
        -1,
        1,
        -1_117_000_000,
        1_117_000_001,
        3,
    ];
    for extras in [false, true] {
        let blocks = [block(
            &[dense_group(&ids, &lats, &lons, extras)],
            DEFAULT_SCALE,
        )];
        assert_eq!(assert_blocks_match(&blocks, "negative deltas"), ids.len());
    }
}

#[test]
fn granularity_and_offsets_match_osmpbf_bit_for_bit() {
    let ids: Vec<i64> = (1..=400).map(|i| i * 3).collect();
    let scales = [
        (None::<i64>, None::<i64>, None::<i64>),
        (Some(100), Some(0), Some(0)),
        (Some(1), None, None),
        (Some(1000), None, None),
        (Some(7), Some(13), Some(-29)),
        (Some(100), Some(-450_000_000_123), Some(1_799_999_999_999)),
        (Some(10_000), Some(500), Some(-500)),
        (Some(-100), None, None),
        (Some(0), Some(42), Some(-42)),
    ];
    for (granularity, lat_offset, lon_offset) in scales {
        // Raw values that span the globe for this granularity, with awkward
        // low digits.
        let unit = 1_000_000_000 / granularity.unwrap_or(100i64).abs().max(1);
        let lats: Vec<i64> = (0..400)
            .map(|i| (i - 200) * unit * 89 / 200 + i % 7)
            .collect();
        let lons: Vec<i64> = (0..400)
            .map(|i| (200 - i) * unit * 179 / 200 - i % 11)
            .collect();
        for scalars_first in [false, true] {
            let scale = Scale {
                granularity,
                lat_offset,
                lon_offset,
                scalars_first,
            };
            let blocks = [block(&[dense_group(&ids, &lats, &lons, true)], scale)];
            let label =
                format!("granularity {granularity:?} offsets {lat_offset:?}/{lon_offset:?}");
            assert_eq!(assert_blocks_match(&blocks, &label), 400, "{label}");
        }
    }
}

#[test]
fn empty_groups_and_blocks() {
    let empty_dense = group_of(&[]);
    let blocks = [
        // No groups at all.
        block(&[], DEFAULT_SCALE),
        // An empty group, an empty DenseNodes, then real nodes.
        block(
            &[
                Vec::new(),
                empty_dense.clone(),
                dense_group(&[], &[], &[], false),
                dense_group(&[10, 11], &[1, 2], &[3, 4], true),
                Vec::new(),
            ],
            DEFAULT_SCALE,
        ),
        block(&[empty_dense], DEFAULT_SCALE),
    ];
    assert_eq!(assert_blocks_match(&blocks, "empty groups"), 2);
    let file = pbf(&blocks, Packing::Zlib);
    let raw = raw_data_blobs(file.path());
    assert_eq!(decode(&raw[0], false).unwrap().0.len(), 0);
    assert_eq!(decode(&raw[1], false).unwrap().0.len(), 2);
}

#[test]
fn plain_nodes_and_mixed_groups() {
    let mut plain = Vec::new();
    field_bytes(
        &mut plain,
        1,
        &plain_node(42, 407_000_000, -1_117_000_000, true),
    );
    field_bytes(&mut plain, 1, &plain_node(-7, -1, 1, false));
    field_bytes(&mut plain, 1, &plain_node(41, 0, 0, true));
    let dense_nodes = dense_group(&[5, 6, 2], &[7, -8, 9], &[-1, 2, -3], true);
    let mut ways = Vec::new();
    field_bytes(&mut ways, 3, &way(77, &[1, 5, 6]));

    let scale = Scale {
        granularity: Some(1000),
        lat_offset: Some(-5),
        lon_offset: Some(9),
        scalars_first: false,
    };
    let blocks = [
        block(&[plain.clone()], scale),
        block(&[plain.clone(), dense_nodes, plain, ways.clone()], scale),
        block(&[ways], scale),
    ];
    assert_eq!(assert_blocks_match(&blocks, "plain and mixed"), 12);

    let file = pbf(&blocks, Packing::Zlib);
    let raw = raw_data_blobs(file.path());
    let summaries: Vec<(u64, bool)> = raw
        .iter()
        .map(|raw| {
            let summary = decode(raw, false).unwrap().1;
            (summary.nodes, summary.has_ways)
        })
        .collect();
    assert_eq!(summaries, [(3, false), (9, true), (0, true)]);
    // When the caller needs the ways, blocks holding any are declined.
    assert!(decode(&raw[0], true).is_some());
    assert!(decode(&raw[1], true).is_none());
    assert!(decode(&raw[2], true).is_none());
}

/// osmpbf's `elements()` yields a group's dense nodes before its plain
/// nodes while `nodes()`/`dense_nodes()` callers do the opposite, so a group
/// holding both is left to whichever osmpbf path the caller has.
#[test]
fn groups_mixing_plain_and_dense_nodes_are_declined() {
    let dense_nodes = dense(&[5, 6, 2], &[7, -8, 9], &[-1, 2, -3], false);
    let mut plain_first = Vec::new();
    field_bytes(&mut plain_first, 1, &plain_node(1, 10, 20, false));
    field_bytes(&mut plain_first, 2, &dense_nodes);
    let mut dense_first = group_of(&dense_nodes);
    field_bytes(&mut dense_first, 1, &plain_node(1, 10, 20, false));
    for group in [plain_first, dense_first] {
        assert!(decode_block(&block(&[group], DEFAULT_SCALE), false).is_none());
    }
}

#[test]
fn pseudo_random_blocks_match_osmpbf() {
    // Small deterministic generator; no need for a dependency.
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    let mut next = move |bound: u64| -> u64 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state % bound
    };
    let mut blocks = Vec::new();
    let mut expected_nodes = 0;
    for _ in 0..40 {
        let granularity = [1i64, 10, 100, 100, 100, 1000][next(6) as usize];
        let scale = Scale {
            granularity: Some(granularity),
            lat_offset: Some(next(2_000_001) as i64 - 1_000_000),
            lon_offset: Some(next(2_000_001) as i64 - 1_000_000),
            scalars_first: next(2) == 0,
        };
        let mut groups = Vec::new();
        for _ in 0..next(4) {
            let n = next(300) as usize;
            let limit = 1_000_000_000 / granularity as u64;
            let ids: Vec<i64> = (0..n).map(|_| next(1 << 40) as i64 - (1 << 20)).collect();
            let lats: Vec<i64> = (0..n)
                .map(|_| next(180 * limit + 1) as i64 - 90 * limit as i64)
                .collect();
            let lons: Vec<i64> = (0..n)
                .map(|_| next(360 * limit + 1) as i64 - 180 * limit as i64)
                .collect();
            expected_nodes += n;
            groups.push(dense_group(&ids, &lats, &lons, next(2) == 0));
        }
        blocks.push(block(&groups, scale));
    }
    assert!(expected_nodes > 1000);
    let file = pbf(&blocks, Packing::Zlib);
    assert_matches_osmpbf(file.path(), "random");
    let total: usize = osmpbf_nodes(file.path()).iter().map(Vec::len).sum();
    assert_eq!(total, expected_nodes);
}

// ---- inputs the fast path must leave to osmpbf

#[test]
fn unusual_encodings_are_declined() {
    let good = dense(&[1, 2, 3], &[4, 5, 6], &[7, 8, 9], false);
    assert!(decode_block(&block(&[group_of(&good)], DEFAULT_SCALE), false).is_some());

    // Coordinate arrays shorter or longer than the ID array.
    let short = dense(&[1, 2, 3], &[4, 5], &[7, 8, 9], false);
    let long = dense(&[1, 2], &[4, 5], &[7, 8, 9], false);
    // Two DenseNodes messages in one group (protobuf merges them).
    let mut twice = group_of(&good);
    field_bytes(&mut twice, 2, &good);
    // A packed array split in two (protobuf concatenates them).
    let mut split = good.clone();
    field_bytes(&mut split, 1, &deltas(&[1]));
    // IDs written unpacked.
    let mut unpacked = Vec::new();
    field_varint(&mut unpacked, 1, zigzag(1));
    field_bytes(&mut unpacked, 8, &deltas(&[4]));
    field_bytes(&mut unpacked, 9, &deltas(&[7]));
    // A plain node without its required `lon`.
    let mut incomplete = Vec::new();
    {
        let mut node = Vec::new();
        field_varint(&mut node, 1, zigzag(1));
        field_varint(&mut node, 8, zigzag(1));
        field_bytes(&mut incomplete, 1, &node);
    }
    // An array ending inside a varint.
    let mut truncated = Vec::new();
    field_bytes(&mut truncated, 1, &[0x02, 0x80]);
    field_bytes(&mut truncated, 8, &deltas(&[4, 5]));
    field_bytes(&mut truncated, 9, &deltas(&[7, 8]));
    let mut truncated_lat = Vec::new();
    field_bytes(&mut truncated_lat, 1, &deltas(&[4, 5]));
    field_bytes(&mut truncated_lat, 8, &[0x02, 0x80]);
    field_bytes(&mut truncated_lat, 9, &deltas(&[7, 8]));
    // A varint longer than ten bytes.
    let mut overlong = Vec::new();
    field_bytes(&mut overlong, 1, &[0xFF; 11]);

    let declined: Vec<(&str, Vec<u8>)> = vec![
        ("short lat", group_of(&short)),
        ("long lon", group_of(&long)),
        ("two dense messages", twice),
        ("split packed field", group_of(&split)),
        ("unpacked ids", group_of(&unpacked)),
        ("node without lon", incomplete),
        ("truncated id varint", group_of(&truncated)),
        ("truncated lat varint", group_of(&truncated_lat)),
        ("overlong varint", group_of(&overlong)),
    ];
    for (label, group) in declined {
        let bytes = block(&[group], DEFAULT_SCALE);
        assert!(decode_block(&bytes, false).is_none(), "{label}");
    }

    // Block-level oddities.
    let group = group_of(&good);
    let mut no_strings = Vec::new();
    field_bytes(&mut no_strings, 2, &group);
    let mut wide_granularity = block(&[group.clone()], DEFAULT_SCALE);
    field_varint(&mut wide_granularity, 17, 1 << 40);
    let mut wrong_wire_type = block(&[group.clone()], DEFAULT_SCALE);
    field_bytes(&mut wrong_wire_type, 17, &[100]);
    let mut group_wire_type = block(&[group.clone()], DEFAULT_SCALE);
    varint(&mut group_wire_type, 30 << 3 | 3);
    let mut cut_short = block(&[group], DEFAULT_SCALE);
    cut_short.truncate(cut_short.len() - 3);
    for (label, bytes) in [
        ("no string table", no_strings),
        ("granularity beyond int32", wide_granularity),
        ("length-delimited granularity", wrong_wire_type),
        ("group wire type", group_wire_type),
        ("truncated block", cut_short),
    ] {
        assert!(decode_block(&bytes, false).is_none(), "{label}");
    }
}

#[test]
fn unknown_fields_are_skipped_like_osmpbf_does() {
    let mut dense = dense(&[1, 2, 3], &[4, 5, 6], &[7, 8, 9], true);
    field_varint(&mut dense, 30, 7);
    field_bytes(&mut dense, 31, b"future");
    let mut group = group_of(&dense);
    field_varint(&mut group, 40, 1);
    let mut bytes = block(&[group], DEFAULT_SCALE);
    field_bytes(&mut bytes, 50, b"future");
    varint(&mut bytes, 51 << 3 | 1);
    bytes.extend_from_slice(&[0; 8]);
    varint(&mut bytes, 52 << 3 | 5);
    bytes.extend_from_slice(&[0; 4]);
    assert_eq!(assert_blocks_match(&[bytes], "unknown fields"), 3);
}

#[test]
fn other_compressions_and_bad_streams_are_declined() {
    let bytes = block(&[dense_group(&[1], &[2], &[3], false)], DEFAULT_SCALE);
    let mut lzma = Vec::new();
    field_varint(&mut lzma, 2, bytes.len() as u64);
    field_bytes(&mut lzma, 4, &bytes);
    let mut zstd = Vec::new();
    field_bytes(&mut zstd, 7, &bytes);
    let mut garbage = Vec::new();
    field_bytes(&mut garbage, 3, b"this is not a zlib stream");
    let mut truncated = Vec::new();
    let stream = zlib(&bytes);
    field_bytes(&mut truncated, 3, &stream[..stream.len() - 6]);
    let mut both = blob_message(&bytes, Packing::Raw);
    field_bytes(&mut both, 3, &zlib(&bytes));

    for (label, blob) in [
        ("lzma", lzma),
        ("zstd", zstd),
        ("garbage", garbage),
        ("truncated stream", truncated),
        ("raw and zlib", both),
        ("no data", Vec::new()),
    ] {
        let file = pbf_of_blobs(&[blob]);
        let raw = raw_data_blobs(file.path());
        assert_eq!(raw.len(), 1, "{label}");
        assert!(decode(&raw[0], false).is_none(), "{label}");
        assert!(ids(&raw[0]).is_none(), "{label}");
        // The frame is still there for osmpbf to judge.
        assert!(raw[0].to_osmpbf().is_ok(), "{label}");
    }
}

#[test]
fn a_wrong_raw_size_hint_does_not_matter() {
    let ids: Vec<i64> = (1..=5000).collect();
    let bytes = block(&[dense_group(&ids, &ids, &ids, true)], DEFAULT_SCALE);
    for hint in [0u64, 1, 17, bytes.len() as u64 * 3, i32::MAX as u64] {
        let mut blob = Vec::new();
        field_varint(&mut blob, 2, hint);
        field_bytes(&mut blob, 3, &zlib(&bytes));
        let file = pbf_of_blobs(&[blob]);
        assert_eq!(assert_matches_osmpbf(file.path(), "raw_size hint"), 5000);
    }
}

// ---- the raw blob reader

/// Blob types and decode outcomes of a blob sequence, for comparing the raw
/// reader with osmpbf's.
fn outline(blobs: impl Iterator<Item = osmpbf::Result<Blob>>) -> Vec<String> {
    blobs
        .map(|blob| match blob {
            Err(error) => format!("read error: {error}"),
            Ok(blob) => match blob.decode() {
                Ok(BlobDecode::OsmHeader(_)) => "header".to_string(),
                Ok(BlobDecode::OsmData(block)) => {
                    format!("data with {} elements", block.elements().count())
                }
                Ok(BlobDecode::Unknown(kind)) => format!("unknown {kind}"),
                Err(error) => format!("decode error: {error}"),
            },
        })
        .collect()
}

fn assert_reads_like_osmpbf(bytes: &[u8], label: &str) -> Vec<String> {
    let file = testpbf::file_from_bytes(bytes);
    let expected = outline(BlobReader::from_path(file.path()).unwrap());
    let actual = outline(
        NodeBlobs::from_path(file.path())
            .unwrap()
            .map(|blob| blob.and_then(NodeBlob::into_osmpbf)),
    );
    assert_eq!(actual, expected, "{label}");
    expected
}

#[test]
fn reader_yields_the_same_blobs_as_osmpbf() {
    let fixture = std::fs::read(fixture()).unwrap();
    let outline = assert_reads_like_osmpbf(&fixture, "fixture");
    assert!(outline.len() > 1);
    assert_reads_like_osmpbf(&[], "empty file");
    // A file ending inside the 4-byte length prefix, the header, the body.
    for cut in [1, 3, 5, 9, 40, fixture.len() / 2, fixture.len() - 1] {
        assert_reads_like_osmpbf(&fixture[..cut], &format!("cut at {cut}"));
    }
}

#[test]
fn reader_hands_unusual_frames_to_osmpbf() {
    let node_block = block(
        &[dense_group(&[1, 2], &[3, 4], &[5, 6], false)],
        DEFAULT_SCALE,
    );
    let data = blob_message(&node_block, Packing::Zlib);

    // An unknown blob type in the middle of the file.
    let mut bytes = testpbf::header_blob(false);
    testpbf::write_blob_message(&mut bytes, "OSMData", &data);
    testpbf::write_blob_message(&mut bytes, "Custom", &data);
    testpbf::write_blob_message(&mut bytes, "OSMData", &data);
    let outline = assert_reads_like_osmpbf(&bytes, "unknown blob type");
    assert_eq!(outline.len(), 4);
    assert_eq!(outline[2], "unknown Custom");
    // From that frame on the blobs come from osmpbf's reader.
    let file = testpbf::file_from_bytes(&bytes);
    let kinds: Vec<bool> = NodeBlobs::from_path(file.path())
        .unwrap()
        .map(|blob| matches!(blob.unwrap(), NodeBlob::Raw(_)))
        .collect();
    assert_eq!(kinds, [true, true, false, false]);

    // A header announcing more than the reader will buffer, a header length
    // beyond the format's limit, and garbage.
    let mut oversized = testpbf::header_blob(false);
    let mut header = Vec::new();
    field_bytes(&mut header, 1, b"OSMData");
    field_varint(&mut header, 3, 1 << 30);
    oversized.extend_from_slice(&(header.len() as u32).to_be_bytes());
    oversized.extend_from_slice(&header);
    oversized.extend_from_slice(&[0; 64]);
    assert_reads_like_osmpbf(&oversized, "oversized datasize");

    let mut big_header = testpbf::header_blob(false);
    big_header.extend_from_slice(&70_000u32.to_be_bytes());
    big_header.extend_from_slice(&[0; 128]);
    assert_reads_like_osmpbf(&big_header, "header too big");

    let mut garbage = testpbf::header_blob(false);
    garbage.extend_from_slice(&[0, 0, 0, 9, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 1, 2, 3, 4, 5, 6]);
    assert_reads_like_osmpbf(&garbage, "garbage header");
}

#[test]
fn section_reader_yields_exactly_the_requested_blocks() {
    let blocks = testpbf::sorted_blocks(60, 20, 10, 8, false);
    let file = testpbf::file(true, &blocks);
    let index = SectionIndex::build(file.path()).unwrap().unwrap();
    for range in [index.nodes(), index.ways(), index.relations(), 2..5, 3..3] {
        let expected = outline(index.blobs(range.clone()).unwrap());
        let actual = outline(
            NodeBlobs::from_section(&index, range.clone())
                .unwrap()
                .map(|blob| blob.and_then(NodeBlob::into_osmpbf)),
        );
        assert_eq!(actual, expected, "{range:?}");
        assert_eq!(actual.len(), range.len());
    }
    assert!(NodeBlobs::from_section(&index, 0..blocks.len() + 1).is_err());
}

// ---------------------------------------------------------------------------
// Whole-block decoding for the passes that need elements

/// Everything a pass can read from a parsed block.
fn block_outline(block: &PrimitiveBlock) -> Vec<String> {
    let mut lines = vec![format!("strings {:?}", block.raw_stringtable())];
    for element in block.elements() {
        lines.push(match element {
            Element::Node(node) => format!(
                "node {} {:x} {:x} {:?} v{:?} t{:?} u{:?}",
                node.id(),
                node.lat().to_bits(),
                node.lon().to_bits(),
                node.tags().collect::<Vec<_>>(),
                node.info().version(),
                node.info().milli_timestamp(),
                node.info().uid(),
            ),
            Element::DenseNode(node) => format!(
                "dense {} {:x} {:x} {:?} {:?}",
                node.id(),
                node.lat().to_bits(),
                node.lon().to_bits(),
                node.tags().collect::<Vec<_>>(),
                node.info().map(|info| (
                    info.version(),
                    info.milli_timestamp(),
                    info.uid(),
                    info.user().map(str::to_string).ok()
                )),
            ),
            Element::Way(way) => format!(
                "way {} {:?} {:?} v{:?} t{:?}",
                way.id(),
                way.tags().collect::<Vec<_>>(),
                way.refs().collect::<Vec<_>>(),
                way.info().version(),
                way.info().milli_timestamp(),
            ),
            Element::Relation(relation) => format!(
                "relation {} {:?} {:?} v{:?}",
                relation.id(),
                relation.tags().collect::<Vec<_>>(),
                relation
                    .members()
                    .map(|member| (member.member_id, member.role().map(str::to_string).ok()))
                    .collect::<Vec<_>>(),
                relation.info().version(),
            ),
        });
    }
    lines
}

fn outline_of(decoded: osmpbf::Result<DecodedBlob>) -> Result<Vec<String>, String> {
    match decoded {
        Ok(DecodedBlob::Block(block)) => Ok(block_outline(&block)),
        // Only `decode_borrowing_ways` gives one.
        Ok(DecodedBlob::Ways(_)) => Ok(vec!["way block".to_string()]),
        Ok(DecodedBlob::Skipped) => Ok(vec!["skipped".to_string()]),
        Ok(DecodedBlob::Header) => Ok(vec!["header".to_string()]),
        Ok(DecodedBlob::Unknown(name)) => Ok(vec![format!("unknown {name}")]),
        Err(error) => Err(error.to_string()),
    }
}

/// What `osmpbf` alone makes of every blob of a file.
fn osmpbf_outlines(path: &Path) -> Vec<Result<Vec<String>, String>> {
    BlobReader::from_path(path)
        .unwrap()
        .map(|blob| match blob.unwrap().decode() {
            Ok(BlobDecode::OsmData(block)) => Ok(block_outline(&block)),
            Ok(BlobDecode::OsmHeader(_)) => Ok(vec!["header".to_string()]),
            Ok(BlobDecode::Unknown(name)) => Ok(vec![format!("unknown {name}")]),
            Err(error) => Err(error.to_string()),
        })
        .collect()
}

fn decoded_outlines(path: &Path) -> Vec<Result<Vec<String>, String>> {
    NodeBlobs::from_path(path)
        .unwrap()
        .map(|blob| outline_of(blob.unwrap().decode(None)))
        .collect()
}

#[test]
fn whole_block_decoding_matches_osmpbf_on_the_fixture() {
    let expected = osmpbf_outlines(&fixture());
    let actual = decoded_outlines(&fixture());
    assert_eq!(actual.len(), expected.len());
    assert!(actual == expected);
    // Nodes, ways and relations were all compared.
    let lines: Vec<&String> = expected.iter().flatten().flatten().collect();
    for kind in ["dense ", "way ", "relation "] {
        assert!(lines.iter().any(|line| line.starts_with(kind)), "{kind}");
    }
}

/// A block whose string table holds `strings` and whose only group has one
/// way, padded with `padding` bytes of an unknown field.
fn block_with_strings(strings: &[&[u8]], padding: usize) -> Vec<u8> {
    let mut table = Vec::new();
    for string in strings {
        field_bytes(&mut table, 1, string);
    }
    let mut group = Vec::new();
    field_bytes(&mut group, 3, &way(7, &[1, 2, 3]));
    let mut block = Vec::new();
    field_bytes(&mut block, 1, &table);
    field_bytes(&mut block, 2, &group);
    if padding > 0 {
        field_bytes(&mut block, 99, &vec![0x55; padding]);
    }
    block
}

#[test]
fn whole_block_decoding_matches_osmpbf_for_every_packing_and_size() {
    // Sizes around the points where the frame handed to osmpbf changes
    // length (one, two and three byte varints).
    for padding in [0, 60, 100, 127, 128, 200, 16_300, 16_384, 70_000, 2_200_000] {
        let block = block_with_strings(&[b"", b"highway", b"primary"], padding);
        for packing in PACKINGS {
            let file = pbf(&[block.clone(), block.clone()], packing);
            let expected = osmpbf_outlines(file.path());
            assert_eq!(expected.len(), 3);
            assert!(expected.iter().all(Result::is_ok));
            assert!(
                decoded_outlines(file.path()) == expected,
                "padding {padding}"
            );
        }
    }
}

#[test]
fn skip_sees_exactly_the_string_table() {
    let strings: [&[u8]; 5] = [b"", b"amenity", b"fire_station", b"\xff\x00binary", b""];
    let block = block_with_strings(&strings, 10);
    for packing in PACKINGS {
        let file = pbf(&[block.clone()], packing);
        let seen = std::cell::RefCell::new(Vec::new());
        let decline = |table: StringTable<'_>| {
            seen.borrow_mut()
                .push(table.map(<[u8]>::to_vec).collect::<Vec<_>>());
            false
        };
        let outlines: Vec<_> = NodeBlobs::from_path(file.path())
            .unwrap()
            .map(|blob| outline_of(blob.unwrap().decode(Some(&decline))))
            .collect();
        // Not skipped: decoded like osmpbf does, and asked once, for the
        // data block only.
        assert!(outlines == osmpbf_outlines(file.path()));
        let expected: Vec<Vec<u8>> = strings.iter().map(|s| s.to_vec()).collect();
        assert_eq!(*seen.borrow(), vec![expected]);

        let accept = |_: StringTable<'_>| true;
        let outlines: Vec<_> = NodeBlobs::from_path(file.path())
            .unwrap()
            .map(|blob| outline_of(blob.unwrap().decode(Some(&accept))))
            .collect();
        assert_eq!(
            outlines,
            vec![
                Ok(vec!["header".to_string()]),
                Ok(vec!["skipped".to_string()])
            ]
        );
    }
}

#[test]
fn skip_is_not_asked_about_string_tables_it_could_misread() {
    let table = |strings: &[&[u8]]| {
        let mut table = Vec::new();
        for string in strings {
            field_bytes(&mut table, 1, string);
        }
        table
    };
    let mut group = Vec::new();
    field_bytes(&mut group, 3, &way(7, &[1, 2, 3]));

    // Two string table fields: protobuf merges them.
    let mut repeated = Vec::new();
    field_bytes(&mut repeated, 1, &table(&[b"", b"a"]));
    field_bytes(&mut repeated, 2, &group);
    field_bytes(&mut repeated, 1, &table(&[b"b"]));
    // An unknown field inside the string table.
    let mut odd_table = table(&[b"", b"a"]);
    field_varint(&mut odd_table, 2, 5);
    let mut unknown_inside = Vec::new();
    field_bytes(&mut unknown_inside, 1, &odd_table);
    field_bytes(&mut unknown_inside, 2, &group);
    // No string table at all (osmpbf rejects the block: it is required).
    let mut missing = Vec::new();
    field_bytes(&mut missing, 2, &group);
    // A string table cut short.
    let mut cut = Vec::new();
    field_bytes(&mut cut, 1, &[0x0A, 0x05, b'a']);
    field_bytes(&mut cut, 2, &group);

    for (label, block) in [
        ("repeated", repeated),
        ("unknown field", unknown_inside),
        ("missing", missing),
        ("cut short", cut),
    ] {
        for packing in PACKINGS {
            let file = pbf(&[block.clone()], packing);
            let asked = std::cell::Cell::new(0);
            let skip = |_: StringTable<'_>| {
                asked.set(asked.get() + 1);
                true
            };
            let outlines: Vec<_> = NodeBlobs::from_path(file.path())
                .unwrap()
                .map(|blob| outline_of(blob.unwrap().decode(Some(&skip))))
                .collect();
            assert_eq!(asked.get(), 0, "{label}");
            // Decoded, or failed, exactly as osmpbf does.
            assert!(outlines == osmpbf_outlines(file.path()), "{label}");
        }
    }
}

#[test]
fn damaged_blocks_fail_like_osmpbf() {
    let good = block_with_strings(&[b"", b"a"], 0);
    // Valid zlib around bytes that are not a PrimitiveBlock: an invalid wire
    // type, and a field running past the end of the data.
    let mut not_a_block = Vec::new();
    field_varint(&mut not_a_block, 2, 3);
    field_bytes(&mut not_a_block, 3, &zlib(b"\x0f\x01\x02"));
    let mut overlong = Vec::new();
    field_varint(&mut overlong, 2, 5);
    field_bytes(&mut overlong, 3, &zlib(b"\x0a\xff\xff\xff\x7f"));
    // A stream cut short, and one that is not zlib at all.
    let stream = zlib(&good);
    let mut truncated = Vec::new();
    field_varint(&mut truncated, 2, good.len() as u64);
    field_bytes(&mut truncated, 3, &stream[..stream.len() - 6]);
    let mut garbage = Vec::new();
    field_bytes(&mut garbage, 3, b"this is not a zlib stream");
    // A compression osmpbf does not support, and an empty blob.
    let mut zstd = Vec::new();
    field_bytes(&mut zstd, 7, &good);

    // (label, blob, whether osmpbf rejects it). Reading from a stream,
    // osmpbf accepts the overlong field (as an empty block) and the stream
    // missing its last bytes; inflating in one shot or parsing from
    // memory does not, and osmpbf's own reading is what has to be matched.
    for (label, blob, fails) in [
        ("not a block", not_a_block, true),
        ("overlong field", overlong, false),
        ("truncated stream", truncated, false),
        ("garbage", garbage, true),
        ("zstd", zstd, true),
        ("no data", Vec::new(), true),
    ] {
        let file = pbf_of_blobs(&[blob_message(&good, Packing::Zlib), blob]);
        let expected = osmpbf_outlines(file.path());
        assert!(expected[1].is_ok(), "{label}");
        assert_eq!(expected[2].is_err(), fails, "{label}");
        assert!(decoded_outlines(file.path()) == expected, "{label}");
    }
}

// ---------------------------------------------------------------------------
// First node ID from the start of a block

/// First ID according to the prefix reader, and according to the full
/// decoder, for the single block of a file.
fn first_ids(block: &[u8], packing: Packing) -> (Option<i64>, Option<i64>) {
    let file = pbf(&[block.to_vec()], packing);
    let raw = raw_data_blobs(file.path());
    assert_eq!(raw.len(), 1);
    let full = decode(&raw[0], false).and_then(|(nodes, _)| nodes.first().map(|node| node.0));
    (raw[0].first_node_id(), full)
}

#[test]
fn first_node_id_matches_the_full_decoder() {
    // Every node block of the fixture.
    let mut found = 0;
    for raw in raw_data_blobs(&fixture()) {
        let full = decode(&raw, false).and_then(|(nodes, _)| nodes.first().map(|node| node.0));
        if let Some(first) = raw.first_node_id() {
            assert_eq!(Some(first), full);
            found += 1;
        }
    }
    assert!(found > 0);

    let scales = [
        DEFAULT_SCALE,
        Scale {
            granularity: Some(1000),
            lat_offset: Some(-5),
            lon_offset: Some(9),
            scalars_first: true,
        },
    ];
    let mut plain = Vec::new();
    field_bytes(&mut plain, 1, &plain_node(-42, 1, 2, true));
    field_bytes(&mut plain, 1, &plain_node(7, 3, 4, false));
    let many: Vec<i64> = (0..9000).map(|i| 13_000_000_000 + i * 3).collect();
    let groups: [(&str, Vec<Vec<u8>>, i64); 6] = [
        (
            "dense",
            vec![dense_group(&[5, 6, 9], &[1, 2, 3], &[4, 5, 6], false)],
            5,
        ),
        (
            "dense with extras",
            vec![dense_group(&[-3, 6], &[1, 2], &[4, 5], true)],
            -3,
        ),
        (
            "large IDs",
            vec![dense_group(&many, &many, &many, true)],
            13_000_000_000,
        ),
        ("plain", vec![plain.clone()], -42),
        (
            "two groups",
            vec![
                dense_group(&[8], &[1], &[1], false),
                dense_group(&[2], &[1], &[1], false),
            ],
            8,
        ),
        (
            "plain then dense group",
            vec![plain, dense_group(&[1], &[1], &[1], false)],
            -42,
        ),
    ];
    for (label, groups, expected) in groups {
        for scale in scales {
            for packing in PACKINGS {
                let (first, full) = first_ids(&block(&groups, scale), packing);
                assert_eq!(first, Some(expected), "{label}");
                assert_eq!(first, full, "{label}");
            }
        }
    }
}

#[test]
fn first_node_id_gives_up_on_blocks_it_cannot_read_cheaply() {
    let node_group = dense_group(&[5, 6], &[1, 2], &[3, 4], false);
    let mut ways = Vec::new();
    field_bytes(&mut ways, 3, &way(77, &[1, 5, 6]));
    // An empty dense message in front of a real one.
    let empty_dense = group_of(&[]);
    // A dense message whose ID array is not its first field.
    let mut reordered = Vec::new();
    field_bytes(&mut reordered, 8, &deltas(&[1]));
    field_bytes(&mut reordered, 1, &deltas(&[5]));
    field_bytes(&mut reordered, 9, &deltas(&[1]));

    for (label, groups) in [
        ("ways first", vec![ways.clone(), node_group.clone()]),
        ("only ways", vec![ways]),
        ("no groups", vec![]),
        ("empty group first", vec![Vec::new(), node_group.clone()]),
        ("empty dense first", vec![empty_dense, node_group.clone()]),
        ("IDs not first", vec![group_of(&reordered)]),
    ] {
        for packing in PACKINGS {
            let (first, _) = first_ids(&block(&groups, DEFAULT_SCALE), packing);
            assert_eq!(first, None, "{label}");
        }
    }

    // A string table larger than the prefix cap: not worth a partial inflate.
    // Incompressible, so that the stream really is that long.
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    let noise: Vec<u8> = (0..FIRST_ID_PREFIX_CAP + 4096)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect();
    for (size, readable) in [(FIRST_ID_PREFIX_CAP / 2, true), (noise.len(), false)] {
        let mut table = Vec::new();
        field_bytes(&mut table, 1, &noise[..size]);
        let mut big = Vec::new();
        field_bytes(&mut big, 1, &table);
        field_bytes(&mut big, 2, &node_group);
        for packing in [Packing::Zlib, Packing::ZlibNoSize] {
            let (first, full) = first_ids(&big, packing);
            assert_eq!(full, Some(5));
            assert_eq!(first, readable.then_some(5), "string table of {size} bytes");
        }
    }

    // Damaged or unsupported data is left to the full decoder as well.
    let bytes = block(&[node_group], DEFAULT_SCALE);
    let stream = zlib(&bytes);
    let mut truncated = Vec::new();
    field_bytes(&mut truncated, 3, &stream[..8]);
    let mut garbage = Vec::new();
    field_bytes(&mut garbage, 3, b"this is not a zlib stream");
    let mut zstd = Vec::new();
    field_bytes(&mut zstd, 7, &bytes);
    for (label, blob) in [
        ("truncated", truncated),
        ("garbage", garbage),
        ("zstd", zstd),
    ] {
        let file = pbf_of_blobs(&[blob]);
        let raw = raw_data_blobs(file.path());
        assert_eq!(raw[0].first_node_id(), None, "{label}");
    }
}

/// Cost of reading a block's first node ID relative to decoding the block.
/// Run by hand: `COSMO_BENCH_PBF=<sorted.osm.pbf> cargo test --release
/// first_node_id_cost -- --ignored --nocapture`.
#[test]
#[ignore]
fn first_node_id_cost() {
    let Ok(path) = std::env::var("COSMO_BENCH_PBF") else {
        return;
    };
    let index = SectionIndex::try_build(Path::new(&path)).expect("a sorted input");
    let blobs: Vec<RawBlob> = NodeBlobs::from_section(&index, index.nodes())
        .unwrap()
        .filter_map(|blob| match blob.unwrap() {
            NodeBlob::Raw(raw) => Some(raw),
            NodeBlob::Osmpbf(_) => None,
        })
        .collect();
    let time = |label: &str, f: &dyn Fn(&RawBlob) -> bool| {
        let started = std::time::Instant::now();
        let ok = blobs.iter().filter(|blob| f(blob)).count();
        let seconds = started.elapsed().as_secs_f64();
        println!(
            "{label:16} {:8.1} us/block, {ok} of {} blocks",
            seconds * 1e6 / blobs.len() as f64,
            blobs.len()
        );
        seconds
    };
    for _ in 0..2 {
        let full = time("decode_nodes", &|blob| {
            blob.decode_nodes(false, |_, _, _| {}).is_some()
        });
        let ids = time("node_ids", &|blob| blob.node_ids(|_| {}).is_some());
        let first = time("first_node_id", &|blob| blob.first_node_id().is_some());
        println!(
            "first_node_id costs {:.1}% of decode_nodes, {:.1}% of node_ids",
            100.0 * first / full,
            100.0 * first / ids
        );
    }
}

/// What `osmpbf` says a block holds, the way the section index asks it.
fn osmpbf_kinds(blob: &Blob) -> Option<(bool, bool, bool)> {
    let BlobDecode::OsmData(block) = blob.decode().ok()? else {
        return None;
    };
    let (mut nodes, mut ways, mut relations) = (false, false, false);
    for group in block.groups() {
        nodes |= group.nodes().next().is_some() || group.dense_nodes().next().is_some();
        ways |= group.ways().next().is_some();
        relations |= group.relations().next().is_some();
    }
    Some((nodes, ways, relations))
}

fn relation(id: i64) -> Vec<u8> {
    let mut msg = Vec::new();
    field_varint(&mut msg, 1, id as u64);
    field_bytes(&mut msg, 8, &packed([0]));
    field_bytes(&mut msg, 9, &deltas(&[77]));
    field_bytes(&mut msg, 10, &packed([1]));
    msg
}

/// The raw kind probe and `osmpbf` for one block under every packing.
/// Returns the probe's answer (the same under every packing).
fn kinds_of(block: &[u8], label: &str) -> Option<(bool, bool, bool)> {
    let mut answers = Vec::new();
    for packing in PACKINGS {
        let file = pbf(&[block.to_vec()], packing);
        let blob = NodeBlobs::from_path(file.path())
            .unwrap()
            .nth(1)
            .unwrap()
            .unwrap();
        let raw = blob.element_kinds();
        let reference = osmpbf_kinds(&blob.into_osmpbf().unwrap());
        if let Some(raw) = raw {
            assert_eq!(Some(raw), reference, "{label}");
        }
        answers.push(raw);
    }
    assert!(
        answers.iter().all(|answer| *answer == answers[0]),
        "{label}"
    );
    answers[0]
}

#[test]
fn element_kinds_match_osmpbf_on_every_mix_of_groups() {
    let mut plain = Vec::new();
    field_bytes(&mut plain, 1, &plain_node(42, 1, 2, true));
    field_bytes(&mut plain, 1, &plain_node(43, 3, 4, false));
    let dense_nodes = dense_group(&[5, 6, 9], &[7, -8, 9], &[-1, 2, -3], true);
    let empty_dense = dense_group(&[], &[], &[], false);
    let mut ways = Vec::new();
    field_bytes(&mut ways, 3, &way(77, &[1, 5, 6]));
    field_bytes(&mut ways, 3, &way(78, &[6, 5]));
    let mut relations = Vec::new();
    field_bytes(&mut relations, 4, &relation(9));
    let mut changesets = Vec::new();
    field_bytes(&mut changesets, 5, &[8, 1]);
    // One group holding ways and relations, which writers do not produce
    // but the format does not forbid.
    let mut ways_and_relations = ways.clone();
    ways_and_relations.extend_from_slice(&relations);
    let empty_group = Vec::new();

    // (group, nodes, ways, relations)
    let groups: [(&Vec<u8>, bool, bool, bool); 8] = [
        (&plain, true, false, false),
        (&dense_nodes, true, false, false),
        (&empty_dense, false, false, false),
        (&ways, false, true, false),
        (&relations, false, false, true),
        (&changesets, false, false, false),
        (&ways_and_relations, false, true, true),
        (&empty_group, false, false, false),
    ];
    // Every block of zero to three of these groups, in every order.
    let mut checked = 0;
    for count in 0..=3u32 {
        for pick in 0..groups.len().pow(count) {
            let chosen: Vec<usize> = (0..count)
                .map(|slot| pick / groups.len().pow(slot) % groups.len())
                .collect();
            let block_groups: Vec<Vec<u8>> = chosen.iter().map(|&i| groups[i].0.clone()).collect();
            let expected = chosen.iter().fold((false, false, false), |all, &i| {
                (
                    all.0 | groups[i].1,
                    all.1 | groups[i].2,
                    all.2 | groups[i].3,
                )
            });
            for scalars_first in [false, true] {
                let scale = Scale {
                    granularity: Some(1000),
                    lat_offset: Some(-5),
                    lon_offset: None,
                    scalars_first,
                };
                let label = format!("groups {chosen:?}");
                assert_eq!(
                    kinds_of(&block(&block_groups, scale), &label),
                    Some(expected),
                    "{label}"
                );
                checked += 1;
            }
        }
    }
    assert_eq!(checked, 2 * (1 + 8 + 64 + 512));
}

#[test]
fn element_kinds_leaves_unusual_blocks_to_osmpbf() {
    let mut ways = Vec::new();
    field_bytes(&mut ways, 3, &way(77, &[1, 5, 6]));

    // No string table: not a valid block.
    let mut no_strings = Vec::new();
    field_bytes(&mut no_strings, 2, &ways);
    assert_eq!(kinds_of(&no_strings, "no string table"), None);

    // Dense nodes whose arrays do not agree on being empty.
    for (ids, lats, lons) in [
        (&[1i64, 2][..], &[][..], &[][..]),
        (&[][..], &[1i64, 2][..], &[3i64, 4][..]),
        (&[1, 2][..], &[1, 2][..], &[][..]),
    ] {
        let group = dense_group(ids, lats, lons, false);
        let lopsided = block(&[group, ways.clone()], DEFAULT_SCALE);
        assert_eq!(kinds_of(&lopsided, "lopsided dense nodes"), None);
    }

    // A group field with the wrong wire type, and a truncated group.
    let mut odd = Vec::new();
    field_varint(&mut odd, 3, 7);
    assert_eq!(kinds_of(&block(&[odd], DEFAULT_SCALE), "varint ways"), None);
    let mut cut = block(&[ways.clone()], DEFAULT_SCALE);
    cut.truncate(cut.len() - 9);
    assert_eq!(kinds_of(&cut, "truncated"), None);

    // Unknown fields are skipped, as osmpbf skips them.
    let mut extra = ways.clone();
    field_varint(&mut extra, 15, 3);
    let mut with_unknown = block(&[extra], DEFAULT_SCALE);
    field_bytes(&mut with_unknown, 30, b"future");
    assert_eq!(
        kinds_of(&with_unknown, "unknown fields"),
        Some((false, true, false))
    );

    // Not zlib or raw: the header blob, and an lzma-packed block.
    let file = pbf(&[block(&[ways], DEFAULT_SCALE)], Packing::Raw);
    let header = NodeBlobs::from_path(file.path())
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    assert_eq!(header.element_kinds(), None);
    let mut lzma = Vec::new();
    field_bytes(&mut lzma, 4, b"not really lzma");
    let file = pbf_of_blobs(&[lzma]);
    let blob = NodeBlobs::from_path(file.path())
        .unwrap()
        .nth(1)
        .unwrap()
        .unwrap();
    assert_eq!(blob.element_kinds(), None);
}
