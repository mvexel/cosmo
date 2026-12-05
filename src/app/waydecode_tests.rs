//! Tests of the way block index: every way read from a
//! [`WayBlock`](crate::pipeline::WayBlock) is checked against what `osmpbf`
//! yields for the same bytes (ID, tags, refs, metadata), for the blocks of
//! the fixture, for generated blocks in usual and unusual encodings, and
//! for blocks damaged at random, which must never panic and never be
//! indexed into anything but what `osmpbf` parses.

use super::super::tests::{
    block, dense_group, fixture, group_of_ways, pbf, raw_data_blobs, relation_group, tagged_block,
    tagged_way, way, way_config, zlib, Packing, Shape, STRINGS,
};
use super::*;
use crate::app::nodeblock::{
    parse_framed, parse_reduced_into, recycle_way_block, DecodedBlob, NodeBlob, RawBlob,
    FRAME_HEADROOM,
};
use crate::app::sections::testpbf::{self, deltas, field_bytes, field_varint, packed, varint};
use crate::config::CompiledConfig;
use crate::metadata::{build_metadata_from_info, ElementType};
use crate::pipeline::{BorrowedWay, WayBlock};
use osmpbf::PrimitiveBlock;

/// The block as `osmpbf` parses it; `None` when it rejects the bytes.
fn osmpbf_parse(block: &[u8]) -> Option<PrimitiveBlock> {
    let mut buffer = vec![0u8; FRAME_HEADROOM];
    buffer.extend_from_slice(block);
    parse_framed(&mut buffer, block.len())
}

fn reduction_of(config: &CompiledConfig) -> WayReduction<'_> {
    WayReduction {
        prefilter: &config.block_prefilter,
        user_names: config
            .tables
            .values()
            .any(|table| table.filter_uses_metadata),
    }
}

/// What extraction parsed before there was an index: the block without the
/// ways the reduction drops, or the whole block when there is no reduction
/// or it declines.
fn osmpbf_ways_block(block: &[u8], reduction: Option<WayReduction<'_>>) -> Option<PrimitiveBlock> {
    reduction
        .and_then(|reduction| {
            parse_reduced_into(block, reduction, &mut Vec::new(), &mut Vec::new())
        })
        .or_else(|| osmpbf_parse(block))
}

/// Index a block that sits at an offset in its buffer, as an inflated block
/// does.
fn index(block: &[u8], reduction: Option<WayReduction<'_>>) -> Option<WayBlock> {
    let base = 7;
    let mut data = vec![0xEE; base];
    data.extend_from_slice(block);
    let mut buffers = WayBlockBuffers::default();
    let date_granularity = index_way_block(&data[base..], base, reduction, &mut buffers)?;
    buffers.data = data;
    Some(WayBlock::new(buffers, date_granularity))
}

/// Everything extraction reads of a way, as text.
fn borrowed_text(way: &BorrowedWay<'_>) -> String {
    format!(
        "{} {:?} {:?} {:?}",
        way.id(),
        way.tags().collect::<Vec<_>>(),
        way.refs(),
        way.metadata()
    )
}

/// The same of a way parsed by `osmpbf`. `None` when `osmpbf` itself
/// panics on the way, which its debug build does where the release build
/// wraps: a sum of ref deltas or a timestamp that overflows.
fn osmpbf_text(way: &osmpbf::Way<'_>) -> Option<String> {
    let refs = way
        .raw_refs()
        .iter()
        .try_fold((0i64, Vec::new()), |(node, mut refs), delta| {
            let node = node.checked_add(*delta)?;
            refs.push(node);
            Some((node, refs))
        })?;
    let metadata = std::panic::catch_unwind(|| {
        format!(
            "{:?}",
            build_metadata_from_info(way.id(), ElementType::Way, &way.info())
        )
    })
    .ok()?;
    Some(format!(
        "{} {:?} {:?} {}",
        way.id(),
        way.tags().collect::<Vec<_>>(),
        refs.1,
        metadata
    ))
}

/// Index `block` and compare with `osmpbf`. An indexed block must be one
/// `osmpbf` parses, with the same ways in the same order. Returns the
/// number of ways of the index, `None` when the block was declined.
fn check(block: &[u8], reduction: Option<WayReduction<'_>>, context: &str) -> Option<usize> {
    let indexed = index(block, reduction)?;
    let parsed = osmpbf_ways_block(block, reduction)
        .unwrap_or_else(|| panic!("{context}: indexed a block osmpbf rejects"));
    for group in parsed.groups() {
        assert!(
            group.nodes().next().is_none()
                && group.dense_nodes().next().is_none()
                && group.relations().next().is_none(),
            "{context}: indexed a block that holds more than ways"
        );
    }
    let expected: Vec<osmpbf::Way<'_>> = parsed.groups().flat_map(|group| group.ways()).collect();
    let borrowed: Vec<BorrowedWay<'_>> = indexed.ways().collect();
    assert_eq!(borrowed.len(), expected.len(), "{context}: number of ways");
    for (borrowed, expected) in borrowed.iter().zip(&expected) {
        assert_eq!(borrowed.id(), expected.id(), "{context}");
        if let Some(expected) = osmpbf_text(expected) {
            assert_eq!(borrowed_text(borrowed), expected, "{context}");
        }
    }
    assert_eq!(
        indexed.string_table().collect::<Vec<_>>(),
        parsed.raw_stringtable(),
        "{context}: string table"
    );
    Some(borrowed.len())
}

/// The serialized block of a raw blob.
fn block_bytes(raw: &RawBlob) -> Vec<u8> {
    raw.with_block(|block| Some(block.to_vec())).unwrap()
}

const FILTERS: [&str; 8] = [
    "highway",
    "building",
    "highway=primary",
    "name=alice|bob",
    "highway & name",
    "meta:user=alice",
    "meta:user=bob | highway=primary",
    "primary=highway | alice",
];

#[test]
fn fixture_ways_are_the_ways_osmpbf_parses() {
    let configs: Vec<CompiledConfig> = FILTERS.iter().map(|filter| way_config(filter)).collect();
    let (mut ways, mut way_blocks, mut kept) = (0, 0, 0);
    for (number, raw) in raw_data_blobs(&fixture()).iter().enumerate() {
        let block = block_bytes(raw);
        let context = format!("fixture block {number}");
        let has_only_ways = raw.element_kinds() == Some((false, true, false));
        let indexed = check(&block, None, &context);
        assert_eq!(indexed.is_some(), has_only_ways, "{context}");
        ways += indexed.unwrap_or(0);
        way_blocks += usize::from(indexed.is_some());
        for (filter, config) in FILTERS.iter().zip(&configs) {
            let context = format!("{context}, {filter}");
            let reduced = check(&block, Some(reduction_of(config)), &context);
            assert_eq!(reduced.is_some(), has_only_ways, "{context}");
            kept += reduced.unwrap_or(0);
        }
    }
    assert_eq!(ways, 431);
    assert!(way_blocks > 0);
    // The reductions keep some ways and drop most.
    assert!(kept > 100 && kept < ways * FILTERS.len() / 2, "{kept}");
}

// ---- generated blocks

struct Rng(u64);

impl Rng {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % bound
    }

    fn chance(&mut self, one_in: u64) -> bool {
        self.below(one_in) == 0
    }
}

/// A string table of the strings the filters ask for, some of them twice,
/// some strings that are not UTF-8, and filler.
fn random_strings(rng: &mut Rng) -> Vec<Vec<u8>> {
    let mut strings: Vec<Vec<u8>> = vec![Vec::new()];
    let pool: [&[u8]; 9] = [
        b"highway",
        b"primary",
        b"name",
        b"alice",
        b"bob",
        b"building",
        b"yes",
        b"\xFFnot utf-8",
        b"caf\xC3",
    ];
    for _ in 0..3 + rng.below(12) {
        strings.push(pool[rng.below(pool.len() as u64) as usize].to_vec());
    }
    for filler in 0..rng.below(4) {
        strings.push(format!("filler {filler} \u{00e9}\u{4e16}").into_bytes());
    }
    strings
}

fn signed(value: i64) -> u64 {
    value as u64
}

/// An `Info` message with any subset of its fields, in any order, among
/// fields a later version of the format might add.
fn random_info(rng: &mut Rng, strings: u64) -> Vec<u8> {
    let mut fields: Vec<Vec<u8>> = Vec::new();
    let mut field = |number: u32, value: u64| {
        let mut bytes = Vec::new();
        field_varint(&mut bytes, number, value);
        fields.push(bytes);
    };
    if !rng.chance(4) {
        let version = [1, 2, 700, -1, i64::from(i32::MAX), i64::from(i32::MIN)];
        field(1, signed(version[rng.below(6) as usize]));
    }
    if !rng.chance(4) {
        let stamp = [0, 1_700_000_000, -5, 1 << 40];
        field(2, signed(stamp[rng.below(4) as usize]));
    }
    if !rng.chance(4) {
        field(
            3,
            signed([0, 123_456_789, -1, 1 << 50][rng.below(4) as usize]),
        );
    }
    if !rng.chance(4) {
        field(
            4,
            signed([0, 42, -1, i64::from(i32::MAX)][rng.below(4) as usize]),
        );
    }
    if !rng.chance(3) {
        // Mostly a string of the table, sometimes one beyond it.
        let sid = if rng.chance(8) {
            strings + rng.below(1000)
        } else {
            rng.below(strings)
        };
        field(5, sid);
    }
    if rng.chance(3) {
        field(6, rng.below(2));
    }
    if rng.chance(6) {
        field(40, rng.below(1 << 20));
    }
    if rng.chance(6) {
        let mut bytes = Vec::new();
        field_bytes(&mut bytes, 41, b"future");
        fields.push(bytes);
    }
    // Any order.
    for index in (1..fields.len()).rev() {
        fields.swap(index, rng.below(index as u64 + 1) as usize);
    }
    fields.concat()
}

fn random_way(rng: &mut Rng, id: i64, strings: u64) -> Vec<u8> {
    let tags = rng.below(5);
    let keys: Vec<u64> = (0..tags).map(|_| rng.below(strings)).collect();
    let vals: Vec<u64> = (0..tags).map(|_| rng.below(strings)).collect();
    let refs: Vec<i64> = (0..rng.below(14))
        .map(|_| rng.below(1 << 34) as i64 - (1 << 20))
        .collect();
    let mut fields: Vec<Vec<u8>> = Vec::new();
    let mut id_field = Vec::new();
    field_varint(&mut id_field, 1, signed(id));
    fields.push(id_field);
    // Writers leave empty lists out; some write them empty.
    if tags > 0 || rng.chance(3) {
        let mut bytes = Vec::new();
        field_bytes(&mut bytes, 2, &packed(keys.iter().copied()));
        field_bytes(&mut bytes, 3, &packed(vals.iter().copied()));
        fields.push(bytes);
    }
    if !rng.chance(4) {
        let mut bytes = Vec::new();
        field_bytes(&mut bytes, 4, &random_info(rng, strings));
        fields.push(bytes);
    }
    if !refs.is_empty() || rng.chance(3) {
        let mut bytes = Vec::new();
        field_bytes(&mut bytes, 8, &deltas(&refs));
        fields.push(bytes);
    }
    if rng.chance(5) {
        // LocationsOnWays, packed, and one value the unpacked way.
        let coordinates: Vec<i64> = refs.iter().map(|node| node % 1000).collect();
        let mut bytes = Vec::new();
        field_bytes(&mut bytes, 9, &deltas(&coordinates));
        field_bytes(&mut bytes, 10, &deltas(&coordinates));
        if rng.chance(2) {
            field_varint(&mut bytes, 9, 6);
        }
        fields.push(bytes);
    }
    if rng.chance(8) {
        let mut bytes = Vec::new();
        field_varint(&mut bytes, 50, 7);
        field_bytes(&mut bytes, 51, b"future");
        // A fixed32.
        varint(&mut bytes, 52 << 3 | 5);
        bytes.extend_from_slice(&[1, 2, 3, 4]);
        fields.push(bytes);
    }
    if rng.chance(4) {
        for index in (1..fields.len()).rev() {
            fields.swap(index, rng.below(index as u64 + 1) as usize);
        }
    }
    fields.concat()
}

/// A block of ways only: its groups, string table and scalars in any order.
fn random_block(rng: &mut Rng, first_id: i64) -> Vec<u8> {
    let strings = random_strings(rng);
    let mut table = Vec::new();
    for string in &strings {
        field_bytes(&mut table, 1, string);
    }
    let mut parts: Vec<Vec<u8>> = Vec::new();
    let mut table_field = Vec::new();
    field_bytes(&mut table_field, 1, &table);
    parts.push(table_field);
    let mut id = first_id;
    for _ in 0..1 + rng.below(3) {
        let mut group = Vec::new();
        for _ in 0..1 + rng.below(30) {
            id += 1 + rng.below(1000) as i64;
            let way_id = if rng.chance(20) { -id } else { id };
            let way = random_way(rng, way_id, strings.len() as u64);
            field_bytes(&mut group, 3, &way);
        }
        if rng.chance(6) {
            field_bytes(&mut group, 60, b"future");
        }
        let mut bytes = Vec::new();
        field_bytes(&mut bytes, 2, &group);
        parts.push(bytes);
    }
    let mut scalars = Vec::new();
    if rng.chance(2) {
        field_varint(&mut scalars, 17, 100);
    }
    if rng.chance(2) {
        field_varint(&mut scalars, 18, [1, 1000, 250][rng.below(3) as usize]);
    }
    if rng.chance(4) {
        field_varint(&mut scalars, 19, signed(-7));
        field_varint(&mut scalars, 20, 9);
    }
    if rng.chance(6) {
        field_varint(&mut scalars, 70, 1);
    }
    parts.push(scalars);
    if rng.chance(3) {
        for index in (1..parts.len()).rev() {
            parts.swap(index, rng.below(index as u64 + 1) as usize);
        }
    }
    parts.concat()
}

fn random_blocks(seed: u64, count: usize) -> Vec<Vec<u8>> {
    let mut rng = Rng(seed);
    (0..count)
        .map(|number| random_block(&mut rng, number as i64 * 100_000))
        .collect()
}

#[test]
fn generated_blocks_yield_the_ways_osmpbf_parses() {
    let configs: Vec<CompiledConfig> = FILTERS.iter().map(|filter| way_config(filter)).collect();
    let (mut ways, mut kept) = (0, 0);
    for (number, block) in random_blocks(0x9E37_79B9_7F4A_7C15, 120).iter().enumerate() {
        let context = format!("block {number}");
        ways += check(block, None, &context).unwrap_or_else(|| panic!("{context}: declined"));
        for (filter, config) in FILTERS.iter().zip(&configs) {
            let context = format!("{context}, {filter}");
            // A user name beyond the string table makes the candidate test
            // decline the block when a filter reads user names.
            kept += check(block, Some(reduction_of(config)), &context).unwrap_or(0);
        }
    }
    assert!(ways > 3000, "{ways}");
    assert!(kept > 1000 && kept < ways * FILTERS.len() / 2, "{kept}");
}

/// A block with two ordinary tagged ways around one built by `odd`.
fn block_around(odd: Vec<u8>) -> Vec<u8> {
    let good = tagged_way(&(1, &[(1, 2)], Some(4), &[1, 2, 3]));
    let other = tagged_way(&(3, &[(3, 4)], Some(6), &[4, 5]));
    tagged_block(&STRINGS, &[group_of_ways(&[good, odd, other])])
}

fn way_with(fields: &dyn Fn(&mut Vec<u8>)) -> Vec<u8> {
    let mut msg = Vec::new();
    field_varint(&mut msg, 1, 2);
    fields(&mut msg);
    field_bytes(&mut msg, 8, &deltas(&[5, 6]));
    msg
}

fn way_with_info(info: &[u8]) -> Vec<u8> {
    way_with(&|msg| field_bytes(msg, 4, info))
}

fn info_of(fields: &[(u32, u64)]) -> Vec<u8> {
    let mut info = Vec::new();
    for (field, value) in fields {
        field_varint(&mut info, *field, *value);
    }
    info
}

#[test]
fn unusual_but_plain_encodings_are_indexed() {
    // The string table after the group: "", "highway", "yes", not UTF-8.
    let mut table = Vec::new();
    for string in [&b""[..], b"highway", b"yes", b"\xC3\x28"] {
        field_bytes(&mut table, 1, string);
    }
    let mut odd_strings = Vec::new();
    field_bytes(
        &mut odd_strings,
        2,
        &group_of_ways(&[
            // The second tag has a key that is not UTF-8: the tags end there.
            tagged_way(&(1, &[(1, 2), (3, 2), (1, 1)], Some(3), &[1, 2])),
            // A value and a user name that are not UTF-8.
            tagged_way(&(2, &[(1, 3)], Some(3), &[3])),
            // A user name beyond the table.
            tagged_way(&(3, &[(1, 2)], Some(77), &[4, 5])),
        ]),
    );
    field_bytes(&mut odd_strings, 1, &table);
    field_varint(&mut odd_strings, 18, 10);
    assert_eq!(check(&odd_strings, None, "odd strings"), Some(3));
    let indexed = index(&odd_strings, None).unwrap();
    let texts: Vec<String> = indexed.ways().map(|way| borrowed_text(&way)).collect();
    assert!(
        texts[0].starts_with("1 [(\"highway\", \"yes\")] [1, 2] "),
        "{}",
        texts[0]
    );
    assert!(
        texts[0].contains("timestamp_millis: Some(17000000000)"),
        "{}",
        texts[0]
    );
    assert!(texts[0].contains("user: None"), "{}", texts[0]);
    assert!(texts[1].starts_with("2 [] [3] "), "{}", texts[1]);
    assert!(texts[2].contains("user: None"), "{}", texts[2]);

    let mut unknown_in_info = info_of(&[(1, 3), (5, 4)]);
    field_bytes(&mut unknown_in_info, 30, b"future");
    let cases: Vec<(&str, Vec<u8>)> = vec![
        ("an empty info", way_with_info(&[])),
        ("not visible", way_with_info(&info_of(&[(6, 0), (1, 9)]))),
        ("version -1", way_with_info(&info_of(&[(1, signed(-1))]))),
        ("unknown info field", way_with_info(&unknown_in_info)),
        (
            "node locations",
            way_with(&|msg| {
                field_bytes(msg, 9, &deltas(&[10, 20]));
                field_bytes(msg, 10, &deltas(&[30, 40]));
                field_varint(msg, 9, 4);
            }),
        ),
        (
            "empty tag lists",
            way_with(&|msg| {
                field_bytes(msg, 2, &[]);
                field_bytes(msg, 3, &[]);
            }),
        ),
        (
            "unknown way fields",
            way_with(&|msg| {
                field_varint(msg, 50, 7);
                field_bytes(msg, 51, b"future");
            }),
        ),
    ];
    for (label, odd) in cases {
        assert_eq!(check(&block_around(odd), None, label), Some(3), "{label}");
    }
    // Refs whose sum overflows wrap, as in osmpbf's release build.
    let mut refs = deltas(&[i64::MAX - 1, i64::MAX]);
    refs.extend(packed([testpbf::zigzag(5)]));
    let mut wrapping = Vec::new();
    field_varint(&mut wrapping, 1, 2);
    field_bytes(&mut wrapping, 8, &refs);
    let indexed = index(&block_around(wrapping), None).unwrap();
    let way = indexed.ways().nth(1).unwrap();
    assert_eq!(way.refs(), [i64::MAX - 1, i64::MAX, i64::MIN + 4]);
}

#[test]
fn encodings_the_index_cannot_vouch_for_are_declined() {
    let mut cut_way = Vec::new();
    field_varint(&mut cut_way, 1, 2);
    varint(&mut cut_way, 8 << 3 | 2);
    varint(&mut cut_way, 5);
    cut_way.push(0x02);
    let mut id_as_bytes = Vec::new();
    field_bytes(&mut id_as_bytes, 1, &[2]);
    let mut no_id = Vec::new();
    field_bytes(&mut no_id, 8, &deltas(&[5, 6]));
    let mut two_ids = way_with(&|_| {});
    field_varint(&mut two_ids, 1, 3);
    let mut info_user_as_bytes = Vec::new();
    field_bytes(&mut info_user_as_bytes, 5, &[4]);
    let mut cut_refs = Vec::new();
    field_varint(&mut cut_refs, 1, 2);
    field_bytes(&mut cut_refs, 8, &[0x02, 0x80]);
    let mut long_ref = Vec::new();
    field_varint(&mut long_ref, 1, 2);
    let mut eleven = vec![0xFF; 10];
    eleven.push(0x01);
    field_bytes(&mut long_ref, 8, &eleven);
    let cases: Vec<(&str, Vec<u8>)> = vec![
        ("cut way", cut_way),
        ("id as bytes", id_as_bytes),
        ("no id", no_id),
        ("two ids", two_ids),
        ("unpacked refs", way_with(&|msg| field_varint(msg, 8, 4))),
        (
            "refs in two chunks",
            way_with(&|msg| field_bytes(msg, 8, &deltas(&[9]))),
        ),
        ("refs that end inside a varint", cut_refs),
        ("a ref of eleven bytes", long_ref),
        (
            "unpacked keys",
            way_with(&|msg| {
                field_varint(msg, 2, 1);
                field_bytes(msg, 3, &packed([2]));
            }),
        ),
        (
            "keys in two chunks",
            way_with(&|msg| {
                field_bytes(msg, 2, &packed([1]));
                field_bytes(msg, 2, &packed([3]));
                field_bytes(msg, 3, &packed([2, 4]));
            }),
        ),
        (
            "more keys than values",
            way_with(&|msg| {
                field_bytes(msg, 2, &packed([1, 3]));
                field_bytes(msg, 3, &packed([2]));
            }),
        ),
        (
            "values without keys",
            way_with(&|msg| field_bytes(msg, 3, &packed([2]))),
        ),
        (
            "a key beyond the string table",
            way_with(&|msg| {
                field_bytes(msg, 2, &packed([99]));
                field_bytes(msg, 3, &packed([2]));
            }),
        ),
        (
            "a key that ends inside a varint",
            way_with(&|msg| {
                field_bytes(msg, 2, &[0x81]);
                field_bytes(msg, 3, &packed([2]));
            }),
        ),
        (
            "two info messages",
            way_with(&|msg| {
                field_bytes(msg, 4, &info_of(&[(1, 1)]));
                field_bytes(msg, 4, &info_of(&[(2, 2)]));
            }),
        ),
        ("two versions", way_with_info(&info_of(&[(1, 1), (1, 2)]))),
        ("two user names", way_with_info(&info_of(&[(5, 4), (5, 6)]))),
        (
            "version beyond int32",
            way_with_info(&info_of(&[(1, 1 << 31)])),
        ),
        ("uid beyond int32", way_with_info(&info_of(&[(4, 1 << 40)]))),
        (
            "user beyond uint32",
            way_with_info(&info_of(&[(5, 1 << 32)])),
        ),
        ("visible 2", way_with_info(&info_of(&[(6, 2)]))),
        ("the user name as bytes", way_with_info(&info_user_as_bytes)),
        ("info cut short", way_with_info(&[0x08])),
        (
            "node locations cut short",
            way_with(&|msg| field_bytes(msg, 10, &[0x02, 0x80])),
        ),
    ];
    for (label, odd) in cases {
        let block = block_around(odd);
        assert_eq!(check(&block, None, label), None, "{label}");
        // The odd way has no tag a filter asks for. A reduction that sees
        // nothing wrong with its top-level fields drops it, as it is left
        // out of what osmpbf parses; the two other ways are then the same.
        let config = way_config("highway | name");
        let reduced = check(&block, Some(reduction_of(&config)), label);
        assert!(matches!(reduced, None | Some(2)), "{label}: {reduced:?}");
    }

    // Blocks that are not blocks of ways, or not plainly encoded.
    let ways = || group_of_ways(&[way(1, &[1, 2], Shape::Usual)]);
    let mut no_string_table = Vec::new();
    field_bytes(&mut no_string_table, 2, &ways());
    let mut split_table = block(&[ways()]);
    let mut more = Vec::new();
    field_bytes(&mut more, 1, b"late");
    field_bytes(&mut split_table, 1, &more);
    let mut odd_table = Vec::new();
    let mut table = Vec::new();
    field_bytes(&mut table, 1, b"");
    field_varint(&mut table, 2, 1);
    field_bytes(&mut odd_table, 1, &table);
    field_bytes(&mut odd_table, 2, &ways());
    let mut huge_granularity = block(&[ways()]);
    field_varint(&mut huge_granularity, 17, 1 << 40);
    let mut huge_date_granularity = block(&[ways()]);
    field_varint(&mut huge_date_granularity, 18, 1 << 31);
    let mut cut_group = block(&[ways()]);
    varint(&mut cut_group, 2 << 3 | 2);
    varint(&mut cut_group, 9);
    cut_group.push(0x1A);
    let mut group_as_varint = block(&[ways()]);
    field_varint(&mut group_as_varint, 2, 5);
    for (label, block) in [
        ("no string table", no_string_table),
        ("string table in two parts", split_table),
        ("unknown field in the string table", odd_table),
        ("granularity beyond int32", huge_granularity),
        ("date granularity beyond int32", huge_date_granularity),
        ("cut group", cut_group),
        ("a group that is a varint", group_as_varint),
        ("no group", block(&[])),
        ("an empty group", block(&[Vec::new()])),
        ("dense nodes", block(&[dense_group(&[1, 2])])),
        (
            "ways and dense nodes",
            block(&[ways(), dense_group(&[1, 2])]),
        ),
        ("relations after ways", block(&[ways(), relation_group(9)])),
        ("nothing", Vec::new()),
    ] {
        assert_eq!(check(&block, None, label), None, "{label}");
    }
}

// ---- damaged blocks

/// One random change to a serialized block.
fn damage(rng: &mut Rng, block: &mut Vec<u8>) {
    if block.is_empty() {
        block.push(rng.below(256) as u8);
        return;
    }
    let at = rng.below(block.len() as u64) as usize;
    match rng.below(7) {
        0 => block.truncate(at),
        1 => block[at] ^= 1 << rng.below(8),
        2 => block[at] = rng.below(256) as u8,
        3 => {
            block.remove(at);
        }
        4 => block.insert(at, rng.below(256) as u8),
        // A run of continuation bytes: varints that are too long.
        5 => {
            let end = (at + 1 + rng.below(12) as usize).min(block.len());
            block[at..end].fill(0xFF);
        }
        // A length or a tag off by a little.
        _ => block[at] = block[at].wrapping_add(rng.below(5) as u8).wrapping_sub(2),
    }
}

#[test]
fn damaged_blocks_never_panic_and_never_yield_other_ways() {
    let mut corpus = random_blocks(0x0123_4567_89AB_CDEF, 24);
    corpus.extend(
        raw_data_blobs(&fixture())
            .iter()
            .filter(|raw| raw.element_kinds() == Some((false, true, false)))
            .map(block_bytes),
    );
    let configs = [way_config("highway"), way_config("meta:user=alice | name")];
    let mut rng = Rng(0xD1B5_4A32_D192_ED03);
    let (mut indexed, mut declined) = (0, 0);
    for (number, original) in corpus.iter().enumerate() {
        // A real block is tens of kilobytes: fewer rounds for those.
        let rounds = if original.len() > 4096 { 150 } else { 500 };
        for round in 0..rounds {
            let mut block = original.clone();
            for _ in 0..1 + rng.below(3) {
                damage(&mut rng, &mut block);
            }
            let context = format!("block {number}, round {round}");
            // `check` reads every tag, ref and metadata field of every way
            // of an indexed block, and holds it against osmpbf.
            match check(&block, None, &context) {
                Some(_) => indexed += 1,
                None => declined += 1,
            }
            let config = &configs[round % configs.len()];
            check(&block, Some(reduction_of(config)), &context);
        }
    }
    // Damage that lands inside a string or a number leaves a plain block.
    assert!(indexed > 500, "{indexed}");
    assert!(declined > 500, "{declined}");
}

#[test]
fn every_prefix_of_a_block_is_handled() {
    let block = &random_blocks(0x5DEE_CE66_D1CE_5EED, 1)[0];
    let config = way_config("highway | name");
    for len in 0..block.len() {
        let context = format!("prefix of {len} bytes");
        check(&block[..len], None, &context);
        check(&block[..len], Some(reduction_of(&config)), &context);
    }
}

// ---- through the blob decoder

fn copy_of(raw: &RawBlob) -> NodeBlob {
    NodeBlob::Raw(RawBlob {
        frame: raw.frame.clone(),
        body_start: raw.body_start,
        is_data: raw.is_data,
    })
}

#[test]
fn zlib_blocks_of_ways_are_decoded_into_a_way_block() {
    let blocks = random_blocks(0x1357_9BDF_0246_8ACE, 6);
    let config = way_config("highway | meta:user=bob");
    let mut borrowed = 0;
    for packing in [Packing::Zlib, Packing::ZlibNoSize, Packing::Raw] {
        let file = pbf(&blocks, packing);
        for (raw, block) in raw_data_blobs(file.path()).iter().zip(&blocks) {
            for reduction in [None, Some(reduction_of(&config))] {
                let decoded = copy_of(raw).decode_borrowing_ways(None, reduction).unwrap();
                let expected = osmpbf_ways_block(block, reduction).unwrap();
                let expected: Vec<String> = expected
                    .groups()
                    .flat_map(|group| group.ways())
                    .filter_map(|way| osmpbf_text(&way))
                    .collect();
                // A block stored uncompressed is parsed, as before, and so
                // is one the index declines (a user name beyond the string
                // table, when the filters read user names).
                let indexable =
                    !matches!(packing, Packing::Raw) && index(block, reduction).is_some();
                borrowed += usize::from(indexable);
                match (decoded, indexable) {
                    (DecodedBlob::Block(parsed), false) => {
                        let ways = parsed.groups().flat_map(|group| group.ways());
                        assert_eq!(ways.count(), expected.len());
                    }
                    (DecodedBlob::Ways(ways), true) => {
                        let texts: Vec<String> =
                            ways.ways().map(|way| borrowed_text(&way)).collect();
                        assert_eq!(texts, expected);
                        // The next block is inflated into the same buffer.
                        recycle_way_block(ways);
                    }
                    _ => panic!("unexpected decode"),
                }
            }
        }
    }

    assert!(borrowed >= 2 * blocks.len(), "{borrowed}");

    // Asked first, the caller's skip still rules a block out unparsed.
    let file = pbf(&blocks, Packing::Zlib);
    let raw = raw_data_blobs(file.path());
    let skipped = copy_of(&raw[0]).decode_borrowing_ways(Some(&|_| true), None);
    assert!(matches!(skipped, Ok(DecodedBlob::Skipped)));

    // Other blocks are parsed, with or without the reduction.
    let mixed = block(&[
        group_of_ways(&[way(1, &[1, 2], Shape::Usual)]),
        dense_group(&[1, 2]),
    ]);
    let file = pbf(&[mixed], Packing::Zlib);
    let raw = raw_data_blobs(file.path());
    for reduction in [None, Some(reduction_of(&config))] {
        let decoded = copy_of(&raw[0]).decode_borrowing_ways(None, reduction);
        assert!(matches!(decoded, Ok(DecodedBlob::Block(_))));
    }
}

#[test]
fn a_block_the_index_declines_fails_as_it_did() {
    let good = random_blocks(0x0F1E_2D3C_4B5A_6978, 1).remove(0);
    // Damage inside the stream, and a block osmpbf cannot parse.
    let mut stream = zlib(&good);
    let middle = stream.len() / 2;
    stream[middle] ^= 0xFF;
    let mut damaged_stream = Vec::new();
    field_varint(&mut damaged_stream, 2, good.len() as u64);
    field_bytes(&mut damaged_stream, 3, &stream);
    let cut = &good[..good.len() - 3];
    let mut cut_block = Vec::new();
    field_varint(&mut cut_block, 2, cut.len() as u64);
    field_bytes(&mut cut_block, 3, &zlib(cut));
    for (label, blob) in [("damaged stream", damaged_stream), ("cut block", cut_block)] {
        let mut bytes = testpbf::header_blob(false);
        testpbf::write_blob_message(&mut bytes, "OSMData", &blob);
        let file = testpbf::file_from_bytes(&bytes);
        let raw = raw_data_blobs(file.path());
        let before = copy_of(&raw[0]).decode_reducing(None, None);
        let now = copy_of(&raw[0]).decode_borrowing_ways(None, None);
        match (before, now) {
            (Err(before), Err(now)) => {
                assert_eq!(before.to_string(), now.to_string(), "{label}");
                assert_eq!(
                    crate::failure::classify(&anyhow::Error::from(before)),
                    crate::failure::classify(&anyhow::Error::from(now)),
                    "{label}"
                );
            }
            _ => panic!("{label}: decoded"),
        }
    }
}
