//! Unit tests of the compressed block layout: every lookup is compared with
//! the sparse layout built from the same nodes.

use super::*;
use crate::failure::{classify, FailureClass};
use crate::storage::NodeStoreReader;

type Node = (u64, i32, i32);

const CODECS: [Codec; 2] = [Codec::For, Codec::Delta];

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }
}

fn input_file(dir: &Path) -> PathBuf {
    let path = dir.join("in.pbf");
    if !path.exists() {
        std::fs::write(&path, b"not really a pbf").unwrap();
    }
    path
}

fn build(dir: &Path, name: &str, layout: NodeCacheLayout, nodes: &[Node]) -> PathBuf {
    let input = input_file(dir);
    let cache = dir.join(name);
    let mut builder = NodeCacheBuilder::create(&cache, layout).unwrap();
    for &(id, lon, lat) in nodes {
        builder.put_packed(id, pack_fixed(lon, lat)).unwrap();
    }
    let info = builder
        .finish(InputIdentity::of_file(&input).unwrap(), None)
        .unwrap();
    assert_eq!(info.layout, layout);
    assert_eq!(info.node_count, nodes.len() as u64);
    assert_eq!(info.file_len, std::fs::metadata(&cache).unwrap().len());
    cache
}

fn open(dir: &Path, cache: &Path) -> NodeStoreReader {
    NodeStoreReader::open_persisted(cache, &input_file(dir)).unwrap()
}

/// IDs worth probing: every stored ID, its neighbours, and the extremes.
fn probes(nodes: &[Node]) -> Vec<u64> {
    let mut ids = vec![0, 1, u64::MAX, u64::MAX - 1, 1 << 34, 1 << 63];
    for &(id, _, _) in nodes {
        ids.extend([id, id.wrapping_sub(1), id.wrapping_add(1)]);
    }
    ids
}

/// Build `nodes` in every codec at each block size and compare every probe
/// with the sparse layout, bit for bit.
fn assert_matches_sparse(nodes: &[Node], block_sizes: &[u32]) {
    let dir = tempfile::tempdir().unwrap();
    let sparse = build(dir.path(), "sparse", NodeCacheLayout::Sparse, nodes);
    let sparse = open(dir.path(), &sparse);
    let probes = probes(nodes);
    for codec in CODECS {
        for &block_size in block_sizes {
            let layout = NodeCacheLayout::Compressed { codec, block_size };
            let cache = build(dir.path(), "compressed", layout, nodes);
            let reader = open(dir.path(), &cache);
            assert_eq!(reader.persisted_info().unwrap().layout, layout);
            for &id in &probes {
                let (found, expected) = (reader.get(id), sparse.get(id));
                assert_eq!(
                    found.map(|(lon, lat)| (lon.to_bits(), lat.to_bits())),
                    expected.map(|(lon, lat)| (lon.to_bits(), lat.to_bits())),
                    "{codec:?} block size {block_size} node {id}"
                );
            }
            reader.check_integrity().unwrap();
        }
    }
}

/// The hinted lookup of every persisted layout answers like the plain one
/// (see `lookup_tests`), at block sizes that put the probes in the first
/// block, the last block, a short last block and a single block.
#[test]
fn hinted_lookups_match_plain_lookups_in_every_persisted_layout() {
    let mut rng = Rng(0xC0FF_EE11_2233_4455);
    let dir = tempfile::tempdir().unwrap();
    for count in [0usize, 1, 65, 600] {
        for max_gap in [2u64, 100_000] {
            let nodes = random_nodes(&mut rng, count, max_gap, 5_000);
            let ids: Vec<u64> = nodes.iter().map(|node| node.0).collect();
            let mut layouts = vec![NodeCacheLayout::Sparse];
            for codec in CODECS {
                for block_size in [1u32, 2, 64, 300] {
                    layouts.push(NodeCacheLayout::Compressed { codec, block_size });
                }
            }
            for layout in layouts {
                let cache = build(dir.path(), "hinted", layout, &nodes);
                let reader = open(dir.path(), &cache);
                crate::storage::lookup_tests::assert_hinted_matches_plain(
                    &reader,
                    &ids,
                    &format!("{layout:?}, {count} nodes, gaps to {max_gap}"),
                );
                reader.check_integrity().unwrap();
            }
        }
    }
}

fn random_nodes(rng: &mut Rng, count: usize, max_gap: u64, coord_range: u64) -> Vec<Node> {
    let mut id = rng.below(1 << 33);
    let (mut lon, mut lat) = (0i64, 0i64);
    (0..count)
        .map(|_| {
            // Mostly consecutive IDs, as in real data, with occasional gaps.
            id += if rng.below(10) < 8 {
                1
            } else {
                1 + rng.below(max_gap)
            };
            let step = |rng: &mut Rng| rng.below(coord_range) as i64 - (coord_range / 2) as i64;
            lon = (lon + step(rng)).clamp(i32::MIN as i64, i32::MAX as i64);
            lat = (lat + step(rng)).clamp(i32::MIN as i64, i32::MAX as i64);
            (id, lon as i32, lat as i32)
        })
        .collect()
}

#[test]
fn random_nodes_match_the_sparse_layout() {
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    for (count, max_gap, coord_range) in [
        (1, 1, 1),
        (2, 3, 10),
        (63, 2, 1_000),
        (64, 2, 1_000),
        (65, 1_000, 100_000),
        (1_000, 50, 1 << 20),
        (5_000, 1 << 20, 1 << 33),
        (3_000, 1 << 40, 4_000_000_000),
    ] {
        let nodes = random_nodes(&mut rng, count, max_gap, coord_range);
        assert_matches_sparse(&nodes, &[1, 2, 7, 64, 256, 1024]);
    }
}

#[test]
fn every_id_mode_and_block_shape_is_exercised() {
    // Consecutive run, then a block of scattered IDs dense enough for a
    // bitmap, then a block with a huge gap (packed offsets), then a single
    // node in the final block.
    let mut nodes: Vec<Node> = (0..64)
        .map(|k| (1_000 + k, k as i32, -(k as i32)))
        .collect();
    nodes.extend((0..64).map(|k| (2_000 + 3 * k, 5, 5)));
    nodes.extend((0..64).map(|k| (10_000 + k * k * 1_000_003, 1 << 30, -(1 << 30))));
    nodes.push((1 << 40, 0, 0));
    assert_matches_sparse(&nodes, &[64]);

    let dir = tempfile::tempdir().unwrap();
    let layout = NodeCacheLayout::Compressed {
        codec: Codec::For,
        block_size: 64,
    };
    let bytes = std::fs::read(build(dir.path(), "c", layout, &nodes)).unwrap();
    let index = u64_at(&bytes, 192) as usize;
    let modes: Vec<u8> = (0..4)
        .map(|block| bytes[HEADER_LEN + u64_at(&bytes, index + block * 16 + 8) as usize + 10])
        .collect();
    assert_eq!(modes[0], 0);
    assert_eq!(modes[1], ID_MODE_BITMAP);
    assert!((1..=64).contains(&modes[2]), "{modes:?}");
    assert_eq!(modes[3], 0);
}

#[test]
fn extreme_ids_and_coordinates_match_the_sparse_layout() {
    let extremes = [i32::MIN, -1_800_000_000, -1, 0, 1, 900_000_000, i32::MAX];
    // IDs around 2^34, 2^63 and the top of u64, with gaps of every magnitude.
    let ids = [
        0,
        1,
        2,
        (1 << 34) - 1,
        1 << 34,
        (1 << 34) + 1,
        (1 << 57) + 5,
        (1 << 63) - 1,
        1 << 63,
        u64::MAX - 2,
        u64::MAX - 1,
        u64::MAX,
    ];
    let nodes: Vec<Node> = ids
        .iter()
        .enumerate()
        .map(|(k, &id)| {
            (
                id,
                extremes[k % extremes.len()],
                extremes[(k * 3 + 1) % extremes.len()],
            )
        })
        .collect();
    for block_size in [1, 2, 3, 5, 8, 12, 64] {
        assert_matches_sparse(&nodes, &[block_size]);
        // And every prefix, so each ID is at some point the last one.
        for end in 1..nodes.len() {
            assert_matches_sparse(&nodes[..end], &[block_size]);
        }
    }
    // Alternating extremes inside one block: the widest possible fields.
    let wide: Vec<Node> = (0..200u64)
        .map(|k| {
            let coord = if k % 2 == 0 { i32::MIN } else { i32::MAX };
            (k << 56, coord, -1 - coord)
        })
        .collect();
    assert_matches_sparse(&wide, &[9, 64, 200]);
}

#[test]
fn empty_cache_is_valid() {
    let dir = tempfile::tempdir().unwrap();
    for codec in CODECS {
        let layout = NodeCacheLayout::Compressed {
            codec,
            block_size: 64,
        };
        let cache = build(dir.path(), "empty", layout, &[]);
        let reader = open(dir.path(), &cache);
        for id in [0, 1, u64::MAX] {
            assert!(reader.get(id).is_none());
        }
    }
}

#[test]
fn building_is_deterministic_and_leaves_no_temporary_files() {
    let dir = tempfile::tempdir().unwrap();
    let nodes = random_nodes(&mut Rng(7), 10_000, 100, 1 << 16);
    for codec in CODECS {
        let layout = NodeCacheLayout::Compressed {
            codec,
            block_size: 64,
        };
        let first = std::fs::read(build(dir.path(), "a", layout, &nodes)).unwrap();
        let second = std::fs::read(build(dir.path(), "a", layout, &nodes)).unwrap();
        assert_eq!(first, second);
        assert!(first.len() < HEADER_LEN + nodes.len() * 16 / 2);
        // An abandoned build publishes nothing.
        drop(NodeCacheBuilder::create(&dir.path().join("b"), layout).unwrap());
        let mut names: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        names.sort();
        assert_eq!(names, ["a", "in.pbf"], "{codec:?}");
    }
}

#[test]
fn unsorted_duplicate_and_bad_block_sizes_are_input_failures() {
    let dir = tempfile::tempdir().unwrap();
    let layout = |block_size| NodeCacheLayout::Compressed {
        codec: Codec::For,
        block_size,
    };
    let cache = dir.path().join("c");
    let mut builder = NodeCacheBuilder::create(&cache, layout(64)).unwrap();
    builder.put_packed(5, 0).unwrap();
    let error = builder.put_packed(4, 0).unwrap_err();
    assert_eq!(classify(&error), FailureClass::Input);
    assert!(format!("{error:#}").contains("out of order"));
    let error = builder.put_packed(5, 0).unwrap_err();
    assert_eq!(classify(&error), FailureClass::Input);
    assert!(format!("{error:#}").contains("more than once"));
    for block_size in [0, MAX_BLOCK_SIZE + 1] {
        let error = match NodeCacheBuilder::create(&cache, layout(block_size)) {
            Ok(_) => panic!("block size {block_size} accepted"),
            Err(error) => error,
        };
        assert_eq!(classify(&error), FailureClass::Input);
    }
}

fn rejected(dir: &Path, bytes: &[u8]) -> String {
    let bad = dir.join("bad");
    std::fs::write(&bad, bytes).unwrap();
    let error = match NodeStoreReader::open_persisted(&bad, &input_file(dir)) {
        Ok(_) => panic!("cache unexpectedly accepted"),
        Err(error) => error,
    };
    assert_eq!(classify(&error), FailureClass::Environment, "{error:#}");
    assert_eq!(failure::code(&error), Some(failure::NODE_CACHE_UNUSABLE));
    format!("{error:#}")
}

/// Recompute both header checksums after a deliberate header edit.
fn reseal(bytes: &mut [u8]) {
    let base: [u8; 32] = Sha256::digest(&bytes[..128]).into();
    bytes[128..160].copy_from_slice(&base);
    let extension: [u8; 32] = Sha256::digest(&bytes[..EXT_CHECKED_LEN]).into();
    bytes[EXT_CHECKED_LEN..EXT_CHECKED_LEN + 32].copy_from_slice(&extension);
}

#[test]
fn truncated_and_inconsistent_files_are_rejected_at_open() {
    let dir = tempfile::tempdir().unwrap();
    let nodes = random_nodes(&mut Rng(11), 100_000, 30, 1 << 14);
    for codec in CODECS {
        let layout = NodeCacheLayout::Compressed {
            codec,
            block_size: 64,
        };
        let good = std::fs::read(build(dir.path(), "good", layout, &nodes)).unwrap();
        let dir = dir.path();
        for cut in [1, 8, 4096, good.len() / 2, good.len() - HEADER_LEN - 1] {
            assert!(rejected(dir, &good[..good.len() - cut]).contains("truncated"));
        }
        let mut longer = good.clone();
        longer.push(0);
        assert!(rejected(dir, &longer).contains("trailing bytes"));

        // The extension is covered by its own checksum.
        let mut flipped = good.clone();
        flipped[164] ^= 1;
        assert!(rejected(dir, &flipped).contains("header checksum"));

        // Resealed headers that lie about the geometry.
        let edits: [(usize, u64, &str); 9] = [
            (160, 9, "unsupported node cache block codec 9"),
            (164, 0, "unsupported node cache geometry"),
            (164, 32, "inconsistent header"),
            (168, 3, "inconsistent header"),
            (184, 16, "inconsistent header"),
            (192, 4096, "inconsistent header"),
            (208, 8192, "inconsistent header"),
            (224, 128, "inconsistent header"),
            (228, 8, "unsupported node cache geometry"),
        ];
        for (offset, value, expected) in edits {
            let mut bytes = good.clone();
            let width = if matches!(offset, 160 | 164 | 224 | 228) {
                4
            } else {
                8
            };
            bytes[offset..offset + width].copy_from_slice(&value.to_le_bytes()[..width]);
            reseal(&mut bytes);
            let message = rejected(dir, &bytes);
            assert!(message.contains(expected), "{offset}: {message}");
        }
        // Node count, minimum and maximum ID are checked against the payload.
        for (offset, delta) in [(24usize, 1u64), (32, 1), (176, 1)] {
            let mut bytes = good.clone();
            let value = u64_at(&bytes, offset).wrapping_add(delta);
            bytes[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
            reseal(&mut bytes);
            let message = rejected(dir, &bytes);
            assert!(
                message.contains("corrupt payload") || message.contains("inconsistent header"),
                "{offset}: {message}"
            );
        }
        // Damaged section boundaries.
        let index = u64_at(&good, 192) as usize;
        let top = u64_at(&good, 208) as usize;
        for position in [index, index + 8, top - 16, top - 8, top] {
            let mut bytes = good.clone();
            bytes[position] ^= 0x40;
            let message = rejected(dir, &bytes);
            assert!(message.contains("corrupt payload"), "{position}: {message}");
        }
        // A sparse header relabelled as compressed, and the reverse.
        let sparse = std::fs::read(build(dir, "sparse", NodeCacheLayout::Sparse, &nodes)).unwrap();
        for (source, kind) in [(&sparse, 3u32), (&good, 1)] {
            let mut bytes = source.clone();
            bytes[12..16].copy_from_slice(&kind.to_le_bytes());
            let base: [u8; 32] = Sha256::digest(&bytes[..128]).into();
            bytes[128..160].copy_from_slice(&base);
            assert!(rejected(dir, &bytes).contains("unsupported node cache geometry"));
        }
    }
}

#[test]
fn a_damaged_block_index_is_reported_by_lookups_not_by_a_panic() {
    let dir = tempfile::tempdir().unwrap();
    let nodes = random_nodes(&mut Rng(3), 50_000, 30, 1 << 14);
    for codec in CODECS {
        let layout = NodeCacheLayout::Compressed {
            codec,
            block_size: 64,
        };
        let good = std::fs::read(build(dir.path(), "good", layout, &nodes)).unwrap();
        let index = u64_at(&good, 192) as usize;
        // Block 300's offset points past the data section; open is O(1) and
        // cannot see it.
        let mut bytes = good.clone();
        bytes[index + 300 * 16 + 8..index + 300 * 16 + 16].copy_from_slice(&u64::MAX.to_le_bytes());
        let bad = dir.path().join("bad");
        std::fs::write(&bad, &bytes).unwrap();
        let reader = open(dir.path(), &bad);
        assert!(reader.get(nodes[0].0).is_some());
        reader.check_integrity().unwrap();
        assert!(reader.get(nodes[300 * 64 + 5].0).is_none());
        let error = reader.check_integrity().unwrap_err();
        assert_eq!(failure::code(&error), Some(failure::NODE_CACHE_UNUSABLE));
        assert_eq!(classify(&error), FailureClass::Environment);

        // A block header claiming wider fields than its length allows.
        let mut bytes = good.clone();
        let block = HEADER_LEN + u64_at(&good, index + 100 * 16 + 8) as usize;
        match codec {
            Codec::For => bytes[block + 8] = 31,
            Codec::Delta => bytes[block + 8..block + 11].copy_from_slice(&[0xFF, 0xFF, 0xFF]),
        }
        std::fs::write(&bad, &bytes).unwrap();
        let reader = open(dir.path(), &bad);
        for &(id, _, _) in &nodes[100 * 64..101 * 64] {
            // Never a panic; the last node of the block needs the whole block.
            let _ = reader.get(id);
        }
        assert!(reader.check_integrity().is_err(), "{codec:?}");
    }
}

#[test]
fn random_payload_damage_never_panics() {
    let dir = tempfile::tempdir().unwrap();
    let nodes = random_nodes(&mut Rng(5), 1_500, 2_000, 1 << 20);
    let input = input_file(dir.path());
    let bad = dir.path().join("bad");
    let mut rng = Rng(99);
    for codec in CODECS {
        let layout = NodeCacheLayout::Compressed {
            codec,
            block_size: 64,
        };
        let good = std::fs::read(build(dir.path(), "good", layout, &nodes)).unwrap();
        let (mut opened, mut flagged) = (0, 0);
        for round in 0..120 {
            let mut bytes = good.clone();
            for _ in 0..1 + round % 4 {
                let position = HEADER_LEN + rng.below((good.len() - HEADER_LEN) as u64) as usize;
                bytes[position] = rng.next() as u8;
            }
            std::fs::write(&bad, &bytes).unwrap();
            let Ok(reader) = NodeStoreReader::open_persisted(&bad, &input) else {
                continue;
            };
            opened += 1;
            for id in probes(&nodes) {
                let _ = reader.get(id);
            }
            flagged += reader.check_integrity().is_err() as u32;
        }
        assert!(opened > 40, "{codec:?}: {opened}");
        assert!(flagged > 0, "{codec:?}");
    }
}

#[test]
fn bit_fields_round_trip_at_every_width_and_alignment() {
    let mut rng = Rng(1);
    for width in 0..=64u32 {
        for lead in 0..8u32 {
            let values: Vec<u64> = (0..20).map(|_| rng.next() & mask(width)).collect();
            let mut out = Vec::new();
            let mut bits = BitWriter::new(&mut out);
            bits.put(0, lead);
            for &value in &values {
                bits.put(value, width);
            }
            bits.finish();
            assert_eq!(out.len(), (lead as usize + 20 * width as usize).div_ceil(8));
            out.extend_from_slice(&[0; DATA_SLACK as usize]);
            for (k, &value) in values.iter().enumerate() {
                let bit = lead as usize + k * width as usize;
                assert_eq!(read_bits_wide(&out, bit, width).unwrap(), value);
            }
        }
    }
    for value in [0, 1, -1, i64::MAX, i64::MIN, 1 << 32, -(1 << 32)] {
        assert_eq!(unzigzag(zigzag(value)), value);
    }
}

#[test]
fn full_verification_accepts_good_files_and_names_the_damaged_block() {
    use crate::storage::persisted::sha256_file;
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let full = |bytes: &[u8]| {
        let path = dir.join("probe");
        std::fs::write(&path, bytes).unwrap();
        // Every case below passes the O(1) open.
        open(dir, &path)
            .verify_persisted_full()
            .unwrap()
            .map_err(|error| format!("{error:#}"))
    };
    for (count, max_gap) in [
        (1usize, 1u64),
        (64, 1),
        (65, 50),
        (50_000, 30),
        (50_000, 5_000),
    ] {
        let nodes = random_nodes(&mut Rng(17), count, max_gap, 1 << 14);
        for codec in CODECS {
            for block_size in [1, 5, 64, 1024] {
                let layout = NodeCacheLayout::Compressed { codec, block_size };
                let cache = build(dir, "good", layout, &nodes);
                let digest = open(dir, &cache).verify_persisted_full().unwrap().unwrap();
                assert_eq!(
                    digest,
                    sha256_file(&cache).unwrap(),
                    "{codec:?} {block_size}"
                );
            }
        }
    }

    let nodes = random_nodes(&mut Rng(3), 50_000, 30, 1 << 14);
    for codec in CODECS {
        let layout = NodeCacheLayout::Compressed {
            codec,
            block_size: 64,
        };
        let good = std::fs::read(build(dir, "good", layout, &nodes)).unwrap();
        let index = u64_at(&good, 192) as usize;
        let top = u64_at(&good, 208) as usize;
        let block_at = |block: usize| HEADER_LEN + u64_at(&good, index + block * 16 + 8) as usize;
        let expect = |bytes: &[u8], expected: &str| {
            let message = full(bytes).unwrap_err();
            assert!(
                message.contains("failed full verification") && message.contains(expected),
                "{codec:?}: expected {expected:?} in {message:?}"
            );
        };

        // The offset of block 300 is also the end of block 299.
        let mut bytes = good.clone();
        bytes[index + 300 * 16 + 8..index + 300 * 16 + 16].copy_from_slice(&u64::MAX.to_le_bytes());
        expect(&bytes, "block 299: its offsets");
        // ... and one byte off is a block of the wrong length.
        let mut bytes = good.clone();
        bytes[index + 300 * 16 + 8] ^= 1;
        expect(&bytes, "block 299: it does not decode");

        // A first ID moved past the previous block's last ID.
        let mut bytes = good.clone();
        let lowered = nodes[399 * 64 + 63].0;
        bytes[index + 400 * 16..index + 400 * 16 + 8].copy_from_slice(&lowered.to_le_bytes());
        expect(&bytes, "block 399: its last node ID is not below");

        // A TOP entry that no longer matches its block.
        let mut bytes = good.clone();
        bytes[top + 2 * 8] ^= 1;
        expect(&bytes, "top index entry 2:");

        // A width in a block header.
        let mut bytes = good.clone();
        bytes[block_at(100) + 8] ^= 1;
        expect(&bytes, "block 100: it does not decode");

        // A damaged ID inside a block: out of order, or no longer the maximum.
        let mut bytes = good.clone();
        let last_block = nodes.len() / 64;
        let last_byte = block_at(last_block + 1) - 1;
        // Not the final padding byte's business: flip in the middle instead.
        let middle = (block_at(last_block) + last_byte) / 2;
        bytes[middle] ^= 0xFF;
        let outcome = full(&bytes);
        assert!(
            outcome.is_err() || outcome != full(&good),
            "{codec:?}: damage is at least visible in the digest"
        );

        // Bytes after the data that the writer leaves zero.
        let mut bytes = good.clone();
        bytes[index - 1] = 1;
        expect(&bytes, "padding");

        // Structurally valid damage: a coordinate. Only the digest tells.
        let mut bytes = good.clone();
        bytes[block_at(7)] ^= 1;
        assert_ne!(full(&bytes).unwrap(), full(&good).unwrap(), "{codec:?}");
    }
}
