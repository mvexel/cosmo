//! [`NodeLookup`] against [`NodeStoreReader::get`]: the hinted lookup must
//! give the plain lookup's answer for every ID, whatever was looked up
//! before it.

use super::*;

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

/// Ref sequences that try to mislead a lookup that remembers its last
/// position, over a store holding `stored` (sorted, possibly repeating).
fn sequences(stored: &[u64]) -> Vec<(&'static str, Vec<u64>)> {
    let mut rng = Rng(0x2545_F491_4F6C_DD1D);
    let mut distinct = stored.to_vec();
    distinct.dedup();
    let pick = |rng: &mut Rng| match distinct.len() {
        0 => rng.below(1 << 34),
        len => distinct[rng.below(len as u64) as usize],
    };
    let first = distinct.first().copied().unwrap_or(5);
    let last = distinct.last().copied().unwrap_or(5);

    let ascending = distinct.clone();
    let descending: Vec<u64> = distinct.iter().rev().copied().collect();
    let repeated: Vec<u64> = distinct.iter().flat_map(|&id| [id, id, id]).collect();
    // Every stored ID with the IDs around it, most of which are absent.
    let neighbours: Vec<u64> = distinct
        .iter()
        .flat_map(|&id| [id.wrapping_sub(1), id, id.wrapping_add(1), id])
        .collect();
    let random: Vec<u64> = (0..1_500).map(|_| pick(&mut rng)).collect();
    // Far jumps: the two ends of the store alternating with its middle.
    let far: Vec<u64> = (0..300)
        .flat_map(|i| {
            let middle = pick(&mut rng);
            if i % 2 == 0 {
                [first, middle, last]
            } else {
                [last, middle, first]
            }
        })
        .collect();
    // Absent IDs between lookups that hit: outside the stored range, in its
    // gaps, and right at the previous position.
    let absent: Vec<u64> = (0..600)
        .flat_map(|i| {
            let hit = pick(&mut rng);
            let miss = match i % 6 {
                0 => 0,
                1 => u64::MAX,
                2 => first.wrapping_sub(1 + rng.below(3)),
                3 => last.wrapping_add(1 + rng.below(3)),
                4 => hit.wrapping_add(1 + rng.below(40)),
                _ => hit.wrapping_sub(1 + rng.below(40)),
            };
            [hit, miss, miss, hit]
        })
        .collect();
    // What ways look like: runs of neighbours in either direction, closed
    // by a jump back to the first node, with steps of every size up to and
    // past the window a hinted lookup searches.
    let mut ways = Vec::new();
    for _ in 0..300 {
        if distinct.is_empty() {
            break;
        }
        let start = rng.below(distinct.len() as u64) as usize;
        let step = 1 + rng.below(12) as usize;
        let len = 2 + rng.below(40) as usize;
        let backwards = rng.below(3) == 0;
        let mut way: Vec<u64> = (0..len)
            .map(|k| {
                let at = if backwards {
                    start.saturating_sub(k * step)
                } else {
                    (start + k * step).min(distinct.len() - 1)
                };
                distinct[at]
            })
            .collect();
        way.push(way[0]);
        ways.extend(way);
    }
    // Around the first and the last entries (the first and the last block
    // of a block store), from both sides.
    let mut ends = Vec::new();
    for _ in 0..10 {
        for &edge in &[first, last] {
            for offset in 0..70u64 {
                ends.push(edge.wrapping_add(offset));
                ends.push(edge.wrapping_sub(offset));
            }
        }
        ends.push(pick(&mut rng));
    }

    vec![
        ("ascending", ascending),
        ("descending", descending),
        ("repeated", repeated),
        ("neighbours", neighbours),
        ("random", random),
        ("far jumps", far),
        ("absent", absent),
        ("ways", ways),
        ("ends", ends),
    ]
}

/// Run every sequence through one hinted lookup each, and all of them in a
/// row through a single one, comparing each answer with the plain lookup.
pub(super) fn assert_hinted_matches_plain(store: &NodeStoreReader, stored: &[u64], label: &str) {
    let bits = |found: Option<(f64, f64)>| found.map(|(lon, lat)| (lon.to_bits(), lat.to_bits()));
    let sequences = sequences(stored);
    let mut carried = store.lookup();
    for (name, ids) in &sequences {
        let mut fresh = store.lookup();
        for (at, &id) in ids.iter().enumerate() {
            let expected = bits(store.get(id));
            assert_eq!(
                bits(fresh.get(id)),
                expected,
                "{label}: {name}, lookup {at}, node {id}"
            );
            assert_eq!(
                bits(carried.get(id)),
                expected,
                "{label}: {name} after the other sequences, lookup {at}, node {id}"
            );
        }
    }
}

/// Sorted nodes, mostly consecutive IDs with gaps of up to `max_gap`. With
/// `repeat_every` > 0 an ID is stored again now and then, with other
/// coordinates.
fn nodes(count: usize, max_gap: u64, repeat_every: usize) -> Vec<(u64, f64, f64)> {
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15 ^ count as u64 ^ (max_gap << 20));
    let mut id = 1_000u64;
    (0..count)
        .map(|k| {
            if repeat_every == 0 || k % repeat_every != repeat_every - 1 {
                id += if rng.below(10) < 8 {
                    1
                } else {
                    1 + rng.below(max_gap)
                };
            }
            let lat = rng.below(1_800_000_000) as f64 / 1e7 - 90.0;
            let lon = rng.below(3_600_000_000) as f64 / 1e7 - 180.0;
            (id, lat, lon)
        })
        .collect()
}

fn ids_of(nodes: &[(u64, f64, f64)]) -> Vec<u64> {
    nodes.iter().map(|node| node.0).collect()
}

const COUNTS: [usize; 9] = [0, 1, 2, 9, 63, 64, 65, 129, 6_000];

#[test]
fn hinted_lookups_match_plain_lookups_in_the_per_run_caches() {
    for count in COUNTS {
        for max_gap in [2, 5_000] {
            // Sparse and memory keep an ID that is stored twice; compact
            // keeps its last coordinates. Each has to answer as it does
            // without a hint.
            for repeat_every in [0usize, 2, 3, 7] {
                let nodes = nodes(count, max_gap, repeat_every);
                let ids = ids_of(&nodes);
                let label = format!("{count} nodes, gaps to {max_gap}, repeats {repeat_every}");
                let writers = [
                    ("sparse", NodeStoreWriter::new_sparse().unwrap()),
                    ("compact", NodeStoreWriter::new_compact().unwrap()),
                    ("memory", NodeStoreWriter::new_memory()),
                    (
                        "dense",
                        NodeStoreWriter::new_dense_temp(ids.last().map_or(1, |last| last + 1))
                            .unwrap(),
                    ),
                ];
                for (kind, mut writer) in writers {
                    for run in nodes.chunks(777) {
                        assert!(writer.put_batch(run).is_ok());
                    }
                    let store = writer.finalize().unwrap();
                    assert_hinted_matches_plain(&store, &ids, &format!("{kind}, {label}"));
                    store.check_integrity().unwrap();
                }
            }
        }
    }
}

/// A sparse cache answers for an ID stored several times with whichever of
/// its entries the binary search meets first. Long runs of one ID, at the
/// start, in the middle and at the end of the cache, with distinct
/// coordinates: any shortcut that picks another entry shows up.
#[test]
fn hinted_sparse_lookups_pick_the_same_entry_of_a_repeated_id() {
    let mut rng = Rng(77);
    for shape in 0..40 {
        let mut nodes: Vec<(u64, f64, f64)> = Vec::new();
        let mut id = 10u64;
        let runs = 3 + rng.below(60);
        for run in 0..runs {
            // Runs of 1 to 20 entries of one ID; the first and last runs of
            // some shapes are long.
            let long = (run == 0 || run + 1 == runs) && shape % 2 == 0;
            let len = if long { 30 } else { 1 + rng.below(20) };
            for k in 0..len {
                nodes.push((id, (nodes.len() % 170) as f64 * 0.5 - 40.0, k as f64));
            }
            id += 1 + rng.below(4);
        }
        let mut writer = NodeStoreWriter::new_sparse().unwrap();
        assert!(writer.put_batch(&nodes).is_ok());
        let store = writer.finalize().unwrap();
        assert_hinted_matches_plain(&store, &ids_of(&nodes), &format!("shape {shape}"));
    }
}

#[test]
fn hinted_lookups_match_plain_lookups_in_the_needed_nodes_store() {
    for count in COUNTS {
        for max_gap in [2, 5_000] {
            let nodes = nodes(count, max_gap, 0);
            let ids = ids_of(&nodes);
            let store = SubsetNodeStore::new(ids.clone());
            // Every fifth node is missing from the input: its slot stays empty.
            for (slot, &(_, lat, lon)) in nodes.iter().enumerate() {
                if slot % 5 != 3 {
                    store.put_at(slot, lat, lon);
                }
            }
            let store = store.into_reader();
            assert_hinted_matches_plain(
                &store,
                &ids,
                &format!("subset of {count}, gaps to {max_gap}"),
            );
        }
    }
}

#[test]
fn a_lookup_can_be_reused_across_many_ways() {
    // The same lookup serves every way of a block; nothing about one way's
    // refs may leak into the answers for the next.
    let nodes = nodes(3_000, 300, 0);
    for mut writer in [
        NodeStoreWriter::new_sparse().unwrap(),
        NodeStoreWriter::new_compact().unwrap(),
    ] {
        assert!(writer.put_batch(&nodes).is_ok());
        let store = writer.finalize().unwrap();
        let mut lookup = store.lookup();
        let mut rng = Rng(5);
        for _ in 0..20_000 {
            let node = nodes[rng.below(nodes.len() as u64) as usize];
            let id = node.0 + rng.below(3) - 1;
            assert_eq!(
                lookup.get(id).map(|c| (c.0.to_bits(), c.1.to_bits())),
                store.get(id).map(|c| (c.0.to_bits(), c.1.to_bits())),
                "node {id}"
            );
        }
    }
}
