//! The node refs of the ways that selected relations refer to, kept from
//! node indexing until the relations are assembled.
//!
//! On a large input this is millions of ways. As a map from way ID to a
//! `Vec` of node IDs each way costs an allocation, its bookkeeping and eight
//! bytes per ref, which made the store the largest thing in memory during a
//! conversion with relation tables. The refs of a way are mostly close to
//! each other, so they are kept here as the differences between consecutive
//! refs in a variable-length encoding, one or two bytes for most, in a few
//! large buffers; the map holds only where each way starts.

use std::fmt;

use crate::multipolygon::IdMap;

/// Largest size a buffer is allocated at. A buffer never grows, so nothing
/// stored is ever copied to make room. A new buffer is as large as all the
/// buffers before it together, between the two bounds here, so that a small
/// store stays small and a large one wastes at most one buffer; a way that
/// needs more than that gets a buffer of its own.
const CHUNK_BYTES: usize = 1 << 20;
const FIRST_CHUNK_BYTES: usize = 4 << 10;

/// Bytes the index holds per way it has room for: ID, place and the table's
/// control byte, with the room a hash table leaves free.
const INDEX_BYTES_PER_SLOT: u64 = 20;

/// Where a way's refs start: buffer, byte offset in it.
type Place = (u32, u32);

/// Way ID to node refs, for the member ways of relations.
#[derive(Default)]
pub struct WayStore {
    index: IdMap<Place>,
    /// Encoded ways. Per way: the number of refs, then each ref as the
    /// zigzag difference from the one before (the first from zero), all as
    /// LEB128 varints.
    chunks: Vec<Vec<u8>>,
}

impl WayStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Number of ways.
    pub fn len(&self) -> usize {
        self.index.len()
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub fn is_empty(&self) -> bool {
        self.index.is_empty()
    }

    /// Memory the store holds: its buffers as allocated, and its index.
    pub fn heap_bytes(&self) -> u64 {
        let buffers: u64 = self
            .chunks
            .iter()
            .map(|chunk| chunk.capacity() as u64)
            .sum();
        buffers.saturating_add((self.index.capacity() as u64).saturating_mul(INDEX_BYTES_PER_SLOT))
    }

    /// Upper bound of what [`Self::heap_bytes`] grows to for `ways` ways
    /// with `refs_bytes` of encoded refs ([`Self::encoded_len`]) in all: a
    /// hash table that has just grown has room for twice what it holds, and
    /// the last buffer may be all but empty.
    pub fn bytes_bound(ways: u64, refs_bytes: u64) -> u64 {
        refs_bytes
            .saturating_add(CHUNK_BYTES as u64)
            .saturating_add(ways.saturating_mul(2 * INDEX_BYTES_PER_SLOT))
    }

    /// Bytes `refs` take in a buffer.
    pub fn encoded_len(refs: &[i64]) -> u64 {
        let mut bytes = varint_len(refs.len() as u64);
        let mut previous = 0i64;
        for &node in refs {
            bytes += varint_len(zigzag(node.wrapping_sub(previous)));
            previous = node;
        }
        bytes
    }

    /// Store `refs` for way `id`, replacing what was stored for it.
    pub fn insert(&mut self, id: i64, refs: &[i64]) {
        // The longest encoding: ten bytes for the count and for each ref.
        let longest = (refs.len() + 1) * 10;
        let open = self
            .chunks
            .last()
            .is_some_and(|chunk| chunk.len() + longest <= chunk.capacity());
        if !open {
            let held: usize = self.chunks.iter().map(Vec::capacity).sum();
            let capacity = held.clamp(FIRST_CHUNK_BYTES, CHUNK_BYTES);
            self.chunks.push(Vec::with_capacity(longest.max(capacity)));
        }
        let chunk_number = self.chunks.len() - 1;
        let chunk = &mut self.chunks[chunk_number];
        let place = (chunk_number as u32, chunk.len() as u32);
        put_varint(chunk, refs.len() as u64);
        let mut previous = 0i64;
        for &node in refs {
            put_varint(chunk, zigzag(node.wrapping_sub(previous)));
            previous = node;
        }
        self.index.insert(id, place);
    }

    /// Append the refs of way `id` to `out`. False, with `out` untouched,
    /// when the way is not in the store.
    pub fn read_into(&self, id: i64, out: &mut Vec<i64>) -> bool {
        let Some(&(chunk, offset)) = self.index.get(&id) else {
            return false;
        };
        let mut bytes = &self.chunks[chunk as usize][offset as usize..];
        let count = take_varint(&mut bytes);
        out.reserve(count as usize);
        let mut node = 0i64;
        for _ in 0..count {
            let zigzag = take_varint(&mut bytes);
            let delta = (zigzag >> 1) as i64 ^ -((zigzag & 1) as i64);
            node = node.wrapping_add(delta);
            out.push(node);
        }
        true
    }

    /// The refs of way `id`.
    pub fn get(&self, id: i64) -> Option<Vec<i64>> {
        let mut refs = Vec::new();
        self.read_into(id, &mut refs).then_some(refs)
    }

    /// Add every way of `other`, replacing ways this store already has. The
    /// encoded refs move over as they are: a buffer of `other` that fits in
    /// what is left of this store's last buffer is copied into it, so that
    /// merging many small stores does not leave many nearly empty buffers;
    /// any other buffer is taken over whole.
    pub fn merge(&mut self, other: WayStore) {
        if self.chunks.is_empty() {
            *self = other;
            return;
        }
        // Where each of `other`'s buffers went: buffer here, offset added.
        let mut moved: Vec<Place> = Vec::with_capacity(other.chunks.len());
        for chunk in other.chunks {
            let last = self.chunks.len() - 1;
            let open = &mut self.chunks[last];
            if open.len() + chunk.len() <= open.capacity() {
                moved.push((last as u32, open.len() as u32));
                open.extend_from_slice(&chunk);
            } else {
                moved.push((last as u32 + 1, 0));
                self.chunks.push(chunk);
            }
        }
        self.index.reserve(other.index.len());
        for (id, (chunk, offset)) in other.index {
            let (chunk, shift) = moved[chunk as usize];
            self.index.insert(id, (chunk, offset + shift));
        }
    }

    /// The IDs of the stored ways, in no particular order.
    pub fn ids(&self) -> impl Iterator<Item = i64> + '_ {
        self.index.keys().copied()
    }
}

impl Extend<(i64, Vec<i64>)> for WayStore {
    fn extend<T: IntoIterator<Item = (i64, Vec<i64>)>>(&mut self, ways: T) {
        for (id, refs) in ways {
            self.insert(id, &refs);
        }
    }
}

impl FromIterator<(i64, Vec<i64>)> for WayStore {
    fn from_iter<T: IntoIterator<Item = (i64, Vec<i64>)>>(ways: T) -> Self {
        let mut store = Self::new();
        store.extend(ways);
        store
    }
}

/// Stores are equal when they hold the same ways with the same refs,
/// however they were filled.
impl PartialEq for WayStore {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len() && self.ids().all(|id| self.get(id) == other.get(id))
    }
}

impl fmt::Debug for WayStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut ids: Vec<i64> = self.ids().collect();
        ids.sort_unstable();
        f.debug_map()
            .entries(ids.into_iter().map(|id| (id, self.get(id))))
            .finish()
    }
}

fn zigzag(delta: i64) -> u64 {
    ((delta << 1) ^ (delta >> 63)) as u64
}

fn varint_len(value: u64) -> u64 {
    u64::from((64 - (value | 1).leading_zeros()).div_ceil(7))
}

fn put_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push(value as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

/// Read a varint written by [`put_varint`] off the front of `bytes`. The
/// store only reads what it wrote; bytes that end early read as zero bits.
fn take_varint(bytes: &mut &[u8]) -> u64 {
    let mut value = 0u64;
    let mut shift = 0;
    while let Some((&byte, rest)) = bytes.split_first() {
        *bytes = rest;
        value |= u64::from(byte & 0x7f) << shift;
        if byte < 0x80 || shift >= 63 {
            break;
        }
        shift += 7;
    }
    value
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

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

    /// Ways as they occur (runs of nearby IDs, closed rings, long ways) and
    /// as they should not (empty, extreme and negative IDs, huge jumps).
    fn ways(rng: &mut Rng, count: usize) -> Vec<(i64, Vec<i64>)> {
        let extremes = [0, 1, -1, i64::MAX, i64::MIN, i64::MAX - 1, i64::MIN + 1];
        (0..count)
            .map(|k| {
                let id = match k % 50 {
                    0 => extremes[(k / 50) % extremes.len()],
                    1 => -(rng.below(1 << 40) as i64),
                    _ => rng.below(1 << 34) as i64,
                };
                let len = match rng.below(20) {
                    0 => 0,
                    1 => 1,
                    2 => 2_000 + rng.below(30_000) as usize,
                    _ => 2 + rng.below(60) as usize,
                };
                let mut node = rng.below(1 << 36) as i64;
                let mut refs: Vec<i64> = (0..len)
                    .map(|_| {
                        node = match rng.below(40) {
                            0 => extremes[rng.below(extremes.len() as u64) as usize],
                            1 => rng.next() as i64,
                            2 => node.wrapping_sub(rng.below(1 << 30) as i64),
                            _ => node.wrapping_add(rng.below(4) as i64),
                        };
                        node
                    })
                    .collect();
                if len > 3 && rng.below(2) == 0 {
                    refs.push(refs[0]);
                }
                (id, refs)
            })
            .collect()
    }

    #[test]
    fn every_way_reads_back_as_it_was_stored() {
        let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
        for count in [0usize, 1, 7, 300, 3_000] {
            let ways = ways(&mut rng, count);
            // A map keeps the last refs given for an ID; so must the store.
            let expected: HashMap<i64, Vec<i64>> = ways.iter().cloned().collect();
            let store: WayStore = ways.iter().cloned().collect();
            assert_eq!(store.len(), expected.len());
            assert_eq!(store.is_empty(), expected.is_empty());
            for (id, refs) in &expected {
                assert_eq!(store.get(*id).as_ref(), Some(refs), "way {id}");
                // Appends, and leaves what was there.
                let mut out = vec![42];
                assert!(store.read_into(*id, &mut out));
                assert_eq!(out[0], 42);
                assert_eq!(&out[1..], refs.as_slice(), "way {id}");
            }
            let mut ids: Vec<i64> = store.ids().collect();
            ids.sort_unstable();
            let mut expected_ids: Vec<i64> = expected.keys().copied().collect();
            expected_ids.sort_unstable();
            assert_eq!(ids, expected_ids);

            for absent in [5i64 << 50, -(7 << 50), i64::MAX - 12_345] {
                assert!(!expected.contains_key(&absent));
                let mut out = vec![1, 2];
                assert!(!store.read_into(absent, &mut out));
                assert_eq!(out, [1, 2]);
                assert_eq!(store.get(absent), None);
            }
        }
    }

    #[test]
    fn encoded_len_is_what_insert_writes() {
        let mut rng = Rng(3);
        for (id, refs) in ways(&mut rng, 600) {
            let mut store = WayStore::new();
            store.insert(id, &refs);
            let written: u64 = store.chunks.iter().map(|chunk| chunk.len() as u64).sum();
            assert_eq!(WayStore::encoded_len(&refs), written, "way {id}");
        }
        // A small store is small: one way does not cost a megabyte.
        let mut store = WayStore::new();
        store.insert(1, &[10, 11, 12]);
        assert!(store.heap_bytes() < 8 << 10, "{}", store.heap_bytes());
        assert_eq!(WayStore::new().heap_bytes(), 0);
    }

    #[test]
    fn stores_merge_like_maps_and_compare_by_content() {
        let mut rng = Rng(0xC0FF_EE11_2233_4455);
        let ways = ways(&mut rng, 4_000);
        let whole: WayStore = ways.iter().cloned().collect();
        let expected: HashMap<i64, Vec<i64>> = ways.iter().cloned().collect();

        // Filled in pieces, the pieces merged in order: a later piece wins
        // for an ID that two pieces have, as a later insert does.
        for pieces in [1usize, 2, 3, 17, 4_000] {
            let mut merged = WayStore::new();
            for piece in ways.chunks(ways.len().div_ceil(pieces)) {
                merged.merge(piece.iter().cloned().collect());
            }
            assert_eq!(merged, whole, "{pieces} pieces");
            assert_eq!(merged.len(), expected.len());
            for (id, refs) in &expected {
                assert_eq!(
                    merged.get(*id).as_ref(),
                    Some(refs),
                    "{pieces} pieces, way {id}"
                );
            }
        }

        let mut other: WayStore = ways.iter().cloned().collect();
        assert_eq!(other, whole);
        other.insert(123_456_789_012, &[1, 2, 3]);
        assert_ne!(other, whole);
        let (id, refs) = ways.iter().find(|(_, refs)| refs.len() > 2).unwrap();
        let mut changed: WayStore = ways.iter().cloned().collect();
        let mut shorter = expected[id].clone();
        shorter.pop();
        changed.insert(*id, &shorter);
        assert!(!refs.is_empty());
        assert_ne!(changed, whole);
        assert_eq!(changed.len(), whole.len());
    }

    #[test]
    fn refs_take_a_fraction_of_eight_bytes_each() {
        // 20,000 ways of 40 refs that are near their neighbours, as node
        // IDs of a way are: well under two bytes a ref.
        let mut rng = Rng(11);
        let mut store = WayStore::new();
        let mut refs = Vec::new();
        for id in 0..20_000i64 {
            let mut node = 8_000_000_000 + rng.below(1 << 30) as i64;
            refs.clear();
            refs.extend((0..40).map(|_| {
                node += rng.below(3) as i64 + 1;
                node
            }));
            store.insert(id, &refs);
        }
        let bytes: usize = store.chunks.iter().map(Vec::len).sum();
        assert!(bytes < 20_000 * 40 * 2, "{bytes} bytes");
        assert!(store
            .chunks
            .iter()
            .all(|chunk| chunk.capacity() <= CHUNK_BYTES));
        // What the store reports is what it holds, and stays within the
        // bound computed from the ways alone.
        let capacity: u64 = store.chunks.iter().map(|c| c.capacity() as u64).sum();
        assert!(store.heap_bytes() >= capacity + 20_000 * 17);
        assert!(store.heap_bytes() < 3 * bytes as u64);
        assert!(store.heap_bytes() <= WayStore::bytes_bound(20_000, bytes as u64) + 20_000 * 410);
        // A way longer than a buffer gets one of its own.
        let long: Vec<i64> = (0..400_000).map(|k| k * 1_000_003).collect();
        store.insert(-5, &long);
        assert_eq!(store.get(-5), Some(long));
        assert_eq!(store.get(19_999).map(|refs| refs.len()), Some(40));
    }
}
