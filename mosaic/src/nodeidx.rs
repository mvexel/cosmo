//! Lookup structures the conversion needs only while it runs: node ID to
//! coordinates, and the coordinates of ways that are relation members.
//!
//! The node index is a file of coordinates in node ID order, 8 bytes per
//! node, written as the nodes are read and then mapped, plus the set of node
//! IDs in memory. The position of an ID in the set is the position of its
//! coordinates in the file. The set takes at most 2 bytes per node and one
//! bit per ID where IDs are dense: about 1.7 GiB for a planet. The input
//! has to be sorted by ID.
//!
//! The coordinates are not compressed. A planet conversion needs most of
//! the 88 GB file in the page cache; cosmo's compact cache shows the same
//! data fits in about 6 bytes per node.

use crate::util::as_bytes;
use anyhow::{bail, Context, Result};
use memmap2::Mmap;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};

/// IDs per chunk of a `RankSet`, as a power of two.
const CHUNK_BITS: u32 = 16;
/// A chunk with more IDs than this is a bitmap.
const LIST_MAX: usize = 4096;

/// A set of non-negative IDs, filled in ascending order, that answers the
/// rank of a member: how many members are smaller. Chunks of 2^16 IDs are
/// stored as a sorted list of the low 16 bits, or as a bitmap with a
/// running count every 512 bits when they hold more than 4096 IDs.
#[derive(Default)]
pub struct RankSet {
    /// Per chunk number: its position in `chunks` plus one, or zero.
    index: Vec<u32>,
    chunks: Vec<Chunk>,
    /// The chunk being filled.
    cur: u64,
    low: Vec<u16>,
    count: u64,
}

struct Chunk {
    /// Members of the set before this chunk.
    base: u64,
    body: Body,
}

enum Body {
    List(Box<[u16]>),
    /// 1024 words of bits; members before each group of 8 words.
    Bits(Box<[u64]>, Box<[u16]>),
}

impl RankSet {
    /// Add an ID larger than every ID added before.
    pub fn push(&mut self, id: u64) {
        let chunk = id >> CHUNK_BITS;
        if chunk != self.cur {
            self.seal();
            self.cur = chunk;
        }
        self.low.push(id as u16);
        self.count += 1;
    }

    /// Close the chunk being filled. Must be called before `rank`.
    pub fn seal(&mut self) {
        if self.low.is_empty() {
            return;
        }
        let base = self.count - self.low.len() as u64;
        let body = if self.low.len() > LIST_MAX {
            let mut words = vec![0u64; 1 << (CHUNK_BITS - 6)];
            for &l in &self.low {
                words[(l >> 6) as usize] |= 1 << (l & 63);
            }
            let mut before = Vec::with_capacity(words.len() / 8);
            let mut n = 0u32;
            for group in words.chunks(8) {
                // At most 65536 - 512 members precede the last group.
                before.push(n as u16);
                n += group.iter().map(|w| w.count_ones()).sum::<u32>();
            }
            Body::Bits(words.into_boxed_slice(), before.into_boxed_slice())
        } else {
            Body::List(self.low.as_slice().into())
        };
        let c = self.cur as usize;
        if self.index.len() <= c {
            self.index.resize(c + 1, 0);
        }
        self.chunks.push(Chunk { base, body });
        self.index[c] = self.chunks.len() as u32;
        self.low.clear();
    }

    #[inline]
    pub fn rank(&self, id: i64) -> Option<u64> {
        if id < 0 {
            return None;
        }
        let slot = *self.index.get((id as u64 >> CHUNK_BITS) as usize)?;
        let chunk = self.chunks.get((slot as usize).checked_sub(1)?)?;
        let low = id as u16;
        match &chunk.body {
            Body::List(l) => l.binary_search(&low).ok().map(|i| chunk.base + i as u64),
            Body::Bits(words, before) => {
                let w = (low >> 6) as usize;
                let bit = 1u64 << (low & 63);
                if words[w] & bit == 0 {
                    return None;
                }
                let group = w >> 3;
                let mut n = before[group] as u32 + (words[w] & (bit - 1)).count_ones();
                for word in &words[group << 3..w] {
                    n += word.count_ones();
                }
                Some(chunk.base + n as u64)
            }
        }
    }

    /// Bytes of memory the set holds.
    pub fn bytes(&self) -> u64 {
        let bodies: usize = self
            .chunks
            .iter()
            .map(|c| match &c.body {
                Body::List(l) => l.len() * 2,
                Body::Bits(w, b) => w.len() * 8 + b.len() * 2,
            })
            .sum();
        (bodies + self.chunks.len() * std::mem::size_of::<Chunk>() + self.index.len() * 4) as u64
    }
}

pub struct NodeIndexWriter {
    set: RankSet,
    xy: BufWriter<File>,
    xy_path: PathBuf,
    pub count: u64,
    last: i64,
    pub sorted: bool,
}

impl NodeIndexWriter {
    pub fn create(dir: &Path) -> Result<Self> {
        let xy_path = dir.join("node-xy.tmp");
        Ok(NodeIndexWriter {
            set: RankSet::default(),
            xy: BufWriter::with_capacity(1 << 20, File::create(&xy_path).context("node index")?),
            xy_path,
            count: 0,
            last: -1,
            sorted: true,
        })
    }

    /// Add nodes. IDs must ascend over all calls; if they do not, `sorted`
    /// turns false and the index is of no use.
    pub fn append(&mut self, ids: &[i64], xy: &[[i32; 2]]) -> Result<()> {
        for &id in ids {
            if id < 0 {
                bail!("node {id}: negative IDs are not supported");
            }
            if id <= self.last {
                self.sorted = false;
            } else if self.sorted {
                self.set.push(id as u64);
            }
            self.last = id;
            self.count += 1;
        }
        self.xy
            .write_all(as_bytes(xy))
            .context("node index write")?;
        Ok(())
    }

    pub fn finish(mut self) -> Result<NodeIndex> {
        self.set.seal();
        self.xy.flush().context("node index flush")?;
        drop(self.xy);
        let n = self.count as usize;
        let xy = if n == 0 {
            None
        } else {
            let f = File::open(&self.xy_path).context("node index open")?;
            // SAFETY: the file is private to this process and not modified
            // after this point.
            Some(unsafe { Mmap::map(&f) }.context("node index mmap")?)
        };
        // The file stays reachable through the mapping only.
        std::fs::remove_file(&self.xy_path).ok();
        Ok(NodeIndex {
            set: self.set,
            xy,
            n,
        })
    }
}

pub struct NodeIndex {
    set: RankSet,
    xy: Option<Mmap>,
    n: usize,
}

impl NodeIndex {
    fn xy(&self) -> &[[i32; 2]] {
        match &self.xy {
            // SAFETY: the mapping is page aligned and holds exactly n pairs
            // of i32.
            Some(m) => unsafe { std::slice::from_raw_parts(m.as_ptr() as *const [i32; 2], self.n) },
            None => &[],
        }
    }

    /// Coordinates of a node.
    #[inline]
    pub fn lookup(&self, id: i64) -> Option<(i32, i32)> {
        let p = self.xy().get(self.set.rank(id)? as usize)?;
        Some((p[0], p[1]))
    }

    /// Bytes of memory the ID set holds; the coordinates are a mapped file
    /// of 8 bytes per node.
    pub fn set_bytes(&self) -> u64 {
        self.set.bytes()
    }
}

/// Coordinates of the ways that some relation refers to, in way ID order.
#[derive(Default)]
pub struct WayGeoms {
    ids: Vec<i64>,
    ends: Vec<u64>,
    lon: Vec<i32>,
    lat: Vec<i32>,
}

impl WayGeoms {
    pub fn push(&mut self, id: i64, lon: &[i32], lat: &[i32]) {
        self.ids.push(id);
        self.lon.extend_from_slice(lon);
        self.lat.extend_from_slice(lat);
        self.ends.push(self.lon.len() as u64);
    }

    pub fn len(&self) -> usize {
        self.ids.len()
    }

    pub fn get(&self, id: i64) -> Option<(&[i32], &[i32])> {
        let i = self.ids.binary_search(&id).ok()?;
        let s = if i == 0 { 0 } else { self.ends[i - 1] as usize };
        let e = self.ends[i] as usize;
        Some((&self.lon[s..e], &self.lat[s..e]))
    }
}

/// Set of element IDs as a bitmap.
#[derive(Default)]
pub struct IdSet {
    bits: Vec<u64>,
}

impl IdSet {
    pub fn from_ids(ids: impl Iterator<Item = i64> + Clone) -> IdSet {
        let max = ids.clone().max().unwrap_or(-1);
        let mut bits = vec![0u64; if max < 0 { 0 } else { (max as usize >> 6) + 1 }];
        for id in ids {
            if id >= 0 {
                bits[id as usize >> 6] |= 1 << (id & 63);
            }
        }
        IdSet { bits }
    }

    #[inline]
    pub fn contains(&self, id: i64) -> bool {
        id >= 0
            && self
                .bits
                .get(id as usize >> 6)
                .is_some_and(|w| w & (1 << (id & 63)) != 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn index_of(dir: &Path, ids: &[i64]) -> NodeIndex {
        std::fs::create_dir_all(dir).unwrap();
        let mut w = NodeIndexWriter::create(dir).unwrap();
        let xy: Vec<[i32; 2]> = ids.iter().map(|&i| [i as i32, -(i as i32)]).collect();
        let cut = ids.len() / 3;
        w.append(&ids[..cut], &xy[..cut]).unwrap();
        w.append(&ids[cut..], &xy[cut..]).unwrap();
        assert!(w.sorted);
        w.finish().unwrap()
    }

    /// Every ID of the input is found with its own coordinates and no other
    /// ID is found, in sparse chunks, dense chunks and across empty ones.
    #[test]
    fn lookup_sparse_and_dense() {
        let dir = std::env::temp_dir().join(format!("mosaic-nodeidx-{}", std::process::id()));
        let mut ids: Vec<i64> = Vec::new();
        // A full chunk and a dense partial one (bitmaps).
        ids.extend(0..70_000);
        // Every third ID: 21845 per chunk, bitmaps with gaps.
        ids.extend((200_000..500_000).step_by(3));
        // A sparse stretch (lists), with a chunk of exactly LIST_MAX IDs.
        ids.extend((1_000_000..1_040_000).step_by(37));
        ids.extend((1 << 20..(1 << 20) + 2 * LIST_MAX as i64).step_by(2));
        // Far away, after many empty chunks, and the last ID of a chunk.
        ids.extend([1 << 33, (1 << 33) + 1, (1 << 34) - 1, 1 << 34]);
        let idx = index_of(&dir, &ids);
        for &id in &ids {
            assert_eq!(idx.lookup(id), Some((id as i32, -(id as i32))), "{id}");
        }
        let have: std::collections::HashSet<i64> = ids.iter().copied().collect();
        let mut absent = 0;
        for id in (-5..600_000)
            .chain(999_990..1_200_100)
            .chain((1 << 20) - 3..(1 << 20) + 9000)
            .chain((1 << 33) - 3..(1 << 33) + 3)
            .chain((1 << 34) - 3..(1 << 34) + 3)
            .chain([i64::MAX, i64::MIN, 1 << 40])
        {
            if !have.contains(&id) {
                assert_eq!(idx.lookup(id), None, "{id}");
                absent += 1;
            }
        }
        assert!(absent > 400_000);
        // Two bytes per ID at most, plus four per chunk number up to the last.
        assert!(idx.set_bytes() < 2 * ids.len() as u64 + (5 << 18));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn empty_and_unsorted() {
        let dir = std::env::temp_dir().join(format!("mosaic-nodeidx-e-{}", std::process::id()));
        let idx = index_of(&dir, &[]);
        assert_eq!(idx.lookup(0), None);
        let mut w = NodeIndexWriter::create(&dir).unwrap();
        w.append(&[5, 9, 9], &[[0, 0]; 3]).unwrap();
        assert!(!w.sorted);
        let mut w = NodeIndexWriter::create(&dir).unwrap();
        assert!(w.append(&[-1], &[[0, 0]]).is_err());
        // Node 0 is a valid first ID.
        let idx = index_of(&dir, &[0, 1, 65_536]);
        assert_eq!(idx.lookup(0), Some((0, 0)));
        assert_eq!(idx.lookup(65_536), Some((65_536, -65_536)));
        std::fs::remove_dir_all(&dir).ok();
    }
}
