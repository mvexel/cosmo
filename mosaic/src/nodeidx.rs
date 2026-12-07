//! Lookup structures the conversion needs only while it runs: node ID to
//! coordinates, and the coordinates of ways that are relation members.
//!
//! The node index is two flat files, written in ID order and then mapped:
//! 16 bytes per node. That is the simplest structure that works for a sorted
//! input; a planet conversion would use a denser one (cosmo's compact cache
//! is about 6 bytes per node) without changing anything else.

use crate::util::as_bytes;
use anyhow::{Context, Result};
use memmap2::Mmap;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};

pub struct NodeIndexWriter {
    ids: BufWriter<File>,
    xy: BufWriter<File>,
    ids_path: PathBuf,
    xy_path: PathBuf,
    pub count: u64,
    last: i64,
    pub sorted: bool,
}

impl NodeIndexWriter {
    pub fn create(dir: &Path) -> Result<Self> {
        let ids_path = dir.join("node-ids.tmp");
        let xy_path = dir.join("node-xy.tmp");
        Ok(NodeIndexWriter {
            ids: BufWriter::with_capacity(1 << 20, File::create(&ids_path).context("node index")?),
            xy: BufWriter::with_capacity(1 << 20, File::create(&xy_path).context("node index")?),
            ids_path,
            xy_path,
            count: 0,
            last: i64::MIN,
            sorted: true,
        })
    }

    pub fn append(&mut self, ids: &[i64], xy: &[[i32; 2]]) -> Result<()> {
        for &id in ids {
            if id <= self.last {
                self.sorted = false;
            }
            self.last = id;
        }
        self.ids.write_all(as_bytes(ids)).context("node index write")?;
        self.xy.write_all(as_bytes(xy)).context("node index write")?;
        self.count += ids.len() as u64;
        Ok(())
    }

    pub fn finish(mut self) -> Result<NodeIndex> {
        self.ids.flush().context("node index flush")?;
        self.xy.flush().context("node index flush")?;
        drop(self.ids);
        drop(self.xy);
        let n = self.count as usize;
        let map = |p: &Path| -> Result<Option<Mmap>> {
            if n == 0 {
                return Ok(None);
            }
            let f = File::open(p).context("node index open")?;
            // SAFETY: the file is private to this process and not modified
            // after this point.
            Ok(Some(unsafe { Mmap::map(&f) }.context("node index mmap")?))
        };
        let ids = map(&self.ids_path)?;
        let xy = map(&self.xy_path)?;
        // The files stay reachable through the mappings only.
        std::fs::remove_file(&self.ids_path).ok();
        std::fs::remove_file(&self.xy_path).ok();
        Ok(NodeIndex { ids, xy, n })
    }
}

pub struct NodeIndex {
    ids: Option<Mmap>,
    xy: Option<Mmap>,
    n: usize,
}

impl NodeIndex {
    pub fn len(&self) -> usize {
        self.n
    }

    fn ids(&self) -> &[i64] {
        match &self.ids {
            // SAFETY: the mapping is page aligned and holds exactly n i64.
            Some(m) => unsafe { std::slice::from_raw_parts(m.as_ptr() as *const i64, self.n) },
            None => &[],
        }
    }

    fn xy(&self) -> &[[i32; 2]] {
        match &self.xy {
            // SAFETY: as above, n pairs of i32.
            Some(m) => unsafe {
                std::slice::from_raw_parts(m.as_ptr() as *const [i32; 2], self.n)
            },
            None => &[],
        }
    }

    /// Coordinates of a node. `hint` is the position of the previous hit;
    /// consecutive refs of a way are usually close to each other in the
    /// index, so the search gallops outward from there.
    pub fn lookup(&self, id: i64, hint: &mut usize) -> Option<(i32, i32)> {
        let ids = self.ids();
        let n = ids.len();
        if n == 0 {
            return None;
        }
        let h = (*hint).min(n - 1);
        let (mut lo, mut hi);
        if ids[h] == id {
            lo = h;
            hi = h + 1;
        } else if ids[h] < id {
            let mut step = 1usize;
            lo = h + 1;
            hi = lo;
            while hi < n && ids[hi] < id {
                lo = hi + 1;
                hi = (hi + step).min(n);
                step *= 2;
            }
            hi = (hi + 1).min(n);
        } else {
            let mut step = 1usize;
            hi = h;
            lo = hi;
            while lo > 0 && ids[lo - 1] > id {
                hi = lo - 1;
                lo = lo.saturating_sub(step);
                step *= 2;
            }
            lo = lo.saturating_sub(1);
        }
        match ids[lo..hi].binary_search(&id) {
            Ok(i) => {
                *hint = lo + i;
                let p = self.xy()[lo + i];
                Some((p[0], p[1]))
            }
            Err(_) => None,
        }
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

    pub fn vertices(&self) -> usize {
        self.lon.len()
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

    #[test]
    fn lookup_from_any_hint() {
        let dir = std::env::temp_dir().join(format!("mosaic-nodeidx-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let mut w = NodeIndexWriter::create(&dir).unwrap();
        let ids: Vec<i64> = (0..5000).map(|i| i * 3 + 7).collect();
        let xy: Vec<[i32; 2]> = ids.iter().map(|&i| [i as i32, -(i as i32)]).collect();
        w.append(&ids[..1234], &xy[..1234]).unwrap();
        w.append(&ids[1234..], &xy[1234..]).unwrap();
        assert!(w.sorted);
        let idx = w.finish().unwrap();
        for start in [0usize, 1, 17, 2500, 4999, 9999] {
            for &id in &[7i64, 10, 13, 7 + 3 * 4999, 7 + 3 * 2500, 3007] {
                let mut h = start;
                assert_eq!(idx.lookup(id, &mut h), Some((id as i32, -(id as i32))), "{start} {id}");
                assert_eq!(idx.ids()[h], id);
            }
            for &id in &[0i64, 6, 8, 9, 7 + 3 * 5000, 1 << 40] {
                let mut h = start;
                assert_eq!(idx.lookup(id, &mut h), None, "{start} {id}");
            }
        }
        std::fs::remove_dir_all(&dir).ok();
    }
}
