//! Reading the source PBF with the `osmpbf` crate.

use anyhow::{bail, Context, Result};
use osmpbf::{BlobDecode, BlobReader, BlobType, ByteOffset, PrimitiveBlock};
use rayon::prelude::*;
use std::cell::RefCell;
use std::fs::File;
use std::io::BufReader;
use std::ops::Range;
use std::path::{Path, PathBuf};

pub struct PbfIndex {
    pub path: PathBuf,
    /// Offsets of the data blobs, in file order.
    pub blobs: Vec<u64>,
    /// First blob that holds ways or relations; first that holds relations.
    pub first_way: usize,
    pub first_rel: usize,
    pub repl_seq: i64,
    pub repl_ts: i64,
}

thread_local! {
    static READER: RefCell<Option<(PathBuf, BlobReader<BufReader<File>>)>> = const { RefCell::new(None) };
}

pub fn read_block(path: &Path, off: u64) -> Result<PrimitiveBlock> {
    READER.with(|cell| {
        let mut slot = cell.borrow_mut();
        if slot.as_ref().is_none_or(|(p, _)| p != path) {
            let r = BlobReader::seekable_from_path(path)
                .with_context(|| format!("open {}", path.display()))?;
            *slot = Some((path.to_path_buf(), r));
        }
        let Some((_, r)) = slot.as_mut() else {
            bail!("reader slot empty");
        };
        let blob = r.blob_from_offset(ByteOffset(off)).context("read blob")?;
        match blob.decode().context("decode blob")? {
            BlobDecode::OsmData(b) => Ok(b),
            _ => bail!("blob at {off} is not a data blob"),
        }
    })
}

fn kinds(b: &PrimitiveBlock) -> (bool, bool, bool) {
    let (mut n, mut w, mut r) = (false, false, false);
    for g in b.groups() {
        n |= g.dense_nodes().next().is_some() || g.nodes().next().is_some();
        w |= g.ways().next().is_some();
        r |= g.relations().next().is_some();
    }
    (n, w, r)
}

impl PbfIndex {
    /// Walk the blob headers and find where ways and relations start. The
    /// input must be sorted by type, then ID.
    pub fn open(path: &Path) -> Result<PbfIndex> {
        let mut r = BlobReader::seekable_from_path(path)
            .with_context(|| format!("open {}", path.display()))?;
        let mut blobs = Vec::new();
        let mut header_off = None;
        while let Some(h) = r.next_header_skip_blob() {
            let (h, off) = h.context("read blob header")?;
            let off = off.context("blob offset unavailable")?;
            match h.blob_type() {
                BlobType::OsmData => blobs.push(off.0),
                BlobType::OsmHeader => header_off = Some(off),
                BlobType::Unknown(_) => {}
            }
        }
        let (mut repl_seq, mut repl_ts) = (0, 0);
        if let Some(off) = header_off {
            if let BlobDecode::OsmHeader(h) = r.blob_from_offset(off)?.decode()? {
                repl_seq = h.osmosis_replication_sequence_number().unwrap_or(0);
                repl_ts = h.osmosis_replication_timestamp().unwrap_or(0);
            }
        }
        let mut idx = PbfIndex {
            path: path.to_path_buf(),
            blobs,
            first_way: 0,
            first_rel: 0,
            repl_seq,
            repl_ts,
        };
        // Highest element type present in a blob is monotone in a sorted file.
        let top = |i: usize| -> Result<u8> {
            let (_, w, r) = kinds(&read_block(&idx.path, idx.blobs[i])?);
            Ok(if r {
                2
            } else if w {
                1
            } else {
                0
            })
        };
        let search = |level: u8| -> Result<usize> {
            let (mut lo, mut hi) = (0usize, idx.blobs.len());
            while lo < hi {
                let mid = (lo + hi) / 2;
                if top(mid)? < level {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            Ok(lo)
        };
        idx.first_way = search(1)?;
        idx.first_rel = search(2)?;
        Ok(idx)
    }

    /// Blobs that can hold nodes, ways, relations. Neighbouring ranges
    /// overlap by one blob in case a blob mixes two types.
    pub fn node_range(&self) -> Range<usize> {
        0..(self.first_way + 1).min(self.blobs.len())
    }
    pub fn way_range(&self) -> Range<usize> {
        self.first_way..(self.first_rel + 1).min(self.blobs.len())
    }
    pub fn rel_range(&self) -> Range<usize> {
        self.first_rel..self.blobs.len()
    }

    /// Run `work` on every block of `range` in parallel and hand the results
    /// to `consume` in file order.
    pub fn ordered<T: Send>(
        &self,
        range: Range<usize>,
        work: impl Fn(&PrimitiveBlock) -> Result<T> + Sync,
        mut consume: impl FnMut(T) -> Result<()>,
    ) -> Result<()> {
        // A block is a millisecond or two of work. Enough of them under way
        // that no thread runs dry, and enough results allowed to wait that
        // one slow block does not stop the rest.
        let threads = rayon::current_num_threads() as u64;
        let window = crate::util::Window {
            active: threads * 4,
            waiting: threads * 16,
        };
        crate::util::in_order(
            &self.blobs[range],
            window,
            |_| 1,
            |&off| work(&read_block(&self.path, off)?),
            |r| consume(r?),
        )
    }

    /// Run `work` on every block of `range` in parallel, order not kept.
    pub fn unordered<T: Send>(
        &self,
        range: Range<usize>,
        work: impl Fn(&PrimitiveBlock) -> Result<T> + Sync,
    ) -> Result<Vec<T>> {
        self.blobs[range]
            .par_iter()
            .map(|&off| work(&read_block(&self.path, off)?))
            .collect()
    }
}
