//! The file: two superblocks, then extents.
//!
//! Everything after the superblocks is an extent allocated in 32-byte
//! units: element blocks, ID map pages, directory chunks and the free list.
//! Nothing is overwritten in place. A commit writes the changed extents to
//! free space, then one superblock that points at them; a reader or a
//! recovery after a crash takes the valid superblock with the highest
//! generation, so a commit is atomic. Extents released by a commit become
//! reusable only once that commit is durable.

use crate::tile::Tile;
use crate::varint::{put_i, put_u, Rd};
use anyhow::{bail, Context, Result};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{File, OpenOptions};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use xxhash_rust::xxh3::xxh3_64;

thread_local! {
    /// A page is small, and setting a compressor up costs more than
    /// deflating one page with it.
    static PAGE_ZSTD: RefCell<Option<zstd::bulk::Compressor<'static>>> = const { RefCell::new(None) };
}

fn deflate_page(raw: &[u8]) -> Option<Vec<u8>> {
    PAGE_ZSTD.with(|c| {
        let mut c = c.borrow_mut();
        if c.is_none() {
            *c = zstd::bulk::Compressor::new(3).ok();
        }
        c.as_mut()?.compress(raw).ok()
    })
}

pub const MAGIC: &[u8; 8] = b"MOSAIC03";
pub const SB_SIZE: u64 = 4096;
pub const DATA_START: u64 = 2 * SB_SIZE;
pub const UNIT: u64 = 32;

pub const NODE: usize = 0;
pub const WAY: usize = 1;
pub const REL: usize = 2;

#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct Extent {
    pub off: u64,
    pub len: u32,
}

impl Extent {
    pub fn units(self) -> u64 {
        (self.len as u64).div_ceil(UNIT)
    }
    pub fn is_null(self) -> bool {
        self.len == 0
    }
}

#[derive(Clone, Default, Debug)]
pub struct Super {
    pub generation: u64,
    pub file_end: u64,
    pub repl_seq: i64,
    pub repl_ts: i64,
    pub dir_root: Extent,
    pub idmap_root: [Extent; 3],
    pub free_root: Extent,
    /// Table of (member relation, parent relation) pairs.
    pub relrel_root: Extent,
    /// Table of references to elements that have no coordinates in the file.
    pub dangling_root: Extent,
    pub counts: [u64; 3],
    pub target_weight: u32,
}

impl Super {
    fn to_bytes(&self) -> Vec<u8> {
        let mut b = Vec::with_capacity(SB_SIZE as usize);
        b.extend_from_slice(MAGIC);
        b.extend_from_slice(&self.generation.to_le_bytes());
        b.extend_from_slice(&self.file_end.to_le_bytes());
        b.extend_from_slice(&self.repl_seq.to_le_bytes());
        b.extend_from_slice(&self.repl_ts.to_le_bytes());
        for e in [
            self.dir_root,
            self.idmap_root[0],
            self.idmap_root[1],
            self.idmap_root[2],
            self.free_root,
            self.relrel_root,
            self.dangling_root,
        ] {
            b.extend_from_slice(&e.off.to_le_bytes());
            b.extend_from_slice(&e.len.to_le_bytes());
        }
        for c in self.counts {
            b.extend_from_slice(&c.to_le_bytes());
        }
        b.extend_from_slice(&self.target_weight.to_le_bytes());
        let h = xxh3_64(&b);
        b.extend_from_slice(&h.to_le_bytes());
        b.resize(SB_SIZE as usize, 0);
        b
    }

    fn from_bytes(b: &[u8]) -> Option<Super> {
        const BODY: usize = 8 + 8 * 4 + 12 * 7 + 24 + 4;
        if b.len() < BODY + 8 || &b[..8] != MAGIC {
            return None;
        }
        let h = u64::from_le_bytes(b[BODY..BODY + 8].try_into().ok()?);
        if h != xxh3_64(&b[..BODY]) {
            return None;
        }
        let u64_at = |p: usize| u64::from_le_bytes(b[p..p + 8].try_into().unwrap_or([0; 8]));
        let u32_at = |p: usize| u32::from_le_bytes(b[p..p + 4].try_into().unwrap_or([0; 4]));
        let ext = |p: usize| Extent {
            off: u64_at(p),
            len: u32_at(p + 8),
        };
        Some(Super {
            generation: u64_at(8),
            file_end: u64_at(16),
            repl_seq: u64_at(24) as i64,
            repl_ts: u64_at(32) as i64,
            dir_root: ext(40),
            idmap_root: [ext(52), ext(64), ext(76)],
            free_root: ext(88),
            relrel_root: ext(100),
            dangling_root: ext(112),
            counts: [u64_at(124), u64_at(132), u64_at(140)],
            target_weight: u32_at(148),
        })
    }
}

// ---- allocator -------------------------------------------------------------

#[derive(Default)]
pub struct Allocator {
    free: BTreeMap<u64, u64>,
    by_len: BTreeSet<(u64, u64)>,
    pending: Vec<(u64, u64)>,
    pub end_units: u64,
}

impl Allocator {
    fn insert_free(&mut self, mut off: u64, mut len: u64) {
        if let Some((&po, &pl)) = self.free.range(..off).next_back() {
            if po + pl == off {
                self.free.remove(&po);
                self.by_len.remove(&(pl, po));
                off = po;
                len += pl;
            }
        }
        if let Some(&nl) = self.free.get(&(off + len)) {
            self.free.remove(&(off + len));
            self.by_len.remove(&(nl, off + len));
            len += nl;
        }
        self.free.insert(off, len);
        self.by_len.insert((len, off));
    }

    /// Best fit from the free list, else the end of the file.
    pub fn alloc(&mut self, units: u64) -> u64 {
        if let Some(&(len, off)) = self.by_len.range((units, 0)..).next() {
            self.by_len.remove(&(len, off));
            self.free.remove(&off);
            if len > units {
                self.free.insert(off + units, len - units);
                self.by_len.insert((len - units, off + units));
            }
            return off;
        }
        let off = self.end_units;
        self.end_units += units;
        off
    }

    pub fn release(&mut self, off: u64, units: u64) {
        if units > 0 {
            self.pending.push((off, units));
        }
    }

    fn apply_pending(&mut self) {
        for (off, len) in std::mem::take(&mut self.pending) {
            self.insert_free(off, len);
        }
    }

    pub fn free_units(&self) -> u64 {
        self.free.values().sum::<u64>() + self.pending.iter().map(|p| p.1).sum::<u64>()
    }

    pub fn free_extents(&self) -> usize {
        self.free.len()
    }

    /// Free extents as (offset, length) in units, in file order.
    pub fn free_list(&self) -> Vec<(u64, u64)> {
        self.free.iter().map(|(&o, &l)| (o, l)).collect()
    }

    fn serialize(&self) -> Vec<u8> {
        let mut all: Vec<(u64, u64)> = self.free.iter().map(|(&o, &l)| (o, l)).collect();
        all.extend_from_slice(&self.pending);
        all.sort_unstable();
        let mut b = Vec::new();
        put_u(&mut b, all.len() as u64);
        let mut p = 0u64;
        for (o, l) in all {
            put_u(&mut b, o - p);
            put_u(&mut b, l);
            p = o;
        }
        b
    }

    fn load(&mut self, b: &[u8]) -> Result<()> {
        let mut rd = Rd::new(b);
        let n = rd.get_u();
        let mut p = 0u64;
        for _ in 0..n {
            p += rd.get_u();
            let l = rd.get_u();
            if rd.err {
                bail!("free list truncated");
            }
            self.insert_free(p, l);
        }
        Ok(())
    }
}

// ---- directory -------------------------------------------------------------

const DIR_CHUNK_SHIFT: u32 = 18;
const DIR_CHUNK_NONE: u32 = 1 << 14;

fn dir_chunk(t: Tile) -> u32 {
    if t.is_spatial() {
        (t.path_key().0 >> DIR_CHUNK_SHIFT) as u32
    } else {
        DIR_CHUNK_NONE
    }
}

/// Block roots. A root is a tile that has one block or more. A feature is
/// stored in a block of the deepest root that is its home tile or an
/// ancestor of it. Entries are block addresses: a tile and a part number.
#[derive(Default)]
pub struct Directory {
    map: BTreeMap<(u64, u8, u16), (Tile, Extent)>,
    by_addr: HashMap<Tile, Extent>,
    /// Number of blocks of every root.
    tiles: HashMap<Tile, u32>,
    chunk_ext: BTreeMap<u32, Extent>,
    dirty: BTreeSet<u32>,
}

fn dir_key(addr: Tile) -> (u64, u8, u16) {
    let (k, z) = addr.path_key();
    (k, z, addr.part())
}

impl Directory {
    /// Number of blocks.
    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn get(&self, addr: Tile) -> Option<Extent> {
        self.by_addr.get(&addr).copied()
    }

    pub fn set(&mut self, addr: Tile, e: Extent) -> Option<Extent> {
        self.dirty.insert(dir_chunk(addr));
        self.map.insert(dir_key(addr), (addr, e));
        let prev = self.by_addr.insert(addr, e);
        if prev.is_none() {
            *self.tiles.entry(addr.tile()).or_insert(0) += 1;
        }
        prev
    }

    pub fn remove(&mut self, addr: Tile) -> Option<Extent> {
        self.dirty.insert(dir_chunk(addr));
        self.map.remove(&dir_key(addr));
        let prev = self.by_addr.remove(&addr);
        if prev.is_some() {
            if let Some(n) = self.tiles.get_mut(&addr.tile()) {
                *n -= 1;
                if *n == 0 {
                    self.tiles.remove(&addr.tile());
                }
            }
        }
        prev
    }

    /// Whether the tile has a block.
    pub fn is_root(&self, tile: Tile) -> bool {
        self.tiles.contains_key(&tile)
    }

    /// Number of blocks of a tile.
    pub fn part_count(&self, tile: Tile) -> usize {
        self.tiles.get(&tile).copied().unwrap_or(0) as usize
    }

    /// The blocks of a tile, by part number.
    pub fn parts(&self, tile: Tile) -> impl DoubleEndedIterator<Item = (Tile, Extent)> + '_ {
        let (k, z) = tile.path_key();
        self.map
            .range((k, z, 0)..=(k, z, u16::MAX))
            .map(|(_, v)| *v)
    }

    /// The root whose blocks store features homed at `home`. The world tile
    /// is the root of last resort whether or not it has a block yet.
    pub fn root_of(&self, home: Tile) -> Tile {
        if !home.is_spatial() {
            return home;
        }
        let mut t = home;
        loop {
            if self.tiles.contains_key(&t) {
                return t;
            }
            match t.parent() {
                Some(p) => t = p,
                None => return Tile::ROOT,
            }
        }
    }

    /// All blocks in path order (parents before children, siblings in
    /// Morton order, the blocks of one tile by part number).
    pub fn iter(&self) -> impl Iterator<Item = (Tile, Extent)> + '_ {
        self.map.values().copied()
    }

    /// Whether any root lies strictly below `t`.
    pub fn has_roots_below(&self, t: Tile) -> bool {
        let (k, z) = t.path_key();
        self.map
            .range((k, z + 1, 0)..(t.path_end(), 0, 0))
            .next()
            .is_some()
    }

    fn encode_chunk(&self, chunk: u32) -> Vec<u8> {
        let (lo, hi) = if chunk == DIR_CHUNK_NONE {
            ((1u64 << 40, 0u8, 0u16), (u64::MAX, u8::MAX, u16::MAX))
        } else {
            (
                ((chunk as u64) << DIR_CHUNK_SHIFT, 0u8, 0u16),
                (((chunk as u64 + 1) << DIR_CHUNK_SHIFT), 0u8, 0u16),
            )
        };
        let mut b = Vec::new();
        let entries: Vec<_> = if chunk == DIR_CHUNK_NONE {
            self.map.range(lo..=hi).map(|(_, v)| *v).collect()
        } else {
            self.map.range(lo..hi).map(|(_, v)| *v).collect()
        };
        put_u(&mut b, entries.len() as u64);
        for (t, e) in entries {
            put_u(&mut b, t.0);
            put_u(&mut b, e.off / UNIT);
            put_u(&mut b, e.len as u64);
        }
        b
    }

    /// Extents of the stored directory chunks.
    pub fn chunk_extents(&self) -> Vec<Extent> {
        self.chunk_ext.values().copied().collect()
    }

    fn load_chunk(&mut self, b: &[u8]) -> Result<()> {
        let mut rd = Rd::new(b);
        let n = rd.get_u();
        for _ in 0..n {
            let t = Tile(rd.get_u());
            let off = rd.get_u() * UNIT;
            let len = rd.get_u() as u32;
            if rd.err {
                bail!("directory chunk truncated");
            }
            let e = Extent { off, len };
            self.map.insert(dir_key(t), (t, e));
            if self.by_addr.insert(t, e).is_none() {
                *self.tiles.entry(t.tile()).or_insert(0) += 1;
            }
        }
        Ok(())
    }
}

// ---- ID maps ---------------------------------------------------------------

pub const PAGE_BITS: u32 = 16;
const PAGE_SIZE: u32 = 1 << PAGE_BITS;

/// One page of an ID map: runs of consecutive IDs in the same block.
#[derive(Clone, Default)]
pub struct Page {
    starts: Vec<u32>,
    codes: Vec<Tile>,
}

impl Page {
    fn empty() -> Page {
        Page {
            starts: vec![0],
            codes: vec![Tile::ABSENT],
        }
    }

    pub fn runs(&self) -> usize {
        self.starts.len()
    }

    #[inline]
    fn find(&self, off: u32) -> usize {
        self.starts.partition_point(|&s| s <= off) - 1
    }

    pub fn get(&self, off: u32) -> Tile {
        self.codes[self.find(off)]
    }

    /// Returns whether the page changed.
    pub fn set(&mut self, off: u32, t: Tile) -> bool {
        let i = self.find(off);
        if self.codes[i] == t {
            return false;
        }
        let start = self.starts[i];
        let end = self.starts.get(i + 1).copied().unwrap_or(PAGE_SIZE);
        let old = self.codes[i];
        let mut repl: Vec<(u32, Tile)> = Vec::with_capacity(3);
        if start < off {
            repl.push((start, old));
        }
        repl.push((off, t));
        if off + 1 < end {
            repl.push((off + 1, old));
        }
        self.starts.splice(i..=i, repl.iter().map(|r| r.0));
        self.codes.splice(i..=i, repl.iter().map(|r| r.1));
        // Merge equal neighbours around the edit.
        let mut j = i.saturating_sub(1);
        let stop = (i + repl.len() + 1).min(self.starts.len());
        while j + 1 < stop.min(self.starts.len()) {
            if self.codes[j] == self.codes[j + 1] {
                self.starts.remove(j + 1);
                self.codes.remove(j + 1);
            } else {
                j += 1;
            }
        }
        true
    }

    /// The same page with every run replaced by the runs `f` gives for it.
    /// `f(start, end, tile, emit)` calls `emit(offset, tile)` with ascending
    /// offsets in `start..end`, the first of them `start`.
    pub fn remap_runs(&self, mut f: impl FnMut(u32, u32, Tile, &mut dyn FnMut(u32, Tile))) -> Page {
        let mut p = Page {
            starts: Vec::with_capacity(self.starts.len()),
            codes: Vec::with_capacity(self.starts.len()),
        };
        for (i, (&start, &t)) in self.starts.iter().zip(&self.codes).enumerate() {
            let end = self.starts.get(i + 1).copied().unwrap_or(PAGE_SIZE);
            f(start, end, t, &mut |off, t| p.push_run(off, t));
        }
        p
    }

    fn push_run(&mut self, start: u32, t: Tile) {
        if self.codes.last() == Some(&t) {
            return;
        }
        if self.starts.last() == Some(&start) {
            self.codes.pop();
            self.starts.pop();
            if self.codes.last() == Some(&t) {
                return;
            }
        }
        self.starts.push(start);
        self.codes.push(t);
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut raw = Vec::with_capacity(self.starts.len() * 4);
        put_u(&mut raw, self.starts.len() as u64);
        let (mut ps, mut pz, mut px, mut py) = (0u32, 255u8, 0i64, 0i64);
        for (&s, &t) in self.starts.iter().zip(&self.codes) {
            let z = t.z();
            let part = t.part();
            put_u(
                &mut raw,
                (((s - ps) as u64) << 2) | (((part != 0) as u64) << 1) | (z != pz) as u64,
            );
            if z != pz {
                raw.push(z);
                pz = z;
            }
            if part != 0 {
                put_u(&mut raw, part as u64);
            }
            if t.is_spatial() {
                put_i(&mut raw, t.x() as i64 - px);
                put_i(&mut raw, t.y() as i64 - py);
                px = t.x() as i64;
                py = t.y() as i64;
            } else if t != Tile::ABSENT {
                put_u(&mut raw, t.group());
            }
            ps = s;
        }
        let mut out = Vec::new();
        if raw.len() >= 64 {
            if let Some(c) = deflate_page(&raw) {
                if c.len() < raw.len() {
                    out.push(1);
                    put_u(&mut out, raw.len() as u64);
                    out.extend_from_slice(&c);
                    return out;
                }
            }
        }
        out.push(0);
        out.extend_from_slice(&raw);
        out
    }

    pub fn decode(b: &[u8]) -> Result<Page> {
        let Some((&kind, rest)) = b.split_first() else {
            bail!("empty ID map page");
        };
        let owned;
        let raw: &[u8] = if kind == 1 {
            let mut rd = Rd::new(rest);
            let n = rd.get_u() as usize;
            if rd.err || n > (PAGE_SIZE as usize) * 16 {
                bail!("ID map page: bad length");
            }
            owned = zstd::bulk::decompress(&rest[rd.pos()..], n).context("ID map page")?;
            &owned
        } else {
            rest
        };
        let mut rd = Rd::new(raw);
        let n = rd.get_u() as usize;
        if n == 0 || n > PAGE_SIZE as usize {
            bail!("ID map page: bad run count");
        }
        let mut p = Page {
            starts: Vec::with_capacity(n),
            codes: Vec::with_capacity(n),
        };
        let (mut ps, mut pz, mut px, mut py) = (0u32, 255u8, 0i64, 0i64);
        for _ in 0..n {
            let v = rd.get_u();
            ps += (v >> 2) as u32;
            if v & 1 != 0 {
                pz = rd.get_u8();
            }
            let part = if v & 2 != 0 { rd.get_u() } else { 0 };
            if part > u16::MAX as u64 {
                bail!("ID map page: bad part number");
            }
            let t = if pz <= crate::tile::ZMAX {
                px += rd.get_i();
                py += rd.get_i();
                if !(0..1 << 16).contains(&px) || !(0..1 << 16).contains(&py) {
                    bail!("ID map page: tile out of range");
                }
                Tile::new(pz, px as u32, py as u32)
            } else if pz == Tile::ABSENT.z() {
                Tile::ABSENT
            } else {
                Tile::non_spatial(pz, rd.get_u())
            }
            .with_part(part as u16);
            p.starts.push(ps);
            p.codes.push(t);
        }
        if rd.err || p.starts[0] != 0 || ps >= PAGE_SIZE {
            bail!("ID map page corrupt");
        }
        Ok(p)
    }
}

/// Element ID to home tile, for one element type.
#[derive(Default)]
pub struct IdMap {
    pages: Vec<Extent>,
    cache: HashMap<u32, Page>,
    dirty: BTreeSet<u32>,
    /// The page table has changed since it was last written.
    table_dirty: bool,
}

/// Builds an ID map from (id, home) pairs arriving in ascending ID order.
/// IDs that never arrive take the home of the ID before them: a lookup of an
/// ID that does not exist then names a block that does not contain it, which
/// every caller has to handle anyway, and the map needs no runs for gaps.
///
/// Finished pages are encoded by the thread pool, not by the caller: the
/// caller is the one thread that sees the IDs in order, and encoding its
/// pages there held a bulk build to the speed of that thread.
pub struct IdMapBuilder {
    page_no: u32,
    page: Page,
    last: Tile,
    started: bool,
    pub runs: u64,
    /// Finished pages that have not been handed to the pool yet.
    pending: Vec<(u32, Page)>,
    encoded: (
        Option<mpsc::Sender<Vec<(u32, Vec<u8>)>>>,
        mpsc::Receiver<Vec<(u32, Vec<u8>)>>,
    ),
    /// Every page, in page order, once `finish` has returned.
    pub done: Vec<(u32, Vec<u8>)>,
}

impl Default for IdMapBuilder {
    fn default() -> Self {
        let (tx, rx) = mpsc::channel();
        IdMapBuilder {
            page_no: 0,
            page: Page::empty(),
            last: Tile::ABSENT,
            started: false,
            runs: 0,
            pending: Vec::new(),
            encoded: (Some(tx), rx),
            done: Vec::new(),
        }
    }
}

impl IdMapBuilder {
    /// Pages handed to the pool at a time.
    const BATCH: usize = 32;

    fn flush(&mut self) {
        if self.started {
            let page = std::mem::replace(&mut self.page, Page::empty());
            self.runs += page.runs() as u64;
            self.pending.push((self.page_no, page));
            if self.pending.len() >= Self::BATCH {
                self.hand_over();
            }
        }
    }

    fn hand_over(&mut self) {
        let pages = std::mem::take(&mut self.pending);
        let Some(tx) = self.encoded.0.clone() else {
            return;
        };
        if pages.is_empty() {
            return;
        }
        rayon::spawn(move || {
            let out = pages.into_iter().map(|(n, p)| (n, p.encode())).collect();
            // The receiver is gone if the build failed.
            let _ = tx.send(out);
        });
    }

    pub fn push(&mut self, id: i64, t: Tile) -> Result<()> {
        if id < 0 {
            bail!("negative element IDs are not supported");
        }
        let pn = (id as u64 >> PAGE_BITS) as u32;
        let off = (id as u64 & (PAGE_SIZE as u64 - 1)) as u32;
        if !self.started || pn != self.page_no {
            if self.started && pn < self.page_no {
                bail!("element IDs are not in ascending order");
            }
            self.flush();
            self.page_no = pn;
            self.started = true;
            // The page opens with the home of its first ID.
            self.page = Page {
                starts: vec![0],
                codes: vec![t],
            };
            self.last = t;
            return Ok(());
        }
        if t != self.last {
            self.page.push_run(off, t);
            self.last = t;
        }
        Ok(())
    }

    /// Close the last page and wait for the pool. Must not be called from
    /// a thread of the pool.
    pub fn finish(&mut self) {
        self.flush();
        self.started = false;
        self.hand_over();
        // Every sender but the ones the pool holds is gone after this, so
        // the loop ends when the last batch has arrived.
        self.encoded.0 = None;
        while let Ok(batch) = self.encoded.1.recv() {
            self.done.extend(batch);
        }
        self.done.sort_unstable_by_key(|p| p.0);
    }
}

// ---- store -----------------------------------------------------------------

pub struct Store {
    file: File,
    pub sb: Super,
    pub dir: Directory,
    pub idmaps: [IdMap; 3],
    pub alloc: Allocator,
    /// (member relation, parent relation) for every relation member of a
    /// relation: a reference the spatial index cannot find.
    pub relrel: BTreeSet<(i64, i64)>,
    relrel_dirty: bool,
    /// (type and ID of an element, type and ID of a way or relation that
    /// refers to it) for every reference that has no coordinates in the
    /// file: a way node that is not in the file, a relation member that is
    /// not in the file or has no located vertex. The other references the
    /// spatial index cannot find. Empty for a file with full referential
    /// integrity.
    pub dangling: BTreeSet<(u8, i64, u8, i64)>,
    dangling_dirty: bool,
    mmap: Option<memmap2::Mmap>,
    pub sync: bool,
    /// Bytes written since open, by kind: blocks, ID map pages, tables.
    pub written: [u64; 3],
    /// Write calls since open.
    writes: AtomicU64,
    /// Fault injection for the crash test: abort in the middle of this
    /// write call (`MOSAIC_CRASH_AT_WRITE`).
    crash_at: u64,
}

fn crash_at_from_env() -> u64 {
    std::env::var("MOSAIC_CRASH_AT_WRITE")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

impl Store {
    pub fn create(path: &Path, target_weight: u32) -> Result<Store> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)
            .with_context(|| format!("create {}", path.display()))?;
        let alloc = Allocator {
            end_units: DATA_START / UNIT,
            ..Default::default()
        };
        Ok(Store {
            file,
            sb: Super {
                target_weight,
                file_end: DATA_START,
                ..Default::default()
            },
            dir: Directory::default(),
            idmaps: Default::default(),
            alloc,
            relrel: BTreeSet::new(),
            relrel_dirty: false,
            dangling: BTreeSet::new(),
            dangling_dirty: false,
            mmap: None,
            sync: true,
            written: [0; 3],
            writes: AtomicU64::new(0),
            crash_at: crash_at_from_env(),
        })
    }

    pub fn open(path: &Path, writable: bool) -> Result<Store> {
        let file = OpenOptions::new()
            .read(true)
            .write(writable)
            .open(path)
            .with_context(|| format!("open {}", path.display()))?;
        let mut best: Option<Super> = None;
        for slot in 0..2u64 {
            let mut buf = vec![0u8; SB_SIZE as usize];
            if file.read_exact_at(&mut buf, slot * SB_SIZE).is_err() {
                continue;
            }
            if let Some(sb) = Super::from_bytes(&buf) {
                if best.as_ref().is_none_or(|b| sb.generation > b.generation) {
                    best = Some(sb);
                }
            }
        }
        let sb = best.context("no valid superblock")?;
        let mmap = if writable {
            None
        } else {
            // SAFETY: the mapping is read-only; a concurrent writer never
            // overwrites an extent this generation references.
            Some(unsafe { memmap2::Mmap::map(&file) }.context("mmap")?)
        };
        let mut s = Store {
            file,
            sb,
            dir: Directory::default(),
            idmaps: Default::default(),
            alloc: Allocator::default(),
            relrel: BTreeSet::new(),
            relrel_dirty: false,
            dangling: BTreeSet::new(),
            dangling_dirty: false,
            mmap,
            sync: true,
            written: [0; 3],
            writes: AtomicU64::new(0),
            crash_at: crash_at_from_env(),
        };
        s.alloc.end_units = s.sb.file_end / UNIT;

        // Directory.
        let root = s.read_table(s.sb.dir_root)?;
        let mut rd = Rd::new(&root);
        let n = rd.get_u();
        for _ in 0..n {
            let chunk = rd.get_u() as u32;
            let e = Extent {
                off: rd.get_u() * UNIT,
                len: rd.get_u() as u32,
            };
            if rd.err {
                bail!("directory root truncated");
            }
            s.dir.chunk_ext.insert(chunk, e);
            let b = s.read_table(e)?;
            s.dir.load_chunk(&b)?;
        }
        // ID map page tables.
        for ty in 0..3 {
            let b = s.read_table(s.sb.idmap_root[ty])?;
            let mut rd = Rd::new(&b);
            let n = rd.get_u() as usize;
            let mut pages = Vec::with_capacity(n);
            for _ in 0..n {
                let off = rd.get_u() * UNIT;
                let len = rd.get_u() as u32;
                pages.push(Extent { off, len });
            }
            if rd.err {
                bail!("ID map table truncated");
            }
            s.idmaps[ty].pages = pages;
        }
        let b = s.read_table(s.sb.free_root)?;
        s.alloc.load(&b)?;
        let b = s.read_table(s.sb.relrel_root)?;
        let mut rd = Rd::new(&b);
        let n = rd.get_u();
        let (mut c, mut p) = (0i64, 0i64);
        for _ in 0..n {
            let dc = rd.get_i();
            c += dc;
            if dc != 0 {
                p = 0;
            }
            p += rd.get_i();
            if rd.err {
                bail!("relation table truncated");
            }
            s.relrel.insert((c, p));
        }
        let b = s.read_table(s.sb.dangling_root)?;
        let mut rd = Rd::new(&b);
        let n = rd.get_u();
        let (mut m, mut r) = (0i64, 0i64);
        for _ in 0..n {
            let tag = rd.get_u8();
            m += rd.get_i();
            r += rd.get_i();
            if rd.err || tag >= 16 {
                bail!("dangling reference table corrupt");
            }
            s.dangling.insert((tag >> 2, m, tag & 3, r));
        }
        Ok(s)
    }

    /// Positional write. All writes go through here so that the crash test
    /// can stop the process in the middle of any of them.
    fn pwrite(&self, bytes: &[u8], off: u64) -> Result<()> {
        let k = self.writes.fetch_add(1, Ordering::Relaxed) + 1;
        if self.crash_at != 0 && k == self.crash_at {
            let _ = self.file.write_all_at(&bytes[..bytes.len() / 2], off);
            eprintln!(
                "crash injected in write {k} ({} bytes at {off})",
                bytes.len()
            );
            std::process::abort();
        }
        self.file
            .write_all_at(bytes, off)
            .with_context(|| format!("write {} bytes at {off}", bytes.len()))
    }

    pub fn write_calls(&self) -> u64 {
        self.writes.load(Ordering::Relaxed)
    }

    pub fn file_len(&self) -> u64 {
        self.sb.file_end
    }

    /// Read an extent with pread.
    pub fn read_ext(&self, e: Extent) -> Result<Vec<u8>> {
        let mut buf = vec![0u8; e.len as usize];
        self.file
            .read_exact_at(&mut buf, e.off)
            .with_context(|| format!("read {} bytes at {}", e.len, e.off))?;
        Ok(buf)
    }

    /// Borrow an extent from the mapping (read-only stores).
    pub fn slice(&self, e: Extent) -> Result<&[u8]> {
        let m = self.mmap.as_ref().context("store is not mapped")?;
        m.get(e.off as usize..e.off as usize + e.len as usize)
            .context("extent outside the file")
    }

    /// An extent's bytes: borrowed from the mapping when there is one, read
    /// otherwise.
    pub fn bytes(&self, e: Extent) -> Result<std::borrow::Cow<'_, [u8]>> {
        if self.mmap.is_some() {
            Ok(std::borrow::Cow::Borrowed(self.slice(e)?))
        } else {
            Ok(std::borrow::Cow::Owned(self.read_ext(e)?))
        }
    }

    fn read_table(&self, e: Extent) -> Result<Vec<u8>> {
        if e.is_null() {
            return Ok(vec![0]);
        }
        let b = self.read_ext(e)?;
        let mut rd = Rd::new(&b);
        let n = rd.get_u() as usize;
        let c = rd.get_u() as usize;
        if rd.err || n > 1 << 30 || rd.pos() + c > b.len() {
            bail!("table header corrupt");
        }
        zstd::bulk::decompress(&b[rd.pos()..rd.pos() + c], n).context("table inflate")
    }

    /// A table as stored: raw length, compressed length, zstd frame. The
    /// extent that holds it may be longer.
    fn table_bytes(raw: &[u8]) -> Result<Vec<u8>> {
        let c = zstd::bulk::compress(raw, 3).context("table deflate")?;
        let mut b = Vec::with_capacity(c.len() + 10);
        put_u(&mut b, raw.len() as u64);
        put_u(&mut b, c.len() as u64);
        b.extend_from_slice(&c);
        Ok(b)
    }

    fn write_table(&mut self, raw: &[u8]) -> Result<Extent> {
        let b = Self::table_bytes(raw)?;
        self.write_new(&b, 2)
    }

    /// Write bytes to newly allocated space.
    pub fn write_new(&mut self, bytes: &[u8], kind: usize) -> Result<Extent> {
        let e = Extent {
            off: 0,
            len: bytes.len() as u32,
        };
        let off = self.alloc.alloc(e.units()) * UNIT;
        self.pwrite(bytes, off)?;
        self.written[kind] += bytes.len() as u64;
        Ok(Extent {
            off,
            len: bytes.len() as u32,
        })
    }

    /// Write several extents contiguously at the end of the file (bulk
    /// build). Returns their extents in order.
    pub fn append_all(&mut self, parts: &[Vec<u8>]) -> Result<Vec<Extent>> {
        let mut buf = Vec::with_capacity(parts.iter().map(|p| p.len() + UNIT as usize).sum());
        let base = self.alloc.end_units * UNIT;
        let mut out = Vec::with_capacity(parts.len());
        for p in parts {
            let off = base + buf.len() as u64;
            buf.extend_from_slice(p);
            let padded = buf.len().div_ceil(UNIT as usize) * UNIT as usize;
            buf.resize(padded, 0);
            out.push(Extent {
                off,
                len: p.len() as u32,
            });
            self.written[0] += p.len() as u64;
        }
        self.pwrite(&buf, base)?;
        self.alloc.end_units += buf.len() as u64 / UNIT;
        Ok(out)
    }

    pub fn release(&mut self, e: Extent) {
        if !e.is_null() {
            self.alloc.release(e.off / UNIT, e.units());
        }
    }

    // ---- ID maps ---------------------------------------------------------

    fn load_page(&mut self, ty: usize, pn: u32) -> Result<()> {
        if self.idmaps[ty].cache.contains_key(&pn) {
            return Ok(());
        }
        let e = self.idmaps[ty]
            .pages
            .get(pn as usize)
            .copied()
            .unwrap_or_default();
        let page = if e.is_null() {
            Page::empty()
        } else {
            Page::decode(&self.read_ext(e)?)?
        };
        self.idmaps[ty].cache.insert(pn, page);
        Ok(())
    }

    pub fn idmap_get(&mut self, ty: usize, id: i64) -> Result<Tile> {
        if id < 0 {
            return Ok(Tile::ABSENT);
        }
        let pn = (id as u64 >> PAGE_BITS) as u32;
        if (pn as usize) >= self.idmaps[ty].pages.len() && !self.idmaps[ty].cache.contains_key(&pn)
        {
            return Ok(Tile::ABSENT);
        }
        self.load_page(ty, pn)?;
        let off = (id as u64 & (PAGE_SIZE as u64 - 1)) as u32;
        Ok(self.idmaps[ty].cache[&pn].get(off))
    }

    pub fn idmap_set(&mut self, ty: usize, id: i64, t: Tile) -> Result<()> {
        if id < 0 {
            bail!("negative element IDs are not supported");
        }
        let pn = (id as u64 >> PAGE_BITS) as u32;
        self.load_page(ty, pn)?;
        let off = (id as u64 & (PAGE_SIZE as u64 - 1)) as u32;
        let m = &mut self.idmaps[ty];
        if let Some(p) = m.cache.get_mut(&pn) {
            if p.set(off, t) {
                m.dirty.insert(pn);
            }
        }
        Ok(())
    }

    /// Install pages produced by an `IdMapBuilder`.
    pub fn idmap_install(&mut self, ty: usize, pages: Vec<(u32, Vec<u8>)>) -> Result<()> {
        let blobs: Vec<Vec<u8>> = pages.iter().map(|p| p.1.clone()).collect();
        let before = self.written[0];
        let exts = self.append_all(&blobs)?;
        self.written[1] += self.written[0] - before;
        self.written[0] = before;
        for ((pn, _), e) in pages.iter().zip(exts) {
            let m = &mut self.idmaps[ty];
            if m.pages.len() <= *pn as usize {
                m.pages.resize(*pn as usize + 1, Extent::default());
            }
            m.pages[*pn as usize] = e;
            m.table_dirty = true;
        }
        Ok(())
    }

    /// One page of an ID map, decoded from the file (not from the cache of
    /// pending changes). `None` when the page does not exist.
    pub fn idmap_page(&self, ty: usize, pn: u32) -> Result<Option<Page>> {
        match self.idmaps[ty].pages.get(pn as usize) {
            Some(e) if !e.is_null() => Ok(Some(Page::decode(&self.read_ext(*e)?)?)),
            _ => Ok(None),
        }
    }

    /// Drop decoded ID map pages that are not waiting to be written.
    pub fn idmap_trim_cache(&mut self) {
        for m in &mut self.idmaps {
            let dirty = &m.dirty;
            m.cache.retain(|pn, _| dirty.contains(pn));
        }
    }

    pub fn relrel_insert(&mut self, child: i64, parent: i64) {
        self.relrel_dirty |= self.relrel.insert((child, parent));
    }

    pub fn relrel_remove(&mut self, child: i64, parent: i64) {
        self.relrel_dirty |= self.relrel.remove(&(child, parent));
    }

    pub fn dangling_insert(&mut self, mty: usize, mid: i64, rty: usize, rid: i64) {
        self.dangling_dirty |= self.dangling.insert((mty as u8, mid, rty as u8, rid));
    }

    pub fn dangling_remove(&mut self, mty: usize, mid: i64, rty: usize, rid: i64) {
        self.dangling_dirty |= self.dangling.remove(&(mty as u8, mid, rty as u8, rid));
    }

    /// Ways and relations that refer to an element without holding
    /// coordinates for it, as (type, ID).
    pub fn referrers_of(&self, mty: usize, mid: i64) -> impl Iterator<Item = (usize, i64)> + '_ {
        self.dangling
            .range((mty as u8, mid, 0, i64::MIN)..=(mty as u8, mid, u8::MAX, i64::MAX))
            .map(|d| (d.2 as usize, d.3))
    }

    /// Every extent the current state uses, with a label, for the
    /// consistency check.
    pub fn live_extents(&self) -> Vec<(Extent, &'static str)> {
        let mut v: Vec<(Extent, &'static str)> = Vec::new();
        v.extend(self.dir.iter().map(|d| (d.1, "block")));
        v.extend(
            self.dir
                .chunk_extents()
                .into_iter()
                .map(|e| (e, "directory chunk")),
        );
        for m in &self.idmaps {
            v.extend(m.pages.iter().map(|e| (*e, "ID map page")));
        }
        for e in self.sb.idmap_root {
            v.push((e, "ID map table"));
        }
        v.push((self.sb.dir_root, "directory root"));
        v.push((self.sb.relrel_root, "relation table"));
        v.push((self.sb.dangling_root, "dangling reference table"));
        v.push((self.sb.free_root, "free list"));
        v.retain(|e| !e.0.is_null());
        v
    }

    /// Relations that have `child` as a member.
    pub fn parents_of(&self, child: i64) -> impl Iterator<Item = i64> + '_ {
        self.relrel
            .range((child, i64::MIN)..=(child, i64::MAX))
            .map(|p| p.1)
    }

    // ---- commit ----------------------------------------------------------

    /// Make everything written since the last commit the current state.
    pub fn commit(&mut self) -> Result<()> {
        for ty in 0..3 {
            let dirty: Vec<u32> = std::mem::take(&mut self.idmaps[ty].dirty)
                .into_iter()
                .collect();
            for pn in &dirty {
                let bytes = self.idmaps[ty].cache[pn].encode();
                let e = self.write_new(&bytes, 1)?;
                let m = &mut self.idmaps[ty];
                if m.pages.len() <= *pn as usize {
                    m.pages.resize(*pn as usize + 1, Extent::default());
                }
                let old = std::mem::replace(&mut m.pages[*pn as usize], e);
                m.table_dirty = true;
                self.release(old);
            }
            if !self.idmaps[ty].table_dirty {
                continue;
            }
            self.idmaps[ty].table_dirty = false;
            let mut raw = Vec::with_capacity(self.idmaps[ty].pages.len() * 4);
            put_u(&mut raw, self.idmaps[ty].pages.len() as u64);
            for e in &self.idmaps[ty].pages {
                put_u(&mut raw, e.off / UNIT);
                put_u(&mut raw, e.len as u64);
            }
            let old = self.sb.idmap_root[ty];
            self.sb.idmap_root[ty] = self.write_table(&raw)?;
            self.release(old);
        }

        if self.relrel_dirty {
            let mut raw = Vec::with_capacity(self.relrel.len() * 4);
            put_u(&mut raw, self.relrel.len() as u64);
            let (mut pc, mut pp) = (0i64, 0i64);
            for &(c, p) in &self.relrel {
                put_i(&mut raw, c - pc);
                if c != pc {
                    pp = 0;
                }
                put_i(&mut raw, p - pp);
                pc = c;
                pp = p;
            }
            let old = self.sb.relrel_root;
            self.sb.relrel_root = self.write_table(&raw)?;
            self.release(old);
            self.relrel_dirty = false;
        }

        if self.dangling_dirty {
            let mut raw = Vec::with_capacity(self.dangling.len() * 6);
            put_u(&mut raw, self.dangling.len() as u64);
            let (mut pm, mut pr) = (0i64, 0i64);
            for &(mt, m, rt, r) in &self.dangling {
                raw.push((mt << 2) | rt);
                put_i(&mut raw, m - pm);
                put_i(&mut raw, r - pr);
                pm = m;
                pr = r;
            }
            let old = self.sb.dangling_root;
            self.sb.dangling_root = self.write_table(&raw)?;
            self.release(old);
            self.dangling_dirty = false;
        }

        let dir_changed = !self.dir.dirty.is_empty() || self.sb.dir_root.is_null();
        let dirty: Vec<u32> = std::mem::take(&mut self.dir.dirty).into_iter().collect();
        for chunk in dirty {
            let raw = self.dir.encode_chunk(chunk);
            let old = self.dir.chunk_ext.remove(&chunk).unwrap_or_default();
            self.release(old);
            if raw.len() > 1 {
                let e = self.write_table(&raw)?;
                self.dir.chunk_ext.insert(chunk, e);
            }
        }
        if dir_changed {
            let mut raw = Vec::new();
            put_u(&mut raw, self.dir.chunk_ext.len() as u64);
            for (&c, e) in &self.dir.chunk_ext {
                put_u(&mut raw, c as u64);
                put_u(&mut raw, e.off / UNIT);
                put_u(&mut raw, e.len as u64);
            }
            let old = self.sb.dir_root;
            self.sb.dir_root = self.write_table(&raw)?;
            self.release(old);
        }

        // The free list describes the state after this commit, so the space
        // for it is taken before it is serialized. Its extent is recorded at
        // the reserved length: the next commit releases all of it.
        let old = self.sb.free_root;
        self.release(old);
        let bound = (self.alloc.free.len() + self.alloc.pending.len() + 4) * 20 + 64;
        let units = (bound as u64).div_ceil(UNIT);
        let off = self.alloc.alloc(units);
        let mut b = Self::table_bytes(&self.alloc.serialize())?;
        if b.len() as u64 > units * UNIT {
            bail!("free list larger than its reservation");
        }
        self.written[2] += b.len() as u64;
        // Padded, so that the whole extent can be read back.
        b.resize((units * UNIT) as usize, 0);
        self.pwrite(&b, off * UNIT)?;
        self.sb.free_root = Extent {
            off: off * UNIT,
            len: (units * UNIT) as u32,
        };

        self.sb.file_end = self.alloc.end_units * UNIT;
        self.sb.generation += 1;
        if self.sync {
            self.file.sync_data().context("sync data")?;
        }
        let slot = self.sb.generation % 2;
        self.pwrite(&self.sb.to_bytes(), slot * SB_SIZE)?;
        if self.sync {
            self.file.sync_data().context("sync superblock")?;
        }
        self.alloc.apply_pending();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn page_set_get() {
        let mut p = Page::empty();
        let a = Tile::new(16, 100, 200);
        let b = Tile::new(16, 101, 200);
        assert!(p.set(10, a));
        assert!(p.set(11, a));
        assert!(p.set(12, b));
        assert!(!p.set(12, b));
        assert_eq!(p.get(9), Tile::ABSENT);
        assert_eq!(p.get(10), a);
        assert_eq!(p.get(11), a);
        assert_eq!(p.get(12), b);
        assert_eq!(p.get(13), Tile::ABSENT);
        assert_eq!(p.runs(), 4);
        assert!(p.set(11, b));
        assert_eq!(p.runs(), 4);
        assert!(p.set(10, b));
        assert_eq!(p.runs(), 3);
        let q = Page::decode(&p.encode()).unwrap();
        for off in [0, 9, 10, 11, 12, 13, 65535] {
            assert_eq!(p.get(off), q.get(off));
        }
        assert!(p.set(65535, a));
        assert!(p.set(0, Tile::NONE));
        let q = Page::decode(&p.encode()).unwrap();
        assert_eq!(q.get(0), Tile::NONE);
        assert_eq!(q.get(65535), a);
        assert_eq!(q.get(65534), Tile::ABSENT);
    }

    #[test]
    fn page_parts() {
        // Block addresses with part numbers survive the page codec, for
        // tiles and for ID groups.
        let t = Tile::new(3, 5, 6);
        let g = Tile::homeless(123_456_789);
        let mut p = Page::empty();
        p.set(5, t);
        p.set(6, t.with_part(1));
        p.set(7, t.with_part(65535));
        p.set(8, g.with_part(2));
        p.set(9, g);
        let q = Page::decode(&p.encode()).unwrap();
        for off in 0..12 {
            assert_eq!(p.get(off), q.get(off), "{off}");
        }
        assert_eq!(q.get(7).part(), 65535);
        assert_eq!(q.get(7).tile(), t);
        assert_eq!(q.get(8).tile(), g);

        // remap_runs replaces a run by one run or by several, and merges
        // equal neighbours.
        let p = Page {
            starts: vec![0, 100, 200, 300],
            codes: vec![t, g, t, Tile::ABSENT],
        };
        let q = p.remap_runs(|start, end, c, emit| {
            if c == g {
                // Cut in three, the last equal to what follows.
                emit(start, t.with_part(1));
                emit(start + 10, t.with_part(2));
                emit(end - 5, t);
            } else {
                emit(start, c);
            }
        });
        assert_eq!(q.starts, vec![0, 100, 110, 195, 300]);
        assert_eq!(q.get(99), t);
        assert_eq!(q.get(100), t.with_part(1));
        assert_eq!(q.get(194), t.with_part(2));
        assert_eq!(q.get(250), t);
        assert_eq!(q.get(300), Tile::ABSENT);
        // Everything mapped to one block leaves one run.
        assert_eq!(p.remap_runs(|start, _, _, emit| emit(start, g)).runs(), 1);
    }

    #[test]
    fn allocator_reuse() {
        let mut a = Allocator {
            end_units: 10,
            ..Default::default()
        };
        let x = a.alloc(5);
        let y = a.alloc(7);
        let z = a.alloc(3);
        assert_eq!((x, y, z), (10, 15, 22));
        a.release(y, 7);
        // Not reusable before the commit.
        assert_eq!(a.alloc(2), 25);
        a.apply_pending();
        assert_eq!(a.alloc(2), 15);
        assert_eq!(a.alloc(5), 17);
        a.release(x, 5);
        a.release(15, 2);
        a.apply_pending();
        assert_eq!(a.free_extents(), 1);
        let mut b = Allocator::default();
        b.load(&a.serialize()).unwrap();
        assert_eq!(b.free_units(), 7);
    }

    #[test]
    fn store_commit_reopen() {
        let dir = std::env::temp_dir().join(format!("mosaic-store-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("t.mosaic");
        {
            let mut s = Store::create(&path, 65536).unwrap();
            let e = s.write_new(b"hello block", 0).unwrap();
            s.dir.set(Tile::ROOT, e);
            s.dir.set(Tile::new(8, 40, 90), e);
            s.dir.set(Tile::new(8, 40, 90).with_part(3), e);
            s.dir.set(Tile::new(9, 80, 180), e);
            assert_eq!(s.dir.remove(Tile::new(9, 80, 180)), Some(e));
            s.idmap_set(NODE, 5_000_000_000, Tile::new(16, 5, 6))
                .unwrap();
            s.commit().unwrap();
            let e2 = s.write_new(b"second", 0).unwrap();
            let old = s.dir.set(Tile::ROOT, e2);
            s.release(old.unwrap());
            s.commit().unwrap();
        }
        let mut s = Store::open(&path, true).unwrap();
        assert_eq!(s.sb.generation, 2);
        assert_eq!(s.dir.len(), 3);
        let t = Tile::new(8, 40, 90);
        assert_eq!(s.dir.part_count(t), 2);
        assert_eq!(
            s.dir.parts(t).map(|p| p.0.part()).collect::<Vec<_>>(),
            vec![0, 3]
        );
        assert!(s.dir.is_root(t) && !s.dir.is_root(Tile::new(9, 80, 180)));
        assert!(s.dir.has_roots_below(Tile::ROOT) && !s.dir.has_roots_below(t));
        let e = s.dir.get(Tile::ROOT).unwrap();
        assert_eq!(s.read_ext(e).unwrap(), b"second");
        assert_eq!(
            s.dir.root_of(Tile::new(16, 40 << 8, 90 << 8)),
            Tile::new(8, 40, 90)
        );
        assert_eq!(s.dir.root_of(Tile::new(16, 0, 0)), Tile::ROOT);
        assert_eq!(
            s.idmap_get(NODE, 5_000_000_000).unwrap(),
            Tile::new(16, 5, 6)
        );
        assert_eq!(s.idmap_get(NODE, 5_000_000_001).unwrap(), Tile::ABSENT);
        assert_eq!(s.idmap_get(WAY, 1).unwrap(), Tile::ABSENT);
        std::fs::remove_dir_all(&dir).ok();
    }
}
