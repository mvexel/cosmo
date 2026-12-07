//! In-memory elements as append-only columns.
//!
//! A `Batch` is what a block decodes into and encodes from. Rows are never
//! moved: sorting, filtering and deleting work on lists of row indices.

use crate::tile::{BBox, Tile, NO_COORD, ZMAX};
use xxhash_rust::xxh3::xxh3_64;

#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
pub struct Meta {
    pub version: u32,
    /// Seconds since the epoch.
    pub ts: u32,
    pub cs: u32,
    pub uid: u32,
    /// String id of the user name.
    pub user: u32,
}

/// A range in an arena.
#[derive(Clone, Copy, Default, Debug)]
pub struct Span {
    pub start: u32,
    pub len: u32,
}

impl Span {
    #[inline]
    pub fn range(self) -> std::ops::Range<usize> {
        self.start as usize..(self.start + self.len) as usize
    }
}

/// String table. Id 0 is always the empty string. The hash index is built
/// only when something is interned, so a decoded block that is only read
/// never hashes its strings.
#[derive(Default)]
pub struct Strings {
    bytes: Vec<u8>,
    ends: Vec<u32>,
    table: Vec<u32>,
}

impl Strings {
    pub fn new() -> Self {
        let mut s = Strings::default();
        s.ends.push(0);
        s
    }

    pub fn clear(&mut self) {
        self.bytes.clear();
        self.ends.clear();
        self.ends.push(0);
        self.table.clear();
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.ends.len()
    }

    pub fn heap_bytes(&self) -> usize {
        self.bytes.len() + self.ends.len() * 4 + self.table.len() * 4
    }

    #[inline]
    pub fn get(&self, id: u32) -> &[u8] {
        let i = id as usize;
        let s = if i == 0 { 0 } else { self.ends[i - 1] as usize };
        &self.bytes[s..self.ends[i] as usize]
    }

    /// Append without deduplication. Only valid while the hash index has not
    /// been built (decoding a block into an empty table).
    #[inline]
    pub fn push_raw(&mut self, s: &[u8]) -> u32 {
        debug_assert!(self.table.is_empty());
        self.bytes.extend_from_slice(s);
        self.ends.push(self.bytes.len() as u32);
        (self.ends.len() - 1) as u32
    }

    fn rebuild(&mut self, cap: usize) {
        self.table = vec![0u32; cap];
        let mask = cap - 1;
        for id in 0..self.ends.len() as u32 {
            let mut i = xxh3_64(self.get(id)) as usize & mask;
            while self.table[i] != 0 {
                i = (i + 1) & mask;
            }
            self.table[i] = id + 1;
        }
    }

    pub fn intern(&mut self, s: &[u8]) -> u32 {
        if s.is_empty() {
            return 0;
        }
        if self.table.is_empty() {
            let cap = (self.ends.len() * 2).next_power_of_two().max(64);
            self.rebuild(cap);
        }
        let mask = self.table.len() - 1;
        let mut i = xxh3_64(s) as usize & mask;
        loop {
            let e = self.table[i];
            if e == 0 {
                break;
            }
            if self.get(e - 1) == s {
                return e - 1;
            }
            i = (i + 1) & mask;
        }
        self.bytes.extend_from_slice(s);
        self.ends.push(self.bytes.len() as u32);
        let id = (self.ends.len() - 1) as u32;
        if self.ends.len() * 2 > self.table.len() {
            let cap = self.table.len() * 2;
            self.rebuild(cap);
        } else {
            self.table[i] = id + 1;
        }
        id
    }
}

pub const MEMBER_NODE: u8 = 0;
pub const MEMBER_WAY: u8 = 1;
pub const MEMBER_REL: u8 = 2;

#[derive(Default)]
pub struct Batch {
    pub strings: Strings,

    pub n_id: Vec<i64>,
    pub n_lon: Vec<i32>,
    pub n_lat: Vec<i32>,
    pub n_meta: Vec<Meta>,
    pub n_tag: Vec<Span>,
    pub nt_key: Vec<u32>,
    pub nt_val: Vec<u32>,

    pub w_id: Vec<i64>,
    pub w_meta: Vec<Meta>,
    pub w_tag: Vec<Span>,
    pub w_ref: Vec<Span>,
    pub wt_key: Vec<u32>,
    pub wt_val: Vec<u32>,
    pub wr_id: Vec<i64>,
    pub wr_lon: Vec<i32>,
    pub wr_lat: Vec<i32>,

    pub r_id: Vec<i64>,
    pub r_meta: Vec<Meta>,
    pub r_tag: Vec<Span>,
    pub r_mem: Vec<Span>,
    /// Assembled rings of a multipolygon or boundary relation; see `rings`.
    pub r_ring: Vec<Span>,
    pub rt_key: Vec<u32>,
    pub rt_val: Vec<u32>,
    pub m_type: Vec<u8>,
    pub m_ref: Vec<i64>,
    pub m_role: Vec<u32>,
    /// Inline geometry of each member: one vertex for a node, the way's
    /// vertices for a way, nothing for a relation or a missing member.
    pub m_geom: Vec<Span>,
    pub g_lon: Vec<i32>,
    pub g_lat: Vec<i32>,
    pub ring: Vec<u32>,
}

impl Batch {
    pub fn new() -> Self {
        Batch {
            strings: Strings::new(),
            ..Default::default()
        }
    }

    pub fn clear(&mut self) {
        self.strings.clear();
        macro_rules! c { ($($f:ident),*) => { $( self.$f.clear(); )* } }
        c!(
            n_id, n_lon, n_lat, n_meta, n_tag, nt_key, nt_val, w_id, w_meta, w_tag, w_ref, wt_key,
            wt_val, wr_id, wr_lon, wr_lat, r_id, r_meta, r_tag, r_mem, r_ring, rt_key, rt_val,
            m_type, m_ref, m_role, m_geom, g_lon, g_lat, ring
        );
    }

    pub fn is_empty(&self) -> bool {
        self.n_id.is_empty() && self.w_id.is_empty() && self.r_id.is_empty()
    }

    /// Rough heap footprint, used to decide when to spill.
    pub fn heap_bytes(&self) -> usize {
        self.strings.heap_bytes()
            + self.n_id.len() * 44
            + self.nt_key.len() * 8
            + self.w_id.len() * 44
            + self.wt_key.len() * 8
            + self.wr_id.len() * 16
            + self.r_id.len() * 52
            + self.rt_key.len() * 8
            + self.m_ref.len() * 21
            + self.g_lon.len() * 8
            + self.ring.len() * 4
    }

    // ---- building rows -------------------------------------------------

    #[inline]
    pub fn push_node(&mut self, id: i64, lon: i32, lat: i32, meta: Meta) -> u32 {
        self.n_id.push(id);
        self.n_lon.push(lon);
        self.n_lat.push(lat);
        self.n_meta.push(meta);
        self.n_tag.push(Span {
            start: self.nt_key.len() as u32,
            len: 0,
        });
        (self.n_id.len() - 1) as u32
    }

    #[inline]
    pub fn push_node_tag(&mut self, k: u32, v: u32) {
        self.nt_key.push(k);
        self.nt_val.push(v);
        if let Some(s) = self.n_tag.last_mut() {
            s.len += 1;
        }
    }

    #[inline]
    pub fn push_way(&mut self, id: i64, meta: Meta) -> u32 {
        self.w_id.push(id);
        self.w_meta.push(meta);
        self.w_tag.push(Span {
            start: self.wt_key.len() as u32,
            len: 0,
        });
        self.w_ref.push(Span {
            start: self.wr_id.len() as u32,
            len: 0,
        });
        (self.w_id.len() - 1) as u32
    }

    #[inline]
    pub fn push_way_tag(&mut self, k: u32, v: u32) {
        self.wt_key.push(k);
        self.wt_val.push(v);
        if let Some(s) = self.w_tag.last_mut() {
            s.len += 1;
        }
    }

    #[inline]
    pub fn push_way_ref(&mut self, id: i64, lon: i32, lat: i32) {
        self.wr_id.push(id);
        self.wr_lon.push(lon);
        self.wr_lat.push(lat);
        if let Some(s) = self.w_ref.last_mut() {
            s.len += 1;
        }
    }

    #[inline]
    pub fn push_rel(&mut self, id: i64, meta: Meta) -> u32 {
        self.r_id.push(id);
        self.r_meta.push(meta);
        self.r_tag.push(Span {
            start: self.rt_key.len() as u32,
            len: 0,
        });
        self.r_mem.push(Span {
            start: self.m_ref.len() as u32,
            len: 0,
        });
        self.r_ring.push(Span {
            start: self.ring.len() as u32,
            len: 0,
        });
        (self.r_id.len() - 1) as u32
    }

    #[inline]
    pub fn push_rel_tag(&mut self, k: u32, v: u32) {
        self.rt_key.push(k);
        self.rt_val.push(v);
        if let Some(s) = self.r_tag.last_mut() {
            s.len += 1;
        }
    }

    #[inline]
    pub fn push_member(&mut self, ty: u8, id: i64, role: u32) {
        self.m_type.push(ty);
        self.m_ref.push(id);
        self.m_role.push(role);
        self.m_geom.push(Span {
            start: self.g_lon.len() as u32,
            len: 0,
        });
        if let Some(s) = self.r_mem.last_mut() {
            s.len += 1;
        }
    }

    #[inline]
    pub fn push_member_coord(&mut self, lon: i32, lat: i32) {
        self.g_lon.push(lon);
        self.g_lat.push(lat);
        if let Some(s) = self.m_geom.last_mut() {
            s.len += 1;
        }
    }

    /// Set the rings of the relation pushed last.
    pub fn set_rings(&mut self, words: &[u32]) {
        if let Some(s) = self.r_ring.last_mut() {
            s.start = self.ring.len() as u32;
            s.len = words.len() as u32;
        }
        self.ring.extend_from_slice(words);
    }

    // ---- reading rows --------------------------------------------------

    #[inline]
    pub fn way_refs(&self, row: u32) -> &[i64] {
        &self.wr_id[self.w_ref[row as usize].range()]
    }
    #[inline]
    pub fn way_lons(&self, row: u32) -> &[i32] {
        &self.wr_lon[self.w_ref[row as usize].range()]
    }
    #[inline]
    pub fn way_lats(&self, row: u32) -> &[i32] {
        &self.wr_lat[self.w_ref[row as usize].range()]
    }

    pub fn way_bbox(&self, row: u32) -> BBox {
        BBox::of(self.way_lons(row), self.way_lats(row))
    }

    pub fn rel_bbox(&self, row: u32) -> BBox {
        let mut b = BBox::EMPTY;
        for m in self.r_mem[row as usize].range() {
            let g = self.m_geom[m].range();
            for i in g {
                b.add(self.g_lon[i], self.g_lat[i]);
            }
        }
        b
    }

    #[inline]
    pub fn node_home(&self, row: u32) -> Tile {
        Tile::of_point(self.n_lon[row as usize], self.n_lat[row as usize], ZMAX)
    }
    pub fn way_home(&self, row: u32) -> Tile {
        Tile::home_of(&self.way_bbox(row), self.w_id[row as usize])
    }
    pub fn rel_home(&self, row: u32) -> Tile {
        Tile::home_of(&self.rel_bbox(row), self.r_id[row as usize])
    }

    /// Whether member `m` carries at least one coordinate. A member that
    /// does not cannot be found from a position, so it is listed in the
    /// file's table of dangling references.
    pub fn member_has_geom(&self, m: usize) -> bool {
        self.g_lon[self.m_geom[m].range()].iter().any(|&x| x != NO_COORD)
    }

    pub fn rel_rings(&self, row: u32) -> &[u32] {
        &self.ring[self.r_ring[row as usize].range()]
    }

    /// Estimated stored bytes of a row; block sizes are bounded in this unit.
    #[inline]
    pub fn node_weight(&self, row: u32) -> u32 {
        8 + 6 * self.n_tag[row as usize].len
    }
    #[inline]
    pub fn way_weight(&self, row: u32) -> u32 {
        12 + 6 * self.w_ref[row as usize].len + 4 * self.w_tag[row as usize].len
    }
    pub fn rel_weight(&self, row: u32) -> u32 {
        let mut w = 16 + 4 * self.r_tag[row as usize].len;
        for m in self.r_mem[row as usize].range() {
            w += 4 + 4 * self.m_geom[m].len;
        }
        w
    }

    // ---- copying rows between batches ----------------------------------

    pub fn copy_node(&mut self, src: &Batch, row: u32, map: &mut impl StrMap) -> u32 {
        let r = row as usize;
        let mut meta = src.n_meta[r];
        meta.user = map.map(src, self, meta.user);
        let out = self.push_node(src.n_id[r], src.n_lon[r], src.n_lat[r], meta);
        for i in src.n_tag[r].range() {
            let k = map.map(src, self, src.nt_key[i]);
            let v = map.map(src, self, src.nt_val[i]);
            self.push_node_tag(k, v);
        }
        out
    }

    pub fn copy_way(&mut self, src: &Batch, row: u32, map: &mut impl StrMap) -> u32 {
        let r = row as usize;
        let mut meta = src.w_meta[r];
        meta.user = map.map(src, self, meta.user);
        let out = self.push_way(src.w_id[r], meta);
        for i in src.w_tag[r].range() {
            let k = map.map(src, self, src.wt_key[i]);
            let v = map.map(src, self, src.wt_val[i]);
            self.push_way_tag(k, v);
        }
        let rg = src.w_ref[r].range();
        self.wr_id.extend_from_slice(&src.wr_id[rg.clone()]);
        self.wr_lon.extend_from_slice(&src.wr_lon[rg.clone()]);
        self.wr_lat.extend_from_slice(&src.wr_lat[rg.clone()]);
        if let Some(s) = self.w_ref.last_mut() {
            s.len = rg.len() as u32;
        }
        out
    }

    pub fn copy_rel(&mut self, src: &Batch, row: u32, map: &mut impl StrMap) -> u32 {
        let r = row as usize;
        let mut meta = src.r_meta[r];
        meta.user = map.map(src, self, meta.user);
        let out = self.push_rel(src.r_id[r], meta);
        for i in src.r_tag[r].range() {
            let k = map.map(src, self, src.rt_key[i]);
            let v = map.map(src, self, src.rt_val[i]);
            self.push_rel_tag(k, v);
        }
        for m in src.r_mem[r].range() {
            let role = map.map(src, self, src.m_role[m]);
            self.push_member(src.m_type[m], src.m_ref[m], role);
            let g = src.m_geom[m].range();
            self.g_lon.extend_from_slice(&src.g_lon[g.clone()]);
            self.g_lat.extend_from_slice(&src.g_lat[g.clone()]);
            if let Some(s) = self.m_geom.last_mut() {
                s.len = g.len() as u32;
            }
        }
        let words: Vec<u32> = src.ring[src.r_ring[r].range()].to_vec();
        self.set_rings(&words);
        out
    }
}

/// Translation of string ids from one batch to another.
pub trait StrMap {
    fn map(&mut self, src: &Batch, dst: &mut Batch, sid: u32) -> u32;
}

/// Interns every string it is asked for, remembering only the last one.
/// Right when few rows are copied between a given pair of batches. Must be
/// reset when either batch changes.
#[derive(Default)]
pub struct Intern {
    last: (u32, u32),
}

impl Intern {
    pub fn reset(&mut self) {
        self.last = (0, 0);
    }
}

impl StrMap for Intern {
    #[inline]
    fn map(&mut self, src: &Batch, dst: &mut Batch, sid: u32) -> u32 {
        if sid == 0 {
            return 0;
        }
        if sid == self.last.0 {
            return self.last.1;
        }
        let id = dst.strings.intern(src.strings.get(sid));
        self.last = (sid, id);
        id
    }
}

/// Translation table filled on demand. Right when many rows are copied
/// between one pair of batches.
#[derive(Default)]
pub struct SidMap {
    map: Vec<u32>,
}

impl SidMap {
    pub fn new() -> Self {
        SidMap::default()
    }
    pub fn reset(&mut self) {
        self.map.clear();
    }
}

impl StrMap for SidMap {
    #[inline]
    fn map(&mut self, src: &Batch, dst: &mut Batch, sid: u32) -> u32 {
        if sid == 0 {
            return 0;
        }
        let i = sid as usize;
        if i >= self.map.len() {
            self.map.resize(src.strings.len().max(i + 1), u32::MAX);
        }
        let m = self.map[i];
        if m != u32::MAX {
            return m;
        }
        let id = dst.strings.intern(src.strings.get(sid));
        self.map[i] = id;
        id
    }
}

/// Bounding box helper for coordinate slices that may hold `NO_COORD`.
pub fn first_valid(lons: &[i32], lats: &[i32]) -> Option<(i32, i32)> {
    lons.iter()
        .zip(lats)
        .find(|(&x, _)| x != NO_COORD)
        .map(|(&x, &y)| (x, y))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strings_intern() {
        let mut s = Strings::new();
        assert_eq!(s.intern(b""), 0);
        let a = s.push_raw(b"highway");
        let b = s.push_raw(b"residential");
        assert_eq!(s.intern(b"highway"), a);
        assert_eq!(s.intern(b"residential"), b);
        let mut ids = Vec::new();
        for i in 0..1000 {
            ids.push(s.intern(format!("k{i}").as_bytes()));
        }
        for (i, id) in ids.iter().enumerate() {
            assert_eq!(s.intern(format!("k{i}").as_bytes()), *id);
            assert_eq!(s.get(*id), format!("k{i}").as_bytes());
        }
    }
}
