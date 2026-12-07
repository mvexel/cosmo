//! Full reads: counting scans (the read benchmark) and order-independent
//! digests used to compare a Mosaic file with a PBF element by element.

use crate::batch::Batch;
use crate::block::{Decoder, M_ALL};
use crate::pbf::PbfIndex;
use crate::store::Store;
use anyhow::Result;
use osmpbf::RelMemberType;
use rayon::prelude::*;
use std::path::Path;
use xxhash_rust::xxh3::xxh3_128;

/// What a counting scan touches. Every decoded value is folded into `sum`
/// so the work cannot be optimized away and two readers can be compared.
#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
pub struct Totals {
    pub nodes: u64,
    pub ways: u64,
    pub rels: u64,
    pub tags: u64,
    pub refs: u64,
    pub members: u64,
    pub vertices: u64,
    pub sum: u64,
}

impl Totals {
    pub fn add(&mut self, o: &Totals) {
        self.nodes += o.nodes;
        self.ways += o.ways;
        self.rels += o.rels;
        self.tags += o.tags;
        self.refs += o.refs;
        self.members += o.members;
        self.vertices += o.vertices;
        self.sum = self.sum.wrapping_add(o.sum);
    }
}

fn totals_of(b: &Batch) -> Totals {
    let mut t = Totals {
        nodes: b.n_id.len() as u64,
        ways: b.w_id.len() as u64,
        rels: b.r_id.len() as u64,
        tags: (b.nt_key.len() + b.wt_key.len() + b.rt_key.len()) as u64,
        refs: b.wr_id.len() as u64,
        members: b.m_ref.len() as u64,
        vertices: b.g_lon.len() as u64,
        sum: 0,
    };
    let mut s = 0u64;
    for i in 0..b.n_id.len() {
        s = s
            .wrapping_add(b.n_id[i] as u64)
            .wrapping_add(b.n_lon[i] as u64)
            .wrapping_add(b.n_lat[i] as u64)
            .wrapping_add(b.n_meta[i].version as u64)
            .wrapping_add(b.n_meta[i].ts as u64)
            .wrapping_add(b.n_meta[i].cs as u64)
            .wrapping_add(b.n_meta[i].uid as u64);
    }
    for i in 0..b.w_id.len() {
        s = s
            .wrapping_add(b.w_id[i] as u64)
            .wrapping_add(b.w_meta[i].version as u64)
            .wrapping_add(b.w_meta[i].ts as u64)
            .wrapping_add(b.w_meta[i].cs as u64)
            .wrapping_add(b.w_meta[i].uid as u64);
    }
    for i in 0..b.wr_id.len() {
        s = s
            .wrapping_add(b.wr_id[i] as u64)
            .wrapping_add(b.wr_lon[i] as u64)
            .wrapping_add(b.wr_lat[i] as u64);
    }
    for i in 0..b.r_id.len() {
        s = s
            .wrapping_add(b.r_id[i] as u64)
            .wrapping_add(b.r_meta[i].version as u64)
            .wrapping_add(b.r_meta[i].ts as u64)
            .wrapping_add(b.r_meta[i].cs as u64)
            .wrapping_add(b.r_meta[i].uid as u64);
    }
    for i in 0..b.m_ref.len() {
        s = s
            .wrapping_add(b.m_ref[i] as u64)
            .wrapping_add(b.m_type[i] as u64);
    }
    for i in 0..b.g_lon.len() {
        s = s
            .wrapping_add(b.g_lon[i] as u64)
            .wrapping_add(b.g_lat[i] as u64);
    }
    // Tags and names: the bytes of every string reference are touched.
    let mut bytes = 0u64;
    for col in [
        &b.nt_key, &b.nt_val, &b.wt_key, &b.wt_val, &b.rt_key, &b.rt_val, &b.m_role,
    ] {
        for &sid in col.iter() {
            bytes += b.strings.get(sid).len() as u64;
        }
    }
    for m in b.n_meta.iter().chain(&b.w_meta).chain(&b.r_meta) {
        bytes += b.strings.get(m.user).len() as u64;
    }
    t.sum = s.wrapping_add(bytes);
    t
}

/// Decode every block (the frames in `mask`) on all threads.
pub fn scan(store: &Store, mask: u32) -> Result<Totals> {
    let blocks: Vec<_> = store.dir.iter().collect();
    blocks
        .par_iter()
        .map_init(
            || (Decoder::new(), Batch::new()),
            |(dec, batch), (_, ext)| -> Result<Totals> {
                let dec = dec.as_mut().map_err(|e| anyhow::anyhow!("{e}"))?;
                batch.clear();
                dec.decode(store.slice(*ext)?, mask, batch)?;
                Ok(totals_of(batch))
            },
        )
        .try_reduce(Totals::default, |mut a, b| {
            a.add(&b);
            Ok(a)
        })
}

/// What expanding every stored ring recipe yields.
#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
pub struct RingTotals {
    /// Relations that carry a recipe.
    pub relations: u64,
    /// Of those, relations in which every way member is part of a ring.
    pub complete: u64,
    pub rings: u64,
    pub inner: u64,
    pub vertices: u64,
    /// Rings of fewer than four vertices or whose first and last vertex
    /// differ. Must be zero.
    pub open: u64,
    /// One relation with such a ring, if any.
    pub open_example: i64,
}

/// Build the polygon rings of every multipolygon and boundary relation from
/// the relation's own record: only the member and geometry frames of each
/// block are inflated, and no other record is looked up.
pub fn rings(store: &Store) -> Result<RingTotals> {
    use crate::block::{M_GEOM, M_R};
    let blocks: Vec<_> = store.dir.iter().collect();
    blocks
        .par_iter()
        .map_init(
            || (Decoder::new(), Batch::new()),
            |(dec, batch), (_, ext)| -> Result<RingTotals> {
                let dec = dec.as_mut().map_err(|e| anyhow::anyhow!("{e}"))?;
                batch.clear();
                dec.decode(store.slice(*ext)?, M_R | M_GEOM, batch)?;
                let mut t = RingTotals::default();
                for row in 0..batch.r_id.len() as u32 {
                    let words = batch.rel_rings(row);
                    let Some(&head) = words.first() else { continue };
                    t.relations += 1;
                    t.complete += (head & 1 == 0) as u64;
                    for (inner, lons, lats) in crate::rings::expand(batch, row) {
                        t.rings += 1;
                        t.inner += inner as u64;
                        t.vertices += lons.len() as u64;
                        let closed = lons.len() >= 4
                            && lons.first() == lons.last()
                            && lats.first() == lats.last();
                        t.open += !closed as u64;
                        if !closed {
                            t.open_example = batch.r_id[row as usize];
                        }
                    }
                }
                Ok(t)
            },
        )
        .try_reduce(RingTotals::default, |mut a, b| {
            a.relations += b.relations;
            a.complete += b.complete;
            a.rings += b.rings;
            a.inner += b.inner;
            a.vertices += b.vertices;
            a.open += b.open;
            a.open_example = a.open_example.max(b.open_example);
            Ok(a)
        })
}

/// The same totals from a PBF through `osmpbf`, for the read benchmark.
/// Way and relation vertices do not exist in a plain PBF, so `vertices`
/// stays zero and way coordinates are not in the sum.
pub fn scan_pbf(path: &Path) -> Result<Totals> {
    let idx = PbfIndex::open(path)?;
    let parts = idx.unordered(0..idx.blobs.len(), |block| {
        let mut t = Totals::default();
        let mut s = 0u64;
        let mut bytes = 0u64;
        for g in block.groups() {
            for n in g.dense_nodes() {
                t.nodes += 1;
                s = s
                    .wrapping_add(n.id() as u64)
                    .wrapping_add(n.decimicro_lon() as u64)
                    .wrapping_add(n.decimicro_lat() as u64);
                if let Some(i) = n.info() {
                    s = s
                        .wrapping_add(i.version() as u32 as u64)
                        .wrapping_add((i.milli_timestamp() / 1000) as u32 as u64)
                        .wrapping_add(i.changeset() as u32 as u64)
                        .wrapping_add(i.uid() as u32 as u64);
                    bytes += i.user().map(|u| u.len()).unwrap_or(0) as u64;
                }
                for (k, v) in n.tags() {
                    t.tags += 1;
                    bytes += (k.len() + v.len()) as u64;
                }
            }
            for n in g.nodes() {
                t.nodes += 1;
                let i = n.info();
                s = s
                    .wrapping_add(n.id() as u64)
                    .wrapping_add(n.decimicro_lon() as u64)
                    .wrapping_add(n.decimicro_lat() as u64)
                    .wrapping_add(i.version().unwrap_or(0) as u32 as u64)
                    .wrapping_add((i.milli_timestamp().unwrap_or(0) / 1000) as u32 as u64)
                    .wrapping_add(i.changeset().unwrap_or(0) as u32 as u64)
                    .wrapping_add(i.uid().unwrap_or(0) as u32 as u64);
                bytes += i.user().and_then(|u| u.ok()).map(|u| u.len()).unwrap_or(0) as u64;
                for (k, v) in n.tags() {
                    t.tags += 1;
                    bytes += (k.len() + v.len()) as u64;
                }
            }
            for w in g.ways() {
                t.ways += 1;
                let i = w.info();
                s = s
                    .wrapping_add(w.id() as u64)
                    .wrapping_add(i.version().unwrap_or(0) as u32 as u64)
                    .wrapping_add((i.milli_timestamp().unwrap_or(0) / 1000) as u32 as u64)
                    .wrapping_add(i.changeset().unwrap_or(0) as u32 as u64)
                    .wrapping_add(i.uid().unwrap_or(0) as u32 as u64);
                bytes += i.user().and_then(|u| u.ok()).map(|u| u.len()).unwrap_or(0) as u64;
                for r in w.refs() {
                    t.refs += 1;
                    s = s.wrapping_add(r as u64);
                }
                for (k, v) in w.tags() {
                    t.tags += 1;
                    bytes += (k.len() + v.len()) as u64;
                }
            }
            for r in g.relations() {
                t.rels += 1;
                let i = r.info();
                s = s
                    .wrapping_add(r.id() as u64)
                    .wrapping_add(i.version().unwrap_or(0) as u32 as u64)
                    .wrapping_add((i.milli_timestamp().unwrap_or(0) / 1000) as u32 as u64)
                    .wrapping_add(i.changeset().unwrap_or(0) as u32 as u64)
                    .wrapping_add(i.uid().unwrap_or(0) as u32 as u64);
                bytes += i.user().and_then(|u| u.ok()).map(|u| u.len()).unwrap_or(0) as u64;
                for m in r.members() {
                    t.members += 1;
                    let ty = match m.member_type {
                        RelMemberType::Node => 0u64,
                        RelMemberType::Way => 1,
                        RelMemberType::Relation => 2,
                    };
                    s = s.wrapping_add(m.member_id as u64).wrapping_add(ty);
                    bytes += m.role().map(|x| x.len()).unwrap_or(0) as u64;
                }
                for (k, v) in r.tags() {
                    t.tags += 1;
                    bytes += (k.len() + v.len()) as u64;
                }
            }
        }
        t.sum = s.wrapping_add(bytes);
        Ok(t)
    })?;
    let mut t = Totals::default();
    for p in &parts {
        t.add(p);
    }
    Ok(t)
}

/// Order-independent digest of a set of elements: per type a count, a sum
/// and an xor of 128-bit element hashes. Two files with equal digests hold
/// the same elements. `geom` covers way coordinates, where present.
#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
pub struct Digest {
    pub count: [u64; 3],
    pub sum: [u128; 3],
    pub xor: [u128; 3],
    pub geom_ways: u64,
    pub geom_sum: u128,
}

impl Digest {
    pub fn merge(&mut self, o: &Digest) {
        for i in 0..3 {
            self.count[i] += o.count[i];
            self.sum[i] = self.sum[i].wrapping_add(o.sum[i]);
            self.xor[i] ^= o.xor[i];
        }
        self.geom_ways += o.geom_ways;
        self.geom_sum = self.geom_sum.wrapping_add(o.geom_sum);
    }
    fn note(&mut self, ty: usize, buf: &[u8]) -> u128 {
        let h = xxh3_128(buf);
        self.count[ty] += 1;
        self.sum[ty] = self.sum[ty].wrapping_add(h);
        self.xor[ty] ^= h;
        h
    }
}

/// Canonical bytes of an element, shared by both sides of a comparison.
pub struct Canon {
    pub buf: Vec<u8>,
}

impl Canon {
    pub fn new() -> Self {
        Canon { buf: Vec::new() }
    }
    pub fn start(
        &mut self,
        ty: u8,
        id: i64,
        version: u32,
        ts: u32,
        cs: u32,
        uid: u32,
        user: &[u8],
    ) {
        self.buf.clear();
        self.buf.push(ty);
        self.buf.extend_from_slice(&id.to_le_bytes());
        self.buf.extend_from_slice(&version.to_le_bytes());
        self.buf.extend_from_slice(&ts.to_le_bytes());
        self.buf.extend_from_slice(&cs.to_le_bytes());
        self.buf.extend_from_slice(&uid.to_le_bytes());
        self.bytes(user);
    }
    pub fn bytes(&mut self, s: &[u8]) {
        self.buf.extend_from_slice(&(s.len() as u32).to_le_bytes());
        self.buf.extend_from_slice(s);
    }
    pub fn u32(&mut self, v: u32) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }
    pub fn i32(&mut self, v: i32) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }
    pub fn i64(&mut self, v: i64) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }
}

/// Per-element hashes of a batch, optionally collected as (type, id, hash).
pub fn digest_batch(
    b: &Batch,
    c: &mut Canon,
    d: &mut Digest,
    mut each: Option<&mut Vec<(u8, i64, u128)>>,
) {
    for r in 0..b.n_id.len() {
        let m = b.n_meta[r];
        c.start(
            0,
            b.n_id[r],
            m.version,
            m.ts,
            m.cs,
            m.uid,
            b.strings.get(m.user),
        );
        c.u32(b.n_tag[r].len);
        for i in b.n_tag[r].range() {
            c.bytes(b.strings.get(b.nt_key[i]));
            c.bytes(b.strings.get(b.nt_val[i]));
        }
        c.i32(b.n_lon[r]);
        c.i32(b.n_lat[r]);
        let h = d.note(0, &c.buf);
        if let Some(v) = each.as_deref_mut() {
            v.push((0, b.n_id[r], h));
        }
    }
    for r in 0..b.w_id.len() {
        let m = b.w_meta[r];
        c.start(
            1,
            b.w_id[r],
            m.version,
            m.ts,
            m.cs,
            m.uid,
            b.strings.get(m.user),
        );
        c.u32(b.w_tag[r].len);
        for i in b.w_tag[r].range() {
            c.bytes(b.strings.get(b.wt_key[i]));
            c.bytes(b.strings.get(b.wt_val[i]));
        }
        c.u32(b.w_ref[r].len);
        for &id in b.way_refs(r as u32) {
            c.i64(id);
        }
        let h = d.note(1, &c.buf);
        if let Some(v) = each.as_deref_mut() {
            v.push((1, b.w_id[r], h));
        }
        // Geometry digest: id and coordinates.
        c.buf.clear();
        c.buf.push(9);
        c.i64(b.w_id[r]);
        for (&x, &y) in b.way_lons(r as u32).iter().zip(b.way_lats(r as u32)) {
            c.i32(x);
            c.i32(y);
        }
        d.geom_ways += 1;
        d.geom_sum = d.geom_sum.wrapping_add(xxh3_128(&c.buf));
    }
    for r in 0..b.r_id.len() {
        let m = b.r_meta[r];
        c.start(
            2,
            b.r_id[r],
            m.version,
            m.ts,
            m.cs,
            m.uid,
            b.strings.get(m.user),
        );
        c.u32(b.r_tag[r].len);
        for i in b.r_tag[r].range() {
            c.bytes(b.strings.get(b.rt_key[i]));
            c.bytes(b.strings.get(b.rt_val[i]));
        }
        c.u32(b.r_mem[r].len);
        for i in b.r_mem[r].range() {
            c.buf.push(b.m_type[i]);
            c.i64(b.m_ref[i]);
            c.bytes(b.strings.get(b.m_role[i]));
        }
        let h = d.note(2, &c.buf);
        if let Some(v) = each.as_deref_mut() {
            v.push((2, b.r_id[r], h));
        }
    }
}

pub fn digest_mosaic(store: &Store, list: bool) -> Result<(Digest, Vec<(u8, i64, u128)>)> {
    let blocks: Vec<_> = store.dir.iter().collect();
    let parts: Vec<Result<(Digest, Vec<(u8, i64, u128)>)>> = blocks
        .par_iter()
        .map_init(
            || (Decoder::new(), Batch::new(), Canon::new()),
            |(dec, batch, canon), (_, ext)| {
                let dec = dec.as_mut().map_err(|e| anyhow::anyhow!("{e}"))?;
                batch.clear();
                dec.decode(store.slice(*ext)?, M_ALL, batch)?;
                let mut d = Digest::default();
                let mut v = Vec::new();
                digest_batch(batch, canon, &mut d, if list { Some(&mut v) } else { None });
                Ok((d, v))
            },
        )
        .collect();
    let mut d = Digest::default();
    let mut all = Vec::new();
    for p in parts {
        let (pd, pv) = p?;
        d.merge(&pd);
        all.extend(pv);
    }
    Ok((d, all))
}

pub fn digest_pbf(path: &Path, list: bool) -> Result<(Digest, Vec<(u8, i64, u128)>)> {
    let idx = PbfIndex::open(path)?;
    let parts = idx.unordered(0..idx.blobs.len(), |block| {
        let mut d = Digest::default();
        let mut v = Vec::new();
        let mut c = Canon::new();
        let mut note = |d: &mut Digest, ty: usize, id: i64, c: &Canon| {
            let h = d.note(ty, &c.buf);
            if list {
                v.push((ty as u8, id, h));
            }
        };
        for g in block.groups() {
            for n in g.dense_nodes() {
                match n.info() {
                    Some(i) => c.start(
                        0,
                        n.id(),
                        i.version() as u32,
                        (i.milli_timestamp() / 1000) as u32,
                        i.changeset() as u32,
                        i.uid() as u32,
                        i.user().unwrap_or("").as_bytes(),
                    ),
                    None => c.start(0, n.id(), 0, 0, 0, 0, b""),
                }
                c.u32(n.tags().count() as u32);
                for (k, v) in n.tags() {
                    c.bytes(k.as_bytes());
                    c.bytes(v.as_bytes());
                }
                c.i32(n.decimicro_lon());
                c.i32(n.decimicro_lat());
                note(&mut d, 0, n.id(), &c);
            }
            for n in g.nodes() {
                let i = n.info();
                c.start(
                    0,
                    n.id(),
                    i.version().unwrap_or(0) as u32,
                    (i.milli_timestamp().unwrap_or(0) / 1000) as u32,
                    i.changeset().unwrap_or(0) as u32,
                    i.uid().unwrap_or(0) as u32,
                    i.user().and_then(|u| u.ok()).unwrap_or("").as_bytes(),
                );
                c.u32(n.tags().count() as u32);
                for (k, v) in n.tags() {
                    c.bytes(k.as_bytes());
                    c.bytes(v.as_bytes());
                }
                c.i32(n.decimicro_lon());
                c.i32(n.decimicro_lat());
                note(&mut d, 0, n.id(), &c);
            }
            for w in g.ways() {
                let i = w.info();
                c.start(
                    1,
                    w.id(),
                    i.version().unwrap_or(0) as u32,
                    (i.milli_timestamp().unwrap_or(0) / 1000) as u32,
                    i.changeset().unwrap_or(0) as u32,
                    i.uid().unwrap_or(0) as u32,
                    i.user().and_then(|u| u.ok()).unwrap_or("").as_bytes(),
                );
                c.u32(w.tags().count() as u32);
                for (k, v) in w.tags() {
                    c.bytes(k.as_bytes());
                    c.bytes(v.as_bytes());
                }
                c.u32(w.refs().count() as u32);
                for r in w.refs() {
                    c.i64(r);
                }
                note(&mut d, 1, w.id(), &c);
                // Present only in files written with locations on ways.
                let mut locs = w.node_locations().peekable();
                if locs.peek().is_some() {
                    c.buf.clear();
                    c.buf.push(9);
                    c.i64(w.id());
                    for l in locs {
                        c.i32(l.decimicro_lon());
                        c.i32(l.decimicro_lat());
                    }
                    d.geom_ways += 1;
                    d.geom_sum = d.geom_sum.wrapping_add(xxh3_128(&c.buf));
                }
            }
            for r in g.relations() {
                let i = r.info();
                c.start(
                    2,
                    r.id(),
                    i.version().unwrap_or(0) as u32,
                    (i.milli_timestamp().unwrap_or(0) / 1000) as u32,
                    i.changeset().unwrap_or(0) as u32,
                    i.uid().unwrap_or(0) as u32,
                    i.user().and_then(|u| u.ok()).unwrap_or("").as_bytes(),
                );
                c.u32(r.tags().count() as u32);
                for (k, v) in r.tags() {
                    c.bytes(k.as_bytes());
                    c.bytes(v.as_bytes());
                }
                c.u32(r.members().count() as u32);
                for m in r.members() {
                    c.buf.push(match m.member_type {
                        RelMemberType::Node => 0,
                        RelMemberType::Way => 1,
                        RelMemberType::Relation => 2,
                    });
                    c.i64(m.member_id);
                    c.bytes(m.role().unwrap_or("").as_bytes());
                }
                note(&mut d, 2, r.id(), &c);
            }
        }
        Ok((d, v))
    })?;
    let mut d = Digest::default();
    let mut all = Vec::new();
    for (pd, pv) in parts {
        d.merge(&pd);
        all.extend(pv);
    }
    Ok((d, all))
}

/// Compare two element lists; prints the first differences and returns the
/// number of elements that differ.
pub fn diff_lists(mut a: Vec<(u8, i64, u128)>, mut b: Vec<(u8, i64, u128)>, show: usize) -> u64 {
    a.par_sort_unstable();
    b.par_sort_unstable();
    let (mut i, mut j, mut n) = (0, 0, 0u64);
    let name = ["node", "way", "relation"];
    while i < a.len() || j < b.len() {
        let ka = a.get(i).map(|x| (x.0, x.1));
        let kb = b.get(j).map(|x| (x.0, x.1));
        let msg = match (ka, kb) {
            (Some(x), Some(y)) if x == y => {
                let same = a[i].2 == b[j].2;
                i += 1;
                j += 1;
                if same {
                    continue;
                }
                format!("{} {} differs", name[x.0 as usize], x.1)
            }
            (Some(x), Some(y)) if x < y => {
                i += 1;
                format!("{} {} only in the first", name[x.0 as usize], x.1)
            }
            (Some(x), None) => {
                i += 1;
                format!("{} {} only in the first", name[x.0 as usize], x.1)
            }
            (_, Some(y)) => {
                j += 1;
                format!("{} {} only in the second", name[y.0 as usize], y.1)
            }
            (None, None) => break,
        };
        if (n as usize) < show {
            println!("  {msg}");
        }
        n += 1;
    }
    n
}
