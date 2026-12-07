//! Writing PBF: a minimal encoder, and a sink that takes elements in any
//! order from any thread and writes a PBF sorted by type and ID.
//!
//! The sink buckets elements by type and ID range into scratch storage, then
//! writes the buckets in order, so memory is bounded by one bucket per
//! thread whatever the output size.

use crate::batch::{Batch, Intern};
use crate::spill::{Spill, Workers};
use anyhow::{Context, Result};
use flate2::write::ZlibEncoder;
use flate2::Compression;
use rayon::prelude::*;
use std::collections::HashMap;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;

fn pv(buf: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        buf.push((v as u8) | 0x80);
        v >>= 7;
    }
    buf.push(v as u8);
}

fn zz(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

fn key(buf: &mut Vec<u8>, field: u32, wire: u32) {
    pv(buf, ((field << 3) | wire) as u64);
}

fn field_bytes(buf: &mut Vec<u8>, field: u32, b: &[u8]) {
    key(buf, field, 2);
    pv(buf, b.len() as u64);
    buf.extend_from_slice(b);
}

fn field_varint(buf: &mut Vec<u8>, field: u32, v: u64) {
    key(buf, field, 0);
    pv(buf, v);
}

/// Block-local string table; index 0 is the empty string.
struct Table {
    map: HashMap<u32, u32>,
    order: Vec<u32>,
}

impl Table {
    fn new() -> Self {
        Table {
            map: HashMap::new(),
            order: vec![0],
        }
    }
    fn get(&mut self, sid: u32) -> u32 {
        if sid == 0 {
            return 0;
        }
        let next = self.order.len() as u32;
        let e = *self.map.entry(sid).or_insert(next);
        if e == next {
            self.order.push(sid);
        }
        e
    }
    fn encode(&self, b: &Batch) -> Vec<u8> {
        let mut out = Vec::new();
        for &sid in &self.order {
            field_bytes(&mut out, 1, b.strings.get(sid));
        }
        out
    }
}

fn info(buf: &mut Vec<u8>, m: &crate::batch::Meta, user: u32) {
    let mut i = Vec::with_capacity(24);
    field_varint(&mut i, 1, m.version as i32 as i64 as u64);
    field_varint(&mut i, 2, m.ts as u64);
    field_varint(&mut i, 3, m.cs as u64);
    field_varint(&mut i, 4, m.uid as i32 as i64 as u64);
    field_varint(&mut i, 5, user as u64);
    field_bytes(buf, 4, &i);
}

/// One PrimitiveBlock holding the given rows of one element type.
fn primitive_block(b: &Batch, kind: u8, rows: &[u32]) -> Vec<u8> {
    let mut st = Table::new();
    let mut group = Vec::new();
    match kind {
        0 => {
            let (mut ids, mut lats, mut lons, mut kv) =
                (Vec::new(), Vec::new(), Vec::new(), Vec::new());
            let (mut ver, mut ts, mut cs, mut uid, mut usr) =
                (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
            let (mut pid, mut plat, mut plon, mut pts, mut pcs, mut puid, mut pusr) =
                (0i64, 0i64, 0i64, 0i64, 0i64, 0i64, 0i64);
            let mut any_tags = false;
            for &r in rows {
                let r = r as usize;
                pv(&mut ids, zz(b.n_id[r] - pid));
                pid = b.n_id[r];
                pv(&mut lats, zz(b.n_lat[r] as i64 - plat));
                plat = b.n_lat[r] as i64;
                pv(&mut lons, zz(b.n_lon[r] as i64 - plon));
                plon = b.n_lon[r] as i64;
                for i in b.n_tag[r].range() {
                    pv(&mut kv, st.get(b.nt_key[i]) as u64);
                    pv(&mut kv, st.get(b.nt_val[i]) as u64);
                    any_tags = true;
                }
                pv(&mut kv, 0);
                let m = &b.n_meta[r];
                pv(&mut ver, m.version as i32 as i64 as u64);
                pv(&mut ts, zz(m.ts as i64 - pts));
                pts = m.ts as i64;
                pv(&mut cs, zz(m.cs as i64 - pcs));
                pcs = m.cs as i64;
                pv(&mut uid, zz(m.uid as i32 as i64 - puid));
                puid = m.uid as i32 as i64;
                let u = st.get(m.user) as i64;
                pv(&mut usr, zz(u - pusr));
                pusr = u;
            }
            let mut di = Vec::new();
            field_bytes(&mut di, 1, &ver);
            field_bytes(&mut di, 2, &ts);
            field_bytes(&mut di, 3, &cs);
            field_bytes(&mut di, 4, &uid);
            field_bytes(&mut di, 5, &usr);
            let mut dense = Vec::new();
            field_bytes(&mut dense, 1, &ids);
            field_bytes(&mut dense, 5, &di);
            field_bytes(&mut dense, 8, &lats);
            field_bytes(&mut dense, 9, &lons);
            if any_tags {
                field_bytes(&mut dense, 10, &kv);
            }
            field_bytes(&mut group, 2, &dense);
        }
        1 => {
            for &r in rows {
                let ru = r as usize;
                let mut w = Vec::new();
                field_varint(&mut w, 1, b.w_id[ru] as u64);
                let (mut ks, mut vs) = (Vec::new(), Vec::new());
                for i in b.w_tag[ru].range() {
                    pv(&mut ks, st.get(b.wt_key[i]) as u64);
                    pv(&mut vs, st.get(b.wt_val[i]) as u64);
                }
                if !ks.is_empty() {
                    field_bytes(&mut w, 2, &ks);
                    field_bytes(&mut w, 3, &vs);
                }
                let user = st.get(b.w_meta[ru].user);
                info(&mut w, &b.w_meta[ru], user);
                let mut refs = Vec::new();
                let mut p = 0i64;
                for &id in b.way_refs(r) {
                    pv(&mut refs, zz(id - p));
                    p = id;
                }
                if !refs.is_empty() {
                    field_bytes(&mut w, 8, &refs);
                }
                field_bytes(&mut group, 3, &w);
            }
        }
        _ => {
            for &r in rows {
                let ru = r as usize;
                let mut m = Vec::new();
                field_varint(&mut m, 1, b.r_id[ru] as u64);
                let (mut ks, mut vs) = (Vec::new(), Vec::new());
                for i in b.r_tag[ru].range() {
                    pv(&mut ks, st.get(b.rt_key[i]) as u64);
                    pv(&mut vs, st.get(b.rt_val[i]) as u64);
                }
                if !ks.is_empty() {
                    field_bytes(&mut m, 2, &ks);
                    field_bytes(&mut m, 3, &vs);
                }
                let user = st.get(b.r_meta[ru].user);
                info(&mut m, &b.r_meta[ru], user);
                let (mut roles, mut ids, mut types) = (Vec::new(), Vec::new(), Vec::new());
                let mut p = 0i64;
                for i in b.r_mem[ru].range() {
                    pv(&mut roles, st.get(b.m_role[i]) as u64);
                    pv(&mut ids, zz(b.m_ref[i] - p));
                    p = b.m_ref[i];
                    pv(&mut types, b.m_type[i] as u64);
                }
                if !ids.is_empty() {
                    field_bytes(&mut m, 8, &roles);
                    field_bytes(&mut m, 9, &ids);
                    field_bytes(&mut m, 10, &types);
                }
                field_bytes(&mut group, 4, &m);
            }
        }
    }
    let mut block = Vec::with_capacity(group.len() + 1024);
    field_bytes(&mut block, 1, &st.encode(b));
    field_bytes(&mut block, 2, &group);
    block
}

/// A framed blob: length, BlobHeader, Blob with zlib data.
fn blob(ty: &str, raw: &[u8]) -> Result<Vec<u8>> {
    let mut z = ZlibEncoder::new(Vec::with_capacity(raw.len() / 3 + 64), Compression::new(6));
    z.write_all(raw).context("zlib")?;
    let zdata = z.finish().context("zlib")?;
    let mut body = Vec::with_capacity(zdata.len() + 16);
    field_varint(&mut body, 2, raw.len() as u64);
    field_bytes(&mut body, 3, &zdata);
    let mut head = Vec::new();
    field_bytes(&mut head, 1, ty.as_bytes());
    field_varint(&mut head, 3, body.len() as u64);
    let mut out = Vec::with_capacity(body.len() + head.len() + 4);
    out.extend_from_slice(&(head.len() as u32).to_be_bytes());
    out.extend_from_slice(&head);
    out.extend_from_slice(&body);
    Ok(out)
}

fn header_blob() -> Result<Vec<u8>> {
    let mut h = Vec::new();
    field_bytes(&mut h, 4, b"OsmSchema-V0.6");
    field_bytes(&mut h, 4, b"DenseNodes");
    field_bytes(&mut h, 5, b"Sort.Type_then_ID");
    field_bytes(&mut h, 16, b"mosaic-prototype");
    blob("OSMHeader", &h)
}

/// IDs per bucket: 2^24. Buckets are what the final pass holds in memory.
const BUCKET_SHIFT: u32 = 24;
const ENTITIES_PER_BLOCK: usize = 8000;

pub struct PbfSink {
    spill: Spill,
    workers: Workers,
    limit: usize,
}

impl PbfSink {
    pub fn new(tmp: &Path) -> Result<PbfSink> {
        Ok(PbfSink {
            spill: Spill::create(tmp, "pbfsink")?,
            workers: Workers::new(2 << 30)?,
            limit: 512 << 10,
        })
    }

    /// Add rows of `src`. Callable from any thread.
    pub fn add(&self, src: &Batch, nodes: &[u32], ways: &[u32], rels: &[u32]) -> Result<()> {
        if nodes.is_empty() && ways.is_empty() && rels.is_empty() {
            return Ok(());
        }
        let mut w = self.workers.get()?;
        let mut map = Intern::default();
        let mut last = usize::MAX;
        for &r in nodes {
            let i = w.slot(src.n_id[r as usize] as u64 >> BUCKET_SHIFT);
            if i != last {
                map.reset();
                last = i;
            }
            w.batches[i].copy_node(src, r, &mut map);
        }
        for &r in ways {
            let i = w.slot((1 << 48) | (src.w_id[r as usize] as u64 >> BUCKET_SHIFT));
            if i != last {
                map.reset();
                last = i;
            }
            w.batches[i].copy_way(src, r, &mut map);
        }
        for &r in rels {
            let i = w.slot((2 << 48) | (src.r_id[r as usize] as u64 >> BUCKET_SHIFT));
            if i != last {
                map.reset();
                last = i;
            }
            w.batches[i].copy_rel(src, r, &mut map);
        }
        w.after_block(self.limit, &self.spill)
    }

    /// Write the PBF. Returns the element counts; an element added more
    /// than once is written once.
    pub fn finish(self, out: &Path) -> Result<[u64; 3]> {
        self.workers.flush_all(&self.spill)?;
        let (_, parts) = self.spill.take_index()?;
        let mut f = BufWriter::with_capacity(
            1 << 20,
            File::create(out).with_context(|| format!("create {}", out.display()))?,
        );
        f.write_all(&header_blob()?).context("write header")?;
        let mut counts = [0u64; 3];
        let threads = rayon::current_num_threads().max(1);
        for group in parts.chunks(threads) {
            let outs: Vec<Result<(usize, u64, Vec<Vec<u8>>)>> = group
                .par_iter()
                .map(|(key, chunks)| {
                    let kind = (key >> 48) as u8;
                    let mut b = Batch::new();
                    self.spill.load(chunks, &mut b)?;
                    let ids: &[i64] = match kind {
                        0 => &b.n_id,
                        1 => &b.w_id,
                        _ => &b.r_id,
                    };
                    let mut rows: Vec<u32> = (0..ids.len() as u32).collect();
                    rows.sort_unstable_by_key(|&r| ids[r as usize]);
                    rows.dedup_by_key(|r| ids[*r as usize]);
                    let blobs = rows
                        .chunks(ENTITIES_PER_BLOCK)
                        .map(|c| blob("OSMData", &primitive_block(&b, kind, c)))
                        .collect::<Result<Vec<_>>>()?;
                    Ok((kind as usize, rows.len() as u64, blobs))
                })
                .collect();
            for o in outs {
                let (kind, n, blobs) = o?;
                counts[kind] += n;
                for bl in blobs {
                    f.write_all(&bl).context("write blob")?;
                }
            }
        }
        f.flush().context("flush")?;
        Ok(counts)
    }
}
