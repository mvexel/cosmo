//! Block codec.
//!
//! A block holds the elements of one tile subtree. It is a short header and
//! up to sixteen independently compressed frames, one per column group, so
//! a reader inflates only what it needs: a geometry consumer skips the
//! untagged nodes and all metadata, the update path scans way refs and
//! relation members without touching coordinates or tags.
//!
//! Inside a frame every column is a run of LEB128 varints, delta coded where
//! values are correlated, and the frame is zstd compressed.

use crate::batch::{Batch, Meta, Span, MEMBER_NODE, MEMBER_REL, MEMBER_WAY};
use crate::tile::BBox;
use crate::varint::{put_i, put_u, Rd};
use anyhow::{bail, Context, Result};

pub const F_STR: usize = 0;
pub const F_NT: usize = 1;
pub const F_NT_TAGS: usize = 2;
pub const F_NT_META: usize = 3;
pub const F_NU: usize = 4;
pub const F_NU_META: usize = 5;
pub const F_W: usize = 6;
pub const F_W_REFS: usize = 7;
pub const F_W_GEOM: usize = 8;
pub const F_W_TAGS: usize = 9;
pub const F_W_META: usize = 10;
pub const F_R: usize = 11;
pub const F_R_GEOM: usize = 12;
pub const F_R_TAGS: usize = 13;
pub const F_R_META: usize = 14;
/// Bounding box of every relation. Stored first in the block, so a reader
/// looking for relations in an area decides from the block's first bytes
/// whether to inflate anything else.
pub const F_R_BOX: usize = 15;
pub const NFRAMES: usize = 16;

pub const FRAME_NAMES: [&str; NFRAMES] = [
    "strings",
    "tagged nodes",
    "tagged node tags",
    "tagged node meta",
    "untagged nodes",
    "untagged node meta",
    "way ids",
    "way node refs",
    "way coords",
    "way tags",
    "way meta",
    "relation members",
    "relation geometry",
    "relation tags",
    "relation meta",
    "relation boxes",
];

/// What to decode.
pub const M_NT: u32 = 1;
pub const M_NU: u32 = 2;
pub const M_W: u32 = 4;
pub const M_R: u32 = 8;
pub const M_TAGS: u32 = 16;
pub const M_META: u32 = 32;
pub const M_GEOM: u32 = 64;
/// Node IDs of way vertices. Without it they decode as zero.
pub const M_REFS: u32 = 128;
pub const M_ALL: u32 = 255;

const BLOCK_VERSION: u8 = 1;

pub struct Encoder {
    cctx: zstd::bulk::Compressor<'static>,
    local: Vec<u32>,
    count: Vec<u32>,
    used: Vec<u32>,
    raw: Vec<u8>,
    payload: Vec<u8>,
    table: Vec<(u8, u32, u32)>,
    nt: Vec<u32>,
    nu: Vec<u32>,
    /// Stored bytes per frame kind, accumulated over every block encoded.
    pub frame_bytes: [u64; NFRAMES],
    pub frame_raw: [u64; NFRAMES],
}

impl Encoder {
    pub fn new(level: i32) -> Result<Self> {
        Ok(Encoder {
            cctx: zstd::bulk::Compressor::new(level).context("zstd compressor")?,
            local: Vec::new(),
            count: Vec::new(),
            used: Vec::new(),
            raw: Vec::new(),
            payload: Vec::new(),
            table: Vec::new(),
            nt: Vec::new(),
            nu: Vec::new(),
            frame_bytes: [0; NFRAMES],
            frame_raw: [0; NFRAMES],
        })
    }

    fn finish_frame(&mut self, id: usize) -> Result<()> {
        if self.raw.is_empty() {
            return Ok(());
        }
        let raw_len = self.raw.len();
        let start = self.payload.len();
        let mut stored = true;
        if raw_len >= 64 {
            let bound = zstd::zstd_safe::compress_bound(raw_len);
            self.payload.resize(start + bound, 0);
            let n = self
                .cctx
                .compress_to_buffer(&self.raw, &mut self.payload[start..])
                .context("zstd compress")?;
            if n < raw_len {
                self.payload.truncate(start + n);
                stored = false;
            } else {
                self.payload.truncate(start);
            }
        }
        if stored {
            self.payload.extend_from_slice(&self.raw);
        }
        let comp_len = if stored {
            0
        } else {
            (self.payload.len() - start) as u32
        };
        self.table.push((id as u8, raw_len as u32, comp_len));
        self.frame_bytes[id] += (self.payload.len() - start) as u64;
        self.frame_raw[id] += raw_len as u64;
        self.raw.clear();
        Ok(())
    }

    #[inline]
    fn bump(&mut self, sid: u32) {
        if sid != 0 {
            let c = &mut self.count[sid as usize];
            if *c == 0 {
                self.used.push(sid);
            }
            *c += 1;
        }
    }

    fn put_meta<'a>(&mut self, metas: impl Iterator<Item = &'a Meta> + Clone) {
        for m in metas.clone() {
            put_u(&mut self.raw, m.version as u64);
        }
        let mut p = 0i64;
        for m in metas.clone() {
            put_i(&mut self.raw, m.ts as i64 - p);
            p = m.ts as i64;
        }
        p = 0;
        for m in metas.clone() {
            put_i(&mut self.raw, m.cs as i64 - p);
            p = m.cs as i64;
        }
        p = 0;
        for m in metas.clone() {
            put_i(&mut self.raw, m.uid as i64 - p);
            p = m.uid as i64;
        }
        p = 0;
        for m in metas {
            let l = self.local[m.user as usize] as i64;
            put_i(&mut self.raw, l - p);
            p = l;
        }
    }

    fn put_tags<'a>(
        &mut self,
        spans: impl Iterator<Item = &'a Span> + Clone,
        keys: &[u32],
        vals: &[u32],
    ) {
        for s in spans.clone() {
            put_u(&mut self.raw, s.len as u64);
        }
        for s in spans.clone() {
            for &k in &keys[s.range()] {
                put_u(&mut self.raw, self.local[k as usize] as u64);
            }
        }
        for s in spans {
            for &v in &vals[s.range()] {
                put_u(&mut self.raw, self.local[v as usize] as u64);
            }
        }
    }

    /// Encode the given rows of `b` as one block appended to `out`. Each row
    /// list must be sorted by element id.
    pub fn encode(
        &mut self,
        b: &Batch,
        nodes: &[u32],
        ways: &[u32],
        rels: &[u32],
        out: &mut Vec<u8>,
    ) -> Result<()> {
        self.payload.clear();
        self.table.clear();
        self.raw.clear();
        self.nt.clear();
        self.nu.clear();
        for &r in nodes {
            if b.n_tag[r as usize].len > 0 {
                self.nt.push(r);
            } else {
                self.nu.push(r);
            }
        }

        // String usage; the most used strings get the smallest ids.
        if self.count.len() < b.strings.len() {
            self.count.resize(b.strings.len(), 0);
            self.local.resize(b.strings.len(), 0);
        }
        self.used.clear();
        for &r in nodes {
            let r = r as usize;
            self.bump(b.n_meta[r].user);
            for i in b.n_tag[r].range() {
                self.bump(b.nt_key[i]);
                self.bump(b.nt_val[i]);
            }
        }
        for &r in ways {
            let r = r as usize;
            self.bump(b.w_meta[r].user);
            for i in b.w_tag[r].range() {
                self.bump(b.wt_key[i]);
                self.bump(b.wt_val[i]);
            }
        }
        for &r in rels {
            let r = r as usize;
            self.bump(b.r_meta[r].user);
            for i in b.r_tag[r].range() {
                self.bump(b.rt_key[i]);
                self.bump(b.rt_val[i]);
            }
            for m in b.r_mem[r].range() {
                self.bump(b.m_role[m]);
            }
        }
        let mut used = std::mem::take(&mut self.used);
        used.sort_unstable_by(|&a, &c| {
            self.count[c as usize]
                .cmp(&self.count[a as usize])
                .then(a.cmp(&c))
        });
        self.local[0] = 0;
        for (i, &sid) in used.iter().enumerate() {
            self.local[sid as usize] = i as u32 + 1;
        }

        // Relation boxes: count; per relation its width plus one, or zero
        // for a relation without coordinates; then height, west and south
        // of the others, west and south as deltas.
        if !rels.is_empty() {
            let boxes: Vec<BBox> = rels.iter().map(|&r| b.rel_bbox(r)).collect();
            put_u(&mut self.raw, boxes.len() as u64);
            for x in &boxes {
                let w = if x.is_empty() {
                    0
                } else {
                    (x.max_lon as i64 - x.min_lon as i64) as u64 + 1
                };
                put_u(&mut self.raw, w);
            }
            for x in boxes.iter().filter(|x| !x.is_empty()) {
                put_u(&mut self.raw, (x.max_lat as i64 - x.min_lat as i64) as u64);
            }
            let mut p = 0i64;
            for x in boxes.iter().filter(|x| !x.is_empty()) {
                put_i(&mut self.raw, x.min_lon as i64 - p);
                p = x.min_lon as i64;
            }
            p = 0;
            for x in boxes.iter().filter(|x| !x.is_empty()) {
                put_i(&mut self.raw, x.min_lat as i64 - p);
                p = x.min_lat as i64;
            }
            self.finish_frame(F_R_BOX)?;
        }
        if !used.is_empty() {
            put_u(&mut self.raw, used.len() as u64);
            for &sid in &used {
                put_u(&mut self.raw, b.strings.get(sid).len() as u64);
            }
            for &sid in &used {
                self.raw.extend_from_slice(b.strings.get(sid));
            }
            self.finish_frame(F_STR)?;
        }

        // Nodes, tagged and untagged apart.
        let nt = std::mem::take(&mut self.nt);
        let nu = std::mem::take(&mut self.nu);
        for (rows, f_core, f_meta) in [(&nt, F_NT, F_NT_META), (&nu, F_NU, F_NU_META)] {
            if rows.is_empty() {
                continue;
            }
            put_u(&mut self.raw, rows.len() as u64);
            let mut p = 0i64;
            for &r in rows.iter() {
                put_i(&mut self.raw, b.n_id[r as usize] - p);
                p = b.n_id[r as usize];
            }
            p = 0;
            for &r in rows.iter() {
                put_i(&mut self.raw, b.n_lon[r as usize] as i64 - p);
                p = b.n_lon[r as usize] as i64;
            }
            p = 0;
            for &r in rows.iter() {
                put_i(&mut self.raw, b.n_lat[r as usize] as i64 - p);
                p = b.n_lat[r as usize] as i64;
            }
            self.finish_frame(f_core)?;
            if f_core == F_NT {
                self.put_tags(
                    rows.iter().map(|&r| &b.n_tag[r as usize]),
                    &b.nt_key,
                    &b.nt_val,
                );
                self.finish_frame(F_NT_TAGS)?;
            }
            self.put_meta(rows.iter().map(|&r| &b.n_meta[r as usize]));
            self.finish_frame(f_meta)?;
        }
        self.nt = nt;
        self.nu = nu;

        if !ways.is_empty() {
            put_u(&mut self.raw, ways.len() as u64);
            let mut p = 0i64;
            for &r in ways {
                put_i(&mut self.raw, b.w_id[r as usize] - p);
                p = b.w_id[r as usize];
            }
            // A closed way stores its repeated last node once.
            for &r in ways {
                let refs = b.way_refs(r);
                let closed = refs.len() >= 2 && refs[0] == refs[refs.len() - 1];
                put_u(&mut self.raw, ((refs.len() as u64) << 1) | closed as u64);
            }
            self.finish_frame(F_W)?;
            p = 0;
            for &r in ways {
                let refs = b.way_refs(r);
                let closed = refs.len() >= 2 && refs[0] == refs[refs.len() - 1];
                let n = refs.len() - closed as usize;
                for &id in &refs[..n] {
                    put_i(&mut self.raw, id - p);
                    p = id;
                }
            }
            self.finish_frame(F_W_REFS)?;

            for col in 0..2 {
                let mut p = 0i64;
                for &r in ways {
                    let refs = b.way_refs(r);
                    let closed = refs.len() >= 2 && refs[0] == refs[refs.len() - 1];
                    let n = refs.len() - closed as usize;
                    let c = if col == 0 {
                        b.way_lons(r)
                    } else {
                        b.way_lats(r)
                    };
                    for &v in &c[..n] {
                        put_i(&mut self.raw, v as i64 - p);
                        p = v as i64;
                    }
                }
            }
            self.finish_frame(F_W_GEOM)?;
            self.put_tags(
                ways.iter().map(|&r| &b.w_tag[r as usize]),
                &b.wt_key,
                &b.wt_val,
            );
            self.finish_frame(F_W_TAGS)?;
            self.put_meta(ways.iter().map(|&r| &b.w_meta[r as usize]));
            self.finish_frame(F_W_META)?;
        }

        if !rels.is_empty() {
            put_u(&mut self.raw, rels.len() as u64);
            let mut p = 0i64;
            for &r in rels {
                put_i(&mut self.raw, b.r_id[r as usize] - p);
                p = b.r_id[r as usize];
            }
            for &r in rels {
                put_u(&mut self.raw, b.r_mem[r as usize].len as u64);
            }
            for &r in rels {
                self.raw
                    .extend_from_slice(&b.m_type[b.r_mem[r as usize].range()]);
            }
            p = 0;
            for &r in rels {
                for &id in &b.m_ref[b.r_mem[r as usize].range()] {
                    put_i(&mut self.raw, id - p);
                    p = id;
                }
            }
            for &r in rels {
                for &role in &b.m_role[b.r_mem[r as usize].range()] {
                    put_u(&mut self.raw, self.local[role as usize] as u64);
                }
            }
            self.finish_frame(F_R)?;

            for &r in rels {
                for m in b.r_mem[r as usize].range() {
                    put_u(&mut self.raw, b.m_geom[m].len as u64);
                }
            }
            for col in 0..2 {
                let mut p = 0i64;
                for &r in rels {
                    for m in b.r_mem[r as usize].range() {
                        let g = b.m_geom[m].range();
                        let c = if col == 0 { &b.g_lon[g] } else { &b.g_lat[g] };
                        for &v in c {
                            put_i(&mut self.raw, v as i64 - p);
                            p = v as i64;
                        }
                    }
                }
            }
            for &r in rels {
                let s = b.r_ring[r as usize];
                put_u(&mut self.raw, s.len as u64);
                for &w in &b.ring[s.range()] {
                    put_u(&mut self.raw, w as u64);
                }
            }
            self.finish_frame(F_R_GEOM)?;
            self.put_tags(
                rels.iter().map(|&r| &b.r_tag[r as usize]),
                &b.rt_key,
                &b.rt_val,
            );
            self.finish_frame(F_R_TAGS)?;
            self.put_meta(rels.iter().map(|&r| &b.r_meta[r as usize]));
            self.finish_frame(F_R_META)?;
        }

        for &sid in &used {
            self.count[sid as usize] = 0;
        }
        used.clear();
        self.used = used;

        out.push(BLOCK_VERSION);
        put_u(out, self.table.len() as u64);
        for &(id, raw_len, comp_len) in &self.table {
            out.push(id);
            put_u(out, raw_len as u64);
            put_u(out, comp_len as u64);
        }
        out.extend_from_slice(&self.payload);
        Ok(())
    }
}

/// Row counts appended by one `decode`.
#[derive(Default, Clone, Copy, Debug)]
pub struct Decoded {
    pub nodes: u32,
    pub ways: u32,
    pub rels: u32,
    /// Bytes of the block that were read: the header and the frames that
    /// were inflated.
    pub bytes: u64,
}

pub struct Decoder {
    dctx: zstd::bulk::Decompressor<'static>,
    bufs: Vec<Vec<u8>>,
    local: Vec<u32>,
    lens: Vec<u32>,
    /// Stored bytes of the frames inflated since the last header.
    inflated: u64,
}

#[derive(Clone, Copy, Default)]
struct FrameRef {
    off: usize,
    raw_len: usize,
    comp_len: usize,
    present: bool,
}

impl Decoder {
    pub fn new() -> Result<Self> {
        Ok(Decoder {
            dctx: zstd::bulk::Decompressor::new().context("zstd decompressor")?,
            bufs: (0..NFRAMES).map(|_| Vec::new()).collect(),
            local: Vec::new(),
            lens: Vec::new(),
            inflated: 0,
        })
    }

    /// Parse a block header: where each frame is.
    fn header(&mut self, data: &[u8]) -> Result<([FrameRef; NFRAMES], usize)> {
        let mut rd = Rd::new(data);
        if rd.get_u8() != BLOCK_VERSION {
            bail!("unknown block version");
        }
        let nframes = rd.get_u() as usize;
        if nframes > NFRAMES {
            bail!("block header: {nframes} frames");
        }
        let mut frames = [FrameRef::default(); NFRAMES];
        let mut order = [0usize; NFRAMES];
        for slot in order.iter_mut().take(nframes) {
            let id = rd.get_u8() as usize;
            let raw_len = rd.get_u() as usize;
            let comp_len = rd.get_u() as usize;
            if id >= NFRAMES || raw_len > (1 << 31) {
                bail!("block header: bad frame");
            }
            frames[id] = FrameRef {
                off: 0,
                raw_len,
                comp_len,
                present: true,
            };
            *slot = id;
        }
        if rd.err {
            bail!("block header truncated");
        }
        let mut off = rd.pos();
        for &id in order.iter().take(nframes) {
            frames[id].off = off;
            let len = if frames[id].comp_len == 0 {
                frames[id].raw_len
            } else {
                frames[id].comp_len
            };
            off = off
                .checked_add(len)
                .filter(|&e| e <= data.len())
                .context("block frame out of bounds")?;
        }
        self.inflated = 0;
        Ok((frames, rd.pos()))
    }

    /// The bounding boxes of a block's relations, in relation order, and
    /// the bytes of the block that were read for them. Nothing else of the
    /// block is inflated.
    pub fn rel_boxes(&mut self, data: &[u8], out: &mut Vec<BBox>) -> Result<u64> {
        out.clear();
        let (frames, head) = self.header(data)?;
        if !frames[F_R_BOX].present {
            if frames[F_R].present {
                bail!("block has relations but no relation boxes");
            }
            return Ok(head as u64);
        }
        self.inflate(data, frames[F_R_BOX], F_R_BOX)?;
        let buf = &self.bufs[F_R_BOX];
        let mut rd = Rd::new(buf);
        let n = rd.get_u() as usize;
        if n > buf.len() {
            bail!("relation boxes: bad count");
        }
        let widths: Vec<u64> = (0..n).map(|_| rd.get_u()).collect();
        out.resize(n, BBox::EMPTY);
        let full = |w: u64| w != 0;
        for (x, &w) in out.iter_mut().zip(&widths) {
            if full(w) {
                x.max_lat = rd.get_u().min(u32::MAX as u64) as i64 as i32;
            }
        }
        let mut p = 0i64;
        for (x, &w) in out.iter_mut().zip(&widths) {
            if full(w) {
                p = p.wrapping_add(rd.get_i());
                x.min_lon = p as i32;
                x.max_lon = p.wrapping_add((w - 1).min(u32::MAX as u64) as i64) as i32;
            }
        }
        p = 0;
        for (x, &w) in out.iter_mut().zip(&widths) {
            if full(w) {
                p = p.wrapping_add(rd.get_i());
                x.min_lat = p as i32;
                // max_lat holds the height until here.
                x.max_lat = p.wrapping_add(x.max_lat as u32 as i64) as i32;
            }
        }
        if rd.err {
            bail!("relation boxes truncated");
        }
        Ok(head as u64 + self.inflated)
    }

    fn inflate(&mut self, data: &[u8], f: FrameRef, id: usize) -> Result<()> {
        let buf = &mut self.bufs[id];
        buf.clear();
        if !f.present {
            return Ok(());
        }
        let stored_len = if f.comp_len == 0 {
            f.raw_len
        } else {
            f.comp_len
        };
        self.inflated += stored_len as u64;
        let end = f
            .off
            .checked_add(stored_len)
            .context("block frame out of bounds")?;
        let src = data.get(f.off..end).context("block frame out of bounds")?;
        if f.comp_len == 0 {
            buf.extend_from_slice(src);
        } else {
            buf.resize(f.raw_len, 0);
            let n = self
                .dctx
                .decompress_to_buffer(src, &mut buf[..])
                .context("zstd decompress")?;
            if n != f.raw_len {
                bail!(
                    "block frame {id}: inflated {n} bytes, header says {}",
                    f.raw_len
                );
            }
        }
        Ok(())
    }

    /// Decode the parts of a block selected by `mask`, appending to `dst`.
    pub fn decode(&mut self, data: &[u8], mask: u32, dst: &mut Batch) -> Result<Decoded> {
        let (frames, head) = self.header(data)?;

        let want_nt = mask & M_NT != 0 && frames[F_NT].present;
        let want_nu = mask & M_NU != 0 && frames[F_NU].present;
        let want_w = mask & M_W != 0 && frames[F_W].present;
        let want_r = mask & M_R != 0 && frames[F_R].present;
        let tags = mask & M_TAGS != 0;
        let meta = mask & M_META != 0;
        let geom = mask & M_GEOM != 0;

        // Strings are needed for tags, user names and member roles.
        let need_str = ((tags || meta) && (want_nt || want_nu || want_w)) || want_r;
        let identity = dst.strings.len() == 1;
        if need_str && frames[F_STR].present {
            self.inflate(data, frames[F_STR], F_STR)?;
            let buf = std::mem::take(&mut self.bufs[F_STR]);
            let mut rd = Rd::new(&buf);
            let n = rd.get_u() as usize;
            if n > buf.len() {
                bail!("string table: bad count");
            }
            self.lens.clear();
            for _ in 0..n {
                self.lens.push(rd.get_u() as u32);
            }
            self.local.clear();
            self.local.push(0);
            for i in 0..n {
                let s = rd.take(self.lens[i] as usize);
                let id = if identity {
                    dst.strings.push_raw(s)
                } else {
                    dst.strings.intern(s)
                };
                self.local.push(id);
            }
            if rd.err {
                bail!("string table truncated");
            }
            self.bufs[F_STR] = buf;
        } else {
            self.local.clear();
            self.local.push(0);
        }
        let nlocal = self.local.len() as u64;

        let mut out = Decoded::default();

        for (want, f_core, f_tags, f_meta) in [
            (want_nt, F_NT, Some(F_NT_TAGS), F_NT_META),
            (want_nu, F_NU, None, F_NU_META),
        ] {
            if !want {
                continue;
            }
            self.inflate(data, frames[f_core], f_core)?;
            let buf = std::mem::take(&mut self.bufs[f_core]);
            let mut rd = Rd::new(&buf);
            let n = rd.get_u() as usize;
            if n > buf.len() {
                bail!("node frame: bad count");
            }
            let base = dst.n_id.len();
            dst.n_id.reserve(n);
            let mut p = 0i64;
            for _ in 0..n {
                p += rd.get_i();
                dst.n_id.push(p);
            }
            dst.n_lon.reserve(n);
            p = 0;
            for _ in 0..n {
                p += rd.get_i();
                dst.n_lon.push(p as i32);
            }
            dst.n_lat.reserve(n);
            p = 0;
            for _ in 0..n {
                p += rd.get_i();
                dst.n_lat.push(p as i32);
            }
            if rd.err {
                bail!("node frame truncated");
            }
            self.bufs[f_core] = buf;
            dst.n_meta.resize(base + n, Meta::default());
            let tstart = dst.nt_key.len() as u32;
            dst.n_tag.resize(
                base + n,
                Span {
                    start: tstart,
                    len: 0,
                },
            );
            if let (true, Some(ft)) = (tags, f_tags) {
                self.inflate(data, frames[ft], ft)?;
                let buf = std::mem::take(&mut self.bufs[ft]);
                decode_tags(
                    &buf,
                    &mut dst.n_tag[base..],
                    &mut dst.nt_key,
                    &mut dst.nt_val,
                    &self.local,
                )?;
                self.bufs[ft] = buf;
            }
            if meta {
                self.inflate(data, frames[f_meta], f_meta)?;
                decode_meta(&self.bufs[f_meta], &mut dst.n_meta[base..], &self.local)?;
            }
            out.nodes += n as u32;
        }

        if want_w {
            self.inflate(data, frames[F_W], F_W)?;
            let buf = std::mem::take(&mut self.bufs[F_W]);
            let mut rd = Rd::new(&buf);
            let n = rd.get_u() as usize;
            if n > buf.len() {
                bail!("way frame: bad count");
            }
            let base = dst.w_id.len();
            dst.w_id.reserve(n);
            let mut p = 0i64;
            for _ in 0..n {
                p += rd.get_i();
                dst.w_id.push(p);
            }
            dst.w_ref.reserve(n);
            let ref_base = dst.wr_id.len();
            let mut total = ref_base as u64;
            for _ in 0..n {
                let v = rd.get_u();
                let len = v >> 1;
                // The closed flag is kept in the top bit until refs are read.
                dst.w_ref.push(Span {
                    start: total as u32,
                    len: (len as u32) | (((v & 1) as u32) << 31),
                });
                total = total.saturating_add(len);
            }
            if rd.err {
                bail!("way frame truncated");
            }
            // Every stored ref is at least one byte of the inflated refs
            // frame, and a closed way leaves its last ref out. The size of
            // the block itself says nothing: a straight way with nodes in
            // ID order and even steps deflates to a few bytes.
            let nrefs = (total as usize).wrapping_sub(ref_base);
            if total > u32::MAX as u64 || nrefs > frames[F_W_REFS].raw_len + n {
                bail!("way frame: bad ref counts");
            }
            self.bufs[F_W] = buf;
            if mask & M_REFS != 0 {
                self.inflate(data, frames[F_W_REFS], F_W_REFS)?;
                let buf = std::mem::take(&mut self.bufs[F_W_REFS]);
                let mut rd = Rd::new(&buf);
                dst.wr_id.reserve(nrefs);
                let mut p = 0i64;
                for i in base..base + n {
                    let s = dst.w_ref[i];
                    let closed = s.len >> 31 != 0;
                    let len = (s.len & 0x7fff_ffff) as usize;
                    let stored = len - (closed && len > 0) as usize;
                    let first = dst.wr_id.len();
                    for _ in 0..stored {
                        p += rd.get_i();
                        dst.wr_id.push(p);
                    }
                    if closed && len > 0 {
                        let f = dst.wr_id.get(first).copied().unwrap_or(0);
                        dst.wr_id.push(f);
                    }
                }
                if rd.err {
                    bail!("way refs truncated");
                }
                self.bufs[F_W_REFS] = buf;
            } else {
                dst.wr_id.resize(ref_base + nrefs, 0);
            }

            if geom {
                self.inflate(data, frames[F_W_GEOM], F_W_GEOM)?;
                let buf = std::mem::take(&mut self.bufs[F_W_GEOM]);
                let mut rd = Rd::new(&buf);
                for col in 0..2 {
                    let dstc = if col == 0 {
                        &mut dst.wr_lon
                    } else {
                        &mut dst.wr_lat
                    };
                    dstc.reserve(nrefs);
                    let mut p = 0i64;
                    for i in base..base + n {
                        let s = dst.w_ref[i];
                        let closed = s.len >> 31 != 0;
                        let len = (s.len & 0x7fff_ffff) as usize;
                        let stored = len - (closed && len > 0) as usize;
                        let first = dstc.len();
                        for _ in 0..stored {
                            p += rd.get_i();
                            dstc.push(p as i32);
                        }
                        if closed && len > 0 {
                            let f = dstc.get(first).copied().unwrap_or(0);
                            dstc.push(f);
                        }
                    }
                }
                if rd.err {
                    bail!("way coords truncated");
                }
                self.bufs[F_W_GEOM] = buf;
            } else {
                dst.wr_lon.resize(ref_base + nrefs, 0);
                dst.wr_lat.resize(ref_base + nrefs, 0);
            }
            for s in &mut dst.w_ref[base..] {
                s.len &= 0x7fff_ffff;
            }
            dst.w_meta.resize(base + n, Meta::default());
            let tstart = dst.wt_key.len() as u32;
            dst.w_tag.resize(
                base + n,
                Span {
                    start: tstart,
                    len: 0,
                },
            );
            if tags {
                self.inflate(data, frames[F_W_TAGS], F_W_TAGS)?;
                let buf = std::mem::take(&mut self.bufs[F_W_TAGS]);
                decode_tags(
                    &buf,
                    &mut dst.w_tag[base..],
                    &mut dst.wt_key,
                    &mut dst.wt_val,
                    &self.local,
                )?;
                self.bufs[F_W_TAGS] = buf;
            }
            if meta {
                self.inflate(data, frames[F_W_META], F_W_META)?;
                decode_meta(&self.bufs[F_W_META], &mut dst.w_meta[base..], &self.local)?;
            }
            out.ways = n as u32;
        }

        if want_r {
            self.inflate(data, frames[F_R], F_R)?;
            let buf = std::mem::take(&mut self.bufs[F_R]);
            let mut rd = Rd::new(&buf);
            let n = rd.get_u() as usize;
            if n > buf.len() {
                bail!("relation frame: bad count");
            }
            let base = dst.r_id.len();
            let mut p = 0i64;
            for _ in 0..n {
                p += rd.get_i();
                dst.r_id.push(p);
            }
            let mem_base = dst.m_ref.len();
            let mut total = mem_base as u64;
            for _ in 0..n {
                let len = rd.get_u();
                dst.r_mem.push(Span {
                    start: total as u32,
                    len: len as u32,
                });
                total += len;
            }
            let nmem = (total as usize).wrapping_sub(mem_base);
            if rd.err || nmem > buf.len() || total > u32::MAX as u64 {
                bail!("relation frame: bad member counts");
            }
            let types = rd.take(nmem);
            for &t in types {
                if t != MEMBER_NODE && t != MEMBER_WAY && t != MEMBER_REL {
                    bail!("relation frame: bad member type");
                }
            }
            dst.m_type.extend_from_slice(types);
            p = 0;
            for _ in 0..nmem {
                p += rd.get_i();
                dst.m_ref.push(p);
            }
            for _ in 0..nmem {
                let l = rd.get_u();
                if l >= nlocal {
                    bail!("relation frame: bad role id");
                }
                dst.m_role.push(self.local[l as usize]);
            }
            if rd.err {
                bail!("relation frame truncated");
            }
            self.bufs[F_R] = buf;

            let gstart = dst.g_lon.len() as u32;
            dst.m_geom.resize(
                mem_base + nmem,
                Span {
                    start: gstart,
                    len: 0,
                },
            );
            let rstart = dst.ring.len() as u32;
            dst.r_ring.resize(
                base + n,
                Span {
                    start: rstart,
                    len: 0,
                },
            );
            if geom && frames[F_R_GEOM].present {
                self.inflate(data, frames[F_R_GEOM], F_R_GEOM)?;
                let buf = std::mem::take(&mut self.bufs[F_R_GEOM]);
                let mut rd = Rd::new(&buf);
                let mut total = gstart as u64;
                for s in &mut dst.m_geom[mem_base..] {
                    let len = rd.get_u();
                    *s = Span {
                        start: total as u32,
                        len: len as u32,
                    };
                    total += len;
                }
                let nv = (total - gstart as u64) as usize;
                if rd.err || nv > buf.len() || total > u32::MAX as u64 {
                    bail!("relation geometry: bad vertex counts");
                }
                dst.g_lon.reserve(nv);
                let mut p = 0i64;
                for _ in 0..nv {
                    p += rd.get_i();
                    dst.g_lon.push(p as i32);
                }
                dst.g_lat.reserve(nv);
                p = 0;
                for _ in 0..nv {
                    p += rd.get_i();
                    dst.g_lat.push(p as i32);
                }
                for s in &mut dst.r_ring[base..] {
                    let len = rd.get_u() as usize;
                    if len > buf.len() {
                        bail!("relation geometry: bad ring length");
                    }
                    *s = Span {
                        start: dst.ring.len() as u32,
                        len: len as u32,
                    };
                    for _ in 0..len {
                        dst.ring.push(rd.get_u() as u32);
                    }
                }
                if rd.err {
                    bail!("relation geometry truncated");
                }
                self.bufs[F_R_GEOM] = buf;
            }
            dst.r_meta.resize(base + n, Meta::default());
            let tstart = dst.rt_key.len() as u32;
            dst.r_tag.resize(
                base + n,
                Span {
                    start: tstart,
                    len: 0,
                },
            );
            if tags {
                self.inflate(data, frames[F_R_TAGS], F_R_TAGS)?;
                let buf = std::mem::take(&mut self.bufs[F_R_TAGS]);
                decode_tags(
                    &buf,
                    &mut dst.r_tag[base..],
                    &mut dst.rt_key,
                    &mut dst.rt_val,
                    &self.local,
                )?;
                self.bufs[F_R_TAGS] = buf;
            }
            if meta {
                self.inflate(data, frames[F_R_META], F_R_META)?;
                decode_meta(&self.bufs[F_R_META], &mut dst.r_meta[base..], &self.local)?;
            }
            out.rels = n as u32;
        }
        out.bytes = head as u64 + self.inflated;
        Ok(out)
    }
}

fn decode_tags(
    buf: &[u8],
    spans: &mut [Span],
    keys: &mut Vec<u32>,
    vals: &mut Vec<u32>,
    local: &[u32],
) -> Result<()> {
    let mut rd = Rd::new(buf);
    let start = keys.len() as u64;
    let mut total = start;
    for s in spans.iter_mut() {
        let len = rd.get_u();
        *s = Span {
            start: total as u32,
            len: len as u32,
        };
        total += len;
    }
    let n = (total - start) as usize;
    if rd.err || n > buf.len() || total > u32::MAX as u64 {
        bail!("tag frame: bad counts");
    }
    let nlocal = local.len() as u64;
    keys.reserve(n);
    for _ in 0..n {
        let l = rd.get_u();
        if l >= nlocal {
            bail!("tag frame: bad string id");
        }
        keys.push(local[l as usize]);
    }
    vals.reserve(n);
    for _ in 0..n {
        let l = rd.get_u();
        if l >= nlocal {
            bail!("tag frame: bad string id");
        }
        vals.push(local[l as usize]);
    }
    if rd.err {
        bail!("tag frame truncated");
    }
    Ok(())
}

fn decode_meta(buf: &[u8], metas: &mut [Meta], local: &[u32]) -> Result<()> {
    let mut rd = Rd::new(buf);
    for m in metas.iter_mut() {
        m.version = rd.get_u() as u32;
    }
    let mut p = 0i64;
    for m in metas.iter_mut() {
        p += rd.get_i();
        m.ts = p as u32;
    }
    p = 0;
    for m in metas.iter_mut() {
        p += rd.get_i();
        m.cs = p as u32;
    }
    p = 0;
    for m in metas.iter_mut() {
        p += rd.get_i();
        m.uid = p as u32;
    }
    p = 0;
    let nlocal = local.len() as i64;
    for m in metas.iter_mut() {
        p += rd.get_i();
        if p < 0 || p >= nlocal {
            bail!("meta frame: bad user id");
        }
        m.user = local[p as usize];
    }
    if rd.err {
        bail!("meta frame truncated");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Batch {
        let mut b = Batch::new();
        let hw = b.strings.intern(b"highway");
        let res = b.strings.intern(b"residential");
        let user = b.strings.intern(b"mapper");
        let outer = b.strings.intern(b"outer");
        let meta = Meta {
            version: 3,
            ts: 1_700_000_000,
            cs: 123_456,
            uid: 42,
            user,
        };
        b.push_node(10, -1_222_000_000, 377_000_000, meta);
        b.push_node(11, -1_222_000_100, 377_000_050, meta);
        b.push_node_tag(hw, res);
        b.push_node(15, -1_222_000_200, 377_000_090, Meta::default());
        b.push_way(100, meta);
        b.push_way_tag(hw, res);
        for (id, lon, lat) in [(10, 1, 2), (11, 3, 4), (15, 5, 6), (10, 1, 2)] {
            b.push_way_ref(id, lon, lat);
        }
        b.push_way(101, meta);
        b.push_way_ref(11, 3, 4);
        b.push_way_ref(15, 5, 6);
        b.push_rel(7, meta);
        b.push_rel_tag(hw, res);
        b.push_member(MEMBER_WAY, 100, outer);
        for (lon, lat) in [(1, 2), (3, 4), (5, 6), (1, 2)] {
            b.push_member_coord(lon, lat);
        }
        b.push_member(MEMBER_NODE, 10, 0);
        b.push_member_coord(1, 2);
        b.push_member(MEMBER_REL, 9, 0);
        b.set_rings(&[1, 2, 0]);
        b
    }

    #[test]
    fn roundtrip_all() {
        let b = sample();
        let mut enc = Encoder::new(3).unwrap();
        let mut out = Vec::new();
        enc.encode(&b, &[0, 1, 2], &[0, 1], &[0], &mut out).unwrap();
        let mut dec = Decoder::new().unwrap();
        let mut d = Batch::new();
        let c = dec.decode(&out, M_ALL, &mut d).unwrap();
        assert_eq!((c.nodes, c.ways, c.rels), (3, 2, 1));
        // Tagged nodes come first.
        assert_eq!(d.n_id, vec![11, 10, 15]);
        assert_eq!(d.n_lon[1], -1_222_000_000);
        assert_eq!(d.n_meta[1].cs, 123_456);
        assert_eq!(d.strings.get(d.n_meta[1].user), b"mapper");
        assert_eq!(
            d.strings.get(d.nt_key[d.n_tag[0].start as usize]),
            b"highway"
        );
        assert_eq!(d.way_refs(0), &[10, 11, 15, 10]);
        assert_eq!(d.way_lons(0), &[1, 3, 5, 1]);
        assert_eq!(d.way_lats(1), &[4, 6]);
        assert_eq!(d.m_type, vec![MEMBER_WAY, MEMBER_NODE, MEMBER_REL]);
        assert_eq!(d.m_geom[0].len, 4);
        assert_eq!(d.g_lat[..4], [2, 4, 6, 2]);
        assert_eq!(d.strings.get(d.m_role[0]), b"outer");
        assert_eq!(d.ring[d.r_ring[0].range()], [1, 2, 0]);
        // A full decode reads everything but the box frame.
        let mut boxes = Vec::new();
        let n = dec.rel_boxes(&out, &mut boxes).unwrap();
        assert_eq!(boxes, vec![b.rel_bbox(0)]);
        assert!(c.bytes < out.len() as u64 && n < c.bytes);

        // A second decode into the same batch goes through interning.
        let c2 = dec.decode(&out, M_ALL, &mut d).unwrap();
        assert_eq!(c2.ways, 2);
        assert_eq!(d.way_refs(2), &[10, 11, 15, 10]);
        assert_eq!(
            d.wt_key[d.w_tag[2].start as usize],
            d.wt_key[d.w_tag[0].start as usize]
        );
    }

    #[test]
    fn partial_and_corrupt() {
        let b = sample();
        let mut enc = Encoder::new(3).unwrap();
        let mut out = Vec::new();
        enc.encode(&b, &[0, 1, 2], &[0, 1], &[0], &mut out).unwrap();
        let mut dec = Decoder::new().unwrap();
        let mut d = Batch::new();
        dec.decode(&out, M_W | M_REFS, &mut d).unwrap();
        assert!(d.n_id.is_empty() && d.r_id.is_empty());
        assert_eq!(d.way_refs(0), &[10, 11, 15, 10]);
        let mut g = Batch::new();
        dec.decode(&out, M_W | M_GEOM, &mut g).unwrap();
        assert_eq!(g.way_refs(0), &[0, 0, 0, 0]);
        assert_eq!(g.way_lons(0), &[1, 3, 5, 1]);
        assert_eq!(d.w_tag[0].len, 0);
        // Truncations and bit flips must fail or decode, never panic.
        for cut in 0..out.len() {
            let mut d = Batch::new();
            let _ = dec.decode(&out[..cut], M_ALL, &mut d);
        }
        for i in 0..out.len() {
            let mut bad = out.clone();
            bad[i] ^= 0x55;
            let mut d = Batch::new();
            let _ = dec.decode(&bad, M_ALL, &mut d);
            let mut boxes = Vec::new();
            let _ = dec.rel_boxes(&bad, &mut boxes);
            let _ = dec.rel_boxes(&out[..i], &mut boxes);
        }
    }

    /// Found on the United States: a block whose ways deflate to far less
    /// than a byte per vertex is a valid block.
    #[test]
    fn regular_ways_decode() {
        let mut b = Batch::new();
        for w in 0..4i64 {
            b.push_way(w + 1, Meta::default());
            for i in 0..2000i64 {
                b.push_way_ref(1_000_000 + i, -1_000_000_000, 400_000_000 + 1000 * i as i32);
            }
        }
        let mut enc = Encoder::new(3).unwrap();
        let mut out = Vec::new();
        enc.encode(&b, &[], &[0, 1, 2, 3], &[], &mut out).unwrap();
        assert!(out.len() < 2000, "{} bytes", out.len());
        let mut dec = Decoder::new().unwrap();
        for mask in [M_ALL, M_W, M_W | M_REFS, M_W | M_GEOM] {
            let mut d = Batch::new();
            dec.decode(&out, mask, &mut d).unwrap();
            assert_eq!(d.w_id, [1, 2, 3, 4]);
            assert_eq!(d.way_refs(3).len(), 2000);
        }
        let mut d = Batch::new();
        dec.decode(&out, M_ALL, &mut d).unwrap();
        assert_eq!(d.way_refs(2)[1999], 1_001_999);
        assert_eq!(d.way_lats(1)[1999], 400_000_000 + 1000 * 1999);
    }

    #[test]
    fn relation_boxes() {
        let mut b = Batch::new();
        // No coordinates at all, a single point, a box, the whole world.
        b.push_rel(1, Meta::default());
        b.push_member(MEMBER_REL, 5, 0);
        b.push_rel(2, Meta::default());
        b.push_member(MEMBER_NODE, 6, 0);
        b.push_member_coord(-1_800_000_000, 900_000_000);
        b.push_rel(3, Meta::default());
        b.push_member(MEMBER_WAY, 7, 0);
        for (x, y) in [
            (10, -20),
            (-30, 40),
            (crate::tile::NO_COORD, crate::tile::NO_COORD),
        ] {
            b.push_member_coord(x, y);
        }
        b.push_rel(4, Meta::default());
        b.push_member(MEMBER_WAY, 8, 0);
        b.push_member_coord(-1_800_000_000, -900_000_000);
        b.push_member_coord(1_800_000_000, 900_000_000);
        let mut enc = Encoder::new(3).unwrap();
        let mut out = Vec::new();
        enc.encode(&b, &[], &[], &[0, 1, 2, 3], &mut out).unwrap();
        let mut dec = Decoder::new().unwrap();
        let mut boxes = Vec::new();
        let read = dec.rel_boxes(&out, &mut boxes).unwrap();
        assert!(read < out.len() as u64);
        let want: Vec<BBox> = (0..4).map(|r| b.rel_bbox(r)).collect();
        assert_eq!(boxes, want);
        assert!(boxes[0].is_empty());
        assert_eq!(boxes[2].min_lon, -30);
        assert_eq!(boxes[2].max_lat, 40);
        // A block without relations has no boxes.
        let mut out = Vec::new();
        let mut n = Batch::new();
        n.push_node(1, 2, 3, Meta::default());
        enc.encode(&n, &[0], &[], &[], &mut out).unwrap();
        dec.rel_boxes(&out, &mut boxes).unwrap();
        assert!(boxes.is_empty());
    }
}
