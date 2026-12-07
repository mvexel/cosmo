//! PBF to Mosaic.
//!
//! Three parallel passes over the sorted input (nodes, ways, relations)
//! write every element, with its geometry resolved, into a spill file
//! partitioned by coarse tile. A fourth pass loads one partition at a time,
//! splits it into blocks by the quadtree rule and appends the blocks to the
//! output. Memory is bounded by the largest partition, not by the input.
//! The ID maps are built on the way, because the input is in ID order.

use crate::batch::{Batch, Meta, MEMBER_NODE, MEMBER_REL, MEMBER_WAY};
use crate::block::{Encoder, NFRAMES};
use crate::nodeidx::{IdSet, NodeIndex, NodeIndexWriter, WayGeoms};
use crate::pbf::PbfIndex;
use crate::rings;
use crate::spill::{Spill, Worker, Workers};
use crate::store::{IdMapBuilder, Page, Store, NODE, PAGE_BITS, REL, WAY};
use crate::tile::{BBox, Tile, NO_COORD, ZMAX};
use crate::util::{mib, peak_rss_mib, Phases};
use anyhow::{bail, Context, Result};
use osmpbf::{PrimitiveBlock, RelMemberType};
use rayon::prelude::*;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

pub struct BuildOpts {
    /// Zoom of the build partitions.
    pub part_zoom: u8,
    /// Block size bound, in estimated stored bytes.
    pub target_weight: u32,
    /// zstd level of the final blocks.
    pub level: i32,
    /// Heap size at which a worker's partition buffer is spilled.
    pub spill_batch: usize,
    /// Bound on the heap of all partition buffers together.
    pub buffer: usize,
    pub tmp: PathBuf,
    pub sync: bool,
}

#[derive(Default)]
pub struct BuildReport {
    /// Elements of tiles that have more than one block.
    pub placed: u64,
    pub counts: [u64; 3],
    pub tagged_nodes: u64,
    pub way_refs: u64,
    pub missing_way_nodes: u64,
    pub dangling: u64,
    pub rel_members: u64,
    pub rel_vertices: u64,
    pub member_ways: u64,
    pub spill_bytes: u64,
    /// Node index: bytes of the ID set in memory, bytes of the mapped
    /// coordinate file.
    pub node_index: (u64, u64),
    /// Scratch partitions: how many, and the bytes of the largest.
    pub partitions: (u64, u64),
    pub blocks: u64,
    pub block_bytes: u64,
    pub frame_bytes: [u64; NFRAMES],
    pub frame_raw: [u64; NFRAMES],
    pub idmap_runs: [u64; 3],
    pub idmap_home_runs: [u64; 3],
    pub idmap_bytes: [u64; 3],
    pub idmap_pages: [u64; 3],
    pub file_bytes: u64,
    pub phases: Vec<(String, f64, f64)>,
    pub peak_rss_mib: f64,
}

fn partition_of(home: Tile, zp: u8) -> u64 {
    if !home.is_spatial() {
        Tile::NONE.0
    } else if home.z() >= zp {
        home.ancestor(zp).0
    } else {
        // Features too large for a partition tile share one partition.
        Tile::ROOT.0
    }
}

fn check_coord(lon: i32, lat: i32) -> Result<()> {
    if !(-1_800_000_000..=1_800_000_000).contains(&lon)
        || !(-900_000_000..=900_000_000).contains(&lat)
    {
        bail!("coordinate out of range: {lon} {lat}");
    }
    Ok(())
}

struct NodeOut {
    ids: Vec<i64>,
    xy: Vec<[i32; 2]>,
    runs: Vec<(i64, Tile)>,
    tagged: u64,
}

fn node_block(
    block: &PrimitiveBlock,
    w: &mut Worker,
    opts: &BuildOpts,
    spill: &Spill,
) -> Result<NodeOut> {
    let mut out = NodeOut {
        ids: Vec::with_capacity(8000),
        xy: Vec::with_capacity(8000),
        runs: Vec::new(),
        tagged: 0,
    };
    let mut last = (Tile::ABSENT, u64::MAX);
    let mut note = |out: &mut NodeOut, id: i64, lon: i32, lat: i32, home: Tile| {
        out.ids.push(id);
        out.xy.push([lon, lat]);
        let page = id as u64 >> PAGE_BITS;
        if home != last.0 || page != last.1 {
            out.runs.push((id, home));
            last = (home, page);
        }
    };
    for g in block.groups() {
        for n in g.dense_nodes() {
            let (id, lon, lat) = (n.id(), n.decimicro_lon(), n.decimicro_lat());
            check_coord(lon, lat)?;
            let home = Tile::of_point(lon, lat, ZMAX);
            let i = w.slot(home.ancestor(opts.part_zoom).0);
            let meta = match n.info() {
                Some(info) => {
                    let user = w.user(i, info.user().context("user name")?);
                    Meta {
                        version: info.version() as u32,
                        ts: (info.milli_timestamp() / 1000) as u32,
                        cs: info.changeset() as u32,
                        uid: info.uid() as u32,
                        user,
                    }
                }
                None => Meta::default(),
            };
            let b = &mut w.batches[i];
            b.push_node(id, lon, lat, meta);
            let mut any = false;
            for (k, v) in n.tags() {
                let k = b.strings.intern(k.as_bytes());
                let v = b.strings.intern(v.as_bytes());
                b.push_node_tag(k, v);
                any = true;
            }
            out.tagged += any as u64;
            note(&mut out, id, lon, lat, home);
        }
        for n in g.nodes() {
            let (id, lon, lat) = (n.id(), n.decimicro_lon(), n.decimicro_lat());
            check_coord(lon, lat)?;
            let home = Tile::of_point(lon, lat, ZMAX);
            let i = w.slot(home.ancestor(opts.part_zoom).0);
            let info = n.info();
            let user = match info.user() {
                Some(u) => w.user(i, u.context("user name")?),
                None => 0,
            };
            let meta = Meta {
                version: info.version().unwrap_or(0) as u32,
                ts: (info.milli_timestamp().unwrap_or(0) / 1000) as u32,
                cs: info.changeset().unwrap_or(0) as u32,
                uid: info.uid().unwrap_or(0) as u32,
                user,
            };
            let b = &mut w.batches[i];
            b.push_node(id, lon, lat, meta);
            let mut any = false;
            for (k, v) in n.tags() {
                let k = b.strings.intern(k.as_bytes());
                let v = b.strings.intern(v.as_bytes());
                b.push_node_tag(k, v);
                any = true;
            }
            out.tagged += any as u64;
            note(&mut out, id, lon, lat, home);
        }
    }
    w.after_block(opts.spill_batch, spill)?;
    Ok(out)
}

#[derive(Default)]
struct WayOut {
    runs: Vec<(i64, Tile)>,
    count: u64,
    refs: u64,
    missing: u64,
    /// (missing node, way).
    dangling: Vec<(i64, i64)>,
    /// Geometry of relation member ways: id, vertex count; then coordinates.
    geoms: Vec<(i64, u32)>,
    glon: Vec<i32>,
    glat: Vec<i32>,
}

fn way_block(
    block: &PrimitiveBlock,
    w: &mut Worker,
    opts: &BuildOpts,
    spill: &Spill,
    nodes: &NodeIndex,
    members: &IdSet,
) -> Result<WayOut> {
    let mut out = WayOut::default();
    let mut last = (Tile::ABSENT, u64::MAX);
    for g in block.groups() {
        for way in g.ways() {
            let id = way.id();
            let mut refs = std::mem::take(&mut w.refs);
            let mut lons = std::mem::take(&mut w.lons);
            let mut lats = std::mem::take(&mut w.lats);
            refs.clear();
            lons.clear();
            lats.clear();
            let mut bbox = BBox::EMPTY;
            for r in way.refs() {
                refs.push(r);
                match nodes.lookup(r) {
                    Some((lon, lat)) => {
                        bbox.add(lon, lat);
                        lons.push(lon);
                        lats.push(lat);
                    }
                    None => {
                        out.missing += 1;
                        out.dangling.push((r, id));
                        lons.push(NO_COORD);
                        lats.push(NO_COORD);
                    }
                }
            }
            let home = Tile::home_of(&bbox, id);
            let i = w.slot(partition_of(home, opts.part_zoom));
            let info = way.info();
            let user = match info.user() {
                Some(u) => w.user(i, u.context("user name")?),
                None => 0,
            };
            let meta = Meta {
                version: info.version().unwrap_or(0) as u32,
                ts: (info.milli_timestamp().unwrap_or(0) / 1000) as u32,
                cs: info.changeset().unwrap_or(0) as u32,
                uid: info.uid().unwrap_or(0) as u32,
                user,
            };
            let b = &mut w.batches[i];
            b.push_way(id, meta);
            for (k, v) in way.tags() {
                let k = b.strings.intern(k.as_bytes());
                let v = b.strings.intern(v.as_bytes());
                b.push_way_tag(k, v);
            }
            b.wr_id.extend_from_slice(&refs);
            b.wr_lon.extend_from_slice(&lons);
            b.wr_lat.extend_from_slice(&lats);
            if let Some(s) = b.w_ref.last_mut() {
                s.len = refs.len() as u32;
            }
            if members.contains(id) {
                out.geoms.push((id, lons.len() as u32));
                out.glon.extend_from_slice(&lons);
                out.glat.extend_from_slice(&lats);
            }
            out.count += 1;
            out.refs += refs.len() as u64;
            let page = id as u64 >> PAGE_BITS;
            if home != last.0 || page != last.1 {
                out.runs.push((id, home));
                last = (home, page);
            }
            w.refs = refs;
            w.lons = lons;
            w.lats = lats;
        }
    }
    w.after_block(opts.spill_batch, spill)?;
    Ok(out)
}

#[derive(Default)]
struct RelOut {
    runs: Vec<(i64, Tile)>,
    count: u64,
    members: u64,
    vertices: u64,
    /// (member relation, parent relation).
    relrel: Vec<(i64, i64)>,
    /// (member type, member, relation) for members without coordinates.
    dangling: Vec<(u8, i64, i64)>,
}

fn rel_block(
    block: &PrimitiveBlock,
    w: &mut Worker,
    opts: &BuildOpts,
    spill: &Spill,
    nodes: &NodeIndex,
    ways: &WayGeoms,
) -> Result<RelOut> {
    let mut out = RelOut::default();
    let mut last = (Tile::ABSENT, u64::MAX);
    // Geometry is resolved into scratch first: the partition depends on it.
    let mut mem: Vec<(u8, i64, &str, u32)> = Vec::new();
    let mut lons: Vec<i32> = Vec::new();
    let mut lats: Vec<i32> = Vec::new();
    for g in block.groups() {
        for rel in g.relations() {
            let id = rel.id();
            mem.clear();
            lons.clear();
            lats.clear();
            let mut bbox = BBox::EMPTY;
            for m in rel.members() {
                let role = m.role().context("member role")?;
                let before = lons.len();
                let ty = match m.member_type {
                    RelMemberType::Node => {
                        if let Some((lon, lat)) = nodes.lookup(m.member_id) {
                            lons.push(lon);
                            lats.push(lat);
                        }
                        MEMBER_NODE
                    }
                    RelMemberType::Way => {
                        if let Some((wl, wa)) = ways.get(m.member_id) {
                            lons.extend_from_slice(wl);
                            lats.extend_from_slice(wa);
                        }
                        MEMBER_WAY
                    }
                    RelMemberType::Relation => {
                        out.relrel.push((m.member_id, id));
                        MEMBER_REL
                    }
                };
                let mut valid = false;
                for k in before..lons.len() {
                    bbox.add(lons[k], lats[k]);
                    valid |= lons[k] != NO_COORD;
                }
                if !valid && ty != MEMBER_REL {
                    out.dangling.push((ty, m.member_id, id));
                }
                mem.push((ty, m.member_id, role, (lons.len() - before) as u32));
            }
            let home = Tile::home_of(&bbox, id);
            let i = w.slot(partition_of(home, opts.part_zoom));
            let info = rel.info();
            let user = match info.user() {
                Some(u) => w.user(i, u.context("user name")?),
                None => 0,
            };
            let meta = Meta {
                version: info.version().unwrap_or(0) as u32,
                ts: (info.milli_timestamp().unwrap_or(0) / 1000) as u32,
                cs: info.changeset().unwrap_or(0) as u32,
                uid: info.uid().unwrap_or(0) as u32,
                user,
            };
            let b = &mut w.batches[i];
            let row = b.push_rel(id, meta);
            for (k, v) in rel.tags() {
                let k = b.strings.intern(k.as_bytes());
                let v = b.strings.intern(v.as_bytes());
                b.push_rel_tag(k, v);
            }
            let mut at = 0usize;
            for &(ty, mid, role, n) in &mem {
                let role = b.strings.intern(role.as_bytes());
                b.push_member(ty, mid, role);
                let n = n as usize;
                b.g_lon.extend_from_slice(&lons[at..at + n]);
                b.g_lat.extend_from_slice(&lats[at..at + n]);
                if let Some(s) = b.m_geom.last_mut() {
                    s.len = n as u32;
                }
                at += n;
            }
            if rings::is_area_relation(b, row) {
                let words = rings::assemble(b, row);
                b.set_rings(&words);
            }
            out.count += 1;
            out.members += mem.len() as u64;
            out.vertices += lons.len() as u64;
            let page = id as u64 >> PAGE_BITS;
            if home != last.0 || page != last.1 {
                out.runs.push((id, home));
                last = (home, page);
            }
        }
    }
    w.after_block(opts.spill_batch, spill)?;
    Ok(out)
}

/// An element placed in the quadtree.
#[derive(Clone, Copy)]
pub struct Item {
    pub key: u64,
    pub z: u8,
    pub kind: u8,
    pub row: u32,
    pub w: u32,
}

/// Every row of `b` as an item at its home tile, sorted in path order.
pub fn items_of(b: &Batch) -> Vec<Item> {
    let n: Vec<u32> = (0..b.n_id.len() as u32).collect();
    let w: Vec<u32> = (0..b.w_id.len() as u32).collect();
    let r: Vec<u32> = (0..b.r_id.len() as u32).collect();
    items_of_rows(b, &n, &w, &r)
}

/// The given rows of `b` as items at their home tiles, sorted in path order.
pub fn items_of_rows(b: &Batch, nodes: &[u32], ways: &[u32], rels: &[u32]) -> Vec<Item> {
    let mut items = Vec::with_capacity(nodes.len() + ways.len() + rels.len());
    for &row in nodes {
        let (key, z) = b.node_home(row).path_key();
        items.push(Item {
            key,
            z,
            kind: 0,
            row,
            w: b.node_weight(row),
        });
    }
    for &row in ways {
        let (key, z) = b.way_home(row).path_key();
        items.push(Item {
            key,
            z,
            kind: 1,
            row,
            w: b.way_weight(row),
        });
    }
    for &row in rels {
        let (key, z) = b.rel_home(row).path_key();
        items.push(Item {
            key,
            z,
            kind: 2,
            row,
            w: b.rel_weight(row),
        });
    }
    items.sort_unstable_by_key(|i| (i.key, i.z));
    items
}

/// Cut features that all go to tile `t` into pieces of at most `bound`
/// each, by type and ID. `f` gets the tile, the piece number and the piece.
/// A feature heavier than the bound is a piece of its own.
pub fn cut_pieces(
    t: Tile,
    b: &Batch,
    items: &mut [Item],
    bound: u64,
    f: &mut impl FnMut(Tile, u32, &mut [Item]) -> Result<()>,
) -> Result<()> {
    let total: u64 = items.iter().map(|i| i.w as u64).sum();
    if total <= bound {
        return f(t, 0, items);
    }
    sort_for_block(b, items);
    // Pieces of equal weight, as few as the bound allows.
    let pieces = total.div_ceil(bound);
    let target = total.div_ceil(pieces);
    let mut rest = items;
    let mut piece = 0u32;
    while !rest.is_empty() {
        let mut w = 0u64;
        let mut n = 0usize;
        while n < rest.len() && (n == 0 || w + rest[n].w as u64 <= target) {
            w += rest[n].w as u64;
            n += 1;
        }
        let (head, tail) = std::mem::take(&mut rest).split_at_mut(n);
        f(t, piece, head)?;
        piece += 1;
        rest = tail;
    }
    Ok(())
}

/// Split the items of tile `t`'s subtree into blocks. A subtree that fits
/// the bound is one block. Otherwise the features homed exactly at `t` form
/// its block, or several if they exceed the bound themselves, and each
/// child subtree is split in turn. `f` gets the tile, the number of the
/// piece among the tile's blocks, and the piece.
pub fn split_tree(
    t: Tile,
    b: &Batch,
    items: &mut [Item],
    bound: u64,
    f: &mut impl FnMut(Tile, u32, &mut [Item]) -> Result<()>,
) -> Result<()> {
    if items.is_empty() {
        return Ok(());
    }
    if !t.is_spatial() {
        // Features without geometry: by ID group.
        let mut rest = items;
        while !rest.is_empty() {
            let (k, z) = (rest[0].key, rest[0].z);
            let n = rest.partition_point(|it| it.key == k);
            let (group, r) = std::mem::take(&mut rest).split_at_mut(n);
            cut_pieces(Tile::non_spatial(z, k), b, group, bound, f)?;
            rest = r;
        }
        return Ok(());
    }
    let total: u64 = items.iter().map(|i| i.w as u64).sum();
    let (tk, tz) = t.path_key();
    if total <= bound {
        return f(t, 0, items);
    }
    let own = items.partition_point(|it| it.key == tk && it.z == tz);
    if tz >= ZMAX || own == items.len() {
        return cut_pieces(t, b, items, bound, f);
    }
    let (mine, mut rest) = items.split_at_mut(own);
    if !mine.is_empty() {
        cut_pieces(t, b, mine, bound, f)?;
    }
    for dx in 0..2 {
        for dy in 0..2 {
            let c = Tile::new(tz + 1, t.x() * 2 + dx, t.y() * 2 + dy);
            let end = c.path_end();
            let n = rest.partition_point(|it| it.key < end);
            let (sub, r) = std::mem::take(&mut rest).split_at_mut(n);
            split_tree(c, b, sub, bound, f)?;
            rest = r;
        }
    }
    Ok(())
}

/// Type and ID of an item.
pub fn item_id(b: &Batch, it: &Item) -> (usize, i64) {
    match it.kind {
        0 => (0, b.n_id[it.row as usize]),
        1 => (1, b.w_id[it.row as usize]),
        _ => (2, b.r_id[it.row as usize]),
    }
}

/// Order items as a block stores them: by type, then ID.
fn sort_for_block(b: &Batch, items: &mut [Item]) {
    items.sort_unstable_by_key(|it| item_id(b, it));
}

/// Encode the given items of `b` as one block.
pub fn encode_items(
    b: &Batch,
    items: &mut [Item],
    enc: &mut Encoder,
    out: &mut Vec<u8>,
) -> Result<()> {
    sort_for_block(b, items);
    let n0 = items.partition_point(|it| it.kind < 1);
    let n1 = items.partition_point(|it| it.kind < 2);
    let rows = |s: &[Item]| s.iter().map(|it| it.row).collect::<Vec<u32>>();
    enc.encode(
        b,
        &rows(&items[..n0]),
        &rows(&items[n0..n1]),
        &rows(&items[n1..]),
        out,
    )
}

thread_local! {
    /// The block encoder of a pool thread, kept between partitions.
    static ENCODER: std::cell::RefCell<Option<(i32, Result<Encoder>)>> = const { std::cell::RefCell::new(None) };
}

struct PartOut {
    blocks: Vec<(Tile, Vec<u8>)>,
    /// For each block of a tile that has several, and each element type in
    /// it: the type, the smallest ID and the block. The blocks of a tile
    /// are cut in (type, ID) order, so these are the boundaries between
    /// them.
    bounds: Vec<(usize, i64, Tile)>,
    /// Elements in tiles that have more than one block.
    placed: u64,
    frame_bytes: [u64; NFRAMES],
    frame_raw: [u64; NFRAMES],
}

/// Scratch bytes from which a partition's blocks are encoded by the pool
/// instead of by the thread that read it. A thread that waits for the pool
/// takes other tasks meanwhile, whole partitions among them, and its own
/// result is late by as long as those take; so only the few partitions
/// that would otherwise hold one thread for seconds are worth it.
const PARALLEL_PARTITION: u64 = 16 << 20;

fn build_partition(
    part: Tile,
    chunks: &[(u64, u32)],
    spill: &Spill,
    opts: &BuildOpts,
) -> Result<PartOut> {
    let mut pb = Batch::new();
    spill.load(chunks, &mut pb)?;
    let mut items = items_of(&pb);
    let large = chunks.iter().map(|c| c.1 as u64).sum::<u64>() >= PARALLEL_PARTITION;
    // Decide the blocks first, then encode them.
    let base = items.as_ptr() as usize;
    let mut ranges: Vec<(Tile, usize, usize)> = Vec::new();
    split_tree(
        part,
        &pb,
        &mut items,
        opts.target_weight as u64,
        &mut |t, piece, its| {
            if piece > u16::MAX as u32 {
                bail!("tile {t:?} needs more than {} blocks", u16::MAX);
            }
            let start = (its.as_ptr() as usize - base) / std::mem::size_of::<Item>();
            ranges.push((t.with_part(piece as u16), start, its.len()));
            Ok(())
        },
    )?;
    let several: HashSet<Tile> = ranges
        .iter()
        .filter(|r| r.0.part() != 0)
        .map(|r| r.0.tile())
        .collect();
    let mut bounds: Vec<(usize, i64, Tile)> = Vec::new();
    let mut placed = 0u64;
    for &(t, start, len) in ranges.iter().filter(|r| several.contains(&r.0.tile())) {
        let mut first = [i64::MAX; 3];
        for it in &items[start..start + len] {
            let (ty, id) = item_id(&pb, it);
            first[ty] = first[ty].min(id);
        }
        placed += len as u64;
        bounds.extend(
            (0..3)
                .filter(|&ty| first[ty] != i64::MAX)
                .map(|ty| (ty, first[ty], t)),
        );
    }
    type Encoded = (Tile, Vec<u8>, [u64; NFRAMES], [u64; NFRAMES]);
    let encode =
        |enc: &mut Result<Encoder>, &(t, start, len): &(Tile, usize, usize)| -> Result<Encoded> {
            let enc = enc.as_mut().map_err(|e| anyhow::anyhow!("{e}"))?;
            let mut its = items[start..start + len].to_vec();
            let mut out = Vec::new();
            encode_items(&pb, &mut its, enc, &mut out)?;
            let stats = (enc.frame_bytes, enc.frame_raw);
            enc.frame_bytes = [0; NFRAMES];
            enc.frame_raw = [0; NFRAMES];
            Ok((t, out, stats.0, stats.1))
        };
    let encoded: Vec<Result<Encoded>> = if large {
        ranges
            .par_iter()
            .map_init(|| Encoder::new(opts.level), encode)
            .collect()
    } else {
        ENCODER.with(|cell| {
            let mut slot = cell.borrow_mut();
            if slot.as_ref().is_none_or(|(level, _)| *level != opts.level) {
                *slot = Some((opts.level, Encoder::new(opts.level)));
            }
            let Some((_, enc)) = slot.as_mut() else {
                return Vec::new();
            };
            ranges.iter().map(|r| encode(enc, r)).collect()
        })
    };
    let mut po = PartOut {
        blocks: Vec::with_capacity(encoded.len()),
        bounds,
        placed,
        frame_bytes: [0; NFRAMES],
        frame_raw: [0; NFRAMES],
    };
    for e in encoded {
        let (t, out, fb, fr) = e?;
        po.blocks.push((t, out));
        for f in 0..NFRAMES {
            po.frame_bytes[f] += fb[f];
            po.frame_raw[f] += fr[f];
        }
    }
    Ok(po)
}

pub fn build(input: &Path, output: &Path, opts: &BuildOpts) -> Result<BuildReport> {
    let mut rep = BuildReport::default();
    let mut ph = Phases::default();
    let idx = PbfIndex::open(input)?;
    ph.mark("index blobs");

    let spill = Spill::create(&opts.tmp, "spill")?;
    let workers = Workers::new(opts.buffer)?;

    // Which ways do relations refer to?
    let member_ids: Vec<Vec<i64>> = idx.unordered(idx.rel_range(), |block| {
        let mut ids = Vec::new();
        for g in block.groups() {
            for rel in g.relations() {
                for m in rel.members() {
                    if m.member_type == RelMemberType::Way {
                        ids.push(m.member_id);
                    }
                }
            }
        }
        Ok(ids)
    })?;
    let members = IdSet::from_ids(member_ids.iter().flatten().copied());
    drop(member_ids);
    ph.mark("scan relation members");

    // Nodes.
    let mut node_writer = NodeIndexWriter::create(&opts.tmp)?;
    let mut idmaps: [IdMapBuilder; 3] = Default::default();
    idx.ordered(
        idx.node_range(),
        |block| node_block(block, &mut *workers.get()?, opts, &spill),
        |out: NodeOut| {
            node_writer.append(&out.ids, &out.xy)?;
            rep.tagged_nodes += out.tagged;
            for (id, t) in out.runs {
                idmaps[NODE].push(id, t)?;
            }
            Ok(())
        },
    )?;
    if !node_writer.sorted {
        bail!("node IDs in the input are not sorted; sort it first (osmium sort)");
    }
    rep.counts[NODE] = node_writer.count;
    let nodes = node_writer.finish()?;
    rep.node_index = (nodes.set_bytes(), rep.counts[NODE] * 8);
    workers.flush_all(&spill)?;
    ph.mark("nodes");

    // Ways.
    let mut dangling: Vec<(u8, i64, u8, i64)> = Vec::new();
    let mut way_geoms = WayGeoms::default();
    idx.ordered(
        idx.way_range(),
        |block| way_block(block, &mut *workers.get()?, opts, &spill, &nodes, &members),
        |out: WayOut| {
            rep.counts[WAY] += out.count;
            rep.way_refs += out.refs;
            rep.missing_way_nodes += out.missing;
            for (n, w) in out.dangling {
                dangling.push((NODE as u8, n, WAY as u8, w));
            }
            let mut at = 0usize;
            for (id, n) in out.geoms {
                let n = n as usize;
                way_geoms.push(id, &out.glon[at..at + n], &out.glat[at..at + n]);
                at += n;
            }
            for (id, t) in out.runs {
                idmaps[WAY].push(id, t)?;
            }
            Ok(())
        },
    )?;
    workers.flush_all(&spill)?;
    rep.member_ways = way_geoms.len() as u64;
    ph.mark("ways");

    // Relations.
    let mut relrel: Vec<(i64, i64)> = Vec::new();
    idx.ordered(
        idx.rel_range(),
        |block| {
            rel_block(
                block,
                &mut *workers.get()?,
                opts,
                &spill,
                &nodes,
                &way_geoms,
            )
        },
        |out: RelOut| {
            rep.counts[REL] += out.count;
            rep.rel_members += out.members;
            rep.rel_vertices += out.vertices;
            relrel.extend(out.relrel);
            for (ty, m, r) in out.dangling {
                dangling.push((ty, m, REL as u8, r));
            }
            for (id, t) in out.runs {
                idmaps[REL].push(id, t)?;
            }
            Ok(())
        },
    )?;
    workers.flush_all(&spill)?;
    drop(workers);
    drop(way_geoms);
    drop(nodes);
    ph.mark("relations");

    // Partitions to blocks.
    let (spill_bytes, parts) = spill.take_index()?;
    let mut parts: Vec<(Tile, Vec<(u64, u32)>)> =
        parts.into_iter().map(|(k, c)| (Tile(k), c)).collect();
    rep.spill_bytes = spill_bytes;
    parts.sort_unstable_by_key(|p| p.0.path_key());
    let mut store = Store::create(output, opts.target_weight)?;
    store.sync = opts.sync;
    // Per element type and tile with several blocks: (first ID, block).
    let mut bounds: [HashMap<Tile, Vec<(i64, Tile)>>; 3] = Default::default();
    // Partitions differ in size by orders of magnitude and each is read
    // back by one thread, so they are started by weight, not by count. In
    // memory a partition is about ten times its scratch bytes while it is
    // worked on and about once its scratch bytes as finished blocks. The
    // partitions behind a large one are worked on while it is read; their
    // blocks wait for it. Both bounds are shares of the buffer budget: they
    // are about memory, not about any machine's speed.
    let window = crate::util::Window {
        active: (opts.buffer as u64 / 8).max(1),
        waiting: (opts.buffer as u64 / 2).max(1),
    };
    rep.partitions = (
        parts.len() as u64,
        parts
            .iter()
            .map(|p| p.1.iter().map(|c| c.1 as u64).sum::<u64>())
            .max()
            .unwrap_or(0),
    );
    crate::util::in_order(
        &parts,
        window,
        |(_, chunks)| chunks.iter().map(|c| c.1 as u64).sum(),
        |(part, chunks)| build_partition(*part, chunks, &spill, opts),
        |out| {
            let out = out?;
            rep.placed += out.placed;
            for (ty, id, addr) in out.bounds {
                bounds[ty].entry(addr.tile()).or_default().push((id, addr));
            }
            let (tiles, bytes): (Vec<Tile>, Vec<Vec<u8>>) = out.blocks.into_iter().unzip();
            let exts = store.append_all(&bytes)?;
            for (t, e) in tiles.into_iter().zip(exts) {
                if store.dir.set(t, e).is_some() {
                    bail!("two blocks for tile {t:?}");
                }
                rep.blocks += 1;
                rep.block_bytes += e.len as u64;
            }
            for f in 0..NFRAMES {
                rep.frame_bytes[f] += out.frame_bytes[f];
                rep.frame_raw[f] += out.frame_raw[f];
            }
            Ok(())
        },
    )?;
    drop(spill);
    ph.mark("blocks");

    // The ID maps were collected as element ID to home tile. Now that the
    // block roots are known, store the root instead: neighbouring elements
    // share a block far more often than a home tile, so runs get longer.
    // A root with several blocks holds only elements homed at it, each
    // block a range of IDs: a run homed there is cut where the next block
    // begins.
    for list in bounds.iter_mut().flat_map(|m| m.values_mut()) {
        list.sort_unstable_by_key(|e| e.0);
    }
    for (ty, b) in idmaps.iter_mut().enumerate() {
        b.finish();
        rep.idmap_home_runs[ty] = b.runs;
        let dir = &store.dir;
        let bounds = &bounds[ty];
        let pages: Vec<(u32, Vec<u8>, u64)> = std::mem::take(&mut b.done)
            .par_iter()
            .map(|(pn, bytes)| -> Result<(u32, Vec<u8>, u64)> {
                let base = (*pn as i64) << PAGE_BITS;
                let page = Page::decode(bytes)?.remap_runs(|start, end, t, emit| {
                    if t == Tile::ABSENT {
                        return emit(start, t);
                    }
                    let root = dir.root_of(t);
                    let Some(list) = bounds.get(&root) else {
                        return emit(start, root);
                    };
                    // The block of the first ID of the run, then every
                    // block that begins inside the run.
                    let (lo, hi) = (base + start as i64, base + end as i64);
                    let i = list.partition_point(|b| b.0 <= lo);
                    emit(start, list[i.saturating_sub(1)].1);
                    for b in list[i..].iter().take_while(|b| b.0 < hi) {
                        emit((b.0 - base) as u32, b.1);
                    }
                });
                Ok((*pn, page.encode(), page.runs() as u64))
            })
            .collect::<Result<_>>()?;
        rep.idmap_runs[ty] = pages.iter().map(|p| p.2).sum();
        rep.idmap_pages[ty] = pages.len() as u64;
        rep.idmap_bytes[ty] = pages.iter().map(|p| p.1.len() as u64).sum();
        store.idmap_install(ty, pages.into_iter().map(|p| (p.0, p.1)).collect())?;
    }
    for (c, p) in relrel {
        store.relrel_insert(c, p);
    }
    rep.dangling = dangling.len() as u64;
    for (mt, m, rt, r) in dangling {
        store.dangling_insert(mt as usize, m, rt as usize, r);
    }
    store.sb.counts = rep.counts;
    store.sb.repl_seq = idx.repl_seq;
    store.sb.repl_ts = idx.repl_ts;
    store.commit()?;
    rep.file_bytes = store.file_len();
    ph.mark("ID maps and commit");

    rep.phases = ph.rows;
    rep.peak_rss_mib = peak_rss_mib();
    Ok(rep)
}

impl BuildReport {
    pub fn print(&self, input_bytes: u64) {
        let total: u64 = self.frame_bytes.iter().sum();
        println!("elements: {} nodes ({} tagged), {} ways ({} refs, {} missing nodes), {} relations ({} members, {} inline vertices, {} distinct member ways); {} references to elements not in the file",
            self.counts[0], self.tagged_nodes, self.counts[1], self.way_refs, self.missing_way_nodes,
            self.counts[2], self.rel_members, self.rel_vertices, self.member_ways, self.dangling);
        println!("blocks: {} holding {:.1} MiB (mean {:.1} KiB); {} elements are in tiles with more than one block",
            self.blocks, mib(self.block_bytes),
            self.block_bytes as f64 / 1024.0 / self.blocks.max(1) as f64, self.placed);
        println!("frames (stored MiB, share, raw MiB):");
        for f in 0..NFRAMES {
            println!(
                "  {:<20} {:>10.1} {:>6.1}% {:>10.1}",
                crate::block::FRAME_NAMES[f],
                mib(self.frame_bytes[f]),
                100.0 * self.frame_bytes[f] as f64 / total.max(1) as f64,
                mib(self.frame_raw[f])
            );
        }
        for (ty, name) in ["node", "way", "relation"].iter().enumerate() {
            println!("{name} ID map: {} pages, {} runs ({} by home tile), {:.1} MiB ({:.3} bytes per element)",
                self.idmap_pages[ty], self.idmap_runs[ty], self.idmap_home_runs[ty], mib(self.idmap_bytes[ty]),
                self.idmap_bytes[ty] as f64 / self.counts[ty].max(1) as f64);
        }
        println!(
            "temporary: node coordinates {:.1} MiB mapped and node IDs {:.1} MiB in memory, spill {:.1} MiB in {} partitions, the largest {:.1} MiB",
            mib(self.node_index.1),
            mib(self.node_index.0),
            mib(self.spill_bytes),
            self.partitions.0,
            mib(self.partitions.1)
        );
        println!(
            "file: {:.1} MiB, {:.3}x the input ({:.1} MiB)",
            mib(self.file_bytes),
            self.file_bytes as f64 / input_bytes.max(1) as f64,
            mib(input_bytes)
        );
        let (wall, cpu) = self
            .phases
            .iter()
            .fold((0.0, 0.0), |a, r| (a.0 + r.1, a.1 + r.2));
        println!(
            "time: {wall:.1} s wall, {cpu:.1} s cpu, peak RSS {:.0} MiB",
            self.peak_rss_mib
        );
    }
}
