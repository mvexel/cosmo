//! Bounding-box extracts and full export.
//!
//! An extract reads the blocks whose tiles can hold a feature that reaches
//! into the box, and nothing else. Selection uses only what is in those
//! blocks, because ways and relations carry their coordinates.
//!
//! The blocks of large tiles hold large relations, and every box lies under
//! some of them. Of those blocks an extract reads the relation boxes, a few
//! bytes per relation, and inflates the rest only when a box meets the
//! query.
//!
//! The PBF extract follows osmium's `complete_ways` strategy so the two can
//! be compared element by element: nodes in the box, ways with a node in the
//! box, every node of those ways, relations with such a node or way as a
//! member, and the parent relations of those relations, recursively.

use crate::batch::{Batch, MEMBER_REL};
use crate::block::{Decoder, M_ALL, M_META, M_NT, M_NU, M_R, M_TAGS};
use crate::pbfwrite::PbfSink;
use crate::store::{Directory, Extent, Store, REL};
use crate::tile::{ux, uy, BBox, Tile, NO_COORD, ZMAX};
use anyhow::Result;
use rayon::prelude::*;
use std::collections::{HashMap, HashSet};

#[derive(Default, Debug, Clone)]
pub struct ExtractStats {
    pub blocks_total: usize,
    /// Blocks whose tiles can hold a feature that reaches into the box.
    pub blocks_read: usize,
    /// Size of those blocks.
    pub bytes_candidates: u64,
    /// Bytes of them that were read: headers and inflated frames.
    pub bytes_read: u64,
    pub nodes_in_box: u64,
    pub ways: u64,
    pub relations: u64,
    pub way_nodes_outside: u64,
    pub node_blocks_read: usize,
    pub node_bytes_read: u64,
    pub parent_relations: u64,
    pub parent_bytes_read: u64,
}

/// Roots whose blocks can hold a feature intersecting `bbox`, in path order.
pub fn candidates(dir: &Directory, bbox: &BBox) -> Vec<(Tile, Extent)> {
    fn walk(dir: &Directory, q: &(u64, u64, u64, u64), t: Tile, out: &mut Vec<(Tile, Extent)>) {
        let (x0, y0, x1, y1) = t.loose_bounds();
        if q.2 < x0 || q.0 > x1 || q.3 < y0 || q.1 > y1 {
            return;
        }
        out.extend(dir.parts(t));
        if t.z() < ZMAX && dir.has_roots_below(t) {
            for dx in 0..2 {
                for dy in 0..2 {
                    walk(dir, q, Tile::new(t.z() + 1, t.x() * 2 + dx, t.y() * 2 + dy), out);
                }
            }
        }
    }
    let q = (
        ux(bbox.min_lon) as u64,
        uy(bbox.min_lat) as u64,
        ux(bbox.max_lon) as u64,
        uy(bbox.max_lat) as u64,
    );
    let mut out = Vec::new();
    walk(dir, &q, Tile::ROOT, &mut out);
    out
}

/// Length of a block's header, which both a peek and a decode read.
fn header_len(data: &[u8]) -> u64 {
    let mut rd = crate::varint::Rd::new(data);
    rd.get_u8();
    let n = rd.get_u();
    for _ in 0..n.min(crate::block::NFRAMES as u64) {
        rd.get_u8();
        rd.get_u();
        rd.get_u();
    }
    rd.pos() as u64
}

fn any_in(bbox: &BBox, lons: &[i32], lats: &[i32]) -> bool {
    lons.iter()
        .zip(lats)
        .any(|(&x, &y)| x != NO_COORD && bbox.contains(x, y))
}

struct BlockOut {
    bytes: u64,
    nodes: u64,
    ways: u64,
    rels: Vec<i64>,
    /// Vertices of selected ways that lie outside the box.
    outside: Vec<(i64, i32, i32)>,
}

pub fn extract(store: &mut Store, bbox: &BBox, sink: &PbfSink) -> Result<ExtractStats> {
    let mut st = ExtractStats {
        blocks_total: store.dir.len(),
        ..Default::default()
    };
    let cands = candidates(&store.dir, bbox);
    st.blocks_read = cands.len();
    st.bytes_candidates = cands.iter().map(|c| c.1.len as u64).sum();

    let outs: Vec<Result<BlockOut>> = {
        let store = &*store;
        cands
            .par_iter()
            .map_init(
                || (Decoder::new(), Batch::new(), Vec::new()),
                |(dec, b, boxes), (_, ext)| {
                    let dec = dec.as_mut().map_err(|e| anyhow::anyhow!("{e}"))?;
                    b.clear();
                    let data = store.bytes(*ext)?;
                    // Relations are inflated only if one of them can reach
                    // into the box.
                    let peek = dec.rel_boxes(&data, boxes)?;
                    let mask = if boxes.iter().any(|x| x.intersects(bbox)) {
                        M_ALL
                    } else {
                        M_ALL & !M_R
                    };
                    let d = dec.decode(&data, mask, b)?;
                    // The header is in both counts.
                    let bytes = d.bytes + peek - header_len(&data);
                    let nodes: Vec<u32> = (0..b.n_id.len() as u32)
                        .filter(|&r| bbox.contains(b.n_lon[r as usize], b.n_lat[r as usize]))
                        .collect();
                    let ways: Vec<u32> = (0..b.w_id.len() as u32)
                        .filter(|&r| any_in(bbox, b.way_lons(r), b.way_lats(r)))
                        .collect();
                    let rels: Vec<u32> = (0..b.r_id.len() as u32)
                        .filter(|&r| {
                            b.r_mem[r as usize].range().any(|m| {
                                let g = b.m_geom[m].range();
                                any_in(bbox, &b.g_lon[g.clone()], &b.g_lat[g])
                            })
                        })
                        .collect();
                    let mut outside = Vec::new();
                    for &r in &ways {
                        let (ids, lons, lats) = (b.way_refs(r), b.way_lons(r), b.way_lats(r));
                        for i in 0..ids.len() {
                            if lons[i] != NO_COORD && !bbox.contains(lons[i], lats[i]) {
                                outside.push((ids[i], lons[i], lats[i]));
                            }
                        }
                    }
                    sink.add(b, &nodes, &ways, &rels)?;
                    Ok(BlockOut {
                        bytes,
                        nodes: nodes.len() as u64,
                        ways: ways.len() as u64,
                        rels: rels.iter().map(|&r| b.r_id[r as usize]).collect(),
                        outside,
                    })
                },
            )
            .collect()
    };
    let mut selected_rels: HashSet<i64> = HashSet::new();
    let mut outside: Vec<(i64, i32, i32)> = Vec::new();
    for o in outs {
        let o = o?;
        st.bytes_read += o.bytes;
        st.nodes_in_box += o.nodes;
        st.ways += o.ways;
        selected_rels.extend(o.rels);
        outside.extend(o.outside);
    }
    st.relations = selected_rels.len() as u64;

    // Nodes of selected ways that lie outside the box: their position is
    // known from the way, so their block is found without the ID map.
    outside.par_sort_unstable();
    outside.dedup_by_key(|v| v.0);
    st.way_nodes_outside = outside.len() as u64;
    let mut by_tile: HashMap<Tile, Vec<i64>> = HashMap::new();
    for &(id, lon, lat) in &outside {
        by_tile
            .entry(store.dir.root_of(Tile::of_point(lon, lat, ZMAX)))
            .or_default()
            .push(id);
    }
    // A node is in one of its root's blocks; which one, only the ID map
    // knows, and reading them all is cheaper than asking it per node.
    let by_block: Vec<(Tile, &Vec<i64>)> = by_tile
        .iter()
        .flat_map(|(t, ids)| store.dir.parts(*t).map(move |p| (p.0, ids)))
        .collect();
    st.node_blocks_read = by_block.len();
    {
        let store = &*store;
        st.node_bytes_read = by_block
            .par_iter()
            .map_init(
                || (Decoder::new(), Batch::new()),
                |(dec, b), (t, ids)| -> Result<u64> {
                    let Some(ext) = store.dir.get(*t) else {
                        return Ok(0);
                    };
                    let dec = dec.as_mut().map_err(|e| anyhow::anyhow!("{e}"))?;
                    b.clear();
                    let d = dec.decode(&store.bytes(ext)?, M_NT | M_NU | M_TAGS | M_META, b)?;
                    let rows: Vec<u32> = (0..b.n_id.len() as u32)
                        .filter(|&r| ids.binary_search(&b.n_id[r as usize]).is_ok())
                        .collect();
                    sink.add(b, &rows, &[], &[])?;
                    Ok(d.bytes)
                },
            )
            .collect::<Result<Vec<u64>>>()?
            .into_iter()
            .sum();
    }

    // Parent relations, recursively. The spatial index cannot find a
    // relation by one of its member relations; the relation table can.
    let mut queue: Vec<i64> = selected_rels.iter().copied().collect();
    let mut dec = Decoder::new()?;
    let mut b = Batch::new();
    while let Some(child) = queue.pop() {
        let parents: Vec<i64> = store.parents_of(child).collect();
        for p in parents {
            if !selected_rels.insert(p) {
                continue;
            }
            let root = store.idmap_get(REL, p)?;
            let Some(ext) = store.dir.get(root) else {
                continue;
            };
            b.clear();
            st.parent_bytes_read += dec.decode(&store.bytes(ext)?, M_ALL, &mut b)?.bytes;
            if let Some(row) = (0..b.r_id.len() as u32).find(|&r| b.r_id[r as usize] == p) {
                sink.add(&b, &[], &[], &[row])?;
                st.parent_relations += 1;
                queue.push(p);
            }
        }
    }
    Ok(st)
}

/// Every element of the file.
pub fn export(store: &Store, sink: &PbfSink) -> Result<()> {
    let blocks: Vec<_> = store.dir.iter().collect();
    blocks
        .par_iter()
        .map_init(
            || (Decoder::new(), Batch::new()),
            |(dec, b), (_, ext)| -> Result<()> {
                let dec = dec.as_mut().map_err(|e| anyhow::anyhow!("{e}"))?;
                b.clear();
                dec.decode(&store.bytes(*ext)?, M_ALL, b)?;
                let n: Vec<u32> = (0..b.n_id.len() as u32).collect();
                let w: Vec<u32> = (0..b.w_id.len() as u32).collect();
                let r: Vec<u32> = (0..b.r_id.len() as u32).collect();
                sink.add(b, &n, &w, &r)
            },
        )
        .collect::<Result<Vec<()>>>()?;
    Ok(())
}

/// Number of relation members of type relation in a batch row (used by
/// callers that maintain the relation table).
pub fn relation_members(b: &Batch, row: u32) -> impl Iterator<Item = i64> + '_ {
    b.r_mem[row as usize]
        .range()
        .filter(|&m| b.m_type[m] == MEMBER_REL)
        .map(|m| b.m_ref[m])
}
