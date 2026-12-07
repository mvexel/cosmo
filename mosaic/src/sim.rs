//! Measurements on an input too large to convert here: the size of the node
//! ID map, and the amount of geometry relations would carry.
//!
//! # Node ID map
//!
//! The ID map stores, for runs of consecutive node IDs, the block that holds
//! them. How long the runs are depends on how the IDs of one area interleave
//! with the IDs of others, which a regional extract cannot show: in an
//! extract the IDs of every other region are simply absent. This measures it
//! on the input itself, in two passes over its nodes and without writing a
//! file:
//!
//! 1. count nodes per zoom-16 tile and derive the block tree the build would
//!    produce (a subtree is one block when it holds at most
//!    `nodes_per_block` nodes);
//! 2. feed every node's (ID, block) to the same page builder the build uses
//!    and add up the encoded pages.
//!
//! The tree is an approximation: the build bounds blocks by a weight that
//! includes ways and relations. `nodes_per_block` is calibrated on an input
//! that was also converted for real.

use crate::pbf::PbfIndex;
use crate::store::{IdMapBuilder, PAGE_BITS};
use crate::tile::{interleave, ux, uy, Tile, ZMAX};
use crate::util::Phases;
use anyhow::Result;
use rayon::prelude::*;
use std::path::Path;
use std::sync::atomic::{AtomicU16, Ordering};

/// Zoom-16 cell of a point, in Morton order (the order of the pyramid).
#[inline]
fn cell(lon: i32, lat: i32) -> usize {
    interleave(ux(lon) >> 16, uy(lat) >> 16) as usize
}

pub fn node_idmap(input: &Path, nodes_per_block: u64) -> Result<()> {
    let mut ph = Phases::default();
    let idx = PbfIndex::open(input)?;
    ph.mark("index blobs");

    // Pass 1: nodes per zoom-16 cell, saturating.
    let mut c16: Vec<u16> = vec![0; 1 << 32];
    {
        let ptr = c16.as_mut_ptr() as usize;
        let bump = |i: usize| {
            // SAFETY: `i` is below 2^32, the length of `c16`; the vector is
            // not otherwise accessed while the workers run, and AtomicU16
            // has the layout of u16.
            let a = unsafe { AtomicU16::from_ptr((ptr as *mut u16).add(i)) };
            // Count up to the largest value and stay there.
            let mut v = a.load(Ordering::Relaxed);
            while v != u16::MAX {
                match a.compare_exchange_weak(v, v + 1, Ordering::Relaxed, Ordering::Relaxed) {
                    Ok(_) => break,
                    Err(now) => v = now,
                }
            }
        };
        idx.unordered(idx.node_range(), |block| {
            for g in block.groups() {
                for n in g.dense_nodes() {
                    bump(cell(n.decimicro_lon(), n.decimicro_lat()));
                }
                for n in g.nodes() {
                    bump(cell(n.decimicro_lon(), n.decimicro_lat()));
                }
            }
            Ok(())
        })?;
    }
    ph.mark("count nodes per tile");

    // Pyramid of counts, zoom 15 down to 0. Saturating: only "more than the
    // bound" matters.
    let total: u64 = c16
        .par_chunks(1 << 20)
        .map(|c| c.iter().map(|&v| v as u64).sum::<u64>())
        .sum();
    let mut pyr: Vec<Vec<u32>> = Vec::new();
    let mut prev: Vec<u32> = c16
        .par_chunks(4)
        .map(|c| c.iter().map(|&v| v as u32).sum())
        .collect();
    for _z in (0..15).rev() {
        let next: Vec<u32> = prev
            .par_chunks(4)
            .map(|c| c.iter().fold(0u32, |a, &v| a.saturating_add(v)))
            .collect();
        pyr.push(prev);
        prev = next;
    }
    pyr.push(prev);
    pyr.reverse(); // pyr[z] for z in 0..=15

    // Block roots: for every zoom-16 cell that holds nodes, the zoom of its
    // root plus one (zero: no nodes).
    let mut root_z: Vec<u8> = vec![0; 1 << 32];
    let mut blocks = 0u64;
    let mut by_zoom = [0u64; ZMAX as usize + 1];
    fn assign(
        z: u8,
        i: usize,
        pyr: &[Vec<u32>],
        c16: &[u16],
        bound: u64,
        root_z: &mut [u8],
        blocks: &mut u64,
        by_zoom: &mut [u64],
    ) {
        let count = if z == ZMAX {
            c16[i] as u64
        } else {
            pyr[z as usize][i] as u64
        };
        if count == 0 {
            return;
        }
        if count <= bound || z == ZMAX {
            let shift = 2 * (ZMAX - z) as usize;
            root_z[i << shift..(i + 1) << shift].fill(z + 1);
            *blocks += 1;
            by_zoom[z as usize] += 1;
            return;
        }
        for k in 0..4 {
            assign(z + 1, i * 4 + k, pyr, c16, bound, root_z, blocks, by_zoom);
        }
    }
    assign(
        0,
        0,
        &pyr,
        &c16,
        nodes_per_block,
        &mut root_z,
        &mut blocks,
        &mut by_zoom,
    );
    drop(pyr);
    drop(c16);
    ph.mark("derive block tree");

    // Pass 2: runs of (ID, block) through the page builder.
    let mut map = IdMapBuilder::default();
    let mut count = 0u64;
    let mut runs_in = 0u64;
    let root_of = |lon: i32, lat: i32| -> Tile {
        let (x, y) = (ux(lon) >> 16, uy(lat) >> 16);
        let z = root_z[interleave(x, y) as usize]
            .saturating_sub(1)
            .min(ZMAX);
        Tile::new(z, x >> (ZMAX - z), y >> (ZMAX - z))
    };
    idx.ordered(
        idx.node_range(),
        |block| {
            let mut runs: Vec<(i64, Tile)> = Vec::new();
            let mut n_nodes = 0u64;
            let mut last = (Tile::ABSENT, u64::MAX);
            let mut note = |id: i64, t: Tile| {
                n_nodes += 1;
                let page = id as u64 >> PAGE_BITS;
                if t != last.0 || page != last.1 {
                    runs.push((id, t));
                    last = (t, page);
                }
            };
            for g in block.groups() {
                for n in g.dense_nodes() {
                    note(n.id(), root_of(n.decimicro_lon(), n.decimicro_lat()));
                }
                for n in g.nodes() {
                    note(n.id(), root_of(n.decimicro_lon(), n.decimicro_lat()));
                }
            }
            Ok((n_nodes, runs))
        },
        |(n, runs)| {
            count += n;
            runs_in += runs.len() as u64;
            for (id, t) in runs {
                map.push(id, t)?;
            }
            Ok(())
        },
    )?;
    map.finish();
    ph.mark("build ID map pages");

    let bytes: u64 = map.done.iter().map(|p| p.1.len() as u64).sum();
    let pages = map.done.len() as u64;
    // The page table costs two varints per page: offset in units, length.
    println!("nodes: {count} ({total} counted in pass 1)");
    println!(
        "block tree: {blocks} leaf blocks at {nodes_per_block} nodes per block at most, mean {:.0} nodes; by zoom {:?}",
        count as f64 / blocks.max(1) as f64,
        by_zoom
    );
    println!(
        "node ID map: {pages} pages, {} runs, {:.1} MiB, {:.3} bytes per node, mean page {:.0} bytes",
        map.runs,
        bytes as f64 / 1048576.0,
        bytes as f64 / count.max(1) as f64,
        bytes as f64 / pages.max(1) as f64
    );
    let _ = runs_in;
    for (name, wall, cpu) in &ph.rows {
        println!("  {name}: {wall:.2} s wall, {cpu:.2} s cpu");
    }
    println!("peak RSS {:.0} MiB", crate::util::peak_rss_mib());
    Ok(())
}

/// How much geometry the relations of an input would carry, without
/// resolving any coordinate: a relation holds one vertex per node of each
/// member way and one per member node. Two passes: nodes per way, then the
/// relations.
///
/// In an extract a member may be missing; a missing way counts nothing, a
/// missing node counts one, so the figure is an upper bound there. On a
/// planet it is exact.
pub fn relation_load(input: &Path, bound: u64) -> Result<()> {
    let mut ph = Phases::default();
    let idx = PbfIndex::open(input)?;
    ph.mark("index blobs");

    // Nodes per way, by way ID.
    const MAX_WAYS: usize = 1 << 31;
    let mut per_way: Vec<u16> = vec![0; MAX_WAYS];
    let (ways, refs) = {
        let ptr = per_way.as_mut_ptr() as usize;
        let parts = idx.unordered(idx.way_range(), |block| {
            let (mut ways, mut refs) = (0u64, 0u64);
            for g in block.groups() {
                for w in g.ways() {
                    let n = w.refs().count();
                    let id = w.id();
                    if id < 0 || id as usize >= MAX_WAYS {
                        anyhow::bail!("way ID {id} is out of range for this measurement");
                    }
                    // SAFETY: `id` is below the length of `per_way`; the
                    // vector is not otherwise accessed while the workers
                    // run, and AtomicU16 has the layout of u16.
                    let a = unsafe { AtomicU16::from_ptr((ptr as *mut u16).add(id as usize)) };
                    a.store(n.min(u16::MAX as usize) as u16, Ordering::Relaxed);
                    ways += 1;
                    refs += n as u64;
                }
            }
            Ok((ways, refs))
        })?;
        parts
            .iter()
            .fold((0u64, 0u64), |a, p| (a.0 + p.0, a.1 + p.1))
    };
    ph.mark("count nodes per way");

    #[derive(Default, Clone)]
    struct Acc {
        relations: u64,
        members: [u64; 3],
        /// Vertices by kind: multipolygon or boundary, route, other.
        vertices: [u64; 3],
        count: [u64; 3],
        /// Relations by log2 of their vertex count.
        hist: [u64; 32],
        hist_vertices: [u64; 32],
        /// Relations heavier than the block bound: count, vertices.
        over: [u64; 2],
        over16: [u64; 2],
        largest: (u64, i64),
        missing_ways: u64,
    }
    let per_way = &per_way;
    let parts = idx.unordered(idx.rel_range(), |block| {
        let mut a = Acc::default();
        for g in block.groups() {
            for r in g.relations() {
                let mut kind = 2usize;
                let mut tags = 0u64;
                for (k, v) in r.tags() {
                    tags += 1;
                    if k == "type" {
                        kind = match v {
                            "multipolygon" | "boundary" => 0,
                            "route" => 1,
                            _ => 2,
                        };
                    }
                }
                let (mut v, mut m) = (0u64, 0u64);
                for mem in r.members() {
                    m += 1;
                    match mem.member_type {
                        osmpbf::RelMemberType::Node => {
                            a.members[0] += 1;
                            v += 1;
                        }
                        osmpbf::RelMemberType::Way => {
                            a.members[1] += 1;
                            let n =
                                per_way.get(mem.member_id as usize).copied().unwrap_or(0) as u64;
                            a.missing_ways += (n == 0) as u64;
                            v += n;
                        }
                        osmpbf::RelMemberType::Relation => a.members[2] += 1,
                    }
                }
                a.relations += 1;
                a.vertices[kind] += v;
                a.count[kind] += 1;
                let bucket = (64 - v.leading_zeros()) as usize;
                a.hist[bucket.min(31)] += 1;
                a.hist_vertices[bucket.min(31)] += v;
                let weight = 16 + 4 * tags + 4 * m + 4 * v;
                if weight > bound {
                    a.over[0] += 1;
                    a.over[1] += v;
                }
                if weight > 16 * bound {
                    a.over16[0] += 1;
                    a.over16[1] += v;
                }
                if v > a.largest.0 {
                    a.largest = (v, r.id());
                }
            }
        }
        Ok(a)
    })?;
    ph.mark("relations");
    let mut t = Acc::default();
    for p in &parts {
        t.relations += p.relations;
        t.missing_ways += p.missing_ways;
        for i in 0..3 {
            t.members[i] += p.members[i];
            t.vertices[i] += p.vertices[i];
            t.count[i] += p.count[i];
        }
        for i in 0..32 {
            t.hist[i] += p.hist[i];
            t.hist_vertices[i] += p.hist_vertices[i];
        }
        for i in 0..2 {
            t.over[i] += p.over[i];
            t.over16[i] += p.over16[i];
        }
        if p.largest.0 > t.largest.0 {
            t.largest = p.largest;
        }
    }
    let total: u64 = t.vertices.iter().sum();
    println!("ways: {ways} with {refs} node refs");
    println!(
        "relations: {} with {} node, {} way and {} relation members; {} way members are not in the input",
        t.relations, t.members[0], t.members[1], t.members[2], t.missing_ways
    );
    println!(
        "relation vertices: {total}, {:.1}% of the way node refs",
        100.0 * total as f64 / refs.max(1) as f64
    );
    for (i, name) in ["multipolygon and boundary", "route", "other"]
        .iter()
        .enumerate()
    {
        println!(
            "  {name}: {} relations, {} vertices",
            t.count[i], t.vertices[i]
        );
    }
    println!(
        "heavier than one block ({bound}): {} relations with {} vertices ({:.1}% of all); heavier than 16 blocks: {} with {} vertices",
        t.over[0],
        t.over[1],
        100.0 * t.over[1] as f64 / total.max(1) as f64,
        t.over16[0],
        t.over16[1]
    );
    println!(
        "largest: relation {} with {} vertices",
        t.largest.1, t.largest.0
    );
    println!("by vertex count (up to, relations, vertices):");
    for i in 0..32 {
        if t.hist[i] > 0 {
            let upto = if i == 0 { 0 } else { (1u64 << i) - 1 };
            println!("  {upto:>12} {:>10} {:>14}", t.hist[i], t.hist_vertices[i]);
        }
    }
    for (name, wall, cpu) in &ph.rows {
        println!("  {name}: {wall:.2} s wall, {cpu:.2} s cpu");
    }
    println!("peak RSS {:.0} MiB", crate::util::peak_rss_mib());
    Ok(())
}
