//! Cutting a planet diff down to a region.
//!
//! The prototype is tested on a regional file with real planet diffs. Both
//! `mosaic apply` and the reference (`osmium apply-changes`) are given the
//! same regional diff, so this filter is test preparation, not part of what
//! is under test. It keeps the file referentially complete, the way a planet
//! is:
//!
//! - a node change is kept if the node is in the file or its new position
//!   is in the region;
//! - a way change is kept if all its nodes are then in the file; a way in
//!   the file that gains a node from outside leaves the file (a delete is
//!   written for it);
//! - a relation change is kept if the relation is in the file or one of its
//!   members is.

use crate::batch::{Batch, MEMBER_NODE, MEMBER_WAY};
use crate::block::{Decoder, M_NT, M_NU, M_R, M_W};
use crate::osc::{self, Change};
use crate::store::{Store, NODE, REL, WAY};
use crate::tile::{BBox, Tile};
use anyhow::{bail, Context, Result};
use rayon::prelude::*;
use std::collections::{HashMap, HashSet};
use std::path::Path;

/// A box, optionally narrowed to a polygon (Osmosis .poly file).
pub struct Region {
    bbox: BBox,
    rings: Vec<Vec<(f64, f64)>>,
}

impl Region {
    pub fn from_bbox(bbox: BBox) -> Region {
        Region {
            bbox,
            rings: Vec::new(),
        }
    }

    pub fn from_poly(path: &Path) -> Result<Region> {
        let text =
            std::fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
        let mut lines = text.lines().map(str::trim).filter(|l| !l.is_empty());
        lines.next().context("empty polygon file")?;
        let mut rings = Vec::new();
        let mut bbox = BBox::EMPTY;
        while let Some(header) = lines.next() {
            if header == "END" {
                break;
            }
            let mut ring = Vec::new();
            for l in lines.by_ref() {
                if l == "END" {
                    break;
                }
                let mut it = l.split_whitespace();
                let x: f64 = it
                    .next()
                    .context("polygon vertex")?
                    .parse()
                    .context("polygon longitude")?;
                let y: f64 = it
                    .next()
                    .context("polygon vertex")?
                    .parse()
                    .context("polygon latitude")?;
                bbox.add((x * 1e7).floor() as i32, (y * 1e7).floor() as i32);
                bbox.add((x * 1e7).ceil() as i32, (y * 1e7).ceil() as i32);
                ring.push((x, y));
            }
            if ring.len() < 3 {
                bail!("polygon ring with fewer than three vertices");
            }
            rings.push(ring);
        }
        if rings.is_empty() {
            bail!("no rings in {}", path.display());
        }
        Ok(Region { bbox, rings })
    }

    /// Even-odd rule over all rings, so holes are honoured.
    pub fn contains(&self, lon: i32, lat: i32) -> bool {
        if !self.bbox.contains(lon, lat) {
            return false;
        }
        if self.rings.is_empty() {
            return true;
        }
        let (x, y) = (lon as f64 * 1e-7, lat as f64 * 1e-7);
        let mut inside = false;
        for ring in &self.rings {
            let mut j = ring.len() - 1;
            for i in 0..ring.len() {
                let (xi, yi) = ring[i];
                let (xj, yj) = ring[j];
                if (yi > y) != (yj > y) && x < (xj - xi) * (y - yi) / (yj - yi) + xi {
                    inside = !inside;
                }
                j = i;
            }
        }
        inside
    }
}

#[derive(Default, Debug, Clone)]
pub struct RegionStats {
    pub input: [u64; 3],
    pub kept: [u64; 3],
    pub ways_leaving: u64,
    pub lookups: [u64; 3],
}

/// Which of the IDs are in the file.
fn present(store: &mut Store, ty: usize, ids: &mut Vec<i64>) -> Result<HashSet<i64>> {
    ids.sort_unstable();
    ids.dedup();
    let mut by_root: HashMap<Tile, Vec<i64>> = HashMap::new();
    for &id in ids.iter() {
        let root = store.idmap_get(ty, id)?;
        if root != Tile::ABSENT {
            by_root.entry(root).or_default().push(id);
        }
    }
    store.idmap_trim_cache();
    let groups: Vec<(Tile, Vec<i64>)> = by_root.into_iter().collect();
    let mask = [M_NT | M_NU, M_W, M_R][ty];
    let store = &*store;
    let found: Vec<Result<Vec<i64>>> = groups
        .par_iter()
        .map_init(
            || (Decoder::new(), Batch::new()),
            |(dec, b), (root, ids)| {
                let Some(ext) = store.dir.get(*root) else {
                    return Ok(Vec::new());
                };
                let dec = dec.as_mut().map_err(|e| anyhow::anyhow!("{e}"))?;
                b.clear();
                dec.decode(&store.bytes(ext)?, mask, b)?;
                let have: &[i64] = match ty {
                    NODE => &b.n_id,
                    WAY => &b.w_id,
                    _ => &b.r_id,
                };
                Ok(have
                    .iter()
                    .copied()
                    .filter(|h| ids.binary_search(h).is_ok())
                    .collect())
            },
        )
        .collect();
    let mut out = HashSet::new();
    for f in found {
        out.extend(f?);
    }
    Ok(out)
}

pub fn filter(
    store: &mut Store,
    changes: &[Change],
    region: &Region,
) -> Result<(Vec<Change>, RegionStats)> {
    let mut st = RegionStats::default();
    for c in changes {
        st.input[c.kind as usize] += 1;
    }
    let latest = osc::latest(changes);
    let mut out: Vec<Change> = Vec::new();

    // Nodes. A new node outside the region is dropped without a lookup.
    let in_region = |c: &Change| !c.delete && region.contains(c.lon, c.lat);
    let mut ask: Vec<i64> = latest
        .iter()
        .filter(|c| c.kind == 0 && !in_region(c) && (c.delete || c.version > 1))
        .map(|c| c.id)
        .collect();
    st.lookups[NODE] += ask.len() as u64;
    let have = present(store, NODE, &mut ask)?;
    // Whether a node of this diff is in the file once the diff is applied.
    let mut node_after: HashMap<i64, bool> = HashMap::new();
    for c in latest.iter().filter(|c| c.kind == 0) {
        let exists = have.contains(&c.id);
        let keep = exists || in_region(c);
        if keep {
            out.push((*c).clone());
            st.kept[NODE] += 1;
        }
        node_after.insert(c.id, keep && !c.delete);
    }

    // Ways.
    let mut ask: Vec<i64> = latest
        .iter()
        .filter(|c| c.kind == 1)
        .map(|c| c.id)
        .collect();
    st.lookups[WAY] += ask.len() as u64;
    let have_ways = present(store, WAY, &mut ask)?;
    let mut ask: Vec<i64> = latest
        .iter()
        .filter(|c| c.kind == 1 && !c.delete)
        .flat_map(|c| c.refs.iter().copied())
        .filter(|r| !node_after.contains_key(r))
        .collect();
    st.lookups[NODE] += ask.len() as u64;
    let have_nodes = present(store, NODE, &mut ask)?;
    let mut way_after: HashMap<i64, bool> = HashMap::new();
    for c in latest.iter().filter(|c| c.kind == 1) {
        let exists = have_ways.contains(&c.id);
        if c.delete {
            if exists {
                out.push((*c).clone());
                st.kept[WAY] += 1;
            }
            way_after.insert(c.id, false);
            continue;
        }
        let complete = c.refs.iter().all(|r| {
            node_after
                .get(r)
                .copied()
                .unwrap_or_else(|| have_nodes.contains(r))
        });
        if complete {
            out.push((*c).clone());
            st.kept[WAY] += 1;
        } else if exists {
            let mut gone = (*c).clone();
            gone.delete = true;
            gone.refs.clear();
            gone.tags.clear();
            out.push(gone);
            st.kept[WAY] += 1;
            st.ways_leaving += 1;
        }
        way_after.insert(c.id, complete);
    }

    // Relations.
    let rels: Vec<&&Change> = latest.iter().filter(|c| c.kind == 2).collect();
    let mut ask: Vec<i64> = rels.iter().map(|c| c.id).collect();
    st.lookups[REL] += ask.len() as u64;
    let have_rels = present(store, REL, &mut ask)?;
    // Members of relations that are new to the file decide whether they
    // enter it.
    let fresh: Vec<&&&Change> = rels
        .iter()
        .filter(|c| !c.delete && !have_rels.contains(&c.id))
        .collect();
    let mut ask: [Vec<i64>; 3] = Default::default();
    for c in &fresh {
        for (ty, id, _) in &c.members {
            let known = match *ty {
                MEMBER_NODE => node_after.contains_key(id),
                MEMBER_WAY => way_after.contains_key(id),
                _ => false,
            };
            if !known {
                ask[*ty as usize].push(*id);
            }
        }
    }
    let mut member_in: [HashSet<i64>; 3] = Default::default();
    for ty in 0..3 {
        st.lookups[ty] += ask[ty].len() as u64;
        member_in[ty] = present(store, ty, &mut ask[ty])?;
    }
    for c in rels {
        let exists = have_rels.contains(&c.id);
        let keep = if c.delete {
            exists
        } else {
            exists
                || c.members.iter().any(|(ty, id, _)| match *ty {
                    MEMBER_NODE => node_after
                        .get(id)
                        .copied()
                        .unwrap_or_else(|| member_in[0].contains(id)),
                    MEMBER_WAY => way_after
                        .get(id)
                        .copied()
                        .unwrap_or_else(|| member_in[1].contains(id)),
                    _ => member_in[2].contains(id),
                })
        };
        if keep {
            out.push((*c).clone());
            st.kept[REL] += 1;
        }
    }
    Ok((out, st))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn polygon_with_hole() {
        let dir = std::env::temp_dir().join(format!("mosaic-poly-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("t.poly");
        std::fs::write(
            &p,
            "none\n1\n  0 0\n  10 0\n  10 10\n  0 10\n  0 0\nEND\n!2\n  4 4\n  6 4\n  6 6\n  4 6\n  4 4\nEND\nEND\n",
        )
        .unwrap();
        let r = Region::from_poly(&p).unwrap();
        let d = |v: f64| (v * 1e7) as i32;
        assert!(r.contains(d(1.0), d(1.0)));
        assert!(!r.contains(d(5.0), d(5.0)));
        assert!(!r.contains(d(11.0), d(5.0)));
        assert!(!r.contains(d(-1.0), d(5.0)));
        assert!(r.contains(d(9.5), d(9.5)));
        let b = Region::from_bbox(BBox {
            min_lon: 0,
            min_lat: 0,
            max_lon: 10,
            max_lat: 10,
        });
        assert!(b.contains(5, 5) && !b.contains(11, 5));
        std::fs::remove_dir_all(&dir).ok();
    }
}
