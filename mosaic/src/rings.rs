//! Ring assembly for multipolygon and boundary relations.
//!
//! A relation stores the coordinates of every member way. The rings are
//! stored next to them as a recipe: which members, in which order and
//! direction, close each ring. A reader builds polygon rings by
//! concatenating member coordinates as the recipe says; it needs no search
//! and no other record.
//!
//! Recipe words: `[rings << 1 | incomplete]`, then per ring
//! `[parts << 1 | inner]` followed by `parts` words `member << 1 | reversed`,
//! where `member` is the index within the relation's member list.
//! `incomplete` is set when some way member with geometry is in no ring.
//!
//! Ways are joined where their end points have the same coordinates. A ring
//! has at least four vertices and its first and last are equal; a loop of
//! fewer vertices (two ways over the same segment, a closed way of three
//! nodes) is not a ring and its ways stay out. Nothing else about validity
//! is checked: rings may touch or cross if the member ways do.

use crate::batch::{Batch, MEMBER_WAY};
use crate::tile::NO_COORD;
use std::collections::HashMap;

pub fn is_area_relation(b: &Batch, row: u32) -> bool {
    for i in b.r_tag[row as usize].range() {
        if b.strings.get(b.rt_key[i]) == b"type" {
            let v = b.strings.get(b.rt_val[i]);
            return v == b"multipolygon" || v == b"boundary";
        }
    }
    false
}

/// Assemble the rings of relation `row`. Returns an empty recipe when the
/// relation has no way member with geometry.
pub fn assemble(b: &Batch, row: u32) -> Vec<u32> {
    let mem = b.r_mem[row as usize];
    let base = mem.start as usize;
    // (member index, first vertex, last vertex, vertices)
    let mut open: Vec<(u32, (i32, i32), (i32, i32), usize)> = Vec::new();
    let mut rings: Vec<Vec<u32>> = Vec::new();
    let mut ways = 0usize;
    let mut used_all = true;
    for m in mem.range() {
        if b.m_type[m] != MEMBER_WAY {
            continue;
        }
        let g = b.m_geom[m].range();
        if g.len() < 2 {
            continue;
        }
        ways += 1;
        // A way with a vertex whose node is not in the file closes nothing.
        if b.g_lon[g.clone()].contains(&NO_COORD) {
            used_all = false;
            continue;
        }
        let a = (b.g_lon[g.start], b.g_lat[g.start]);
        let z = (b.g_lon[g.end - 1], b.g_lat[g.end - 1]);
        let idx = (m - base) as u32;
        if a == z {
            if g.len() >= 4 {
                rings.push(vec![idx << 1]);
            } else {
                used_all = false;
            }
        } else {
            open.push((idx, a, z, g.len()));
        }
    }
    if ways == 0 {
        return Vec::new();
    }
    if !open.is_empty() {
        let mut ends: HashMap<(i32, i32), Vec<u32>> = HashMap::with_capacity(open.len() * 2);
        for (i, &(_, a, z, _)) in open.iter().enumerate() {
            ends.entry(a).or_default().push(i as u32);
            ends.entry(z).or_default().push(i as u32);
        }
        let mut used = vec![false; open.len()];
        for start in 0..open.len() {
            if used[start] {
                continue;
            }
            used[start] = true;
            let origin = open[start].1;
            let mut at = open[start].2;
            let mut parts = vec![open[start].0 << 1];
            // Vertices of the ring so far; a joint counts once.
            let mut vertices = open[start].3;
            let mut closed = false;
            loop {
                if at == origin {
                    closed = true;
                    break;
                }
                let next = ends
                    .get(&at)
                    .and_then(|c| c.iter().copied().find(|&j| !used[j as usize]));
                let Some(j) = next else { break };
                let (idx, a, z, len) = open[j as usize];
                used[j as usize] = true;
                vertices += len - 1;
                if a == at {
                    parts.push(idx << 1);
                    at = z;
                } else {
                    parts.push((idx << 1) | 1);
                    at = a;
                }
            }
            if closed && vertices >= 4 {
                rings.push(parts);
            } else {
                used_all = false;
            }
        }
    }
    let inner = b"inner";
    let mut out = Vec::with_capacity(1 + rings.len() * 2);
    out.push(((rings.len() as u32) << 1) | (!used_all) as u32);
    for parts in &rings {
        let is_inner = parts
            .iter()
            .all(|&p| b.strings.get(b.m_role[base + (p >> 1) as usize]) == inner);
        out.push(((parts.len() as u32) << 1) | is_inner as u32);
        out.extend_from_slice(parts);
    }
    out
}

/// Expand a recipe into rings of coordinates: `(inner, lons, lats)`.
pub fn expand(b: &Batch, row: u32) -> Vec<(bool, Vec<i32>, Vec<i32>)> {
    let words = &b.ring[b.r_ring[row as usize].range()];
    let base = b.r_mem[row as usize].start as usize;
    let mut out = Vec::new();
    let Some((&head, mut rest)) = words.split_first() else {
        return out;
    };
    for _ in 0..(head >> 1) {
        let Some((&h, r)) = rest.split_first() else {
            break;
        };
        let n = (h >> 1) as usize;
        if r.len() < n {
            break;
        }
        let (mut lons, mut lats) = (Vec::new(), Vec::new());
        for &p in &r[..n] {
            let m = base + (p >> 1) as usize;
            let Some(g) = b.m_geom.get(m).map(|s| s.range()) else {
                continue;
            };
            let skip = usize::from(!lons.is_empty());
            if p & 1 == 0 {
                lons.extend(b.g_lon[g.clone()].iter().skip(skip));
                lats.extend(b.g_lat[g].iter().skip(skip));
            } else {
                lons.extend(b.g_lon[g.clone()].iter().rev().skip(skip));
                lats.extend(b.g_lat[g].iter().rev().skip(skip));
            }
        }
        out.push((h & 1 != 0, lons, lats));
        rest = &r[n..];
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::batch::{Meta, MEMBER_NODE};

    #[test]
    fn two_halves_and_a_hole() {
        let mut b = Batch::new();
        let ty = b.strings.intern(b"type");
        let mp = b.strings.intern(b"multipolygon");
        let outer = b.strings.intern(b"outer");
        let inner = b.strings.intern(b"inner");
        b.push_rel(1, Meta::default());
        b.push_rel_tag(ty, mp);
        // Outer ring in two halves, the second stored against the direction.
        b.push_member(MEMBER_WAY, 10, outer);
        for (x, y) in [(0, 0), (10, 0), (10, 10)] {
            b.push_member_coord(x, y);
        }
        b.push_member(MEMBER_NODE, 5, 0);
        b.push_member_coord(1, 1);
        b.push_member(MEMBER_WAY, 11, outer);
        for (x, y) in [(0, 0), (0, 10), (10, 10)] {
            b.push_member_coord(x, y);
        }
        b.push_member(MEMBER_WAY, 12, inner);
        for (x, y) in [(2, 2), (4, 2), (4, 4), (2, 2)] {
            b.push_member_coord(x, y);
        }
        assert!(is_area_relation(&b, 0));
        let words = assemble(&b, 0);
        b.set_rings(&words);
        assert_eq!(words[0], 2 << 1);
        let rings = expand(&b, 0);
        assert_eq!(rings.len(), 2);
        let hole = rings.iter().find(|r| r.0).unwrap();
        assert_eq!(hole.1, vec![2, 4, 4, 2]);
        let shell = rings.iter().find(|r| !r.0).unwrap();
        assert_eq!(shell.1, vec![0, 10, 10, 0, 0]);
        assert_eq!(shell.2, vec![0, 0, 10, 10, 0]);
    }

    #[test]
    fn unclosed_is_flagged() {
        let mut b = Batch::new();
        b.push_rel(1, Meta::default());
        b.push_member(MEMBER_WAY, 10, 0);
        for (x, y) in [(0, 0), (10, 0)] {
            b.push_member_coord(x, y);
        }
        assert_eq!(assemble(&b, 0), vec![1]);
    }

    /// A loop of fewer than four vertices is not a ring, whether it is one
    /// way or several, and its ways count as left over.
    #[test]
    fn short_loops_are_not_rings() {
        // Two ways over the same segment: A-B, B-A.
        let mut b = Batch::new();
        b.push_rel(1, Meta::default());
        b.push_member(MEMBER_WAY, 10, 0);
        for (x, y) in [(0, 0), (10, 0)] {
            b.push_member_coord(x, y);
        }
        b.push_member(MEMBER_WAY, 11, 0);
        for (x, y) in [(10, 0), (0, 0)] {
            b.push_member_coord(x, y);
        }
        assert_eq!(assemble(&b, 0), vec![1]);

        // A closed way of three nodes, next to a real ring.
        let mut b = Batch::new();
        b.push_rel(1, Meta::default());
        b.push_member(MEMBER_WAY, 10, 0);
        for (x, y) in [(0, 0), (10, 0), (0, 0)] {
            b.push_member_coord(x, y);
        }
        b.push_member(MEMBER_WAY, 11, 0);
        for (x, y) in [(0, 0), (10, 0), (10, 10), (0, 0)] {
            b.push_member_coord(x, y);
        }
        let words = assemble(&b, 0);
        assert_eq!(words, vec![(1 << 1) | 1, 1 << 1, 1 << 1]);
        b.set_rings(&words);
        let rings = expand(&b, 0);
        assert_eq!(rings.len(), 1);
        assert_eq!(rings[0].1.len(), 4);

        // Three ways of two nodes each make the smallest ring of several ways.
        let mut b = Batch::new();
        b.push_rel(1, Meta::default());
        for (id, pts) in [
            (10, [(0, 0), (10, 0)]),
            (11, [(10, 10), (10, 0)]),
            (12, [(10, 10), (0, 0)]),
        ] {
            b.push_member(MEMBER_WAY, id, 0);
            for (x, y) in pts {
                b.push_member_coord(x, y);
            }
        }
        let words = assemble(&b, 0);
        assert_eq!(words[0], 1 << 1);
        b.set_rings(&words);
        let rings = expand(&b, 0);
        assert_eq!(rings[0].1, vec![0, 10, 10, 0]);
        assert_eq!(rings[0].2, vec![0, 0, 10, 0]);
    }
}
