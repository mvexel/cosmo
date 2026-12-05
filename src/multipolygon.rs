//! Assembling `type=multipolygon` / `type=boundary` relations into polygons.
//!
//! Ported from osm-gpui's `multipolygon.rs`, with cosmo's plain `i64` ids.
//!
//! A multipolygon relation lists member ways with the roles `outer` and
//! `inner`. Several ways may make up one ring, in any order and direction;
//! this module joins them end to end into closed rings, sorts the rings into
//! outer and inner ones, and gives each inner ring (a hole) to the outer ring
//! that contains it. Everything here is pure: ways come in as node-id lists
//! and a coordinate lookup, polygons go out as node-id rings.
//!
//! The policy for bad data is "don't guess": any relation that can't be
//! assembled unambiguously into valid rings is reported as a [`Problem`] and
//! produces no geometry at all, rather than a half-right shape. The checks,
//! in order:
//!
//! - a member way that isn't in the input, appears twice, has fewer than two
//!   nodes, or has a node without a known position;
//! - an open way chain that doesn't close, or a node where three or more open
//!   ways end (the join would be a guess);
//! - a ring that touches itself at a node other than its closing one, or has
//!   no area;
//! - no outer ring at all, or an inner ring that no outer ring contains.
//!
//! Members that aren't ways, and ways whose role is neither `outer`, `inner`
//! nor empty (`label`, `admin_centre`, ...) are ignored. An empty role counts
//! as `outer`, except that when *every* way of a ring has an empty role the
//! ring is classified by containment instead: a ring nested inside an odd
//! number of other rings is a hole, including explicitly marked inner rings.
//!
//! Not checked: whether two rings cross each other.

use geo::algorithm::winding_order::Winding;
use geo_types::{Coord, LineString, MultiPolygon, Polygon as GeoPolygon};
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::hash::{BuildHasher, Hasher};
use std::sync::OnceLock;

/// A node id.
pub type NodeId = i64;
/// A way id.
pub type WayId = i64;

/// Hasher for sets and maps keyed by one node or way id. Every node of every
/// ring goes through such a set, and the default hasher costs several times
/// the rest of that work. Nothing here depends on the order a set or map
/// iterates in, so the key does not show in any output.
pub(crate) struct IdHasher {
    key: (u64, u64),
    hash: u64,
}

impl Hasher for IdHasher {
    fn finish(&self) -> u64 {
        self.hash
    }

    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.write_u64(u64::from(byte));
        }
    }

    fn write_u64(&mut self, value: u64) {
        // Two rounds of multiply-and-fold: IDs are dense runs of integers,
        // and the table takes its bucket from the low bits and its tag from
        // the high ones. The second multiplier is part of the key, so which
        // IDs share a bucket cannot be worked out from the IDs alone.
        let mixed = (self.hash ^ value ^ self.key.0).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let mixed = (mixed ^ (mixed >> 32)).wrapping_mul(self.key.1);
        self.hash = mixed ^ (mixed >> 29);
    }

    fn write_i64(&mut self, value: i64) {
        self.write_u64(value as u64);
    }
}

/// Makes [`IdHasher`]s with one key. The default key is drawn once per
/// process from the standard library's random hasher state, so a crafted
/// input cannot be made to fill one bucket of these tables.
#[derive(Clone, Copy)]
pub(crate) struct IdHashKey(u64, u64);

impl IdHashKey {
    fn from_seed(seed: u64) -> Self {
        let other = seed.rotate_left(32) ^ 0xD6E8_FEB8_6659_FD93;
        // An even multiplier would discard high bits.
        Self(seed, other | 1)
    }
}

impl Default for IdHashKey {
    fn default() -> Self {
        static KEY: OnceLock<u64> = OnceLock::new();
        let seed =
            *KEY.get_or_init(|| std::collections::hash_map::RandomState::new().hash_one(0x1D_u64));
        Self::from_seed(seed)
    }
}

impl BuildHasher for IdHashKey {
    type Hasher = IdHasher;

    fn build_hasher(&self) -> IdHasher {
        IdHasher {
            key: (self.0, self.1),
            hash: 0,
        }
    }
}

type IdSet = HashSet<i64, IdHashKey>;
pub(crate) type IdMap<V> = HashMap<i64, V, IdHashKey>;

/// Whether `tags` describe a relation that is assembled as an area: a
/// multipolygon or a boundary.
pub fn is_area_relation<T: crate::dsl::TagSource + ?Sized>(tags: &T) -> bool {
    matches!(tags.tag("type"), Some("multipolygon" | "boundary"))
}

/// One way member of a relation, as the assembler needs it.
#[derive(Debug, Clone, Copy)]
pub struct WayMember<'a> {
    pub way_id: WayId,
    pub role: &'a str,
    /// The way's node ids in order, or `None` when the way isn't in the input.
    pub nodes: Option<&'a [NodeId]>,
}

/// Why a relation couldn't be assembled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Problem {
    /// A member way is not in the input.
    MissingWay(WayId),
    /// The same way is listed twice.
    DuplicateMember(WayId),
    /// A member way has fewer than two nodes (or a closed one fewer than
    /// four).
    DegenerateWay(WayId),
    /// A node has no known position.
    MissingNode(NodeId),
    /// Three or more open ways end at this node, so joining them would be a
    /// guess.
    Branching(NodeId),
    /// Ways chain up but never close into a ring.
    Unclosed,
    /// A ring visits the same node twice (other than closing).
    SelfTouching(NodeId),
    /// A ring encloses no area.
    ZeroArea,
    /// No outer ring.
    NoOuter,
    /// An inner ring that no outer ring contains.
    UnmatchedInner,
}

impl Problem {
    /// A short stable name for the kind of problem, for summary counts.
    pub fn kind(&self) -> &'static str {
        match self {
            Problem::MissingWay(_) => "missing way",
            Problem::DuplicateMember(_) => "duplicate member",
            Problem::DegenerateWay(_) => "degenerate way",
            Problem::MissingNode(_) => "missing node",
            Problem::Branching(_) => "branching ways",
            Problem::Unclosed => "unclosed ring",
            Problem::SelfTouching(_) => "self-touching ring",
            Problem::ZeroArea => "zero-area ring",
            Problem::NoOuter => "no outer ring",
            Problem::UnmatchedInner => "unmatched inner ring",
        }
    }
}

impl fmt::Display for Problem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Problem::MissingWay(id) => write!(f, "member way {id} is not in the input"),
            Problem::DuplicateMember(id) => write!(f, "way {id} is listed twice"),
            Problem::DegenerateWay(id) => write!(f, "way {id} has too few nodes"),
            Problem::MissingNode(id) => write!(f, "node {id} has no known position"),
            Problem::Branching(id) => write!(f, "three or more ways end at node {id}"),
            Problem::SelfTouching(id) => write!(f, "a ring touches itself at node {id}"),
            other => f.write_str(other.kind()),
        }
    }
}

/// One outer ring and the holes inside it. Rings are closed node-id lists
/// (first id equals last id).
#[derive(Debug, Clone, PartialEq)]
pub struct Polygon {
    pub outer: Vec<NodeId>,
    pub inners: Vec<Vec<NodeId>>,
    /// Positions of `outer`'s nodes, closed like `outer`.
    pub outer_pts: Vec<(f64, f64)>,
    /// Positions of each inner ring's nodes, closed like `inners`.
    pub inner_pts: Vec<Vec<(f64, f64)>>,
    /// Outer area minus the holes', in the units of the coordinate lookup
    /// squared.
    pub area: f64,
}

/// A successfully assembled relation.
#[derive(Debug, Clone, PartialEq)]
pub struct Multipolygon {
    pub polygons: Vec<Polygon>,
}

impl Multipolygon {
    /// Sum of the polygons' areas (holes excluded).
    #[cfg(test)]
    pub fn area(&self) -> f64 {
        self.polygons.iter().map(|p| p.area).sum()
    }

    /// The relation as a `geo` multipolygon, with rings oriented per
    /// RFC 7946 (outer counter-clockwise, holes clockwise). The reference
    /// for [`Self::into_geo`].
    #[cfg(test)]
    pub fn to_geo(&self) -> MultiPolygon<f64> {
        use geo::orient::{Direction, Orient};
        let ring = |pts: &[(f64, f64)]| {
            LineString::new(pts.iter().map(|&(x, y)| Coord { x, y }).collect())
        };
        let polygons = self
            .polygons
            .iter()
            .map(|p| {
                GeoPolygon::new(
                    ring(&p.outer_pts),
                    p.inner_pts.iter().map(|r| ring(r)).collect(),
                )
            })
            .collect();
        MultiPolygon::new(polygons).orient(Direction::Default)
    }

    /// The relation as a `geo` multipolygon, with rings oriented per
    /// RFC 7946 (outer counter-clockwise, holes clockwise): what `geo`'s
    /// `orient` gives, without copying every ring twice on the way.
    pub fn into_geo(self) -> MultiPolygon<f64> {
        let ring = |pts: Vec<(f64, f64)>| {
            LineString::new(pts.into_iter().map(|(x, y)| Coord { x, y }).collect())
        };
        let polygons = self
            .polygons
            .into_iter()
            .map(|p| {
                let mut exterior = ring(p.outer_pts);
                exterior.make_ccw_winding();
                let interiors = p
                    .inner_pts
                    .into_iter()
                    .map(|pts| {
                        let mut interior = ring(pts);
                        interior.make_cw_winding();
                        interior
                    })
                    .collect();
                GeoPolygon::new(exterior, interiors)
            })
            .collect();
        MultiPolygon::new(polygons)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Class {
    Outer,
    /// Empty role: outer unless containment says otherwise.
    Unspecified,
    Inner,
}

struct Ring {
    /// Without the closing duplicate.
    nodes: Vec<NodeId>,
    /// `nodes` as a set.
    node_set: IdSet,
    /// Positions without the closing duplicate.
    pts: Vec<(f64, f64)>,
    area: f64,
    /// `[min_x, min_y, max_x, max_y]`.
    bbox: [f64; 4],
    class: Class,
}

/// Signed-area magnitude of a ring given as points (closing duplicate
/// optional).
pub fn ring_area(pts: &[(f64, f64)]) -> f64 {
    let n = pts.len();
    if n < 3 {
        return 0.0;
    }
    let mut sum = 0.0;
    for i in 0..n {
        let (x0, y0) = pts[i];
        let (x1, y1) = pts[(i + 1) % n];
        sum += x0 * y1 - x1 * y0;
    }
    (sum / 2.0).abs()
}

/// Ray-casting point-in-ring test over any vertex type; `xy` reads a
/// vertex's position. The ring may or may not repeat its first vertex at the
/// end.
pub fn point_in_ring<T>(x: f64, y: f64, ring: &[T], xy: impl Fn(&T) -> (f64, f64)) -> bool {
    let n = ring.len();
    if n < 3 {
        return false;
    }
    let mut inside = false;
    let mut j = n - 1;
    for i in 0..n {
        let (xi, yi) = xy(&ring[i]);
        let (xj, yj) = xy(&ring[j]);
        if (yi > y) != (yj > y) {
            let x_cross = xi + (y - yi) * (xj - xi) / (yj - yi);
            if x < x_cross {
                inside = !inside;
            }
        }
        j = i;
    }
    inside
}

type WayEntry<'a> = (WayId, Class, &'a [NodeId]);

/// Join `ways` (class plus node list) end to end into closed rings.
fn join_ways(ways: &[WayEntry]) -> Result<Vec<(Class, Vec<NodeId>)>, Problem> {
    let mut rings: Vec<(Class, Vec<NodeId>)> = Vec::new();
    let mut open: Vec<usize> = Vec::new();
    for (i, &(way_id, class, nodes)) in ways.iter().enumerate() {
        if nodes.len() < 2 {
            return Err(Problem::DegenerateWay(way_id));
        }
        if nodes.first() == nodes.last() {
            if nodes.len() < 4 {
                return Err(Problem::DegenerateWay(way_id));
            }
            rings.push((class, nodes.to_vec()));
        } else {
            open.push(i);
        }
    }

    // Where open ways end. A node shared by more than two ends is a branch.
    let mut by_end: IdMap<Vec<usize>> = IdMap::default();
    for &i in &open {
        let nodes = ways[i].2;
        by_end.entry(nodes[0]).or_default().push(i);
        by_end.entry(nodes[nodes.len() - 1]).or_default().push(i);
    }
    if let Some(node) = by_end
        .iter()
        .filter(|(_, v)| v.len() > 2)
        .map(|(&n, _)| n)
        .min()
    {
        return Err(Problem::Branching(node));
    }

    let mut used = vec![false; ways.len()];
    for &start in &open {
        if used[start] {
            continue;
        }
        used[start] = true;
        let mut nodes = ways[start].2.to_vec();
        let mut class = ways[start].1;
        while nodes.first() != nodes.last() {
            let end = nodes[nodes.len() - 1];
            let next = by_end
                .get(&end)
                .and_then(|v| v.iter().copied().find(|&j| !used[j]));
            let Some(j) = next else {
                return Err(Problem::Unclosed);
            };
            used[j] = true;
            if ways[j].1 == Class::Outer {
                class = Class::Outer;
            }
            let w = ways[j].2;
            if w[0] == end {
                nodes.extend_from_slice(&w[1..]);
            } else {
                nodes.extend(w.iter().rev().skip(1));
            }
        }
        rings.push((class, nodes));
    }
    Ok(rings)
}

/// Whether `outer` contains `inner`: boxes first, then one representative
/// point of `inner` that isn't a node of `outer` (an inner ring commonly
/// touches its outer at a shared node, which makes the test ambiguous).
fn contains(outer: &Ring, inner: &Ring) -> bool {
    let outer_nodes = &outer.node_set;
    let (a, b) = (&outer.bbox, &inner.bbox);
    if b[0] < a[0] || b[1] < a[1] || b[2] > a[2] || b[3] > a[3] {
        return false;
    }
    let rep = inner
        .nodes
        .iter()
        .zip(&inner.pts)
        .find(|(id, _)| !outer_nodes.contains(id))
        .map(|(_, &p)| p)
        .unwrap_or_else(|| {
            let (p, q) = (inner.pts[0], inner.pts[1]);
            ((p.0 + q.0) / 2.0, (p.1 + q.1) / 2.0)
        });
    point_in_ring(rep.0, rep.1, &outer.pts, |&p| p)
}

/// Assemble a multipolygon from its way members. `coord` gives a node's
/// position in any planar coordinate system (areas and containment are
/// computed in it). See the module docs for the rules.
pub fn assemble(
    members: &[WayMember],
    coord: &mut dyn FnMut(NodeId) -> Option<(f64, f64)>,
) -> Result<Multipolygon, Problem> {
    let mut seen = IdSet::default();
    let mut non_inner: Vec<WayEntry> = Vec::new();
    let mut inner: Vec<WayEntry> = Vec::new();
    for m in members {
        let class = match m.role {
            "outer" => Class::Outer,
            "" => Class::Unspecified,
            "inner" => Class::Inner,
            _ => continue,
        };
        if !seen.insert(m.way_id) {
            return Err(Problem::DuplicateMember(m.way_id));
        }
        let Some(nodes) = m.nodes else {
            return Err(Problem::MissingWay(m.way_id));
        };
        let entry = (m.way_id, class, nodes);
        if class == Class::Inner {
            inner.push(entry);
        } else {
            non_inner.push(entry);
        }
    }

    let mut rings: Vec<Ring> = Vec::new();
    for (group, is_inner_group) in [(&non_inner, false), (&inner, true)] {
        for (class, mut nodes) in join_ways(group)? {
            let class = if is_inner_group { Class::Inner } else { class };
            // The closing duplicate.
            nodes.pop();
            let mut node_set = IdSet::with_capacity_and_hasher(nodes.len(), Default::default());
            if let Some(&dup) = nodes.iter().find(|&&n| !node_set.insert(n)) {
                return Err(Problem::SelfTouching(dup));
            }
            let mut pts = Vec::with_capacity(nodes.len() + 1);
            for &n in &nodes {
                pts.push(coord(n).ok_or(Problem::MissingNode(n))?);
            }
            let area = ring_area(&pts);
            if area <= 0.0 || !area.is_finite() {
                return Err(Problem::ZeroArea);
            }
            let mut bbox = [
                f64::INFINITY,
                f64::INFINITY,
                f64::NEG_INFINITY,
                f64::NEG_INFINITY,
            ];
            for &(x, y) in &pts {
                bbox[0] = bbox[0].min(x);
                bbox[1] = bbox[1].min(y);
                bbox[2] = bbox[2].max(x);
                bbox[3] = bbox[3].max(y);
            }
            rings.push(Ring {
                nodes,
                node_set,
                pts,
                area,
                bbox,
                class,
            });
        }
    }

    // Rings with no role anywhere: a ring nested inside an odd number of
    // larger rings is a hole, regardless of those rings' explicit roles.
    let nested_odd: Vec<usize> = (0..rings.len())
        .filter(|&i| rings[i].class == Class::Unspecified)
        .filter(|&i| {
            let depth = (0..rings.len())
                .filter(|&j| {
                    j != i && rings[j].area > rings[i].area && contains(&rings[j], &rings[i])
                })
                .count();
            depth % 2 == 1
        })
        .collect();
    for i in nested_odd {
        rings[i].class = Class::Inner;
    }
    let is_inner = |c: Class| c == Class::Inner;
    let outers: Vec<usize> = (0..rings.len())
        .filter(|&i| !is_inner(rings[i].class))
        .collect();
    if outers.is_empty() {
        return Err(Problem::NoOuter);
    }

    // The polygon (position in `outers`) of each inner ring, in ring order.
    let mut owners: Vec<(usize, usize)> = Vec::new();
    for (k, ring) in rings.iter().enumerate() {
        if !is_inner(ring.class) {
            continue;
        }
        let owner = outers
            .iter()
            .enumerate()
            .filter(|&(_, &o)| o != k && contains(&rings[o], ring))
            .min_by(|a, b| rings[*a.1].area.total_cmp(&rings[*b.1].area))
            .map(|(p, _)| p);
        let Some(p) = owner else {
            return Err(Problem::UnmatchedInner);
        };
        owners.push((k, p));
    }

    // Nothing looks at the rings any more: their nodes and positions move
    // into the polygons.
    let mut rings: Vec<Option<Ring>> = rings.into_iter().map(Some).collect();
    let mut polygons: Vec<Polygon> = Vec::with_capacity(outers.len());
    for &i in &outers {
        if let Some(ring) = rings[i].take() {
            polygons.push(Polygon {
                outer: close(ring.nodes),
                inners: Vec::new(),
                outer_pts: close(ring.pts),
                inner_pts: Vec::new(),
                area: ring.area,
            });
        }
    }
    for (k, p) in owners {
        if let Some(ring) = rings[k].take() {
            polygons[p].inners.push(close(ring.nodes));
            polygons[p].inner_pts.push(close(ring.pts));
            polygons[p].area -= ring.area;
        }
    }
    Ok(Multipolygon { polygons })
}

/// `ring` with its first element repeated at the end.
fn close<T: Copy>(mut ring: Vec<T>) -> Vec<T> {
    ring.push(ring[0]);
    ring
}

#[cfg(test)]
mod tests {
    use super::*;
    use geo::winding_order::Winding;

    /// Node id -> position for tests: ids encode a grid, `id = y * 100 + x`.
    fn grid(id: NodeId) -> Option<(f64, f64)> {
        if id < 0 {
            return None;
        }
        Some(((id % 100) as f64, (id / 100) as f64))
    }

    fn n(x: i64, y: i64) -> NodeId {
        y * 100 + x
    }

    /// Closed square ring from (x0,y0) to (x1,y1), as node ids.
    fn square(x0: i64, y0: i64, x1: i64, y1: i64) -> Vec<NodeId> {
        vec![n(x0, y0), n(x1, y0), n(x1, y1), n(x0, y1), n(x0, y0)]
    }

    fn member<'a>(way_id: i64, role: &'a str, nodes: &'a [NodeId]) -> WayMember<'a> {
        WayMember {
            way_id,
            role,
            nodes: Some(nodes),
        }
    }

    fn run(members: &[WayMember]) -> Result<Multipolygon, Problem> {
        assemble(members, &mut grid)
    }

    fn tags(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn a_single_closed_way_is_a_ring() {
        let w = square(0, 0, 10, 10);
        let mp = run(&[member(1, "outer", &w)]).unwrap();
        assert_eq!(mp.polygons.len(), 1);
        assert_eq!(mp.polygons[0].outer, w);
        assert!(mp.polygons[0].inners.is_empty());
        assert_eq!(mp.area(), 100.0);
    }

    #[test]
    fn an_inner_ring_becomes_a_hole_of_the_outer_that_contains_it() {
        let outer = square(0, 0, 10, 10);
        let hole = square(3, 3, 6, 6);
        let mp = run(&[member(1, "outer", &outer), member(2, "inner", &hole)]).unwrap();
        assert_eq!(mp.polygons.len(), 1);
        assert_eq!(mp.polygons[0].inners, vec![hole]);
        assert_eq!(mp.area(), 100.0 - 9.0);
    }

    #[test]
    fn two_ways_join_into_one_ring_even_when_reversed() {
        // Left half then right half; the second is stored backwards.
        let a = vec![n(5, 0), n(0, 0), n(0, 10), n(5, 10)];
        let b = vec![n(5, 0), n(10, 0), n(10, 10), n(5, 10)];
        let mp = run(&[member(1, "outer", &a), member(2, "outer", &b)]).unwrap();
        assert_eq!(mp.polygons.len(), 1);
        let ring = &mp.polygons[0].outer;
        assert_eq!(ring.first(), ring.last());
        assert_eq!(ring.len(), 7);
        assert_eq!(mp.area(), 100.0);
    }

    #[test]
    fn three_ways_in_scrambled_order_make_a_ring() {
        let a = vec![n(0, 0), n(10, 0)];
        let b = vec![n(10, 10), n(10, 0)];
        let c = vec![n(10, 10), n(0, 10), n(0, 0)];
        let mp = run(&[
            member(3, "outer", &c),
            member(1, "outer", &a),
            member(2, "outer", &b),
        ])
        .unwrap();
        assert_eq!(mp.polygons.len(), 1);
        assert_eq!(mp.area(), 100.0);
    }

    #[test]
    fn a_ring_of_mixed_roleless_and_outer_ways_counts_as_outer() {
        let a = vec![n(0, 0), n(10, 0), n(10, 10)];
        let b = vec![n(10, 10), n(0, 10), n(0, 0)];
        let inside = square(3, 3, 6, 6);
        // The big ring has one `outer` way, so it is outer; the roleless
        // small ring nested in it then becomes its hole.
        let mp = run(&[
            member(1, "", &a),
            member(2, "outer", &b),
            member(3, "", &inside),
        ])
        .unwrap();
        assert_eq!(mp.polygons.len(), 1);
        assert_eq!(mp.polygons[0].inners, vec![inside]);
    }

    #[test]
    fn several_outers_each_collect_their_own_holes() {
        let o1 = square(0, 0, 10, 10);
        let o2 = square(20, 0, 30, 10);
        let h2 = square(22, 2, 25, 5);
        let mp = run(&[
            member(1, "outer", &o1),
            member(2, "outer", &o2),
            member(3, "inner", &h2),
        ])
        .unwrap();
        assert_eq!(mp.polygons.len(), 2);
        let with_hole = mp.polygons.iter().find(|p| p.outer == o2).unwrap();
        assert_eq!(with_hole.inners, vec![h2]);
        assert!(mp
            .polygons
            .iter()
            .find(|p| p.outer == o1)
            .unwrap()
            .inners
            .is_empty());
    }

    #[test]
    fn an_island_inside_a_hole_is_its_own_outer() {
        let lake = square(0, 0, 30, 30);
        let bay = square(5, 5, 25, 25);
        let island = square(10, 10, 15, 15);
        let mp = run(&[
            member(1, "outer", &lake),
            member(2, "inner", &bay),
            member(3, "outer", &island),
        ])
        .unwrap();
        assert_eq!(mp.polygons.len(), 2);
        let big = mp.polygons.iter().find(|p| p.outer == lake).unwrap();
        assert_eq!(big.inners, vec![bay]);
    }

    #[test]
    fn an_inner_goes_to_the_smallest_outer_containing_it() {
        let big = square(0, 0, 40, 40);
        let nested_outer = square(10, 10, 30, 30);
        let hole = square(15, 15, 20, 20);
        let mp = run(&[
            member(1, "outer", &big),
            member(2, "outer", &nested_outer),
            member(3, "inner", &hole),
        ])
        .unwrap();
        let owner = mp.polygons.iter().find(|p| !p.inners.is_empty()).unwrap();
        assert_eq!(owner.outer, nested_outer);
    }

    #[test]
    fn an_inner_touching_the_outer_at_a_shared_node_is_still_contained() {
        let outer = square(0, 0, 10, 10);
        // Shares the corner node (0,0) with the outer ring.
        let hole = vec![n(0, 0), n(4, 1), n(1, 4), n(0, 0)];
        let mp = run(&[member(1, "outer", &outer), member(2, "inner", &hole)]).unwrap();
        assert_eq!(mp.polygons[0].inners.len(), 1);
    }

    #[test]
    fn an_inner_made_only_of_outer_nodes_is_tested_at_an_edge_midpoint() {
        // The hole's nodes are all nodes of the outer ring, so containment
        // falls back to the midpoint of the hole's first edge.
        let outer = vec![n(0, 0), n(10, 0), n(10, 10), n(0, 10), n(0, 0)];
        let hole = vec![n(0, 0), n(10, 10), n(0, 10), n(0, 0)];
        let mp = run(&[member(1, "outer", &outer), member(2, "inner", &hole)]).unwrap();
        assert_eq!(mp.polygons[0].inners, vec![hole]);
    }

    #[test]
    fn empty_roles_count_as_outer() {
        let w = square(0, 0, 10, 10);
        let mp = run(&[member(1, "", &w)]).unwrap();
        assert_eq!(mp.polygons.len(), 1);
    }

    #[test]
    fn rings_without_roles_are_classified_by_nesting() {
        let outer = square(0, 0, 20, 20);
        let hole = square(5, 5, 15, 15);
        let island = square(8, 8, 12, 12);
        let mp = run(&[
            member(1, "", &outer),
            member(2, "", &hole),
            member(3, "", &island),
        ])
        .unwrap();
        assert_eq!(mp.polygons.len(), 2);
        let big = mp.polygons.iter().find(|p| p.outer == outer).unwrap();
        assert_eq!(big.inners, vec![hole]);
    }

    #[test]
    fn mixed_role_nesting_preserves_islands_and_their_holes() {
        let outer = square(0, 0, 40, 40);
        let hole = square(5, 5, 35, 35);
        let island = square(10, 10, 30, 30);
        let pond = square(15, 15, 25, 25);
        // Exercise explicit and inferred boundaries at every nesting level,
        // including an explicit hole surrounding an inferred island.
        for outer_role in ["outer", ""] {
            for hole_role in ["inner", ""] {
                for island_role in ["outer", ""] {
                    for pond_role in ["inner", ""] {
                        let members = [
                            member(1, outer_role, &outer),
                            member(2, hole_role, &hole),
                            member(3, island_role, &island),
                            member(4, pond_role, &pond),
                        ];
                        for order in [[0, 1, 2, 3], [3, 2, 1, 0], [2, 0, 3, 1], [0, 3, 2, 1]] {
                            let mp = run(&order.map(|i| members[i])).unwrap();
                            assert_eq!(mp.polygons.len(), 2, "roles: {members:?}");
                            let mainland = mp.polygons.iter().find(|p| p.outer == outer).unwrap();
                            let land = mp.polygons.iter().find(|p| p.outer == island).unwrap();
                            assert_eq!(mainland.inners, vec![hole.clone()]);
                            assert_eq!(land.inners, vec![pond.clone()]);
                            assert_eq!(mp.area(), 1000.0);
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn roleless_island_inside_an_explicit_hole_is_an_outer() {
        let outer = square(0, 0, 30, 30);
        let hole = square(5, 5, 25, 25);
        let island = square(10, 10, 15, 15);
        let mp = run(&[
            member(1, "outer", &outer),
            member(2, "inner", &hole),
            member(3, "", &island),
        ])
        .unwrap();
        assert_eq!(mp.polygons.len(), 2);
        assert_eq!(mp.area(), 525.0);
        let land = mp.polygons.iter().find(|p| p.outer == island).unwrap();
        assert!(land.inners.is_empty());
    }

    #[test]
    fn a_ring_with_an_explicit_outer_role_is_not_reclassified_by_nesting() {
        let outer = square(0, 0, 20, 20);
        let inside = square(5, 5, 15, 15);
        let mp = run(&[member(1, "outer", &outer), member(2, "outer", &inside)]).unwrap();
        assert_eq!(mp.polygons.len(), 2);
    }

    #[test]
    fn members_with_other_roles_are_ignored() {
        let w = square(0, 0, 10, 10);
        let junk = vec![n(50, 50)];
        let mp = run(&[member(1, "outer", &w), member(2, "label", &junk)]).unwrap();
        assert_eq!(mp.polygons.len(), 1);
    }

    #[test]
    fn a_missing_way_invalidates_the_relation() {
        let w = square(0, 0, 10, 10);
        let gone = WayMember {
            way_id: 2,
            role: "inner",
            nodes: None,
        };
        assert_eq!(
            run(&[member(1, "outer", &w), gone]),
            Err(Problem::MissingWay(2))
        );
    }

    #[test]
    fn a_missing_node_invalidates_the_relation() {
        let w = vec![n(0, 0), n(10, 0), -5, n(0, 10), n(0, 0)];
        assert_eq!(
            run(&[member(1, "outer", &w)]),
            Err(Problem::MissingNode(-5))
        );
    }

    #[test]
    fn a_ring_that_never_closes_is_invalid() {
        let a = vec![n(0, 0), n(10, 0), n(10, 10)];
        let b = vec![n(10, 10), n(0, 10)];
        assert_eq!(
            run(&[member(1, "outer", &a), member(2, "outer", &b)]),
            Err(Problem::Unclosed)
        );
    }

    #[test]
    fn a_single_open_way_is_invalid() {
        let a = vec![n(0, 0), n(10, 0), n(10, 10)];
        assert_eq!(run(&[member(1, "outer", &a)]), Err(Problem::Unclosed));
    }

    #[test]
    fn a_duplicate_member_is_invalid() {
        let w = square(0, 0, 10, 10);
        assert_eq!(
            run(&[member(1, "outer", &w), member(1, "outer", &w)]),
            Err(Problem::DuplicateMember(1))
        );
    }

    #[test]
    fn a_ring_touching_itself_is_invalid() {
        // A figure eight through node (5,5).
        let w = vec![
            n(0, 0),
            n(5, 5),
            n(10, 0),
            n(10, 10),
            n(5, 5),
            n(0, 10),
            n(0, 0),
        ];
        assert_eq!(
            run(&[member(1, "outer", &w)]),
            Err(Problem::SelfTouching(n(5, 5)))
        );
    }

    #[test]
    fn a_node_where_three_open_ways_end_is_a_branch_not_a_guess() {
        let a = vec![n(0, 0), n(5, 5)];
        let b = vec![n(5, 5), n(10, 0)];
        let c = vec![n(5, 5), n(5, 10)];
        assert_eq!(
            run(&[
                member(1, "outer", &a),
                member(2, "outer", &b),
                member(3, "outer", &c)
            ]),
            Err(Problem::Branching(n(5, 5)))
        );
    }

    #[test]
    fn an_inner_outside_every_outer_is_invalid() {
        let outer = square(0, 0, 10, 10);
        let stray = square(20, 20, 25, 25);
        assert_eq!(
            run(&[member(1, "outer", &outer), member(2, "inner", &stray)]),
            Err(Problem::UnmatchedInner)
        );
    }

    #[test]
    fn no_outer_is_invalid() {
        let hole = square(0, 0, 10, 10);
        assert_eq!(run(&[member(1, "inner", &hole)]), Err(Problem::NoOuter));
        assert_eq!(run(&[]), Err(Problem::NoOuter));
    }

    #[test]
    fn degenerate_ways_never_panic() {
        let one = vec![n(0, 0)];
        let empty: Vec<NodeId> = vec![];
        let tiny = vec![n(0, 0), n(1, 1), n(0, 0)];
        let flat = vec![n(0, 0), n(5, 0), n(10, 0), n(0, 0)];
        assert_eq!(
            run(&[member(1, "outer", &one)]),
            Err(Problem::DegenerateWay(1))
        );
        assert_eq!(
            run(&[member(1, "outer", &empty)]),
            Err(Problem::DegenerateWay(1))
        );
        assert_eq!(
            run(&[member(1, "outer", &tiny)]),
            Err(Problem::DegenerateWay(1))
        );
        assert_eq!(run(&[member(1, "outer", &flat)]), Err(Problem::ZeroArea));
    }

    #[test]
    fn a_roleless_relation_with_one_open_and_one_closed_way_is_invalid_not_a_panic() {
        let closed = square(0, 0, 10, 10);
        let open = vec![n(20, 20), n(30, 30)];
        assert!(run(&[member(1, "", &closed), member(2, "", &open)]).is_err());
    }

    #[test]
    fn a_large_ring_split_into_many_ways_assembles() {
        // A 4000-vertex circle split into 40 ways, plus a 2000-vertex hole.
        let mut coord = |id: NodeId| -> Option<(f64, f64)> {
            let (r, k, total) = if id >= 100_000 {
                (400.0, (id - 100_000) as f64, 2000.0)
            } else {
                (1000.0, id as f64, 4000.0)
            };
            let a = k / total * std::f64::consts::TAU;
            Some((r * a.cos(), r * a.sin()))
        };
        let ring: Vec<NodeId> = (0..4000).collect();
        let ways: Vec<Vec<NodeId>> = (0..40)
            .map(|i| {
                let lo = i * 100;
                let hi = ((i + 1) * 100).min(3999);
                let mut w: Vec<NodeId> = ring[lo..=hi].to_vec();
                if i == 39 {
                    w.push(0);
                }
                w
            })
            .collect();
        let mut hole: Vec<NodeId> = (100_000..102_000).collect();
        hole.push(100_000);
        let mut members: Vec<WayMember> = ways
            .iter()
            .enumerate()
            .map(|(i, w)| member(i as i64 + 1, "outer", w))
            .collect();
        members.push(member(1000, "inner", &hole));
        let mp = assemble(&members, &mut coord).unwrap();
        assert_eq!(mp.polygons.len(), 1);
        assert_eq!(mp.polygons[0].outer.len(), 4001);
        assert_eq!(mp.polygons[0].inners.len(), 1);
        let expected = std::f64::consts::PI * (1000.0f64.powi(2) - 400.0f64.powi(2));
        assert!((mp.area() - expected).abs() / expected < 1e-3);
    }

    #[test]
    fn is_area_relation_accepts_multipolygon_and_boundary_only() {
        assert!(is_area_relation(&tags(&[("type", "multipolygon")])));
        assert!(is_area_relation(&tags(&[("type", "boundary")])));
        assert!(!is_area_relation(&tags(&[("type", "route")])));
        assert!(!is_area_relation(&HashMap::new()));
    }

    #[test]
    fn point_in_ring_works_with_and_without_a_repeated_first_vertex() {
        let open = [(0.0, 0.0), (10.0, 0.0), (10.0, 10.0), (0.0, 10.0)];
        let mut closed = open.to_vec();
        closed.push((0.0, 0.0));
        for ring in [&open[..], &closed[..]] {
            assert!(point_in_ring(5.0, 5.0, ring, |&p| p));
            assert!(!point_in_ring(15.0, 5.0, ring, |&p| p));
        }
        assert!(!point_in_ring(0.0, 0.0, &open[..2], |&p| p));
    }

    #[test]
    fn ring_area_of_fewer_than_three_points_is_zero() {
        assert_eq!(ring_area(&[]), 0.0);
        assert_eq!(ring_area(&[(0.0, 0.0), (1.0, 1.0)]), 0.0);
    }

    #[test]
    fn to_geo_keeps_rings_and_orients_them_per_rfc_7946() {
        // Outer drawn clockwise and hole drawn counter-clockwise: the
        // opposite of RFC 7946, so to_geo must flip both.
        let outer = vec![n(0, 0), n(0, 10), n(10, 10), n(10, 0), n(0, 0)];
        let hole = vec![n(3, 3), n(6, 3), n(6, 6), n(3, 6), n(3, 3)];
        let mp = run(&[member(1, "outer", &outer), member(2, "inner", &hole)]).unwrap();
        let geo = mp.clone().into_geo();
        assert_eq!(geo, mp.to_geo());
        assert_eq!(geo.0.len(), 1);
        let poly = &geo.0[0];
        assert_eq!(poly.exterior().0.len(), 5);
        assert_eq!(poly.interiors().len(), 1);
        assert!(poly.exterior().is_ccw());
        assert!(poly.interiors()[0].is_cw());
    }

    #[test]
    fn into_geo_matches_geo_orient_for_every_winding() {
        // Two outers, one with two holes, each ring drawn in either
        // direction: 16 combinations, plus rings split over several ways.
        let rings = [
            (square(0, 0, 10, 10), "outer"),
            (square(2, 2, 4, 4), "inner"),
            (square(6, 6, 8, 8), "inner"),
            (square(20, 0, 30, 10), "outer"),
        ];
        for flips in 0..16u32 {
            let drawn: Vec<(Vec<NodeId>, &str)> = rings
                .iter()
                .enumerate()
                .map(|(k, (ring, role))| {
                    let mut ring = ring.clone();
                    if flips & (1 << k) != 0 {
                        ring.reverse();
                    }
                    (ring, *role)
                })
                .collect();
            let whole: Vec<WayMember> = drawn
                .iter()
                .enumerate()
                .map(|(k, (ring, role))| member(k as WayId + 1, role, ring))
                .collect();
            let halves: Vec<WayMember> = drawn
                .iter()
                .enumerate()
                .flat_map(|(k, (ring, role))| {
                    let id = k as WayId * 2 + 1;
                    [
                        member(id, role, &ring[..3]),
                        member(id + 1, role, &ring[2..]),
                    ]
                })
                .collect();
            for members in [whole, halves] {
                let mp = run(&members).unwrap();
                let geo = mp.clone().into_geo();
                assert_eq!(geo, mp.to_geo(), "flips {flips:04b}");
                assert_eq!(geo.0.len(), 2);
                for poly in &geo.0 {
                    assert!(poly.exterior().is_ccw());
                    assert!(poly.interiors().iter().all(|ring| ring.is_cw()));
                }
            }
        }
    }

    #[test]
    fn id_sets_tell_ids_apart_that_differ_in_any_bits() {
        // Dense runs, IDs that differ only in high bits, negative IDs.
        let mut ids: Vec<i64> = (0..5_000).collect();
        ids.extend((0..64).map(|bit| 1i64 << bit));
        ids.extend((1..2_000).map(|k| k << 32));
        ids.extend((1..2_000).map(|k| -k));
        ids.sort_unstable();
        ids.dedup();
        // Whatever the key, a set holds exactly what was put in it.
        let keys = [
            IdHashKey::default(),
            IdHashKey::from_seed(0),
            IdHashKey::from_seed(1),
            IdHashKey::from_seed(u64::MAX),
            IdHashKey::from_seed(0x0123_4567_89AB_CDEF),
        ];
        let sets: Vec<IdSet> = keys
            .iter()
            .map(|&key| {
                let mut set = IdSet::with_hasher(key);
                for &id in &ids {
                    assert!(set.insert(id), "{id} inserted twice");
                }
                assert_eq!(set.len(), ids.len());
                assert!(ids.iter().all(|id| set.contains(id)));
                assert!(!set.contains(&(i64::MAX - 7)));
                set
            })
            .collect();
        for set in &sets[1..] {
            assert_eq!(*set, sets[0]);
        }
        // The keys do differ: the same ID hashes differently under each.
        let hashes: HashSet<u64> = keys[1..]
            .iter()
            .map(|key| key.hash_one(12_345i64))
            .collect();
        assert_eq!(hashes.len(), 4);
        // One key per process.
        assert_eq!(
            IdHashKey::default().hash_one(7i64),
            IdHashKey::default().hash_one(7i64)
        );
    }

    #[test]
    fn assembly_does_not_depend_on_the_hash_key() {
        // Same relation, assembled twice in this process and compared with
        // the fixed expectations of the other tests: branching reports the
        // lowest node whatever order the map of way ends iterates in.
        let a = [n(0, 0), n(5, 0)];
        let b = [n(5, 0), n(5, 5)];
        let c = [n(5, 0), n(9, 9)];
        let d = [n(0, 0), n(9, 9)];
        let e = [n(0, 0), n(5, 5)];
        let members = [
            member(1, "outer", &a),
            member(2, "outer", &b),
            member(3, "outer", &c),
            member(4, "outer", &d),
            member(5, "outer", &e),
        ];
        let lowest = n(0, 0).min(n(5, 0));
        for _ in 0..20 {
            assert_eq!(run(&members), Err(Problem::Branching(lowest)));
        }
    }

    #[test]
    fn polygons_carry_the_positions_of_their_rings() {
        let outer = square(0, 0, 10, 10);
        let hole = square(3, 3, 6, 6);
        let mp = run(&[member(1, "outer", &outer), member(2, "inner", &hole)]).unwrap();
        let p = &mp.polygons[0];
        let expect = |ids: &[NodeId]| -> Vec<(f64, f64)> {
            ids.iter().map(|&id| grid(id).unwrap()).collect()
        };
        assert_eq!(p.outer_pts, expect(&p.outer));
        assert_eq!(p.inner_pts, vec![expect(&p.inners[0])]);
    }

    #[test]
    fn problems_have_kinds_and_messages() {
        let all = [
            Problem::MissingWay(1),
            Problem::DuplicateMember(1),
            Problem::DegenerateWay(1),
            Problem::MissingNode(1),
            Problem::Branching(1),
            Problem::Unclosed,
            Problem::SelfTouching(1),
            Problem::ZeroArea,
            Problem::NoOuter,
            Problem::UnmatchedInner,
        ];
        let kinds: HashSet<&str> = all.iter().map(Problem::kind).collect();
        assert_eq!(kinds.len(), all.len(), "kinds must be distinct");
        for p in all {
            assert!(!p.to_string().is_empty());
        }
        assert_eq!(
            Problem::MissingWay(42).to_string(),
            "member way 42 is not in the input"
        );
        assert_eq!(Problem::NoOuter.to_string(), "no outer ring");
    }
}
