//! PMTiles v3 archive of Mapbox Vector Tiles: one archive per table, with one
//! layer named after the table.
//!
//! A tile needs every feature that touches it, and features arrive in input
//! order, so the sink works in two stages:
//!
//! 1. **Slicing** (worker threads, [`BatchEncoder`]): each feature is projected
//!    to Web Mercator and cut down the tile pyramid, from zoom 0 to the
//!    maximum zoom. Every tile it touches from the minimum zoom on gets a
//!    record: the tile ID, the geometry in tile coordinates, the attributes.
//! 2. **Assembly** ([`DataSink::finish`]): records are sorted by tile ID in
//!    runs on scratch disk (the temporary directory) and merged; each tile is
//!    encoded with the `mvt` crate, gzipped, and appended to the archive by
//!    the `pmtiles` crate in ascending tile ID, the clustered layout readers
//!    prefer.
//!
//! Within a tile, features keep input order. Nothing depends on the number of
//! threads: the same rows and options give the same bytes.
//!
//! Generalization below the maximum zoom is deliberately simple and local to
//! a feature: Douglas-Peucker at one tile unit, lines and rings too small to
//! see are left out, and points are thinned to one per 64-unit cell of a
//! tile. There is no tile size limit: dense data can make large tiles at
//! middle zooms.

use super::{
    BatchEncoder, ColumnSpec, ColumnValue, DataSink, EncodedBatch, EncodedPayload, FeatureRow,
};
use anyhow::{anyhow, bail, Context, Result};
use geo_types::{Geometry, LineString, Polygon};
use mvt::{GeomEncoder, GeomType, Tile};
use pmtiles::{Compression, PmTilesWriter, TileCoord, TileId, TileType};
use rayon::prelude::*;
use serde_json::Value;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashSet};
use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub const DEFAULT_MIN_ZOOM: u8 = 0;
pub const DEFAULT_MAX_ZOOM: u8 = 14;
/// Highest zoom the sink writes. At 4096 units per tile, zoom 16 resolves
/// about 15 cm at the equator, finer than OSM coordinates are surveyed.
pub const MAX_ZOOM_LIMIT: u8 = 16;

/// Tile coordinate range (the MVT default).
const EXTENT: f64 = 4096.0;
/// Geometry is kept this many units beyond each tile edge, so that strokes
/// and polygon outlines render without seams between tiles.
const BUFFER: f64 = 64.0;
/// Douglas-Peucker tolerance below the maximum zoom, in tile units.
const SIMPLIFY_TOLERANCE: f64 = 1.0;
/// Below the maximum zoom a ring smaller than this (in square tile units, a
/// quarter of a pixel at 512 px per tile) is left out.
const MIN_RING_AREA: f64 = 16.0;
/// Below the maximum zoom a line whose bounding box is smaller than this on
/// both sides (tile units, half a pixel) is left out.
const MIN_LINE_SPAN: f64 = 4.0;
/// Below the maximum zoom, at most one point per cell of this many tile
/// units a side is kept (the first in input order).
const POINT_CELL_SHIFT: u32 = 6;
/// Records held in memory before a sorted run is written to scratch.
const RUN_BYTES: usize = 64 << 20;
/// Tiles are encoded and compressed side by side in groups of about this
/// many record bytes.
const ASSEMBLY_BYTES: usize = 32 << 20;
const WEB_MERCATOR_MAX_LAT: f64 = 85.051_128_779_806_59;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PmtilesOptions {
    pub min_zoom: u8,
    pub max_zoom: u8,
}

impl Default for PmtilesOptions {
    fn default() -> Self {
        Self {
            min_zoom: DEFAULT_MIN_ZOOM,
            max_zoom: DEFAULT_MAX_ZOOM,
        }
    }
}

impl PmtilesOptions {
    pub fn new(min_zoom: Option<u8>, max_zoom: Option<u8>) -> Result<Self> {
        let max_zoom = max_zoom.unwrap_or(DEFAULT_MAX_ZOOM.max(min_zoom.unwrap_or(0)));
        let min_zoom = min_zoom.unwrap_or(DEFAULT_MIN_ZOOM);
        if max_zoom > MAX_ZOOM_LIMIT {
            bail!("CLI: --max-zoom must be at most {MAX_ZOOM_LIMIT}");
        }
        if min_zoom > max_zoom {
            bail!("CLI: --min-zoom must not be greater than --max-zoom");
        }
        Ok(Self { min_zoom, max_zoom })
    }
}

// ---------------------------------------------------------------------------
// Geometry in world coordinates: Web Mercator scaled to the unit square,
// x east, y south, as tiles are addressed.

type Pt = [f64; 2];

#[derive(Clone, Debug)]
enum Shape {
    Points(Vec<Pt>),
    Lines(Vec<Vec<Pt>>),
    /// Polygons, each a list of rings: the exterior first, then its holes.
    /// Rings are open (the last point is not the first again); exteriors
    /// have positive signed area, holes negative.
    Polygons(Vec<Vec<Vec<Pt>>>),
}

fn project(lon: f64, lat: f64) -> Pt {
    let lat = lat.clamp(-WEB_MERCATOR_MAX_LAT, WEB_MERCATOR_MAX_LAT);
    let sin = lat.to_radians().sin();
    let y = 0.5 - ((1.0 + sin) / (1.0 - sin)).ln() / (4.0 * std::f64::consts::PI);
    [(lon + 180.0) / 360.0, y]
}

/// Twice the signed area. Positive for a ring that runs clockwise on screen
/// (y down), which is how MVT wants exterior rings.
fn signed_area2(ring: &[Pt]) -> f64 {
    let mut sum = 0.0;
    for (i, a) in ring.iter().enumerate() {
        let b = ring[(i + 1) % ring.len()];
        sum += a[0] * b[1] - b[0] * a[1];
    }
    sum
}

fn project_line(line: &LineString<f64>) -> Vec<Pt> {
    line.coords().map(|c| project(c.x, c.y)).collect()
}

fn project_ring(line: &LineString<f64>, exterior: bool) -> Vec<Pt> {
    let mut ring = project_line(line);
    if ring.len() > 1 && ring.first() == ring.last() {
        ring.pop();
    }
    if (signed_area2(&ring) > 0.0) != exterior {
        ring.reverse();
    }
    ring
}

fn project_polygon(polygon: &Polygon<f64>) -> Vec<Vec<Pt>> {
    let mut rings = vec![project_ring(polygon.exterior(), true)];
    rings.extend(polygon.interiors().iter().map(|r| project_ring(r, false)));
    rings
}

/// The shapes of a geometry. A geometry collection has one per member: a
/// vector tile feature has a single geometry type.
fn shapes(geometry: &Geometry<f64>, out: &mut Vec<Shape>) {
    match geometry {
        Geometry::Point(p) => out.push(Shape::Points(vec![project(p.x(), p.y())])),
        Geometry::MultiPoint(mp) => out.push(Shape::Points(
            mp.iter().map(|p| project(p.x(), p.y())).collect(),
        )),
        Geometry::Line(l) => out.push(Shape::Lines(vec![vec![
            project(l.start.x, l.start.y),
            project(l.end.x, l.end.y),
        ]])),
        Geometry::LineString(ls) => out.push(Shape::Lines(vec![project_line(ls)])),
        Geometry::MultiLineString(mls) => {
            out.push(Shape::Lines(mls.iter().map(project_line).collect()))
        }
        Geometry::Polygon(p) => out.push(Shape::Polygons(vec![project_polygon(p)])),
        Geometry::MultiPolygon(mp) => {
            out.push(Shape::Polygons(mp.iter().map(project_polygon).collect()))
        }
        Geometry::Rect(r) => out.push(Shape::Polygons(vec![project_polygon(&r.to_polygon())])),
        Geometry::Triangle(t) => out.push(Shape::Polygons(vec![project_polygon(&t.to_polygon())])),
        Geometry::GeometryCollection(members) => {
            for member in members {
                shapes(member, out);
            }
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct Bounds {
    min: Pt,
    max: Pt,
}

impl Bounds {
    fn within(&self, other: &Bounds) -> bool {
        self.min[0] >= other.min[0]
            && self.min[1] >= other.min[1]
            && self.max[0] <= other.max[0]
            && self.max[1] <= other.max[1]
    }

    fn overlaps(&self, other: &Bounds) -> bool {
        self.min[0] <= other.max[0]
            && self.max[0] >= other.min[0]
            && self.min[1] <= other.max[1]
            && self.max[1] >= other.min[1]
    }
}

fn bounds_of<'a>(points: impl Iterator<Item = &'a Pt>) -> Option<Bounds> {
    let mut bounds: Option<Bounds> = None;
    for p in points {
        let b = bounds.get_or_insert(Bounds { min: *p, max: *p });
        b.min = [b.min[0].min(p[0]), b.min[1].min(p[1])];
        b.max = [b.max[0].max(p[0]), b.max[1].max(p[1])];
    }
    bounds
}

impl Shape {
    fn bounds(&self) -> Option<Bounds> {
        match self {
            Shape::Points(points) => bounds_of(points.iter()),
            Shape::Lines(lines) => bounds_of(lines.iter().flatten()),
            // Holes lie inside their exterior.
            Shape::Polygons(polygons) => {
                bounds_of(polygons.iter().filter_map(|p| p.first()).flatten())
            }
        }
    }

    fn is_empty(&self) -> bool {
        match self {
            Shape::Points(points) => points.is_empty(),
            Shape::Lines(lines) => lines.is_empty(),
            Shape::Polygons(polygons) => polygons.is_empty(),
        }
    }
}

// ---------------------------------------------------------------------------
// Clipping to an axis-aligned band, one axis at a time.

fn cross(a: Pt, b: Pt, axis: usize, k: f64) -> Pt {
    let t = (k - a[axis]) / (b[axis] - a[axis]);
    let other = 1 - axis;
    let mut p = [0.0; 2];
    p[axis] = k;
    p[other] = a[other] + (b[other] - a[other]) * t;
    p
}

/// The parts of a line with `lo <= p[axis] <= hi`.
fn clip_line(line: &[Pt], axis: usize, lo: f64, hi: f64, out: &mut Vec<Vec<Pt>>) {
    let mut part: Vec<Pt> = Vec::new();
    for pair in line.windows(2) {
        let (a, b) = (pair[0], pair[1]);
        let (ka, kb) = (a[axis], b[axis]);
        if (ka < lo && kb < lo) || (ka > hi && kb > hi) {
            continue;
        }
        let start = if ka < lo {
            cross(a, b, axis, lo)
        } else if ka > hi {
            cross(a, b, axis, hi)
        } else {
            a
        };
        if part.last() != Some(&start) {
            if part.len() > 1 {
                out.push(std::mem::take(&mut part));
            }
            part.clear();
            part.push(start);
        }
        if kb < lo {
            part.push(cross(a, b, axis, lo));
            out.push(std::mem::take(&mut part));
        } else if kb > hi {
            part.push(cross(a, b, axis, hi));
            out.push(std::mem::take(&mut part));
        } else {
            part.push(b);
        }
    }
    if part.len() > 1 {
        out.push(part);
    }
}

/// Sutherland-Hodgman against one half-plane: keeps `p[axis] >= k` when
/// `keep_above`, else `p[axis] <= k`. Orientation is preserved.
fn clip_ring_half(ring: &[Pt], axis: usize, k: f64, keep_above: bool) -> Vec<Pt> {
    let inside = |p: &Pt| {
        if keep_above {
            p[axis] >= k
        } else {
            p[axis] <= k
        }
    };
    let mut out = Vec::with_capacity(ring.len() + 4);
    for (i, a) in ring.iter().enumerate() {
        let b = &ring[(i + 1) % ring.len()];
        match (inside(a), inside(b)) {
            (true, true) => out.push(*b),
            (true, false) => out.push(cross(*a, *b, axis, k)),
            (false, true) => {
                out.push(cross(*a, *b, axis, k));
                out.push(*b);
            }
            (false, false) => {}
        }
    }
    out
}

fn clip_ring(ring: &[Pt], to: &Bounds) -> Vec<Pt> {
    let mut ring = clip_ring_half(ring, 0, to.min[0], true);
    for (axis, k, above) in [
        (0, to.max[0], false),
        (1, to.min[1], true),
        (1, to.max[1], false),
    ] {
        if ring.len() < 3 {
            return Vec::new();
        }
        ring = clip_ring_half(&ring, axis, k, above);
    }
    if ring.len() < 3 {
        Vec::new()
    } else {
        ring
    }
}

fn clip(shape: &Shape, to: &Bounds) -> Shape {
    match shape {
        Shape::Points(points) => Shape::Points(
            points
                .iter()
                .filter(|p| {
                    p[0] >= to.min[0] && p[0] <= to.max[0] && p[1] >= to.min[1] && p[1] <= to.max[1]
                })
                .copied()
                .collect(),
        ),
        Shape::Lines(lines) => {
            let mut by_x = Vec::new();
            for line in lines {
                clip_line(line, 0, to.min[0], to.max[0], &mut by_x);
            }
            let mut out = Vec::new();
            for line in &by_x {
                clip_line(line, 1, to.min[1], to.max[1], &mut out);
            }
            Shape::Lines(out)
        }
        Shape::Polygons(polygons) => Shape::Polygons(
            polygons
                .iter()
                .filter_map(|rings| {
                    let exterior = clip_ring(rings.first()?, to);
                    if exterior.is_empty() {
                        return None;
                    }
                    let mut clipped = vec![exterior];
                    clipped.extend(
                        rings[1..]
                            .iter()
                            .map(|hole| clip_ring(hole, to))
                            .filter(|hole| !hole.is_empty()),
                    );
                    Some(clipped)
                })
                .collect(),
        ),
    }
}

// ---------------------------------------------------------------------------
// From world coordinates to a tile's integer grid.

/// Douglas-Peucker on an open line; the end points are kept.
fn simplify(points: &[Pt], tolerance: f64) -> Vec<Pt> {
    if points.len() < 3 {
        return points.to_vec();
    }
    let mut keep = vec![false; points.len()];
    keep[0] = true;
    keep[points.len() - 1] = true;
    let mut stack = vec![(0, points.len() - 1)];
    let limit = tolerance * tolerance;
    while let Some((first, last)) = stack.pop() {
        let (a, b) = (points[first], points[last]);
        let (dx, dy) = (b[0] - a[0], b[1] - a[1]);
        let length2 = dx * dx + dy * dy;
        let (mut farthest, mut index) = (0.0, first);
        for (i, p) in points.iter().enumerate().take(last).skip(first + 1) {
            let distance2 = if length2 == 0.0 {
                (p[0] - a[0]).powi(2) + (p[1] - a[1]).powi(2)
            } else {
                let t = (((p[0] - a[0]) * dx + (p[1] - a[1]) * dy) / length2).clamp(0.0, 1.0);
                (p[0] - a[0] - t * dx).powi(2) + (p[1] - a[1] - t * dy).powi(2)
            };
            if distance2 > farthest {
                farthest = distance2;
                index = i;
            }
        }
        if farthest > limit {
            keep[index] = true;
            stack.push((first, index));
            stack.push((index, last));
        }
    }
    points
        .iter()
        .zip(keep)
        .filter_map(|(p, kept)| kept.then_some(*p))
        .collect()
}

/// A ring is simplified as two lines between its first point and the point
/// farthest from it, so that neither anchor is arbitrary noise.
fn simplify_ring(ring: &[Pt], tolerance: f64) -> Vec<Pt> {
    if ring.len() < 5 {
        return ring.to_vec();
    }
    let first = ring[0];
    let far = ring
        .iter()
        .enumerate()
        .map(|(i, p)| (i, (p[0] - first[0]).powi(2) + (p[1] - first[1]).powi(2)))
        .fold(
            (0, -1.0),
            |best, next| if next.1 > best.1 { next } else { best },
        )
        .0;
    let mut out = simplify(&ring[..=far], tolerance);
    let mut back: Vec<Pt> = ring[far..].to_vec();
    back.push(first);
    let back = simplify(&back, tolerance);
    out.extend_from_slice(&back[1..back.len() - 1]);
    out
}

type Grid = (i16, i16);

fn snap(points: &[Pt]) -> Vec<Grid> {
    let mut out: Vec<Grid> = Vec::with_capacity(points.len());
    for p in points {
        // The clip keeps coordinates within the buffer, far inside i16.
        let g = (p[0].round() as i16, p[1].round() as i16);
        if out.last() != Some(&g) {
            out.push(g);
        }
    }
    out
}

fn grid_area2(ring: &[Grid]) -> i64 {
    let mut sum = 0i64;
    for (i, a) in ring.iter().enumerate() {
        let b = ring[(i + 1) % ring.len()];
        sum += a.0 as i64 * b.1 as i64 - b.0 as i64 * a.1 as i64;
    }
    sum
}

/// A feature's geometry in one tile, on the tile's integer grid.
#[derive(Debug, PartialEq)]
enum TileGeometry {
    Points(Vec<Grid>),
    Lines(Vec<Vec<Grid>>),
    /// Rings in MVT order: an exterior (positive area) followed by its holes
    /// (negative area), then the next polygon's.
    Rings(Vec<Vec<Grid>>),
}

/// The geometry of `shape` (already clipped to the tile and its buffer) on
/// the grid of tile `z/x/y`, generalized when `detail` is false. `None` when
/// nothing of it remains.
fn to_tile(shape: &Shape, z: u8, x: u32, y: u32, detail: bool) -> Option<TileGeometry> {
    let scale = (1u64 << z) as f64;
    let local = |p: &Pt| -> Pt {
        [
            (p[0] * scale - x as f64) * EXTENT,
            (p[1] * scale - y as f64) * EXTENT,
        ]
    };
    match shape {
        Shape::Points(points) => {
            let mut out = snap(&points.iter().map(local).collect::<Vec<_>>());
            // snap() only drops neighbours; a multipoint may repeat elsewhere.
            let mut seen = HashSet::new();
            out.retain(|g| seen.insert(*g));
            (!out.is_empty()).then_some(TileGeometry::Points(out))
        }
        Shape::Lines(lines) => {
            let mut out = Vec::new();
            for line in lines {
                let mut points: Vec<Pt> = line.iter().map(local).collect();
                if !detail {
                    let bounds = bounds_of(points.iter())?;
                    if bounds.max[0] - bounds.min[0] < MIN_LINE_SPAN
                        && bounds.max[1] - bounds.min[1] < MIN_LINE_SPAN
                    {
                        continue;
                    }
                    points = simplify(&points, SIMPLIFY_TOLERANCE);
                }
                let snapped = snap(&points);
                if snapped.len() > 1 {
                    out.push(snapped);
                }
            }
            (!out.is_empty()).then_some(TileGeometry::Lines(out))
        }
        Shape::Polygons(polygons) => {
            let mut out = Vec::new();
            for rings in polygons {
                for (index, ring) in rings.iter().enumerate() {
                    let exterior = index == 0;
                    let mut points: Vec<Pt> = ring.iter().map(local).collect();
                    if !detail {
                        points = simplify_ring(&points, SIMPLIFY_TOLERANCE);
                    }
                    let mut snapped = snap(&points);
                    if snapped.len() > 1 && snapped.first() == snapped.last() {
                        snapped.pop();
                    }
                    let area2 = if snapped.len() < 3 {
                        0
                    } else {
                        grid_area2(&snapped)
                    };
                    let too_small = area2 == 0
                        || (!detail && (area2.unsigned_abs() as f64) < 2.0 * MIN_RING_AREA);
                    if too_small {
                        if exterior {
                            break; // without its exterior a polygon has no holes either
                        }
                        continue;
                    }
                    // Rounding can flip a sliver; MVT tells holes by their sign.
                    if (area2 > 0) != exterior {
                        snapped.reverse();
                    }
                    out.push(snapped);
                }
            }
            (!out.is_empty()).then_some(TileGeometry::Rings(out))
        }
    }
}

// ---------------------------------------------------------------------------
// Records: what a worker hands to the writer for one feature in one tile.
//
//   tile id   u64 LE   (the PMTiles Hilbert tile ID)
//   length    u32 LE   of what follows
//   kind      u8       1 point, 2 line, 3 polygon
//   parts     u32 LE   then per part: points u32 LE, then x, y as i16 LE
//   attributes         to the end of the record, see `encode_attributes`

const RECORD_HEADER: usize = 12;

fn push_record(out: &mut Vec<u8>, tile: u64, geometry: &TileGeometry, attributes: &[u8]) {
    out.extend_from_slice(&tile.to_le_bytes());
    let length_at = out.len();
    out.extend_from_slice(&[0; 4]);
    let single;
    let (kind, parts): (u8, &[Vec<Grid>]) = match geometry {
        TileGeometry::Points(points) => {
            single = [points.clone()];
            (1, &single)
        }
        TileGeometry::Lines(lines) => (2, lines),
        TileGeometry::Rings(rings) => (3, rings),
    };
    out.push(kind);
    out.extend_from_slice(&(parts.len() as u32).to_le_bytes());
    for part in parts {
        out.extend_from_slice(&(part.len() as u32).to_le_bytes());
        for (x, y) in part {
            out.extend_from_slice(&x.to_le_bytes());
            out.extend_from_slice(&y.to_le_bytes());
        }
    }
    out.extend_from_slice(attributes);
    let length = (out.len() - length_at - 4) as u32;
    out[length_at..length_at + 4].copy_from_slice(&length.to_le_bytes());
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if self.0.len() < n {
            bail!("Sink: truncated tile record");
        }
        let (head, tail) = self.0.split_at(n);
        self.0 = tail;
        Ok(head)
    }
    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(self.take(2)?.try_into().unwrap()))
    }
    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn i16(&mut self) -> Result<i16> {
        Ok(i16::from_le_bytes(self.take(2)?.try_into().unwrap()))
    }
    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn str(&mut self) -> Result<&'a str> {
        let length = self.u32()? as usize;
        std::str::from_utf8(self.take(length)?).context("Sink: tile record text is not UTF-8")
    }
}

// Attributes: a sequence of entries to the end of the record.
//   key    u16 LE column index, or 0xFFFF followed by a string (u32 LE length, bytes)
//   type   u8: 1 string (u32 LE length, bytes), 2 integer (i64 LE), 3 double (f64 LE), 4 bool (u8)
const KEY_NAMED: u16 = 0xFFFF;

fn push_str(out: &mut Vec<u8>, text: &str) {
    out.extend_from_slice(&(text.len() as u32).to_le_bytes());
    out.extend_from_slice(text.as_bytes());
}

fn push_json(out: &mut Vec<u8>, value: &Value) -> bool {
    match value {
        Value::Null => return false,
        Value::Bool(b) => out.extend_from_slice(&[4, *b as u8]),
        Value::String(s) => {
            out.push(1);
            push_str(out, s);
        }
        Value::Number(n) => match (n.as_i64(), n.as_f64()) {
            (Some(i), _) => {
                out.push(2);
                out.extend_from_slice(&i.to_le_bytes());
            }
            (None, Some(f)) if f.is_finite() => {
                out.push(3);
                out.extend_from_slice(&f.to_le_bytes());
            }
            _ => return false,
        },
        // A vector tile value is a scalar: nested values are written as JSON text.
        nested => {
            out.push(1);
            push_str(out, &nested.to_string());
        }
    }
    true
}

fn encode_attributes(row: &FeatureRow) -> Vec<u8> {
    let mut out = Vec::new();
    for (index, value) in row.columns.iter().enumerate() {
        let Some(value) = value else { continue };
        let key_at = out.len();
        out.extend_from_slice(&(index as u16).to_le_bytes());
        let written = match value {
            ColumnValue::String(s) => {
                out.push(1);
                push_str(&mut out, s);
                true
            }
            ColumnValue::Integer(i) => {
                out.push(2);
                out.extend_from_slice(&i.to_le_bytes());
                true
            }
            ColumnValue::Float(f) if f.is_finite() => {
                out.push(3);
                out.extend_from_slice(&f.to_le_bytes());
                true
            }
            ColumnValue::Float(_) => false,
            ColumnValue::Json(json) => push_json(&mut out, json),
        };
        if !written {
            out.truncate(key_at);
        }
    }
    for (key, value) in &row.extras {
        let key_at = out.len();
        out.extend_from_slice(&KEY_NAMED.to_le_bytes());
        push_str(&mut out, key);
        if !push_json(&mut out, value) {
            out.truncate(key_at);
        }
    }
    out
}

// ---------------------------------------------------------------------------
// Slicing: one feature down the pyramid.

fn tile_bounds(z: u8, x: u32, y: u32) -> Bounds {
    let size = 1.0 / (1u64 << z) as f64;
    let buffer = size * BUFFER / EXTENT;
    Bounds {
        min: [x as f64 * size - buffer, y as f64 * size - buffer],
        max: [
            (x + 1) as f64 * size + buffer,
            (y + 1) as f64 * size + buffer,
        ],
    }
}

struct Slicer<'a> {
    options: PmtilesOptions,
    attributes: &'a [u8],
    out: &'a mut Vec<u8>,
}

impl Slicer<'_> {
    /// `shape` lies within tile `z/x/y` and its buffer.
    fn slice(&mut self, shape: &Shape, bounds: &Bounds, z: u8, x: u32, y: u32) -> Result<()> {
        if z >= self.options.min_zoom {
            let detail = z == self.options.max_zoom;
            if let Some(geometry) = to_tile(shape, z, x, y, detail) {
                let coord = TileCoord::new(z, x, y)
                    .map_err(|error| anyhow!("Sink: invalid tile {z}/{x}/{y}: {error}"))?;
                push_record(
                    self.out,
                    TileId::from(coord).value(),
                    &geometry,
                    self.attributes,
                );
            }
        }
        if z == self.options.max_zoom {
            return Ok(());
        }
        for (dx, dy) in [(0, 0), (1, 0), (0, 1), (1, 1)] {
            let (cx, cy) = (x * 2 + dx, y * 2 + dy);
            let child = tile_bounds(z + 1, cx, cy);
            if !bounds.overlaps(&child) {
                continue;
            }
            if bounds.within(&child) {
                // Nothing to cut: the usual case for a building or a tree.
                self.slice(shape, bounds, z + 1, cx, cy)?;
                continue;
            }
            let clipped = clip(shape, &child);
            if clipped.is_empty() {
                continue;
            }
            if let Some(clipped_bounds) = clipped.bounds() {
                self.slice(&clipped, &clipped_bounds, z + 1, cx, cy)?;
            }
        }
        Ok(())
    }
}

/// Longitude and latitude extent, for the archive header.
#[derive(Clone, Copy, Debug)]
struct LonLatBounds {
    min: Pt,
    max: Pt,
}

impl LonLatBounds {
    fn merge(a: Option<Self>, b: Option<Self>) -> Option<Self> {
        match (a, b) {
            (Some(a), Some(b)) => Some(Self {
                min: [a.min[0].min(b.min[0]), a.min[1].min(b.min[1])],
                max: [a.max[0].max(b.max[0]), a.max[1].max(b.max[1])],
            }),
            (a, b) => a.or(b),
        }
    }
}

/// What a worker makes of one block's rows.
struct Sliced {
    records: Vec<u8>,
    bounds: Option<LonLatBounds>,
}

fn slice_rows(rows: &[FeatureRow], options: PmtilesOptions) -> Result<Sliced> {
    let mut records = Vec::new();
    let mut bounds = None;
    let mut parts = Vec::new();
    for row in rows {
        parts.clear();
        shapes(&row.geometry, &mut parts);
        let attributes = encode_attributes(row);
        for shape in &parts {
            let Some(extent) = shape.bounds() else {
                continue;
            };
            if !(extent.min[0].is_finite()
                && extent.min[1].is_finite()
                && extent.max[0].is_finite()
                && extent.max[1].is_finite())
            {
                continue;
            }
            use geo::BoundingRect;
            if let Some(rect) = row.geometry.bounding_rect() {
                bounds = LonLatBounds::merge(
                    bounds,
                    Some(LonLatBounds {
                        min: [rect.min().x, rect.min().y],
                        max: [rect.max().x, rect.max().y],
                    }),
                );
            }
            let root = tile_bounds(0, 0, 0);
            let mut slicer = Slicer {
                options,
                attributes: &attributes,
                out: &mut records,
            };
            if extent.within(&root) {
                slicer.slice(shape, &extent, 0, 0, 0)?;
            } else {
                let clipped = clip(shape, &root);
                if let Some(clipped_bounds) = clipped.bounds() {
                    slicer.slice(&clipped, &clipped_bounds, 0, 0, 0)?;
                }
            }
        }
    }
    Ok(Sliced { records, bounds })
}

struct PmtilesEncoder {
    options: PmtilesOptions,
}

impl BatchEncoder for PmtilesEncoder {
    fn encode(&self, rows: Vec<FeatureRow>) -> Result<EncodedBatch> {
        let sliced = slice_rows(&rows, self.options)?;
        Ok(EncodedBatch {
            rows: rows.len(),
            bytes: sliced.records.len(),
            payload: EncodedPayload::Other(Box::new(sliced)),
        })
    }
}

// ---------------------------------------------------------------------------
// Assembly: records sorted by tile, tiles encoded, archive written.

/// A record in the buffer: where it is and what orders it.
struct Entry {
    tile: u64,
    offset: usize,
    length: usize,
}

/// One sorted run on scratch disk, read back front to back. Runs are
/// Zstandard streams: records of neighbouring tiles repeat attribute values
/// and nearby coordinates, and scratch space is what a large job runs out of.
struct Run {
    reader: BufReader<zstd::Decoder<'static, BufReader<File>>>,
}

impl Run {
    /// The next record's tile and payload, or `None` at the end of the run.
    fn next(&mut self) -> Result<Option<(u64, Vec<u8>)>> {
        let mut header = [0u8; RECORD_HEADER];
        match self.reader.read_exact(&mut header[..1]) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
            Err(error) => return Err(error.into()),
        }
        self.reader.read_exact(&mut header[1..])?;
        let tile = u64::from_le_bytes(header[..8].try_into().unwrap());
        let length = u32::from_le_bytes(header[8..].try_into().unwrap()) as usize;
        let mut payload = vec![0; length];
        self.reader.read_exact(&mut payload)?;
        Ok(Some((tile, payload)))
    }
}

/// Encode one tile from its records (in feature order). `None` when thinning
/// left it without features.
fn build_tile(
    layer_name: &str,
    columns: &[String],
    tile: u64,
    records: &[Vec<u8>],
    max_zoom: u8,
) -> Result<Option<(TileCoord, Vec<u8>)>> {
    let coord = TileCoord::from(
        TileId::new(tile).map_err(|error| anyhow!("Sink: invalid tile ID {tile}: {error}"))?,
    );
    let thin = coord.z() < max_zoom;
    let mut taken: HashSet<(i16, i16)> = HashSet::new();
    let mvt_tile = Tile::new(EXTENT as u32);
    let mut layer = mvt_tile.create_layer(layer_name);
    for record in records {
        let mut reader = Reader(record);
        let kind = reader.u8()?;
        let parts = reader.u32()?;
        let geom_type = match kind {
            1 => GeomType::Point,
            2 => GeomType::Linestring,
            3 => GeomType::Polygon,
            other => bail!("Sink: unknown tile record kind {other}"),
        };
        let mut encoder = GeomEncoder::<f64>::new(geom_type);
        let mut points_written = 0usize;
        for _ in 0..parts {
            let points = reader.u32()?;
            for _ in 0..points {
                let (x, y) = (reader.i16()?, reader.i16()?);
                if kind == 1
                    && thin
                    && !taken.insert((x >> POINT_CELL_SHIFT, y >> POINT_CELL_SHIFT))
                {
                    continue;
                }
                encoder.add_point(x as f64, y as f64).map_err(mvt_error)?;
                points_written += 1;
            }
            if kind != 1 {
                encoder.complete_geom().map_err(mvt_error)?;
            }
        }
        if points_written == 0 {
            continue;
        }
        let mut feature = layer.into_feature(encoder.encode().map_err(mvt_error)?);
        while !reader.0.is_empty() {
            let key = reader.u16()?;
            let name = if key == KEY_NAMED {
                reader.str()?
            } else {
                columns
                    .get(key as usize)
                    .map(String::as_str)
                    .ok_or_else(|| anyhow!("Sink: tile record names column {key}"))?
            };
            match reader.u8()? {
                1 => feature.add_tag_string(name, reader.str()?),
                2 => feature.add_tag_sint(name, reader.u64()? as i64),
                3 => feature.add_tag_double(name, f64::from_bits(reader.u64()?)),
                4 => feature.add_tag_bool(name, reader.u8()? != 0),
                other => bail!("Sink: unknown tile attribute type {other}"),
            }
        }
        layer = feature.into_layer();
    }
    if layer.num_features() == 0 {
        return Ok(None);
    }
    let mut mvt_tile = mvt_tile;
    mvt_tile.add_layer(layer).map_err(mvt_error)?;
    let bytes = mvt_tile.to_bytes().map_err(mvt_error)?;
    let mut gzip = flate2::write::GzEncoder::new(
        Vec::with_capacity(bytes.len() / 2),
        flate2::Compression::default(),
    );
    gzip.write_all(&bytes)?;
    Ok(Some((coord, gzip.finish()?)))
}

fn mvt_error(error: mvt::Error) -> anyhow::Error {
    anyhow!("Sink: vector tile encoding failed: {error}")
}

fn pmtiles_error(error: pmtiles::PmtError) -> anyhow::Error {
    anyhow!("Sink: PMTiles archive: {error}")
}

pub struct PmtilesSink {
    path: PathBuf,
    file: Option<File>,
    layer_name: String,
    columns: Vec<ColumnSpec>,
    options: PmtilesOptions,
    /// Records not yet in a run, back to back, and where each one is.
    buffer: Vec<u8>,
    entries: Vec<Entry>,
    runs: Vec<tempfile::NamedTempFile>,
    bounds: Option<LonLatBounds>,
    /// Lowest and highest tile ID with a record. Tile IDs ascend with zoom.
    tile_range: Option<(u64, u64)>,
    /// Record bytes held before a run is written ([`RUN_BYTES`]).
    run_bytes: usize,
}

impl PmtilesSink {
    /// `columns` describes the values of a row, in row order.
    pub fn new<P: AsRef<Path>>(
        path: P,
        layer_name: &str,
        columns: Vec<ColumnSpec>,
        options: PmtilesOptions,
    ) -> Result<Self> {
        if columns.len() >= KEY_NAMED as usize {
            bail!("Sink: too many columns for PMTiles output");
        }
        Ok(Self {
            file: Some(File::create(&path)?),
            path: path.as_ref().to_owned(),
            layer_name: layer_name.to_owned(),
            columns,
            options,
            buffer: Vec::new(),
            entries: Vec::new(),
            runs: Vec::new(),
            bounds: None,
            tile_range: None,
            run_bytes: RUN_BYTES,
        })
    }

    fn accept(&mut self, sliced: Sliced) -> Result<()> {
        self.bounds = LonLatBounds::merge(self.bounds, sliced.bounds);
        let base = self.buffer.len();
        let mut at = 0;
        let records = &sliced.records;
        while at < records.len() {
            if records.len() - at < RECORD_HEADER {
                bail!("Sink: truncated tile record batch");
            }
            let tile = u64::from_le_bytes(records[at..at + 8].try_into().unwrap());
            let length = u32::from_le_bytes(records[at + 8..at + 12].try_into().unwrap()) as usize;
            let (low, high) = self.tile_range.unwrap_or((tile, tile));
            self.tile_range = Some((low.min(tile), high.max(tile)));
            self.entries.push(Entry {
                tile,
                offset: base + at + RECORD_HEADER,
                length,
            });
            at += RECORD_HEADER + length;
        }
        self.buffer.extend_from_slice(records);
        if self.buffer.len() >= self.run_bytes {
            self.write_run()?;
        }
        Ok(())
    }

    /// Entries in tile order; records of a tile stay in arrival order.
    fn sort_entries(&mut self) {
        self.entries.sort_by_key(|entry| entry.tile); // stable
    }

    fn write_run(&mut self) -> Result<()> {
        self.sort_entries();
        // A named file, so that whoever supervises the run sees the scratch
        // space it takes; removed when the sink is done with it or dropped.
        let run = tempfile::Builder::new()
            .prefix("cosmo-tiles-")
            .tempfile()
            .context("Sink: could not create a scratch file for tile records")?;
        let mut writer = zstd::Encoder::new(BufWriter::with_capacity(1 << 20, run.as_file()), 1)?;
        for entry in &self.entries {
            writer.write_all(&entry.tile.to_le_bytes())?;
            writer.write_all(&(entry.length as u32).to_le_bytes())?;
            writer.write_all(&self.buffer[entry.offset..entry.offset + entry.length])?;
        }
        writer
            .finish()?
            .into_inner()
            .map_err(|error| anyhow!("Sink: scratch file: {}", error.error()))?;
        self.runs.push(run);
        self.entries.clear();
        self.buffer.clear();
        Ok(())
    }

    /// TileJSON-style metadata; the zooms are those tiles were written for.
    fn metadata(&self, min_zoom: u8, max_zoom: u8) -> String {
        let fields: serde_json::Map<String, Value> = self
            .columns
            .iter()
            .map(|column| {
                let kind = match column.col_type {
                    super::ColumnType::Integer | super::ColumnType::Float => "Number",
                    _ => "String",
                };
                (column.name.clone(), Value::from(kind))
            })
            .collect();
        serde_json::json!({
            "name": self.layer_name,
            "format": "pbf",
            "type": "overlay",
            "generator": concat!("cosmo ", env!("CARGO_PKG_VERSION")),
            "attribution": "© OpenStreetMap contributors",
            "vector_layers": [{
                "id": self.layer_name,
                "fields": fields,
                "minzoom": min_zoom,
                "maxzoom": max_zoom,
            }],
        })
        .to_string()
    }
}

/// An archive small enough to need no leaf directories gets a leaf directory
/// offset of 0 from the writer. Readers do not follow an offset of length 0,
/// but `pmtiles verify` (go-pmtiles) rejects 0, so point it at the end of the
/// file, where go-pmtiles and tippecanoe put an empty leaf section.
fn point_leaf_offset_past_the_data(path: &Path) -> Result<()> {
    const LEAF_OFFSET_AT: u64 = 40; // then the leaf length, both u64 LE
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)?;
    let mut fields = [0u8; 16];
    file.seek(SeekFrom::Start(LEAF_OFFSET_AT))?;
    file.read_exact(&mut fields)?;
    if fields == [0u8; 16] {
        let end = file.seek(SeekFrom::End(0))?;
        file.seek(SeekFrom::Start(LEAF_OFFSET_AT))?;
        file.write_all(&end.to_le_bytes())?;
    }
    Ok(())
}

/// Tiles in ascending tile ID, each with its records in feature order.
/// Sources are the sorted runs (oldest first) and then the in-memory rest,
/// which is the order their records arrived in.
struct Merge<'a> {
    runs: Vec<Run>,
    /// The next record of each run that has one.
    heads: Vec<Option<(u64, Vec<u8>)>>,
    heap: BinaryHeap<Reverse<(u64, usize)>>,
    buffer: &'a [u8],
    entries: std::iter::Peekable<std::slice::Iter<'a, Entry>>,
}

impl Merge<'_> {
    fn next_tile(&mut self) -> Result<Option<(u64, Vec<Vec<u8>>)>> {
        let from_runs = self.heap.peek().map(|Reverse((tile, _))| *tile);
        let from_memory = self.entries.peek().map(|entry| entry.tile);
        let Some(tile) = [from_runs, from_memory].into_iter().flatten().min() else {
            return Ok(None);
        };
        let mut records = Vec::new();
        // The heap orders equal tiles by run index: oldest run first.
        while let Some(Reverse((head, index))) = self.heap.peek().copied() {
            if head != tile {
                break;
            }
            self.heap.pop();
            let (_, payload) = self.heads[index].take().expect("heap entry has a head");
            records.push(payload);
            // Later records of the same tile in this run follow directly.
            loop {
                match self.runs[index].next()? {
                    Some((next, payload)) if next == tile => records.push(payload),
                    Some(other) => {
                        self.heap.push(Reverse((other.0, index)));
                        self.heads[index] = Some(other);
                        break;
                    }
                    None => break,
                }
            }
        }
        while let Some(entry) = self.entries.next_if(|entry| entry.tile == tile) {
            records.push(self.buffer[entry.offset..entry.offset + entry.length].to_vec());
        }
        Ok(Some((tile, records)))
    }
}

impl DataSink for PmtilesSink {
    fn add_feature(&mut self, row: FeatureRow) -> Result<()> {
        let sliced = slice_rows(std::slice::from_ref(&row), self.options)?;
        self.accept(sliced)
    }

    fn batch_encoder(&self) -> Option<Arc<dyn BatchEncoder>> {
        Some(Arc::new(PmtilesEncoder {
            options: self.options,
        }))
    }

    fn write_encoded(&mut self, batch: EncodedBatch) -> Result<()> {
        match batch.payload {
            EncodedPayload::Other(payload) => match payload.downcast::<Sliced>() {
                Ok(sliced) => self.accept(*sliced),
                Err(_) => Err(anyhow!("Sink: expected a batch of tile records")),
            },
            EncodedPayload::Bytes(_) => Err(anyhow!("Sink: expected a batch of tile records")),
        }
    }

    fn finish(&mut self) -> Result<()> {
        let file = self
            .file
            .take()
            .ok_or_else(|| anyhow!("Sink: PMTiles archive was already finished"))?;
        self.sort_entries();
        // The header and metadata state the zooms that have tiles:
        // generalization can leave the lowest requested zooms empty (and
        // `pmtiles verify` compares). Every tile with a record gets written:
        // thinning keeps a tile's first point. An archive without tiles
        // states the requested range.
        let zoom_of = |tile: u64| -> Result<u8> {
            Ok(TileCoord::from(TileId::new(tile).map_err(pmtiles_error)?).z())
        };
        let (min_zoom, max_zoom) = match self.tile_range {
            Some((low, high)) => (zoom_of(low)?, zoom_of(high)?),
            None => (self.options.min_zoom, self.options.max_zoom),
        };
        let mut archive = PmTilesWriter::new(TileType::Mvt)
            .precompressed(Compression::Gzip)
            .metadata(self.metadata(min_zoom, max_zoom))
            .create(BufWriter::with_capacity(1 << 20, file))
            .map_err(pmtiles_error)?;
        archive.set_zoom_range(min_zoom, max_zoom);
        if let Some(bounds) = self.bounds {
            archive.set_bounds(bounds.min[0], bounds.min[1], bounds.max[0], bounds.max[1]);
            // The zoom at which the data is about one tile wide, among those written.
            let span = (bounds.max[0] - bounds.min[0]).max(bounds.max[1] - bounds.min[1]);
            let fit = if span > 0.0 {
                (360.0 / span).log2().floor()
            } else {
                f64::MAX
            };
            let zoom = fit.clamp(min_zoom as f64, max_zoom as f64) as u8;
            archive.set_center(
                (bounds.min[0] + bounds.max[0]) / 2.0,
                (bounds.min[1] + bounds.max[1]) / 2.0,
                zoom,
            );
        }

        // Removed from scratch when dropped, after the merge.
        let run_files = std::mem::take(&mut self.runs);
        let mut runs: Vec<Run> = run_files
            .iter()
            .map(|run| {
                Ok(Run {
                    reader: BufReader::with_capacity(1 << 16, zstd::Decoder::new(run.reopen()?)?),
                })
            })
            .collect::<Result<_>>()?;
        let mut heads = Vec::with_capacity(runs.len());
        let mut heap = BinaryHeap::new();
        for (index, run) in runs.iter_mut().enumerate() {
            let head = run.next()?;
            if let Some((tile, _)) = &head {
                heap.push(Reverse((*tile, index)));
            }
            heads.push(head);
        }
        let mut merge = Merge {
            runs,
            heads,
            heap,
            buffer: &self.buffer,
            entries: self.entries.iter().peekable(),
        };

        let layer_name = self.layer_name.as_str();
        let names: Vec<String> = self.columns.iter().map(|c| c.name.clone()).collect();
        let max_zoom = self.options.max_zoom;
        let mut group: Vec<(u64, Vec<Vec<u8>>)> = Vec::new();
        let mut group_bytes = 0;
        loop {
            let next = merge.next_tile()?;
            if let Some((tile, records)) = next {
                group_bytes += records.iter().map(Vec::len).sum::<usize>();
                group.push((tile, records));
                if group_bytes < ASSEMBLY_BYTES {
                    continue;
                }
            }
            if group.is_empty() {
                break;
            }
            // Encoding and compression are the cost; the order is kept.
            let built: Vec<Option<(TileCoord, Vec<u8>)>> = group
                .par_iter()
                .map(|(tile, records)| build_tile(layer_name, &names, *tile, records, max_zoom))
                .collect::<Result<_>>()?;
            for (coord, bytes) in built.into_iter().flatten() {
                archive.add_tile(coord, &bytes).map_err(pmtiles_error)?;
            }
            group.clear();
            group_bytes = 0;
        }
        drop(merge);
        drop(run_files);
        self.buffer = Vec::new();
        self.entries = Vec::new();
        archive.finalize().map_err(pmtiles_error)?;
        point_leaf_offset_past_the_data(&self.path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ColumnType;
    use crate::sinks::Cardinality;
    use geo_types::{Coord, Point};
    use pmtiles::PmTilesReader;
    use serde_json::Map;
    use tempfile::NamedTempFile;

    fn columns() -> Vec<ColumnSpec> {
        [("height", ColumnType::Float), ("name", ColumnType::String)]
            .into_iter()
            .map(|(name, col_type)| ColumnSpec {
                name: name.to_owned(),
                col_type,
                cardinality: Cardinality::Repeating,
            })
            .collect()
    }

    fn row(geometry: Geometry<f64>, name: &str) -> FeatureRow {
        FeatureRow {
            geometry,
            columns: vec![
                Some(ColumnValue::Float(12.5)),
                Some(ColumnValue::String(name.to_owned())),
            ],
            extras: Map::new(),
        }
    }

    fn square(lon: f64, lat: f64, size: f64) -> LineString<f64> {
        LineString::from(vec![
            (lon, lat),
            (lon + size, lat),
            (lon + size, lat + size),
            (lon, lat + size),
            (lon, lat),
        ])
    }

    /// The fields of a protobuf message: (number, varint value or bytes).
    fn fields(mut bytes: &[u8]) -> Vec<(u32, u64, &[u8])> {
        fn varint(bytes: &mut &[u8]) -> u64 {
            let (mut value, mut shift) = (0u64, 0);
            loop {
                let byte = bytes[0];
                *bytes = &bytes[1..];
                value |= ((byte & 0x7f) as u64) << shift;
                if byte & 0x80 == 0 {
                    return value;
                }
                shift += 7;
            }
        }
        let mut out = Vec::new();
        while !bytes.is_empty() {
            let key = varint(&mut bytes);
            match key & 7 {
                0 => out.push(((key >> 3) as u32, varint(&mut bytes), &[][..])),
                2 => {
                    let length = varint(&mut bytes) as usize;
                    out.push(((key >> 3) as u32, 0, &bytes[..length]));
                    bytes = &bytes[length..];
                }
                1 => bytes = &bytes[8..],
                5 => bytes = &bytes[4..],
                other => panic!("wire type {other}"),
            }
        }
        out
    }

    /// What a tile holds: its layer's name, keys, and per feature the
    /// geometry type and the rings or parts as absolute coordinates.
    struct Decoded {
        layer: String,
        keys: Vec<String>,
        features: Vec<(u64, Parts)>,
    }

    /// Rings or parts of a feature, as absolute tile coordinates.
    type Parts = Vec<Vec<(i32, i32)>>;

    fn decode(tile: &[u8]) -> Decoded {
        let layers: Vec<_> = fields(tile).into_iter().filter(|f| f.0 == 3).collect();
        assert_eq!(layers.len(), 1);
        let mut decoded = Decoded {
            layer: String::new(),
            keys: Vec::new(),
            features: Vec::new(),
        };
        for (number, value, bytes) in fields(layers[0].2) {
            match number {
                1 => decoded.layer = String::from_utf8(bytes.to_vec()).unwrap(),
                3 => decoded
                    .keys
                    .push(String::from_utf8(bytes.to_vec()).unwrap()),
                5 => assert_eq!(value, 4096),
                2 => {
                    let (mut kind, mut parts) = (0, Vec::new());
                    for (number, value, bytes) in fields(bytes) {
                        match number {
                            3 => kind = value,
                            4 => {
                                let mut commands = bytes;
                                let mut ints = Vec::new();
                                while !commands.is_empty() {
                                    let (mut v, mut shift) = (0u32, 0);
                                    loop {
                                        let byte = commands[0];
                                        commands = &commands[1..];
                                        v |= ((byte & 0x7f) as u32) << shift;
                                        if byte & 0x80 == 0 {
                                            break;
                                        }
                                        shift += 7;
                                    }
                                    ints.push(v);
                                }
                                let (mut x, mut y, mut i) = (0i32, 0i32, 0);
                                while i < ints.len() {
                                    let (id, count) = (ints[i] & 7, ints[i] >> 3);
                                    i += 1;
                                    if id == 7 {
                                        continue;
                                    }
                                    for _ in 0..count {
                                        let zigzag = |v: u32| ((v >> 1) as i32) ^ -((v & 1) as i32);
                                        x += zigzag(ints[i]);
                                        y += zigzag(ints[i + 1]);
                                        i += 2;
                                        if id == 1 {
                                            parts.push(Vec::new());
                                        }
                                        parts.last_mut().unwrap().push((x, y));
                                    }
                                }
                            }
                            _ => {}
                        }
                    }
                    decoded.features.push((kind, parts));
                }
                _ => {}
            }
        }
        decoded
    }

    fn area2(ring: &[(i32, i32)]) -> i64 {
        (0..ring.len())
            .map(|i| {
                let (a, b) = (ring[i], ring[(i + 1) % ring.len()]);
                a.0 as i64 * b.1 as i64 - b.0 as i64 * a.1 as i64
            })
            .sum()
    }

    fn tile_at(reader: &PmTilesReader<File>, z: u8, lon: f64, lat: f64) -> Option<Decoded> {
        let p = project(lon, lat);
        let n = (1u64 << z) as f64;
        let coord = TileCoord::new(z, (p[0] * n) as u32, (p[1] * n) as u32).unwrap();
        reader
            .get_tile_decompressed(coord)
            .unwrap()
            .map(|bytes| decode(&bytes))
    }

    fn write(rows: Vec<FeatureRow>, options: PmtilesOptions, run_bytes: usize) -> NamedTempFile {
        let file = NamedTempFile::with_suffix(".pmtiles").unwrap();
        let mut sink = PmtilesSink::new(file.path(), "things", columns(), options).unwrap();
        sink.run_bytes = run_bytes;
        for row in rows {
            sink.add_feature(row).unwrap();
        }
        sink.finish().unwrap();
        file
    }

    #[test]
    fn projects_to_the_unit_square() {
        assert_eq!(project(0.0, 0.0), [0.5, 0.5]);
        let north_west = project(-180.0, 90.0);
        assert!(north_west[0] == 0.0 && north_west[1].abs() < 1e-9);
    }

    #[test]
    fn a_line_leaving_and_entering_the_band_is_split() {
        let line = [[0.0, 0.0], [2.0, 0.0], [2.0, 1.0], [0.0, 1.0]];
        let mut parts = Vec::new();
        clip_line(&line, 0, -1.0, 1.0, &mut parts);
        assert_eq!(
            parts,
            vec![vec![[0.0, 0.0], [1.0, 0.0]], vec![[1.0, 1.0], [0.0, 1.0]]]
        );
    }

    #[test]
    fn a_clipped_ring_keeps_its_orientation() {
        let ring = [[0.0, 0.0], [4.0, 0.0], [4.0, 4.0], [0.0, 4.0]];
        assert!(signed_area2(&ring) > 0.0);
        let clipped = clip_ring(
            &ring,
            &Bounds {
                min: [1.0, 1.0],
                max: [2.0, 9.0],
            },
        );
        assert_eq!(signed_area2(&clipped), 2.0 * 3.0);
    }

    #[test]
    fn zoom_options_default_and_validate() {
        assert_eq!(
            PmtilesOptions::new(None, None).unwrap(),
            PmtilesOptions::default()
        );
        let high = PmtilesOptions::new(Some(15), None).unwrap();
        assert_eq!((high.min_zoom, high.max_zoom), (15, 15));
        let low = PmtilesOptions::new(None, Some(3)).unwrap();
        assert_eq!((low.min_zoom, low.max_zoom), (0, 3));
        assert!(PmtilesOptions::new(Some(5), Some(4)).is_err());
        assert!(PmtilesOptions::new(None, Some(17)).is_err());
    }

    #[test]
    fn writes_layer_attributes_and_wound_rings() {
        // A 0.01 degree square with a hole, given counter-clockwise and clockwise
        // as GeoJSON has them; MVT wants the opposite on screen.
        let polygon = Polygon::new(
            square(10.0, 50.0, 0.01),
            vec![LineString::from(vec![
                (10.004, 50.004),
                (10.004, 50.006),
                (10.006, 50.006),
                (10.006, 50.004),
                (10.004, 50.004),
            ])],
        );
        let options = PmtilesOptions::new(Some(10), Some(14)).unwrap();
        let file = write(
            vec![
                row(Geometry::Polygon(polygon), "hall"),
                row(Geometry::Point(Point::new(10.005, 50.0005)), "tree"),
                row(
                    Geometry::LineString(LineString::from(vec![(10.0, 50.0), (10.01, 50.01)])),
                    "path",
                ),
            ],
            options,
            RUN_BYTES,
        );
        let reader = PmTilesReader::new_with_path(file.path()).unwrap();
        let header = reader.get_header();
        assert_eq!((header.min_zoom, header.max_zoom), (10, 14));
        let metadata: Value = serde_json::from_str(&reader.get_metadata().unwrap()).unwrap();
        assert_eq!(metadata["vector_layers"][0]["id"], "things");
        assert_eq!(metadata["vector_layers"][0]["fields"]["height"], "Number");
        assert_eq!(metadata["vector_layers"][0]["fields"]["name"], "String");

        let tile = tile_at(&reader, 14, 10.005, 50.005).unwrap();
        assert_eq!(tile.layer, "things");
        assert_eq!(tile.keys, ["height", "name"]);
        // In input order: polygon, point, line.
        let kinds: Vec<u64> = tile.features.iter().map(|f| f.0).collect();
        assert_eq!(kinds, [3, 1, 2]);
        let rings = &tile.features[0].1;
        assert_eq!(rings.len(), 2);
        assert!(area2(&rings[0]) > 0, "exterior ring");
        assert!(area2(&rings[1]) < 0, "hole");
        assert!(-area2(&rings[1]) < area2(&rings[0]));
        // Nothing below the requested minimum zoom.
        assert!(tile_at(&reader, 9, 10.005, 50.005).is_none());
    }

    #[test]
    fn low_zooms_thin_points_and_drop_what_is_too_small_to_see() {
        // 100 points within a few metres, and a 10 m building.
        let mut rows: Vec<FeatureRow> = (0..100)
            .map(|i| {
                row(
                    Geometry::Point(Point::new(10.0 + i as f64 * 1e-6, 50.0)),
                    "tree",
                )
            })
            .collect();
        rows.push(row(
            Geometry::Polygon(Polygon::new(square(10.0, 50.0, 0.0001), vec![])),
            "shed",
        ));
        let file = write(rows, PmtilesOptions::default(), RUN_BYTES);
        let reader = PmTilesReader::new_with_path(file.path()).unwrap();
        let top = tile_at(&reader, 14, 10.0, 50.0).unwrap();
        assert_eq!(top.features.iter().filter(|f| f.0 == 1).count(), 100);
        assert_eq!(top.features.iter().filter(|f| f.0 == 3).count(), 1);
        let low = tile_at(&reader, 6, 10.0, 50.0).unwrap();
        assert_eq!(low.features.len(), 1, "one point for the cell, no polygon");
        assert_eq!(low.features[0].0, 1);
    }

    #[test]
    fn a_feature_crossing_tiles_is_in_each_of_them() {
        // Along the equator across the meridian: four tiles at zoom 1.
        let line = LineString::from(vec![(-90.0, 20.0), (90.0, -20.0)]);
        let options = PmtilesOptions::new(Some(1), Some(1)).unwrap();
        let file = write(
            vec![row(Geometry::LineString(line), "long")],
            options,
            RUN_BYTES,
        );
        let reader = PmTilesReader::new_with_path(file.path()).unwrap();
        for (lon, lat) in [(-90.0, 20.0), (90.0, -20.0)] {
            let tile = tile_at(&reader, 1, lon, lat).unwrap();
            assert_eq!(tile.features.len(), 1);
            let points = &tile.features[0].1[0];
            assert!(points
                .iter()
                .all(|(x, y)| (-64..=4160).contains(x) && (-64..=4160).contains(y)));
        }
    }

    #[test]
    fn spilling_to_runs_does_not_change_the_archive() {
        let rows = || -> Vec<FeatureRow> {
            (0..400)
                .map(|i| {
                    let (lon, lat) = (10.0 + (i % 20) as f64 * 0.03, 50.0 + (i / 20) as f64 * 0.03);
                    match i % 3 {
                        0 => row(Geometry::Point(Point::new(lon, lat)), "p"),
                        1 => row(
                            Geometry::LineString(LineString::new(vec![
                                Coord { x: lon, y: lat },
                                Coord {
                                    x: lon + 0.05,
                                    y: lat + 0.02,
                                },
                            ])),
                            "l",
                        ),
                        _ => row(
                            Geometry::Polygon(Polygon::new(square(lon, lat, 0.02), vec![])),
                            "a",
                        ),
                    }
                })
                .collect()
        };
        let options = PmtilesOptions::new(Some(4), Some(12)).unwrap();
        let in_memory = write(rows(), options, RUN_BYTES);
        let spilled = write(rows(), options, 4096);
        let (a, b) = (
            std::fs::read(in_memory.path()).unwrap(),
            std::fs::read(spilled.path()).unwrap(),
        );
        assert!(a.len() > 20_000);
        assert!(a == b, "runs on disk must merge to the same archive");
    }

    #[test]
    fn an_archive_without_features_is_still_an_archive() {
        let file = write(Vec::new(), PmtilesOptions::default(), RUN_BYTES);
        let reader = PmTilesReader::new_with_path(file.path()).unwrap();
        assert_eq!(reader.get_header().max_zoom, 14);
        assert!(reader
            .get_tile(TileCoord::new(0, 0, 0).unwrap())
            .unwrap()
            .is_none());
    }
}
