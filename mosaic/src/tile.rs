//! Tile addressing.
//!
//! Coordinates are the 1e-7 degree integers of OSM. Shifted to unsigned they
//! span less than 2^32 in both axes, so a quadtree over the 2^32 x 2^32
//! integer square needs only shifts: the tile of a point at zoom `z` is its
//! unsigned coordinates shifted right by `32 - z`. No projection, no floats.
//!
//! A feature's *home* is a tile chosen from its bounding box alone:
//!
//! * a node lives in the zoom-16 tile that contains it (about 730 m);
//! * a way or relation lives at the deepest zoom, at most 16, whose tile
//!   size is at least the larger side of its bounding box, in the tile that
//!   contains the box's south-west corner.
//!
//! So a feature never reaches further than one tile east or north of its
//! home. Everything that can contain a point is found in at most four tiles
//! per zoom level, which is what lets the spatial index double as the
//! reverse index (which ways use this node?) that updates need.

pub const ZMAX: u8 = 16;
/// Features without geometry are stored 2^12 IDs to a block.
pub const HOMELESS_SHIFT: u32 = 12;
/// Coordinate of a way vertex whose node is not in the file (extracts only).
pub const NO_COORD: i32 = i32::MIN;

#[inline]
pub fn ux(lon: i32) -> u32 {
    (lon as i64 + 1_800_000_000) as u32
}

#[inline]
pub fn uy(lat: i32) -> u32 {
    (lat as i64 + 900_000_000) as u32
}

/// A tile, packed as `z << 48 | part << 32 | x << 16 | y`.
///
/// `part` is zero for a tile as such. A tile whose own features do not fit
/// one block has several, numbered by `part`; a value with a part number is
/// the address of one of those blocks.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Tile(pub u64);

impl std::fmt::Debug for Tile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.is_spatial() {
            write!(f, "{}/{}/{}", self.z(), self.x(), self.y())?;
        } else if *self == Tile::ABSENT {
            write!(f, "absent")?;
        } else {
            write!(f, "group {}", self.group())?;
        }
        if self.part() != 0 {
            write!(f, " part {}", self.part())?;
        }
        Ok(())
    }
}

impl Tile {
    pub const ROOT: Tile = Tile(0);
    /// Home of a feature without any geometry (a relation of relations, a
    /// relation whose members are all outside an extract). Such features
    /// are grouped by ID, `HOMELESS_SHIFT` bits to a group, so that no block
    /// of them grows without bound; `NONE` is the group of the lowest IDs.
    pub const NONE: Tile = Tile(31 << 48);
    const GROUP_MASK: u64 = (1 << 32) - 1;
    const PART_MASK: u64 = 0xffff << 32;
    /// "No entry" in an ID map.
    pub const ABSENT: Tile = Tile(30 << 48);

    #[inline]
    pub fn new(z: u8, x: u32, y: u32) -> Tile {
        debug_assert!(x < 1 << 16 && y < 1 << 16);
        Tile(((z as u64) << 48) | ((x as u64) << 16) | y as u64)
    }
    #[inline]
    pub fn z(self) -> u8 {
        (self.0 >> 48) as u8
    }
    #[inline]
    pub fn x(self) -> u32 {
        ((self.0 >> 16) & 0xffff) as u32
    }
    #[inline]
    pub fn y(self) -> u32 {
        (self.0 & 0xffff) as u32
    }
    /// Which of the tile's blocks this address names.
    #[inline]
    pub fn part(self) -> u16 {
        ((self.0 & Tile::PART_MASK) >> 32) as u16
    }
    /// The address of block `part` of this tile.
    #[inline]
    pub fn with_part(self, part: u16) -> Tile {
        Tile((self.0 & !Tile::PART_MASK) | ((part as u64) << 32))
    }
    /// The tile of a block address.
    #[inline]
    pub fn tile(self) -> Tile {
        Tile(self.0 & !Tile::PART_MASK)
    }
    #[inline]
    pub fn is_spatial(self) -> bool {
        self.z() <= ZMAX
    }

    #[inline]
    pub fn of_point(lon: i32, lat: i32, z: u8) -> Tile {
        let s = 32 - z as u32;
        Tile::new(
            z,
            ((ux(lon) as u64) >> s) as u32,
            ((uy(lat) as u64) >> s) as u32,
        )
    }

    /// Ancestor at zoom `z` (`z <= self.z()`).
    #[inline]
    pub fn ancestor(self, z: u8) -> Tile {
        let d = (self.z() - z) as u32;
        Tile::new(z, self.x() >> d, self.y() >> d)
    }

    #[inline]
    pub fn parent(self) -> Option<Tile> {
        if self.z() == 0 || !self.is_spatial() {
            None
        } else {
            Some(self.ancestor(self.z() - 1))
        }
    }

    /// Home of a feature that has no geometry.
    #[inline]
    pub fn homeless(id: i64) -> Tile {
        Tile(Tile::NONE.0 | ((id.max(0) as u64 >> HOMELESS_SHIFT) & Tile::GROUP_MASK))
    }

    /// The ID group of a non-spatial tile.
    #[inline]
    pub fn group(self) -> u64 {
        self.0 & Tile::GROUP_MASK
    }

    /// The non-spatial tile with this zoom code and ID group.
    #[inline]
    pub fn non_spatial(z: u8, group: u64) -> Tile {
        Tile(((z as u64) << 48) | (group & Tile::GROUP_MASK))
    }

    /// Home of the feature `id` with this bounding box.
    #[inline]
    pub fn home_of(b: &BBox, id: i64) -> Tile {
        if b.is_empty() {
            Tile::homeless(id)
        } else {
            Tile::home_of_bbox(b)
        }
    }

    /// Home of a feature with this bounding box, which must not be empty.
    pub fn home_of_bbox(b: &BBox) -> Tile {
        if b.is_empty() {
            return Tile::NONE;
        }
        let w = ux(b.max_lon) - ux(b.min_lon);
        let h = uy(b.max_lat) - uy(b.min_lat);
        let s = w.max(h);
        // Smallest k with 2^k >= s; the home zoom is 32 - k, capped at ZMAX.
        let k = if s <= 1 {
            0
        } else {
            32 - (s - 1).leading_zeros()
        };
        let z = (32 - k).min(ZMAX as u32) as u8;
        Tile::of_point(b.min_lon, b.min_lat, z)
    }

    /// Sort key that places every tile directly before its descendants:
    /// Morton code of (x, y), left-aligned to 32 bits, then zoom. The part
    /// number is not in the key.
    #[inline]
    pub fn path_key(self) -> (u64, u8) {
        if !self.is_spatial() {
            // After every spatial key, in group order.
            return ((1 << 40) | self.group(), self.z());
        }
        let z = self.z() as u32;
        let m = interleave(self.x(), self.y());
        ((m << (32 - 2 * z.min(16))) & 0xffff_ffff, self.z())
    }

    /// Exclusive upper bound of the path keys of this tile's subtree.
    #[inline]
    pub fn path_end(self) -> u64 {
        let (k, z) = self.path_key();
        k + (1u64 << (32 - 2 * z as u32))
    }

    /// Bounds of the area a feature homed in this tile's subtree can cover:
    /// the tile itself, extended one tile width to the east and north.
    /// Returned in unsigned coordinate space as (min_x, min_y, max_x, max_y),
    /// inclusive.
    pub fn loose_bounds(self) -> (u64, u64, u64, u64) {
        let s = 32 - self.z() as u32;
        let size = 1u64 << s;
        let x0 = (self.x() as u64) << s;
        let y0 = (self.y() as u64) << s;
        (x0, y0, x0 + 2 * size - 1, y0 + 2 * size - 1)
    }
}

#[inline]
fn spread(v: u32) -> u64 {
    let mut x = v as u64 & 0xffff;
    x = (x | (x << 8)) & 0x00ff_00ff;
    x = (x | (x << 4)) & 0x0f0f_0f0f;
    x = (x | (x << 2)) & 0x3333_3333;
    x = (x | (x << 1)) & 0x5555_5555;
    x
}

#[inline]
pub fn interleave(x: u32, y: u32) -> u64 {
    (spread(x) << 1) | spread(y)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BBox {
    pub min_lon: i32,
    pub min_lat: i32,
    pub max_lon: i32,
    pub max_lat: i32,
}

impl BBox {
    pub const EMPTY: BBox = BBox {
        min_lon: i32::MAX,
        min_lat: i32::MAX,
        max_lon: i32::MIN,
        max_lat: i32::MIN,
    };

    #[inline]
    pub fn add(&mut self, lon: i32, lat: i32) {
        if lon == NO_COORD {
            return;
        }
        self.min_lon = self.min_lon.min(lon);
        self.max_lon = self.max_lon.max(lon);
        self.min_lat = self.min_lat.min(lat);
        self.max_lat = self.max_lat.max(lat);
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.min_lon > self.max_lon
    }

    #[inline]
    pub fn contains(&self, lon: i32, lat: i32) -> bool {
        lon >= self.min_lon && lon <= self.max_lon && lat >= self.min_lat && lat <= self.max_lat
    }

    #[inline]
    pub fn intersects(&self, o: &BBox) -> bool {
        self.min_lon <= o.max_lon
            && self.max_lon >= o.min_lon
            && self.min_lat <= o.max_lat
            && self.max_lat >= o.min_lat
    }

    pub fn of(lons: &[i32], lats: &[i32]) -> BBox {
        let mut b = BBox::EMPTY;
        for (&x, &y) in lons.iter().zip(lats) {
            b.add(x, y);
        }
        b
    }
}

/// The home tiles, at every zoom, of features that may contain the point.
pub fn homes_containing(lon: i32, lat: i32, mut f: impl FnMut(Tile)) {
    for z in 0..=ZMAX {
        let t = Tile::of_point(lon, lat, z);
        let (x, y) = (t.x(), t.y());
        for dx in 0..2u32 {
            if dx > x {
                continue;
            }
            for dy in 0..2u32 {
                if dy > y {
                    continue;
                }
                f(Tile::new(z, x - dx, y - dy));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn home_contains_bbox() {
        let cases = [
            (-1_222_000_000, 377_000_000, -1_221_990_000, 377_000_500),
            (-1_800_000_000, -900_000_000, 1_800_000_000, 900_000_000),
            (0, 0, 0, 0),
            (-1_250_000_000, 320_000_000, -1_140_000_000, 420_000_000),
            (65535, 65535, 65536, 65536),
        ];
        for (a, b, c, d) in cases {
            let bb = BBox {
                min_lon: a,
                min_lat: b,
                max_lon: c,
                max_lat: d,
            };
            let h = Tile::home_of_bbox(&bb);
            let (x0, y0, x1, y1) = h.loose_bounds();
            assert!(ux(a) as u64 >= x0 && ux(c) as u64 <= x1, "{bb:?} {h:?}");
            assert!(uy(b) as u64 >= y0 && uy(d) as u64 <= y1, "{bb:?} {h:?}");
            // Every vertex finds the home among its candidate tiles.
            for (lon, lat) in [(a, b), (c, d), (a, d), (c, b)] {
                let mut found = false;
                homes_containing(lon, lat, |t| found |= t == h);
                assert!(found, "{bb:?} {h:?}");
            }
        }
    }

    #[test]
    fn path_order() {
        let t = Tile::new(5, 9, 11);
        let (k, _) = t.path_key();
        for (dx, dy) in [(0, 0), (1, 0), (0, 1), (1, 1)] {
            let c = Tile::new(6, 18 + dx, 22 + dy);
            let (ck, _) = c.path_key();
            assert!(ck >= k && ck < t.path_end());
            assert!(c.path_key() > t.path_key());
            assert_eq!(c.parent(), Some(t));
        }
        assert!(
            Tile::new(5, 10, 11).path_key().0 >= t.path_end()
                || Tile::new(5, 10, 11).path_key().0 < k
        );
    }
}
