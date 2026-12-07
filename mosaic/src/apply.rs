//! Applying an osmChange file in place, as one atomic commit.
//!
//! Elements are found through the ID maps. What makes inline geometry
//! updatable is the reverse direction: when a node moves, the ways that use
//! it must be rewritten, and when a way's geometry changes, so must the
//! relations that have it as a member. No reverse index is stored. A way's
//! bounding box contains each of its nodes, so every way that uses a node is
//! homed in one of at most four tiles per zoom level around the node's old
//! position; the same holds for relations and their members. The blocks of
//! those tiles are scanned (only their ref or member columns are inflated)
//! and the hits are patched.
//!
//! The spatial search cannot find a reference that has no coordinates: a way
//! node or relation member that is not in the file. Those are listed in the
//! file's table of dangling references and looked up there when the element
//! arrives.
//!
//! A change is applied unless the file holds a newer version of the element
//! (version, then timestamp), which is the rule `osmium apply-changes`
//! follows. Changed blocks are re-encoded and written to free space; the
//! commit then switches the superblock. A block that outgrows twice the size
//! bound is split by the same rule the bulk build uses.
//!
//! Blocks are named by address: a tile and a part number. A tile whose own
//! features exceed the bound has several blocks, and then holds nothing but
//! its own features: a feature homed below such a tile opens a block for its
//! quadrant instead. That keeps a split local to the block that grew.

use crate::batch::{first_valid, Batch, Intern, Meta, MEMBER_NODE, MEMBER_REL, MEMBER_WAY};
use crate::block::{Decoder, Encoder, M_ALL, M_R, M_REFS, M_W};
use crate::build::{cut_pieces, encode_items, item_id, items_of_rows, split_tree, Item};
use crate::osc::{self, Change};
use crate::rings;
use crate::store::{Store, NODE, REL, WAY};
use crate::tile::{homes_containing, Tile, NO_COORD, ZMAX};
use anyhow::{bail, Context, Result};
use rayon::prelude::*;
use std::collections::{HashMap, HashSet};
use std::time::Instant;

#[derive(Default, Clone, Debug)]
pub struct ApplyStats {
    /// Element versions in the input, by type.
    pub changes: [u64; 3],
    pub applied: [u64; 3],
    /// Not applied: older than the file's version, or a delete of an element
    /// the file does not hold.
    pub skipped: [u64; 3],
    pub moved_nodes: u64,
    pub ways_patched: u64,
    pub rels_patched: u64,
    pub blocks_loaded: u64,
    pub bytes_loaded: u64,
    pub blocks_scanned: u64,
    pub bytes_scanned: u64,
    pub blocks_written: u64,
    pub splits: u64,
    /// Blocks opened for a quadrant of a tile that has several blocks.
    pub opened_below: u64,
    pub block_bytes_written: u64,
    pub idmap_bytes_written: u64,
    pub table_bytes_written: u64,
    pub t_nodes: f64,
    pub t_ways: f64,
    pub t_rels: f64,
    pub t_flush: f64,
    pub t_commit: f64,
}

/// A decoded block being edited. Rows are appended to the batch; `rows`
/// lists the live ones by element ID.
pub struct EditBlock {
    pub batch: Batch,
    pub rows: [Vec<u32>; 3],
    pub dirty: bool,
}

impl EditBlock {
    fn ids(&self, ty: usize) -> &[i64] {
        match ty {
            NODE => &self.batch.n_id,
            WAY => &self.batch.w_id,
            _ => &self.batch.r_id,
        }
    }

    fn pos(&self, ty: usize, id: i64) -> std::result::Result<usize, usize> {
        let ids = self.ids(ty);
        self.rows[ty].binary_search_by_key(&id, |&r| ids[r as usize])
    }

    pub fn find(&self, ty: usize, id: i64) -> Option<u32> {
        self.pos(ty, id).ok().map(|p| self.rows[ty][p])
    }

    fn remove(&mut self, ty: usize, id: i64) -> Option<u32> {
        let p = self.pos(ty, id).ok()?;
        self.dirty = true;
        Some(self.rows[ty].remove(p))
    }

    /// Make `row`, already pushed to the batch, a live row.
    fn insert(&mut self, ty: usize, row: u32) -> Result<()> {
        let id = self.ids(ty)[row as usize];
        match self.pos(ty, id) {
            Ok(_) => bail!("element {id} is already in the block"),
            Err(p) => self.rows[ty].insert(p, row),
        }
        self.dirty = true;
        Ok(())
    }

    fn from_bytes(bytes: Option<&[u8]>, dec: &mut Decoder) -> Result<EditBlock> {
        let mut batch = Batch::new();
        if let Some(b) = bytes {
            dec.decode(b, M_ALL, &mut batch)?;
        }
        let mut rows = [
            (0..batch.n_id.len() as u32).collect::<Vec<u32>>(),
            (0..batch.w_id.len() as u32).collect::<Vec<u32>>(),
            (0..batch.r_id.len() as u32).collect::<Vec<u32>>(),
        ];
        // Tagged nodes are stored before untagged ones; ways and relations
        // are already in ID order.
        let ids = &batch.n_id;
        rows[0].sort_unstable_by_key(|&r| ids[r as usize]);
        Ok(EditBlock {
            batch,
            rows,
            dirty: false,
        })
    }
}

type Coords = (Vec<i32>, Vec<i32>);

/// Whether the file's version of an element is newer than a change.
fn newer(old: Meta, c: &Change) -> bool {
    (old.version, old.ts) > (c.version, c.ts)
}

pub struct Applier<'a> {
    store: &'a mut Store,
    blocks: HashMap<Tile, EditBlock>,
    dec: Decoder,
    scratch: Batch,
    /// Nodes this diff wrote: new position, or `None` if deleted.
    node_now: HashMap<i64, Option<(i32, i32)>>,
    /// Old position of nodes that moved or were deleted.
    node_was: HashMap<i64, (i32, i32)>,
    /// Nodes that are new to the file, moved or were deleted.
    geom_nodes: HashSet<i64>,
    /// Ways this diff wrote or patched: new coordinates, or `None` if
    /// deleted.
    way_now: HashMap<i64, Option<Coords>>,
    /// One old vertex of every way whose geometry changed or that is gone.
    way_was: HashMap<i64, (i32, i32)>,
    /// Ways that are new to the file, changed geometry or were deleted.
    geom_ways: HashSet<i64>,
    /// Relations this diff wrote.
    own_rels: HashSet<i64>,
    /// Tiles that get their first block in this commit.
    pending: HashSet<Tile>,
    pub stats: ApplyStats,
}

impl<'a> Applier<'a> {
    pub fn new(store: &'a mut Store) -> Result<Self> {
        Ok(Applier {
            store,
            blocks: HashMap::new(),
            dec: Decoder::new()?,
            scratch: Batch::new(),
            node_now: HashMap::new(),
            node_was: HashMap::new(),
            geom_nodes: HashSet::new(),
            way_now: HashMap::new(),
            way_was: HashMap::new(),
            geom_ways: HashSet::new(),
            own_rels: HashSet::new(),
            pending: HashSet::new(),
            stats: ApplyStats::default(),
        })
    }

    /// The root of features homed at `home`: the deepest tile at or above
    /// it that has a block, counting the blocks this commit opens.
    fn root_tile(&self, home: Tile) -> Tile {
        if !home.is_spatial() {
            return home;
        }
        let mut t = home;
        loop {
            if self.store.dir.is_root(t) || (!self.pending.is_empty() && self.pending.contains(&t))
            {
                return t;
            }
            match t.parent() {
                Some(p) => t = p,
                None => return Tile::ROOT,
            }
        }
    }

    /// Whether a feature in block `addr` can stay there with home `home`.
    fn stays(&self, addr: Tile, home: Tile) -> bool {
        let root = self.root_tile(home);
        root == addr.tile() && (home == root || self.store.dir.part_count(root) <= 1)
    }

    /// The block a feature homed at `home` is put in.
    fn target(&mut self, home: Tile) -> Tile {
        let root = self.root_tile(home);
        match self.store.dir.part_count(root) {
            0 => {
                self.pending.insert(root);
                root
            }
            1 => self.store.dir.parts(root).next().map_or(root, |p| p.0),
            // The newest block of a tile takes its new features.
            _ if home == root => self.store.dir.parts(root).next_back().map_or(root, |p| p.0),
            _ => {
                let child = home.ancestor(root.z() + 1);
                if self.pending.insert(child) {
                    self.stats.opened_below += 1;
                }
                child
            }
        }
    }

    /// Where a feature homed at `home` goes: where it was, if it can stay.
    fn place(&mut self, home: Tile, old: Option<Tile>) -> Tile {
        match old {
            Some(addr) if self.stays(addr, home) => addr,
            _ => self.target(home),
        }
    }

    fn load(&mut self, root: Tile) -> Result<&mut EditBlock> {
        if !self.blocks.contains_key(&root) {
            let blk = match self.store.dir.get(root) {
                Some(ext) => {
                    let bytes = self.store.bytes(ext)?;
                    self.stats.blocks_loaded += 1;
                    self.stats.bytes_loaded += ext.len as u64;
                    EditBlock::from_bytes(Some(&bytes), &mut self.dec)?
                }
                None => EditBlock::from_bytes(None, &mut self.dec)?,
            };
            self.blocks.insert(root, blk);
        }
        self.blocks.get_mut(&root).context("block cache")
    }

    /// Where an element is, if it is in the file.
    fn locate(&mut self, ty: usize, id: i64) -> Result<Option<(Tile, u32)>> {
        let root = self.store.idmap_get(ty, id)?;
        if root == Tile::ABSENT {
            return Ok(None);
        }
        Ok(self.load(root)?.find(ty, id).map(|row| (root, row)))
    }

    /// Copy the single element in the scratch batch into the block of
    /// `root` and point the ID map at it.
    fn insert_scratch(&mut self, ty: usize, root: Tile, old_root: Option<Tile>) -> Result<()> {
        let scratch = std::mem::take(&mut self.scratch);
        let res = (|| -> Result<i64> {
            let blk = self.load(root)?;
            let mut map = Intern::default();
            let (row, id) = match ty {
                NODE => (blk.batch.copy_node(&scratch, 0, &mut map), scratch.n_id[0]),
                WAY => (blk.batch.copy_way(&scratch, 0, &mut map), scratch.w_id[0]),
                _ => (blk.batch.copy_rel(&scratch, 0, &mut map), scratch.r_id[0]),
            };
            blk.insert(ty, row)?;
            Ok(id)
        })();
        self.scratch = scratch;
        let id = res?;
        if old_root != Some(root) {
            self.store.idmap_set(ty, id, root)?;
        }
        Ok(())
    }

    fn meta(&mut self, c: &Change) -> Meta {
        Meta {
            version: c.version,
            ts: c.ts,
            cs: c.cs,
            uid: c.uid,
            user: self.scratch.strings.intern(c.user.as_bytes()),
        }
    }

    fn node_pos(&mut self, id: i64) -> Result<Option<(i32, i32)>> {
        if let Some(n) = self.node_now.get(&id) {
            return Ok(*n);
        }
        Ok(match self.locate(NODE, id)? {
            Some((root, row)) => {
                let b = &self.blocks[&root].batch;
                Some((b.n_lon[row as usize], b.n_lat[row as usize]))
            }
            None => None,
        })
    }

    fn way_coords(&mut self, id: i64) -> Result<Option<Coords>> {
        if let Some(w) = self.way_now.get(&id) {
            return Ok(w.clone());
        }
        Ok(match self.locate(WAY, id)? {
            Some((root, row)) => {
                let b = &self.blocks[&root].batch;
                Some((b.way_lons(row).to_vec(), b.way_lats(row).to_vec()))
            }
            None => None,
        })
    }

    // ---- nodes -------------------------------------------------------------

    fn apply_node(&mut self, c: &Change) -> Result<()> {
        let old = match self.locate(NODE, c.id)? {
            Some((root, row)) => {
                let b = &self.blocks[&root].batch;
                let r = row as usize;
                Some((root, b.n_lon[r], b.n_lat[r], b.n_meta[r]))
            }
            None => None,
        };
        match old {
            Some((_, _, _, m)) if newer(m, c) => {
                self.stats.skipped[NODE] += 1;
                return Ok(());
            }
            None if c.delete => {
                self.stats.skipped[NODE] += 1;
                return Ok(());
            }
            _ => {}
        }
        self.stats.applied[NODE] += 1;
        if let Some((root, lon, lat, _)) = old {
            if let Some(b) = self.blocks.get_mut(&root) {
                b.remove(NODE, c.id);
            }
            if c.delete || (lon, lat) != (c.lon, c.lat) {
                self.node_was.insert(c.id, (lon, lat));
                self.geom_nodes.insert(c.id);
                self.stats.moved_nodes += 1;
            }
        } else {
            self.geom_nodes.insert(c.id);
        }
        if c.delete {
            self.node_now.insert(c.id, None);
            self.store.sb.counts[NODE] -= 1;
            return Ok(());
        }
        if old.is_none() {
            self.store.sb.counts[NODE] += 1;
        }
        self.scratch.clear();
        let meta = self.meta(c);
        self.scratch.push_node(c.id, c.lon, c.lat, meta);
        for (k, v) in &c.tags {
            let k = self.scratch.strings.intern(k.as_bytes());
            let v = self.scratch.strings.intern(v.as_bytes());
            self.scratch.push_node_tag(k, v);
        }
        let root = self.place(Tile::of_point(c.lon, c.lat, ZMAX), old.map(|o| o.0));
        self.insert_scratch(NODE, root, old.map(|o| o.0))?;
        self.node_now.insert(c.id, Some((c.lon, c.lat)));
        Ok(())
    }

    // ---- ways --------------------------------------------------------------

    /// Take a way's row out of its block: remember one old vertex for the
    /// relations that carry its geometry, and drop its dangling references.
    fn unlink_way(&mut self, id: i64, root: Tile, row: u32, geometry_changes: bool) -> Result<()> {
        let blk = self.blocks.get_mut(&root).context("block cache")?;
        let b = &blk.batch;
        if geometry_changes {
            if let Some(p) = first_valid(b.way_lons(row), b.way_lats(row)) {
                self.way_was.insert(id, p);
            }
            self.geom_ways.insert(id);
        }
        let span = b.w_ref[row as usize].range();
        for i in span {
            if b.wr_lon[i] == NO_COORD {
                self.store.dangling_remove(NODE, b.wr_id[i], WAY, id);
            }
        }
        blk.remove(WAY, id);
        Ok(())
    }

    fn apply_way(&mut self, c: &Change) -> Result<()> {
        let old = self.locate(WAY, c.id)?;
        match old {
            Some((root, row)) if newer(self.blocks[&root].batch.w_meta[row as usize], c) => {
                self.stats.skipped[WAY] += 1;
                return Ok(());
            }
            None if c.delete => {
                self.stats.skipped[WAY] += 1;
                return Ok(());
            }
            _ => {}
        }
        self.stats.applied[WAY] += 1;
        if c.delete {
            if let Some((root, row)) = old {
                self.unlink_way(c.id, root, row, true)?;
            }
            self.way_now.insert(c.id, None);
            self.store.sb.counts[WAY] -= 1;
            return Ok(());
        }
        // Coordinates: from this diff's nodes, else from the way as it was
        // (its coordinates are current for every node this diff did not
        // touch), else from the node.
        let known: HashMap<i64, (i32, i32)> = match old {
            Some((root, row)) => {
                let b = &self.blocks[&root].batch;
                b.w_ref[row as usize]
                    .range()
                    .filter(|&i| b.wr_lon[i] != NO_COORD)
                    .map(|i| (b.wr_id[i], (b.wr_lon[i], b.wr_lat[i])))
                    .collect()
            }
            None => HashMap::new(),
        };
        let (mut lons, mut lats) = (
            Vec::with_capacity(c.refs.len()),
            Vec::with_capacity(c.refs.len()),
        );
        for &r in &c.refs {
            let p = match self.node_now.get(&r) {
                Some(n) => *n,
                None => match known.get(&r) {
                    Some(p) => Some(*p),
                    None => self.node_pos(r)?,
                },
            };
            let (x, y) = p.unwrap_or((NO_COORD, NO_COORD));
            lons.push(x);
            lats.push(y);
        }
        match old {
            Some((root, row)) => {
                let b = &self.blocks[&root].batch;
                let same = b.way_lons(row) == lons.as_slice() && b.way_lats(row) == lats.as_slice();
                self.unlink_way(c.id, root, row, !same)?;
            }
            None => {
                self.store.sb.counts[WAY] += 1;
                self.geom_ways.insert(c.id);
            }
        }
        self.scratch.clear();
        let meta = self.meta(c);
        self.scratch.push_way(c.id, meta);
        for (k, v) in &c.tags {
            let k = self.scratch.strings.intern(k.as_bytes());
            let v = self.scratch.strings.intern(v.as_bytes());
            self.scratch.push_way_tag(k, v);
        }
        for i in 0..c.refs.len() {
            self.scratch.push_way_ref(c.refs[i], lons[i], lats[i]);
            if lons[i] == NO_COORD {
                self.store.dangling_insert(NODE, c.refs[i], WAY, c.id);
            }
        }
        let root = self.place(self.scratch.way_home(0), old.map(|o| o.0));
        self.insert_scratch(WAY, root, old.map(|o| o.0))?;
        self.way_now.insert(c.id, Some((lons, lats)));
        Ok(())
    }

    /// The blocks that can hold a feature containing any of the points.
    fn roots_around(&self, points: impl Iterator<Item = (i32, i32)>) -> Vec<Tile> {
        let mut homes: HashSet<Tile> = HashSet::new();
        let mut tiles: HashSet<Tile> = HashSet::new();
        for (lon, lat) in points {
            homes_containing(lon, lat, |t| {
                if homes.insert(t) {
                    tiles.insert(self.root_tile(t));
                }
            });
        }
        let mut out = Vec::new();
        for t in tiles {
            let n = out.len();
            out.extend(self.store.dir.parts(t).map(|p| p.0));
            // A block this commit opened is not in the directory yet.
            if out.len() == n && self.blocks.contains_key(&t) {
                out.push(t);
            }
        }
        out
    }

    /// Ways, outside this diff's own way changes, that use a node whose
    /// position changed.
    fn patch_ways(&mut self) -> Result<()> {
        let mut hits: HashSet<(Tile, i64)> = HashSet::new();
        // By position: ways that hold the old coordinates of a node.
        let roots = self.roots_around(self.node_was.values().copied());
        let mut cold: Vec<Tile> = Vec::new();
        for root in roots {
            match self.blocks.get(&root) {
                Some(b) => {
                    for &row in &b.rows[WAY] {
                        let id = b.batch.w_id[row as usize];
                        if !self.way_now.contains_key(&id)
                            && b.batch
                                .way_refs(row)
                                .iter()
                                .any(|r| self.node_was.contains_key(r))
                        {
                            hits.insert((root, id));
                        }
                    }
                }
                None => cold.push(root),
            }
        }
        self.stats.blocks_scanned += cold.len() as u64;
        let (store, was, now) = (&*self.store, &self.node_was, &self.way_now);
        let found: Vec<Result<(u64, Vec<(Tile, i64)>)>> = cold
            .par_iter()
            .map_init(
                || (Decoder::new(), Batch::new()),
                |(dec, b), &root| {
                    let Some(ext) = store.dir.get(root) else {
                        return Ok((0, Vec::new()));
                    };
                    let dec = dec.as_mut().map_err(|e| anyhow::anyhow!("{e}"))?;
                    b.clear();
                    dec.decode(&store.bytes(ext)?, M_W | M_REFS, b)?;
                    let mut v = Vec::new();
                    for row in 0..b.w_id.len() as u32 {
                        let id = b.w_id[row as usize];
                        if !now.contains_key(&id)
                            && b.way_refs(row).iter().any(|r| was.contains_key(r))
                        {
                            v.push((root, id));
                        }
                    }
                    Ok((ext.len as u64, v))
                },
            )
            .collect();
        for f in found {
            let (bytes, v) = f?;
            self.stats.bytes_scanned += bytes;
            hits.extend(v);
        }
        // By the table: ways that were waiting for a node.
        let waiting: Vec<i64> = self
            .geom_nodes
            .iter()
            .flat_map(|&n| self.store.referrers_of(NODE, n))
            .filter(|&(ty, id)| ty == WAY && !self.way_now.contains_key(&id))
            .map(|(_, id)| id)
            .collect();
        for id in waiting {
            if let Some((root, _)) = self.locate(WAY, id)? {
                hits.insert((root, id));
            }
        }

        for (root, id) in hits {
            let Some(row) = self.load(root)?.find(WAY, id) else {
                continue;
            };
            let blk = self.blocks.get_mut(&root).context("block cache")?;
            let span = blk.batch.w_ref[row as usize].range();
            if let Some(p) = first_valid(
                &blk.batch.wr_lon[span.clone()],
                &blk.batch.wr_lat[span.clone()],
            ) {
                self.way_was.insert(id, p);
            }
            for i in span.clone() {
                let n = blk.batch.wr_id[i];
                if let Some(now) = self.node_now.get(&n) {
                    match now {
                        Some((x, y)) => {
                            blk.batch.wr_lon[i] = *x;
                            blk.batch.wr_lat[i] = *y;
                            self.store.dangling_remove(NODE, n, WAY, id);
                        }
                        None => {
                            blk.batch.wr_lon[i] = NO_COORD;
                            blk.batch.wr_lat[i] = NO_COORD;
                            self.store.dangling_insert(NODE, n, WAY, id);
                        }
                    }
                }
            }
            blk.dirty = true;
            self.stats.ways_patched += 1;
            let coords = (
                blk.batch.wr_lon[span.clone()].to_vec(),
                blk.batch.wr_lat[span].to_vec(),
            );
            let home = blk.batch.way_home(row);
            if !self.stays(root, home) {
                let to = self.target(home);
                if to != root {
                    self.move_row(WAY, id, root, to)?;
                }
            }
            self.geom_ways.insert(id);
            self.way_now.insert(id, Some(coords));
        }
        Ok(())
    }

    fn move_row(&mut self, ty: usize, id: i64, from: Tile, to: Tile) -> Result<()> {
        self.load(to)?;
        let mut src = self.blocks.remove(&from).context("block cache")?;
        let res = (|| -> Result<()> {
            let row = src.remove(ty, id).context("row to move")?;
            let dst = self.blocks.get_mut(&to).context("block cache")?;
            let mut map = Intern::default();
            let new = match ty {
                NODE => dst.batch.copy_node(&src.batch, row, &mut map),
                WAY => dst.batch.copy_way(&src.batch, row, &mut map),
                _ => dst.batch.copy_rel(&src.batch, row, &mut map),
            };
            dst.insert(ty, new)
        })();
        self.blocks.insert(from, src);
        res?;
        self.store.idmap_set(ty, id, to)
    }

    // ---- relations ---------------------------------------------------------

    /// Take a relation's row out of its block and drop what the tables hold
    /// about its members.
    fn unlink_rel(&mut self, id: i64, root: Tile, row: u32) -> Result<()> {
        let blk = self.blocks.get_mut(&root).context("block cache")?;
        let b = &blk.batch;
        for m in b.r_mem[row as usize].range() {
            match b.m_type[m] {
                MEMBER_REL => self.store.relrel_remove(b.m_ref[m], id),
                ty => self.store.dangling_remove(ty as usize, b.m_ref[m], REL, id),
            }
        }
        blk.remove(REL, id);
        Ok(())
    }

    /// Finish the relation in the scratch batch (tables, rings) and store
    /// it.
    fn store_rel(&mut self, old_root: Option<Tile>) -> Result<()> {
        let id = self.scratch.r_id[0];
        for m in self.scratch.r_mem[0].range() {
            let (ty, mid) = (self.scratch.m_type[m], self.scratch.m_ref[m]);
            if ty == MEMBER_REL {
                self.store.relrel_insert(mid, id);
            } else if !self.scratch.member_has_geom(m) {
                self.store.dangling_insert(ty as usize, mid, REL, id);
            }
        }
        if rings::is_area_relation(&self.scratch, 0) {
            let words = rings::assemble(&self.scratch, 0);
            self.scratch.set_rings(&words);
        }
        let root = self.place(self.scratch.rel_home(0), old_root);
        self.insert_scratch(REL, root, old_root)
    }

    /// Coordinates of a relation member: from this diff, else from the
    /// relation as it was, else from the member itself.
    fn member_geom(
        &mut self,
        ty: u8,
        id: i64,
        known: &HashMap<(u8, i64), Coords>,
    ) -> Result<Coords> {
        let fresh = match ty {
            MEMBER_NODE => self
                .node_now
                .get(&id)
                .map(|n| n.map(|(x, y)| (vec![x], vec![y]))),
            MEMBER_WAY => self.way_now.get(&id).cloned(),
            _ => return Ok((Vec::new(), Vec::new())),
        };
        if let Some(g) = fresh {
            return Ok(g.unwrap_or_default());
        }
        if let Some(g) = known.get(&(ty, id)) {
            return Ok(g.clone());
        }
        Ok(match ty {
            MEMBER_NODE => self.node_pos(id)?.map(|(x, y)| (vec![x], vec![y])),
            _ => self.way_coords(id)?,
        }
        .unwrap_or_default())
    }

    fn apply_rel(&mut self, c: &Change) -> Result<()> {
        let old = self.locate(REL, c.id)?;
        match old {
            Some((root, row)) if newer(self.blocks[&root].batch.r_meta[row as usize], c) => {
                self.stats.skipped[REL] += 1;
                return Ok(());
            }
            None if c.delete => {
                self.stats.skipped[REL] += 1;
                return Ok(());
            }
            _ => {}
        }
        self.stats.applied[REL] += 1;
        self.own_rels.insert(c.id);
        if c.delete {
            if let Some((root, row)) = old {
                self.unlink_rel(c.id, root, row)?;
            }
            self.store.sb.counts[REL] -= 1;
            return Ok(());
        }
        // Member geometry the relation already holds. A member without a
        // located vertex is not taken from here: it may be in the file by
        // now.
        let mut known: HashMap<(u8, i64), Coords> = HashMap::new();
        if let Some((root, row)) = old {
            let b = &self.blocks[&root].batch;
            for m in b.r_mem[row as usize].range() {
                if b.m_type[m] != MEMBER_REL && b.member_has_geom(m) {
                    let g = b.m_geom[m].range();
                    known.insert(
                        (b.m_type[m], b.m_ref[m]),
                        (b.g_lon[g.clone()].to_vec(), b.g_lat[g].to_vec()),
                    );
                }
            }
        }
        let mut geoms: Vec<Coords> = Vec::with_capacity(c.members.len());
        for (ty, id, _) in &c.members {
            geoms.push(self.member_geom(*ty, *id, &known)?);
        }
        match old {
            Some((root, row)) => self.unlink_rel(c.id, root, row)?,
            None => self.store.sb.counts[REL] += 1,
        }
        self.scratch.clear();
        let meta = self.meta(c);
        self.scratch.push_rel(c.id, meta);
        for (k, v) in &c.tags {
            let k = self.scratch.strings.intern(k.as_bytes());
            let v = self.scratch.strings.intern(v.as_bytes());
            self.scratch.push_rel_tag(k, v);
        }
        for ((ty, id, role), g) in c.members.iter().zip(&geoms) {
            let role = self.scratch.strings.intern(role.as_bytes());
            self.scratch.push_member(*ty, *id, role);
            for i in 0..g.0.len() {
                self.scratch.push_member_coord(g.0[i], g.1[i]);
            }
        }
        self.store_rel(old.map(|o| o.0))
    }

    /// Rebuild a relation whose member geometry is out of date.
    fn patch_rel(&mut self, root: Tile, id: i64) -> Result<()> {
        let Some(row) = self.load(root)?.find(REL, id) else {
            return Ok(());
        };
        let mut scratch = std::mem::take(&mut self.scratch);
        scratch.clear();
        {
            let b = &self.blocks[&root].batch;
            let r = row as usize;
            let mut meta = b.r_meta[r];
            meta.user = scratch.strings.intern(b.strings.get(meta.user));
            scratch.push_rel(id, meta);
            for i in b.r_tag[r].range() {
                let k = scratch.strings.intern(b.strings.get(b.rt_key[i]));
                let v = scratch.strings.intern(b.strings.get(b.rt_val[i]));
                scratch.push_rel_tag(k, v);
            }
            for m in b.r_mem[r].range() {
                let role = scratch.strings.intern(b.strings.get(b.m_role[m]));
                scratch.push_member(b.m_type[m], b.m_ref[m], role);
                let fresh: Option<Option<Coords>> = match b.m_type[m] {
                    MEMBER_WAY => self.way_now.get(&b.m_ref[m]).cloned(),
                    MEMBER_NODE => self
                        .node_now
                        .get(&b.m_ref[m])
                        .map(|n| n.map(|(x, y)| (vec![x], vec![y]))),
                    _ => None,
                };
                match fresh {
                    Some(Some(g)) => {
                        for i in 0..g.0.len() {
                            scratch.push_member_coord(g.0[i], g.1[i]);
                        }
                    }
                    Some(None) => {}
                    None => {
                        for i in b.m_geom[m].range() {
                            scratch.push_member_coord(b.g_lon[i], b.g_lat[i]);
                        }
                    }
                }
            }
        }
        self.scratch = scratch;
        self.unlink_rel(id, root, row)?;
        self.stats.rels_patched += 1;
        self.store_rel(Some(root))
    }

    /// Relations, outside this diff's own relation changes, that carry the
    /// geometry of a node or way whose geometry changed.
    fn patch_rels(&mut self) -> Result<()> {
        let mut hits: HashSet<(Tile, i64)> = HashSet::new();
        let roots = self.roots_around(self.node_was.values().chain(self.way_was.values()).copied());
        let (nodes, ways, own) = (&self.geom_nodes, &self.geom_ways, &self.own_rels);
        let wanted = |b: &Batch, row: u32| {
            b.r_mem[row as usize].range().any(|m| match b.m_type[m] {
                MEMBER_WAY => ways.contains(&b.m_ref[m]),
                MEMBER_NODE => nodes.contains(&b.m_ref[m]),
                _ => false,
            })
        };
        let mut cold: Vec<Tile> = Vec::new();
        for root in roots {
            match self.blocks.get(&root) {
                Some(b) => {
                    for &row in &b.rows[REL] {
                        let id = b.batch.r_id[row as usize];
                        if !own.contains(&id) && wanted(&b.batch, row) {
                            hits.insert((root, id));
                        }
                    }
                }
                None => cold.push(root),
            }
        }
        self.stats.blocks_scanned += cold.len() as u64;
        let store = &*self.store;
        let found: Vec<Result<(u64, Vec<(Tile, i64)>)>> = cold
            .par_iter()
            .map_init(
                || (Decoder::new(), Batch::new()),
                |(dec, b), &root| {
                    let Some(ext) = store.dir.get(root) else {
                        return Ok((0, Vec::new()));
                    };
                    let dec = dec.as_mut().map_err(|e| anyhow::anyhow!("{e}"))?;
                    b.clear();
                    dec.decode(&store.bytes(ext)?, M_R, b)?;
                    let mut v = Vec::new();
                    for row in 0..b.r_id.len() as u32 {
                        let id = b.r_id[row as usize];
                        if !own.contains(&id) && wanted(b, row) {
                            v.push((root, id));
                        }
                    }
                    Ok((ext.len as u64, v))
                },
            )
            .collect();
        for f in found {
            let (bytes, v) = f?;
            self.stats.bytes_scanned += bytes;
            hits.extend(v);
        }
        // By the table: relations that were waiting for a member.
        let mut waiting: Vec<i64> = Vec::new();
        for (ty, set) in [(NODE, &self.geom_nodes), (WAY, &self.geom_ways)] {
            for &m in set {
                waiting.extend(
                    self.store
                        .referrers_of(ty, m)
                        .filter(|&(rt, id)| rt == REL && !self.own_rels.contains(&id))
                        .map(|(_, id)| id),
                );
            }
        }
        for id in waiting {
            if let Some((root, _)) = self.locate(REL, id)? {
                hits.insert((root, id));
            }
        }
        for (root, id) in hits {
            self.patch_rel(root, id)?;
        }
        Ok(())
    }

    // ---- writing -----------------------------------------------------------

    /// Re-encode the changed blocks, splitting the ones that grew too large,
    /// and write them to free space.
    fn flush(&mut self) -> Result<()> {
        let bound = self.store.sb.target_weight as u64;
        let dirty: Vec<(Tile, EditBlock)> = std::mem::take(&mut self.blocks)
            .into_iter()
            .filter(|(_, b)| b.dirty)
            .collect();
        // A piece: its tile, its number among the pieces for that tile, the
        // encoded block, and the elements in it if it is not the piece that
        // stays at the old address.
        type Out = Vec<(Tile, u32, Vec<u8>, Vec<(usize, i64)>)>;
        let dir = &self.store.dir;
        let outs: Vec<Result<(Tile, Out)>> = dirty
            .par_iter()
            .map_init(
                || Encoder::new(3),
                |enc, (addr, blk)| {
                    let enc = enc.as_mut().map_err(|e| anyhow::anyhow!("{e}"))?;
                    let b = &blk.batch;
                    let tile = addr.tile();
                    let mut items = items_of_rows(b, &blk.rows[0], &blk.rows[1], &blk.rows[2]);
                    let total: u64 = items.iter().map(|i| i.w as u64).sum();
                    let mut out: Out = Vec::new();
                    let mut emit = |t: Tile, piece: u32, its: &mut [Item]| -> Result<()> {
                        let mut bytes = Vec::new();
                        encode_items(b, its, enc, &mut bytes)?;
                        let ids = if t == tile && piece == 0 {
                            Vec::new()
                        } else {
                            its.iter().map(|it| item_id(b, it)).collect()
                        };
                        out.push((t, piece, bytes, ids));
                        Ok(())
                    };
                    if items.is_empty() {
                    } else if total <= 2 * bound {
                        emit(tile, 0, &mut items)?;
                    } else if dir.part_count(tile) <= 1 {
                        // The tile's only block: push down what is homed
                        // below the tile.
                        split_tree(tile, b, &mut items, bound, &mut emit)?;
                    } else {
                        // One of several blocks: all of it is homed here.
                        cut_pieces(tile, b, &mut items, bound, &mut emit)?;
                    }
                    Ok((*addr, out))
                },
            )
            .collect();
        for o in outs {
            let (addr, out) = o?;
            let tile = addr.tile();
            if out.len() > 1 {
                self.stats.splits += 1;
            }
            let mut kept = false;
            for (t, piece, bytes, ids) in out {
                let dest = if t != tile {
                    if piece > u16::MAX as u32 {
                        bail!("tile {t:?} needs more than {} blocks", u16::MAX);
                    }
                    t.with_part(piece as u16)
                } else if piece == 0 {
                    addr
                } else {
                    self.new_part(tile)?
                };
                let ext = self.store.write_new(&bytes, 0)?;
                self.stats.blocks_written += 1;
                self.stats.block_bytes_written += bytes.len() as u64;
                let prev = self.store.dir.set(dest, ext);
                if dest == addr {
                    kept = true;
                    if let Some(p) = prev {
                        self.store.release(p);
                    }
                } else if prev.is_some() {
                    bail!("split of {addr:?} produced existing block {dest:?}");
                }
                for (ty, id) in ids {
                    self.store.idmap_set(ty, id, dest)?;
                }
            }
            if !kept {
                if let Some(p) = self.store.dir.remove(addr) {
                    self.store.release(p);
                }
            }
        }
        self.pending.clear();
        Ok(())
    }

    /// An unused block address of `tile`: after its newest block, so that
    /// new features keep going to the newest.
    fn new_part(&self, tile: Tile) -> Result<Tile> {
        let dir = &self.store.dir;
        let last = dir.parts(tile).next_back().map_or(0, |p| p.0.part());
        if last < u16::MAX {
            return Ok(tile.with_part(last + 1));
        }
        (0..u16::MAX)
            .map(|p| tile.with_part(p))
            .find(|a| dir.get(*a).is_none())
            .with_context(|| format!("tile {tile:?} has no free block address"))
    }

    /// Apply one osmChange document and commit.
    pub fn apply(&mut self, changes: &[Change]) -> Result<()> {
        let t0 = Instant::now();
        for c in changes {
            self.stats.changes[c.kind as usize] += 1;
        }
        // Within a file the newest version of an element wins.
        let latest = osc::latest(changes);
        let written0 = self.store.written;

        for c in latest.iter().filter(|c| c.kind == 0) {
            self.apply_node(c)?;
        }
        let t1 = Instant::now();
        for c in latest.iter().filter(|c| c.kind == 1) {
            self.apply_way(c)?;
        }
        self.patch_ways()?;
        let t2 = Instant::now();
        for c in latest.iter().filter(|c| c.kind == 2) {
            self.apply_rel(c)?;
        }
        self.patch_rels()?;
        let t3 = Instant::now();
        self.flush()?;
        let t4 = Instant::now();
        if let Some(ts) = latest.iter().map(|c| c.ts as i64).max() {
            self.store.sb.repl_ts = self.store.sb.repl_ts.max(ts);
        }
        self.store.commit()?;
        self.store.idmap_trim_cache();
        let t5 = Instant::now();

        self.node_now.clear();
        self.node_was.clear();
        self.geom_nodes.clear();
        self.way_now.clear();
        self.way_was.clear();
        self.geom_ways.clear();
        self.own_rels.clear();
        let w = self.store.written;
        self.stats.idmap_bytes_written += w[1] - written0[1];
        self.stats.table_bytes_written += w[2] - written0[2];
        self.stats.t_nodes += (t1 - t0).as_secs_f64();
        self.stats.t_ways += (t2 - t1).as_secs_f64();
        self.stats.t_rels += (t3 - t2).as_secs_f64();
        self.stats.t_flush += (t4 - t3).as_secs_f64();
        self.stats.t_commit += (t5 - t4).as_secs_f64();
        Ok(())
    }
}
