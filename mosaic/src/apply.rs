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
//! Changed blocks are re-encoded and written to free space; the commit then
//! switches the superblock. A block that outgrows twice the size bound is
//! split by the same rule the bulk build uses.

use crate::batch::{first_valid, Batch, Intern, Meta, MEMBER_NODE, MEMBER_REL, MEMBER_WAY};
use crate::block::{Decoder, Encoder, M_ALL, M_R, M_REFS, M_W};
use crate::build::{encode_items, items_of_rows, split_tree};
use crate::osc::Change;
use crate::rings;
use crate::store::{Store, NODE, REL, WAY};
use crate::tile::{homes_containing, BBox, Tile, NO_COORD, ZMAX};
use anyhow::{bail, Context, Result};
use rayon::prelude::*;
use std::collections::{HashMap, HashSet};
use std::time::Instant;

#[derive(Clone, Default)]
pub struct ApplyOpts {
    /// Apply node changes only inside this box (plus nodes already in the
    /// file). For keeping a regional file current from planet diffs.
    pub region: Option<BBox>,
    /// The file is not a full planet: a way is kept only while all its nodes
    /// are in the file, a new relation only if one of its members is.
    pub extract: bool,
}

#[derive(Default, Clone, Debug)]
pub struct ApplyStats {
    pub changes: [u64; 3],
    pub applied: [u64; 3],
    pub skipped: [u64; 3],
    pub ways_dropped: u64,
    pub moved_nodes: u64,
    pub ways_patched: u64,
    pub rels_patched: u64,
    pub blocks_loaded: u64,
    pub blocks_scanned: u64,
    pub bytes_loaded: u64,
    pub blocks_written: u64,
    pub splits: u64,
    pub block_bytes_written: u64,
    pub idmap_bytes_written: u64,
    pub table_bytes_written: u64,
    pub full_scans: u64,
    pub t_parse: f64,
    pub t_nodes: f64,
    pub t_ways: f64,
    pub t_rels: f64,
    pub t_flush: f64,
    pub t_commit: f64,
}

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

pub struct Applier<'a> {
    store: &'a mut Store,
    opts: ApplyOpts,
    blocks: HashMap<Tile, EditBlock>,
    dec: Decoder,
    scratch: Batch,
    /// Nodes this diff touched: new position, or `None` if deleted.
    node_now: HashMap<i64, Option<(i32, i32)>>,
    /// Old position of nodes that moved or were deleted.
    node_was: HashMap<i64, (i32, i32)>,
    /// Ways this diff touched: new coordinates, or `None` if deleted.
    way_now: HashMap<i64, Option<Coords>>,
    /// One old vertex of every way whose geometry changed or that is gone.
    way_was: HashMap<i64, (i32, i32)>,
    appeared: [Vec<i64>; 2],
    pub stats: ApplyStats,
    pub log: Vec<Change>,
    keep_log: bool,
}

impl<'a> Applier<'a> {
    pub fn new(store: &'a mut Store, opts: ApplyOpts, keep_log: bool) -> Result<Self> {
        Ok(Applier {
            store,
            opts,
            blocks: HashMap::new(),
            dec: Decoder::new()?,
            scratch: Batch::new(),
            node_now: HashMap::new(),
            node_was: HashMap::new(),
            way_now: HashMap::new(),
            way_was: HashMap::new(),
            appeared: [Vec::new(), Vec::new()],
            stats: ApplyStats::default(),
            log: Vec::new(),
            keep_log,
        })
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

    fn note(&mut self, c: &Change) {
        self.stats.applied[c.kind as usize] += 1;
        if self.keep_log {
            self.log.push(c.clone());
        }
    }

    fn resolve_node(&mut self, id: i64) -> Result<Option<(i32, i32)>> {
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

    fn resolve_way(&mut self, id: i64) -> Result<Option<Coords>> {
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

    fn apply_node(&mut self, c: &Change) -> Result<()> {
        let old = match self.locate(NODE, c.id)? {
            Some((root, row)) => {
                let b = &self.blocks[&root].batch;
                Some((root, b.n_lon[row as usize], b.n_lat[row as usize]))
            }
            None => None,
        };
        if old.is_none() {
            let outside = self
                .opts
                .region
                .is_some_and(|r| !r.contains(c.lon, c.lat));
            if c.delete || outside {
                self.stats.skipped[0] += 1;
                return Ok(());
            }
        }
        self.note(c);
        if let Some((root, lon, lat)) = old {
            if let Some(b) = self.blocks.get_mut(&root) {
                b.remove(NODE, c.id);
            }
            if c.delete || (lon, lat) != (c.lon, c.lat) {
                self.node_was.insert(c.id, (lon, lat));
                self.stats.moved_nodes += 1;
            }
        }
        if c.delete {
            self.node_now.insert(c.id, None);
            self.store.sb.counts[NODE] -= 1;
            return Ok(());
        }
        if old.is_none() {
            self.store.sb.counts[NODE] += 1;
            if c.version > 1 {
                self.appeared[0].push(c.id);
            }
        }
        self.scratch.clear();
        let meta = self.meta(c);
        self.scratch.push_node(c.id, c.lon, c.lat, meta);
        for (k, v) in &c.tags {
            let k = self.scratch.strings.intern(k.as_bytes());
            let v = self.scratch.strings.intern(v.as_bytes());
            self.scratch.push_node_tag(k, v);
        }
        let root = self.store.dir.root_of(Tile::of_point(c.lon, c.lat, ZMAX));
        self.insert_scratch(NODE, root, old.map(|o| o.0))?;
        self.node_now.insert(c.id, Some((c.lon, c.lat)));
        Ok(())
    }

    /// Remove a way and remember where it was, for the relations that
    /// carry its geometry.
    fn drop_way(&mut self, id: i64, root: Tile, row: u32) {
        if let Some(b) = self.blocks.get_mut(&root) {
            if let Some(p) = first_valid(b.batch.way_lons(row), b.batch.way_lats(row)) {
                self.way_was.insert(id, p);
            }
            b.remove(WAY, id);
        }
        self.way_now.insert(id, None);
        self.store.sb.counts[WAY] -= 1;
    }

    fn apply_way(&mut self, c: &Change) -> Result<()> {
        let old = self.locate(WAY, c.id)?;
        if c.delete {
            match old {
                Some((root, row)) => {
                    self.note(c);
                    self.drop_way(c.id, root, row);
                }
                None => self.stats.skipped[1] += 1,
            }
            return Ok(());
        }
        let (mut lons, mut lats) = (Vec::with_capacity(c.refs.len()), Vec::with_capacity(c.refs.len()));
        let mut complete = true;
        for &r in &c.refs {
            match self.resolve_node(r)? {
                Some((x, y)) => {
                    lons.push(x);
                    lats.push(y);
                }
                None => {
                    complete = false;
                    lons.push(NO_COORD);
                    lats.push(NO_COORD);
                }
            }
        }
        if !complete && self.opts.extract {
            // A way that leaves the part of the world this file holds.
            match old {
                Some((root, row)) => {
                    let mut gone = c.clone();
                    gone.delete = true;
                    gone.refs.clear();
                    gone.tags.clear();
                    self.note(&gone);
                    // (The log entry carries the version that would have
                    // been written, so it sorts after everything before it.)
                    self.stats.ways_dropped += 1;
                    self.drop_way(c.id, root, row);
                }
                None => self.stats.skipped[1] += 1,
            }
            return Ok(());
        }
        self.note(c);
        if let Some((root, row)) = old {
            let b = self.blocks.get_mut(&root).context("block cache")?;
            let same = b.batch.way_lons(row) == lons.as_slice() && b.batch.way_lats(row) == lats.as_slice();
            if !same {
                if let Some(p) = first_valid(b.batch.way_lons(row), b.batch.way_lats(row)) {
                    self.way_was.insert(c.id, p);
                }
            }
            b.remove(WAY, c.id);
        } else {
            self.store.sb.counts[WAY] += 1;
            if c.version > 1 {
                self.appeared[1].push(c.id);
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
        }
        let root = self.store.dir.root_of(self.scratch.way_home(0));
        self.insert_scratch(WAY, root, old.map(|o| o.0))?;
        self.way_now.insert(c.id, Some((lons, lats)));
        Ok(())
    }

    /// Block roots that can hold a feature containing any of the points.
    fn roots_around(&self, points: impl Iterator<Item = (i32, i32)>) -> Vec<Tile> {
        let mut homes: HashSet<Tile> = HashSet::new();
        let mut roots: HashSet<Tile> = HashSet::new();
        for (lon, lat) in points {
            homes_containing(lon, lat, |t| {
                if homes.insert(t) {
                    roots.insert(self.store.dir.root_of(t));
                }
            });
        }
        roots.into_iter().collect()
    }

    /// Ways, outside this diff's own way changes, that use a moved node.
    fn patch_ways(&mut self) -> Result<()> {
        if self.node_was.is_empty() {
            return Ok(());
        }
        let roots = self.roots_around(self.node_was.values().copied());
        let mut hits: Vec<(Tile, i64)> = Vec::new();
        let mut cold: Vec<Tile> = Vec::new();
        for root in roots {
            match self.blocks.get(&root) {
                Some(b) => {
                    for &row in &b.rows[WAY] {
                        let id = b.batch.w_id[row as usize];
                        if !self.way_now.contains_key(&id)
                            && b.batch.way_refs(row).iter().any(|r| self.node_was.contains_key(r))
                        {
                            hits.push((root, id));
                        }
                    }
                }
                None => cold.push(root),
            }
        }
        self.stats.blocks_scanned += cold.len() as u64;
        let (store, was, now) = (&*self.store, &self.node_was, &self.way_now);
        let found: Vec<Result<Vec<(Tile, i64)>>> = cold
            .par_iter()
            .map_init(
                || (Decoder::new(), Batch::new()),
                |(dec, b), &root| {
                    let Some(ext) = store.dir.get(root) else {
                        return Ok(Vec::new());
                    };
                    let dec = dec.as_mut().map_err(|e| anyhow::anyhow!("{e}"))?;
                    b.clear();
                    dec.decode(&store.bytes(ext)?, M_W | M_REFS, b)?;
                    let mut v = Vec::new();
                    for row in 0..b.w_id.len() as u32 {
                        let id = b.w_id[row as usize];
                        if !now.contains_key(&id) && b.way_refs(row).iter().any(|r| was.contains_key(r)) {
                            v.push((root, id));
                        }
                    }
                    Ok(v)
                },
            )
            .collect();
        for f in found {
            hits.extend(f?);
        }
        for (root, id) in hits {
            let Some(row) = self.load(root)?.find(WAY, id) else {
                continue;
            };
            let blk = self.blocks.get_mut(&root).context("block cache")?;
            let span = blk.batch.w_ref[row as usize].range();
            if let Some(p) = first_valid(&blk.batch.wr_lon[span.clone()], &blk.batch.wr_lat[span.clone()]) {
                self.way_was.insert(id, p);
            }
            let mut missing = false;
            for i in span.clone() {
                if let Some(n) = self.node_now.get(&blk.batch.wr_id[i]) {
                    let (x, y) = n.unwrap_or((NO_COORD, NO_COORD));
                    missing |= n.is_none();
                    blk.batch.wr_lon[i] = x;
                    blk.batch.wr_lat[i] = y;
                }
            }
            blk.dirty = true;
            self.stats.ways_patched += 1;
            if missing && self.opts.extract {
                let mut gone = Change {
                    kind: 1,
                    id,
                    delete: true,
                    ..Default::default()
                };
                let m = blk.batch.w_meta[row as usize];
                // One second later than the version it removes, so that a
                // tool that orders changes by version and time applies it
                // last.
                gone.version = m.version;
                gone.ts = m.ts + 1;
                gone.cs = m.cs;
                gone.uid = m.uid;
                gone.user = String::from_utf8_lossy(blk.batch.strings.get(m.user)).into_owned();
                self.note(&gone);
                self.stats.ways_dropped += 1;
                self.drop_way(id, root, row);
                continue;
            }
            let coords = (
                blk.batch.wr_lon[span.clone()].to_vec(),
                blk.batch.wr_lat[span].to_vec(),
            );
            let new_root = self.store.dir.root_of(blk.batch.way_home(row));
            if new_root != root {
                self.move_row(WAY, id, root, new_root)?;
            }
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

    fn relrel_of(&mut self, root: Tile, row: u32, id: i64, insert: bool) {
        let b = &self.blocks[&root].batch;
        let children: Vec<i64> = b.r_mem[row as usize]
            .range()
            .filter(|&m| b.m_type[m] == MEMBER_REL)
            .map(|m| b.m_ref[m])
            .collect();
        for c in children {
            if insert {
                self.store.relrel_insert(c, id);
            } else {
                self.store.relrel_remove(c, id);
            }
        }
    }

    fn apply_rel(&mut self, c: &Change) -> Result<()> {
        let old = self.locate(REL, c.id)?;
        if c.delete {
            match old {
                Some((root, row)) => {
                    self.note(c);
                    self.relrel_of(root, row, c.id, false);
                    if let Some(b) = self.blocks.get_mut(&root) {
                        b.remove(REL, c.id);
                    }
                    self.store.sb.counts[REL] -= 1;
                }
                None => self.stats.skipped[2] += 1,
            }
            return Ok(());
        }
        // Member geometry, resolved before anything is written.
        let mut geoms: Vec<Coords> = Vec::with_capacity(c.members.len());
        let mut any = false;
        for (ty, id, _) in &c.members {
            let g = match *ty {
                MEMBER_NODE => match self.resolve_node(*id)? {
                    Some((x, y)) => {
                        any = true;
                        (vec![x], vec![y])
                    }
                    None => (Vec::new(), Vec::new()),
                },
                MEMBER_WAY => match self.resolve_way(*id)? {
                    Some(g) => {
                        any = true;
                        g
                    }
                    None => (Vec::new(), Vec::new()),
                },
                _ => {
                    if !any && old.is_none() && self.opts.extract {
                        any |= self.locate(REL, *id)?.is_some();
                    }
                    (Vec::new(), Vec::new())
                }
            };
            geoms.push(g);
        }
        if old.is_none() && self.opts.extract && !any {
            self.stats.skipped[2] += 1;
            return Ok(());
        }
        self.note(c);
        if let Some((root, row)) = old {
            self.relrel_of(root, row, c.id, false);
            if let Some(b) = self.blocks.get_mut(&root) {
                b.remove(REL, c.id);
            }
        } else {
            self.store.sb.counts[REL] += 1;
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
            if *ty == MEMBER_REL {
                self.store.relrel_insert(*id, c.id);
            }
        }
        if rings::is_area_relation(&self.scratch, 0) {
            let words = rings::assemble(&self.scratch, 0);
            self.scratch.set_rings(&words);
        }
        let root = self.store.dir.root_of(self.scratch.rel_home(0));
        self.insert_scratch(REL, root, old.map(|o| o.0))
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
        if rings::is_area_relation(&scratch, 0) {
            let words = rings::assemble(&scratch, 0);
            scratch.set_rings(&words);
        }
        let new_root = self.store.dir.root_of(scratch.rel_home(0));
        self.scratch = scratch;
        if let Some(b) = self.blocks.get_mut(&root) {
            b.remove(REL, id);
        }
        self.stats.rels_patched += 1;
        self.insert_scratch(REL, new_root, Some(root))
    }

    /// Relations, outside this diff's own relation changes, that carry the
    /// geometry of a changed way or a moved node.
    fn patch_rels(&mut self, own: &HashSet<i64>) -> Result<()> {
        let scan_all = self.opts.extract && (!self.appeared[0].is_empty() || !self.appeared[1].is_empty());
        if self.node_was.is_empty() && self.way_was.is_empty() && !scan_all {
            return Ok(());
        }
        let roots: Vec<Tile> = if scan_all {
            // An element that entered the file may be a member of a relation
            // that was here before it; no position leads to those.
            self.stats.full_scans += 1;
            self.store.dir.iter().map(|d| d.0).collect()
        } else {
            self.roots_around(self.node_was.values().chain(self.way_was.values()).copied())
        };
        // Members whose geometry differs from what relations hold: moved or
        // deleted nodes, changed or deleted ways, and anything that entered
        // the file. A way that was re-uploaded with the same coordinates is
        // not among them.
        let new_nodes: HashSet<i64> = self.appeared[0].iter().copied().collect();
        let new_ways: HashSet<i64> = self.appeared[1].iter().copied().collect();
        let (nodes, ways) = (&self.node_was, &self.way_was);
        let wanted = |b: &Batch, row: u32| {
            b.r_mem[row as usize].range().any(|m| match b.m_type[m] {
                MEMBER_WAY => ways.contains_key(&b.m_ref[m]) || new_ways.contains(&b.m_ref[m]),
                MEMBER_NODE => nodes.contains_key(&b.m_ref[m]) || new_nodes.contains(&b.m_ref[m]),
                _ => false,
            })
        };
        let mut hits: Vec<(Tile, i64)> = Vec::new();
        let mut cold: Vec<Tile> = Vec::new();
        for root in roots {
            match self.blocks.get(&root) {
                Some(b) => {
                    for &row in &b.rows[REL] {
                        let id = b.batch.r_id[row as usize];
                        if !own.contains(&id) && wanted(&b.batch, row) {
                            hits.push((root, id));
                        }
                    }
                }
                None => cold.push(root),
            }
        }
        self.stats.blocks_scanned += cold.len() as u64;
        let store = &*self.store;
        let found: Vec<Result<Vec<(Tile, i64)>>> = cold
            .par_iter()
            .map_init(
                || (Decoder::new(), Batch::new()),
                |(dec, b), &root| {
                    let Some(ext) = store.dir.get(root) else {
                        return Ok(Vec::new());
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
                    Ok(v)
                },
            )
            .collect();
        for f in found {
            hits.extend(f?);
        }
        for (root, id) in hits {
            self.patch_rel(root, id)?;
        }
        Ok(())
    }

    /// Re-encode the changed blocks, splitting the ones that grew too large,
    /// and write them to free space.
    fn flush(&mut self) -> Result<()> {
        let bound = self.store.sb.target_weight as u64;
        let dirty: Vec<(Tile, EditBlock)> = std::mem::take(&mut self.blocks)
            .into_iter()
            .filter(|(_, b)| b.dirty)
            .collect();
        type Out = Vec<(Tile, Vec<u8>, Vec<(usize, i64)>)>;
        let outs: Vec<Result<(Tile, Out)>> = dirty
            .par_iter()
            .map_init(
                || Encoder::new(3),
                |enc, (root, blk)| {
                    let enc = enc.as_mut().map_err(|e| anyhow::anyhow!("{e}"))?;
                    let b = &blk.batch;
                    let mut items = items_of_rows(b, &blk.rows[0], &blk.rows[1], &blk.rows[2]);
                    let total: u64 = items.iter().map(|i| i.w as u64).sum();
                    let mut out: Out = Vec::new();
                    let mut emit = |t: Tile, its: &mut [crate::build::Item]| -> Result<()> {
                        let mut bytes = Vec::new();
                        encode_items(b, its, enc, &mut bytes)?;
                        let ids = if t == *root {
                            Vec::new()
                        } else {
                            its.iter()
                                .map(|it| match it.kind {
                                    0 => (NODE, b.n_id[it.row as usize]),
                                    1 => (WAY, b.w_id[it.row as usize]),
                                    _ => (REL, b.r_id[it.row as usize]),
                                })
                                .collect()
                        };
                        out.push((t, bytes, ids));
                        Ok(())
                    };
                    if items.is_empty() {
                    } else if total > 2 * bound && root.is_spatial() && root.z() < ZMAX {
                        split_tree(*root, &mut items, bound, &mut emit)?;
                    } else {
                        emit(*root, &mut items)?;
                    }
                    Ok((*root, out))
                },
            )
            .collect();
        for o in outs {
            let (root, out) = o?;
            if out.len() > 1 {
                self.stats.splits += 1;
            }
            let mut kept = false;
            for (t, bytes, ids) in out {
                let ext = self.store.write_new(&bytes, 0)?;
                self.stats.blocks_written += 1;
                self.stats.block_bytes_written += bytes.len() as u64;
                let prev = self.store.dir.set(t, ext);
                if t == root {
                    kept = true;
                    if let Some(p) = prev {
                        self.store.release(p);
                    }
                } else if prev.is_some() {
                    bail!("split of {root:?} produced existing root {t:?}");
                }
                for (ty, id) in ids {
                    self.store.idmap_set(ty, id, t)?;
                }
            }
            if !kept {
                if let Some(p) = self.store.dir.remove(root) {
                    self.store.release(p);
                }
            }
        }
        Ok(())
    }

    /// Apply one osmChange document and commit.
    pub fn apply(&mut self, changes: &[Change]) -> Result<()> {
        let t0 = Instant::now();
        // Within a file the last version of an element wins.
        let mut last: HashMap<(u8, i64), usize> = HashMap::with_capacity(changes.len());
        for (i, c) in changes.iter().enumerate() {
            self.stats.changes[c.kind as usize] += 1;
            last.insert((c.kind, c.id), i);
        }
        let mut order: Vec<usize> = last.into_values().collect();
        order.sort_unstable();
        let written0 = self.store.written;

        for &i in &order {
            if changes[i].kind == 0 {
                self.apply_node(&changes[i])?;
            }
        }
        let t1 = Instant::now();
        for &i in &order {
            if changes[i].kind == 1 {
                self.apply_way(&changes[i])?;
            }
        }
        self.patch_ways()?;
        let t2 = Instant::now();
        let mut own: HashSet<i64> = HashSet::new();
        for &i in &order {
            if changes[i].kind == 2 {
                own.insert(changes[i].id);
                self.apply_rel(&changes[i])?;
            }
        }
        self.patch_rels(&own)?;
        let t3 = Instant::now();
        self.flush()?;
        let t4 = Instant::now();
        self.store.commit()?;
        self.store.idmap_trim_cache();
        let t5 = Instant::now();

        self.node_now.clear();
        self.node_was.clear();
        self.way_now.clear();
        self.way_was.clear();
        self.appeared[0].clear();
        self.appeared[1].clear();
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
