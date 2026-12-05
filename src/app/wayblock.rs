//! Minimal decoding of way blocks: what can be known of the ways of a block
//! without parsing it.
//!
//! - Relation member-way collection ([`RawBlob::member_ways`]): the IDs of
//!   the ways and, for the wanted ones only, their node refs.
//! - The needed-nodes scan ([`RawBlob::scan_ways`]): that, and the node refs
//!   of the ways a way-processing table can select, judged by the string
//!   table indexes of each way's keys, values and user name
//!   ([`Candidates`]).
//! - Extraction ([`reduce_block`]): the block without the ways no table can
//!   select by that same test, for `osmpbf` to parse.
//! - Extraction of a block that holds only ways ([`index_way_block`], in
//!   `waydecode.rs`): where the ways that pass that test are in the block,
//!   so that they are read from its bytes and nothing is parsed.
//!
//! A child of [`super`] (the node block decoder) and built the same way: the
//! blob is inflated into the per-thread buffer and the `PrimitiveBlock` wire
//! format is walked by hand. `osmpbf` would parse the string table and, for
//! every way, its tags, metadata and refs into fresh vectors; here a way is
//! five or six field hops, and refs are decoded only for a member way.
//!
//! The same strictness applies. Anything unexpected makes
//! [`RawBlob::member_ways`] return `None`, and [`member_ways_of_blob`] then
//! decodes the block with `osmpbf`, so unusual inputs behave and fail as they
//! always did. As with nodes, what cannot be noticed is damage inside a field
//! that is skipped (string table, tags, metadata, the refs of a way that is
//! not wanted, other element types).

use anyhow::Result;
use osmpbf::BlobDecode;
use rayon::prelude::*;
use std::collections::HashSet;

use super::{par_node_blobs, NodeBlob, RawBlob, StringTable, Wire};
use crate::app::sections::SectionIndex;
use crate::pipeline::{BlockPrefilter, BlockStrings, PrefilterScope, WayStore};

/// A wanted way: its ID and node refs, as `osmpbf`'s `Way::refs()` yields them.
pub(crate) type MemberWay = (i64, Vec<i64>);

impl RawBlob {
    /// Append to `found` every way of this data block whose ID is in
    /// `wanted`, in block order, with exactly the refs `osmpbf` yields.
    ///
    /// Returns `None` when the block has to go through `osmpbf` instead;
    /// `found` is then left as it was.
    pub(crate) fn member_ways(
        &self,
        wanted: &HashSet<i64>,
        found: &mut Vec<MemberWay>,
    ) -> Option<()> {
        let before = found.len();
        let walked =
            self.with_block(|block| walk_block_ways(block, &mut |bytes| way(bytes, wanted, found)));
        if walked.is_none() {
            found.truncate(before);
        }
        walked
    }
}

/// Walk a serialized `PrimitiveBlock`, handing the bytes of each `Way`
/// message to `on_way` in block order.
fn walk_block_ways<'a>(
    block: &'a [u8],
    on_way: &mut impl FnMut(&'a [u8]) -> Option<()>,
) -> Option<()> {
    let mut has_stringtable = false;
    let mut cursor = Wire::new(block);
    while !cursor.is_empty() {
        match cursor.varint()? {
            0x0A => {
                cursor.bytes()?;
                has_stringtable = true;
            }
            0x12 => walk_group_ways(cursor.bytes()?, on_way)?,
            // The int32 scalars: osmpbf rejects values outside that range.
            0x88 | 0x90 => {
                i32::try_from(cursor.varint()? as i64).ok()?;
            }
            tag => cursor.skip(tag, &[1, 2, 17, 18])?,
        }
    }
    // A required field: osmpbf reports the block as invalid without it.
    has_stringtable.then_some(())
}

fn walk_group_ways<'a>(
    group: &'a [u8],
    on_way: &mut impl FnMut(&'a [u8]) -> Option<()>,
) -> Option<()> {
    let mut cursor = Wire::new(group);
    while !cursor.is_empty() {
        match cursor.varint()? {
            0x1A => on_way(cursor.bytes()?)?,
            // Nodes, dense nodes, relations, changesets.
            0x0A | 0x12 | 0x22 | 0x2A => {
                cursor.bytes()?;
            }
            tag => cursor.skip(tag, &[1, 2, 3, 4, 5])?,
        }
    }
    Some(())
}

fn way(way: &[u8], wanted: &HashSet<i64>, found: &mut Vec<MemberWay>) -> Option<()> {
    let mut id = None;
    let mut refs: Option<&[u8]> = None;
    let mut cursor = Wire::new(way);
    while !cursor.is_empty() {
        match cursor.varint()? {
            0x08 => {
                if id.is_some() {
                    // protobuf keeps the last one; odd enough for osmpbf.
                    return None;
                }
                id = Some(cursor.varint()? as i64);
            }
            0x42 => {
                if refs.is_some() {
                    // A repeated packed field: protobuf concatenates the parts.
                    return None;
                }
                refs = Some(cursor.bytes()?);
            }
            // Tags, metadata, node locations, and anything unpacked or unknown.
            tag => cursor.skip(tag, &[1, 8])?,
        }
    }
    // A required field.
    let id = id?;
    let packed = refs.unwrap_or(&[]);
    if packed.last().is_some_and(|last| *last >= 0x80) {
        // The refs end inside a varint: osmpbf rejects the block, whether or
        // not this way is wanted.
        return None;
    }
    if !wanted.contains(&id) {
        return Some(());
    }

    found.push((id, decode_refs(packed)?));
    Some(())
}

/// The node refs of a way from their packed, delta-coded field.
fn decode_refs(packed: &[u8]) -> Option<Vec<i64>> {
    // One byte per ref at least; most deltas of real ways take two or more.
    let mut nodes = Vec::with_capacity(packed.len() / 2 + 1);
    let mut node = 0i64;
    let mut cursor = Wire::new(packed);
    while !cursor.is_empty() {
        // Like osmpbf's release build, a delta that overflows wraps.
        node = node.wrapping_add(cursor.sint64()?);
        nodes.push(node);
    }
    Some(nodes)
}

/// What the needed-nodes scan takes from one way block
/// ([`RawBlob::scan_ways`]).
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct WayScan {
    /// Ways in the block. Not counted for a block left unwalked (see
    /// [`WayScanRequest::count_ways`]).
    pub ways: u64,
    /// Ways whose own strings satisfy the way filters' requirement: a
    /// superset of the ways some way-processing table selects.
    pub candidates: u64,
    /// Node refs of the candidates, duplicates included.
    pub candidate_refs: u64,
    /// Node refs of the candidates and of the wanted member ways, in block
    /// order, duplicates included.
    pub node_ids: Vec<u64>,
    /// The wanted member ways, as [`RawBlob::member_ways`] finds them.
    pub members: Vec<MemberWay>,
}

/// What [`RawBlob::scan_ways`] looks for.
#[derive(Clone, Copy)]
pub(crate) struct WayScanRequest<'a> {
    /// The filters whose way-scan requirement picks candidates by their
    /// strings; `None` when no table takes ways by their own tags.
    pub tags: Option<&'a BlockPrefilter>,
    /// Whether a way's user name counts among its strings: needed when a
    /// way filter tests metadata, since `meta:user=name` requires the name.
    pub user_names: bool,
    /// Member ways of selected relations, wanted whatever their tags.
    pub members: &'a HashSet<i64>,
    /// Walk the ways of a block even when nothing in it can be wanted, so
    /// that [`WayScan::ways`] is always the number of ways in the block.
    pub count_ways: bool,
}

impl RawBlob {
    /// The needed-nodes scan of one way block without parsing it: which
    /// ways can be selected by a way-processing table, judged by the string
    /// table indexes of their keys, values and user name alone
    /// ([`BlockStrings`]), which ways are wanted member ways, and the node
    /// refs of both. Refs are decoded for those ways only.
    ///
    /// The candidates are a superset of the ways a table's filter selects:
    /// extraction evaluates the filter itself, so the extra ways only cost
    /// the coordinates kept for them.
    ///
    /// Returns `None` when the block has to go through `osmpbf` instead.
    pub(crate) fn scan_ways(&self, request: WayScanRequest<'_>) -> Option<WayScan> {
        self.with_block(|block| scan_block_ways(block, request))
    }
}

fn scan_block_ways(block: &[u8], request: WayScanRequest<'_>) -> Option<WayScan> {
    let mut scan = WayScan::default();
    let mut candidates = match request.tags {
        Some(prefilter) => Candidates::of_block(block, prefilter, request.user_names)?,
        None => Candidates::none(),
    };
    if candidates.none_can_match() && request.members.is_empty() && !request.count_ways {
        return Some(scan);
    }
    walk_block_ways(block, &mut |bytes| {
        let way = WayFields::read(bytes)?;
        scan.ways += 1;
        let candidate = candidates.test(&way)?;
        let is_member = !request.members.is_empty() && request.members.contains(&way.id);
        if !candidate && !is_member {
            return Some(());
        }
        let nodes = decode_refs(way.refs)?;
        if candidate {
            scan.candidates += 1;
            scan.candidate_refs += nodes.len() as u64;
        }
        scan.node_ids.extend(nodes.iter().map(|node| *node as u64));
        if is_member {
            scan.members.push((way.id, nodes));
        }
        Some(())
    })?;
    Some(scan)
}

/// Picks, in one block, the ways whose own strings satisfy what the way
/// filters require: a superset of the ways a way-processing table selects.
struct Candidates<'p> {
    /// `None` when no way of the block can be a candidate.
    strings: Option<BlockStrings<'p>>,
    user_names: bool,
    /// Scratch: per required string, whether the way at hand refers to it.
    present: Vec<bool>,
    touched: Vec<usize>,
}

impl<'p> Candidates<'p> {
    /// `None` when the strings of a way decide nothing (the filters require
    /// none) or the block's string table is not plainly encoded.
    fn of_block(block: &[u8], prefilter: &'p BlockPrefilter, user_names: bool) -> Option<Self> {
        if !prefilter.can_rule_out(PrefilterScope::WayScan) {
            return None;
        }
        let strings =
            prefilter.block_strings(StringTable::of_block(block)?, PrefilterScope::WayScan);
        Some(Self {
            present: vec![false; strings.required()],
            touched: Vec::new(),
            user_names,
            // The block-level decision: no way of this block can match.
            strings: strings.block_may_match().then_some(strings),
        })
    }

    /// No way is a candidate.
    fn none() -> Self {
        Self {
            strings: None,
            user_names: false,
            present: Vec::new(),
            touched: Vec::new(),
        }
    }

    fn none_can_match(&self) -> bool {
        self.strings.is_none()
    }

    /// Whether `way` is a candidate; `None` when its tags or metadata are
    /// not encoded as expected.
    fn test(&mut self, way: &WayFields<'_>) -> Option<bool> {
        let Some(strings) = &self.strings else {
            return Some(false);
        };
        let (present, touched) = (&mut self.present, &mut self.touched);
        let key_count = mark_strings(way.keys, strings, present, touched)?;
        let value_count = mark_strings(way.vals, strings, present, touched)?;
        if key_count != value_count {
            return None;
        }
        if self.user_names {
            let sid = match way.info {
                Some(info) => usize::try_from(user_sid(info)?).ok()?,
                None => 0,
            };
            // Index 0 of an empty table is the default, not an error.
            if sid != 0 || !strings.is_empty() {
                if let Some(position) = strings.position(sid)? {
                    present[position] = true;
                    touched.push(position);
                }
            }
        }
        // With no required string at all the requirement cannot hold.
        if touched.is_empty() {
            return Some(false);
        }
        let candidate = strings.element_may_match(present);
        for position in touched.drain(..) {
            present[position] = false;
        }
        Some(candidate)
    }
}

/// Mark the required strings among a packed list of string table indexes.
/// Returns the number of indexes; `None` for one outside the table.
#[inline]
fn mark_strings(
    packed: &[u8],
    strings: &BlockStrings<'_>,
    present: &mut [bool],
    touched: &mut Vec<usize>,
) -> Option<usize> {
    let mut count = 0;
    let mut cursor = Wire::new(packed);
    while !cursor.is_empty() {
        let index = usize::try_from(cursor.varint()?).ok()?;
        if let Some(position) = strings.position(index)? {
            present[position] = true;
            touched.push(position);
        }
        count += 1;
    }
    Some(count)
}

/// The `user_sid` of an `Info` message; 0, the default, when it has none.
fn user_sid(info: &[u8]) -> Option<u64> {
    let mut sid = None;
    let mut cursor = Wire::new(info);
    while !cursor.is_empty() {
        match cursor.varint()? {
            0x28 => {
                if sid.is_some() {
                    return None;
                }
                sid = Some(cursor.varint()?);
            }
            tag => cursor.skip(tag, &[5])?,
        }
    }
    Some(sid.unwrap_or(0))
}

/// The fields of a `Way` message the walks read, still encoded.
struct WayFields<'a> {
    id: i64,
    /// Packed string table indexes.
    keys: &'a [u8],
    vals: &'a [u8],
    info: Option<&'a [u8]>,
    /// Packed, delta-coded node refs.
    refs: &'a [u8],
}

impl<'a> WayFields<'a> {
    /// `None` for a way that is not encoded the way writers encode ways.
    fn read(way: &'a [u8]) -> Option<Self> {
        let mut id = None;
        let mut keys: Option<&[u8]> = None;
        let mut vals: Option<&[u8]> = None;
        let mut info: Option<&[u8]> = None;
        let mut refs: Option<&[u8]> = None;
        let mut cursor = Wire::new(way);
        while !cursor.is_empty() {
            // A field that occurs twice is left to osmpbf: protobuf keeps the
            // last scalar, merges messages and concatenates packed fields.
            let seen = match cursor.varint()? {
                0x08 => {
                    let seen = id.is_some();
                    id = Some(cursor.varint()? as i64);
                    seen
                }
                0x12 => keys.replace(cursor.bytes()?).is_some(),
                0x1A => vals.replace(cursor.bytes()?).is_some(),
                0x22 => info.replace(cursor.bytes()?).is_some(),
                0x42 => refs.replace(cursor.bytes()?).is_some(),
                // Node locations, and anything unpacked or unknown.
                tag => {
                    cursor.skip(tag, &[1, 2, 3, 4, 8])?;
                    false
                }
            };
            if seen {
                return None;
            }
        }
        // A required field.
        let id = id?;
        let packed = refs.unwrap_or(&[]);
        if packed.last().is_some_and(|last| *last >= 0x80) {
            // The refs end inside a varint: osmpbf rejects the block.
            return None;
        }
        Some(Self {
            id,
            keys: keys.unwrap_or(&[]),
            vals: vals.unwrap_or(&[]),
            info,
            refs: packed,
        })
    }
}

/// The filters whose candidate ways extraction keeps of a block
/// ([`reduce_block`]).
#[derive(Clone, Copy)]
pub(crate) struct WayReduction<'a> {
    pub prefilter: &'a BlockPrefilter,
    /// See [`WayScanRequest::user_names`].
    pub user_names: bool,
}

/// What [`reduce_block`] made of a block.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Reduced {
    /// `out` holds the block without the ways that cannot be selected.
    Rewritten,
    /// Every way is a candidate, or there is none: use the block as it is.
    Unchanged,
}

/// Copy a serialized `PrimitiveBlock` into `out` without the ways no
/// way-processing table can select (see [`Candidates`]). Everything else is
/// copied byte for byte, in order: the string table, the other fields of the
/// block, and of each group every element that is not a way, so `osmpbf`
/// parses from `out` the block it would have parsed from `block`, less those
/// ways. A filter evaluated on a dropped way would not have matched.
///
/// `None` when the block has to be parsed as it is: the filters require no
/// string of a way, or something is not encoded as expected. `out` is then
/// in no defined state.
pub(super) fn reduce_block(
    block: &[u8],
    reduction: WayReduction<'_>,
    out: &mut Vec<u8>,
    group_out: &mut Vec<u8>,
) -> Option<Reduced> {
    // Made when the first way is met: a block without ways costs one walk
    // over its top-level fields.
    let mut candidates: Option<Candidates<'_>> = None;
    let mut dropped = false;
    let mut cursor = Wire::new(block);
    while !cursor.is_empty() {
        let start = cursor.pos;
        match cursor.varint()? {
            0x12 => {
                let group = cursor.bytes()?;
                group_out.clear();
                let mut fields = Wire::new(group);
                while !fields.is_empty() {
                    let field_start = fields.pos;
                    let keep = match fields.varint()? {
                        0x1A => {
                            let way = WayFields::read(fields.bytes()?)?;
                            let candidates = match &mut candidates {
                                Some(candidates) => candidates,
                                None => candidates.insert(Candidates::of_block(
                                    block,
                                    reduction.prefilter,
                                    reduction.user_names,
                                )?),
                            };
                            candidates.test(&way)?
                        }
                        0x0A | 0x12 | 0x22 | 0x2A => {
                            fields.bytes()?;
                            true
                        }
                        tag => {
                            fields.skip(tag, &[1, 2, 3, 4, 5])?;
                            true
                        }
                    };
                    if keep {
                        group_out.extend_from_slice(&group[field_start..fields.pos]);
                    } else {
                        dropped = true;
                    }
                }
                out.push(0x12);
                let mut length = [0u8; 10];
                let length_len = super::put_varint(&mut length, group_out.len() as u64);
                out.extend_from_slice(&length[..length_len]);
                out.extend_from_slice(group_out);
            }
            0x0A => {
                cursor.bytes()?;
                out.extend_from_slice(&block[start..cursor.pos]);
            }
            tag => {
                cursor.skip(tag, &[1, 2])?;
                out.extend_from_slice(&block[start..cursor.pos]);
            }
        }
    }
    Some(if dropped {
        Reduced::Rewritten
    } else {
        Reduced::Unchanged
    })
}

/// Append the ways of `blob` whose ID is in `wanted` to `found`. Returns
/// whether the blob was a data block (the header and unknown blobs are not).
///
/// The minimal walk is tried first; a block it declines is decoded by
/// `osmpbf`, exactly as every block used to be.
pub(crate) fn member_ways_of_blob(
    blob: NodeBlob,
    wanted: &HashSet<i64>,
    found: &mut Vec<MemberWay>,
) -> Result<bool> {
    if let NodeBlob::Raw(raw) = &blob {
        if raw.is_data() && raw.member_ways(wanted, found).is_some() {
            return Ok(true);
        }
    }
    match blob.into_osmpbf()?.decode()? {
        BlobDecode::OsmData(block) => {
            for group in block.groups() {
                for way in group.ways() {
                    let id = way.id();
                    if wanted.contains(&id) {
                        found.push((id, way.refs().collect()));
                    }
                }
            }
            Ok(true)
        }
        _ => Ok(false),
    }
}

/// The node refs of the ways in `wanted`, from the way section of an indexed
/// (type-sorted) input. The workers read their own blobs, in no particular
/// order: the store is keyed by way ID. `block_done` is called once per data
/// block read.
///
/// Shared by node indexing (pass 1) and by conversion with a persisted node
/// cache, which has no pass 1.
pub(crate) fn collect_member_ways(
    index: &SectionIndex,
    wanted: &HashSet<i64>,
    block_done: impl Fn() + Sync,
) -> Result<WayStore> {
    // Each block's ways go into the compact store at once: only one
    // block's refs per thread are ever held as plain lists.
    par_node_blobs(index, &[index.ways()])
        .try_fold(
            || (WayStore::new(), Vec::new()),
            |(mut store, mut found), entry| -> Result<_> {
                let (_, blob) = entry?;
                if member_ways_of_blob(blob, wanted, &mut found)? {
                    block_done();
                }
                store.extend(found.drain(..));
                Ok((store, found))
            },
        )
        .map(|folded| folded.map(|(store, _)| store))
        .try_reduce(WayStore::new, |mut left, right| {
            left.merge(right);
            Ok(left)
        })
}

#[path = "waydecode.rs"]
mod waydecode;

pub(super) use waydecode::index_way_block;

#[cfg(test)]
#[path = "wayblock_tests.rs"]
mod tests;
