//! Minimal decoding of way blocks for relation member-way collection: the
//! IDs of the ways in a block and, for the wanted ones only, their node refs.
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

use super::{par_node_blobs, NodeBlob, RawBlob, Wire};
use crate::app::sections::SectionIndex;
use crate::pipeline::WayStore;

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
        let walked = self.with_block(|block| walk_block_ways(block, wanted, found));
        if walked.is_none() {
            found.truncate(before);
        }
        walked
    }
}

/// Walk a serialized `PrimitiveBlock`, looking only at its ways.
fn walk_block_ways(block: &[u8], wanted: &HashSet<i64>, found: &mut Vec<MemberWay>) -> Option<()> {
    let mut has_stringtable = false;
    let mut cursor = Wire::new(block);
    while !cursor.is_empty() {
        match cursor.varint()? {
            0x0A => {
                cursor.bytes()?;
                has_stringtable = true;
            }
            0x12 => walk_group_ways(cursor.bytes()?, wanted, found)?,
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

fn walk_group_ways(group: &[u8], wanted: &HashSet<i64>, found: &mut Vec<MemberWay>) -> Option<()> {
    let mut cursor = Wire::new(group);
    while !cursor.is_empty() {
        match cursor.varint()? {
            0x1A => way(cursor.bytes()?, wanted, found)?,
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

    // One byte per ref at least; most deltas of real ways take two or more.
    let mut nodes = Vec::with_capacity(packed.len() / 2 + 1);
    let mut node = 0i64;
    let mut cursor = Wire::new(packed);
    while !cursor.is_empty() {
        // Like osmpbf's release build, a delta that overflows wraps.
        node = node.wrapping_add(cursor.sint64()?);
        nodes.push(node);
    }
    found.push((id, nodes));
    Some(())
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
    let found = par_node_blobs(index, &[index.ways()])
        .try_fold(Vec::new, |mut found, entry| -> Result<_> {
            let (_, blob) = entry?;
            if member_ways_of_blob(blob, wanted, &mut found)? {
                block_done();
            }
            Ok(found)
        })
        .try_reduce(Vec::new, |mut left, mut right| {
            left.append(&mut right);
            Ok(left)
        })?;
    Ok(found.into_iter().collect())
}

#[cfg(test)]
#[path = "wayblock_tests.rs"]
mod tests;
