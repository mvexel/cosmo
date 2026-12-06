//! The index of a block of ways for extraction: what makes a
//! [`WayBlock`](crate::pipeline::WayBlock) of an inflated block, so that the
//! ways are read from its bytes and `osmpbf` builds nothing.
//!
//! `osmpbf` parses every way of a block into three vectors and a boxed
//! `Info`, and every string of its table into a vector of its own: half a
//! dozen allocations per way that extraction reads once and frees. Here the
//! block is walked once. The string table entries are located, each way
//! that extraction has to look at gets an entry saying where its keys,
//! values and metadata are, and its refs are decoded into one list for the
//! block. With a [`WayReduction`] the ways no table can select get no entry,
//! as [`reduce_block`](super::reduce_block) leaves them out of what
//! `osmpbf` parses.
//!
//! The same strictness as in the rest of this module applies, and for the
//! same reason: [`index_way_block`] returns `None` for anything but a
//! plainly encoded block of ways, and the block is then decoded as before,
//! so unusual inputs behave and fail as they always did. Everything a way
//! with an entry is later read from is checked here to be what `osmpbf`
//! would have parsed without error and to the same values: every varint of
//! its keys, values, refs, node locations and `Info`. What goes unnoticed
//! is, as before, damage inside a way that gets no entry.

use super::super::Wire;
use super::{Candidates, WayFields, WayReduction};
use crate::pipeline::{Span, WayBlockBuffers, WayEntry, DEFAULT_DATE_GRANULARITY};

/// Index the serialized `PrimitiveBlock` `block`, which starts `base` bytes
/// into the buffer that the spans of the index refer to. The index is
/// appended to the (empty) `out`; the block's `date_granularity` is
/// returned.
///
/// `None` when the block has to be decoded by `osmpbf`: it holds something
/// other than ways or no way at all, or something is not encoded as
/// expected. `out` is then in no defined state.
pub(in crate::app::nodeblock) fn index_way_block(
    block: &[u8],
    base: usize,
    reduction: Option<WayReduction<'_>>,
    out: &mut WayBlockBuffers,
) -> Option<i32> {
    let mut date_granularity = DEFAULT_DATE_GRANULARITY;
    // The groups first: a block of nodes or relations is recognised at the
    // first field of its first group, before anything is indexed.
    let mut ways = Ways {
        block,
        base,
        reduction,
        candidates: None,
        strings_indexed: false,
        seen: 0,
        out,
    };
    let mut cursor = Wire::new(block);
    while !cursor.is_empty() {
        match cursor.varint()? {
            // The string table, indexed when the first way is met.
            0x0A => {
                cursor.bytes()?;
            }
            0x12 => ways.group(cursor.bytes()?)?,
            // The int32 scalars: osmpbf rejects values outside that range.
            0x88 => {
                i32::try_from(cursor.varint()? as i64).ok()?;
            }
            0x90 => date_granularity = i32::try_from(cursor.varint()? as i64).ok()?,
            tag => cursor.skip(tag, &[1, 2, 17, 18])?,
        }
    }
    // Without a way there is nothing to gain, and nothing was indexed.
    (ways.seen > 0).then_some(date_granularity)
}

/// The walk over the ways of a block.
struct Ways<'a, 'p, 'o> {
    block: &'a [u8],
    base: usize,
    reduction: Option<WayReduction<'p>>,
    /// Made when the first way is met.
    candidates: Option<Candidates<'p>>,
    strings_indexed: bool,
    /// Ways met, with or without an entry.
    seen: u64,
    out: &'o mut WayBlockBuffers,
}

impl<'a> Ways<'a, '_, '_> {
    fn group(&mut self, group: &'a [u8]) -> Option<()> {
        let mut fields = Wire::new(group);
        while !fields.is_empty() {
            match fields.varint()? {
                0x1A => self.way(fields.bytes()?)?,
                // Nodes, dense nodes, relations, changesets: not a block
                // of ways.
                0x0A | 0x12 | 0x22 | 0x2A => return None,
                tag => fields.skip(tag, &[1, 2, 3, 4, 5])?,
            }
        }
        Some(())
    }

    /// Locate the entries of the string table, wherever in the block it is.
    /// `None` when the table is missing, repeated (protobuf would merge the
    /// parts) or not plainly encoded.
    fn index_strings(&mut self) -> Option<()> {
        if !self.strings_indexed {
            self.strings_indexed = true;
            let mut cursor = Wire::new(self.block);
            let mut table = None;
            while !cursor.is_empty() {
                let tag = cursor.varint()?;
                if tag == 0x0A {
                    if table.replace(cursor.bytes()?).is_some() {
                        return None;
                    }
                } else {
                    cursor.skip(tag, &[1])?;
                }
            }
            let table = table?;
            let mut entries = Wire::new(table);
            while !entries.is_empty() {
                if entries.varint()? != 0x0A {
                    return None;
                }
                let entry = entries.bytes()?;
                self.out.strings.push(self.span(entry)?);
            }
        }
        Some(())
    }

    fn way(&mut self, bytes: &'a [u8]) -> Option<()> {
        let way = WayFields::read(bytes)?;
        if self.seen == 0 {
            self.index_strings()?;
            if let Some(reduction) = self.reduction {
                self.candidates = Some(Candidates::of_block(
                    self.block,
                    reduction.prefilter,
                    reduction.user_names,
                )?);
            }
        }
        self.seen += 1;
        let strings = self.out.strings.len();
        match &mut self.candidates {
            Some(candidates) => {
                if !candidates.test(&way)? {
                    return Some(());
                }
            }
            // Every way is wanted. The candidate test checks the tags of
            // the ways it sees; here that is still to do.
            None => {
                if count_indexes(way.keys, strings)? != count_indexes(way.vals, strings)? {
                    return None;
                }
            }
        }
        if let Some(info) = way.info {
            check_info(info)?;
        }
        check_locations(bytes)?;
        let first_ref = self.out.refs.len();
        let mut node = 0i64;
        let mut deltas = Wire::new(way.refs);
        while !deltas.is_empty() {
            // Like osmpbf's release build, a delta that overflows wraps.
            node = node.wrapping_add(deltas.sint64()?);
            self.out.refs.push(node);
        }
        let entry = WayEntry {
            id: way.id,
            keys: self.span(way.keys)?,
            vals: self.span(way.vals)?,
            info: self.span(way.info.unwrap_or(&[]))?,
            refs: Span {
                start: u32::try_from(first_ref).ok()?,
                len: u32::try_from(self.out.refs.len() - first_ref).ok()?,
            },
        };
        self.out.ways.push(entry);
        Some(())
    }

    /// Where `part`, a piece of the block, is in the buffer.
    fn span(&self, part: &[u8]) -> Option<Span> {
        if part.is_empty() {
            return Some(Span::default());
        }
        let offset = (part.as_ptr() as usize).checked_sub(self.block.as_ptr() as usize)?;
        if offset.checked_add(part.len())? > self.block.len() {
            return None;
        }
        Some(Span {
            start: u32::try_from(self.base.checked_add(offset)?).ok()?,
            len: u32::try_from(part.len()).ok()?,
        })
    }
}

/// The number of string table indexes in a packed list; `None` for an index
/// outside a table of `strings` entries.
fn count_indexes(packed: &[u8], strings: usize) -> Option<usize> {
    let mut count = 0;
    let mut cursor = Wire::new(packed);
    while !cursor.is_empty() {
        if usize::try_from(cursor.varint()?).ok()? >= strings {
            return None;
        }
        count += 1;
    }
    Some(count)
}

/// `Some` for an `Info` message whose six fields occur at most once each
/// and hold what their types allow.
fn check_info(info: &[u8]) -> Option<()> {
    let mut seen = [false; 7];
    let mut cursor = Wire::new(info);
    while !cursor.is_empty() {
        let tag = cursor.varint()?;
        let field = (tag >> 3) as usize;
        if tag & 7 != 0 || !(1..=6).contains(&(tag >> 3)) {
            cursor.skip(tag, &[1, 2, 3, 4, 5, 6])?;
            continue;
        }
        if std::mem::replace(&mut seen[field], true) {
            // protobuf keeps the last one; odd enough for osmpbf.
            return None;
        }
        let value = cursor.varint()?;
        match field {
            // version and uid are int32: osmpbf rejects what does not fit.
            1 | 4 => {
                i32::try_from(value as i64).ok()?;
            }
            // user_sid is uint32.
            5 => {
                u32::try_from(value).ok()?;
            }
            6 if value > 1 => return None,
            _ => {}
        }
    }
    Some(())
}

/// `Some` when the node locations of a way (`LocationsOnWays`, which
/// extraction does not read) are lists of varints, as `osmpbf` requires of
/// a way it parses.
fn check_locations(way: &[u8]) -> Option<()> {
    let mut cursor = Wire::new(way);
    while !cursor.is_empty() {
        match cursor.varint()? {
            0x4A | 0x52 => {
                let mut values = Wire::new(cursor.bytes()?);
                while !values.is_empty() {
                    values.varint()?;
                }
            }
            // Checked by `WayFields::read`.
            tag => cursor.skip(tag, &[])?,
        }
    }
    Some(())
}

#[cfg(test)]
#[path = "waydecode_tests.rs"]
mod tests;
