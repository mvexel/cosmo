//! A block of ways read straight from its serialized bytes.
//!
//! `osmpbf` parses a block into owned messages: for every way a vector of
//! keys, of values and of refs and a boxed `Info`, and for the block a
//! vector per string. Extraction reads each of those once. A [`WayBlock`]
//! keeps the inflated block as it is and, beside it, where things are: the
//! string table entries, and per way the packed keys and values and the
//! `Info` message. The refs of all its ways are decoded into one list. Tags
//! and metadata are read from the bytes when a filter or a column asks.
//!
//! The index is built by `app::nodeblock` (`index_way_block`), which also
//! decides whether a block can be read this way at all: it accepts only
//! what it has checked `osmpbf` would parse, and parse to the same ways.
//! Reading is therefore infallible here. It is also defensive: a span that
//! does not fit, or bytes that do not decode, read as "nothing there" and
//! never panic.
//!
//! What a way yields is what `osmpbf` yields for it, including its
//! quirks: the tags stop at the first pair whose key or value is not in
//! the string table or not UTF-8, and a user name that is either reads as
//! absent.

use crate::metadata::{ElementType, MetadataFields};

/// `date_granularity` of a block that does not state it, in milliseconds.
pub(crate) const DEFAULT_DATE_GRANULARITY: i32 = 1000;

/// Part of a block's buffer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Span {
    pub start: u32,
    pub len: u32,
}

impl Span {
    fn range(self) -> std::ops::Range<usize> {
        let start = self.start as usize;
        start..start.saturating_add(self.len as usize)
    }
}

/// Where one way is in a [`WayBlock`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct WayEntry {
    pub id: i64,
    /// Packed string table indexes; the same number of each.
    pub keys: Span,
    pub vals: Span,
    /// The `Info` message; empty for a way without one, which reads the same.
    pub info: Span,
    /// The way's node refs in the block's list of refs, counted in refs.
    pub refs: Span,
}

/// The allocations of a [`WayBlock`], kept from one block to the next.
#[derive(Default)]
pub(crate) struct WayBlockBuffers {
    /// The buffer the block was inflated into.
    pub data: Vec<u8>,
    /// The string table entries, in order.
    pub strings: Vec<Span>,
    pub ways: Vec<WayEntry>,
    /// The node refs of the ways, one way after the other.
    pub refs: Vec<i64>,
}

impl WayBlockBuffers {
    /// Empty the index, keeping its allocations. `data` is not touched.
    pub(crate) fn clear_index(&mut self) {
        self.strings.clear();
        self.ways.clear();
        self.refs.clear();
    }
}

/// The ways of one block that extraction has to look at.
pub struct WayBlock {
    buffers: WayBlockBuffers,
    date_granularity: i32,
}

impl WayBlock {
    pub(crate) fn new(buffers: WayBlockBuffers, date_granularity: i32) -> Self {
        Self {
            buffers,
            date_granularity,
        }
    }

    /// Give the allocations back for the next block.
    pub(crate) fn into_buffers(self) -> WayBlockBuffers {
        self.buffers
    }

    /// The entries of the block's string table, in order: what
    /// `PrimitiveBlock::raw_stringtable` holds for the parsed block.
    pub(crate) fn string_table(&self) -> impl Iterator<Item = &[u8]> + '_ {
        self.buffers.strings.iter().map(|span| self.bytes(*span))
    }

    pub(crate) fn ways(&self) -> impl Iterator<Item = BorrowedWay<'_>> + '_ {
        self.buffers
            .ways
            .iter()
            .map(|entry| BorrowedWay { block: self, entry })
    }

    fn bytes(&self, span: Span) -> &[u8] {
        self.buffers.data.get(span.range()).unwrap_or(&[])
    }

    /// The string at `index`, as `osmpbf`'s lookup gives it to a caller
    /// that drops the error: `None` outside the table and for bytes that
    /// are not UTF-8.
    fn string(&self, index: u64) -> Option<&str> {
        let span = *self.buffers.strings.get(usize::try_from(index).ok()?)?;
        std::str::from_utf8(self.bytes(span)).ok()
    }
}

/// One way of a [`WayBlock`].
#[derive(Clone, Copy)]
pub(crate) struct BorrowedWay<'a> {
    block: &'a WayBlock,
    entry: &'a WayEntry,
}

impl<'a> BorrowedWay<'a> {
    pub(crate) fn id(&self) -> i64 {
        self.entry.id
    }

    /// The tags, as `osmpbf`'s `Way::tags` yields them to a `for` loop.
    pub(crate) fn tags(&self) -> BorrowedTags<'a> {
        BorrowedTags {
            block: self.block,
            keys: Varints::new(self.block.bytes(self.entry.keys)),
            vals: Varints::new(self.block.bytes(self.entry.vals)),
        }
    }

    /// The node refs, as `osmpbf`'s `Way::refs` yields them.
    pub(crate) fn refs(&self) -> &'a [i64] {
        self.block
            .buffers
            .refs
            .get(self.entry.refs.range())
            .unwrap_or(&[])
    }

    /// The way's metadata, as `build_metadata_from_info` builds it from
    /// `osmpbf`'s `Way::info`.
    pub(crate) fn metadata(&self) -> MetadataFields<'a> {
        let info = WayInfo::read(self.block.bytes(self.entry.info));
        MetadataFields {
            id: self.entry.id,
            element_type: ElementType::Way,
            // Absent means visible.
            visible: Some(info.visible.unwrap_or(true)),
            version: info.version.map(i64::from),
            changeset: info.changeset,
            // Like osmpbf's release build, a product that overflows wraps.
            timestamp_millis: info
                .timestamp
                .map(|stamp| stamp.wrapping_mul(i64::from(self.block.date_granularity))),
            uid: info.uid.map(i64::from),
            user: info.user_sid.and_then(|sid| self.block.string(sid)),
        }
    }
}

/// The tags of a [`BorrowedWay`]. Ends at the first pair that `osmpbf`
/// would not yield.
pub(crate) struct BorrowedTags<'a> {
    block: &'a WayBlock,
    keys: Varints<'a>,
    vals: Varints<'a>,
}

impl<'a> Iterator for BorrowedTags<'a> {
    type Item = (&'a str, &'a str);

    fn next(&mut self) -> Option<Self::Item> {
        let (Some(key), Some(value)) = (self.keys.next(), self.vals.next()) else {
            self.end();
            return None;
        };
        let (Some(key), Some(value)) = (self.block.string(key), self.block.string(value)) else {
            self.end();
            return None;
        };
        Some((key, value))
    }
}

impl BorrowedTags<'_> {
    fn end(&mut self) {
        self.keys = Varints::new(&[]);
        self.vals = Varints::new(&[]);
    }
}

/// The fields of an `Info` message, each `None` when the message lacks it.
#[derive(Debug, Default, PartialEq, Eq)]
struct WayInfo {
    version: Option<i32>,
    timestamp: Option<i64>,
    changeset: Option<i64>,
    uid: Option<i32>,
    user_sid: Option<u64>,
    visible: Option<bool>,
}

impl WayInfo {
    fn read(info: &[u8]) -> Self {
        let mut fields = Self::default();
        let mut reader = Varints::new(info);
        while let Some(tag) = reader.next() {
            if tag & 7 != 0 || !(1..=6).contains(&(tag >> 3)) {
                // A field that is not one of the six: hop over its value.
                if reader.skip_value(tag).is_none() {
                    break;
                }
                continue;
            }
            let Some(value) = reader.next() else {
                break;
            };
            match tag >> 3 {
                1 => fields.version = Some(value as i64 as i32),
                2 => fields.timestamp = Some(value as i64),
                3 => fields.changeset = Some(value as i64),
                4 => fields.uid = Some(value as i64 as i32),
                5 => fields.user_sid = Some(value),
                _ => fields.visible = Some(value != 0),
            }
        }
        fields
    }
}

/// Reads varints from checked protobuf wire data; ends at the first byte
/// sequence that is not one.
struct Varints<'a> {
    bytes: &'a [u8],
}

impl<'a> Varints<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes }
    }

    /// Hop over the value of the field with this tag.
    fn skip_value(&mut self, tag: u64) -> Option<()> {
        let len = match tag & 7 {
            0 => return self.next().map(|_| ()),
            1 => 8,
            2 => usize::try_from(self.next()?).ok()?,
            5 => 4,
            _ => return None,
        };
        self.bytes = self.bytes.get(len..)?;
        Some(())
    }
}

impl Iterator for Varints<'_> {
    type Item = u64;

    #[inline]
    fn next(&mut self) -> Option<u64> {
        let mut value = 0u64;
        for (index, byte) in self.bytes.iter().take(10).enumerate() {
            value |= u64::from(byte & 0x7f) << (7 * index);
            if *byte < 0x80 {
                self.bytes = &self.bytes[index + 1..];
                return Some(value);
            }
        }
        self.bytes = &[];
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn span(start: usize, len: usize) -> Span {
        Span {
            start: start as u32,
            len: len as u32,
        }
    }

    #[test]
    fn varints_end_at_the_first_broken_one() {
        let mut varints = Varints::new(&[0x01, 0xAC, 0x02, 0x80]);
        assert_eq!(varints.next(), Some(1));
        assert_eq!(varints.next(), Some(300));
        assert_eq!(varints.next(), None);
        assert_eq!(varints.next(), None);
        // Eleven continuation bytes are not a varint.
        assert_eq!(Varints::new(&[0xFF; 11]).next(), None);
        let mut ten = [0xFFu8; 10];
        ten[9] = 0x01;
        assert_eq!(Varints::new(&ten).next(), Some(u64::MAX));
    }

    #[test]
    fn spans_that_do_not_fit_read_as_nothing() {
        let data = b"\x01\x02highwayroad".to_vec();
        let block = WayBlock::new(
            WayBlockBuffers {
                data,
                strings: vec![span(0, 0), span(2, 7), span(9, 4), span(900, 4)],
                ways: vec![
                    WayEntry {
                        id: 7,
                        keys: span(0, 1),
                        vals: span(1, 1),
                        info: span(0, 0),
                        refs: span(0, 2),
                    },
                    WayEntry {
                        id: 8,
                        keys: span(5000, 3),
                        vals: span(u32::MAX as usize, u32::MAX as usize),
                        info: span(4000, 10),
                        refs: span(1, 50),
                    },
                ],
                refs: vec![10, 11],
            },
            DEFAULT_DATE_GRANULARITY,
        );
        let ways: Vec<_> = block.ways().collect();
        assert_eq!(ways[0].tags().collect::<Vec<_>>(), [("highway", "road")]);
        assert_eq!(ways[0].refs(), [10, 11]);
        assert_eq!(ways[1].tags().count(), 0);
        assert!(ways[1].refs().is_empty());
        let metadata = ways[1].metadata();
        assert_eq!(metadata.id, 8);
        assert_eq!(metadata.visible, Some(true));
        assert_eq!(metadata.version, None);
        assert_eq!(metadata.user, None);
        assert_eq!(block.string_table().count(), 4);
        assert_eq!(block.string_table().last(), Some(&[][..]));
    }

    #[test]
    fn info_fields_are_read_and_others_hopped_over() {
        // version 3, an unknown bytes field, timestamp 5, uid 9, user 2,
        // visible false, an unknown fixed32.
        let info = [
            0x08, 0x03, 0x3A, 0x02, 0xAA, 0xBB, 0x10, 0x05, 0x20, 0x09, 0x28, 0x02, 0x30, 0x00,
            0x45, 1, 2, 3, 4,
        ];
        assert_eq!(
            WayInfo::read(&info),
            WayInfo {
                version: Some(3),
                timestamp: Some(5),
                changeset: None,
                uid: Some(9),
                user_sid: Some(2),
                visible: Some(false),
            }
        );
        // Cut short inside a value: what came before stands.
        assert_eq!(
            WayInfo::read(&[0x08, 0x03, 0x10]),
            WayInfo {
                version: Some(3),
                ..WayInfo::default()
            }
        );
    }
}
