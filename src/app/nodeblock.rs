//! Minimal decoding of node blocks for the passes that only need node IDs
//! (pre-scan) or node IDs and coordinates (node indexing).
//!
//! `osmpbf` inflates a block and then parses all of it: the string table, the
//! tags of every node and five metadata arrays per dense group. These passes
//! use none of that, so this module reads blobs as raw bytes, inflates them
//! into a reused buffer and walks the `PrimitiveBlock` wire format by hand,
//! decoding only `granularity`, `lat_offset`, `lon_offset` and the `id`,
//! `lat`, `lon` of dense and plain nodes. Every other field is skipped by
//! length.
//!
//! The fast path is strict. Anything it does not expect (a compression other
//! than zlib, an unusual but legal encoding, malformed data) makes it step
//! aside: [`RawBlob::decode_nodes`] and [`RawBlob::node_ids`] return `None`,
//! and [`NodeBlobs`] hands the rest of the file to `osmpbf`'s own reader.
//! The caller then takes the `osmpbf` path, so odd inputs behave and fail the
//! way they always did. The one thing the fast path cannot notice is damage
//! inside a field it skips (string table, node tags, node metadata).
//!
//! The passes that need whole elements (relation scan, extraction) read the
//! same raw blobs and call [`NodeBlob::decode`]: the block is inflated here,
//! its string table can be shown to the caller before anything is parsed,
//! and the parsing itself is still `osmpbf`'s. The exception is a block of
//! ways in extraction ([`NodeBlob::decode_borrowing_ways`]): its ways are
//! read from the inflated bytes through an index, and `osmpbf` builds
//! nothing.

use anyhow::{Context, Result};
use flate2::{Decompress, FlushDecompress, Status};
use osmpbf::{Blob, BlobDecode, BlobReader, PrimitiveBlock};
use rayon::iter::Either;
use rayon::prelude::*;
use std::cell::RefCell;
use std::fs::File;
use std::io::{BufReader, Cursor, Read, Seek, SeekFrom};
use std::ops::Range;
use std::path::Path;

use super::sections::{par_chunks, SectionIndex};
use crate::pipeline::{WayBlock, WayBlockBuffers};

/// Same limits as `osmpbf`. Anything at or above them is left to `osmpbf`.
const MAX_BLOB_HEADER_SIZE: u64 = 64 * 1024;
const MAX_BLOB_MESSAGE_SIZE: usize = 32 * 1024 * 1024;
/// Largest blob body the raw reader buffers itself (the format allows 32 MiB).
const MAX_RAW_BLOB_SIZE: u64 = 64 * 1024 * 1024;

const WIRE_VARINT: u64 = 0;
const WIRE_FIXED64: u64 = 1;
const WIRE_LEN: u64 = 2;
const WIRE_FIXED32: u64 = 5;

/// A blob read from the file without parsing or inflating it.
pub(crate) struct RawBlob {
    /// The whole frame: 4-byte header length, `BlobHeader`, `Blob`.
    frame: Vec<u8>,
    /// Where the `Blob` message starts in `frame`.
    body_start: usize,
    is_data: bool,
}

/// One item of [`NodeBlobs`].
pub(crate) enum NodeBlob {
    /// Read by this module; try the fast path, fall back with
    /// [`RawBlob::to_osmpbf`].
    Raw(RawBlob),
    /// Read by `osmpbf` after the raw reader stepped aside.
    Osmpbf(Blob),
}

/// What [`NodeBlob::decode`] found in a blob.
pub(crate) enum DecodedBlob {
    Block(PrimitiveBlock),
    /// A block of ways that was indexed instead of parsed
    /// ([`NodeBlob::decode_borrowing_ways`]).
    Ways(WayBlock),
    /// A data block the caller's `skip` ruled out; it was not parsed.
    Skipped,
    Header,
    /// A blob of a type `osmpbf` does not know, with that type's name.
    Unknown(String),
}

impl NodeBlob {
    /// What `skip` says about the string table of this data block, without
    /// parsing the block. `None` when `skip` could not be asked (see
    /// [`NodeBlob::decode`]).
    pub(crate) fn string_table_decision(
        &self,
        skip: &dyn Fn(StringTable<'_>) -> bool,
    ) -> Option<bool> {
        let NodeBlob::Raw(raw) = self else {
            return None;
        };
        raw.with_block(|block| Some(skip(StringTable::of_block(block)?)))
    }

    /// Decode the blob for a pass that needs whole elements: what
    /// `osmpbf`'s `Blob::decode` gives, with the block inflated through
    /// [`inflate_zlib`] and parsed from memory.
    ///
    /// `skip` is asked first, with the string table of a data block, whether
    /// the block is needed at all; on `true` nothing else of the block is
    /// parsed and the result is [`DecodedBlob::Skipped`]. It is not asked
    /// about a block this module leaves to `osmpbf`. Pass `None` when no
    /// block can be skipped.
    ///
    /// Any block the fast path cannot inflate or `osmpbf` cannot parse from
    /// memory is decoded by `osmpbf` from the original blob, so a damaged
    /// block is reported exactly as before. The exception is a block that is
    /// skipped: damage outside its string table goes unnoticed.
    pub(crate) fn decode(
        self,
        skip: Option<&dyn Fn(StringTable<'_>) -> bool>,
    ) -> osmpbf::Result<DecodedBlob> {
        self.decode_reducing(skip, None)
    }

    /// [`NodeBlob::decode`] for extraction: with `reduce`, the ways of the
    /// block that no way-processing table can select are left out of what
    /// `osmpbf` parses (see [`WayReduction`]). The parsed block is otherwise
    /// the same, element for element and in the same order. A block the
    /// reduction declines is parsed whole.
    pub(crate) fn decode_reducing(
        self,
        skip: Option<&dyn Fn(StringTable<'_>) -> bool>,
        reduce: Option<WayReduction<'_>>,
    ) -> osmpbf::Result<DecodedBlob> {
        self.decode_with(skip, reduce, false)
    }

    /// [`NodeBlob::decode_reducing`] for a caller that reads ways from a
    /// [`WayBlock`]: a zlib-compressed block that holds ways and nothing
    /// else comes back as [`DecodedBlob::Ways`], indexed and not parsed,
    /// with the ways `osmpbf` would have parsed from it (all of them, or
    /// with `reduce` those that are left). Every other block, and any block
    /// of ways that is not plainly encoded, is decoded as before. Hand the
    /// block to [`recycle_way_block`] when done with it.
    pub(crate) fn decode_borrowing_ways(
        self,
        skip: Option<&dyn Fn(StringTable<'_>) -> bool>,
        reduce: Option<WayReduction<'_>>,
    ) -> osmpbf::Result<DecodedBlob> {
        self.decode_with(skip, reduce, true)
    }

    fn decode_with(
        self,
        skip: Option<&dyn Fn(StringTable<'_>) -> bool>,
        reduce: Option<WayReduction<'_>>,
        borrow_ways: bool,
    ) -> osmpbf::Result<DecodedBlob> {
        if let NodeBlob::Raw(raw) = &self {
            match raw.decode_block(skip, reduce, borrow_ways) {
                BlockDecode::Block(block) => return Ok(DecodedBlob::Block(block)),
                BlockDecode::Ways(block) => return Ok(DecodedBlob::Ways(block)),
                BlockDecode::Skipped => return Ok(DecodedBlob::Skipped),
                BlockDecode::Declined => {}
            }
        }
        let blob = self.into_osmpbf()?;
        let decoded = match blob.decode()? {
            BlobDecode::OsmData(block) => DecodedBlob::Block(block),
            BlobDecode::OsmHeader(_) => DecodedBlob::Header,
            BlobDecode::Unknown(name) => DecodedBlob::Unknown(name.to_string()),
        };
        Ok(decoded)
    }

    /// Which element types this data block holds, as (nodes, ways,
    /// relations), read from the field tags of its groups without building
    /// the block. `None` when the block has to be decoded by `osmpbf` to
    /// tell (see [`RawBlob::element_kinds`]).
    pub(crate) fn element_kinds(&self) -> Option<(bool, bool, bool)> {
        match self {
            NodeBlob::Raw(raw) => raw.element_kinds(),
            NodeBlob::Osmpbf(_) => None,
        }
    }

    /// The blob as `osmpbf` would have read it.
    pub(crate) fn into_osmpbf(self) -> osmpbf::Result<Blob> {
        match self {
            NodeBlob::Raw(raw) => raw.to_osmpbf(),
            NodeBlob::Osmpbf(blob) => Ok(blob),
        }
    }
}

/// What a decoded block contained besides the nodes handed to the callback.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct BlockSummary {
    pub nodes: u64,
    pub has_ways: bool,
}

impl RawBlob {
    /// True for an `OSMData` blob, false for the `OSMHeader` blob.
    pub(crate) fn is_data(&self) -> bool {
        self.is_data
    }

    /// Parse the frame with `osmpbf`, for the fallback path.
    pub(crate) fn to_osmpbf(&self) -> osmpbf::Result<Blob> {
        match BlobReader::new(Cursor::new(self.frame.as_slice())).next() {
            Some(result) => result,
            None => Err(osmpbf::Error::from(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "no blob at this stream position",
            ))),
        }
    }

    /// Call `visit(id, lat, lon)` for every node of this data block, in the
    /// order `osmpbf`'s `elements()` yields them. `lat` and `lon` are in the
    /// node caches' units of 1e-7 degrees: `osmpbf`'s `nano_lat()` and
    /// `nano_lon()` divided by 100, exactly for a block of the default
    /// granularity and otherwise rounded to the nearest (see
    /// [`crate::storage::nanodegrees_to_fixed`]).
    ///
    /// Returns `None` when the block has to go through `osmpbf` instead:
    /// nothing reliable was produced and whatever `visit` has seen must be
    /// discarded. With `need_ways` that includes any block holding a way.
    pub(crate) fn decode_nodes(
        &self,
        need_ways: bool,
        mut visit: impl FnMut(i64, i32, i32),
    ) -> Option<BlockSummary> {
        self.with_block(|block| walk_block(block, need_ways, &mut Coordinates::new(&mut visit)))
    }

    /// Whether the block holds nodes, ways and relations, as `osmpbf`'s
    /// group iterators would report it (`next().is_some()`), from the
    /// top-level fields of the block and of its groups only: elements are
    /// not parsed, so damage inside one goes unnoticed here.
    ///
    /// `None` for anything but a plain block (not zlib or raw, no string
    /// table, an unexpected wire type, a `DenseNodes` message whose arrays
    /// disagree on being empty): the caller decodes it with `osmpbf`.
    pub(crate) fn element_kinds(&self) -> Option<(bool, bool, bool)> {
        self.with_block(block_element_kinds)
    }

    /// Like [`RawBlob::decode_nodes`] for callers that need only the IDs;
    /// coordinates are not decoded.
    pub(crate) fn node_ids(&self, mut visit: impl FnMut(i64)) -> Option<BlockSummary> {
        self.with_block(|block| walk_block(block, false, &mut IdsOnly { visit: &mut visit }))
    }

    /// [`RawBlob::decode_nodes`] and [`NodeBlob::decode`] from one inflate,
    /// for a pass that takes coordinates from every node block and
    /// evaluates filters on some of them.
    ///
    /// The nodes go to `visit` first. Then `skip` is asked about the block's
    /// string table as in [`NodeBlob::decode`]: the parsed block is returned
    /// unless it says the block is not needed (`None` in the pair).
    ///
    /// Returns `None` when the blob has to go through `osmpbf` instead;
    /// whatever `visit` has seen must then be discarded.
    pub(crate) fn decode_nodes_and_block(
        &self,
        mut visit: impl FnMut(i64, i32, i32),
        skip: Option<&dyn Fn(StringTable<'_>) -> bool>,
    ) -> Option<(BlockSummary, Option<PrimitiveBlock>)> {
        if !self.is_data {
            return None;
        }
        let Payload::Zlib { data, raw_size } = blob_payload(&self.frame[self.body_start..])? else {
            return None;
        };
        INFLATE.with(|cell| {
            let mut scratch = cell.try_borrow_mut().ok()?;
            let len = inflate_zlib(data, raw_size, &mut scratch)?;
            let block = scratch.block(len)?;
            let summary = walk_block(block, false, &mut Coordinates::new(&mut visit))?;
            let ruled_out = match (skip, StringTable::of_block(block)) {
                (Some(skip), Some(strings)) => skip(strings),
                _ => false,
            };
            if ruled_out {
                return Some((summary, None));
            }
            Some((summary, Some(scratch.parse_block(len)?)))
        })
    }

    /// The ID of the first node of this data block, from as little of the
    /// block as it takes to reach it: the stream is inflated only up to the
    /// first node of the first group (the string table comes before it).
    ///
    /// `None` when that takes more than [`FIRST_ID_PREFIX_CAP`] bytes of the
    /// block or the block does not start the way node blocks normally do
    /// (no string table first, a first group without nodes, another
    /// compression, damaged data). The caller then decodes the block.
    pub(crate) fn first_node_id(&self) -> Option<i64> {
        if !self.is_data {
            return None;
        }
        match blob_payload(&self.frame[self.body_start..])? {
            Payload::Raw(bytes) => match scan_first_node_id(bytes, true) {
                FirstId::Found(id) => Some(id),
                _ => None,
            },
            Payload::Zlib { data, .. } => INFLATE.with(|cell| {
                let mut scratch = cell.try_borrow_mut().ok()?;
                let scratch = &mut *scratch;
                scratch.streaming.reset(true);
                let mut target = FIRST_ID_PREFIX_START;
                let mut ended = false;
                loop {
                    if scratch.prefix.len() < target {
                        scratch.prefix.resize(target, 0);
                    }
                    // Inflate until `target` bytes are there or the stream ends.
                    loop {
                        let consumed = usize::try_from(scratch.streaming.total_in()).ok()?;
                        let produced = usize::try_from(scratch.streaming.total_out()).ok()?;
                        if ended || produced >= target {
                            break;
                        }
                        let status = scratch
                            .streaming
                            .decompress(
                                data.get(consumed..)?,
                                &mut scratch.prefix[produced..target],
                                FlushDecompress::None,
                            )
                            .ok()?;
                        let progressed = scratch.streaming.total_in() as usize > consumed
                            || scratch.streaming.total_out() as usize > produced;
                        match status {
                            Status::StreamEnd => ended = true,
                            // No progress: the stream is cut short.
                            _ if !progressed => return None,
                            _ => {}
                        }
                    }
                    let produced = usize::try_from(scratch.streaming.total_out()).ok()?;
                    match scan_first_node_id(scratch.prefix.get(..produced)?, ended) {
                        FirstId::Found(id) => return Some(id),
                        FirstId::Unexpected => return None,
                        FirstId::NeedsPrefix(len) => {
                            if ended || len > FIRST_ID_PREFIX_CAP {
                                return None;
                            }
                            target = len.max(target + 1);
                        }
                    }
                }
            }),
        }
    }

    /// Run `f` on the serialized `PrimitiveBlock` of this blob.
    fn with_block<T>(&self, f: impl FnOnce(&[u8]) -> Option<T>) -> Option<T> {
        if !self.is_data {
            return None;
        }
        match blob_payload(&self.frame[self.body_start..])? {
            Payload::Raw(bytes) => {
                if bytes.len() >= MAX_BLOB_MESSAGE_SIZE {
                    return None;
                }
                f(bytes)
            }
            Payload::Zlib { data, raw_size } => INFLATE.with(|cell| {
                // Re-entrancy cannot happen (`f` never inflates), but a
                // failed borrow must not panic: fall back instead.
                let mut scratch = cell.try_borrow_mut().ok()?;
                let len = inflate_zlib(data, raw_size, &mut scratch)?;
                f(scratch.block(len)?)
            }),
        }
    }

    /// The fast path of [`NodeBlob::decode`].
    ///
    /// [`BlockDecode::Declined`] means the block has to be decoded by
    /// `osmpbf` itself: that covers blobs that are not zlib-compressed and
    /// every kind of failure.
    fn decode_block(
        &self,
        skip: Option<&dyn Fn(StringTable<'_>) -> bool>,
        reduce: Option<WayReduction<'_>>,
        borrow_ways: bool,
    ) -> BlockDecode {
        if !self.is_data {
            return BlockDecode::Declined;
        }
        let ruled_out = |block: &[u8]| match (skip, StringTable::of_block(block)) {
            (Some(skip), Some(strings)) => skip(strings),
            _ => false,
        };
        match blob_payload(&self.frame[self.body_start..]) {
            // Stored uncompressed: `osmpbf` parses these bytes directly.
            Some(Payload::Raw(bytes)) if ruled_out(bytes) => BlockDecode::Skipped,
            // Otherwise only a block that loses ways is parsed here.
            Some(Payload::Raw(bytes)) => match reduce {
                Some(reduce) if bytes.len() < MAX_BLOB_MESSAGE_SIZE => INFLATE.with(|cell| {
                    let reduced = cell
                        .try_borrow_mut()
                        .ok()
                        .and_then(|mut scratch| scratch.parse_reduced(bytes, reduce));
                    match reduced {
                        Some(block) => BlockDecode::Block(block),
                        None => BlockDecode::Declined,
                    }
                }),
                _ => BlockDecode::Declined,
            },
            Some(Payload::Zlib { data, raw_size }) => INFLATE.with(|cell| {
                let Ok(mut scratch) = cell.try_borrow_mut() else {
                    return BlockDecode::Declined;
                };
                let Some(len) = inflate_zlib(data, raw_size, &mut scratch) else {
                    return BlockDecode::Declined;
                };
                if scratch.block(len).is_some_and(ruled_out) {
                    return BlockDecode::Skipped;
                }
                if borrow_ways {
                    if let Some(block) = scratch.index_way_block(len, reduce) {
                        return BlockDecode::Ways(block);
                    }
                }
                let parsed = match reduce {
                    Some(reduce) => scratch.parse_reduced_block(len, reduce),
                    None => scratch.parse_block(len),
                };
                match parsed {
                    Some(block) => BlockDecode::Block(block),
                    None => BlockDecode::Declined,
                }
            }),
            _ => BlockDecode::Declined,
        }
    }
}

/// Bytes of a block inflated at first by [`RawBlob::first_node_id`].
const FIRST_ID_PREFIX_START: usize = 1024;
/// The most [`RawBlob::first_node_id`] inflates before giving up: a string
/// table larger than this means the block is decoded in full instead.
const FIRST_ID_PREFIX_CAP: usize = 512 * 1024;

enum FirstId {
    Found(i64),
    /// The first node lies beyond the bytes given; at least this many are
    /// needed.
    NeedsPrefix(usize),
    /// Not a block whose first node can be read this way.
    Unexpected,
}

/// Find the first node ID in the first `prefix.len()` bytes of a serialized
/// `PrimitiveBlock`; `complete` says that those bytes are the whole block.
///
/// Strict: only the first group is looked at, and only if it starts with a
/// `DenseNodes` message whose first field is its ID array, or with a `Node`
/// whose first field is its ID.
fn scan_first_node_id(prefix: &[u8], complete: bool) -> FirstId {
    // Any read that runs off the end of an incomplete prefix asks for more.
    let more = |wanted: usize| {
        if complete {
            FirstId::Unexpected
        } else {
            FirstId::NeedsPrefix(wanted.max(prefix.len() * 2))
        }
    };
    let mut cursor = Wire::new(prefix);
    loop {
        if cursor.is_empty() {
            return more(0);
        }
        let Some(tag) = cursor.varint() else {
            return more(0);
        };
        if tag != 0x12 {
            // Not a group: the string table, or a scalar field written first.
            if tag & 7 == WIRE_LEN {
                let Some(len) = cursor.varint().and_then(|len| usize::try_from(len).ok()) else {
                    return more(0);
                };
                let Some(end) = cursor.pos.checked_add(len) else {
                    return FirstId::Unexpected;
                };
                if end > prefix.len() {
                    // Enough for the field and the start of what follows.
                    return more(end.saturating_add(64));
                }
                if tag >> 3 == 0 {
                    return FirstId::Unexpected;
                }
                cursor.pos = end;
            } else if cursor.skip(tag, &[]).is_none() {
                return if matches!(tag & 7, WIRE_VARINT | WIRE_FIXED64 | WIRE_FIXED32) {
                    more(0)
                } else {
                    FirstId::Unexpected
                };
            }
            continue;
        }
        // The first group: its length, then its first field.
        let first = (|| {
            let group_len = cursor.varint()?;
            let kind = cursor.varint()?;
            let message_len = cursor.varint()?;
            let field = cursor.varint()?;
            Some((group_len, kind, message_len, field))
        })();
        let Some((group_len, kind, message_len, field)) = first else {
            return more(0);
        };
        if group_len == 0 || message_len == 0 {
            return FirstId::Unexpected;
        }
        return match (kind, field) {
            // DenseNodes { id (packed sint64) ... }
            (0x12, 0x0A) => match cursor.varint() {
                Some(0) => FirstId::Unexpected,
                Some(_) => match cursor.sint64() {
                    Some(id) => FirstId::Found(id),
                    None => more(0),
                },
                None => more(0),
            },
            // Node { id (sint64) ... }
            (0x0A, 0x08) => match cursor.sint64() {
                Some(id) => FirstId::Found(id),
                None => more(0),
            },
            _ => FirstId::Unexpected,
        };
    }
}

/// Outcome of [`RawBlob::decode_block`].
enum BlockDecode {
    /// The caller's `skip` ruled the block out from its string table.
    Skipped,
    Block(PrimitiveBlock),
    Ways(WayBlock),
    /// Not handled here: decode the blob with `osmpbf`.
    Declined,
}

/// The entries of a serialized `PrimitiveBlock`'s string table, in order.
///
/// Only built for a string table this module fully understands, so the
/// entries are exactly what `PrimitiveBlock::raw_stringtable` returns for
/// the parsed block.
pub(crate) struct StringTable<'a> {
    entries: Wire<'a>,
}

impl<'a> StringTable<'a> {
    /// `None` when the block or its string table is not plainly encoded
    /// (malformed, repeated or missing table, unexpected fields).
    fn of_block(block: &'a [u8]) -> Option<Self> {
        let mut cursor = Wire::new(block);
        let mut table = None;
        while !cursor.is_empty() {
            let tag = cursor.varint()?;
            if tag == 0x0A {
                if table.is_some() {
                    // A second occurrence would be merged into the first.
                    return None;
                }
                table = Some(cursor.bytes()?);
            } else {
                cursor.skip(tag, &[1])?;
            }
        }
        let table = table?;
        // Check the whole table once so iteration cannot stop half way.
        let mut entries = Wire::new(table);
        while !entries.is_empty() {
            if entries.varint()? != 0x0A {
                return None;
            }
            entries.bytes()?;
        }
        Some(Self {
            entries: Wire::new(table),
        })
    }
}

impl<'a> Iterator for StringTable<'a> {
    type Item = &'a [u8];

    fn next(&mut self) -> Option<&'a [u8]> {
        if self.entries.is_empty() {
            return None;
        }
        self.entries.varint()?;
        self.entries.bytes()
    }
}

/// Room kept in front of an inflated block for the frame that hands it to
/// `osmpbf` (see [`InflateScratch::parse_block`]): 4 length bytes, a
/// `BlobHeader` of at most 15 bytes and at most 6 bytes of `Blob` framing.
const FRAME_HEADROOM: usize = 32;

/// Inflate state and output buffer, reused across blocks. The inflated
/// block starts `FRAME_HEADROOM` bytes into the buffer.
pub(crate) struct InflateScratch {
    one_shot: libdeflater::Decompressor,
    streaming: Decompress,
    buffer: Vec<u8>,
    /// The start of a block, for [`RawBlob::first_node_id`].
    prefix: Vec<u8>,
    /// A block without some of its ways, laid out like `buffer`, and one
    /// group of it ([`InflateScratch::parse_reduced_block`]).
    reduced: Vec<u8>,
    reduced_group: Vec<u8>,
    /// The index of a block of ways ([`InflateScratch::index_way_block`]),
    /// between two such blocks.
    way_index: WayBlockBuffers,
}

impl InflateScratch {
    fn new() -> Self {
        Self {
            one_shot: libdeflater::Decompressor::new(),
            streaming: Decompress::new(true),
            buffer: Vec::new(),
            prefix: Vec::new(),
            reduced: Vec::new(),
            reduced_group: Vec::new(),
            way_index: WayBlockBuffers::default(),
        }
    }

    /// The block [`inflate_zlib`] left in this scratch, given its length.
    pub(crate) fn block(&self, len: usize) -> Option<&[u8]> {
        self.buffer
            .get(FRAME_HEADROOM..FRAME_HEADROOM.checked_add(len)?)
    }

    /// Parse the inflated block of `len` bytes with `osmpbf`.
    ///
    /// `osmpbf` builds a `PrimitiveBlock` only from a blob it has read
    /// itself, so the block is presented to it as an uncompressed blob: the
    /// frame of one (length, `BlobHeader`, `Blob` with a `raw` field) is
    /// written into the headroom in front of the block, and `osmpbf` reads
    /// and parses that. `None` on any error.
    pub(crate) fn parse_block(&mut self, len: usize) -> Option<PrimitiveBlock> {
        parse_framed(&mut self.buffer, len)
    }

    /// [`Self::parse_block`] without the ways `reduce` rules out
    /// ([`wayblock::reduce_block`]). A block the reduction declines or
    /// leaves unchanged is parsed as it is.
    fn parse_reduced_block(
        &mut self,
        len: usize,
        reduce: WayReduction<'_>,
    ) -> Option<PrimitiveBlock> {
        let block = self
            .buffer
            .get(FRAME_HEADROOM..FRAME_HEADROOM.checked_add(len)?)?;
        if let Some(block) =
            parse_reduced_into(block, reduce, &mut self.reduced, &mut self.reduced_group)
        {
            return Some(block);
        }
        parse_framed(&mut self.buffer, len)
    }

    /// Index the inflated block of `len` bytes as a block of ways
    /// ([`wayblock::index_way_block`]). The [`WayBlock`] takes the buffer
    /// the block was inflated into, and [`recycle_way_block`] brings it
    /// back. `None`, with the block still in place, when the block is to be
    /// parsed instead.
    fn index_way_block(
        &mut self,
        len: usize,
        reduce: Option<WayReduction<'_>>,
    ) -> Option<WayBlock> {
        let mut index = std::mem::take(&mut self.way_index);
        index.clear_index();
        let indexed = self
            .block(len)
            .and_then(|block| wayblock::index_way_block(block, FRAME_HEADROOM, reduce, &mut index));
        match indexed {
            Some(date_granularity) => {
                index.data = std::mem::take(&mut self.buffer);
                Some(WayBlock::new(index, date_granularity))
            }
            None => {
                self.way_index = index;
                None
            }
        }
    }

    /// Parse `block` without the ways `reduce` rules out; `None` when the
    /// reduction declines it or leaves it unchanged, and on any error.
    fn parse_reduced(&mut self, block: &[u8], reduce: WayReduction<'_>) -> Option<PrimitiveBlock> {
        parse_reduced_into(block, reduce, &mut self.reduced, &mut self.reduced_group)
    }
}

fn parse_reduced_into(
    block: &[u8],
    reduce: WayReduction<'_>,
    reduced: &mut Vec<u8>,
    group: &mut Vec<u8>,
) -> Option<PrimitiveBlock> {
    reduced.clear();
    reduced.resize(FRAME_HEADROOM, 0);
    if wayblock::reduce_block(block, reduce, reduced, group)? != wayblock::Reduced::Rewritten {
        return None;
    }
    // What the reduced block cannot be parsed from, the whole one decides.
    let len = reduced.len() - FRAME_HEADROOM;
    parse_framed(reduced, len)
}

/// Parse with `osmpbf` the serialized block of `len` bytes that starts
/// `FRAME_HEADROOM` bytes into `buffer`; the headroom is overwritten.
fn parse_framed(buffer: &mut [u8], len: usize) -> Option<PrimitiveBlock> {
    {
        let end = FRAME_HEADROOM.checked_add(len)?;
        if end > buffer.len() || len >= MAX_BLOB_MESSAGE_SIZE {
            return None;
        }
        let mut prefix = [0u8; FRAME_HEADROOM];
        let mut at = 4;
        // BlobHeader: type = "OSMData", datasize = size of the Blob message.
        let mut blob_framing = [0u8; 8];
        blob_framing[0] = 0x0A;
        let blob_framing_len = 1 + put_varint(&mut blob_framing[1..], len as u64);
        prefix[at] = 0x0A;
        prefix[at + 1] = 7;
        prefix[at + 2..at + 9].copy_from_slice(b"OSMData");
        prefix[at + 9] = 0x18;
        at += 10;
        at += put_varint(&mut prefix[at..], (blob_framing_len + len) as u64);
        let header_len = u32::try_from(at - 4).ok()?;
        prefix[..4].copy_from_slice(&header_len.to_be_bytes());
        // Blob: raw = the block.
        prefix[at..at + blob_framing_len].copy_from_slice(&blob_framing[..blob_framing_len]);
        at += blob_framing_len;

        let start = FRAME_HEADROOM - at;
        buffer[start..FRAME_HEADROOM].copy_from_slice(&prefix[..at]);
        let frame = &buffer[start..end];
        let blob = BlobReader::new(Cursor::new(frame)).next()?.ok()?;
        blob.to_primitiveblock().ok()
    }
}

/// Write `value` as a varint at the start of `out`; returns its length.
/// `out` must hold the encoding (at most 10 bytes).
fn put_varint(out: &mut [u8], mut value: u64) -> usize {
    let mut len = 0;
    while value >= 0x80 {
        out[len] = (value as u8) | 0x80;
        value >>= 7;
        len += 1;
    }
    out[len] = value as u8;
    len + 1
}

thread_local! {
    /// Per-thread inflate state and output buffer, reused across blocks.
    static INFLATE: RefCell<InflateScratch> = RefCell::new(InflateScratch::new());
}

/// Give the buffers of a [`WayBlock`] that has been processed back to this
/// thread, for the next block it inflates and the next it indexes.
pub(crate) fn recycle_way_block(block: WayBlock) {
    let mut buffers = block.into_buffers();
    // Not while the thread is shutting down, and not from inside a decode.
    let _ = INFLATE.try_with(|cell| {
        let Ok(mut scratch) = cell.try_borrow_mut() else {
            return;
        };
        let data = std::mem::take(&mut buffers.data);
        if data.capacity() > scratch.buffer.capacity() {
            scratch.buffer = data;
        }
        let kept = &scratch.way_index;
        if buffers.refs.capacity() + buffers.ways.capacity() + buffers.strings.capacity()
            > kept.refs.capacity() + kept.ways.capacity() + kept.strings.capacity()
        {
            scratch.way_index = buffers;
        }
    });
}

/// Inflate a zlib stream into `scratch` and return the length of the result,
/// which [`InflateScratch::block`] then gives access to. `None` on any error
/// and on output at or beyond `osmpbf`'s message size limit.
///
/// This is the one place that chooses the inflate backend. A blob that
/// states its uncompressed size (they all do in practice) is inflated in one
/// shot by libdeflate, which is markedly faster than a streaming inflater
/// and verifies the stream's checksum just the same. Without a usable size,
/// or if that attempt fails for any reason (including a size that turns out
/// too small), the stream goes through flate2 as before.
pub(crate) fn inflate_zlib(
    data: &[u8],
    raw_size: Option<u64>,
    scratch: &mut InflateScratch,
) -> Option<usize> {
    let size = raw_size
        .and_then(|size| usize::try_from(size).ok())
        .filter(|size| (1..MAX_BLOB_MESSAGE_SIZE).contains(size));
    if let Some(size) = size {
        let end = FRAME_HEADROOM + size;
        if scratch.buffer.len() < end {
            scratch.buffer.resize(end, 0);
        }
        if let Ok(len) = scratch
            .one_shot
            .zlib_decompress(data, &mut scratch.buffer[FRAME_HEADROOM..end])
        {
            return Some(len);
        }
    }
    inflate_streaming(data, size, &mut scratch.streaming, &mut scratch.buffer)?;
    Some(scratch.buffer.len() - FRAME_HEADROOM)
}

/// Inflate a zlib stream of unknown size with flate2, appending to the
/// first `FRAME_HEADROOM` bytes of `out`. `None` on any error, on a stream
/// that does not end, and on output at or beyond `osmpbf`'s message size
/// limit.
fn inflate_streaming(
    data: &[u8],
    size_hint: Option<usize>,
    inflater: &mut Decompress,
    out: &mut Vec<u8>,
) -> Option<()> {
    inflater.reset(true);
    out.resize(FRAME_HEADROOM, 0);
    let hint = size_hint.unwrap_or(0);
    // A little slack lets the stream trailer be consumed in the same call.
    out.reserve(hint.max(64 * 1024) + 64);
    loop {
        let consumed = usize::try_from(inflater.total_in()).ok()?;
        let produced = out.len();
        let input = data.get(consumed..)?;
        match inflater
            .decompress_vec(input, out, FlushDecompress::None)
            .ok()?
        {
            Status::StreamEnd => break,
            Status::Ok | Status::BufError => {
                if out.len() - FRAME_HEADROOM >= MAX_BLOB_MESSAGE_SIZE {
                    return None;
                }
                if out.len() == out.capacity() {
                    out.reserve(out.capacity().max(64 * 1024));
                } else if out.len() == produced
                    && usize::try_from(inflater.total_in()).ok()? == consumed
                {
                    // No progress with room to spare: truncated stream.
                    return None;
                }
            }
        }
    }
    if out.len() - FRAME_HEADROOM >= MAX_BLOB_MESSAGE_SIZE {
        return None;
    }
    Some(())
}

enum Payload<'a> {
    Raw(&'a [u8]),
    Zlib {
        data: &'a [u8],
        raw_size: Option<u64>,
    },
}

/// Parse a `Blob` message that holds exactly one `raw` or `zlib_data` field.
fn blob_payload(body: &[u8]) -> Option<Payload<'_>> {
    let mut cursor = Wire::new(body);
    let mut raw = None;
    let mut zlib = None;
    let mut raw_size = None;
    let mut data_fields = 0;
    while !cursor.is_empty() {
        match cursor.varint()? {
            0x0A => {
                raw = Some(cursor.bytes()?);
                data_fields += 1;
            }
            0x10 => {
                let size = cursor.varint()?;
                // int32: a negative or oversized value is osmpbf's business.
                if size > i32::MAX as u64 {
                    return None;
                }
                raw_size = Some(size);
            }
            0x1A => {
                zlib = Some(cursor.bytes()?);
                data_fields += 1;
            }
            // lzma, bzip2, lz4, zstd, unknown fields.
            _ => return None,
        }
    }
    if data_fields != 1 {
        return None;
    }
    match (raw, zlib) {
        (Some(bytes), None) => Some(Payload::Raw(bytes)),
        (None, Some(data)) => Some(Payload::Zlib { data, raw_size }),
        _ => None,
    }
}

/// Forward-only reader over protobuf wire data. `None` always means "leave
/// this to osmpbf".
struct Wire<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Wire<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    #[inline(always)]
    fn is_empty(&self) -> bool {
        self.pos >= self.buf.len()
    }

    #[inline(always)]
    fn varint(&mut self) -> Option<u64> {
        let first = *self.buf.get(self.pos)?;
        if first < 0x80 {
            self.pos += 1;
            return Some(u64::from(first));
        }
        self.varint_slow()
    }

    #[inline]
    fn varint_slow(&mut self) -> Option<u64> {
        let mut value = 0u64;
        for index in 0..10 {
            let byte = *self.buf.get(self.pos + index)?;
            if index == 9 && byte > 1 {
                // Does not fit 64 bits.
                return None;
            }
            value |= u64::from(byte & 0x7f) << (7 * index);
            if byte < 0x80 {
                self.pos += index + 1;
                return Some(value);
            }
        }
        None
    }

    #[inline(always)]
    fn sint64(&mut self) -> Option<i64> {
        self.varint().map(unzigzag)
    }

    #[inline]
    fn bytes(&mut self) -> Option<&'a [u8]> {
        let len = usize::try_from(self.varint()?).ok()?;
        let end = self.pos.checked_add(len)?;
        let bytes = self.buf.get(self.pos..end)?;
        self.pos = end;
        Some(bytes)
    }

    /// Skip the value of a field this module does not read. `known` lists
    /// the field numbers the caller reads itself: seeing one of them here
    /// means it arrived with an unexpected wire type.
    #[inline]
    fn skip(&mut self, tag: u64, known: &[u64]) -> Option<()> {
        let field = tag >> 3;
        if field == 0 || tag > u64::from(u32::MAX) || known.contains(&field) {
            return None;
        }
        match tag & 7 {
            WIRE_VARINT => {
                self.varint()?;
            }
            WIRE_FIXED64 => self.advance(8)?,
            WIRE_LEN => {
                self.bytes()?;
            }
            WIRE_FIXED32 => self.advance(4)?,
            // Groups and invalid wire types.
            _ => return None,
        }
        Some(())
    }

    fn advance(&mut self, len: usize) -> Option<()> {
        let end = self.pos.checked_add(len)?;
        if end > self.buf.len() {
            return None;
        }
        self.pos = end;
        Some(())
    }
}

#[inline(always)]
fn unzigzag(value: u64) -> i64 {
    ((value >> 1) as i64) ^ -((value & 1) as i64)
}

/// What a pass wants out of a block.
trait NodeVisitor {
    /// Whether `lat`/`lon` have to be decoded at all.
    const COORDINATES: bool;
    fn start(&mut self, granularity: i64, lat_offset: i64, lon_offset: i64);
    /// `lat`/`lon` are the block's raw (granularity-scaled) values.
    fn node(&mut self, id: i64, lat: i64, lon: i64);
}

/// Hands each node to `visit` as `(id, lat, lon)` in the node caches' units
/// of 1e-7 degrees, computed from the block's integers without going
/// through `f64`.
struct Coordinates<'f, F> {
    visit: &'f mut F,
    /// How the block's raw values become fixed-point values; see
    /// [`Coordinates::start`].
    exact: bool,
    step: i64,
    lat_base: i64,
    lon_base: i64,
}

impl<'f, F> Coordinates<'f, F> {
    fn new(visit: &'f mut F) -> Self {
        Self {
            visit,
            exact: true,
            step: 1,
            lat_base: 0,
            lon_base: 0,
        }
    }
}

impl<F: FnMut(i64, i32, i32)> NodeVisitor for Coordinates<'_, F> {
    const COORDINATES: bool = true;

    fn start(&mut self, granularity: i64, lat_offset: i64, lon_offset: i64) {
        // A coordinate is `offset + granularity * raw` nanodegrees. When all
        // three are multiples of 100 (the default is 100, 0, 0) that is
        // `offset / 100 + granularity / 100 * raw` in units of 1e-7 degrees,
        // exactly. Otherwise the nanodegrees are rounded to the nearest
        // 1e-7, and the run says so once. Decided per block, not per node.
        self.exact =
            !crate::storage::block_is_finer_than_cache(granularity, lat_offset, lon_offset);
        if self.exact {
            self.step = granularity / 100;
            self.lat_base = lat_offset / 100;
            self.lon_base = lon_offset / 100;
        } else {
            self.step = granularity;
            self.lat_base = lat_offset;
            self.lon_base = lon_offset;
            crate::storage::warn_finer_than_cache();
        }
    }

    #[inline(always)]
    fn node(&mut self, id: i64, lat: i64, lon: i64) {
        // Wrapping, as osmpbf's release build computes its nanodegrees: a
        // value that overflows is not a coordinate. What does not fit the
        // cache's 32 bits saturates.
        let lat = self.lat_base.wrapping_add(self.step.wrapping_mul(lat));
        let lon = self.lon_base.wrapping_add(self.step.wrapping_mul(lon));
        let (lat, lon) = if self.exact {
            (
                crate::storage::saturate_fixed(lat),
                crate::storage::saturate_fixed(lon),
            )
        } else {
            (
                crate::storage::nanodegrees_to_fixed(lat),
                crate::storage::nanodegrees_to_fixed(lon),
            )
        };
        (self.visit)(id, lat, lon);
    }
}

struct IdsOnly<'f, F> {
    visit: &'f mut F,
}

impl<F: FnMut(i64)> NodeVisitor for IdsOnly<'_, F> {
    const COORDINATES: bool = false;

    fn start(&mut self, _granularity: i64, _lat_offset: i64, _lon_offset: i64) {}

    #[inline(always)]
    fn node(&mut self, id: i64, _lat: i64, _lon: i64) {
        (self.visit)(id);
    }
}

/// Walk a serialized `PrimitiveBlock`.
fn walk_block<V: NodeVisitor>(
    block: &[u8],
    need_ways: bool,
    visitor: &mut V,
) -> Option<BlockSummary> {
    // The scalar fields usually follow the groups, so find them first. This
    // only hops over the top-level fields.
    let mut granularity = 100i64;
    let mut lat_offset = 0i64;
    let mut lon_offset = 0i64;
    let mut has_stringtable = false;
    let mut cursor = Wire::new(block);
    while !cursor.is_empty() {
        match cursor.varint()? {
            0x0A => {
                cursor.bytes()?;
                has_stringtable = true;
            }
            0x12 => {
                cursor.bytes()?;
            }
            // granularity and date_granularity are int32: osmpbf rejects
            // values outside that range.
            0x88 => granularity = i64::from(i32::try_from(cursor.varint()? as i64).ok()?),
            0x90 => {
                i32::try_from(cursor.varint()? as i64).ok()?;
            }
            0x98 => lat_offset = cursor.varint()? as i64,
            0xA0 => lon_offset = cursor.varint()? as i64,
            tag => cursor.skip(tag, &[1, 2, 17, 18, 19, 20])?,
        }
    }
    if !has_stringtable {
        // A required field: osmpbf reports the block as invalid.
        return None;
    }
    visitor.start(granularity, lat_offset, lon_offset);

    let mut summary = BlockSummary::default();
    let mut cursor = Wire::new(block);
    while !cursor.is_empty() {
        let tag = cursor.varint()?;
        if tag == 0x12 {
            walk_group(cursor.bytes()?, need_ways, visitor, &mut summary)?;
        } else {
            cursor.skip(tag, &[])?;
        }
    }
    Some(summary)
}

fn walk_group<V: NodeVisitor>(
    group: &[u8],
    need_ways: bool,
    visitor: &mut V,
    summary: &mut BlockSummary,
) -> Option<()> {
    let mut dense: Option<&[u8]> = None;
    let mut plain_nodes = false;
    let mut cursor = Wire::new(group);
    while !cursor.is_empty() {
        match cursor.varint()? {
            0x0A => {
                if dense.is_some() {
                    // Plain and dense nodes in one group: osmpbf's two
                    // iteration APIs order them differently, so the caller's
                    // own osmpbf path has to decide.
                    return None;
                }
                plain_nodes = true;
                plain_node(cursor.bytes()?, visitor)?;
                summary.nodes += 1;
            }
            0x12 => {
                if dense.is_some() || plain_nodes {
                    // Two DenseNodes messages are merged by protobuf; for
                    // dense after plain nodes see above.
                    return None;
                }
                dense = Some(cursor.bytes()?);
            }
            0x1A => {
                if need_ways {
                    return None;
                }
                summary.has_ways = true;
                cursor.bytes()?;
            }
            0x22 | 0x2A => {
                cursor.bytes()?;
            }
            tag => cursor.skip(tag, &[1, 2, 3, 4, 5])?,
        }
    }
    if let Some(dense) = dense {
        summary.nodes += dense_nodes(dense, visitor)?;
    }
    Some(())
}

fn plain_node<V: NodeVisitor>(node: &[u8], visitor: &mut V) -> Option<()> {
    let (mut id, mut lat, mut lon) = (None, None, None);
    let mut cursor = Wire::new(node);
    while !cursor.is_empty() {
        match cursor.varint()? {
            0x08 => id = Some(cursor.sint64()?),
            0x40 => lat = Some(cursor.sint64()?),
            0x48 => lon = Some(cursor.sint64()?),
            tag => cursor.skip(tag, &[1, 8, 9])?,
        }
    }
    // All three are required fields.
    visitor.node(id?, lat?, lon?);
    Some(())
}

/// Decode a `DenseNodes` message; returns the number of nodes.
fn dense_nodes<V: NodeVisitor>(dense: &[u8], visitor: &mut V) -> Option<u64> {
    let (mut ids, mut lats, mut lons) = (None, None, None);
    let mut cursor = Wire::new(dense);
    while !cursor.is_empty() {
        let tag = cursor.varint()?;
        let slot = match tag {
            0x0A => &mut ids,
            0x42 => &mut lats,
            0x4A => &mut lons,
            // DenseInfo, keys_vals, and anything unpacked or unknown.
            _ => {
                cursor.skip(tag, &[1, 8, 9])?;
                continue;
            }
        };
        if slot.is_some() {
            // A repeated packed field: protobuf concatenates the parts.
            return None;
        }
        *slot = Some(cursor.bytes()?);
    }
    let ids = ids.unwrap_or(&[]);
    let lats = lats.unwrap_or(&[]);
    let lons = lons.unwrap_or(&[]);

    let mut count = 0u64;
    let mut id = 0i64;
    let mut id_cursor = Wire::new(ids);
    if V::COORDINATES {
        let (mut lat, mut lon) = (0i64, 0i64);
        let mut lat_cursor = Wire::new(lats);
        let mut lon_cursor = Wire::new(lons);
        while !id_cursor.is_empty() {
            id = id.wrapping_add(id_cursor.sint64()?);
            lat = lat.wrapping_add(lat_cursor.sint64()?);
            lon = lon.wrapping_add(lon_cursor.sint64()?);
            visitor.node(id, lat, lon);
            count += 1;
        }
        // osmpbf stops at the shortest array; arrays of different lengths
        // are odd enough to leave to it.
        if !lat_cursor.is_empty() || !lon_cursor.is_empty() {
            return None;
        }
    } else {
        while !id_cursor.is_empty() {
            id = id.wrapping_add(id_cursor.sint64()?);
            visitor.node(id, 0, 0);
            count += 1;
        }
        if varint_count(lats)? != count || varint_count(lons)? != count {
            return None;
        }
    }
    Some(count)
}

/// See [`RawBlob::element_kinds`].
fn block_element_kinds(block: &[u8]) -> Option<(bool, bool, bool)> {
    let (mut nodes, mut ways, mut relations) = (false, false, false);
    let mut has_stringtable = false;
    let mut cursor = Wire::new(block);
    while !cursor.is_empty() {
        match cursor.varint()? {
            0x0A => {
                cursor.bytes()?;
                has_stringtable = true;
            }
            0x12 => {
                let mut group = Wire::new(cursor.bytes()?);
                while !group.is_empty() {
                    match group.varint()? {
                        0x0A => {
                            group.bytes()?;
                            nodes = true;
                        }
                        0x12 => nodes |= dense_has_nodes(group.bytes()?)?,
                        0x1A => {
                            group.bytes()?;
                            ways = true;
                        }
                        0x22 => {
                            group.bytes()?;
                            relations = true;
                        }
                        0x2A => {
                            group.bytes()?;
                        }
                        tag => group.skip(tag, &[1, 2, 3, 4, 5])?,
                    }
                }
            }
            // The scalar fields, with the wire type they must have.
            0x88 | 0x90 | 0x98 | 0xA0 => {
                cursor.varint()?;
            }
            tag => cursor.skip(tag, &[1, 2, 17, 18, 19, 20])?,
        }
    }
    // A required field: osmpbf reports the block as invalid.
    has_stringtable.then_some((nodes, ways, relations))
}

/// Whether a `DenseNodes` message holds a node. `None` when its three arrays
/// are not plainly all empty or all non-empty.
fn dense_has_nodes(dense: &[u8]) -> Option<bool> {
    let (mut ids, mut lats, mut lons) = (false, false, false);
    let mut cursor = Wire::new(dense);
    while !cursor.is_empty() {
        let tag = cursor.varint()?;
        let slot = match tag {
            0x0A => &mut ids,
            0x42 => &mut lats,
            0x4A => &mut lons,
            _ => {
                cursor.skip(tag, &[1, 8, 9])?;
                continue;
            }
        };
        *slot |= !cursor.bytes()?.is_empty();
    }
    (ids == lats && ids == lons).then_some(ids)
}

/// Number of varints in a packed field, without decoding them. `None` when
/// the data ends inside a varint.
fn varint_count(packed: &[u8]) -> Option<u64> {
    if packed.last().is_some_and(|last| *last >= 0x80) {
        return None;
    }
    Some(packed.iter().filter(|byte| **byte < 0x80).count() as u64)
}

enum Source {
    Raw {
        reader: BufReader<File>,
        /// File offset of the next frame.
        position: u64,
    },
    /// The raw reader met something it does not handle; `osmpbf` reads the
    /// rest of the file from the start of that frame.
    Osmpbf(BlobReader<BufReader<File>>),
    Done,
}

/// The blobs of a file or of a block range of it, in file order, as raw
/// frames. Stands in for `osmpbf::BlobReader` in the node passes; `Send`, so
/// usable with `par_bridge()`.
pub(crate) struct NodeBlobs {
    source: Source,
    /// Number of blobs still to yield, when reading a block range.
    remaining: Option<usize>,
}

impl NodeBlobs {
    /// Every blob of the file.
    pub(crate) fn from_path(path: &Path) -> osmpbf::Result<Self> {
        let file = File::open(path)?;
        Ok(Self {
            source: Source::Raw {
                reader: BufReader::new(file),
                position: 0,
            },
            remaining: None,
        })
    }

    /// The blobs of the given data blocks of an indexed file.
    pub(crate) fn from_section(index: &SectionIndex, blocks: Range<usize>) -> Result<Self> {
        let bytes = index.byte_range(&blocks)?;
        let path = index.path();
        let mut file = File::open(path)
            .with_context(|| format!("Section index: failed to open {}", path.display()))?;
        file.seek(SeekFrom::Start(bytes.start))
            .context("Section index: failed to seek to section start")?;
        Ok(Self {
            source: Source::Raw {
                reader: BufReader::new(file),
                position: bytes.start,
            },
            remaining: Some(blocks.len()),
        })
    }

    /// The one blob that starts at byte `offset` of the file.
    pub(crate) fn at_offset(path: &Path, offset: u64) -> Result<Self> {
        let mut file = File::open(path)
            .with_context(|| format!("Section index: failed to open {}", path.display()))?;
        file.seek(SeekFrom::Start(offset))
            .context("Section index: failed to seek to a data block")?;
        Ok(Self {
            source: Source::Raw {
                reader: BufReader::new(file),
                position: offset,
            },
            remaining: Some(1),
        })
    }

    /// The given block range of an indexed file, or the whole file.
    pub(crate) fn open(
        path: &Path,
        section: Option<(&SectionIndex, Range<usize>)>,
    ) -> Result<Self> {
        match section {
            Some((index, blocks)) => Self::from_section(index, blocks),
            None => Ok(Self::from_path(path)?),
        }
    }
}

/// The blobs of the given block ranges of an indexed file, each with its
/// data block index, read by the workers themselves: every task opens the
/// file and reads a short run of consecutive blocks, so no single thread
/// feeds the others. The raw-frame counterpart of [`SectionIndex::par_blobs`];
/// blobs arrive in no particular order.
pub(crate) fn par_node_blobs<'a>(
    index: &'a SectionIndex,
    ranges: &[Range<usize>],
) -> impl ParallelIterator<Item = Result<(usize, NodeBlob)>> + 'a {
    par_chunks(ranges)
        .into_par_iter()
        .flat_map_iter(move |chunk| {
            let first = chunk.start;
            match NodeBlobs::from_section(index, chunk) {
                Ok(blobs) => Either::Left(
                    blobs
                        .enumerate()
                        .map(move |(i, blob)| Ok((first + i, blob?))),
                ),
                Err(error) => Either::Right(std::iter::once(Err(error))),
            }
        })
}

enum Frame {
    Blob(RawBlob),
    /// Clean end of input (also a file ending inside the 4-byte length,
    /// which `osmpbf` treats the same way).
    End,
    /// Not something the raw reader handles.
    Unexpected,
}

fn read_frame(reader: &mut BufReader<File>) -> Frame {
    let mut prefix = [0u8; 4];
    if let Err(error) = reader.read_exact(&mut prefix) {
        return if error.kind() == std::io::ErrorKind::UnexpectedEof {
            Frame::End
        } else {
            Frame::Unexpected
        };
    }
    let header_size = u64::from(u32::from_be_bytes(prefix));
    if header_size >= MAX_BLOB_HEADER_SIZE {
        return Frame::Unexpected;
    }
    let header_size = header_size as usize;
    let mut frame = Vec::with_capacity(4 + header_size + 64 * 1024);
    frame.extend_from_slice(&prefix);
    frame.resize(4 + header_size, 0);
    if reader.read_exact(&mut frame[4..]).is_err() {
        return Frame::Unexpected;
    }
    let Some((is_data, data_size)) = blob_header(&frame[4..]) else {
        return Frame::Unexpected;
    };
    let body_start = frame.len();
    frame.resize(body_start + data_size, 0);
    if reader.read_exact(&mut frame[body_start..]).is_err() {
        return Frame::Unexpected;
    }
    Frame::Blob(RawBlob {
        frame,
        body_start,
        is_data,
    })
}

/// Parse a `BlobHeader`: whether it announces a data (not header) blob, and
/// the size of the blob that follows.
pub(crate) fn blob_header(header: &[u8]) -> Option<(bool, usize)> {
    let mut cursor = Wire::new(header);
    let mut is_data = None;
    let mut data_size = None;
    while !cursor.is_empty() {
        match cursor.varint()? {
            0x0A => {
                is_data = Some(match cursor.bytes()? {
                    b"OSMData" => true,
                    b"OSMHeader" => false,
                    _ => return None,
                })
            }
            0x12 => {
                cursor.bytes()?;
            }
            0x18 => {
                let size = cursor.varint()?;
                if size > MAX_RAW_BLOB_SIZE {
                    // Includes negative int32 values.
                    return None;
                }
                data_size = Some(size as usize);
            }
            _ => return None,
        }
    }
    Some((is_data?, data_size?))
}

impl Iterator for NodeBlobs {
    type Item = osmpbf::Result<NodeBlob>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == Some(0) {
            return None;
        }
        let item = loop {
            match std::mem::replace(&mut self.source, Source::Done) {
                Source::Done => return None,
                Source::Osmpbf(mut reader) => {
                    let item = reader.next();
                    self.source = Source::Osmpbf(reader);
                    break item?.map(NodeBlob::Osmpbf);
                }
                Source::Raw {
                    mut reader,
                    position,
                } => match read_frame(&mut reader) {
                    Frame::End => return None,
                    Frame::Blob(blob) => {
                        self.source = Source::Raw {
                            reader,
                            position: position + blob.frame.len() as u64,
                        };
                        break Ok(NodeBlob::Raw(blob));
                    }
                    Frame::Unexpected => {
                        // Replay this frame, and everything after it,
                        // through osmpbf so it decides what is an error.
                        if let Err(error) = reader.seek(SeekFrom::Start(position)) {
                            return Some(Err(error.into()));
                        }
                        self.source = Source::Osmpbf(BlobReader::new(reader));
                    }
                },
            }
        };
        if let Some(remaining) = &mut self.remaining {
            *remaining -= 1;
        }
        Some(item)
    }
}

#[path = "wayblock.rs"]
mod wayblock;

pub(crate) use wayblock::{collect_member_ways, WayReduction, WayScan, WayScanRequest};

#[cfg(test)]
#[path = "nodeblock_tests.rs"]
mod tests;
