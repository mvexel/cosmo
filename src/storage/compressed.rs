//! Compressed block layout of the persisted node cache file (layout kind 3).
//!
//! The 16-byte-per-node sparse layout spends 64 bits on an ID that is almost
//! always its predecessor plus one and 64 bits on coordinates that are close
//! to their neighbours'. This layout stores nodes in blocks of a fixed node
//! count, bit-packed, behind a block index that is searched in the mapping.
//! Lookups return exactly the coordinates the sparse layout returns.
//!
//! # File layout
//!
//! All integers are little-endian; bit fields are packed LSB-first.
//!
//! ```text
//! 0             header, 4096 bytes (see `persisted`), with the extension below
//! 4096          DATA: blocks back to back, byte-aligned, `data_len` bytes,
//!               then at least 8 zero bytes, zero-padded to a multiple of 4096
//! index_offset  INDEX: `block_count + 1` entries of 16 bytes
//!               { first node ID of the block: u64, byte offset in DATA: u64 };
//!               the last entry is a sentinel { u64::MAX, data_len }
//! top_offset    TOP: ceil(block_count / top_stride) entries of 8 bytes: the
//!               first node ID of blocks 0, top_stride, 2 * top_stride, ...
//! ```
//!
//! Header extension (the bytes the sparse layout leaves zero):
//!
//! | Offset | Size | Field |
//! |---|---|---|
//! | 160 | 4 | block codec (`1` = frame of reference, `2` = delta miniblocks) |
//! | 164 | 4 | block size: nodes per block (every block but the last is full) |
//! | 168 | 8 | block count |
//! | 176 | 8 | min node ID (`0` when there are no nodes) |
//! | 184 | 8 | `data_len` |
//! | 192 | 8 | `index_offset` (from the start of the file) |
//! | 200 | 8 | INDEX length in bytes |
//! | 208 | 8 | `top_offset` (from the start of the file) |
//! | 216 | 8 | TOP length in bytes |
//! | 224 | 4 | `top_stride` (`256`: one group of index entries is one 4 KiB page) |
//! | 228 | 4 | index entry size (`16`) |
//! | 232 | 24 | zero |
//! | 256 | 32 | SHA-256 of header bytes 0..256 |
//!
//! Header field "payload length" covers DATA, padding, INDEX and TOP, so the
//! file is still exactly header + payload. Every section offset and length is
//! a function of the node count, block size, stride and `data_len`; a header
//! that disagrees with that function is rejected.
//!
//! # Codec 1: frame of reference
//!
//! A block of `m` nodes (`first` = its first node ID, from the index):
//!
//! ```text
//! min_lon: i32, min_lat: i32, w_lon: u8, w_lat: u8, id_mode: u8      11 bytes
//! IDs, by id_mode:
//!   0        nothing: node k has ID first + k
//!   1..=64   (ID[k] - first) for k = 1..m-1, each id_mode bits, padded to a byte
//!   255      span: u16 = last ID - first, then a bitmap of span + 1 bits
//!            (bit d set: first + d is present), padded to a byte
//! coordinates: for k = 0..m-1: (lon[k] - min_lon) in w_lon bits, then
//!              (lat[k] - min_lat) in w_lat bits; padded to a byte
//! ```
//!
//! A lookup finds the ordinal `k` directly (mode 0), by binary search (packed)
//! or by a population count (bitmap), then reads two fields at a computed bit
//! position. Nothing is decoded sequentially.
//!
//! # Codec 2: delta miniblocks
//!
//! ```text
//! lon[0]: i32, lat[0]: i32                                             8 bytes
//! for each group of up to 8 of the remaining m-1 nodes:
//!   w_id: 6 bits (63 means 64), w_lon: 6 bits, w_lat: 6 bits
//!   per node: (ID[k] - ID[k-1] - 1) in w_id bits,
//!             zigzag(lon[k] - lon[k-1]) in w_lon bits,
//!             zigzag(lat[k] - lat[k-1]) in w_lat bits
//! padded to a byte
//! ```
//!
//! A lookup decodes from the start of the block until it reaches the ID. (A
//! per-thread memo of the last decoded block was tried and measured: no gain
//! for lookups in way order, a loss for scattered ones; it was removed.)
//!
//! # What is and is not checked
//!
//! Opening validates the extension checksum, that the section geometry is the
//! one the counts imply, the first and last index entries, the first TOP entry
//! and that the minimum and maximum node IDs resolve: O(1). Block bytes are
//! not read at open. A lookup bounds-checks everything it reads from the file,
//! and a block that contradicts the index or its own header (offsets out of
//! order or out of range, a length other than the one its header implies, an
//! unknown ID mode, an over-wide field, an ID or coordinate overflow) marks the
//! reader corrupt and answers "not found"; the caller fails the run afterwards
//! (`check_integrity`). Flipped bits inside an ID or coordinate field are not
//! detectable, exactly as in the sparse layout.
//!
//! Node IDs must be strictly increasing (the sparse layout tolerates equal
//! neighbours); any `u64` ID and any `i32` coordinate pair is representable.

use anyhow::{anyhow, Context, Result};
use rayon::prelude::*;
use sha2::{Digest, Sha256};
use std::fs::File;
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use tempfile::NamedTempFile;

use super::persisted::{
    array_at, create_temp_sibling, publish, sibling_dir, u32_at, u64_at, Header, InputIdentity,
    NodeCacheInfo, NodeCacheLayout, PersistedNodeCacheWriter, HEADER_LEN,
};
use crate::failure;

pub(super) const LAYOUT_COMPRESSED: u32 = 3;
/// Nodes per block unless the builder is told otherwise.
pub const DEFAULT_BLOCK_SIZE: u32 = 64;
/// Largest supported block size. Keeps a bitmap span within its `u16`.
pub const MAX_BLOCK_SIZE: u32 = 1024;

const EXT_CHECKED_LEN: usize = 256;
const SECTION_ALIGN: u64 = 4096;
/// Zero bytes after the last block, so a field can be read with one 8-byte load.
const DATA_SLACK: u64 = 8;
const INDEX_ENTRY_SIZE: u64 = 16;
const TOP_STRIDE: u32 = 256;
const MAX_TOP_STRIDE: u32 = 1 << 16;
const FOR_HEADER_LEN: usize = 11;
const DELTA_HEADER_LEN: usize = 8;
const ID_MODE_BITMAP: u8 = 255;
const MINIBLOCK: usize = 8;

/// How the nodes of a block are encoded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Codec {
    /// Frame of reference: direct access inside a block.
    For,
    /// Deltas in miniblocks of 8: smaller, decoded from the block start.
    Delta,
}

impl Codec {
    pub fn name(self) -> &'static str {
        match self {
            Codec::For => "for",
            Codec::Delta => "delta",
        }
    }

    fn id(self) -> u32 {
        match self {
            Codec::For => 1,
            Codec::Delta => 2,
        }
    }

    fn from_id(id: u32) -> Option<Self> {
        match id {
            1 => Some(Codec::For),
            2 => Some(Codec::Delta),
            _ => None,
        }
    }
}

/// `(lon, lat)` fixed-point pair as the sparse layout packs it.
#[inline]
pub(super) fn pack_fixed(lon: i32, lat: i32) -> i64 {
    ((lon as i64) << 32) | ((lat as i64) & 0xFFFF_FFFF)
}

#[inline]
pub(super) fn unpack_fixed(packed: i64) -> (i32, i32) {
    ((packed >> 32) as i32, packed as i32)
}

/// Section geometry of a compressed file: the header extension.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Geometry {
    pub(super) codec: Codec,
    pub(super) block_size: u32,
    block_count: u64,
    min_node_id: u64,
    data_len: u64,
    index_offset: u64,
    index_len: u64,
    top_offset: u64,
    top_len: u64,
    top_stride: u32,
}

impl Geometry {
    /// The one geometry a file with these counts has. `None` on overflow.
    fn derive(
        codec: Codec,
        block_size: u32,
        top_stride: u32,
        node_count: u64,
        min_node_id: u64,
        data_len: u64,
    ) -> Option<Self> {
        let block_count = node_count.div_ceil(block_size as u64);
        let index_offset = (HEADER_LEN as u64)
            .checked_add(data_len)?
            .checked_add(DATA_SLACK)?
            .checked_next_multiple_of(SECTION_ALIGN)?;
        let index_len = block_count.checked_add(1)?.checked_mul(INDEX_ENTRY_SIZE)?;
        let top_offset = index_offset.checked_add(index_len)?;
        let top_len = block_count.div_ceil(top_stride as u64).checked_mul(8)?;
        top_offset.checked_add(top_len)?;
        Some(Self {
            codec,
            block_size,
            block_count,
            min_node_id,
            data_len,
            index_offset,
            index_len,
            top_offset,
            top_len,
            top_stride,
        })
    }

    pub(super) fn payload_len(&self) -> u64 {
        self.top_offset + self.top_len - HEADER_LEN as u64
    }

    pub(super) fn encode_into(&self, out: &mut [u8; HEADER_LEN]) {
        out[160..164].copy_from_slice(&self.codec.id().to_le_bytes());
        out[164..168].copy_from_slice(&self.block_size.to_le_bytes());
        out[168..176].copy_from_slice(&self.block_count.to_le_bytes());
        out[176..184].copy_from_slice(&self.min_node_id.to_le_bytes());
        out[184..192].copy_from_slice(&self.data_len.to_le_bytes());
        out[192..200].copy_from_slice(&self.index_offset.to_le_bytes());
        out[200..208].copy_from_slice(&self.index_len.to_le_bytes());
        out[208..216].copy_from_slice(&self.top_offset.to_le_bytes());
        out[216..224].copy_from_slice(&self.top_len.to_le_bytes());
        out[224..228].copy_from_slice(&self.top_stride.to_le_bytes());
        out[228..232].copy_from_slice(&(INDEX_ENTRY_SIZE as u32).to_le_bytes());
        let checksum: [u8; 32] = Sha256::digest(&out[..EXT_CHECKED_LEN]).into();
        out[EXT_CHECKED_LEN..EXT_CHECKED_LEN + 32].copy_from_slice(&checksum);
    }

    /// Decode the extension of a header whose base fields were already
    /// validated, and check it against the counts in those fields.
    pub(super) fn decode(
        bytes: &[u8; HEADER_LEN],
        node_count: u64,
        payload_len: u64,
    ) -> Result<Self> {
        let checksum: [u8; 32] = Sha256::digest(&bytes[..EXT_CHECKED_LEN]).into();
        if bytes[EXT_CHECKED_LEN..EXT_CHECKED_LEN + 32] != checksum {
            return Err(anyhow!(
                "header checksum mismatch (corrupt compressed layout header)"
            ));
        }
        let codec_id = u32_at(bytes, 160);
        let codec = Codec::from_id(codec_id)
            .ok_or_else(|| anyhow!("unsupported node cache block codec {codec_id}"))?;
        let block_size = u32_at(bytes, 164);
        let top_stride = u32_at(bytes, 224);
        let entry_size = u32_at(bytes, 228);
        if !(1..=MAX_BLOCK_SIZE).contains(&block_size)
            || !(1..=MAX_TOP_STRIDE).contains(&top_stride)
            || entry_size as u64 != INDEX_ENTRY_SIZE
        {
            return Err(anyhow!(
                "unsupported node cache geometry (block size {block_size}, index stride {top_stride}, index entry {entry_size} bytes)"
            ));
        }
        let found = Self {
            codec,
            block_size,
            block_count: u64_at(bytes, 168),
            min_node_id: u64_at(bytes, 176),
            data_len: u64_at(bytes, 184),
            index_offset: u64_at(bytes, 192),
            index_len: u64_at(bytes, 200),
            top_offset: u64_at(bytes, 208),
            top_len: u64_at(bytes, 216),
            top_stride,
        };
        let expected = Self::derive(
            codec,
            block_size,
            top_stride,
            node_count,
            found.min_node_id,
            found.data_len,
        );
        if expected.as_ref() != Some(&found)
            || found.payload_len() != payload_len
            || (node_count == 0 && (found.data_len != 0 || found.min_node_id != 0))
        {
            return Err(anyhow!(
                "inconsistent header: the block sections do not match {node_count} nodes in a {payload_len}-byte payload"
            ));
        }
        Ok(found)
    }
}

// ---------------------------------------------------------------------------
// Bit packing

#[inline]
fn bit_len(value: u64) -> u32 {
    64 - value.leading_zeros()
}

#[inline]
fn mask(width: u32) -> u64 {
    if width >= 64 {
        u64::MAX
    } else {
        (1u64 << width) - 1
    }
}

#[inline]
fn zigzag(value: i64) -> u64 {
    ((value << 1) ^ (value >> 63)) as u64
}

#[inline]
fn unzigzag(value: u64) -> i64 {
    ((value >> 1) as i64) ^ -((value & 1) as i64)
}

struct BitWriter<'a> {
    out: &'a mut Vec<u8>,
    acc: u64,
    filled: u32,
}

impl<'a> BitWriter<'a> {
    fn new(out: &'a mut Vec<u8>) -> Self {
        Self {
            out,
            acc: 0,
            filled: 0,
        }
    }

    /// Append the low `width` (at most 64) bits of `value`.
    #[inline]
    fn put(&mut self, value: u64, width: u32) {
        if width > 32 {
            self.put_short(value & 0xFFFF_FFFF, 32);
            self.put_short((value >> 32) & mask(width - 32), width - 32);
        } else {
            self.put_short(value & mask(width), width);
        }
    }

    /// `width` at most 32, `value` already masked. Fewer than 32 bits are
    /// pending between calls, so the accumulator never overflows.
    #[inline]
    fn put_short(&mut self, value: u64, width: u32) {
        self.acc |= value << self.filled;
        self.filled += width;
        if self.filled >= 32 {
            self.out.extend_from_slice(&(self.acc as u32).to_le_bytes());
            self.acc >>= 32;
            self.filled -= 32;
        }
    }

    /// Pad with zero bits to a byte boundary.
    fn finish(mut self) {
        while self.filled > 0 {
            self.out.push(self.acc as u8);
            self.acc >>= 8;
            self.filled = self.filled.saturating_sub(8);
        }
    }
}

/// A block or index that contradicts itself; see the module documentation.
#[derive(Debug)]
struct Corrupt;

type Checked<T> = std::result::Result<T, Corrupt>;

#[inline(always)]
fn load64(data: &[u8], byte: usize) -> Checked<u64> {
    match data.get(byte..byte.wrapping_add(8)) {
        Some(chunk) => Ok(u64::from_le_bytes(array_at(chunk, 0))),
        None => Err(Corrupt),
    }
}

/// `width` at most 56.
#[inline(always)]
fn read_bits(data: &[u8], bit: usize, width: u32) -> Checked<u64> {
    Ok((load64(data, bit >> 3)? >> (bit & 7)) & mask(width))
}

/// `width` at most 64.
#[inline(always)]
fn read_bits_wide(data: &[u8], bit: usize, width: u32) -> Checked<u64> {
    if width <= 56 {
        read_bits(data, bit, width)
    } else {
        let low = read_bits(data, bit, 32)?;
        let high = read_bits(data, bit + 32, width - 32)?;
        Ok(low | (high << 32))
    }
}

// ---------------------------------------------------------------------------
// Block encoders. `ids` is non-empty and strictly increasing.

fn encode_for(ids: &[u64], lons: &[i32], lats: &[i32], out: &mut Vec<u8>) {
    let count = ids.len();
    let first = ids[0];
    let span = ids[count - 1] - first;
    let min_lon = lons.iter().copied().min().unwrap_or(0);
    let min_lat = lats.iter().copied().min().unwrap_or(0);
    let lon_offset = |lon: i32| (lon as i64 - min_lon as i64) as u64;
    let lat_offset = |lat: i32| (lat as i64 - min_lat as i64) as u64;
    let w_lon = bit_len(lons.iter().fold(0, |all, &lon| all | lon_offset(lon)));
    let w_lat = bit_len(lats.iter().fold(0, |all, &lat| all | lat_offset(lat)));

    let w_id = bit_len(span);
    let packed_bits = (count as u64 - 1) * w_id as u64;
    let bitmap_bits = span.saturating_add(1 + 16);
    let id_mode = if span == count as u64 - 1 {
        0
    } else if span <= u16::MAX as u64 && bitmap_bits < packed_bits {
        ID_MODE_BITMAP
    } else {
        w_id as u8
    };

    out.extend_from_slice(&min_lon.to_le_bytes());
    out.extend_from_slice(&min_lat.to_le_bytes());
    out.extend_from_slice(&[w_lon as u8, w_lat as u8, id_mode]);
    match id_mode {
        0 => {}
        ID_MODE_BITMAP => {
            out.extend_from_slice(&(span as u16).to_le_bytes());
            let start = out.len();
            out.resize(start + span as usize / 8 + 1, 0);
            for &id in ids {
                let bit = (id - first) as usize;
                out[start + bit / 8] |= 1 << (bit % 8);
            }
        }
        _ => {
            let mut bits = BitWriter::new(out);
            for &id in &ids[1..] {
                bits.put(id - first, w_id);
            }
            bits.finish();
        }
    }
    let mut bits = BitWriter::new(out);
    for (&lon, &lat) in lons.iter().zip(lats) {
        bits.put(lon_offset(lon), w_lon);
        bits.put(lat_offset(lat), w_lat);
    }
    bits.finish();
}

/// Width code of an ID gap column: 6 bits, where 63 stands for 64.
fn id_width_code(width: u32) -> u32 {
    width.min(63)
}

fn id_width_from_code(code: u32) -> u32 {
    if code == 63 {
        64
    } else {
        code
    }
}

fn encode_delta(ids: &[u64], lons: &[i32], lats: &[i32], out: &mut Vec<u8>) {
    out.extend_from_slice(&lons[0].to_le_bytes());
    out.extend_from_slice(&lats[0].to_le_bytes());
    let gap = |k: usize| ids[k] - ids[k - 1] - 1;
    let dlon = |k: usize| zigzag(lons[k] as i64 - lons[k - 1] as i64);
    let dlat = |k: usize| zigzag(lats[k] as i64 - lats[k - 1] as i64);
    let mut bits = BitWriter::new(out);
    let mut start = 1;
    while start < ids.len() {
        let end = (start + MINIBLOCK).min(ids.len());
        let (mut all_id, mut all_lon, mut all_lat) = (0u64, 0u64, 0u64);
        for k in start..end {
            all_id |= gap(k);
            all_lon |= dlon(k);
            all_lat |= dlat(k);
        }
        let w_id = id_width_from_code(id_width_code(bit_len(all_id)));
        let (w_lon, w_lat) = (bit_len(all_lon), bit_len(all_lat));
        bits.put(
            (id_width_code(w_id) | (w_lon << 6) | (w_lat << 12)) as u64,
            18,
        );
        for k in start..end {
            bits.put(gap(k), w_id);
            bits.put(dlon(k), w_lon);
            bits.put(dlat(k), w_lat);
        }
        start = end;
    }
    bits.finish();
}

/// Whole frame-of-reference blocks encoded away from the writer, by the
/// thread that decoded their nodes; see [`encode_blocks`].
pub struct EncodedBlocks {
    /// What the writer's pending node count, modulo the block size, was
    /// taken to be. The blocks are only the writer's blocks if it is.
    pub(super) phase: usize,
    /// Nodes of the batch before the first encoded block.
    pub(super) head: usize,
    /// First node ID and encoded length of each block, in order.
    blocks: Vec<(u64, u32)>,
    /// The encoded blocks, one after the other.
    bytes: Vec<u8>,
    block_size: usize,
}

impl EncodedBlocks {
    /// Number of nodes in the encoded blocks.
    pub(super) fn nodes(&self) -> usize {
        self.blocks.len() * self.block_size
    }
}

/// Encode the whole blocks of `nodes` (`(id, packed coordinates)`, a batch
/// about to be appended to a [`BlockWriter`] of the frame-of-reference
/// codec) for a writer that has `phase` nodes pending, modulo `block_size`,
/// when the batch arrives.
///
/// The first `block_size - phase` nodes complete the writer's pending block
/// and are left to it, as are the nodes after the last whole block and
/// always the last node of the batch (a repeated ID in the next batch
/// replaces it). `None` when no whole block remains or the IDs do not
/// strictly increase: the writer then takes every node itself.
///
/// The bytes are what the writer produces for the same nodes: a block is a
/// function of its nodes alone.
pub(super) fn encode_blocks(
    nodes: &[(u64, i64)],
    phase: usize,
    block_size: usize,
) -> Option<EncodedBlocks> {
    if block_size == 0 || phase >= block_size {
        return None;
    }
    let head = (block_size - phase) % block_size;
    let count = nodes.len().checked_sub(head + 1)? / block_size;
    if count == 0 || !nodes.windows(2).all(|pair| pair[0].0 < pair[1].0) {
        return None;
    }
    let mut ids = Vec::with_capacity(block_size);
    let mut lons = Vec::with_capacity(block_size);
    let mut lats = Vec::with_capacity(block_size);
    let mut blocks = Vec::with_capacity(count);
    // A block of 64 nodes of an extract is around 400 bytes.
    let mut bytes = Vec::with_capacity(count * block_size * 7);
    for block in nodes[head..head + count * block_size].chunks_exact(block_size) {
        ids.clear();
        lons.clear();
        lats.clear();
        for &(id, packed) in block {
            let (lon, lat) = unpack_fixed(packed);
            ids.push(id);
            lons.push(lon);
            lats.push(lat);
        }
        let start = bytes.len();
        encode_for(&ids, &lons, &lats, &mut bytes);
        blocks.push((ids[0], u32::try_from(bytes.len() - start).ok()?));
    }
    Some(EncodedBlocks {
        phase,
        head,
        blocks,
        bytes,
        block_size,
    })
}

// ---------------------------------------------------------------------------
// Writer

/// Writes the DATA, INDEX and TOP sections of a compressed file behind a
/// 4096-byte header slot. Memory use is one block plus 8 bytes per
/// `256 * block_size` nodes; the block index is spooled to a second file and
/// appended at the end. Shared by the persisted cache file and the per-run
/// `compact` node cache; neither the header nor the ordering policy is its
/// business.
pub(super) struct BlockWriter {
    data: BufWriter<NamedTempFile>,
    index: BufWriter<File>,
    top: Vec<u64>,
    codec: Codec,
    block_size: usize,
    ids: Vec<u64>,
    lons: Vec<i32>,
    lats: Vec<i32>,
    block: Vec<u8>,
    data_len: u64,
    count: u64,
    block_count: u64,
    min_id: u64,
}

/// The finished sections of a compressed file; the header slot is untouched.
pub(super) struct WrittenBlocks {
    pub(super) file: BufWriter<NamedTempFile>,
    pub(super) geometry: Geometry,
    pub(super) node_count: u64,
    pub(super) max_node_id: u64,
}

fn write_failed(error: std::io::Error) -> anyhow::Error {
    failure::environment(anyhow::Error::new(error).context("Cannot write node cache file"))
}

impl BlockWriter {
    /// `data` must be positioned right after its header slot; `index` is an
    /// empty scratch file.
    pub(super) fn new(
        data: BufWriter<NamedTempFile>,
        index: File,
        codec: Codec,
        block_size: u32,
    ) -> Self {
        let block_size = block_size as usize;
        Self {
            data,
            index: BufWriter::with_capacity(1 << 16, index),
            top: Vec::new(),
            codec,
            block_size,
            ids: Vec::with_capacity(block_size),
            lons: Vec::with_capacity(block_size),
            lats: Vec::with_capacity(block_size),
            block: Vec::new(),
            data_len: 0,
            count: 0,
            block_count: 0,
            min_id: 0,
        }
    }

    /// The node appended last. It is still buffered: a full block is written
    /// only when the next node arrives, so [`Self::replace_last`] can reach it.
    #[inline]
    pub(super) fn last_id(&self) -> Option<u64> {
        self.ids.last().copied()
    }

    /// Append one node. The caller guarantees `id` is above [`Self::last_id`].
    #[inline]
    pub(super) fn push(&mut self, id: u64, lon: i32, lat: i32) -> Result<()> {
        if self.ids.len() == self.block_size {
            self.flush_block()?;
        }
        if self.count == 0 {
            self.min_id = id;
        }
        self.count += 1;
        self.ids.push(id);
        self.lons.push(lon);
        self.lats.push(lat);
        Ok(())
    }

    /// Overwrite the coordinates of the node appended last, if there is one.
    #[inline]
    pub(super) fn replace_last(&mut self, lon: i32, lat: i32) {
        if let (Some(last_lon), Some(last_lat)) = (self.lons.last_mut(), self.lats.last_mut()) {
            *last_lon = lon;
            *last_lat = lat;
        }
    }

    fn flush_block(&mut self) -> Result<()> {
        let mut block = std::mem::take(&mut self.block);
        block.clear();
        match self.codec {
            Codec::For => encode_for(&self.ids, &self.lons, &self.lats, &mut block),
            Codec::Delta => encode_delta(&self.ids, &self.lons, &self.lats, &mut block),
        }
        let written = self.write_block(self.ids[0], &block);
        self.block = block;
        self.ids.clear();
        self.lons.clear();
        self.lats.clear();
        written
    }

    /// Append one encoded block, whose first node is `first_id`, to DATA and
    /// its entry to the block index.
    fn write_block(&mut self, first_id: u64, block: &[u8]) -> Result<()> {
        let mut entry = [0u8; INDEX_ENTRY_SIZE as usize];
        entry[0..8].copy_from_slice(&first_id.to_le_bytes());
        entry[8..16].copy_from_slice(&self.data_len.to_le_bytes());
        self.index.write_all(&entry).map_err(write_failed)?;
        if self.block_count % TOP_STRIDE as u64 == 0 {
            self.top.push(first_id);
        }
        self.data.write_all(block).map_err(write_failed)?;
        self.data_len += block.len() as u64;
        self.block_count += 1;
        Ok(())
    }

    /// Number of nodes appended but not yet written as a block: at most the
    /// block size, and at least one once a node has been appended with
    /// [`Self::push`].
    #[inline]
    pub(super) fn pending(&self) -> usize {
        self.ids.len()
    }

    /// Whether `encoded` holds blocks as this writer would encode them.
    pub(super) fn takes(&self, encoded: &EncodedBlocks) -> bool {
        self.codec == Codec::For && self.block_size == encoded.block_size
    }

    /// Append the blocks of `encoded` as they are: the same as a
    /// [`Self::push`] for each of their nodes, in order.
    ///
    /// The caller guarantees that [`Self::takes`] holds, that the pending
    /// nodes are none or exactly one block, that the IDs in `encoded` are
    /// above [`Self::last_id`], and that it appends at least one more node
    /// with `push` afterwards (so that `last_id` names the last node again).
    pub(super) fn append_encoded(&mut self, encoded: &EncodedBlocks) -> Result<()> {
        if !self.ids.is_empty() {
            self.flush_block()?;
        }
        let mut start = 0;
        for &(first_id, len) in &encoded.blocks {
            let end = start + len as usize;
            if self.count == 0 {
                self.min_id = first_id;
            }
            self.write_block(first_id, &encoded.bytes[start..end])?;
            self.count += self.block_size as u64;
            start = end;
        }
        Ok(())
    }

    /// Write the last block, the padding, INDEX and TOP.
    pub(super) fn finish(mut self) -> Result<WrittenBlocks> {
        let max_node_id = self.last_id().unwrap_or(0);
        if !self.ids.is_empty() {
            self.flush_block()?;
        }
        let geometry = Geometry::derive(
            self.codec,
            self.block_size as u32,
            TOP_STRIDE,
            self.count,
            self.min_id,
            self.data_len,
        )
        .context("Node cache file is too large to describe")
        .map_err(failure::environment)?;

        let padding = geometry.index_offset - HEADER_LEN as u64 - self.data_len;
        let mut data = self.data;
        std::io::copy(&mut std::io::repeat(0).take(padding), &mut data).map_err(write_failed)?;
        let mut index = self
            .index
            .into_inner()
            .map_err(|error| write_failed(error.into_error()))?;
        index.seek(SeekFrom::Start(0)).map_err(write_failed)?;
        let copied = std::io::copy(&mut index, &mut data).map_err(write_failed)?;
        if copied != self.block_count * INDEX_ENTRY_SIZE {
            return Err(failure::environment(anyhow!(
                "Cannot write node cache file: the block index spool is {copied} bytes, expected {}",
                self.block_count * INDEX_ENTRY_SIZE
            )));
        }
        drop(index);
        data.write_all(&u64::MAX.to_le_bytes())
            .and_then(|_| data.write_all(&self.data_len.to_le_bytes()))
            .map_err(write_failed)?;
        for first_id in &self.top {
            data.write_all(&first_id.to_le_bytes())
                .map_err(write_failed)?;
        }
        Ok(WrittenBlocks {
            file: data,
            geometry,
            node_count: self.count,
            max_node_id,
        })
    }
}

/// Writes a compressed cache file next to its destination and publishes it
/// atomically, like [`PersistedNodeCacheWriter`]. The block index is spooled
/// to a second, unnamed temporary file in the same directory.
pub struct CompressedNodeCacheWriter {
    blocks: BlockWriter,
    destination: PathBuf,
    last_id: Option<u64>,
}

impl CompressedNodeCacheWriter {
    pub fn create(destination: &Path, codec: Codec, block_size: u32) -> Result<Self> {
        if !(1..=MAX_BLOCK_SIZE).contains(&block_size) {
            return Err(failure::input(anyhow!(
                "Node cache block size must be between 1 and {MAX_BLOCK_SIZE}, got {block_size}"
            )));
        }
        let data = create_temp_sibling(destination)?;
        let parent = sibling_dir(destination);
        let index = tempfile::tempfile_in(parent)
            .with_context(|| {
                format!(
                    "Cannot create node cache temporary file in {} (the directory must exist and be writable)",
                    parent.display()
                )
            })
            .map_err(failure::environment)?;
        Ok(Self {
            blocks: BlockWriter::new(data, index, codec, block_size),
            destination: destination.to_path_buf(),
            last_id: None,
        })
    }

    /// Append one node. IDs must strictly increase.
    #[inline]
    pub fn put_packed(&mut self, id: u64, packed: i64) -> Result<()> {
        match self.last_id {
            Some(last) if id < last => {
                return Err(failure::input(anyhow!(
                    "Node IDs are out of order; a node cache file needs an input sorted by type then id (run `osmium sort`)"
                )));
            }
            Some(last) if id == last => {
                return Err(failure::input(anyhow!(
                    "Node ID {id} occurs more than once; the compressed node cache layout needs strictly increasing node IDs"
                )));
            }
            _ => {}
        }
        self.last_id = Some(id);
        let (lon, lat) = unpack_fixed(packed);
        self.blocks.push(id, lon, lat)
    }

    /// Append the index, write the header, sync, and publish under the
    /// destination name.
    pub fn finish(
        self,
        input: InputIdentity,
        input_sha256: Option<[u8; 32]>,
    ) -> Result<NodeCacheInfo> {
        let written = self.blocks.finish()?;
        let header = Header {
            node_count: written.node_count,
            max_node_id: written.max_node_id,
            payload_len: written.geometry.payload_len(),
            input,
            input_sha256,
            compressed: Some(written.geometry),
        };
        publish(written.file, &header, &self.destination)
    }
}

/// Builds a cache file in either layout.
pub enum NodeCacheBuilder {
    Sparse(PersistedNodeCacheWriter),
    Compressed(Box<CompressedNodeCacheWriter>),
}

impl NodeCacheBuilder {
    pub fn create(destination: &Path, layout: NodeCacheLayout) -> Result<Self> {
        Ok(match layout {
            NodeCacheLayout::Sparse => Self::Sparse(PersistedNodeCacheWriter::create(destination)?),
            NodeCacheLayout::Compressed { codec, block_size } => Self::Compressed(Box::new(
                CompressedNodeCacheWriter::create(destination, codec, block_size)?,
            )),
        })
    }

    /// Append one node.
    #[cfg(test)]
    pub fn put_packed(&mut self, id: u64, packed: i64) -> Result<()> {
        self.put_packed_batch(&[(id, packed)])
    }

    /// Append the nodes of one input block in order, coordinates packed as
    /// [`super::persisted::pack_entry_coords`] does. Each layout applies its
    /// own ordering rule to every node, exactly as it does one at a time.
    pub fn put_packed_batch(&mut self, entries: &[(u64, i64)]) -> Result<()> {
        match self {
            Self::Sparse(writer) => writer.put_packed_batch(entries),
            Self::Compressed(writer) => entries
                .iter()
                .try_for_each(|&(id, packed)| writer.put_packed(id, packed)),
        }
    }

    pub fn finish(
        self,
        input: InputIdentity,
        input_sha256: Option<[u8; 32]>,
    ) -> Result<NodeCacheInfo> {
        match self {
            Self::Sparse(writer) => writer.finish(input, input_sha256),
            Self::Compressed(writer) => writer.finish(input, input_sha256),
        }
    }
}

// ---------------------------------------------------------------------------
// Reader

/// Lookup state of a compressed file. The mapping itself stays with the
/// owning store and is passed to every call; all section ranges below were
/// validated against its length at open.
pub(super) struct CompressedReader {
    codec: Codec,
    block_size: usize,
    block_count: usize,
    last_block_len: usize,
    min_id: u64,
    max_id: u64,
    /// The blocks and the zero bytes that follow them.
    data: Range<usize>,
    data_len: usize,
    index: Range<usize>,
    top: Range<usize>,
    top_stride: usize,
    corrupt: AtomicBool,
}

/// One block as the index describes it.
#[derive(Clone, Copy)]
struct BlockRef {
    first_id: u64,
    /// Byte range within the data section.
    start: usize,
    end: usize,
    /// Number of nodes.
    len: usize,
}

/// The block the last lookup of a thread landed in, as
/// [`CompressedReader::get_hinted`] keeps it between lookups.
#[derive(Clone, Copy)]
pub(in crate::storage) struct BlockHint {
    number: usize,
    block: BlockRef,
    /// First node ID of the block after this one; `u64::MAX` for the last
    /// block. The block holds exactly the stored IDs in `first_id..upper`.
    upper: u64,
}

impl CompressedReader {
    pub(super) fn open(
        bytes: &[u8],
        geometry: &Geometry,
        node_count: u64,
        max_node_id: u64,
    ) -> Result<Self> {
        let too_large = || anyhow!("too large to map on this platform");
        let size = |value: u64| usize::try_from(value).map_err(|_| too_large());
        let data_start = HEADER_LEN;
        let data_len = size(geometry.data_len)?;
        let index_start = size(geometry.index_offset)?;
        let top_start = size(geometry.top_offset)?;
        let top_end = size(geometry.top_offset + geometry.top_len)?;
        // `Geometry::decode` established the order of the sections; the file
        // length was checked against header + payload by the caller.
        if top_end != bytes.len() || data_start + data_len + DATA_SLACK as usize > index_start {
            return Err(anyhow!(
                "inconsistent header: block sections exceed the file"
            ));
        }
        let block_count = size(geometry.block_count)?;
        let block_size = geometry.block_size as usize;
        let last_block_len = match node_count % geometry.block_size as u64 {
            0 => block_size,
            partial => partial as usize,
        };
        let reader = Self {
            codec: geometry.codec,
            block_size,
            block_count,
            last_block_len,
            min_id: geometry.min_node_id,
            max_id: max_node_id,
            data: data_start..data_start + data_len + DATA_SLACK as usize,
            data_len,
            index: index_start..top_start,
            top: top_start..top_end,
            top_stride: geometry.top_stride as usize,
            corrupt: AtomicBool::new(false),
        };
        reader.check_boundaries(bytes).map_err(|reason| {
            anyhow!(
                "corrupt payload: {reason} (node IDs {}..{max_node_id} per the header)",
                geometry.min_node_id
            )
        })?;
        Ok(reader)
    }

    /// The O(1) part of payload validation: the ends of every section.
    fn check_boundaries(&self, bytes: &[u8]) -> std::result::Result<(), &'static str> {
        let index = &bytes[self.index.clone()];
        let sentinel = self.block_count * INDEX_ENTRY_SIZE as usize;
        if u64_at(index, sentinel) != u64::MAX
            || u64_at(index, sentinel + 8) != self.data_len as u64
        {
            return Err("the block index does not end where the header says");
        }
        if self.block_count == 0 {
            return Ok(());
        }
        if self.min_id > self.max_id {
            return Err("the minimum node ID exceeds the maximum");
        }
        let last = sentinel - INDEX_ENTRY_SIZE as usize;
        let top = &bytes[self.top.clone()];
        let last_top = top.len() - 8;
        if u64_at(index, 0) != self.min_id
            || u64_at(index, 8) != 0
            || u64_at(top, 0) != self.min_id
            || u64_at(index, last) > self.max_id
            || u64_at(top, last_top)
                != u64_at(
                    index,
                    (last_top / 8) * self.top_stride * INDEX_ENTRY_SIZE as usize,
                )
        {
            return Err("the block index contradicts the header");
        }
        for id in [self.min_id, self.max_id] {
            if !matches!(self.lookup(bytes, id), Ok(Some(_))) {
                return Err("a boundary node ID cannot be found in its block");
            }
        }
        Ok(())
    }

    /// Full verification: decode every block and check it against the block
    /// index, its neighbours and the header. The error names the block.
    ///
    /// After this passes, every stored node ID is known to be found by the
    /// lookup code (frame of reference: each ID is looked up; delta: the last
    /// ID of each block, which makes the lookup decode the whole block), IDs
    /// strictly increase through the file, every block has exactly the length
    /// and node count the header implies, and INDEX, TOP, the sentinel and
    /// the zero bytes after the data are as the writer makes them.
    pub(super) fn verify_blocks(&self, bytes: &[u8]) -> std::result::Result<(), String> {
        let index = &bytes[self.index.clone()];
        let top = &bytes[self.top.clone()];
        let data = &bytes[self.data.clone()];
        let entry_size = INDEX_ENTRY_SIZE as usize;
        let sentinel = self.block_count * entry_size;
        if u64_at(index, sentinel) != u64::MAX
            || u64_at(index, sentinel + 8) != self.data_len as u64
        {
            return Err("block index: the sentinel entry is wrong".to_owned());
        }
        if bytes[HEADER_LEN + self.data_len..self.index.start]
            .iter()
            .any(|&byte| byte != 0)
        {
            return Err("the padding after the last block is not zero".to_owned());
        }
        if self.block_count == 0 {
            return Ok(());
        }
        if u64_at(index, 8) != 0 {
            return Err("block 0: it does not start at the beginning of the data".to_owned());
        }
        for group in 0..top.len() / 8 {
            let block = group * self.top_stride;
            if u64_at(top, group * 8) != u64_at(index, block * entry_size) {
                return Err(format!(
                    "top index entry {group}: it differs from the first node ID of block {block}"
                ));
            }
        }
        let failed = (0..self.block_count)
            .into_par_iter()
            .with_min_len(256)
            .map_init(Vec::new, |nodes, block| {
                self.verify_block(index, data, block, nodes)
                    .err()
                    .map(|what| format!("block {block}: {what}"))
            })
            .find_map_first(|failed| failed);
        match failed {
            Some(what) => Err(what),
            None => Ok(()),
        }
    }

    fn verify_block(
        &self,
        index: &[u8],
        data: &[u8],
        number: usize,
        nodes: &mut Vec<(u64, i32, i32)>,
    ) -> std::result::Result<(), &'static str> {
        let entry = number * INDEX_ENTRY_SIZE as usize;
        let (start, end) = (u64_at(index, entry + 8), u64_at(index, entry + 24));
        if start > end || end > self.data_len as u64 {
            return Err("its offsets in the block index are out of order or beyond the data");
        }
        let is_last = number + 1 == self.block_count;
        let block = BlockRef {
            first_id: u64_at(index, entry),
            start: start as usize,
            end: end as usize,
            len: if is_last {
                self.last_block_len
            } else {
                self.block_size
            },
        };
        nodes.clear();
        let decoded = match self.codec {
            Codec::For => decode_for(data, &block, nodes),
            Codec::Delta => decode_delta(data, &block, nodes),
        };
        if decoded.is_err() || nodes.len() != block.len {
            return Err("it does not decode to the node count and byte length the index gives it");
        }
        if nodes.windows(2).any(|pair| pair[0].0 >= pair[1].0) {
            return Err("its node IDs are not strictly increasing");
        }
        let last = nodes[nodes.len() - 1];
        if number == 0 && block.first_id != self.min_id {
            return Err("its first node ID is not the header's minimum");
        }
        if is_last {
            if last.0 != self.max_id {
                return Err("its last node ID is not the header's maximum");
            }
        } else if last.0 >= u64_at(index, entry + INDEX_ENTRY_SIZE as usize) {
            return Err("its last node ID is not below the first node ID of the next block");
        }
        // The decoders above are separate from the lookup code; hold the two
        // against each other so that neither can accept what the other does not.
        let agrees = |&(id, lon, lat): &(u64, i32, i32)| {
            let found = match self.codec {
                Codec::For => lookup_for(data, &block, id),
                Codec::Delta => lookup_delta(data, &block, id),
            };
            matches!(found, Ok(Some(coords)) if coords == (lon, lat))
        };
        let consistent = match self.codec {
            Codec::For => nodes.iter().all(agrees),
            Codec::Delta => agrees(&nodes[0]) && agrees(&last),
        };
        if !consistent {
            return Err("a node it stores is not found by a lookup");
        }
        Ok(())
    }

    pub(super) fn is_corrupt(&self) -> bool {
        self.corrupt.load(Ordering::Relaxed)
    }

    /// `(lon, lat)` in 1e-7 degrees. `bytes` is the mapping given to `open`.
    /// The plain lookup: the reference that [`Self::get_hinted`] must match.
    #[cfg(test)]
    pub(super) fn get(&self, bytes: &[u8], id: u64) -> Option<(i32, i32)> {
        if id < self.min_id || id > self.max_id || self.block_count == 0 {
            return None;
        }
        match self.lookup(bytes, id) {
            Ok(found) => found,
            Err(Corrupt) => self.found_corrupt(id),
        }
    }

    /// [`CompressedReader::get`] for a caller that looks up many IDs in a
    /// row and keeps `hint` between its calls (start with `None`).
    ///
    /// The refs of a way are mostly nodes created together, so the block
    /// that answered the last lookup, or the one after it, usually answers
    /// the next one: then the two binary searches of the block index (the
    /// larger part of a lookup, and the part that misses the CPU cache) are
    /// skipped. The answer is the one `get` gives: a block holds exactly the
    /// stored IDs from its first ID up to the next block's first ID, which
    /// is the range the index search selects it for.
    #[inline]
    pub(super) fn get_hinted(
        &self,
        bytes: &[u8],
        id: u64,
        hint: &mut Option<BlockHint>,
    ) -> Option<(i32, i32)> {
        if id < self.min_id || id > self.max_id || self.block_count == 0 {
            return None;
        }
        match self.lookup_hinted(bytes, id, hint) {
            Ok(found) => found,
            Err(Corrupt) => {
                *hint = None;
                self.found_corrupt(id)
            }
        }
    }

    #[cold]
    fn found_corrupt(&self, id: u64) -> Option<(i32, i32)> {
        if !self.corrupt.swap(true, Ordering::Relaxed) {
            tracing::error!(
                "Node cache file is corrupt (found while looking up node {id}); the run will fail"
            );
        }
        None
    }

    #[inline]
    fn lookup(&self, bytes: &[u8], id: u64) -> Checked<Option<(i32, i32)>> {
        let block = self.block_at(bytes, self.locate(bytes, id)?)?.block;
        self.lookup_in(bytes, &block, id)
    }

    #[inline]
    fn lookup_hinted(
        &self,
        bytes: &[u8],
        id: u64,
        hint: &mut Option<BlockHint>,
    ) -> Checked<Option<(i32, i32)>> {
        let located = match *hint {
            Some(last) if last.block.first_id <= id && id < last.upper => last,
            // Past the last block used: try its successor before searching.
            Some(last) if id >= last.upper && last.number + 1 < self.block_count => {
                let next = self.block_at(bytes, last.number + 1)?;
                if id < next.upper {
                    next
                } else {
                    self.block_at(bytes, self.locate(bytes, id)?)?
                }
            }
            _ => self.block_at(bytes, self.locate(bytes, id)?)?,
        };
        *hint = Some(located);
        self.lookup_in(bytes, &located.block, id)
    }

    #[inline]
    fn lookup_in(&self, bytes: &[u8], block: &BlockRef, id: u64) -> Checked<Option<(i32, i32)>> {
        let data = &bytes[self.data.clone()];
        match self.codec {
            Codec::For => lookup_for(data, block, id),
            Codec::Delta => lookup_delta(data, block, id),
        }
    }

    /// The number of the block whose ID range contains `id`;
    /// `min_id <= id <= max_id`.
    #[inline]
    fn locate(&self, bytes: &[u8], id: u64) -> Checked<usize> {
        let top = &bytes[self.top.clone()];
        let (mut low, mut high) = (0, top.len() / 8);
        while low < high {
            let mid = low + (high - low) / 2;
            if u64_at(top, mid * 8) <= id {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        let group = low.checked_sub(1).ok_or(Corrupt)?;

        let index = &bytes[self.index.clone()];
        let group_start = group * self.top_stride;
        let (mut low, mut high) = (
            group_start,
            (group_start + self.top_stride).min(self.block_count),
        );
        while low < high {
            let mid = low + (high - low) / 2;
            if u64_at(index, mid * INDEX_ENTRY_SIZE as usize) <= id {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        let block = low.checked_sub(1).filter(|&block| block >= group_start);
        block.ok_or(Corrupt)
    }

    /// Block `number` (below `block_count`) as the index describes it.
    #[inline]
    fn block_at(&self, bytes: &[u8], number: usize) -> Checked<BlockHint> {
        let index = &bytes[self.index.clone()];
        // Entry `number + 1` exists: the index ends with a sentinel.
        let entry = number * INDEX_ENTRY_SIZE as usize;
        let start = u64_at(index, entry + 8);
        let end = u64_at(index, entry + 24);
        if start > end || end > self.data_len as u64 {
            return Err(Corrupt);
        }
        let is_last = number + 1 == self.block_count;
        Ok(BlockHint {
            number,
            block: BlockRef {
                first_id: u64_at(index, entry),
                start: start as usize,
                end: end as usize,
                len: if is_last {
                    self.last_block_len
                } else {
                    self.block_size
                },
            },
            upper: if is_last {
                u64::MAX
            } else {
                u64_at(index, entry + INDEX_ENTRY_SIZE as usize)
            },
        })
    }
}

fn coordinates(lon: i64, lat: i64) -> Checked<Option<(i32, i32)>> {
    match (i32::try_from(lon), i32::try_from(lat)) {
        (Ok(lon), Ok(lat)) => Ok(Some((lon, lat))),
        _ => Err(Corrupt),
    }
}

/// `data` is the data section plus its trailing zero bytes; `id` is at least
/// `block.first_id`.
#[inline]
fn lookup_for(data: &[u8], block: &BlockRef, id: u64) -> Checked<Option<(i32, i32)>> {
    let header = data
        .get(block.start..block.start + FOR_HEADER_LEN)
        .ok_or(Corrupt)?;
    let min_lon = i32::from_le_bytes(array_at(header, 0));
    let min_lat = i32::from_le_bytes(array_at(header, 4));
    let (w_lon, w_lat, id_mode) = (header[8] as u32, header[9] as u32, header[10]);
    if w_lon > 32 || w_lat > 32 {
        return Err(Corrupt);
    }
    let ids_start = block.start + FOR_HEADER_LEN;
    let target = id - block.first_id;
    let rest = block.len - 1;

    // Size the ID section first, so the block length can be checked against
    // the index before anything inside the block is trusted.
    let (ids_len, span) = match id_mode {
        0 => (0, 0),
        1..=64 => ((rest * id_mode as usize).div_ceil(8), 0),
        ID_MODE_BITMAP => {
            let span = data.get(ids_start..ids_start + 2).ok_or(Corrupt)?;
            let span = u16::from_le_bytes(array_at(span, 0)) as usize;
            (2 + span / 8 + 1, span)
        }
        _ => return Err(Corrupt),
    };
    let coords_start = ids_start + ids_len;
    let entry_bits = (w_lon + w_lat) as usize;
    if coords_start + (block.len * entry_bits).div_ceil(8) != block.end {
        return Err(Corrupt);
    }

    let ordinal = match id_mode {
        0 => {
            if target > rest as u64 {
                return Ok(None);
            }
            target as usize
        }
        ID_MODE_BITMAP => {
            if target > span as u64 {
                return Ok(None);
            }
            let (bitmap, bit) = (ids_start + 2, target as usize);
            let mut rank = 0;
            for word in 0..bit / 64 {
                rank += load64(data, bitmap + word * 8)?.count_ones() as usize;
            }
            let word = load64(data, bitmap + (bit / 64) * 8)?;
            if (word >> (bit % 64)) & 1 == 0 {
                return Ok(None);
            }
            rank += (word & mask((bit % 64) as u32)).count_ones() as usize;
            if rank > rest {
                return Err(Corrupt);
            }
            rank
        }
        _ => {
            if target == 0 {
                0
            } else {
                let width = id_mode as u32;
                let base = ids_start * 8;
                let offset_at =
                    |k: usize| read_bits_wide(data, base + (k - 1) * width as usize, width);
                let (mut low, mut high) = (1, block.len);
                while low < high {
                    let mid = low + (high - low) / 2;
                    if offset_at(mid)? < target {
                        low = mid + 1;
                    } else {
                        high = mid;
                    }
                }
                if low == block.len || offset_at(low)? != target {
                    return Ok(None);
                }
                low
            }
        }
    };

    let bit = coords_start * 8 + ordinal * entry_bits;
    let lon = min_lon as i64 + read_bits(data, bit, w_lon)? as i64;
    let lat = min_lat as i64 + read_bits(data, bit + w_lon as usize, w_lat)? as i64;
    coordinates(lon, lat)
}

#[inline]
fn lookup_delta(data: &[u8], block: &BlockRef, id: u64) -> Checked<Option<(i32, i32)>> {
    let body = block.start + DELTA_HEADER_LEN;
    if body > block.end {
        return Err(Corrupt);
    }
    let header = data.get(block.start..body).ok_or(Corrupt)?;
    let mut lon = i32::from_le_bytes(array_at(header, 0)) as i64;
    let mut lat = i32::from_le_bytes(array_at(header, 4)) as i64;
    let mut current = block.first_id;
    if current == id {
        return coordinates(lon, lat);
    }
    let end_bit = block.end * 8;
    let mut bit = body * 8;
    let mut remaining = block.len - 1;
    while remaining > 0 {
        let count = remaining.min(MINIBLOCK);
        let widths = read_bits(data, bit, 18)? as u32;
        let w_id = id_width_from_code(widths & 63);
        let (w_lon, w_lat) = ((widths >> 6) & 63, (widths >> 12) & 63);
        bit += 18;
        if w_lon > 33 || w_lat > 33 || bit + count * (w_id + w_lon + w_lat) as usize > end_bit {
            return Err(Corrupt);
        }
        for _ in 0..count {
            let gap = read_bits_wide(data, bit, w_id)?;
            bit += w_id as usize;
            current = current
                .checked_add(gap)
                .and_then(|next| next.checked_add(1))
                .ok_or(Corrupt)?;
            lon += unzigzag(read_bits(data, bit, w_lon)?);
            bit += w_lon as usize;
            lat += unzigzag(read_bits(data, bit, w_lat)?);
            bit += w_lat as usize;
            if current >= id {
                return if current == id {
                    coordinates(lon, lat)
                } else {
                    Ok(None)
                };
            }
        }
        remaining -= count;
    }
    if bit.div_ceil(8) != block.end {
        return Err(Corrupt);
    }
    Ok(None)
}

/// Every node of a frame-of-reference block, for full verification.
fn decode_for(data: &[u8], block: &BlockRef, out: &mut Vec<(u64, i32, i32)>) -> Checked<()> {
    let header = data
        .get(block.start..block.start + FOR_HEADER_LEN)
        .ok_or(Corrupt)?;
    let min_lon = i32::from_le_bytes(array_at(header, 0)) as i64;
    let min_lat = i32::from_le_bytes(array_at(header, 4)) as i64;
    let (w_lon, w_lat, id_mode) = (header[8] as u32, header[9] as u32, header[10]);
    if w_lon > 32 || w_lat > 32 {
        return Err(Corrupt);
    }
    let ids_start = block.start + FOR_HEADER_LEN;
    let rest = block.len - 1;
    let mut ids = Vec::with_capacity(block.len);
    let id_at = |offset: u64| block.first_id.checked_add(offset).ok_or(Corrupt);
    let ids_len = match id_mode {
        0 => {
            for k in 0..block.len {
                ids.push(id_at(k as u64)?);
            }
            0
        }
        1..=64 => {
            let width = id_mode as u32;
            ids.push(block.first_id);
            for k in 0..rest {
                let offset = read_bits_wide(data, ids_start * 8 + k * width as usize, width)?;
                ids.push(id_at(offset)?);
            }
            (rest * width as usize).div_ceil(8)
        }
        ID_MODE_BITMAP => {
            let span = data.get(ids_start..ids_start + 2).ok_or(Corrupt)?;
            let span = u16::from_le_bytes(array_at(span, 0)) as usize;
            let bitmap = data
                .get(ids_start + 2..ids_start + 2 + span / 8 + 1)
                .ok_or(Corrupt)?;
            let is_set = |bit: usize| bitmap[bit / 8] >> (bit % 8) & 1 == 1;
            // The span is exactly first..=last, and nothing is set beyond it.
            if !is_set(0) || !is_set(span) || (span + 1..bitmap.len() * 8).any(is_set) {
                return Err(Corrupt);
            }
            for bit in (0..=span).filter(|&bit| is_set(bit)) {
                ids.push(id_at(bit as u64)?);
            }
            bitmap.len() + 2
        }
        _ => return Err(Corrupt),
    };
    let coords_start = ids_start + ids_len;
    let entry_bits = (w_lon + w_lat) as usize;
    if ids.len() != block.len || coords_start + (block.len * entry_bits).div_ceil(8) != block.end {
        return Err(Corrupt);
    }
    for (k, id) in ids.into_iter().enumerate() {
        let bit = coords_start * 8 + k * entry_bits;
        let lon = min_lon + read_bits(data, bit, w_lon)? as i64;
        let lat = min_lat + read_bits(data, bit + w_lon as usize, w_lat)? as i64;
        let (lon, lat) = coordinates(lon, lat)?.ok_or(Corrupt)?;
        out.push((id, lon, lat));
    }
    Ok(())
}

/// Every node of a delta block, for full verification.
fn decode_delta(data: &[u8], block: &BlockRef, out: &mut Vec<(u64, i32, i32)>) -> Checked<()> {
    let body = block.start + DELTA_HEADER_LEN;
    if body > block.end {
        return Err(Corrupt);
    }
    let header = data.get(block.start..body).ok_or(Corrupt)?;
    let mut lon = i32::from_le_bytes(array_at(header, 0)) as i64;
    let mut lat = i32::from_le_bytes(array_at(header, 4)) as i64;
    let mut current = block.first_id;
    out.push((current, lon as i32, lat as i32));
    let end_bit = block.end * 8;
    let mut bit = body * 8;
    let mut remaining = block.len - 1;
    while remaining > 0 {
        let count = remaining.min(MINIBLOCK);
        let widths = read_bits(data, bit, 18)? as u32;
        let w_id = id_width_from_code(widths & 63);
        let (w_lon, w_lat) = ((widths >> 6) & 63, (widths >> 12) & 63);
        bit += 18;
        if w_lon > 33 || w_lat > 33 || bit + count * (w_id + w_lon + w_lat) as usize > end_bit {
            return Err(Corrupt);
        }
        for _ in 0..count {
            let gap = read_bits_wide(data, bit, w_id)?;
            bit += w_id as usize;
            current = current
                .checked_add(gap)
                .and_then(|next| next.checked_add(1))
                .ok_or(Corrupt)?;
            lon += unzigzag(read_bits(data, bit, w_lon)?);
            bit += w_lon as usize;
            lat += unzigzag(read_bits(data, bit, w_lat)?);
            bit += w_lat as usize;
            let (lon, lat) = coordinates(lon, lat)?.ok_or(Corrupt)?;
            out.push((current, lon, lat));
        }
        remaining -= count;
    }
    if bit.div_ceil(8) != block.end {
        return Err(Corrupt);
    }
    Ok(())
}

#[cfg(test)]
#[path = "compressed_tests.rs"]
mod tests;
