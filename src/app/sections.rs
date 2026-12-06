//! Byte-range index of the node, way and relation sections of a sorted PBF.
//!
//! A file whose header declares `Sort.Type_then_ID` stores all nodes, then all
//! ways, then all relations. Passes that need only one element type can then
//! read just that part of the file instead of decompressing all of it.
//!
//! Building the index reads every blob *header* (a few bytes each, bodies are
//! skipped; several threads share the walk, see `section_walk.rs`) and looks
//! into only the O(log n) blobs needed to binary-search the two section
//! boundaries, plus a few spot checks. Looking into a blob means inflating
//! it and reading the field tags of its groups, not building its elements.
//!
//! The index is an optimisation only. [`SectionIndex::build`] returns
//! `Ok(None)` for anything that is not provably a plain sorted file, and
//! callers must then read the whole file as before.

use anyhow::{anyhow, Context, Result};
#[cfg(test)]
use osmpbf::BlobType;
use osmpbf::{Blob, BlobDecode, BlobReader, ByteOffset, HeaderBlock};
#[cfg(test)]
use rayon::iter::Either;
use rayon::prelude::*;
use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::{BufReader, SeekFrom};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::time::Instant;

use super::nodeblock::NodeBlobs;

/// Header feature that declares the type-then-ID ordering.
pub(crate) const SORT_FEATURE: &str = "Sort.Type_then_ID";

/// Read-buffer size for the sequential header walk. A blob header is ~20 bytes and
/// every blob body is skipped with a seek (which discards the buffer), so a
/// large buffer would only read megabytes of blob data that is thrown away.
const WALK_BUFFER_BYTES: usize = 64;

/// Evenly spaced blocks decoded in addition to the binary-search probes, to
/// catch a file whose sort declaration is wrong.
const SPOT_CHECKS: usize = 16;

/// Consecutive blocks one task of [`SectionIndex::par_blobs`] reads through
/// one file handle. Small enough to balance work between threads (a planet
/// has tens of thousands of blocks), large enough to keep reads sequential.
const PAR_CHUNK_BLOCKS: usize = 8;

/// Element types present in one data block, as a bit set.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Kinds(u8);

impl Kinds {
    pub(crate) const NONE: Kinds = Kinds(0);
    pub(crate) const NODE: Kinds = Kinds(1);
    pub(crate) const WAY: Kinds = Kinds(2);
    pub(crate) const RELATION: Kinds = Kinds(4);

    pub(crate) fn has(self, other: Kinds) -> bool {
        self.0 & other.0 != 0
    }

    pub(crate) fn union(self, other: Kinds) -> Kinds {
        Kinds(self.0 | other.0)
    }

    fn is_subset_of(self, other: Kinds) -> bool {
        self.0 & !other.0 == 0
    }
}

/// The three sections as ranges of data-block indexes (0 = first OSMData blob).
///
/// A block that mixes two types at a boundary belongs to both neighbouring
/// ranges, so ranges may overlap by one block (or by more than one range when a
/// tiny file keeps everything in a single block).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Sections {
    pub nodes: Range<usize>,
    pub ways: Range<usize>,
    pub relations: Range<usize>,
}

/// Locate the section boundaries among `block_count` data blocks by decoding
/// as few of them as possible. `probe(i)` reports which element types block
/// `i` contains.
///
/// Returns `Ok(None)` when any probed block contradicts a
/// nodes-then-ways-then-relations layout (including an empty block, which
/// cannot be placed).
pub(crate) fn find_sections(
    block_count: usize,
    mut probe: impl FnMut(usize) -> Result<Kinds>,
) -> Result<Option<Sections>> {
    let mut seen: BTreeMap<usize, Kinds> = BTreeMap::new();
    let mut look = |seen: &mut BTreeMap<usize, Kinds>, index: usize| -> Result<Kinds> {
        if let Some(kinds) = seen.get(&index) {
            return Ok(*kinds);
        }
        let kinds = probe(index)?;
        seen.insert(index, kinds);
        Ok(kinds)
    };

    // The binary searches trust the ordering; spot-check it. The spot checks
    // come first because they also narrow the searches.
    for index in spot_check_indexes(block_count) {
        look(&mut seen, index)?;
    }

    // First block holding anything that is not a node.
    let past_nodes = Kinds::WAY.union(Kinds::RELATION);
    let Some((lo, hi)) = narrowed(&seen, 0, block_count, past_nodes) else {
        return Ok(None);
    };
    let first_way = lower_bound(lo, hi, |i| Ok(look(&mut seen, i)?.has(past_nodes)))?;
    // First block holding a relation.
    let Some((lo, hi)) = narrowed(&seen, first_way, block_count, Kinds::RELATION) else {
        return Ok(None);
    };
    let first_relation = lower_bound(lo, hi, |i| Ok(look(&mut seen, i)?.has(Kinds::RELATION)))?;

    let has = |index: usize, kind: Kinds| -> bool {
        seen.get(&index).is_some_and(|kinds| kinds.has(kind))
    };

    for (&index, &kinds) in &seen {
        let mut allowed = Kinds::NONE;
        if index <= first_way {
            allowed = allowed.union(Kinds::NODE);
        }
        if (first_way..=first_relation).contains(&index) {
            allowed = allowed.union(Kinds::WAY);
        }
        if index >= first_relation {
            allowed = allowed.union(Kinds::RELATION);
        }
        if kinds == Kinds::NONE || !kinds.is_subset_of(allowed) {
            return Ok(None);
        }
    }

    // A boundary block that still holds elements of the earlier type belongs
    // to the earlier section as well.
    let nodes_end = first_way + usize::from(has(first_way, Kinds::NODE));
    let ways_end = first_relation + usize::from(has(first_relation, Kinds::WAY));
    Ok(Some(Sections {
        nodes: 0..nodes_end,
        ways: first_way..ways_end,
        relations: first_relation..block_count,
    }))
}

/// The blocks [`find_sections`] looks at whatever its searches do: evenly
/// spaced, both ends always included.
pub(crate) fn spot_check_indexes(block_count: usize) -> Vec<usize> {
    let samples = SPOT_CHECKS.min(block_count);
    (0..samples)
        .map(|step| {
            if samples == 1 {
                0
            } else {
                step * (block_count - 1) / (samples - 1)
            }
        })
        .collect()
}

/// The part of `lo..hi` the first block holding one of `kinds` can be in,
/// given the blocks already seen: after the last one seen without, up to the
/// first one seen with. `None` when a block without comes after a block
/// with, which no sorted layout allows.
fn narrowed(
    seen: &BTreeMap<usize, Kinds>,
    lo: usize,
    hi: usize,
    kinds: Kinds,
) -> Option<(usize, usize)> {
    let (mut from, mut to) = (lo, hi);
    for (&index, &found) in seen.range(lo..hi) {
        if found.has(kinds) {
            to = to.min(index);
        } else {
            from = from.max(index + 1);
        }
    }
    (from <= to).then_some((from, to))
}

/// First index in `lo..hi` for which `pred` holds, assuming `pred` is false
/// then true; `hi` when it never holds.
fn lower_bound(
    mut lo: usize,
    mut hi: usize,
    mut pred: impl FnMut(usize) -> Result<bool>,
) -> Result<usize> {
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if pred(mid)? {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    Ok(lo)
}

/// Section index of a sorted PBF file. See the module documentation.
pub(crate) struct SectionIndex {
    path: PathBuf,
    header: Box<HeaderBlock>,
    /// Byte offset of every data blob in file order, followed by the offset
    /// one past the last blob. Always `data_blocks() + 1` entries.
    offsets: Vec<u64>,
    sections: Sections,
}

impl SectionIndex {
    /// [`SectionIndex::build`] for callers that treat the index as a pure
    /// optimisation: any problem is logged and reported as "no index", so the
    /// whole-file read that follows surfaces a real input error the usual way.
    pub(crate) fn try_build(path: &Path) -> Option<Self> {
        match Self::build(path) {
            Ok(index) => index,
            Err(error) => {
                tracing::debug!("Section index unavailable, reading whole file: {error:#}");
                None
            }
        }
    }

    /// Build the index, or return `Ok(None)` when the file cannot be read by
    /// section: its header does not declare `Sort.Type_then_ID`, its blob
    /// layout is unusual (more than one header blob, unknown blob types,
    /// trailing bytes), or a decoded block contradicts the declared order.
    ///
    /// An undeclared file costs one blob read; a declared one costs the
    /// header-only walk plus a look into a few dozen blocks.
    pub(crate) fn build(path: &Path) -> Result<Option<Self>> {
        let started = Instant::now();
        let file = File::open(path)
            .with_context(|| format!("Section index: failed to open {}", path.display()))?;
        let file_len = file
            .metadata()
            .with_context(|| format!("Section index: failed to stat {}", path.display()))?
            .len();
        let mut reader =
            BlobReader::new_seekable(BufReader::with_capacity(WALK_BUFFER_BYTES, file))
                .context("Section index: failed to position reader")?;

        let Some(first) = reader.next() else {
            return Ok(None);
        };
        let first = first.context("Section index: failed to read first blob")?;
        let header = match first
            .decode()
            .context("Section index: failed to decode first blob")?
        {
            BlobDecode::OsmHeader(header) => header,
            _ => return Ok(None),
        };
        if !declares_sorted(&header) {
            return Ok(None);
        }

        // The walk is one small read per blob, each waiting for the device
        // on a file that is not in the page cache. Several threads walk it
        // from different places when that can be done safely; anything
        // unusual is left to the sequential walk, which decides as before.
        let first_data = reader
            .seek_raw(SeekFrom::Current(0))
            .context("Section index: failed to read stream position")?;
        let mut offsets = match walk::parallel(path, first_data, file_len) {
            Some(offsets) => offsets,
            None => {
                let Some(offsets) = walk::sequential(&mut reader)? else {
                    return Ok(None);
                };
                offsets
            }
        };
        let walk = started.elapsed();

        // The walk skips bodies with a seek, which succeeds past end of file,
        // so it cannot tell where the last blob really ends. Read that one
        // blob in full and require the file to end exactly there.
        let end = match offsets.last() {
            Some(&last) => {
                let mut tail = BlobReader::seekable_from_path(path)
                    .context("Section index: failed to reopen input")?;
                tail.blob_from_offset(ByteOffset(last))
                    .context("Section index: failed to read last blob")?;
                tail.seek_raw(SeekFrom::Current(0))
                    .context("Section index: failed to read stream position")?
            }
            None => file_len,
        };
        if end != file_len {
            tracing::debug!("Section index: file does not end at a blob boundary, not using it");
            return Ok(None);
        }

        let block_count = offsets.len();
        let probe = |index: usize| probe_block(path, index, offsets[index]);
        // The spot checks do not depend on each other: probe them together.
        let spot_checks: HashMap<usize, Kinds> = spot_check_indexes(block_count)
            .into_par_iter()
            .map(|index| Ok((index, probe(index)?)))
            .collect::<Result<_>>()?;
        let mut probes = spot_checks.len();
        let sections = find_sections(block_count, |index| {
            if let Some(kinds) = spot_checks.get(&index) {
                return Ok(*kinds);
            }
            probes += 1;
            probe(index)
        })?;
        let Some(sections) = sections else {
            tracing::warn!(
                "Input declares {SORT_FEATURE} but its blocks are not in that order; \
                 reading the whole file in every pass."
            );
            return Ok(None);
        };

        offsets.push(end);
        let index = Self {
            path: path.to_path_buf(),
            header,
            offsets,
            sections,
        };
        let megabytes = |blocks: Range<usize>| -> Result<u64> {
            let bytes = index.byte_range(&blocks)?;
            Ok((bytes.end - bytes.start) / (1024 * 1024))
        };
        tracing::info!(
            "Section index: {} data blocks (nodes {} / {} MB, ways {} / {} MB, \
             relations {} / {} MB); header walk {:.2}s, {} blocks decoded, total {:.2}s",
            block_count,
            index.nodes().len(),
            megabytes(index.nodes())?,
            index.ways().len(),
            megabytes(index.ways())?,
            index.relations().len(),
            megabytes(index.relations())?,
            walk.as_secs_f64(),
            probes,
            started.elapsed().as_secs_f64()
        );

        Ok(Some(index))
    }

    /// The indexed file.
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// The file's header block.
    pub(crate) fn header(&self) -> &HeaderBlock {
        &self.header
    }

    /// Number of OSM data blocks in the whole file.
    pub(crate) fn data_blocks(&self) -> u64 {
        (self.offsets.len() - 1) as u64
    }

    /// Data blocks that contain nodes.
    pub(crate) fn nodes(&self) -> Range<usize> {
        self.sections.nodes.clone()
    }

    /// Data blocks that contain ways.
    pub(crate) fn ways(&self) -> Range<usize> {
        self.sections.ways.clone()
    }

    /// Data blocks that contain relations.
    pub(crate) fn relations(&self) -> Range<usize> {
        self.sections.relations.clone()
    }

    /// Every data block that can hold an element of one of `kinds`, as
    /// disjoint ranges in file order. A boundary block shared by two wanted
    /// sections is listed once.
    pub(crate) fn blocks_with(&self, kinds: Kinds) -> Vec<Range<usize>> {
        let mut wanted = Vec::new();
        if kinds.has(Kinds::NODE) {
            wanted.push(self.nodes());
        }
        if kinds.has(Kinds::WAY) {
            wanted.push(self.ways());
        }
        if kinds.has(Kinds::RELATION) {
            wanted.push(self.relations());
        }
        merge_ranges(wanted)
    }

    /// Byte range of the file covered by a range of data blocks.
    pub(crate) fn byte_range(&self, blocks: &Range<usize>) -> Result<Range<u64>> {
        self.check(blocks)?;
        Ok(self.offsets[blocks.start]..self.offsets[blocks.end])
    }

    /// Blobs of the given data blocks, in file order. Any sub-range of a
    /// section works, so a caller can split a section into chunks and read
    /// them from several threads, each with its own iterator.
    #[cfg(test)]
    pub(crate) fn blobs(&self, blocks: Range<usize>) -> Result<SectionBlobs> {
        self.check(&blocks)?;
        let mut reader = BlobReader::seekable_from_path(&self.path)
            .with_context(|| format!("Section index: failed to open {}", self.path.display()))?;
        reader
            .seek(ByteOffset(self.offsets[blocks.start]))
            .context("Section index: failed to seek to section start")?;
        Ok(reader.take(blocks.len()))
    }

    /// Blobs of the given block ranges with their data-block index, read by
    /// the rayon workers themselves: the ranges are cut into short runs of
    /// consecutive blocks and each run is read through its own file handle,
    /// so no thread waits for a shared reader. Blobs arrive in no particular
    /// order. `ranges` must not overlap (see [`SectionIndex::blocks_with`]),
    /// or the shared blocks are yielded more than once.
    #[cfg(test)]
    pub(crate) fn par_blobs<'a>(
        &'a self,
        ranges: &[Range<usize>],
    ) -> impl ParallelIterator<Item = Result<(usize, Blob)>> + 'a {
        par_chunks(ranges)
            .into_par_iter()
            .flat_map_iter(move |chunk| {
                let first = chunk.start;
                match self.blobs(chunk) {
                    Ok(blobs) => Either::Left(
                        blobs
                            .enumerate()
                            .map(move |(i, blob)| Ok((first + i, blob?))),
                    ),
                    Err(error) => Either::Right(std::iter::once(Err(error))),
                }
            })
    }

    fn check(&self, blocks: &Range<usize>) -> Result<()> {
        if blocks.start > blocks.end || blocks.end >= self.offsets.len() {
            return Err(anyhow!(
                "Section index: block range {}..{} is outside 0..{}",
                blocks.start,
                blocks.end,
                self.offsets.len() - 1
            ));
        }
        Ok(())
    }
}

/// Union of block ranges as disjoint ranges in ascending order. Empty ranges
/// are dropped; overlapping and adjacent ones are joined.
fn merge_ranges(mut ranges: Vec<Range<usize>>) -> Vec<Range<usize>> {
    ranges.retain(|range| !range.is_empty());
    ranges.sort_by_key(|range| range.start);
    let mut merged: Vec<Range<usize>> = Vec::new();
    for range in ranges {
        match merged.last_mut() {
            Some(last) if range.start <= last.end => last.end = last.end.max(range.end),
            _ => merged.push(range),
        }
    }
    merged
}

/// Split block ranges into the runs of consecutive blocks that one parallel
/// task reads through its own file handle.
pub(crate) fn par_chunks(ranges: &[Range<usize>]) -> Vec<Range<usize>> {
    ranges
        .iter()
        .flat_map(|range| {
            range
                .clone()
                .step_by(PAR_CHUNK_BLOCKS)
                .map(move |start| start..(start + PAR_CHUNK_BLOCKS).min(range.end))
        })
        .collect()
}

/// Iterator over the blobs of a block range; `Send`, so usable with
/// `par_bridge()`.
#[cfg(test)]
pub(crate) type SectionBlobs = std::iter::Take<BlobReader<BufReader<File>>>;

/// Whether the file's header declares `Sort.Type_then_ID`. `false` when the
/// header cannot be read: callers use this for a hint only.
pub(crate) fn header_declares_sorted(path: &Path) -> bool {
    let Ok(mut reader) = BlobReader::from_path(path) else {
        return false;
    };
    let Some(Ok(blob)) = reader.next() else {
        return false;
    };
    match blob.decode() {
        Ok(BlobDecode::OsmHeader(header)) => declares_sorted(&header),
        _ => false,
    }
}

pub(crate) fn declares_sorted(header: &HeaderBlock) -> bool {
    header
        .required_features()
        .iter()
        .chain(header.optional_features())
        .any(|feature| feature.trim() == SORT_FEATURE)
}

/// Element types in the data block at byte `offset`: from the field tags of
/// the block when it is a plain one, otherwise from decoding it.
fn probe_block(path: &Path, index: usize, offset: u64) -> Result<Kinds> {
    let read = || -> Result<Kinds> {
        let blob = NodeBlobs::at_offset(path, offset)?
            .next()
            .ok_or_else(|| anyhow!("no blob at byte {offset}"))??;
        if let Some((nodes, ways, relations)) = blob.element_kinds() {
            let mut kinds = Kinds::NONE;
            for (present, kind) in [
                (nodes, Kinds::NODE),
                (ways, Kinds::WAY),
                (relations, Kinds::RELATION),
            ] {
                if present {
                    kinds = kinds.union(kind);
                }
            }
            return Ok(kinds);
        }
        block_kinds(&blob.into_osmpbf()?)
    };
    read().with_context(|| format!("Section index: failed to read data block {index}"))
}

fn block_kinds(blob: &Blob) -> Result<Kinds> {
    let BlobDecode::OsmData(block) = blob.decode()? else {
        return Err(anyhow!("expected an OSMData blob"));
    };
    let mut kinds = Kinds::NONE;
    for group in block.groups() {
        if group.nodes().next().is_some() || group.dense_nodes().next().is_some() {
            kinds = kinds.union(Kinds::NODE);
        }
        if group.ways().next().is_some() {
            kinds = kinds.union(Kinds::WAY);
        }
        if group.relations().next().is_some() {
            kinds = kinds.union(Kinds::RELATION);
        }
    }
    Ok(kinds)
}

#[path = "section_walk.rs"]
mod walk;

/// Minimal PBF writer for tests: uncompressed blobs, plain (non-dense) nodes.
#[cfg(test)]
pub(crate) mod testpbf {
    use std::io::Write;
    use tempfile::NamedTempFile;

    #[derive(Clone, Debug)]
    pub(crate) enum Elem {
        Node(i64),
        /// Node id with explicit latitude and longitude, in 1e-7 degrees.
        NodeAt(i64, i64, i64),
        /// Way id and node refs.
        Way(i64, Vec<i64>),
        /// A way with the tag `type=multipolygon` (the strings there are).
        TaggedWay(i64, Vec<i64>),
        /// Multipolygon relation id and its `outer` member way ids.
        Relation(i64, Vec<i64>),
    }

    pub(crate) fn varint(out: &mut Vec<u8>, mut value: u64) {
        while value >= 0x80 {
            out.push((value as u8 & 0x7f) | 0x80);
            value >>= 7;
        }
        out.push(value as u8);
    }

    pub(crate) fn zigzag(value: i64) -> u64 {
        ((value << 1) ^ (value >> 63)) as u64
    }

    pub(crate) fn field_varint(out: &mut Vec<u8>, field: u32, value: u64) {
        varint(out, u64::from(field << 3));
        varint(out, value);
    }

    pub(crate) fn field_bytes(out: &mut Vec<u8>, field: u32, bytes: &[u8]) {
        varint(out, u64::from(field << 3 | 2));
        varint(out, bytes.len() as u64);
        out.extend_from_slice(bytes);
    }

    pub(crate) fn packed(values: impl IntoIterator<Item = u64>) -> Vec<u8> {
        let mut out = Vec::new();
        for value in values {
            varint(&mut out, value);
        }
        out
    }

    pub(crate) fn deltas(values: &[i64]) -> Vec<u8> {
        let mut previous = 0i64;
        packed(values.iter().map(|&value| {
            let delta = value - previous;
            previous = value;
            zigzag(delta)
        }))
    }

    // String table: 0 "" (reserved), 1 "type", 2 "multipolygon", 3 "outer".
    const STRINGS: [&str; 4] = ["", "type", "multipolygon", "outer"];

    fn primitive_block(elems: &[Elem]) -> Vec<u8> {
        let mut table = Vec::new();
        for s in STRINGS {
            field_bytes(&mut table, 1, s.as_bytes());
        }
        let mut block = Vec::new();
        field_bytes(&mut block, 1, &table);

        // One group per run of same-typed elements, as the format requires.
        let mut start = 0;
        while start < elems.len() {
            // Both node variants are plain nodes and share a group.
            let kind_of = |elem: &Elem| match elem {
                Elem::Node(_) | Elem::NodeAt(..) => 0,
                Elem::Way(..) | Elem::TaggedWay(..) => 1,
                Elem::Relation(..) => 2,
            };
            let kind = kind_of(&elems[start]);
            let mut end = start;
            let mut group = Vec::new();
            while end < elems.len() && kind_of(&elems[end]) == kind {
                let mut msg = Vec::new();
                match &elems[end] {
                    Elem::Node(id) => {
                        field_varint(&mut msg, 1, zigzag(*id));
                        // 1e-7 degree units with the default granularity.
                        field_varint(&mut msg, 8, zigzag(*id * 1000));
                        field_varint(&mut msg, 9, zigzag(-*id * 1000));
                        field_bytes(&mut group, 1, &msg);
                    }
                    Elem::NodeAt(id, lat, lon) => {
                        // Default granularity: 100 nanodegrees per unit.
                        field_varint(&mut msg, 1, zigzag(*id));
                        field_varint(&mut msg, 8, zigzag(*lat / 100));
                        field_varint(&mut msg, 9, zigzag(*lon / 100));
                        field_bytes(&mut group, 1, &msg);
                    }
                    Elem::Way(id, refs) => {
                        field_varint(&mut msg, 1, *id as u64);
                        field_bytes(&mut msg, 8, &deltas(refs));
                        field_bytes(&mut group, 3, &msg);
                    }
                    Elem::TaggedWay(id, refs) => {
                        field_varint(&mut msg, 1, *id as u64);
                        field_bytes(&mut msg, 2, &packed([1]));
                        field_bytes(&mut msg, 3, &packed([2]));
                        field_bytes(&mut msg, 8, &deltas(refs));
                        field_bytes(&mut group, 3, &msg);
                    }
                    Elem::Relation(id, members) => {
                        field_varint(&mut msg, 1, *id as u64);
                        field_bytes(&mut msg, 2, &packed([1]));
                        field_bytes(&mut msg, 3, &packed([2]));
                        field_bytes(&mut msg, 8, &packed(members.iter().map(|_| 3)));
                        field_bytes(&mut msg, 9, &deltas(members));
                        // MemberType WAY = 1.
                        field_bytes(&mut msg, 10, &packed(members.iter().map(|_| 1)));
                        field_bytes(&mut group, 4, &msg);
                    }
                }
                end += 1;
            }
            field_bytes(&mut block, 2, &group);
            start = end;
        }
        block
    }

    fn write_blob(out: &mut Vec<u8>, blob_type: &str, payload: &[u8]) {
        let mut blob = Vec::new();
        field_bytes(&mut blob, 1, payload); // raw
        write_blob_message(out, blob_type, &blob);
    }

    /// Append one blob frame whose `Blob` message is given already
    /// serialised, so tests can choose its fields (compression, sizes).
    pub(crate) fn write_blob_message(out: &mut Vec<u8>, blob_type: &str, blob: &[u8]) {
        let mut header = Vec::new();
        field_bytes(&mut header, 1, blob_type.as_bytes());
        field_varint(&mut header, 3, blob.len() as u64);
        out.extend_from_slice(&(header.len() as u32).to_be_bytes());
        out.extend_from_slice(&header);
        out.extend_from_slice(blob);
    }

    /// The header blob every test file starts with.
    pub(crate) fn header_blob(declare_sorted: bool) -> Vec<u8> {
        let mut header = Vec::new();
        field_bytes(&mut header, 4, b"OsmSchema-V0.6");
        if declare_sorted {
            field_bytes(&mut header, 5, b"Sort.Type_then_ID");
        }
        let mut out = Vec::new();
        write_blob(&mut out, "OSMHeader", &header);
        out
    }

    /// Serialise a PBF: one header blob, then one data blob per `blocks` entry.
    pub(crate) fn bytes(declare_sorted: bool, blocks: &[Vec<Elem>]) -> Vec<u8> {
        let mut out = header_blob(declare_sorted);
        for block in blocks {
            write_blob(&mut out, "OSMData", &primitive_block(block));
        }
        out
    }

    pub(crate) fn file_from_bytes(bytes: &[u8]) -> NamedTempFile {
        let mut file = NamedTempFile::new().expect("create temp pbf");
        file.write_all(bytes).expect("write temp pbf");
        file.flush().expect("flush temp pbf");
        file
    }

    pub(crate) fn file(declare_sorted: bool, blocks: &[Vec<Elem>]) -> NamedTempFile {
        file_from_bytes(&bytes(declare_sorted, blocks))
    }

    /// A sorted file with `nodes`/`ways`/`relations` elements, `per_block`
    /// elements to a block. With `mixed`, blocks are filled across type
    /// boundaries, so the boundary blocks hold two types.
    pub(crate) fn sorted_blocks(
        nodes: i64,
        ways: i64,
        relations: i64,
        per_block: usize,
        mixed: bool,
    ) -> Vec<Vec<Elem>> {
        let node_elems: Vec<Elem> = (1..=nodes).map(Elem::Node).collect();
        let way_elems: Vec<Elem> = (1..=ways)
            .map(|id| Elem::Way(id, vec![id, id % nodes.max(1) + 1]))
            .collect();
        let relation_elems: Vec<Elem> = (1..=relations)
            .map(|id| Elem::Relation(id, vec![id, id % ways.max(1) + 1]))
            .collect();
        if mixed {
            let all: Vec<Elem> = node_elems
                .into_iter()
                .chain(way_elems)
                .chain(relation_elems)
                .collect();
            all.chunks(per_block).map(<[Elem]>::to_vec).collect()
        } else {
            [node_elems, way_elems, relation_elems]
                .iter()
                .flat_map(|elems| elems.chunks(per_block).map(<[Elem]>::to_vec))
                .collect()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::testpbf::{self, Elem};
    use super::*;
    use osmpbf::Element;

    const N: Kinds = Kinds::NODE;
    const W: Kinds = Kinds::WAY;
    const R: Kinds = Kinds::RELATION;
    const NW: Kinds = Kinds(1 | 2);
    const WR: Kinds = Kinds(2 | 4);
    const NR: Kinds = Kinds(1 | 4);
    const NWR: Kinds = Kinds(1 | 2 | 4);

    fn search(blocks: &[Kinds]) -> (Option<Sections>, usize) {
        let mut probes = 0;
        let sections = find_sections(blocks.len(), |i| {
            probes += 1;
            Ok(blocks[i])
        })
        .unwrap();
        (sections, probes)
    }

    fn sections(
        nodes: Range<usize>,
        ways: Range<usize>,
        relations: Range<usize>,
    ) -> Option<Sections> {
        Some(Sections {
            nodes,
            ways,
            relations,
        })
    }

    #[test]
    fn finds_clean_boundaries() {
        let blocks = [N, N, N, W, W, R];
        assert_eq!(search(&blocks).0, sections(0..3, 3..5, 5..6));
    }

    #[test]
    fn mixed_boundary_blocks_belong_to_both_sections() {
        let blocks = [N, N, NW, W, WR, R, R];
        assert_eq!(search(&blocks).0, sections(0..3, 2..5, 4..7));
    }

    #[test]
    fn single_block_with_everything() {
        assert_eq!(search(&[NWR]).0, sections(0..1, 0..1, 0..1));
    }

    #[test]
    fn missing_sections_are_empty_ranges() {
        assert_eq!(search(&[N, N, N]).0, sections(0..3, 3..3, 3..3));
        assert_eq!(search(&[N, N, R]).0, sections(0..2, 2..2, 2..3));
        assert_eq!(search(&[N, NR, R]).0, sections(0..2, 1..1, 1..3));
        assert_eq!(search(&[W, W, R]).0, sections(0..0, 0..2, 2..3));
        assert_eq!(search(&[R, R]).0, sections(0..0, 0..0, 0..2));
        assert_eq!(search(&[W]).0, sections(0..0, 0..1, 1..1));
        assert_eq!(search(&[]).0, sections(0..0, 0..0, 0..0));
    }

    #[test]
    fn every_split_of_a_sorted_layout_is_found() {
        for nodes in 0..6 {
            for ways in 0..6 {
                for relations in 0..6 {
                    let mut blocks = vec![N; nodes];
                    blocks.extend(vec![W; ways]);
                    blocks.extend(vec![R; relations]);
                    let total = blocks.len();
                    assert_eq!(
                        search(&blocks).0,
                        sections(0..nodes, nodes..nodes + ways, nodes + ways..total),
                        "{nodes}/{ways}/{relations}"
                    );
                }
            }
        }
    }

    #[test]
    fn out_of_order_blocks_are_rejected() {
        // A way block before a node block.
        assert_eq!(search(&[W, N, N, R]).0, None);
        assert_eq!(search(&[N, W, N, W, R]).0, None);
        // Relations before ways.
        assert_eq!(search(&[N, R, W]).0, None);
        // Nodes at the very end.
        assert_eq!(search(&[N, W, R, N]).0, None);
        // An empty block cannot be placed.
        assert_eq!(search(&[N, Kinds::NONE, W]).0, None);
        // A block mixing nodes and relations between node and way blocks.
        assert_eq!(search(&[N, NR, W, R]).0, None);
    }

    #[test]
    fn large_layout_needs_few_probes_and_spot_checks_catch_disorder() {
        let mut blocks = vec![N; 1_000_000];
        blocks.extend(vec![W; 400_000]);
        blocks.extend(vec![R; 100_000]);
        let (found, probes) = search(&blocks);
        assert_eq!(
            found,
            sections(0..1_000_000, 1_000_000..1_400_000, 1_400_000..1_500_000)
        );
        assert!(probes <= 64, "{probes} probes");

        // Two concatenated sorted files: the search alone could be fooled, the
        // spot checks are not.
        let mut doubled = blocks.clone();
        doubled.extend(blocks);
        assert_eq!(search(&doubled).0, None);
    }

    #[test]
    fn probe_errors_propagate() {
        let result = find_sections(10, |_| Err(anyhow!("boom")));
        assert!(result.is_err());
    }

    fn fixture() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("fixture/library_square.osm.pbf")
    }

    #[test]
    fn fixture_without_sort_declaration_has_no_index() {
        assert!(SectionIndex::build(&fixture()).unwrap().is_none());
        assert!(SectionIndex::try_build(&fixture()).is_none());
    }

    #[test]
    fn missing_file_is_an_error_for_build_and_none_for_try_build() {
        let path = Path::new("/nonexistent/cosmo-sections.osm.pbf");
        assert!(SectionIndex::build(path).is_err());
        assert!(SectionIndex::try_build(path).is_none());
    }

    fn ids(index: &SectionIndex, blocks: Range<usize>) -> (Vec<i64>, Vec<i64>, Vec<i64>) {
        let (mut nodes, mut ways, mut relations) = (Vec::new(), Vec::new(), Vec::new());
        for blob in index.blobs(blocks).unwrap() {
            let BlobDecode::OsmData(block) = blob.unwrap().decode().unwrap() else {
                panic!("section iterator returned a non-data blob");
            };
            for element in block.elements() {
                match element {
                    Element::Node(node) => nodes.push(node.id()),
                    Element::DenseNode(node) => nodes.push(node.id()),
                    Element::Way(way) => ways.push(way.id()),
                    Element::Relation(relation) => relations.push(relation.id()),
                }
            }
        }
        (nodes, ways, relations)
    }

    #[test]
    fn sorted_file_sections_cover_exactly_their_elements() {
        for mixed in [false, true] {
            let blocks = testpbf::sorted_blocks(50, 23, 9, 8, mixed);
            let file = testpbf::file(true, &blocks);
            let index = SectionIndex::build(file.path())
                .unwrap()
                .expect("sorted file should be indexed");
            assert_eq!(index.data_blocks(), blocks.len() as u64);

            let all_nodes: Vec<i64> = (1..=50).collect();
            let all_ways: Vec<i64> = (1..=23).collect();
            let all_relations: Vec<i64> = (1..=9).collect();
            assert_eq!(ids(&index, index.nodes()).0, all_nodes, "mixed={mixed}");
            assert_eq!(ids(&index, index.ways()).1, all_ways, "mixed={mixed}");
            assert_eq!(
                ids(&index, index.relations()).2,
                all_relations,
                "mixed={mixed}"
            );
            if !mixed {
                assert!(ids(&index, index.nodes()).1.is_empty());
                assert!(ids(&index, index.relations()).1.is_empty());
                assert_eq!(index.nodes().end, index.ways().start);
                assert_eq!(index.ways().end, index.relations().start);
            }

            // Byte ranges tile the file after the header blob.
            let file_len = std::fs::metadata(file.path()).unwrap().len();
            let everything = index.byte_range(&(0..blocks.len())).unwrap();
            assert_eq!(everything.end, file_len);
            assert!(everything.start > 0);
            assert_eq!(index.byte_range(&index.relations()).unwrap().end, file_len);

            // Sub-ranges can be read independently (chunked parallel reads).
            let nodes = index.nodes();
            let middle = nodes.start + nodes.len() / 2;
            let mut halves = ids(&index, nodes.start..middle).0;
            halves.extend(ids(&index, middle..nodes.end).0);
            assert_eq!(halves, all_nodes);
            assert!(index.blobs(0..blocks.len() + 1).is_err());
        }
    }

    #[test]
    fn merged_ranges_are_disjoint_and_sorted() {
        assert_eq!(merge_ranges(vec![]), Vec::<Range<usize>>::new());
        assert_eq!(merge_ranges(vec![3..3, 0..0]), Vec::<Range<usize>>::new());
        assert_eq!(merge_ranges(vec![0..3, 2..5, 4..7]), vec![0..7]);
        assert_eq!(merge_ranges(vec![0..3, 3..5]), vec![0..5]);
        assert_eq!(merge_ranges(vec![5..9, 0..3]), vec![0..3, 5..9]);
        assert_eq!(merge_ranges(vec![0..3, 3..3, 4..7]), vec![0..3, 4..7]);
        assert_eq!(merge_ranges(vec![0..1, 0..1, 0..1]), vec![0..1]);
    }

    fn all_kind_sets() -> Vec<Kinds> {
        (0..8u8).map(Kinds).collect()
    }

    #[test]
    fn selected_blocks_cover_wanted_sections_once() {
        for mixed in [false, true] {
            let blocks = testpbf::sorted_blocks(50, 23, 9, 8, mixed);
            let file = testpbf::file(true, &blocks);
            let index = SectionIndex::build(file.path()).unwrap().unwrap();
            for kinds in all_kind_sets() {
                let ranges = index.blocks_with(kinds);
                let listed: Vec<usize> = ranges.iter().flat_map(|range| range.clone()).collect();
                let mut expected: Vec<usize> = (0..blocks.len())
                    .filter(|&block| {
                        (kinds.has(N) && index.nodes().contains(&block))
                            || (kinds.has(W) && index.ways().contains(&block))
                            || (kinds.has(R) && index.relations().contains(&block))
                    })
                    .collect();
                expected.dedup();
                assert_eq!(listed, expected, "mixed={mixed} kinds={kinds:?}");
            }
            assert_eq!(index.blocks_with(NWR), vec![0..blocks.len()]);
            assert!(index.blocks_with(Kinds::NONE).is_empty());
            if !mixed {
                assert_eq!(
                    index.blocks_with(NR),
                    vec![index.nodes(), index.relations()]
                );
            }
        }
    }

    #[test]
    fn parallel_blobs_yield_each_selected_block_once() {
        use std::sync::Mutex;
        for mixed in [false, true] {
            // More blocks than one chunk, and a last chunk that is not full.
            let blocks = testpbf::sorted_blocks(300, 130, 45, 4, mixed);
            let file = testpbf::file(true, &blocks);
            let index = SectionIndex::build(file.path()).unwrap().unwrap();
            for kinds in all_kind_sets() {
                let ranges = index.blocks_with(kinds);
                let seen: Mutex<Vec<(usize, Option<u64>)>> = Mutex::new(Vec::new());
                index
                    .par_blobs(&ranges)
                    .try_for_each(|entry| -> Result<()> {
                        let (block, blob) = entry?;
                        assert_eq!(blob.get_type(), BlobType::OsmData);
                        let offset = blob.offset().map(|offset| offset.0);
                        seen.lock().unwrap().push((block, offset));
                        Ok(())
                    })
                    .unwrap();
                let mut seen = seen.into_inner().unwrap();
                seen.sort_unstable();
                let expected: Vec<(usize, Option<u64>)> = ranges
                    .iter()
                    .flat_map(|range| range.clone())
                    .map(|block| (block, Some(index.offsets[block])))
                    .collect();
                assert_eq!(seen, expected, "mixed={mixed} kinds={kinds:?}");
            }
            assert!(index
                .par_blobs(std::slice::from_ref(&(0..blocks.len() + 1)))
                .any(|entry| entry.is_err()));
        }
    }

    #[test]
    fn undeclared_or_misdeclared_files_have_no_index() {
        let sorted = testpbf::sorted_blocks(40, 20, 10, 8, false);
        let file = testpbf::file(false, &sorted);
        assert!(SectionIndex::build(file.path()).unwrap().is_none());

        // Declared sorted, but a way block precedes the node blocks.
        let mut shuffled = sorted.clone();
        shuffled.swap(0, 6);
        let file = testpbf::file(true, &shuffled);
        assert!(SectionIndex::build(file.path()).unwrap().is_none());
    }

    #[test]
    fn unusual_blob_layouts_have_no_index() {
        let sorted = testpbf::sorted_blocks(40, 20, 10, 8, false);
        let bytes = testpbf::bytes(true, &sorted);

        // Two concatenated files: a second header blob in the middle.
        let mut doubled = bytes.clone();
        doubled.extend_from_slice(&bytes);
        let file = testpbf::file_from_bytes(&doubled);
        assert!(SectionIndex::build(file.path()).unwrap().is_none());

        // Truncated in the last blob: unreadable, so no index either way.
        let file = testpbf::file_from_bytes(&bytes[..bytes.len() - 5]);
        assert!(SectionIndex::try_build(file.path()).is_none());

        // Header only.
        let file = testpbf::file(true, &[]);
        let index = SectionIndex::build(file.path()).unwrap().unwrap();
        assert_eq!(index.data_blocks(), 0);
        assert_eq!(index.blobs(index.nodes()).unwrap().count(), 0);

        // Empty file.
        let file = testpbf::file_from_bytes(&[]);
        assert!(SectionIndex::build(file.path()).unwrap().is_none());
    }

    #[test]
    fn single_block_elem_layout_is_indexed() {
        let file = testpbf::file(
            true,
            &[vec![
                Elem::Node(1),
                Elem::Node(2),
                Elem::Way(1, vec![1, 2]),
                Elem::Relation(1, vec![1]),
            ]],
        );
        let index = SectionIndex::build(file.path()).unwrap().unwrap();
        assert_eq!(index.nodes(), 0..1);
        assert_eq!(index.ways(), 0..1);
        assert_eq!(index.relations(), 0..1);
    }

    /// Timing aid, not a test: compares one reader feeding the workers
    /// (`par_bridge`) with workers reading their own blobs (`par_blobs`), with
    /// and without decoding. `COSMO_SECTIONS_BENCH=<sorted.osm.pbf> cargo test
    /// --release read_bench -- --ignored --nocapture`; `RAYON_NUM_THREADS`
    /// sets the thread count.
    #[test]
    #[ignore]
    fn read_bench() {
        let Some(path) = std::env::var_os("COSMO_SECTIONS_BENCH") else {
            return;
        };
        let index = SectionIndex::build(Path::new(&path)).unwrap().unwrap();
        let all = 0..index.data_blocks() as usize;
        let megabytes = {
            let bytes = index.byte_range(&all).unwrap();
            (bytes.end - bytes.start) as f64 / (1024.0 * 1024.0)
        };
        let work = |blob: &Blob, decode: bool| {
            if decode {
                blob.to_primitiveblock().unwrap();
            }
        };
        for round in 0..3 {
            for decode in [false, true] {
                let started = Instant::now();
                index
                    .blobs(all.clone())
                    .unwrap()
                    .par_bridge()
                    .for_each(|blob| work(&blob.unwrap(), decode));
                let serial = started.elapsed().as_secs_f64();

                let started = Instant::now();
                index
                    .par_blobs(std::slice::from_ref(&all))
                    .for_each(|entry| work(&entry.unwrap().1, decode));
                let parallel = started.elapsed().as_secs_f64();
                println!(
                    "round {round} decode={decode}: one reader {:.0} MB/s ({serial:.2}s), \
                     readers per worker {:.0} MB/s ({parallel:.2}s), {} threads",
                    megabytes / serial,
                    megabytes / parallel,
                    rayon::current_num_threads()
                );
            }
        }
    }

    /// Timing aid, not a test: `COSMO_SECTIONS_BENCH=<file.osm.pbf> cargo test
    /// --release sections_bench -- --ignored --nocapture`.
    #[test]
    #[ignore]
    fn sections_bench() {
        let Some(path) = std::env::var_os("COSMO_SECTIONS_BENCH") else {
            return;
        };
        // Show the index's own log line, which splits walk and decode time.
        let _ = tracing_subscriber::fmt()
            .with_writer(std::io::stderr)
            .try_init();
        let started = Instant::now();
        let index = SectionIndex::build(Path::new(&path));
        let elapsed = started.elapsed();
        match index {
            Err(error) => println!("error ({:.3}s): {error:#}", elapsed.as_secs_f64()),
            Ok(None) => println!("no index ({:.3}s)", elapsed.as_secs_f64()),
            Ok(Some(index)) => {
                let bytes = |range: Range<usize>| index.byte_range(&range).unwrap();
                println!(
                    "indexed in {:.3}s: {} data blocks; nodes {:?} bytes {:?}; ways {:?} bytes {:?}; relations {:?} bytes {:?}",
                    elapsed.as_secs_f64(),
                    index.data_blocks(),
                    index.nodes(),
                    bytes(index.nodes()),
                    index.ways(),
                    bytes(index.ways()),
                    index.relations(),
                    bytes(index.relations()),
                );
            }
        }
    }
}
