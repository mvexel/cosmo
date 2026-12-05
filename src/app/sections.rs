//! Byte-range index of the node, way and relation sections of a sorted PBF.
//!
//! A file whose header declares `Sort.Type_then_ID` stores all nodes, then all
//! ways, then all relations. Passes that need only one element type can then
//! read just that part of the file instead of decompressing all of it.
//!
//! Building the index reads every blob *header* (a few bytes each, bodies are
//! skipped with a seek) and decodes only the O(log n) blobs needed to
//! binary-search the two section boundaries, plus a few spot checks.
//!
//! The index is an optimisation only. [`SectionIndex::build`] returns
//! `Ok(None)` for anything that is not provably a plain sorted file, and
//! callers must then read the whole file as before.

use anyhow::{anyhow, Context, Result};
use osmpbf::{Blob, BlobDecode, BlobReader, BlobType, ByteOffset, HeaderBlock};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufReader, SeekFrom};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::time::Instant;

/// Header feature that declares the type-then-ID ordering.
pub(crate) const SORT_FEATURE: &str = "Sort.Type_then_ID";

/// Read-buffer size for the header-only walk. A blob header is ~20 bytes and
/// every blob body is skipped with a seek (which discards the buffer), so a
/// large buffer would only read megabytes of blob data that is thrown away.
const WALK_BUFFER_BYTES: usize = 64;

/// Evenly spaced blocks decoded in addition to the binary-search probes, to
/// catch a file whose sort declaration is wrong.
const SPOT_CHECKS: usize = 16;

/// Element types present in one data block, as a bit set.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Kinds(u8);

impl Kinds {
    pub(crate) const NONE: Kinds = Kinds(0);
    pub(crate) const NODE: Kinds = Kinds(1);
    pub(crate) const WAY: Kinds = Kinds(2);
    pub(crate) const RELATION: Kinds = Kinds(4);

    fn has(self, other: Kinds) -> bool {
        self.0 & other.0 != 0
    }

    fn union(self, other: Kinds) -> Kinds {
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
    let mut look = |index: usize| -> Result<Kinds> {
        if let Some(kinds) = seen.get(&index) {
            return Ok(*kinds);
        }
        let kinds = probe(index)?;
        seen.insert(index, kinds);
        Ok(kinds)
    };

    // First block holding anything that is not a node.
    let past_nodes = Kinds::WAY.union(Kinds::RELATION);
    let first_way = lower_bound(0, block_count, |i| Ok(look(i)?.has(past_nodes)))?;
    // First block holding a relation.
    let first_relation = lower_bound(
        first_way,
        block_count,
        |i| Ok(look(i)?.has(Kinds::RELATION)),
    )?;

    // The binary search trusts the ordering; spot-check it. Both ends are
    // always included.
    if block_count > 0 {
        let samples = SPOT_CHECKS.min(block_count);
        for step in 0..samples {
            let index = if samples == 1 {
                0
            } else {
                step * (block_count - 1) / (samples - 1)
            };
            look(index)?;
        }
    }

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
    /// header-only walk plus a few dozen block decodes.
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

        let mut offsets: Vec<u64> = Vec::new();
        while let Some(entry) = reader.next_header_skip_blob() {
            let (blob_header, offset) =
                entry.context("Section index: failed to read blob header")?;
            let offset = offset
                .ok_or_else(|| anyhow!("Section index: reader lost its position"))?
                .0;
            if blob_header.blob_type() != BlobType::OsmData {
                tracing::debug!("Section index: unexpected blob at byte {offset}, not using it");
                return Ok(None);
            }
            offsets.push(offset);
        }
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
        let mut prober = BlobReader::seekable_from_path(path)
            .context("Section index: failed to reopen input")?;
        let mut probes = 0usize;
        let sections = find_sections(block_count, |index| {
            probes += 1;
            let blob = prober
                .blob_from_offset(ByteOffset(offsets[index]))
                .with_context(|| format!("Section index: failed to read data block {index}"))?;
            block_kinds(&blob)
                .with_context(|| format!("Section index: failed to decode data block {index}"))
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

    /// Byte range of the file covered by a range of data blocks.
    pub(crate) fn byte_range(&self, blocks: &Range<usize>) -> Result<Range<u64>> {
        self.check(blocks)?;
        Ok(self.offsets[blocks.start]..self.offsets[blocks.end])
    }

    /// Blobs of the given data blocks, in file order. Any sub-range of a
    /// section works, so a caller can split a section into chunks and read
    /// them from several threads, each with its own iterator.
    pub(crate) fn blobs(&self, blocks: Range<usize>) -> Result<SectionBlobs> {
        self.check(&blocks)?;
        let mut reader = BlobReader::seekable_from_path(&self.path)
            .with_context(|| format!("Section index: failed to open {}", self.path.display()))?;
        reader
            .seek(ByteOffset(self.offsets[blocks.start]))
            .context("Section index: failed to seek to section start")?;
        Ok(reader.take(blocks.len()))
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

/// Iterator over the blobs of a block range; `Send`, so usable with
/// `par_bridge()`.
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

/// Minimal PBF writer for tests: uncompressed blobs, plain (non-dense) nodes.
#[cfg(test)]
pub(crate) mod testpbf {
    use std::io::Write;
    use tempfile::NamedTempFile;

    #[derive(Clone, Debug)]
    pub(crate) enum Elem {
        Node(i64),
        /// Way id and node refs.
        Way(i64, Vec<i64>),
        /// Multipolygon relation id and its `outer` member way ids.
        Relation(i64, Vec<i64>),
    }

    fn varint(out: &mut Vec<u8>, mut value: u64) {
        while value >= 0x80 {
            out.push((value as u8 & 0x7f) | 0x80);
            value >>= 7;
        }
        out.push(value as u8);
    }

    fn zigzag(value: i64) -> u64 {
        ((value << 1) ^ (value >> 63)) as u64
    }

    fn field_varint(out: &mut Vec<u8>, field: u32, value: u64) {
        varint(out, u64::from(field << 3));
        varint(out, value);
    }

    fn field_bytes(out: &mut Vec<u8>, field: u32, bytes: &[u8]) {
        varint(out, u64::from(field << 3 | 2));
        varint(out, bytes.len() as u64);
        out.extend_from_slice(bytes);
    }

    fn packed(values: impl IntoIterator<Item = u64>) -> Vec<u8> {
        let mut out = Vec::new();
        for value in values {
            varint(&mut out, value);
        }
        out
    }

    fn deltas(values: &[i64]) -> Vec<u8> {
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
            let kind = std::mem::discriminant(&elems[start]);
            let mut end = start;
            let mut group = Vec::new();
            while end < elems.len() && std::mem::discriminant(&elems[end]) == kind {
                let mut msg = Vec::new();
                match &elems[end] {
                    Elem::Node(id) => {
                        field_varint(&mut msg, 1, zigzag(*id));
                        // 1e-7 degree units with the default granularity.
                        field_varint(&mut msg, 8, zigzag(*id * 1000));
                        field_varint(&mut msg, 9, zigzag(-*id * 1000));
                        field_bytes(&mut group, 1, &msg);
                    }
                    Elem::Way(id, refs) => {
                        field_varint(&mut msg, 1, *id as u64);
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
        let mut header = Vec::new();
        field_bytes(&mut header, 1, blob_type.as_bytes());
        field_varint(&mut header, 3, blob.len() as u64);
        out.extend_from_slice(&(header.len() as u32).to_be_bytes());
        out.extend_from_slice(&header);
        out.extend_from_slice(&blob);
    }

    /// Serialise a PBF: one header blob, then one data blob per `blocks` entry.
    pub(crate) fn bytes(declare_sorted: bool, blocks: &[Vec<Elem>]) -> Vec<u8> {
        let mut header = Vec::new();
        field_bytes(&mut header, 4, b"OsmSchema-V0.6");
        if declare_sorted {
            field_bytes(&mut header, 5, b"Sort.Type_then_ID");
        }
        let mut out = Vec::new();
        write_blob(&mut out, "OSMHeader", &header);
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
