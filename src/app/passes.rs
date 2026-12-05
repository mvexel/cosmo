use anyhow::{anyhow, Context, Result};
use crossbeam_channel::bounded;
use osmpbf::{BlobDecode, BlobType, Element, PrimitiveBlock, RelMemberType};
use rayon::iter::Either;
use rayon::prelude::*;
use std::collections::{HashMap, HashSet};
use std::ops::Range;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};

use crate::app::cache::{NodeCacheStats, NodeIdRun, NodeSample};
use crate::config::{CompiledConfig, RuntimeConfig};
use crate::metadata::{MetadataAvailability, MetadataObservations};
use crate::pipeline::{
    observe_skipped_block, BlockPlan, BlockProcessor, NodesOnlyProcessor, ObservedElements,
    PrefilterScope, StandardProcessor, WayStore,
};

use crate::storage::{encode_node_blocks, EncodedNodeBlocks, NodeStoreReader, NodeStoreWriter};
use crate::utils::{CounterKind, ProgressCounter};

use super::nodeblock::{
    collect_member_ways, par_node_blobs, recycle_way_block, BlockSummary, DecodedBlob, NodeBlob,
    NodeBlobs, RawBlob, StringTable, WayReduction,
};
use super::reporting::log_sorted_header;
use super::sections::{Kinds, SectionIndex};
use super::sink_setup::SinkMap;
use super::sink_writer::{BlockWork, SinkWriter};

/// Decides, from a block's string table alone, that a pass can leave the
/// block unparsed: the prefilter rules it out and the pass would not have
/// taken any metadata observation from it either.
pub(crate) struct BlockSkipper<'a> {
    config: &'a CompiledConfig,
    metadata_availability: Option<&'a MetadataAvailability>,
    scope: PrefilterScope,
    /// Some table's filter uses metadata, so a block the prefilter rules out
    /// may still have to be iterated by `observe_skipped_block`.
    metadata_tables: bool,
    /// See [`Self::borrowing_ways`].
    borrow_ways: bool,
}

impl<'a> BlockSkipper<'a> {
    pub(crate) fn new(
        config: &'a CompiledConfig,
        metadata_availability: Option<&'a MetadataAvailability>,
        scope: PrefilterScope,
    ) -> Self {
        Self {
            config,
            metadata_availability,
            scope,
            metadata_tables: config
                .tables
                .values()
                .any(|table| table.filter_uses_metadata),
            borrow_ways: false,
        }
    }

    /// For a caller that passes what [`Self::decode`] returns to
    /// [`decoded_work`]: blocks of ways are then indexed, not parsed, and
    /// come back as [`DecodedBlob::Ways`]
    /// ([`NodeBlob::decode_borrowing_ways`]).
    pub(crate) fn borrowing_ways(mut self) -> Self {
        self.borrow_ways = true;
        self
    }

    /// Decode `blob`, without parsing a block this pass has no use for.
    ///
    /// A block is only left unparsed when the pass, given the parsed block,
    /// would have returned from its prefilter check without looking at any
    /// element: `observe_skipped_block` does nothing when availability is
    /// not tracked or already saturated, or when no table's filter uses
    /// metadata. In every other case the block is parsed and the pass makes
    /// the decision (and the observations) itself.
    ///
    /// Extraction also leaves out of a parsed block the ways no table can
    /// select ([`Self::way_reduction`]).
    pub(crate) fn decode(&self, blob: NodeBlob) -> osmpbf::Result<DecodedBlob> {
        let reduce = self.way_reduction();
        let decode = |skip| match self.borrow_ways {
            true => blob.decode_borrowing_ways(skip, reduce),
            false => blob.decode_reducing(skip, reduce),
        };
        if !self.may_skip_unparsed() {
            return decode(None);
        }
        let rules_out = |strings: StringTable<'_>| self.rules_out(strings);
        let decoded = decode(Some(&rules_out))?;
        if matches!(decoded, DecodedBlob::Skipped) {
            self.record_skip();
        }
        Ok(decoded)
    }

    /// [`Self::decode`] for a node block whose coordinates are wanted
    /// whether or not the block is parsed: one inflate serves both. The
    /// nodes go to `visit`; the block is `None` when it was left unparsed.
    ///
    /// Returns `None` when the blob has to be decoded with [`Self::decode`]
    /// instead, discarding what `visit` has seen.
    pub(crate) fn decode_with_nodes(
        &self,
        raw: &RawBlob,
        visit: impl FnMut(i64, i32, i32),
    ) -> Option<(BlockSummary, Option<PrimitiveBlock>)> {
        if !self.may_skip_unparsed() {
            return raw.decode_nodes_and_block(visit, None);
        }
        let rules_out = |strings: StringTable<'_>| self.rules_out(strings);
        let decoded = raw.decode_nodes_and_block(visit, Some(&rules_out))?;
        if decoded.1.is_none() {
            self.record_skip();
        }
        Some(decoded)
    }

    fn may_skip_unparsed(&self) -> bool {
        !self.observes() && self.config.block_prefilter.can_rule_out(self.scope)
    }

    /// Whether the pass may still take a metadata observation from an
    /// element no table selects.
    fn observes(&self) -> bool {
        self.metadata_tables
            && self
                .metadata_availability
                .is_some_and(|availability| !availability.is_saturated())
    }

    /// The ways extraction does not need parsed: those whose own strings
    /// (tag keys, tag values, user name) cannot satisfy what the filters of
    /// the way-processing tables require. No table selects such a way, and
    /// extraction does nothing else with a way: the node refs of relation
    /// member ways come from the way store, not from the block.
    ///
    /// `None` when every way has to be parsed: outside extraction, when the
    /// way filters require no string, and while a metadata observation could
    /// still be taken from a way that is not selected (as for skipping whole
    /// blocks: once availability is saturated no observation changes it).
    fn way_reduction(&self) -> Option<WayReduction<'a>> {
        let prefilter = &self.config.block_prefilter;
        (self.scope == PrefilterScope::Extraction
            && !self.observes()
            && prefilter.can_rule_out(PrefilterScope::WayScan))
        .then_some(WayReduction {
            prefilter,
            user_names: self.metadata_tables,
        })
    }

    fn rules_out(&self, strings: StringTable<'_>) -> bool {
        self.config
            .block_prefilter
            .rules_out_entries(strings, self.scope)
    }

    fn record_skip(&self) {
        if self.scope == PrefilterScope::Extraction {
            self.config.block_prefilter.record_extraction_skip();
        }
    }
}

pub(crate) fn needs_way_store(config: &CompiledConfig) -> bool {
    config.tables.values().any(|table| table.geometry.relation)
}

/// Pre-scan node IDs before selecting `--node-cache-mode auto`.
///
/// Sparse cache requires monotonically increasing node IDs. Dense cache cost is
/// driven by the highest node ID, not the compressed PBF size, so auto mode
/// needs these real input statistics before it can make a safe choice.
///
/// With a section index (inputs declaring `Sort.Type_then_ID` whose layout
/// was verified by the index) only the node section is read. Without one the
/// whole file is scanned: the header flag alone is not trusted here, because a
/// missing index can mean the index found the declared order to be violated.
pub(crate) fn prescan_node_cache_stats(
    path: &Path,
    sections: Option<&SectionIndex>,
) -> Result<NodeCacheStats> {
    match sections {
        // Workers read their own blobs of the node section.
        Some(index) => prescan_node_cache_stats_from_indexed_blobs(par_node_blobs(
            index,
            std::slice::from_ref(&index.nodes()),
        )),
        None => {
            let reader = NodeBlobs::from_path(path)
                .with_context(|| format!("Pre-scan: failed to open {}", path.display()))?;
            prescan_node_cache_stats_from_blobs(reader)
        }
    }
}

/// Pre-scan the node IDs of a blob sequence, decoding blocks in parallel.
///
/// `blobs` must yield blobs in file order but need not cover a whole file: a
/// caller that already knows where the node section is can pass just those
/// blobs. Ways and relations in a block are skipped without being iterated.
///
/// The result equals observing every node ID sequentially in file order: each
/// block is summarized on a worker and the summaries are combined by position.
fn prescan_node_cache_stats_from_blobs<I>(blobs: I) -> Result<NodeCacheStats>
where
    I: Iterator<Item = osmpbf::Result<NodeBlob>> + Send,
{
    prescan_node_cache_stats_from_indexed_blobs(
        blobs
            .enumerate()
            .par_bridge()
            .map(|(index, blob)| Ok((index, blob?))),
    )
}

/// Pre-scan blobs that arrive in any order, each with its position in file
/// order (any strictly increasing numbering works).
fn prescan_node_cache_stats_from_indexed_blobs<I>(blobs: I) -> Result<NodeCacheStats>
where
    I: ParallelIterator<Item = Result<(usize, NodeBlob)>>,
{
    let progress = ProgressCounter::new(
        "Pre-scan: nodes",
        CounterKind::PRESCANNED_NODES,
        None,
        1_000_000,
    );

    let runs = blobs
        .try_fold(Vec::new, |mut runs, entry| -> Result<_> {
            let (index, blob) = entry.context("Pre-scan: failed to read blob")?;
            let Some(run) = prescan_blob(blob, "Pre-scan: failed to decode block")? else {
                return Ok(runs);
            };
            if run.count > 0 {
                progress.inc(run.count);
                runs.push((index, run));
            }
            Ok(runs)
        })
        .try_reduce(Vec::new, |mut left, mut right| {
            left.append(&mut right);
            Ok(left)
        })?;

    let stats = NodeCacheStats::from_indexed_runs(runs);

    progress.finish();
    tracing::info!(
        "Pre-scan: found {} nodes; max node ID {}; sorted: {}",
        stats.node_count,
        stats.max_node_id,
        stats.node_ids_sorted
    );
    Ok(stats)
}

/// Node blocks decoded by [`sample_node_section`] in place of the pre-scan.
pub(crate) const NODE_SAMPLE_BLOCKS: usize = 256;

/// Decode `samples` evenly spaced blocks of the node section of a sorted,
/// section-indexed input, the last node block always among them.
///
/// Returns `Ok(None)` when the section is too small to be worth sampling
/// (the full pre-scan is cheap then) or when the sample contradicts the
/// declared order: an empty block, IDs out of order inside a sampled block,
/// or sampled blocks out of order relative to each other. The caller then
/// falls back to the full pre-scan, which reads every node ID.
pub(crate) fn sample_node_section(
    index: &SectionIndex,
    samples: usize,
) -> Result<Option<NodeSample>> {
    let nodes = index.nodes();
    let section_blocks = nodes.len();
    if samples < 2 || section_blocks < samples.saturating_mul(2) {
        return Ok(None);
    }
    let last_block = nodes.end - 1;
    // Distinct and increasing because there are at least twice as many blocks
    // as samples; the final one is the last node block.
    let picks: Vec<usize> = (0..samples)
        .map(|step| nodes.start + step * (section_blocks - 1) / (samples - 1))
        .collect();

    let runs = picks
        .par_iter()
        .map(|&block_index| -> Result<(usize, NodeIdRun, u64)> {
            let blocks = block_index..block_index + 1;
            let bytes = index.byte_range(&blocks)?;
            let blob = NodeBlobs::from_section(index, blocks)?
                .next()
                .ok_or_else(|| anyhow!("Pre-scan: node block {block_index} is missing"))?
                .context("Pre-scan: failed to read sampled block")?;
            let run = prescan_blob(blob, "Pre-scan: failed to decode sampled block")?
                .ok_or_else(|| anyhow!("Pre-scan: node block {block_index} is not a data block"))?;
            Ok((block_index, run, bytes.end - bytes.start))
        })
        .collect::<Result<Vec<_>>>()?;

    let mut sample = NodeSample {
        section_blocks: section_blocks as u64,
        section_bytes: {
            let bytes = index.byte_range(&nodes)?;
            bytes.end - bytes.start
        },
        body_blocks: 0,
        body_nodes: 0,
        last_block_nodes: 0,
        sampled_bytes: 0,
        max_node_id: 0,
    };
    for (block_index, run, bytes) in &runs {
        if run.count == 0 {
            return Ok(None);
        }
        sample.sampled_bytes += bytes;
        if *block_index == last_block {
            sample.last_block_nodes = run.count;
        } else {
            sample.body_blocks += 1;
            sample.body_nodes += run.count;
        }
    }
    let observed = NodeCacheStats::from_indexed_runs(
        runs.into_iter()
            .map(|(block_index, run, _)| (block_index, run))
            .collect(),
    );
    if !observed.node_ids_sorted {
        return Ok(None);
    }
    sample.max_node_id = observed.max_node_id;
    Ok(Some(sample))
}

/// Summarize the node IDs of one blob: with the minimal decoder, which reads
/// nothing but the IDs, or through osmpbf when the blob is not a plain node
/// block that decoder handles. `None` for a blob that is not a data block.
fn prescan_blob(blob: NodeBlob, decode_context: &'static str) -> Result<Option<NodeIdRun>> {
    if let NodeBlob::Raw(raw) = &blob {
        let mut run = NodeIdRun::new();
        if raw.node_ids(|id| run.observe_node_id(id as u64)).is_some() {
            return Ok(Some(run));
        }
    }
    let blob = blob
        .into_osmpbf()
        .context("Pre-scan: failed to read blob")?;
    if blob.get_type() != BlobType::OsmData {
        return Ok(None);
    }
    let block = blob.to_primitiveblock().context(decode_context)?;
    Ok(Some(prescan_block(&block)))
}

/// Summarize the node IDs of one block. Ways and relations are never iterated.
fn prescan_block(block: &PrimitiveBlock) -> NodeIdRun {
    let mut run = NodeIdRun::new();
    for group in block.groups() {
        for node in group.nodes() {
            run.observe_node_id(node.id() as u64);
        }
        for node in group.dense_nodes() {
            run.observe_node_id(node.id() as u64);
        }
    }
    run
}

/// Pass 0: Scan relations to collect the set of member way IDs that will be
/// needed for relation geometry assembly. This allows pass 1 to collect only
/// the usable way members of selected relations instead of all area relations.
/// Way refs remain in memory; completed features stream through bounded batches.
///
/// With a section index only the relation blocks are read.
pub(crate) fn pass0_scan_relations(
    path: &Path,
    sections: Option<&SectionIndex>,
    config: &CompiledConfig,
    metadata_availability: Option<&MetadataAvailability>,
) -> Result<HashSet<i64>> {
    let reader = NodeBlobs::open(path, sections.map(|index| (index, index.relations())))?;
    let blocks = BlockSkipper::new(config, metadata_availability, PrefilterScope::RelationScan);
    let way_ids: Arc<Mutex<HashSet<i64>>> = Arc::new(Mutex::new(HashSet::new()));
    let progress = Arc::new(ProgressCounter::new(
        "Pass 0: scanning relations",
        CounterKind::SELECTED_RELATIONS,
        None,
        10_000,
    ));

    let way_ids_ref = Arc::clone(&way_ids);
    let progress_ref = Arc::clone(&progress);
    reader
        .par_bridge()
        .try_for_each(move |blob_result| -> Result<()> {
            match blocks.decode(blob_result?) {
                Ok(DecodedBlob::Block(block)) => {
                    // No relation-enabled table can select anything here.
                    if config
                        .block_prefilter
                        .rules_out(&block, PrefilterScope::RelationScan)
                    {
                        observe_skipped_block(
                            &block,
                            config,
                            metadata_availability,
                            ObservedElements {
                                nodes: false,
                                ways: false,
                                relations: true,
                            },
                        );
                        return Ok(());
                    }
                    let mut local_ids: Vec<i64> = Vec::new();
                    // Counted per block and added once, not per relation.
                    let observations =
                        metadata_availability.map(|_| MetadataObservations::default());
                    // Tags are read in place: no relation needs an owned map here.
                    let mut tags = crate::pipeline::TagBuffer::new();
                    for element in block.elements() {
                        if let Element::Relation(rel) = element {
                            tags.clear();
                            tags.extend(rel.tags());
                            let mut metadata = None;
                            if !crate::pipeline::selecting_relation_tables(
                                &rel,
                                tags.as_slice(),
                                config,
                                &mut metadata,
                                observations.as_ref(),
                            )
                            .is_empty()
                            {
                                for member in rel.members() {
                                    if member.member_type == RelMemberType::Way
                                        && matches!(
                                            member.role().unwrap_or(""),
                                            "outer" | "inner" | ""
                                        )
                                    {
                                        local_ids.push(member.member_id);
                                    }
                                }
                                progress_ref.inc(1);
                            }
                        }
                    }
                    if let (Some(totals), Some(observations)) =
                        (metadata_availability, observations.as_ref())
                    {
                        totals.record_all(observations);
                    }
                    if !local_ids.is_empty() {
                        let mut set = way_ids_ref.lock().unwrap();
                        set.extend(local_ids);
                    }
                    Ok(())
                }
                Ok(_) => Ok(()),
                Err(error) => Err(error.into()),
            }
        })?;

    progress.finish();
    let way_ids = Arc::try_unwrap(way_ids)
        .expect("pass0 way_ids Arc should have single owner")
        .into_inner()
        .unwrap();
    tracing::info!(
        "Pass 0: found {} unique way IDs referenced by relations.",
        way_ids.len()
    );
    Ok(way_ids)
}

pub(crate) struct IndexedInput {
    pub node_store: NodeStoreWriter,
    pub node_count: u64,
    pub way_store: WayStore,
    /// Number of OSM data blocks in the whole input: taken from the section
    /// index when there is one, otherwise counted while decoding.
    pub data_blocks: u64,
}

/// A decoded block's nodes in block order: `(id, coordinates)`, the
/// coordinates as [`crate::storage::pack_fixed_coords`] packs them.
type NodeBatch = Vec<(u64, i64)>;

/// "The node store takes no blocks encoded ahead" for the block phase the
/// writer of [`pass1_index_nodes`] shares with its workers.
const NO_BLOCK_PHASE: usize = usize::MAX;

/// Typical number of nodes in a block written by osmium/osmosis.
const NODE_BATCH_CAPACITY: usize = 8_000;

/// Keeps parallel decoding from running far ahead of an in-order writer.
///
/// With ordered commits the writer can only take block `n` after block
/// `n - 1`, so every block decoded early has to be held in memory. Workers
/// therefore wait before decoding a block more than `window` blocks past the
/// last committed one. The worker holding the next block to commit is never
/// made to wait, so the pass always makes progress.
struct CommitGate {
    state: Mutex<GateState>,
    changed: Condvar,
    window: u64,
}

struct GateState {
    /// Number of blobs committed so far, i.e. the next sequence number due.
    committed: u64,
    /// A worker failed: the pass is ending, nobody needs to wait any more.
    released: bool,
    /// The writer is gone: nothing sent from now on will be written.
    writer_gone: bool,
}

impl CommitGate {
    fn new(window: u64) -> Self {
        Self {
            state: Mutex::new(GateState {
                committed: 0,
                released: false,
                writer_gone: false,
            }),
            changed: Condvar::new(),
            window,
        }
    }

    /// Block until blob `seq` is within the window. An error means the
    /// writer stopped, like a failed send.
    fn wait_turn(&self, seq: u64) -> Result<()> {
        let poisoned = || anyhow!("Pipeline: node commit gate lock poisoned");
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        while !state.released
            && !state.writer_gone
            && seq >= state.committed.saturating_add(self.window)
        {
            state = self.changed.wait(state).map_err(|_| poisoned())?;
        }
        if state.writer_gone {
            return Err(anyhow!(
                "Pipeline: Failed to send node batch: node writer stopped"
            ));
        }
        Ok(())
    }

    fn update(&self, change: impl FnOnce(&mut GateState)) {
        if let Ok(mut state) = self.state.lock() {
            change(&mut state);
        }
        self.changed.notify_all();
    }
}

/// Tells the gate when the writer thread ends, however it ends.
struct WriterGuard(Arc<CommitGate>);

impl Drop for WriterGuard {
    fn drop(&mut self) {
        self.0.update(|state| state.writer_gone = true);
    }
}

/// With a section index only the node blocks are read here; when
/// `way_filter` is set the way section is then read on its own, by
/// [`collect_member_ways`], for the refs of those ways. Without an index the
/// one read of the whole file serves both.
///
/// Blocks are always decoded in parallel. With `use_parallel` the node store
/// receives them in whatever order they finish. Without it (the sparse cache,
/// which needs ascending IDs) blobs are numbered in file order and the
/// writer commits them in exactly that order, so the store sees the same
/// sequence of nodes as a sequential read of the file.
pub(crate) fn pass1_index_nodes(
    path: &Path,
    sections: Option<&SectionIndex>,
    node_store: NodeStoreWriter,
    use_parallel: bool,
    way_filter: Option<Arc<HashSet<i64>>>,
    expected_nodes: Option<u64>,
) -> Result<IndexedInput> {
    // A block on the boundary of the two sections is read by both: for its
    // nodes here, for its ways by the member-way collection.
    let section = sections.map(|index| (index, index.nodes()));
    let (way_filter, indexed_member_ways) = match (sections, way_filter) {
        (Some(index), Some(wanted)) => (None, Some((index, wanted))),
        (_, way_filter) => (way_filter, None),
    };
    let ordered = !use_parallel;
    // (position, blob) pairs. An ordered commit needs the blobs in file
    // order, which one reader feeding the workers gives; otherwise, with a
    // section index, the workers read their own blobs.
    let blobs = match &section {
        Some((index, blocks)) if !ordered => {
            Either::Left(par_node_blobs(index, std::slice::from_ref(blocks)))
        }
        _ => Either::Right(
            NodeBlobs::open(path, section.clone())?
                .enumerate()
                .par_bridge()
                .map(|(position, blob)| Ok((position, blob?))),
        ),
    };
    // Counted for free here so the extraction pass can report a real block
    // total. Only meaningful without a section index: with one, this pass
    // does not see every block.
    let data_blocks = Arc::new(AtomicU64::new(0));
    let (tx, rx) = bounded::<(u64, NodeBatch, Option<EncodedNodeBlocks>)>(64);
    // A store of encoded blocks (the compact cache) tells the workers where
    // in a block its next node falls, and they encode the whole blocks of
    // their batch for that; the writer then only appends them. Blocks of an
    // input mostly hold the same number of nodes, so what was true when a
    // worker looked is usually still true when its batch is committed; when
    // it is not, the writer encodes that batch itself.
    let block_phase = Arc::new(AtomicUsize::new(
        node_store
            .block_phase()
            .filter(|_| ordered)
            .unwrap_or(NO_BLOCK_PHASE),
    ));
    let way_store: Arc<Mutex<WayStore>> = Arc::new(Mutex::new(WayStore::new()));
    let header_logged = Arc::new(AtomicBool::new(false));
    if let Some(index) = sections {
        // The header blob is outside the blocks read below.
        log_sorted_header(index.header(), &header_logged);
    }

    let window = (rayon::current_num_threads() as u64 * 4).max(64);
    let gate = Arc::new(CommitGate::new(window));

    let writer_gate = Arc::clone(&gate);
    let writer_phase = Arc::clone(&block_phase);
    let writer = std::thread::spawn(move || -> Result<(NodeStoreWriter, u64, usize)> {
        let _guard = WriterGuard(Arc::clone(&writer_gate));
        let mut node_store = node_store;
        let mut node_count = 0u64;
        let progress = ProgressCounter::new(
            "Pass 1/2: indexing",
            CounterKind::INDEXED_NODES,
            expected_nodes,
            100_000,
        );
        let mut commit = |(batch, encoded): (NodeBatch, Option<EncodedNodeBlocks>)| -> Result<()> {
            if batch.is_empty() {
                return Ok(());
            }
            node_store
                .put_encoded_batch(&batch, encoded.as_ref())
                .map_err(|failed| {
                    failed
                        .error
                        .context(format!("Pipeline: Failed writing node {}", failed.id))
                })?;
            if ordered {
                if let Some(phase) = node_store.block_phase() {
                    writer_phase.store(phase, Ordering::Relaxed);
                }
            }
            node_count += batch.len() as u64;
            progress.inc(batch.len() as u64);
            Ok(())
        };

        // Blocks that arrived before their turn, by sequence number.
        let mut early: HashMap<u64, (NodeBatch, Option<EncodedNodeBlocks>)> = HashMap::new();
        let mut next = 0u64;
        for (seq, batch, encoded) in rx {
            let batch = (batch, encoded);
            if !ordered {
                commit(batch)?;
                continue;
            }
            if seq != next {
                early.insert(seq, batch);
                continue;
            }
            commit(batch)?;
            next += 1;
            while let Some(batch) = early.remove(&next) {
                commit(batch)?;
                next += 1;
            }
            writer_gate.update(|state| state.committed = next);
        }

        progress.finish();
        Ok((node_store, node_count, early.len()))
    });

    let decode_result = {
        let header_logged = Arc::clone(&header_logged);
        let way_store = Arc::clone(&way_store);
        let data_blocks = Arc::clone(&data_blocks);
        let gate = Arc::clone(&gate);
        blobs.try_for_each(move |entry: Result<(usize, NodeBlob)>| -> Result<()> {
            let result = (|| -> Result<()> {
                let (seq, blob) = entry?;
                let seq = seq as u64;
                if ordered {
                    gate.wait_turn(seq)?;
                }
                let node_batch = index_blob(
                    blob,
                    way_filter.as_deref(),
                    &way_store,
                    &data_blocks,
                    &header_logged,
                )?;
                // An ordered writer needs every sequence number, even
                // for a blob without nodes.
                if ordered || !node_batch.is_empty() {
                    let encoded = match block_phase.load(Ordering::Relaxed) {
                        NO_BLOCK_PHASE => None,
                        phase => encode_node_blocks(&node_batch, phase),
                    };
                    tx.send((seq, node_batch, encoded))
                        .map_err(|err| anyhow!("Pipeline: Failed to send node batch: {err}"))?;
                }
                Ok(())
            })();
            if result.is_err() {
                // Let waiting workers go so the pass can end.
                gate.update(|state| state.released = true);
            }
            result
        })
    };

    let writer_join = writer.join();

    let (node_store, node_count, uncommitted) = match writer_join {
        Ok(Ok(result)) => result,
        Ok(Err(writer_err)) => {
            return if decode_result.is_err() {
                Err(writer_err.context("writer thread failed (caused channel disconnect)"))
            } else {
                Err(writer_err)
            };
        }
        Err(panic_payload) => {
            let panic_msg = panic_payload
                .downcast_ref::<&str>()
                .map(|s| s.to_string())
                .or_else(|| panic_payload.downcast_ref::<String>().cloned())
                .unwrap_or_else(|| "unknown panic".to_string());
            return Err(anyhow!(
                "Pipeline: Node writer thread panicked: {panic_msg}"
            ));
        }
    };

    decode_result?;
    if uncommitted > 0 {
        return Err(anyhow!(
            "Pipeline: {uncommitted} node blocks were left uncommitted by the ordered writer"
        ));
    }

    let way_store = match indexed_member_ways {
        Some((index, wanted)) => collect_member_ways(index, &wanted, || {})?,
        None => Arc::try_unwrap(way_store)
            .expect("way_store Arc should have single owner after decode")
            .into_inner()
            .unwrap(),
    };
    Ok(IndexedInput {
        node_store,
        node_count,
        way_store,
        data_blocks: match sections {
            Some(index) => index.data_blocks(),
            None => data_blocks.load(Ordering::Relaxed),
        },
    })
}

/// Decode one blob for node indexing: returns its nodes in block order and
/// stores the ways named by `way_filter`.
///
/// Node blocks go through the minimal decoder. Everything else (the header,
/// blocks holding ways that are needed, anything unusual) is decoded by
/// osmpbf as before.
fn index_blob(
    blob: NodeBlob,
    way_filter: Option<&HashSet<i64>>,
    way_store: &Mutex<WayStore>,
    data_blocks: &AtomicU64,
    header_logged: &Arc<AtomicBool>,
) -> Result<NodeBatch> {
    let mut node_batch = NodeBatch::new();
    if let NodeBlob::Raw(raw) = &blob {
        if raw.is_data() {
            node_batch.reserve(NODE_BATCH_CAPACITY);
            let decoded = raw.decode_nodes(way_filter.is_some(), |id, lat, lon| {
                node_batch.push((id as u64, crate::storage::pack_fixed_coords(lat, lon)));
            });
            if decoded.is_some() {
                data_blocks.fetch_add(1, Ordering::Relaxed);
                return Ok(node_batch);
            }
            node_batch.clear();
        }
    }

    let blob = blob.into_osmpbf()?;
    match blob.decode() {
        Ok(BlobDecode::OsmHeader(header)) => {
            log_sorted_header(&header, header_logged);
        }
        Ok(BlobDecode::OsmData(block)) => {
            data_blocks.fetch_add(1, Ordering::Relaxed);
            let mut way_batch: Vec<(i64, Vec<i64>)> = Vec::new();
            for element in block.elements() {
                match element {
                    Element::Node(node) => {
                        node_batch.push((
                            node.id() as u64,
                            crate::storage::packed_node(node.nano_lat(), node.nano_lon()),
                        ));
                    }
                    Element::DenseNode(node) => {
                        node_batch.push((
                            node.id() as u64,
                            crate::storage::packed_node(node.nano_lat(), node.nano_lon()),
                        ));
                    }
                    Element::Way(way) => {
                        if let Some(filter) = way_filter {
                            let id = way.id();
                            if filter.contains(&id) {
                                way_batch.push((id, way.refs().collect()));
                            }
                        }
                    }
                    _ => {}
                }
            }
            if !way_batch.is_empty() {
                let mut ws = way_store
                    .lock()
                    .map_err(|_| anyhow!("Pipeline: way store lock poisoned"))?;
                ws.extend(way_batch);
            }
        }
        Ok(BlobDecode::Unknown(unknown)) => {
            tracing::info!("Unknown blob: {}", unknown);
        }
        Err(error) => return Err(error.into()),
    }
    Ok(node_batch)
}

/// Element types an extraction pass can emit features from: a type no table
/// takes produces no rows, so its blocks need not be read at all.
///
/// Relation geometry is assembled from the node cache and the way refs that
/// pass 1 stored, so relation tables need nothing from the way blocks here.
pub(crate) fn extraction_kinds(config: &CompiledConfig) -> Kinds {
    let mut kinds = Kinds::NONE;
    for table in config.tables.values() {
        if table.geometry.node {
            kinds = kinds.union(Kinds::NODE);
        }
        if table.geometry.processes_ways() {
            kinds = kinds.union(Kinds::WAY);
        }
        if table.geometry.relation {
            kinds = kinds.union(Kinds::RELATION);
        }
    }
    kinds
}

/// Consecutive blocks a worker takes at a time in [`for_each_blob_in_order`].
/// One keeps the workers within a block per thread of each other, so little
/// finished output waits for an earlier block; the price is a file open and
/// seek per block, which is small next to decoding it.
const IN_ORDER_RUN_BLOCKS: usize = 1;

/// Call `visit` for every blob of the given block ranges of an indexed file,
/// from the rayon workers, each reading its own blobs.
///
/// `visit` gets the blob's sequence number: `first_seq` for the first block
/// of the first range, counting up through the ranges in the order given.
/// Workers take blocks in that order, which is what
/// [`super::sink_writer::SinkSender::commit_block`] needs to write output in
/// input order without holding much back. A read failure is passed to `visit`
/// as the blob, so that it reaches the same error handling as the work
/// itself. After the first error no further blocks are taken.
pub(crate) fn for_each_blob_in_order<F>(
    index: &SectionIndex,
    ranges: &[Range<usize>],
    first_seq: u64,
    visit: F,
) -> Result<()>
where
    F: Fn(u64, Result<NodeBlob>) -> Result<()> + Sync,
{
    let mut runs: Vec<(u64, Range<usize>)> = Vec::new();
    let mut seq = first_seq;
    for range in ranges {
        for start in range.clone().step_by(IN_ORDER_RUN_BLOCKS) {
            let run = start..(start + IN_ORDER_RUN_BLOCKS).min(range.end);
            let blocks = run.len() as u64;
            runs.push((seq, run));
            seq += blocks;
        }
    }

    let read_run = |first: u64, run: &Range<usize>| -> Result<()> {
        let mut seq = first;
        match NodeBlobs::from_section(index, run.clone()) {
            Ok(blobs) => {
                for blob in blobs {
                    visit(seq, blob.map_err(anyhow::Error::from))?;
                    seq += 1;
                }
            }
            Err(error) => return visit(seq, Err(error)),
        }
        if seq != first + run.len() as u64 {
            return visit(
                seq,
                Err(anyhow!(
                    "Pipeline: input ended inside data blocks {}..{}",
                    run.start,
                    run.end
                )),
            );
        }
        Ok(())
    };

    let next_run = AtomicUsize::new(0);
    let failed = AtomicBool::new(false);
    (0..rayon::current_num_threads())
        .into_par_iter()
        .try_for_each(|_| -> Result<()> {
            while !failed.load(Ordering::Relaxed) {
                let Some((first, run)) = runs.get(next_run.fetch_add(1, Ordering::Relaxed)) else {
                    break;
                };
                if let Err(error) = read_run(*first, run) {
                    failed.store(true, Ordering::Relaxed);
                    return Err(error);
                }
            }
            Ok(())
        })
}

/// The rows of `block`, or the means to produce them part by part, as the
/// processor plans it.
pub(crate) fn block_work<P>(processor: &Arc<P>, block: PrimitiveBlock) -> Result<BlockWork>
where
    P: BlockProcessor + 'static,
{
    Ok(match processor.plan(&block) {
        BlockPlan::Whole => BlockWork::Rows(processor.process_block(block)?),
        BlockPlan::Empty => BlockWork::Rows(Vec::new()),
        BlockPlan::Parts(count) => {
            let processor = Arc::clone(processor);
            BlockWork::Parts {
                count,
                produce: Arc::new(move |part| processor.process_part(&block, part)),
            }
        }
    })
}

/// [`block_work`] for what [`BlockSkipper::decode`] made of a data blob.
pub(crate) fn decoded_work<P>(processor: &Arc<P>, decoded: DecodedBlob) -> Result<BlockWork>
where
    P: BlockProcessor + 'static,
{
    match decoded {
        DecodedBlob::Block(block) => block_work(processor, block),
        // A block with a way in it is never planned in parts.
        DecodedBlob::Ways(block) => {
            let rows = processor.process_way_block(&block);
            recycle_way_block(block);
            Ok(BlockWork::Rows(rows?))
        }
        // What the processor would have returned for it: no rows.
        DecodedBlob::Skipped | DecodedBlob::Header | DecodedBlob::Unknown(_) => {
            Ok(BlockWork::Rows(Vec::new()))
        }
    }
}

/// Run `processor` over the input's data blocks and stream its rows to the
/// sinks.
///
/// With a section index only blocks that can hold an element of `kinds` are
/// read, each exactly once, and the progress total is that number of blocks.
/// A block at a section boundary may also hold elements of an unwanted type;
/// the processor sees them as it would when reading the whole file. Without
/// an index every blob is read.
pub(crate) fn run_pass<P>(
    input: ExtractionInput<'_>,
    kinds: Kinds,
    blocks: BlockSkipper<'_>,
    processor: Arc<P>,
    sinks: SinkMap,
    label: &'static str,
) -> Result<HashMap<String, u64>>
where
    P: BlockProcessor + 'static,
{
    let selected = input
        .sections
        .map(|index| (index, index.blocks_with(kinds)));
    let total_blocks = match &selected {
        Some((index, ranges)) => {
            let blocks: usize = ranges.iter().map(|range| range.len()).sum();
            tracing::info!(
                "{label}: reading {blocks} of {} data blocks",
                index.data_blocks()
            );
            Some(blocks as u64)
        }
        None => input.data_blocks,
    };
    let progress = Arc::new(ProgressCounter::new(
        label,
        CounterKind::PROCESSED_BLOCKS,
        total_blocks,
        100,
    ));

    // Workers serialize their own rows; the writer thread only appends.
    let writer = SinkWriter::spawn(sinks, label)?;
    let output = writer.sender();

    let processor = processor.clone();
    // `seq` is the blob's position in input order among the blobs this pass
    // reads; the writer commits them in that order.
    let process_blob = |seq: u64, blob: Result<NodeBlob>| -> Result<()> {
        output.commit_work(seq, || {
            let decoded = match blocks.decode(blob?)? {
                DecodedBlob::Header => return Ok(BlockWork::Rows(Vec::new())),
                DecodedBlob::Unknown(unknown) => {
                    tracing::info!("Unknown blob: {}", unknown);
                    return Ok(BlockWork::Rows(Vec::new()));
                }
                decoded => decoded,
            };

            progress.inc(1);
            #[cfg(debug_assertions)]
            crate::events::debug_panic_trigger();
            #[cfg(debug_assertions)]
            crate::oom::debug_trigger();

            decoded_work(&processor, decoded)
        })
    };
    let decode_result = match &selected {
        // Workers read their own blobs, taking them in input order.
        Some((index, ranges)) => for_each_blob_in_order(index, ranges, 0, process_blob),
        // One reader feeds the workers, in input order.
        None => NodeBlobs::from_path(input.path)
            .map_err(anyhow::Error::from)
            .and_then(|reader| {
                reader
                    .enumerate()
                    .par_bridge()
                    .try_for_each(|(seq, blob_result)| {
                        process_blob(seq as u64, blob_result.map_err(anyhow::Error::from))
                    })
            }),
    };

    let match_counts = writer.finish(decode_result.is_err())?;

    decode_result?;

    progress.finish();
    Ok(match_counts)
}

/// The input file for an extraction pass.
#[derive(Clone, Copy)]
pub(crate) struct ExtractionInput<'a> {
    pub path: &'a Path,
    /// Section index of a sorted input: the pass then reads only the sections
    /// it can emit features from.
    pub sections: Option<&'a SectionIndex>,
    /// Number of data blocks in the file when an earlier pass has counted
    /// them. Used as the progress total when there is no section index.
    pub data_blocks: Option<u64>,
}

pub(crate) fn pass2_process(
    input: ExtractionInput<'_>,
    config: Arc<CompiledConfig>,
    runtime: Arc<RuntimeConfig>,
    node_store: Arc<NodeStoreReader>,
    way_store: Arc<WayStore>,
    sinks: SinkMap,
    metadata_availability: Option<Arc<MetadataAvailability>>,
) -> Result<HashMap<String, u64>> {
    let processor = Arc::new(StandardProcessor {
        relation_failures: Mutex::default(),
        config,
        runtime,
        node_store,
        way_store,
        metadata_availability,
    });
    let kinds = extraction_kinds(&processor.config);
    let counts = run_pass(
        input,
        kinds,
        BlockSkipper::new(
            &processor.config,
            processor.metadata_availability.as_deref(),
            PrefilterScope::Extraction,
        )
        .borrowing_ways(),
        Arc::clone(&processor),
        sinks,
        "Pass 2/2: blocks",
    )?;
    log_extraction_summaries(&processor)?;
    Ok(counts)
}

/// The once-per-run summaries that follow feature extraction, whichever
/// strategy ran it.
pub(crate) fn log_extraction_summaries(processor: &StandardProcessor) -> Result<()> {
    processor.config.block_prefilter.log_extraction_stats();
    let failures = processor
        .relation_failures
        .lock()
        .map_err(|e| anyhow!("Relation statistics lock poisoned: {e}"))?;
    for (reason, count) in failures.iter() {
        tracing::warn!("Skipped {} relation(s): {}", count, reason);
    }
    // One summary per run; the per-way warnings above it stop after a few.
    if let Some(summary) = processor
        .runtime
        .missing_nodes
        .snapshot()
        .summary(processor.runtime.missing_node_policy)
    {
        tracing::warn!("{}", summary);
    }
    Ok(())
}

pub(crate) fn pass_nodes_only(
    path: &Path,
    config: Arc<CompiledConfig>,
    runtime: Arc<RuntimeConfig>,
    sinks: SinkMap,
    metadata_availability: Option<Arc<MetadataAvailability>>,
) -> Result<HashMap<String, u64>> {
    // Only nodes are emitted here, whatever else the tables ask for.
    let kinds = if extraction_kinds(&config).has(Kinds::NODE) {
        Kinds::NODE
    } else {
        Kinds::NONE
    };
    let processor = Arc::new(NodesOnlyProcessor {
        config: Arc::clone(&config),
        runtime,
        metadata_availability,
    });
    let blocks = BlockSkipper::new(
        &config,
        processor.metadata_availability.as_deref(),
        PrefilterScope::Extraction,
    );
    // On a sorted input only the node section is read. Otherwise no earlier
    // pass has read the input, so the block total is unknown.
    let sections = SectionIndex::try_build(path);
    let input = ExtractionInput {
        path,
        sections: sections.as_ref(),
        data_blocks: None,
    };
    let counts = run_pass(
        input,
        kinds,
        blocks,
        Arc::clone(&processor),
        sinks,
        "Single pass: blocks",
    )?;
    config.block_prefilter.log_extraction_stats();
    Ok(counts)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::FiltersConfig;
    use crate::sinks::FeatureRow;
    use osmpbf::BlobReader;
    use std::ops::Range;

    fn scan(filter: &str, enabled: bool) -> HashSet<i64> {
        let yaml = format!(
            r#"
tables:
  selected:
    filter: '{filter}'
    geometry:
      relation: {enabled}
    columns: []
"#
        );
        let config: FiltersConfig = serde_yaml::from_str(&yaml).unwrap();
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("fixture/library_square.osm.pbf");
        pass0_scan_relations(&path, None, &config.compile().unwrap(), None).unwrap()
    }

    #[test]
    fn relation_prescan_applies_tag_and_metadata_filters() {
        let selected = scan(
            "building=apartments & meta:id=7702932 & meta:type=relation",
            true,
        );
        assert!(!selected.is_empty());
        assert_eq!(selected, scan("meta:id=7702932", true));
        let all = scan("type=multipolygon|boundary", true);
        assert!(selected.is_subset(&all));
        assert!(selected.len() < all.len());
        assert!(scan("building=apartments & meta:id=0", true).is_empty());
        assert!(scan(
            "building=apartments & meta:timestamp>\"2999-01-01T00:00:00Z\"",
            true
        )
        .is_empty());
    }

    #[test]
    fn relation_prescan_respects_opt_in_and_area_types() {
        assert!(scan("type=multipolygon|boundary", false).is_empty());
        assert!(scan("type=route", true).is_empty());
    }

    /// The pre-scan as it was before parallelization: every element, in file order.
    fn sequential_prescan(path: &Path) -> NodeCacheStats {
        let mut stats = NodeCacheStats::new();
        for blob in BlobReader::from_path(path).unwrap() {
            if let BlobDecode::OsmData(block) = blob.unwrap().decode().unwrap() {
                for element in block.elements() {
                    match element {
                        Element::Node(node) => stats.observe_node_id(node.id() as u64),
                        Element::DenseNode(node) => stats.observe_node_id(node.id() as u64),
                        _ => {}
                    }
                }
            }
        }
        stats
    }

    #[test]
    fn parallel_prescan_matches_sequential_scan() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("fixture/library_square.osm.pbf");
        let expected = sequential_prescan(&path);
        assert!(expected.node_count > 0);

        assert_eq!(prescan_node_cache_stats(&path, None).unwrap(), expected);
        // The same blobs handed over as osmpbf blobs take the osmpbf path.
        let blobs = BlobReader::from_path(&path)
            .unwrap()
            .map(|blob| blob.map(NodeBlob::Osmpbf));
        assert_eq!(
            prescan_node_cache_stats_from_blobs(blobs).unwrap(),
            expected
        );
    }

    #[test]
    fn prescan_of_the_node_section_matches_whole_file_scan() {
        use crate::app::sections::testpbf;
        for mixed in [false, true] {
            let blocks = testpbf::sorted_blocks(200, 90, 30, 16, mixed);
            let file = testpbf::file(true, &blocks);
            let path = file.path();
            let index = SectionIndex::build(path)
                .unwrap()
                .expect("sorted file should be indexed");

            let whole = prescan_node_cache_stats(path, None).unwrap();
            assert_eq!(whole.node_count, 200, "mixed={mixed}");
            assert_eq!(
                prescan_node_cache_stats(path, Some(&index)).unwrap(),
                whole,
                "mixed={mixed}"
            );
        }
    }

    #[test]
    fn prescan_of_no_blobs_is_empty() {
        let blobs = std::iter::empty::<osmpbf::Result<NodeBlob>>();
        let stats = prescan_node_cache_stats_from_blobs(blobs).unwrap();
        assert_eq!(stats, NodeCacheStats::new());
    }

    fn multipolygon_config() -> CompiledConfig {
        let yaml = r#"
tables:
  selected:
    filter: 'type=multipolygon'
    geometry:
      relation: true
    columns: []
"#;
        let config: FiltersConfig = serde_yaml::from_str(yaml).unwrap();
        config.compile().unwrap()
    }

    /// Passes 0 and 1 must produce the same result from the section index of
    /// a sorted file as from reading the whole file.
    #[test]
    fn sectioned_passes_match_whole_file_passes() {
        use crate::app::sections::testpbf;

        let config = multipolygon_config();
        for mixed in [false, true] {
            let blocks = testpbf::sorted_blocks(200, 90, 30, 16, mixed);
            let file = testpbf::file(true, &blocks);
            let path = file.path();
            let index = SectionIndex::build(path)
                .unwrap()
                .expect("sorted file should be indexed");
            if !mixed {
                // The point of the index: fewer blocks than the whole file.
                assert!(index.relations().len() < blocks.len() / 4);
                assert!(index.nodes().len() < blocks.len());
            }

            let whole_ids = pass0_scan_relations(path, None, &config, None).unwrap();
            let section_ids = pass0_scan_relations(path, Some(&index), &config, None).unwrap();
            // Relation `id` references ways `id` and `id % 90 + 1`.
            assert_eq!(whole_ids, (1..=31).collect::<HashSet<i64>>());
            assert_eq!(section_ids, whole_ids, "mixed={mixed}");

            let way_filter = Arc::new(whole_ids);
            for parallel in [false, true] {
                for filter in [None, Some(Arc::clone(&way_filter))] {
                    let label = format!(
                        "mixed={mixed} parallel={parallel} ways={}",
                        filter.is_some()
                    );
                    let run = |sections: Option<&SectionIndex>| {
                        let store = if parallel {
                            NodeStoreWriter::new_memory()
                        } else {
                            NodeStoreWriter::new_sparse().unwrap()
                        };
                        pass1_index_nodes(path, sections, store, parallel, filter.clone(), None)
                            .unwrap()
                    };
                    let whole = run(None);
                    let sectioned = run(Some(&index));

                    assert_eq!(whole.node_count, 200, "{label}");
                    assert_eq!(sectioned.node_count, 200, "{label}");
                    assert_eq!(whole.data_blocks, blocks.len() as u64, "{label}");
                    assert_eq!(sectioned.data_blocks, blocks.len() as u64, "{label}");
                    assert_eq!(
                        whole.way_store.len(),
                        if filter.is_some() { 31 } else { 0 },
                        "{label}"
                    );
                    assert_eq!(sectioned.way_store, whole.way_store, "{label}");

                    let whole_nodes = whole.node_store.finalize().unwrap();
                    let sectioned_nodes = sectioned.node_store.finalize().unwrap();
                    for id in 0..=201u64 {
                        assert_eq!(sectioned_nodes.get(id), whole_nodes.get(id), "{label}");
                    }
                    assert!(sectioned_nodes.get(200).is_some(), "{label}");
                }
            }
        }
    }

    /// Sink that records every row it is given.
    struct Recorder(Arc<Mutex<Vec<String>>>);

    impl crate::sinks::DataSink for Recorder {
        fn add_feature(&mut self, row: FeatureRow) -> Result<()> {
            let mut columns: Vec<_> = row.columns.iter().collect();
            columns.sort_by_key(|(name, _)| name.as_str());
            self.0
                .lock()
                .unwrap()
                .push(format!("{:?} {:?}", row.geometry, columns));
            Ok(())
        }

        fn finish(&mut self) -> Result<()> {
            Ok(())
        }
    }

    type Recorded = HashMap<String, Arc<Mutex<Vec<String>>>>;

    fn recording_sinks(config: &CompiledConfig) -> (SinkMap, Recorded) {
        let mut sinks = SinkMap::new();
        let mut recorded = Recorded::new();
        for name in config.tables.keys() {
            let rows = Arc::new(Mutex::new(Vec::new()));
            let sink: Box<dyn crate::sinks::DataSink> = Box::new(Recorder(Arc::clone(&rows)));
            sinks.insert(name.clone(), Arc::new(Mutex::new(sink)));
            recorded.insert(name.clone(), rows);
        }
        (sinks, recorded)
    }

    fn sorted_rows(recorded: &Recorded) -> Vec<(String, Vec<String>)> {
        let mut tables: Vec<(String, Vec<String>)> = recorded
            .iter()
            .map(|(name, rows)| {
                let mut rows = rows.lock().unwrap().clone();
                rows.sort();
                (name.clone(), rows)
            })
            .collect();
        tables.sort();
        tables
    }

    /// One table per requested element type, each matching everything.
    fn extraction_config(nodes: bool, ways: bool, relations: bool) -> CompiledConfig {
        let mut yaml = String::from("tables:\n");
        let mut table = |name: &str, geometry: &str| {
            yaml.push_str(&format!(
                "  {name}:\n    filter: ''\n    geometry: {{ {geometry} }}\n    columns:\n      \
                 - {{ name: id, source: 'meta:id', type: integer }}\n"
            ));
        };
        if nodes {
            table("nodes", "node: true, way: false, closed_way: false");
        }
        if ways {
            table("ways", "node: false, way: linestring, closed_way: polygon");
        }
        if relations {
            table(
                "relations",
                "node: false, way: false, closed_way: false, relation: true",
            );
        }
        let config: FiltersConfig = serde_yaml::from_str(&yaml).unwrap();
        config.compile().unwrap()
    }

    /// 120 nodes on a grid ten wide, 30 closed ways (grid squares) and 4 open
    /// ways, and 12 multipolygon relations of one closed way each,
    /// `per_block` elements to a block. With `mixed`, boundary blocks hold
    /// two element types.
    fn extraction_blocks(
        per_block: usize,
        mixed: bool,
    ) -> Vec<Vec<crate::app::sections::testpbf::Elem>> {
        use crate::app::sections::testpbf::Elem;
        let nodes: Vec<Elem> = (1..=120)
            .map(|id| Elem::NodeAt(id, (id / 10) * 10_000, (id % 10) * 10_000))
            .collect();
        let mut ways: Vec<Elem> = (1..=30)
            .map(|id| {
                // Lower-left corner, never in the last grid column.
                let corner = (id - 1) / 8 * 10 + (id - 1) % 8 + 1;
                let ring = vec![corner, corner + 1, corner + 11, corner + 10, corner];
                Elem::Way(id, ring)
            })
            .collect();
        ways.extend((31..=34).map(|id| Elem::Way(id, vec![id, id + 1, id + 5])));
        let relations: Vec<Elem> = (1..=12)
            .map(|id| Elem::Relation(id, vec![id * 2]))
            .collect();
        if mixed {
            let all: Vec<Elem> = nodes.into_iter().chain(ways).chain(relations).collect();
            all.chunks(per_block).map(<[Elem]>::to_vec).collect()
        } else {
            [nodes, ways, relations]
                .iter()
                .flat_map(|elems| elems.chunks(per_block).map(<[Elem]>::to_vec))
                .collect()
        }
    }

    /// Extraction that skips sections must emit exactly what reading the
    /// whole file emits, for every combination of table types.
    #[test]
    fn sectioned_extraction_matches_whole_file_extraction() {
        use crate::app::sections::testpbf;

        for mixed in [false, true] {
            let blocks = extraction_blocks(7, mixed);
            let file = testpbf::file(true, &blocks);
            let path = file.path();
            let index = SectionIndex::build(path)
                .unwrap()
                .expect("sorted file should be indexed");

            for mask in 1..8u8 {
                let (nodes, ways, relations) = (mask & 1 != 0, mask & 2 != 0, mask & 4 != 0);
                let label = format!("mixed={mixed} nodes={nodes} ways={ways} rels={relations}");
                let config = Arc::new(extraction_config(nodes, ways, relations));
                let kinds = extraction_kinds(&config);
                assert_eq!(kinds.has(Kinds::NODE), nodes, "{label}");
                assert_eq!(kinds.has(Kinds::WAY), ways, "{label}");
                assert_eq!(kinds.has(Kinds::RELATION), relations, "{label}");

                let extract = |sections: Option<&SectionIndex>| {
                    let way_filter = needs_way_store(&config).then(|| {
                        Arc::new(pass0_scan_relations(path, sections, &config, None).unwrap())
                    });
                    let indexed = pass1_index_nodes(
                        path,
                        sections,
                        NodeStoreWriter::new_memory(),
                        true,
                        way_filter,
                        None,
                    )
                    .unwrap();
                    let (sinks, recorded) = recording_sinks(&config);
                    let counts = pass2_process(
                        ExtractionInput {
                            path,
                            sections,
                            data_blocks: Some(indexed.data_blocks),
                        },
                        Arc::clone(&config),
                        Arc::new(RuntimeConfig::default()),
                        Arc::new(indexed.node_store.finalize().unwrap()),
                        Arc::new(indexed.way_store),
                        sinks,
                        None,
                    )
                    .unwrap();
                    (counts, sorted_rows(&recorded))
                };

                let (whole_counts, whole_rows) = extract(None);
                let (section_counts, section_rows) = extract(Some(&index));
                assert_eq!(section_counts, whole_counts, "{label}");
                assert_eq!(section_rows, whole_rows, "{label}");

                let count = |table: &str| whole_counts.get(table).copied().unwrap_or(0);
                assert_eq!(count("nodes"), if nodes { 120 } else { 0 }, "{label}");
                assert_eq!(count("ways"), if ways { 34 } else { 0 }, "{label}");
                assert_eq!(
                    count("relations"),
                    if relations { 12 } else { 0 },
                    "{label}"
                );

                // The skipped sections are really skipped.
                let read: usize = index.blocks_with(kinds).iter().map(Range::len).sum();
                if !mixed {
                    let expected = usize::from(nodes) * index.nodes().len()
                        + usize::from(ways) * index.ways().len()
                        + usize::from(relations) * index.relations().len();
                    assert_eq!(read, expected, "{label}");
                }
                assert!(read <= blocks.len(), "{label}");
            }
        }
    }

    /// Blocks of relations large enough to be committed in parts give the
    /// rows of every relation once and in input order, at any thread count,
    /// with and without a section index.
    #[test]
    fn large_relation_blocks_are_extracted_in_input_order() {
        use crate::app::sections::testpbf::{self, Elem};

        // 30 closed ways as in `extraction_blocks`, then 1,500 relations in
        // blocks of 700: two blocks of three parts and one small block.
        let mut blocks = extraction_blocks(200, false);
        blocks.retain(|block| !matches!(block[0], Elem::Relation(..)));
        let relations: Vec<Elem> = (1..=1_500)
            .map(|id| Elem::Relation(id, vec![(id - 1) % 30 + 1]))
            .collect();
        blocks.extend(relations.chunks(700).map(<[Elem]>::to_vec));
        let file = testpbf::file(true, &blocks);
        let path = file.path();
        let index = SectionIndex::build(path)
            .unwrap()
            .expect("sorted file should be indexed");
        let config = Arc::new(extraction_config(false, true, true));

        for threads in [1, 3, 8] {
            for sections in [None, Some(&index)] {
                let pool = rayon::ThreadPoolBuilder::new()
                    .num_threads(threads)
                    .build()
                    .unwrap();
                let rows = pool.install(|| {
                    let way_filter =
                        Arc::new(pass0_scan_relations(path, sections, &config, None).unwrap());
                    let indexed = pass1_index_nodes(
                        path,
                        sections,
                        NodeStoreWriter::new_memory(),
                        true,
                        Some(way_filter),
                        None,
                    )
                    .unwrap();
                    let (sinks, recorded) = recording_sinks(&config);
                    let counts = pass2_process(
                        ExtractionInput {
                            path,
                            sections,
                            data_blocks: Some(indexed.data_blocks),
                        },
                        Arc::clone(&config),
                        Arc::new(RuntimeConfig::default()),
                        Arc::new(indexed.node_store.finalize().unwrap()),
                        Arc::new(indexed.way_store),
                        sinks,
                        None,
                    )
                    .unwrap();
                    assert_eq!(counts["relations"], 1_500);
                    assert_eq!(counts["ways"], 34);
                    let rows = recorded["relations"].lock().unwrap().clone();
                    rows
                });
                let label = format!("{threads} threads, sections {}", sections.is_some());
                assert_eq!(rows.len(), 1_500, "{label}");
                for (at, row) in rows.iter().enumerate() {
                    assert!(
                        row.contains(&format!("Integer({})", at + 1)),
                        "{label}: row {at} is {row}"
                    );
                }
            }
        }
    }

    #[test]
    fn nodes_only_pass_matches_on_sorted_and_undeclared_files() {
        use crate::app::sections::testpbf;

        let config = Arc::new(extraction_config(true, false, false));
        for mixed in [false, true] {
            let blocks = extraction_blocks(7, mixed);
            let mut results = Vec::new();
            for declare_sorted in [false, true] {
                let file = testpbf::file(declare_sorted, &blocks);
                assert_eq!(
                    SectionIndex::try_build(file.path()).is_some(),
                    declare_sorted
                );
                let (sinks, recorded) = recording_sinks(&config);
                let counts = pass_nodes_only(
                    file.path(),
                    Arc::clone(&config),
                    Arc::new(RuntimeConfig::default()),
                    sinks,
                    None,
                )
                .unwrap();
                assert_eq!(counts.get("nodes"), Some(&120), "mixed={mixed}");
                results.push(sorted_rows(&recorded));
            }
            assert_eq!(results[0], results[1], "mixed={mixed}");
        }
    }

    /// Sparse-mode indexing decodes in parallel but must hand the store the
    /// nodes in file order. Far more blocks than the commit window, so workers
    /// do get held back and blocks do arrive early.
    #[test]
    fn ordered_indexing_commits_blocks_in_file_order() {
        use crate::app::sections::testpbf;
        let blocks = testpbf::sorted_blocks(6000, 40, 5, 3, false);
        let file = testpbf::file(true, &blocks);
        let path = file.path();
        let index = SectionIndex::build(path).unwrap().unwrap();

        let expected =
            pass1_index_nodes(path, None, NodeStoreWriter::new_memory(), true, None, None).unwrap();
        assert_eq!(expected.node_count, 6000);
        let expected = expected.node_store.finalize().unwrap();

        for sections in [None, Some(&index)] {
            let sparse = pass1_index_nodes(
                path,
                sections,
                NodeStoreWriter::new_sparse().unwrap(),
                false,
                None,
                Some(6000),
            )
            .unwrap();
            assert_eq!(sparse.node_count, 6000);
            assert_eq!(sparse.data_blocks, blocks.len() as u64);
            // An out-of-order commit would have failed the pass; check the
            // contents all the same.
            let sparse = sparse.node_store.finalize().unwrap();
            for id in 0..=6001u64 {
                assert_eq!(sparse.get(id), expected.get(id), "node {id}");
            }
        }
    }

    /// An input whose node IDs go backwards must fail sparse-mode indexing
    /// as an input error, exactly as when the pass read it sequentially.
    #[test]
    fn ordered_indexing_rejects_descending_node_ids() {
        use crate::app::sections::testpbf::{self, Elem};
        // Hundreds of blocks; one block near the end steps back.
        let mut blocks: Vec<Vec<Elem>> = (0..900i64)
            .map(|block| (1..=3).map(|i| Elem::Node(block * 3 + i)).collect())
            .collect();
        blocks.swap(700, 701);
        let file = testpbf::file(false, &blocks);

        let Err(error) = pass1_index_nodes(
            file.path(),
            None,
            NodeStoreWriter::new_sparse().unwrap(),
            false,
            None,
            None,
        ) else {
            panic!("descending node IDs must fail sparse indexing");
        };
        let message = format!("{error:#}");
        assert!(
            message.contains("out of order for sparse cache"),
            "{message}"
        );
        // The first node of the block that moved forward is the one reported.
        assert!(message.contains("Failed writing node 2101"), "{message}");
        assert_eq!(
            crate::failure::classify(&error),
            crate::failure::FailureClass::Input
        );

        // The same file is fine for a store that does not need order.
        let unordered = pass1_index_nodes(
            file.path(),
            None,
            NodeStoreWriter::new_memory(),
            true,
            None,
            None,
        )
        .unwrap();
        assert_eq!(unordered.node_count, 2700);
    }

    /// A blob that cannot be read ends ordered indexing with that error;
    /// workers waiting for their turn must not keep the pass alive.
    #[test]
    fn ordered_indexing_stops_on_a_damaged_file() {
        use crate::app::sections::testpbf;
        let blocks = testpbf::sorted_blocks(3000, 0, 0, 3, false);
        let bytes = testpbf::bytes(false, &blocks);
        for cut in [bytes.len() / 3, bytes.len() - 5] {
            let file = testpbf::file_from_bytes(&bytes[..cut]);
            for parallel in [false, true] {
                let store = if parallel {
                    NodeStoreWriter::new_memory()
                } else {
                    NodeStoreWriter::new_sparse().unwrap()
                };
                let reference: Option<String> = BlobReader::from_path(file.path())
                    .unwrap()
                    .find_map(|blob| blob.err().map(|error| error.to_string()));
                let result = pass1_index_nodes(file.path(), None, store, parallel, None, None);
                match (result, reference) {
                    (Err(error), Some(reference)) => {
                        assert_eq!(error.to_string(), reference, "cut {cut}")
                    }
                    (Ok(_), None) => {}
                    (result, reference) => panic!(
                        "cut {cut}: pass {:?}, osmpbf reader {reference:?}",
                        result.map(|indexed| indexed.node_count)
                    ),
                }
            }
        }
    }

    /// The fixture declares no sort order, so it has no index and the passes
    /// read the whole file.
    #[test]
    fn unsorted_fixture_falls_back_to_whole_file() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("fixture/library_square.osm.pbf");
        let sections = SectionIndex::try_build(&path);
        assert!(sections.is_none());
        let indexed = pass1_index_nodes(
            &path,
            sections.as_ref(),
            NodeStoreWriter::new_memory(),
            true,
            None,
            None,
        )
        .unwrap();
        assert!(indexed.node_count > 0);
        assert!(indexed.data_blocks > 0);
    }
}
