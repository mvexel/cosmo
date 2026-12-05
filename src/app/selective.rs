//! "Needed nodes only" execution strategy for sorted inputs.
//!
//! The normal path caches the coordinates of every node before it extracts
//! anything. When the filters select few ways and relations, nearly all of
//! that work is wasted. A sorted file stores nodes, ways and relations in
//! contiguous sections ([`SectionIndex`]), so the order can be turned around:
//!
//! A. Scan the ways, evaluating the table filters, and record the node IDs the
//!    selected ways and the member ways of selected relations (found by pass
//!    0, which the caller has already run) refer to. This stops as soon as
//!    the memory budget is exceeded.
//! B. Read the node section once, keeping coordinates for the recorded IDs
//!    only, and emit node features in the same read.
//! C. Run the ordinary extraction over the blocks that hold a selected way or
//!    relation, with the kept coordinates standing in for the node cache.
//!
//! No node cache, no scratch file. Features are produced by the same
//! processors as the normal path, so the output is the same multiset.
//!
//! The decision to continue is made from measured counts only. If the budget
//! is exceeded during A, nothing has been written to a sink and the caller
//! builds a node cache as usual, reusing the pass 0 result; the work lost is
//! the part of the way section read so far.
//!
//! Seams other work is expected to touch:
//! - [`SinkWriter`] is a private copy of the sink-writing half of
//!   `passes::run_pass`; replace it with the shared one once that exists.
//! - [`cache_would_accept`] reproduces the input failures of the node cache
//!   the normal path would have written.

use anyhow::{anyhow, Result};
use crossbeam_channel::{bounded, Sender};
use rayon::prelude::*;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

use crate::app::cache::{NodeCacheStats, NodeIdRun, ResolvedNodeCacheMode};
use crate::config::{CompiledConfig, NodeCacheMode, RuntimeConfig};
use crate::metadata::{MetadataAvailability, MetadataObservations};
use crate::pipeline::{
    observe_skipped_block, process_block_nodes_only_collect, untagged_ways_may_match,
    way_matches_any_table, BlockProcessor, ObservedElements, PrefilterScope, StandardProcessor,
    TagBuffer, WayStore,
};
use crate::sinks::FeatureRow;
use crate::storage::SubsetNodeStore;
use crate::utils::{CounterKind, ProgressCounter};

use super::cli::{ConvertArgs, SelectiveMode};
use super::nodeblock::{par_node_blobs, DecodedBlob, NodeBlob};
use super::passes::{needs_way_store, BlockSkipper};
use super::sections::SectionIndex;
use super::sink_setup::SinkMap;

/// Budgeted bytes per needed node: 8 for its ID, 8 for its coordinates and
/// one presence bit, rounded up. The scan's ID list, duplicates included,
/// stays below 16 bytes per distinct node plus `MIN_DEDUP_GROWTH` IDs.
const BYTES_PER_NEEDED_NODE: u64 = 17;
/// Budgeted bytes per node ref of a relation member way kept for assembly.
const BYTES_PER_WAY_REF: u64 = 8;
/// Budgeted fixed cost of one kept relation member way (map entry and Vec).
const BYTES_PER_WAY: u64 = 64;
/// The needed list is deduplicated whenever it has at least doubled, and at
/// least every this many new IDs.
const MIN_DEDUP_GROWTH: usize = 1 << 18;

/// What became of the attempt.
pub(crate) enum Attempt {
    /// Not applicable to this run; nothing was read.
    NotTried,
    /// The filters need more than the memory budget allows. Nothing was
    /// written to a sink; the caller must run the normal path.
    Abandoned,
    /// The conversion is done: per-table feature counts.
    Completed(HashMap<String, u64>),
}

/// What the caller has established before the attempt.
#[derive(Clone, Copy)]
pub(crate) struct Input<'a> {
    /// Proof that the input is sorted by type.
    pub index: &'a SectionIndex,
    /// Pass 0 result: member ways of the selected relations, when a table
    /// enables relation geometry.
    pub member_ways: Option<&'a HashSet<i64>>,
    /// The node cache the normal path would build for this input.
    pub cache: &'a ResolvedNodeCacheMode,
    /// Whether `cache` was chosen from a sample of the node section.
    pub cache_from_sample: bool,
}

/// Try the strategy as the command line allows it.
pub(crate) fn attempt(
    args: &ConvertArgs,
    input: Input<'_>,
    config: &Arc<CompiledConfig>,
    runtime: &Arc<RuntimeConfig>,
    sinks: &SinkMap,
    metadata_availability: Option<&Arc<MetadataAvailability>>,
) -> Result<Attempt> {
    let budget_bytes = match args.selective {
        SelectiveMode::Off => return Ok(Attempt::NotTried),
        SelectiveMode::On => u64::MAX,
        SelectiveMode::Auto => {
            if args.node_cache.is_some() || args.node_cache_file.is_some() {
                // The caller asked for a node cache file at a given path, or
                // supplied a persisted one (which wins over this strategy).
                return Ok(Attempt::NotTried);
            }
            args.selective_memory_mb.saturating_mul(1024 * 1024)
        }
    };
    run(
        input,
        config,
        runtime,
        sinks,
        metadata_availability,
        budget_bytes,
    )
}

fn run(
    input: Input<'_>,
    config: &Arc<CompiledConfig>,
    runtime: &Arc<RuntimeConfig>,
    sinks: &SinkMap,
    metadata_availability: Option<&Arc<MetadataAvailability>>,
    budget_bytes: u64,
) -> Result<Attempt> {
    let index = input.index;
    let started = std::time::Instant::now();
    // Finding the needed nodes and loading them is this run's node indexing.
    // If the scan is abandoned, pass 1 continues in the same phase.
    crate::events::phase("indexing_nodes");
    tracing::info!("Needed-nodes strategy: scanning ways for the nodes they use...");

    let no_member_ways = HashSet::new();
    let Some(needed) = scan_ways(
        index,
        config,
        input.member_ways.unwrap_or(&no_member_ways),
        metadata_availability.map(Arc::as_ref),
        budget_bytes,
    )?
    else {
        tracing::info!(
            "Needed-nodes strategy abandoned after {:.2}s: the selected ways and relations \
             need more than the {} MiB budget; building the node cache instead.",
            started.elapsed().as_secs_f64(),
            budget_bytes / (1024 * 1024)
        );
        return Ok(Attempt::Abandoned);
    };
    tracing::info!(
        "Needed-nodes strategy: {} nodes needed by ways in {} block(s) and {} relation member \
         way(s) (~{} MiB); no node cache will be built.",
        needed.node_ids.len(),
        needed.way_blocks.len(),
        needed.way_store.len(),
        needed.budgeted_bytes() / (1024 * 1024)
    );

    let has_node_tables = config.tables.values().any(|table| table.geometry.node);
    // Blocks of the node section that also hold ways or relations. Extraction
    // (C) handles them whole, so the node read (B) must not emit their nodes.
    let nodes = index.nodes();
    let shared_blocks: BTreeSet<usize> = nodes
        .clone()
        .filter(|block| index.ways().contains(block) || index.relations().contains(block))
        .collect();

    let writer = SinkWriter::spawn(sinks.clone());
    let work = (|| -> Result<()> {
        let tx = writer.sender()?;

        let Needed {
            node_ids,
            way_store,
            way_blocks,
            ..
        } = needed;
        let node_tables = has_node_tables.then_some((config.as_ref(), runtime.as_ref()));
        let coords = SubsetNodeStore::new(node_ids);
        let (stats, kept) = read_nodes(
            index,
            &coords,
            node_tables,
            &shared_blocks,
            metadata_availability.map(Arc::as_ref),
            tx,
        )?;
        cache_would_accept(input.cache, &stats).map_err(|error| {
            if input.cache_from_sample {
                error.context(super::runner::SAMPLED_CACHE_CONTEXT)
            } else {
                error
            }
        })?;
        tracing::info!(
            "Needed-nodes strategy: kept {} of {} node coordinates.",
            kept,
            stats.node_count
        );
        let node_store = Arc::new(coords.into_reader());

        crate::events::phase("extracting_features");
        let mut blocks: BTreeSet<usize> = way_blocks.into_iter().collect();
        if needs_way_store(config) {
            blocks.extend(index.relations());
        }
        if has_node_tables {
            blocks.extend(shared_blocks.iter().copied());
        }
        let processor = StandardProcessor {
            relation_failures: Mutex::default(),
            config: Arc::clone(config),
            runtime: Arc::clone(runtime),
            node_store,
            way_store: Arc::new(way_store),
            metadata_availability: metadata_availability.cloned(),
        };
        extract(index, &blocks, &processor, tx)?;
        super::passes::log_extraction_summaries(&processor)
    })();
    let counts = writer.finish(work)?;
    Ok(Attempt::Completed(counts))
}

/// Result of a completed scan (A).
struct Needed {
    /// Sorted, distinct IDs of every node extraction will look up.
    node_ids: Vec<u64>,
    /// Refs of the member ways of selected relations, as pass 1 collects them.
    way_store: WayStore,
    way_store_refs: u64,
    /// Blocks holding at least one way selected by a table.
    way_blocks: Vec<usize>,
    /// `node_ids[..distinct]` is sorted and distinct; the rest is new.
    distinct: usize,
}

impl Needed {
    fn budgeted_bytes(&self) -> u64 {
        (self.distinct as u64)
            .saturating_mul(BYTES_PER_NEEDED_NODE)
            .saturating_add(self.way_store_bytes())
    }

    fn way_store_bytes(&self) -> u64 {
        self.way_store_refs
            .saturating_mul(BYTES_PER_WAY_REF)
            .saturating_add((self.way_store.len() as u64).saturating_mul(BYTES_PER_WAY))
    }

    fn dedup(&mut self) {
        self.node_ids.par_sort_unstable();
        self.node_ids.dedup();
        self.distinct = self.node_ids.len();
    }
}

/// A: find the nodes that extraction will look up. `None` when they do not
/// fit the budget.
///
/// A way's nodes are needed when a way-processing table selects it (the
/// decision extraction makes before resolving refs) or when it is a member
/// way of a selected relation (`member_ways`, the set pass 1 would keep).
fn scan_ways(
    index: &SectionIndex,
    config: &CompiledConfig,
    member_ways: &HashSet<i64>,
    metadata_availability: Option<&MetadataAvailability>,
    budget_bytes: u64,
) -> Result<Option<Needed>> {
    let any_way_table = config
        .tables
        .values()
        .any(|table| table.geometry.processes_ways());
    let state = Mutex::new(Needed {
        node_ids: Vec::new(),
        way_store: HashMap::new(),
        way_store_refs: 0,
        way_blocks: Vec::new(),
        distinct: 0,
    });
    let exceeded = AtomicBool::new(false);
    let untagged_may_match = untagged_ways_may_match(config);

    // A block the prefilter rules out is not even parsed, provided this
    // scan would do nothing more with it: no member ways to search for by
    // ID, and no metadata observation to take (which `BlockSkipper` checks).
    let unparsed_skips = (any_way_table && member_ways.is_empty())
        .then(|| BlockSkipper::new(config, metadata_availability, PrefilterScope::WayScan));

    if any_way_table || !member_ways.is_empty() {
        par_node_blobs(index, std::slice::from_ref(&index.ways())).try_for_each(
            |entry| -> Result<()> {
                let (block_index, blob) = entry?;
                if exceeded.load(Ordering::Relaxed) {
                    return Ok(());
                }
                let decoded = match &unparsed_skips {
                    Some(skipper) => skipper.decode(blob)?,
                    None => blob.decode(None)?,
                };
                let DecodedBlob::Block(block) = decoded else {
                    return Ok(());
                };
                // The string table can show that no table selects a way of
                // this block. Member ways are wanted by ID whatever their
                // tags, so the block is still searched for those.
                let test_tags = any_way_table
                    && !config
                        .block_prefilter
                        .rules_out(&block, PrefilterScope::WayScan);
                if any_way_table && !test_tags {
                    observe_skipped_block(
                        &block,
                        config,
                        metadata_availability,
                        ObservedElements {
                            nodes: false,
                            ways: true,
                            relations: false,
                        },
                    );
                    if member_ways.is_empty() {
                        return Ok(());
                    }
                }
                let mut ids: Vec<u64> = Vec::new();
                let mut members: Vec<(i64, Vec<i64>)> = Vec::new();
                let mut selected = false;
                // Counted per block and added once, as extraction does.
                let observations = metadata_availability.map(|_| MetadataObservations::default());
                let mut tags = TagBuffer::new();
                for group in block.groups() {
                    for way in group.ways() {
                        let is_member = member_ways.contains(&way.id());
                        let matches = test_tags
                            && way_matches_any_table(
                                &way,
                                &mut tags,
                                config,
                                untagged_may_match,
                                observations.as_ref(),
                            );
                        if !is_member && !matches {
                            continue;
                        }
                        selected |= matches;
                        ids.extend(way.refs().map(|id| id as u64));
                        if is_member {
                            members.push((way.id(), way.refs().collect()));
                        }
                    }
                }
                if let (Some(totals), Some(observations)) = (metadata_availability, &observations) {
                    totals.record_all(observations);
                }
                if ids.is_empty() && members.is_empty() && !selected {
                    return Ok(());
                }
                ids.sort_unstable();
                ids.dedup();

                let mut state = state
                    .lock()
                    .map_err(|e| anyhow!("Needed-nodes scan: state lock poisoned: {e}"))?;
                state.node_ids.append(&mut ids);
                for (id, refs) in members {
                    state.way_store_refs += refs.len() as u64;
                    state.way_store.insert(id, refs);
                }
                if selected {
                    state.way_blocks.push(block_index);
                }
                let growth = state.node_ids.len() - state.distinct;
                if growth >= state.distinct.max(MIN_DEDUP_GROWTH) {
                    state.dedup();
                }
                if state.budgeted_bytes() > budget_bytes {
                    exceeded.store(true, Ordering::Relaxed);
                }
                Ok(())
            },
        )?;
    }

    if exceeded.load(Ordering::Relaxed) {
        return Ok(None);
    }
    let mut needed = state
        .into_inner()
        .map_err(|e| anyhow!("Needed-nodes scan: state lock poisoned: {e}"))?;
    needed.dedup();
    needed.node_ids.shrink_to_fit();
    if needed.budgeted_bytes() > budget_bytes {
        return Ok(None);
    }
    Ok(Some(needed))
}

/// B: one read of the node section. Stores the coordinates of the nodes
/// `coords` has a slot for and, when `node_tables` is given, sends the node
/// features of every block outside `shared_blocks` to the sinks.
///
/// Returns the node ID statistics the pre-scan would have produced, so the
/// caller can tell which node cache the normal path would have used, and the
/// number of coordinates stored.
fn read_nodes(
    index: &SectionIndex,
    coords: &SubsetNodeStore,
    node_tables: Option<(&CompiledConfig, &RuntimeConfig)>,
    shared_blocks: &BTreeSet<usize>,
    metadata_availability: Option<&MetadataAvailability>,
    tx: &Sender<Vec<(String, FeatureRow)>>,
) -> Result<(NodeCacheStats, u64)> {
    // Counts coordinates kept, so the final total is not known in advance:
    // a needed node may be missing from the input.
    let progress = ProgressCounter::new(
        "Needed nodes: indexing",
        CounterKind::INDEXED_NODES,
        None,
        100_000,
    );
    let kept_total = AtomicU64::new(0);

    let runs = par_node_blobs(index, std::slice::from_ref(&index.nodes()))
        .try_fold(Vec::new, |mut runs, entry| -> Result<_> {
            let (block_index, blob) = entry?;
            let emit_nodes = node_tables.filter(|_| !shared_blocks.contains(&block_index));
            let mut nodes = BlockNodes::new(coords.ids());

            // IDs and coordinates are all this pass needs of a block unless
            // it also emits the block's node features, which need tags.
            let decoded_raw = match (&blob, emit_nodes) {
                (NodeBlob::Raw(raw), None) if raw.is_data() => raw
                    .decode_nodes(false, |id, lat, lon| nodes.see(id as u64, lat, lon))
                    .is_some(),
                _ => false,
            };
            if !decoded_raw {
                // Whatever the raw decoder produced before giving up is void.
                nodes = BlockNodes::new(coords.ids());
                let DecodedBlob::Block(block) = blob.decode(None)? else {
                    return Ok(runs);
                };
                for group in block.groups() {
                    for node in group.nodes() {
                        nodes.see(node.id() as u64, node.lat(), node.lon());
                    }
                    for node in group.dense_nodes() {
                        nodes.see(node.id() as u64, node.lat(), node.lon());
                    }
                }
                if let Some((config, runtime)) = emit_nodes {
                    let rows = process_block_nodes_only_collect(
                        block,
                        config,
                        runtime,
                        metadata_availability,
                    )?;
                    send(tx, rows)?;
                }
            }

            let mut kept = 0u64;
            for (slot, lat, lon) in nodes.hits {
                kept += u64::from(coords.put_at(slot, lat, lon));
            }
            if kept > 0 {
                progress.inc(kept);
                kept_total.fetch_add(kept, Ordering::Relaxed);
            }
            if nodes.run.count > 0 {
                runs.push((block_index, nodes.run));
            }
            Ok(runs)
        })
        .try_reduce(Vec::new, |mut runs, mut more| {
            runs.append(&mut more);
            Ok(runs)
        })?;
    progress.finish();
    Ok((
        NodeCacheStats::from_indexed_runs(runs),
        kept_total.load(Ordering::Relaxed),
    ))
}

/// Fail where writing the node cache the normal path would have built
/// (`cache`) fails, given the node IDs actually in the input (`stats`, exact),
/// so that an input is accepted or rejected regardless of the memory budget.
fn cache_would_accept(cache: &ResolvedNodeCacheMode, stats: &NodeCacheStats) -> Result<()> {
    match cache.mode {
        NodeCacheMode::Dense
            if stats.node_count > 0 && stats.max_node_id >= cache.dense_max_nodes =>
        {
            Err(crate::failure::input(anyhow!(
                "NodeStore: Node ID {} exceeds node_cache_max_nodes ({}); increase --node-cache-max-nodes or use --node-cache-mode memory",
                stats.max_node_id,
                cache.dense_max_nodes
            )))
        }
        NodeCacheMode::Sparse if !stats.node_ids_sorted => Err(crate::failure::input(anyhow!(
            "NodeStore: Node IDs are out of order for sparse cache; run `osmium sort` to sort by type then id"
        ))),
        _ => Ok(()),
    }
}

/// C: ordinary extraction over `blocks` only.
fn extract(
    index: &SectionIndex,
    blocks: &BTreeSet<usize>,
    processor: &StandardProcessor,
    tx: &Sender<Vec<(String, FeatureRow)>>,
) -> Result<()> {
    let progress = ProgressCounter::new(
        "Needed nodes: blocks",
        CounterKind::PROCESSED_BLOCKS,
        Some(blocks.len() as u64),
        100,
    );
    let skipper = BlockSkipper::new(
        &processor.config,
        processor.metadata_availability.as_deref(),
        PrefilterScope::Extraction,
    );
    par_node_blobs(index, &contiguous_runs(blocks)).try_for_each(|entry| -> Result<()> {
        let (_, blob) = entry?;
        let block = match skipper.decode(blob)? {
            DecodedBlob::Block(block) => Some(block),
            // What the processor would have returned for it: no rows.
            DecodedBlob::Skipped => None,
            _ => return Err(anyhow!("Needed-nodes extraction: expected an OSMData blob")),
        };
        progress.inc(1);
        #[cfg(debug_assertions)]
        crate::events::debug_panic_trigger();
        match block {
            Some(block) => send(tx, processor.process_block(block)?),
            None => Ok(()),
        }
    })?;
    progress.finish();
    Ok(())
}

fn contiguous_runs(blocks: &BTreeSet<usize>) -> Vec<Range<usize>> {
    let mut runs: Vec<Range<usize>> = Vec::new();
    for &block in blocks {
        match runs.last_mut() {
            Some(run) if run.end == block => run.end += 1,
            _ => runs.push(block..block + 1),
        }
    }
    runs
}

fn send(tx: &Sender<Vec<(String, FeatureRow)>>, rows: Vec<(String, FeatureRow)>) -> Result<()> {
    if rows.is_empty() {
        return Ok(());
    }
    tx.send(rows)
        .map_err(|err| anyhow!("Pipeline: Failed to send feature batch: {err}"))
}

/// What the node read takes from one block: the ID statistics of all its
/// nodes, and the coordinates of the needed ones by slot.
struct BlockNodes<'a> {
    run: NodeIdRun,
    cursor: Cursor<'a>,
    hits: Vec<(usize, f64, f64)>,
}

impl<'a> BlockNodes<'a> {
    fn new(needed: &'a [u64]) -> Self {
        Self {
            run: NodeIdRun::new(),
            cursor: Cursor::new(needed),
            hits: Vec::new(),
        }
    }

    #[inline]
    fn see(&mut self, id: u64, lat: f64, lon: f64) {
        self.run.observe_node_id(id);
        if let Some(slot) = self.cursor.find(id) {
            self.hits.push((slot, lat, lon));
        }
    }
}

/// Position lookup in a sorted ID list for IDs that mostly arrive in
/// ascending order (a block of a sorted file): amortised O(1) per query.
struct Cursor<'a> {
    ids: &'a [u64],
    pos: usize,
    last: u64,
}

impl<'a> Cursor<'a> {
    fn new(ids: &'a [u64]) -> Self {
        Self {
            ids,
            pos: 0,
            last: 0,
        }
    }

    #[inline]
    fn find(&mut self, id: u64) -> Option<usize> {
        if id < self.last {
            self.pos = self.ids.partition_point(|&other| other < id);
        } else {
            let mut steps = 0;
            while self.pos < self.ids.len() && self.ids[self.pos] < id {
                self.pos += 1;
                steps += 1;
                if steps == 8 {
                    self.pos += self.ids[self.pos..].partition_point(|&other| other < id);
                    break;
                }
            }
        }
        self.last = id;
        (self.pos < self.ids.len() && self.ids[self.pos] == id).then_some(self.pos)
    }
}

/// The sink-writing half of an extraction pass: one thread that owns the
/// sinks while blocks are processed in parallel.
///
/// PRIVATE COPY of the writer inside `passes::run_pass`, kept here so that
/// nodes (B) and ways/relations (C) feed one writer. Replace with the shared
/// writer when extraction gets one.
struct SinkWriter {
    tx: Option<Sender<Vec<(String, FeatureRow)>>>,
    handle: JoinHandle<Result<HashMap<String, u64>>>,
}

impl SinkWriter {
    fn spawn(sinks: SinkMap) -> Self {
        let (tx, rx) = bounded::<Vec<(String, FeatureRow)>>(64);
        let handle = std::thread::spawn(move || -> Result<HashMap<String, u64>> {
            let mut match_counts: HashMap<String, u64> = HashMap::new();
            for batch in rx {
                for (table_name, row) in batch {
                    if let Some(sink_handle) = sinks.get(&table_name) {
                        let mut sink = sink_handle
                            .lock()
                            .map_err(|e| anyhow!("Sink lock poisoned: {e}"))?;
                        sink.add_feature(row)?;
                        *match_counts.entry(table_name).or_insert(0) += 1;
                    } else {
                        tracing::warn!("Unknown table name in feature batch: {}", table_name);
                    }
                }
            }
            Ok(match_counts)
        });
        Self {
            tx: Some(tx),
            handle,
        }
    }

    fn sender(&self) -> Result<&Sender<Vec<(String, FeatureRow)>>> {
        self.tx
            .as_ref()
            .ok_or_else(|| anyhow!("Pipeline: Sink writer already finished"))
    }

    /// Close the channel, wait for the writer and combine its result with the
    /// result of the work that fed it.
    fn finish(mut self, work: Result<()>) -> Result<HashMap<String, u64>> {
        self.tx = None;
        let counts = match self.handle.join() {
            Ok(Ok(counts)) => counts,
            Ok(Err(writer_err)) => {
                return if work.is_err() {
                    Err(writer_err
                        .context("Pipeline: Sink writer thread failed (caused channel disconnect)"))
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
                    "Pipeline: Sink writer thread panicked: {panic_msg}"
                ));
            }
        };
        work?;
        Ok(counts)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::cache::resolve_node_cache_mode;
    use crate::app::passes::{
        pass0_scan_relations, pass1_index_nodes, pass2_process, ExtractionInput,
    };
    use crate::app::sections::testpbf::{self, Elem};
    use crate::config::FiltersConfig;
    use crate::sinks::DataSink;
    use crate::storage::NodeStoreWriter;
    use std::path::Path;

    struct Collect(Arc<Mutex<Vec<String>>>);

    impl DataSink for Collect {
        fn add_feature(&mut self, row: FeatureRow) -> Result<()> {
            let mut columns: Vec<_> = row.columns.iter().collect();
            columns.sort_by(|a, b| a.0.cmp(b.0));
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

    type SortedRows = Vec<(String, Vec<String>)>;
    type Rows = HashMap<String, Arc<Mutex<Vec<String>>>>;

    fn sinks(config: &CompiledConfig) -> (SinkMap, Rows) {
        let mut map = SinkMap::new();
        let mut rows = Rows::new();
        for name in config.tables.keys() {
            let collected = Arc::new(Mutex::new(Vec::new()));
            let sink: Box<dyn DataSink> = Box::new(Collect(Arc::clone(&collected)));
            map.insert(name.clone(), Arc::new(Mutex::new(sink)));
            rows.insert(name.clone(), collected);
        }
        (map, rows)
    }

    fn sorted(rows: &Rows) -> SortedRows {
        let mut all: SortedRows = rows
            .iter()
            .map(|(name, rows)| {
                let mut rows = rows.lock().unwrap().clone();
                rows.sort();
                (name.clone(), rows)
            })
            .collect();
        all.sort();
        all
    }

    fn config() -> Arc<CompiledConfig> {
        config_with("meta:id<40", true)
    }

    /// `lines_filter` selects the ways of the `lines` table; without
    /// `node_features` no table emits nodes, and the node read takes the raw
    /// decoder path.
    fn config_with(lines_filter: &str, node_features: bool) -> Arc<CompiledConfig> {
        let yaml = r#"
tables:
  lines:
    filter: 'LINES_FILTER'
    geometry:
      node: false
      way: linestring
      closed_way: polygon
    columns:
      - name: id
        source: meta:id
      - name: refs
        source: refs
  areas:
    filter: 'type=multipolygon'
    geometry:
      node: false
      way: false
      closed_way: false
      relation: true
    columns:
      - name: id
        source: meta:id
  points:
    filter: 'meta:id>190'
    geometry:
      node: NODE_FEATURES
      way: centroid
      closed_way: centroid
    columns:
      - name: id
        source: meta:id
"#;
        let yaml = yaml
            .replace("LINES_FILTER", lines_filter)
            .replace("NODE_FEATURES", &node_features.to_string());
        let config: FiltersConfig = serde_yaml::from_str(&yaml).unwrap();
        Arc::new(config.compile().unwrap())
    }

    /// Scattered nodes, a mix of open ways, closed ways (rings
    /// of four nodes) and multipolygons made of one or two of those ways.
    fn blocks(per_block: usize, mixed: bool) -> Vec<Vec<Elem>> {
        // Node 150 is missing: ways through it lose a point.
        let nodes: Vec<Elem> = (1..=200)
            .filter(|id| *id != 150)
            .map(|id| Elem::NodeAt(id, (id * id % 97) * 100_000, -id * 100_000))
            .collect();
        let ways: Vec<Elem> = (1..=90)
            .map(|id| match id % 3 {
                0 => Elem::Way(id, vec![id, id + 50, id + 20, id]),
                1 => Elem::Way(id, vec![id, id + 60, id + 100]),
                _ => Elem::Way(id, vec![id + 99, id + 30, id - 1]),
            })
            .collect();
        let relations: Vec<Elem> = (1..=30)
            .map(|id| match id % 3 {
                0 => Elem::Relation(id, vec![id * 3]),
                // Way 300 does not exist.
                1 => Elem::Relation(id, vec![id * 3, 300]),
                // Two open ways sharing both end nodes close a ring.
                _ => Elem::Relation(id, vec![id * 3 - 2, id * 3 - 1]),
            })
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

    fn normal(
        path: &Path,
        index: &SectionIndex,
        config: &Arc<CompiledConfig>,
        runtime: &Arc<RuntimeConfig>,
        mode: NodeCacheMode,
    ) -> (HashMap<String, u64>, SortedRows) {
        let (sinks, rows) = sinks(config);
        let way_filter = pass0_scan_relations(path, Some(index), config, None).unwrap();
        let store = match mode {
            NodeCacheMode::Dense => {
                NodeStoreWriter::new_dense_temp_in(std::env::temp_dir(), 1000).unwrap()
            }
            _ => NodeStoreWriter::new_memory(),
        };
        let indexed = pass1_index_nodes(
            path,
            Some(index),
            store,
            true,
            Some(Arc::new(way_filter)),
            None,
        )
        .unwrap();
        let counts = pass2_process(
            ExtractionInput {
                path,
                sections: Some(index),
                data_blocks: Some(indexed.data_blocks),
            },
            Arc::clone(config),
            Arc::clone(runtime),
            Arc::new(indexed.node_store.finalize().unwrap()),
            Arc::new(indexed.way_store),
            sinks,
            None,
        )
        .unwrap();
        (counts, sorted(&rows))
    }

    /// What the runner does around the strategy: pass 0, cache mode, attempt.
    fn try_run(
        path: &Path,
        index: &SectionIndex,
        config: &Arc<CompiledConfig>,
        runtime: &Arc<RuntimeConfig>,
        sinks: &SinkMap,
        budget_bytes: u64,
    ) -> Attempt {
        let member_ways = pass0_scan_relations(path, Some(index), config, None).unwrap();
        let cache =
            resolve_node_cache_mode(runtime.node_cache_mode, None, runtime.node_cache_max_nodes)
                .unwrap();
        let input = Input {
            index,
            member_ways: Some(&member_ways),
            cache: &cache,
            cache_from_sample: false,
        };
        run(input, config, runtime, sinks, None, budget_bytes).unwrap()
    }

    /// The selection invariant: the strategy must look up a superset of the
    /// nodes ordinary extraction resolves. Keep this test when filter
    /// evaluation in the pipeline changes.
    #[test]
    fn matches_the_normal_path() {
        let config = config();
        for mode in [NodeCacheMode::Memory, NodeCacheMode::Dense] {
            for bbox in [None, Some([-0.02, 0.0, 0.0, 0.004])] {
                let runtime = Arc::new(RuntimeConfig {
                    node_cache_mode: mode,
                    node_cache_max_nodes: 1000,
                    all_tags: true,
                    bbox,
                    ..RuntimeConfig::default()
                });
                for (per_block, mixed) in [(16, false), (16, true), (7, true), (1000, true)] {
                    let label = format!("{mode:?} bbox={bbox:?} {per_block} mixed={mixed}");
                    let file = testpbf::file(true, &blocks(per_block, mixed));
                    let index = SectionIndex::build(file.path())
                        .unwrap()
                        .expect("sorted file should be indexed");
                    let (expected_counts, expected) =
                        normal(file.path(), &index, &config, &runtime, mode);
                    if bbox.is_none() {
                        for table in ["lines", "areas", "points"] {
                            assert!(
                                expected_counts.get(table).copied().unwrap_or(0) > 0,
                                "{label}: no {table} in {expected_counts:?}"
                            );
                        }
                    }

                    let (sinks, rows) = sinks(&config);
                    let Attempt::Completed(counts) =
                        try_run(file.path(), &index, &config, &runtime, &sinks, u64::MAX)
                    else {
                        panic!("{label}: not completed");
                    };
                    assert_eq!(counts, expected_counts, "{label}");
                    assert_eq!(sorted(&rows), expected, "{label}");
                }
            }
        }
    }

    /// With no table emitting node features, the node read uses the raw node
    /// decoder; the features must not change.
    #[test]
    fn matches_the_normal_path_without_node_features() {
        let config = config_with("meta:id<40", false);
        let runtime = Arc::new(RuntimeConfig {
            node_cache_mode: NodeCacheMode::Memory,
            ..RuntimeConfig::default()
        });
        for (per_block, mixed) in [(16, false), (16, true), (1000, true)] {
            let label = format!("{per_block} mixed={mixed}");
            let file = testpbf::file(true, &blocks(per_block, mixed));
            let index = SectionIndex::build(file.path()).unwrap().unwrap();
            let (expected_counts, expected) = normal(
                file.path(),
                &index,
                &config,
                &runtime,
                NodeCacheMode::Memory,
            );
            assert!(expected_counts["lines"] > 0 && expected_counts["areas"] > 0);

            let (sinks, rows) = sinks(&config);
            let Attempt::Completed(counts) =
                try_run(file.path(), &index, &config, &runtime, &sinks, u64::MAX)
            else {
                panic!("{label}: not completed");
            };
            assert_eq!(counts, expected_counts, "{label}");
            assert_eq!(sorted(&rows), expected, "{label}");
        }
    }

    /// No way carries a tag, so the string-table prefilter rules every way
    /// block out for the `lines` table. Member ways of the selected relations
    /// are in those same blocks and must still be found.
    #[test]
    fn member_ways_survive_the_block_prefilter() {
        let config = config_with("highway=primary", true);
        let runtime = Arc::new(RuntimeConfig {
            node_cache_mode: NodeCacheMode::Memory,
            ..RuntimeConfig::default()
        });
        for mixed in [false, true] {
            let file = testpbf::file(true, &blocks(16, mixed));
            let index = SectionIndex::build(file.path()).unwrap().unwrap();
            let (expected_counts, expected) = normal(
                file.path(),
                &index,
                &config,
                &runtime,
                NodeCacheMode::Memory,
            );
            assert!(expected_counts["areas"] > 0);
            assert!(!expected_counts.contains_key("lines"));

            let (sinks, rows) = sinks(&config);
            let Attempt::Completed(counts) =
                try_run(file.path(), &index, &config, &runtime, &sinks, u64::MAX)
            else {
                panic!("mixed={mixed}: not completed");
            };
            assert_eq!(counts, expected_counts, "mixed={mixed}");
            assert_eq!(sorted(&rows), expected, "mixed={mixed}");
        }
    }

    #[test]
    fn abandons_before_writing_when_over_budget() {
        let config = config();
        let runtime = Arc::new(RuntimeConfig {
            node_cache_mode: NodeCacheMode::Memory,
            ..RuntimeConfig::default()
        });
        let file = testpbf::file(true, &blocks(16, false));
        let index = SectionIndex::build(file.path()).unwrap().unwrap();

        let needed = scan_ways(
            &index,
            &config,
            &pass0_scan_relations(file.path(), Some(&index), &config, None).unwrap(),
            None,
            u64::MAX,
        )
        .unwrap()
        .unwrap();
        let exact = needed.budgeted_bytes();
        assert!(needed.node_ids.windows(2).all(|pair| pair[0] < pair[1]));
        assert!(!needed.way_store.is_empty());

        for (budget, completes) in [(0, false), (exact - 1, false), (exact, true)] {
            let (sinks, rows) = sinks(&config);
            let outcome = try_run(file.path(), &index, &config, &runtime, &sinks, budget);
            assert_eq!(
                matches!(outcome, Attempt::Completed(_)),
                completes,
                "budget {budget}"
            );
            if !completes {
                assert!(matches!(outcome, Attempt::Abandoned));
                assert!(rows.values().all(|rows| rows.lock().unwrap().is_empty()));
            }
        }
    }

    #[test]
    fn reproduces_node_cache_failures() {
        let mut stats_runs = NodeIdRun::new();
        for id in [5u64, 3, 2000] {
            stats_runs.observe_node_id(id);
        }
        let stats = NodeCacheStats::from_indexed_runs(vec![(0, stats_runs)]);
        let cache = |mode, max| resolve_node_cache_mode(mode, None, max).unwrap();
        assert!(cache_would_accept(&cache(NodeCacheMode::Sparse, 10_000), &stats).is_err());
        assert!(cache_would_accept(&cache(NodeCacheMode::Dense, 2000), &stats).is_err());
        assert!(cache_would_accept(&cache(NodeCacheMode::Dense, 2001), &stats).is_ok());
        assert!(cache_would_accept(&cache(NodeCacheMode::Memory, 10), &stats).is_ok());
    }

    #[test]
    fn cursor_finds_members_in_any_query_order() {
        let ids: Vec<u64> = (0..500).map(|i| i * 3).collect();
        let mut cursor = Cursor::new(&ids);
        for id in (0..1600)
            .chain([7, 9, 0, 1497, 3, 2])
            .chain((0..1600).rev())
        {
            let expected = (id % 3 == 0 && id < 1500).then_some((id / 3) as usize);
            assert_eq!(cursor.find(id), expected, "id {id}");
        }
        assert!(Cursor::new(&[]).find(1).is_none());
    }

    #[test]
    fn contiguous_runs_group_adjacent_blocks() {
        let blocks: BTreeSet<usize> = [1, 2, 3, 7, 9, 10].into_iter().collect();
        assert_eq!(contiguous_runs(&blocks), vec![1..4, 7..8, 9..11]);
        assert!(contiguous_runs(&BTreeSet::new()).is_empty());
    }
}
