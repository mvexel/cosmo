//! "Needed nodes only" execution strategy for sorted inputs.
//!
//! The normal path caches the coordinates of every node before it extracts
//! anything. When the filters select few ways and relations, nearly all of
//! that work is wasted. A sorted file stores nodes, ways and relations in
//! contiguous sections ([`SectionIndex`]), so the order can be turned around:
//!
//! A. Scan the ways and record the node IDs the selected ways and the member
//!    ways of selected relations (found by pass 0, which the caller has
//!    already run) refer to. Where the filters allow it the blocks are walked
//!    rather than parsed, for a superset of the selected ways ([`WayWalk`]).
//!    This stops as soon as the memory budget is exceeded.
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
//! Seam other work is expected to touch:
//! - [`cache_would_accept`] reproduces the input failures of the node cache
//!   the normal path would have written.

use anyhow::{anyhow, Result};
use rayon::prelude::*;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crate::app::cache::{NodeCacheStats, NodeIdRun, ResolvedNodeCacheMode};
use crate::config::{CompiledConfig, NodeCacheMode, RuntimeConfig};
use crate::metadata::{MetadataAvailability, MetadataObservations};
use crate::pipeline::{
    observe_skipped_block, process_block_nodes_only_collect, untagged_ways_may_match,
    way_matches_any_table, ObservedElements, PrefilterScope, StandardProcessor, TagBuffer,
    WayStore,
};
use crate::storage::SubsetNodeStore;
use crate::utils::{CounterKind, ProgressCounter};

use super::cli::{ConvertArgs, SelectiveMode};
use super::nodeblock::{
    par_node_blobs, DecodedBlob, NodeBlob, NodeBlobs, StringTable, WayScan, WayScanRequest,
};
use super::passes::{block_work, for_each_blob_in_order, needs_way_store, BlockSkipper};
use super::sections::{par_chunks, SectionIndex};
use super::sink_setup::SinkMap;
use super::sink_writer::{BlockWork, SinkSender, SinkWriter};

/// Budgeted bytes per needed node: 8 for its ID, 8 for its coordinates and
/// one presence bit, rounded up. The scan's ID list, duplicates included,
/// stays below 16 bytes per distinct node plus `MIN_DEDUP_GROWTH` IDs.
const BYTES_PER_NEEDED_NODE: u64 = 17;
/// The needed list is deduplicated whenever it has at least doubled, and at
/// least every this many new IDs.
#[cfg(not(test))]
const MIN_DEDUP_GROWTH: usize = 1 << 18;
/// Low in tests, so that small inputs deduplicate many times during a scan.
#[cfg(test)]
const MIN_DEDUP_GROWTH: usize = 1 << 12;

#[cfg(debug_assertions)]
thread_local! {
    /// Whether this thread holds the lock on the state of the way scan.
    static HOLDS_SCAN_STATE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Marks, in debug builds, the time a thread holds the scan state lock.
///
/// Nothing may hand the thread to rayon during that time (a parallel sort,
/// a join, a nested parallel iterator): rayon could give it another task of
/// the scan, which would wait for the lock the thread already holds, forever.
/// `not_holding_scan_state` turns that into a panic where it can be checked.
struct HoldsScanState;

impl HoldsScanState {
    fn new() -> Self {
        #[cfg(debug_assertions)]
        HOLDS_SCAN_STATE.with(|held| held.set(true));
        Self
    }
}

impl Drop for HoldsScanState {
    fn drop(&mut self) {
        #[cfg(debug_assertions)]
        HOLDS_SCAN_STATE.with(|held| held.set(false));
    }
}

/// Debug builds: panic if this thread holds the scan state lock.
fn not_holding_scan_state(doing: &str) {
    #[cfg(debug_assertions)]
    HOLDS_SCAN_STATE.with(|held| {
        assert!(
            !held.get(),
            "Needed-nodes scan: {doing} while holding the scan state lock"
        );
    });
    #[cfg(not(debug_assertions))]
    let _ = doing;
}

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
            let budget_bytes = args.selective_memory_mb.saturating_mul(1024 * 1024);
            let availability = metadata_availability.map(Arc::as_ref);
            if !auto_rule_attempts(input, config, availability, budget_bytes)? {
                return Ok(Attempt::NotTried);
            }
            budget_bytes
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

/// Way blocks the automatic rule looks at, evenly spaced over the section.
const AUTO_SAMPLE_WAY_BLOCKS: usize = 32;
/// The strategy is attempted automatically when at most this share of the
/// sampled way blocks can hold a way some table selects.
const AUTO_MAX_SELECTED_WAY_BLOCKS: (usize, usize) = (1, 4);
/// When no table emits node features (so node blocks can be skipped), the
/// strategy is also attempted while the bytes of way blocks that can hold a
/// selected way (sampled share times the way section) are at most the node
/// section divided by this.
const AUTO_NODE_BYTES_PER_PARSED_WAY_BYTE: u128 = 8;
/// Node blocks whose first node ID the automatic rule reads, evenly spaced
/// over the section, to tell which node blocks a node ID falls in.
const AUTO_SAMPLE_NODE_BLOCKS: usize = 256;
/// The strategy is attempted when the node blocks it is estimated to leave
/// unread hold at least this many times the bytes of the way section
/// (numerator, denominator).
///
/// What the strategy adds to a run is the scan of the way section; what it
/// saves is the decoding of the node blocks it skips and the node cache.
/// Per compressed byte the scan costs about what decoding nodes costs
/// (Utah and Alberta extracts: the strategy breaks even where the skipped
/// node bytes are 0.8 to 1 times the way section), and the estimate of the
/// skipped blocks errs low, so 5/4 keeps a margin.
const AUTO_SKIPPED_NODE_BYTES_PER_WAY_BYTE: (u128, u128) = (5, 4);

/// What the sampled way blocks say about the nodes the strategy would need.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct SkipEstimate {
    /// Candidate ways and all ways of the sampled blocks.
    candidate_ways: u64,
    ways: u64,
    /// Estimated budgeted bytes of the completed scan.
    needed_bytes: u64,
    /// Estimated distinct needed nodes.
    needed_nodes: u64,
    /// Estimated node blocks holding a needed node, of `node_blocks`. Not
    /// estimated when the needed nodes do not fit the budget anyway, or
    /// when the node section cannot be sampled.
    touched_node_blocks: Option<u64>,
    node_blocks: u64,
}

impl SkipEstimate {
    /// Whether the needed nodes fit the budget and skipping the node blocks
    /// without one outweighs scanning the way section.
    fn pays(&self, way_bytes: u64, node_bytes: u64, budget_bytes: u64) -> bool {
        let (times, per) = AUTO_SKIPPED_NODE_BYTES_PER_WAY_BYTE;
        let Some(touched) = self.touched_node_blocks else {
            return false;
        };
        let skipped = self.node_blocks.saturating_sub(touched);
        // skipped / node_blocks * node_bytes >= way_bytes * times / per.
        self.needed_bytes <= budget_bytes
            && self.node_blocks > 0
            && u128::from(skipped) * u128::from(node_bytes) * per
                >= u128::from(way_bytes) * times * u128::from(self.node_blocks)
    }
}

/// Which node block a node ID falls in, from the first node ID of
/// `AUTO_SAMPLE_NODE_BLOCKS` evenly spaced node blocks: between two sampled
/// blocks IDs are taken to be evenly spread over the blocks.
struct NodeBlockMap {
    /// (first node ID, block index), ascending in both.
    points: Vec<(u64, usize)>,
}

impl NodeBlockMap {
    /// `None` when the first IDs cannot be read cheaply or are not in
    /// ascending order.
    fn sample(index: &SectionIndex) -> Result<Option<Self>> {
        let nodes = index.nodes();
        let sampled = AUTO_SAMPLE_NODE_BLOCKS.min(nodes.len());
        let points = (0..sampled)
            .into_par_iter()
            .map(|i| -> Result<Option<(u64, usize)>> {
                let block = nodes.start + i * nodes.len() / sampled;
                let blob = NodeBlobs::from_section(index, block..block + 1)?
                    .next()
                    .ok_or_else(|| {
                        anyhow!("Needed-nodes strategy: node block {block} is missing")
                    })??;
                Ok(match blob {
                    NodeBlob::Raw(raw) => raw.first_node_id().map(|id| (id as u64, block)),
                    NodeBlob::Osmpbf(_) => None,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let Some(points) = points.into_iter().collect::<Option<Vec<_>>>() else {
            return Ok(None);
        };
        let ascending = points.windows(2).all(|pair| pair[0].0 < pair[1].0);
        Ok((points.len() >= 2 && ascending).then_some(Self { points }))
    }

    fn block_of(&self, id: u64) -> usize {
        let after = self.points.partition_point(|point| point.0 <= id);
        let Some(&(first, block)) = self.points.get(after.saturating_sub(1)) else {
            return 0;
        };
        match self.points.get(after) {
            Some(&(next_first, next_block)) if after > 0 => {
                let blocks = (next_block - block) as u128;
                block + (u128::from(id - first) * blocks / u128::from(next_first - first)) as usize
            }
            // Before the first sampled block, or after the last one.
            _ => block,
        }
    }

    /// The distinct blocks holding one of `ids`, which are ascending.
    fn blocks_touched(&self, ids: &[u64]) -> Vec<usize> {
        let mut touched = Vec::new();
        for &id in ids {
            let block = self.block_of(id);
            if touched.last() != Some(&block) {
                touched.push(block);
            }
        }
        touched
    }
}

/// Estimate how many node blocks all `way_blocks` way blocks need, from the
/// node blocks each of `sampled` evenly spaced way blocks needs.
///
/// Way blocks share node blocks (the ways of a motorway were split long
/// after its nodes were made), so the count is not proportional to the
/// number of way blocks. How fast it grows is read off the sample itself:
/// if every second sampled block needs `half` node blocks between them and
/// all of them need `all`, doubling the sample multiplied the count by
/// `all / half`, and each further doubling is taken to do the same. Such
/// counts level off, so this errs towards more blocks.
fn extrapolate_touched(per_way_block: &[Vec<usize>], way_blocks: usize) -> u64 {
    let distinct = |step: usize| -> usize {
        let mut blocks: Vec<usize> = per_way_block
            .iter()
            .step_by(step)
            .flatten()
            .copied()
            .collect();
        blocks.sort_unstable();
        blocks.dedup();
        blocks.len()
    };
    let sampled = per_way_block.len();
    let all = distinct(1);
    if all == 0 || sampled == 0 || way_blocks <= sampled {
        return all as u64;
    }
    // One sampled block shows nothing of how blocks overlap.
    let growth = if sampled < 2 {
        1.0
    } else {
        let half = distinct(2).max(1);
        (all as f64 / half as f64).log2().clamp(0.0, 1.0)
    };
    let estimate = all as f64 * (way_blocks as f64 / sampled as f64).powf(growth);
    estimate.ceil() as u64
}

/// The way block the automatic rule samples as number `i` of `sampled`.
fn sampled_way_block(index: &SectionIndex, i: usize, sampled: usize) -> Result<NodeBlob> {
    let ways = index.ways();
    let block = ways.start + i * ways.len() / sampled;
    Ok(NodeBlobs::from_section(index, block..block + 1)?
        .next()
        .ok_or_else(|| anyhow!("Needed-nodes strategy: way block {block} is missing"))??)
}

/// Walk the sampled way blocks as the scan would and estimate from them
/// what the whole scan would find. `None` when a sampled block cannot be
/// walked (see [`WayWalk`]).
fn estimate_skipping(
    input: Input<'_>,
    config: &CompiledConfig,
    metadata_availability: Option<&MetadataAvailability>,
    budget_bytes: u64,
) -> Result<Option<SkipEstimate>> {
    let index = input.index;
    let ways = index.ways();
    let sampled = AUTO_SAMPLE_WAY_BLOCKS.min(ways.len());
    let no_member_ways = HashSet::new();
    let member_ways = input.member_ways.unwrap_or(&no_member_ways);
    let walk = WayWalk::new(config, member_ways, metadata_availability);
    // In sample order, so that the estimate does not depend on scheduling.
    let scans = (0..sampled)
        .into_par_iter()
        .map(|i| -> Result<Option<WayScan>> {
            let blob = sampled_way_block(index, i, sampled)?;
            Ok(walk.scan(&blob, true).map(|mut scan| {
                scan.node_ids.sort_unstable();
                scan.node_ids.dedup();
                scan
            }))
        })
        .collect::<Result<Vec<_>>>()?;
    let Some(scans) = scans.into_iter().collect::<Option<Vec<WayScan>>>() else {
        return Ok(None);
    };

    // Needed nodes are scaled up as if no two way blocks shared a node,
    // which errs towards more.
    let scale = |count: u64| -> u64 {
        u64::try_from(u128::from(count) * ways.len() as u128 / sampled as u128).unwrap_or(u64::MAX)
    };
    let sum = |of: &dyn Fn(&WayScan) -> u64| scans.iter().map(of).sum::<u64>();
    let needed_nodes = scale(sum(&|scan| scan.node_ids.len() as u64));
    // The member-way store, as large as it can be for ways like the sampled
    // ones.
    let member_refs_bytes = sum(&|scan| {
        let encoded = scan
            .members
            .iter()
            .map(|(_, refs)| WayStore::encoded_len(refs));
        encoded.sum()
    });
    let member_ways = sum(&|scan| scan.members.len() as u64);
    let way_store_bytes = if member_ways == 0 {
        0
    } else {
        WayStore::bytes_bound(scale(member_ways), scale(member_refs_bytes))
    };
    let needed_bytes = needed_nodes
        .saturating_mul(BYTES_PER_NEEDED_NODE)
        .saturating_add(way_store_bytes);
    let node_blocks = index.nodes().len() as u64;
    // The node section is only looked at when the budget does not already
    // decide.
    let touched_node_blocks = if needed_bytes > budget_bytes {
        None
    } else {
        NodeBlockMap::sample(index)?.map(|map| {
            let per_way_block: Vec<Vec<usize>> = scans
                .iter()
                .map(|scan| map.blocks_touched(&scan.node_ids))
                .collect();
            extrapolate_touched(&per_way_block, ways.len()).min(node_blocks)
        })
    };
    Ok(Some(SkipEstimate {
        candidate_ways: sum(&|scan| scan.candidates),
        ways: sum(&|scan| scan.ways),
        needed_nodes,
        needed_bytes,
        touched_node_blocks,
        node_blocks,
    }))
}

/// Whether `auto` attempts the strategy: only where it is expected to be
/// faster than building a node cache.
///
/// The strategy reads the way section twice: a scan that walks every way
/// block for the nodes of the ways the filters can select, then extraction
/// of the blocks holding such ways, where the normal path reads it once. It
/// gains what it does not read of the node section. Two rules, either of
/// which attempts it:
///
/// - Few way blocks can hold a selected way ([`few_way_blocks`]): judged
///   from the string tables of the sampled blocks alone.
/// - The node blocks it would skip outweigh the scan
///   ([`SkipEstimate::pays`]), looked into only when the first rule
///   declines and no table emits node features: the sampled blocks are
///   walked like the scan walks them, and their candidate ways' node IDs are
///   placed in the node section by the first node IDs of sampled node
///   blocks. That covers filters that select few ways from most way blocks.
///
/// Decided from the input, the filters and the budget alone:
/// `AUTO_SAMPLE_WAY_BLOCKS` evenly spaced way blocks, the first node ID of
/// `AUTO_SAMPLE_NODE_BLOCKS` evenly spaced node blocks, and the sizes of the
/// two sections. Nothing is scanned before the decision.
fn auto_rule_attempts(
    input: Input<'_>,
    config: &CompiledConfig,
    metadata_availability: Option<&MetadataAvailability>,
    budget_bytes: u64,
) -> Result<bool> {
    let index = input.index;
    let emits_nodes = config.tables.values().any(|table| table.geometry.node);
    let any_way_table = config
        .tables
        .values()
        .any(|table| table.geometry.processes_ways());
    let ways = index.ways();
    if !any_way_table || ways.is_empty() {
        tracing::info!(
            "Needed-nodes strategy: attempted (no table selects ways by their tags; only relation member ways need nodes)."
        );
        return Ok(true);
    }
    let prefilter = &config.block_prefilter;
    if !prefilter.can_rule_out(PrefilterScope::WayScan) {
        tracing::info!(
            "Needed-nodes strategy: not attempted (the way filters do not name a tag key or value a block could lack, so every way block has to be read in full)."
        );
        return Ok(false);
    }
    let sampled = AUTO_SAMPLE_WAY_BLOCKS.min(ways.len());
    let rules_out =
        |strings: StringTable<'_>| prefilter.rules_out_entries(strings, PrefilterScope::WayScan);
    let selected = (0..sampled)
        .into_par_iter()
        .map(|i| -> Result<usize> {
            let blob = sampled_way_block(index, i, sampled)?;
            // A block whose string table cannot be judged counts as selected.
            Ok(usize::from(
                blob.string_table_decision(&rules_out) != Some(true),
            ))
        })
        .try_reduce(|| 0, |a, b| Ok(a + b))?;
    let (max_selected, of) = AUTO_MAX_SELECTED_WAY_BLOCKS;
    let way_bytes = section_bytes(index, &ways)?;
    let node_bytes = section_bytes(index, &index.nodes())?;
    let few_blocks = few_way_blocks(selected, sampled, way_bytes, node_bytes, emits_nodes);
    // Node blocks can only be skipped when no table emits node features.
    let estimate = if few_blocks || emits_nodes {
        None
    } else {
        estimate_skipping(input, config, metadata_availability, budget_bytes)?
    };
    let attempt = few_blocks
        || estimate.is_some_and(|estimate| estimate.pays(way_bytes, node_bytes, budget_bytes));
    const MIB: u64 = 1024 * 1024;
    let (times, per) = AUTO_SKIPPED_NODE_BYTES_PER_WAY_BYTE;
    tracing::info!(
        "Needed-nodes strategy: {} ({} of {} sampled way blocks can hold a selected way; way section {} MiB, node section {} MiB; attempted at up to {} in {} blocks{}{}).",
        if attempt { "attempted" } else { "not attempted" },
        selected,
        sampled,
        way_bytes / MIB,
        node_bytes / MIB,
        max_selected,
        of,
        if emits_nodes {
            String::from("; node features are emitted, so no node block can be skipped")
        } else {
            format!(
                ", or when that share of the way section is at most 1/{AUTO_NODE_BYTES_PER_PARSED_WAY_BYTE} of the node section"
            )
        },
        match estimate {
            Some(estimate) => format!(
                ", or when the needed nodes fit the {} MiB budget and the node blocks without one hold at least {times}/{per} of the way section's bytes: {} of {} sampled ways are candidates, for about {} needed nodes (~{} MiB){}",
                budget_bytes / MIB,
                estimate.candidate_ways,
                estimate.ways,
                estimate.needed_nodes,
                estimate.needed_bytes / MIB,
                match estimate.touched_node_blocks {
                    Some(touched) => format!(
                        " in about {touched} of {} node blocks",
                        estimate.node_blocks
                    ),
                    None if estimate.needed_bytes > budget_bytes => String::new(),
                    None => String::from(", in node blocks that could not be estimated"),
                }
            ),
            None if few_blocks || emits_nodes => String::new(),
            None => String::from("; the needed nodes could not be estimated from the sample"),
        }
    );
    Ok(attempt)
}

/// The first automatic rule, given `selected` of `sampled` way blocks that
/// can hold a selected way and the compressed sizes of the two sections.
fn few_way_blocks(
    selected: usize,
    sampled: usize,
    way_bytes: u64,
    node_bytes: u64,
    emits_nodes: bool,
) -> bool {
    let (max_selected, of) = AUTO_MAX_SELECTED_WAY_BLOCKS;
    let few_blocks = selected * of <= sampled * max_selected;
    // selected / sampled * way_bytes <= node_bytes / ratio, in integers.
    let small_next_to_nodes = !emits_nodes
        && selected as u128 * u128::from(way_bytes) * AUTO_NODE_BYTES_PER_PARSED_WAY_BYTE
            <= sampled as u128 * u128::from(node_bytes);
    few_blocks || small_next_to_nodes
}

fn section_bytes(index: &SectionIndex, blocks: &Range<usize>) -> Result<u64> {
    let bytes = index.byte_range(blocks)?;
    Ok(bytes.end - bytes.start)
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

    // One writer for the node features (B) and for ways and relations (C);
    // rows are serialized by the workers that produce them.
    let writer = SinkWriter::spawn(sinks.clone(), "Needed nodes")?;
    let work = (|| -> Result<()> {
        let output = writer.sender();

        let Needed {
            node_ids,
            way_store,
            way_blocks,
            ..
        } = needed;
        let node_tables = has_node_tables.then_some((config.as_ref(), runtime.as_ref()));
        let coords = SubsetNodeStore::new(node_ids);
        let would_accept = |stats: &NodeCacheStats| {
            cache_would_accept(input.cache, stats).map_err(|error| {
                if input.cache_from_sample {
                    error.context(super::runner::SAMPLED_CACHE_CONTEXT)
                } else {
                    error
                }
            })
        };
        // Counts coordinates kept, so the final total is not known in
        // advance: a needed node may be missing from the input.
        let progress = ProgressCounter::new(
            "Needed nodes: indexing",
            CounterKind::INDEXED_NODES,
            None,
            100_000,
        );
        let read = NodeRead {
            index,
            coords: &coords,
            node_tables,
            shared_blocks: &shared_blocks,
            metadata_availability: metadata_availability.map(Arc::as_ref),
            output,
            progress: &progress,
            kept: AtomicU64::new(0),
            skipped_blocks: AtomicU64::new(0),
        };
        // Node blocks are skipped by ID range unless their features are
        // wanted, which takes every block's string table anyway.
        let mut stats = read.run(node_tables.is_none())?;
        would_accept(&stats)?;
        if !stats.node_ids_sorted && node_tables.is_none() {
            // The ID ranges the skipping relied on are not ranges. The node
            // cache of the normal path accepts this input, so read every
            // block instead.
            tracing::info!(
            "Needed-nodes strategy: node IDs are not in ascending order; reading every node block."
            );
            read.skipped_blocks.store(0, Ordering::Relaxed);
            stats = read.run(false)?;
            would_accept(&stats)?;
        }
        progress.finish();
        tracing::info!(
            "Needed-nodes strategy: kept {} node coordinates; skipped {} of {} node blocks holding none of them.",
            read.kept.load(Ordering::Relaxed),
            read.skipped_blocks.load(Ordering::Relaxed),
            nodes.len()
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
        let processor = Arc::new(StandardProcessor {
            relation_failures: Mutex::default(),
            config: Arc::clone(config),
            runtime: Arc::clone(runtime),
            node_store,
            way_store: Arc::new(way_store),
            metadata_availability: metadata_availability.cloned(),
        });
        // The node read numbered its blocks when it emitted their features;
        // extraction continues from there.
        let first_seq = if has_node_tables {
            nodes.len() as u64
        } else {
            0
        };
        extract(index, &blocks, &processor, output, first_seq)?;
        super::passes::log_extraction_summaries(&processor)
    })();
    let counts = writer.finish(work.is_err())?;
    work?;
    Ok(Attempt::Completed(counts))
}

/// Result of a completed scan (A).
struct Needed {
    /// Sorted, distinct IDs of every node extraction will look up.
    node_ids: Vec<u64>,
    /// Refs of the member ways of selected relations, as pass 1 collects them.
    way_store: WayStore,
    /// Blocks holding at least one way selected by a table, or, where the
    /// scan walked, one that can be.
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

    /// What the member-way store holds, as allocated.
    fn way_store_bytes(&self) -> u64 {
        self.way_store.heap_bytes()
    }

    /// Make room for `more` IDs without the doubling `Vec` does on its own:
    /// the list grows by a quarter at a time (at least `MIN_DEDUP_GROWTH`
    /// IDs), so that the memory it holds stays close to what the budget
    /// counts, and a reallocation holds little more than twice that.
    fn reserve_ids(&mut self, more: usize) {
        let len = self.node_ids.len();
        if self.node_ids.capacity() - len < more {
            self.node_ids
                .reserve_exact(more.max(len / 4).max(MIN_DEDUP_GROWTH));
        }
    }

    /// Sort and deduplicate the ID list.
    ///
    /// `parallel` must be false on a rayon worker that holds a lock other
    /// workers wait for: a parallel sort lets this thread pick up another
    /// task of the same scan while it waits for its sub-sorts, and that task
    /// would block on the lock this thread already holds, forever.
    fn dedup(&mut self, parallel: bool) {
        if parallel {
            not_holding_scan_state("parallel sort");
            self.node_ids.par_sort_unstable();
        } else {
            self.node_ids.sort_unstable();
        }
        self.node_ids.dedup();
        self.distinct = self.node_ids.len();
    }
}

/// When the scan (A) may take a way block through the minimal walk
/// ([`RawBlob::scan_ways`]) instead of parsing it.
///
/// The walk picks the ways whose own strings satisfy what the way filters
/// require ([`crate::pipeline::BlockStrings`]): every way a table selects,
/// and possibly some it does not. Extraction (C) applies the filters
/// themselves, so the features are the same; the extra ways cost the
/// coordinates kept for their nodes (which the budget counts like any
/// other) and, when a block holds no way a table selects after all, the
/// extraction of a block that yields nothing.
///
/// It is not used where the parsed scan does something it cannot:
/// - the way filters require no string (`meta:version>=2`, `!name`): every
///   way would be a candidate, so the filters are evaluated instead;
/// - a way filter tests metadata and the availability of metadata is still
///   being established: the parsed scan observes every way for that.
struct WayWalk<'a> {
    request: Option<WayScanRequest<'a>>,
    /// Set when the parsed scan would observe the metadata of ways.
    observes: Option<&'a MetadataAvailability>,
}

impl<'a> WayWalk<'a> {
    fn new(
        config: &'a CompiledConfig,
        member_ways: &'a HashSet<i64>,
        metadata_availability: Option<&'a MetadataAvailability>,
    ) -> Self {
        let mut way_tables = config
            .tables
            .values()
            .filter(|table| table.geometry.processes_ways())
            .peekable();
        let any_way_table = way_tables.peek().is_some();
        let user_names = way_tables.any(|table| table.filter_uses_metadata);
        let decidable = config.block_prefilter.can_rule_out(PrefilterScope::WayScan);
        Self {
            request: (!any_way_table || decidable).then_some(WayScanRequest {
                tags: any_way_table.then_some(&config.block_prefilter),
                user_names,
                members: member_ways,
                count_ways: false,
            }),
            observes: metadata_availability.filter(|_| user_names),
        }
    }

    /// The walk's result for `blob`, or `None` when the block has to be
    /// parsed: not a case for the walk (see the type), or a block the walk
    /// declines.
    ///
    /// With `count_ways` every block is walked, so that the result counts
    /// its ways also when none of them can be wanted.
    fn scan(&self, blob: &NodeBlob, count_ways: bool) -> Option<WayScan> {
        let request = WayScanRequest {
            count_ways,
            ..self.request?
        };
        if self
            .observes
            .is_some_and(|availability| !availability.is_saturated())
        {
            return None;
        }
        match blob {
            NodeBlob::Raw(raw) if raw.is_data() => raw.scan_ways(request),
            _ => None,
        }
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
        way_store: WayStore::new(),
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

    // What one block adds to the result. `ids` is sorted and distinct.
    let merge = |block_index: usize,
                 mut ids: Vec<u64>,
                 members: Vec<(i64, Vec<i64>)>,
                 selected: bool|
     -> Result<()> {
        let mut state = state
            .lock()
            .map_err(|e| anyhow!("Needed-nodes scan: state lock poisoned: {e}"))?;
        let _held = HoldsScanState::new();
        state.reserve_ids(ids.len());
        state.node_ids.append(&mut ids);
        for (id, refs) in members {
            state.way_store.insert(id, &refs);
        }
        if selected {
            state.way_blocks.push(block_index);
        }
        let growth = state.node_ids.len() - state.distinct;
        if growth >= state.distinct.max(MIN_DEDUP_GROWTH) {
            state.dedup(false);
        }
        if state.budgeted_bytes() > budget_bytes {
            exceeded.store(true, Ordering::Relaxed);
        }
        Ok(())
    };

    let walk = WayWalk::new(config, member_ways, metadata_availability);

    if any_way_table || !member_ways.is_empty() {
        par_node_blobs(index, std::slice::from_ref(&index.ways())).try_for_each(
            |entry| -> Result<()> {
                let (block_index, blob) = entry?;
                not_holding_scan_state("scanning another block");
                if exceeded.load(Ordering::Relaxed) {
                    return Ok(());
                }
                if let Some(scan) = walk.scan(&blob, false) {
                    let WayScan {
                        candidates,
                        node_ids: mut ids,
                        members,
                        ..
                    } = scan;
                    if ids.is_empty() && members.is_empty() && candidates == 0 {
                        return Ok(());
                    }
                    ids.sort_unstable();
                    ids.dedup();
                    return merge(block_index, ids, members, candidates > 0);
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
                merge(block_index, ids, members, selected)
            },
        )?;
    }

    if exceeded.load(Ordering::Relaxed) {
        return Ok(None);
    }
    let mut needed = state
        .into_inner()
        .map_err(|e| anyhow!("Needed-nodes scan: state lock poisoned: {e}"))?;
    needed.dedup(true);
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
/// Output order: with `node_tables` the read commits every block of the node
/// section, numbered from 0 in section order, and must then run exactly once.
/// Without it the read commits nothing (and may skip blocks or run twice).
struct NodeRead<'a> {
    index: &'a SectionIndex,
    coords: &'a SubsetNodeStore,
    node_tables: Option<(&'a CompiledConfig, &'a RuntimeConfig)>,
    shared_blocks: &'a BTreeSet<usize>,
    metadata_availability: Option<&'a MetadataAvailability>,
    output: &'a SinkSender,
    progress: &'a ProgressCounter,
    /// Coordinates stored.
    kept: AtomicU64,
    /// Blocks not decoded because no needed ID lies in their range.
    skipped_blocks: AtomicU64,
}

/// Skipped blocks between two signs of life on the progress counter.
const HEARTBEAT_SKIPPED_BLOCKS: u64 = 256;

type BlockRuns = Vec<(usize, NodeIdRun)>;
type Rows = Vec<(String, crate::sinks::FeatureRow)>;

impl NodeRead<'_> {
    /// Read the node section and return its node ID statistics.
    ///
    /// Without `skip_by_range` every block is decoded and the statistics
    /// are those of the pre-scan, so the caller can tell which node cache
    /// the normal path would have used.
    ///
    /// With it, a block is decoded only when a needed ID lies between its
    /// first node ID and the first node ID of the block after it, both read
    /// from the start of the block (`RawBlob::first_node_id`). The last
    /// block is always decoded. The statistics then cover the first ID of
    /// every block and every ID of the decoded blocks, in file order:
    /// `node_ids_sorted` is false when any of those is out of order,
    /// `max_node_id` is exact when they are in order, and `node_count` only
    /// says whether there are nodes. IDs out of order strictly inside a
    /// skipped block go unnoticed.
    fn run(&self, skip_by_range: bool) -> Result<NodeCacheStats> {
        let nodes = self.index.nodes();
        let merge = |mut runs: BlockRuns, mut more: BlockRuns| {
            runs.append(&mut more);
            Ok(runs)
        };
        let runs = if skip_by_range {
            par_chunks(std::slice::from_ref(&nodes))
                .into_par_iter()
                .map(|chunk| self.read_chunk(chunk, nodes.end))
                .try_reduce(Vec::new, merge)?
        } else if self.node_tables.is_some() {
            // Node features are emitted: blocks are taken and committed in
            // section order, so that they are written in that order.
            let runs = Mutex::new(Vec::new());
            for_each_blob_in_order(
                self.index,
                std::slice::from_ref(&nodes),
                0,
                |seq, blob| -> Result<()> {
                    let block_index = nodes.start + seq as usize;
                    let mut run = NodeIdRun::new();
                    self.output.commit_block(seq, || {
                        let (block_run, rows) = self.read_block(block_index, blob?)?;
                        run = block_run;
                        Ok(rows)
                    })?;
                    if run.count > 0 {
                        runs.lock()
                            .map_err(|e| anyhow!("Needed-nodes read: lock poisoned: {e}"))?
                            .push((block_index, run));
                    }
                    Ok(())
                },
            )?;
            runs.into_inner()
                .map_err(|e| anyhow!("Needed-nodes read: lock poisoned: {e}"))?
        } else {
            par_node_blobs(self.index, std::slice::from_ref(&nodes))
                .try_fold(Vec::new, |mut runs, entry| -> Result<BlockRuns> {
                    let (block_index, blob) = entry?;
                    let run = self.read_without_features(block_index, blob)?;
                    if run.count > 0 {
                        runs.push((block_index, run));
                    }
                    Ok(runs)
                })
                .try_reduce(Vec::new, merge)?
        };
        Ok(NodeCacheStats::from_indexed_runs(runs))
    }

    /// One run of consecutive blocks, skipping by ID range. Reads one block
    /// past the run (when the section has one) for its first ID only: that
    /// is the upper bound of the range of the run's last block.
    fn read_chunk(&self, chunk: Range<usize>, section_end: usize) -> Result<BlockRuns> {
        let read_to = (chunk.end + 1).min(section_end);
        let blobs = NodeBlobs::from_section(self.index, chunk.start..read_to)?;
        let mut runs = Vec::with_capacity(chunk.len());
        // A block whose first ID is known, waiting for the next block's.
        let mut pending: Option<(usize, NodeBlob, u64)> = None;
        for (offset, blob) in blobs.enumerate() {
            let blob = blob?;
            let block_index = chunk.start + offset;
            let bound_only = block_index >= chunk.end;
            let peeked = match &blob {
                NodeBlob::Raw(raw) => raw.first_node_id().map(|id| id as u64),
                NodeBlob::Osmpbf(_) => None,
            };
            // A block of this run whose first ID cannot be read cheaply is
            // decoded right away, which also gives its first ID.
            let mut blob = Some(blob);
            let mut decoded = None;
            let first = match peeked {
                Some(first) => Some(first),
                None if bound_only => None,
                None => {
                    let run = match blob.take() {
                        Some(blob) => self.read_without_features(block_index, blob)?,
                        None => NodeIdRun::new(),
                    };
                    decoded = Some(run);
                    (run.count > 0).then_some(run.first_id)
                }
            };
            if let Some((index, previous, previous_first)) = pending.take() {
                let run = self.read_or_skip(index, previous, previous_first, first)?;
                runs.push((index, run));
            }
            if bound_only {
                break;
            }
            match (decoded, blob, first) {
                (Some(run), _, _) if run.count > 0 => runs.push((block_index, run)),
                (None, Some(blob), Some(first)) => pending = Some((block_index, blob, first)),
                _ => {}
            }
        }
        if let Some((index, blob, first)) = pending.take() {
            // The last block of the node section: no upper bound.
            runs.push((index, self.read_or_skip(index, blob, first, None)?));
        }
        Ok(runs)
    }

    /// Decode the block starting at node ID `first` if a needed node can be
    /// in it: its IDs lie in `first..=next_first`, the first ID of the block
    /// after it. Otherwise only its first ID enters the statistics.
    fn read_or_skip(
        &self,
        block_index: usize,
        blob: NodeBlob,
        first: u64,
        next_first: Option<u64>,
    ) -> Result<NodeIdRun> {
        let needed = match next_first {
            // The last block, or an unknown bound.
            None => true,
            // Out of order: decoded so that the statistics show it.
            Some(next_first) if next_first < first => true,
            Some(next_first) => {
                let ids = self.coords.ids();
                let at = ids.partition_point(|&id| id < first);
                ids.get(at).is_some_and(|&id| id <= next_first)
            }
        };
        if needed {
            return self.read_without_features(block_index, blob);
        }
        let skipped = self.skipped_blocks.fetch_add(1, Ordering::Relaxed) + 1;
        if skipped % HEARTBEAT_SKIPPED_BLOCKS == 0 {
            self.progress.heartbeat();
        }
        let mut run = NodeIdRun::new();
        run.observe_node_id(first);
        Ok(run)
    }

    /// [`Self::read_block`] for a read that emits no node features.
    fn read_without_features(&self, block_index: usize, blob: NodeBlob) -> Result<NodeIdRun> {
        let (run, rows) = self.read_block(block_index, blob)?;
        debug_assert!(
            rows.is_empty(),
            "a node read without node tables has no rows"
        );
        Ok(run)
    }

    /// Decode one block: keep the coordinates of its needed nodes and return
    /// its ID statistics and, if node features are wanted, their rows.
    fn read_block(&self, block_index: usize, blob: NodeBlob) -> Result<(NodeIdRun, Rows)> {
        let mut rows = Rows::new();
        let coords = self.coords;
        let emit_nodes = self
            .node_tables
            .filter(|_| !self.shared_blocks.contains(&block_index));
        let mut nodes = BlockNodes::new(coords.ids());

        // IDs and coordinates are all this pass needs of a block unless it
        // also emits the block's node features, which need tags: then the
        // block is parsed as well, from the same inflated bytes, if the
        // prefilter does not rule it out.
        let decoded_raw = match (&blob, emit_nodes) {
            (NodeBlob::Raw(raw), None) if raw.is_data() => raw
                .decode_nodes(false, |id, lat, lon| nodes.see(id as u64, lat, lon))
                .is_some(),
            (NodeBlob::Raw(raw), Some((config, runtime))) if raw.is_data() => {
                // Decides which node blocks are parsed for their features,
                // as the extraction pass of the normal path does.
                let skipper = BlockSkipper::new(
                    config,
                    self.metadata_availability,
                    PrefilterScope::Extraction,
                );
                match skipper.decode_with_nodes(raw, |id, lat, lon| nodes.see(id as u64, lat, lon))
                {
                    Some((_, block)) => {
                        if let Some(block) = block {
                            rows = process_block_nodes_only_collect(
                                block,
                                config,
                                runtime,
                                self.metadata_availability,
                            )?;
                        }
                        true
                    }
                    None => false,
                }
            }
            _ => false,
        };
        if !decoded_raw {
            // Whatever the raw decoder produced before giving up is void.
            nodes = BlockNodes::new(coords.ids());
            let DecodedBlob::Block(block) = blob.decode(None)? else {
                return Ok((nodes.run, rows));
            };
            for group in block.groups() {
                for node in group.nodes() {
                    nodes.see_packed(
                        node.id() as u64,
                        crate::storage::packed_node(node.nano_lat(), node.nano_lon()),
                    );
                }
                for node in group.dense_nodes() {
                    nodes.see_packed(
                        node.id() as u64,
                        crate::storage::packed_node(node.nano_lat(), node.nano_lon()),
                    );
                }
            }
            if let Some((config, runtime)) = emit_nodes {
                rows = process_block_nodes_only_collect(
                    block,
                    config,
                    runtime,
                    self.metadata_availability,
                )?;
            }
        }

        let mut kept = 0u64;
        for (slot, packed) in nodes.hits {
            kept += u64::from(coords.put_packed_at(slot, packed));
        }
        if kept > 0 {
            self.progress.inc(kept);
            self.kept.fetch_add(kept, Ordering::Relaxed);
        }
        Ok((nodes.run, rows))
    }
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
        NodeCacheMode::Compact if !stats.node_ids_sorted => Err(crate::failure::input(anyhow!(
            "NodeStore: Node IDs are out of order for compact cache; run `osmium sort` to sort by type then id"
        ))),
        _ => Ok(()),
    }
}

/// C: ordinary extraction over `blocks` only, committed in block order from
/// sequence number `first_seq`.
fn extract(
    index: &SectionIndex,
    blocks: &BTreeSet<usize>,
    processor: &Arc<StandardProcessor>,
    output: &SinkSender,
    first_seq: u64,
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
    for_each_blob_in_order(index, &contiguous_runs(blocks), first_seq, |seq, blob| {
        output.commit_work(seq, || {
            let block = match skipper.decode(blob?)? {
                DecodedBlob::Block(block) => Some(block),
                // What the processor would have returned for it: no rows.
                DecodedBlob::Skipped => None,
                _ => return Err(anyhow!("Needed-nodes extraction: expected an OSMData blob")),
            };
            progress.inc(1);
            #[cfg(debug_assertions)]
            crate::events::debug_panic_trigger();
            #[cfg(debug_assertions)]
            crate::oom::debug_trigger();
            match block {
                Some(block) => block_work(processor, block),
                None => Ok(BlockWork::Rows(Vec::new())),
            }
        })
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

/// What the node read takes from one block: the ID statistics of all its
/// nodes, and the coordinates of the needed ones by slot.
struct BlockNodes<'a> {
    run: NodeIdRun,
    cursor: Cursor<'a>,
    hits: Vec<(usize, i64)>,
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
    fn see(&mut self, id: u64, lat: i32, lon: i32) {
        self.see_packed(id, crate::storage::pack_fixed_coords(lat, lon));
    }

    /// [`Self::see`] for coordinates already packed for the store.
    #[inline]
    fn see_packed(&mut self, id: u64, packed: i64) {
        self.run.observe_node_id(id);
        if let Some(slot) = self.cursor.find(id) {
            self.hits.push((slot, packed));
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
    use crate::sinks::FeatureRow;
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

    /// A filter on tags: the scan walks the way blocks instead of parsing
    /// them, and extraction parses them without the ways the tags rule out.
    /// The features must be those of a run that does neither (no block
    /// prefilter: every block is parsed whole and every filter evaluated).
    #[test]
    fn a_tag_filter_takes_the_walk_and_matches_the_parsed_path() {
        let runtime = Arc::new(RuntimeConfig {
            node_cache_mode: NodeCacheMode::Memory,
            ..RuntimeConfig::default()
        });
        for node_features in [false, true] {
            let config = config_with("type=multipolygon", node_features);
            let mut parsed = config_with("type=multipolygon", node_features);
            Arc::get_mut(&mut parsed).unwrap().block_prefilter =
                crate::pipeline::BlockPrefilter::default();
            for (per_block, mixed) in [(16, false), (16, true), (7, true), (1000, true)] {
                let label = format!("nodes={node_features} {per_block} mixed={mixed}");
                // Every third way is tagged; the others are selected by no
                // table, though some are member ways.
                let blocks: Vec<Vec<Elem>> = blocks(per_block, mixed)
                    .into_iter()
                    .map(|block| {
                        block
                            .into_iter()
                            .map(|elem| match elem {
                                Elem::Way(id, refs) if id % 3 == 1 => Elem::TaggedWay(id, refs),
                                other => other,
                            })
                            .collect()
                    })
                    .collect();
                let file = testpbf::file(true, &blocks);
                let index = SectionIndex::build(file.path()).unwrap().unwrap();
                let (expected_counts, expected) = normal(
                    file.path(),
                    &index,
                    &parsed,
                    &runtime,
                    NodeCacheMode::Memory,
                );
                assert_eq!(expected_counts["lines"], 30, "{label}");
                assert!(expected_counts["areas"] > 0, "{label}");

                // The reduced extraction of the normal path.
                let (counts, rows) = normal(
                    file.path(),
                    &index,
                    &config,
                    &runtime,
                    NodeCacheMode::Memory,
                );
                assert_eq!(counts, expected_counts, "{label}: normal path");
                assert_eq!(rows, expected, "{label}: normal path");

                let (sinks, rows) = sinks(&config);
                let Attempt::Completed(counts) =
                    try_run(file.path(), &index, &config, &runtime, &sinks, u64::MAX)
                else {
                    panic!("{label}: not completed");
                };
                assert_eq!(counts, expected_counts, "{label}");
                assert_eq!(sorted(&rows), expected, "{label}");

                // The walk and the parsed scan need the same nodes here:
                // key and value occur on no other tag.
                let member_ways =
                    pass0_scan_relations(file.path(), Some(&index), &config, None).unwrap();
                let walked = scan_ways(&index, &config, &member_ways, None, u64::MAX)
                    .unwrap()
                    .unwrap();
                let scanned = scan_ways(&index, &parsed, &member_ways, None, u64::MAX)
                    .unwrap()
                    .unwrap();
                assert_eq!(walked.node_ids, scanned.node_ids, "{label}");
                assert_eq!(walked.way_store, scanned.way_store, "{label}");
                let in_order = |mut blocks: Vec<usize>| {
                    blocks.sort_unstable();
                    blocks
                };
                assert_eq!(
                    in_order(walked.way_blocks),
                    in_order(scanned.way_blocks),
                    "{label}"
                );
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

    /// 2000 nodes in blocks of 16 (the last one short), two ways and one
    /// multipolygon. `node_blocks` rearranges or edits the node blocks.
    fn sparse_use_file(
        node_blocks: impl FnOnce(&mut Vec<Vec<Elem>>),
    ) -> (tempfile::NamedTempFile, SectionIndex) {
        let nodes: Vec<Elem> = (1..=2005)
            .map(|id| Elem::NodeAt(id, (id * id % 97) * 100_000, -id * 1000))
            .collect();
        let mut blocks: Vec<Vec<Elem>> = nodes.chunks(16).map(<[Elem]>::to_vec).collect();
        node_blocks(&mut blocks);
        blocks.push(vec![
            Elem::Way(1, vec![5, 6, 500]),
            Elem::Way(2, vec![900, 901, 1500, 900]),
        ]);
        blocks.push(vec![Elem::Relation(1, vec![2])]);
        let file = testpbf::file(true, &blocks);
        let index = SectionIndex::build(file.path()).unwrap().unwrap();
        (file, index)
    }

    fn runtime_with(mode: NodeCacheMode) -> Arc<RuntimeConfig> {
        Arc::new(RuntimeConfig {
            node_cache_mode: mode,
            node_cache_max_nodes: 10_000,
            ..RuntimeConfig::default()
        })
    }

    type FoundCoords = Vec<Option<(f64, f64)>>;

    /// The node read on its own: statistics, coordinates kept, blocks skipped.
    fn read_node_section(
        index: &SectionIndex,
        ids: &[u64],
        skip_by_range: bool,
    ) -> (NodeCacheStats, u64, u64, FoundCoords) {
        let config = config_with("meta:id<40", false);
        let (sinks, _rows) = sinks(&config);
        let writer = SinkWriter::spawn(sinks, "test").unwrap();
        let coords = SubsetNodeStore::new(ids.to_vec());
        let shared = BTreeSet::new();
        let progress = ProgressCounter::new("test", CounterKind::INDEXED_NODES, None, 1_000_000);
        let read = NodeRead {
            index,
            coords: &coords,
            node_tables: None,
            shared_blocks: &shared,
            metadata_availability: None,
            output: writer.sender(),
            progress: &progress,
            kept: AtomicU64::new(0),
            skipped_blocks: AtomicU64::new(0),
        };
        let stats = read.run(skip_by_range).unwrap();
        let kept = read.kept.load(Ordering::Relaxed);
        let skipped = read.skipped_blocks.load(Ordering::Relaxed);
        writer.finish(false).unwrap();
        let reader = coords.into_reader();
        let found = ids.iter().map(|&id| reader.get(id)).collect();
        (stats, kept, skipped, found)
    }

    #[test]
    fn node_blocks_without_needed_ids_are_skipped() {
        let (file, index) = sparse_use_file(|_| {});
        let node_blocks = index.nodes().len() as u64;
        assert_eq!(node_blocks, 126);

        // The first and last ID of a block, IDs in adjacent blocks, an ID
        // that is not in the file, and the very last node.
        for ids in [
            vec![5u64, 6, 500, 900, 901, 1500],
            vec![1, 16, 17, 32, 33],
            vec![16],
            vec![17],
            vec![2005],
            vec![3000],
            vec![],
            (1..=2005).collect(),
        ] {
            let (full_stats, full_kept, full_skipped, full) =
                read_node_section(&index, &ids, false);
            let (stats, kept, skipped, found) = read_node_section(&index, &ids, true);
            assert_eq!(full_skipped, 0);
            assert_eq!(found, full, "{ids:?}");
            assert_eq!(kept, full_kept, "{ids:?}");
            assert!(stats.node_ids_sorted && full_stats.node_ids_sorted);
            assert_eq!(stats.max_node_id, full_stats.max_node_id, "{ids:?}");

            // Blocks that must be decoded: those holding a needed ID, and
            // the last one. A needed ID that starts a block also keeps the
            // block before it, whose range ends there.
            let mut decoded: BTreeSet<u64> = ids
                .iter()
                .filter(|&&id| id <= 2005)
                .flat_map(|&id| {
                    let block = (id - 1) / 16;
                    let before = ((id - 1) % 16 == 0 && block > 0).then(|| block - 1);
                    std::iter::once(block).chain(before)
                })
                .collect();
            decoded.insert(node_blocks - 1);
            assert_eq!(skipped, node_blocks - decoded.len() as u64, "{ids:?}");
        }

        // The whole strategy gives the normal path's features.
        let config = config_with("meta:id<40", false);
        let runtime = runtime_with(NodeCacheMode::Sparse);
        let (expected_counts, expected) = normal(
            file.path(),
            &index,
            &config,
            &runtime,
            NodeCacheMode::Memory,
        );
        assert_eq!(expected_counts["lines"], 2);
        assert_eq!(expected_counts["areas"], 1);
        let (sinks, rows) = sinks(&config);
        let Attempt::Completed(counts) =
            try_run(file.path(), &index, &config, &runtime, &sinks, u64::MAX)
        else {
            panic!("not completed");
        };
        assert_eq!(counts, expected_counts);
        assert_eq!(sorted(&rows), expected);
        assert_eq!(runtime.missing_nodes.snapshot().ways_with_missing_nodes, 0);
    }

    /// Like `try_run`, keeping the error.
    fn run_result(
        path: &Path,
        index: &SectionIndex,
        config: &Arc<CompiledConfig>,
        runtime: &Arc<RuntimeConfig>,
        sinks: &SinkMap,
    ) -> Result<Attempt> {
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
        run(input, config, runtime, sinks, None, u64::MAX)
    }

    #[test]
    fn node_blocks_out_of_order_fail_or_are_read_in_full() {
        // Two whole blocks swapped: every block is sorted inside, the first
        // IDs of the blocks are not.
        let (file, index) = sparse_use_file(|blocks| blocks.swap(3, 40));
        let config = config_with("meta:id<40", false);

        let (stats, ..) = read_node_section(&index, &[5, 6, 500], true);
        assert!(!stats.node_ids_sorted);

        // Where the normal path's sparse cache rejects the input, so does
        // the strategy, as an input failure.
        let runtime = runtime_with(NodeCacheMode::Sparse);
        let (sinks_map, _rows) = sinks(&config);
        let error = match run_result(file.path(), &index, &config, &runtime, &sinks_map) {
            Err(error) => error,
            Ok(_) => panic!("unsorted node blocks were accepted"),
        };
        assert_eq!(
            crate::failure::classify(&error),
            crate::failure::FailureClass::Input
        );
        assert!(format!("{error:#}").contains("out of order"), "{error:#}");

        // Where it accepts the input (no order needed), every block is read
        // and the features are the normal path's: nodes 49..=64 sit in the
        // block that range skipping would have passed over.
        let config = config_with("meta:id<40", false);
        let runtime = runtime_with(NodeCacheMode::Memory);
        let (expected_counts, expected) = normal(
            file.path(),
            &index,
            &config,
            &runtime,
            NodeCacheMode::Memory,
        );
        let (sinks_map, rows) = sinks(&config);
        let outcome = run_result(file.path(), &index, &config, &runtime, &sinks_map).unwrap();
        let Attempt::Completed(counts) = outcome else {
            panic!("not completed");
        };
        assert_eq!(counts, expected_counts);
        assert_eq!(sorted(&rows), expected);
    }

    /// What is given up by skipping: a node that sits, out of order, inside
    /// a block nothing else is needed from is not found. The run completes
    /// and reports the way as having a missing node.
    #[test]
    fn disorder_inside_a_skipped_block_shows_as_a_missing_node() {
        // Node 500 moves from its block (497..=512) into the middle of the
        // block 161..=176; both blocks keep their first IDs.
        let (file, index) = sparse_use_file(|blocks| {
            let node = blocks[31].remove(3);
            assert!(matches!(node, Elem::NodeAt(500, ..)));
            blocks[10].insert(8, node);
        });
        let config = config_with("meta:id<40", false);
        let runtime = Arc::new(RuntimeConfig {
            missing_node_policy: crate::config::MissingNodePolicy::Shorten,
            ..(*runtime_with(NodeCacheMode::Sparse)).clone()
        });

        // The normal path rejects this input with its sparse cache.
        let indexed = pass1_index_nodes(
            file.path(),
            Some(&index),
            NodeStoreWriter::new_sparse().unwrap(),
            false,
            None,
            None,
        )
        .and_then(|indexed| indexed.node_store.finalize());
        assert!(indexed.is_err());

        let (sinks_map, rows) = sinks(&config);
        let outcome = run_result(file.path(), &index, &config, &runtime, &sinks_map).unwrap();
        assert!(matches!(outcome, Attempt::Completed(_)));
        // Way 1 (5, 6, 500) is written from the two nodes that were found.
        let lines = &sorted(&rows)
            .into_iter()
            .find(|(table, _)| table == "lines")
            .unwrap()
            .1;
        assert_eq!(lines.len(), 2);
        assert_eq!(
            runtime.missing_nodes.snapshot(),
            crate::config::MissingNodeCounts {
                missing_node_refs: 1,
                ways_with_missing_nodes: 1,
                ways_dropped_missing_nodes: 0,
            }
        );
    }

    #[test]
    fn auto_decision_weighs_way_blocks_against_the_node_section() {
        const MB: u64 = 1 << 20;
        // Utah: 45 MiB of ways, 103 MiB of nodes.
        for (selected, emits_nodes, attempted) in [
            (0, true, true),
            (8, true, true),
            (9, true, false),
            (9, false, true),
            (10, false, false),
            // Motorways, and anything broader.
            (17, false, false),
            (32, false, false),
        ] {
            assert_eq!(
                few_way_blocks(selected, 32, 45 * MB, 103 * MB, emits_nodes),
                attempted,
                "{selected} of 32, node features: {emits_nodes}"
            );
        }
        // A way section that is small next to the nodes may be parsed whole.
        assert!(few_way_blocks(32, 32, MB, 8 * MB, false));
        assert!(!few_way_blocks(32, 32, MB, 8 * MB - 1, false));
        assert!(!few_way_blocks(32, 32, MB, 800 * MB, true));
        // A planet-sized input, every way block holding a selected way.
        assert!(!few_way_blocks(32, 32, 23_000 * MB, 61_500 * MB, false));
        assert!(few_way_blocks(10, 32, 23_000 * MB, 61_500 * MB, false));
        assert!(!few_way_blocks(11, 32, 23_000 * MB, 61_500 * MB, false));
    }

    #[test]
    fn auto_rule_follows_the_way_prefilter() {
        let ways: Vec<Elem> = (1..=400).map(|id| Elem::Way(id, vec![1, 2])).collect();
        let mut blocks = vec![vec![Elem::Node(1), Elem::Node(2)]];
        blocks.extend(ways.chunks(4).map(<[Elem]>::to_vec));
        let file = testpbf::file(true, &blocks);
        let index = SectionIndex::build(file.path()).unwrap().unwrap();

        let config = |filter: &str, way: &str| {
            let yaml = format!(
                "tables:\n  t:\n    filter: '{filter}'\n    geometry:\n      node: false\n      \
                 way: {way}\n      closed_way: {way}\n      relation: true\n    columns:\n      \
                 - name: id\n        source: meta:id\n"
            );
            let config: FiltersConfig = serde_yaml::from_str(&yaml).unwrap();
            config.compile().unwrap()
        };
        // No test way carries a tag: a filter on a tag rules every way block
        // out, a filter on metadata rules none out. A table that takes no
        // ways from their tags leaves only relation member ways.
        let cache = resolve_node_cache_mode(NodeCacheMode::Memory, None, 1000).unwrap();
        let input = Input {
            index: &index,
            member_ways: None,
            cache: &cache,
            cache_from_sample: false,
        };
        let attempts = |filter: &str, way: &str| {
            auto_rule_attempts(input, &config(filter, way), None, u64::MAX).unwrap()
        };
        assert!(attempts("highway=primary", "linestring"));
        assert!(!attempts("meta:id<40", "linestring"));
        assert!(attempts("meta:id<40", "false"));
    }

    #[test]
    fn skipping_pays_when_the_unread_node_blocks_outweigh_the_way_section() {
        const MB: u64 = 1 << 20;
        // Utah: 45 MiB of ways, 103 MiB of nodes in 3071 blocks. The node
        // blocks left unread must hold 5/4 of 45 MiB: 1678 of them.
        let estimate = |touched: u64, needed_bytes: u64| SkipEstimate {
            touched_node_blocks: Some(touched),
            node_blocks: 3071,
            needed_bytes,
            ..SkipEstimate::default()
        };
        for (touched, pays) in [(0, true), (598, true), (1393, true), (1394, false)] {
            assert_eq!(
                estimate(touched, MB).pays(45 * MB, 103 * MB, 256 * MB),
                pays,
                "{touched} node blocks"
            );
        }
        assert!(!estimate(3071, MB).pays(45 * MB, 103 * MB, 256 * MB));
        // The needed nodes have to fit the budget.
        assert!(estimate(598, 256 * MB).pays(45 * MB, 103 * MB, 256 * MB));
        assert!(!estimate(598, 256 * MB + 1).pays(45 * MB, 103 * MB, 256 * MB));
        // A way section larger than the node section can never pay.
        assert!(!estimate(0, MB).pays(100 * MB, 103 * MB, 256 * MB));
        assert!(!SkipEstimate::default().pays(0, 0, u64::MAX));
        // No estimate of the node blocks: no attempt on its account.
        let unknown = SkipEstimate {
            touched_node_blocks: None,
            ..estimate(0, MB)
        };
        assert!(!unknown.pays(45 * MB, 103 * MB, 256 * MB));
    }

    #[test]
    fn node_ids_are_placed_between_the_sampled_node_blocks() {
        let map = NodeBlockMap {
            points: vec![(100, 10), (200, 20), (1000, 30)],
        };
        for (id, block) in [
            (5, 10),
            (100, 10),
            (109, 10),
            (110, 11),
            (150, 15),
            (199, 19),
            (200, 20),
            (600, 25),
            (999, 29),
            (1000, 30),
            (50_000, 30),
        ] {
            assert_eq!(map.block_of(id), block, "node {id}");
        }
        assert_eq!(
            map.blocks_touched(&[5, 100, 150, 151, 159, 600, 601, 9000]),
            vec![10, 15, 25, 30]
        );
        assert!(map.blocks_touched(&[]).is_empty());
    }

    #[test]
    fn touched_node_blocks_grow_as_the_sample_shows() {
        // Every way block needs the same node blocks: more way blocks need
        // no more of them.
        let same: Vec<Vec<usize>> = (0..32).map(|_| vec![1, 2, 3]).collect();
        assert_eq!(extrapolate_touched(&same, 3200), 3);
        // No two way blocks share a node block: proportional.
        let disjoint: Vec<Vec<usize>> = (0..32).map(|i| vec![2 * i, 2 * i + 1]).collect();
        assert_eq!(extrapolate_touched(&disjoint, 3200), 6400);
        // In between: doubling the sample adds half as many again.
        let shared: Vec<Vec<usize>> = (0..32)
            .map(|i| {
                if i % 2 == 0 {
                    vec![i, 1000 + i]
                } else {
                    vec![i - 1, 2000 + i]
                }
            })
            .collect();
        let estimate = extrapolate_touched(&shared, 32 * 4);
        assert_eq!(estimate, 108, "48 blocks times 1.5 twice");
        // Nothing to extrapolate.
        assert_eq!(extrapolate_touched(&disjoint, 32), 64);
        assert_eq!(extrapolate_touched(&disjoint, 8), 64);
        assert_eq!(extrapolate_touched(&[], 100), 0);
        assert_eq!(extrapolate_touched(&[Vec::new(), Vec::new()], 100), 0);
        assert_eq!(extrapolate_touched(&[vec![7]], 100), 100);
    }

    /// Most way blocks hold a selected way, so the first rule declines. The
    /// second attempts where those ways use nodes of few node blocks.
    #[test]
    fn auto_rule_attempts_when_few_node_blocks_are_needed() {
        let nodes: Vec<Elem> = (1..=4000).map(Elem::Node).collect();
        let file_with = |refs: &dyn Fn(i64) -> Vec<i64>| {
            let mut blocks: Vec<Vec<Elem>> = nodes.chunks(16).map(<[Elem]>::to_vec).collect();
            for block in 0..64 {
                let first = block * 4 + 1;
                blocks.push(vec![
                    Elem::TaggedWay(first, refs(block)),
                    // Not selected, whatever nodes they use.
                    Elem::Way(first + 1, (1..=30).map(|k| k * 131 % 4000 + 1).collect()),
                    Elem::Way(first + 2, (1..=30).map(|k| k * 137 % 4000 + 1).collect()),
                    Elem::Way(first + 3, (1..=30).map(|k| k * 139 % 4000 + 1).collect()),
                ]);
            }
            let file = testpbf::file(true, &blocks);
            let index = SectionIndex::build(file.path()).unwrap().unwrap();
            (file, index)
        };
        let yaml = "tables:\n  t:\n    filter: 'type=multipolygon'\n    geometry:\n      \
                    node: false\n      way: linestring\n      closed_way: linestring\n    \
                    columns:\n      - name: id\n        source: meta:id\n";
        let config: FiltersConfig = serde_yaml::from_str(yaml).unwrap();
        let config = config.compile().unwrap();
        let cache = resolve_node_cache_mode(NodeCacheMode::Memory, None, 10_000).unwrap();
        let attempts = |index: &SectionIndex, budget_bytes: u64| {
            let input = Input {
                index,
                member_ways: None,
                cache: &cache,
                cache_from_sample: false,
            };
            auto_rule_attempts(input, &config, None, budget_bytes).unwrap()
        };

        // The selected ways keep to the nodes of three node blocks.
        let (_clustered_file, clustered) = file_with(&|block| vec![1 + block % 40, 41, 42]);
        let ways = section_bytes(&clustered, &clustered.ways()).unwrap();
        let node_bytes = section_bytes(&clustered, &clustered.nodes()).unwrap();
        assert!(!few_way_blocks(32, 32, ways, node_bytes, false));
        assert!(attempts(&clustered, u64::MAX));
        // Not when their nodes do not fit the budget.
        assert!(!attempts(&clustered, 16));

        // The selected ways use nodes from all over the node section.
        let (_spread_file, spread) =
            file_with(&|block| (0..20).map(|k| (block * 7 + k * 200) % 4000 + 1).collect());
        assert!(!attempts(&spread, u64::MAX));
    }

    /// The scan deduplicates its ID list under a lock while other workers
    /// are scanning. Anything in there that hands the thread to rayon (a
    /// parallel sort did) can give it another task of the scan, which then
    /// waits for that lock forever. The hang itself depends on which worker
    /// steals what; debug builds panic on the cause instead
    /// (`not_holding_scan_state`), which is what makes this test fail
    /// reliably. The watchdog is for a hang that gets past that check.
    #[test]
    fn in_scan_dedup_does_not_deadlock_the_way_scan() {
        // Every way uses 2000 of the same 6000 nodes, so the list of new
        // IDs outgrows the distinct ones, and is deduplicated, every few
        // blocks: some hundred times in a scan.
        let ways: Vec<Elem> = (1..=1200)
            .map(|id| {
                // Scattered, so that sorting them is real work.
                let refs = (0..2000).map(|at| 1 + (id * 7919 + at * 104_729) % 6000);
                Elem::Way(id, refs.collect())
            })
            .collect();
        let mut blocks = vec![vec![Elem::Node(1), Elem::Node(2)]];
        blocks.extend(ways.chunks(4).map(<[Elem]>::to_vec));
        let file = testpbf::file(true, &blocks);
        let index = SectionIndex::build(file.path()).unwrap().unwrap();
        let config = config_with("meta:id<100000", false);

        let (done, finished) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let pool = rayon::ThreadPoolBuilder::new()
                .num_threads(4)
                .build()
                .unwrap();
            for _ in 0..2 {
                let needed = pool.install(|| {
                    scan_ways(&index, &config, &HashSet::new(), None, u64::MAX)
                        .unwrap()
                        .unwrap()
                });
                assert_eq!(needed.node_ids.len(), 6000);
                assert!(needed.node_ids.windows(2).all(|pair| pair[0] < pair[1]));
            }
            drop(file);
            let _ = done.send(());
        });
        finished
            .recv_timeout(std::time::Duration::from_secs(120))
            .expect("the way scan hung or failed");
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
