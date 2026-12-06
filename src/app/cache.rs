use anyhow::{anyhow, Result};

use crate::config::NodeCacheMode;

const DENSE_BYTES_PER_NODE: u64 = 8;
const SPARSE_BYTES_PER_NODE: u64 = 16;

/// Auto mode stays conservative: memory is only selected when the pre-scan
/// proves the full node table is small enough to keep comfortably in RAM.
pub(crate) const AUTO_MEMORY_MAX_NODES: u64 = 1_000_000;

/// From this sparse cache size on, `auto` writes the compact layout instead.
///
/// A lookup costs about one memory miss per scattered node, so what counts is
/// how many nodes share a cache line and a page: compact packs about three
/// times as many. Since workers encode its blocks, writing it no longer costs
/// wall time. Measured with the cache well inside memory: at 2.6 GiB sparse
/// (California) compact used 22 to 31% less CPU on ways-only tables and the
/// same on a relation-heavy one, on an 8-core x86 Linux host; at 0.7 GiB
/// (Alberta) 1 to 10% less and at 0.4 GiB (Utah) between 6% less and 2% more,
/// on a 10-core arm64 Mac. Below this floor the two are equal within noise
/// and sparse is the simpler file. At 24.7 GiB (United States) compact is the
/// only one of the two to finish under a 16 GiB memory limit.
pub(crate) const AUTO_COMPACT_MIN_SPARSE_BYTES: u64 = 512 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct NodeCacheStats {
    pub node_count: u64,
    pub max_node_id: u64,
    pub node_ids_sorted: bool,
    /// `node_count` is an estimate and `node_ids_sorted` is the input's
    /// verified-by-sample declaration, not the result of reading every node
    /// (see [`NodeSample`]). Never report such a count as a progress total.
    pub estimated: bool,
    last_node_id: Option<u64>,
}

impl NodeCacheStats {
    pub(crate) fn new() -> Self {
        Self {
            node_count: 0,
            max_node_id: 0,
            node_ids_sorted: true,
            estimated: false,
            last_node_id: None,
        }
    }

    /// The node count, when it was counted rather than estimated.
    pub(crate) fn exact_node_count(&self) -> Option<u64> {
        (!self.estimated).then_some(self.node_count)
    }

    #[cfg(test)]
    fn from_parts(node_count: u64, max_node_id: u64, node_ids_sorted: bool) -> Self {
        Self {
            node_count,
            max_node_id,
            node_ids_sorted,
            estimated: false,
            last_node_id: None,
        }
    }

    /// Reference semantics of the pre-scan: one ID at a time, in file order.
    /// Production code goes through [`Self::observe_run`]; tests check the two agree.
    #[cfg(test)]
    pub(crate) fn observe_node_id(&mut self, id: u64) {
        self.node_count = self.node_count.saturating_add(1);
        self.max_node_id = self.max_node_id.max(id);
        if let Some(last_id) = self.last_node_id {
            if id < last_id {
                self.node_ids_sorted = false;
            }
        }
        self.last_node_id = Some(id);
    }

    /// Fold in the summary of one block's node IDs.
    ///
    /// Runs must be observed in file order. Observing the runs of a file is
    /// equivalent to observing every node ID one at a time in file order, which is what lets the pre-scan summarize blocks in
    /// parallel and still produce the sequential result.
    pub(crate) fn observe_run(&mut self, run: &NodeIdRun) {
        if run.count == 0 {
            return;
        }
        self.node_count = self.node_count.saturating_add(run.count);
        self.max_node_id = self.max_node_id.max(run.max_id);
        if !run.sorted {
            self.node_ids_sorted = false;
        }
        if let Some(last_id) = self.last_node_id {
            if run.first_id < last_id {
                self.node_ids_sorted = false;
            }
        }
        self.last_node_id = Some(run.last_id);
    }

    /// Combine per-block runs tagged with their position in the file. The
    /// runs may arrive in any order (parallel workers do not preserve it).
    pub(crate) fn from_indexed_runs(mut runs: Vec<(usize, NodeIdRun)>) -> Self {
        runs.sort_unstable_by_key(|(index, _)| *index);
        let mut stats = Self::new();
        for (_, run) in &runs {
            stats.observe_run(run);
        }
        stats
    }

    fn required_dense_nodes(&self) -> Result<u64> {
        self.max_node_id
            .checked_add(1)
            .ok_or_else(|| anyhow!("node ID {} is too large for dense cache", self.max_node_id))
    }

    fn density(&self) -> f64 {
        if self.node_count == 0 {
            return 0.0;
        }
        self.node_count as f64 / self.required_dense_nodes().unwrap_or(u64::MAX) as f64
    }
}

impl Default for NodeCacheStats {
    fn default() -> Self {
        Self::new()
    }
}

/// Summary of a contiguous run of node IDs (in practice: one PBF block).
///
/// A run is sorted when no ID is smaller than the one before it (equal IDs are tolerated).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct NodeIdRun {
    pub count: u64,
    pub first_id: u64,
    pub last_id: u64,
    pub max_id: u64,
    pub sorted: bool,
}

impl NodeIdRun {
    pub(crate) fn new() -> Self {
        Self {
            count: 0,
            first_id: 0,
            last_id: 0,
            max_id: 0,
            sorted: true,
        }
    }

    #[inline]
    pub(crate) fn observe_node_id(&mut self, id: u64) {
        if self.count == 0 {
            self.first_id = id;
        } else if id < self.last_id {
            self.sorted = false;
        }
        self.count += 1;
        self.max_id = self.max_id.max(id);
        self.last_id = id;
    }
}

impl Default for NodeIdRun {
    fn default() -> Self {
        Self::new()
    }
}

/// Safety factor applied to the node count estimates of a [`NodeSample`]: the
/// cache mode is only taken from a sample when every count between the lowest
/// estimate divided by this and the highest estimate multiplied by this
/// selects the same mode.
const SAMPLE_COUNT_MARGIN: f64 = 1.25;

/// What a sample of the node section of a sorted, section-indexed input says
/// about its nodes. Stands in for the full pre-scan when it is conclusive.
///
/// The sampled blocks are evenly spaced over the node section and always
/// include its last block. "Body" blocks are the sampled blocks other than
/// that last one, which is usually only partly filled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct NodeSample {
    /// Node blocks in the whole section.
    pub section_blocks: u64,
    /// Compressed size of the whole section.
    pub section_bytes: u64,
    pub body_blocks: u64,
    pub body_nodes: u64,
    pub last_block_nodes: u64,
    /// Compressed size of all sampled blocks, the last one included.
    pub sampled_bytes: u64,
    /// Highest node ID in the sampled blocks. For a sorted input this is the
    /// highest node ID of the file, because the last block is in the sample.
    pub max_node_id: u64,
}

impl NodeSample {
    /// Statistics to select the auto cache mode from, or `None` when the
    /// sample does not settle the choice and every node has to be counted.
    ///
    /// The input is taken to be sorted: the caller only samples inputs that
    /// declare it, and has checked the sampled IDs. The count is estimated two
    /// ways (nodes per block, nodes per compressed byte) and the choice must
    /// hold across both with a safety margin. The margin matters only near
    /// the dense/sparse break-even, where either cache costs about the same.
    /// The memory threshold is never crossed on an estimate: the nodes
    /// actually counted in the sample must already exceed it.
    ///
    /// The result is sound for the output regardless of how good the estimate
    /// is: sparse writes reject out-of-order IDs and dense writes reject IDs
    /// above the sized maximum, so an input that is not what it declares fails
    /// in pass 1 instead of losing coordinates.
    pub(crate) fn estimate(&self, configured_dense_max_nodes: u64) -> Option<NodeCacheStats> {
        let counted = self.body_nodes.saturating_add(self.last_block_nodes);
        if counted <= AUTO_MEMORY_MAX_NODES
            || self.body_blocks == 0
            || self.sampled_bytes == 0
            || self.section_blocks == 0
        {
            return None;
        }

        let by_block = self.body_nodes as f64 / self.body_blocks as f64
            * (self.section_blocks - 1) as f64
            + self.last_block_nodes as f64;
        let by_bytes = counted as f64 / self.sampled_bytes as f64 * self.section_bytes as f64;
        let low = (by_block.min(by_bytes) / SAMPLE_COUNT_MARGIN).max(counted as f64);
        let high = by_block.max(by_bytes) * SAMPLE_COUNT_MARGIN;

        let stats_for = |node_count: f64| NodeCacheStats {
            node_count: node_count as u64,
            max_node_id: self.max_node_id,
            node_ids_sorted: true,
            estimated: true,
            last_node_id: None,
        };
        let mode_for = |node_count: f64| {
            resolve_auto_mode(&stats_for(node_count), configured_dense_max_nodes)
                .ok()
                .map(|resolved| resolved.mode)
        };
        // The selected mode is monotonic in the node count (memory, sparse,
        // dense), so agreement at both ends covers everything in between.
        let mode = mode_for(low)?;
        if mode_for(high)? != mode {
            return None;
        }
        Some(stats_for(by_block.clamp(low, high)))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResolvedNodeCacheMode {
    pub mode: NodeCacheMode,
    pub description: String,
    pub dense_max_nodes: u64,
}

pub(crate) fn resolve_node_cache_mode(
    requested: NodeCacheMode,
    stats: Option<&NodeCacheStats>,
    configured_dense_max_nodes: u64,
) -> Result<ResolvedNodeCacheMode> {
    match requested {
        NodeCacheMode::Auto => resolve_auto_mode(
            stats.ok_or_else(|| anyhow!("node cache auto mode requires node pre-scan stats"))?,
            configured_dense_max_nodes,
        ),
        requested => Ok(ResolvedNodeCacheMode {
            mode: requested,
            description: requested.label().to_string(),
            dense_max_nodes: configured_dense_max_nodes,
        }),
    }
}

fn resolve_auto_mode(
    stats: &NodeCacheStats,
    configured_dense_max_nodes: u64,
) -> Result<ResolvedNodeCacheMode> {
    let dense_max_nodes = stats.required_dense_nodes()?;

    if stats.node_count <= AUTO_MEMORY_MAX_NODES {
        return Ok(ResolvedNodeCacheMode {
            mode: NodeCacheMode::Memory,
            description: format!(
                "memory (auto-selected: {}; below {} node memory limit)",
                describe_stats(stats),
                AUTO_MEMORY_MAX_NODES
            ),
            dense_max_nodes,
        });
    }

    let dense_within_limit = dense_max_nodes <= configured_dense_max_nodes;

    if !stats.node_ids_sorted {
        if dense_within_limit {
            return Ok(ResolvedNodeCacheMode {
                mode: NodeCacheMode::Dense,
                description: format!(
                    "dense (auto-selected: node IDs are not sorted, so sparse cache is unavailable; {})",
                    describe_stats(stats)
                ),
                dense_max_nodes,
            });
        }

        // Deterministic for this input and these arguments.
        return Err(crate::failure::input(anyhow!(
            "node cache auto mode cannot select a safe cache: input node IDs are not sorted, sparse cache is unavailable, and max node ID {} exceeds --node-cache-max-nodes {}; use --node-cache-mode memory or increase --node-cache-max-nodes",
            stats.max_node_id,
            configured_dense_max_nodes
        )));
    }

    let sparse_bytes = stats.node_count.saturating_mul(SPARSE_BYTES_PER_NODE);
    let (sorted_mode, sorted_label) = sparse_or_compact(sparse_bytes);

    if !dense_within_limit {
        return Ok(ResolvedNodeCacheMode {
            mode: sorted_mode,
            description: format!(
                "{} (auto-selected: max node ID {} exceeds dense limit {}; {})",
                sorted_label,
                stats.max_node_id,
                configured_dense_max_nodes,
                describe_stats(stats)
            ),
            dense_max_nodes,
        });
    }

    let dense_bytes = dense_max_nodes.saturating_mul(DENSE_BYTES_PER_NODE);
    if dense_bytes <= sparse_bytes {
        Ok(ResolvedNodeCacheMode {
            mode: NodeCacheMode::Dense,
            description: format!(
                "dense (auto-selected: dense cache {:.1} GiB <= sparse cache {:.1} GiB; {})",
                bytes_to_gib(dense_bytes),
                bytes_to_gib(sparse_bytes),
                describe_stats(stats)
            ),
            dense_max_nodes,
        })
    } else {
        Ok(ResolvedNodeCacheMode {
            mode: sorted_mode,
            description: format!(
                "{} (auto-selected: sparse cache would be {:.1} GiB < dense cache {:.1} GiB{}; {})",
                sorted_label,
                bytes_to_gib(sparse_bytes),
                bytes_to_gib(dense_bytes),
                if sorted_mode == NodeCacheMode::Compact {
                    ", and large enough to write it compact"
                } else {
                    ""
                },
                describe_stats(stats)
            ),
            dense_max_nodes,
        })
    }
}

/// The sorted-input cache `auto` uses when it has decided against dense.
fn sparse_or_compact(sparse_bytes: u64) -> (NodeCacheMode, &'static str) {
    if sparse_bytes >= AUTO_COMPACT_MIN_SPARSE_BYTES {
        (NodeCacheMode::Compact, "compact")
    } else {
        (NodeCacheMode::Sparse, "sparse")
    }
}

fn describe_stats(stats: &NodeCacheStats) -> String {
    let order = if stats.node_ids_sorted {
        if stats.estimated {
            "declared sorted"
        } else {
            "sorted"
        }
    } else {
        "unsorted"
    };
    let count = if stats.estimated {
        format!("about {} nodes (estimated from a sample)", stats.node_count)
    } else {
        format!("{} nodes", stats.node_count)
    };
    format!(
        "{}, max node ID {}, {:.1}% density, {}",
        count,
        stats.max_node_id,
        stats.density() * 100.0,
        order
    )
}

fn bytes_to_gib(bytes: u64) -> f64 {
    bytes as f64 / (1024.0 * 1024.0 * 1024.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stats_tracks_count_max_id_and_order() {
        let mut stats = NodeCacheStats::new();
        stats.observe_node_id(10);
        stats.observe_node_id(15);
        stats.observe_node_id(12);

        assert_eq!(stats.node_count, 3);
        assert_eq!(stats.max_node_id, 15);
        assert!(!stats.node_ids_sorted);
    }

    fn run_of(ids: &[u64]) -> NodeIdRun {
        let mut run = NodeIdRun::new();
        for id in ids {
            run.observe_node_id(*id);
        }
        run
    }

    /// Reference result: every ID observed one by one in file order.
    fn sequential(blocks: &[&[u64]]) -> NodeCacheStats {
        let mut stats = NodeCacheStats::new();
        for id in blocks.iter().flat_map(|block| block.iter()) {
            stats.observe_node_id(*id);
        }
        stats
    }

    /// Runs combined after arriving in reverse order, as parallel workers may deliver them.
    fn combined(blocks: &[&[u64]]) -> NodeCacheStats {
        let runs = blocks
            .iter()
            .enumerate()
            .rev()
            .map(|(index, block)| (index, run_of(block)))
            .collect();
        NodeCacheStats::from_indexed_runs(runs)
    }

    #[test]
    fn combined_runs_match_sequential_for_sorted_input() {
        let blocks: &[&[u64]] = &[&[1, 2, 5], &[6, 9], &[], &[10]];
        let stats = combined(blocks);

        assert_eq!(stats, sequential(blocks));
        assert_eq!(stats.node_count, 6);
        assert_eq!(stats.max_node_id, 10);
        assert!(stats.node_ids_sorted);
    }

    #[test]
    fn combined_runs_detect_disorder_within_a_block() {
        let blocks: &[&[u64]] = &[&[1, 2, 3], &[10, 8, 12], &[13]];
        let stats = combined(blocks);

        assert_eq!(stats, sequential(blocks));
        assert_eq!(stats.max_node_id, 13);
        assert!(!stats.node_ids_sorted);
    }

    #[test]
    fn combined_runs_detect_disorder_across_blocks() {
        // Every block is sorted on its own; only the block boundary is out of order.
        let blocks: &[&[u64]] = &[&[10, 20], &[5, 30]];
        let stats = combined(blocks);

        assert_eq!(stats, sequential(blocks));
        assert_eq!(stats.node_count, 4);
        assert_eq!(stats.max_node_id, 30);
        assert!(!stats.node_ids_sorted);
    }

    #[test]
    fn combined_runs_keep_max_id_from_an_earlier_block() {
        let blocks: &[&[u64]] = &[&[100, 200], &[1, 2]];
        let stats = combined(blocks);

        assert_eq!(stats, sequential(blocks));
        assert_eq!(stats.max_node_id, 200);
        assert!(!stats.node_ids_sorted);
    }

    #[test]
    fn combined_runs_tolerate_repeated_ids_like_sequential_scan() {
        let blocks: &[&[u64]] = &[&[1, 2, 2], &[2, 3]];
        let stats = combined(blocks);

        assert_eq!(stats, sequential(blocks));
        assert!(stats.node_ids_sorted);
    }

    #[test]
    fn combined_runs_of_empty_input_match_new_stats() {
        assert_eq!(
            NodeCacheStats::from_indexed_runs(Vec::new()),
            NodeCacheStats::new()
        );
        let blocks: &[&[u64]] = &[&[], &[]];
        assert_eq!(combined(blocks), sequential(blocks));
    }

    /// A sample of `sampled` full blocks plus a half-full last block, from a
    /// section of `blocks` blocks of `per_block` nodes at 10 bytes a node.
    fn sample(blocks: u64, per_block: u64, sampled: u64, max_node_id: u64) -> NodeSample {
        NodeSample {
            section_blocks: blocks,
            section_bytes: (blocks - 1) * per_block * 10 + per_block * 5,
            body_blocks: sampled,
            body_nodes: sampled * per_block,
            last_block_nodes: per_block / 2,
            sampled_bytes: sampled * per_block * 10 + per_block * 5,
            max_node_id,
        }
    }

    #[test]
    fn sample_selects_sparse_for_an_extract() {
        // 2,500 blocks of 8,000: 20 M nodes against a 13 G ID space.
        let stats = sample(2_500, 8_000, 255, 13_000_000_000)
            .estimate(16_000_000_000)
            .expect("conclusive");
        assert!(stats.estimated && stats.node_ids_sorted);
        assert_eq!(stats.exact_node_count(), None);
        assert_eq!(stats.node_count, 2_499 * 8_000 + 4_000);
        assert_eq!(stats.max_node_id, 13_000_000_000);
        let resolved = resolve_node_cache_mode(NodeCacheMode::Auto, Some(&stats), 16_000_000_000)
            .expect("auto resolves");
        assert_eq!(resolved.mode, NodeCacheMode::Sparse);
        assert!(resolved.description.contains("estimated"));
    }

    #[test]
    fn sample_selects_dense_for_a_planet_like_distribution() {
        // 10 G nodes against a 13.5 G ID space: well above the 50% break-even.
        let stats = sample(1_250_000, 8_000, 255, 13_500_000_000)
            .estimate(16_000_000_000)
            .expect("conclusive");
        let resolved = resolve_node_cache_mode(NodeCacheMode::Auto, Some(&stats), 16_000_000_000)
            .expect("auto resolves");
        assert_eq!(resolved.mode, NodeCacheMode::Dense);
        assert_eq!(resolved.dense_max_nodes, 13_500_000_001);
    }

    #[test]
    fn sample_selects_compact_when_ids_exceed_the_dense_limit() {
        // 10 G nodes would be a 160 GiB sparse cache: far above the floor.
        let stats = sample(1_250_000, 8_000, 255, 13_500_000_000)
            .estimate(1_000_000_000)
            .expect("conclusive");
        let resolved = resolve_node_cache_mode(NodeCacheMode::Auto, Some(&stats), 1_000_000_000)
            .expect("auto resolves");
        assert_eq!(resolved.mode, NodeCacheMode::Compact);
        assert!(resolved.description.starts_with("compact (auto-selected"));
    }

    #[test]
    fn auto_writes_the_sorted_cache_compact_from_the_size_floor() {
        let floor_nodes = AUTO_COMPACT_MIN_SPARSE_BYTES / SPARSE_BYTES_PER_NODE;
        let mode_for = |node_count: u64| {
            let stats = NodeCacheStats {
                node_count,
                max_node_id: 13_000_000_000,
                node_ids_sorted: true,
                estimated: false,
                ..NodeCacheStats::default()
            };
            resolve_node_cache_mode(NodeCacheMode::Auto, Some(&stats), 16_000_000_000)
                .expect("auto resolves")
        };
        assert_eq!(mode_for(floor_nodes - 1).mode, NodeCacheMode::Sparse);
        let at_floor = mode_for(floor_nodes);
        assert_eq!(at_floor.mode, NodeCacheMode::Compact);
        assert!(at_floor.description.contains("write it compact"));
        // Utah (about 25 M nodes) stays sparse; California (about 160 M) and
        // the United States (about 1.54 G) are written compact.
        assert_eq!(mode_for(25_000_000).mode, NodeCacheMode::Sparse);
        assert_eq!(mode_for(160_000_000).mode, NodeCacheMode::Compact);
        assert_eq!(mode_for(1_540_000_000).mode, NodeCacheMode::Compact);
    }

    #[test]
    fn sample_is_inconclusive_near_the_dense_sparse_break_even() {
        // 800 M nodes; break-even is at max ID = 2 * count = 1.6 G.
        for max_node_id in [1_400_000_000, 1_600_000_000, 1_900_000_000] {
            assert_eq!(
                sample(100_000, 8_000, 255, max_node_id).estimate(16_000_000_000),
                None,
                "max node ID {max_node_id}"
            );
        }
        assert!(sample(100_000, 8_000, 255, 1_200_000_000)
            .estimate(16_000_000_000)
            .is_some());
        assert!(sample(100_000, 8_000, 255, 2_100_000_000)
            .estimate(16_000_000_000)
            .is_some());
    }

    #[test]
    fn sample_never_rules_out_memory_on_an_estimate() {
        // 255 * 3,000 sampled nodes do not prove more than 1 M nodes, even
        // though the estimate for the section is far above it.
        assert_eq!(
            sample(100_000, 3_000, 255, 13_000_000_000).estimate(16_000_000_000),
            None
        );
    }

    #[test]
    fn sample_is_inconclusive_when_its_two_estimates_straddle_the_break_even() {
        // Per block the section looks like 800 M nodes (dense for a 1.2 G ID
        // space); per byte it looks four times smaller (sparse).
        let mut skewed = sample(100_000, 8_000, 255, 1_200_000_000);
        skewed.section_bytes /= 4;
        assert_eq!(skewed.estimate(16_000_000_000), None);
    }

    #[test]
    fn auto_selects_memory_for_small_inputs() {
        let stats = NodeCacheStats::from_parts(AUTO_MEMORY_MAX_NODES, 13_000_000_000, false);
        let resolved = resolve_node_cache_mode(NodeCacheMode::Auto, Some(&stats), 16_000_000_000)
            .expect("auto resolves");

        assert_eq!(resolved.mode, NodeCacheMode::Memory);
        assert_eq!(resolved.dense_max_nodes, 13_000_000_001);
    }

    #[test]
    fn auto_selects_sparse_for_sorted_sparse_distribution() {
        let stats = NodeCacheStats::from_parts(2_000_000, 13_000_000_000, true);
        let resolved = resolve_node_cache_mode(NodeCacheMode::Auto, Some(&stats), 16_000_000_000)
            .expect("auto resolves");

        assert_eq!(resolved.mode, NodeCacheMode::Sparse);
    }

    #[test]
    fn auto_selects_dense_for_sorted_dense_distribution() {
        let stats = NodeCacheStats::from_parts(10_000_000, 12_000_000, true);
        let resolved = resolve_node_cache_mode(NodeCacheMode::Auto, Some(&stats), 16_000_000_000)
            .expect("auto resolves");

        assert_eq!(resolved.mode, NodeCacheMode::Dense);
        assert_eq!(resolved.dense_max_nodes, 12_000_001);
    }

    #[test]
    fn auto_selects_dense_for_unsorted_inputs_that_do_not_fit_memory() {
        let stats = NodeCacheStats::from_parts(2_000_000, 12_000_000, false);
        let resolved = resolve_node_cache_mode(NodeCacheMode::Auto, Some(&stats), 16_000_000_000)
            .expect("auto resolves");

        assert_eq!(resolved.mode, NodeCacheMode::Dense);
    }

    #[test]
    fn auto_errors_when_unsorted_input_exceeds_dense_limit() {
        let stats = NodeCacheStats::from_parts(2_000_000, 20_000_000_000, false);
        let err = resolve_node_cache_mode(NodeCacheMode::Auto, Some(&stats), 16_000_000_000)
            .expect_err("auto should fail");

        assert!(err.to_string().contains("cannot select a safe cache"));
    }

    #[test]
    fn manual_modes_do_not_require_stats() {
        let resolved =
            resolve_node_cache_mode(NodeCacheMode::Sparse, None, 42).expect("manual mode");

        assert_eq!(resolved.mode, NodeCacheMode::Sparse);
        assert_eq!(resolved.description, "sparse");
        assert_eq!(resolved.dense_max_nodes, 42);
    }
}
