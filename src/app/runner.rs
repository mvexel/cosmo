use anyhow::{Context, Result};
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use crate::config::{CompiledConfig, NodeCacheMode, RuntimeConfig, UserMetadataReferences};
use crate::metadata::MetadataAvailability;
use crate::storage::{NodeStoreReader, NodeStoreWriter};

use super::cache::{resolve_node_cache_mode, NodeCacheStats};
use super::cli::ConvertArgs;
use super::node_cache_file::extract_with_node_cache;
use super::passes::{
    needs_way_store, pass0_scan_relations, pass1_index_nodes, pass2_process, pass_nodes_only,
    prescan_node_cache_stats, sample_node_section, ExtractionInput, IndexedInput,
    NODE_SAMPLE_BLOCKS,
};
use super::reporting::{user_metadata_warning, SortOrderNotice};
use super::sections::{header_declares_sorted, SectionIndex};
use super::selective::{self, Attempt};
use super::sink_setup::SinkMap;

pub fn process_pbf(
    args: &ConvertArgs,
    verbose: bool,
    config: Arc<CompiledConfig>,
    runtime: Arc<RuntimeConfig>,
    sinks: SinkMap,
    needs_nodes: bool,
    // `--node-cache-file`, already opened and verified by the caller.
    persisted_nodes: Option<NodeStoreReader>,
) -> Result<HashMap<String, u64>> {
    let user_metadata_usage = config.user_metadata_references();
    let metadata_availability = if user_metadata_usage.user_name || user_metadata_usage.uid {
        Some(Arc::new(MetadataAvailability::default()))
    } else {
        None
    };

    tracing::info!("Node cache required: {}", needs_nodes);
    // Where node coordinates come from, in order of preference:
    // 1. a persisted node cache the caller supplied (`--node-cache-file`);
    // 2. the needed-nodes strategy (`selective::attempt`): no node cache at
    //    all when the input is sorted and the filters need few enough nodes;
    // 3. a node cache built by pass 1.
    let result = if let (true, Some(node_store)) = (needs_nodes, persisted_nodes) {
        // Valid persisted cache supplied: no pre-scan, no node indexing.
        extract_with_node_cache(
            args,
            config,
            runtime,
            sinks,
            metadata_availability.clone(),
            node_store,
        )?
    } else if needs_nodes {
        if verbose {
            if let Ok(metadata) = std::fs::metadata(&args.input) {
                let size_gb = metadata.len() as f64 / (1024.0 * 1024.0 * 1024.0);
                tracing::info!("Input size: {:.2} GB", size_gb);
            }
        }

        // On a sorted input, the pre-scan and passes 0 and 1 read only the
        // sections they need.
        let sections = SectionIndex::try_build(&args.input);

        let node_cache_stats = if matches!(runtime.node_cache_mode, NodeCacheMode::Auto) {
            tracing::info!("Pre-scan: collecting node cache statistics...");
            crate::events::phase("prescanning_nodes");
            Some(auto_node_cache_stats(
                &args.input,
                sections.as_ref(),
                runtime.node_cache_max_nodes,
            )?)
        } else {
            None
        };
        let resolved = resolve_node_cache_mode(
            runtime.node_cache_mode,
            node_cache_stats.as_ref(),
            runtime.node_cache_max_nodes,
        )?;
        let resolved_mode = resolved.mode;

        let needs_relations = needs_way_store(&config);
        if needs_relations {
            if let Ok(metadata) = std::fs::metadata(&args.input) {
                if metadata.len() >= crate::config::LARGE_INPUT_WARNING_BYTES {
                    let size_gb = metadata.len() as f64 / (1024.0 * 1024.0 * 1024.0);
                    tracing::warn!(
                        "Input is {:.1} GB with relation processing enabled. \
                         Way store memory usage depends on the number of relation members. \
                         Pass 0 pre-scan will filter to only needed ways.",
                        size_gb
                    );
                }
            }
        }

        let way_filter = if needs_relations {
            tracing::info!("Pass 0: Scanning relations for member way IDs...");
            crate::events::phase("scanning_relations");
            let way_ids = pass0_scan_relations(
                &args.input,
                sections.as_ref(),
                &config,
                metadata_availability.as_deref(),
            )?;
            Some(Arc::new(way_ids))
        } else {
            None
        };

        // 2. Needed-nodes strategy. It runs after the cache mode is resolved
        // (it rejects the inputs that cache would reject) and after pass 0
        // (it needs the member ways), and before any node cache is created.
        let sampled_stats = node_cache_stats.is_some_and(|stats| stats.estimated);
        let selective_attempt = match sections.as_ref() {
            Some(index) => selective::attempt(
                args,
                selective::Input {
                    index,
                    member_ways: way_filter.as_deref(),
                    cache: &resolved,
                    cache_from_sample: sampled_stats,
                },
                &config,
                &runtime,
                &sinks,
                metadata_availability.as_ref(),
            )?,
            None => Attempt::NotTried,
        };
        let indexing_phase_open = match selective_attempt {
            Attempt::Completed(counts) => {
                warn_about_user_metadata(user_metadata_usage, metadata_availability.as_deref());
                return Ok(counts);
            }
            // The abandoned scan already opened the phase pass 1 continues.
            Attempt::Abandoned => true,
            Attempt::NotTried => false,
        };

        // 3. Build a node cache.
        let node_store = match resolved_mode {
            NodeCacheMode::Sparse => {
                tracing::info!("Node cache: {} (temp file)", resolved.description);
                NodeStoreWriter::new_sparse()
                    .context("Pipeline: Failed to create sparse node store")?
            }
            NodeCacheMode::Compact => {
                tracing::info!("Node cache: {} (temp file)", resolved.description);
                NodeStoreWriter::new_compact()
                    .context("Pipeline: Failed to create compact node store")?
            }
            NodeCacheMode::Dense => {
                if let Some(ref path) = args.node_cache {
                    tracing::info!(
                        "Node cache: {} at {:?} (max {} nodes)",
                        resolved.description,
                        path,
                        resolved.dense_max_nodes
                    );
                    NodeStoreWriter::new_dense(path, resolved.dense_max_nodes)
                        .context("Pipeline: Failed to create dense node store")?
                } else {
                    tracing::info!(
                        "Node cache: {} (temp file, max {} nodes)",
                        resolved.description,
                        resolved.dense_max_nodes
                    );
                    NodeStoreWriter::new_dense_temp(resolved.dense_max_nodes)
                        .context("Pipeline: Failed to create temporary dense node store")?
                }
            }
            NodeCacheMode::Memory => {
                tracing::info!("Node cache: {}", resolved.description);
                NodeStoreWriter::new_memory()
            }
            NodeCacheMode::Auto => unreachable!("Auto mode should have been resolved"),
        };

        // Sparse and compact need the nodes in file order.
        let use_parallel = !matches!(
            resolved_mode,
            NodeCacheMode::Sparse | NodeCacheMode::Compact
        );
        let pass1_mode = if use_parallel {
            "parallel"
        } else {
            "parallel decode, ordered writes"
        };
        tracing::info!(
            "Pass 1: Indexing nodes from {:?} ({})...",
            args.input,
            pass1_mode
        );

        if !indexing_phase_open {
            crate::events::phase("indexing_nodes");
        }
        let indexed = pass1_index_nodes(
            &args.input,
            sections.as_ref(),
            node_store,
            use_parallel,
            way_filter,
            // Only a counted total is reported; an estimate never is.
            node_cache_stats
                .as_ref()
                .and_then(|stats| stats.exact_node_count()),
        );
        let IndexedInput {
            node_store,
            node_count,
            way_store,
            data_blocks,
        } = if sampled_stats {
            // The cache writers reject what the sample could not rule out
            // (out-of-order IDs in sparse mode, IDs above the sized maximum
            // in dense mode); say why that can happen here.
            indexed.context(SAMPLED_CACHE_CONTEXT)?
        } else {
            indexed?
        };
        tracing::info!("Indexed {} nodes.", node_count);
        if needs_relations {
            tracing::info!("Indexed {} ways for relation assembly.", way_store.len());
        }

        let finalize_step = match resolved_mode {
            NodeCacheMode::Sparse => "Finalizing node cache (flush + mmap)...",
            NodeCacheMode::Compact => "Finalizing node cache (block index + mmap)...",
            NodeCacheMode::Dense => "Finalizing node cache (mmap read-only)...",
            NodeCacheMode::Memory => "Finalizing node cache (in-memory)...",
            NodeCacheMode::Auto => "Finalizing node cache...",
        };
        tracing::info!("{}", finalize_step);
        let node_store = Arc::new(node_store.finalize()?);
        tracing::info!("Node cache ready.");

        tracing::info!("Pass 2: Processing elements (parallel)...");
        let way_store = Arc::new(way_store);
        crate::events::phase("extracting_features");
        let counts = pass2_process(
            ExtractionInput {
                path: &args.input,
                sections: sections.as_ref(),
                data_blocks: Some(data_blocks),
            },
            config,
            runtime,
            Arc::clone(&node_store),
            way_store,
            sinks,
            metadata_availability.clone(),
        )?;
        // A compact cache block found corrupt during a lookup answered "not
        // found": the output would silently miss coordinates.
        node_store.check_integrity()?;
        counts
    } else {
        tracing::info!("Single pass: Processing nodes (parallel)...");
        crate::events::phase("extracting_features");
        pass_nodes_only(
            &args.input,
            config,
            runtime,
            sinks,
            metadata_availability.clone(),
        )?
    };

    warn_about_user_metadata(user_metadata_usage, metadata_availability.as_deref());

    Ok(result)
}

/// Added to a node indexing failure when the cache mode came from a sample.
pub(super) const SAMPLED_CACHE_CONTEXT: &str =
    "Pass 1 failed after the node cache was chosen from a sample of the input, \
     trusting its declared Sort.Type_then_ID order; if the node IDs are not in \
     that order, sort the input with `osmium sort`";

fn warn_about_user_metadata(
    usage: UserMetadataReferences,
    availability: Option<&MetadataAvailability>,
) {
    if let Some(stats) = availability {
        if let Some(warning) = user_metadata_warning(usage, stats.snapshot()) {
            tracing::warn!("{}", warning);
        }
    }
}

/// Node statistics for `--node-cache-mode auto`, and the notices about the
/// input's ordering that follow from them.
///
/// A large sorted input is sampled instead of read in full; see
/// [`super::cache::NodeSample::estimate`] for when that is conclusive and why
/// it is safe. Everything else gets the full pre-scan.
fn auto_node_cache_stats(
    path: &Path,
    sections: Option<&SectionIndex>,
    dense_max_nodes: u64,
) -> Result<NodeCacheStats> {
    let sampled = match sections {
        Some(index) => sample_node_section(index, NODE_SAMPLE_BLOCKS)?
            .and_then(|sample| sample.estimate(dense_max_nodes)),
        None => None,
    };
    if let Some(stats) = sampled {
        tracing::info!(
            "Pre-scan: sampled {} node blocks instead of reading all nodes; \
             about {} nodes; max node ID {}",
            NODE_SAMPLE_BLOCKS,
            stats.node_count,
            stats.max_node_id
        );
        return Ok(stats);
    }

    let stats = prescan_node_cache_stats(path, sections)?;
    let notice = SortOrderNotice::for_input(
        stats.node_ids_sorted,
        sections.is_some(),
        sections.is_some() || header_declares_sorted(path),
    );
    if let Some(notice) = notice {
        notice.emit();
    }
    Ok(stats)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::reporting::{UNDECLARED_SORT_ORDER_INFO, UNSORTED_NODE_IDS_WARNING};
    use crate::app::sections::testpbf::{self, Elem};
    use crate::failure::{classify, FailureClass};
    use std::sync::Mutex;
    use tracing_subscriber::prelude::*;

    struct Capture(Arc<Mutex<Vec<(tracing::Level, String)>>>);

    struct Message(String);

    impl tracing::field::Visit for Message {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            if field.name() == "message" {
                self.0 = format!("{value:?}");
            }
        }
    }

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Capture {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _: tracing_subscriber::layer::Context<'_, S>,
        ) {
            let mut message = Message(String::new());
            event.record(&mut message);
            self.0
                .lock()
                .unwrap()
                .push((*event.metadata().level(), message.0));
        }
    }

    /// Auto-mode statistics of a test file, with the WARN and INFO events
    /// emitted on the way.
    fn stats_and_events(
        declare_sorted: bool,
        blocks: &[Vec<Elem>],
    ) -> (NodeCacheStats, Vec<(tracing::Level, String)>) {
        let file = testpbf::file(declare_sorted, blocks);
        let seen = Arc::new(Mutex::new(Vec::new()));
        let subscriber = tracing_subscriber::registry().with(Capture(seen.clone()));
        let stats = tracing::subscriber::with_default(subscriber, || {
            let sections = SectionIndex::try_build(file.path());
            assert_eq!(sections.is_some(), declare_sorted, "section index");
            auto_node_cache_stats(file.path(), sections.as_ref(), 16_000_000_000).unwrap()
        });
        let events = seen.lock().unwrap().clone();
        (stats, events)
    }

    fn has(events: &[(tracing::Level, String)], level: tracing::Level, message: &str) -> bool {
        events
            .iter()
            .any(|(event_level, event)| *event_level == level && event == message)
    }

    fn mentions_order(events: &[(tracing::Level, String)]) -> bool {
        events.iter().any(|(_, event)| {
            event == UNSORTED_NODE_IDS_WARNING || event == UNDECLARED_SORT_ORDER_INFO
        })
    }

    /// Node blocks with the middle two swapped: every block is sorted, the
    /// file is not.
    fn swapped_node_blocks() -> Vec<Vec<Elem>> {
        let mut blocks = testpbf::sorted_blocks(64, 0, 0, 8, false);
        blocks.swap(3, 4);
        blocks.push(vec![Elem::Way(1, vec![1, 2])]);
        blocks
    }

    #[test]
    fn sorted_and_declared_input_is_silent() {
        let blocks = testpbf::sorted_blocks(64, 10, 4, 8, false);
        let (stats, events) = stats_and_events(true, &blocks);

        assert!(stats.node_ids_sorted && !stats.estimated);
        assert_eq!(stats.exact_node_count(), Some(64));
        assert!(!mentions_order(&events), "{events:?}");
    }

    #[test]
    fn sorted_but_undeclared_input_gets_an_info_note() {
        let blocks = testpbf::sorted_blocks(64, 10, 4, 8, false);
        let (stats, events) = stats_and_events(false, &blocks);

        assert!(stats.node_ids_sorted);
        assert!(
            has(&events, tracing::Level::INFO, UNDECLARED_SORT_ORDER_INFO),
            "{events:?}"
        );
        assert!(!has(
            &events,
            tracing::Level::WARN,
            UNSORTED_NODE_IDS_WARNING
        ));
    }

    #[test]
    fn unsorted_node_ids_get_a_warning() {
        // Undeclared, and declared with a type layout the section index accepts.
        for declare_sorted in [false, true] {
            let (stats, events) = stats_and_events(declare_sorted, &swapped_node_blocks());

            assert!(!stats.node_ids_sorted);
            assert!(
                has(&events, tracing::Level::WARN, UNSORTED_NODE_IDS_WARNING),
                "declared {declare_sorted}: {events:?}"
            );
            assert!(!has(
                &events,
                tracing::Level::INFO,
                UNDECLARED_SORT_ORDER_INFO
            ));
        }
    }

    /// 600 node blocks of 4,000 nodes with IDs 100 apart: large enough to be
    /// sampled, sparse enough for the sparse cache.
    fn large_sparse_blocks() -> Vec<Vec<Elem>> {
        let nodes: Vec<Elem> = (1..=2_400_000i64).map(|n| Elem::Node(n * 100)).collect();
        nodes.chunks(4_000).map(<[Elem]>::to_vec).collect()
    }

    #[test]
    fn large_sorted_input_is_sampled_not_scanned() {
        let (stats, events) = stats_and_events(true, &large_sparse_blocks());

        assert!(stats.estimated && stats.node_ids_sorted);
        // Never offered as a progress total.
        assert_eq!(stats.exact_node_count(), None);
        // Uniform blocks: the estimate is the real count.
        assert_eq!(stats.node_count, 2_400_000);
        assert_eq!(stats.max_node_id, 240_000_000);
        assert!(!mentions_order(&events), "{events:?}");
        assert!(
            !events
                .iter()
                .any(|(_, event)| event.contains("Pre-scan: found")),
            "the full pre-scan ran: {events:?}"
        );
        let resolved =
            resolve_node_cache_mode(NodeCacheMode::Auto, Some(&stats), 16_000_000_000).unwrap();
        assert_eq!(resolved.mode, NodeCacheMode::Sparse);
    }

    #[test]
    fn disorder_the_sample_misses_fails_pass_1_as_an_input_error() {
        // Blocks 1 and 3 are not among the sampled blocks (0, 2, 4, ...), so
        // the sample still looks sorted and sparse is selected.
        let mut blocks = large_sparse_blocks();
        blocks.swap(1, 3);
        let file = testpbf::file(true, &blocks);
        let sections = SectionIndex::try_build(file.path()).expect("section index");
        let stats = auto_node_cache_stats(file.path(), Some(&sections), 16_000_000_000).unwrap();
        assert!(stats.estimated);

        let error = match pass1_index_nodes(
            file.path(),
            Some(&sections),
            NodeStoreWriter::new_sparse().unwrap(),
            false,
            None,
            stats.exact_node_count(),
        ) {
            Ok(_) => panic!("pass 1 accepted out-of-order node IDs"),
            Err(error) => error,
        };
        assert_eq!(classify(&error), FailureClass::Input);
        assert!(format!("{error:#}").contains("out of order"), "{error:#}");
    }

    #[test]
    fn disorder_inside_the_sample_falls_back_to_the_full_pre_scan() {
        let mut blocks = large_sparse_blocks();
        blocks.swap(0, 2);
        let (stats, events) = stats_and_events(true, &blocks);

        assert!(!stats.estimated && !stats.node_ids_sorted);
        assert_eq!(stats.exact_node_count(), Some(2_400_000));
        assert!(has(
            &events,
            tracing::Level::WARN,
            UNSORTED_NODE_IDS_WARNING
        ));
    }
}
