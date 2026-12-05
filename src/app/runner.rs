use anyhow::{Context, Result};
use std::collections::HashMap;
use std::sync::Arc;

use crate::config::{CompiledConfig, NodeCacheMode, RuntimeConfig};
use crate::metadata::MetadataAvailability;
use crate::storage::NodeStoreWriter;

use super::cache::resolve_node_cache_mode;
use super::cli::ConvertArgs;
use super::node_cache_file::{extract_with_node_cache, open_node_cache_file};
use super::passes::{
    needs_way_store, pass0_scan_relations, pass1_index_nodes, pass2_process, pass_nodes_only,
    prescan_node_cache_stats, ExtractionInput, IndexedInput,
};
use super::reporting::user_metadata_warning;
use super::sections::SectionIndex;
use super::sink_setup::SinkMap;

pub fn process_pbf(
    args: &ConvertArgs,
    verbose: bool,
    config: Arc<CompiledConfig>,
    runtime: Arc<RuntimeConfig>,
    sinks: SinkMap,
    needs_nodes: bool,
) -> Result<HashMap<String, u64>> {
    let user_metadata_usage = config.user_metadata_references();
    let metadata_availability = if user_metadata_usage.user_name || user_metadata_usage.uid {
        Some(Arc::new(MetadataAvailability::default()))
    } else {
        None
    };

    // A supplied node cache file is verified before anything reads the input.
    let persisted_nodes = open_node_cache_file(args)?;

    tracing::info!("Node cache required: {}", needs_nodes);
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
            Some(prescan_node_cache_stats(&args.input, sections.as_ref())?)
        } else {
            None
        };
        let resolved = resolve_node_cache_mode(
            runtime.node_cache_mode,
            node_cache_stats.as_ref(),
            runtime.node_cache_max_nodes,
        )?;
        let resolved_mode = resolved.mode;

        let node_store = match resolved_mode {
            NodeCacheMode::Sparse => {
                tracing::info!("Node cache: {} (temp file)", resolved.description);
                NodeStoreWriter::new_sparse()
                    .context("Pipeline: Failed to create sparse node store")?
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

        let use_parallel = !matches!(resolved_mode, NodeCacheMode::Sparse);
        let pass1_mode = if use_parallel {
            "parallel"
        } else {
            "sequential"
        };
        tracing::info!(
            "Pass 1: Indexing nodes from {:?} ({})...",
            args.input,
            pass1_mode
        );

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

        crate::events::phase("indexing_nodes");
        let IndexedInput {
            node_store,
            node_count,
            way_store,
            data_blocks,
        } = pass1_index_nodes(
            &args.input,
            sections.as_ref(),
            node_store,
            use_parallel,
            way_filter,
            node_cache_stats.as_ref().map(|stats| stats.node_count),
        )?;
        tracing::info!("Indexed {} nodes.", node_count);
        if needs_relations {
            tracing::info!("Indexed {} ways for relation assembly.", way_store.len());
        }

        let finalize_step = match resolved_mode {
            NodeCacheMode::Sparse => "Finalizing node cache (flush + mmap)...",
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
        pass2_process(
            ExtractionInput {
                path: &args.input,
                data_blocks: Some(data_blocks),
            },
            config,
            runtime,
            node_store,
            way_store,
            sinks,
            metadata_availability.clone(),
        )?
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

    if let Some(stats) = metadata_availability.as_ref() {
        if let Some(warning) = user_metadata_warning(user_metadata_usage, stats.snapshot()) {
            tracing::warn!("{}", warning);
        }
    }

    Ok(result)
}
