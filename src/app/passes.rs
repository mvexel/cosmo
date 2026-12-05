use anyhow::{anyhow, Context, Result};
use crossbeam_channel::bounded;
use osmpbf::{Blob, BlobDecode, BlobReader, BlobType, Element, PrimitiveBlock, RelMemberType};
use rayon::prelude::*;
use std::collections::{HashMap, HashSet};
use std::ops::Range;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crate::app::cache::{NodeCacheStats, NodeIdRun, NodeSample};
use crate::config::{CompiledConfig, RuntimeConfig};
use crate::metadata::MetadataAvailability;
use crate::pipeline::{
    observe_skipped_block, BlockProcessor, NodesOnlyProcessor, ObservedElements, PrefilterScope,
    StandardProcessor, WayStore,
};
use crate::sinks::FeatureRow;
use crate::storage::{NodeStoreReader, NodeStoreWriter};
use crate::utils::{CounterKind, ProgressCounter};

use super::reporting::log_sorted_header;
use super::sections::{Kinds, SectionIndex};
use super::sink_setup::SinkMap;

type BlobIter = Box<dyn Iterator<Item = osmpbf::Result<Blob>> + Send>;

/// Blobs a pass has to read: the given data blocks of an indexed (sorted)
/// file, or every blob of the file when there is no index.
fn open_blobs(path: &Path, section: Option<(&SectionIndex, Range<usize>)>) -> Result<BlobIter> {
    match section {
        Some((index, blocks)) => Ok(Box::new(index.blobs(blocks)?)),
        None => Ok(Box::new(BlobReader::from_path(path)?)),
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
        Some(index) => prescan_node_cache_stats_from_indexed_blobs(
            index.par_blobs(std::slice::from_ref(&index.nodes())),
        ),
        None => {
            let reader = BlobReader::from_path(path)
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
    I: Iterator<Item = osmpbf::Result<Blob>> + Send,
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
    I: ParallelIterator<Item = Result<(usize, Blob)>>,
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
            if blob.get_type() != BlobType::OsmData {
                return Ok(runs);
            }
            let block = blob
                .to_primitiveblock()
                .context("Pre-scan: failed to decode block")?;
            let run = prescan_block(&block);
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
            let blob = index
                .blobs(blocks)?
                .next()
                .ok_or_else(|| anyhow!("Pre-scan: node block {block_index} is missing"))?
                .context("Pre-scan: failed to read sampled block")?;
            let block = blob
                .to_primitiveblock()
                .context("Pre-scan: failed to decode sampled block")?;
            Ok((block_index, prescan_block(&block), bytes.end - bytes.start))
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
    let reader = open_blobs(path, sections.map(|index| (index, index.relations())))?;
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
            let blob = blob_result?;
            match blob.decode() {
                Ok(BlobDecode::OsmData(block)) => {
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
                    for element in block.elements() {
                        if let Element::Relation(rel) = element {
                            let tags = crate::utils::build_tag_map(rel.tags());
                            let mut metadata = None;
                            if !crate::pipeline::selecting_relation_tables(
                                &rel,
                                &tags,
                                config,
                                &mut metadata,
                                metadata_availability,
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

/// With a section index only the node blocks are read, plus the way blocks
/// when `way_filter` is set.
pub(crate) fn pass1_index_nodes(
    path: &Path,
    sections: Option<&SectionIndex>,
    node_store: NodeStoreWriter,
    use_parallel: bool,
    way_filter: Option<Arc<HashSet<i64>>>,
    expected_nodes: Option<u64>,
) -> Result<IndexedInput> {
    let section = sections.map(|index| {
        let nodes = index.nodes();
        let blocks = if way_filter.is_some() {
            // Nodes precede ways, so the two sections form one run of blocks.
            nodes.start..index.ways().end.max(nodes.end)
        } else {
            nodes
        };
        (index, blocks)
    });
    let mut reader = open_blobs(path, section)?;
    // Counted for free here so the extraction pass can report a real block
    // total. Only meaningful without a section index: with one, this pass
    // does not see every block.
    let data_blocks = Arc::new(AtomicU64::new(0));
    let (tx, rx) = bounded::<Vec<(u64, f64, f64)>>(64);
    let way_store: Arc<Mutex<WayStore>> = Arc::new(Mutex::new(HashMap::new()));
    let header_logged = Arc::new(AtomicBool::new(false));
    if let Some(index) = sections {
        // The header blob is outside the blocks read below.
        log_sorted_header(index.header(), &header_logged);
    }

    let writer = std::thread::spawn(move || -> Result<(NodeStoreWriter, u64)> {
        let mut node_store = node_store;
        let mut node_count = 0u64;
        let progress = ProgressCounter::new(
            "Pass 1/2: indexing",
            CounterKind::INDEXED_NODES,
            expected_nodes,
            100_000,
        );

        for batch in rx {
            let batch_len = batch.len() as u64;
            for (id, lat, lon) in batch {
                node_store
                    .put(id, lat, lon)
                    .with_context(|| format!("Pipeline: Failed writing node {id}"))?;
                node_count += 1;
            }
            if batch_len > 0 {
                progress.inc(batch_len);
            }
        }

        progress.finish();
        Ok((node_store, node_count))
    });

    let decode_result = if use_parallel {
        let header_logged = Arc::clone(&header_logged);
        let tx = tx.clone();
        let way_store = Arc::clone(&way_store);
        let way_filter = way_filter.clone();
        let data_blocks = Arc::clone(&data_blocks);
        reader
            .par_bridge()
            .try_for_each(move |blob_result| -> Result<()> {
                let blob = blob_result?;
                match blob.decode() {
                    Ok(BlobDecode::OsmHeader(header)) => {
                        log_sorted_header(&header, &header_logged);
                        Ok(())
                    }
                    Ok(BlobDecode::OsmData(block)) => {
                        data_blocks.fetch_add(1, Ordering::Relaxed);
                        let mut node_batch = Vec::new();
                        let mut way_batch: Vec<(i64, Vec<i64>)> = Vec::new();
                        for element in block.elements() {
                            match element {
                                Element::Node(node) => {
                                    node_batch.push((node.id() as u64, node.lat(), node.lon()));
                                }
                                Element::DenseNode(node) => {
                                    node_batch.push((node.id() as u64, node.lat(), node.lon()));
                                }
                                Element::Way(way) if way_filter.is_some() => {
                                    let id = way.id();
                                    if way_filter.as_ref().unwrap().contains(&id) {
                                        way_batch.push((id, way.refs().collect()));
                                    }
                                }
                                _ => {}
                            }
                        }

                        if !node_batch.is_empty() {
                            tx.send(node_batch).map_err(|err| {
                                anyhow!("Pipeline: Failed to send node batch: {err}")
                            })?;
                        }
                        if !way_batch.is_empty() {
                            let mut ws = way_store.lock().unwrap();
                            for (id, refs) in way_batch {
                                ws.insert(id, refs);
                            }
                        }
                        Ok(())
                    }
                    Ok(BlobDecode::Unknown(unknown)) => {
                        tracing::info!("Unknown blob: {}", unknown);
                        Ok(())
                    }
                    Err(error) => Err(error.into()),
                }
            })
    } else {
        // Sequential processing to preserve node ID order (for sparse mode)
        reader.try_for_each(|blob_result| -> Result<()> {
            let blob = blob_result?;
            match blob.decode() {
                Ok(BlobDecode::OsmHeader(header)) => {
                    log_sorted_header(&header, &header_logged);
                    Ok(())
                }
                Ok(BlobDecode::OsmData(block)) => {
                    data_blocks.fetch_add(1, Ordering::Relaxed);
                    let mut node_batch = Vec::new();
                    for element in block.elements() {
                        match element {
                            Element::Node(node) => {
                                node_batch.push((node.id() as u64, node.lat(), node.lon()));
                            }
                            Element::DenseNode(node) => {
                                node_batch.push((node.id() as u64, node.lat(), node.lon()));
                            }
                            Element::Way(way) if way_filter.is_some() => {
                                let id = way.id();
                                if way_filter.as_ref().unwrap().contains(&id) {
                                    let mut ws = way_store.lock().unwrap();
                                    ws.insert(id, way.refs().collect());
                                }
                            }
                            _ => {}
                        }
                    }

                    if !node_batch.is_empty() {
                        tx.send(node_batch)
                            .map_err(|err| anyhow!("Pipeline: Failed to send node batch: {err}"))?;
                    }
                    Ok(())
                }
                Ok(BlobDecode::Unknown(unknown)) => {
                    tracing::info!("Unknown blob: {}", unknown);
                    Ok(())
                }
                Err(error) => Err(error.into()),
            }
        })
    };

    drop(tx);

    let writer_join = writer.join();

    let (node_store, node_count) = match writer_join {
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

    let way_store = Arc::try_unwrap(way_store)
        .expect("way_store Arc should have single owner after decode")
        .into_inner()
        .unwrap();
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
    let (tx, rx) = bounded::<Vec<(String, FeatureRow)>>(64);
    let progress = Arc::new(ProgressCounter::new(
        label,
        CounterKind::PROCESSED_BLOCKS,
        total_blocks,
        100,
    ));

    let sinks_clone = sinks.clone();
    let writer = std::thread::spawn(move || -> Result<HashMap<String, u64>> {
        let mut match_counts: HashMap<String, u64> = HashMap::new();

        for batch in rx {
            for (table_name, row) in batch {
                if let Some(sink_handle) = sinks_clone.get(&table_name) {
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

    let processor = processor.clone();
    let process_blob = |blob: Blob| -> Result<()> {
        let block = match blob.decode() {
            Ok(BlobDecode::OsmHeader(_)) => return Ok(()),
            Ok(BlobDecode::OsmData(block)) => block,
            Ok(BlobDecode::Unknown(unknown)) => {
                tracing::info!("Unknown blob: {}", unknown);
                return Ok(());
            }
            Err(error) => return Err(error.into()),
        };

        progress.inc(1);
        #[cfg(debug_assertions)]
        crate::events::debug_panic_trigger();

        let batch = processor.process_block(block)?;
        if !batch.is_empty() {
            tx.send(batch)
                .map_err(|err| anyhow!("Pipeline: Failed to send feature batch: {err}"))?;
        }

        Ok(())
    };
    let decode_result = match &selected {
        // Workers read their own blobs.
        Some((index, ranges)) => index
            .par_blobs(ranges)
            .try_for_each(|entry| process_blob(entry?.1)),
        // One reader feeds the workers.
        None => BlobReader::from_path(input.path)
            .map_err(anyhow::Error::from)
            .and_then(|reader| {
                reader
                    .par_bridge()
                    .try_for_each(|blob_result| process_blob(blob_result?))
            }),
    };

    drop(tx);

    let writer_join = writer.join();

    let match_counts = match writer_join {
        Ok(Ok(result)) => result,
        Ok(Err(writer_err)) => {
            return if decode_result.is_err() {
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
        Arc::clone(&processor),
        sinks,
        "Pass 2/2: blocks",
    )?;
    processor.config.block_prefilter.log_extraction_stats();
    let failures = processor
        .relation_failures
        .lock()
        .map_err(|e| anyhow!("Relation statistics lock poisoned: {e}"))?;
    for (reason, count) in failures.iter() {
        tracing::warn!("Skipped {} relation(s): {}", count, reason);
    }
    Ok(counts)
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
    // On a sorted input only the node section is read. Otherwise no earlier
    // pass has read the input, so the block total is unknown.
    let sections = SectionIndex::try_build(path);
    let input = ExtractionInput {
        path,
        sections: sections.as_ref(),
        data_blocks: None,
    };
    let counts = run_pass(input, kinds, processor, sinks, "Single pass: blocks")?;
    config.block_prefilter.log_extraction_stats();
    Ok(counts)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::FiltersConfig;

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
        let blobs = BlobReader::from_path(&path).unwrap();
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
        let blobs = std::iter::empty::<osmpbf::Result<Blob>>();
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
