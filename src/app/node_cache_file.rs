//! Building a persisted node cache file (`index-nodes`) and converting with
//! one (`convert --node-cache-file`). The file format and its read-only reader
//! live in `crate::storage::persisted`.

use anyhow::{anyhow, Context, Result};
use osmpbf::BlobDecode;
use rayon::prelude::*;
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use crate::config::{CompiledConfig, RuntimeConfig};
use crate::metadata::MetadataAvailability;
use crate::pipeline::WayStore;
use crate::storage::compressed::NodeCacheBuilder;
use crate::storage::persisted::{hex, sha256_file, InputIdentity, NodeCacheInfo, NodeCacheLayout};
use crate::storage::NodeStoreReader;
use crate::utils::{CounterKind, ProgressCounter};

use super::cli::ConvertArgs;
use super::nodeblock::{collect_member_ways, DecodedBlob, NodeBlob, NodeBlobs};
use super::passes::{needs_way_store, pass0_scan_relations, pass2_process, ExtractionInput};
use super::reporting::log_sorted_header;
use super::sections::SectionIndex;
use super::sink_setup::SinkMap;

fn require_input(input: &Path) -> Result<()> {
    if !input.exists() {
        return Err(crate::failure::environment(anyhow!(
            "Input PBF file not found: {input:?}\n\
             Hint: Check the path or set COSMO_INPUT environment variable."
        )));
    }
    Ok(())
}

/// `index-nodes --verify`: the check `convert --node-cache-file` runs before
/// a job and, with `full`, a walk over the whole payload plus the SHA-256 of
/// the file. Opens both files read-only and writes nothing.
pub fn verify_node_cache(cache: &Path, input: &Path, full: bool) -> Result<NodeCacheInfo> {
    require_input(input)?;
    let store = NodeStoreReader::open_persisted(cache, input)?;
    let mut info = store
        .persisted_info()
        .cloned()
        .context("Node cache: opened store is not a persisted cache")?;
    if full {
        let digest = store
            .verify_persisted_full()
            .context("Node cache: opened store is not a persisted cache")?
            .with_context(|| format!("Node cache file {} cannot be used", cache.display()))
            .map_err(crate::failure::node_cache_unusable)?;
        info.file_sha256 = Some(digest);
    }
    Ok(info)
}

/// Build a node cache file for `input` in `layout` and publish it at `output`.
pub fn index_nodes(
    input: &Path,
    output: &Path,
    input_sha256: bool,
    layout: NodeCacheLayout,
) -> Result<NodeCacheInfo> {
    require_input(input)?;
    if output == Path::new("-") {
        return Err(crate::failure::input(anyhow!(
            "A node cache must be written to a file, not stdout"
        )));
    }
    if let (Ok(input), Ok(output)) = (input.canonicalize(), output.canonicalize()) {
        if input == output {
            return Err(crate::failure::input(anyhow!(
                "The node cache must not overwrite the input: {}",
                output.display()
            )));
        }
    }

    // Taken before the nodes are read: the identity describes the file the
    // cache is about to be built from.
    let identity = InputIdentity::of_file(input)?;
    let mut writer = NodeCacheBuilder::create(output, layout)?;

    // The whole-input digest is independent sequential I/O; run it alongside.
    let digest_thread = input_sha256.then(|| {
        let input = input.to_path_buf();
        std::thread::spawn(move || sha256_file(&input))
    });

    let sections = SectionIndex::try_build(input);
    let blobs = match sections.as_ref() {
        Some(index) => NodeBlobs::from_section(index, index.nodes())
            .context("Node cache: failed to open the node section")?,
        None => NodeBlobs::from_path(input)?,
    };

    crate::events::phase("indexing_nodes");
    let progress = ProgressCounter::new(
        "Indexing nodes",
        CounterKind::INDEXED_NODES,
        None,
        1_000_000,
    );
    write_nodes(blobs, &mut writer, &progress)?;
    progress.finish();

    let input_sha256 = match digest_thread {
        Some(thread) => Some(
            thread
                .join()
                .map_err(|_| anyhow!("Node cache: input digest thread panicked"))??,
        ),
        None => None,
    };
    // A file that changed while it was being read would yield a cache that
    // matches neither version.
    if InputIdentity::of_file(input)? != identity {
        return Err(crate::failure::environment(anyhow!(
            "Input {} changed while the node cache was being built",
            input.display()
        )));
    }
    writer.finish(identity, input_sha256)
}

/// Typical number of nodes in a block written by osmium/osmosis.
const NODE_BLOCK_CAPACITY: usize = 8_000;

/// Decode node blocks in parallel and append their nodes in file order.
fn write_nodes(
    mut blobs: NodeBlobs,
    writer: &mut NodeCacheBuilder,
    progress: &ProgressCounter,
) -> Result<()> {
    let batch_size = rayon::current_num_threads().max(1) * 8;
    loop {
        let batch: Vec<NodeBlob> = blobs
            .by_ref()
            .take(batch_size)
            .collect::<osmpbf::Result<_>>()?;
        if batch.is_empty() {
            return Ok(());
        }
        // `collect` keeps the batch order, so nodes are committed in file order.
        let decoded: Vec<Vec<(u64, i64)>> = batch
            .into_par_iter()
            .map(|blob| -> Result<_> {
                let mut entries = Vec::new();
                // Node blocks go through the minimal decoder; anything it
                // declines is decoded by osmpbf as before.
                if let NodeBlob::Raw(raw) = &blob {
                    if raw.is_data() {
                        entries.reserve(NODE_BLOCK_CAPACITY);
                        let decoded = raw.decode_nodes(false, |id, lat, lon| {
                            entries.push((id as u64, crate::storage::pack_fixed_coords(lat, lon)));
                        });
                        if decoded.is_some() {
                            return Ok(entries);
                        }
                        entries.clear();
                    }
                }
                let blob = blob.into_osmpbf()?;
                if let BlobDecode::OsmData(block) = blob.decode()? {
                    for group in block.groups() {
                        for node in group.nodes() {
                            entries.push((
                                node.id() as u64,
                                crate::storage::packed_node(node.nano_lat(), node.nano_lon()),
                            ));
                        }
                        for node in group.dense_nodes() {
                            entries.push((
                                node.id() as u64,
                                crate::storage::packed_node(node.nano_lat(), node.nano_lon()),
                            ));
                        }
                    }
                }
                Ok(entries)
            })
            .collect::<Result<_>>()?;
        for entries in decoded {
            let count = entries.len() as u64;
            writer.put_packed_batch(&entries)?;
            if count > 0 {
                progress.inc(count);
            }
        }
    }
}

/// The machine-readable description of a cache file reported by `index-nodes`.
pub fn node_cache_report(path: &Path, info: &NodeCacheInfo) -> serde_json::Value {
    serde_json::json!({
        "path": path.to_string_lossy(),
        "bytes": info.file_len,
        "format_version": info.format_version,
        "layout": info.layout(),
        "codec": info.codec(),
        "block_size": info.block_size(),
        "file_sha256": info.file_sha256.as_ref().map(|digest| hex(digest)),
        "node_count": info.node_count,
        "max_node_id": info.max_node_id,
        "input_bytes": info.input.len,
        "input_sample_digest": hex(&info.input.sample_digest),
        "input_sha256": info.input_sha256.as_ref().map(|digest| hex(digest)),
    })
}

/// Open and verify `--node-cache-file`, when given. The caller runs this
/// before creating any output, so an unusable file fails the run immediately.
pub fn open_node_cache_file(args: &ConvertArgs) -> Result<Option<NodeStoreReader>> {
    let Some(path) = args.node_cache_file.as_deref() else {
        return Ok(None);
    };
    let store = NodeStoreReader::open_persisted(path, &args.input)?;
    if let Some(info) = store.persisted_info() {
        tracing::info!(
            "Node cache: persisted file {:?} ({} nodes, max node ID {}, {:.1} GiB, read-only)",
            path,
            info.node_count,
            info.max_node_id,
            info.file_len as f64 / (1024.0 * 1024.0 * 1024.0)
        );
    }
    if args.node_cache_mode.is_some() || args.node_cache.is_some() {
        tracing::info!(
            "--node-cache-file is set: --node-cache-mode and --node-cache are ignored, no node cache is built"
        );
    }
    Ok(Some(store))
}

/// Feature extraction for ways and relations with a persisted node cache:
/// no pre-scan and no node indexing. Relation processing still needs the
/// member ways of the selected relations, read from the way section alone
/// when the input has a section index.
pub(crate) fn extract_with_node_cache(
    args: &ConvertArgs,
    config: Arc<CompiledConfig>,
    runtime: Arc<RuntimeConfig>,
    sinks: SinkMap,
    metadata_availability: Option<Arc<MetadataAvailability>>,
    node_store: NodeStoreReader,
) -> Result<HashMap<String, u64>> {
    let sections = SectionIndex::try_build(&args.input);
    if let Some(index) = sections.as_ref() {
        log_sorted_header(index.header(), &Arc::new(AtomicBool::new(false)));
    }
    let mut data_blocks = sections.as_ref().map(SectionIndex::data_blocks);

    let mut way_store = WayStore::new();
    if needs_way_store(&config) {
        tracing::info!("Pass 0: Scanning relations for member way IDs...");
        crate::events::phase("scanning_relations");
        let way_ids = pass0_scan_relations(
            &args.input,
            sections.as_ref(),
            &config,
            metadata_availability.as_deref(),
        )?;
        if !way_ids.is_empty() {
            let (ways, blocks_read) =
                collect_relation_ways(&args.input, sections.as_ref(), &way_ids)?;
            way_store = ways;
            // Without a section index that was a pass over the whole input.
            data_blocks = data_blocks.or(Some(blocks_read));
        }
        tracing::info!("Indexed {} ways for relation assembly.", way_store.len());
    }

    tracing::info!("Pass 2: Processing elements (parallel)...");
    crate::events::phase("extracting_features");
    let node_store = Arc::new(node_store);
    let counts = pass2_process(
        ExtractionInput {
            path: &args.input,
            sections: sections.as_ref(),
            data_blocks,
        },
        config,
        runtime,
        Arc::clone(&node_store),
        Arc::new(way_store),
        sinks,
        metadata_availability,
    )?;
    // A block found corrupt during a lookup answered "not found"; the output
    // would silently miss coordinates, so the run must not succeed.
    node_store.check_integrity()?;
    Ok(counts)
}

/// Node refs of the ways in `way_ids`, plus the number of data blocks read.
/// Reads only the way section when there is a section index, else the whole
/// file; nodes and relations in a block are never iterated.
fn collect_relation_ways(
    path: &Path,
    sections: Option<&SectionIndex>,
    way_ids: &HashSet<i64>,
) -> Result<(WayStore, u64)> {
    let progress = ProgressCounter::new(
        "Pass 0: relation member ways, blocks",
        CounterKind::SCANNED_WAY_BLOCKS,
        sections.map(|index| index.ways().len() as u64),
        100,
    );
    let blocks_read = AtomicU64::new(0);
    if let Some(index) = sections {
        // The same collection node indexing uses on a sorted input.
        let ways = collect_member_ways(index, way_ids, || {
            blocks_read.fetch_add(1, Ordering::Relaxed);
            progress.inc(1);
        })
        .context("Relation ways: failed to read the way section")?;
        progress.finish();
        return Ok((ways, blocks_read.into_inner()));
    }
    let blobs = NodeBlobs::from_path(path)?;

    let ways = blobs
        .par_bridge()
        .try_fold(
            || (WayStore::new(), Vec::new()),
            |(mut store, mut refs), blob| -> Result<_> {
                if let DecodedBlob::Block(block) = blob?.decode(None)? {
                    blocks_read.fetch_add(1, Ordering::Relaxed);
                    progress.inc(1);
                    for group in block.groups() {
                        for way in group.ways() {
                            let id = way.id();
                            if way_ids.contains(&id) {
                                refs.clear();
                                refs.extend(way.refs());
                                store.insert(id, &refs);
                            }
                        }
                    }
                }
                Ok((store, refs))
            },
        )
        .map(|folded| folded.map(|(store, _)| store))
        .try_reduce(WayStore::new, |mut left, right| {
            left.merge(right);
            Ok(left)
        })?;
    progress.finish();
    Ok((ways, blocks_read.into_inner()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::passes::pass1_index_nodes;
    use crate::app::sections::testpbf;
    use crate::storage::NodeStoreWriter;

    /// The cache file answers every lookup like the per-run cache, and the
    /// way-only collection finds the ways pass 1 finds, with and without a
    /// section index and with boundary blocks that mix element types.
    #[test]
    fn cache_file_and_way_collection_match_pass1() {
        let dir = tempfile::tempdir().unwrap();
        for (case, (declared, mixed)) in [(true, false), (true, true), (false, false)]
            .into_iter()
            .enumerate()
        {
            let label = format!("declared={declared} mixed={mixed}");
            let blocks = testpbf::sorted_blocks(200, 90, 30, 16, mixed);
            let file = testpbf::file(declared, &blocks);
            let path = file.path();
            let sections = SectionIndex::try_build(path);
            assert_eq!(sections.is_some(), declared, "{label}");

            let cache = dir.path().join(format!("{case}.nodecache"));
            let info = index_nodes(path, &cache, false, NodeCacheLayout::Sparse).unwrap();
            // A full verification reproduces the build's report, digest included.
            assert!(info.file_sha256.is_some(), "{label}");
            assert_eq!(
                verify_node_cache(&cache, path, true).unwrap(),
                info,
                "{label}"
            );
            assert_eq!(
                verify_node_cache(&cache, path, false).unwrap(),
                NodeCacheInfo {
                    file_sha256: None,
                    ..info.clone()
                },
                "{label}"
            );
            assert_eq!(info.node_count, 200, "{label}");
            let persisted = NodeStoreReader::open_persisted(&cache, path).unwrap();

            let way_ids: HashSet<i64> = (1..=31).collect();
            let reference = pass1_index_nodes(
                path,
                sections.as_ref(),
                NodeStoreWriter::new_sparse().unwrap(),
                false,
                Some(Arc::new(way_ids.clone())),
                None,
            )
            .unwrap();
            let (ways, blocks_read) =
                collect_relation_ways(path, sections.as_ref(), &way_ids).unwrap();
            assert_eq!(ways, reference.way_store, "{label}");
            assert_eq!(ways.len(), 31, "{label}");
            match sections.as_ref() {
                Some(index) => assert_eq!(blocks_read, index.ways().len() as u64, "{label}"),
                None => assert_eq!(blocks_read, reference.data_blocks, "{label}"),
            }

            let reference_nodes = reference.node_store.finalize().unwrap();
            for id in 0..=201u64 {
                assert_eq!(persisted.get(id), reference_nodes.get(id), "{label} {id}");
            }
            assert!(persisted.get(200).is_some(), "{label}");
        }
    }

    #[test]
    fn index_nodes_refuses_to_overwrite_its_input() {
        let blocks = testpbf::sorted_blocks(20, 9, 3, 16, false);
        let file = testpbf::file(true, &blocks);
        let before = std::fs::read(file.path()).unwrap();
        let error =
            index_nodes(file.path(), file.path(), false, NodeCacheLayout::Sparse).unwrap_err();
        assert!(format!("{error:#}").contains("must not overwrite the input"));
        assert_eq!(std::fs::read(file.path()).unwrap(), before);
    }
}
