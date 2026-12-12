use anyhow::{Context, Result};
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::path::Path;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum InputFormat {
    Pbf,
    Mosaic,
}

impl InputFormat {
    pub fn detect(path: &Path) -> Result<Self> {
        if path
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("mosaic"))
        {
            return Ok(Self::Mosaic);
        }

        let inspect = || -> io::Result<Self> {
            const MAGIC: &[u8; 8] = b"\x89MOSAIC\n";
            const SECOND_SUPERBLOCK: u64 = 4096;
            let mut input = File::open(path)?;
            let mut magic = [0; MAGIC.len()];
            for offset in [0, SECOND_SUPERBLOCK] {
                input.seek(SeekFrom::Start(offset))?;
                match input.read_exact(&mut magic) {
                    Ok(()) if &magic == MAGIC => return Ok(Self::Mosaic),
                    Ok(()) => {}
                    Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => break,
                    Err(error) => return Err(error),
                }
            }
            Ok(Self::Pbf)
        };

        inspect().with_context(|| format!("Inspect input {}", path.display()))
    }
}

#[cfg(unix)]
pub use native::MosaicInput;

#[cfg(unix)]
mod native {
    use std::collections::{BTreeMap, HashMap};
    use std::os::unix::fs::MetadataExt;
    use std::sync::Mutex;

    use anyhow::{anyhow, Context, Result};
    use mosaic::batch::Batch;
    use mosaic::block::{Decoder, M_GEOM, M_META, M_NT, M_NU, M_R, M_REFS, M_TAGS, M_W};
    use mosaic::store::Store;
    use mosaic::tile::Tile;
    use rayon::prelude::*;

    use crate::config::{ClosedWayMode, CompiledConfig, RuntimeConfig};
    use crate::failure;
    use crate::metadata::MetadataAvailability;
    use crate::pipeline::mosaic::{process_batch, MemberWayReader};
    use crate::utils::{CounterKind, ProgressCounter};

    use super::super::reporting::user_metadata_warning;
    use super::super::sink_setup::SinkMap;
    use super::super::sink_writer::SinkWriter;
    use std::io;
    use std::path::Path;

    pub struct MosaicInput(Store);

    impl MosaicInput {
        pub fn open<'a>(path: &Path, outputs: impl Iterator<Item = &'a Path>) -> Result<Self> {
            // Detect aliases, including hard links, before a sink can truncate
            // the file that the reader is about to map.
            let metadata = std::fs::metadata(path)?;
            for output in outputs {
                if std::fs::metadata(output).is_ok_and(|candidate| {
                    candidate.dev() == metadata.dev() && candidate.ino() == metadata.ino()
                }) {
                    return Err(failure::input(anyhow!(
                        "CLI: the output must not overwrite the Mosaic input: {}",
                        output.display()
                    )));
                }
            }
            Store::open(path, false)
                .map(Self)
                .with_context(|| format!("Open Mosaic input {}", path.display()))
                .map_err(read_failure)
        }

        pub fn convert(
            self,
            config: &CompiledConfig,
            runtime: &RuntimeConfig,
            sinks: SinkMap,
        ) -> Result<HashMap<String, u64>> {
            crate::events::phase("extracting_features");
            let store = self.0;
            let with_metadata = store.sb.has_metadata();
            let mask = read_mask(config, with_metadata);
            let mut blocks = store
                .dir
                .iter()
                .context("Read Mosaic directory")
                .map_err(read_failure)?;
            let usage = config.user_metadata_references();
            let availability = (usage.user_name || usage.uid).then(MetadataAvailability::default);
            let relation_failures = Mutex::new(BTreeMap::<_, u64>::new());
            let writer = SinkWriter::spawn(sinks, "Mosaic extraction")?;
            // A self-intersecting closed way can have a signed-area centroid
            // outside its inputs' envelope. Such a table needs the full scan.
            let needs_closed_centroids = config.tables.values().any(|table| {
                let closed = &table.geometry.closed_way;
                closed.enabled() && matches!(closed.mode(), ClosedWayMode::Centroid)
            });
            if !needs_closed_centroids {
                blocks.retain(|(tile, _)| intersects(*tile, runtime.bbox));
            }
            let progress = ProgressCounter::new(
                "Mosaic extraction",
                CounterKind::PROCESSED_BLOCKS,
                Some(blocks.len() as u64),
                100,
            );
            let results = blocks
                .into_iter()
                .enumerate()
                .par_bridge()
                .try_for_each_init(
                    || (Decoder::new(), Batch::new(), MemberWayReader::new(&store)),
                    |(decoder, batch, way_refs), (sequence, (tile, extent))| {
                        writer.sender().commit_block(sequence as u64, || {
                            let decoder = decoder.as_mut().map_err(|error| anyhow!("{error:#}"))?;
                            batch.clear();
                            (|| -> Result<()> {
                                decoder.decode(&store.block(tile, extent)?, mask, batch)?;
                                Ok(())
                            })()
                            .with_context(|| {
                                format!("Decode Mosaic block {tile:?} at {}", extent.off)
                            })
                            .map_err(read_failure)?;
                            progress.inc(1);
                            let (rows, problems) = process_batch(
                                batch,
                                config,
                                runtime,
                                with_metadata,
                                availability.as_ref(),
                                way_refs,
                            )
                            .map_err(read_failure)?;
                            if !problems.is_empty() {
                                let mut failures = relation_failures.lock().map_err(|e| {
                                    anyhow!("Relation statistics lock poisoned: {e}")
                                })?;
                                for (problem, count) in problems {
                                    *failures.entry(problem).or_default() += count;
                                }
                            }
                            Ok(rows)
                        })
                    },
                );
            let counts = writer.finish(results.is_err())?;
            results?;

            // A read without a pin is only usable if the generation did not
            // change. Check before main finalizes sinks or reports success.
            store
                .finish_read()
                .context("Finish Mosaic snapshot")
                .map_err(failure::environment)?;
            progress.finish();

            if let Some(warning) = availability
                .as_ref()
                .and_then(|availability| user_metadata_warning(usage, availability.snapshot()))
            {
                tracing::warn!("{warning}");
            }
            for (problem, count) in relation_failures
                .into_inner()
                .map_err(|e| anyhow!("Relation statistics lock poisoned: {e}"))?
            {
                tracing::warn!("Skipped {} relation(s): {}", count, problem);
            }
            if let Some(summary) = runtime
                .missing_nodes
                .snapshot()
                .summary(runtime.missing_node_policy)
            {
                tracing::warn!("{summary}");
            }
            Ok(counts)
        }
    }

    fn read_mask(config: &CompiledConfig, has_metadata: bool) -> u32 {
        let mut mask = M_TAGS;
        for table in config.tables.values() {
            if table.geometry.node {
                mask |= M_NT;
                if table.may_match_untagged {
                    mask |= M_NU;
                }
            }
            if table.geometry.processes_ways() {
                mask |= M_W | M_REFS | M_GEOM;
            }
            if table.geometry.relation {
                mask |= M_R | M_GEOM;
            }
        }
        if has_metadata {
            mask |= M_META;
        }
        mask
    }

    fn read_failure(error: anyhow::Error) -> anyhow::Error {
        if error.downcast_ref::<io::Error>().is_some_and(|error| {
            !matches!(
                error.kind(),
                io::ErrorKind::InvalidData | io::ErrorKind::UnexpectedEof
            )
        }) {
            failure::environment(error)
        } else {
            failure::input(error)
        }
    }

    fn intersects(tile: Tile, bbox: Option<[f64; 4]>) -> bool {
        let Some([west, south, east, north]) = bbox else {
            return true;
        };
        if !tile.is_spatial() {
            return true;
        }
        // Bounds are inclusive in the same fixed-point units as coordinates.
        // Round the query outwards before discarding disjoint blocks.
        let (x0, y0, x1, y1) = tile.loose_bounds();
        let (x0, x1) = (x0 as i64 - 1_800_000_000, x1 as i64 - 1_800_000_000);
        let (y0, y1) = (y0 as i64 - 900_000_000, y1 as i64 - 900_000_000);
        x0 <= (east * 1e7).ceil() as i64
            && x1 >= (west * 1e7).floor() as i64
            && y0 <= (north * 1e7).ceil() as i64
            && y1 >= (south * 1e7).floor() as i64
    }
}
