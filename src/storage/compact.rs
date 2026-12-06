//! The per-run `compact` node cache: the compressed block layout of the
//! persisted cache file ([`super::compressed`], frame-of-reference codec,
//! blocks of 64 nodes) in a temporary file that lives as long as its reader.
//!
//! It takes the place of the sparse cache for sorted inputs: the same input
//! rules, the same answers, about a third of the bytes on disk and in the
//! page cache. Nothing identifies the input and nothing is persisted; the
//! 4096-byte header slot of the file format stays zero.
//!
//! # Input rules
//!
//! - Node IDs must not decrease, as for sparse; the first node that does
//!   fails the indexing pass as an `input` failure.
//! - A node ID that repeats is tolerated, as it is by sparse, and the **last**
//!   occurrence wins. The block layout cannot store an ID twice, so one has
//!   to be chosen. Sparse stores both and answers with whichever its binary
//!   search meets first: a function of the entry's position and the total
//!   node count, neither the first nor the last consistently, so there is no
//!   sparse behaviour to reproduce. "Last wins" is what the memory mode does
//!   and what a sequentially written dense cache does.

use anyhow::{anyhow, Context, Result};
use memmap2::Mmap;
use std::io::{BufWriter, Write};
use tempfile::NamedTempFile;

use super::compressed::{
    pack_fixed, unpack_fixed, BlockWriter, Codec, CompressedReader, EncodedBlocks,
    DEFAULT_BLOCK_SIZE,
};
use super::persisted::HEADER_LEN;
use super::{unpack_coords, NodePutError};
use crate::failure;

pub(super) struct CompactNodeStoreWriter {
    blocks: BlockWriter,
}

pub(super) struct CompactNodeStoreReader {
    mmap: Mmap,
    reader: CompressedReader,
    /// The file is deleted when this is dropped.
    _temp_file: NamedTempFile,
}

impl CompactNodeStoreWriter {
    /// Both temporary files go to the default temporary directory (`TMPDIR`),
    /// like the sparse cache.
    pub(super) fn new() -> Result<Self> {
        let temp_file = NamedTempFile::new()
            .context("NodeStore: Failed to create temporary compact cache file")?;
        let index = tempfile::tempfile()
            .context("NodeStore: Failed to create temporary compact cache index file")?;
        let mut data = BufWriter::with_capacity(1 << 20, temp_file);
        // The header slot of the file format; this file needs no header.
        data.write_all(&[0u8; HEADER_LEN])
            .context("NodeStore: Failed to write compact cache file")?;
        Ok(Self {
            blocks: BlockWriter::new(data, index, Codec::For, DEFAULT_BLOCK_SIZE),
        })
    }

    /// [`Self::put_packed_batch`] for `(id, lat, lon)` in degrees.
    #[cfg(test)]
    pub(super) fn put_batch(&mut self, nodes: &[(u64, f64, f64)]) -> Result<(), NodePutError> {
        let packed: Vec<(u64, i64)> = nodes
            .iter()
            .map(|&(id, lat, lon)| (id, super::pack_coords(lat, lon)))
            .collect();
        self.put_packed_batch(&packed)
    }

    /// Append a run of `(id, packed coordinates)` nodes. Stops at the first
    /// node whose ID is below its predecessor's; an equal ID replaces its
    /// predecessor.
    pub(super) fn put_packed_batch(&mut self, nodes: &[(u64, i64)]) -> Result<(), NodePutError> {
        for &(id, packed) in nodes {
            let (lon, lat) = unpack_fixed(packed);
            match self.blocks.last_id() {
                Some(last) if id < last => {
                    return Err(NodePutError {
                        id,
                        error: failure::input(anyhow!(
                            "NodeStore: Node IDs are out of order for compact cache; run `osmium sort` to sort by type then id"
                        )),
                    });
                }
                Some(last) if id == last => self.blocks.replace_last(lon, lat),
                _ => self
                    .blocks
                    .push(id, lon, lat)
                    .map_err(|error| NodePutError { id, error })?,
            }
        }
        Ok(())
    }

    /// Number of pending nodes modulo the block size: what
    /// [`encode_blocks`] needs to know to cut a batch into this writer's
    /// blocks.
    pub(super) fn phase(&self) -> usize {
        self.blocks.pending() % DEFAULT_BLOCK_SIZE as usize
    }

    /// [`Self::put_packed_batch`] for a batch whose whole blocks were
    /// encoded ahead by [`encode_blocks`]. The blocks are appended as they
    /// are when they are the blocks this writer would cut (it has the
    /// number of nodes pending that the encoder assumed, and the batch
    /// continues above the last node); otherwise `encoded` is ignored. The
    /// file is the same either way.
    pub(super) fn put_encoded_batch(
        &mut self,
        nodes: &[(u64, i64)],
        encoded: &EncodedBlocks,
    ) -> Result<(), NodePutError> {
        let continues = match (nodes.first(), self.blocks.last_id()) {
            (Some(&(first, _)), Some(last)) => first > last,
            (Some(_), None) => true,
            (None, _) => false,
        };
        let whole = encoded.head + encoded.nodes();
        if !continues
            || encoded.phase != self.phase()
            || !self.blocks.takes(encoded)
            || whole >= nodes.len()
        {
            return self.put_packed_batch(nodes);
        }
        self.put_packed_batch(&nodes[..encoded.head])?;
        self.blocks
            .append_encoded(encoded)
            .map_err(|error| NodePutError {
                id: nodes[encoded.head].0,
                error,
            })?;
        self.put_packed_batch(&nodes[whole..])
    }

    pub(super) fn finalize(self) -> Result<CompactNodeStoreReader> {
        let written = self.blocks.finish()?;
        let temp_file = written
            .file
            .into_inner()
            .map_err(|error| error.into_error())
            .context("NodeStore: Failed to flush compact cache file")?;
        // SAFETY: the file is owned by this process through `temp_file`, which
        // the reader keeps for as long as the mapping; nothing writes to it
        // after this point and no other process knows it.
        let mmap = unsafe {
            Mmap::map(temp_file.as_file()).context("NodeStore: Failed to map compact cache file")?
        };
        if mmap.len() as u64 != HEADER_LEN as u64 + written.geometry.payload_len() {
            return Err(failure::environment(anyhow!(
                "NodeStore: Compact cache file is {} bytes, expected {}",
                mmap.len(),
                HEADER_LEN as u64 + written.geometry.payload_len()
            )));
        }
        let reader = CompressedReader::open(
            &mmap,
            &written.geometry,
            written.node_count,
            written.max_node_id,
        )
        .context("NodeStore: The compact cache file just written cannot be read back")
        .map_err(failure::environment)?;
        Ok(CompactNodeStoreReader {
            mmap,
            reader,
            _temp_file: temp_file,
        })
    }
}

impl CompactNodeStoreReader {
    /// The plain lookup: the reference that the hinted lookup must match.
    #[cfg(test)]
    pub(super) fn get(&self, id: u64) -> Option<(f64, f64)> {
        self.reader
            .get(&self.mmap, id)
            .map(|(lon, lat)| unpack_coords(pack_fixed(lon, lat)))
    }

    /// [`Self::get`], reusing the block of the caller's previous lookup.
    #[inline]
    pub(super) fn get_hinted(
        &self,
        id: u64,
        hint: &mut Option<super::compressed::BlockHint>,
    ) -> Option<(f64, f64)> {
        self.reader
            .get_hinted(&self.mmap, id, hint)
            .map(|(lon, lat)| unpack_coords(pack_fixed(lon, lat)))
    }

    /// An error if a lookup met a block that contradicts the block index
    /// (such a lookup answered "not found"). This process wrote the file
    /// moments ago, so that is a storage fault or a bug, not a bad input.
    pub(super) fn check_integrity(&self) -> Result<()> {
        if self.reader.is_corrupt() {
            return Err(failure::environment(anyhow!(
                "NodeStore: The temporary compact node cache was found corrupt while it was read back, so node coordinates may be missing from the output; this points at a storage fault under the temporary directory"
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::failure::{classify, FailureClass};
    use crate::storage::NodeStoreWriter;

    /// Sorted nodes with gaps; `repeat_every` > 0 repeats an ID now and then
    /// with different coordinates.
    fn nodes(count: usize, repeat_every: usize) -> Vec<(u64, f64, f64)> {
        let mut state = 0x9E37_79B9_7F4A_7C15u64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let mut id = 1_000u64;
        (0..count)
            .map(|k| {
                if repeat_every == 0 || k % repeat_every != repeat_every - 1 {
                    id += if next() % 10 < 8 {
                        1
                    } else {
                        1 + next() % 5_000
                    };
                }
                let lat = (next() % 1_800_000_000) as f64 / 1e7 - 90.0;
                let lon = (next() % 3_600_000_000) as f64 / 1e7 - 180.0;
                (id, lat, lon)
            })
            .collect()
    }

    fn filled(
        mut writer: NodeStoreWriter,
        nodes: &[(u64, f64, f64)],
        batch: usize,
    ) -> NodeStoreWriter {
        for run in nodes.chunks(batch) {
            assert!(writer.put_batch(run).is_ok());
        }
        writer
    }

    fn bits(found: Option<(f64, f64)>) -> Option<(u64, u64)> {
        found.map(|(lon, lat)| (lon.to_bits(), lat.to_bits()))
    }

    #[test]
    fn compact_answers_exactly_like_sparse() {
        for count in [0usize, 1, 63, 64, 65, 20_000] {
            let nodes = nodes(count, 0);
            for batch in [1usize, 7, 64, 8_000] {
                let sparse = filled(NodeStoreWriter::new_sparse().unwrap(), &nodes, batch)
                    .finalize()
                    .unwrap();
                let compact = filled(NodeStoreWriter::new_compact().unwrap(), &nodes, batch)
                    .finalize()
                    .unwrap();
                let probes = nodes
                    .iter()
                    .flat_map(|&(id, _, _)| [id - 1, id, id + 1])
                    .chain([0, 999, u64::MAX]);
                for id in probes {
                    assert_eq!(
                        bits(compact.get(id)),
                        bits(sparse.get(id)),
                        "{count} nodes, batches of {batch}, node {id}"
                    );
                }
                compact.check_integrity().unwrap();
            }
        }
    }

    #[test]
    fn a_repeated_id_keeps_its_last_coordinates_wherever_it_falls() {
        // Repeats land on every position of a 64-node block over time,
        // including its last slot, and on batch boundaries.
        for repeat_every in [2usize, 3, 5, 64, 65] {
            let nodes = nodes(5_000, repeat_every);
            for batch in [1usize, 2, 64, 1_000] {
                // Memory mode is "last write wins" by construction.
                let memory = filled(NodeStoreWriter::new_memory(), &nodes, batch)
                    .finalize()
                    .unwrap();
                let compact = filled(NodeStoreWriter::new_compact().unwrap(), &nodes, batch)
                    .finalize()
                    .unwrap();
                for &(id, _, _) in &nodes {
                    for probe in [id - 1, id, id + 1] {
                        assert_eq!(
                            bits(compact.get(probe)),
                            bits(memory.get(probe)),
                            "repeat every {repeat_every}, batches of {batch}, node {probe}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn a_descending_id_is_an_input_failure_naming_the_node() {
        let mut writer = NodeStoreWriter::new_compact().unwrap();
        assert!(writer.put_batch(&[(5, 1.0, 2.0), (9, 1.0, 2.0)]).is_ok());
        let Err(failed) = writer.put_batch(&[(9, 3.0, 4.0), (10, 1.0, 2.0), (8, 1.0, 2.0)]) else {
            panic!("a descending ID must fail");
        };
        assert_eq!(failed.id, 8);
        assert_eq!(classify(&failed.error), FailureClass::Input);
        assert!(format!("{:#}", failed.error).contains("out of order for compact cache"));
    }

    #[test]
    fn the_file_lives_as_long_as_the_reader_and_damage_is_an_environment_failure() {
        let nodes = nodes(10_000, 0);
        let mut writer = CompactNodeStoreWriter::new().unwrap();
        assert!(writer.put_batch(&nodes).is_ok());
        let reader = writer.finalize().unwrap();
        let path = reader._temp_file.path().to_path_buf();
        // Random coordinates do not compress; the IDs alone bring this far
        // below the 16 bytes per node of sparse.
        let len = std::fs::metadata(&path).unwrap().len();
        assert!(len < nodes.len() as u64 * 16, "{len}");
        assert!(reader.get(nodes[5].0).is_some());
        reader.check_integrity().unwrap();

        // Overwrite the first blocks behind the reader's back.
        {
            use std::io::{Seek, SeekFrom};
            let mut file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            file.seek(SeekFrom::Start(HEADER_LEN as u64)).unwrap();
            file.write_all(&[0xFF; 2048]).unwrap();
        }
        for &(id, _, _) in &nodes[..200] {
            let _ = reader.get(id);
        }
        let error = reader.check_integrity().unwrap_err();
        assert_eq!(classify(&error), FailureClass::Environment);
        assert_eq!(failure::code(&error), None);
        let message = format!("{error:#}");
        assert!(
            message.contains("temporary compact node cache"),
            "{message}"
        );
        assert!(!message.contains("node-cache-file") && !message.contains("index-nodes"));

        drop(reader);
        assert!(!path.exists());
    }

    /// The cache file written from `nodes` in batches of `batch` nodes.
    /// `phase_for` gives, per batch, the phase its blocks are encoded for
    /// from the writer's actual phase; `None` leaves the batch unencoded.
    fn file_bytes(
        nodes: &[(u64, i64)],
        batch: usize,
        phase_for: impl Fn(usize, usize) -> Option<usize>,
    ) -> (Vec<u8>, usize) {
        let mut writer = CompactNodeStoreWriter::new().unwrap();
        let mut encoded_batches = 0;
        for (number, run) in nodes.chunks(batch).enumerate() {
            let encoded = phase_for(number, writer.phase())
                .and_then(|phase| crate::storage::encode_node_blocks(run, phase));
            encoded_batches += usize::from(encoded.is_some());
            let put = match &encoded {
                Some(encoded) => writer.put_encoded_batch(run, encoded),
                None => writer.put_packed_batch(run),
            };
            assert!(put.is_ok());
        }
        let reader = writer.finalize().unwrap();
        reader.check_integrity().unwrap();
        (reader.mmap.to_vec(), encoded_batches)
    }

    #[test]
    fn blocks_encoded_ahead_give_the_same_file() {
        for repeat_every in [0, 97] {
            let nodes: Vec<(u64, i64)> = nodes(20_011, repeat_every)
                .into_iter()
                .map(|(id, lat, lon)| (id, crate::storage::pack_coords(lat, lon)))
                .collect();
            let (plain, _) = file_bytes(&nodes, 8_000, |_, _| None);
            // Batches of whole blocks, of ragged sizes, smaller than a block,
            // and of one node.
            for batch in [8_000, 6_400, 64, 1_000, 257, 129, 65, 63, 1] {
                // Encoded for the phase the writer is in.
                let (exact, encoded) = file_bytes(&nodes, batch, |_, phase| Some(phase));
                assert!(exact == plain, "batch {batch}, repeats {repeat_every}");
                if repeat_every == 0 && batch > 128 {
                    assert!(encoded >= nodes.len() / batch, "batch {batch}");
                }
                // Encoded for a phase the writer is not always in: those
                // batches are written as if they had not been encoded.
                let (guessed, _) = file_bytes(&nodes, batch, |number, phase| {
                    Some(if number % 3 == 0 {
                        phase
                    } else {
                        (number * 7) % 64
                    })
                });
                assert!(guessed == plain, "batch {batch}, repeats {repeat_every}");
            }
        }
    }

    #[test]
    fn a_batch_encoded_ahead_obeys_the_input_rules() {
        let sorted: Vec<(u64, i64)> = (0..300u64).map(|k| (10 + 2 * k, k as i64)).collect();

        // Not strictly increasing inside: nothing is encoded.
        let mut repeated = sorted.clone();
        repeated[150].0 = repeated[149].0;
        assert!(crate::storage::encode_node_blocks(&repeated, 0).is_none());
        // No whole block besides the node that stays with the writer.
        assert!(crate::storage::encode_node_blocks(&sorted[..64], 0).is_none());
        assert!(crate::storage::encode_node_blocks(&sorted[..65], 0).is_some());
        assert!(crate::storage::encode_node_blocks(&sorted[..65], 63).is_none());
        assert!(crate::storage::encode_node_blocks(&sorted, 64).is_none());

        // A batch that starts at the last node replaces it; one that starts
        // below it fails, exactly as when it was not encoded.
        let encoded = crate::storage::encode_node_blocks(&sorted, 1).unwrap();
        let mut writer = CompactNodeStoreWriter::new().unwrap();
        assert!(writer.put_packed_batch(&[(10, 77)]).is_ok());
        assert!(writer.put_encoded_batch(&sorted, &encoded).is_ok());
        let reader = writer.finalize().unwrap();
        assert_eq!(reader.reader.get(&reader.mmap, 10), Some(unpack_fixed(0)));
        assert_eq!(
            reader.reader.get(&reader.mmap, 608),
            Some(unpack_fixed(299))
        );

        let mut writer = CompactNodeStoreWriter::new().unwrap();
        assert!(writer.put_packed_batch(&[(11, 77)]).is_ok());
        let failed = writer.put_encoded_batch(&sorted, &encoded).err().unwrap();
        assert_eq!(failed.id, 10);
        assert_eq!(classify(&failed.error), FailureClass::Input);
    }
}
