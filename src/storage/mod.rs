use anyhow::{anyhow, Context, Result};
use memmap2::{Mmap, MmapMut, MmapOptions};
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::hash::{BuildHasherDefault, Hasher};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use tempfile::{Builder as TempFileBuilder, NamedTempFile};

// 8 bytes per node: 4 bytes lon (i32), 4 bytes lat (i32)
// Stored as fixed precision integers (deg * 10^7)
const NODE_SIZE: usize = 8;
// 16 bytes per entry: 8 bytes node id (u64), 8 bytes packed coords (i64)
const SPARSE_ENTRY_SIZE: usize = 16;
const SCALE_FACTOR: f64 = 10_000_000.0;

/// Degrees for a coordinate in the PBF's integer nanodegrees
/// (`offset + granularity * raw`).
///
/// One correctly rounded division of two exactly represented numbers, so the
/// result is the `f64` nearest to the decimal value. For a multiple of 100
/// nanodegrees (every coordinate at the default granularity) it has the same
/// bits as [`fixed_to_degrees`] of that coordinate, which is what a node
/// cache returns: a node gets the same `f64` as a point feature and as a way
/// vertex. Multiplying by `1e-9` instead is off by one bit for about 40% of
/// coordinates.
#[inline(always)]
pub fn nanodegrees_to_degrees(nano: i64) -> f64 {
    nano as f64 / 1e9
}

/// The node caches' fixed-point value (units of 1e-7 degrees) nearest to
/// `degrees`, halves away from zero. Only for callers that have nothing but
/// an `f64`: the passes that fill a cache from a PBF convert the file's
/// integers with [`nanodegrees_to_fixed`] and never go through `f64`.
///
/// The product is not exactly an integer even for a coordinate on the 1e-7
/// grid, so truncating it would be off by one for a part of them. Adding a
/// half and truncating is a single addition on every target (`f64::round` is
/// a library call on x86-64); it differs from true rounding only for a
/// product within one bit below a half, which is then one bit from a tie.
#[cfg(test)]
#[inline(always)]
fn degrees_to_fixed(degrees: f64) -> i32 {
    let scaled = degrees * SCALE_FACTOR;
    (scaled + 0.5f64.copysign(scaled)) as i32
}

/// Degrees for a node cache fixed-point value; see [`nanodegrees_to_degrees`].
#[inline(always)]
fn fixed_to_degrees(fixed: i32) -> f64 {
    fixed as f64 / SCALE_FACTOR
}

/// The node caches' fixed-point value (units of 1e-7 degrees) nearest to a
/// coordinate in integer nanodegrees, in integer arithmetic. A tie (a value
/// ending in 50 nanodegrees) goes away from zero: 250 becomes 3, -250
/// becomes -3. A value outside what the caches can hold (no valid
/// coordinate comes near) saturates.
#[inline]
pub fn nanodegrees_to_fixed(nano: i64) -> i32 {
    let half = if nano < 0 { -50 } else { 50 };
    saturate_fixed(nano.saturating_add(half) / 100)
}

/// `fixed` as the caches store it; see [`nanodegrees_to_fixed`].
#[inline(always)]
pub fn saturate_fixed(fixed: i64) -> i32 {
    fixed.clamp(i32::MIN as i64, i32::MAX as i64) as i32
}

/// A node's fixed-point coordinates as one cache entry value: what
/// [`NodeStoreWriter::put_packed_batch`] and the persisted cache take.
#[inline(always)]
pub fn pack_fixed_coords(lat_fixed: i32, lon_fixed: i32) -> i64 {
    ((lon_fixed as i64) << 32) | ((lat_fixed as i64) & 0xFFFFFFFF)
}

/// Whether a block with these `granularity`, `lat_offset` and `lon_offset`
/// can hold a coordinate that is not a multiple of 1e-7 degrees.
#[inline]
pub fn block_is_finer_than_cache(granularity: i64, lat_offset: i64, lon_offset: i64) -> bool {
    granularity % 100 != 0 || lat_offset % 100 != 0 || lon_offset % 100 != 0
}

/// Say, once per run, that the input has coordinates the node caches cannot
/// hold exactly. Called per block (or per node on the `osmpbf` fallback
/// paths), never on the path of a default-granularity block.
#[cold]
pub fn warn_finer_than_cache() {
    static WARNED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    if !WARNED.swap(true, Ordering::Relaxed) {
        tracing::warn!(
            "The input has node coordinates finer than 1e-7 degrees (a block granularity or \
             offset that is not a multiple of 100 nanodegrees): coordinates finer than 1e-7 \
             degrees are rounded for way and relation geometry. Point features keep the \
             full precision."
        );
    }
}

/// The cache entry value for a node read through `osmpbf` (the paths taken
/// when the minimal decoder declines a block), from its integer nanodegrees.
#[inline]
pub fn packed_node(nano_lat: i64, nano_lon: i64) -> i64 {
    if nano_lat % 100 != 0 || nano_lon % 100 != 0 {
        warn_finer_than_cache();
    }
    pack_fixed_coords(
        nanodegrees_to_fixed(nano_lat),
        nanodegrees_to_fixed(nano_lon),
    )
}

const DENSE_TEMP_PREFIX: &str = "cosmo-dense-node-cache-";

mod compact;
pub mod compressed;
#[cfg(test)]
mod compressed_realdata;
#[cfg(test)]
mod lookup_tests;
pub mod persisted;

// Dense cache layout
// ------------------
// The dense cache is a logical array of `NODE_SIZE`-byte slots indexed by
// node ID, cut into blocks of `DENSE_BLOCK_NODES` consecutive IDs. Only
// blocks that receive at least one node are stored: they are appended to the
// cache file in the order they are first touched, and an in-memory table maps
// block number -> position in the file.
//
// Storing the flat array as a sparse file written through a shared mapping
// is much slower and larger: it costs one page fault per touched page of a
// file hole (hundreds of microseconds each on APFS when the pages are
// scattered) and allocates a whole VM page for every page holding a single
// node, which for an extract is most of them, because the node IDs of an
// extract come in short runs scattered over the whole ID space.
//
// The file has no header and the block table is not persisted: the cache
// lives for one run. A versioned header would go in front of block 0 (a fixed
// data offset added in `DenseNodeStoreWriter::block_offset` and
// `DenseNodeStoreReader::get`), a persisted block table after the last block,
// and a read-only open path would rebuild `DenseNodeStoreReader` from those.
const DENSE_BLOCK_SHIFT: u32 = 8;
const DENSE_BLOCK_NODES: u64 = 1 << DENSE_BLOCK_SHIFT;
const DENSE_BLOCK_BYTES: usize = (DENSE_BLOCK_NODES as usize) * NODE_SIZE;
/// Slot content of a node that was never stored: lon and lat both `i32::MIN`,
/// which is -214.7 degrees and so not a coordinate. Every block is created
/// filled with it, and blocks are always written whole, so the file has no
/// holes that would read as zeroes; a node stored at lat 0, lon 0 is all
/// zero bytes and stays distinct. (A node whose coordinates are both below
/// -214.7 degrees saturates to this value and reads as missing.)
const DENSE_EMPTY_NODE: [u8; NODE_SIZE] = [0, 0, 0, 0x80, 0, 0, 0, 0x80];
const DENSE_EMPTY_BLOCK: [u8; DENSE_BLOCK_BYTES] = {
    let mut block = [0u8; DENSE_BLOCK_BYTES];
    let mut i = 0;
    while i < DENSE_BLOCK_BYTES {
        block[i] = DENSE_EMPTY_NODE[i % NODE_SIZE];
        i += 1;
    }
    block
};
/// Number of most recently allocated blocks kept in memory by the writer
/// (32 MiB). Sized to cover the reordering of a parallel decode of sorted
/// input, so that blocks reach the file as large sequential writes.
const DENSE_WINDOW_BLOCKS: usize = 16 * 1024;

pub struct NodeStoreWriter {
    inner: NodeStoreWriterImpl,
}

pub struct NodeStoreReader {
    inner: NodeStoreReaderImpl,
}

enum NodeStoreWriterImpl {
    Sparse(SparseNodeStoreWriter),
    Compact(Box<compact::CompactNodeStoreWriter>),
    Dense(DenseNodeStoreWriter),
    Memory(MemoryNodeStore),
}

enum NodeStoreReaderImpl {
    Sparse(SparseNodeStoreReader),
    Compact(compact::CompactNodeStoreReader),
    Dense(DenseNodeStoreReader),
    Memory(MemoryNodeStore),
    Persisted(persisted::PersistedNodeStore),
    Subset(SubsetNodeStore),
}

/// Coordinates of an explicit, fixed set of nodes: 16 bytes and one bit per
/// node, allocated once. Lookups return exactly what the cache of a full
/// indexing pass returns for those nodes.
///
/// Create it from the sorted, distinct IDs that will be looked up, fill it
/// with [`SubsetNodeStore::put_at`] (from any number of threads), then turn
/// it into a reader with [`SubsetNodeStore::into_reader`].
pub struct SubsetNodeStore {
    ids: Vec<u64>,
    /// Packed `(lon, lat)` of `ids[i]`, in the fixed precision of the other
    /// stores; meaningful only where `present` is set.
    coords: Vec<AtomicU64>,
    present: Vec<AtomicU64>,
}

impl SubsetNodeStore {
    /// `ids` must be sorted and distinct.
    pub fn new(ids: Vec<u64>) -> Self {
        debug_assert!(ids.windows(2).all(|pair| pair[0] < pair[1]));
        let coords = std::iter::repeat_with(|| AtomicU64::new(0))
            .take(ids.len())
            .collect();
        let present = std::iter::repeat_with(|| AtomicU64::new(0))
            .take(ids.len().div_ceil(64))
            .collect();
        Self {
            ids,
            coords,
            present,
        }
    }

    /// The IDs this store has a slot for; slot `i` belongs to `ids()[i]`.
    pub fn ids(&self) -> &[u64] {
        &self.ids
    }

    /// Store the coordinates of the node in `slot`. Returns whether the slot
    /// was empty before.
    #[cfg(test)]
    pub fn put_at(&self, slot: usize, lat: f64, lon: f64) -> bool {
        self.put_packed_at(slot, pack_coords(lat, lon))
    }

    /// [`Self::put_at`] for coordinates already packed with
    /// [`pack_fixed_coords`].
    pub fn put_packed_at(&self, slot: usize, packed: i64) -> bool {
        self.coords[slot].store(packed as u64, Ordering::Relaxed);
        let bit = 1u64 << (slot % 64);
        self.present[slot / 64].fetch_or(bit, Ordering::Relaxed) & bit == 0
    }

    pub fn into_reader(self) -> NodeStoreReader {
        NodeStoreReader {
            inner: NodeStoreReaderImpl::Subset(self),
        }
    }

    /// The plain lookup: the reference that the hinted lookup must match.
    #[cfg(test)]
    fn get(&self, id: u64) -> Option<(f64, f64)> {
        self.at(self.ids.binary_search(&id).ok()?)
    }

    /// [`Self::get`], reusing where the caller's previous lookup landed.
    #[inline]
    fn get_hinted(&self, id: u64, position: &mut u64) -> Option<(f64, f64)> {
        let count = self.ids.len() as u64;
        let near = find_near(count, *position, id, |index| self.ids[index as usize]);
        let slot = match near {
            Some(slot) => slot as usize,
            None => self.ids.binary_search(&id).ok()?,
        };
        *position = slot as u64;
        self.at(slot)
    }

    /// The coordinates in `slot`, if any were stored.
    #[inline]
    fn at(&self, slot: usize) -> Option<(f64, f64)> {
        if self.present[slot / 64].load(Ordering::Relaxed) & (1u64 << (slot % 64)) != 0 {
            return Some(unpack_coords(
                self.coords[slot].load(Ordering::Relaxed) as i64
            ));
        }
        None
    }
}

/// Entries on either side of the previous hit that [`find_near`] looks at
/// before the caller searches the whole array.
const HINT_WINDOW: u64 = 8;

/// "No previous lookup" for the position hints of [`NodeLookup`].
const NO_POSITION: u64 = u64::MAX;

/// The position of `id` in a sorted array of `count` IDs read through
/// `id_at`, if it lies within [`HINT_WINDOW`] entries of `hint` (the
/// position of the caller's previous hit) and no other entry has that ID.
///
/// `None` means "search the array": the ID is further away, is absent, or is
/// stored more than once. An ID stored twice (the sparse cache tolerates
/// that) is answered by whichever entry the binary search meets first, so
/// only that search may answer for it.
#[inline]
fn find_near(count: u64, hint: u64, id: u64, id_at: impl Fn(u64) -> u64) -> Option<u64> {
    if hint >= count {
        return None;
    }
    let at = id_at(hint);
    let mut found = hint;
    if id > at {
        let end = (hint + 1 + HINT_WINDOW).min(count);
        loop {
            found += 1;
            if found >= end {
                return None;
            }
            let here = id_at(found);
            if here == id {
                break;
            }
            if here > id {
                return None;
            }
        }
    } else if id < at {
        let start = hint.saturating_sub(HINT_WINDOW);
        loop {
            if found == start {
                return None;
            }
            found -= 1;
            let here = id_at(found);
            if here == id {
                break;
            }
            if here < id {
                return None;
            }
        }
    }
    let repeated =
        (found > 0 && id_at(found - 1) == id) || (found + 1 < count && id_at(found + 1) == id);
    (!repeated).then_some(found)
}

/// One thread's lookups in a [`NodeStoreReader`]: [`NodeLookup::get`]
/// returns exactly what [`NodeStoreReader::get`] returns for every ID, and
/// remembers where it found the node. The node refs of a way are mostly
/// nodes created together, which the sorted caches store next to each
/// other, so the next lookup usually starts where the last one ended
/// instead of searching the whole cache.
pub struct NodeLookup<'a> {
    store: &'a NodeStoreReader,
    /// Position of the last hit in a store that is one sorted array.
    position: u64,
    /// Block of the last lookup in a store of compressed blocks.
    block: Option<compressed::BlockHint>,
}

impl NodeLookup<'_> {
    #[inline]
    pub fn get(&mut self, id: u64) -> Option<(f64, f64)> {
        match &self.store.inner {
            NodeStoreReaderImpl::Sparse(store) => store.get_hinted(id, &mut self.position),
            NodeStoreReaderImpl::Compact(store) => store.get_hinted(id, &mut self.block),
            NodeStoreReaderImpl::Dense(store) => store.get(id),
            NodeStoreReaderImpl::Memory(store) => store.get(id),
            NodeStoreReaderImpl::Persisted(store) => {
                store.get_hinted(id, &mut self.position, &mut self.block)
            }
            NodeStoreReaderImpl::Subset(store) => store.get_hinted(id, &mut self.position),
        }
    }
}

struct SparseNodeStoreWriter {
    writer: BufWriter<NamedTempFile>,
    count: u64,
    last_id: Option<u64>,
    is_sorted: bool,
    /// Scratch buffer of `put_packed_batch`, kept to avoid reallocating it.
    batch: Vec<u8>,
}

struct SparseNodeStoreReader {
    mmap: Mmap,
    count: u64,
    /// If Some, file is automatically deleted when this struct is dropped
    _temp_file: Option<NamedTempFile>,
}

struct DenseNodeStoreWriter {
    file: File,
    /// Block number -> 1-based position of the block in the file; 0 means
    /// the block has not been touched.
    block_slots: Vec<u32>,
    /// The blocks at positions `flushed_blocks..allocated_blocks`, not yet
    /// written to the file.
    window: Vec<u8>,
    /// Capacity of `window` in blocks (`DENSE_WINDOW_BLOCKS` outside tests).
    window_blocks: usize,
    flushed_blocks: u64,
    allocated_blocks: u64,
    /// Shared mapping of a prefix of the blocks already written to the file,
    /// created on the first write to such a block.
    flushed_map: Option<MmapMut>,
    max_nodes: u64,
    /// If Some, file is automatically deleted when this struct is dropped
    _temp_file: Option<NamedTempFile>,
}

struct DenseNodeStoreReader {
    /// None when no node was stored (an empty file cannot be mapped portably).
    mmap: Option<Mmap>,
    block_slots: Vec<u32>,
    max_nodes: u64,
    /// If Some, file is automatically deleted when this struct is dropped
    _temp_file: Option<NamedTempFile>,
}

#[derive(Clone)]
struct MemoryNodeStore {
    nodes: HashMap<u64, (i32, i32), BuildHasherDefault<NodeIdHasher>>,
}

/// Hasher for node IDs: one multiplication and a rotation.
///
/// The memory store hashes every node of the input once to insert it and
/// once per way reference to look it up, and the standard SipHash was a
/// large part of both. Node IDs are not attacker-chosen keys worth a keyed
/// hash, and they are dense small integers, so multiplying by a large odd
/// constant spreads them over the whole word; the rotation then moves the
/// well-mixed high bits to the low end, where the table takes its bucket
/// index from. The table still stores and compares the full ID, so the hash
/// function has no influence on what a lookup returns.
#[derive(Default)]
struct NodeIdHasher(u64);

const NODE_ID_HASH_MULTIPLIER: u64 = 0xF135_7AEA_2E62_A9C5;

impl Hasher for NodeIdHasher {
    #[inline]
    fn write_u64(&mut self, id: u64) {
        self.0 = (self.0 ^ id)
            .wrapping_mul(NODE_ID_HASH_MULTIPLIER)
            .rotate_left(26);
    }

    /// Only `u64` keys are hashed; kept correct for anything else.
    fn write(&mut self, bytes: &[u8]) {
        for chunk in bytes.chunks(8) {
            let mut word = [0u8; 8];
            word[..chunk.len()].copy_from_slice(chunk);
            self.write_u64(u64::from_le_bytes(word));
        }
    }

    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }
}

impl NodeStoreWriter {
    /// Create a sparse node store (sorted array, efficient for extracts).
    pub fn new_sparse() -> Result<Self> {
        let temp_file = NamedTempFile::new()
            .context("NodeStore: Failed to create temporary sparse cache file")?;
        Ok(Self {
            inner: NodeStoreWriterImpl::Sparse(SparseNodeStoreWriter {
                writer: BufWriter::new(temp_file),
                count: 0,
                last_id: None,
                is_sorted: true,
                batch: Vec::new(),
            }),
        })
    }

    /// Create a compact node store: the same input rules as sparse (sorted
    /// node IDs), stored as the compressed block layout of the persisted
    /// cache file in a temporary file about a third of the size.
    pub fn new_compact() -> Result<Self> {
        Ok(Self {
            inner: NodeStoreWriterImpl::Compact(Box::new(compact::CompactNodeStoreWriter::new()?)),
        })
    }

    /// Create a dense node store backed by a file at the given path.
    /// The file is NOT automatically deleted - caller is responsible for cleanup.
    pub fn new_dense<P: AsRef<Path>>(path: P, max_nodes: u64) -> Result<Self> {
        let path = path.as_ref();
        // No free-space check up front: the file holds only the blocks that
        // receive nodes, so its size is not known here. Running out of space
        // is a write error (class `environment`), not a bus error.
        dense_cache_file_size(max_nodes, "Dense cache")?;

        // Open or create the file
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)
            .context("NodeStore: Failed to open dense cache file")?;

        Ok(Self {
            inner: NodeStoreWriterImpl::Dense(DenseNodeStoreWriter::new(file, max_nodes, None)?),
        })
    }

    /// Create a dense node store backed by a temporary file.
    /// The file is automatically deleted when this store (and its reader) are dropped.
    ///
    /// Dense caches can be much larger than typical tmpfs-backed `/tmp`, so the
    /// default directory is selected by `default_dense_temp_dir` rather than
    /// `std::env::temp_dir`.
    pub fn new_dense_temp(max_nodes: u64) -> Result<Self> {
        Self::new_dense_temp_in(default_dense_temp_dir(), max_nodes)
    }

    /// Create a dense node store backed by a temporary file in `dir`.
    pub fn new_dense_temp_in<P: AsRef<Path>>(dir: P, max_nodes: u64) -> Result<Self> {
        let dir = dir.as_ref();
        dense_cache_file_size(max_nodes, "Temporary dense cache")?;

        // Create temp file
        let temp_file = TempFileBuilder::new()
            .prefix(DENSE_TEMP_PREFIX)
            .tempfile_in(dir)
            .with_context(|| {
                format!(
                    "NodeStore: Failed to create temporary dense cache file in {}",
                    dir.display()
                )
            })?;

        let file = temp_file
            .as_file()
            .try_clone()
            .context("NodeStore: Failed to open temporary dense cache file")?;

        Ok(Self {
            inner: NodeStoreWriterImpl::Dense(DenseNodeStoreWriter::new(
                file,
                max_nodes,
                Some(temp_file),
            )?),
        })
    }

    pub fn new_memory() -> Self {
        Self {
            inner: NodeStoreWriterImpl::Memory(MemoryNodeStore {
                nodes: HashMap::default(),
            }),
        }
    }

    /// Insert one node given in degrees. The indexing pass uses
    /// [`NodeStoreWriter::put_packed_batch`].
    #[cfg(test)]
    pub fn put(&mut self, id: u64, lat: f64, lon: f64) -> Result<()> {
        self.put_batch(&[(id, lat, lon)])
            .map_err(|failed| failed.error)
    }

    /// [`NodeStoreWriter::put_packed_batch`] for `(id, lat, lon)` in
    /// degrees, each rounded to the nearest 1e-7.
    #[cfg(test)]
    pub fn put_batch(&mut self, nodes: &[(u64, f64, f64)]) -> Result<(), NodePutError> {
        let packed: Vec<(u64, i64)> = nodes
            .iter()
            .map(|&(id, lat, lon)| (id, pack_coords(lat, lon)))
            .collect();
        self.put_packed_batch(&packed)
    }

    /// Insert a run of `(id, coordinates)` nodes in order, the coordinates
    /// packed with [`pack_fixed_coords`]. Stops at the first failure, which
    /// is reported with the ID of the node that failed.
    pub fn put_packed_batch(&mut self, nodes: &[(u64, i64)]) -> Result<(), NodePutError> {
        match &mut self.inner {
            NodeStoreWriterImpl::Sparse(store) => store.put_packed_batch(nodes),
            NodeStoreWriterImpl::Compact(store) => store.put_packed_batch(nodes),
            NodeStoreWriterImpl::Dense(store) => {
                for &(id, packed) in nodes {
                    store
                        .put_packed(id, packed)
                        .map_err(|error| NodePutError { id, error })?;
                }
                Ok(())
            }
            NodeStoreWriterImpl::Memory(store) => {
                store.put_packed_batch(nodes);
                Ok(())
            }
        }
    }

    /// For a store that is written as blocks of nodes which can be encoded
    /// ahead of it (the compact cache): what [`encode_node_blocks`] needs
    /// to know about its state to encode the blocks of the next batch.
    /// `None` for the other stores.
    pub fn block_phase(&self) -> Option<usize> {
        match &self.inner {
            NodeStoreWriterImpl::Compact(store) => Some(store.phase()),
            _ => None,
        }
    }

    /// [`Self::put_packed_batch`], with the whole blocks of the batch as
    /// [`encode_node_blocks`] encoded them, if it did. The store is the
    /// same with and without them, whatever state they were encoded for.
    pub fn put_encoded_batch(
        &mut self,
        nodes: &[(u64, i64)],
        encoded: Option<&EncodedNodeBlocks>,
    ) -> Result<(), NodePutError> {
        match (&mut self.inner, encoded) {
            (NodeStoreWriterImpl::Compact(store), Some(encoded)) => {
                store.put_encoded_batch(nodes, encoded)
            }
            _ => self.put_packed_batch(nodes),
        }
    }

    pub fn finalize(self) -> Result<NodeStoreReader> {
        match self.inner {
            NodeStoreWriterImpl::Sparse(store) => store.finalize(),
            NodeStoreWriterImpl::Compact(store) => Ok(NodeStoreReader {
                inner: NodeStoreReaderImpl::Compact(store.finalize()?),
            }),
            NodeStoreWriterImpl::Dense(store) => store.finalize(),
            NodeStoreWriterImpl::Memory(store) => Ok(NodeStoreReader {
                inner: NodeStoreReaderImpl::Memory(store),
            }),
        }
    }
}

/// The whole blocks of a batch of nodes, encoded for a store whose
/// [`NodeStoreWriter::block_phase`] is `phase` when the batch reaches it, for
/// [`NodeStoreWriter::put_encoded_batch`]. Encoding is most of the work of
/// storing a node in the compact cache, and this part of it can run on the
/// thread that decoded the nodes instead of the one thread that writes the
/// store. `None` when the batch has no whole block to encode.
pub fn encode_node_blocks(nodes: &[(u64, i64)], phase: usize) -> Option<EncodedNodeBlocks> {
    compressed::encode_blocks(nodes, phase, compressed::DEFAULT_BLOCK_SIZE as usize)
}

pub use compressed::EncodedBlocks as EncodedNodeBlocks;

/// A failed [`NodeStoreWriter::put_packed_batch`]: the node that could not be
/// stored and why.
pub struct NodePutError {
    pub id: u64,
    pub error: anyhow::Error,
}

fn dense_cache_file_size(max_nodes: u64, label: &str) -> Result<u64> {
    max_nodes
        .checked_mul(NODE_SIZE as u64)
        .with_context(|| format!("NodeStore: {label} size overflow"))
        .map_err(crate::failure::input)
}

fn default_dense_temp_dir() -> PathBuf {
    if let Some(tmpdir) = std::env::var_os("TMPDIR") {
        if !tmpdir.is_empty() {
            return PathBuf::from(tmpdir);
        }
    }
    default_dense_temp_dir_for_env(None)
}

fn default_dense_temp_dir_for_env(explicit_tmpdir: Option<&Path>) -> PathBuf {
    if let Some(tmpdir) = explicit_tmpdir {
        return tmpdir.to_path_buf();
    }

    #[cfg(unix)]
    {
        let var_tmp = Path::new("/var/tmp");
        if var_tmp.is_dir() {
            return var_tmp.to_path_buf();
        }
    }

    std::env::temp_dir()
}

impl NodeStoreReader {
    /// Open a persisted node cache file read-only, verifying that it is
    /// complete and was built from `input`. See [`persisted`].
    pub fn open_persisted(path: &Path, input: &Path) -> Result<Self> {
        Ok(Self {
            inner: NodeStoreReaderImpl::Persisted(persisted::PersistedNodeStore::open(
                path, input,
            )?),
        })
    }

    /// Header information when this reader is a persisted node cache file.
    pub fn persisted_info(&self) -> Option<&persisted::NodeCacheInfo> {
        match &self.inner {
            NodeStoreReaderImpl::Persisted(store) => Some(store.info()),
            _ => None,
        }
    }

    /// Walk and hash the whole persisted cache file; see
    /// [`persisted`]. `None` when this reader is not a persisted file.
    pub fn verify_persisted_full(&self) -> Option<Result<[u8; 32]>> {
        match &self.inner {
            NodeStoreReaderImpl::Persisted(store) => Some(store.verify_full()),
            _ => None,
        }
    }

    /// An error if any lookup so far found the cache corrupt:
    /// `node_cache_unusable` for a persisted cache file, a plain environment
    /// failure for the per-run compact cache. Other stores have nothing to
    /// report.
    pub fn check_integrity(&self) -> Result<()> {
        match &self.inner {
            NodeStoreReaderImpl::Persisted(store) => store.check_integrity(),
            NodeStoreReaderImpl::Compact(store) => store.check_integrity(),
            _ => Ok(()),
        }
    }

    /// Lookups for one thread that looks up many nodes; see [`NodeLookup`].
    pub fn lookup(&self) -> NodeLookup<'_> {
        NodeLookup {
            store: self,
            position: NO_POSITION,
            block: None,
        }
    }

    /// One lookup that searches the whole store. Extraction looks nodes up
    /// through [`NodeStoreReader::lookup`], which must answer exactly like
    /// this for every ID; this is the reference the tests hold it against.
    #[cfg(test)]
    pub fn get(&self, id: u64) -> Option<(f64, f64)> {
        match &self.inner {
            NodeStoreReaderImpl::Sparse(store) => store.get(id),
            NodeStoreReaderImpl::Compact(store) => store.get(id),
            NodeStoreReaderImpl::Dense(store) => store.get(id),
            NodeStoreReaderImpl::Memory(store) => store.get(id),
            NodeStoreReaderImpl::Persisted(store) => store.get(id),
            NodeStoreReaderImpl::Subset(store) => store.get(id),
        }
    }
}

/// Pack lat/lon into a single i64 for sparse storage, each rounded to the
/// nearest 1e-7 degrees
#[cfg(test)]
fn pack_coords(lat: f64, lon: f64) -> i64 {
    pack_fixed_coords(degrees_to_fixed(lat), degrees_to_fixed(lon))
}

/// Unpack i64 back to (lon, lat)
fn unpack_coords(packed: i64) -> (f64, f64) {
    let lon_fixed = (packed >> 32) as i32;
    let lat_fixed = packed as i32;
    (fixed_to_degrees(lon_fixed), fixed_to_degrees(lat_fixed))
}

/// Implements methods for writing and finalizing a sparse node store.
///
/// # Methods
///
/// - `put_packed_batch(&mut self, nodes: &[(u64, i64)]) -> Result<(), NodePutError>`
///   Appends a run of `(id, lat, lon)` nodes to the store.
///   The coordinates are packed for storage efficiency.
///   IDs must not decrease; the first node that does fails the call.
///   Increments the internal count of stored nodes.
///   Returns an error if writing the entries fails.
///
/// - `finalize(self) -> Result<NodeStoreReader>`
///   Finalizes the writing process and returns a `NodeStoreReader` for reading the stored nodes.
///   Flushes and closes the underlying writer.
///   If the inserted IDs are not sorted, reads all entries, sorts them by ID, and writes them to a new temporary file.
///   Validates that the file size matches the expected number of entries and entry size.
///   Memory-maps the file for efficient reading.
///   Returns an error if any I/O or validation step fails.
///
/// # Errors
///
/// Both methods return a `Result` and may fail due to I/O errors, file alignment issues, or count mismatches.
///
/// # Safety
///
/// The `finalize` method uses `unsafe` code to memory-map the file, which is required for efficient access but must be used with care.
impl SparseNodeStoreWriter {
    /// Append a run of nodes: one ordering check per node, one write for the
    /// whole run. Stops at the first node whose ID is below its predecessor's.
    fn put_packed_batch(&mut self, nodes: &[(u64, i64)]) -> Result<(), NodePutError> {
        let mut entries = std::mem::take(&mut self.batch);
        entries.clear();
        entries.reserve(nodes.len() * SPARSE_ENTRY_SIZE);
        let mut failed = None;
        for &(id, packed) in nodes {
            if self.last_id.is_some_and(|last_id| id < last_id) {
                self.is_sorted = false;
                failed = Some(NodePutError {
                    id,
                    error: crate::failure::input(anyhow!(
                        "NodeStore: Node IDs are out of order for sparse cache; run `osmium sort` to sort by type then id"
                    )),
                });
                break;
            }
            self.last_id = Some(id);
            entries.extend_from_slice(&id.to_le_bytes());
            entries.extend_from_slice(&packed.to_le_bytes());
        }
        let written = (entries.len() / SPARSE_ENTRY_SIZE) as u64;
        let write = self.writer.write_all(&entries);
        self.batch = entries;
        if let Err(error) = write {
            return Err(NodePutError {
                id: nodes.first().map_or(0, |node| node.0),
                error: error.into(),
            });
        }
        self.count = self.count.saturating_add(written);
        match failed {
            Some(failed) => Err(failed),
            None => Ok(()),
        }
    }

    fn finalize(mut self) -> Result<NodeStoreReader> {
        self.writer
            .flush()
            .context("NodeStore: Failed to flush sparse cache file")?;
        let temp_file = self
            .writer
            .into_inner()
            .context("NodeStore: Failed to finalize sparse cache file")?;

        if !self.is_sorted {
            return Err(anyhow!(
                "NodeStore: Node IDs are out of order for sparse cache; run `osmium sort` to sort by type then id"
            ));
        }

        let file_len = temp_file
            .as_file()
            .metadata()
            .context("NodeStore: Failed to stat sparse cache file")?
            .len();
        if file_len % SPARSE_ENTRY_SIZE as u64 != 0 {
            return Err(anyhow!(
                "NodeStore: Sparse cache file size is not aligned to entry size"
            ));
        }
        let file_count = file_len / SPARSE_ENTRY_SIZE as u64;
        if file_count != self.count {
            return Err(anyhow!(
                "NodeStore: Sparse cache count mismatch: expected {}, file has {}",
                self.count,
                file_count
            ));
        }

        Ok(NodeStoreReader {
            inner: NodeStoreReaderImpl::Sparse(SparseNodeStoreReader {
                // SAFETY: The file handle is exclusively owned by this struct.
                // The mmap remains valid as long as the file exists (guaranteed by NamedTempFile).
                // No other process accesses this file.
                mmap: unsafe {
                    Mmap::map(temp_file.as_file())
                        .context("NodeStore: Failed to map sparse cache file")?
                },
                count: self.count,
                _temp_file: Some(temp_file),
            }),
        })
    }
}

impl SparseNodeStoreReader {
    /// The plain lookup: the reference that the hinted lookup must match.
    #[cfg(test)]
    fn get(&self, id: u64) -> Option<(f64, f64)> {
        self.find(id).map(|(_, packed)| unpack_coords(packed))
    }

    /// [`Self::get`], reusing where the caller's previous lookup landed.
    #[inline]
    fn get_hinted(&self, id: u64, position: &mut u64) -> Option<(f64, f64)> {
        let near = find_near(self.count, *position, id, |index| self.entry(index).0);
        let (found, packed) = match near {
            Some(found) => (found, self.entry(found).1),
            None => self.find(id)?,
        };
        *position = found;
        Some(unpack_coords(packed))
    }

    /// Entry `index` (below `self.count`): node ID and packed coordinates.
    #[inline]
    fn entry(&self, index: u64) -> (u64, i64) {
        let offset = (index as usize) * SPARSE_ENTRY_SIZE;
        let data = &self.mmap[offset..offset + SPARSE_ENTRY_SIZE];
        (
            u64::from_le_bytes(data[0..8].try_into().expect("slice is exactly 8 bytes")),
            i64::from_le_bytes(data[8..16].try_into().expect("slice is exactly 8 bytes")),
        )
    }

    /// Binary search: position and packed coordinates of `id`.
    #[inline]
    fn find(&self, id: u64) -> Option<(u64, i64)> {
        let mut low = 0u64;
        let mut high = self.count;

        while low < high {
            let mid = low + (high - low) / 2;
            let (mid_id, packed) = self.entry(mid);
            match mid_id.cmp(&id) {
                std::cmp::Ordering::Less => low = mid + 1,
                std::cmp::Ordering::Greater => high = mid,
                std::cmp::Ordering::Equal => return Some((mid, packed)),
            }
        }

        None
    }
}

impl DenseNodeStoreWriter {
    fn new(file: File, max_nodes: u64, temp_file: Option<NamedTempFile>) -> Result<Self> {
        let blocks = usize::try_from(max_nodes.div_ceil(DENSE_BLOCK_NODES))
            .context("NodeStore: Dense cache block table does not fit in memory")
            .map_err(crate::failure::input)?;
        Ok(Self {
            file,
            // Zeroed allocation: memory is only committed for the parts of
            // the table that are touched.
            block_slots: vec![0u32; blocks],
            window: Vec::new(),
            window_blocks: DENSE_WINDOW_BLOCKS,
            flushed_blocks: 0,
            allocated_blocks: 0,
            flushed_map: None,
            max_nodes,
            _temp_file: temp_file,
        })
    }

    /// File offset of the block at `position` (allocation order).
    fn block_offset(position: u64) -> u64 {
        position * DENSE_BLOCK_BYTES as u64
    }

    fn put_packed(&mut self, id: u64, packed: i64) -> Result<()> {
        if id >= self.max_nodes {
            return Err(crate::failure::input(anyhow!(
                "NodeStore: Node ID {id} exceeds node_cache_max_nodes ({}); increase --node-cache-max-nodes or use --node-cache-mode memory",
                self.max_nodes
            )));
        }

        let (lon_fixed, lat_fixed) = compressed::unpack_fixed(packed);
        let mut data = [0u8; NODE_SIZE];
        data[0..4].copy_from_slice(&lon_fixed.to_le_bytes());
        data[4..8].copy_from_slice(&lat_fixed.to_le_bytes());

        let block = (id >> DENSE_BLOCK_SHIFT) as usize;
        let within = ((id & (DENSE_BLOCK_NODES - 1)) as usize) * NODE_SIZE;
        let position = match self.block_slots[block] {
            0 => self.allocate_block(block)?,
            slot => u64::from(slot) - 1,
        };

        if position >= self.flushed_blocks {
            let offset = (position - self.flushed_blocks) as usize * DENSE_BLOCK_BYTES + within;
            self.window[offset..offset + NODE_SIZE].copy_from_slice(&data);
            Ok(())
        } else {
            self.put_flushed(position, within, data)
        }
    }

    /// Store a node in a block that already left the window, which happens
    /// when the input is far out of order. These writes go through a shared
    /// mapping of the written part of the file: its pages are already
    /// allocated on disk, so this does not hit the slow path that faulting
    /// in holes of a sparse file does, and a write costs no system call.
    fn put_flushed(&mut self, position: u64, within: usize, data: [u8; NODE_SIZE]) -> Result<()> {
        let offset = usize::try_from(Self::block_offset(position))
            .context("NodeStore: Dense cache does not fit the address space")?
            + within;
        let end = offset + NODE_SIZE;
        if self.flushed_map.as_ref().is_none_or(|map| map.len() < end) {
            // Unmap before mapping the larger extent.
            self.flushed_map = None;
            let len = usize::try_from(Self::block_offset(self.flushed_blocks))
                .context("NodeStore: Dense cache does not fit the address space")?;
            // SAFETY: The file is exclusively owned by this store and never
            // shrinks; the mapping covers only blocks that were written in
            // full. No other process accesses the file.
            let map = unsafe { MmapOptions::new().len(len).map_mut(&self.file) }
                .context("NodeStore: Failed to map dense cache file")?;
            self.flushed_map = Some(map);
        }
        if let Some(map) = self.flushed_map.as_mut() {
            map[offset..end].copy_from_slice(&data);
        }
        Ok(())
    }

    fn allocate_block(&mut self, block: usize) -> Result<u64> {
        if self.window.len() >= self.window_blocks * DENSE_BLOCK_BYTES {
            self.flush_blocks((self.window_blocks / 2).max(1))?;
        }
        let position = self.allocated_blocks;
        let slot = u32::try_from(position + 1)
            .context("NodeStore: Dense cache has too many blocks")
            .map_err(crate::failure::input)?;
        self.window.extend_from_slice(&DENSE_EMPTY_BLOCK);
        self.block_slots[block] = slot;
        self.allocated_blocks += 1;
        Ok(position)
    }

    /// Write the oldest `count` blocks of the window to the file.
    fn flush_blocks(&mut self, count: usize) -> Result<()> {
        let bytes = (count * DENSE_BLOCK_BYTES).min(self.window.len());
        write_all_at(
            &self.file,
            &self.window[..bytes],
            Self::block_offset(self.flushed_blocks),
        )
        .context("NodeStore: Failed to write dense cache file")?;
        self.window.drain(..bytes);
        self.flushed_blocks += (bytes / DENSE_BLOCK_BYTES) as u64;
        Ok(())
    }

    fn finalize(mut self) -> Result<NodeStoreReader> {
        self.flush_blocks(self.window.len() / DENSE_BLOCK_BYTES)?;
        // Writes made through the mapping live in the page cache of the
        // file and are visible to the read-only mapping created below.
        self.flushed_map = None;
        let mmap = if self.allocated_blocks == 0 {
            None
        } else {
            // SAFETY: The file is exclusively owned by this store and is not
            // written or truncated after this point. No other process
            // accesses it.
            Some(unsafe {
                Mmap::map(&self.file).context("NodeStore: Failed to map dense cache file")?
            })
        };
        if let Some(mmap) = &mmap {
            let expected = Self::block_offset(self.allocated_blocks);
            if mmap.len() as u64 != expected {
                return Err(anyhow!(
                    "NodeStore: Dense cache file size mismatch: expected {expected} bytes, file has {}",
                    mmap.len()
                ));
            }
        }
        Ok(NodeStoreReader {
            inner: NodeStoreReaderImpl::Dense(DenseNodeStoreReader {
                mmap,
                block_slots: self.block_slots,
                max_nodes: self.max_nodes,
                _temp_file: self._temp_file, // Pass ownership for cleanup on drop
            }),
        })
    }
}

impl DenseNodeStoreReader {
    fn get(&self, id: u64) -> Option<(f64, f64)> {
        if id >= self.max_nodes {
            return None;
        }

        let slot = self.block_slots[(id >> DENSE_BLOCK_SHIFT) as usize];
        if slot == 0 {
            return None;
        }
        let mmap = self.mmap.as_ref()?;
        let offset = (slot as usize - 1) * DENSE_BLOCK_BYTES
            + ((id & (DENSE_BLOCK_NODES - 1)) as usize) * NODE_SIZE;
        let data = &mmap[offset..offset + NODE_SIZE];
        if data == DENSE_EMPTY_NODE {
            return None;
        }

        Some(decode_coords(data))
    }
}

/// Positioned write that does not move a file cursor.
fn write_all_at(file: &File, data: &[u8], offset: u64) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        std::os::unix::fs::FileExt::write_all_at(file, data, offset)
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileExt;
        let (mut data, mut offset) = (data, offset);
        while !data.is_empty() {
            match file.seek_write(data, offset) {
                Ok(0) => return Err(std::io::ErrorKind::WriteZero.into()),
                Ok(written) => {
                    data = &data[written..];
                    offset += written as u64;
                }
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }
}

impl MemoryNodeStore {
    /// Insert a run of nodes; this store cannot fail.
    fn put_packed_batch(&mut self, nodes: &[(u64, i64)]) {
        self.nodes.reserve(nodes.len());
        for &(id, packed) in nodes {
            self.nodes.insert(id, compressed::unpack_fixed(packed));
        }
    }

    fn get(&self, id: u64) -> Option<(f64, f64)> {
        let (lon_fixed, lat_fixed) = self.nodes.get(&id)?;
        Some((fixed_to_degrees(*lon_fixed), fixed_to_degrees(*lat_fixed)))
    }
}

fn decode_coords(data: &[u8]) -> (f64, f64) {
    let lon_bytes: [u8; 4] = data[0..4].try_into().expect("slice is exactly 4 bytes");
    let lat_bytes: [u8; 4] = data[4..8].try_into().expect("slice is exactly 4 bytes");

    let lon_fixed = i32::from_le_bytes(lon_bytes);
    let lat_fixed = i32::from_le_bytes(lat_bytes);

    let lon = fixed_to_degrees(lon_fixed);
    let lat = fixed_to_degrees(lat_fixed);

    (lon, lat)
}

#[cfg(test)]
mod tests {
    use super::*;

    // ============================================
    // Coordinate encoding/decoding precision tests
    // ============================================

    #[test]
    fn encode_decode_preserves_precision_to_7_decimal_places() {
        // OSM coordinates have 7 decimal places of precision
        let lat = 51.5073509;
        let lon = -0.1277583;

        let lat_fixed = degrees_to_fixed(lat);
        let lon_fixed = degrees_to_fixed(lon);

        let lat_decoded = fixed_to_degrees(lat_fixed);
        let lon_decoded = fixed_to_degrees(lon_fixed);

        // Should be accurate to 7 decimal places (1e-7)
        assert!((lat - lat_decoded).abs() < 1e-7);
        assert!((lon - lon_decoded).abs() < 1e-7);
    }

    #[test]
    fn decode_coords_correctly_parses_bytes() {
        // Create known fixed-point values
        let lon_fixed: i32 = -1277583; // -0.1277583 * 10^7
        let lat_fixed: i32 = 515073509; // 51.5073509 * 10^7

        let mut data = [0u8; 8];
        data[0..4].copy_from_slice(&lon_fixed.to_le_bytes());
        data[4..8].copy_from_slice(&lat_fixed.to_le_bytes());

        let (lon, lat) = decode_coords(&data);

        assert!((lon - (-0.1277583)).abs() < 1e-7);
        assert!((lat - 51.5073509).abs() < 1e-7);
    }

    #[test]
    fn handles_extreme_coordinates() {
        // Maximum valid lat/lon
        let max_lat = 90.0;
        let max_lon = 180.0;
        let min_lat = -90.0;
        let min_lon = -180.0;

        // Verify these fit in i32 after scaling
        let max_lat_fixed = degrees_to_fixed(max_lat);
        let max_lon_fixed = degrees_to_fixed(max_lon);
        let min_lat_fixed = degrees_to_fixed(min_lat);
        let min_lon_fixed = degrees_to_fixed(min_lon);

        assert_eq!(max_lat_fixed, 900_000_000);
        assert_eq!(max_lon_fixed, 1_800_000_000);
        assert_eq!(min_lat_fixed, -900_000_000);
        assert_eq!(min_lon_fixed, -1_800_000_000);

        // Verify roundtrip
        assert!((fixed_to_degrees(max_lat_fixed) - max_lat).abs() < 1e-7);
        assert!((fixed_to_degrees(max_lon_fixed) - max_lon).abs() < 1e-7);
    }

    #[test]
    fn handles_zero_coordinates() {
        let lat = 0.0;
        let lon = 0.0;

        let lat_fixed = degrees_to_fixed(lat);
        let lon_fixed = degrees_to_fixed(lon);

        assert_eq!(lat_fixed, 0);
        assert_eq!(lon_fixed, 0);

        let mut data = [0u8; 8];
        data[0..4].copy_from_slice(&lon_fixed.to_le_bytes());
        data[4..8].copy_from_slice(&lat_fixed.to_le_bytes());

        let (decoded_lon, decoded_lat) = decode_coords(&data);
        assert_eq!(decoded_lon, 0.0);
        assert_eq!(decoded_lat, 0.0);
    }

    // ============================================
    // Subset node store tests
    // ============================================

    /// The subset store must return bit-identical coordinates to every other
    /// store, and `None` for absent nodes like them.
    #[test]
    fn subset_store_matches_other_stores() {
        let nodes = [
            (7u64, 51.5073509, -0.1277583),
            (3, -33.8688197, 151.2092955),
            (900, 89.9999999, -179.9999999),
        ];
        let mut memory = NodeStoreWriter::new_memory();
        let mut dense = NodeStoreWriter::new_dense_temp_in(std::env::temp_dir(), 1000).unwrap();
        for &(id, lat, lon) in &nodes {
            memory.put(id, lat, lon).unwrap();
            dense.put(id, lat, lon).unwrap();
        }
        let memory = memory.finalize().unwrap();
        let dense = dense.finalize().unwrap();

        // Slot 1 (node 5) is never filled: a needed node missing from the input.
        let subset = SubsetNodeStore::new(vec![3, 5, 7, 900]);
        for &(id, lat, lon) in &nodes {
            let slot = subset.ids().binary_search(&id).unwrap();
            assert!(subset.put_at(slot, lat, lon));
            assert!(!subset.put_at(slot, lat, lon));
        }
        let subset = subset.into_reader();

        for id in [0u64, 3, 5, 7, 900, 999, 1000, 5000, u64::MAX] {
            assert_eq!(subset.get(id), memory.get(id), "id {id}");
            assert_eq!(subset.get(id), dense.get(id), "id {id}");
        }
        assert_eq!(subset.get(5), None);
    }

    // ============================================
    // Memory node store tests
    // ============================================

    /// The node ID hasher only has to spread IDs out; whatever it returns,
    /// the store must hold every ID it was given, including IDs that differ
    /// only in high bits or by large powers of two.
    #[test]
    fn memory_store_keeps_ids_apart_with_the_node_id_hasher() {
        let mut ids: Vec<u64> = (0..20_000u64).collect();
        ids.extend((0..64).map(|bit| 1u64 << bit));
        ids.extend((0..2_000u64).map(|i| 13_000_000_000 + i * (1 << 20)));
        ids.extend((0..2_000u64).map(|i| u64::MAX - i * 4_096));
        ids.sort_unstable();
        ids.dedup();
        let coords = |id: u64| ((id % 170) as f64 - 85.0, (id % 359) as f64 - 179.0);

        let mut writer = NodeStoreWriter::new_memory();
        for chunk in ids.chunks(1_000) {
            let nodes: Vec<(u64, f64, f64)> = chunk
                .iter()
                .map(|&id| (id, coords(id).0, coords(id).1))
                .collect();
            assert!(writer.put_batch(&nodes).is_ok());
        }
        let reader = writer.finalize().unwrap();
        for &id in &ids {
            let (lat, lon) = coords(id);
            assert_eq!(reader.get(id), Some((lon, lat)), "node {id}");
        }
        assert_eq!(reader.get(20_001), None);

        // Sequential IDs must not pile up: the table takes its bucket from
        // the low bits (at most half full, so twice as many buckets as IDs)
        // and a 7-bit tag from the top.
        use std::hash::BuildHasher;
        let build = BuildHasherDefault::<NodeIdHasher>::default();
        let mut low_bits = std::collections::HashSet::new();
        let mut high_bits = std::collections::HashSet::new();
        for id in 0..4_096u64 {
            let hash = build.hash_one(id);
            low_bits.insert(hash & 0x1FFF);
            high_bits.insert(hash >> 57);
        }
        assert!(
            low_bits.len() > 3_000,
            "{} distinct low parts",
            low_bits.len()
        );
        assert_eq!(high_bits.len(), 128);
    }

    #[test]
    fn memory_store_put_and_get() {
        let mut writer = NodeStoreWriter::new_memory();
        writer.put(1, 51.5, -0.1).unwrap();
        writer.put(2, 40.7, -74.0).unwrap();

        let reader = writer.finalize().unwrap();

        let (lon, lat) = reader.get(1).unwrap();
        assert!((lat - 51.5).abs() < 1e-7);
        assert!((lon - (-0.1)).abs() < 1e-7);

        let (lon, lat) = reader.get(2).unwrap();
        assert!((lat - 40.7).abs() < 1e-7);
        assert!((lon - (-74.0)).abs() < 1e-7);
    }

    #[test]
    fn memory_store_returns_none_for_missing_node() {
        let writer = NodeStoreWriter::new_memory();
        let reader = writer.finalize().unwrap();

        assert!(reader.get(999).is_none());
    }

    #[test]
    fn memory_store_overwrites_existing_node() {
        let mut writer = NodeStoreWriter::new_memory();
        writer.put(1, 51.5, -0.1).unwrap();
        writer.put(1, 40.7, -74.0).unwrap(); // Overwrite

        let reader = writer.finalize().unwrap();

        let (lon, lat) = reader.get(1).unwrap();
        assert!((lat - 40.7).abs() < 1e-7);
        assert!((lon - (-74.0)).abs() < 1e-7);
    }

    #[test]
    fn memory_store_handles_large_node_ids() {
        let mut writer = NodeStoreWriter::new_memory();
        let large_id = u64::MAX - 1;
        writer.put(large_id, 51.5, -0.1).unwrap();

        let reader = writer.finalize().unwrap();

        let (lon, lat) = reader.get(large_id).unwrap();
        assert!((lat - 51.5).abs() < 1e-7);
        assert!((lon - (-0.1)).abs() < 1e-7);
    }

    // ============================================
    // Sparse node store tests
    // ============================================

    #[test]
    fn sparse_store_put_and_get() {
        let mut writer = NodeStoreWriter::new_sparse().unwrap();
        writer.put(1, 51.5, -0.1).unwrap();
        writer.put(2, 40.7, -74.0).unwrap();

        let reader = writer.finalize().unwrap();

        let (lon, lat) = reader.get(1).unwrap();
        assert!((lat - 51.5).abs() < 1e-7);
        assert!((lon - (-0.1)).abs() < 1e-7);

        let (lon, lat) = reader.get(2).unwrap();
        assert!((lat - 40.7).abs() < 1e-7);
        assert!((lon - (-74.0)).abs() < 1e-7);
    }

    #[test]
    fn sparse_store_returns_none_for_missing_node() {
        let writer = NodeStoreWriter::new_sparse().unwrap();
        let reader = writer.finalize().unwrap();

        assert!(reader.get(999).is_none());
    }

    #[test]
    fn sparse_store_handles_unsorted_input() {
        let mut writer = NodeStoreWriter::new_sparse().unwrap();
        // Insert out of order
        writer.put(5, 51.5, -0.1).unwrap();
        let err = writer.put(1, 40.7, -74.0).unwrap_err();
        assert!(err.to_string().contains("osmium sort"));
    }

    #[test]
    fn put_batch_matches_single_puts_for_every_store() {
        let nodes: Vec<(u64, f64, f64)> = (0..5000u64)
            .map(|i| (i * 7 + 1, -80.0 + i as f64 * 0.03, 179.9 - i as f64 * 0.07))
            .collect();
        let temp_dir = tempfile::tempdir().unwrap();
        let writers = || {
            [
                NodeStoreWriter::new_sparse().unwrap(),
                NodeStoreWriter::new_dense_temp_in(temp_dir.path(), 40_000).unwrap(),
                NodeStoreWriter::new_memory(),
            ]
        };
        for (mut single, mut batched) in writers().into_iter().zip(writers()) {
            for &(id, lat, lon) in &nodes {
                single.put(id, lat, lon).unwrap();
            }
            // Uneven chunks, including an empty one.
            assert!(batched.put_batch(&[]).is_ok());
            for chunk in nodes.chunks(777) {
                assert!(batched.put_batch(chunk).is_ok());
            }
            let single = single.finalize().unwrap();
            let batched = batched.finalize().unwrap();
            for id in 0..=35_001u64 {
                assert_eq!(batched.get(id), single.get(id), "node {id}");
            }
        }
    }

    #[test]
    fn sparse_put_batch_reports_the_first_descending_id() {
        let mut writer = NodeStoreWriter::new_sparse().unwrap();
        assert!(writer
            .put_batch(&[(5, 1.0, 2.0), (5, 1.0, 2.0), (9, 3.0, 4.0)])
            .is_ok());
        let Err(failed) =
            writer.put_batch(&[(9, 0.0, 0.0), (12, 0.0, 0.0), (11, 0.0, 0.0), (3, 0.0, 0.0)])
        else {
            panic!("a descending ID must fail");
        };
        assert_eq!(failed.id, 11);
        assert!(failed.error.to_string().contains("osmium sort"));
        assert_eq!(
            crate::failure::classify(&failed.error),
            crate::failure::FailureClass::Input
        );
        // Across batches too.
        let mut writer = NodeStoreWriter::new_sparse().unwrap();
        assert!(writer.put_batch(&[(10, 0.0, 0.0)]).is_ok());
        let Err(failed) = writer.put_batch(&[(4, 0.0, 0.0)]) else {
            panic!("a descending ID must fail");
        };
        assert_eq!(failed.id, 4);
    }

    #[test]
    fn sparse_store_handles_large_node_ids() {
        let mut writer = NodeStoreWriter::new_sparse().unwrap();
        let large_id = 13_000_000_000u64; // Typical max OSM node ID
        writer.put(large_id, 51.5, -0.1).unwrap();

        let reader = writer.finalize().unwrap();

        let (lon, lat) = reader.get(large_id).unwrap();
        assert!((lat - 51.5).abs() < 1e-7);
        assert!((lon - (-0.1)).abs() < 1e-7);
    }

    // ============================================
    // Dense (mmap) node store tests
    // ============================================

    #[cfg(unix)]
    #[test]
    fn dense_temp_dir_prefers_var_tmp_when_tmpdir_is_unset() {
        if std::path::Path::new("/var/tmp").is_dir() {
            assert_eq!(
                default_dense_temp_dir_for_env(None),
                std::path::PathBuf::from("/var/tmp")
            );
        }
    }

    #[test]
    fn dense_temp_dir_honors_explicit_tmpdir() {
        let explicit = std::path::Path::new("/custom/tmp");
        assert_eq!(default_dense_temp_dir_for_env(Some(explicit)), explicit);
    }

    #[test]
    fn dense_temp_store_needs_no_free_space_for_untouched_ids() {
        // 16 billion node IDs would be 128 GB as a flat file; only touched
        // blocks are stored, so creating the store must not ask for that.
        let temp_dir = tempfile::tempdir().unwrap();
        let mut writer =
            NodeStoreWriter::new_dense_temp_in(temp_dir.path(), 16_000_000_000).unwrap();
        writer.put(15_999_999_999, 1.5, 2.5).unwrap();
        let reader = writer.finalize().unwrap();
        // `get` returns (lon, lat).
        assert_eq!(reader.get(15_999_999_999), Some((2.5, 1.5)));
        assert_eq!(reader.get(1), None);
    }

    #[test]
    fn dense_temp_store_put_and_get() {
        let mut writer = NodeStoreWriter::new_dense_temp(1000).unwrap();
        writer.put(1, 51.5, -0.1).unwrap();
        writer.put(2, 40.7, -74.0).unwrap();

        let reader = writer.finalize().unwrap();

        let (lon, lat) = reader.get(1).unwrap();
        assert!((lat - 51.5).abs() < 1e-7);
        assert!((lon - (-0.1)).abs() < 1e-7);

        let (lon, lat) = reader.get(2).unwrap();
        assert!((lat - 40.7).abs() < 1e-7);
        assert!((lon - (-74.0)).abs() < 1e-7);
    }

    #[test]
    fn dense_store_errors_on_node_id_exceeding_max() {
        let mut writer = NodeStoreWriter::new_dense_temp(100).unwrap();

        // Node ID within bounds should succeed
        assert!(writer.put(99, 51.5, -0.1).is_ok());

        // Node ID at boundary should fail
        let result = writer.put(100, 51.5, -0.1);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("exceeds"));
    }

    #[test]
    fn dense_store_handles_very_large_limit() {
        // 16B nodes * 8 bytes = 128GB file.
        // This should succeed on systems with sparse file support without using 128GB of actual disk.
        let result = NodeStoreWriter::new_dense_temp(16_000_000_000);
        match result {
            Ok(_) => {}
            Err(e) => {
                // If the OS/filesystem doesn't support large sparse files, we might get an error.
                // But on modern macOS (APFS) this should work fine.
                tracing::warn!(
                    "Large dense store initialization failed (likely no sparse file support): {}",
                    e
                );
            }
        }
    }

    #[test]
    fn dense_store_returns_none_for_out_of_bounds() {
        let writer = NodeStoreWriter::new_dense_temp(100).unwrap();
        let reader = writer.finalize().unwrap();

        assert!(reader.get(100).is_none());
        assert!(reader.get(1000).is_none());
    }

    #[test]
    fn dense_store_returns_none_for_unwritten_nodes() {
        let mut writer = NodeStoreWriter::new_dense_temp(1000).unwrap();
        writer.put(40, 51.5, -0.1).unwrap();
        // A node really located at lat 0, lon 0 is not an empty slot.
        writer.put(41, 0.0, 0.0).unwrap();
        let reader = writer.finalize().unwrap();

        assert!(reader.get(40).is_some());
        assert_eq!(reader.get(41), Some((0.0, 0.0)));
        // Same block as a stored node, and a block nothing was stored in.
        assert_eq!(reader.get(50), None);
        assert_eq!(reader.get(900), None);

        let empty = NodeStoreWriter::new_dense_temp(100).unwrap();
        assert_eq!(empty.finalize().unwrap().get(50), None);
    }

    /// (lat, lon) derived from the ID and a salt.
    fn test_coords(id: u64, salt: u64) -> (f64, f64) {
        let lat = ((id * 7 + salt) % 1_700_000_000) as i64 - 850_000_000;
        let lon = ((id * 13 + salt) % 3_500_000_000) as i64 - 1_750_000_000;
        (fixed_to_degrees(lat as i32), fixed_to_degrees(lon as i32))
    }

    /// The node reads back as what the cache's fixed-point encoding makes of
    /// `test_coords(id, salt)`.
    fn assert_node(reader: &NodeStoreReader, id: u64, salt: u64) {
        let (lat, lon) = test_coords(id, salt);
        let expected = (
            fixed_to_degrees(degrees_to_fixed(lon)),
            fixed_to_degrees(degrees_to_fixed(lat)),
        );
        assert_eq!(reader.get(id), Some(expected), "node {id}");
    }

    /// Dense store whose writer keeps only `window_blocks` blocks in memory.
    fn dense_writer_with_window(max_nodes: u64, window_blocks: usize) -> NodeStoreWriter {
        let mut writer = NodeStoreWriter::new_dense_temp(max_nodes).unwrap();
        match &mut writer.inner {
            NodeStoreWriterImpl::Dense(store) => store.window_blocks = window_blocks,
            _ => unreachable!("new_dense_temp creates a dense store"),
        }
        writer
    }

    #[test]
    fn dense_store_stores_only_touched_blocks() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nodes.cache");
        let mut writer = NodeStoreWriter::new_dense(&path, 1_000_000).unwrap();
        // Three blocks, far apart and out of order; two nodes share one.
        for id in [900_000u64, 5, 500_000, 6] {
            let (lat, lon) = test_coords(id, 0);
            writer.put(id, lat, lon).unwrap();
        }
        let reader = writer.finalize().unwrap();

        assert_eq!(
            std::fs::metadata(&path).unwrap().len(),
            3 * DENSE_BLOCK_BYTES as u64
        );
        for id in [900_000u64, 5, 500_000, 6] {
            assert_node(&reader, id, 0);
        }
        // Unwritten nodes are missing, in touched and untouched blocks.
        assert_eq!(reader.get(7), None);
        assert_eq!(reader.get(250_000), None);
        assert_eq!(reader.get(999_999), None);
        assert_eq!(reader.get(1_000_000), None);
    }

    #[test]
    fn dense_store_accepts_last_id_of_a_partial_block() {
        let max_nodes = DENSE_BLOCK_NODES * 3 + 1;
        let mut writer = NodeStoreWriter::new_dense_temp(max_nodes).unwrap();
        let id = max_nodes - 1;
        let (lat, lon) = test_coords(id, 0);
        writer.put(id, lat, lon).unwrap();
        assert!(writer.put(max_nodes, lat, lon).is_err());
        let reader = writer.finalize().unwrap();
        assert_node(&reader, id, 0);
        assert_eq!(reader.get(max_nodes), None);
    }

    #[test]
    fn dense_store_handles_writes_behind_the_window() {
        // More blocks than the writer keeps in memory, so the first ones are
        // on disk when they are written again.
        let blocks = 301u64;
        let max_nodes = blocks * DENSE_BLOCK_NODES;
        let mut writer = dense_writer_with_window(max_nodes, 16);
        for block in 0..blocks {
            let id = block * DENSE_BLOCK_NODES + block % DENSE_BLOCK_NODES;
            let (lat, lon) = test_coords(id, 0);
            writer.put(id, lat, lon).unwrap();
        }
        // Second visit, newest block first: overwrite the node of every
        // third block and add a neighbour in every block.
        for block in (0..blocks).rev() {
            let id = block * DENSE_BLOCK_NODES + block % DENSE_BLOCK_NODES;
            if block % 3 == 0 {
                let (lat, lon) = test_coords(id, 1);
                writer.put(id, lat, lon).unwrap();
            }
            let neighbour = block * DENSE_BLOCK_NODES + (block + 1) % DENSE_BLOCK_NODES;
            let (lat, lon) = test_coords(neighbour, 2);
            writer.put(neighbour, lat, lon).unwrap();
        }
        let reader = writer.finalize().unwrap();

        for block in 0..blocks {
            let id = block * DENSE_BLOCK_NODES + block % DENSE_BLOCK_NODES;
            assert_node(&reader, id, u64::from(block % 3 == 0));
            let neighbour = block * DENSE_BLOCK_NODES + (block + 1) % DENSE_BLOCK_NODES;
            assert_node(&reader, neighbour, 2);
            let untouched = block * DENSE_BLOCK_NODES + (block + 2) % DENSE_BLOCK_NODES;
            assert_eq!(reader.get(untouched), None);
        }
    }

    #[test]
    fn dense_store_matches_memory_store_for_scattered_unsorted_ids() {
        let max_nodes = 2_000_000u64;
        let mut dense = dense_writer_with_window(max_nodes, 64);
        let mut memory = NodeStoreWriter::new_memory();
        let mut ids = Vec::new();
        let mut state = 0x9E37_79B9_7F4A_7C15u64;
        for i in 0..20_000u64 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            // Short runs of consecutive IDs at random places, with repeats.
            let id = (state % (max_nodes - 16)) + i % 16;
            let (lat, lon) = test_coords(id, i);
            dense.put(id, lat, lon).unwrap();
            memory.put(id, lat, lon).unwrap();
            ids.push(id);
        }
        let dense = dense.finalize().unwrap();
        let memory = memory.finalize().unwrap();
        for id in ids {
            assert!(memory.get(id).is_some());
            assert_eq!(dense.get(id), memory.get(id), "node {id}");
            // Neighbours that were not stored are missing in both.
            assert_eq!(dense.get(id + 16), memory.get(id + 16), "node {}", id + 16);
        }
    }

    // ============================================
    // Pack/unpack coords tests
    // ============================================

    #[test]
    fn pack_unpack_roundtrip() {
        let test_cases = vec![
            (51.5073509, -0.1277583),
            (40.7127753, -74.0059728),
            (35.6761919, 139.6503106),
            (-33.8688197, 151.2092955),
            (0.0, 0.0),
            (90.0, 180.0),
            (-90.0, -180.0),
        ];

        for (lat, lon) in test_cases {
            let packed = pack_coords(lat, lon);
            let (unpacked_lon, unpacked_lat) = unpack_coords(packed);

            assert!(
                (lat - unpacked_lat).abs() < 1e-7,
                "lat mismatch: {lat} vs {unpacked_lat}"
            );
            assert!(
                (lon - unpacked_lon).abs() < 1e-7,
                "lon mismatch: {lon} vs {unpacked_lon}"
            );
        }
    }

    /// What one fixed-point value `k` (1e-7 degrees) has to satisfy for a
    /// default-granularity coordinate to be the same `f64` as a point and as
    /// a way vertex, and to be stored as itself: by the integer path the
    /// passes use, by the float path (`f64` in, for callers that have
    /// nothing else), and by the float path as it was before either existed
    /// (`1e-9 * nanodegrees`, truncated), so that caches hold what they held.
    fn fixed_point_conversions_agree(k: i32) -> bool {
        let nano = i64::from(k) * 100;
        let from_cache = fixed_to_degrees(k);
        // The PBF value at granularity 100, as a point feature gets it.
        let from_pbf = nanodegrees_to_degrees(nano);
        let previously_stored = ((1e-9 * nano as f64) * SCALE_FACTOR) as i32;
        from_cache.to_bits() == from_pbf.to_bits()
            && nanodegrees_to_fixed(nano) == k
            && previously_stored == k
            && degrees_to_fixed(from_cache) == k
            && degrees_to_fixed(from_pbf) == k
            && unpack_coords(pack_coords(from_pbf, from_pbf)) == (from_cache, from_cache)
    }

    #[test]
    fn sampled_fixed_point_values_survive_the_cache_and_match_points() {
        let edges = [
            -1_800_000_000,
            -1_799_999_999,
            -900_000_000,
            -900_000_001,
            -899_999_999,
            -1,
            0,
            1,
            899_999_999,
            900_000_000,
            900_000_001,
            1_799_999_999,
            1_800_000_000,
        ];
        let sampled = (-1_800_000_000i32..=1_800_000_000).step_by(9973);
        for k in sampled.chain(edges) {
            assert!(fixed_point_conversions_agree(k), "k = {k}");
        }
    }

    /// Every coordinate a default-granularity PBF can hold: about 8 s on
    /// one core in release mode.
    #[test]
    #[ignore = "exhaustive (3.6e9 values); run in release mode"]
    fn every_fixed_point_value_survives_the_cache_and_matches_points() {
        for k in -1_800_000_000i32..=1_800_000_000 {
            assert!(fixed_point_conversions_agree(k), "k = {k}");
        }
    }

    #[test]
    fn packing_rounds_to_the_nearest_fixed_point_value() {
        // Truncation would store 0, 0, -1 -> 0 and 899_999_999 here.
        assert_eq!(degrees_to_fixed(0.6e-7), 1);
        assert_eq!(degrees_to_fixed(0.4e-7), 0);
        assert_eq!(degrees_to_fixed(-0.6e-7), -1);
        assert_eq!(degrees_to_fixed(-0.4e-7), 0);
        assert_eq!(degrees_to_fixed(89.999_999_96), 900_000_000);
        // Nanodegree values off the 1e-7 grid (granularity 1).
        assert_eq!(degrees_to_fixed(nanodegrees_to_degrees(149)), 1);
        assert_eq!(degrees_to_fixed(nanodegrees_to_degrees(151)), 2);
        assert_eq!(degrees_to_fixed(nanodegrees_to_degrees(-151)), -2);
        assert_eq!(degrees_to_fixed(nanodegrees_to_degrees(-149)), -1);
        // The coordinate that `1e-9 * nano` gets wrong by one bit.
        assert_eq!(nanodegrees_to_degrees(100).to_bits(), 1e-7f64.to_bits());
        assert_eq!(
            nanodegrees_to_degrees(40_712_775_300).to_bits(),
            40.7127753f64.to_bits()
        );
    }

    #[test]
    fn nanodegrees_round_to_the_nearest_fixed_point_value_ties_away_from_zero() {
        let cases = [
            (0, 0),
            (49, 0),
            (50, 1),
            (51, 1),
            (149, 1),
            (150, 2),
            (250, 3),
            (-49, 0),
            (-50, -1),
            (-51, -1),
            (-149, -1),
            (-150, -2),
            (-250, -3),
            (123_456_789, 1_234_568),
            (-123_456_789, -1_234_568),
            (90_000_000_000, 900_000_000),
            (-180_000_000_000, -1_800_000_000),
            (179_999_999_949, 1_799_999_999),
            (-179_999_999_950, -1_800_000_000),
            // Not coordinates: the cache holds its extreme, not a wrapped value.
            (i64::MAX, i32::MAX),
            (i64::MIN, i32::MIN),
            (214_748_364_750, i32::MAX),
            (-214_748_364_850, i32::MIN),
        ];
        for (nano, fixed) in cases {
            assert_eq!(nanodegrees_to_fixed(nano), fixed, "{nano}");
            // Symmetric about zero.
            if nano != i64::MIN && fixed != i32::MIN && fixed != i32::MAX {
                assert_eq!(nanodegrees_to_fixed(-nano), -fixed, "-{nano}");
            }
        }
        // Agrees with rounding the float wherever that is not a tie.
        for nano in (-180_000_000_000i64..=180_000_000_000).step_by(99_999_989) {
            if nano.rem_euclid(100) != 50 {
                assert_eq!(
                    nanodegrees_to_fixed(nano),
                    degrees_to_fixed(nanodegrees_to_degrees(nano)),
                    "{nano}"
                );
            }
        }
        let (lon, lat) = compressed::unpack_fixed(pack_fixed_coords(-3, 7));
        assert_eq!((lat, lon), (-3, 7));
        assert_eq!(pack_fixed_coords(-3, 7), pack_coords(-3e-7, 7e-7));
    }

    #[test]
    fn only_blocks_off_the_fixed_point_grid_are_finer_than_the_cache() {
        assert!(!block_is_finer_than_cache(100, 0, 0));
        assert!(!block_is_finer_than_cache(1000, 0, -300));
        assert!(block_is_finer_than_cache(1, 0, 0));
        assert!(block_is_finer_than_cache(150, 0, 0));
        assert!(block_is_finer_than_cache(100, 50, 0));
        assert!(block_is_finer_than_cache(100, 0, -1));
    }

    // ============================================
    // All stores equivalence tests
    // ============================================

    #[test]
    fn all_stores_produce_same_results() {
        let test_coords = vec![
            (1u64, 51.5073509, -0.1277583),
            (2, 40.7127753, -74.0059728),
            (3, 35.6761919, 139.6503106),
            (4, -33.8688197, 151.2092955),
        ];

        // Memory store
        let mut mem_writer = NodeStoreWriter::new_memory();
        for (id, lat, lon) in &test_coords {
            mem_writer.put(*id, *lat, *lon).unwrap();
        }
        let mem_reader = mem_writer.finalize().unwrap();

        // Sparse store
        let mut sparse_writer = NodeStoreWriter::new_sparse().unwrap();
        for (id, lat, lon) in &test_coords {
            sparse_writer.put(*id, *lat, *lon).unwrap();
        }
        let sparse_reader = sparse_writer.finalize().unwrap();

        // Dense store
        let mut dense_writer = NodeStoreWriter::new_dense_temp(1000).unwrap();
        for (id, lat, lon) in &test_coords {
            dense_writer.put(*id, *lat, *lon).unwrap();
        }
        let dense_reader = dense_writer.finalize().unwrap();

        // Compare results
        for (id, _, _) in &test_coords {
            let mem_result = mem_reader.get(*id).unwrap();
            let sparse_result = sparse_reader.get(*id).unwrap();
            let dense_result = dense_reader.get(*id).unwrap();

            assert!(
                (mem_result.0 - sparse_result.0).abs() < 1e-10,
                "lon mismatch between memory and sparse for node {id}"
            );
            assert!(
                (mem_result.1 - sparse_result.1).abs() < 1e-10,
                "lat mismatch between memory and sparse for node {id}"
            );
            assert!(
                (mem_result.0 - dense_result.0).abs() < 1e-10,
                "lon mismatch between memory and dense for node {id}"
            );
            assert!(
                (mem_result.1 - dense_result.1).abs() < 1e-10,
                "lat mismatch between memory and dense for node {id}"
            );
        }
    }
}
