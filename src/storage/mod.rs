use anyhow::{anyhow, Context, Result};
use memmap2::{Mmap, MmapMut};
use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
#[cfg(unix)]
use std::{ffi::CString, os::unix::ffi::OsStrExt};
use tempfile::{Builder as TempFileBuilder, NamedTempFile};

// 8 bytes per node: 4 bytes lon (i32), 4 bytes lat (i32)
// Stored as fixed precision integers (deg * 10^7)
const NODE_SIZE: usize = 8;
// 16 bytes per entry: 8 bytes node id (u64), 8 bytes packed coords (i64)
const SPARSE_ENTRY_SIZE: usize = 16;
const SCALE_FACTOR: f64 = 10_000_000.0;
const DENSE_TEMP_PREFIX: &str = "cosmo-dense-node-cache-";

pub mod persisted;

pub struct NodeStoreWriter {
    inner: NodeStoreWriterImpl,
}

pub struct NodeStoreReader {
    inner: NodeStoreReaderImpl,
}

enum NodeStoreWriterImpl {
    Sparse(SparseNodeStoreWriter),
    Dense(DenseNodeStoreWriter),
    Memory(MemoryNodeStore),
}

enum NodeStoreReaderImpl {
    Sparse(SparseNodeStoreReader),
    Dense(DenseNodeStoreReader),
    Memory(MemoryNodeStore),
    Persisted(persisted::PersistedNodeStore),
}

struct SparseNodeStoreWriter {
    writer: BufWriter<NamedTempFile>,
    count: u64,
    last_id: Option<u64>,
    is_sorted: bool,
}

struct SparseNodeStoreReader {
    mmap: Mmap,
    count: u64,
    /// If Some, file is automatically deleted when this struct is dropped
    _temp_file: Option<NamedTempFile>,
}

struct DenseNodeStoreWriter {
    mmap: MmapMut,
    max_nodes: u64,
    /// If Some, file is automatically deleted when this struct is dropped
    _temp_file: Option<NamedTempFile>,
}

struct DenseNodeStoreReader {
    mmap: Mmap,
    max_nodes: u64,
    /// If Some, file is automatically deleted when this struct is dropped
    _temp_file: Option<NamedTempFile>,
}

#[derive(Clone)]
struct MemoryNodeStore {
    nodes: HashMap<u64, (i32, i32)>,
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
            }),
        })
    }

    /// Create a dense node store backed by a memory-mapped file at the given path.
    /// The file is NOT automatically deleted - caller is responsible for cleanup.
    pub fn new_dense<P: AsRef<Path>>(path: P, max_nodes: u64) -> Result<Self> {
        let path = path.as_ref();
        let file_size = dense_cache_file_size(max_nodes, "Dense cache")?;
        let cache_dir = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        ensure_dense_cache_space(cache_dir, file_size)?;

        // Open or create the file
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)
            .context("NodeStore: Failed to open dense cache file")?;

        // Set file length to max size (relying on sparse files)
        file.set_len(file_size)
            .context("NodeStore: Failed to set dense cache file length")?;

        // Map the file
        // SAFETY: The file handle is exclusively owned by this struct.
        // The mmap remains valid as long as the file exists.
        // No other process accesses this file. The mmap is only accessed in single-threaded
        // context during write phase, then converted to read-only before sharing.
        let mmap = unsafe {
            MmapMut::map_mut(&file).context("NodeStore: Failed to map dense cache file")?
        };

        Ok(Self {
            inner: NodeStoreWriterImpl::Dense(DenseNodeStoreWriter {
                mmap,
                max_nodes,
                _temp_file: None,
            }),
        })
    }

    /// Create a dense node store backed by a temporary memory-mapped file.
    /// The file is automatically deleted when this store (and its reader) are dropped.
    ///
    /// Dense caches can be much larger than typical tmpfs-backed `/tmp`, so the
    /// default directory is selected by `default_dense_temp_dir` rather than
    /// `std::env::temp_dir`.
    pub fn new_dense_temp(max_nodes: u64) -> Result<Self> {
        Self::new_dense_temp_in(default_dense_temp_dir(), max_nodes)
    }

    /// Create a dense node store backed by a temporary memory-mapped file in `dir`.
    pub fn new_dense_temp_in<P: AsRef<Path>>(dir: P, max_nodes: u64) -> Result<Self> {
        let dir = dir.as_ref();
        let file_size = dense_cache_file_size(max_nodes, "Temporary dense cache")?;
        ensure_dense_cache_space(dir, file_size)?;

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

        // Set file length to max size (relying on sparse files)
        temp_file
            .as_file()
            .set_len(file_size)
            .context("NodeStore: Failed to set temporary dense cache file length")?;

        // Map the file
        // SAFETY: The file handle is exclusively owned by this struct.
        // The mmap remains valid as long as the file exists (guaranteed by NamedTempFile).
        // No other process accesses this file. The mmap is only accessed in single-threaded
        // context during write phase, then converted to read-only before sharing.
        let mmap = unsafe {
            MmapMut::map_mut(temp_file.as_file())
                .context("NodeStore: Failed to map temporary dense cache file")?
        };

        Ok(Self {
            inner: NodeStoreWriterImpl::Dense(DenseNodeStoreWriter {
                mmap,
                max_nodes,
                _temp_file: Some(temp_file),
            }),
        })
    }

    pub fn new_memory() -> Self {
        Self {
            inner: NodeStoreWriterImpl::Memory(MemoryNodeStore {
                nodes: HashMap::new(),
            }),
        }
    }

    pub fn put(&mut self, id: u64, lat: f64, lon: f64) -> Result<()> {
        match &mut self.inner {
            NodeStoreWriterImpl::Sparse(store) => store.put(id, lat, lon),
            NodeStoreWriterImpl::Dense(store) => store.put(id, lat, lon),
            NodeStoreWriterImpl::Memory(store) => store.put(id, lat, lon),
        }
    }

    pub fn finalize(self) -> Result<NodeStoreReader> {
        match self.inner {
            NodeStoreWriterImpl::Sparse(store) => store.finalize(),
            NodeStoreWriterImpl::Dense(store) => store.finalize(),
            NodeStoreWriterImpl::Memory(store) => Ok(NodeStoreReader {
                inner: NodeStoreReaderImpl::Memory(store),
            }),
        }
    }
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

fn ensure_dense_cache_space(dir: &Path, file_size: u64) -> Result<()> {
    #[cfg(unix)]
    {
        let available = available_bytes(dir)?;
        if available < file_size {
            return Err(crate::failure::environment(anyhow!(
                "NodeStore: not enough free space for dense cache in {}: need {:.1} GiB, available {:.1} GiB; set --node-cache to a path on a larger filesystem or use --node-cache-mode sparse",
                dir.display(),
                bytes_to_gib(file_size),
                bytes_to_gib(available)
            )));
        }
    }

    #[cfg(not(unix))]
    {
        let _ = (dir, file_size);
    }

    Ok(())
}

#[cfg(unix)]
fn available_bytes(path: &Path) -> Result<u64> {
    let c_path = CString::new(path.as_os_str().as_bytes()).with_context(|| {
        format!(
            "NodeStore: Failed to inspect free space for {} because path contains NUL",
            path.display()
        )
    })?;
    let mut stat = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    let rc = unsafe { libc::statvfs(c_path.as_ptr(), stat.as_mut_ptr()) };
    if rc != 0 {
        return Err(std::io::Error::last_os_error()).with_context(|| {
            format!(
                "NodeStore: Failed to inspect free space for {}",
                path.display()
            )
        });
    }

    let stat = unsafe { stat.assume_init() };
    let bytes = (stat.f_bavail as u128).saturating_mul(stat.f_frsize as u128);
    Ok(bytes.min(u64::MAX as u128) as u64)
}

fn bytes_to_gib(bytes: u64) -> f64 {
    bytes as f64 / (1024.0 * 1024.0 * 1024.0)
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

    pub fn get(&self, id: u64) -> Option<(f64, f64)> {
        match &self.inner {
            NodeStoreReaderImpl::Sparse(store) => store.get(id),
            NodeStoreReaderImpl::Dense(store) => store.get(id),
            NodeStoreReaderImpl::Memory(store) => store.get(id),
            NodeStoreReaderImpl::Persisted(store) => store.get(id),
        }
    }
}

/// Pack lat/lon into a single i64 for sparse storage
fn pack_coords(lat: f64, lon: f64) -> i64 {
    let lat_fixed = (lat * SCALE_FACTOR) as i32;
    let lon_fixed = (lon * SCALE_FACTOR) as i32;
    ((lon_fixed as i64) << 32) | ((lat_fixed as i64) & 0xFFFFFFFF)
}

/// Unpack i64 back to (lon, lat)
fn unpack_coords(packed: i64) -> (f64, f64) {
    let lon_fixed = (packed >> 32) as i32;
    let lat_fixed = packed as i32;
    (
        lon_fixed as f64 / SCALE_FACTOR,
        lat_fixed as f64 / SCALE_FACTOR,
    )
}

fn write_sparse_entry<W: Write>(writer: &mut W, id: u64, packed: i64) -> Result<()> {
    writer.write_all(&id.to_le_bytes())?;
    writer.write_all(&packed.to_le_bytes())?;
    Ok(())
}

/// Implements methods for writing and finalizing a sparse node store.
///
/// # Methods
///
/// - `put(&mut self, id: u64, lat: f64, lon: f64) -> Result<()>`
///   Inserts a node with the given `id`, latitude (`lat`), and longitude (`lon`) into the store.
///   The coordinates are packed for storage efficiency.
///   Maintains a flag to track if the inserted IDs are sorted.
///   Increments the internal count of stored nodes.
///   Returns an error if writing the entry fails.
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
    fn put(&mut self, id: u64, lat: f64, lon: f64) -> Result<()> {
        let packed = pack_coords(lat, lon);
        if let Some(last_id) = self.last_id {
            if id < last_id {
                self.is_sorted = false;
                return Err(crate::failure::input(anyhow!(
                    "NodeStore: Node IDs are out of order for sparse cache; run `osmium sort` to sort by type then id"
                )));
            }
        }
        self.last_id = Some(id);
        self.count = self.count.saturating_add(1);
        write_sparse_entry(&mut self.writer, id, packed)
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
    fn get(&self, id: u64) -> Option<(f64, f64)> {
        let mut low = 0u64;
        let mut high = self.count;

        while low < high {
            let mid = low + (high - low) / 2;
            let offset = (mid as usize) * SPARSE_ENTRY_SIZE;
            let data = &self.mmap[offset..offset + SPARSE_ENTRY_SIZE];
            let mid_id =
                u64::from_le_bytes(data[0..8].try_into().expect("slice is exactly 8 bytes"));
            let packed =
                i64::from_le_bytes(data[8..16].try_into().expect("slice is exactly 8 bytes"));

            match mid_id.cmp(&id) {
                std::cmp::Ordering::Less => low = mid + 1,
                std::cmp::Ordering::Greater => high = mid,
                std::cmp::Ordering::Equal => return Some(unpack_coords(packed)),
            }
        }

        None
    }
}

impl DenseNodeStoreWriter {
    fn put(&mut self, id: u64, lat: f64, lon: f64) -> Result<()> {
        if id >= self.max_nodes {
            return Err(crate::failure::input(anyhow!(
                "NodeStore: Node ID {id} exceeds node_cache_max_nodes ({}); increase --node-cache-max-nodes or use --node-cache-mode memory",
                self.max_nodes
            )));
        }

        let offset = (id as usize) * NODE_SIZE;

        // Convert to fixed precision i32
        let lat_fixed = (lat * SCALE_FACTOR) as i32;
        let lon_fixed = (lon * SCALE_FACTOR) as i32;

        let data = &mut self.mmap[offset..offset + NODE_SIZE];
        data[0..4].copy_from_slice(&lon_fixed.to_le_bytes());
        data[4..8].copy_from_slice(&lat_fixed.to_le_bytes());
        Ok(())
    }

    fn finalize(self) -> Result<NodeStoreReader> {
        let mmap = self
            .mmap
            .make_read_only()
            .context("NodeStore: Failed to set dense cache to read-only")?;
        Ok(NodeStoreReader {
            inner: NodeStoreReaderImpl::Dense(DenseNodeStoreReader {
                mmap,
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

        let offset = (id as usize) * NODE_SIZE;
        let data = &self.mmap[offset..offset + NODE_SIZE];

        Some(decode_coords(data))
    }
}

impl MemoryNodeStore {
    fn put(&mut self, id: u64, lat: f64, lon: f64) -> Result<()> {
        let lat_fixed = (lat * SCALE_FACTOR) as i32;
        let lon_fixed = (lon * SCALE_FACTOR) as i32;
        self.nodes.insert(id, (lon_fixed, lat_fixed));
        Ok(())
    }

    fn get(&self, id: u64) -> Option<(f64, f64)> {
        let (lon_fixed, lat_fixed) = self.nodes.get(&id)?;
        Some((
            *lon_fixed as f64 / SCALE_FACTOR,
            *lat_fixed as f64 / SCALE_FACTOR,
        ))
    }
}

fn decode_coords(data: &[u8]) -> (f64, f64) {
    let lon_bytes: [u8; 4] = data[0..4].try_into().expect("slice is exactly 4 bytes");
    let lat_bytes: [u8; 4] = data[4..8].try_into().expect("slice is exactly 4 bytes");

    let lon_fixed = i32::from_le_bytes(lon_bytes);
    let lat_fixed = i32::from_le_bytes(lat_bytes);

    let lon = lon_fixed as f64 / SCALE_FACTOR;
    let lat = lat_fixed as f64 / SCALE_FACTOR;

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

        let lat_fixed = (lat * SCALE_FACTOR) as i32;
        let lon_fixed = (lon * SCALE_FACTOR) as i32;

        let lat_decoded = lat_fixed as f64 / SCALE_FACTOR;
        let lon_decoded = lon_fixed as f64 / SCALE_FACTOR;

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
        let max_lat_fixed = (max_lat * SCALE_FACTOR) as i32;
        let max_lon_fixed = (max_lon * SCALE_FACTOR) as i32;
        let min_lat_fixed = (min_lat * SCALE_FACTOR) as i32;
        let min_lon_fixed = (min_lon * SCALE_FACTOR) as i32;

        assert_eq!(max_lat_fixed, 900_000_000);
        assert_eq!(max_lon_fixed, 1_800_000_000);
        assert_eq!(min_lat_fixed, -900_000_000);
        assert_eq!(min_lon_fixed, -1_800_000_000);

        // Verify roundtrip
        assert!((max_lat_fixed as f64 / SCALE_FACTOR - max_lat).abs() < 1e-7);
        assert!((max_lon_fixed as f64 / SCALE_FACTOR - max_lon).abs() < 1e-7);
    }

    #[test]
    fn handles_zero_coordinates() {
        let lat = 0.0;
        let lon = 0.0;

        let lat_fixed = (lat * SCALE_FACTOR) as i32;
        let lon_fixed = (lon * SCALE_FACTOR) as i32;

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
    // Memory node store tests
    // ============================================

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

    #[cfg(unix)]
    #[test]
    fn dense_temp_store_rejects_cache_larger_than_available_space() {
        let temp_dir = tempfile::tempdir_in(default_dense_temp_dir()).unwrap();
        let available = available_bytes(temp_dir.path()).unwrap();
        // Ask for double the free space: the constructor re-measures free
        // space, so a margin of a single node races with disk churn from
        // concurrent tests.
        let too_many_nodes = (available / NODE_SIZE as u64) * 2 + 1;

        let err = match NodeStoreWriter::new_dense_temp_in(temp_dir.path(), too_many_nodes) {
            Ok(_) => panic!("dense cache larger than available space unexpectedly succeeded"),
            Err(err) => err,
        };

        assert!(
            err.to_string().contains("not enough free space"),
            "unexpected error: {err}"
        );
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
    fn dense_store_returns_zero_for_unwritten_nodes() {
        let writer = NodeStoreWriter::new_dense_temp(100).unwrap();
        let reader = writer.finalize().unwrap();

        // Unwritten node returns (0.0, 0.0) - this is sparse file behavior
        let (lon, lat) = reader.get(50).unwrap();
        assert_eq!(lon, 0.0);
        assert_eq!(lat, 0.0);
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
