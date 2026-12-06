//! Persisted, reusable, read-only node cache file.
//!
//! A node cache built once for an immutable input (`cosmo index-nodes`) and
//! opened read-only by any number of `convert` runs (`--node-cache-file`).
//! Unlike the per-run caches in the parent module, the file is self-describing
//! and tied to the input it was built from.
//!
//! # File format (version 1)
//!
//! All integers are little-endian. The file is a fixed 4096-byte header
//! followed by the payload; nothing follows the payload.
//!
//! | Offset | Size | Field |
//! |---|---|---|
//! | 0 | 8 | magic `COSMONC\0` |
//! | 8 | 4 | format version (`1`) |
//! | 12 | 4 | layout kind (`1` = sparse sorted array, `3` = compressed blocks; `2` dense is reserved) |
//! | 16 | 4 | header length in bytes = payload offset (`4096`) |
//! | 20 | 4 | entry size in bytes (`16` for the sparse layout, `0` for compressed blocks) |
//! | 24 | 8 | node count |
//! | 32 | 8 | max node ID (`0` when there are no nodes) |
//! | 40 | 8 | payload length in bytes |
//! | 48 | 8 | input length in bytes |
//! | 56 | 4 | input identity scheme (`1`, see [`InputIdentity`]) |
//! | 60 | 4 | flags (bit 0: full input SHA-256 present) |
//! | 64 | 32 | input sample digest |
//! | 96 | 32 | SHA-256 of the whole input (zero unless flag bit 0) |
//! | 128 | 32 | SHA-256 of header bytes 0..128 |
//! | 160 | 3936 | zero padding (sparse layout); the compressed layout stores its geometry and a second checksum in bytes 160..288, see [`super::compressed`] |
//!
//! Sparse payload: `node count` entries of 16 bytes, sorted by node ID: node
//! ID (`u64`), then packed coordinates (`i64`: longitude × 10^7 in the high 32
//! bits, latitude × 10^7 in the low 32 bits). This is byte-for-byte the
//! per-run sparse cache, so lookups return identical coordinates.
//!
//! The compressed block layout (kind `3`) is documented in
//! [`super::compressed`]. It keeps format version 1: a reader that predates it
//! rejects the file by its layout kind, before interpreting anything else.
//!
//! The file contains no timestamps or paths: building twice from the same
//! input with the same options yields identical bytes.
//!
//! # What opening checks
//!
//! [`PersistedNodeStore::open`] is O(1) in the size of both files: it reads
//! the header, stats the cache, reads a bounded sample of the input, and the
//! first and last payload entries. It rejects a file that is shorter than a
//! header, has the wrong magic, an unsupported version or layout, a header
//! whose checksum does not match, a length different from header + payload
//! (truncated or with trailing bytes), boundary entries that contradict the
//! header, or an input whose length or sample digest differ from the recorded
//! ones. Every rejection is an `environment` failure with code
//! `node_cache_unusable`: the file is supplied by whoever operates the
//! machine, not by the request.
//!
//! It does **not** read the payload, so it cannot detect corrupted payload
//! bytes in a file of the right length; and the sample digest is not a
//! content hash of the input (see [`InputIdentity`]). The file must not be
//! modified or truncated while a process has it mapped.
//!
//! [`PersistedNodeStore::verify_full`] (`index-nodes --verify FILE --full`)
//! does read everything: it walks the payload, checking every structural
//! property the layout has, and computes the SHA-256 of the file. A flipped
//! bit inside a coordinate (or a node ID that stays in order) is structurally
//! valid; only comparing that digest with the one reported by the build
//! detects it.

use anyhow::{anyhow, Context, Result};
use memmap2::Mmap;
use rayon::prelude::*;
use sha2::{Digest, Sha256};
use std::fs::File;
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use tempfile::NamedTempFile;

use super::compressed::{self, Codec, CompressedReader};
use super::{unpack_coords, SPARSE_ENTRY_SIZE};
use crate::failure;

const MAGIC: [u8; 8] = *b"COSMONC\0";
pub const FORMAT_VERSION: u32 = 1;
const LAYOUT_SPARSE: u32 = 1;
pub(super) const HEADER_LEN: usize = 4096;
/// Header bytes covered by the header checksum.
const HEADER_CHECKED_LEN: usize = 128;
const IDENTITY_SCHEME: u32 = 1;
const FLAG_FULL_DIGEST: u32 = 1;
const TEMP_PREFIX: &str = ".cosmo-nodecache-";

const MIB: u64 = 1024 * 1024;
/// Inputs up to this size are sampled in full.
const SAMPLE_WHOLE_FILE_MAX: u64 = 8 * MIB;
const SAMPLE_EDGE_BYTES: u64 = MIB;
const SAMPLE_WINDOW_BYTES: u64 = 64 * 1024;
const SAMPLE_WINDOWS: u64 = 64;
const SAMPLE_DOMAIN: &[u8] = b"cosmo-input-sample-v1\0";

/// Identity of an input file, cheap to compute: its byte length and a SHA-256
/// over a bounded sample of its bytes.
///
/// Scheme 1 hashes a domain tag, the length, and then either the whole file
/// (up to 8 MiB) or the first 1 MiB, 64 windows of 64 KiB spread evenly over
/// the interior, and the last 1 MiB: about 6 MiB of reads whatever the input
/// size. The first window covers the PBF header blob.
///
/// This proves the file has the recorded length and the recorded bytes at the
/// sampled positions. A different snapshot of the same region differs in
/// length and in practically every compressed blob, so it is always caught; a
/// file of identical length that differs only between the sampled windows is
/// not. Pair it with a full digest verified where the file is ingested.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InputIdentity {
    pub len: u64,
    pub sample_digest: [u8; 32],
}

impl InputIdentity {
    pub fn of_file(path: &Path) -> Result<Self> {
        let mut file =
            File::open(path).with_context(|| format!("failed to open input {}", path.display()))?;
        let len = file
            .metadata()
            .with_context(|| format!("failed to stat input {}", path.display()))?
            .len();
        let mut hasher = Sha256::new();
        hasher.update(SAMPLE_DOMAIN);
        hasher.update(len.to_le_bytes());
        for (start, window_len) in sample_windows(len) {
            let mut buffer = vec![0u8; window_len as usize];
            file.seek(SeekFrom::Start(start))
                .and_then(|_| file.read_exact(&mut buffer))
                .with_context(|| format!("failed to read input sample of {}", path.display()))?;
            hasher.update(&buffer);
        }
        Ok(Self {
            len,
            sample_digest: hasher.finalize().into(),
        })
    }
}

/// `(offset, length)` of every sampled byte range, in hashing order.
fn sample_windows(len: u64) -> Vec<(u64, u64)> {
    if len <= SAMPLE_WHOLE_FILE_MAX {
        return if len == 0 { Vec::new() } else { vec![(0, len)] };
    }
    let mut windows = vec![(0, SAMPLE_EDGE_BYTES)];
    let first = SAMPLE_EDGE_BYTES;
    let last = len - SAMPLE_EDGE_BYTES - SAMPLE_WINDOW_BYTES;
    for index in 0..SAMPLE_WINDOWS {
        let step = (last - first) as u128 * index as u128 / (SAMPLE_WINDOWS - 1) as u128;
        windows.push((first + step as u64, SAMPLE_WINDOW_BYTES));
    }
    windows.push((len - SAMPLE_EDGE_BYTES, SAMPLE_EDGE_BYTES));
    windows
}

/// SHA-256 of a whole file, as `sha256sum` reports it. Linear in file size.
pub fn sha256_file(path: &Path) -> Result<[u8; 32]> {
    let mut file =
        File::open(path).with_context(|| format!("failed to open {}", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buffer = vec![0u8; MIB as usize];
    loop {
        let read = file
            .read(&mut buffer)
            .with_context(|| format!("failed to read {}", path.display()))?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(hasher.finalize().into())
}

pub fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes.iter().fold(String::new(), |mut out, byte| {
        let _ = write!(out, "{byte:02x}");
        out
    })
}

/// How a cache file stores its nodes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeCacheLayout {
    /// Sorted array of 16-byte entries, binary search.
    Sparse,
    /// Blocks of `block_size` nodes, bit-packed by `codec`, behind a block index.
    Compressed { codec: Codec, block_size: u32 },
}

/// What a cache file says about itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeCacheInfo {
    pub format_version: u32,
    pub node_count: u64,
    pub max_node_id: u64,
    /// Size of the whole cache file.
    pub file_len: u64,
    pub layout: NodeCacheLayout,
    /// SHA-256 of the whole cache file: known after a build and after a full
    /// verification, `None` after an ordinary open (which does not read it).
    pub file_sha256: Option<[u8; 32]>,
    pub input: InputIdentity,
    /// SHA-256 of the whole input, when it was recorded at build time.
    pub input_sha256: Option<[u8; 32]>,
}

impl NodeCacheInfo {
    pub fn layout(&self) -> &'static str {
        match self.layout {
            NodeCacheLayout::Sparse => "sparse",
            NodeCacheLayout::Compressed { .. } => "compressed",
        }
    }

    /// Block codec of the compressed layout.
    pub fn codec(&self) -> Option<&'static str> {
        match self.layout {
            NodeCacheLayout::Sparse => None,
            NodeCacheLayout::Compressed { codec, .. } => Some(codec.name()),
        }
    }

    /// Nodes per block of the compressed layout.
    pub fn block_size(&self) -> Option<u32> {
        match self.layout {
            NodeCacheLayout::Sparse => None,
            NodeCacheLayout::Compressed { block_size, .. } => Some(block_size),
        }
    }
}

pub(super) struct Header {
    pub(super) node_count: u64,
    pub(super) max_node_id: u64,
    pub(super) payload_len: u64,
    pub(super) input: InputIdentity,
    pub(super) input_sha256: Option<[u8; 32]>,
    /// Present for the compressed block layout, absent for sparse.
    pub(super) compressed: Option<compressed::Geometry>,
}

impl Header {
    fn encode(&self) -> [u8; HEADER_LEN] {
        let mut out = [0u8; HEADER_LEN];
        out[0..8].copy_from_slice(&MAGIC);
        out[8..12].copy_from_slice(&FORMAT_VERSION.to_le_bytes());
        let (layout, entry_size) = match self.compressed {
            None => (LAYOUT_SPARSE, SPARSE_ENTRY_SIZE as u32),
            Some(_) => (compressed::LAYOUT_COMPRESSED, 0),
        };
        out[12..16].copy_from_slice(&layout.to_le_bytes());
        out[16..20].copy_from_slice(&(HEADER_LEN as u32).to_le_bytes());
        out[20..24].copy_from_slice(&entry_size.to_le_bytes());
        out[24..32].copy_from_slice(&self.node_count.to_le_bytes());
        out[32..40].copy_from_slice(&self.max_node_id.to_le_bytes());
        out[40..48].copy_from_slice(&self.payload_len.to_le_bytes());
        out[48..56].copy_from_slice(&self.input.len.to_le_bytes());
        out[56..60].copy_from_slice(&IDENTITY_SCHEME.to_le_bytes());
        let flags = if self.input_sha256.is_some() {
            FLAG_FULL_DIGEST
        } else {
            0
        };
        out[60..64].copy_from_slice(&flags.to_le_bytes());
        out[64..96].copy_from_slice(&self.input.sample_digest);
        if let Some(digest) = &self.input_sha256 {
            out[96..128].copy_from_slice(digest);
        }
        let checksum: [u8; 32] = Sha256::digest(&out[..HEADER_CHECKED_LEN]).into();
        out[128..160].copy_from_slice(&checksum);
        if let Some(geometry) = &self.compressed {
            geometry.encode_into(&mut out);
        }
        out
    }

    /// Decode and validate everything that can be judged from the header
    /// alone. Errors are plain; the caller names the file and classifies.
    fn decode(bytes: &[u8; HEADER_LEN]) -> Result<Self> {
        if bytes[0..8] != MAGIC {
            return Err(anyhow!("not a cosmo node cache file (bad magic)"));
        }
        let version = u32_at(bytes, 8);
        if version != FORMAT_VERSION {
            return Err(anyhow!(
                "unsupported node cache format version {version} (this cosmo reads version {FORMAT_VERSION}); rebuild it with `cosmo index-nodes`"
            ));
        }
        let checksum: [u8; 32] = Sha256::digest(&bytes[..HEADER_CHECKED_LEN]).into();
        if bytes[128..160] != checksum {
            return Err(anyhow!("header checksum mismatch (corrupt header)"));
        }
        let layout = u32_at(bytes, 12);
        let expected_entry_size = match layout {
            LAYOUT_SPARSE => SPARSE_ENTRY_SIZE,
            compressed::LAYOUT_COMPRESSED => 0,
            _ => return Err(anyhow!("unsupported node cache layout kind {layout}")),
        };
        let header_len = u32_at(bytes, 16);
        let entry_size = u32_at(bytes, 20);
        if header_len as usize != HEADER_LEN || entry_size as usize != expected_entry_size {
            return Err(anyhow!(
                "unsupported node cache geometry (header {header_len} bytes, entry {entry_size} bytes)"
            ));
        }
        let scheme = u32_at(bytes, 56);
        if scheme != IDENTITY_SCHEME {
            return Err(anyhow!("unsupported input identity scheme {scheme}"));
        }
        let node_count = u64_at(bytes, 24);
        let payload_len = u64_at(bytes, 40);
        let compressed = if layout == LAYOUT_SPARSE {
            if node_count.checked_mul(SPARSE_ENTRY_SIZE as u64) != Some(payload_len) {
                return Err(anyhow!(
                    "inconsistent header: {node_count} nodes do not fill a {payload_len}-byte payload"
                ));
            }
            None
        } else {
            Some(compressed::Geometry::decode(
                bytes,
                node_count,
                payload_len,
            )?)
        };
        let flags = u32_at(bytes, 60);
        Ok(Self {
            node_count,
            max_node_id: u64_at(bytes, 32),
            payload_len,
            input: InputIdentity {
                len: u64_at(bytes, 48),
                sample_digest: array_at(bytes, 64),
            },
            input_sha256: (flags & FLAG_FULL_DIGEST != 0).then(|| array_at(bytes, 96)),
            compressed,
        })
    }

    fn info(&self) -> NodeCacheInfo {
        NodeCacheInfo {
            format_version: FORMAT_VERSION,
            node_count: self.node_count,
            max_node_id: self.max_node_id,
            file_len: HEADER_LEN as u64 + self.payload_len,
            file_sha256: None,
            layout: match &self.compressed {
                None => NodeCacheLayout::Sparse,
                Some(geometry) => NodeCacheLayout::Compressed {
                    codec: geometry.codec,
                    block_size: geometry.block_size,
                },
            },
            input: self.input,
            input_sha256: self.input_sha256,
        }
    }
}

pub(super) fn u32_at(bytes: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(array_at(bytes, offset))
}

pub(super) fn u64_at(bytes: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(array_at(bytes, offset))
}

pub(super) fn array_at<const N: usize>(bytes: &[u8], offset: usize) -> [u8; N] {
    let mut out = [0u8; N];
    out.copy_from_slice(&bytes[offset..offset + N]);
    out
}

/// Coordinates as stored in a sparse entry; lets decoding workers do the
/// packing before handing entries to the single writer.
#[cfg(test)]
pub fn pack_entry_coords(lat: f64, lon: f64) -> i64 {
    super::pack_coords(lat, lon)
}

/// The directory a cache file's temporary siblings are created in.
pub(super) fn sibling_dir(destination: &Path) -> &Path {
    destination
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

/// A temporary file next to `destination`, positioned after a zeroed header.
pub(super) fn create_temp_sibling(destination: &Path) -> Result<BufWriter<NamedTempFile>> {
    let parent = sibling_dir(destination);
    let mut builder = tempfile::Builder::new();
    builder.prefix(TEMP_PREFIX);
    // NamedTempFile defaults to 0600; the cache is read by other processes
    // (and users), so ask for an ordinary umask-filtered mode.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(std::fs::Permissions::from_mode(0o666));
    }
    let temp = builder
        .tempfile_in(parent)
        .with_context(|| {
            format!(
                "Cannot create node cache temporary file in {} (the directory must exist and be writable)",
                parent.display()
            )
        })
        .map_err(failure::environment)?;
    let mut writer = BufWriter::with_capacity(1 << 20, temp);
    // Placeholder: a file abandoned at any point before `finish` has no magic.
    writer
        .write_all(&[0u8; HEADER_LEN])
        .context("Cannot write node cache file")
        .map_err(failure::environment)?;
    Ok(writer)
}

/// Write `header` over the placeholder, hash the finished file, sync, and
/// publish the temporary file under the destination name. The digest has to
/// be taken by reading the file back: the header comes first in the file and
/// is known last.
pub(super) fn publish(
    writer: BufWriter<NamedTempFile>,
    header: &Header,
    destination: &Path,
) -> Result<NodeCacheInfo> {
    let publish = move || -> Result<[u8; 32]> {
        let mut temp = writer
            .into_inner()
            .map_err(|error| error.into_error())
            .context("Cannot write node cache file")?;
        temp.seek(SeekFrom::Start(0))
            .context("Cannot write node cache header")?;
        temp.write_all(&header.encode())
            .context("Cannot write node cache header")?;
        temp.seek(SeekFrom::Start(0))
            .context("Cannot read back node cache file")?;
        let mut hasher = Sha256::new();
        let mut buffer = vec![0u8; MIB as usize];
        loop {
            let read = temp
                .read(&mut buffer)
                .context("Cannot read back node cache file")?;
            if read == 0 {
                break;
            }
            hasher.update(&buffer[..read]);
        }
        temp.as_file()
            .sync_all()
            .context("Cannot sync node cache file")?;
        temp.persist(destination)
            .map_err(|error| error.error)
            .with_context(|| format!("Cannot publish node cache {}", destination.display()))?;
        Ok(hasher.finalize().into())
    };
    let file_sha256 = publish().map_err(failure::environment)?;
    Ok(NodeCacheInfo {
        file_sha256: Some(file_sha256),
        ..header.info()
    })
}

/// Writes a cache file next to its destination and publishes it atomically.
///
/// Nothing exists at the destination until [`Self::finish`] succeeds; a
/// dropped writer removes its temporary file. An existing destination is
/// replaced: processes that already mapped the old file keep reading it.
pub struct PersistedNodeCacheWriter {
    writer: BufWriter<NamedTempFile>,
    destination: PathBuf,
    count: u64,
    last_id: Option<u64>,
    /// Scratch buffer of `put_packed_batch`, kept to avoid reallocating it.
    batch: Vec<u8>,
}

impl PersistedNodeCacheWriter {
    pub fn create(destination: &Path) -> Result<Self> {
        Ok(Self {
            writer: create_temp_sibling(destination)?,
            destination: destination.to_path_buf(),
            count: 0,
            last_id: None,
            batch: Vec::new(),
        })
    }

    /// Append one node. IDs must not decrease.
    #[cfg(test)]
    pub fn put_packed(&mut self, id: u64, packed: i64) -> Result<()> {
        self.put_packed_batch(&[(id, packed)])
    }

    /// Append a run of nodes with one write. IDs must not decrease, within
    /// the run or relative to what was appended before; nothing of a run
    /// that fails this is counted.
    pub fn put_packed_batch(&mut self, entries: &[(u64, i64)]) -> Result<()> {
        let mut bytes = std::mem::take(&mut self.batch);
        bytes.clear();
        bytes.reserve(entries.len() * SPARSE_ENTRY_SIZE);
        let mut last_id = self.last_id;
        for &(id, packed) in entries {
            if last_id.is_some_and(|last| id < last) {
                self.batch = bytes;
                return Err(failure::input(anyhow!(
                    "Node IDs are out of order; a node cache file needs an input sorted by type then id (run `osmium sort`)"
                )));
            }
            last_id = Some(id);
            bytes.extend_from_slice(&id.to_le_bytes());
            bytes.extend_from_slice(&packed.to_le_bytes());
        }
        let written = self.writer.write_all(&bytes);
        self.batch = bytes;
        written
            .context("Cannot write node cache file")
            .map_err(failure::environment)?;
        self.last_id = last_id;
        self.count += entries.len() as u64;
        Ok(())
    }

    /// Write the header, sync, and publish under the destination name.
    pub fn finish(
        self,
        input: InputIdentity,
        input_sha256: Option<[u8; 32]>,
    ) -> Result<NodeCacheInfo> {
        let header = Header {
            node_count: self.count,
            max_node_id: self.last_id.unwrap_or(0),
            payload_len: self.count * SPARSE_ENTRY_SIZE as u64,
            input,
            input_sha256,
            compressed: None,
        };
        publish(self.writer, &header, &self.destination)
    }
}

/// A cache file mapped read-only and shared: concurrent processes mapping the
/// same file share its pages in the page cache. Nothing is ever written.
pub(super) struct PersistedNodeStore {
    mmap: Mmap,
    count: u64,
    info: NodeCacheInfo,
    /// Present for the compressed block layout.
    compressed: Option<CompressedReader>,
}

impl PersistedNodeStore {
    /// Open `path` and verify that it is a complete cache built from `input`.
    /// See the module documentation for what is and is not checked.
    pub(super) fn open(path: &Path, input: &Path) -> Result<Self> {
        Self::open_inner(path, input)
            .with_context(|| format!("Node cache file {} cannot be used", path.display()))
            .map_err(failure::node_cache_unusable)
    }

    fn open_inner(path: &Path, input: &Path) -> Result<Self> {
        // Read-only: the file may live on a read-only mount.
        let mut file = File::open(path).context("failed to open")?;
        let file_len = file.metadata().context("failed to stat")?.len();
        if file_len < HEADER_LEN as u64 {
            return Err(anyhow!(
                "truncated: {file_len} bytes is shorter than the {HEADER_LEN}-byte header"
            ));
        }
        let mut header_bytes = [0u8; HEADER_LEN];
        file.read_exact(&mut header_bytes)
            .context("failed to read header")?;
        let header = Header::decode(&header_bytes)?;
        let expected_len = (HEADER_LEN as u64)
            .checked_add(header.payload_len)
            .ok_or_else(|| anyhow!("inconsistent header: payload length overflows"))?;
        if file_len != expected_len {
            let what = if file_len < expected_len {
                "truncated"
            } else {
                "has trailing bytes"
            };
            return Err(anyhow!(
                "{what}: header describes a {expected_len}-byte file, found {file_len} bytes"
            ));
        }
        usize::try_from(file_len).map_err(|_| anyhow!("too large to map on this platform"))?;

        let found = InputIdentity::of_file(input)?;
        if found != header.input {
            return Err(anyhow!(
                "it was built from a different input than {}: cache expects {} bytes with sample digest {}, input has {} bytes with sample digest {}",
                input.display(),
                header.input.len,
                hex(&header.input.sample_digest),
                found.len,
                hex(&found.sample_digest)
            ));
        }

        // SAFETY: the mapping is read-only and its length was checked against
        // the header above, so every access below stays inside it. The file
        // is documented as immutable while in use; as with any file mapping,
        // truncating it underneath a running process raises SIGBUS.
        let mmap = unsafe { Mmap::map(&file).context("failed to map")? };
        if mmap.len() as u64 != file_len {
            return Err(anyhow!("changed size while being opened"));
        }
        let compressed = match &header.compressed {
            Some(geometry) => Some(CompressedReader::open(
                &mmap,
                geometry,
                header.node_count,
                header.max_node_id,
            )?),
            None => None,
        };
        let store = Self {
            mmap,
            count: header.node_count,
            info: header.info(),
            compressed,
        };
        if store.compressed.is_none() && store.count > 0 {
            let first = store.entry(0).0;
            let last = store.entry(store.count - 1).0;
            if first > last || last != header.max_node_id {
                return Err(anyhow!(
                    "corrupt payload: boundary node IDs {first}..{last} contradict the header (max node ID {})",
                    header.max_node_id
                ));
            }
        }
        Ok(store)
    }

    pub(super) fn info(&self) -> &NodeCacheInfo {
        &self.info
    }

    /// `index` must be below `self.count`.
    #[inline]
    fn entry(&self, index: u64) -> (u64, i64) {
        let offset = HEADER_LEN + (index as usize) * SPARSE_ENTRY_SIZE;
        let data = &self.mmap[offset..offset + SPARSE_ENTRY_SIZE];
        (u64_at(data, 0), i64::from_le_bytes(array_at(data, 8)))
    }

    /// Read the whole file: check every structural property of the payload
    /// and return the SHA-256 of the file. The error says what is wrong and
    /// at which entry or block; the caller names the file and classifies.
    pub(super) fn verify_full(&self) -> Result<[u8; 32]> {
        let (walked, digest) = rayon::join(
            || match &self.compressed {
                Some(reader) => reader.verify_blocks(&self.mmap),
                None => self.verify_sparse_entries(),
            },
            || -> [u8; 32] { Sha256::digest(&self.mmap[..]).into() },
        );
        walked.map_err(|what| anyhow!("failed full verification: {what}"))?;
        Ok(digest)
    }

    /// Sparse layout: node IDs strictly increase from entry to entry. (That
    /// the entries fill the payload and that the last ID is the header's
    /// maximum was established at open.)
    fn verify_sparse_entries(&self) -> std::result::Result<(), String> {
        const CHUNK_ENTRIES: usize = 1 << 16;
        let payload = &self.mmap[HEADER_LEN..];
        let unordered = payload
            .par_chunks(CHUNK_ENTRIES * SPARSE_ENTRY_SIZE)
            .enumerate()
            .find_map_first(|(chunk_index, chunk)| {
                let base = chunk_index * CHUNK_ENTRIES;
                let mut previous = (base > 0).then(|| self.entry(base as u64 - 1).0);
                for (offset, entry) in chunk.chunks_exact(SPARSE_ENTRY_SIZE).enumerate() {
                    let id = u64_at(entry, 0);
                    if previous.is_some_and(|previous| id <= previous) {
                        return Some(base + offset);
                    }
                    previous = Some(id);
                }
                None
            });
        match unordered {
            Some(entry) => Err(format!(
                "entry {entry}: its node ID is not above the previous entry's"
            )),
            None => Ok(()),
        }
    }

    /// An error if a lookup met a block that contradicts the index or itself
    /// (compressed layout only; such a lookup answered "not found").
    pub(super) fn check_integrity(&self) -> Result<()> {
        match &self.compressed {
            Some(reader) if reader.is_corrupt() => Err(failure::node_cache_unusable(anyhow!(
                "Node cache file is corrupt: a lookup met a block that contradicts the block index, so node coordinates may be missing from the output; rebuild it with `cosmo index-nodes`"
            ))),
            _ => Ok(()),
        }
    }

    /// The plain lookup: the reference that the hinted lookup must match.
    #[cfg(test)]
    pub(super) fn get(&self, id: u64) -> Option<(f64, f64)> {
        if let Some(reader) = &self.compressed {
            return reader
                .get(&self.mmap, id)
                .map(|(lon, lat)| unpack_coords(compressed::pack_fixed(lon, lat)));
        }
        self.find(id).map(|(_, packed)| unpack_coords(packed))
    }

    /// [`Self::get`], reusing where the caller's previous lookup landed.
    #[inline]
    pub(super) fn get_hinted(
        &self,
        id: u64,
        position: &mut u64,
        block: &mut Option<compressed::BlockHint>,
    ) -> Option<(f64, f64)> {
        if let Some(reader) = &self.compressed {
            return reader
                .get_hinted(&self.mmap, id, block)
                .map(|(lon, lat)| unpack_coords(compressed::pack_fixed(lon, lat)));
        }
        let near = super::find_near(self.count, *position, id, |index| self.entry(index).0);
        let (found, packed) = match near {
            Some(found) => (found, self.entry(found).1),
            None => self.find(id)?,
        };
        *position = found;
        Some(unpack_coords(packed))
    }

    /// Binary search of the sparse entries: position and packed coordinates.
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::failure::{classify, FailureClass};
    use crate::storage::{NodeStoreReader, NodeStoreWriter};

    const NODES: [(u64, f64, f64); 4] = [
        (1, 51.5073509, -0.1277583),
        (2, 40.7127753, -74.0059728),
        (7, -33.8688197, 151.2092955),
        (13_000_000_000, 35.6761919, 139.6503106),
    ];

    fn input_file(dir: &Path, name: &str, len: usize) -> PathBuf {
        let path = dir.join(name);
        let bytes: Vec<u8> = (0..len).map(|i| (i * 31 % 251) as u8).collect();
        std::fs::write(&path, bytes).unwrap();
        path
    }

    fn build(cache: &Path, input: &Path, sha: bool) -> NodeCacheInfo {
        let mut writer = PersistedNodeCacheWriter::create(cache).unwrap();
        for (id, lat, lon) in NODES {
            writer.put_packed(id, pack_entry_coords(lat, lon)).unwrap();
        }
        writer
            .finish(
                InputIdentity::of_file(input).unwrap(),
                sha.then(|| sha256_file(input).unwrap()),
            )
            .unwrap()
    }

    fn rejected(cache: &Path, input: &Path) -> String {
        let error = match NodeStoreReader::open_persisted(cache, input) {
            Ok(_) => panic!("cache unexpectedly accepted"),
            Err(error) => error,
        };
        assert_eq!(classify(&error), FailureClass::Environment, "{error:#}");
        assert_eq!(failure::code(&error), Some(failure::NODE_CACHE_UNUSABLE));
        format!("{error:#}")
    }

    #[test]
    fn roundtrip_matches_the_per_run_sparse_cache() {
        let dir = tempfile::tempdir().unwrap();
        let input = input_file(dir.path(), "in.pbf", 1000);
        let cache = dir.path().join("in.nodecache");
        let info = build(&cache, &input, true);
        assert_eq!(info.node_count, 4);
        assert_eq!(info.max_node_id, 13_000_000_000);
        assert_eq!(info.file_len, std::fs::metadata(&cache).unwrap().len());
        assert_eq!(info.input.len, 1000);
        assert_eq!(info.input_sha256, Some(sha256_file(&input).unwrap()));

        let mut sparse = NodeStoreWriter::new_sparse().unwrap();
        for (id, lat, lon) in NODES {
            sparse.put(id, lat, lon).unwrap();
        }
        let sparse = sparse.finalize().unwrap();
        let persisted = NodeStoreReader::open_persisted(&cache, &input).unwrap();
        // The build knows the file's digest; an ordinary open does not read it.
        assert_eq!(info.file_sha256, Some(sha256_file(&cache).unwrap()));
        let opened = NodeCacheInfo {
            file_sha256: None,
            ..info.clone()
        };
        assert_eq!(persisted.persisted_info(), Some(&opened));
        assert_eq!(
            persisted.verify_persisted_full().unwrap().unwrap(),
            sha256_file(&cache).unwrap()
        );
        for id in [0, 1, 2, 3, 7, 8, 13_000_000_000, u64::MAX] {
            assert_eq!(persisted.get(id), sparse.get(id), "node {id}");
        }
        assert!(persisted.get(7).is_some());

        // Two readers of one file coexist; neither needs write access.
        let second = NodeStoreReader::open_persisted(&cache, &input).unwrap();
        assert_eq!(second.get(1), persisted.get(1));
    }

    #[test]
    fn building_is_deterministic_and_replaces_atomically() {
        let dir = tempfile::tempdir().unwrap();
        let input = input_file(dir.path(), "in.pbf", 1000);
        let cache = dir.path().join("in.nodecache");
        build(&cache, &input, false);
        let first = std::fs::read(&cache).unwrap();
        build(&cache, &input, false);
        assert_eq!(first, std::fs::read(&cache).unwrap());
        // No temporary file is left next to the cache.
        let names: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(names.len(), 2, "{names:?}");

        // An abandoned build publishes nothing.
        let other = dir.path().join("other.nodecache");
        drop(PersistedNodeCacheWriter::create(&other).unwrap());
        assert!(!other.exists());
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 2);
    }

    #[test]
    fn empty_cache_is_valid() {
        let dir = tempfile::tempdir().unwrap();
        let input = input_file(dir.path(), "in.pbf", 0);
        let cache = dir.path().join("in.nodecache");
        let writer = PersistedNodeCacheWriter::create(&cache).unwrap();
        let info = writer
            .finish(InputIdentity::of_file(&input).unwrap(), None)
            .unwrap();
        assert_eq!((info.node_count, info.file_len), (0, HEADER_LEN as u64));
        let reader = NodeStoreReader::open_persisted(&cache, &input).unwrap();
        assert!(reader.get(1).is_none());
    }

    #[test]
    fn unsorted_nodes_are_an_input_failure() {
        let dir = tempfile::tempdir().unwrap();
        let cache = dir.path().join("in.nodecache");
        let mut writer = PersistedNodeCacheWriter::create(&cache).unwrap();
        writer.put_packed(5, 0).unwrap();
        let error = writer.put_packed(4, 0).unwrap_err();
        assert_eq!(classify(&error), FailureClass::Input);
    }

    #[test]
    fn missing_truncated_and_corrupt_files_are_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let input = input_file(dir.path(), "in.pbf", 1000);
        let cache = dir.path().join("in.nodecache");
        build(&cache, &input, false);
        let good = std::fs::read(&cache).unwrap();
        let bad = dir.path().join("bad.nodecache");
        let with = |bytes: &[u8]| {
            std::fs::write(&bad, bytes).unwrap();
            rejected(&bad, &input)
        };

        assert!(rejected(&dir.path().join("absent"), &input).contains("failed to open"));
        assert!(with(&[]).contains("truncated"));
        assert!(with(&good[..100]).contains("truncated"));
        // Cut inside the payload, at an entry boundary and inside an entry.
        assert!(with(&good[..good.len() - 16]).contains("truncated"));
        assert!(with(&good[..good.len() - 5]).contains("truncated"));
        let mut longer = good.clone();
        longer.extend_from_slice(&[0u8; 16]);
        assert!(with(&longer).contains("trailing bytes"));

        let mut magic = good.clone();
        magic[0] = b'X';
        assert!(with(&magic).contains("bad magic"));
        assert!(with(&vec![0u8; good.len()]).contains("bad magic"));

        let mut version = good.clone();
        version[8..12].copy_from_slice(&2u32.to_le_bytes());
        assert!(with(&version).contains("unsupported node cache format version 2"));

        // Any other header change breaks the checksum, e.g. the node count.
        let mut count = good.clone();
        count[24] ^= 1;
        assert!(with(&count).contains("header checksum"));

        // A payload whose last ID is not the recorded maximum.
        let mut payload = good.clone();
        let last = good.len() - 16;
        payload[last] ^= 1;
        assert!(with(&payload).contains("corrupt payload"));
    }

    #[test]
    fn full_verification_finds_entries_out_of_order() {
        let dir = tempfile::tempdir().unwrap();
        let input = input_file(dir.path(), "in.pbf", 1000);
        let cache = dir.path().join("in.nodecache");
        build(&cache, &input, false);
        let good = std::fs::read(&cache).unwrap();
        let full = |bytes: &[u8]| {
            let path = dir.path().join("probe.nodecache");
            std::fs::write(&path, bytes).unwrap();
            // The O(1) open accepts all of these.
            let reader = NodeStoreReader::open_persisted(&path, &input).unwrap();
            reader
                .verify_persisted_full()
                .unwrap()
                .map_err(|error| format!("{error:#}"))
        };
        assert!(full(&good).is_ok());

        // Entries 1 and 2 swapped: IDs 1, 7, 2, 13e9.
        let mut swapped = good.clone();
        let (a, b) = (HEADER_LEN + 16, HEADER_LEN + 32);
        let first: [u8; 16] = array_at(&good, a);
        swapped.copy_within(b..b + 16, a);
        swapped[b..b + 16].copy_from_slice(&first);
        let message = full(&swapped).unwrap_err();
        assert!(
            message.contains("failed full verification: entry 2:"),
            "{message}"
        );

        // A repeated ID is not strictly increasing either.
        let mut repeated = good.clone();
        repeated.copy_within(a..a + 8, b);
        let message = full(&repeated).unwrap_err();
        assert!(message.contains("entry 2:"), "{message}");

        // A flipped coordinate bit is structurally valid: only the digest differs.
        let mut flipped = good.clone();
        flipped[a + 9] ^= 4;
        assert_ne!(full(&flipped).unwrap(), full(&good).unwrap());
    }

    #[test]
    fn unsupported_layout_with_a_valid_checksum_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let input = input_file(dir.path(), "in.pbf", 1000);
        let cache = dir.path().join("in.nodecache");
        build(&cache, &input, false);
        let mut bytes = std::fs::read(&cache).unwrap();
        bytes[12..16].copy_from_slice(&2u32.to_le_bytes());
        let checksum: [u8; 32] = Sha256::digest(&bytes[..HEADER_CHECKED_LEN]).into();
        bytes[128..160].copy_from_slice(&checksum);
        std::fs::write(&cache, bytes).unwrap();
        assert!(rejected(&cache, &input).contains("unsupported node cache layout kind 2"));
    }

    #[test]
    fn a_different_input_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let input = input_file(dir.path(), "in.pbf", 1000);
        let cache = dir.path().join("in.nodecache");
        build(&cache, &input, false);

        // Same content under another name is the same input.
        let copy = dir.path().join("copy.pbf");
        std::fs::copy(&input, &copy).unwrap();
        assert!(NodeStoreReader::open_persisted(&cache, &copy).is_ok());

        let longer = input_file(dir.path(), "longer.pbf", 1001);
        let message = rejected(&cache, &longer);
        assert!(message.contains("different input"), "{message}");
        assert!(message.contains("1000 bytes") && message.contains("1001 bytes"));

        let mut bytes = std::fs::read(&input).unwrap();
        bytes[500] ^= 0xff;
        let same_len = dir.path().join("same_len.pbf");
        std::fs::write(&same_len, bytes).unwrap();
        assert!(rejected(&cache, &same_len).contains("different input"));

        assert!(rejected(&cache, &dir.path().join("absent.pbf")).contains("failed to open input"));
    }

    #[test]
    fn large_inputs_are_sampled_at_both_ends_and_in_between() {
        let len = 100 * MIB + 12_345;
        let windows = sample_windows(len);
        assert_eq!(windows.len() as u64, SAMPLE_WINDOWS + 2);
        assert_eq!(windows[0], (0, SAMPLE_EDGE_BYTES));
        assert_eq!(windows[1].0, SAMPLE_EDGE_BYTES);
        assert_eq!(
            windows[windows.len() - 1],
            (len - SAMPLE_EDGE_BYTES, SAMPLE_EDGE_BYTES)
        );
        let total: u64 = windows.iter().map(|(_, len)| len).sum();
        assert_eq!(total, 6 * MIB);
        for pair in windows.windows(2) {
            assert!(pair[0].0 + pair[0].1 <= pair[1].0, "{pair:?}");
        }
        assert!(windows.iter().all(|(start, n)| start + n <= len));
        // Just above the whole-file limit the interior windows still fit.
        let small = sample_windows(SAMPLE_WHOLE_FILE_MAX + 1);
        assert!(small
            .iter()
            .all(|(start, n)| start + n <= SAMPLE_WHOLE_FILE_MAX + 1));
        assert_eq!(sample_windows(SAMPLE_WHOLE_FILE_MAX), [(0, 8 * MIB)]);
        assert!(sample_windows(0).is_empty());
    }

    #[test]
    fn sampling_a_large_file_detects_a_changed_edge() {
        let dir = tempfile::tempdir().unwrap();
        let len = (SAMPLE_WHOLE_FILE_MAX + 4096) as usize;
        let path = input_file(dir.path(), "big.pbf", len);
        let before = InputIdentity::of_file(&path).unwrap();
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[len - 1] ^= 1;
        std::fs::write(&path, bytes).unwrap();
        let after = InputIdentity::of_file(&path).unwrap();
        assert_eq!(before.len, after.len);
        assert_ne!(before.sample_digest, after.sample_digest);
    }
}
