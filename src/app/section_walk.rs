//! The header walk of the section index: the byte offset of every data blob.
//!
//! [`sequential`] is the reference: read a blob header, skip the blob it
//! announces, repeat. Every step waits for the one before it, and on a file
//! that is not in the page cache every step waits for the device, so the
//! walk of a large file takes seconds.
//!
//! [`parallel`] gets the same offsets from several threads. A blob can only
//! be found from the blob before it, so the threads cannot simply start in
//! the middle of the file. Instead each one *guesses* a blob start near its
//! share of the file (the first place that looks like the header of a data
//! blob) and walks on from there. A guess proves nothing: blob payloads may
//! contain such bytes. What proves a chain is the chain before it: the walk
//! from the true first data blob is right by definition, and a later chain
//! is used only if the proven chain before it arrives exactly at that
//! chain's first offset. Where it does not, the proven chain is simply
//! walked on through the unproven part.
//!
//! [`parallel`] answers only for plain files: anything it does not expect (a
//! header it does not read exactly as `osmpbf` would, a blob that is not
//! `OSMData`, a file that does not end where its last blob ends, a read
//! error) makes it return `None`, and the caller runs [`sequential`], whose
//! verdict on such a file is the one that counts.

use anyhow::{anyhow, Context, Result};
use osmpbf::{BlobReader, BlobType};
use std::fs::File;
use std::io::{Read, Seek};
use std::path::Path;

use super::super::nodeblock::blob_header;

/// Threads of the parallel walk. They wait for the device and use next to no
/// CPU, so this is not tied to `--jobs`.
const WALK_THREADS: usize = 16;

/// A file gets one walking thread per this many bytes: below it, starting a
/// thread costs more than it saves.
const MIN_SEGMENT_BYTES: u64 = 32 * 1024 * 1024;

/// How far past its share's first byte a thread looks for a blob header. In
/// a plain file one starts within a blob body (at most 32 MiB by the format)
/// and a header.
const MAX_GUESS_SCAN_BYTES: u64 = 40 * 1024 * 1024;

/// Bytes read at a blob start in the hope of getting its whole header (the
/// 4-byte length and a `BlobHeader` of about 13 bytes).
const HEADER_READ_BYTES: usize = 64;

/// Same limit as `osmpbf`.
const MAX_BLOB_HEADER_SIZE: u64 = 64 * 1024;

/// What a blob header must contain to be taken for the start of a data blob.
const SIGNATURE: &[u8] = b"\x0a\x07OSMData";

/// The offsets of all data blobs after the header blob, read one after the
/// other with `osmpbf`. `Ok(None)` when a blob is not a data blob.
///
/// Skipping a blob is a seek, which succeeds past the end of the file: the
/// caller has to check that the last blob is all there.
pub(super) fn sequential<R: Read + Seek + Send>(
    reader: &mut BlobReader<R>,
) -> Result<Option<Vec<u64>>> {
    let mut offsets: Vec<u64> = Vec::new();
    while let Some(entry) = reader.next_header_skip_blob() {
        let (blob_header, offset) = entry.context("Section index: failed to read blob header")?;
        let offset = offset
            .ok_or_else(|| anyhow!("Section index: reader lost its position"))?
            .0;
        if blob_header.blob_type() != BlobType::OsmData {
            tracing::debug!("Section index: unexpected blob at byte {offset}, not using it");
            return Ok(None);
        }
        offsets.push(offset);
    }
    Ok(Some(offsets))
}

/// [`sequential`] for a file whose data blobs start at byte `first_data`,
/// as tests and timing aids call it.
#[cfg(test)]
pub(super) fn sequential_from(path: &Path, first_data: u64) -> Result<Option<Vec<u64>>> {
    let mut reader = BlobReader::new_seekable(std::io::BufReader::with_capacity(
        super::WALK_BUFFER_BYTES,
        File::open(path)?,
    ))?;
    reader.seek(osmpbf::ByteOffset(first_data))?;
    sequential(&mut reader)
}

/// The offsets [`sequential`] returns for the data blobs from byte
/// `first_data` on, or `None` when this walk cannot vouch for them (see the
/// module documentation). `Some` also says that the file ends exactly where
/// its last blob ends.
pub(super) fn parallel(path: &Path, first_data: u64, file_len: u64) -> Option<Vec<u64>> {
    let segments = usize::try_from(file_len.saturating_sub(first_data) / MIN_SEGMENT_BYTES)
        .unwrap_or(usize::MAX)
        .clamp(1, WALK_THREADS);
    parallel_in(path, first_data, file_len, segments)
}

/// [`parallel`] with a given number of threads.
pub(super) fn parallel_in(
    path: &Path,
    first_data: u64,
    file_len: u64,
    segments: usize,
) -> Option<Vec<u64>> {
    let mut stats = Stats::default();
    let offsets = parallel_counted(path, first_data, file_len, segments, &mut stats);
    tracing::debug!(
        "Section index: header walk on {} thread(s), {} of their starting points not on the blob chain",
        stats.chains,
        stats.discarded
    );
    offsets
}

/// What became of the threads' guesses.
#[derive(Default)]
struct Stats {
    /// Threads that walked, the one with the given start included.
    chains: usize,
    /// Chains not used: the guess they started from was not a blob start.
    discarded: usize,
}

fn parallel_counted(
    path: &Path,
    first_data: u64,
    file_len: u64,
    segments: usize,
    stats: &mut Stats,
) -> Option<Vec<u64>> {
    if first_data > file_len {
        return None;
    }
    let file = WalkFile::open(path, file_len)?;
    let span = file_len - first_data;
    let segments = segments.max(1) as u64;

    // Where each thread starts: the first is given, the others guess.
    let guesses: Vec<Option<u64>> = std::thread::scope(|scope| {
        let handles: Vec<_> = (1..segments)
            .map(|segment| {
                let file = &file;
                let from = first_data + span / segments * segment;
                let to = first_data + span / segments * (segment + 1);
                scope.spawn(move || file.guess_blob_start(from, to))
            })
            .collect();
        handles
            .into_iter()
            .map(|handle| handle.join().ok().flatten())
            .collect()
    });
    let mut starts = vec![first_data];
    for guess in guesses.into_iter().flatten() {
        if starts.last().is_some_and(|last| guess > *last) {
            starts.push(guess);
        }
    }

    // Every thread walks from its start until it reaches the next one's.
    let chains: Vec<Option<Chain>> = std::thread::scope(|scope| {
        let handles: Vec<_> = starts
            .iter()
            .enumerate()
            .map(|(i, &start)| {
                let file = &file;
                let stop = starts.get(i + 1).copied().unwrap_or(file_len);
                scope.spawn(move || file.walk(start, stop))
            })
            .collect();
        handles
            .into_iter()
            .map(|handle| handle.join().ok().flatten())
            .collect()
    });

    stats.chains = starts.len();

    // Join the chains. `position` is always on the proven chain.
    let mut offsets: Vec<u64> = Vec::new();
    let mut position = first_data;
    for (i, chain) in chains.into_iter().enumerate() {
        let stop = starts.get(i + 1).copied().unwrap_or(file_len);
        let chain = match chain {
            Some(chain) if starts[i] == position => chain,
            // A proven start, but something unexpected on the way.
            None if starts[i] == position => return None,
            // The guess was not a blob start, so whatever the walk from it
            // found means nothing: walk the proven chain through this part
            // instead, unless it already reaches past it.
            _ => {
                stats.discarded += 1;
                if position >= stop {
                    continue;
                }
                file.walk(position, stop)?
            }
        };
        offsets.extend_from_slice(&chain.offsets);
        position = chain.end;
    }
    (position == file_len).then_some(offsets)
}

/// The blobs a walk passed and where the last of them ends.
struct Chain {
    offsets: Vec<u64>,
    end: u64,
}

struct WalkFile {
    file: File,
    len: u64,
}

impl WalkFile {
    #[cfg(unix)]
    fn open(path: &Path, len: u64) -> Option<Self> {
        Some(Self {
            file: File::open(path).ok()?,
            len,
        })
    }

    /// Without positioned reads the threads cannot share the file.
    #[cfg(not(unix))]
    fn open(_path: &Path, _len: u64) -> Option<Self> {
        None
    }

    /// Fill `buf` from byte `offset`. `None` on any error, including a read
    /// past the end of the file.
    #[cfg(unix)]
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> Option<()> {
        use std::os::unix::fs::FileExt;
        if offset.checked_add(buf.len() as u64)? > self.len {
            return None;
        }
        self.file.read_exact_at(buf, offset).ok()
    }

    #[cfg(not(unix))]
    fn read_exact_at(&self, _buf: &mut [u8], _offset: u64) -> Option<()> {
        None
    }

    /// The offset one past the data blob whose header starts at `offset`.
    /// `None` unless that header is one this module reads exactly as
    /// `osmpbf` does, announces a data blob, and the blob fits in the file.
    fn data_blob_end(&self, offset: u64) -> Option<u64> {
        let mut buf = [0u8; HEADER_READ_BYTES];
        let have = usize::try_from(self.len.checked_sub(offset)?)
            .unwrap_or(usize::MAX)
            .min(HEADER_READ_BYTES);
        if have < 4 {
            return None;
        }
        self.read_exact_at(&mut buf[..have], offset)?;
        let header_len = u64::from(u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]));
        if header_len == 0 || header_len >= MAX_BLOB_HEADER_SIZE {
            return None;
        }
        let header_len = header_len as usize;
        let long_header;
        let header = if 4 + header_len <= have {
            &buf[4..4 + header_len]
        } else {
            let mut bytes = vec![0u8; header_len];
            self.read_exact_at(&mut bytes, offset + 4)?;
            long_header = bytes;
            long_header.as_slice()
        };
        let (is_data, data_size) = blob_header(header)?;
        if !is_data {
            return None;
        }
        let end = offset
            .checked_add(4 + header_len as u64)?
            .checked_add(data_size as u64)?;
        (end <= self.len).then_some(end)
    }

    /// Walk from the blob start `start` until `stop` is reached or passed.
    /// `None` when a blob on the way is not a plain data blob.
    fn walk(&self, start: u64, stop: u64) -> Option<Chain> {
        let mut offsets = Vec::new();
        let mut position = start;
        while position < stop {
            let end = self.data_blob_end(position)?;
            offsets.push(position);
            position = end;
        }
        Some(Chain {
            offsets,
            end: position,
        })
    }

    /// The first offset in `from..to` that looks like the start of a data
    /// blob: a readable data blob header there, followed by another one or
    /// by the end of the file. Gives up after [`MAX_GUESS_SCAN_BYTES`].
    fn guess_blob_start(&self, from: u64, to: u64) -> Option<u64> {
        const CHUNK: usize = 1024 * 1024;
        let to = to
            .min(self.len)
            .min(from.saturating_add(MAX_GUESS_SCAN_BYTES));
        let mut buf = vec![0u8; CHUNK];
        // The signature follows the 4-byte length of the header.
        let mut chunk_start = from + 4;
        while chunk_start < to {
            // Chunks overlap, so that a signature across a boundary is seen.
            let wanted = (to + SIGNATURE.len() as u64).min(self.len) - chunk_start;
            let len = usize::try_from(wanted).unwrap_or(CHUNK).min(CHUNK);
            if len < SIGNATURE.len() {
                return None;
            }
            self.read_exact_at(&mut buf[..len], chunk_start)?;
            for at in find_all(&buf[..len], SIGNATURE) {
                let candidate = chunk_start + at as u64 - 4;
                if candidate >= to {
                    return None;
                }
                let Some(end) = self.data_blob_end(candidate) else {
                    continue;
                };
                if end == self.len || self.data_blob_end(end).is_some() {
                    return Some(candidate);
                }
            }
            if len < CHUNK {
                return None;
            }
            chunk_start += (len - (SIGNATURE.len() - 1)) as u64;
        }
        None
    }
}

/// Start positions of every occurrence of `needle` in `haystack`.
fn find_all<'a>(haystack: &'a [u8], needle: &'a [u8]) -> impl Iterator<Item = usize> + 'a {
    let first = needle[0];
    haystack
        .iter()
        .enumerate()
        .filter(move |(at, byte)| **byte == first && haystack[*at..].starts_with(needle))
        .map(|(at, _)| at)
}

#[cfg(test)]
mod tests {
    use super::super::testpbf;
    use super::*;

    /// A frame as a writer would produce it for a data blob of `body`.
    fn frame(blob_type: &str, body: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        testpbf::write_blob_message(&mut out, blob_type, body);
        out
    }

    /// Both walks over a file made of a header blob and `frames`.
    fn walks(frames: &[Vec<u8>], segments: usize) -> (Option<Vec<u64>>, Option<Vec<u64>>, u64) {
        let mut bytes = testpbf::header_blob(true);
        let first_data = bytes.len() as u64;
        for frame in frames {
            bytes.extend_from_slice(frame);
        }
        walks_of_bytes(&bytes, first_data, segments)
    }

    fn walks_of_bytes(
        bytes: &[u8],
        first_data: u64,
        segments: usize,
    ) -> (Option<Vec<u64>>, Option<Vec<u64>>, u64) {
        let file = testpbf::file_from_bytes(bytes);
        let len = bytes.len() as u64;
        // An error is the sequential walk declining, as far as these tests go.
        let reference = sequential_from(file.path(), first_data).ok().flatten();
        let found = parallel_in(file.path(), first_data, len, segments);
        (reference, found, len)
    }

    /// Wrong guesses made over all thread counts of [`assert_consistent`].
    fn discarded_guesses(frames: &[Vec<u8>]) -> usize {
        let mut bytes = testpbf::header_blob(true);
        let first_data = bytes.len() as u64;
        for frame in frames {
            bytes.extend_from_slice(frame);
        }
        let file = testpbf::file_from_bytes(&bytes);
        (1..=24)
            .map(|segments| {
                let mut stats = Stats::default();
                let len = bytes.len() as u64;
                parallel_counted(file.path(), first_data, len, segments, &mut stats);
                assert!(stats.chains <= segments);
                stats.discarded
            })
            .sum()
    }

    /// The parallel walk either steps aside or agrees with the reference.
    fn assert_consistent(frames: &[Vec<u8>], must_answer: bool, what: &str) {
        for segments in 1..=24 {
            let (reference, found, _) = walks(frames, segments);
            if must_answer {
                assert!(found.is_some(), "{what}: no answer with {segments} threads");
            }
            if let Some(found) = found {
                assert_eq!(
                    Some(found),
                    reference,
                    "{what}: wrong offsets with {segments} threads"
                );
            }
        }
    }

    /// Deterministic filler that never contains the signature.
    fn filler(len: usize, seed: u64) -> Vec<u8> {
        let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        (0..len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                // Never 0x0a, the signature's first byte.
                (state as u8) | 0x10
            })
            .collect()
    }

    #[test]
    fn plain_files_get_the_sequential_offsets_at_any_thread_count() {
        // Fewer blobs than threads, one blob, none, and many.
        for blobs in [0usize, 1, 2, 3, 7, 40, 300] {
            let frames: Vec<Vec<u8>> = (0..blobs)
                .map(|i| frame("OSMData", &filler(1 + (i * 37) % 500, i as u64)))
                .collect();
            assert_consistent(&frames, true, &format!("{blobs} blobs"));
            assert_eq!(discarded_guesses(&frames), 0);
            let (reference, found, _) = walks(&frames, 16);
            assert_eq!(found.as_ref().map(Vec::len), Some(blobs));
            assert_eq!(found, reference);
        }
    }

    #[test]
    fn real_blocks_are_walked_like_any_others() {
        let blocks = testpbf::sorted_blocks(300, 130, 45, 4, true);
        let bytes = testpbf::bytes(true, &blocks);
        let first_data = testpbf::header_blob(true).len() as u64;
        for segments in 1..=24 {
            let (reference, found, _) = walks_of_bytes(&bytes, first_data, segments);
            assert_eq!(found.as_ref().map(Vec::len), Some(blocks.len()));
            assert_eq!(found, reference, "{segments} threads");
        }
    }

    /// Payload bytes that read as a data blob header announcing `size` bytes.
    fn fake_header(size: u64) -> Vec<u8> {
        let mut header = Vec::new();
        testpbf::field_bytes(&mut header, 1, b"OSMData");
        testpbf::field_varint(&mut header, 3, size);
        let mut out = (header.len() as u32).to_be_bytes().to_vec();
        out.extend_from_slice(&header);
        out
    }

    #[test]
    fn payloads_that_look_like_blob_headers_do_not_mislead_the_walk() {
        // Every blob body is stuffed with things a guess can fall for:
        // - a lone signature;
        // - a header announcing a blob that ends in the middle of nowhere;
        // - a header followed, exactly where it says, by another header
        //   (a guess checks one blob ahead), which then leads nowhere;
        // - a header whose blob ends exactly at the start of the next real
        //   blob, so that a walk from it joins the real chain;
        // - a whole run of fake blobs chained to each other.
        let body = |i: usize, real_len: usize| -> Vec<u8> {
            let mut body = filler(20 + i % 7, i as u64);
            body.extend_from_slice(SIGNATURE);
            body.extend_from_slice(&filler(5, 1));
            body.extend_from_slice(&fake_header(1_000_000));
            body.extend_from_slice(&filler(3 + i % 5, 2));
            // Two fake blobs in a row, the second leading out of the file.
            let second = fake_header(77_777_777);
            body.extend_from_slice(&fake_header(9));
            body.extend_from_slice(&filler(9, 3));
            body.extend_from_slice(&second);
            // A chain of fake blobs that ends inside this body.
            for link in 0..4 {
                body.extend_from_slice(&fake_header(6 + link));
                body.extend_from_slice(&filler(6 + link as usize, 4));
            }
            body.extend_from_slice(&filler(11, 5));
            // Last: a fake blob that ends exactly where this body ends, so
            // exactly at the next real blob (or at the end of the file).
            let left = real_len - body.len();
            let tail = (0..left)
                .rev()
                .find(|tail| fake_header(*tail as u64).len() + tail == left)
                .unwrap();
            body.extend_from_slice(&fake_header(tail as u64));
            body.extend_from_slice(&filler(tail, 6));
            assert_eq!(body.len(), real_len);
            body
        };
        for blobs in [1usize, 2, 5, 33, 120] {
            let frames: Vec<Vec<u8>> = (0..blobs)
                .map(|i| frame("OSMData", &body(i, 400 + (i * 53) % 300)))
                .collect();
            assert_consistent(&frames, true, &format!("{blobs} stuffed blobs"));
            if blobs >= 5 {
                // The test is about wrong guesses: make sure there were some.
                assert!(discarded_guesses(&frames) > 20, "{blobs} stuffed blobs");
            }
        }
    }

    #[test]
    fn fake_headers_at_the_guessing_offsets_are_not_taken_for_blobs() {
        // One large blob in the middle of small ones: with any number of
        // threads several of them start guessing inside it, and it is full
        // of fake blobs, chained so that each one passes the look-ahead.
        let mut stuffed = Vec::new();
        for link in 0..400u64 {
            stuffed.extend_from_slice(&fake_header(10 + link % 9));
            stuffed.extend_from_slice(&filler(10 + (link % 9) as usize, link));
        }
        // The chain of fakes leaves the blob short of its end.
        stuffed.extend_from_slice(&fake_header(50_000_000));
        stuffed.extend_from_slice(&filler(40, 9));
        let mut frames: Vec<Vec<u8>> = (0..6).map(|i| frame("OSMData", &filler(30, i))).collect();
        frames.insert(3, frame("OSMData", &stuffed));
        assert_consistent(&frames, true, "stuffed blob");
        assert!(discarded_guesses(&frames) > 100);

        // The same with the fake chain running exactly into the next blob.
        let mut joining = Vec::new();
        for link in 0..400u64 {
            joining.extend_from_slice(&fake_header(10 + link % 9));
            joining.extend_from_slice(&filler(10 + (link % 9) as usize, link));
        }
        let mut frames: Vec<Vec<u8>> = (0..6).map(|i| frame("OSMData", &filler(30, i))).collect();
        frames.insert(3, frame("OSMData", &joining));
        assert_consistent(&frames, true, "stuffed blob joining the real chain");
        assert!(discarded_guesses(&frames) > 100);
    }

    #[test]
    fn unusual_files_are_left_to_the_sequential_walk() {
        let data: Vec<Vec<u8>> = (0..40)
            .map(|i| frame("OSMData", &filler(100 + i * 3, i as u64)))
            .collect();

        // Truncated at every position of the last two blobs, and inside
        // the first: never an answer, never a wrong one.
        let mut bytes = testpbf::header_blob(true);
        let first_data = bytes.len() as u64;
        for frame in &data {
            bytes.extend_from_slice(frame);
        }
        let tail = data[38].len() + data[39].len();
        let cuts = (1..tail)
            .step_by(5)
            .chain([1, 2, 3, 4, data[39].len() - 1, data[39].len() + 1])
            .chain([bytes.len() - first_data as usize - 3]);
        for cut in cuts.filter(|cut| *cut != data[39].len()) {
            for segments in [1, 2, 5, 16] {
                let cut_bytes = &bytes[..bytes.len() - cut];
                let (_, found, _) = walks_of_bytes(cut_bytes, first_data, segments);
                assert_eq!(found, None, "cut {cut}, {segments} threads");
            }
        }
        // Trailing bytes after the last blob.
        let mut longer = bytes.clone();
        longer.extend_from_slice(&[0, 0, 0]);
        for segments in [1, 2, 5, 16] {
            assert_eq!(walks_of_bytes(&longer, first_data, segments).1, None);
        }

        // A blob that is not a data blob, anywhere.
        for at in [0, 1, 20, 39] {
            let mut frames = data.clone();
            frames[at] = frame("OSMHeader", &filler(50, 1));
            assert_consistent(&frames, false, "second header blob");
            assert_eq!(walks(&frames, 8).1, None);
            frames[at] = frame("Mystery", &filler(50, 1));
            assert_eq!(walks(&frames, 8).1, None);
        }

        // A header with a field this walk does not read (index data is
        // read; an unknown field is not).
        let mut odd = Vec::new();
        let mut header = Vec::new();
        testpbf::field_bytes(&mut header, 1, b"OSMData");
        testpbf::field_varint(&mut header, 3, 5);
        testpbf::field_varint(&mut header, 9, 1);
        odd.extend_from_slice(&(header.len() as u32).to_be_bytes());
        odd.extend_from_slice(&header);
        odd.extend_from_slice(&filler(5, 1));
        let mut frames = data.clone();
        frames[7] = odd;
        assert_eq!(walks(&frames, 8).1, None);
        // The sequential walk, which decides, takes it.
        assert_eq!(walks(&frames, 8).0.map(|offsets| offsets.len()), Some(40));

        // Index data in a header is fine.
        let mut indexed = Vec::new();
        let mut header = Vec::new();
        testpbf::field_bytes(&mut header, 1, b"OSMData");
        testpbf::field_bytes(&mut header, 2, &filler(70, 3));
        testpbf::field_varint(&mut header, 3, 5);
        indexed.extend_from_slice(&(header.len() as u32).to_be_bytes());
        indexed.extend_from_slice(&header);
        indexed.extend_from_slice(&filler(5, 1));
        let mut frames = data.clone();
        frames[7] = indexed;
        assert_consistent(&frames, true, "header with index data");
    }

    /// Timing aid, not a test: `COSMO_SECTIONS_BENCH=<sorted.osm.pbf> cargo
    /// test --release walk_bench -- --ignored --nocapture`. Set
    /// `COSMO_WALK=sequential` or `COSMO_WALK=<threads>` to time one walk
    /// only (the first walk of a file that is not in the page cache is the
    /// one that matters, and it warms the cache for any walk after it).
    #[test]
    #[ignore]
    fn walk_bench() {
        let Some(path) = std::env::var_os("COSMO_SECTIONS_BENCH") else {
            return;
        };
        let path = Path::new(&path);
        let len = std::fs::metadata(path).unwrap().len();
        let mut reader = BlobReader::seekable_from_path(path).unwrap();
        reader.next().unwrap().unwrap();
        let first_data = reader.seek_raw(std::io::SeekFrom::Current(0)).unwrap();
        let which = std::env::var("COSMO_WALK").unwrap_or_default();
        let mut reference = None;
        if which.is_empty() || which == "sequential" {
            let started = std::time::Instant::now();
            reference = sequential_from(path, first_data).unwrap();
            println!(
                "sequential: {:?} blobs in {:.3}s",
                reference.as_ref().map(Vec::len),
                started.elapsed().as_secs_f64()
            );
        }
        let threads: Vec<usize> = match which.parse() {
            Ok(threads) => vec![threads],
            Err(_) if which.is_empty() => vec![1, 4, 8, 16, 32],
            Err(_) => vec![],
        };
        for segments in threads {
            let started = std::time::Instant::now();
            let found = parallel_in(path, first_data, len, segments);
            println!(
                "{segments} threads: {:?} blobs in {:.3}s",
                found.as_ref().map(Vec::len),
                started.elapsed().as_secs_f64()
            );
            if reference.is_some() {
                assert_eq!(found, reference);
            }
        }
    }
}
