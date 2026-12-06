//! The single thread that appends to the sinks, and the handle worker threads
//! use to feed it.
//!
//! Workers do the expensive part: [`SinkSender::commit_block`] serializes a
//! block's rows with each table's [`crate::sinks::BatchEncoder`] on the
//! calling thread. The writer thread only appends finished batches, so it
//! does not limit how far extraction scales with threads.
//!
//! Blocks are written in input order whatever order the workers finish them
//! in, so the output does not depend on thread scheduling or on `--jobs`.
//! Every block of a pass has a sequence number; the writer holds back a block
//! that arrives before its turn, and [`OrderGate`] keeps the workers close
//! enough to the writer that what is held back stays small.
//!
//! A block whose rows are expensive (a block of multipolygon relations takes
//! a hundred times as long as a block of ways, and encodes to as many times
//! the bytes) is committed in parts: [`BlockWork::Parts`]. Each part is a
//! unit of its own to the gate and the writer, so the writer has the start
//! of the block while the rest is being assembled, and any worker takes the
//! next part of the earliest such block before it starts on a later block.
//! One slow block then occupies every thread instead of making them wait.

use anyhow::{anyhow, Result};
use crossbeam_channel::{bounded, Sender};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crate::sinks::{
    encode_block, write_table_batch, EncoderMap, FeatureRow, TableBatch, TableName,
};

use super::sink_setup::SinkMap;

/// Rows in output order, each with its table.
pub(crate) type Rows = Vec<(TableName, FeatureRow)>;

/// Produces the rows of one part of a block; see [`BlockWork::Parts`].
pub(crate) type PartFn = Arc<dyn Fn(usize) -> Result<Rows> + Send + Sync>;

/// What a block contributes to the output.
pub(crate) enum BlockWork {
    /// All of the block's rows.
    Rows(Rows),
    /// The block's rows are those of parts `0..count` in that order, each
    /// produced by `produce(part)`, possibly on another worker thread and
    /// concurrently with other parts.
    Parts { count: usize, produce: PartFn },
}

/// Where a unit of output belongs: block sequence number, part of the block.
type Position = (u64, usize);

/// One unit's encoded output and the memory it holds: a whole block, or one
/// part of a block committed in parts.
struct Unit {
    tables: Vec<(String, TableBatch)>,
    bytes: usize,
    /// The block has no unit after this one.
    last: bool,
}

/// A block being committed in parts, some of them not yet taken by a worker.
struct Split {
    parts: usize,
    /// The first part no worker has taken.
    next: usize,
    produce: PartFn,
}

/// Blocks a worker may be ahead of the next block to be written, per worker
/// thread. Workers take blocks in input order, so they are normally within
/// one block per thread of each other; the rest is slack for blocks that take
/// longer than their neighbours.
const WINDOW_BLOCKS_PER_THREAD: u64 = 4;

/// Encoded output that may wait for its turn, per worker thread, with a floor
/// for low thread counts. The unit that is next in line is never made to
/// wait, so a unit larger than the whole budget still passes, and every unit
/// is next in line at some point: the budget cannot stop the pass.
const HELD_BYTES_PER_THREAD: usize = 2 << 20;
const HELD_BYTES_MIN: usize = 8 << 20;

struct GateState {
    /// The unit the writer writes next.
    next: Position,
    /// Encoded bytes admitted and not yet written.
    held_bytes: usize,
    aborted: bool,
}

/// Keeps workers within a window of the unit the writer needs next, in
/// blocks and in bytes of finished output.
struct OrderGate {
    state: Mutex<GateState>,
    changed: Condvar,
    window: u64,
    byte_budget: usize,
}

impl OrderGate {
    fn lock(&self) -> MutexGuard<'_, GateState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Wait until the unit at `position`, holding `bytes` of output, may be
    /// queued. False if the pass was aborted.
    fn admit(&self, position: Position, bytes: usize) -> bool {
        let mut state = self.lock();
        while !state.aborted
            && position != state.next
            && (position.0 >= state.next.0 + self.window
                || (state.held_bytes > 0 && state.held_bytes + bytes > self.byte_budget))
        {
            state = self
                .changed
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
        state.held_bytes += bytes;
        !state.aborted
    }

    /// The writer wrote the unit before `next`, which held `bytes`.
    fn written(&self, next: Position, bytes: usize) {
        let mut state = self.lock();
        state.next = next;
        state.held_bytes = state.held_bytes.saturating_sub(bytes);
        drop(state);
        self.changed.notify_all();
    }

    fn abort(&self) {
        self.lock().aborted = true;
        self.changed.notify_all();
    }
}

/// Aborts the gate unless disarmed: an error or panic in one thread must not
/// leave the others waiting for a block that will never be written.
struct AbortOnDrop<'a>(Option<&'a OrderGate>);

impl Drop for AbortOnDrop<'_> {
    fn drop(&mut self) {
        if let Some(gate) = self.0 {
            gate.abort();
        }
    }
}

/// Feeds the writer thread. Shared by reference between worker threads.
pub(crate) struct SinkSender {
    tx: Sender<(Position, Unit)>,
    encoders: EncoderMap,
    gate: Arc<OrderGate>,
    /// Blocks committed in parts that still have a part to hand out.
    splits: Mutex<BTreeMap<u64, Split>>,
}

impl SinkSender {
    /// Produce the rows of block `seq` on the calling thread, encode them and
    /// queue them for writing.
    ///
    /// A pass numbers its blocks 0, 1, 2, ... in the order their rows belong
    /// in the output, and must commit every number exactly once, including
    /// blocks without rows: the writer does not go past a missing block.
    /// Workers must take blocks in ascending order (each thread always holds
    /// a block no later than any unclaimed one), so that the block the writer
    /// waits for is always being worked on.
    ///
    /// Blocks while this block is too far ahead of the writer, which keeps
    /// memory independent of the number of threads.
    pub(crate) fn commit_block(
        &self,
        seq: u64,
        produce: impl FnOnce() -> Result<Rows>,
    ) -> Result<()> {
        self.commit_work(seq, || produce().map(BlockWork::Rows))
    }

    /// [`Self::commit_block`] for a block that may be committed in parts.
    ///
    /// Before it calls `produce`, and after a [`BlockWork::Parts`] answer,
    /// the calling thread produces and commits parts of the earliest blocks
    /// that have any left, its own included: it returns when no part of
    /// block `seq` or an earlier block is left to take. Parts taken by other
    /// threads may still be in progress then.
    ///
    /// The writer never waits for a unit nobody is working on. The unit it
    /// waits for is either part of a block not yet handed in, whose thread
    /// is on its way to `produce` (the parts it takes first all precede that
    /// block, so the gate lets them through), or a part already taken, or a
    /// part not yet taken, and then the thread that handed the block in is
    /// still taking parts in order and has only taken earlier ones.
    pub(crate) fn commit_work(
        &self,
        seq: u64,
        produce: impl FnOnce() -> Result<BlockWork>,
    ) -> Result<()> {
        let mut abort = AbortOnDrop(Some(&self.gate));
        self.commit_parts_before(seq)?;
        match produce()? {
            BlockWork::Parts { count, produce } if count > 0 => {
                let split = Split {
                    parts: count,
                    next: 0,
                    produce,
                };
                self.lock_splits().insert(seq, split);
                self.commit_parts_before(seq + 1)?;
            }
            BlockWork::Parts { .. } => {
                self.commit_unit((seq, 0), true, Vec::new())?;
            }
            BlockWork::Rows(rows) => {
                self.commit_unit((seq, 0), true, rows)?;
            }
        }
        abort.0 = None;
        Ok(())
    }

    fn lock_splits(&self) -> MutexGuard<'_, BTreeMap<u64, Split>> {
        self.splits.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Take the earliest part nobody has taken, of a block before `before`.
    fn take_part(&self, before: u64) -> Option<(Position, bool, PartFn)> {
        let mut splits = self.lock_splits();
        let mut entry = splits.first_entry()?;
        let seq = *entry.key();
        if seq >= before {
            return None;
        }
        let split = entry.get_mut();
        let part = split.next;
        split.next += 1;
        let last = split.next == split.parts;
        let produce = Arc::clone(&split.produce);
        if last {
            entry.remove();
        }
        Some(((seq, part), last, produce))
    }

    /// Produce and commit parts, earliest first, until none is left of the
    /// blocks before `before`.
    fn commit_parts_before(&self, before: u64) -> Result<()> {
        while let Some((position, last, produce)) = self.take_part(before) {
            let rows = produce(position.1)?;
            // Not kept while this thread waits for its turn at the gate: the
            // last part's closure owns the block.
            drop(produce);
            if !self.commit_unit(position, last, rows)? {
                break;
            }
        }
        Ok(())
    }

    /// Encode `rows` and queue them as the unit at `position`. False if the
    /// pass was aborted.
    fn commit_unit(&self, position: Position, last: bool, rows: Rows) -> Result<bool> {
        let tables = if rows.is_empty() {
            Vec::new()
        } else {
            encode_block(rows, &self.encoders)?
        };
        let bytes = tables.iter().map(|(_, batch)| batch.held_bytes()).sum();
        if !self.gate.admit(position, bytes) {
            return Ok(false);
        }
        let unit = Unit {
            tables,
            bytes,
            last,
        };
        self.tx
            .send((position, unit))
            .map_err(|err| anyhow!("Pipeline: Failed to send feature batch: {err}"))?;
        Ok(true)
    }
}

/// The writer thread of one extraction pass.
pub(crate) struct SinkWriter {
    sender: SinkSender,
    thread: JoinHandle<Result<HashMap<String, u64>>>,
}

impl SinkWriter {
    /// Start the writer thread for `sinks`. `label` names the pass in
    /// diagnostics.
    pub(crate) fn spawn(sinks: SinkMap, label: &'static str) -> Result<Self> {
        let encoders: EncoderMap = sinks
            .iter()
            .map(|(table, sink)| {
                let sink = sink
                    .lock()
                    .map_err(|e| anyhow!("Sink lock poisoned: {e}"))?;
                Ok((table.clone(), sink.batch_encoder()))
            })
            .collect::<Result<_>>()?;

        let threads = rayon::current_num_threads().max(1);
        let window = threads as u64 * WINDOW_BLOCKS_PER_THREAD;
        let byte_budget = (threads * HELD_BYTES_PER_THREAD).max(HELD_BYTES_MIN);
        Self::spawn_with(sinks, encoders, label, window, byte_budget)
    }

    /// [`Self::spawn`] with the gate's limits given.
    fn spawn_with(
        sinks: SinkMap,
        encoders: EncoderMap,
        label: &'static str,
        window: u64,
        byte_budget: usize,
    ) -> Result<Self> {
        let gate = Arc::new(OrderGate {
            state: Mutex::new(GateState {
                next: (0, 0),
                held_bytes: 0,
                aborted: false,
            }),
            changed: Condvar::new(),
            window,
            byte_budget,
        });
        // The gate admits at most `window` blocks beyond the one being
        // written, so a queue of that size never makes a worker wait for
        // whole blocks. Parts of blocks can outnumber it; a worker then
        // waits here instead of at the gate, for the writer to take a unit,
        // which the writer does whenever it is not writing.
        let (tx, rx) = bounded::<(Position, Unit)>(window as usize + 1);

        let writer_gate = Arc::clone(&gate);
        let thread = std::thread::spawn(move || -> Result<HashMap<String, u64>> {
            let mut match_counts: HashMap<String, u64> = HashMap::new();
            let started = Instant::now();
            let mut busy = Duration::ZERO;
            // Wakes waiting workers however this thread ends.
            let _abort = AbortOnDrop(Some(&writer_gate));

            let mut write = |batch: Unit| -> Result<()> {
                let batch_started = Instant::now();
                for (table_name, table_batch) in batch.tables {
                    if let Some(sink_handle) = sinks.get(&table_name) {
                        let mut sink = sink_handle
                            .lock()
                            .map_err(|e| anyhow!("Sink lock poisoned: {e}"))?;
                        let written = write_table_batch(sink.as_mut(), table_batch)?;
                        *match_counts.entry(table_name).or_insert(0) += written;
                    } else {
                        tracing::warn!("Unknown table name in feature batch: {}", table_name);
                    }
                }
                busy += batch_started.elapsed();
                Ok(())
            };

            // Units that arrived before their turn.
            let mut held: BTreeMap<Position, Unit> = BTreeMap::new();
            let mut next: Position = (0, 0);
            for (position, batch) in rx {
                held.insert(position, batch);
                while let Some(batch) = held.remove(&next) {
                    let bytes = batch.bytes;
                    next = if batch.last {
                        (next.0 + 1, 0)
                    } else {
                        (next.0, next.1 + 1)
                    };
                    write(batch)?;
                    writer_gate.written(next, bytes);
                }
            }
            // Units can only be missing after a failed pass; keep what
            // arrived, in order.
            for (_, batch) in std::mem::take(&mut held) {
                write(batch)?;
            }

            // Busy close to elapsed means output, not extraction, set the pace.
            tracing::debug!(
                "{}: writer thread busy {:.3}s of {:.3}s",
                label,
                busy.as_secs_f64(),
                started.elapsed().as_secs_f64()
            );
            Ok(match_counts)
        });

        Ok(Self {
            sender: SinkSender {
                tx,
                encoders,
                gate,
                splits: Mutex::default(),
            },
            thread,
        })
    }

    pub(crate) fn sender(&self) -> &SinkSender {
        &self.sender
    }

    /// Close the queue, wait for everything queued to be written and return
    /// the number of features written per table. `workers_failed` says whether
    /// the producing side ended with an error; a writer failure is then the
    /// likely cause of it and is reported as such.
    pub(crate) fn finish(self, workers_failed: bool) -> Result<HashMap<String, u64>> {
        drop(self.sender);
        match self.thread.join() {
            Ok(Ok(counts)) => Ok(counts),
            Ok(Err(writer_err)) => {
                if workers_failed {
                    Err(writer_err
                        .context("Pipeline: Sink writer thread failed (caused channel disconnect)"))
                } else {
                    Err(writer_err)
                }
            }
            Err(panic_payload) => {
                let panic_msg = panic_payload
                    .downcast_ref::<&str>()
                    .map(|s| s.to_string())
                    .or_else(|| panic_payload.downcast_ref::<String>().cloned())
                    .unwrap_or_else(|| "unknown panic".to_string());
                Err(anyhow!(
                    "Pipeline: Sink writer thread panicked: {panic_msg}"
                ))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sinks::{ColumnValue, DataSink};
    use geo_types::{Geometry, Point};
    use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

    /// Sink that records the `id` of every row it is given.
    struct Recorder(Arc<Mutex<Vec<i64>>>);

    impl DataSink for Recorder {
        fn add_feature(&mut self, row: FeatureRow) -> Result<()> {
            let Some(Some(ColumnValue::Integer(id))) = row.columns.first() else {
                return Err(anyhow!("row without an id"));
            };
            self.0.lock().unwrap().push(*id);
            Ok(())
        }

        fn finish(&mut self) -> Result<()> {
            Ok(())
        }
    }

    fn row(id: i64) -> (TableName, FeatureRow) {
        let row = FeatureRow {
            geometry: Geometry::Point(Point::new(0.0, 0.0)),
            columns: vec![Some(ColumnValue::Integer(id))],
            extras: serde_json::Map::new(),
        };
        (TableName::from("t"), row)
    }

    /// A writer over one recording table, with a gate of the given limits.
    fn writer(window: u64, byte_budget: usize) -> (SinkWriter, Arc<Mutex<Vec<i64>>>) {
        let rows = Arc::new(Mutex::new(Vec::new()));
        let sink: Box<dyn DataSink> = Box::new(Recorder(Arc::clone(&rows)));
        let sinks = SinkMap::from([("t".to_string(), Arc::new(Mutex::new(sink)))]);
        let encoders = EncoderMap::from([("t".to_string(), None)]);
        let writer = SinkWriter::spawn_with(sinks, encoders, "test", window, byte_budget).unwrap();
        (writer, rows)
    }

    /// What block `seq` of the test input holds: `None` for a block
    /// committed whole, else its number of parts (0 to 6).
    fn parts_of(seq: u64) -> Option<usize> {
        let mixed = seq.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 40;
        (mixed % 3 != 0).then_some((mixed % 7) as usize)
    }

    /// IDs of the rows of one part, or of a whole block (`part` 0): none, a
    /// few or many, and they say where they belong.
    fn ids_of(seq: u64, part: usize) -> Vec<i64> {
        let count = match (seq as usize + part) % 4 {
            0 => 0,
            1 => 1,
            2 => 3,
            _ => 40,
        };
        (0..count)
            .map(|k| (seq * 1_000_000 + part as u64 * 1_000 + k) as i64)
            .collect()
    }

    fn rows_of(seq: u64, part: usize) -> Rows {
        ids_of(seq, part).into_iter().map(row).collect()
    }

    fn expected(blocks: u64) -> Vec<i64> {
        (0..blocks)
            .flat_map(|seq| match parts_of(seq) {
                None => ids_of(seq, 0),
                Some(parts) => (0..parts).flat_map(|part| ids_of(seq, part)).collect(),
            })
            .collect()
    }

    /// Commit blocks `0..blocks` from `threads` threads, each taking the next
    /// block when it has committed its last, as the passes do.
    fn commit_all(sender: &SinkSender, blocks: u64, threads: usize) {
        let next = AtomicU64::new(0);
        // Later parts and blocks often finish before earlier ones.
        fn delay(seq: u64, part: usize) {
            let micros = (seq * 7 + part as u64 * 13) % 5 * 150;
            std::thread::sleep(Duration::from_micros(micros));
        }
        std::thread::scope(|scope| {
            for _ in 0..threads {
                scope.spawn(|| loop {
                    let seq = next.fetch_add(1, Ordering::Relaxed);
                    if seq >= blocks {
                        break;
                    }
                    sender
                        .commit_work(seq, || {
                            Ok(match parts_of(seq) {
                                None => {
                                    delay(seq, 0);
                                    BlockWork::Rows(rows_of(seq, 0))
                                }
                                Some(count) => BlockWork::Parts {
                                    count,
                                    produce: Arc::new(move |part| {
                                        delay(seq, part);
                                        Ok(rows_of(seq, part))
                                    }),
                                },
                            })
                        })
                        .unwrap();
                });
            }
        });
    }

    #[test]
    fn parts_and_blocks_are_written_in_order_whatever_the_gate_allows() {
        let blocks = 300;
        let expected = expected(blocks);
        assert!(expected.len() > 3_000);
        // Budgets: smaller than any unit with rows (every unit is over
        // budget on its own), about one large unit, and ample. Windows: one
        // block, a few, and more than there are threads.
        for byte_budget in [1usize, 30_000, 64 << 20] {
            for window in [1u64, 3, 40] {
                for threads in [1usize, 2, 7] {
                    let (writer, rows) = writer(window, byte_budget);
                    commit_all(writer.sender(), blocks, threads);
                    let counts = writer.finish(false).unwrap();
                    let label = format!("budget {byte_budget} window {window} threads {threads}");
                    assert_eq!(*rows.lock().unwrap(), expected, "{label}");
                    assert_eq!(counts["t"], expected.len() as u64, "{label}");
                }
            }
        }
    }

    #[test]
    fn parts_of_one_block_run_on_several_threads() {
        // Eight parts that each wait until two of them are running: with one
        // thread taking them in turn this would never finish.
        let (writer, rows) = writer(8, 1);
        let running = Arc::new(AtomicUsize::new(0));
        let seen_together = Arc::new(AtomicBool::new(false));
        std::thread::scope(|scope| {
            for seq in 0..2u64 {
                let (running, seen_together) = (Arc::clone(&running), Arc::clone(&seen_together));
                let sender = writer.sender();
                scope.spawn(move || {
                    sender
                        .commit_work(seq, move || {
                            if seq == 1 {
                                return Ok(BlockWork::Rows(vec![row(99)]));
                            }
                            Ok(BlockWork::Parts {
                                count: 8,
                                produce: Arc::new(move |part| {
                                    running.fetch_add(1, Ordering::SeqCst);
                                    let started = Instant::now();
                                    while !seen_together.load(Ordering::SeqCst) {
                                        if running.load(Ordering::SeqCst) >= 2 {
                                            seen_together.store(true, Ordering::SeqCst);
                                        }
                                        assert!(
                                            started.elapsed() < Duration::from_secs(20),
                                            "no second thread took a part"
                                        );
                                        std::thread::yield_now();
                                    }
                                    running.fetch_sub(1, Ordering::SeqCst);
                                    Ok(vec![row(part as i64)])
                                }),
                            })
                        })
                        .unwrap();
                });
                // The thread holding block 1 must find block 0 handed in.
                std::thread::sleep(Duration::from_millis(50));
            }
        });
        writer.finish(false).unwrap();
        assert_eq!(*rows.lock().unwrap(), [0, 1, 2, 3, 4, 5, 6, 7, 99]);
    }

    #[test]
    fn a_failing_part_ends_the_pass_without_leaving_threads_waiting() {
        let (writer, rows) = writer(2, 1);
        let failures = AtomicUsize::new(0);
        let next = AtomicU64::new(0);
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| loop {
                    let seq = next.fetch_add(1, Ordering::Relaxed);
                    if seq >= 40 {
                        break;
                    }
                    let committed = writer.sender().commit_work(seq, || {
                        Ok(BlockWork::Parts {
                            count: 5,
                            produce: Arc::new(move |part| {
                                if seq == 6 && part == 2 {
                                    return Err(anyhow!("part failed"));
                                }
                                Ok(vec![row((seq * 10) as i64 + part as i64)])
                            }),
                        })
                    });
                    if committed.is_err() {
                        failures.fetch_add(1, Ordering::Relaxed);
                        break;
                    }
                });
            }
        });
        assert_eq!(failures.load(Ordering::Relaxed), 1);
        writer.finish(true).unwrap();
        // What was written of a failed pass is in order and holds nothing
        // of the failed part. Which units made it is a matter of timing:
        // the failure turns away units that were still being produced, also
        // earlier ones.
        let rows = rows.lock().unwrap();
        assert!(rows.windows(2).all(|pair| pair[0] < pair[1]));
        assert!(!rows.contains(&62));
    }

    #[test]
    fn a_sink_failing_mid_run_ends_the_pass_without_leaving_threads_waiting() {
        use crate::failure::{classify, FailureClass};
        use crate::sinks::GeoParquetSink;

        // A GeoParquet table whose second row group fails on its encoder
        // thread, behind a backlog and a gate that make the writer thread
        // and the workers wait at every step.
        let file = tempfile::NamedTempFile::with_suffix(".parquet").unwrap();
        let sink = GeoParquetSink::for_pipeline_test(file.path(), Vec::new(), 50, 2, 1)
            .unwrap()
            .with_batch_size(10)
            .failing_at_row_group(1);
        let sink: Box<dyn DataSink> = Box::new(sink);
        let encoders = EncoderMap::from([("t".to_string(), sink.batch_encoder())]);
        let sinks = SinkMap::from([("t".to_string(), Arc::new(Mutex::new(sink)))]);
        let writer = SinkWriter::spawn_with(sinks, encoders, "test", 2, 1).unwrap();

        // 2,000 rows: forty row groups if nothing failed.
        let failures = AtomicUsize::new(0);
        let next = AtomicU64::new(0);
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| loop {
                    let seq = next.fetch_add(1, Ordering::Relaxed);
                    if seq >= 400 {
                        break;
                    }
                    let rows = (0..5).map(|k| row((seq * 5 + k) as i64)).collect();
                    if writer.sender().commit_block(seq, || Ok(rows)).is_err() {
                        failures.fetch_add(1, Ordering::Relaxed);
                        break;
                    }
                });
            }
        });
        let error = writer
            .finish(failures.load(Ordering::Relaxed) > 0)
            .expect_err("the sink failed");
        assert!(
            format!("{error:#}").contains("injected row group failure"),
            "{error:#}"
        );
        // As any other failure inside a sink that is not an I/O error.
        assert_eq!(classify(&error), FailureClass::Internal);
    }
}
