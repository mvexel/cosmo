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

use anyhow::{anyhow, Result};
use crossbeam_channel::{bounded, Sender};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crate::sinks::{encode_block, write_table_batch, EncoderMap, FeatureRow, TableBatch};

use super::sink_setup::SinkMap;

/// One block's encoded output and the memory it holds.
struct BlockBatch {
    tables: Vec<(String, TableBatch)>,
    bytes: usize,
}

/// Blocks a worker may be ahead of the next block to be written, per worker
/// thread. Workers take blocks in input order, so they are normally within
/// one block per thread of each other; the rest is slack for blocks that take
/// longer than their neighbours.
const WINDOW_BLOCKS_PER_THREAD: u64 = 4;

/// Encoded output that may wait for its turn, per worker thread, with a floor
/// for low thread counts. A block that is next in line is never made to wait,
/// so a block larger than the whole budget still passes.
const HELD_BYTES_PER_THREAD: usize = 2 << 20;
const HELD_BYTES_MIN: usize = 8 << 20;

struct GateState {
    /// Sequence number of the block the writer writes next.
    next: u64,
    /// Encoded bytes admitted and not yet written.
    held_bytes: usize,
    aborted: bool,
}

/// Keeps workers within a window of the block the writer needs next, in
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

    /// Wait until block `seq`, holding `bytes` of output, may be queued.
    /// False if the pass was aborted.
    fn admit(&self, seq: u64, bytes: usize) -> bool {
        let mut state = self.lock();
        while !state.aborted
            && seq != state.next
            && (seq >= state.next + self.window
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

    /// The writer wrote the block before `next`, which held `bytes`.
    fn written(&self, next: u64, bytes: usize) {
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
    tx: Sender<(u64, BlockBatch)>,
    encoders: EncoderMap,
    gate: Arc<OrderGate>,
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
        produce: impl FnOnce() -> Result<Vec<(String, FeatureRow)>>,
    ) -> Result<()> {
        let mut abort = AbortOnDrop(Some(&self.gate));
        let rows = produce()?;
        let tables = if rows.is_empty() {
            Vec::new()
        } else {
            encode_block(rows, &self.encoders)?
        };
        let bytes = tables.iter().map(|(_, batch)| batch.held_bytes()).sum();
        if self.gate.admit(seq, bytes) {
            self.tx
                .send((seq, BlockBatch { tables, bytes }))
                .map_err(|err| anyhow!("Pipeline: Failed to send feature batch: {err}"))?;
        }
        abort.0 = None;
        Ok(())
    }
}

impl SinkSender {
    /// Encode a block's rows and queue them to be written on arrival, outside
    /// the ordered sequence. Only for a pass that does not number its blocks;
    /// not to be mixed with [`SinkSender::commit_block`] in one pass.
    pub(crate) fn send_block(&self, rows: Vec<(String, FeatureRow)>) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let tables = encode_block(rows, &self.encoders)?;
        self.tx
            .send((UNORDERED, BlockBatch { tables, bytes: 0 }))
            .map_err(|err| anyhow!("Pipeline: Failed to send feature batch: {err}"))
    }
}

/// Sequence number of a block written in arrival order.
const UNORDERED: u64 = u64::MAX;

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
        let gate = Arc::new(OrderGate {
            state: Mutex::new(GateState {
                next: 0,
                held_bytes: 0,
                aborted: false,
            }),
            changed: Condvar::new(),
            window,
            byte_budget: (threads * HELD_BYTES_PER_THREAD).max(HELD_BYTES_MIN),
        });
        // The gate admits at most `window` blocks beyond the one being
        // written, so a queue of that size never makes a worker wait.
        let (tx, rx) = bounded::<(u64, BlockBatch)>(window as usize + 1);

        let writer_gate = Arc::clone(&gate);
        let thread = std::thread::spawn(move || -> Result<HashMap<String, u64>> {
            let mut match_counts: HashMap<String, u64> = HashMap::new();
            let started = Instant::now();
            let mut busy = Duration::ZERO;
            // Wakes waiting workers however this thread ends.
            let _abort = AbortOnDrop(Some(&writer_gate));

            let mut write = |batch: BlockBatch| -> Result<()> {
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

            // Blocks that arrived before their turn.
            let mut held: BTreeMap<u64, BlockBatch> = BTreeMap::new();
            let mut next = 0u64;
            for (seq, batch) in rx {
                if seq == UNORDERED {
                    write(batch)?;
                    continue;
                }
                held.insert(seq, batch);
                while let Some(batch) = held.remove(&next) {
                    let bytes = batch.bytes;
                    write(batch)?;
                    next += 1;
                    writer_gate.written(next, bytes);
                }
            }
            // Blocks can only be missing after a failed pass; keep what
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
            sender: SinkSender { tx, encoders, gate },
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
