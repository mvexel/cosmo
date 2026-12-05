//! The single thread that appends to the sinks, and the handle worker threads
//! use to feed it.
//!
//! Workers do the expensive part: [`SinkSender::send_block`] serializes a
//! block's rows with each table's [`crate::sinks::BatchEncoder`] before
//! queueing them. The writer thread only appends finished batches, so it does
//! not limit how far extraction scales with threads.

use anyhow::{anyhow, Result};
use crossbeam_channel::{bounded, Sender};
use std::collections::HashMap;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crate::sinks::{encode_block, write_table_batch, EncoderMap, FeatureRow, TableBatch};

use super::sink_setup::SinkMap;

type BlockBatch = Vec<(String, TableBatch)>;

/// Feeds the writer thread. Shared by reference between worker threads.
pub(crate) struct SinkSender {
    tx: Sender<BlockBatch>,
    encoders: EncoderMap,
}

impl SinkSender {
    /// Encode one block's rows on the calling thread and queue them for
    /// writing. Blocks while the writer is behind (bounded queue), which keeps
    /// memory independent of how fast the workers are.
    pub(crate) fn send_block(&self, rows: Vec<(String, FeatureRow)>) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        self.tx
            .send(encode_block(rows, &self.encoders)?)
            .map_err(|err| anyhow!("Pipeline: Failed to send feature batch: {err}"))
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

        // A queued item is one block's finished output. Two per worker keeps
        // the writer fed without letting output pile up behind it.
        let queue_len = (rayon::current_num_threads() * 2).max(2);
        let (tx, rx) = bounded::<BlockBatch>(queue_len);

        let thread = std::thread::spawn(move || -> Result<HashMap<String, u64>> {
            let mut match_counts: HashMap<String, u64> = HashMap::new();
            let started = Instant::now();
            let mut busy = Duration::ZERO;

            for batch in rx {
                let batch_started = Instant::now();
                for (table_name, table_batch) in batch {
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
            sender: SinkSender { tx, encoders },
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
