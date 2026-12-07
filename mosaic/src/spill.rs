//! Partitioned scratch storage.
//!
//! Workers append elements to per-partition buffers; a buffer that grows
//! past a limit is encoded as a lightly compressed block and appended to one
//! scratch file. Reading a partition back is reading its chunk list. Both
//! the conversion (partitions are coarse tiles) and the sorted PBF writer
//! (partitions are ID ranges) are built on this.

use crate::batch::Batch;
use crate::block::{Decoder, Encoder, M_ALL};
use anyhow::{Context, Result};
use std::collections::HashMap;
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::{Mutex, MutexGuard};

pub struct Spill {
    file: File,
    state: Mutex<(u64, HashMap<u64, Vec<(u64, u32)>>)>,
}

impl Spill {
    pub fn create(dir: &Path, name: &str) -> Result<Spill> {
        let path = dir.join(format!("mosaic-{name}-{}.tmp", std::process::id()));
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)
            .with_context(|| format!("create {}", path.display()))?;
        // Reachable only through the handle from here on.
        std::fs::remove_file(&path).ok();
        Ok(Spill {
            file,
            state: Mutex::new((0, HashMap::new())),
        })
    }

    fn put(&self, part: u64, bytes: &[u8]) -> Result<()> {
        let off = {
            let mut st = self
                .state
                .lock()
                .map_err(|_| anyhow::anyhow!("spill lock"))?;
            let off = st.0;
            st.0 += bytes.len() as u64;
            st.1.entry(part)
                .or_default()
                .push((off, bytes.len() as u32));
            off
        };
        self.file.write_all_at(bytes, off).context("spill write")
    }

    /// Bytes written, and the chunk list of every partition, sorted by key.
    pub fn take_index(&self) -> Result<(u64, Vec<(u64, Vec<(u64, u32)>)>)> {
        let mut st = self
            .state
            .lock()
            .map_err(|_| anyhow::anyhow!("spill lock"))?;
        let mut parts: Vec<_> = st.1.drain().collect();
        parts.sort_unstable_by_key(|p| p.0);
        Ok((st.0, parts))
    }

    /// Load every chunk of a partition into one batch.
    pub fn load(&self, chunks: &[(u64, u32)], dst: &mut Batch) -> Result<()> {
        let mut dec = Decoder::new()?;
        let mut buf = Vec::new();
        for &(off, len) in chunks {
            buf.resize(len as usize, 0);
            self.file
                .read_exact_at(&mut buf, off)
                .context("spill read")?;
            dec.decode(&buf, M_ALL, dst)
                .with_context(|| format!("scratch chunk of {len} bytes at {off}"))?;
        }
        Ok(())
    }
}

/// One thread's partition buffers.
pub struct Worker {
    index: HashMap<u64, usize>,
    keys: Vec<u64>,
    pub batches: Vec<Batch>,
    touched: Vec<usize>,
    is_touched: Vec<bool>,
    cur: (u64, usize),
    /// Last user name interned: batch, string address, length, id.
    ucache: (usize, usize, usize, u32),
    enc: Encoder,
    buf: Vec<u8>,
    pub refs: Vec<i64>,
    pub lons: Vec<i32>,
    pub lats: Vec<i32>,
    /// Heap bytes each buffer has reached since its memory was last given
    /// back. A cleared buffer keeps its capacity, so this, not the current
    /// content, is what the worker holds.
    high: Vec<usize>,
    high_total: usize,
    /// When each buffer was last written to, in blocks.
    stamp: Vec<u64>,
    clock: u64,
    budget: usize,
}

impl Worker {
    fn new(budget: usize) -> Result<Self> {
        Ok(Worker {
            high: Vec::new(),
            high_total: 0,
            stamp: Vec::new(),
            clock: 0,
            budget,
            index: HashMap::new(),
            keys: Vec::new(),
            batches: Vec::new(),
            touched: Vec::new(),
            is_touched: Vec::new(),
            cur: (u64::MAX, usize::MAX),
            ucache: (usize::MAX, 0, 0, 0),
            enc: Encoder::new(1)?,
            buf: Vec::new(),
            refs: Vec::new(),
            lons: Vec::new(),
            lats: Vec::new(),
        })
    }

    /// Index of the buffer of partition `part`.
    #[inline]
    pub fn slot(&mut self, part: u64) -> usize {
        if self.cur.0 == part && self.cur.1 != usize::MAX {
            return self.cur.1;
        }
        let i = match self.index.get(&part) {
            Some(&i) => i,
            None => {
                self.batches.push(Batch::new());
                self.keys.push(part);
                self.is_touched.push(false);
                self.high.push(0);
                self.stamp.push(0);
                self.index.insert(part, self.batches.len() - 1);
                self.batches.len() - 1
            }
        };
        if !self.is_touched[i] {
            self.is_touched[i] = true;
            self.touched.push(i);
        }
        self.cur = (part, i);
        i
    }

    /// Intern a user name. Consecutive elements usually share the name, and
    /// the same `&str` from the same source block has the same address.
    #[inline]
    pub fn user(&mut self, i: usize, name: &str) -> u32 {
        if name.is_empty() {
            return 0;
        }
        let (p, l) = (name.as_ptr() as usize, name.len());
        if self.ucache.0 == i && self.ucache.1 == p && self.ucache.2 == l {
            return self.ucache.3;
        }
        let sid = self.batches[i].strings.intern(name.as_bytes());
        self.ucache = (i, p, l, sid);
        sid
    }

    fn flush(&mut self, i: usize, spill: &Spill) -> Result<()> {
        let b = &self.batches[i];
        if b.is_empty() {
            return Ok(());
        }
        let n: Vec<u32> = (0..b.n_id.len() as u32).collect();
        let w: Vec<u32> = (0..b.w_id.len() as u32).collect();
        let r: Vec<u32> = (0..b.r_id.len() as u32).collect();
        self.buf.clear();
        self.enc.encode(b, &n, &w, &r, &mut self.buf)?;
        spill.put(self.keys[i], &self.buf)?;
        self.batches[i].clear();
        self.ucache.0 = usize::MAX;
        Ok(())
    }

    /// Spill the buffers that the work since the last call grew past
    /// `limit` bytes of heap. When the worker holds more than its budget,
    /// spill the buffers that have been idle longest and give their memory
    /// back: the input is in ID order, so the places a worker writes to
    /// change over time and old buffers would otherwise pile up.
    pub fn after_block(&mut self, limit: usize, spill: &Spill) -> Result<()> {
        self.ucache.0 = usize::MAX;
        self.clock += 1;
        for i in std::mem::take(&mut self.touched) {
            self.is_touched[i] = false;
            self.stamp[i] = self.clock;
            let size = self.batches[i].heap_bytes();
            if size > self.high[i] {
                self.high_total += size - self.high[i];
                self.high[i] = size;
            }
            if size >= limit {
                self.flush(i, spill)?;
            }
        }
        if self.high_total > self.budget {
            let mut order: Vec<usize> = (0..self.batches.len())
                .filter(|&i| self.high[i] > 0)
                .collect();
            order.sort_unstable_by_key(|&i| self.stamp[i]);
            for i in order {
                if self.high_total <= self.budget / 2 {
                    break;
                }
                self.flush(i, spill)?;
                self.batches[i] = Batch::new();
                self.high_total -= self.high[i];
                self.high[i] = 0;
            }
        }
        self.cur = (u64::MAX, usize::MAX);
        Ok(())
    }

    fn flush_all(&mut self, spill: &Spill) -> Result<()> {
        for i in 0..self.batches.len() {
            self.flush(i, spill)?;
        }
        self.touched.clear();
        self.is_touched.iter_mut().for_each(|t| *t = false);
        self.cur = (u64::MAX, usize::MAX);
        Ok(())
    }
}

/// One `Worker` per rayon thread.
pub struct Workers {
    workers: Vec<Mutex<Worker>>,
}

impl Workers {
    /// `budget` bounds the heap bytes of all partition buffers together.
    pub fn new(budget: usize) -> Result<Workers> {
        let n = rayon::current_num_threads().max(1);
        Ok(Workers {
            workers: (0..n + 1)
                .map(|_| Worker::new(budget / (n + 1)).map(Mutex::new))
                .collect::<Result<_>>()?,
        })
    }

    /// The calling thread's worker. Threads outside the pool share the last
    /// slot.
    pub fn get(&self) -> Result<MutexGuard<'_, Worker>> {
        let n = self.workers.len() - 1;
        let i = rayon::current_thread_index().map(|i| i % n).unwrap_or(n);
        self.workers[i]
            .lock()
            .map_err(|_| anyhow::anyhow!("worker lock"))
    }

    pub fn flush_all(&self, spill: &Spill) -> Result<()> {
        for w in &self.workers {
            w.lock()
                .map_err(|_| anyhow::anyhow!("worker lock"))?
                .flush_all(spill)?;
        }
        Ok(())
    }
}
