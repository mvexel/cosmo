//! Process measurements and small helpers.

use anyhow::{Context, Result};
use rayon::prelude::*;
use std::sync::mpsc;
use std::time::Instant;

/// Run `work` on every item in parallel and hand the results to `consume`
/// in the order of the items, on the calling thread.
///
/// Items are worked on in groups of `group`. The next group is under way
/// while the results of the one before are consumed, so the workers do not
/// wait for the consumer; at most two groups of results exist at a time.
/// Must not be called from a thread of the pool it uses.
pub fn in_order<I: Sync, T: Send>(
    items: &[I],
    group: usize,
    work: impl Fn(&I) -> T + Sync,
    mut consume: impl FnMut(T) -> Result<()>,
) -> Result<()> {
    let work = &work;
    rayon::in_place_scope(|s| {
        let mut take = |rx: mpsc::Receiver<Vec<T>>| -> Result<()> {
            for r in rx.recv().context("a worker stopped without a result")? {
                consume(r)?;
            }
            Ok(())
        };
        let mut before: Option<mpsc::Receiver<Vec<T>>> = None;
        for part in items.chunks(group.max(1)) {
            let (tx, rx) = mpsc::sync_channel(1);
            s.spawn(move |_| {
                let out: Vec<T> = part.par_iter().map(work).collect();
                // The receiver is gone if the consumer failed.
                let _ = tx.send(out);
            });
            if let Some(rx) = before.replace(rx) {
                take(rx)?;
            }
        }
        match before {
            Some(rx) => take(rx),
            None => Ok(()),
        }
    })
}

/// User plus system CPU seconds of this process so far.
pub fn cpu_seconds() -> f64 {
    // SAFETY: getrusage fills the struct it is given.
    let mut ru: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut ru) };
    let tv = |t: libc::timeval| t.tv_sec as f64 + t.tv_usec as f64 / 1e6;
    tv(ru.ru_utime) + tv(ru.ru_stime)
}

/// Peak resident set size in MiB.
pub fn peak_rss_mib() -> f64 {
    // SAFETY: as above.
    let mut ru: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut ru) };
    if cfg!(target_os = "macos") {
        ru.ru_maxrss as f64 / (1024.0 * 1024.0)
    } else {
        ru.ru_maxrss as f64 / 1024.0
    }
}

/// Anonymous resident memory of the process now, in MiB: what it has
/// allocated, without the files it has mapped. Linux only.
pub fn anon_rss_mib() -> Option<f64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = status.lines().find(|l| l.starts_with("RssAnon:"))?;
    let kib: f64 = line.split_whitespace().nth(1)?.parse().ok()?;
    Some(kib / 1024.0)
}

/// Watches the anonymous memory of the process from a thread of its own
/// and reports the largest value seen. A reader that maps its input has the
/// file's pages in its peak RSS; this is the part that is the reader's own.
pub struct AnonPeak {
    stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
    watcher: Option<std::thread::JoinHandle<f64>>,
}

impl AnonPeak {
    pub fn start() -> AnonPeak {
        use std::sync::atomic::Ordering;
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = stop.clone();
        let watcher = std::thread::spawn(move || {
            let mut peak = 0f64;
            while !flag.load(Ordering::Relaxed) {
                peak = peak.max(anon_rss_mib().unwrap_or(0.0));
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
            peak.max(anon_rss_mib().unwrap_or(0.0))
        });
        AnonPeak {
            stop,
            watcher: Some(watcher),
        }
    }

    /// Largest value seen, or `None` where the system does not report it.
    pub fn finish(mut self) -> Option<f64> {
        self.stop.store(true, std::sync::atomic::Ordering::Relaxed);
        let peak = self.watcher.take()?.join().ok()?;
        (peak > 0.0).then_some(peak)
    }
}

/// Wall and CPU time of named phases.
pub struct Phases {
    start: Instant,
    cpu: f64,
    pub rows: Vec<(String, f64, f64)>,
}

impl Default for Phases {
    fn default() -> Self {
        Phases {
            start: Instant::now(),
            cpu: cpu_seconds(),
            rows: Vec::new(),
        }
    }
}

impl Phases {
    pub fn mark(&mut self, name: &str) {
        let wall = self.start.elapsed().as_secs_f64();
        let cpu = cpu_seconds();
        self.rows.push((name.to_string(), wall, cpu - self.cpu));
        eprintln!("  {name}: {wall:.2} s wall, {:.2} s cpu", cpu - self.cpu);
        self.start = Instant::now();
        self.cpu = cpu;
    }
}

pub fn mib(b: u64) -> f64 {
    b as f64 / (1024.0 * 1024.0)
}

/// View a slice of plain integers as bytes.
pub fn as_bytes<T: Copy>(v: &[T]) -> &[u8] {
    // SAFETY: T is a plain integer type or array of them at every call site;
    // any byte pattern is a valid u8.
    unsafe { std::slice::from_raw_parts(v.as_ptr() as *const u8, std::mem::size_of_val(v)) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn in_order_keeps_order_and_stops_on_error() {
        // Later items finish first; the consumer still sees them in order.
        let items: Vec<u64> = (0..103).collect();
        for group in [1, 4, 7, 200] {
            let mut seen = Vec::new();
            in_order(
                &items,
                group,
                |&i| {
                    std::thread::sleep(std::time::Duration::from_micros((103 - i) * 20));
                    i * 2
                },
                |v| {
                    seen.push(v);
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(
                seen,
                items.iter().map(|i| i * 2).collect::<Vec<_>>(),
                "group {group}"
            );
        }
        // An error from the consumer ends the run after the item it failed on.
        let mut seen = 0;
        let r = in_order(
            &items,
            4,
            |&i| i,
            |v| {
                seen += 1;
                if v == 10 {
                    anyhow::bail!("stop");
                }
                Ok(())
            },
        );
        assert!(r.is_err());
        assert_eq!(seen, 11);
        // Nothing to do.
        in_order(&[] as &[u64], 4, |&i| i, |_| panic!("no item")).unwrap();
    }
}
