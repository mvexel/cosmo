//! Peak memory of the run, for the `resources` object of `completed`.
//!
//! Linux only: the numbers come from `/proc/self/status`. Elsewhere, and
//! whenever a value cannot be read or parsed, the field is null. Nothing here
//! can fail a run.

use serde_json::{json, Value};
use std::io::Read;
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::thread::JoinHandle;
use std::time::Duration;

const STATUS_PATH: &str = "/proc/self/status";
const SAMPLE_INTERVAL: Duration = Duration::from_secs(1);
/// `/proc/self/status` is under 2 KiB; a line past this size is not read.
const STATUS_BUFFER_BYTES: usize = 8192;

/// The sampled fields of `/proc/self/status`, in bytes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Sample {
    anon: Option<u64>,
    file: Option<u64>,
    shmem: Option<u64>,
}

impl Sample {
    fn parse(status: &[u8]) -> Self {
        Self {
            anon: status_bytes(status, "RssAnon"),
            file: status_bytes(status, "RssFile"),
            shmem: status_bytes(status, "RssShmem"),
        }
    }

    /// Keep, per field, the larger of the two; a missing value never hides
    /// one that was read.
    fn max(self, other: Self) -> Self {
        Self {
            anon: self.anon.max(other.anon),
            file: self.file.max(other.file),
            shmem: self.shmem.max(other.shmem),
        }
    }
}

/// The value of a `Key:   123 kB` line of `/proc/self/status`, in bytes.
fn status_bytes(status: &[u8], key: &str) -> Option<u64> {
    let line = status.split(|&byte| byte == b'\n').find_map(|line| {
        line.strip_prefix(key.as_bytes())
            .and_then(|rest| rest.strip_prefix(b":"))
    })?;
    let mut fields = std::str::from_utf8(line).ok()?.split_ascii_whitespace();
    let value: u64 = fields.next()?.parse().ok()?;
    match fields.next() {
        Some("kB") => value.checked_mul(1024),
        _ => None,
    }
}

/// Read the status file into `buffer` (no allocation); the bytes read, or
/// `None` on any error.
fn read_status(buffer: &mut [u8]) -> Option<&[u8]> {
    let mut file = std::fs::File::open(STATUS_PATH).ok()?;
    let mut filled = 0;
    while filled < buffer.len() {
        match file.read(&mut buffer[filled..]) {
            Ok(0) => break,
            Ok(read) => filled += read,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            Err(_) => return None,
        }
    }
    Some(&buffer[..filled])
}

#[derive(Default)]
struct State {
    stop: bool,
    peaks: Sample,
}

#[derive(Default)]
struct Shared {
    state: Mutex<State>,
    wake: Condvar,
}

impl Shared {
    fn sample(&self, buffer: &mut [u8]) {
        let Some(status) = read_status(buffer) else {
            return;
        };
        let sample = Sample::parse(status);
        if let Ok(mut state) = self.state.lock() {
            state.peaks = state.peaks.max(sample);
        }
    }

    /// One read a second until told to stop. The wait is on a condition
    /// variable, so stopping does not wait out the interval.
    fn run(&self) {
        let mut buffer = [0u8; STATUS_BUFFER_BYTES];
        loop {
            self.sample(&mut buffer);
            let Ok(state) = self.state.lock() else {
                return;
            };
            if state.stop {
                return;
            }
            match self.wake.wait_timeout(state, SAMPLE_INTERVAL) {
                Ok((state, _)) if !state.stop => {}
                _ => return,
            }
        }
    }
}

struct Sampler {
    shared: Arc<Shared>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

static SAMPLER: OnceLock<Sampler> = OnceLock::new();

/// Start sampling memory, once per process. Does nothing off Linux. The
/// thread is never joined on failure or panic paths: the process exits when
/// `main` returns whether or not it is still waiting.
pub fn start() {
    if !cfg!(target_os = "linux") {
        return;
    }
    SAMPLER.get_or_init(|| {
        let shared = Arc::new(Shared::default());
        let worker = Arc::clone(&shared);
        let thread = std::thread::Builder::new()
            .name("cosmo-memory-sampler".into())
            .stack_size(64 * 1024)
            .spawn(move || worker.run())
            .ok();
        Sampler {
            shared,
            thread: Mutex::new(thread),
        }
    });
}

/// Stop the sampler, take one last sample and return the `resources` object.
/// Call it right before the terminal record is built.
pub fn finish() -> Value {
    let mut buffer = [0u8; STATUS_BUFFER_BYTES];
    let mut peaks = Sample::default();
    if let Some(sampler) = SAMPLER.get() {
        if let Ok(mut state) = sampler.shared.state.lock() {
            state.stop = true;
        }
        sampler.shared.wake.notify_all();
        let thread = sampler.thread.lock().ok().and_then(|mut slot| slot.take());
        if let Some(thread) = thread {
            // A sampler that panicked only loses its samples.
            let _ = thread.join();
        }
        sampler.shared.sample(&mut buffer);
        if let Ok(state) = sampler.shared.state.lock() {
            peaks = state.peaks;
        }
    }
    let peak_rss = if cfg!(target_os = "linux") {
        read_status(&mut buffer).and_then(|status| status_bytes(status, "VmHWM"))
    } else {
        None
    };
    report(peak_rss, peaks)
}

fn report(peak_rss: Option<u64>, peaks: Sample) -> Value {
    json!({
        "peak_rss_bytes": peak_rss,
        "peak_rss_anon_bytes": peaks.anon,
        "peak_rss_file_bytes": peaks.file,
        "peak_rss_shmem_bytes": peaks.shmem,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const STATUS: &str = "Name:\tcosmo\nUmask:\t0022\nState:\tR (running)\nTgid:\t4242\n\
VmPeak:\t 2101248 kB\nVmSize:\t 2035712 kB\nVmLck:\t       0 kB\nVmHWM:\t  412340 kB\n\
VmRSS:\t  398112 kB\nRssAnon:\t  301000 kB\nRssFile:\t   97112 kB\nRssShmem:\t       0 kB\n\
VmData:\t  512000 kB\nThreads:\t9\nvoluntary_ctxt_switches:\t150\n";

    #[test]
    fn parses_the_memory_lines_of_proc_status() {
        let status = STATUS.as_bytes();
        assert_eq!(status_bytes(status, "VmHWM"), Some(412_340 * 1024));
        assert_eq!(
            Sample::parse(status),
            Sample {
                anon: Some(301_000 * 1024),
                file: Some(97_112 * 1024),
                shmem: Some(0),
            }
        );
        // A key is a whole field name, not a prefix of one.
        assert_eq!(status_bytes(status, "Vm"), None);
        assert_eq!(status_bytes(status, "Rss"), None);
        assert_eq!(status_bytes(status, "Threads"), None, "no unit");
    }

    #[test]
    fn unreadable_values_are_absent_not_errors() {
        // Kernels before 4.5 have no Rss* breakdown.
        let old = b"VmHWM:\t     100 kB\nVmRSS:\t      90 kB\n";
        assert_eq!(Sample::parse(old), Sample::default());
        assert_eq!(status_bytes(old, "VmHWM"), Some(102_400));

        for bad in [
            "RssAnon:\n",
            "RssAnon:\t kB\n",
            "RssAnon:\t-5 kB\n",
            "RssAnon:\t12 MB\n",
            "RssAnon:\t12\n",
            "RssAnon:\t99999999999999999999 kB\n",
            "RssAnon:\t18446744073709551615 kB\n",
            "RssAnon\t12 kB\n",
            "RssAnon:\t\u{fffd}\u{fffd} kB\n",
            "",
        ] {
            assert_eq!(status_bytes(bad.as_bytes(), "RssAnon"), None, "{bad:?}");
        }
        assert_eq!(status_bytes(b"RssAnon:\t12 kB", "RssAnon"), Some(12_288));
        assert_eq!(
            status_bytes(b"\xff\xfe\nRssAnon: 1 kB\n", "RssAnon"),
            Some(1024)
        );
    }

    #[test]
    fn peaks_keep_the_maximum_per_field() {
        let a = Sample {
            anon: Some(10),
            file: None,
            shmem: Some(0),
        };
        let b = Sample {
            anon: Some(7),
            file: Some(3),
            shmem: None,
        };
        let expected = Sample {
            anon: Some(10),
            file: Some(3),
            shmem: Some(0),
        };
        assert_eq!(a.max(b), expected);
        assert_eq!(b.max(a), expected);
    }

    #[test]
    fn report_has_all_four_fields_and_null_for_unknown() {
        let value = report(
            Some(5),
            Sample {
                anon: Some(3),
                file: None,
                shmem: Some(0),
            },
        );
        assert_eq!(
            value,
            json!({
                "peak_rss_bytes": 5, "peak_rss_anon_bytes": 3,
                "peak_rss_file_bytes": null, "peak_rss_shmem_bytes": 0
            })
        );
    }

    #[test]
    fn sampler_stops_promptly_and_reports_for_this_platform() {
        let started = std::time::Instant::now();
        start();
        start();
        let value = finish();
        // Stopping does not wait out the sampling interval.
        assert!(started.elapsed() < SAMPLE_INTERVAL);
        let fields = [
            "peak_rss_bytes",
            "peak_rss_anon_bytes",
            "peak_rss_file_bytes",
            "peak_rss_shmem_bytes",
        ];
        assert_eq!(value.as_object().map(|object| object.len()), Some(4));
        for field in fields {
            if cfg!(target_os = "linux") {
                assert!(value[field].is_u64(), "{field}: {value}");
            } else {
                assert!(value[field].is_null(), "{field}: {value}");
            }
        }
        // A second report still works once the sampler is gone.
        assert_eq!(finish().as_object().map(|object| object.len()), Some(4));
    }
}
