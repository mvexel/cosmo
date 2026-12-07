//! Process measurements and small helpers.

use std::time::Instant;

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
    pub fn total(&self) -> (f64, f64) {
        self.rows
            .iter()
            .fold((0.0, 0.0), |a, r| (a.0 + r.1, a.1 + r.2))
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
