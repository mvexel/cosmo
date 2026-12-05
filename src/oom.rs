//! Best-effort `failed`/`out_of_memory` record when an allocation failure
//! aborts the process (subprocess contract, `--json-events` only).
//!
//! Rust reacts to a failed infallible allocation by printing one line and
//! calling `abort()`. The stable toolchain has no hook for that, so this is
//! done in two parts:
//!
//! 1. [`Reporting`], a global allocator wrapper, remembers which thread last
//!    got a null pointer from the inner allocator. It does nothing else: a
//!    null is not fatal for callers that asked fallibly (`try_reserve`).
//! 2. A `SIGABRT` handler, installed by [`install`], writes the preformatted
//!    [`RECORD`] to fd 2 when the aborting thread is that thread, then lets
//!    the abort proceed. The process still dies by `SIGABRT`.
//!
//! The handler only loads atomics and calls `pthread_self`, `write` and
//! `raise`; it does not allocate, lock, or format.

use std::alloc::{GlobalAlloc, Layout};
use std::sync::atomic::{AtomicUsize, Ordering};

/// The record, with a leading newline so that a line another thread (or the
/// C allocator) had only partly written to stderr ends before it starts.
/// Every field is fixed at compile time; `failed` has no per-run fields.
pub const RECORD: &str = concat!(
    "\n",
    r#"{"event":"failed","code":"out_of_memory","class":"environment","retryable":true,"#,
    r#""message":"memory allocation failed; the process aborted","#,
    r#""schema_version":1,"cosmo_version":""#,
    env!("CARGO_PKG_VERSION"),
    "\"}\n"
);

/// `pthread_self()` of the thread whose allocation most recently failed;
/// 0 when none has. Written only on the failure path.
static FAILED_THREAD: AtomicUsize = AtomicUsize::new(0);

/// Global allocator wrapper: forwards to `A` and records a failed allocation.
/// The only cost on the success path is the null check of the result.
pub struct Reporting<A>(pub A);

#[cold]
#[inline(never)]
fn record_failure() {
    FAILED_THREAD.store(current_thread(), Ordering::Relaxed);
}

#[cfg(unix)]
fn current_thread() -> usize {
    // SAFETY: always valid to call; async-signal-safe.
    unsafe { libc::pthread_self() as usize }
}
/// No handler is installed elsewhere; the value is never compared.
#[cfg(not(unix))]
fn current_thread() -> usize {
    1
}

// SAFETY: every method returns exactly what the inner allocator returned for
// the same arguments; the wrapper only observes null results.
unsafe impl<A: GlobalAlloc> GlobalAlloc for Reporting<A> {
    #[inline]
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = self.0.alloc(layout);
        if ptr.is_null() {
            record_failure();
        }
        ptr
    }
    #[inline]
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let ptr = self.0.alloc_zeroed(layout);
        if ptr.is_null() {
            record_failure();
        }
        ptr
    }
    #[inline]
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let new = self.0.realloc(ptr, layout, new_size);
        if new.is_null() {
            record_failure();
        }
        new
    }
    #[inline]
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        self.0.dealloc(ptr, layout)
    }
}

/// Install the `SIGABRT` handler. Called only with `--json-events`; without
/// it nothing is installed and an allocation failure behaves as before.
pub fn install() {
    #[cfg(unix)]
    // SAFETY: `action` is fully initialized before use and the handler is
    // async-signal-safe.
    unsafe {
        let mut action: libc::sigaction = std::mem::zeroed();
        let handler: extern "C" fn(libc::c_int) = on_abort;
        action.sa_sigaction = handler as libc::sighandler_t;
        // One shot: the default disposition is back before the handler runs,
        // so the re-raised signal terminates the process.
        action.sa_flags = libc::SA_RESETHAND;
        libc::sigemptyset(&mut action.sa_mask);
        libc::sigaction(libc::SIGABRT, &action, std::ptr::null_mut());
    }
}

#[cfg(unix)]
extern "C" fn on_abort(_signal: libc::c_int) {
    // `abort()` raises the signal on the calling thread, so after a failed
    // allocation this runs on the thread recorded by the allocator. An abort
    // on any other thread (or a SIGABRT sent from outside, unless it happens
    // to be delivered to that thread) is not reported as out of memory.
    let failed = FAILED_THREAD.load(Ordering::Relaxed);
    if failed != 0
        && failed == current_thread()
        && crate::events::enabled()
        && crate::events::claim_terminal_record()
    {
        write_stderr(RECORD.as_bytes());
    }
    // SIGABRT is blocked while its handler runs; this becomes pending and is
    // delivered with the default action as soon as the handler returns.
    // SAFETY: `raise` is async-signal-safe.
    unsafe {
        libc::raise(libc::SIGABRT);
    }
}

/// `write(2)` until everything is written or an error other than EINTR.
#[cfg(unix)]
fn write_stderr(mut bytes: &[u8]) {
    while !bytes.is_empty() {
        // SAFETY: the pointer and length describe `bytes`.
        let written = unsafe { libc::write(2, bytes.as_ptr().cast(), bytes.len()) };
        if written > 0 {
            bytes = &bytes[written as usize..];
        } else if written == 0
            || std::io::Error::last_os_error().kind() != std::io::ErrorKind::Interrupted
        {
            return;
        }
    }
}

/// Debug builds only: fail an allocation when the Nth data block (1-based)
/// reaches feature extraction, if `COSMO_DEBUG_OOM_AT_BLOCK=N` is set. The
/// request is larger than any address space, so the system allocator itself
/// returns null and the ordinary abort path runs, on every platform.
#[cfg(debug_assertions)]
pub fn debug_trigger() {
    use std::sync::atomic::AtomicU64;
    static TARGET: std::sync::OnceLock<Option<u64>> = std::sync::OnceLock::new();
    static SEEN: AtomicU64 = AtomicU64::new(0);
    let target = TARGET.get_or_init(|| {
        std::env::var("COSMO_DEBUG_OOM_AT_BLOCK")
            .ok()
            .and_then(|value| value.parse().ok())
    });
    if let Some(target) = target {
        if SEEN.fetch_add(1, Ordering::SeqCst) + 1 == *target {
            let huge: Vec<u8> = Vec::with_capacity(std::hint::black_box(isize::MAX as usize));
            std::hint::black_box(huge);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::failure::FailureClass;
    use serde_json::{json, Value};

    #[test]
    fn record_is_one_complete_failed_event_after_a_newline() {
        let body = RECORD.strip_prefix('\n').expect("leading newline");
        let line = body.strip_suffix('\n').expect("trailing newline");
        assert!(!line.contains('\n'), "exactly one line");
        let class = FailureClass::Environment;
        // The same fields, with the same meaning, as every other `failed`
        // record (`events::failed` plus what `events::emit` adds).
        assert_eq!(
            serde_json::from_str::<Value>(line).unwrap(),
            json!({
                "event": "failed", "code": "out_of_memory", "class": class.as_str(),
                "retryable": class.retryable(),
                "message": "memory allocation failed; the process aborted",
                "schema_version": 1, "cosmo_version": env!("CARGO_PKG_VERSION")
            })
        );
        // One write of at most PIPE_BUF bytes is atomic on a pipe.
        assert!(RECORD.len() <= 512);
    }

    #[test]
    fn wrapper_forwards_to_the_inner_allocator_and_notes_only_failures() {
        struct Fake;
        static mut SLOT: [u8; 16] = [0; 16];
        unsafe impl GlobalAlloc for Fake {
            unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
                if layout.size() > 16 {
                    std::ptr::null_mut()
                } else {
                    std::ptr::addr_of_mut!(SLOT).cast()
                }
            }
            unsafe fn dealloc(&self, _: *mut u8, _: Layout) {}
        }
        let wrapped = Reporting(Fake);
        let small = Layout::from_size_align(8, 1).unwrap();
        let large = Layout::from_size_align(32, 1).unwrap();
        // The flag is process-wide and other tests allocate concurrently, but
        // no allocation of theirs fails, so only this thread can set it.
        unsafe {
            let ptr = wrapped.alloc(small);
            assert!(!ptr.is_null());
            assert!(!wrapped.alloc_zeroed(small).is_null());
            assert_eq!(FAILED_THREAD.load(Ordering::Relaxed), 0);
            // Default `realloc` of `Fake` allocates anew: too large, so null.
            assert!(wrapped.realloc(ptr, small, 32).is_null());
            assert_eq!(FAILED_THREAD.load(Ordering::Relaxed), current_thread());
            FAILED_THREAD.store(0, Ordering::Relaxed);
            assert!(wrapped.alloc(large).is_null());
            assert_eq!(FAILED_THREAD.load(Ordering::Relaxed), current_thread());
            FAILED_THREAD.store(0, Ordering::Relaxed);
            assert!(wrapped.alloc_zeroed(large).is_null());
            assert_eq!(FAILED_THREAD.load(Ordering::Relaxed), current_thread());
            FAILED_THREAD.store(0, Ordering::Relaxed);
        }
    }
}
