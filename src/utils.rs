use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

/// Stable identity of a progress counter in the subprocess contract.
/// `id` and `unit` are API; the human `label` passed to the counter is not.
#[derive(Debug, Clone, Copy)]
pub struct CounterKind {
    pub id: &'static str,
    pub unit: &'static str,
}

impl CounterKind {
    /// Nodes seen by the `--node-cache-mode auto` pre-scan.
    pub const PRESCANNED_NODES: Self = Self::new("prescanned_nodes", "nodes");
    /// Relations selected by a relation-enabled table (not all relations read).
    pub const SELECTED_RELATIONS: Self = Self::new("selected_relations", "relations");
    /// Node coordinates written to the node cache.
    pub const INDEXED_NODES: Self = Self::new("indexed_nodes", "nodes");
    /// Data blocks read for the member ways of selected relations
    /// (only with `--node-cache-file`).
    pub const SCANNED_WAY_BLOCKS: Self = Self::new("scanned_way_blocks", "blocks");
    /// Decoded PBF data blocks handed to feature extraction.
    pub const PROCESSED_BLOCKS: Self = Self::new("processed_blocks", "blocks");

    const fn new(id: &'static str, unit: &'static str) -> Self {
        Self { id, unit }
    }
}

pub struct ProgressCounter {
    label: &'static str,
    kind: CounterKind,
    /// Final count when an earlier pass already established it; never estimated.
    total: Option<u64>,
    interval: u64,
    count: AtomicU64,
}

impl ProgressCounter {
    pub fn new(label: &'static str, kind: CounterKind, total: Option<u64>, interval: u64) -> Self {
        let counter = Self {
            label,
            kind,
            total,
            interval: interval.max(1),
            count: AtomicU64::new(0),
        };
        counter.print(0);
        counter
    }

    pub fn inc(&self, delta: u64) {
        let prev = self.count.fetch_add(delta, Ordering::SeqCst);
        let current = prev + delta;
        // Print if we crossed an interval boundary
        if prev / self.interval < current / self.interval {
            self.print(current);
        }
    }

    /// Report the current count again: a sign of life from work that is
    /// advancing without the count changing.
    pub fn heartbeat(&self) {
        self.print(self.count.load(Ordering::SeqCst));
    }

    pub fn finish(&self) {
        self.print(self.count.load(Ordering::SeqCst));
        if !crate::events::enabled() {
            eprintln!();
        }
    }

    fn print(&self, current: u64) {
        if crate::events::enabled() {
            crate::events::emit(serde_json::json!({
                "event": "progress", "counter_id": self.kind.id, "counter": self.label,
                "unit": self.kind.unit, "count": current, "total": self.total
            }));
            return;
        }
        use std::io::Write;
        eprint!("\r{}: {}", self.label, current);
        let _ = std::io::stderr().flush();
    }
}

pub fn build_tag_map<'a, I>(tags: I) -> HashMap<String, String>
where
    I: Iterator<Item = (&'a str, &'a str)>,
{
    tags.map(|(k, v)| (k.to_string(), v.to_string())).collect()
}
