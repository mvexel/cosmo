//! Versioned subprocess contract; no scheduling or service concerns live here.
use anyhow::{Context, Result};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use tracing::field::{Field, Visit};
use tracing_subscriber::Layer;

static ENABLED: AtomicBool = AtomicBool::new(false);

pub fn enable(value: bool) {
    ENABLED.store(value, Ordering::Relaxed);
}
pub fn enabled() -> bool {
    ENABLED.load(Ordering::Relaxed)
}
pub fn emit(mut value: Value) {
    if !enabled() {
        return;
    }
    value["schema_version"] = json!(1);
    value["cosmo_version"] = json!(env!("CARGO_PKG_VERSION"));
    // Hold the lock for the entire record: parallel progress and logs must not interleave.
    let mut stderr = std::io::stderr().lock();
    let _ = serde_json::to_writer(&mut stderr, &value);
    let _ = writeln!(stderr);
}
pub fn phase(name: &str) {
    emit(json!({"event": "phase", "phase": name}));
}

pub struct JsonLayer;
struct Fields(serde_json::Map<String, Value>);
impl Visit for Fields {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0
            .insert(field.name().into(), json!(format!("{value:?}")));
    }
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().into(), json!(value));
    }
}
impl<S: tracing::Subscriber> Layer<S> for JsonLayer {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        let mut fields = Fields(serde_json::Map::new());
        event.record(&mut fields);
        emit(
            json!({"event": "diagnostic", "level": event.metadata().level().as_str(), "fields": fields.0}),
        );
    }
}

pub fn output_paths(
    config: &crate::config::CompiledConfig,
    output: &Path,
    format: crate::sinks::OutputFormat,
) -> BTreeMap<String, PathBuf> {
    config
        .tables
        .keys()
        .map(|table| {
            let path = if config.tables.len() == 1 {
                output.to_owned()
            } else {
                output.join(format!("{table}.{}", format.metadata().default_extension))
            };
            (table.clone(), path)
        })
        .collect()
}

pub fn artifacts(
    outputs: &BTreeMap<String, PathBuf>,
    counts: &HashMap<String, u64>,
) -> Result<Vec<Value>> {
    outputs.iter().map(|(table, path)| {
        let streamed = path == Path::new("-");
        let bytes = if streamed { None } else { Some(std::fs::metadata(path).with_context(|| format!("Cannot inspect output {}", path.display()))?.len()) };
        Ok(json!({"table": table, "path": if streamed {None} else {Some(path)}, "features": counts.get(table).copied().unwrap_or(0), "bytes": bytes}))
    }).collect()
}

// Resolve symlinks in existing ancestors, including for not-yet-created output directories.
fn absolute(path: &Path) -> Result<PathBuf> {
    if path.exists() {
        return Ok(path.canonicalize()?);
    }
    let name = path.file_name().context("Expected a file path")?;
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    Ok(absolute(parent)?.join(name))
}

pub struct ManifestWriter {
    temp: tempfile::NamedTempFile,
    destination: PathBuf,
}
impl ManifestWriter {
    pub fn new(path: &Path, outputs: &BTreeMap<String, PathBuf>) -> Result<Self> {
        anyhow::ensure!(
            path != Path::new("-"),
            "Manifest must be a file, not stdout"
        );
        anyhow::ensure!(
            !path.exists(),
            "Manifest already exists: {}",
            path.display()
        );
        let destination = absolute(path)?;
        for output in outputs.values().filter(|p| p.as_path() != Path::new("-")) {
            anyhow::ensure!(
                absolute(output)? != destination,
                "Manifest must not overwrite an output"
            );
        }
        let parent = destination
            .parent()
            .context("Manifest needs a parent directory")?;
        let temp = tempfile::NamedTempFile::new_in(parent)
            .context("Cannot create manifest temporary file")?;
        Ok(Self { temp, destination })
    }
    pub fn finish(mut self, value: &Value) -> Result<()> {
        serde_json::to_writer_pretty(&mut self.temp, value)?;
        self.temp.write_all(b"\n")?;
        self.temp.as_file().sync_all()?;
        self.temp
            .persist_noclobber(&self.destination)
            .context("Cannot publish completion manifest")?;
        Ok(())
    }
}
