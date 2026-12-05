//! Versioned subprocess contract; no scheduling or service concerns live here.
use crate::failure;
use anyhow::{anyhow, Context, Result};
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
    // One record is one write: build the whole line first, then hold the lock so
    // parallel progress and logs cannot interleave.
    let Ok(mut line) = serde_json::to_vec(&value) else {
        return;
    };
    line.push(b'\n');
    let mut stderr = std::io::stderr().lock();
    // Checked under the lock: once a panic has written the terminal record,
    // nothing may follow it, even from a thread that was already in here.
    if !TERMINATED.load(Ordering::SeqCst) {
        let _ = stderr.write_all(&line);
    }
}
/// Terminal failure record. `class` and `retryable` come from typed markers in
/// the error chain (see `failure`), never from message text.
pub fn failed(code: &str, error: &anyhow::Error) -> Value {
    let class = failure::classify(error);
    let mut event = json!({
        "event": "failed", "code": code, "class": class.as_str(),
        "retryable": class.retryable(), "message": format!("{error:#}")
    });
    let diagnostics = failure::diagnostics(error);
    if !diagnostics.is_empty() {
        event["diagnostics"] = json!(diagnostics);
    }
    event
}
/// Clap rejected the command line: always a deterministic input error.
pub fn invalid_arguments(message: String) -> Value {
    let class = failure::FailureClass::Input;
    json!({
        "event": "failed", "code": "invalid_arguments", "class": class.as_str(),
        "retryable": class.retryable(), "message": message
    })
}
pub fn phase(name: &str) {
    emit(json!({"event": "phase", "phase": name}));
}

/// Set, under the stderr lock, when a panic has written the terminal record.
static TERMINATED: AtomicBool = AtomicBool::new(false);
/// Claim the right to write the terminal record from a signal handler, which
/// cannot take the stderr lock: `true` when no terminal record was written
/// yet. A record another thread is writing at that instant may still follow.
pub fn claim_terminal_record() -> bool {
    !TERMINATED.swap(true, Ordering::SeqCst)
}
fn panic_event(message: String) -> Value {
    let class = failure::FailureClass::Internal;
    json!({
        "event": "failed", "code": "internal_error", "class": class.as_str(),
        "retryable": class.retryable(), "message": message
    })
}
/// Replace Rust's plain-text panic report with one terminal `failed` record and
/// stop the process at once with status 101.
///
/// Unwinding is not enough: a panic on a worker thread is only re-raised after
/// the parallel iterator has drained the rest of the input, so the run would keep
/// converting (and reporting progress) after its terminal record. Exiting skips
/// destructors, so temporary files may be left behind; that is documented.
/// Only installed with `--json-events`; human mode keeps the default hook.
pub fn install_panic_hook() {
    std::panic::set_hook(Box::new(|info| {
        let mut event = panic_event(info.to_string());
        event["schema_version"] = json!(1);
        event["cosmo_version"] = json!(env!("CARGO_PKG_VERSION"));
        let mut line = serde_json::to_vec(&event).unwrap_or_default();
        line.push(b'\n');
        {
            let mut stderr = std::io::stderr().lock();
            // A second, concurrent panic finds the stream already terminated and
            // writes nothing; the first panicking thread is about to exit.
            if TERMINATED.swap(true, Ordering::SeqCst) {
                return;
            }
            if enabled() {
                // Stderr is unbuffered: after write_all the whole line is in the pipe.
                let _ = stderr.write_all(&line);
                let _ = stderr.flush();
            }
        }
        std::process::exit(101);
    }));
}

/// Debug builds only: panic when the Nth data block (1-based) reaches feature
/// extraction, if `COSMO_DEBUG_PANIC_AT_BLOCK=N` is set. Exists so the panic
/// path of the subprocess contract can be tested end to end.
#[cfg(debug_assertions)]
pub fn debug_panic_trigger() {
    use std::sync::atomic::AtomicU64;
    static TARGET: std::sync::OnceLock<Option<u64>> = std::sync::OnceLock::new();
    static SEEN: AtomicU64 = AtomicU64::new(0);
    let target = TARGET.get_or_init(|| {
        std::env::var("COSMO_DEBUG_PANIC_AT_BLOCK")
            .ok()
            .and_then(|value| value.parse().ok())
    });
    if let Some(target) = target {
        if SEEN.fetch_add(1, Ordering::SeqCst) + 1 == *target {
            panic!("COSMO_DEBUG_PANIC_AT_BLOCK: deliberate test panic at block {target}");
        }
    }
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
    fn record_i64(&mut self, field: &Field, value: i64) {
        self.0.insert(field.name().into(), json!(value));
    }
    fn record_u64(&mut self, field: &Field, value: u64) {
        self.0.insert(field.name().into(), json!(value));
    }
    fn record_f64(&mut self, field: &Field, value: f64) {
        // Non-finite floats have no JSON number form and become null.
        self.0.insert(field.name().into(), json!(value));
    }
    fn record_bool(&mut self, field: &Field, value: bool) {
        self.0.insert(field.name().into(), json!(value));
    }
}
impl<S: tracing::Subscriber> Layer<S> for JsonLayer {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        let mut fields = Fields(serde_json::Map::new());
        event.record(&mut fields);
        emit(json!({
            "event": "diagnostic",
            "level": event.metadata().level().as_str(),
            "fields": fields.0
        }));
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

fn reportable(path: &Path) -> Result<&str> {
    path.to_str()
        .with_context(|| {
            format!(
                "Output path is not valid UTF-8 and cannot be reported as JSON: {}",
                path.display()
            )
        })
        .map_err(failure::input)
}

/// Reject, before any work, output paths that `completed` could not represent.
pub fn check_reportable(outputs: &BTreeMap<String, PathBuf>) -> Result<()> {
    outputs
        .values()
        .try_for_each(|path| reportable(path).map(drop))
}

pub fn artifacts(
    outputs: &BTreeMap<String, PathBuf>,
    counts: &HashMap<String, u64>,
) -> Result<Vec<Value>> {
    outputs
        .iter()
        .map(|(table, path)| {
            let features = counts.get(table).copied().unwrap_or(0);
            if path == Path::new("-") {
                return Ok(json!({
                    "table": table, "path": null, "features": features, "bytes": null
                }));
            }
            let bytes = std::fs::metadata(path)
                .with_context(|| format!("Cannot inspect output {}", path.display()))?
                .len();
            Ok(json!({
                "table": table, "path": reportable(path)?, "features": features, "bytes": bytes
            }))
        })
        .collect()
}

// Resolve symlinks in existing ancestors, including for not-yet-created output directories.
fn absolute(path: &Path) -> Result<PathBuf> {
    if path.exists() {
        return path
            .canonicalize()
            .with_context(|| format!("Cannot resolve path {}", path.display()));
    }
    let name = path
        .file_name()
        .with_context(|| format!("Expected a file path: {}", path.display()))
        .map_err(failure::input)?;
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    Ok(absolute(parent)?.join(name))
}

/// Validates the manifest destination up front; the file itself (and its
/// temporary sibling) only exists once `finish` runs after a successful conversion.
#[derive(Debug)]
pub struct ManifestWriter {
    destination: PathBuf,
}
impl ManifestWriter {
    /// `reserved` lists paths this run writes (outputs, the multi-table output
    /// directory, the node cache); the manifest must not resolve to any of them.
    pub fn new(path: &Path, reserved: &[&Path]) -> Result<Self> {
        if path == Path::new("-") {
            return Err(failure::input(anyhow!(
                "Manifest must be a file, not stdout"
            )));
        }
        // The caller chose a path that violates the contract; repeating the same
        // command cannot succeed. `symlink_metadata` so that a dangling symlink,
        // which publication would refuse to replace, also counts as existing.
        if path.symlink_metadata().is_ok() {
            return Err(failure::input(anyhow!(
                "Manifest already exists: {}",
                path.display()
            )));
        }
        let destination = absolute(path)?;
        for other in reserved.iter().filter(|p| **p != Path::new("-")) {
            if absolute(other)? == destination {
                return Err(failure::input(anyhow!(
                    "Manifest must not overwrite an output or the node cache: {}",
                    other.display()
                )));
            }
        }
        // Prove the parent is writable now rather than after the whole conversion.
        // The probe is anonymous, so nothing is left behind if the process is killed.
        let parent = destination
            .parent()
            .context("Manifest needs a parent directory")?;
        tempfile::tempfile_in(parent).with_context(|| {
            format!(
                "Cannot write to manifest directory {} (it must exist and be writable)",
                parent.display()
            )
        })?;
        Ok(Self { destination })
    }

    pub fn finish(self, value: &Value) -> Result<()> {
        let parent = self
            .destination
            .parent()
            .context("Manifest needs a parent directory")?;
        let mut builder = tempfile::Builder::new();
        builder.prefix(".cosmo-manifest-");
        // NamedTempFile defaults to 0600; request what an ordinary created file
        // gets so the manifest ends up with the same umask-filtered mode as outputs.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            builder.permissions(std::fs::Permissions::from_mode(0o666));
        }
        let mut temp = builder
            .tempfile_in(parent)
            .context("Cannot create manifest temporary file")?;
        serde_json::to_writer_pretty(&mut temp, value)
            .context("Cannot write completion manifest")?;
        temp.write_all(b"\n")
            .context("Cannot write completion manifest")?;
        temp.as_file()
            .sync_all()
            .context("Cannot sync completion manifest")?;
        temp.persist_noclobber(&self.destination).map_err(|error| {
            // The destination did not exist when the run started, so something this
            // run (or an alias of one of its paths that validation could not see,
            // e.g. a case-insensitive name) created it: the same command fails again.
            let collided = error.error.kind() == std::io::ErrorKind::AlreadyExists;
            let error = anyhow::Error::new(error).context("Cannot publish completion manifest");
            if collided {
                failure::input(error)
            } else {
                error
            }
        })?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::failure::{classify, FailureClass};

    fn class<T: std::fmt::Debug>(result: Result<T>) -> FailureClass {
        classify(&result.unwrap_err())
    }

    #[test]
    fn failed_events_carry_class_retryable_and_optional_diagnostics() {
        let plain = failed("conversion_failed", &anyhow!("boom").context("outer"));
        assert_eq!(
            plain,
            json!({"event": "failed", "code": "conversion_failed", "class": "internal",
                   "retryable": false, "message": "outer: boom"})
        );
        let io = anyhow::Error::new(std::io::Error::from(std::io::ErrorKind::StorageFull));
        let event = failed("conversion_failed", &io);
        assert_eq!(event["class"], "environment");
        assert_eq!(event["retryable"], true);
        let config = failure::config(failure::Diagnostic::new("bad").table("t"), anyhow!("bad"));
        let event = failed("validation_failed", &config);
        assert_eq!(event["class"], "input");
        assert_eq!(
            event["diagnostics"],
            json!([{"message": "bad", "table": "t"}])
        );
        let usage = invalid_arguments("usage".into());
        assert_eq!(
            (&usage["class"], &usage["retryable"]),
            (&json!("input"), &json!(false))
        );
        let panic = panic_event("oops".into());
        assert_eq!(panic["code"], "internal_error");
        assert_eq!(
            (&panic["class"], &panic["retryable"]),
            (&json!("internal"), &json!(false))
        );
    }

    #[test]
    fn absolute_resolves_symlinked_ancestors_of_missing_paths() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        assert_eq!(absolute(dir.path()).unwrap(), root);
        assert_eq!(
            absolute(&dir.path().join("missing/deeper.json")).unwrap(),
            root.join("missing/deeper.json")
        );
        #[cfg(unix)]
        {
            std::fs::create_dir(root.join("real")).unwrap();
            std::os::unix::fs::symlink(root.join("real"), root.join("link")).unwrap();
            assert_eq!(
                absolute(&root.join("link/new.json")).unwrap(),
                root.join("real/new.json")
            );
        }
    }

    #[test]
    fn output_paths_use_the_file_for_one_table_and_a_directory_for_many() {
        let compile = |yaml: &str| {
            serde_yaml::from_str::<crate::config::FiltersConfig>(yaml)
                .unwrap()
                .compile()
                .unwrap()
        };
        let table = "{filter: 'natural=tree', geometry: {node: true}, columns: []}";
        let format = crate::sinks::OutputFormat::GeoParquet;
        let one = compile(&format!("tables: {{a: {table}}}"));
        assert_eq!(
            output_paths(&one, Path::new("out.parquet"), format),
            BTreeMap::from([("a".to_owned(), PathBuf::from("out.parquet"))])
        );
        let two = compile(&format!("tables: {{b: {table}, a: {table}}}"));
        assert_eq!(
            output_paths(&two, Path::new("out"), format),
            BTreeMap::from([
                ("a".to_owned(), PathBuf::from("out/a.parquet")),
                ("b".to_owned(), PathBuf::from("out/b.parquet")),
            ])
        );
    }

    #[test]
    fn artifacts_report_sizes_and_null_for_streams() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("a.geojsonl");
        std::fs::write(&file, b"12345").unwrap();
        let outputs = BTreeMap::from([
            ("a".to_owned(), file.clone()),
            ("s".to_owned(), PathBuf::from("-")),
        ]);
        let counts = HashMap::from([("a".to_owned(), 3u64)]);
        assert_eq!(
            artifacts(&outputs, &counts).unwrap(),
            vec![
                json!({"table": "a", "path": file.to_str().unwrap(), "features": 3, "bytes": 5}),
                json!({"table": "s", "path": null, "features": 0, "bytes": null}),
            ]
        );
    }

    #[cfg(unix)]
    #[test]
    fn non_utf8_output_paths_are_input_errors_not_panics() {
        use std::os::unix::ffi::OsStrExt;
        let path = PathBuf::from(std::ffi::OsStr::from_bytes(b"out-\xff.geojsonl"));
        let outputs = BTreeMap::from([("a".to_owned(), path)]);
        assert_eq!(class(check_reportable(&outputs)), FailureClass::Input);
    }

    #[test]
    fn manifest_writer_validates_early_and_creates_nothing_until_finish() {
        let dir = tempfile::tempdir().unwrap();
        let manifest = dir.path().join("manifest.json");
        let entries = || std::fs::read_dir(dir.path()).unwrap().count();

        assert_eq!(
            class(ManifestWriter::new(Path::new("-"), &[])),
            FailureClass::Input
        );
        assert_eq!(
            class(ManifestWriter::new(&manifest, &[Path::new("-"), &manifest])),
            FailureClass::Input
        );
        // A not-yet-created multi-table output directory is still an alias.
        let outputs = dir.path().join("outputs");
        assert_eq!(
            class(ManifestWriter::new(&outputs, &[&outputs])),
            FailureClass::Input
        );
        assert_eq!(
            class(ManifestWriter::new(&dir.path().join("missing/m.json"), &[])),
            FailureClass::Environment
        );

        let writer = ManifestWriter::new(&manifest, &[Path::new("-")]).unwrap();
        assert_eq!(entries(), 0, "validation must not leave files behind");
        writer.finish(&json!({"event": "completed"})).unwrap();
        assert_eq!(entries(), 1, "only the published manifest remains");
        assert_eq!(std::fs::read(&manifest).unwrap().last(), Some(&b'\n'));
        #[cfg(unix)]
        {
            let dangling = dir.path().join("dangling.json");
            std::os::unix::fs::symlink(dir.path().join("nowhere"), &dangling).unwrap();
            assert_eq!(
                class(ManifestWriter::new(&dangling, &[])),
                FailureClass::Input
            );
            std::fs::remove_file(&dangling).unwrap();
        }
        assert_eq!(
            class(ManifestWriter::new(&manifest, &[])),
            FailureClass::Input
        );
    }

    #[cfg(unix)]
    #[test]
    fn manifest_has_the_same_mode_as_an_ordinary_new_file() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let manifest = dir.path().join("manifest.json");
        let ordinary = dir.path().join("ordinary");
        std::fs::File::create(&ordinary).unwrap();
        ManifestWriter::new(&manifest, &[])
            .unwrap()
            .finish(&json!({}))
            .unwrap();
        let mode = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&manifest), mode(&ordinary));
    }

    #[test]
    fn manifest_publication_never_clobbers() {
        let dir = tempfile::tempdir().unwrap();
        let manifest = dir.path().join("manifest.json");
        let writer = ManifestWriter::new(&manifest, &[]).unwrap();
        std::fs::write(&manifest, b"other").unwrap();
        // Appeared during the run: an alias of something this run writes.
        assert_eq!(class(writer.finish(&json!({}))), FailureClass::Input);
        assert_eq!(std::fs::read(&manifest).unwrap(), b"other");
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[test]
    fn tracing_fields_keep_their_json_types() {
        use tracing_subscriber::prelude::*;
        struct Capture(std::sync::Arc<std::sync::Mutex<Vec<Value>>>);
        impl<S: tracing::Subscriber> Layer<S> for Capture {
            fn on_event(
                &self,
                event: &tracing::Event<'_>,
                _: tracing_subscriber::layer::Context<'_, S>,
            ) {
                let mut fields = Fields(serde_json::Map::new());
                event.record(&mut fields);
                self.0.lock().unwrap().push(Value::Object(fields.0));
            }
        }
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let subscriber = tracing_subscriber::registry().with(Capture(seen.clone()));
        tracing::subscriber::with_default(subscriber, || {
            tracing::warn!(n = 3u64, i = -2i64, f = 1.5f64, ok = true, s = "x", "hello");
        });
        assert_eq!(
            seen.lock().unwrap()[0],
            json!({"n": 3, "i": -2, "f": 1.5, "ok": true, "s": "x", "message": "hello"})
        );
    }
}
