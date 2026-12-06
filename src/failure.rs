//! Failure classification for the subprocess contract.
//!
//! Errors stay ordinary `anyhow` chains. A [`Failure`] is a transparent typed
//! marker placed at the few boundaries that know why something failed; it
//! renders exactly like the error it wraps, so human output is unaffected.
//! Classification never inspects message text.
use serde::Serialize;
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureClass {
    /// Deterministic for the same arguments, configuration, and input file.
    Input,
    /// I/O or resource condition of the machine the process ran on.
    Environment,
    /// Unclassified; treat as a bug.
    Internal,
}

impl FailureClass {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Input => "input",
            Self::Environment => "environment",
            Self::Internal => "internal",
        }
    }

    pub fn retryable(self) -> bool {
        self == Self::Environment
    }
}

/// A structured configuration problem. `message` never contains filesystem
/// paths: it is built only from parser/compiler output and configuration content.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Diagnostic {
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub table: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub column: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mapping: Option<String>,
    /// 1-based line in the configuration file.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub line: Option<usize>,
    /// 1-based character column in the configuration file.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub column_number: Option<usize>,
}

impl Diagnostic {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            ..Self::default()
        }
    }
    pub fn table(mut self, table: &str) -> Self {
        self.table = Some(table.to_owned());
        self
    }
    pub fn column(mut self, column: &str) -> Self {
        self.column = Some(column.to_owned());
        self
    }
    pub fn mapping(mut self, mapping: &str) -> Self {
        self.mapping = Some(mapping.to_owned());
        self
    }
    pub fn location(mut self, line: usize, column_number: usize) -> Self {
        self.line = Some(line);
        self.column_number = Some(column_number);
        self
    }
}

/// Typed marker carrying a class (and optionally configuration diagnostics).
#[derive(Debug)]
pub struct Failure {
    class: FailureClass,
    diagnostics: Vec<Diagnostic>,
    /// Replaces the per-command `failed.code` when the cause, not the stage,
    /// is what a caller has to act on.
    code: Option<&'static str>,
    inner: anyhow::Error,
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Always render the whole wrapped chain: this marker reports no `source`,
        // so `{:#}` on an outer error prints the same bytes as without the marker.
        write!(f, "{:#}", self.inner)
    }
}

impl std::error::Error for Failure {}

fn find(error: &anyhow::Error) -> Option<&Failure> {
    error
        .chain()
        .find_map(|cause| cause.downcast_ref::<Failure>())
}

fn mark(class: FailureClass, error: anyhow::Error) -> anyhow::Error {
    // Already classified: the existing marker was attached earlier, nearer the
    // cause, and knows more than this outer boundary does. Do not re-wrap.
    if find(&error).is_some() {
        return error;
    }
    anyhow::Error::new(Failure {
        class,
        diagnostics: Vec::new(),
        code: None,
        inner: error,
    })
}

pub fn input(error: impl Into<anyhow::Error>) -> anyhow::Error {
    mark(FailureClass::Input, error.into())
}

pub fn environment(error: impl Into<anyhow::Error>) -> anyhow::Error {
    mark(FailureClass::Environment, error.into())
}

/// An invalid filter configuration: class `input` plus a path-free diagnostic.
pub fn config(diagnostic: Diagnostic, error: impl Into<anyhow::Error>) -> anyhow::Error {
    anyhow::Error::new(Failure {
        class: FailureClass::Input,
        diagnostics: vec![diagnostic],
        code: None,
        inner: error.into(),
    })
}

/// `failed.code` for a persisted node cache file that cannot be used.
pub const NODE_CACHE_UNUSABLE: &str = "node_cache_unusable";

/// A persisted node cache file that is missing, unreadable, damaged, of an
/// unsupported version, or built from another input: class `environment`
/// (the operator provisions it) with its own `failed.code`, because retrying
/// cannot help until the file is rebuilt.
pub fn node_cache_unusable(error: impl Into<anyhow::Error>) -> anyhow::Error {
    anyhow::Error::new(Failure {
        class: FailureClass::Environment,
        diagnostics: Vec::new(),
        code: Some(NODE_CACHE_UNUSABLE),
        inner: error.into(),
    })
}

/// The `failed.code` this error asks for, if any.
pub fn code(error: &anyhow::Error) -> Option<&'static str> {
    find(error).and_then(|failure| failure.code)
}

/// Name the table for a configuration failure raised where the table is not
/// known (a sink checking its columns). Other errors pass through unchanged.
pub fn in_table(error: anyhow::Error, table: &str) -> anyhow::Error {
    match error.downcast::<Failure>() {
        Ok(mut failure) => {
            for diagnostic in &mut failure.diagnostics {
                diagnostic.table.get_or_insert_with(|| table.to_owned());
            }
            anyhow::Error::new(failure)
        }
        Err(error) => error,
    }
}

pub fn classify(error: &anyhow::Error) -> FailureClass {
    if let Some(failure) = find(error) {
        return failure.class;
    }
    for cause in error.chain() {
        if let Some(pbf) = cause.downcast_ref::<osmpbf::Error>() {
            return classify_pbf(pbf);
        }
        if cause.downcast_ref::<std::io::Error>().is_some() || is_wrapped_io(cause) {
            return FailureClass::Environment;
        }
    }
    FailureClass::Internal
}

pub fn diagnostics(error: &anyhow::Error) -> &[Diagnostic] {
    find(error).map_or(&[], |failure| failure.diagnostics.as_slice())
}

/// Writer errors that hold an I/O error without exposing it through `source()`.
fn is_wrapped_io(cause: &(dyn std::error::Error + 'static)) -> bool {
    cause
        .downcast_ref::<serde_json::Error>()
        .is_some_and(serde_json::Error::is_io)
        || cause
            .downcast_ref::<csv::Error>()
            .is_some_and(csv::Error::is_io_error)
        || matches!(
            cause.downcast_ref::<arrow_schema::ArrowError>(),
            Some(arrow_schema::ArrowError::IoError(..))
        )
}

fn classify_pbf(error: &osmpbf::Error) -> FailureClass {
    use std::io::ErrorKind as Io;
    match error.kind() {
        // Truncated or corrupt (e.g. bad zlib stream) content is a property of the file.
        osmpbf::ErrorKind::Io(io) => match io.kind() {
            Io::UnexpectedEof | Io::InvalidData | Io::InvalidInput => FailureClass::Input,
            _ => FailureClass::Environment,
        },
        osmpbf::ErrorKind::Protobuf { .. }
        | osmpbf::ErrorKind::StringtableUtf8 { .. }
        | osmpbf::ErrorKind::StringtableIndexOutOfBounds { .. }
        | osmpbf::ErrorKind::Blob(_) => FailureClass::Input,
        // `ErrorKind` is non-exhaustive: unknown future kinds stay unclassified.
        _ => FailureClass::Internal,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::{anyhow, Context};
    use std::io;

    #[test]
    fn markers_do_not_change_rendered_messages() {
        let plain = anyhow!("leaf").context("middle").context("outer");
        let marked = input(anyhow!("leaf").context("middle")).context("outer");
        assert_eq!(format!("{plain:#}"), format!("{marked:#}"));
        assert_eq!(format!("{marked:#}"), "outer: middle: leaf");
    }

    #[test]
    fn unmarked_errors_are_internal_and_only_environment_is_retryable() {
        assert_eq!(classify(&anyhow!("mystery")), FailureClass::Internal);
        assert!(!FailureClass::Internal.retryable());
        assert!(!FailureClass::Input.retryable());
        assert!(FailureClass::Environment.retryable());
    }

    #[test]
    fn io_errors_in_the_chain_are_environment() {
        let error = anyhow::Error::new(io::Error::from(io::ErrorKind::StorageFull))
            .context("writing output");
        assert_eq!(classify(&error), FailureClass::Environment);
        // Writer errors that hold an I/O error but do not expose it via `source()`
        // (serde_json, csv), and one that does (parquet).
        let json = serde_json::to_writer(FullDisk, &1).unwrap_err();
        assert_eq!(
            classify(&anyhow::Error::new(json)),
            FailureClass::Environment
        );
        let mut writer = csv::Writer::from_writer(FullDisk);
        let csv = writer
            .write_record(["a"])
            .and_then(|()| writer.flush().map_err(Into::into))
            .unwrap_err();
        assert_eq!(
            classify(&anyhow::Error::new(csv)),
            FailureClass::Environment
        );
        let parquet =
            parquet::errors::ParquetError::from(io::Error::from(io::ErrorKind::StorageFull));
        assert_eq!(
            classify(&anyhow::Error::new(parquet)),
            FailureClass::Environment
        );
        let arrow = arrow_schema::ArrowError::IoError(
            "write".into(),
            io::Error::from(io::ErrorKind::StorageFull),
        );
        assert_eq!(
            classify(&anyhow::Error::new(arrow)),
            FailureClass::Environment
        );
        let arrow = arrow_schema::ArrowError::SchemaError("bad".into());
        assert_eq!(classify(&anyhow::Error::new(arrow)), FailureClass::Internal);
        // The same error types without an I/O cause stay unclassified.
        let syntax = serde_json::from_str::<u8>("x").unwrap_err();
        assert_eq!(
            classify(&anyhow::Error::new(syntax)),
            FailureClass::Internal
        );
    }

    struct FullDisk;
    impl io::Write for FullDisk {
        fn write(&mut self, _: &[u8]) -> io::Result<usize> {
            Err(io::ErrorKind::StorageFull.into())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn explicit_markers_win_and_an_existing_marker_is_not_overridden() {
        let io = io::Error::from(io::ErrorKind::NotFound);
        let error = input(anyhow::Error::new(io).context("bad argument"));
        assert_eq!(classify(&error), FailureClass::Input);
        let error = environment(error.context("outer"));
        assert_eq!(classify(&error), FailureClass::Input);
    }

    #[test]
    fn pbf_errors_split_into_content_and_io() {
        let missing: osmpbf::Error = io::Error::from(io::ErrorKind::PermissionDenied).into();
        assert_eq!(
            classify(&anyhow::Error::new(missing)),
            FailureClass::Environment
        );
        let truncated: osmpbf::Error = io::Error::from(io::ErrorKind::UnexpectedEof).into();
        assert_eq!(
            classify(&anyhow::Error::new(truncated)),
            FailureClass::Input
        );
    }

    #[test]
    fn config_failures_carry_diagnostics_through_context() {
        let diagnostic = Diagnostic::new("bad filter").table("trees").location(3, 7);
        let error = config(diagnostic.clone(), anyhow!("bad filter in /tmp/x.yaml"))
            .context("loading /tmp/x.yaml");
        assert_eq!(classify(&error), FailureClass::Input);
        assert_eq!(diagnostics(&error), &[diagnostic]);
        assert_eq!(
            serde_json::to_value(diagnostics(&error)).unwrap(),
            serde_json::json!([{"message": "bad filter", "table": "trees", "line": 3, "column_number": 7}])
        );
        let located = in_table(
            config(Diagnostic::new("reserved").column("geometry"), anyhow!("r")),
            "trees",
        );
        assert_eq!(diagnostics(&located)[0].table.as_deref(), Some("trees"));
        assert_eq!(format!("{located:#}"), "r");
        assert_eq!(
            classify(&in_table(anyhow!("x"), "t")),
            FailureClass::Internal
        );
        let result: anyhow::Result<()> = Err(anyhow!("x")).context("y");
        assert!(diagnostics(&result.unwrap_err()).is_empty());
    }
}
