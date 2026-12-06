use crate::dsl::{parse_filter, FilterAst};
use crate::expr::{compile_cel, CelProgram};
use crate::failure::{self, Diagnostic};
use crate::mapping::{Mapping, MappingConfig};
use crate::metadata::MetadataField;
use crate::pipeline::BlockPrefilter;
use anyhow::Context;
use serde::{de, Deserialize, Deserializer, Serialize, Serializer};
use std::collections::HashMap;
use std::fs::File;
use std::io::Read;
use std::path::Path;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

#[cfg(test)]
use tempfile::NamedTempFile;

#[derive(Debug, Deserialize, Serialize)]
pub struct FiltersConfig {
    /// Single table configuration (backwards compatible)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub table: Option<TableConfig>,
    /// Multiple table configurations
    #[serde(default)]
    pub tables: HashMap<String, TableConfig>,
    /// Named mappings for derived columns
    #[serde(default)]
    pub mappings: HashMap<String, MappingConfig>,
}

impl FiltersConfig {
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        // Read fully first so an unreadable file (environment) is never confused
        // with unparsable content (input).
        let mut bytes = Vec::new();
        File::open(path)
            .with_context(|| format!("failed to open filter configuration {}", path.display()))
            .map_err(failure::environment)?
            .read_to_end(&mut bytes)
            .with_context(|| format!("failed to read filter configuration {}", path.display()))
            .map_err(failure::environment)?;
        serde_yaml::from_slice(&bytes).map_err(|error| {
            // serde_yaml messages describe content and position only, never the file path.
            let mut diagnostic = Diagnostic::new(error.to_string());
            if let Some(location) = error.location() {
                diagnostic = diagnostic.location(location.line(), location.column());
            }
            failure::config(
                diagnostic,
                anyhow::Error::new(error).context(format!(
                    "failed to parse filter configuration {} as YAML",
                    path.display()
                )),
            )
        })
    }

    /// Normalize config to always use multi-table structure
    fn normalize_tables(&self) -> anyhow::Result<HashMap<String, TableConfig>> {
        let mut tables = HashMap::new();

        // Add tables from tables: syntax (table name is the key)
        for (table_name, mut table_config) in self.tables.clone() {
            // Set the name field if not already set
            if table_config.name.is_none() {
                table_config.name = Some(table_name.clone());
            }
            tables.insert(table_name, table_config);
        }

        // If single table: syntax provided, add it
        if let Some(ref single_table) = self.table {
            let table_name = single_table.name.as_ref().ok_or_else(|| {
                config_error(Diagnostic::new("Single table must have a name field"))
            })?;

            if tables.contains_key(table_name) {
                return Err(config_error(
                    Diagnostic::new(format!(
                        "Duplicate table name '{table_name}' in both 'table:' and 'tables:' syntax"
                    ))
                    .table(table_name),
                ));
            }
            tables.insert(table_name.clone(), single_table.clone());
        }

        if tables.is_empty() {
            return Err(config_error(Diagnostic::new(
                "Config must define at least one table (use 'table:' or 'tables:')",
            )));
        }

        Ok(tables)
    }

    /// Compile the config, parsing all DSL strings and CEL expressions.
    pub fn compile(&self) -> anyhow::Result<CompiledConfig> {
        let mut mappings = HashMap::new();

        // Compile mappings first (they may be referenced by columns)
        for (name, config) in &self.mappings {
            let mapping = Mapping::compile(name.clone(), config).map_err(|error| {
                failure::config(Diagnostic::new(format!("{error:#}")).mapping(name), error)
            })?;
            mappings.insert(name.clone(), mapping);
        }

        // Normalize to multi-table structure. Sorted, so that when several tables
        // are invalid the one reported does not depend on hash order.
        let mut raw_tables: Vec<_> = self.normalize_tables()?.into_iter().collect();
        raw_tables.sort_by(|a, b| a.0.cmp(&b.0));
        validate_output_file_names(&raw_tables)?;

        // Compile all tables
        let mut compiled_tables = HashMap::new();
        for (table_name, table_config) in raw_tables {
            let filter = match &table_config.filter {
                FilterInput::Dsl(s) => parse_filter(s).map_err(|e| {
                    config_error(
                        Diagnostic::new(format!("Filter error in table '{table_name}': {e}"))
                            .table(&table_name),
                    )
                })?,
                FilterInput::EmptyMap(map) if map.is_empty() => FilterAst::True,
                FilterInput::EmptyMap(_) => {
                    return Err(config_error(
                        Diagnostic::new(format!(
                            "Filter error in table '{table_name}': filter must be a string DSL expression or an empty map"
                        ))
                        .table(&table_name),
                    ));
                }
            };

            let mut columns = Vec::new();
            let mut column_names = std::collections::HashSet::new();
            for col in &table_config.columns {
                if !column_names.insert(col.name.as_str()) {
                    return Err(config_error(
                        Diagnostic::new(format!(
                            "Duplicate column name '{}' in table '{table_name}'",
                            col.name
                        ))
                        .table(&table_name)
                        .column(&col.name),
                    ));
                }
                let source =
                    parse_column_source(&col.source, col.col_type, &mappings).map_err(|error| {
                        // The legacy message does not name the table/column; carry them structurally.
                        failure::config(
                            Diagnostic::new(format!("{error:#}"))
                                .table(&table_name)
                                .column(&col.name),
                            error,
                        )
                    })?;
                columns.push(CompiledColumn {
                    name: col.name.clone(),
                    source,
                    col_type: col.col_type,
                });
            }

            let compiled_table = CompiledTable::new(
                table_name.clone(),
                filter,
                columns,
                table_config.geometry.clone(),
            );

            compiled_tables.insert(table_name, compiled_table);
        }

        let block_prefilter = BlockPrefilter::new(compiled_tables.values());
        Ok(CompiledConfig {
            tables: compiled_tables,
            mappings,
            block_prefilter,
        })
    }
}

/// With more than one table, each is written to `<output dir>/<table>.<ext>`, so
/// names must be distinct files inside that directory on any filesystem. A single
/// table is written to the supplied output path and its name is never a file name.
fn validate_output_file_names(sorted_tables: &[(String, TableConfig)]) -> anyhow::Result<()> {
    if sorted_tables.len() < 2 {
        return Ok(());
    }
    let mut seen: HashMap<String, &str> = HashMap::new();
    for (name, _) in sorted_tables {
        validate_table_name(name)?;
        // Case-insensitive filesystems would silently merge these into one file.
        if let Some(other) = seen.insert(name.to_lowercase(), name) {
            return Err(config_error(
                Diagnostic::new(format!(
                    "Table names '{other}' and '{name}' differ only by case and would share an output file"
                ))
                .table(name),
            ));
        }
    }
    Ok(())
}

/// A table name used as a file name must be a single ordinary path component.
fn validate_table_name(name: &str) -> anyhow::Result<()> {
    let problem = if name.is_empty() {
        "must not be empty"
    } else if name == "." || name == ".." {
        "must not be '.' or '..'"
    } else if name.contains(['/', '\\', '\0']) {
        "must not contain path separators or NUL"
    } else {
        return Ok(());
    };
    Err(config_error(
        Diagnostic::new(format!("Invalid table name '{name}': {problem}")).table(name),
    ))
}

/// A configuration error whose human message is already path-free.
fn config_error(diagnostic: Diagnostic) -> anyhow::Error {
    let message = diagnostic.message.clone();
    failure::config(diagnostic, anyhow::anyhow!(message))
}

pub const LARGE_INPUT_WARNING_BYTES: u64 = 5 * 1024 * 1024 * 1024; // 5 GB
pub const DEFAULT_MAX_NODES: u64 = 16_000_000_000;

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct RuntimeConfig {
    pub node_cache_mode: NodeCacheMode,
    pub node_cache_max_nodes: u64,
    pub all_tags: bool,
    /// Optional bounding box filter: [min_lon, min_lat, max_lon, max_lat]
    pub bbox: Option<[f64; 4]>,
    /// What becomes of a way with node references the input does not hold.
    #[serde(default)]
    pub missing_node_policy: MissingNodePolicy,
    /// Run totals of way node references the node store could not resolve.
    /// Not configuration: it travels with the runtime because extraction
    /// already has it everywhere, and `completed` reports it.
    #[serde(skip)]
    pub missing_nodes: Arc<MissingNodeTotals>,
}

/// What `convert --missing-nodes` chooses for a way some of whose node
/// references are not in the input (typical of an extract cut without
/// complete ways).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, clap::ValueEnum)]
#[serde(rename_all = "kebab-case")]
pub enum MissingNodePolicy {
    /// Build the way from the nodes that were found, in order.
    Shorten,
    /// Write no feature for the way, in any table (the default).
    #[default]
    Drop,
    /// Write no feature for a closed way in a table that does not take
    /// closed ways as lines (`closed_way: linestring`); shorten every other
    /// way
    // The exact rule is on `pipeline::way_geometry`.
    DropAreas,
}

impl MissingNodePolicy {
    /// The spelling of the option value, as recorded in `completed`.
    pub fn as_str(self) -> &'static str {
        match self {
            MissingNodePolicy::Shorten => "shorten",
            MissingNodePolicy::Drop => "drop",
            MissingNodePolicy::DropAreas => "drop-areas",
        }
    }
}

/// Way node references that the node store could not resolve (the same in
/// every node cache mode), counted over the ways some table's filter selected. A way counts once however many
/// tables selected it; each unresolved reference of such a way counts, so a
/// node the way visits twice counts twice.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct MissingNodeCounts {
    pub missing_node_refs: u64,
    pub ways_with_missing_nodes: u64,
    /// Of `ways_with_missing_nodes`, the ways that [`MissingNodePolicy::Drop`]
    /// or [`MissingNodePolicy::DropAreas`] kept out of at least one table to
    /// which [`MissingNodePolicy::Shorten`] would have written them. A way
    /// counts once. Always 0 under `Shorten`.
    pub ways_dropped_missing_nodes: u64,
}

impl MissingNodeCounts {
    /// The one per-run diagnostic, or `None` for a clean run. No paths, no IDs.
    pub fn summary(self, policy: MissingNodePolicy) -> Option<String> {
        (self.ways_with_missing_nodes > 0).then(|| {
            let outcome = match policy {
                MissingNodePolicy::Shorten => "Those ways were written from the nodes that \
                     remain, or dropped when too few remained."
                    .to_string(),
                MissingNodePolicy::Drop => format!(
                    "None of those ways was written (--missing-nodes drop); {} of them \
                     would have been written from the nodes that remain.",
                    self.ways_dropped_missing_nodes
                ),
                MissingNodePolicy::DropAreas => format!(
                    "{} of those ways are closed ways that were not written as areas \
                     (--missing-nodes drop-areas); the others were written from the nodes \
                     that remain, or dropped when too few remained.",
                    self.ways_dropped_missing_nodes
                ),
            };
            format!(
                "{} way(s) reference {} node(s) that are not in the input (typical of an \
                 extract cut without complete ways). {outcome}",
                self.ways_with_missing_nodes, self.missing_node_refs
            )
        })
    }
}

/// [`MissingNodeCounts`] for a whole run. Workers count per block and add
/// once per block; nothing here is touched per element.
#[derive(Debug, Default)]
pub struct MissingNodeTotals {
    missing_node_refs: AtomicU64,
    ways_with_missing_nodes: AtomicU64,
    ways_dropped_missing_nodes: AtomicU64,
}

impl MissingNodeTotals {
    pub fn add(&self, block: MissingNodeCounts) {
        if block.ways_with_missing_nodes > 0 {
            self.missing_node_refs
                .fetch_add(block.missing_node_refs, Ordering::Relaxed);
            self.ways_with_missing_nodes
                .fetch_add(block.ways_with_missing_nodes, Ordering::Relaxed);
            self.ways_dropped_missing_nodes
                .fetch_add(block.ways_dropped_missing_nodes, Ordering::Relaxed);
        }
    }

    pub fn snapshot(&self) -> MissingNodeCounts {
        MissingNodeCounts {
            missing_node_refs: self.missing_node_refs.load(Ordering::Relaxed),
            ways_with_missing_nodes: self.ways_with_missing_nodes.load(Ordering::Relaxed),
            ways_dropped_missing_nodes: self.ways_dropped_missing_nodes.load(Ordering::Relaxed),
        }
    }
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            node_cache_mode: NodeCacheMode::Auto,
            // Upper bound for explicit dense mode; auto mode sizes dense caches from pre-scan stats.
            node_cache_max_nodes: DEFAULT_MAX_NODES,
            all_tags: false,
            bbox: None,
            missing_node_policy: MissingNodePolicy::default(),
            missing_nodes: Arc::default(),
        }
    }
}

#[derive(Debug, Deserialize, Serialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum NodeCacheMode {
    /// Automatically select from node pre-scan stats (default)
    Auto,
    /// Sorted array - memory-efficient for sorted sparse extracts
    Sparse,
    /// Sorted, bit-packed blocks - about a third of the sparse file, same input rules
    Compact,
    /// Direct ID indexing - best for dense node ID ranges or unsorted input
    Dense,
    /// In-memory HashMap (no disk usage)
    Memory,
}

impl FromStr for NodeCacheMode {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.to_ascii_lowercase().as_str() {
            "auto" => Ok(NodeCacheMode::Auto),
            "sparse" => Ok(NodeCacheMode::Sparse),
            "compact" => Ok(NodeCacheMode::Compact),
            "dense" | "mmap" => Ok(NodeCacheMode::Dense), // mmap kept for backwards compatibility
            "memory" => Ok(NodeCacheMode::Memory),
            _ => Err(format!("invalid node_cache_mode: {value}")),
        }
    }
}

impl NodeCacheMode {
    pub fn label(&self) -> &'static str {
        match self {
            NodeCacheMode::Auto => "auto",
            NodeCacheMode::Sparse => "sparse",
            NodeCacheMode::Compact => "compact",
            NodeCacheMode::Dense => "dense",
            NodeCacheMode::Memory => "memory",
        }
    }
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct TableConfig {
    /// Table name (used in output file naming and logging)
    /// Optional when using tables: syntax (key becomes the name)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default)]
    pub filter: FilterInput,
    pub columns: Vec<ColumnConfig>,
    #[serde(default)]
    pub geometry: GeometryConfig,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(untagged)]
pub enum FilterInput {
    /// DSL string: "highway=primary & lanes>=2"
    Dsl(String),
    /// Documented match-all shorthand: `filter: {}`.
    EmptyMap(HashMap<String, serde_yaml::Value>),
}

impl Default for FilterInput {
    fn default() -> Self {
        FilterInput::EmptyMap(HashMap::new())
    }
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct GeometryConfig {
    #[serde(default)]
    pub way: WaySetting,
    #[serde(default)]
    pub closed_way: ClosedWaySetting,
    #[serde(default = "default_true")]
    pub node: bool,
    #[serde(default)]
    pub relation: bool,
}

impl GeometryConfig {
    /// True when this table emits any way geometry, i.e. open ways (`way`) or
    /// closed ways (`closed_way`) are enabled. Used to gate way processing and
    /// node indexing independently of the open-way setting.
    pub fn processes_ways(&self) -> bool {
        self.way.enabled() || self.closed_way.enabled()
    }
}

impl Default for GeometryConfig {
    fn default() -> Self {
        Self {
            way: WaySetting::default(),
            closed_way: ClosedWaySetting::default(),
            node: true,
            relation: false,
        }
    }
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Deserialize, Serialize, Clone, Copy, Default)]
#[serde(rename_all = "lowercase")]
pub enum ClosedWayMode {
    #[default]
    Polygon,
    Centroid,
    Linestring,
}

#[derive(Debug, Clone, Copy)]
pub enum ClosedWaySetting {
    Enabled(ClosedWayMode),
    Disabled,
}

impl Default for ClosedWaySetting {
    fn default() -> Self {
        ClosedWaySetting::Enabled(ClosedWayMode::Polygon)
    }
}

impl ClosedWaySetting {
    pub fn enabled(&self) -> bool {
        matches!(self, ClosedWaySetting::Enabled(_))
    }

    pub fn mode(&self) -> ClosedWayMode {
        match self {
            ClosedWaySetting::Enabled(mode) => *mode,
            ClosedWaySetting::Disabled => ClosedWayMode::Polygon,
        }
    }
}

impl<'de> Deserialize<'de> for ClosedWaySetting {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct Visitor;

        impl de::Visitor<'_> for Visitor {
            type Value = ClosedWaySetting;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("one of polygon, centroid, linestring, or false")
            }

            fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                if value {
                    Err(E::custom("true is not valid for closed_way; use polygon, centroid, linestring, or false"))
                } else {
                    Ok(ClosedWaySetting::Disabled)
                }
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                match value {
                    "polygon" => Ok(ClosedWaySetting::Enabled(ClosedWayMode::Polygon)),
                    "centroid" => Ok(ClosedWaySetting::Enabled(ClosedWayMode::Centroid)),
                    "linestring" => Ok(ClosedWaySetting::Enabled(ClosedWayMode::Linestring)),
                    _ => Err(E::unknown_variant(
                        value,
                        &["polygon", "centroid", "linestring"],
                    )),
                }
            }
        }

        deserializer.deserialize_any(Visitor)
    }
}

impl Serialize for ClosedWaySetting {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match self {
            ClosedWaySetting::Enabled(mode) => mode.serialize(serializer),
            ClosedWaySetting::Disabled => serializer.serialize_bool(false),
        }
    }
}

#[derive(Debug, Deserialize, Serialize, Clone, Copy)]
#[serde(rename_all = "lowercase")]
pub enum WayGeometryMode {
    Linestring,
    Centroid,
}

#[derive(Debug, Clone, Copy)]
pub enum WaySetting {
    Enabled(WayGeometryMode),
    Disabled,
}

impl Default for WaySetting {
    fn default() -> Self {
        WaySetting::Enabled(WayGeometryMode::Linestring)
    }
}

impl WaySetting {
    pub fn enabled(&self) -> bool {
        matches!(self, WaySetting::Enabled(_))
    }

    pub fn mode(&self) -> WayGeometryMode {
        match self {
            WaySetting::Enabled(mode) => *mode,
            WaySetting::Disabled => WayGeometryMode::Linestring,
        }
    }
}

impl<'de> Deserialize<'de> for WaySetting {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct Visitor;

        impl de::Visitor<'_> for Visitor {
            type Value = WaySetting;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("one of linestring, centroid, or false")
            }

            fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                if value {
                    Err(E::custom(
                        "true is not valid for way; use linestring, centroid, or false",
                    ))
                } else {
                    Ok(WaySetting::Disabled)
                }
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                match value {
                    "linestring" => Ok(WaySetting::Enabled(WayGeometryMode::Linestring)),
                    "centroid" => Ok(WaySetting::Enabled(WayGeometryMode::Centroid)),
                    _ => Err(E::unknown_variant(value, &["linestring", "centroid"])),
                }
            }
        }

        deserializer.deserialize_any(Visitor)
    }
}

impl Serialize for WaySetting {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match self {
            WaySetting::Enabled(mode) => mode.serialize(serializer),
            WaySetting::Disabled => serializer.serialize_bool(false),
        }
    }
}

// ----------------------------------------------------------------------------
// Compiled Config Types
// ----------------------------------------------------------------------------

pub struct CompiledConfig {
    pub tables: HashMap<String, CompiledTable>,
    pub mappings: HashMap<String, Mapping>,
    /// Derived from the table filters: which blocks cannot contain a match.
    /// The default value never skips a block.
    pub block_prefilter: BlockPrefilter,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct UserMetadataReferences {
    pub user_name: bool,
    pub uid: bool,
}

impl CompiledConfig {
    pub fn user_metadata_references(&self) -> UserMetadataReferences {
        let mut usage = UserMetadataReferences::default();

        for table in self.tables.values() {
            if table.filter.uses_metadata_field(MetadataField::User) {
                usage.user_name = true;
            }
            if table.filter.uses_metadata_field(MetadataField::Uid) {
                usage.uid = true;
            }
            for column in &table.columns {
                match &column.source {
                    ColumnSource::Meta(field) => match field.parse::<MetadataField>() {
                        Ok(MetadataField::User) => usage.user_name = true,
                        Ok(MetadataField::Uid) => usage.uid = true,
                        _ => {}
                    },
                    ColumnSource::AllMeta => {
                        usage.user_name = true;
                        usage.uid = true;
                    }
                    _ => {}
                }
            }
        }

        usage
    }
}

pub struct CompiledTable {
    /// The table's key in [`CompiledConfig::tables`]. Rows carry it (or a
    /// copy), and are routed to the table's sink by it.
    pub name: Arc<str>,
    pub filter: FilterAst,
    /// `filter.uses_metadata()`, computed once: the extraction passes ask for
    /// every element.
    pub filter_uses_metadata: bool,
    /// Whether the filter can select an element that has no tags. False only
    /// when the filter does not read metadata and rejects an empty tag set,
    /// which is then true of every untagged element; the extraction passes
    /// skip those without evaluating anything.
    pub may_match_untagged: bool,
    /// Sorted by name: the order of the columns in the output, and of the
    /// values in a row (`FeatureRow::columns`). Rows carry no names, so the
    /// sinks rely on this order; build tables with [`CompiledTable::new`].
    pub columns: Vec<CompiledColumn>,
    pub geometry: GeometryConfig,
}

impl CompiledTable {
    /// Build a table, deriving the fields that are computed from the filter
    /// and putting the columns in output order (by name).
    pub fn new(
        name: String,
        filter: FilterAst,
        mut columns: Vec<CompiledColumn>,
        geometry: GeometryConfig,
    ) -> Self {
        columns.sort_by(|a, b| a.name.cmp(&b.name));
        let filter_uses_metadata = filter.uses_metadata();
        let no_tags: &[(&str, &str)] = &[];
        Self {
            name: name.into(),
            filter_uses_metadata,
            may_match_untagged: filter_uses_metadata
                || crate::dsl::evaluate_filter(&filter, no_tags),
            filter,
            columns,
            geometry,
        }
    }
}

pub struct CompiledColumn {
    pub name: String,
    pub source: ColumnSource,
    pub col_type: ColumnType,
}

#[derive(Debug, Clone)]
pub enum ColumnSource {
    Tag(String),
    Meta(String),
    AllTags,
    AllMeta,
    Refs,
    Mapping(String),
    ConstString(String),
    ConstInteger(i64),
    ConstFloat(f64),
    ConstJson(serde_json::Value),
    Cel(CelProgram),
}

// ----------------------------------------------------------------------------
// Compilation Helpers
// ----------------------------------------------------------------------------

/// Parse a column source string.
fn parse_column_source(
    source: &str,
    col_type: ColumnType,
    mappings: &HashMap<String, Mapping>,
) -> anyhow::Result<ColumnSource> {
    if source == "tags" {
        return Ok(ColumnSource::AllTags);
    }
    if source == "meta" {
        return Ok(ColumnSource::AllMeta);
    }
    if source == "refs" {
        return Ok(ColumnSource::Refs);
    }
    if let Some(tag) = source.strip_prefix("tag:") {
        return Ok(ColumnSource::Tag(tag.to_string()));
    }
    if let Some(field) = source.strip_prefix("meta:") {
        field
            .parse::<crate::metadata::MetadataField>()
            .map_err(anyhow::Error::msg)?;
        return Ok(ColumnSource::Meta(field.to_string()));
    }
    if let Some(value) = source.strip_prefix("const:") {
        return parse_const_column_source(value, col_type);
    }
    if let Some(name) = source.strip_prefix("mapping:") {
        if !mappings.contains_key(name) {
            return Err(anyhow::anyhow!("Unknown mapping: {name}"));
        }
        return Ok(ColumnSource::Mapping(name.to_string()));
    }
    if let Some(expr) = source.strip_prefix("expr:") {
        let program = compile_cel(expr)?;
        return Ok(ColumnSource::Cel(program));
    }

    // Default: treat as tag
    Ok(ColumnSource::Tag(source.to_string()))
}

fn parse_const_column_source(value: &str, col_type: ColumnType) -> anyhow::Result<ColumnSource> {
    match col_type {
        ColumnType::String => Ok(ColumnSource::ConstString(value.to_string())),
        ColumnType::Integer => value
            .parse::<i64>()
            .map(ColumnSource::ConstInteger)
            .with_context(|| format!("Invalid integer const value: {value}")),
        ColumnType::Float => value
            .parse::<f64>()
            .map(ColumnSource::ConstFloat)
            .with_context(|| format!("Invalid float const value: {value}")),
        ColumnType::Json => serde_json::from_str(value)
            .map(ColumnSource::ConstJson)
            .with_context(|| format!("Invalid JSON const value: {value}")),
    }
}

#[derive(Debug, Default, Deserialize, Serialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ColumnType {
    #[default]
    String,
    Integer,
    Float,
    Json,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct ColumnConfig {
    pub name: String,
    pub source: String,
    #[serde(rename = "type", default)]
    pub col_type: ColumnType,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    // ============================================
    // NodeCacheMode FromStr tests
    // ============================================

    #[test]
    fn node_cache_mode_parses_auto() {
        assert!(matches!(
            NodeCacheMode::from_str("auto"),
            Ok(NodeCacheMode::Auto)
        ));
        assert!(matches!(
            NodeCacheMode::from_str("AUTO"),
            Ok(NodeCacheMode::Auto)
        ));
    }

    #[test]
    fn node_cache_mode_parses_sparse() {
        assert!(matches!(
            NodeCacheMode::from_str("sparse"),
            Ok(NodeCacheMode::Sparse)
        ));
        assert!(matches!(
            NodeCacheMode::from_str("SPARSE"),
            Ok(NodeCacheMode::Sparse)
        ));
    }

    #[test]
    fn node_cache_mode_parses_dense() {
        assert!(matches!(
            NodeCacheMode::from_str("dense"),
            Ok(NodeCacheMode::Dense)
        ));
        assert!(matches!(
            NodeCacheMode::from_str("DENSE"),
            Ok(NodeCacheMode::Dense)
        ));
        // Backwards compatibility: mmap maps to dense
        assert!(matches!(
            NodeCacheMode::from_str("mmap"),
            Ok(NodeCacheMode::Dense)
        ));
    }

    #[test]
    fn node_cache_mode_parses_memory() {
        assert!(matches!(
            NodeCacheMode::from_str("memory"),
            Ok(NodeCacheMode::Memory)
        ));
        assert!(matches!(
            NodeCacheMode::from_str("MEMORY"),
            Ok(NodeCacheMode::Memory)
        ));
    }

    #[test]
    fn node_cache_mode_rejects_invalid() {
        let result = NodeCacheMode::from_str("invalid");
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("invalid"));
    }

    // ============================================
    // RuntimeConfig default tests
    // ============================================

    #[test]
    fn runtime_config_defaults() {
        let config = RuntimeConfig::default();
        assert!(matches!(config.node_cache_mode, NodeCacheMode::Auto));
        assert_eq!(config.node_cache_max_nodes, 16_000_000_000);
        assert!(!config.all_tags);
        assert!(config.bbox.is_none());
    }

    // ============================================
    // WaySetting tests
    // ============================================

    #[test]
    fn way_setting_enabled_returns_true_for_mode() {
        let setting = WaySetting::Enabled(WayGeometryMode::Linestring);
        assert!(setting.enabled());
    }

    #[test]
    fn way_setting_disabled_returns_false() {
        assert!(!WaySetting::Disabled.enabled());
    }

    #[test]
    fn way_setting_mode_returns_correct_mode() {
        assert!(matches!(
            WaySetting::Enabled(WayGeometryMode::Linestring).mode(),
            WayGeometryMode::Linestring
        ));
        assert!(matches!(
            WaySetting::Enabled(WayGeometryMode::Centroid).mode(),
            WayGeometryMode::Centroid
        ));
    }

    #[test]
    fn way_setting_mode_returns_linestring_for_disabled() {
        let setting = WaySetting::Disabled;
        assert!(matches!(setting.mode(), WayGeometryMode::Linestring));
    }

    #[test]
    fn way_setting_default_is_linestring() {
        let setting = WaySetting::default();
        assert!(setting.enabled());
        assert!(matches!(setting.mode(), WayGeometryMode::Linestring));
    }

    // ============================================
    // GeometryConfig default tests
    // ============================================

    #[test]
    fn geometry_config_defaults() {
        let config = GeometryConfig::default();
        assert!(config.way.enabled());
        assert!(config.closed_way.enabled());
        assert!(matches!(config.closed_way.mode(), ClosedWayMode::Polygon));
        assert!(config.node);
        assert!(!config.relation);
    }

    // ============================================
    // FiltersConfig YAML loading tests
    // ============================================

    fn write_temp_yaml(contents: &str) -> NamedTempFile {
        let mut file = NamedTempFile::with_suffix(".yaml").unwrap();
        file.write_all(contents.as_bytes()).unwrap();
        file.flush().unwrap();
        file
    }

    #[test]
    fn loads_simple_filter_config() {
        let yaml = r#"
table:
  name: roads
  filter: "highway"
  columns:
    - name: "name"
      source: "tag:name"
      type: "string"
"#;
        let file = write_temp_yaml(yaml);
        let config = FiltersConfig::load(file.path()).unwrap();

        let roads = config.table.as_ref().unwrap();
        assert_eq!(roads.name.as_deref(), Some("roads"));
        assert_eq!(roads.columns.len(), 1);
        assert_eq!(roads.columns[0].name, "name");
        assert_eq!(roads.columns[0].source, "tag:name");
        assert_eq!(roads.columns[0].col_type, ColumnType::String);
    }

    #[test]
    fn loads_config_with_geometry_settings() {
        let yaml = r#"
table:
  name: roads
  filter: "highway"
  geometry:
    node: false
    way: "linestring"
    closed_way: "linestring"
    relation: false
  columns:
    - name: "name"
      source: "tag:name"
      type: "string"
"#;
        let file = write_temp_yaml(yaml);
        let config = FiltersConfig::load(file.path()).unwrap();

        let roads = config.table.as_ref().unwrap();
        assert!(!roads.geometry.node);
        assert!(!roads.geometry.relation);
        assert!(roads.geometry.way.enabled());
        assert!(matches!(
            roads.geometry.closed_way.mode(),
            ClosedWayMode::Linestring
        ));
    }

    #[test]
    fn loads_config_with_disabled_way() {
        let yaml = r#"
table:
  name: points
  filter: "amenity"
  geometry:
    node: true
    way: false
    relation: false
  columns:
    - name: "type"
      source: "tag:amenity"
      type: "string"
"#;
        let file = write_temp_yaml(yaml);
        let config = FiltersConfig::load(file.path()).unwrap();

        let points = config.table.as_ref().unwrap();
        assert!(points.geometry.node);
        assert!(!points.geometry.way.enabled());
        assert!(!points.geometry.relation);
    }

    #[test]
    fn loads_config_with_multiple_columns() {
        let yaml = r#"
table:
  name: roads
  filter: "highway"
  columns:
    - name: "id"
      source: "meta:id"
      type: "integer"
    - name: "name"
      source: "tag:name"
      type: "string"
    - name: "lanes"
      source: "tag:lanes"
      type: "integer"
    - name: "maxspeed"
      source: "tag:maxspeed"
      type: "float"
"#;
        let file = write_temp_yaml(yaml);
        let config = FiltersConfig::load(file.path()).unwrap();

        let roads = config.table.as_ref().unwrap();
        assert_eq!(roads.columns.len(), 4);
        assert_eq!(roads.columns[0].col_type, ColumnType::Integer);
        assert_eq!(roads.columns[1].col_type, ColumnType::String);
        assert_eq!(roads.columns[2].col_type, ColumnType::Integer);
        assert_eq!(roads.columns[3].col_type, ColumnType::Float);
    }

    #[test]
    fn fails_on_invalid_yaml() {
        let yaml = r#"
table:
  invalid yaml here
    - this is wrong
"#;
        let file = write_temp_yaml(yaml);
        let result = FiltersConfig::load(file.path());
        assert!(result.is_err());
    }

    #[test]
    fn fails_on_missing_required_fields() {
        let yaml = r#"
table:
  name: roads
  filter: "highway"
"#;
        let file = write_temp_yaml(yaml);
        let result = FiltersConfig::load(file.path());
        // Should fail because columns is required
        assert!(result.is_err());
    }

    #[test]
    fn empty_filter_map_compiles_as_match_all() {
        let yaml = r#"
table:
  name: everything
  filter: {}
  columns: []
"#;
        let file = write_temp_yaml(yaml);
        let config = FiltersConfig::load(file.path()).unwrap();

        let compiled = config.compile().unwrap();
        let table = compiled.tables.get("everything").unwrap();
        assert!(matches!(table.filter, FilterAst::True));
    }

    #[test]
    fn structured_filter_yaml_is_rejected() {
        let yaml = r#"
table:
  name: roads
  filter:
    tag: "highway"
  columns: []
"#;
        let file = write_temp_yaml(yaml);
        let config = FiltersConfig::load(file.path()).unwrap();

        let err = match config.compile() {
            Ok(_) => panic!("expected structured filter to be rejected"),
            Err(err) => err.to_string(),
        };
        assert!(
            err.contains("filter must be a string DSL expression or an empty map"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn metadata_column_source_rejects_unknown_field() {
        let yaml = r#"
table:
  name: invalid
  filter: "amenity"
  columns:
    - name: unknown
      source: "meta:unknown"
"#;
        let file = write_temp_yaml(yaml);
        let config = FiltersConfig::load(file.path()).unwrap();

        let err = match config.compile() {
            Ok(_) => panic!("expected unknown metadata field to be rejected"),
            Err(err) => err.to_string(),
        };
        assert!(err.contains("Unknown metadata field 'meta:unknown'"));
        assert!(err.contains("supported fields"));
    }

    #[test]
    fn missing_node_totals_sum_blocks_and_summarize_only_when_non_zero() {
        let totals = MissingNodeTotals::default();
        assert_eq!(totals.snapshot(), MissingNodeCounts::default());
        assert_eq!(totals.snapshot().summary(MissingNodePolicy::Shorten), None);
        assert_eq!(totals.snapshot().summary(MissingNodePolicy::Drop), None);

        totals.add(MissingNodeCounts::default());
        totals.add(MissingNodeCounts {
            missing_node_refs: 3,
            ways_with_missing_nodes: 2,
            ways_dropped_missing_nodes: 1,
        });
        totals.add(MissingNodeCounts {
            missing_node_refs: 1,
            ways_with_missing_nodes: 1,
            ways_dropped_missing_nodes: 1,
        });
        let counts = totals.snapshot();
        assert_eq!(counts.missing_node_refs, 4);
        assert_eq!(counts.ways_with_missing_nodes, 3);
        assert_eq!(counts.ways_dropped_missing_nodes, 2);

        for policy in [
            MissingNodePolicy::Shorten,
            MissingNodePolicy::Drop,
            MissingNodePolicy::DropAreas,
        ] {
            let summary = counts.summary(policy).unwrap();
            assert!(
                summary.starts_with("3 way(s) reference 4 node(s)"),
                "{summary}"
            );
            assert!(!summary.contains('/') && !summary.contains(".pbf"));
            assert!(!summary.contains("  "), "{summary}");
            // What happened to the ways depends on the policy.
            assert_eq!(
                summary.contains("Those ways were written from the nodes that remain"),
                policy == MissingNodePolicy::Shorten,
                "{summary}"
            );
            assert_eq!(
                summary
                    .contains("None of those ways was written (--missing-nodes drop); 2 of them"),
                policy == MissingNodePolicy::Drop,
                "{summary}"
            );
            assert_eq!(
                summary.contains(
                    "2 of those ways are closed ways that were not written as areas \
                     (--missing-nodes drop-areas); the others were written"
                ),
                policy == MissingNodePolicy::DropAreas,
                "{summary}"
            );
        }
        assert_eq!(MissingNodePolicy::default(), MissingNodePolicy::Drop);
        assert_eq!(MissingNodePolicy::Shorten.as_str(), "shorten");
        assert_eq!(MissingNodePolicy::Drop.as_str(), "drop");
        assert_eq!(MissingNodePolicy::DropAreas.as_str(), "drop-areas");

        // A clone of the runtime shares the run's totals.
        let runtime = RuntimeConfig::default();
        runtime.clone().missing_nodes.add(counts);
        assert_eq!(runtime.missing_nodes.snapshot(), counts);
    }

    #[test]
    fn compiled_tables_know_whether_untagged_elements_can_match() {
        let table = |filter: &str| {
            CompiledTable::new(
                "t".to_string(),
                crate::dsl::parse_filter(filter).unwrap(),
                Vec::new(),
                GeometryConfig::default(),
            )
        };
        for filter in ["amenity", "highway=primary & !name", "lanes>=2", "a | b=c"] {
            let table = table(filter);
            assert!(!table.may_match_untagged, "{filter}");
            assert!(!table.filter_uses_metadata, "{filter}");
        }
        // Tag filters an empty tag set satisfies.
        for filter in ["!name", "!(highway=primary)", "amenity | !name"] {
            assert!(table(filter).may_match_untagged, "{filter}");
        }
        // Metadata decides: never skipped, whatever the tag part says.
        for filter in [
            "meta:version>=2",
            "amenity | meta:user=x",
            "amenity & meta:version>=2",
        ] {
            let table = table(filter);
            assert!(table.may_match_untagged, "{filter}");
            assert!(table.filter_uses_metadata, "{filter}");
        }
        let all = CompiledTable::new(
            "t".to_string(),
            FilterAst::True,
            Vec::new(),
            GeometryConfig::default(),
        );
        assert!(all.may_match_untagged);
    }

    #[test]
    fn compiled_config_detects_user_metadata_filter_references() {
        let yaml = r#"
table:
  name: edits
  filter: 'meta:user = "mvexel"'
  columns: []
"#;
        let file = write_temp_yaml(yaml);
        let config = FiltersConfig::load(file.path()).unwrap().compile().unwrap();

        let usage = config.user_metadata_references();
        assert!(usage.user_name);
        assert!(!usage.uid);
    }

    #[test]
    fn compiled_config_detects_user_metadata_column_references() {
        let yaml = r#"
table:
  name: edits
  filter: "amenity"
  columns:
    - name: uid
      source: meta:uid
"#;
        let file = write_temp_yaml(yaml);
        let config = FiltersConfig::load(file.path()).unwrap().compile().unwrap();

        let usage = config.user_metadata_references();
        assert!(!usage.user_name);
        assert!(usage.uid);
    }

    #[test]
    fn const_column_sources_compile_to_typed_values() {
        let yaml = r#"
table:
  name: constants
  filter: "amenity"
  columns:
    - name: source
      source: const:cosmo
      type: string
    - name: count
      source: const:42
      type: integer
    - name: ratio
      source: const:3.5
      type: float
    - name: payload
      source: 'const:{"kind":"fixed"}'
      type: json
"#;
        let file = write_temp_yaml(yaml);
        let config = FiltersConfig::load(file.path()).unwrap().compile().unwrap();
        let table = config.tables.get("constants").unwrap();

        // A compiled table has its columns in output order: by name.
        let names: Vec<&str> = table.columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["count", "payload", "ratio", "source"]);
        assert_eq!(&*table.name, "constants");
        assert!(matches!(
            table.columns[3].source,
            ColumnSource::ConstString(ref value) if value == "cosmo"
        ));
        assert!(matches!(
            table.columns[0].source,
            ColumnSource::ConstInteger(42)
        ));
        assert!(matches!(
            table.columns[2].source,
            ColumnSource::ConstFloat(value) if value == 3.5
        ));
        assert!(matches!(
            table.columns[1].source,
            ColumnSource::ConstJson(ref value) if value["kind"] == "fixed"
        ));
    }

    #[test]
    fn invalid_const_value_fails_during_compile() {
        let yaml = r#"
table:
  name: invalid
  filter: "amenity"
  columns:
    - name: count
      source: const:not-an-int
      type: integer
"#;
        let file = write_temp_yaml(yaml);
        let err = match FiltersConfig::load(file.path()).unwrap().compile() {
            Ok(_) => panic!("expected invalid const value to fail"),
            Err(err) => err.to_string(),
        };

        assert!(err.contains("Invalid integer const value"));
    }
    #[test]
    fn way_polygon_is_rejected_for_open_ways() {
        let yaml = r#"
table:
  name: invalid
  filter: "highway"
  geometry:
    way: polygon
  columns: []
"#;
        let file = write_temp_yaml(yaml);
        let err = format!("{:#}", FiltersConfig::load(file.path()).unwrap_err());
        assert!(
            err.contains("unknown variant `polygon`"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn geometry_true_values_are_rejected() {
        let yaml = r#"
table:
  name: invalid
  filter: "highway"
  geometry:
    way: true
  columns: []
"#;
        let file = write_temp_yaml(yaml);
        let err = format!("{:#}", FiltersConfig::load(file.path()).unwrap_err());
        assert!(
            err.contains("true is not valid for way"),
            "unexpected error: {err}"
        );
    }

    // ClosedWayMode default tests
    // ============================================

    #[test]
    fn closed_way_mode_default_is_polygon() {
        assert!(matches!(ClosedWayMode::default(), ClosedWayMode::Polygon));
    }

    #[test]
    fn closed_way_can_be_disabled() {
        let yaml = r#"
table:
  name: open_only
  filter: "highway"
  geometry:
    way: linestring
    closed_way: false
  columns: []
"#;
        let file = write_temp_yaml(yaml);
        let config = FiltersConfig::load(file.path()).unwrap();
        let table = config.table.as_ref().unwrap();
        assert!(!table.geometry.closed_way.enabled());
        assert!(table.geometry.processes_ways());
    }

    #[test]
    fn closed_way_polygon_with_disabled_open_way_still_processes() {
        let yaml = r#"
table:
  name: polygons
  filter: "landuse"
  geometry:
    way: false
    closed_way: polygon
  columns: []
"#;
        let file = write_temp_yaml(yaml);
        let config = FiltersConfig::load(file.path()).unwrap();
        let table = config.table.as_ref().unwrap();
        assert!(!table.geometry.way.enabled());
        assert!(table.geometry.closed_way.enabled());
        assert!(table.geometry.processes_ways());
    }

    // ============================================
    // Classification and structured diagnostics
    // ============================================

    fn diagnostic_for(yaml: &str) -> Diagnostic {
        let config: FiltersConfig = serde_yaml::from_str(yaml).unwrap();
        let error = config.compile().err().expect("config must be rejected");
        assert_eq!(failure::classify(&error), failure::FailureClass::Input);
        let diagnostics = failure::diagnostics(&error);
        assert_eq!(diagnostics.len(), 1);
        diagnostics[0].clone()
    }

    #[test]
    fn compile_errors_carry_table_and_column_structurally() {
        let filter = diagnostic_for("tables: {trees: {filter: 'natural=', columns: []}}");
        assert_eq!(filter.table.as_deref(), Some("trees"));
        assert_eq!(filter.column, None);
        assert!(filter.message.starts_with("Filter error in table 'trees'"));

        let column = diagnostic_for(
            "tables: {trees: {filter: 'natural=tree', columns: [{name: kind, source: 'mapping:nope'}]}}",
        );
        assert_eq!(column.table.as_deref(), Some("trees"));
        assert_eq!(column.column.as_deref(), Some("kind"));
        assert_eq!(column.message, "Unknown mapping: nope");

        let mapping = diagnostic_for(
            "mappings: {m: {rules: [{match: 'natural=', value: x}]}}\ntables: {t: {filter: 'a=b', columns: []}}",
        );
        assert_eq!(mapping.mapping.as_deref(), Some("m"));
        assert_eq!(mapping.table, None);

        let empty = diagnostic_for("tables: {}");
        assert_eq!((empty.table, empty.line), (None, None));
    }

    #[test]
    fn table_names_must_be_a_single_path_component() {
        let table = "{filter: 'a=b', columns: []}";
        for name in ["../escape", "a/b", "a\\b", "..", ".", ""] {
            let yaml = format!("tables: {{'{name}': {table}, zz: {table}}}");
            let diagnostic = diagnostic_for(&yaml);
            assert_eq!(diagnostic.table.as_deref(), Some(name));
            assert!(diagnostic.message.starts_with("Invalid table name"));
            // A single table is written to the output path itself; its name is free.
            let single: FiltersConfig =
                serde_yaml::from_str(&format!("tables: {{'{name}': {table}}}")).unwrap();
            assert!(single.compile().is_ok(), "{name}");
        }
        let single: FiltersConfig =
            serde_yaml::from_str("table: {name: 'osm/trees', filter: 'a=b', columns: []}").unwrap();
        assert!(single.compile().is_ok());
        let mixed = diagnostic_for(&format!(
            "table: {{name: 'x/y', filter: 'a=b', columns: []}}\ntables: {{t: {table}}}"
        ));
        assert_eq!(mixed.table.as_deref(), Some("x/y"));

        let case = diagnostic_for(&format!("tables: {{a: {table}, B: {table}, A: {table}}}"));
        assert_eq!(case.table.as_deref(), Some("a"));
        assert!(case.message.contains("differ only by case"));
        let one_case: FiltersConfig =
            serde_yaml::from_str(&format!("tables: {{a: {table}, b: {table}}}")).unwrap();
        assert!(one_case.compile().is_ok());

        // Several invalid tables: always the first in sorted order.
        for _ in 0..20 {
            let both = diagnostic_for(
                "tables: {zz: {filter: 'a=', columns: []}, aa: {filter: 'b=', columns: []}, mm: {filter: 'c=', columns: []}}",
            );
            assert_eq!(both.table.as_deref(), Some("aa"));
        }
    }

    #[test]
    fn duplicate_column_names_are_rejected_at_compile_time() {
        let diagnostic = diagnostic_for(
            "tables: {t: {filter: 'a=b', columns: [{name: x, source: 'tag:a'}, {name: y, source: b}, {name: x, source: c}]}}",
        );
        assert_eq!(diagnostic.table.as_deref(), Some("t"));
        assert_eq!(diagnostic.column.as_deref(), Some("x"));
        assert_eq!(diagnostic.message, "Duplicate column name 'x' in table 't'");
        let ok: FiltersConfig =
            serde_yaml::from_str("tables: {'my table.v2': {filter: 'a=b', columns: []}}").unwrap();
        assert!(ok.compile().is_ok());
    }

    #[test]
    fn load_separates_unreadable_files_from_invalid_yaml() {
        let dir = tempfile::tempdir().unwrap();
        let missing = FiltersConfig::load(&dir.path().join("missing.yaml")).unwrap_err();
        assert_eq!(
            failure::classify(&missing),
            failure::FailureClass::Environment
        );
        assert!(failure::diagnostics(&missing).is_empty());

        let path = dir.path().join("filters.yaml");
        std::fs::write(&path, "tables:\n  trees:\n    geometry: [oops\n").unwrap();
        let invalid = FiltersConfig::load(&path).unwrap_err();
        assert_eq!(failure::classify(&invalid), failure::FailureClass::Input);
        let diagnostic = &failure::diagnostics(&invalid)[0];
        assert!(diagnostic.line.is_some() && diagnostic.column_number.is_some());
        let dir_text = dir.path().to_str().unwrap();
        assert!(!diagnostic.message.contains(dir_text));
        // The human message still names the file, exactly as before.
        assert!(format!("{invalid:#}").contains(dir_text));
        assert!(format!("{invalid:#}").ends_with(&diagnostic.message));
    }
}
