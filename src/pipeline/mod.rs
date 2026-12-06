use anyhow::Result;
use geo::algorithm::bounding_rect::BoundingRect;
use geo::algorithm::centroid::Centroid;
use geo::algorithm::intersects::Intersects;
use geo::algorithm::winding_order::Winding;
use geo_types::{Geometry, LineString, Point, Polygon, Rect};
use osmpbf::{Element, PrimitiveBlock, RelMemberType};
use serde_json::{Map, Value};
use std::cell::OnceCell;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crate::config::{
    ClosedWayMode, ColumnSource, CompiledColumn, CompiledConfig, MissingNodeCounts,
    MissingNodePolicy, RuntimeConfig, WayGeometryMode,
};
use crate::dsl::{evaluate_filter, evaluate_filter_with_context, FilterContext, TagSource};
use crate::expr::{cel_value_to_string, evaluate_cel};
use crate::mapping::evaluate_mapping;
use crate::metadata::{
    build_metadata_from_dense_info, build_metadata_from_info, extract_meta_value,
    format_timestamp_millis, metadata_integer_value, ElementType, MetadataAvailability,
    MetadataField, MetadataFields, MetadataObservations,
};
use crate::sinks::{ColumnType, ColumnValue, FeatureRow, TableName};
use crate::storage::{nanodegrees_to_degrees, NodeLookup, NodeStoreReader};
use crate::utils::build_tag_map;

mod prefilter;
mod way_block;
mod way_store;

pub use prefilter::{BlockPrefilter, BlockStrings, PrefilterScope};
pub use way_block::WayBlock;
pub(crate) use way_block::{
    BorrowedWay, Span, WayBlockBuffers, WayEntry, DEFAULT_DATE_GRANULARITY,
};

/// In-memory store mapping way ID → node ref IDs, used for relation assembly.
pub use way_store::WayStore;

/// Check if a geometry intersects with a bounding box.
/// Returns true if no bbox is set (no filtering), or if the geometry intersects the bbox.
fn geometry_intersects_bbox(geometry: &Geometry<f64>, bbox: Option<[f64; 4]>) -> bool {
    let Some([min_lon, min_lat, max_lon, max_lat]) = bbox else {
        return true; // No bbox filter, pass everything
    };

    // Create a Rect from the bbox (Rect uses (x,y) = (lon,lat) convention)
    let bbox_rect = Rect::new(
        geo_types::Coord {
            x: min_lon,
            y: min_lat,
        },
        geo_types::Coord {
            x: max_lon,
            y: max_lat,
        },
    );

    match geometry {
        Geometry::Point(p) => bbox_rect.intersects(p),
        Geometry::LineString(ls) => bbox_rect.intersects(ls),
        Geometry::Polygon(poly) => bbox_rect.intersects(poly),
        Geometry::MultiPoint(mp) => bbox_rect.intersects(mp),
        Geometry::MultiLineString(mls) => bbox_rect.intersects(mls),
        Geometry::MultiPolygon(mpoly) => bbox_rect.intersects(mpoly),
        Geometry::GeometryCollection(gc) => gc.iter().any(|g| geometry_intersects_bbox(g, bbox)),
        _ => {
            // For other geometry types, use bounding rect as fallback
            if let Some(geom_rect) = geometry.bounding_rect() {
                bbox_rect.intersects(&geom_rect)
            } else {
                true // If we can't determine, include it
            }
        }
    }
}

/// How the rows of a block are to be produced.
pub enum BlockPlan {
    /// By one call of [`BlockProcessor::process_block`].
    Whole,
    /// The block has no rows and has been accounted for.
    Empty,
    /// By [`BlockProcessor::process_part`] for each part below this count;
    /// the block's rows are those of the parts, in order.
    Parts(usize),
}

pub trait BlockProcessor: Send + Sync {
    fn process_block(&self, block: PrimitiveBlock) -> Result<Vec<(TableName, FeatureRow)>>;

    /// [`Self::process_block`] for a block of ways that was not parsed by
    /// `osmpbf`: the same rows, counts and observations as for the parsed
    /// block.
    fn process_way_block(&self, block: &WayBlock) -> Result<Vec<(TableName, FeatureRow)>>;

    /// Called once per block, before any of its rows are produced.
    fn plan(&self, _block: &PrimitiveBlock) -> BlockPlan {
        BlockPlan::Whole
    }

    /// The rows of one part of a block that [`Self::plan`] divided. Parts of
    /// a block may be processed on different threads at the same time.
    fn process_part(
        &self,
        _block: &PrimitiveBlock,
        _part: usize,
    ) -> Result<Vec<(TableName, FeatureRow)>> {
        Ok(Vec::new())
    }
}

/// Relations to a part of a block committed in parts. A block of 8,000
/// multipolygon relations takes between a tenth of a second and more than a
/// second to assemble and encodes to tens of megabytes; a part of this size
/// is a few milliseconds and around a megabyte.
const RELATIONS_PER_PART: usize = 256;

/// Number of relations in a block that holds nothing else, `None` for any
/// other block.
fn relations_only(block: &PrimitiveBlock) -> Option<usize> {
    let mut relations = 0;
    for group in block.groups() {
        if group.nodes().next().is_some()
            || group.dense_nodes().next().is_some()
            || group.ways().next().is_some()
        {
            return None;
        }
        relations += group.relations().count();
    }
    Some(relations)
}

pub struct StandardProcessor {
    pub relation_failures: Mutex<BTreeMap<&'static str, u64>>,
    pub config: Arc<CompiledConfig>,
    pub runtime: Arc<RuntimeConfig>,
    pub node_store: Arc<NodeStoreReader>,
    pub way_store: Arc<WayStore>,
    pub metadata_availability: Option<Arc<MetadataAvailability>>,
}

impl BlockProcessor for StandardProcessor {
    fn process_block(&self, block: PrimitiveBlock) -> Result<Vec<(TableName, FeatureRow)>> {
        process_block_collect(
            block,
            &self.config,
            &self.runtime,
            &self.node_store,
            &self.way_store,
            self.metadata_availability.as_deref(),
            &self.relation_failures,
        )
    }

    fn process_way_block(&self, block: &WayBlock) -> Result<Vec<(TableName, FeatureRow)>> {
        process_way_block_collect(
            block,
            &self.config,
            &self.runtime,
            &self.node_store,
            self.metadata_availability.as_deref(),
        )
    }

    /// Blocks of relations are processed in parts when some table takes
    /// relations: assembling their geometry is what makes a block slow.
    fn plan(&self, block: &PrimitiveBlock) -> BlockPlan {
        if !self.config.tables.values().any(|t| t.geometry.relation) {
            return BlockPlan::Whole;
        }
        let Some(relations) = relations_only(block) else {
            return BlockPlan::Whole;
        };
        if relations <= RELATIONS_PER_PART {
            return BlockPlan::Whole;
        }
        if skip_ruled_out_block(block, &self.config, self.metadata_availability.as_deref()) {
            return BlockPlan::Empty;
        }
        BlockPlan::Parts(relations.div_ceil(RELATIONS_PER_PART))
    }

    fn process_part(
        &self,
        block: &PrimitiveBlock,
        part: usize,
    ) -> Result<Vec<(TableName, FeatureRow)>> {
        let relations = block
            .groups()
            .flat_map(|group| group.relations())
            .skip(part * RELATIONS_PER_PART)
            .take(RELATIONS_PER_PART)
            .map(Element::Relation);
        process_elements(
            relations,
            &self.config,
            &self.runtime,
            &self.node_store,
            &self.way_store,
            self.metadata_availability.as_deref(),
            &self.relation_failures,
        )
    }
}

pub struct NodesOnlyProcessor {
    pub config: Arc<CompiledConfig>,
    pub runtime: Arc<RuntimeConfig>,
    pub metadata_availability: Option<Arc<MetadataAvailability>>,
}

impl BlockProcessor for NodesOnlyProcessor {
    fn process_block(&self, block: PrimitiveBlock) -> Result<Vec<(TableName, FeatureRow)>> {
        process_block_nodes_only_collect(
            block,
            &self.config,
            &self.runtime,
            self.metadata_availability.as_deref(),
        )
    }

    /// No table takes ways: the block is counted and has no rows.
    fn process_way_block(&self, block: &WayBlock) -> Result<Vec<(TableName, FeatureRow)>> {
        self.config
            .block_prefilter
            .rules_out_table(block.string_table(), PrefilterScope::Extraction);
        Ok(Vec::new())
    }
}

/// A row from an owned tag map: [`build_row`] as the tests call it.
#[cfg(test)]
pub fn build_feature_row(
    geometry: Geometry<f64>,
    tags: &HashMap<String, String>,
    columns: &[CompiledColumn],
    runtime: &RuntimeConfig,
    metadata: Option<&MetadataFields>,
    refs: Option<Vec<i64>>,
    config: &CompiledConfig,
) -> FeatureRow {
    build_row(
        geometry,
        tags,
        columns,
        runtime,
        metadata,
        refs.as_deref(),
        config,
    )
}

/// The tags of the element a row is built from.
trait RowTags {
    /// The value of `key`; the last one when the element repeats the key.
    fn value(&self, key: &str) -> Option<&str>;

    /// All tags as an owned map, for what cannot read borrowed pairs
    /// (mappings, expressions, the `tags` column). An element's map is built
    /// at most once, and not at all for a table of plain tag columns.
    fn map(&self) -> &HashMap<String, String>;
}

impl RowTags for HashMap<String, String> {
    fn value(&self, key: &str) -> Option<&str> {
        self.get(key).map(String::as_str)
    }

    fn map(&self) -> &HashMap<String, String> {
        self
    }
}

impl RowTags for ElementTags<'_, '_> {
    fn value(&self, key: &str) -> Option<&str> {
        self.pairs.tag(key)
    }

    fn map(&self) -> &HashMap<String, String> {
        self.owned()
    }
}

/// [`build_feature_row`] for any source of tags; `refs` is borrowed.
fn build_row<T: RowTags>(
    geometry: Geometry<f64>,
    tags: &T,
    columns: &[CompiledColumn],
    runtime: &RuntimeConfig,
    metadata: Option<&MetadataFields>,
    refs: Option<&[i64]>,
    config: &CompiledConfig,
) -> FeatureRow {
    // One value per column, in the order of the columns: the sinks know the
    // names.
    let mut column_values: Vec<Option<ColumnValue>> = Vec::with_capacity(columns.len());

    for col in columns {
        let value = match &col.source {
            ColumnSource::Tag(key) => tags.value(key).map(|v| match col.col_type {
                ColumnType::Integer => v
                    .parse::<i64>()
                    .map(ColumnValue::Integer)
                    .unwrap_or_else(|_| ColumnValue::String(v.to_string())),
                ColumnType::Float => v
                    .parse::<f64>()
                    .map(ColumnValue::Float)
                    .unwrap_or_else(|_| ColumnValue::String(v.to_string())),
                _ => ColumnValue::String(v.to_string()),
            }),
            ColumnSource::Meta(key) => {
                if let Some(value) = integer_meta_value(key, col.col_type, metadata) {
                    Some(ColumnValue::Integer(value))
                } else if let Some(m) = metadata {
                    extract_meta_value(key, Some(m)).map(|v| match col.col_type {
                        ColumnType::Integer => v
                            .parse::<i64>()
                            .map(ColumnValue::Integer)
                            .unwrap_or_else(|_| ColumnValue::String(v)),
                        ColumnType::Float => v
                            .parse::<f64>()
                            .map(ColumnValue::Float)
                            .unwrap_or_else(|_| ColumnValue::String(v)),
                        _ => ColumnValue::String(v),
                    })
                } else {
                    None
                }
            }
            ColumnSource::AllTags => Some(ColumnValue::Json(
                serde_json::to_value(tags.map()).unwrap_or(Value::Null),
            )),
            ColumnSource::AllMeta => {
                if let Some(m) = metadata {
                    let json_meta = serde_json::json!({
                        "id": m.id,
                        "type": m.element_type.as_str(),
                        "version": m.version,
                        "timestamp": m.timestamp_millis.and_then(format_timestamp_millis),
                        "user": m.user,
                        "uid": m.uid,
                        "changeset": m.changeset,
                        "visible": m.visible
                    });
                    Some(ColumnValue::Json(json_meta))
                } else {
                    None
                }
            }
            ColumnSource::Refs => {
                refs.map(|r| ColumnValue::Json(serde_json::to_value(r).unwrap_or(Value::Null)))
            }
            ColumnSource::Mapping(name) => config
                .mappings
                .get(name)
                .and_then(|m| evaluate_mapping(m, tags.map()))
                .map(ColumnValue::String),
            ColumnSource::ConstString(value) => Some(ColumnValue::String(value.clone())),
            ColumnSource::ConstInteger(value) => Some(ColumnValue::Integer(*value)),
            ColumnSource::ConstFloat(value) => Some(ColumnValue::Float(*value)),
            ColumnSource::ConstJson(value) => Some(ColumnValue::Json(value.clone())),
            ColumnSource::Cel(program) => match metadata {
                Some(m) => {
                    let mut meta_map = HashMap::new();
                    meta_map.insert("id".to_string(), m.id.to_string());
                    meta_map.insert("type".to_string(), m.element_type.as_str().to_string());
                    if let Some(v) = &m.version {
                        meta_map.insert("version".to_string(), v.to_string());
                    }
                    if let Some(t) = m.timestamp_millis.and_then(format_timestamp_millis) {
                        meta_map.insert("timestamp".to_string(), t);
                    }

                    let ctx = crate::expr::CelContext {
                        tags: tags.map(),
                        meta: &meta_map,
                    };
                    match evaluate_cel(program, &ctx) {
                        Ok(v) => cel_value_to_string(&v).map(ColumnValue::String),
                        Err(e) => {
                            tracing::debug!("CEL evaluation failed: {}", e);
                            None
                        }
                    }
                }
                None => {
                    let ctx = crate::expr::CelContext {
                        tags: tags.map(),
                        meta: &HashMap::new(),
                    };
                    match evaluate_cel(program, &ctx) {
                        Ok(v) => cel_value_to_string(&v).map(ColumnValue::String),
                        Err(e) => {
                            tracing::debug!("CEL evaluation failed: {}", e);
                            None
                        }
                    }
                }
            },
        };

        column_values.push(value);
    }

    let mut extras = Map::new();
    if runtime.all_tags {
        let tags_map = tags
            .map()
            .iter()
            .map(|(k, v)| (k.clone(), Value::String(v.clone())))
            .collect();
        extras.insert("tags".to_string(), Value::Object(tags_map));
    }

    FeatureRow {
        geometry,
        columns: column_values,
        extras,
    }
}

/// The value of an integer column read from an integer metadata field
/// (`id`, `version`, `changeset`, `uid`), when the element has one: what
/// formatting the number and parsing it back gives, without the string.
/// `None` for every other column, which takes the general path.
fn integer_meta_value(
    key: &str,
    col_type: ColumnType,
    metadata: Option<&MetadataFields>,
) -> Option<i64> {
    if col_type != ColumnType::Integer {
        return None;
    }
    let field = key.parse::<MetadataField>().ok()?;
    metadata_integer_value(field, metadata)
}

/// Tag pairs borrowed from a block; one buffer is reused for every element.
pub(crate) type TagBuffer<'b> = Vec<(&'b str, &'b str)>;

/// The tags of one element. Filters read the pairs borrowed from the block;
/// the owned map that rows, mappings and expressions need is built only for
/// an element some table selected.
struct ElementTags<'v, 'b> {
    pairs: &'v [(&'b str, &'b str)],
    owned: OnceCell<HashMap<String, String>>,
}

impl<'v, 'b> ElementTags<'v, 'b> {
    fn read(buffer: &'v mut TagBuffer<'b>, tags: impl Iterator<Item = (&'b str, &'b str)>) -> Self {
        buffer.clear();
        buffer.extend(tags);
        Self {
            pairs: buffer,
            owned: OnceCell::new(),
        }
    }

    fn is_empty(&self) -> bool {
        self.pairs.is_empty()
    }

    fn owned(&self) -> &HashMap<String, String> {
        self.owned
            .get_or_init(|| build_tag_map(self.pairs.iter().copied()))
    }
}

impl TagSource for ElementTags<'_, '_> {
    fn tag(&self, key: &str) -> Option<&str> {
        self.pairs.tag(key)
    }
}

fn table_filter_matches<T: TagSource + ?Sized>(
    table: &crate::config::CompiledTable,
    tags: &T,
    metadata: Option<&MetadataFields>,
) -> bool {
    if table.filter_uses_metadata {
        evaluate_filter_with_context(&table.filter, &FilterContext { tags, metadata })
    } else {
        evaluate_filter(&table.filter, tags)
    }
}

/// Use the same selection in the relation pre-scan and feature extraction.
pub(crate) fn selecting_relation_tables<'a, 'b, T: TagSource + ?Sized>(
    rel: &osmpbf::Relation<'b>,
    tags: &T,
    config: &'a CompiledConfig,
    metadata: &mut Option<MetadataFields<'b>>,
    metadata_availability: Option<&MetadataObservations>,
) -> Vec<(&'a String, &'a crate::config::CompiledTable)> {
    if !crate::multipolygon::is_area_relation(tags) {
        return Vec::new();
    }
    config
        .tables
        .iter()
        .filter(|(_, table)| {
            if !table.geometry.relation {
                return false;
            }
            let fields = if table.filter_uses_metadata {
                Some(get_or_insert_observed_metadata(
                    metadata,
                    metadata_availability,
                    || build_metadata_from_info(rel.id(), ElementType::Relation, &rel.info()),
                ))
            } else {
                None
            };
            table_filter_matches(table, tags, fields)
        })
        .collect()
}

/// Whether some way-processing table could select a way without tags.
/// Extraction skips untagged ways outright when none could.
pub(crate) fn untagged_ways_may_match(config: &CompiledConfig) -> bool {
    config
        .tables
        .values()
        .any(|table| table.geometry.processes_ways() && table.may_match_untagged)
}

/// Whether any way-processing table selects this way: the same decision
/// feature extraction (`process_block_collect`) makes before it resolves the
/// way's node references, with the same metadata observations. Anything that
/// changes which ways extraction resolves must change this too: a caller
/// uses it to learn in advance which nodes extraction will look up.
///
/// `tags` is scratch space reused across the ways of a block;
/// `untagged_may_match` is [`untagged_ways_may_match`] for `config`.
pub(crate) fn way_matches_any_table<'b>(
    way: &osmpbf::Way<'b>,
    tags: &mut TagBuffer<'b>,
    config: &CompiledConfig,
    untagged_may_match: bool,
    observations: Option<&MetadataObservations>,
) -> bool {
    tags.clear();
    tags.extend(way.tags());
    if tags.is_empty() && !untagged_may_match {
        return false;
    }
    let mut metadata: Option<MetadataFields> = None;
    let mut matched = false;
    // Every table is evaluated, as in extraction, so the same elements are
    // observed for metadata availability.
    for table in config.tables.values() {
        if !table.geometry.processes_ways() {
            continue;
        }
        let fields = if table.filter_uses_metadata {
            Some(get_or_insert_observed_metadata(
                &mut metadata,
                observations,
                || build_metadata_from_info(way.id(), ElementType::Way, &way.info()),
            ))
        } else {
            None
        };
        matched |= table_filter_matches(table, tags.as_slice(), fields);
    }
    matched
}

fn columns_need_metadata(columns: &[CompiledColumn]) -> bool {
    columns.iter().any(|col| {
        matches!(
            col.source,
            ColumnSource::Meta(_) | ColumnSource::AllMeta | ColumnSource::Cel(_)
        )
    })
}

fn observe_metadata(
    metadata_availability: Option<&MetadataObservations>,
    metadata: Option<&MetadataFields>,
) {
    if let Some(metadata_availability) = metadata_availability {
        metadata_availability.observe(metadata);
    }
}

fn get_or_insert_observed_metadata<'a, 'b>(
    metadata: &'a mut Option<MetadataFields<'b>>,
    metadata_availability: Option<&MetadataObservations>,
    build: impl FnOnce() -> MetadataFields<'b>,
) -> &'a MetadataFields<'b> {
    if metadata.is_none() {
        let value = build();
        observe_metadata(metadata_availability, Some(&value));
        *metadata = Some(value);
    }

    metadata.as_ref().expect("metadata was just inserted")
}

/// Which element types a pass evaluates table filters against.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ObservedElements {
    pub nodes: bool,
    pub ways: bool,
    pub relations: bool,
}

/// Keep `MetadataAvailability` as it would be had a block the prefilter
/// ruled out been processed.
///
/// A table whose filter uses metadata builds (and records) the metadata of
/// every element it is evaluated against, matching or not, so skipping a
/// block would lose those observations and with them the "user names
/// stripped" style warnings. This records exactly the same elements without
/// evaluating any filter. Once every kind of metadata has been seen the
/// warnings are decided and the block is not iterated at all.
pub(crate) fn observe_skipped_block(
    block: &PrimitiveBlock,
    config: &CompiledConfig,
    metadata_availability: Option<&MetadataAvailability>,
    scope: ObservedElements,
) {
    let Some(availability) = metadata_availability else {
        return;
    };
    if availability.is_saturated() {
        return;
    }
    let metadata_tables = || {
        config
            .tables
            .values()
            .filter(|table| table.filter_uses_metadata)
    };
    let nodes = scope.nodes && metadata_tables().any(|table| table.geometry.node);
    let ways = scope.ways && metadata_tables().any(|table| table.geometry.processes_ways());
    let relations = scope.relations && metadata_tables().any(|table| table.geometry.relation);
    if !nodes && !ways && !relations {
        return;
    }

    // Counted locally and added once: the shared counters are contended.
    let observations = MetadataObservations::default();
    let mut tags = TagBuffer::new();
    for element in block.elements() {
        match element {
            Element::Node(node) if nodes => {
                let metadata = build_metadata_from_info(node.id(), ElementType::Node, &node.info());
                observations.observe(Some(&metadata));
            }
            Element::DenseNode(node) if nodes => {
                let metadata = node
                    .info()
                    .map(|info| build_metadata_from_dense_info(node.id(), info));
                observations.observe(metadata.as_ref());
            }
            Element::Way(way) if ways => {
                let metadata = build_metadata_from_info(way.id(), ElementType::Way, &way.info());
                observations.observe(Some(&metadata));
            }
            // Only area relations reach the table filters.
            Element::Relation(rel) if relations => {
                tags.clear();
                tags.extend(rel.tags());
                if crate::multipolygon::is_area_relation(tags.as_slice()) {
                    let metadata =
                        build_metadata_from_info(rel.id(), ElementType::Relation, &rel.info());
                    observations.observe(Some(&metadata));
                }
            }
            _ => {}
        }
    }
    availability.record_all(&observations);
}

pub fn build_way_geometry(
    geometry_cfg: &crate::config::GeometryConfig,
    mut line_string: LineString<f64>,
    first_coord: (f64, f64),
) -> Option<Geometry<f64>> {
    if line_string.is_closed() {
        if !geometry_cfg.closed_way.enabled() {
            return None;
        }
        return Some(match geometry_cfg.closed_way.mode() {
            ClosedWayMode::Polygon => {
                line_string.make_ccw_winding();
                Geometry::Polygon(Polygon::new(line_string, vec![]))
            }
            ClosedWayMode::Centroid => {
                line_string.make_ccw_winding();
                let polygon = Polygon::new(line_string, vec![]);
                let centroid = polygon
                    .centroid()
                    .unwrap_or_else(|| Point::new(first_coord.0, first_coord.1));
                Geometry::Point(centroid)
            }
            ClosedWayMode::Linestring => Geometry::LineString(line_string),
        });
    }

    if !geometry_cfg.way.enabled() {
        return None;
    }

    Some(match geometry_cfg.way.mode() {
        WayGeometryMode::Linestring => Geometry::LineString(line_string),
        WayGeometryMode::Centroid => {
            let centroid = line_string
                .centroid()
                .unwrap_or_else(|| Point::new(first_coord.0, first_coord.1));
            Geometry::Point(centroid)
        }
    })
}

/// What a table gets for a way; see [`way_geometry`].
#[derive(Debug, PartialEq)]
pub enum WayGeometry {
    /// The geometry to write.
    Written(Geometry<f64>),
    /// Nothing is written because the way has missing nodes and the policy
    /// ([`MissingNodePolicy::Drop`] or [`MissingNodePolicy::DropAreas`])
    /// withholds it from this table; this is what
    /// [`MissingNodePolicy::Shorten`] would have written.
    Withheld(Geometry<f64>),
    /// Nothing is written under any policy.
    Nothing,
}

/// The geometry of a way for one table, from the way's node references
/// `refs` and the coordinates found for them (in order, the missing ones
/// left out).
///
/// With every node found this is [`build_way_geometry`], or nothing for a
/// way of fewer than two nodes. With nodes missing:
///
/// - [`MissingNodePolicy::Shorten`] builds the same from the coordinates that
///   remain: nothing when fewer than two remain, and nothing when what
///   remains is a kind of way (open or closed, judged by its first and last
///   remaining coordinate) that the table does not take.
/// - [`MissingNodePolicy::Drop`] writes nothing, whatever remains.
/// - [`MissingNodePolicy::DropAreas`] writes nothing when the way is closed
///   and the table does not take closed ways as lines, and is `Shorten`
///   otherwise. Exactly: the way is withheld from this table when
///   (a) its original `refs` are closed (first ref equal to the last, at
///   least 4 refs) or what remains of it is closed (first remaining
///   coordinate equal to the last), and (b) the table's `closed_way` is not
///   `linestring` (it is `polygon`, `centroid` or `false`). So no polygon
///   and no closed-way centroid is ever built from a way with a missing
///   node, and a ring that lost its closing node is not passed to the
///   table's `way:` rule as a line. An open way whose remainder is open, and
///   any way in a table with `closed_way: linestring`, are shortened.
pub fn way_geometry(
    policy: MissingNodePolicy,
    geometry_cfg: &crate::config::GeometryConfig,
    refs: &[i64],
    coords: Vec<(f64, f64)>,
) -> WayGeometry {
    let complete = coords.len() >= refs.len();
    let closed = (refs.len() >= 4 && refs.first() == refs.last())
        || (coords.len() >= 2 && coords.first() == coords.last());
    let geometry = match coords.first() {
        Some(&first_coord) if coords.len() >= 2 => {
            build_way_geometry(geometry_cfg, LineString::from(coords), first_coord)
        }
        _ => None,
    };
    let Some(geometry) = geometry else {
        return WayGeometry::Nothing;
    };
    let withheld = !complete
        && match policy {
            MissingNodePolicy::Shorten => false,
            MissingNodePolicy::Drop => true,
            MissingNodePolicy::DropAreas => {
                closed
                    && !matches!(
                        geometry_cfg.closed_way,
                        crate::config::ClosedWaySetting::Enabled(ClosedWayMode::Linestring)
                    )
            }
        };
    if withheld {
        WayGeometry::Withheld(geometry)
    } else {
        WayGeometry::Written(geometry)
    }
}

/// Assemble a multipolygon geometry from an OSM relation.
///
/// Collects outer and inner member ways, resolves their node references to
/// coordinates, joins way segments end-to-end into closed rings, and produces
/// a Polygon or MultiPolygon.
fn build_relation_geometry(
    rel: &osmpbf::Relation<'_>,
    nodes: &mut NodeLookup<'_>,
    way_store: &WayStore,
) -> Result<Geometry<f64>, crate::multipolygon::Problem> {
    // The refs of the member ways, one after the other, and where each
    // way's are; `None` for a way that is not in the store.
    let mut refs: Vec<i64> = Vec::new();
    let spans: Vec<_> = rel
        .members()
        .filter(|member| member.member_type == RelMemberType::Way)
        .map(|member| {
            let start = refs.len();
            let found = way_store.read_into(member.member_id, &mut refs);
            (member, found.then_some(start..refs.len()))
        })
        .collect();
    let members: Vec<_> = spans
        .into_iter()
        .map(|(member, span)| crate::multipolygon::WayMember {
            way_id: member.member_id,
            role: member.role().unwrap_or(""),
            nodes: span.map(|span| &refs[span]),
        })
        .collect();
    let assembled = crate::multipolygon::assemble(&members, &mut |id| {
        u64::try_from(id).ok().and_then(|id| nodes.get(id))
    })?;
    let mut polygons = assembled.into_geo();
    // Preserve the existing output type for single-outer relations.
    if polygons.0.len() == 1 {
        polygons
            .0
            .pop()
            .map(Geometry::Polygon)
            .ok_or(crate::multipolygon::Problem::NoOuter)
    } else {
        Ok(Geometry::MultiPolygon(polygons))
    }
}

pub fn process_block_collect(
    block: PrimitiveBlock,
    config: &CompiledConfig,
    runtime: &RuntimeConfig,
    node_store: &NodeStoreReader,
    way_store: &WayStore,
    metadata_availability: Option<&MetadataAvailability>,
    relation_failures: &Mutex<BTreeMap<&'static str, u64>>,
) -> Result<Vec<(TableName, FeatureRow)>> {
    if skip_ruled_out_block(&block, config, metadata_availability) {
        return Ok(Vec::new());
    }
    process_elements(
        block.elements(),
        config,
        runtime,
        node_store,
        way_store,
        metadata_availability,
        relation_failures,
    )
}

/// True when the block prefilter rules the block out of extraction; the
/// block is then accounted for and no element of it needs processing.
fn skip_ruled_out_block(
    block: &PrimitiveBlock,
    config: &CompiledConfig,
    metadata_availability: Option<&MetadataAvailability>,
) -> bool {
    let ruled_out = config
        .block_prefilter
        .rules_out(block, PrefilterScope::Extraction);
    if ruled_out {
        observe_skipped_block(
            block,
            config,
            metadata_availability,
            ObservedElements {
                nodes: true,
                ways: true,
                relations: true,
            },
        );
    }
    ruled_out
}

/// A way as extraction reads it, whichever way its block was decoded.
trait WayElement<'b> {
    type Tags: Iterator<Item = (&'b str, &'b str)>;

    fn id(&self) -> i64;
    fn tags(&self) -> Self::Tags;
    /// The node refs; `buffer` is scratch space they may be decoded into.
    fn refs<'s>(&'s self, buffer: &'s mut Vec<i64>) -> &'s [i64];
    fn metadata(&self) -> MetadataFields<'b>;
}

impl<'b> WayElement<'b> for osmpbf::Way<'b> {
    type Tags = osmpbf::TagIter<'b>;

    fn id(&self) -> i64 {
        osmpbf::Way::id(self)
    }

    fn tags(&self) -> Self::Tags {
        osmpbf::Way::tags(self)
    }

    fn refs<'s>(&'s self, buffer: &'s mut Vec<i64>) -> &'s [i64] {
        buffer.clear();
        buffer.extend(osmpbf::Way::refs(self));
        buffer
    }

    fn metadata(&self) -> MetadataFields<'b> {
        build_metadata_from_info(osmpbf::Way::id(self), ElementType::Way, &self.info())
    }
}

impl<'b> WayElement<'b> for BorrowedWay<'b> {
    type Tags = way_block::BorrowedTags<'b>;

    fn id(&self) -> i64 {
        BorrowedWay::id(self)
    }

    fn tags(&self) -> Self::Tags {
        BorrowedWay::tags(self)
    }

    fn refs<'s>(&'s self, _buffer: &'s mut Vec<i64>) -> &'s [i64] {
        BorrowedWay::refs(self)
    }

    fn metadata(&self) -> MetadataFields<'b> {
        BorrowedWay::metadata(self)
    }
}

/// The name of every table for the rows of one block, in the order of
/// `config.tables.values()`: copies made once per block. A row refers to
/// the name of its table; if every row referred to the table's own name,
/// all worker threads would count references on the same memory for every
/// row they build and encode.
fn block_table_names(config: &CompiledConfig) -> Vec<TableName> {
    config
        .tables
        .values()
        .map(|table| TableName::from(&*table.name))
        .collect()
}

/// What decides the rows of a way, the same for every way of a call.
#[derive(Clone, Copy)]
struct WayRules<'a> {
    config: &'a CompiledConfig,
    /// [`block_table_names`] for `config`.
    table_names: &'a [TableName],
    runtime: &'a RuntimeConfig,
    metadata_availability: Option<&'a MetadataObservations>,
    /// [`untagged_ways_may_match`] for `config`.
    untagged_may_match: bool,
}

/// What processing the ways of a block reuses and accumulates.
struct WayWork<'n> {
    /// Consecutive refs are mostly neighbours in the node cache.
    nodes: NodeLookup<'n>,
    /// The node refs of the way at hand; one buffer for every way.
    refs: Vec<i64>,
    /// Counted per block, added to the run totals once at the end.
    missing_nodes: MissingNodeCounts,
}

/// Append the rows of one way: one per way-processing table that selects it
/// and writes its geometry.
fn process_way<'b, W: WayElement<'b>>(
    way: &W,
    rules: &WayRules<'_>,
    tag_buffer: &mut TagBuffer<'b>,
    work: &mut WayWork<'_>,
    rows: &mut Vec<(TableName, FeatureRow)>,
) {
    let WayRules {
        config,
        table_names,
        runtime,
        metadata_availability,
        untagged_may_match,
    } = *rules;
    let WayWork {
        nodes,
        refs: ref_buffer,
        missing_nodes,
    } = work;
    let tag_map = ElementTags::read(tag_buffer, way.tags());
    if tag_map.is_empty() && !untagged_may_match {
        return;
    }
    let mut metadata: Option<MetadataFields> = None;
    let mut missing_nodes_counted = false;
    let mut drop_counted = false;

    for (table, table_name) in config.tables.values().zip(table_names) {
        if !table.geometry.processes_ways() {
            continue;
        }

        let matches_filter = if table.filter_uses_metadata {
            let metadata_ref =
                get_or_insert_observed_metadata(&mut metadata, metadata_availability, || {
                    way.metadata()
                });
            table_filter_matches(table, &tag_map, Some(metadata_ref))
        } else {
            table_filter_matches(table, &tag_map, None)
        };

        if !matches_filter {
            continue;
        }

        let refs = way.refs(ref_buffer);
        let ref_count = refs.len();
        // Sized for the usual case, every node found.
        let mut coords: Vec<(f64, f64)> = Vec::with_capacity(ref_count);
        coords.extend(refs.iter().filter_map(|&id| nodes.get(id as u64)));

        if coords.len() < ref_count {
            static MISSING_NODE_WARNINGS: AtomicU64 = AtomicU64::new(0);
            let count = MISSING_NODE_WARNINGS.fetch_add(1, Ordering::Relaxed);
            let missing = ref_count - coords.len();
            // Once per way, however many tables selected it.
            if !missing_nodes_counted {
                missing_nodes_counted = true;
                missing_nodes.ways_with_missing_nodes += 1;
                missing_nodes.missing_node_refs += missing as u64;
            }
            if count < 5 {
                tracing::warn!(
                    "Way {} has {}/{} missing node references",
                    way.id(),
                    missing,
                    ref_count
                );
            } else if count == 5 {
                tracing::warn!(
                    "Way {} has {}/{} missing node references (suppressing further warnings)",
                    way.id(),
                    missing,
                    ref_count
                );
            }
        }
        let geometry =
            match way_geometry(runtime.missing_node_policy, &table.geometry, refs, coords) {
                WayGeometry::Written(geometry)
                    if geometry_intersects_bbox(&geometry, runtime.bbox) =>
                {
                    geometry
                }
                WayGeometry::Withheld(geometry) => {
                    // Once per way, however many tables selected it.
                    if !drop_counted && geometry_intersects_bbox(&geometry, runtime.bbox) {
                        drop_counted = true;
                        missing_nodes.ways_dropped_missing_nodes += 1;
                    }
                    continue;
                }
                _ => continue,
            };
        let row_metadata = if columns_need_metadata(&table.columns) {
            let metadata_ref =
                get_or_insert_observed_metadata(&mut metadata, metadata_availability, || {
                    way.metadata()
                });
            Some(metadata_ref)
        } else {
            None
        };
        let row = build_row(
            geometry,
            &tag_map,
            &table.columns,
            runtime,
            row_metadata,
            Some(refs),
            config,
        );
        rows.push((table_name.clone(), row));
    }
}

/// [`process_block_collect`] for a block of ways read without `osmpbf`.
pub fn process_way_block_collect(
    block: &WayBlock,
    config: &CompiledConfig,
    runtime: &RuntimeConfig,
    node_store: &NodeStoreReader,
    metadata_availability: Option<&MetadataAvailability>,
) -> Result<Vec<(TableName, FeatureRow)>> {
    if config
        .block_prefilter
        .rules_out_table(block.string_table(), PrefilterScope::Extraction)
    {
        observe_skipped_ways(block, config, metadata_availability);
        return Ok(Vec::new());
    }
    let mut rows = Vec::new();
    let table_names = block_table_names(config);
    // Counted per call and added once, not per element on shared counters.
    let metadata_observations = metadata_availability.map(|_| MetadataObservations::default());
    let rules = WayRules {
        config,
        table_names: &table_names,
        runtime,
        metadata_availability: metadata_observations.as_ref(),
        untagged_may_match: untagged_ways_may_match(config),
    };
    let mut tag_buffer = TagBuffer::new();
    let mut work = WayWork {
        nodes: node_store.lookup(),
        refs: Vec::new(),
        missing_nodes: MissingNodeCounts::default(),
    };
    for way in block.ways() {
        process_way(&way, &rules, &mut tag_buffer, &mut work, &mut rows);
    }
    if let (Some(totals), Some(observations)) = (metadata_availability, &metadata_observations) {
        totals.record_all(observations);
    }
    runtime.missing_nodes.add(work.missing_nodes);
    Ok(rows)
}

/// [`observe_skipped_block`] for a block of ways read without `osmpbf`, in
/// extraction: the metadata of every way is observed while some
/// way-processing table's filter uses metadata.
fn observe_skipped_ways(
    block: &WayBlock,
    config: &CompiledConfig,
    metadata_availability: Option<&MetadataAvailability>,
) {
    let Some(availability) = metadata_availability else {
        return;
    };
    if availability.is_saturated() {
        return;
    }
    if !config
        .tables
        .values()
        .any(|table| table.filter_uses_metadata && table.geometry.processes_ways())
    {
        return;
    }
    let observations = MetadataObservations::default();
    for way in block.ways() {
        observations.observe(Some(&way.metadata()));
    }
    availability.record_all(&observations);
}

/// The rows of `elements`, which are all or some of the elements of a block
/// that the block prefilter did not rule out, in their order.
fn process_elements<'a>(
    elements: impl Iterator<Item = Element<'a>>,
    config: &CompiledConfig,
    runtime: &RuntimeConfig,
    node_store: &NodeStoreReader,
    way_store: &WayStore,
    metadata_availability: Option<&MetadataAvailability>,
    relation_failures: &Mutex<BTreeMap<&'static str, u64>>,
) -> Result<Vec<(TableName, FeatureRow)>> {
    let mut rows = Vec::new();
    let table_names = block_table_names(config);
    // Counted per call and added once, not per element on shared counters.
    let metadata_totals = metadata_availability;
    let metadata_observations = metadata_totals.map(|_| MetadataObservations::default());
    let metadata_availability = metadata_observations.as_ref();
    // Untagged elements (most nodes) are skipped outright unless some table
    // could select one.
    let untagged_nodes_may_match = config
        .tables
        .values()
        .any(|table| table.geometry.node && table.may_match_untagged);
    let ways = WayRules {
        config,
        table_names: &table_names,
        runtime,
        metadata_availability,
        untagged_may_match: untagged_ways_may_match(config),
    };
    let mut tag_buffer = TagBuffer::new();
    let mut work = WayWork {
        nodes: node_store.lookup(),
        refs: Vec::new(),
        missing_nodes: MissingNodeCounts::default(),
    };

    for element in elements {
        match element {
            Element::Node(node) => {
                let tag_map = ElementTags::read(&mut tag_buffer, node.tags());
                if tag_map.is_empty() && !untagged_nodes_may_match {
                    continue;
                }
                let mut metadata: Option<MetadataFields> = None;

                // Evaluate ALL table filters
                for (table, table_name) in config.tables.values().zip(&table_names) {
                    if !table.geometry.node {
                        continue;
                    }

                    let matches_filter = if table.filter_uses_metadata {
                        let metadata_ref = get_or_insert_observed_metadata(
                            &mut metadata,
                            metadata_availability,
                            || build_metadata_from_info(node.id(), ElementType::Node, &node.info()),
                        );
                        table_filter_matches(table, &tag_map, Some(metadata_ref))
                    } else {
                        table_filter_matches(table, &tag_map, None)
                    };

                    if matches_filter {
                        let geometry = Geometry::Point(Point::new(
                            nanodegrees_to_degrees(node.nano_lon()),
                            nanodegrees_to_degrees(node.nano_lat()),
                        ));
                        if geometry_intersects_bbox(&geometry, runtime.bbox) {
                            let row_metadata = if columns_need_metadata(&table.columns) {
                                let metadata_ref = get_or_insert_observed_metadata(
                                    &mut metadata,
                                    metadata_availability,
                                    || {
                                        build_metadata_from_info(
                                            node.id(),
                                            ElementType::Node,
                                            &node.info(),
                                        )
                                    },
                                );
                                Some(metadata_ref)
                            } else {
                                None
                            };
                            let row = build_row(
                                geometry,
                                &tag_map,
                                &table.columns,
                                runtime,
                                row_metadata,
                                None,
                                config,
                            );
                            rows.push((table_name.clone(), row));
                        }
                    }
                }
            }
            Element::DenseNode(node) => {
                let tag_map = ElementTags::read(&mut tag_buffer, node.tags());
                if tag_map.is_empty() && !untagged_nodes_may_match {
                    continue;
                }
                let mut metadata: Option<MetadataFields> = None;
                let mut metadata_loaded = false;

                for (table, table_name) in config.tables.values().zip(&table_names) {
                    if !table.geometry.node {
                        continue;
                    }

                    let matches_filter = if table.filter_uses_metadata {
                        if !metadata_loaded {
                            metadata = node
                                .info()
                                .map(|info| build_metadata_from_dense_info(node.id(), info));
                            observe_metadata(metadata_availability, metadata.as_ref());
                            metadata_loaded = true;
                        }
                        table_filter_matches(table, &tag_map, metadata.as_ref())
                    } else {
                        table_filter_matches(table, &tag_map, None)
                    };

                    if matches_filter {
                        let geometry = Geometry::Point(Point::new(
                            nanodegrees_to_degrees(node.nano_lon()),
                            nanodegrees_to_degrees(node.nano_lat()),
                        ));
                        if geometry_intersects_bbox(&geometry, runtime.bbox) {
                            let row_metadata = if columns_need_metadata(&table.columns) {
                                if !metadata_loaded {
                                    metadata = node.info().map(|info| {
                                        build_metadata_from_dense_info(node.id(), info)
                                    });
                                    observe_metadata(metadata_availability, metadata.as_ref());
                                    metadata_loaded = true;
                                }
                                metadata.as_ref()
                            } else {
                                None
                            };
                            let row = build_row(
                                geometry,
                                &tag_map,
                                &table.columns,
                                runtime,
                                row_metadata,
                                None,
                                config,
                            );
                            rows.push((table_name.clone(), row));
                        }
                    }
                }
            }
            Element::Way(way) => {
                process_way(&way, &ways, &mut tag_buffer, &mut work, &mut rows);
            }
            Element::Relation(rel) => {
                let tag_map = ElementTags::read(&mut tag_buffer, rel.tags());
                let mut metadata = None;
                let tables = selecting_relation_tables(
                    &rel,
                    &tag_map,
                    config,
                    &mut metadata,
                    metadata_availability,
                );
                if tables.is_empty() {
                    continue;
                }
                // Assemble once per relation, then emit one row per selecting table.
                let geometry = match build_relation_geometry(&rel, &mut work.nodes, way_store) {
                    Ok(geometry) => geometry,
                    Err(problem) => {
                        tracing::debug!("Relation {} not assembled: {}", rel.id(), problem);
                        let mut failures = relation_failures.lock().map_err(|e| {
                            anyhow::anyhow!("Relation statistics lock poisoned: {e}")
                        })?;
                        *failures.entry(problem.kind()).or_default() += 1;
                        continue;
                    }
                };
                if !geometry_intersects_bbox(&geometry, runtime.bbox) {
                    continue;
                }
                let member_ids: Vec<i64> = rel.members().map(|m| m.member_id).collect();
                // The last table takes the geometry and the member list;
                // only a relation selected by several tables is copied.
                let mut shared = Some((geometry, member_ids));
                let last_table = tables.len() - 1;
                for (position, (_, table)) in tables.into_iter().enumerate() {
                    let owned = if position == last_table {
                        shared.take()
                    } else {
                        shared.clone()
                    };
                    let Some((geometry, member_ids)) = owned else {
                        break;
                    };
                    let row_metadata = if columns_need_metadata(&table.columns) {
                        Some(get_or_insert_observed_metadata(
                            &mut metadata,
                            metadata_availability,
                            || {
                                build_metadata_from_info(
                                    rel.id(),
                                    ElementType::Relation,
                                    &rel.info(),
                                )
                            },
                        ))
                    } else {
                        None
                    };
                    let row = build_row(
                        geometry,
                        &tag_map,
                        &table.columns,
                        runtime,
                        row_metadata,
                        Some(&member_ids),
                        config,
                    );
                    // Relations are few: the table's own name will do.
                    rows.push((table.name.clone(), row));
                }
            }
        }
    }

    if let (Some(totals), Some(observations)) = (metadata_totals, metadata_observations.as_ref()) {
        totals.record_all(observations);
    }
    runtime.missing_nodes.add(work.missing_nodes);
    Ok(rows)
}

pub fn process_block_nodes_only_collect(
    block: PrimitiveBlock,
    config: &CompiledConfig,
    runtime: &RuntimeConfig,
    metadata_availability: Option<&MetadataAvailability>,
) -> Result<Vec<(TableName, FeatureRow)>> {
    if config
        .block_prefilter
        .rules_out(&block, PrefilterScope::Extraction)
    {
        observe_skipped_block(
            &block,
            config,
            metadata_availability,
            ObservedElements {
                nodes: true,
                ways: false,
                relations: false,
            },
        );
        return Ok(Vec::new());
    }

    let mut rows = Vec::new();
    let table_names = block_table_names(config);
    // Counted per block and added once, not per element on shared counters.
    let metadata_totals = metadata_availability;
    let metadata_observations = metadata_totals.map(|_| MetadataObservations::default());
    let metadata_availability = metadata_observations.as_ref();
    // Untagged nodes (most of them) are skipped outright unless some table
    // could select one.
    let untagged_nodes_may_match = config
        .tables
        .values()
        .any(|table| table.geometry.node && table.may_match_untagged);
    let mut tag_buffer = TagBuffer::new();

    for element in block.elements() {
        match element {
            Element::Node(node) => {
                let tag_map = ElementTags::read(&mut tag_buffer, node.tags());
                if tag_map.is_empty() && !untagged_nodes_may_match {
                    continue;
                }
                let mut metadata: Option<MetadataFields> = None;

                for (table, table_name) in config.tables.values().zip(&table_names) {
                    if !table.geometry.node {
                        continue;
                    }

                    let matches_filter = if table.filter_uses_metadata {
                        let metadata_ref = get_or_insert_observed_metadata(
                            &mut metadata,
                            metadata_availability,
                            || build_metadata_from_info(node.id(), ElementType::Node, &node.info()),
                        );
                        table_filter_matches(table, &tag_map, Some(metadata_ref))
                    } else {
                        table_filter_matches(table, &tag_map, None)
                    };

                    if matches_filter {
                        let geometry = Geometry::Point(Point::new(
                            nanodegrees_to_degrees(node.nano_lon()),
                            nanodegrees_to_degrees(node.nano_lat()),
                        ));
                        if geometry_intersects_bbox(&geometry, runtime.bbox) {
                            let row_metadata = if columns_need_metadata(&table.columns) {
                                let metadata_ref = get_or_insert_observed_metadata(
                                    &mut metadata,
                                    metadata_availability,
                                    || {
                                        build_metadata_from_info(
                                            node.id(),
                                            ElementType::Node,
                                            &node.info(),
                                        )
                                    },
                                );
                                Some(metadata_ref)
                            } else {
                                None
                            };
                            let row = build_row(
                                geometry,
                                &tag_map,
                                &table.columns,
                                runtime,
                                row_metadata,
                                None,
                                config,
                            );
                            rows.push((table_name.clone(), row));
                        }
                    }
                }
            }
            Element::DenseNode(node) => {
                let tag_map = ElementTags::read(&mut tag_buffer, node.tags());
                if tag_map.is_empty() && !untagged_nodes_may_match {
                    continue;
                }
                let mut metadata: Option<MetadataFields> = None;
                let mut metadata_loaded = false;

                for (table, table_name) in config.tables.values().zip(&table_names) {
                    if !table.geometry.node {
                        continue;
                    }

                    let matches_filter = if table.filter_uses_metadata {
                        if !metadata_loaded {
                            metadata = node
                                .info()
                                .map(|info| build_metadata_from_dense_info(node.id(), info));
                            observe_metadata(metadata_availability, metadata.as_ref());
                            metadata_loaded = true;
                        }
                        table_filter_matches(table, &tag_map, metadata.as_ref())
                    } else {
                        table_filter_matches(table, &tag_map, None)
                    };

                    if matches_filter {
                        let geometry = Geometry::Point(Point::new(
                            nanodegrees_to_degrees(node.nano_lon()),
                            nanodegrees_to_degrees(node.nano_lat()),
                        ));
                        if geometry_intersects_bbox(&geometry, runtime.bbox) {
                            let row_metadata = if columns_need_metadata(&table.columns) {
                                if !metadata_loaded {
                                    metadata = node.info().map(|info| {
                                        build_metadata_from_dense_info(node.id(), info)
                                    });
                                    observe_metadata(metadata_availability, metadata.as_ref());
                                    metadata_loaded = true;
                                }
                                metadata.as_ref()
                            } else {
                                None
                            };
                            let row = build_row(
                                geometry,
                                &tag_map,
                                &table.columns,
                                runtime,
                                row_metadata,
                                None,
                                config,
                            );
                            rows.push((table_name.clone(), row));
                        }
                    }
                }
            }
            _ => {}
        }
    }

    if let (Some(totals), Some(observations)) = (metadata_totals, metadata_observations.as_ref()) {
        totals.record_all(observations);
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::CompiledTable;
    use crate::sinks::ColumnType;
    use geo::algorithm::winding_order::Winding;

    #[test]
    fn polygon_exterior_is_ccw_regardless_of_input_winding() {
        let geometry_cfg = crate::config::GeometryConfig {
            way: crate::config::WaySetting::Disabled,
            closed_way: crate::config::ClosedWaySetting::Enabled(ClosedWayMode::Polygon),
            node: false,
            relation: false,
        };

        // CW input: (0,0) -> (0,1) -> (1,1) -> (1,0) -> (0,0)
        let cw_coords: Vec<(f64, f64)> =
            vec![(0.0, 0.0), (0.0, 1.0), (1.0, 1.0), (1.0, 0.0), (0.0, 0.0)];
        let first = cw_coords[0];
        let cw_ring = LineString::from(cw_coords);
        assert!(cw_ring.is_cw(), "precondition: input should be CW");

        let geometry = build_way_geometry(&geometry_cfg, cw_ring, first).unwrap();
        let Geometry::Polygon(poly) = geometry else {
            panic!("expected polygon");
        };
        assert!(
            poly.exterior().is_ccw(),
            "polygon exterior must be CCW per RFC 7946"
        );

        // CCW input should stay CCW
        let ccw_coords: Vec<(f64, f64)> =
            vec![(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 1.0), (0.0, 0.0)];
        let first = ccw_coords[0];
        let ccw_ring = LineString::from(ccw_coords);
        assert!(ccw_ring.is_ccw(), "precondition: input should be CCW");

        let geometry = build_way_geometry(&geometry_cfg, ccw_ring, first).unwrap();
        let Geometry::Polygon(poly) = geometry else {
            panic!("expected polygon");
        };
        assert!(poly.exterior().is_ccw(), "polygon exterior must remain CCW");
    }

    #[test]
    fn closed_way_can_be_linestring() {
        let geometry_cfg = crate::config::GeometryConfig {
            way: crate::config::WaySetting::Enabled(WayGeometryMode::Linestring),
            closed_way: crate::config::ClosedWaySetting::Enabled(ClosedWayMode::Linestring),
            node: true,
            relation: false,
        };
        let coords: Vec<(f64, f64)> = vec![(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 0.0)];
        let first_coord = coords[0];
        let line_string = LineString::from(coords);
        let geometry = build_way_geometry(&geometry_cfg, line_string, first_coord);
        assert!(matches!(geometry, Some(Geometry::LineString(_))));
    }

    #[test]
    fn closed_way_polygon_with_disabled_open_way_emits_polygon() {
        // Regression for issue #1: way: false must not suppress closed-way polygons.
        let geometry_cfg = crate::config::GeometryConfig {
            way: crate::config::WaySetting::Disabled,
            closed_way: crate::config::ClosedWaySetting::Enabled(ClosedWayMode::Polygon),
            node: false,
            relation: false,
        };
        let coords: Vec<(f64, f64)> = vec![(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 0.0)];
        let closed = LineString::from(coords.clone());
        assert!(matches!(
            build_way_geometry(&geometry_cfg, closed, coords[0]),
            Some(Geometry::Polygon(_))
        ));

        // Open way is still dropped because way is disabled.
        let open_coords: Vec<(f64, f64)> = vec![(0.0, 0.0), (1.0, 0.0), (2.0, 1.0)];
        let first_open = open_coords[0];
        let open = LineString::from(open_coords);
        assert!(build_way_geometry(&geometry_cfg, open, first_open).is_none());
    }

    #[test]
    fn disabled_closed_way_drops_closed_ways() {
        let geometry_cfg = crate::config::GeometryConfig {
            way: crate::config::WaySetting::Enabled(WayGeometryMode::Linestring),
            closed_way: crate::config::ClosedWaySetting::Disabled,
            node: false,
            relation: false,
        };
        let coords: Vec<(f64, f64)> = vec![(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 0.0)];
        let closed = LineString::from(coords.clone());
        assert!(build_way_geometry(&geometry_cfg, closed, coords[0]).is_none());
    }

    #[test]
    fn open_way_centroid_uses_line_centroid() {
        let geometry_cfg = crate::config::GeometryConfig {
            way: crate::config::WaySetting::Enabled(WayGeometryMode::Centroid),
            closed_way: crate::config::ClosedWaySetting::Disabled,
            node: false,
            relation: false,
        };
        let coords: Vec<(f64, f64)> = vec![(0.0, 0.0), (2.0, 0.0), (2.0, 2.0)];
        let first_coord = coords[0];
        let open = LineString::from(coords);

        let geometry = build_way_geometry(&geometry_cfg, open, first_coord);
        let Some(Geometry::Point(point)) = geometry else {
            panic!("expected open way centroid point");
        };

        assert!((point.x() - 1.5).abs() < f64::EPSILON);
        assert!((point.y() - 0.5).abs() < f64::EPSILON);
    }

    #[test]
    fn meta_columns_populate_feature_row() {
        let columns = vec![CompiledColumn {
            name: "timestamp".to_string(),
            source: ColumnSource::Meta("timestamp".to_string()),
            col_type: ColumnType::String,
        }];
        let metadata = MetadataFields {
            id: 1,
            element_type: ElementType::Node,
            visible: Some(true),
            version: Some(1),
            changeset: Some(2),
            timestamp_millis: Some(1_704_067_200_000),
            uid: Some(3),
            user: Some("tester"),
        };
        let mut tables = HashMap::new();
        tables.insert(
            "test".to_string(),
            CompiledTable::new(
                "test".to_string(),
                crate::dsl::FilterAst::True,
                Vec::new(),
                crate::config::GeometryConfig::default(),
            ),
        );
        let config = CompiledConfig {
            tables,
            mappings: HashMap::new(),
            block_prefilter: BlockPrefilter::default(),
        };
        let row = build_feature_row(
            Geometry::Point(Point::new(0.0, 0.0)),
            &HashMap::new(),
            &columns,
            &RuntimeConfig::default(),
            Some(&metadata),
            None,
            &config,
        );
        assert!(matches!(
            named(&columns, &row).get("timestamp"),
            Some(ColumnValue::String(value)) if value == "2024-01-01T00:00:00Z"
        ));
    }

    #[test]
    fn meta_column_with_integer_type_produces_typed_value() {
        let columns = vec![CompiledColumn {
            name: "version".to_string(),
            source: ColumnSource::Meta("version".to_string()),
            col_type: ColumnType::Integer,
        }];
        let metadata = MetadataFields {
            id: 1,
            element_type: ElementType::Node,
            visible: Some(true),
            version: Some(7),
            changeset: Some(2),
            timestamp_millis: Some(1_704_067_200_000),
            uid: Some(3),
            user: Some("tester"),
        };
        let mut tables = HashMap::new();
        tables.insert(
            "test".to_string(),
            CompiledTable::new(
                "test".to_string(),
                crate::dsl::FilterAst::True,
                Vec::new(),
                crate::config::GeometryConfig::default(),
            ),
        );
        let config = CompiledConfig {
            tables,
            mappings: HashMap::new(),
            block_prefilter: BlockPrefilter::default(),
        };
        let row = build_feature_row(
            Geometry::Point(Point::new(0.0, 0.0)),
            &HashMap::new(),
            &columns,
            &RuntimeConfig::default(),
            Some(&metadata),
            None,
            &config,
        );
        assert!(matches!(
            named(&columns, &row).get("version"),
            Some(ColumnValue::Integer(7))
        ));
    }

    /// A table that takes open ways as lines and closed ways as polygons.
    fn lines_and_polygons() -> crate::config::GeometryConfig {
        crate::config::GeometryConfig {
            way: crate::config::WaySetting::Enabled(WayGeometryMode::Linestring),
            closed_way: crate::config::ClosedWaySetting::Enabled(ClosedWayMode::Polygon),
            node: false,
            relation: false,
        }
    }

    /// The same table, taking closed ways as `closed_way` says.
    fn with_closed_way(
        closed_way: crate::config::ClosedWaySetting,
    ) -> crate::config::GeometryConfig {
        crate::config::GeometryConfig {
            closed_way,
            ..lines_and_polygons()
        }
    }

    /// What each policy makes of a way with node references `refs` of which
    /// `coords` were found: (shorten, drop, drop-areas).
    fn under_each_policy(
        geometry_cfg: &crate::config::GeometryConfig,
        refs: &[i64],
        coords: &[(f64, f64)],
    ) -> (WayGeometry, WayGeometry, WayGeometry) {
        let run = |policy| way_geometry(policy, geometry_cfg, refs, coords.to_vec());
        (
            run(MissingNodePolicy::Shorten),
            run(MissingNodePolicy::Drop),
            run(MissingNodePolicy::DropAreas),
        )
    }

    // Nodes 1, 2, 3, 4 are at A, B, C, D; the tests say which are missing.
    const A: (f64, f64) = (0.0, 0.0);
    const B: (f64, f64) = (1.0, 0.0);
    const C: (f64, f64) = (1.0, 1.0);
    const D: (f64, f64) = (0.0, 1.0);
    /// The square A, B, C, D, A.
    const SQUARE: &[i64] = &[1, 2, 3, 4, 1];

    #[test]
    fn a_complete_way_is_written_under_every_policy() {
        let line = Geometry::LineString(LineString::from(vec![A, B, C]));
        let (shorten, drop, drop_areas) =
            under_each_policy(&lines_and_polygons(), &[1, 2, 3], &[A, B, C]);
        assert_eq!(shorten, WayGeometry::Written(line.clone()));
        assert_eq!(drop, WayGeometry::Written(line.clone()));
        assert_eq!(drop_areas, WayGeometry::Written(line));

        let (shorten, drop, drop_areas) =
            under_each_policy(&lines_and_polygons(), SQUARE, &[A, B, C, D, A]);
        assert!(matches!(
            shorten,
            WayGeometry::Written(Geometry::Polygon(_))
        ));
        assert_eq!(drop, shorten);
        assert_eq!(drop_areas, shorten);

        // A way of one node, all of them found: nothing, and not "withheld".
        let (shorten, drop, drop_areas) = under_each_policy(&lines_and_polygons(), &[1], &[A]);
        assert_eq!(
            (shorten, drop, drop_areas),
            (
                WayGeometry::Nothing,
                WayGeometry::Nothing,
                WayGeometry::Nothing
            )
        );
    }

    #[test]
    fn an_open_way_with_missing_nodes_is_shortened_or_withheld() {
        // A, B, C, D with C missing: the line jumps from B to D. `drop-areas`
        // shortens it like `shorten`.
        let line = Geometry::LineString(LineString::from(vec![A, B, D]));
        let (shorten, drop, drop_areas) =
            under_each_policy(&lines_and_polygons(), &[1, 2, 3, 4], &[A, B, D]);
        assert_eq!(shorten, WayGeometry::Written(line.clone()));
        assert_eq!(drop, WayGeometry::Withheld(line.clone()));
        assert_eq!(drop_areas, WayGeometry::Written(line));
    }

    #[test]
    fn a_way_with_fewer_than_two_nodes_left_is_written_under_no_policy() {
        for refs in [&[1, 2, 3][..], SQUARE] {
            for coords in [&[A][..], &[]] {
                let (shorten, drop, drop_areas) =
                    under_each_policy(&lines_and_polygons(), refs, coords);
                assert_eq!(
                    (shorten, drop, drop_areas),
                    (
                        WayGeometry::Nothing,
                        WayGeometry::Nothing,
                        WayGeometry::Nothing
                    )
                );
            }
        }
    }

    #[test]
    fn a_closed_way_that_loses_its_closing_node_is_an_open_way_when_shortened() {
        // A, B, C, D, A without A (both ends are the same node): B, C, D.
        // `shorten` hands it to the `way:` rule as a line; `drop-areas`
        // judges the way by its refs, which are closed, and withholds it.
        let line = Geometry::LineString(LineString::from(vec![B, C, D]));
        let (shorten, drop, drop_areas) =
            under_each_policy(&lines_and_polygons(), SQUARE, &[B, C, D]);
        assert_eq!(shorten, WayGeometry::Written(line.clone()));
        assert_eq!(drop, WayGeometry::Withheld(line.clone()));
        assert_eq!(drop_areas, WayGeometry::Withheld(line));

        // A table that takes only closed ways gets nothing from it under any
        // policy.
        let polygons_only = crate::config::GeometryConfig {
            way: crate::config::WaySetting::Disabled,
            ..lines_and_polygons()
        };
        let (shorten, drop, drop_areas) = under_each_policy(&polygons_only, SQUARE, &[B, C, D]);
        assert_eq!(
            (shorten, drop, drop_areas),
            (
                WayGeometry::Nothing,
                WayGeometry::Nothing,
                WayGeometry::Nothing
            )
        );
    }

    #[test]
    fn a_closed_way_that_loses_an_inner_node_is_a_smaller_polygon_when_shortened() {
        use geo::Area;
        // The square A, B, C, D, A without B is still closed: the triangle
        // A, C, D, half the area, written as if it were the building.
        let (shorten, drop, drop_areas) =
            under_each_policy(&lines_and_polygons(), SQUARE, &[A, C, D, A]);
        let WayGeometry::Written(Geometry::Polygon(polygon)) = &shorten else {
            panic!("expected a polygon, got {shorten:?}");
        };
        assert_eq!(polygon.exterior().0.len(), 4);
        assert!((polygon.unsigned_area() - 0.5).abs() < 1e-12);
        assert!(matches!(drop, WayGeometry::Withheld(Geometry::Polygon(_))));
        assert!(matches!(
            drop_areas,
            WayGeometry::Withheld(Geometry::Polygon(_))
        ));

        // Down to A, B, A it is still "closed" and written as a polygon
        // without area.
        let (shorten, _, drop_areas) = under_each_policy(&lines_and_polygons(), SQUARE, &[A, B, A]);
        let WayGeometry::Written(Geometry::Polygon(polygon)) = &shorten else {
            panic!("expected a polygon, got {shorten:?}");
        };
        assert_eq!(polygon.unsigned_area(), 0.0);
        assert!(matches!(drop_areas, WayGeometry::Withheld(_)));
    }

    #[test]
    fn centroids_of_ways_with_missing_nodes_follow_the_policy_too() {
        let centroids = crate::config::GeometryConfig {
            way: crate::config::WaySetting::Enabled(WayGeometryMode::Centroid),
            closed_way: crate::config::ClosedWaySetting::Enabled(ClosedWayMode::Centroid),
            node: false,
            relation: false,
        };
        // Open: the centroid of what is left of A, B, C (B missing). An open
        // way is no area, so `drop-areas` writes it too.
        let (shorten, drop, drop_areas) = under_each_policy(&centroids, &[1, 2, 3], &[A, C]);
        let point = Geometry::Point(Point::new(0.5, 0.5));
        assert_eq!(shorten, WayGeometry::Written(point.clone()));
        assert_eq!(drop, WayGeometry::Withheld(point.clone()));
        assert_eq!(drop_areas, WayGeometry::Written(point));

        // Closed: the centroid of the triangle left of the square, which is
        // not the centroid of the square (0.5, 0.5).
        let (shorten, drop, drop_areas) = under_each_policy(&centroids, SQUARE, &[A, C, D, A]);
        let WayGeometry::Written(Geometry::Point(point)) = &shorten else {
            panic!("expected a point, got {shorten:?}");
        };
        assert!((point.x() - 1.0 / 3.0).abs() < 1e-12 && (point.y() - 2.0 / 3.0).abs() < 1e-12);
        assert!(matches!(drop, WayGeometry::Withheld(Geometry::Point(_))));
        assert!(matches!(
            drop_areas,
            WayGeometry::Withheld(Geometry::Point(_))
        ));

        // Closed, the closing node missing: `shorten` writes the centroid of
        // the line B, C, D by the `way:` rule; `drop-areas` does not.
        let (shorten, drop, drop_areas) = under_each_policy(&centroids, SQUARE, &[B, C, D]);
        assert!(matches!(shorten, WayGeometry::Written(Geometry::Point(_))));
        assert!(matches!(drop, WayGeometry::Withheld(Geometry::Point(_))));
        assert!(matches!(
            drop_areas,
            WayGeometry::Withheld(Geometry::Point(_))
        ));

        // Complete: written under all three.
        let (shorten, drop, drop_areas) = under_each_policy(&centroids, SQUARE, &[A, B, C, D, A]);
        assert_eq!(
            shorten,
            WayGeometry::Written(Geometry::Point(Point::new(0.5, 0.5)))
        );
        assert_eq!(drop, shorten);
        assert_eq!(drop_areas, shorten);
    }

    #[test]
    fn drop_areas_decides_per_table_by_its_closed_way_setting() {
        use crate::config::ClosedWaySetting::{Disabled, Enabled};
        let as_polygon = with_closed_way(Enabled(ClosedWayMode::Polygon));
        let as_centroid = with_closed_way(Enabled(ClosedWayMode::Centroid));
        let as_line = with_closed_way(Enabled(ClosedWayMode::Linestring));
        let not_taken = with_closed_way(Disabled);
        let drop_areas = |table, coords: &[(f64, f64)]| under_each_policy(table, SQUARE, coords).2;

        // The square without B, still closed.
        let ring = Geometry::LineString(LineString::from(vec![A, C, D, A]));
        assert!(matches!(
            drop_areas(&as_polygon, &[A, C, D, A]),
            WayGeometry::Withheld(Geometry::Polygon(_))
        ));
        assert!(matches!(
            drop_areas(&as_centroid, &[A, C, D, A]),
            WayGeometry::Withheld(Geometry::Point(_))
        ));
        // A table that takes closed ways as lines gets the shortened line,
        assert_eq!(
            drop_areas(&as_line, &[A, C, D, A]),
            WayGeometry::Written(ring)
        );
        // and one that takes no closed ways gets nothing, as under `shorten`.
        assert_eq!(drop_areas(&not_taken, &[A, C, D, A]), WayGeometry::Nothing);

        // The square without A, its closing node: an open line B, C, D that
        // every one of these tables would write by its `way: linestring`.
        let rest = Geometry::LineString(LineString::from(vec![B, C, D]));
        for table in [&as_polygon, &as_centroid, &as_line, &not_taken] {
            assert_eq!(
                under_each_policy(table, SQUARE, &[B, C, D]).0,
                WayGeometry::Written(rest.clone())
            );
        }
        assert_eq!(
            drop_areas(&as_polygon, &[B, C, D]),
            WayGeometry::Withheld(rest.clone())
        );
        assert_eq!(
            drop_areas(&as_centroid, &[B, C, D]),
            WayGeometry::Withheld(rest.clone())
        );
        assert_eq!(
            drop_areas(&as_line, &[B, C, D]),
            WayGeometry::Written(rest.clone())
        );
        // `closed_way: false`: the table asked for no closed ways, so it does
        // not get a piece of one as a line either.
        assert_eq!(
            drop_areas(&not_taken, &[B, C, D]),
            WayGeometry::Withheld(rest)
        );
    }

    #[test]
    fn drop_areas_withholds_an_open_way_whose_remainder_is_closed() {
        // A, B, C, D, A and on to a fifth node that is missing: an open way,
        // a line when complete. What remains is the closed square, which
        // `shorten` writes as a polygon; `drop-areas` builds no area from a
        // way with a missing node.
        let refs = &[1, 2, 3, 4, 1, 5];
        let (shorten, drop, drop_areas) =
            under_each_policy(&lines_and_polygons(), refs, &[A, B, C, D, A]);
        assert!(matches!(
            shorten,
            WayGeometry::Written(Geometry::Polygon(_))
        ));
        assert!(matches!(drop, WayGeometry::Withheld(Geometry::Polygon(_))));
        assert!(matches!(
            drop_areas,
            WayGeometry::Withheld(Geometry::Polygon(_))
        ));
        // Taken as a line it is written.
        let as_line = with_closed_way(crate::config::ClosedWaySetting::Enabled(
            ClosedWayMode::Linestring,
        ));
        assert!(matches!(
            under_each_policy(&as_line, refs, &[A, B, C, D, A]).2,
            WayGeometry::Written(Geometry::LineString(_))
        ));
    }

    #[test]
    fn build_way_geometry_returns_none_for_two_point_open_way_when_disabled() {
        let geometry_cfg = crate::config::GeometryConfig {
            way: crate::config::WaySetting::Disabled,
            closed_way: crate::config::ClosedWaySetting::Disabled,
            node: false,
            relation: false,
        };
        let coords: Vec<(f64, f64)> = vec![(0.0, 0.0), (1.0, 1.0)];
        let first_coord = coords[0];
        let line_string = LineString::from(coords);
        assert!(build_way_geometry(&geometry_cfg, line_string, first_coord).is_none());
    }

    #[test]
    fn closed_way_centroid_produces_point() {
        let geometry_cfg = crate::config::GeometryConfig {
            way: crate::config::WaySetting::Disabled,
            closed_way: crate::config::ClosedWaySetting::Enabled(ClosedWayMode::Centroid),
            node: false,
            relation: false,
        };
        let coords: Vec<(f64, f64)> =
            vec![(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 1.0), (0.0, 0.0)];
        let first_coord = coords[0];
        let line_string = LineString::from(coords);
        let geometry = build_way_geometry(&geometry_cfg, line_string, first_coord);
        let Some(Geometry::Point(point)) = geometry else {
            panic!("expected Point geometry from closed way centroid");
        };
        assert!((point.x() - 0.5).abs() < f64::EPSILON);
        assert!((point.y() - 0.5).abs() < f64::EPSILON);
    }

    #[test]
    fn tag_column_with_integer_type_produces_typed_value() {
        let columns = vec![CompiledColumn {
            name: "lanes".to_string(),
            source: ColumnSource::Tag("lanes".to_string()),
            col_type: ColumnType::Integer,
        }];
        let mut tags = HashMap::new();
        tags.insert("lanes".to_string(), "4".to_string());
        let mut tables = HashMap::new();
        tables.insert(
            "test".to_string(),
            CompiledTable::new(
                "test".to_string(),
                crate::dsl::FilterAst::True,
                Vec::new(),
                crate::config::GeometryConfig::default(),
            ),
        );
        let config = CompiledConfig {
            tables,
            mappings: HashMap::new(),
            block_prefilter: BlockPrefilter::default(),
        };
        let row = build_feature_row(
            Geometry::Point(Point::new(0.0, 0.0)),
            &tags,
            &columns,
            &RuntimeConfig::default(),
            None,
            None,
            &config,
        );
        assert!(matches!(
            named(&columns, &row).get("lanes"),
            Some(ColumnValue::Integer(4))
        ));
    }

    #[test]
    fn tag_column_with_float_type_produces_typed_value() {
        let columns = vec![CompiledColumn {
            name: "height".to_string(),
            source: ColumnSource::Tag("height".to_string()),
            col_type: ColumnType::Float,
        }];
        let mut tags = HashMap::new();
        tags.insert("height".to_string(), "12.5".to_string());
        let mut tables = HashMap::new();
        tables.insert(
            "test".to_string(),
            CompiledTable::new(
                "test".to_string(),
                crate::dsl::FilterAst::True,
                Vec::new(),
                crate::config::GeometryConfig::default(),
            ),
        );
        let config = CompiledConfig {
            tables,
            mappings: HashMap::new(),
            block_prefilter: BlockPrefilter::default(),
        };
        let row = build_feature_row(
            Geometry::Point(Point::new(0.0, 0.0)),
            &tags,
            &columns,
            &RuntimeConfig::default(),
            None,
            None,
            &config,
        );
        assert!(matches!(
            named(&columns, &row).get("height"),
            Some(ColumnValue::Float(v)) if (*v - 12.5).abs() < f64::EPSILON
        ));
    }

    #[test]
    fn tag_column_with_integer_type_falls_back_to_string_on_parse_failure() {
        let columns = vec![CompiledColumn {
            name: "lanes".to_string(),
            source: ColumnSource::Tag("lanes".to_string()),
            col_type: ColumnType::Integer,
        }];
        let mut tags = HashMap::new();
        tags.insert("lanes".to_string(), "two".to_string());
        let mut tables = HashMap::new();
        tables.insert(
            "test".to_string(),
            CompiledTable::new(
                "test".to_string(),
                crate::dsl::FilterAst::True,
                Vec::new(),
                crate::config::GeometryConfig::default(),
            ),
        );
        let config = CompiledConfig {
            tables,
            mappings: HashMap::new(),
            block_prefilter: BlockPrefilter::default(),
        };
        let row = build_feature_row(
            Geometry::Point(Point::new(0.0, 0.0)),
            &tags,
            &columns,
            &RuntimeConfig::default(),
            None,
            None,
            &config,
        );
        assert!(matches!(
            named(&columns, &row).get("lanes"),
            Some(ColumnValue::String(v)) if v == "two"
        ));
    }

    #[test]
    fn tag_column_with_missing_tag_produces_no_value() {
        let columns = vec![CompiledColumn {
            name: "lanes".to_string(),
            source: ColumnSource::Tag("lanes".to_string()),
            col_type: ColumnType::Integer,
        }];
        let tags: HashMap<String, String> = HashMap::new();
        let mut tables = HashMap::new();
        tables.insert(
            "test".to_string(),
            CompiledTable::new(
                "test".to_string(),
                crate::dsl::FilterAst::True,
                Vec::new(),
                crate::config::GeometryConfig::default(),
            ),
        );
        let config = CompiledConfig {
            tables,
            mappings: HashMap::new(),
            block_prefilter: BlockPrefilter::default(),
        };
        let row = build_feature_row(
            Geometry::Point(Point::new(0.0, 0.0)),
            &tags,
            &columns,
            &RuntimeConfig::default(),
            None,
            None,
            &config,
        );
        assert!(!named(&columns, &row).contains_key("lanes"));
    }

    /// Columns and extras of a row, in a comparable form.
    fn row_values(row: &FeatureRow) -> (String, String) {
        (
            format!("{:?}", row.columns),
            Value::Object(row.extras.clone()).to_string(),
        )
    }

    /// The values of a row by the names of its columns; a column without a
    /// value has no entry.
    fn named(columns: &[CompiledColumn], row: &FeatureRow) -> HashMap<String, ColumnValue> {
        assert_eq!(columns.len(), row.columns.len(), "one value per column");
        columns
            .iter()
            .zip(&row.columns)
            .filter_map(|(column, value)| Some((column.name.clone(), value.clone()?)))
            .collect()
    }

    #[test]
    fn rows_from_borrowed_tags_are_the_rows_from_the_owned_map() {
        let column = |name: &str, source: ColumnSource, col_type: ColumnType| CompiledColumn {
            name: name.to_string(),
            source,
            col_type,
        };
        let tag = |key: &str| ColumnSource::Tag(key.to_string());
        let meta = |key: &str| ColumnSource::Meta(key.to_string());
        let all_columns = || {
            vec![
                column("name", tag("name"), ColumnType::String),
                column("lanes", tag("lanes"), ColumnType::Integer),
                column("lanes_text", tag("lanes"), ColumnType::String),
                column("width", tag("width"), ColumnType::Float),
                column("layer", tag("layer"), ColumnType::Integer),
                column("absent", tag("absent"), ColumnType::String),
                column("tags", ColumnSource::AllTags, ColumnType::Json),
                column("refs", ColumnSource::Refs, ColumnType::Json),
                column("id", meta("id"), ColumnType::Integer),
                column("id_text", meta("id"), ColumnType::String),
                column("id_float", meta("id"), ColumnType::Float),
                column("version", meta("version"), ColumnType::Integer),
                column("uid", meta("uid"), ColumnType::Integer),
                column("changeset", meta("changeset"), ColumnType::Integer),
                column("timestamp", meta("timestamp"), ColumnType::Integer),
                column("user", meta("user"), ColumnType::Integer),
                column("type", meta("type"), ColumnType::String),
                column("unknown", meta("no_such_field"), ColumnType::Integer),
            ]
        };
        let columns = all_columns();
        // `lanes` is repeated: the last value is the element's.
        let pairs = [
            ("name", "Main Street"),
            ("lanes", "2"),
            ("width", "7.5"),
            ("layer", "upper"),
            ("lanes", "4"),
        ];
        let owned = build_tag_map(pairs.iter().copied());
        let metadata = MetadataFields {
            id: -9_007_199_254_740_993,
            element_type: ElementType::Way,
            visible: Some(true),
            version: Some(3),
            changeset: None,
            timestamp_millis: Some(1_704_067_200_000),
            uid: Some(7),
            user: Some("12"),
        };
        let config = CompiledConfig {
            tables: HashMap::new(),
            mappings: HashMap::new(),
            block_prefilter: BlockPrefilter::default(),
        };
        let refs = vec![5_i64, 6, 5];

        for all_tags in [false, true] {
            let runtime = RuntimeConfig {
                all_tags,
                ..RuntimeConfig::default()
            };
            for metadata in [Some(&metadata), None] {
                for refs in [Some(&refs), None] {
                    let mut buffer = TagBuffer::new();
                    let borrowed = ElementTags::read(&mut buffer, pairs.iter().copied());
                    let from_pairs = build_row(
                        Geometry::Point(Point::new(1.0, 2.0)),
                        &borrowed,
                        &columns,
                        &runtime,
                        metadata,
                        refs.map(Vec::as_slice),
                        &config,
                    );
                    let from_map = build_feature_row(
                        Geometry::Point(Point::new(1.0, 2.0)),
                        &owned,
                        &columns,
                        &runtime,
                        metadata,
                        refs.cloned(),
                        &config,
                    );
                    assert_eq!(row_values(&from_pairs), row_values(&from_map));

                    let values = named(&columns, &from_pairs);
                    assert!(matches!(values.get("lanes"), Some(ColumnValue::Integer(4))));
                    assert!(
                        matches!(values.get("layer"), Some(ColumnValue::String(v)) if v == "upper")
                    );
                    assert!(!values.contains_key("absent"));
                    assert!(!values.contains_key("unknown"));
                    assert!(!values.contains_key("changeset"));
                    if metadata.is_some() {
                        assert!(matches!(
                            values.get("id"),
                            Some(ColumnValue::Integer(-9_007_199_254_740_993))
                        ));
                        assert!(matches!(
                            values.get("id_text"),
                            Some(ColumnValue::String(v)) if v == "-9007199254740993"
                        ));
                        assert!(matches!(
                            values.get("version"),
                            Some(ColumnValue::Integer(3))
                        ));
                        // Not integer fields: formatted, then parsed if possible.
                        assert!(matches!(
                            values.get("timestamp"),
                            Some(ColumnValue::String(v)) if v == "2024-01-01T00:00:00Z"
                        ));
                        assert!(matches!(values.get("user"), Some(ColumnValue::Integer(12))));
                    } else {
                        assert!(!values.contains_key("id"));
                        assert!(!values.contains_key("type"));
                    }
                    // The `tags` column needs the owned map.
                    assert!(borrowed.owned.get().is_some());
                }
            }
        }

        // Plain tag and metadata columns never build it.
        let mut plain = all_columns();
        plain.drain(6..8);
        let mut buffer = TagBuffer::new();
        let borrowed = ElementTags::read(&mut buffer, pairs.iter().copied());
        let row = build_row(
            Geometry::Point(Point::new(1.0, 2.0)),
            &borrowed,
            &plain,
            &RuntimeConfig::default(),
            Some(&metadata),
            None,
            &config,
        );
        // One value per column, in column order; three have none.
        assert_eq!(row.columns.len(), plain.len());
        assert_eq!(row.columns.iter().flatten().count(), 13);
        assert!(matches!(row.columns[1], Some(ColumnValue::Integer(4))));
        assert!(borrowed.owned.get().is_none());
    }

    #[test]
    fn bbox_none_passes_everything() {
        let geom = Geometry::Point(Point::new(5.0, 5.0));
        assert!(geometry_intersects_bbox(&geom, None));
    }

    #[test]
    fn point_inside_bbox_passes() {
        let geom = Geometry::Point(Point::new(1.0, 1.0));
        assert!(geometry_intersects_bbox(&geom, Some([0.0, 0.0, 2.0, 2.0])));
    }

    #[test]
    fn point_outside_bbox_fails() {
        let geom = Geometry::Point(Point::new(5.0, 5.0));
        assert!(!geometry_intersects_bbox(&geom, Some([0.0, 0.0, 2.0, 2.0])));
    }

    #[test]
    fn linestring_crossing_bbox_passes() {
        let geom = Geometry::LineString(LineString::from(vec![(-1.0, 1.0), (3.0, 1.0)]));
        assert!(geometry_intersects_bbox(&geom, Some([0.0, 0.0, 2.0, 2.0])));
    }

    #[test]
    fn linestring_outside_bbox_fails() {
        let geom = Geometry::LineString(LineString::from(vec![(5.0, 5.0), (6.0, 6.0)]));
        assert!(!geometry_intersects_bbox(&geom, Some([0.0, 0.0, 2.0, 2.0])));
    }
}
