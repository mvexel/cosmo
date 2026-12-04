//! Area relations (`type=multipolygon` and `type=boundary`) as features.
//!
//! Relations come after the ways they use in a PBF file, and blocks are
//! processed in parallel, so a relation can't be built where it is read.
//! Instead the work is spread over the passes the pipeline already makes:
//!
//! 1. **Pass 1** (node indexing) also collects every area relation that some
//!    table with `relation: true` selects, as a [`RelationRecord`]. These are
//!    few, so they are kept in memory.
//! 2. **Pass 2** stores the node refs of just the ways those relations use,
//!    in a [`WayCapture`].
//! 3. **After pass 2**, [`assemble_features`] joins each relation's ways into
//!    rings (see [`crate::multipolygon`]), resolves the node positions, and
//!    makes one feature row per selecting table.
//!
//! A relation that can't be assembled (a member way outside the extract, an
//! unclosed ring, ...) produces no feature; [`RelationStats`] counts them by
//! reason. Other relation types (routes, restrictions, ...) are not output.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Mutex;

use geo::algorithm::centroid::Centroid;
use geo_types::{Geometry, LineString, MultiLineString};
use osmpbf::{RelMemberType, Relation};

use crate::config::{ClosedWayMode, CompiledConfig, RuntimeConfig};
use crate::dsl::evaluate_filter;
use crate::metadata::{build_metadata_from_info, MetadataFields};
use crate::multipolygon::{assemble, is_area_relation, Multipolygon, WayId, WayMember};
use crate::pipeline::{build_feature_row, geometry_intersects_bbox};
use crate::sinks::FeatureRow;
use crate::utils::build_tag_map;

/// An area relation selected by at least one table, waiting for its ways.
#[derive(Debug, Clone)]
pub struct RelationRecord {
    pub id: i64,
    pub tags: HashMap<String, String>,
    pub metadata: MetadataFields,
    /// Way members with a role the assembler uses (`outer`, `inner` or
    /// empty), in relation order.
    pub members: Vec<(WayId, String)>,
    /// Names of the tables that select this relation.
    pub tables: Vec<String>,
}

/// Whether any table asks for relations.
pub fn wants_relations(config: &CompiledConfig) -> bool {
    config.tables.values().any(|t| t.geometry.relation)
}

/// Names of the tables (sorted) with `relation: true` whose filter matches
/// `tags`.
fn selecting_tables(config: &CompiledConfig, tags: &HashMap<String, String>) -> Vec<String> {
    let mut tables: Vec<String> = config
        .tables
        .iter()
        .filter(|(_, t)| t.geometry.relation && evaluate_filter(&t.filter, tags))
        .map(|(name, _)| name.clone())
        .collect();
    tables.sort();
    tables
}

/// Build a record from a relation's parts, or `None` when it isn't an area
/// relation or no table selects it. `members` are `(type, id, role)`; only
/// way members with a usable role are kept.
pub fn collect_relation<'a>(
    id: i64,
    tags: HashMap<String, String>,
    metadata: MetadataFields,
    members: impl IntoIterator<Item = (RelMemberType, i64, &'a str)>,
    config: &CompiledConfig,
) -> Option<RelationRecord> {
    if !is_area_relation(&tags) {
        return None;
    }
    let tables = selecting_tables(config, &tags);
    if tables.is_empty() {
        return None;
    }
    let members = members
        .into_iter()
        .filter(|(kind, _, role)| {
            *kind == RelMemberType::Way && matches!(*role, "outer" | "inner" | "")
        })
        .map(|(_, id, role)| (id, role.to_string()))
        .collect();
    Some(RelationRecord {
        id,
        tags,
        metadata,
        members,
        tables,
    })
}

/// [`collect_relation`] for a relation read from a PBF block. A member whose
/// role can't be decoded is dropped, which makes the relation fail to
/// assemble if that member mattered.
pub fn collect_pbf_relation(rel: &Relation, config: &CompiledConfig) -> Option<RelationRecord> {
    let tags = build_tag_map(rel.tags());
    if !is_area_relation(&tags) {
        return None;
    }
    let members: Vec<(RelMemberType, i64, &str)> = rel
        .members()
        .filter_map(|m| {
            let role = m.role().ok()?;
            Some((m.member_type.clone(), m.member_id, role))
        })
        .collect();
    collect_relation(
        rel.id(),
        tags,
        build_metadata_from_info(rel.id(), &rel.info()),
        members,
        config,
    )
}

/// The node refs of the ways the collected relations use, filled during
/// pass 2 from any number of threads.
#[derive(Debug, Default)]
pub struct WayCapture {
    needed: HashSet<WayId>,
    refs: Mutex<HashMap<WayId, Vec<i64>>>,
}

impl WayCapture {
    pub fn new(relations: &[RelationRecord]) -> Self {
        let needed = relations
            .iter()
            .flat_map(|r| r.members.iter().map(|(id, _)| *id))
            .collect();
        Self {
            needed,
            refs: Mutex::new(HashMap::new()),
        }
    }

    /// Whether way `id` is a member of a collected relation.
    pub fn wants(&self, id: WayId) -> bool {
        self.needed.contains(&id)
    }

    /// Store a block's worth of `(way id, node refs)`.
    pub fn store(&self, ways: Vec<(WayId, Vec<i64>)>) {
        if ways.is_empty() {
            return;
        }
        // A poisoned lock only means another block's thread panicked; its
        // panic fails the pass, so the data here is never used.
        if let Ok(mut refs) = self.refs.lock() {
            refs.extend(ways);
        }
    }

    pub fn into_refs(self) -> HashMap<WayId, Vec<i64>> {
        self.refs.into_inner().unwrap_or_default()
    }
}

/// How many relations became features and why the others didn't.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RelationStats {
    pub assembled: u64,
    /// Relations that couldn't be assembled, by [`crate::multipolygon::Problem::kind`].
    pub failed: BTreeMap<&'static str, u64>,
}

impl RelationStats {
    pub fn failed_total(&self) -> u64 {
        self.failed.values().sum()
    }

    pub fn summary(&self) -> String {
        let mut s = format!(
            "Relations: {} assembled, {} skipped",
            self.assembled,
            self.failed_total()
        );
        if !self.failed.is_empty() {
            let reasons: Vec<String> = self
                .failed
                .iter()
                .map(|(kind, n)| format!("{kind}: {n}"))
                .collect();
            s.push_str(&format!(" ({})", reasons.join(", ")));
        }
        s
    }
}

/// The geometry for an assembled relation, following the table's
/// `closed_way` setting: relations are areas, like closed ways.
fn relation_geometry(mp: &Multipolygon, mode: ClosedWayMode) -> Geometry<f64> {
    let multi = mp.to_geo();
    match mode {
        ClosedWayMode::Polygon => Geometry::MultiPolygon(multi),
        // An assembled relation always has area, so it has a centroid; an
        // empty one stays an (empty) multipolygon rather than vanishing.
        ClosedWayMode::Centroid => match multi.centroid() {
            Some(point) => Geometry::Point(point),
            None => Geometry::MultiPolygon(multi),
        },
        ClosedWayMode::Linestring => {
            let rings: Vec<LineString<f64>> = multi
                .0
                .into_iter()
                .flat_map(|p| {
                    let (exterior, interiors) = p.into_inner();
                    std::iter::once(exterior).chain(interiors)
                })
                .collect();
            Geometry::MultiLineString(MultiLineString::new(rings))
        }
    }
}

/// Assemble every relation and make its feature rows, one per selecting
/// table (subject to the bbox). `way_refs` are the captured member ways,
/// `coord` gives a node's `(lon, lat)`.
pub fn assemble_features(
    relations: &[RelationRecord],
    way_refs: &HashMap<WayId, Vec<i64>>,
    coord: &dyn Fn(i64) -> Option<(f64, f64)>,
    config: &CompiledConfig,
    runtime: &RuntimeConfig,
) -> (Vec<(String, FeatureRow)>, RelationStats) {
    let mut rows = Vec::new();
    let mut stats = RelationStats::default();
    for rel in relations {
        let members: Vec<WayMember> = rel
            .members
            .iter()
            .map(|(id, role)| WayMember {
                way_id: *id,
                role,
                nodes: way_refs.get(id).map(Vec::as_slice),
            })
            .collect();
        let mp = match assemble(&members, coord) {
            Ok(mp) => mp,
            Err(problem) => {
                tracing::debug!("Relation {} not assembled: {}", rel.id, problem);
                *stats.failed.entry(problem.kind()).or_insert(0) += 1;
                continue;
            }
        };
        stats.assembled += 1;
        for table_name in &rel.tables {
            let Some(table) = config.tables.get(table_name) else {
                continue;
            };
            let geometry = relation_geometry(&mp, table.geometry.closed_way);
            if !geometry_intersects_bbox(&geometry, runtime.bbox) {
                continue;
            }
            let row = build_feature_row(
                geometry,
                &rel.tags,
                &table.columns,
                runtime,
                Some(rel.metadata.clone()),
                None,
                config,
            );
            rows.push((table_name.clone(), row));
        }
    }
    (rows, stats)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ColumnSource;
    use crate::config::{CompiledColumn, CompiledTable, GeometryConfig};
    use crate::dsl::parse_filter;
    use crate::sinks::{ColumnType, ColumnValue};

    fn tags(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    fn meta(id: i64) -> MetadataFields {
        MetadataFields {
            id,
            visible: Some(true),
            version: Some(3),
            changeset: None,
            timestamp: None,
            uid: None,
            user: None,
        }
    }

    fn table(name: &str, filter: &str, relation: bool, closed_way: ClosedWayMode) -> CompiledTable {
        CompiledTable {
            name: name.to_string(),
            filter: parse_filter(filter).unwrap(),
            columns: vec![
                CompiledColumn {
                    name: "name".to_string(),
                    source: ColumnSource::Tag("name".to_string()),
                    col_type: ColumnType::String,
                },
                CompiledColumn {
                    name: "osm_id".to_string(),
                    source: ColumnSource::Meta("id".to_string()),
                    col_type: ColumnType::String,
                },
            ],
            geometry: GeometryConfig {
                relation,
                closed_way,
                ..GeometryConfig::default()
            },
        }
    }

    fn config(tables: Vec<CompiledTable>) -> CompiledConfig {
        CompiledConfig {
            tables: tables.into_iter().map(|t| (t.name.clone(), t)).collect(),
            mappings: HashMap::new(),
        }
    }

    fn water_config() -> CompiledConfig {
        config(vec![table(
            "water",
            "natural=water",
            true,
            ClosedWayMode::Polygon,
        )])
    }

    /// Node id -> (lon, lat): ids encode a grid, `id = y * 100 + x`.
    fn grid(id: i64) -> Option<(f64, f64)> {
        (id >= 0).then_some(((id % 100) as f64, (id / 100) as f64))
    }

    fn square(x0: i64, y0: i64, x1: i64, y1: i64) -> Vec<i64> {
        let n = |x: i64, y: i64| y * 100 + x;
        vec![n(x0, y0), n(x1, y0), n(x1, y1), n(x0, y1), n(x0, y0)]
    }

    fn lake_record(config: &CompiledConfig) -> RelationRecord {
        collect_relation(
            7,
            tags(&[
                ("type", "multipolygon"),
                ("natural", "water"),
                ("name", "Lake"),
            ]),
            meta(7),
            [
                (RelMemberType::Way, 1, "outer"),
                (RelMemberType::Way, 2, "inner"),
            ],
            config,
        )
        .expect("lake is selected")
    }

    fn lake_ways() -> HashMap<WayId, Vec<i64>> {
        HashMap::from([(1, square(0, 0, 10, 10)), (2, square(3, 3, 6, 6))])
    }

    #[test]
    fn wants_relations_only_when_a_table_enables_them() {
        assert!(wants_relations(&water_config()));
        assert!(!wants_relations(&config(vec![table(
            "water",
            "natural=water",
            false,
            ClosedWayMode::Polygon
        )])));
    }

    #[test]
    fn collects_a_selected_area_relation_with_its_usable_way_members() {
        let cfg = water_config();
        let rec = collect_relation(
            7,
            tags(&[("type", "multipolygon"), ("natural", "water")]),
            meta(7),
            [
                (RelMemberType::Way, 1, "outer"),
                (RelMemberType::Node, 5, "label"),
                (RelMemberType::Way, 2, "inner"),
                (RelMemberType::Way, 3, ""),
                (RelMemberType::Way, 4, "subarea"),
                (RelMemberType::Relation, 6, "outer"),
            ],
            &cfg,
        )
        .unwrap();
        assert_eq!(rec.id, 7);
        assert_eq!(
            rec.members,
            vec![
                (1, "outer".to_string()),
                (2, "inner".to_string()),
                (3, String::new())
            ]
        );
        assert_eq!(rec.tables, vec!["water".to_string()]);
    }

    #[test]
    fn skips_relations_that_are_not_areas_or_not_selected() {
        let cfg = water_config();
        let route = collect_relation(
            1,
            tags(&[("type", "route"), ("natural", "water")]),
            meta(1),
            [(RelMemberType::Way, 1, "")],
            &cfg,
        );
        assert!(route.is_none());
        let forest = collect_relation(
            2,
            tags(&[("type", "multipolygon"), ("landuse", "forest")]),
            meta(2),
            [(RelMemberType::Way, 1, "outer")],
            &cfg,
        );
        assert!(forest.is_none());
    }

    #[test]
    fn a_relation_lists_every_table_that_selects_it_but_not_tables_without_relations() {
        let cfg = config(vec![
            table("b_named", "name", true, ClosedWayMode::Polygon),
            table("a_water", "natural=water", true, ClosedWayMode::Centroid),
            table("c_off", "natural=water", false, ClosedWayMode::Polygon),
        ]);
        let rec = lake_record(&cfg);
        assert_eq!(
            rec.tables,
            vec!["a_water".to_string(), "b_named".to_string()]
        );
    }

    #[test]
    fn boundary_relations_are_collected_too() {
        let cfg = config(vec![table(
            "admin",
            "boundary=administrative",
            true,
            ClosedWayMode::Polygon,
        )]);
        let rec = collect_relation(
            9,
            tags(&[("type", "boundary"), ("boundary", "administrative")]),
            meta(9),
            [(RelMemberType::Way, 1, "outer")],
            &cfg,
        );
        assert!(rec.is_some());
    }

    #[test]
    fn way_capture_keeps_only_wanted_ways_and_merges_batches() {
        let cfg = water_config();
        let capture = WayCapture::new(&[lake_record(&cfg)]);
        assert!(capture.wants(1));
        assert!(capture.wants(2));
        assert!(!capture.wants(3));
        capture.store(vec![(1, vec![10, 11])]);
        capture.store(Vec::new());
        capture.store(vec![(2, vec![20, 21])]);
        let refs = capture.into_refs();
        assert_eq!(refs.len(), 2);
        assert_eq!(refs[&2], vec![20, 21]);
    }

    #[test]
    fn way_capture_is_shared_across_threads() {
        let cfg = water_config();
        let capture = std::sync::Arc::new(WayCapture::new(&[lake_record(&cfg)]));
        let handles: Vec<_> = [1, 2]
            .into_iter()
            .map(|id| {
                let c = capture.clone();
                std::thread::spawn(move || c.store(vec![(id, vec![id * 10])]))
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        let refs = std::sync::Arc::try_unwrap(capture).unwrap().into_refs();
        assert_eq!(refs.len(), 2);
    }

    #[test]
    fn assembles_a_multipolygon_with_a_hole_and_fills_columns() {
        let cfg = water_config();
        let (rows, stats) = assemble_features(
            &[lake_record(&cfg)],
            &lake_ways(),
            &grid,
            &cfg,
            &RuntimeConfig::default(),
        );
        assert_eq!(stats.assembled, 1);
        assert_eq!(stats.failed_total(), 0);
        assert_eq!(rows.len(), 1);
        let (table, row) = &rows[0];
        assert_eq!(table, "water");
        let Geometry::MultiPolygon(mp) = &row.geometry else {
            panic!("expected a multipolygon, got {:?}", row.geometry);
        };
        assert_eq!(mp.0.len(), 1);
        assert_eq!(mp.0[0].interiors().len(), 1);
        assert!(matches!(row.columns.get("name"), Some(ColumnValue::String(v)) if v == "Lake"));
        assert!(matches!(row.columns.get("osm_id"), Some(ColumnValue::String(v)) if v == "7"));
    }

    #[test]
    fn closed_way_mode_decides_the_relation_geometry() {
        let cfg = config(vec![
            table("poly", "natural=water", true, ClosedWayMode::Polygon),
            table("point", "natural=water", true, ClosedWayMode::Centroid),
            table("line", "natural=water", true, ClosedWayMode::Linestring),
        ]);
        let (rows, _) = assemble_features(
            &[lake_record(&cfg)],
            &lake_ways(),
            &grid,
            &cfg,
            &RuntimeConfig::default(),
        );
        let by_table: HashMap<&str, &Geometry<f64>> = rows
            .iter()
            .map(|(t, r)| (t.as_str(), &r.geometry))
            .collect();
        assert!(matches!(by_table["poly"], Geometry::MultiPolygon(_)));
        let Geometry::Point(p) = by_table["point"] else {
            panic!("expected a point");
        };
        // Square 0..10 minus a hole 3..6: centroid shifted away from the hole.
        assert!(p.x() > 4.0 && p.x() < 6.0 && p.y() > 4.0 && p.y() < 6.0);
        let Geometry::MultiLineString(lines) = by_table["line"] else {
            panic!("expected a multilinestring");
        };
        assert_eq!(lines.0.len(), 2, "outer ring and hole ring");
    }

    #[test]
    fn unassemblable_relations_are_counted_by_reason() {
        let cfg = water_config();
        let lake = lake_record(&cfg);
        let mut open = lake.clone();
        open.id = 8;
        open.members = vec![(3, "outer".to_string())];
        let mut gone = lake.clone();
        gone.id = 9;
        gone.members = vec![(99, "outer".to_string())];
        let mut ways = lake_ways();
        ways.insert(3, vec![0, 1, 2]);
        let (rows, stats) = assemble_features(
            &[lake, open, gone],
            &ways,
            &grid,
            &cfg,
            &RuntimeConfig::default(),
        );
        assert_eq!(rows.len(), 1);
        assert_eq!(stats.assembled, 1);
        assert_eq!(stats.failed_total(), 2);
        assert_eq!(stats.failed["unclosed ring"], 1);
        assert_eq!(stats.failed["missing way"], 1);
        assert_eq!(
            stats.summary(),
            "Relations: 1 assembled, 2 skipped (missing way: 1, unclosed ring: 1)"
        );
    }

    #[test]
    fn summary_without_failures_lists_no_reasons() {
        let stats = RelationStats {
            assembled: 3,
            failed: BTreeMap::new(),
        };
        assert_eq!(stats.summary(), "Relations: 3 assembled, 0 skipped");
    }

    #[test]
    fn missing_node_positions_fail_the_relation() {
        let cfg = water_config();
        let (rows, stats) = assemble_features(
            &[lake_record(&cfg)],
            &lake_ways(),
            &|_| None,
            &cfg,
            &RuntimeConfig::default(),
        );
        assert!(rows.is_empty());
        assert_eq!(stats.failed["missing node"], 1);
    }

    #[test]
    fn the_bbox_filters_relation_features() {
        let cfg = water_config();
        let inside = RuntimeConfig {
            bbox: Some([5.0, 5.0, 20.0, 20.0]),
            ..RuntimeConfig::default()
        };
        let outside = RuntimeConfig {
            bbox: Some([50.0, 50.0, 60.0, 60.0]),
            ..RuntimeConfig::default()
        };
        let rec = [lake_record(&cfg)];
        let (rows, _) = assemble_features(&rec, &lake_ways(), &grid, &cfg, &inside);
        assert_eq!(rows.len(), 1);
        let (rows, stats) = assemble_features(&rec, &lake_ways(), &grid, &cfg, &outside);
        assert!(rows.is_empty());
        assert_eq!(stats.assembled, 1, "assembled, just outside the bbox");
    }

    #[test]
    fn a_table_missing_from_the_config_is_skipped() {
        let cfg = water_config();
        let mut rec = lake_record(&cfg);
        rec.tables.push("gone".to_string());
        let (rows, _) =
            assemble_features(&[rec], &lake_ways(), &grid, &cfg, &RuntimeConfig::default());
        assert_eq!(rows.len(), 1);
    }

    #[test]
    fn an_empty_relation_geometry_has_no_centroid_and_stays_a_multipolygon() {
        let empty = Multipolygon {
            polygons: Vec::new(),
        };
        assert!(matches!(
            relation_geometry(&empty, ClosedWayMode::Centroid),
            Geometry::MultiPolygon(mp) if mp.0.is_empty()
        ));
        assert!(matches!(
            relation_geometry(&empty, ClosedWayMode::Linestring),
            Geometry::MultiLineString(ml) if ml.0.is_empty()
        ));
    }
}
