use anyhow::Result;
use geo::algorithm::bounding_rect::BoundingRect;
use geo::algorithm::centroid::Centroid;
use geo::algorithm::intersects::Intersects;
use geo_types::{Geometry, LineString, Point, Polygon, Rect};
use osmpbf::{Element, PrimitiveBlock};
use serde_json::{Map, Value};
use std::collections::HashMap;
use std::sync::Arc;

use crate::config::{
    ClosedWayMode, ColumnSource, CompiledColumn, CompiledConfig, RuntimeConfig, WayGeometryMode,
};
use crate::dsl::evaluate_filter;
use crate::expr::{cel_value_to_string, evaluate_cel};
use crate::mapping::evaluate_mapping;
use crate::metadata::{
    build_metadata_from_dense_info, build_metadata_from_info, extract_meta_value, MetadataFields,
};
use crate::relations::WayCapture;
use crate::sinks::{ColumnValue, FeatureRow};
use crate::storage::{NodeLookup, NodeStoreReader};
use crate::utils::build_tag_map;

/// Check if a geometry intersects with a bounding box.
/// Returns true if no bbox is set (no filtering), or if the geometry intersects the bbox.
pub fn geometry_intersects_bbox(geometry: &Geometry<f64>, bbox: Option<[f64; 4]>) -> bool {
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

pub trait BlockProcessor: Send + Sync {
    fn process_block(&self, block: PrimitiveBlock) -> Result<Vec<(String, FeatureRow)>>;
}

pub struct StandardProcessor {
    pub config: Arc<CompiledConfig>,
    pub runtime: Arc<RuntimeConfig>,
    pub node_store: Arc<NodeStoreReader>,
    /// Where to keep the node refs of relation member ways, when any table
    /// asks for relations.
    pub way_capture: Option<Arc<WayCapture>>,
}

impl BlockProcessor for StandardProcessor {
    fn process_block(&self, block: PrimitiveBlock) -> Result<Vec<(String, FeatureRow)>> {
        process_block_collect(
            block,
            &self.config,
            &self.runtime,
            &self.node_store,
            self.way_capture.as_deref(),
        )
    }
}

pub struct NodesOnlyProcessor {
    pub config: Arc<CompiledConfig>,
    pub runtime: Arc<RuntimeConfig>,
}

impl BlockProcessor for NodesOnlyProcessor {
    fn process_block(&self, block: PrimitiveBlock) -> Result<Vec<(String, FeatureRow)>> {
        process_block_nodes_only_collect(block, &self.config, &self.runtime)
    }
}

pub fn build_feature_row(
    geometry: Geometry<f64>,
    tags: &HashMap<String, String>,
    columns: &[CompiledColumn],
    runtime: &RuntimeConfig,
    metadata: Option<MetadataFields>,
    refs: Option<Vec<i64>>,
    config: &CompiledConfig,
) -> FeatureRow {
    let mut column_values: HashMap<String, ColumnValue> = HashMap::new();

    for col in columns {
        let value = match &col.source {
            ColumnSource::Tag(key) => tags.get(key).map(|v| ColumnValue::String(v.clone())),
            ColumnSource::Meta(key) => {
                if let Some(m) = &metadata {
                    extract_meta_value(key, Some(m)).map(ColumnValue::String)
                } else {
                    None
                }
            }
            ColumnSource::AllTags => Some(ColumnValue::Json(
                serde_json::to_value(tags).unwrap_or(Value::Null),
            )),
            ColumnSource::AllMeta => {
                if let Some(m) = &metadata {
                    let json_meta = serde_json::json!({
                        "id": m.id,
                        "version": m.version,
                        "timestamp": m.timestamp,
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
            ColumnSource::Refs => refs
                .as_ref()
                .map(|r| ColumnValue::Json(serde_json::to_value(r).unwrap_or(Value::Null))),
            ColumnSource::Mapping(name) => config
                .mappings
                .get(name)
                .and_then(|m| evaluate_mapping(m, tags))
                .map(ColumnValue::String),
            ColumnSource::Cel(program) => {
                match &metadata {
                    Some(m) => {
                        // TODO: Add metadata to CEL context properly if needed beyond tags
                        let mut meta_map = HashMap::new();
                        meta_map.insert("id".to_string(), m.id.to_string());
                        if let Some(v) = &m.version {
                            meta_map.insert("version".to_string(), v.to_string());
                        }
                        if let Some(t) = &m.timestamp {
                            meta_map.insert("timestamp".to_string(), t.clone());
                        }

                        let ctx = crate::expr::CelContext {
                            tags,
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
                            tags,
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
                }
            }
        };

        if let Some(val) = value {
            column_values.insert(col.name.clone(), val);
        }
    }

    let mut extras = Map::new();
    if runtime.all_tags {
        let tags_map = tags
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

pub fn build_way_geometry(
    geometry_cfg: &crate::config::GeometryConfig,
    line_string: LineString<f64>,
    coords: &[(f64, f64)],
) -> Geometry<f64> {
    if line_string.is_closed() {
        return match geometry_cfg.closed_way {
            ClosedWayMode::Polygon => Geometry::Polygon(Polygon::new(line_string, vec![])),
            ClosedWayMode::Centroid => {
                let polygon = Polygon::new(line_string, vec![]);
                let centroid = polygon
                    .centroid()
                    .unwrap_or_else(|| Point::new(coords[0].0, coords[0].1));
                Geometry::Point(centroid)
            }
            ClosedWayMode::Linestring => Geometry::LineString(line_string),
        };
    }

    match geometry_cfg.way.mode() {
        WayGeometryMode::Linestring => Geometry::LineString(line_string),
        WayGeometryMode::Polygon => Geometry::Polygon(Polygon::new(line_string, vec![])),
        WayGeometryMode::Centroid => {
            let polygon = Polygon::new(line_string, vec![]);
            let centroid = polygon
                .centroid()
                .unwrap_or_else(|| Point::new(coords[0].0, coords[0].1));
            Geometry::Point(centroid)
        }
    }
}

pub fn process_block_collect(
    block: PrimitiveBlock,
    config: &CompiledConfig,
    runtime: &RuntimeConfig,
    node_store: &NodeStoreReader,
    way_capture: Option<&WayCapture>,
) -> Result<Vec<(String, FeatureRow)>> {
    let mut rows = Vec::new();
    let mut captured_ways: Vec<(i64, Vec<i64>)> = Vec::new();

    for element in block.elements() {
        match element {
            Element::Node(node) => {
                let tag_map = build_tag_map(node.tags());

                // Evaluate ALL table filters
                for (table_name, table) in &config.tables {
                    if table.geometry.node && evaluate_filter(&table.filter, &tag_map) {
                        let geometry = Geometry::Point(Point::new(node.lon(), node.lat()));
                        if geometry_intersects_bbox(&geometry, runtime.bbox) {
                            let row = build_feature_row(
                                geometry,
                                &tag_map,
                                &table.columns,
                                runtime,
                                Some(build_metadata_from_info(node.id(), &node.info())),
                                None,
                                config,
                            );
                            rows.push((table_name.clone(), row));
                        }
                    }
                }
            }
            Element::DenseNode(node) => {
                let tag_map = build_tag_map(node.tags());

                for (table_name, table) in &config.tables {
                    if table.geometry.node && evaluate_filter(&table.filter, &tag_map) {
                        let geometry = Geometry::Point(Point::new(node.lon(), node.lat()));
                        if geometry_intersects_bbox(&geometry, runtime.bbox) {
                            let metadata = node
                                .info()
                                .map(|info| build_metadata_from_dense_info(node.id(), info));
                            let row = build_feature_row(
                                geometry,
                                &tag_map,
                                &table.columns,
                                runtime,
                                metadata,
                                None,
                                config,
                            );
                            rows.push((table_name.clone(), row));
                        }
                    }
                }
            }
            Element::Way(way) => {
                if let Some(capture) = way_capture {
                    if capture.wants(way.id()) {
                        captured_ways.push((way.id(), way.refs().collect()));
                    }
                }
                let tag_map = build_tag_map(way.tags());

                for (table_name, table) in &config.tables {
                    if table.geometry.way.enabled() && evaluate_filter(&table.filter, &tag_map) {
                        let refs: Vec<i64> = way.refs().collect();
                        let coords: Vec<(f64, f64)> = refs
                            .iter()
                            .filter_map(|&id| node_store.get_coord(id as u64))
                            .collect();

                        if coords.len() >= 2 {
                            let line_string = LineString::from(coords.clone());
                            let geometry =
                                build_way_geometry(&table.geometry, line_string, &coords);
                            if geometry_intersects_bbox(&geometry, runtime.bbox) {
                                let row = build_feature_row(
                                    geometry,
                                    &tag_map,
                                    &table.columns,
                                    runtime,
                                    Some(build_metadata_from_info(way.id(), &way.info())),
                                    Some(refs),
                                    config,
                                );
                                rows.push((table_name.clone(), row));
                            }
                        }
                    }
                }
            }
            Element::Relation(_) => {
                // Collected in pass 1, assembled after pass 2: see `relations`.
            }
        }
    }

    if let Some(capture) = way_capture {
        capture.store(captured_ways);
    }

    Ok(rows)
}

pub fn process_block_nodes_only_collect(
    block: PrimitiveBlock,
    config: &CompiledConfig,
    runtime: &RuntimeConfig,
) -> Result<Vec<(String, FeatureRow)>> {
    let mut rows = Vec::new();

    for element in block.elements() {
        match element {
            Element::Node(node) => {
                let tag_map = build_tag_map(node.tags());

                for (table_name, table) in &config.tables {
                    if table.geometry.node && evaluate_filter(&table.filter, &tag_map) {
                        let geometry = Geometry::Point(Point::new(node.lon(), node.lat()));
                        if geometry_intersects_bbox(&geometry, runtime.bbox) {
                            let row = build_feature_row(
                                geometry,
                                &tag_map,
                                &table.columns,
                                runtime,
                                Some(build_metadata_from_info(node.id(), &node.info())),
                                None,
                                config,
                            );
                            rows.push((table_name.clone(), row));
                        }
                    }
                }
            }
            Element::DenseNode(node) => {
                let tag_map = build_tag_map(node.tags());

                for (table_name, table) in &config.tables {
                    if table.geometry.node && evaluate_filter(&table.filter, &tag_map) {
                        let geometry = Geometry::Point(Point::new(node.lon(), node.lat()));
                        if geometry_intersects_bbox(&geometry, runtime.bbox) {
                            let metadata = node
                                .info()
                                .map(|info| build_metadata_from_dense_info(node.id(), info));
                            let row = build_feature_row(
                                geometry,
                                &tag_map,
                                &table.columns,
                                runtime,
                                metadata,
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

    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::CompiledTable;
    use crate::sinks::ColumnType;

    #[test]
    fn closed_way_can_be_linestring() {
        let geometry_cfg = crate::config::GeometryConfig {
            way: crate::config::WaySetting::Enabled(WayGeometryMode::Linestring),
            closed_way: ClosedWayMode::Linestring,
            node: true,
            relation: false,
        };
        let coords = vec![(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 0.0)];
        let line_string = LineString::from(coords.clone());
        let geometry = build_way_geometry(&geometry_cfg, line_string, &coords);
        assert!(matches!(geometry, Geometry::LineString(_)));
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
            visible: Some(true),
            version: Some(1),
            changeset: Some(2),
            timestamp: Some("2024-01-01T00:00:00Z".to_string()),
            uid: Some(3),
            user: Some("tester".to_string()),
        };
        let mut tables = HashMap::new();
        tables.insert(
            "test".to_string(),
            CompiledTable {
                name: "test".to_string(),
                filter: crate::dsl::FilterAst::True,
                columns: Vec::new(),
                geometry: crate::config::GeometryConfig::default(),
            },
        );
        let config = CompiledConfig {
            tables,
            mappings: HashMap::new(),
        };
        let row = build_feature_row(
            Geometry::Point(Point::new(0.0, 0.0)),
            &HashMap::new(),
            &columns,
            &RuntimeConfig::default(),
            Some(metadata),
            None,
            &config,
        );
        assert!(matches!(
            row.columns.get("timestamp"),
            Some(ColumnValue::String(value)) if value == "2024-01-01T00:00:00Z"
        ));
    }
}
