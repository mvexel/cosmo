use anyhow::{ensure, Context, Result};
use mosaic::batch::{Batch, Meta, Span, Strings, MEMBER_WAY};
use mosaic::block::{Decoder, M_REFS, M_W};
use mosaic::store::{Store, WAY};
use mosaic::tile::{Tile, NO_COORD};

use crate::multipolygon::{self, IdMap, Problem, WayMember};

use super::{
    block_table_names, build_row, columns_need_metadata, geometry_intersects_bbox,
    get_or_insert_observed_metadata, process_node, process_way, relation_geometry, relation_tables,
    untagged_ways_may_match, CompiledConfig, ElementTags, ElementType, FeatureRow, Geometry,
    MetadataAvailability, MetadataFields, MetadataObservations, MissingNodeCounts, NodeRules,
    Point, RuntimeConfig, TableName, TagBuffer, WayElement, WayRules, WayWork,
};
use std::collections::BTreeMap;

type Rows = Vec<(TableName, FeatureRow)>;
type RelationFailures = BTreeMap<&'static str, u64>;

pub(crate) fn process_batch(
    batch: &Batch,
    config: &CompiledConfig,
    runtime: &RuntimeConfig,
    has_metadata: bool,
    availability: Option<&MetadataAvailability>,
    way_refs: &mut MemberWayReader<'_>,
) -> Result<(Rows, RelationFailures)> {
    let table_names = block_table_names(config);
    let observations = availability.map(|_| MetadataObservations::default());
    let node_rules = NodeRules::new(config, runtime, &table_names, observations.as_ref());
    let way_rules = WayRules {
        config,
        table_names: &table_names,
        runtime,
        metadata_availability: observations.as_ref(),
        untagged_may_match: untagged_ways_may_match(config),
    };
    let mut tags = TagBuffer::new();
    let mut way_work = WayWork {
        refs: Vec::new(),
        missing_nodes: MissingNodeCounts::default(),
    };
    let mut rows = Vec::new();
    let mut relation_failures = BTreeMap::new();

    for (i, &id) in batch.n_id.iter().enumerate() {
        let (lon, lat) = (batch.n_lon[i], batch.n_lat[i]);
        if lon == NO_COORD || lat == NO_COORD {
            continue;
        }
        let tags = ElementTags::read(
            &mut tags,
            Tags::new(&batch.strings, batch.n_tag[i], &batch.nt_key, &batch.nt_val),
        );
        process_node(
            &tags,
            || Point::new(degrees(lon), degrees(lat)),
            || {
                Some(metadata_fields(
                    id,
                    ElementType::Node,
                    &batch.strings,
                    has_metadata.then(|| batch.n_meta[i]),
                ))
            },
            &node_rules,
            &mut rows,
        );
    }

    for i in 0..batch.w_id.len() {
        let way = InlineWay {
            batch,
            row: i as u32,
            has_metadata,
        };
        process_way(
            &way,
            &way_rules,
            &mut tags,
            &mut way_work,
            |_| coords(batch.way_lons(way.row), batch.way_lats(way.row)).collect(),
            &mut rows,
        );
    }

    for (i, &id) in batch.r_id.iter().enumerate() {
        let tags = ElementTags::read(
            &mut tags,
            Tags::new(&batch.strings, batch.r_tag[i], &batch.rt_key, &batch.rt_val),
        );
        let read_metadata = || {
            metadata_fields(
                id,
                ElementType::Relation,
                &batch.strings,
                has_metadata.then(|| batch.r_meta[i]),
            )
        };
        let mut metadata = None;
        let tables = relation_tables(
            &tags,
            config,
            &mut metadata,
            observations.as_ref(),
            read_metadata,
        );
        if tables.is_empty() {
            continue;
        }

        let geometry = match inline_relation(batch, i, way_refs)
            .with_context(|| format!("Read member ways of Mosaic relation {id}"))?
        {
            Ok(geometry) => geometry,
            Err(problem) => {
                tracing::debug!("Mosaic relation {} not assembled: {}", id, problem);
                *relation_failures.entry(problem.kind()).or_default() += 1;
                continue;
            }
        };
        if !geometry_intersects_bbox(&geometry, runtime.bbox) {
            continue;
        }
        let member_ids = &batch.m_ref[batch.r_mem[i].range()];
        for (_, table) in tables {
            let fields = columns_need_metadata(&table.columns).then(|| {
                get_or_insert_observed_metadata(&mut metadata, observations.as_ref(), read_metadata)
            });
            let row = build_row(
                geometry.clone(),
                &tags,
                &table.columns,
                runtime,
                fields,
                Some(member_ids),
                config,
            );
            rows.push((table.name.clone(), row));
        }
    }
    if let (Some(availability), Some(observations)) = (availability, observations.as_ref()) {
        availability.record_all(observations);
    }
    runtime.missing_nodes.add(way_work.missing_nodes);
    Ok((rows, relation_failures))
}

fn degrees(coord: i32) -> f64 {
    super::nanodegrees_to_degrees(i64::from(coord) * 100)
}

fn coords<'a>(lons: &'a [i32], lats: &'a [i32]) -> impl Iterator<Item = (f64, f64)> + 'a {
    lons.iter()
        .copied()
        .zip(lats.iter().copied())
        .filter(|&(lon, lat)| lon != NO_COORD && lat != NO_COORD)
        .map(|(lon, lat)| (degrees(lon), degrees(lat)))
}

fn metadata_fields<'a>(
    id: i64,
    element_type: ElementType,
    strings: &'a Strings,
    metadata: Option<Meta>,
) -> MetadataFields<'a> {
    MetadataFields {
        id,
        element_type,
        visible: Some(true),
        version: Some(metadata.map_or(0, |meta| i64::from(meta.version as i32))),
        changeset: metadata.map(|meta| i64::from(meta.cs)),
        timestamp_millis: metadata.map(|meta| i64::from(meta.ts) * 1_000),
        uid: metadata.map(|meta| i64::from(meta.uid as i32)),
        user: metadata.and_then(|meta| std::str::from_utf8(strings.get(meta.user)).ok()),
    }
}

struct Tags<'a> {
    strings: &'a Strings,
    keys: std::slice::Iter<'a, u32>,
    values: std::slice::Iter<'a, u32>,
}

impl<'a> Tags<'a> {
    fn new(strings: &'a Strings, span: Span, keys: &'a [u32], values: &'a [u32]) -> Self {
        Self {
            strings,
            keys: keys[span.range()].iter(),
            values: values[span.range()].iter(),
        }
    }
}

impl<'a> Iterator for Tags<'a> {
    type Item = (&'a str, &'a str);

    fn next(&mut self) -> Option<Self::Item> {
        let (key, value) = (*self.keys.next()?, *self.values.next()?);
        Some((
            std::str::from_utf8(self.strings.get(key)).ok()?,
            std::str::from_utf8(self.strings.get(value)).ok()?,
        ))
    }
}

struct InlineWay<'a> {
    batch: &'a Batch,
    row: u32,
    has_metadata: bool,
}

impl<'a> WayElement<'a> for InlineWay<'a> {
    type Tags = Tags<'a>;

    fn id(&self) -> i64 {
        self.batch.w_id[self.row as usize]
    }

    fn tags(&self) -> Tags<'a> {
        Tags::new(
            &self.batch.strings,
            self.batch.w_tag[self.row as usize],
            &self.batch.wt_key,
            &self.batch.wt_val,
        )
    }

    fn refs<'s>(&'s self, _buffer: &'s mut Vec<i64>) -> &'s [i64] {
        self.batch.way_refs(self.row)
    }

    fn metadata(&self) -> MetadataFields<'a> {
        metadata_fields(
            self.id(),
            ElementType::Way,
            &self.batch.strings,
            self.has_metadata
                .then(|| self.batch.w_meta[self.row as usize]),
        )
    }
}

/// Reads node IDs for ways of selected relations. The relation itself
/// carries the corresponding coordinates, so no node lookup is needed.
pub(crate) struct MemberWayReader<'a> {
    store: &'a Store,
    decoder: Option<Decoder>,
    batch: Batch,
    block: Option<Tile>,
}

impl<'a> MemberWayReader<'a> {
    pub(crate) fn new(store: &'a Store) -> Self {
        Self {
            store,
            decoder: None,
            batch: Batch::new(),
            block: None,
        }
    }

    fn refs(&mut self, id: i64) -> Result<Option<&[i64]>> {
        let block = self.store.idmap_get(WAY, id)?;
        if block == Tile::ABSENT {
            return Ok(None);
        }
        if self.block != Some(block) {
            let Some(extent) = self.store.dir.get(block)? else {
                return Ok(None);
            };
            if self.decoder.is_none() {
                self.decoder = Some(Decoder::new()?);
            }
            let decoder = self
                .decoder
                .as_mut()
                .context("Mosaic way decoder unavailable")?;
            self.batch.clear();
            decoder.decode(
                &self.store.block(block, extent)?,
                M_W | M_REFS,
                &mut self.batch,
            )?;
            self.block = Some(block);
        }
        let row = self.batch.w_id.binary_search(&id).ok();
        Ok(row.map(|row| self.batch.way_refs(row as u32)))
    }
}

fn inline_relation(
    batch: &Batch,
    row: usize,
    way_refs: &mut MemberWayReader<'_>,
) -> Result<Result<Geometry<f64>, Problem>> {
    let mut positions = IdMap::default();
    let mut ways = Vec::new();
    for member in batch.r_mem[row]
        .range()
        .filter(|&m| batch.m_type[m] == MEMBER_WAY)
    {
        let role = std::str::from_utf8(batch.strings.get(batch.m_role[member])).unwrap_or("");
        if !matches!(role, "" | "outer" | "inner") {
            continue;
        }
        let id = batch.m_ref[member];
        let span = batch.m_geom[member].range();
        let Some(refs) = way_refs.refs(id)? else {
            ensure!(
                span.is_empty(),
                "Mosaic relation has coordinates for missing way {id}"
            );
            ways.push((id, role, None));
            continue;
        };
        ensure!(
            span.len() == refs.len(),
            "Mosaic relation has {} coordinates for way {id} with {} node references",
            span.len(),
            refs.len(),
        );
        for (&node, (&lon, &lat)) in refs
            .iter()
            .zip(batch.g_lon[span.clone()].iter().zip(&batch.g_lat[span]))
        {
            if lon != NO_COORD && lat != NO_COORD {
                positions.insert(node, (degrees(lon), degrees(lat)));
            }
        }
        ways.push((id, role, Some(refs.to_vec())));
    }
    let members: Vec<_> = ways
        .iter()
        .map(|(id, role, refs)| WayMember {
            way_id: *id,
            role,
            nodes: refs.as_deref(),
        })
        .collect();
    Ok(
        multipolygon::assemble(&members, &mut |node| positions.get(&node).copied())
            .and_then(relation_geometry),
    )
}
