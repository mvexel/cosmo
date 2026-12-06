use anyhow::{anyhow, Context, Result};
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

use crate::config::{ColumnSource, CompiledConfig, CompiledTable};
use crate::failure;
use crate::metadata::MetadataField;
use crate::sinks::{
    Cardinality, ColumnSpec, CsvWktSink, DataSink, GeoJsonSink, GeoJsonlSink, GeoParquetSink,
    GeoParquetVersion, MapRouletteSink, OutputFormat, ParquetCompression, PmtilesOptions,
    PmtilesSink,
};

use super::reporting::output_format_label;

pub type SinkMap = HashMap<String, Arc<Mutex<Box<dyn DataSink>>>>;

/// What the formats that have options were asked for. Each field is read
/// only by its own format.
#[derive(Clone, Copy, Debug)]
pub struct FormatOptions {
    /// `--all-tags`
    pub include_properties: bool,
    pub geoparquet_version: GeoParquetVersion,
    pub parquet_compression: ParquetCompression,
    pub parquet_row_group_rows: usize,
    pub pmtiles: PmtilesOptions,
}

pub fn init_sink(
    format: &OutputFormat,
    output: &Path,
    config: &CompiledConfig,
    options: FormatOptions,
) -> Result<Box<dyn DataSink>> {
    let FormatOptions {
        include_properties,
        geoparquet_version,
        parquet_compression,
        parquet_row_group_rows,
        pmtiles,
    } = options;
    match format {
        OutputFormat::GeoJson => {
            if output == Path::new("-") {
                return Err(failure::input(anyhow!(
                    "CLI: GeoJSON output to stdout is not supported; use geojsonl instead"
                )));
            }
            tracing::info!("Sink: {} -> {:?}", output_format_label(format), output);
            Ok(Box::new(GeoJsonSink::new(output, column_names(config)?)?))
        }
        OutputFormat::GeoJsonl => {
            if output == Path::new("-") {
                tracing::info!("Sink: {} -> stdout", output_format_label(format));
                Ok(Box::new(GeoJsonlSink::stdout(column_names(config)?)?))
            } else {
                tracing::info!("Sink: {} -> {:?}", output_format_label(format), output);
                Ok(Box::new(GeoJsonlSink::new(output, column_names(config)?)?))
            }
        }
        OutputFormat::GeoParquet => {
            if output == Path::new("-") {
                return Err(failure::input(anyhow!(
                    "CLI: Parquet output to stdout is not supported"
                )));
            }
            let columns = collect_columns(config)?;
            tracing::info!(
                "Sink: {} -> {:?} ({} columns)",
                output_format_label(format),
                output,
                columns.len()
            );
            let table = config.tables.keys().next().map_or("", String::as_str);
            let sink = GeoParquetSink::new_with_options(
                output,
                columns,
                include_properties,
                geoparquet_version,
                parquet_compression,
                parquet_row_group_rows,
            )
            .map_err(|error| failure::in_table(error, table))?;
            Ok(Box::new(sink))
        }
        OutputFormat::Csv => {
            let columns = collect_columns(config)?;
            if output == Path::new("-") {
                tracing::info!(
                    "Sink: {} -> stdout ({} columns)",
                    output_format_label(format),
                    columns.len()
                );
                Ok(Box::new(CsvWktSink::stdout(columns)?))
            } else {
                tracing::info!(
                    "Sink: {} -> {:?} ({} columns)",
                    output_format_label(format),
                    output,
                    columns.len()
                );
                Ok(Box::new(CsvWktSink::new(output, columns)?))
            }
        }
        OutputFormat::MapRoulette => {
            if output == Path::new("-") {
                tracing::info!("Sink: {} -> stdout", output_format_label(format));
                Ok(Box::new(MapRouletteSink::stdout(column_names(config)?)?))
            } else {
                tracing::info!("Sink: {} -> {:?}", output_format_label(format), output);
                Ok(Box::new(MapRouletteSink::new(
                    output,
                    column_names(config)?,
                )?))
            }
        }
        OutputFormat::Pmtiles => {
            if output == Path::new("-") {
                return Err(failure::input(anyhow!(
                    "CLI: PMTiles output to stdout is not supported"
                )));
            }
            let table = config.tables.keys().next().map_or("", String::as_str);
            tracing::info!(
                "Sink: {} -> {:?} (zoom {} to {})",
                output_format_label(format),
                output,
                pmtiles.min_zoom,
                pmtiles.max_zoom
            );
            Ok(Box::new(PmtilesSink::new(
                output,
                table,
                collect_columns(config)?,
                pmtiles,
            )?))
        }
    }
}

pub fn init_sinks(
    format: &OutputFormat,
    output_dir: &Path,
    config: &CompiledConfig,
    options: FormatOptions,
) -> Result<SinkMap> {
    let FormatOptions {
        include_properties,
        geoparquet_version,
        parquet_compression,
        parquet_row_group_rows,
        pmtiles,
    } = options;
    if output_dir == Path::new("-") {
        return Err(failure::input(anyhow!(
            "Multi-table output to stdout is not supported; specify a directory path"
        )));
    }

    if !output_dir.exists() {
        std::fs::create_dir_all(output_dir)
            .with_context(|| format!("Failed to create output directory: {output_dir:?}"))?;
        tracing::info!("Created output directory: {:?}", output_dir);
    } else if !output_dir.is_dir() {
        return Err(failure::environment(anyhow!(
            "Output path exists but is not a directory: {output_dir:?}"
        )));
    }

    let mut sinks = HashMap::new();
    let extension = format.metadata().default_extension;

    for (table_name, table_config) in &config.tables {
        let file_path = output_dir.join(format!("{table_name}.{extension}"));

        let sink: Box<dyn DataSink> = match format {
            OutputFormat::GeoJson => Box::new(GeoJsonSink::new(
                &file_path,
                table_column_names(table_config),
            )?),
            OutputFormat::GeoJsonl => Box::new(GeoJsonlSink::new(
                &file_path,
                table_column_names(table_config),
            )?),
            OutputFormat::GeoParquet => {
                let columns = collect_columns_for_table(table_config)?;
                Box::new(
                    GeoParquetSink::new_with_options(
                        &file_path,
                        columns,
                        include_properties,
                        geoparquet_version,
                        parquet_compression,
                        parquet_row_group_rows,
                    )
                    .map_err(|error| failure::in_table(error, table_name))?,
                )
            }
            OutputFormat::Csv => {
                let columns = collect_columns_for_table(table_config)?;
                Box::new(CsvWktSink::new(&file_path, columns)?)
            }
            OutputFormat::MapRoulette => Box::new(MapRouletteSink::new(
                &file_path,
                table_column_names(table_config),
            )?),
            OutputFormat::Pmtiles => Box::new(PmtilesSink::new(
                &file_path,
                table_name,
                collect_columns_for_table(table_config)?,
                pmtiles,
            )?),
        };

        tracing::info!(
            "Sink: {} -> {:?} ({} columns)",
            table_name,
            file_path,
            table_config.columns.len()
        );

        sinks.insert(table_name.clone(), Arc::new(Mutex::new(sink)));
    }

    Ok(sinks)
}

/// The table of a single-table configuration.
fn only_table(config: &CompiledConfig) -> Result<&CompiledTable> {
    config
        .tables
        .values()
        .next()
        .ok_or_else(|| anyhow!("No tables defined in config"))
}

pub fn collect_columns(config: &CompiledConfig) -> Result<Vec<ColumnSpec>> {
    collect_columns_for_table(only_table(config)?)
}

/// The columns of a table's output, in the order of the table's columns:
/// the order of the values of its rows, which is by name (see
/// [`CompiledTable::new`]). A sink finds a row's value for a column by the
/// column's position, so the two must not be ordered apart.
fn collect_columns_for_table(table: &CompiledTable) -> Result<Vec<ColumnSpec>> {
    Ok(table
        .columns
        .iter()
        .map(|col| ColumnSpec {
            name: col.name.clone(),
            col_type: col.col_type,
            cardinality: source_cardinality(&col.source),
        })
        .collect())
}

/// The names of a table's columns, in the order of the values of its rows.
fn table_column_names(table: &CompiledTable) -> Vec<String> {
    table.columns.iter().map(|col| col.name.clone()).collect()
}

fn column_names(config: &CompiledConfig) -> Result<Vec<String>> {
    Ok(table_column_names(only_table(config)?))
}

/// How often the values of a column with this source repeat, as far as the
/// source alone says. Only what is distinct by construction counts: an
/// element ID, the metadata object that contains it, a way's node list.
/// Timestamps, changesets and free text such as names repeat more or less,
/// depending on the input, and are left to the sink.
fn source_cardinality(source: &ColumnSource) -> Cardinality {
    match source {
        ColumnSource::Meta(field) if field.parse() == Ok(MetadataField::Id) => {
            Cardinality::Distinct
        }
        ColumnSource::AllMeta | ColumnSource::Refs => Cardinality::Distinct,
        ColumnSource::Meta(_)
        | ColumnSource::Tag(_)
        | ColumnSource::AllTags
        | ColumnSource::Mapping(_)
        | ColumnSource::ConstString(_)
        | ColumnSource::ConstInteger(_)
        | ColumnSource::ConstFloat(_)
        | ColumnSource::ConstJson(_)
        | ColumnSource::Cel(_) => Cardinality::Repeating,
    }
}

pub fn needs_node_store_compiled(config: &CompiledConfig) -> bool {
    config
        .tables
        .values()
        .any(|table| table.geometry.processes_ways() || table.geometry.relation)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{ColumnType, CompiledColumn, GeometryConfig};
    use crate::dsl::FilterAst;

    /// A sink reads the value of its n-th column from the n-th value of a
    /// row, and the pipeline writes a row in the order of the table's
    /// columns: the two orders are one, and it is by name.
    #[test]
    fn sink_columns_are_the_table_columns_in_name_order() {
        let column = |name: &str, col_type| CompiledColumn {
            name: name.to_string(),
            source: ColumnSource::Tag(name.to_string()),
            col_type,
        };
        let table = CompiledTable::new(
            "t".to_string(),
            FilterAst::True,
            vec![
                column("osm_id", ColumnType::Integer),
                column("name", ColumnType::String),
                column("Zone", ColumnType::String),
                column("height", ColumnType::Float),
            ],
            GeometryConfig::default(),
        );
        let expected = ["Zone", "height", "name", "osm_id"];
        let compiled: Vec<&str> = table.columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(compiled, expected);
        assert_eq!(table_column_names(&table), expected);
        let specs = collect_columns_for_table(&table).unwrap();
        let spec_names: Vec<&str> = specs.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(spec_names, expected);
        let types: Vec<ColumnType> = specs.iter().map(|c| c.col_type).collect();
        assert_eq!(
            types,
            [
                ColumnType::String,
                ColumnType::Float,
                ColumnType::String,
                ColumnType::Integer
            ]
        );
    }

    #[test]
    fn only_sources_distinct_by_construction_are_distinct() {
        let meta = |field: &str| ColumnSource::Meta(field.to_string());
        for source in [meta("id"), ColumnSource::AllMeta, ColumnSource::Refs] {
            assert_eq!(
                source_cardinality(&source),
                Cardinality::Distinct,
                "{source:?}"
            );
        }
        for source in [
            meta("version"),
            meta("timestamp"),
            meta("changeset"),
            meta("uid"),
            meta("user"),
            meta("type"),
            meta("no such field"),
            ColumnSource::Tag("name".to_string()),
            ColumnSource::Tag("highway".to_string()),
            ColumnSource::AllTags,
            ColumnSource::Mapping("class".to_string()),
            ColumnSource::ConstString("x".to_string()),
            ColumnSource::ConstInteger(1),
            ColumnSource::ConstFloat(1.0),
            ColumnSource::ConstJson(serde_json::json!({})),
        ] {
            assert_eq!(
                source_cardinality(&source),
                Cardinality::Repeating,
                "{source:?}"
            );
        }
    }
}
