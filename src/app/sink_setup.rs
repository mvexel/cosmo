use anyhow::{anyhow, Context, Result};
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

use crate::config::{ColumnSource, CompiledConfig, CompiledTable};
use crate::failure;
use crate::metadata::MetadataField;
use crate::sinks::{
    Cardinality, ColumnSpec, CsvWktSink, DataSink, GeoJsonSink, GeoJsonlSink, GeoParquetSink,
    GeoParquetVersion, MapRouletteSink, OutputFormat, ParquetCompression,
};

use super::reporting::output_format_label;

pub type SinkMap = HashMap<String, Arc<Mutex<Box<dyn DataSink>>>>;

pub fn init_sink(
    format: &OutputFormat,
    output: &Path,
    config: &CompiledConfig,
    include_properties: bool,
    geoparquet_version: GeoParquetVersion,
    parquet_compression: ParquetCompression,
    parquet_row_group_rows: usize,
) -> Result<Box<dyn DataSink>> {
    match format {
        OutputFormat::GeoJson => {
            if output == Path::new("-") {
                return Err(failure::input(anyhow!(
                    "CLI: GeoJSON output to stdout is not supported; use geojsonl instead"
                )));
            }
            tracing::info!("Sink: {} -> {:?}", output_format_label(format), output);
            Ok(Box::new(GeoJsonSink::new(output)?))
        }
        OutputFormat::GeoJsonl => {
            if output == Path::new("-") {
                tracing::info!("Sink: {} -> stdout", output_format_label(format));
                Ok(Box::new(GeoJsonlSink::stdout()?))
            } else {
                tracing::info!("Sink: {} -> {:?}", output_format_label(format), output);
                Ok(Box::new(GeoJsonlSink::new(output)?))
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
                Ok(Box::new(MapRouletteSink::stdout()?))
            } else {
                tracing::info!("Sink: {} -> {:?}", output_format_label(format), output);
                Ok(Box::new(MapRouletteSink::new(output)?))
            }
        }
    }
}

pub fn init_sinks(
    format: &OutputFormat,
    output_dir: &Path,
    config: &CompiledConfig,
    include_properties: bool,
    geoparquet_version: GeoParquetVersion,
    parquet_compression: ParquetCompression,
    parquet_row_group_rows: usize,
) -> Result<SinkMap> {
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
            OutputFormat::GeoJson => Box::new(GeoJsonSink::new(&file_path)?),
            OutputFormat::GeoJsonl => Box::new(GeoJsonlSink::new(&file_path)?),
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
            OutputFormat::MapRoulette => Box::new(MapRouletteSink::new(&file_path)?),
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

pub fn collect_columns(config: &CompiledConfig) -> Result<Vec<ColumnSpec>> {
    let table = config
        .tables
        .values()
        .next()
        .ok_or_else(|| anyhow!("No tables defined in config"))?;
    collect_columns_for_table(table)
}

fn collect_columns_for_table(table: &CompiledTable) -> Result<Vec<ColumnSpec>> {
    let mut columns: Vec<ColumnSpec> = table
        .columns
        .iter()
        .map(|col| ColumnSpec {
            name: col.name.clone(),
            col_type: col.col_type,
            cardinality: source_cardinality(&col.source),
        })
        .collect();

    columns.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(columns)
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
