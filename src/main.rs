mod app;
mod config;
mod dsl;
mod events;
mod expr;
mod failure;
mod mapping;
mod metadata;
mod multipolygon;
mod oom;
mod pipeline;
mod resources;
mod sinks;
mod storage;
mod utils;

use anyhow::{Context, Result};
use clap::Parser;
use std::collections::HashMap;
use std::process::ExitCode;
use std::sync::{Arc, Mutex};

/// Observes failed allocations for the `out_of_memory` record (see `oom`).
/// Generic over the allocator it wraps, should that ever stop being `System`.
#[global_allocator]
static GLOBAL: oom::Reporting<std::alloc::System> = oom::Reporting(std::alloc::System);

use app::{
    index_nodes, init_sink, init_sinks, needs_node_store_compiled, node_cache_report,
    open_node_cache_file, process_pbf, summarize_filters_compiled, verify_node_cache, Cli,
    Commands, ConvertArgs, FormatOptions, IndexNodesArgs, InputFormat, OutputFormat, ValidateArgs,
};
use config::{FiltersConfig, RuntimeConfig};

fn main() -> ExitCode {
    // Clap owns the flag. This argv scan exists only so a command line Clap
    // rejects can still be reported as JSON; it is discarded after parsing.
    events::enable(std::env::args_os().any(|arg| {
        arg.to_str()
            .is_some_and(|arg| arg == "--json-events" || arg.starts_with("--json-events="))
    }));
    let cli = match Cli::try_parse() {
        Ok(cli) => cli,
        Err(error) => {
            if events::enabled() && error.use_stderr() {
                events::emit(events::invalid_arguments(error.to_string()));
                return ExitCode::from(2);
            }
            error.exit();
        }
    };
    events::enable(cli.json_events);
    if events::enabled() {
        events::install_panic_hook();
        oom::install();
    }
    let failure_code = match &cli.command {
        Commands::Validate(_) => "validation_failed",
        Commands::Convert(_) => "conversion_failed",
        Commands::IndexNodes(_) => "indexing_failed",
    };
    match run(cli) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            if events::enabled() {
                // The cause can name a more specific code than the command does.
                let code = failure::code(&e).unwrap_or(failure_code);
                events::emit(events::failed(code, &e));
            } else {
                eprintln!("Error: {e:#}");
            }
            ExitCode::FAILURE
        }
    }
}

fn run(cli: Cli) -> Result<()> {
    /*
    ******************
    Initialize logging
    ******************
    */
    let level = if cli.verbose {
        tracing::Level::INFO
    } else {
        tracing::Level::WARN
    };

    let builder = tracing_subscriber::EnvFilter::builder().with_default_directive(level.into());
    if events::enabled() {
        use tracing_subscriber::prelude::*;
        // `from_env_lossy` reports bad RUST_LOG directives as plain text on stderr,
        // which would corrupt the event stream. Same lossy result, reported as JSON.
        let (filter, ignored) =
            json_log_filter(&builder, &std::env::var("RUST_LOG").unwrap_or_default());
        tracing_subscriber::registry()
            .with(filter)
            .with(events::JsonLayer)
            .init();
        for (directive, reason) in ignored {
            // Emitted directly: the filter being configured must not be able to hide it.
            events::emit(serde_json::json!({
                "event": "diagnostic", "level": "WARN",
                "fields": {
                    "message": format!("ignoring invalid RUST_LOG directive: {reason}"),
                    "directive": directive
                }
            }));
        }
    } else {
        tracing_subscriber::fmt()
            .with_env_filter(builder.from_env_lossy())
            .with_writer(std::io::stderr)
            .init();
    }

    // Peak memory is reported by the commands that end with `completed`.
    if !matches!(cli.command, Commands::Validate(_)) {
        resources::start();
    }
    match cli.command {
        Commands::Validate(args) => run_validate(args),
        Commands::Convert(args) => run_convert(args, cli.verbose),
        Commands::IndexNodes(args) => run_index_nodes(args),
    }
}

fn run_index_nodes(args: IndexNodesArgs) -> Result<()> {
    if InputFormat::detect(&args.input)? == InputFormat::Mosaic {
        return Err(failure::input(anyhow::anyhow!(
            "CLI: index-nodes requires an OSM PBF input. Mosaic contains inline geometry."
        )));
    }
    if let Some(jobs) = args.jobs {
        rayon::ThreadPoolBuilder::new()
            .num_threads(jobs)
            .build_global()
            .context("CLI: Failed to initialize thread pool")?;
    }
    // Clap guarantees exactly one of --output (build) and --verify (check).
    let path = args
        .verify
        .as_ref()
        .or(args.output.as_ref())
        .context("CLI: index-nodes needs --output or --verify")
        .map_err(failure::input)?;
    if events::enabled() && path.to_str().is_none() {
        return Err(failure::input(anyhow::anyhow!(
            "CLI: the node cache path must be valid UTF-8 with --json-events"
        )));
    }
    let start = std::time::Instant::now();
    let info = if args.verify.is_some() {
        verify_node_cache(path, &args.input, args.full)?
    } else {
        index_nodes(&args.input, path, args.input_sha256, args.build_layout()?)?
    };
    let elapsed = start.elapsed();
    let report = node_cache_report(path, &info);
    if events::enabled() {
        // `completed` is the terminal record: nothing is emitted after it.
        events::emit(serde_json::json!({
            "event": "completed", "elapsed_seconds": elapsed.as_secs_f64(), "node_cache": report,
            "resources": resources::finish()
        }));
    } else {
        println!("{report:#}");
    }
    Ok(())
}

/// Parse RUST_LOG like `from_env_lossy`, but return rejected directives (with the
/// parser's reason) instead of printing them.
fn json_log_filter(
    builder: &tracing_subscriber::filter::Builder,
    directives: &str,
) -> (tracing_subscriber::EnvFilter, Vec<(String, String)>) {
    let mut valid = Vec::new();
    let mut ignored = Vec::new();
    for directive in directives.split(',').filter(|s| !s.is_empty()) {
        match builder.parse(directive) {
            Ok(_) => valid.push(directive),
            Err(error) => ignored.push((directive.to_owned(), error.to_string())),
        }
    }
    // Every directive was accepted on its own, so the lossy parser has nothing to print.
    (builder.parse_lossy(valid.join(",")), ignored)
}

fn run_validate(args: ValidateArgs) -> Result<()> {
    if !args.filters.exists() {
        return Err(failure::environment(anyhow::anyhow!(
            "Filter configuration file not found: {:?}\n\
             Hint: Check the path or set COSMO_FILTERS environment variable.",
            args.filters
        )));
    }

    /*
    ******************
    Load filter config
    ******************
    */
    let filters = FiltersConfig::load(&args.filters).with_context(|| {
        format!(
            "Failed to load filter configuration from {:?}",
            args.filters
        )
    })?;
    let compiled = Arc::new(
        filters
            .compile()
            .context("CLI: Failed to compile filter config")?,
    );

    // feedback to user about the filters
    let summary = summarize_filters_compiled(&compiled);
    tracing::info!("Config: {}", summary);

    // Log each table's details (verbose only)
    for (table_name, table) in &compiled.tables {
        tracing::info!(
            "  - Table '{}': {} columns (nodes: {}, ways: {}, relations: {})",
            table_name,
            table.columns.len(),
            table.geometry.node,
            table.geometry.processes_ways(),
            table.geometry.relation
        );
    }

    // Always print success message to stdout
    if events::enabled() {
        let mut tables: Vec<_> = compiled.tables.keys().cloned().collect();
        tables.sort();
        events::emit(serde_json::json!({"event": "validated", "tables": tables}));
    } else {
        println!("✓ Configuration is valid");
    }

    Ok(())
}

fn run_convert(args: ConvertArgs, verbose: bool) -> Result<()> {
    /*
    *********************
    Initialize thread pool
    *********************
    */
    if let Some(jobs) = args.jobs {
        rayon::ThreadPoolBuilder::new()
            .num_threads(jobs)
            .build_global()
            .context("CLI: Failed to initialize thread pool")?;
    }

    /*
    ******************
    Validate input files
    ******************
    */
    if !args.input.exists() {
        return Err(failure::environment(anyhow::anyhow!(
            "Input file not found: {:?}\n\
             Hint: Check the path or set COSMO_INPUT environment variable.",
            args.input
        )));
    }
    if !args.filters.exists() {
        return Err(failure::environment(anyhow::anyhow!(
            "Filter configuration file not found: {:?}\n\
             Hint: Check the path or set COSMO_FILTERS environment variable.",
            args.filters
        )));
    }

    /*
    ******************
    Load filter config
    ******************
    */
    let filters = FiltersConfig::load(&args.filters).with_context(|| {
        format!(
            "Failed to load filter configuration from {:?}",
            args.filters
        )
    })?;
    let compiled = Arc::new(
        filters
            .compile()
            .context("CLI: Failed to compile filter config")?,
    );

    // feedback to user about the filters
    let summary = summarize_filters_compiled(&compiled);
    tracing::info!("Config: {}", summary);

    // Log each table's details
    for (table_name, table) in &compiled.tables {
        tracing::info!(
            "  - Table '{}': {} columns (nodes: {}, ways: {}, relations: {})",
            table_name,
            table.columns.len(),
            table.geometry.node,
            table.geometry.processes_ways(),
            table.geometry.relation
        );
    }

    /*
    *************************
    Initialize runtime config
    *************************
    */
    let runtime_defaults = RuntimeConfig::default();
    let runtime = Arc::new(RuntimeConfig {
        node_cache_mode: args
            .node_cache_mode
            .unwrap_or(runtime_defaults.node_cache_mode),
        node_cache_max_nodes: args
            .node_cache_max_nodes
            .unwrap_or(runtime_defaults.node_cache_max_nodes),
        all_tags: args.all_tags,
        bbox: args.bbox,
        missing_node_policy: args.missing_nodes,
        missing_nodes: Arc::default(),
    });

    // Log bbox filter if active
    if let Some([min_lon, min_lat, max_lon, max_lat]) = runtime.bbox {
        tracing::info!(
            "Bbox filter: [{}, {}, {}, {}]",
            min_lon,
            min_lat,
            max_lon,
            max_lat
        );
    }

    // Detect format from extension if not provided
    let format = args
        .format
        .or_else(|| {
            let ext = args.output.extension()?.to_str()?;
            OutputFormat::from_extension(ext)
        })
        .context("CLI: Could not detect output format from extension; use --format")
        .map_err(failure::input)?;

    if args.geoparquet_version.is_some() && format != OutputFormat::GeoParquet {
        return Err(failure::input(anyhow::anyhow!(
            "CLI: --geoparquet-version requires GeoParquet output"
        )));
    }
    let geoparquet_version = args.geoparquet_version.unwrap_or_default();
    if args.parquet_compression.is_some() && format != OutputFormat::GeoParquet {
        return Err(failure::input(anyhow::anyhow!(
            "CLI: --parquet-compression requires GeoParquet output"
        )));
    }
    let parquet_compression = args.parquet_compression.unwrap_or_default();
    if args.parquet_row_group_rows.is_some() && format != OutputFormat::GeoParquet {
        return Err(failure::input(anyhow::anyhow!(
            "CLI: --parquet-row-group-rows requires GeoParquet output"
        )));
    }
    let parquet_row_group_rows = args
        .parquet_row_group_rows
        .unwrap_or(sinks::DEFAULT_ROW_GROUP_ROWS);
    if (args.min_zoom.is_some() || args.max_zoom.is_some()) && format != OutputFormat::Pmtiles {
        return Err(failure::input(anyhow::anyhow!(
            "CLI: --min-zoom and --max-zoom require PMTiles output"
        )));
    }
    let pmtiles =
        sinks::PmtilesOptions::new(args.min_zoom, args.max_zoom).map_err(failure::input)?;

    let input_format = InputFormat::detect(&args.input)?;
    let outputs = events::output_paths(&compiled, &args.output, format);
    if input_format == InputFormat::Mosaic && args.node_cache_file.is_some() {
        return Err(failure::input(anyhow::anyhow!(
            "CLI: --node-cache-file applies to OSM PBF inputs. Mosaic contains inline geometry."
        )));
    }
    #[cfg(unix)]
    let mosaic = if input_format == InputFormat::Mosaic {
        Some(app::MosaicInput::open(
            &args.input,
            outputs.values().map(|p| p.as_path()),
        )?)
    } else {
        None
    };
    #[cfg(not(unix))]
    if input_format == InputFormat::Mosaic {
        return Err(failure::input(anyhow::anyhow!(
            "CLI: Mosaic input is supported on Unix platforms"
        )));
    }
    // An explicit PBF cache is verified before creating any output.
    let persisted_nodes = if input_format == InputFormat::Pbf {
        open_node_cache_file(&args)?
    } else {
        None
    };

    // Completion records are only built for the subprocess contract; a plain CLI
    // run never depends on being able to describe its outputs as JSON.
    let report_completion = events::enabled() || args.manifest.is_some();
    if report_completion {
        events::check_reportable(&outputs)?;
    }
    let manifest = args
        .manifest
        .as_ref()
        .map(|path| {
            // Everything this run writes: per-table files, the (multi-table)
            // output directory itself, and an explicit node cache file.
            let mut reserved: Vec<&std::path::Path> =
                outputs.values().map(|p| p.as_path()).collect();
            reserved.push(&args.output);
            reserved.extend(args.node_cache.as_deref());
            events::ManifestWriter::new(path, &reserved)
        })
        .transpose()?;
    events::phase("initializing_outputs");
    let format_options = FormatOptions {
        include_properties: runtime.all_tags,
        geoparquet_version,
        parquet_compression,
        parquet_row_group_rows,
        pmtiles,
    };
    let sinks = if compiled.tables.len() == 1 {
        // Single table mode: support stdout and file output
        let (table_name, _) = compiled.tables.iter().next().unwrap();
        let sink = init_sink(&format, &args.output, &compiled, format_options)?;
        let mut map = HashMap::new();
        map.insert(table_name.clone(), Arc::new(Mutex::new(sink)));
        map
    } else {
        // Multi-table mode: require directory
        init_sinks(&format, &args.output, &compiled, format_options)?
    };

    /*
    ************************
    Main processing pipeline
    ************************
    */
    let needs_nodes = needs_node_store_compiled(&compiled);
    let missing_nodes = Arc::clone(&runtime.missing_nodes);
    let missing_node_policy = runtime.missing_node_policy;
    let start = std::time::Instant::now();
    let run_pbf = || {
        process_pbf(
            &args,
            verbose,
            Arc::clone(&compiled),
            Arc::clone(&runtime),
            sinks.clone(),
            needs_nodes,
            persisted_nodes,
        )
    };
    #[cfg(unix)]
    let match_counts = match mosaic {
        Some(input) => input.convert(&compiled, &runtime, sinks.clone())?,
        None => run_pbf()?,
    };
    #[cfg(not(unix))]
    let match_counts = run_pbf()?;

    /*
    ********************
    Clean up and metrics
    ********************
    */
    events::phase("finalizing_outputs");
    for sink in sinks.values() {
        let mut s = sink
            .lock()
            .map_err(|e| anyhow::anyhow!("Sink lock poisoned: {e}"))?;
        s.finish().context("Pipeline: Failed to finalize sink")?;
    }

    // Close writers before reporting file sizes or publishing a success manifest.
    drop(sinks);
    let elapsed = start.elapsed();
    let total_features: u64 = match_counts.values().sum();
    tracing::info!(
        "Done! Processed {} total features in {:.2}s ({} features/s)",
        total_features,
        elapsed.as_secs_f64(),
        (total_features as f64 / elapsed.as_secs_f64()) as u64
    );
    for (table_name, count) in &match_counts {
        tracing::info!("  - Table '{}': {} features", table_name, count);
    }

    // `completed` is the terminal record: nothing is emitted after it.
    if report_completion {
        let artifacts = events::artifacts(&outputs, &match_counts)?;
        let missing_nodes = missing_nodes.snapshot();
        let mut completion = serde_json::json!({
            "event": "completed", "schema_version": 1,
            "cosmo_version": env!("CARGO_PKG_VERSION"),
            "format": format.metadata().canonical_name,
            "elapsed_seconds": elapsed.as_secs_f64(), "artifacts": artifacts,
            "missing_node_refs": missing_nodes.missing_node_refs,
            "ways_with_missing_nodes": missing_nodes.ways_with_missing_nodes,
            "missing_nodes": missing_node_policy.as_str(),
            "ways_dropped_missing_nodes": missing_nodes.ways_dropped_missing_nodes,
            "resources": resources::finish()
        });
        // Format-level detail, present only for GeoParquet output.
        if format == OutputFormat::GeoParquet {
            completion["parquet_compression"] = parquet_compression.to_string().into();
            completion["parquet_row_group_rows"] = parquet_row_group_rows.into();
        }
        // And only for PMTiles output.
        if format == OutputFormat::Pmtiles {
            completion["min_zoom"] = pmtiles.min_zoom.into();
            completion["max_zoom"] = pmtiles.max_zoom.into();
        }
        if let Some(manifest) = manifest {
            manifest.finish(&completion)?;
        }
        events::emit(completion);
    }

    Ok(())
}
