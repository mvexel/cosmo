# Subprocess integration contract (schema version 1)

Cosmo remains a standalone converter. A service owns datasets, job IDs, queues,
retries, resource limits, cancellation, and publishing artifacts. Run a pinned
Cosmo executable in a fresh directory for each attempt. Cosmo is currently a
binary crate, not an importable Rust library.

```sh
cosmo --json-events validate filters.yaml
cosmo --json-events convert --input region.osm.pbf --filters filters.yaml \
  --output result.parquet --format parquet --jobs 2 --manifest manifest.json
```

`--json-events` is global and opt-in. Stderr contains newline-delimited JSON,
including diagnostics; stdout remains reserved for output data. Validation in
this mode writes its result to stderr and leaves stdout empty. Normal human
output is unchanged. Help and version requests retain Clap's ordinary output.

Every event has `schema_version: 1`, `cosmo_version`, and `event`. Consumers must
ignore unknown events/fields and reject unsupported schema versions. Events:

- `validated`: sorted `tables` names after successful configuration compilation.
- `phase`: `phase` is `prescanning_nodes`, `scanning_relations`, `indexing_nodes`,
  `extracting_features`, `initializing_outputs`, or `finalizing_outputs`.
  Phases can be skipped depending on the input/configuration.
- `progress`: `counter` is a descriptive label and `count` is work observed by
  that counter. Labels are informational, not stable identifiers. Parallel
  updates may arrive out of count order. These are not percentages or ETAs.
- `diagnostic`: `level` and `fields` from tracing, respecting verbosity/RUST_LOG.
- `completed`: output `format`, `elapsed_seconds` (processing/finalization), and
  `artifacts`. Each artifact has `table`, `path`, `features`, and `bytes`.
  Paths retain the supplied path's relative/absolute convention. Streamed
  artifacts have null `path` and `bytes`. Empty tables are included.
- `failed`: stable `code` and human-readable `message`. Codes are
  `invalid_arguments`, `validation_failed`, or `conversion_failed`; error
  messages are not an API and may contain local paths.

Exit codes: 0 = success, 1 = validation/conversion failure, 2 = CLI usage error.
Process termination, panics, or a closed stderr pipe may prevent a terminal
record. Always inspect the exit status; event delivery alone is not proof of
success. The worker should map signals, timeouts, and missing manifests to its
own job errors.

`--manifest PATH` publishes the same `completed` object as a JSON file after all
sinks finalize and close. The destination must not exist or alias an output;
its parent directory must exist. Publication uses a temporary file in that
parent and an atomic no-clobber persist. Failed conversions have no new
manifest, but may leave partial output files. Do not reuse attempt directories.
A manifest publication failure makes the command fail even if data files exist.

Multi-table output uses a directory; a single table uses the supplied file.
Services should validate table names before using them as filenames, pass an
argument vector rather than a shell command, and control all filesystem paths.
Dataset timestamps, checksums, storage URLs, and retention belong to the service.
The service should pin both executable version and digest: development builds
may share a package version while implementing different contracts.
