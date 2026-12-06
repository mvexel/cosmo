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
output is unchanged. Help and version requests retain Clap's ordinary output
(stdout, exit 0, no events).

**Drain stderr continuously.** Events are written synchronously; if the consumer
stops reading and the pipe fills, Cosmo blocks on the next record and the
conversion stalls. The same applies to stdout when streaming output with
`--output -`: read both pipes concurrently. Each record is written with a single
write of one complete line.

## Events

Every event has `schema_version: 1`, `cosmo_version`, and `event`. Consumers must
ignore unknown events/fields and reject unsupported schema versions.

### `validated`

`tables`: sorted table names, after successful configuration compilation.
Terminal record of a successful `validate`.

### `phase`

`phase` is one of the following, listed in emission order. Phases are skipped
when the input/configuration does not need them.

1. `initializing_outputs`
2. `prescanning_nodes` (only with `--node-cache-mode auto`, the default, when ways or relations are extracted)
3. `scanning_relations` (only when a table enables relation geometry)
4. `indexing_nodes` (only when ways or relations are extracted)
5. `extracting_features`
6. `finalizing_outputs`

### `progress`

```json
{"event":"progress","counter_id":"indexed_nodes","counter":"Pass 1/2: indexing","unit":"nodes","count":3119,"total":3119,"schema_version":1,"cosmo_version":"0.3.0"}
```

- `counter_id`: stable identifier (table below). New ids may be added.
- `unit`: what `count` and `total` count.
- `count`: work observed so far by that counter (integer).
- `total`: the final value `count` will reach, or `null` when Cosmo does not know
  it. Totals are only reported when an earlier pass over the same input already
  established them; they are never estimated, and Cosmo never reads the input an
  extra time to obtain one. When `total` is a number, the counter's last record
  on a successful run has `count == total`.
- `counter`: human-readable label. Informational only; not a stable identifier.

| `counter_id` | `unit` | Phase | Counts | `total` |
|---|---|---|---|---|
| `prescanned_nodes` | `nodes` | `prescanning_nodes` | nodes read by the auto-mode pre-scan | always `null` |
| `selected_relations` | `relations` | `scanning_relations` | relations matched by a relation-enabled table (not all relations read) | always `null` |
| `indexed_nodes` | `nodes` | `indexing_nodes` | node coordinates written to the node cache | node count from the pre-scan when it ran, else `null` |
| `processed_blocks` | `blocks` | `extracting_features` | decoded PBF data blocks handed to extraction | data block count from `indexing_nodes` when that phase ran, else `null` |

Each counter emits a record at `count: 0`, at counter-specific intervals, and a
final record when its phase ends. Parallel updates may arrive out of count
order; take the maximum. `count / total` is a fraction of that phase's work, not
of the whole run, and not an ETA: blocks differ widely in cost.

### `diagnostic`

`level` (`ERROR`, `WARN`, `INFO`, `DEBUG`, `TRACE`) and `fields` from tracing,
respecting `--verbose`/`RUST_LOG`. `fields` is an object; `fields.message` is
normally present. Numeric and boolean log fields are JSON numbers and booleans,
string fields are strings, and anything else is its debug rendering as a string.
Field names and message text are not an API and may contain local paths.

An invalid `RUST_LOG` directive does not fail the run and does not print plain
text: each rejected directive is reported as a `WARN` diagnostic with
`fields.directive`, and the remaining directives apply.

Not to be confused with `failed.diagnostics` below.

### `completed`

Terminal record of a successful `convert`; nothing is emitted after it.

- `format`: the canonical format name (`geojson`, `geojsonl`, `geoparquet`,
  `csv`, `maproulette`), which is not always the `--format` spelling: `--format
  parquet` reports `geoparquet`.
- `elapsed_seconds`: processing and finalization time.
- `artifacts`: one entry per table, sorted by table name, including empty
  tables. Each has `table`, `path`, `features`, and `bytes` (size on disk after
  the writer closed). Paths retain the supplied path's relative/absolute
  convention. Streamed artifacts have null `path` and `bytes`.

There are **no checksums** in `completed` or the manifest. The service computes
digests of the artifacts it publishes.

### `failed`

Terminal record of an unsuccessful run.

```json
{"event":"failed","code":"validation_failed","class":"input","retryable":false,"message":"CLI: Failed to compile filter config: Unknown mapping: nope","diagnostics":[{"message":"Unknown mapping: nope","table":"trees","column":"kind"}],"schema_version":1,"cosmo_version":"0.3.0"}
```

- `code`: which stage reported the failure (table below).
- `class`: why it failed, for retry decisions.
- `retryable`: `true` exactly when `class` is `environment`.
- `message`: human-readable. Not an API; may contain local paths. Do not relay
  it to end users of a hosted service.
- `diagnostics`: present only when the filter configuration is invalid; see
  below.

| `class` | Meaning | Retry guidance |
|---|---|---|
| `input` | Deterministic for the same arguments, configuration, and input file: rejected arguments, invalid configuration, malformed/truncated/unsupported PBF content, input that the chosen options cannot process (e.g. unsorted node IDs with `--node-cache-mode sparse`). | Never retry unchanged. Report to whoever supplied the request. |
| `environment` | A condition of the machine: I/O errors, disk full, permissions, missing files or directories, temp/cache directory problems, manifest publication. | Retry may succeed once the condition is fixed. Use a fresh attempt directory, back off, and bound the number of attempts: a path that never appears stays `environment` forever. |
| `internal` | Unclassified, including panics. Treat as a Cosmo bug. | Do not retry automatically. Capture the message and the pinned executable version. |

Classification is derived from typed errors, never from message text. Anything
Cosmo cannot positively classify is `internal`, so `internal` does not prove a
bug, but `input` and `environment` are deliberate.

| `code` | Exit | When | `class` |
|---|---|---|---|
| `invalid_arguments` | 2 | Clap rejected the command line (unknown option, missing/invalid value). | always `input` |
| `validation_failed` | 1 | `validate` failed. | `input`, with `diagnostics`; `environment` when the filters file is missing or cannot be read |
| `conversion_failed` | 1 | `convert` failed at any point after argument parsing. | any |
| `internal_error` | 101 | A panic. | always `internal` |

`conversion_failed` covers several things that `class` distinguishes:

- Usage errors that are only detectable after parsing are `input`: output format
  not detectable from the extension, `--geoparquet-version` with a non-GeoParquet
  format, a format that cannot be written to stdout, multi-table output to
  stdout, an output path that is not valid UTF-8, a manifest that is `-`, already
  exists, or aliases a path this run writes. All are rejected before any output
  is created.
- An invalid filter configuration is `input` and carries `diagnostics`, exactly
  as `validate` would report it.
- A configuration that is valid in general but not for the requested output is
  `input` with `diagnostics` too, although `validate` (which does not know the
  format) accepts it. Today that is a GeoParquet column named `geometry`, or
  `properties` together with `--all-tags`.
- A missing input file, a missing or unreadable filters file, a missing or
  unwritable output or manifest directory, an output path that exists but is not
  a directory, and insufficient space for the dense node cache are `environment`.

#### `failed.diagnostics`

An array of objects describing what is wrong with the filter configuration,
intended to be shown to the person who wrote the YAML. Cosmo stops at the first
problem, so today the array has one entry; consumers must accept more.

| Field | Type | Presence |
|---|---|---|
| `message` | string | always |
| `table` | string | when the problem belongs to a table |
| `column` | string | when the problem belongs to an output column (its `name`) |
| `mapping` | string | when the problem belongs to a named mapping |
| `line` | integer, 1-based | YAML syntax/structure errors only |
| `column_number` | integer, 1-based | YAML syntax/structure errors only |

Fields that do not apply are omitted, not null. `line`/`column_number` locate a
position in the filters file; filter-expression and column errors currently
carry `table`/`column` but no position.

**Guarantee:** `diagnostics[].message` never contains the filters file path or
any other filesystem path of the machine Cosmo ran on. It is built only from
parser/compiler output and from the configuration's own content (it may quote
table names, expressions, and values the author wrote). The top-level `message`
makes no such promise.

## Exit status and terminal records

Exit codes: 0 = success, 1 = validation/conversion failure, 2 = CLI usage error,
101 = panic. A successful run ends with `validated` or `completed`; a failed run
ends with exactly one `failed`, and nothing is emitted after a terminal record.

With `--json-events` a panic on any thread is reported as `failed`/
`internal_error` instead of Rust's plain-text panic message, and the process
then exits immediately with status 101 without unwinding. Because nothing is
cleaned up on that path, a panic may leave behind temporary files (node cache
files in the temp directory, the `--node-cache` file) and partial outputs. The
caller owns scratch cleanup: give each attempt its own output directory and
`TMPDIR`, and remove both after a failed attempt.

Process termination by signal (including the bus error an operating system
raises when a memory-mapped node cache runs out of disk), aborts, or a closed
stderr pipe may prevent a terminal record. Always inspect the exit status; event
delivery alone is not proof of success. The worker should map signals, timeouts,
and missing manifests to its own job errors.

Known limitation: Cosmo routes its own output through the event stream, but does
not audit third-party libraries. A dependency that writes directly to stderr
would produce a non-JSON line. Consumers should skip lines that do not parse
rather than fail the job on them.

## Manifest

`--manifest PATH` publishes the same `completed` object as a JSON file after all
sinks finalize and close. It is validated before any work starts:

- it must not be `-` and must not already exist;
- its parent directory must exist and be writable;
- after resolving symlinks, it must not equal an output file, the output path
  itself (the multi-table output directory), or the `--node-cache` path.

A dangling symlink at the manifest path counts as "already exists". In a
fresh-directory-per-attempt model the caller must create the manifest's parent
directory before starting Cosmo; a missing parent is an `environment` failure.

Other aliases are not detected up front and surface late, at publication, after
the conversion has run: a hard link, a name that differs from an output only by
case on a case-insensitive filesystem, or a file something else created at the
manifest path during the run. Publication then finds the destination occupied
and fails with class `input` (the same command would collide again); any other
publication failure is `environment`. Publication writes a temporary file
(`.cosmo-manifest-*`) in the manifest's directory only after the conversion has
succeeded, then persists it atomically without clobbering. No temporary file
exists during the conversion, so a killed process leaves none behind unless it
is killed during publication itself. The manifest is created with ordinary file
permissions (`0666` filtered by the umask), like the outputs.

Failed conversions have no new manifest, but may leave partial output files. Do
not reuse attempt directories. A manifest publication failure makes the command
fail even if data files exist.

The manifest is a completion record, not a durability proof: the manifest file
itself is synced before it is published, but output data files are not
fsynced. A service that needs durability across power loss must sync or
re-verify the artifacts itself.

## Paths and table names

Multi-table output uses a directory containing `<table>.<extension>`; a single
table uses the supplied file and its name is never used as a file name. When a
configuration defines more than one table, names are validated at compile time
(`validate` and `convert`): a name must be non-empty, must not be `.` or `..`,
must not contain `/`, `\`, or NUL, and no two names may differ only by simple
case (compared after Unicode lowercasing). This keeps every table's file inside
the output directory. It does not predict every filesystem's folding rules:
names that collide only under Unicode normalization or full case folding (for
example `straße`/`STRASSE`, or NFC vs NFD forms) can still share one file on a
case-insensitive or normalizing filesystem, and the run reports success.
Single-table configurations have no name restriction. Other characters are
allowed; a service with stricter filename rules should apply them itself.
Column names must be unique within a table. Pass an argument vector
rather than a shell command, and control all filesystem paths. Output paths must
be valid UTF-8 whenever `--json-events` or `--manifest` is used.

Dataset timestamps, checksums, storage URLs, and retention belong to the service.
The service should pin both executable version and digest: development builds
may share a package version while implementing different contracts.

## Input integrity

Cosmo does not verify that the input is complete. PBF is a plain sequence of
blobs with no trailer or total count, so a file truncated exactly at a blob
boundary, or an empty file, converts "successfully" with fewer (or zero)
features and a normal `completed` record. Only truncation inside a blob body is
detected (class `input`). The service must verify the input's size or digest
against its source before trusting the result.

## Not yet in the contract

**Node cache reuse across runs.** Every `convert` that extracts ways or relations
rebuilds its node cache from the input. There is no way to reuse a cache from an
earlier run, and nothing keys a cache to an input snapshot:

- `--node-cache PATH` only chooses where the *dense* cache file is placed. It is
  ignored by the sparse and memory modes (including when `auto` selects them).
- The file at that path is created or truncated at the start of every run and
  fully rewritten during `indexing_nodes`. An existing file is never read.
- The file has no header, version, or record of which input produced it, and it
  is not deleted when the run ends. It is a sparse file of 8 bytes per
  node ID up to the dense limit (`--node-cache-max-nodes`, or the pre-scanned
  maximum node ID in auto mode).
- Without `--node-cache`, caches are temporary files that are removed on exit.

Consequently, do not share a `--node-cache` path between concurrent runs, and
do not treat a leftover cache file as valid for any input.
