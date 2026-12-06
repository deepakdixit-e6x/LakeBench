# ADR-0004: Dataset pipeline and engine-independent loaders

Status: accepted (2026-12-02). Follows ADR-0003 (dataset manifest and checks).

## Context

LakeBench generates benchmark data (Parquet or native text files) and, today, turns it
into tables in two unrelated ways:

- each load-capable engine's `load` phase writes Delta itself, and ClickBench repeats the
  same type fixes in seven `engine_impl` modules (which already disagree: DuckDB converts
  only `EventDate`, Daft also casts binary and timestamps);
- dbOlympics has its own `prepare_delta_tables`, a Delta writer hard-wired to its layout.

Query-only engines (e6data, Snowflake, Trino/Galaxy, ClickHouse, DataFusion) never load;
they query tables their catalog already exposes. The service needs to generate data and
load it into a table format (Delta now, Iceberg next) without tying either step to an
engine, on local disk or object storage.

## Decision

### 1. Pipeline of engine-independent stages

```
generator ──files──▶ loader ──tables──▶ (registration, later) ──▶ benchmark (engine)
raw manifest        table manifest
(parquet/native)    (delta/iceberg, derived_from)
```

Generators and loaders never talk to an engine. Engines meet the data at query time
(remote engines through their catalog, embedded engines by path). The existing engine
`load` mode stays, for benchmarking an engine's own load.

### 2. Table sources (benchmark side) and loaders (format side)

A **table source** says, per table: the data files, the source Arrow schema, the target
Arrow schema, an optional per-batch transform, and the expected row count. Built-in
sources exist for TPC-H, TPC-DS, dbOlympics and ClickBench:

| Benchmark | Files under `<root>/<table>/` | Target schema | Transform |
|---|---|---|---|
| TPC-H, TPC-DS | `*.parquet` (recursive) | the files' schema (all files must agree) | none; Arrow view types normalized |
| dbOlympics | `{5 periods}.parquet` | `schema.json` | none (files must match exactly) |
| ClickBench | `hits/*.parquet` | canonical types | binary → UTF-8 string, `EventDate` uint16 days → date, `*EventTime` int64 seconds → timestamp(us, UTC) |

A **loader** writes any table source into one table format. Adding a format adds one
loader and every benchmark gets it; adding a benchmark adds one source and it gets every
format. Phase 1 ships `delta_rs` (delta-rs, already pinned). Iceberg (`pyiceberg`) follows.

### 3. Any file store, by URI

Sources and targets are URIs: a local path (or `file://`) or `s3://bucket/prefix`
(including S3-compatible endpoints such as MinIO). Reading goes through `pyarrow.fs`;
Delta writing goes through delta-rs. One `storage_options` mapping (delta-rs key names,
e.g. `aws_access_key_id`, `aws_region`, `aws_endpoint_url`, `aws_allow_http`) configures
both; without it the default AWS credential chain applies. Other schemes that `pyarrow.fs`
and delta-rs both understand (`gs://`, `abfss://`) are passed through but untested.
Generators still write to local or mounted paths (the bundled `tpcgen-cli` has no
object-store output); the loader reads from there and writes to S3.

### 4. Single writer, no catalog

Datasets are written once by one loader process per table, then only read. On S3 the
loader therefore enables delta-rs's `AWS_S3_ALLOW_UNSAFE_RENAME` unless the caller
configures a locking provider or sets it. Phase 1 writes tables by path only: no
Glue/Unity/REST catalog. Registering tables for remote engines (engine-native SQL such as
Trino `register_table`, or catalog APIs) is a later, optional stage. Planned in ADR-0006 (Glue, then Unity Catalog OSS).

### 5. Output manifest and lineage

The loader returns a `lakebench.dataset/1` manifest with `format: "delta"`, one entry per
table (location URI, row count with `row_count_source: "load_write"`), and the source
dataset's identity fields (benchmark, version, scale, seed, generator). The extension
`lakebench.load` records `derived_from` (the source manifest ID, when given), the loader
ID and version, its options and the transforms applied. Layout options (file size,
compression, row groups, partitioning) are not identity, as for generators (ADR-0003);
the format is.

### 6. Row counts are checked while writing

Rows are counted as they stream. When the benchmark defines an exact count for the table
at the stated scale (`expected_row_counts`), a mismatch fails the load. Callers loading a
deliberate subset can turn the check off; the manifest then says it was not checked.

### 7. Decisions on ClickBench types

Timestamps become `timestamp(us, UTC)` (Delta `timestamp`), matching the canonical
`TIMESTAMP` (Spark semantics) rather than Daft's `timestamp_ntz`. Binary text columns are
decoded as UTF-8; values that are not valid UTF-8 are decoded with U+FFFD replacement so a
single bad value cannot abort a 100M-row load, and the number of replaced values is
recorded in the manifest.

### 8. One dataset image and dataset jobs

One image (`…-dataset`, extras `delta`, later `iceberg`) both generates and loads; it is
built for linux/amd64 and linux/arm64, each with that architecture's bundled `tpcgen-cli`. The runner accepts dataset jobs
(`datagen`, `load`, or both chained through a local folder) next to benchmark jobs; the
service catalog maps every generator and loader to that image. The release smoke-tests the
image with a TPC-H SF0.01 generate-and-load job.

## Consequences

- `lakebench.loaders` (core, upstreamable: Maybe) holds sources, storage helpers and the
  Delta loader; it needs the new `delta` extra (deltalake, Python 3.10+).
- `lakebench_api` describes loaders (`describe_loaders()`, options JSON Schema,
  `validate_loader_options()`, `describe loaders`) and the service catalog lists them.
- Next: runner job types `datagen` and `load`; the Iceberg loader; migrating dbOlympics
  `prepare_delta_tables` onto the Delta loader; optional registration.

## Addendum (2026-12-02): Iceberg loader and verification

- **`pyiceberg` loader** (extra `iceberg`, `pyiceberg[pyarrow,sql-sqlite]==0.12.0`): LakeBench
  streams Parquet data files with Iceberg field IDs (from pyiceberg's schema mapping) under
  `<table>/data/`, rolling at `target_file_size`, then registers them with `add_files` in one
  snapshot. A throwaway local SQLite catalog is used only while writing; each table is
  published by its metadata location, recorded in the manifest extension
  `lakebench.load.iceberg_metadata_locations` (engines read it directly, e.g. DuckDB
  `iceberg_scan`, or register it). Options: `mode`, `target_file_size`, `compression`,
  `compression_level`, `max_row_group_size`, `format_version` (1/2), `properties`, `batch_rows`.
  No partitioning (files are registered as written). Batches are buffered into row groups of
  `max_row_group_size` rows (default 1,048,576, like delta-rs). `error` refuses a non-empty
  folder; `overwrite` replaces only an Iceberg table (a folder with other content, e.g. a Delta
  table, is refused) and, unlike Delta, the old table is gone if the write fails. A failed load
  closes its files (S3 uploads aborted) and removes only what it wrote. `properties` may not set
  `format-version` or `write.*` (LakeBench writes the files). Local paths containing `#` or `?`
  are refused (pyiceberg treats them as URI fragments/queries).
- Iceberg has no 8/16-bit integers: they are written as 32-bit `int` (type checks treat integer
  widths as one family).
- **Verification**: `format="iceberg"` reads each table's current metadata: the location a load
  published when known (verify after load, `verify_manifest`, `metadata_locations=`), else
  `version-hint.text`, else the highest-numbered `metadata/*.metadata.json`
  (completeness: a readable current snapshot; schema: the table schema; row counts: the
  snapshot summary `total-records`, or manifest file counts). Snapshots with position or
  equality delete files report an `error` row count, as Delta tables with deletion vectors do.
- **One dataset image** carries both loaders (`DATASET_EXTRAS="delta iceberg"`); the release
  smoke test generates TPC-H SF0.01, loads it as Delta and as Iceberg, and verifies both, before
  pushing the image.
