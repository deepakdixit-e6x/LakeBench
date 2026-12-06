# Datasets: manifests, scales and checks

`lakebench.dataset` describes benchmark data and records what was checked about it. It is core
LakeBench code (Python 3.8+, no extra dependencies). Decisions are recorded in
[ADR-0003](adr/0003-dataset-manifest-and-checks.md).

## Manifest (`lakebench.dataset/1`)

`DatasetManifest` is a versioned, JSON-serializable description of one dataset:

| Field | Meaning | Identity |
|---|---|---|
| `schema` | `"lakebench.dataset/1"` | yes |
| `benchmark_id` | `tpch`, `tpcds`, `clickbench`, `dbolympics` | yes |
| `benchmark_version` | source version the data follows (TPC-H `3.0.1`, TPC-DS `4.0.0`, dbOlympics commit, ClickBench query-set pin) | yes |
| `generation_scale` | scale factor the data was generated at; `null` for ClickBench | yes |
| `seed` | generator seed (dbOlympics); `null` when the generator has none (TPC) | yes |
| `snapshot`, `periods` | dbOlympics `through-2025-Q4` and its five periods | yes |
| `schema_hash` | canonical schema hash, identical to the `lakebench_api` descriptor `schema_hash` | yes |
| `format` | `parquet`, `native`, `delta`, `iceberg`, `engine_native` | yes |
| `generator` | name, version, executable sha256, source, source revision, `identity_parameters` | name, version, sha256, source revision, identity parameters |
| `generator.parameters`, `generator.command` | layout-only settings (compression, threads, parts) and the command line | no |
| `tables` | per table: location, data files, row count and its source, periods | table names only |
| `location` | dataset root | no |
| `reference_scale` | scale of pinned reference results matching this data (dbOlympics, seed 42) | no |
| `query_scale_resolution` | a recorded `ScaleResolution` (see below) | no |
| `verification` | check results (see below) | no |
| `created_at`, `extensions` | free metadata | no |

`manifest_id` is the sha256 of the canonical JSON (sorted keys, no whitespace) of the identity
fields. Copying data elsewhere, recounting rows or adding verification keeps the ID; regenerating
at another scale, with another seed, another generator build or another table set changes it.
Integral scales serialize as integers (`1.0` and `1` give the same ID). `NaN`/`Inf` are rejected.
`from_dict` ignores unknown fields and rejects a stated `manifest_id` that does not match.

```python
from lakebench.dataset import build_manifest, verify_manifest, write_manifest

manifest = build_manifest("tpch", "/data/tpch_sf1", generation_scale=1)
manifest = verify_manifest(manifest)          # adds file-check evidence, same manifest_id
write_manifest(manifest, "/data/tpch_sf1.manifest.json")
```

Generators return a manifest without changing what they write:

| Generator | `dataset_manifest()` |
|---|---|
| `TPCHDataGenerator`, `TPCDSDataGenerator` (tpcgen-cli) | provenance from the bundled `provenance.json` (repository, commit, CLI version, binary sha256); TPC-DS `--compat c` is an identity parameter |
| `TPCDSDataGenerator(backend="duckdb")` | DuckDB version |
| `ClickBenchDataGenerator` | download source folder (identity), the target folder is the `hits` table |
| `DBOlympicsDataGenerator` | maps `lakebench_generation.json` (`expected_source_commit`, `generator_sha256`, scale, seed, snapshot, command); `source_revision_verified` is `false` because a binary cannot prove its source revision |

`manifest_from_dbolympics_generation(record, location)` maps an existing
`lakebench_generation.json` directly. Pass `DatasetManifest.manifest_id` to a benchmark as
`dataset_manifest_id=...` to record it on every runner attempt (`AttemptRecord.dataset_manifest_id`).

## Scales

Three scales are kept apart:

- **generation scale**: what the data was generated at (manifest identity);
- **query substitution scale**: whose pinned query parameters are rendered. TPC-H and TPC-DS
  ship parameter sets only for SF1000 and SF10000. ClickBench and dbOlympics queries have no
  scale parameters (`query_scale` is `null`);
- **reference-result scale**: scale of pinned expected results (dbOlympics SF1/10/100/1000 at
  seed 42).

`resolve_query_scale(benchmark, generation_scale, mode)` returns a `ScaleResolution`:

- `strict`: the generation scale must have a pinned query set, otherwise `ScaleMismatchError`.
  An unknown (`None`) generation scale never matches.
- `allow_fallback`: uses the benchmark's fallback set (SF1000) and returns `fallback=True` with
  the reason. Store `resolution.to_dict()` in the manifest (`query_scale_resolution`) or
  `resolution.to_metadata()` in workload metadata.

`TPCH`/`TPCDS` accept `query_scale_mode="strict" | "allow_fallback"`. Without it (the default)
the existing behaviour is unchanged: fall back to SF1000 with a warning. With it, strict mode fails
at construction and fallback mode records `query_set_scale_mode` and workload metadata.

## Generators (published in `lakebench_api`)

Generators are engine-independent: they write files to a local or mounted folder, and any
engine can use the result (remote engines through registered tables, embedded engines through
their `load` phase, e.g. into Delta). `lakebench_api.describe_generators()`,
`BenchmarkDescriptor.generators` and `python -m lakebench_api describe generators` publish them:

| Generator | Benchmark | Published scales | Output formats | Generator options | Requirements |
|---|---|---|---|---|---|
| `tpch_tpcgen` | TPC-H | 1, 100, 1000, 10000 | `parquet`, `native` (`.tbl`) | `target_row_group_size_mb`, `compression`, `compression_factor` (Parquet only); `table_list`, `num_threads` | bundled `tpcgen-cli` (Linux x86_64/aarch64, macOS arm64, Windows x86_64 wheels) |
| `tpcds_tpcgen` | TPC-DS | 1, 100, 1000, 10000 | `parquet`, `native` (`.dat`) | as TPC-H; `num_threads` Parquet only | bundled `tpcgen-cli` |
| `dbolympics` | dbOlympics | 1, 100, 1000, 10000 | `parquet` | `executable` (required), `seed`, `num_threads` | binary built from the pinned upstream commit |
| `clickbench_download` | ClickBench | fixed dataset | `parquet` | `partitioned_files` | network |

Each published scale states its query substitution scale, whether that is a fallback (TPC SF1
and SF100 use SF1000 parameters, so selectivity does not match the data) and whether reference
answers exist (dbOlympics: not at SF10000). The generators accept other scales
(`generation_scales`); the published list is what a service offers.

`scale_factor`, `output_format` and the target folder are generator inputs, not options.
`validate_generator_options(generator_id, options, output_format=...)` checks options against
the published JSON Schema and rejects options that do not apply to the output format.

## Loaders: generated files to tables (ADR-0004)

Loaders are engine-independent: they read a generated dataset (one folder per table) and
write each table in a format: `delta_rs` (Delta via delta-rs, extra `delta`) or `pyiceberg`
(Iceberg via pyiceberg, extra `iceberg`; see ADR-0004 addendum). Iceberg tables are published
by metadata location (`extensions["lakebench.load"]["iceberg_metadata_locations"]`).

```python
from lakebench.loaders import load_dataset

manifest = load_dataset(
    "tpch", "/data/tpch_sf100", "s3://bucket/tpch_sf100_delta", scale=100,
    options={"compression": "ZSTD", "target_file_size": 256 * 1024 * 1024},
    target_storage_options={"aws_region": "us-east-1"},
)
```

- **Any file store.** Source and target are local paths or URIs (`s3://`, including
  S3-compatible endpoints via `aws_endpoint_url`). Storage options use delta-rs key names
  and configure both reading and writing; without them the default AWS credential chain
  applies. Generators still write locally; load from there to S3.
- **Benchmarks.** TPC-H and TPC-DS (`<table>/*.parquet`), dbOlympics (five period files
  per table, checked against `schema.json`) and ClickBench (`hits/*.parquet`, with its type
  fixes applied once: binary to UTF-8, `EventDate` to date, `*EventTime` to UTC timestamp).
- **Row counts** are counted while writing and checked against the benchmark's exact
  counts at the stated `scale` (ClickBench: 99,997,497); `check_row_counts=False` for
  deliberate subsets.
- **Output** is a `lakebench.dataset/1` manifest with `format: "delta"`, table locations
  and row counts; extension `lakebench.load` records the loader, its options, the
  transforms, `derived_from` (the generator manifest ID when `source_manifest` is given) and
  any replaced invalid UTF-8 values.
- **Options** (`lakebench_api.describe_loaders()`, `validate_loader_options()`): `mode`
  (`error`/`overwrite`), `target_file_size`, `compression`, `compression_level`,
  `max_row_group_size`, `partition_by`, `configuration`, `batch_rows`.
- On S3 the loader sets `AWS_S3_ALLOW_UNSAFE_RENAME=true` (one writer per table) unless a
  locking provider is configured. No catalog registration yet: tables are written by path.

## Verifying a dataset at a location

`lakebench_api.verify_dataset(benchmark_id, location, format=, scale=, tables=, levels=,
storage_options=)` (and runner `verify` jobs, see `docs/e6/runner.md`) runs the file checks below
on a local path or `s3://` URI without an engine:

| Format | Completeness | Schema | Row count |
|---|---|---|---|
| `parquet` | data files in every table folder (dbOlympics: each period once) | every file footer vs the canonical schema | footers |
| `native` | data files present | not applicable (untyped) | line counts |
| `delta` | transaction log has commits and the latest snapshot is readable | latest snapshot schema (canonical types compared) | snapshot file statistics, else footers |
| `iceberg` | latest metadata file with a readable current snapshot | table schema (canonical types compared) | snapshot summary `total-records` (error with delete files) |

The result (`lakebench.dataset_check/2`) has a per-check, per-table outcome and an overall
`status`: `failed` if any enforced check failed, else `error` if any table could not be read, else
`passed`; `not_verifiable` when no check applied.

`schema_policy` decides how schema differences count. `"warn"` (default) keeps the schema check's
evidence (`"enforced": false`) and lists one line per table in `warnings` (missing/extra
columns, type differences); the overall status is then `passed_with_warnings`. `"fail"` makes
schema differences fail verification. Missing tables, wrong row counts and unreadable data are
never relaxed. An unreachable store is an `error`, never a
pass. `check_dataset_files`/`verify_manifest` accept `storage_options` as well.

## Checks and evidence levels

A check never infers a scale from a path, schema or catalog name: row-count expectations use only
the scale the caller passes (for example `manifest.generation_scale`). Checks only list
directories, read Parquet footers, count native lines, or run read-only `SELECT`s; they never
create, replace or write tables or files.

| Level | Meaning |
|---|---|
| `completeness` | all required tables present; dbOlympics: each of the five periods exactly once, nothing else |
| `schema` | canonical columns with compatible types (missing, extra and mismatched columns fail) |
| `row_count` | counts equal what the benchmark defines for the stated scale |
| `content` | result/content verification; produced by query validation, not by these checks |

Each `CheckResult` has `check`, `level`, `source` (`files` or `engine`), `method`, `status`,
per-table `TableResult`s, `details` and `performed_at`. Statuses: `passed`, `failed`,
`not_applicable`, `error`. The overall status is `failed` if any table failed, else `error` if any
table could not be checked, else `passed` if any table passed, else `not_applicable`; per-table
results stay available (partial completion, LB-DATA-06).

| Check | Source | Formats | Method |
|---|---|---|---|
| `files.completeness` | files | parquet, native (TPC only), delta (`_delta_log` present) | directory listing |
| `files.schema` | files | parquet (native: not applicable, untyped text) | every Parquet footer; files that disagree fail |
| `files.row_count` | files | parquet (footers), native (line count) | |
| `engine.completeness` | engine | any | table listed in `information_schema.columns` or answers `count(*)` |
| `engine.schema` | engine | any | `information_schema.columns`, type names parsed with the given SQLGlot dialect |
| `engine.row_count` | engine | any | `SELECT count(*)` per table |

File checks read each table from `table_locations[table]` when given, otherwise
`<location>/<table>`. `verify_manifest` passes each `TableEntry.location` (so a ClickBench download
folder not named `hits` verifies) and checks only the manifest's listed tables (so a subset manifest
passes completeness). `format="native"` for ClickBench or dbOlympics, which have no native layout,
is `not_applicable`.

Defined row counts: TPC-H `nation` 25, `region` 5, and `supplier`/`customer`/`part`/`partsupp`/
`orders` per SF (`lineitem` has no exact count); TPC-DS dimension tables and `inventory` at the
scale factors the TPC-DS scaling model defines (fact tables and other scales: not applicable);
ClickBench `hits` 99,997,497; dbOlympics lookup tables (their static rows in `schema.json`).
Tables without a defined count are `not_applicable` with the observed count in `details`.

Type comparison uses families (integer, decimal, float, string, binary, date, timestamp, boolean,
array). Different integer widths and decimal precision are `compatible`; a different decimal scale
or family is a mismatch, except integer vs. a scale-0 decimal (e.g. Snowflake `NUMBER(38,0)`).
Engine decimal precision and scale come from `information_schema.columns.numeric_precision` and
`numeric_scale` when the engine reports them (Snowflake's `data_type` is a bare `NUMBER`); a bare
`NUMBER`/`DECIMAL` without them has an unknown scale and is `compatible`, never a mismatch.
Unparseable engine type names are listed as unchecked. ClickBench's published Parquet stores dates
and timestamps as integers and strings as binary, so the file-level schema check compares column
names only for ClickBench.

```python
from lakebench.dataset import check_dataset_files, inspect_engine_tables

results = check_dataset_files("tpch", "/data/tpch", 1)
session = engine.open_session()
try:
    results += inspect_engine_tables(session, "tpch", scale=1, catalog="lake", schema="tpch_sf1",
                                     dialect=engine.SQLGLOT_DIALECT)
finally:
    session.close()
manifest = manifest.with_verification(results)
```

Engine inspection needs a session that streams results (native sessions: DuckDB, DataFusion,
e6data, Databricks SQL warehouse, ClickHouse, Trino, Snowflake). Engines served by the legacy
adapter report `error` without submitting any query. With `catalog=`, the catalog's own
`<catalog>.information_schema.columns` is read first (identifier quoted for the dialect); engines
with one session-wide `information_schema` (DuckDB) fall back to the unqualified view filtered by
`table_catalog`, and engines without the numeric columns (Trino) to `data_type` alone. Fallbacks
are listed in `details.information_schema_fallbacks`. Pass `schema=` when the same table name
exists in several schemas; otherwise completeness, schema and row count all report `error` for
that table. A failed `count(*)` without
`information_schema` evidence is reported as `error`, because it cannot distinguish a missing
table from a permission or engine error. Engine inspection has been run against DuckDB in tests
only; `information_schema` support on the other engines is not verified.

`lakebench_api.describe_dataset_checks()` publishes the levels, statuses, checks, manifest schema
version and identity fields for services.
