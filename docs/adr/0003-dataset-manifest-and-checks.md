# ADR-0003: Dataset manifest, scale resolution and dataset checks

- Status: Accepted (2026-12-02; recorded without review, per instruction not to block on review)
- Date: 2026-12-02
- Requirements: LB-DATA-01..04, LB-DATA-06/07, T-07; ADR-0002 `Workload.dataset_manifest_id`,
  `AttemptRecord.dataset_manifest_id`
- Tasks: 6.1 (manifest, scale policy), 6.3 (dataset checks, engine-visible inspection)
- Upstreamable: Maybe for `lakebench.dataset` (core, Python >= 3.8, no new dependencies); No for
  `lakebench_api.describe_dataset_checks()`.

## Context

Generators write data but record little about it: TPC generators write nothing, dbOlympics writes
`lakebench_generation.json`. Runs carry a scale factor but nothing that identifies the data, TPC
benchmarks silently fall back to SF1000 query parameters for other scales, and nothing reports
which checks a dataset passed. LB-DATA-03 forbids inferring scale from a schema name and requires
checks to state their level of evidence.

User-facing documentation is [docs/datasets.md](../datasets.md).

## Decisions

1. **Package**: `lakebench.dataset` in core (manifest, scale, checks), so generators and
   benchmarks use it directly and it can be pitched upstream with the execution contract. The
   service package only publishes a description (`describe_dataset_checks()`).
2. **Manifest schema** `lakebench.dataset/1`, frozen dataclasses, JSON with sorted keys,
   integral scales as integers, `NaN`/`Inf` rejected, unknown fields ignored on read.
3. **Identity**: `manifest_id` = sha256 of canonical JSON of benchmark ID and version,
   generation scale, seed, snapshot, periods, schema hash, format, table names and the generator's
   name, version, executable sha256, source revision and content-affecting parameters
   (`identity_parameters`, e.g. TPC-DS `--compat c`). Locations, files, row counts, layout
   parameters (compression, threads, parts), command lines, timestamps, scale resolutions and
   verification evidence are not identity: a copied or re-verified dataset keeps its ID. A stated
   `manifest_id` that does not match on read is an error.
4. **Format is identity**: the same logical data as Parquet and as Delta are different datasets
   for provenance, because engines read them differently.
5. **Schema hash in core**: the ADR-0001 hash definition is reimplemented in
   `lakebench.dataset._resources` with a Python 3.8 fallback (no `importlib.resources.files`).
   `lakebench_api` is unchanged; a test asserts both produce the same hash for every benchmark.
6. **Generators return, never write, manifests**: each generator gains `dataset_manifest()`,
   read-only; `run()` and its outputs are unchanged. dbOlympics maps `lakebench_generation.json`;
   its `expected_source_commit` becomes `source_revision` with `source_revision_verified=false`.
   tpcgen-cli provenance (repository, commit, CLI version, sha256) comes from the bundled
   `provenance.json` the CLI wrapper already validates.
7. **Scales**: generation, query substitution and reference-result scales are separate fields.
   `resolve_query_scale(benchmark, generation_scale, mode)` with `strict` (raise
   `ScaleMismatchError`) and `allow_fallback` (return the fallback with `fallback=True` and a
   reason, to be recorded). An unknown generation scale never matches. dbOlympics' reference scale
   is set in a manifest only for seed 42 at SF1/10/100/1000.
8. **Benchmark wiring without changing defaults**: `TPCH`/`TPCDS` take
   `query_scale_mode=None`; `None` keeps the legacy fallback-with-warning and adds no metadata.
   A mode resolves in the constructor (strict fails before anything is configured) and records
   `query_set_scale_mode` plus workload metadata. All built-in benchmarks take
   `dataset_manifest_id=None`, passed to `Workload` and so to every `AttemptRecord`.
9. **Evidence levels**: `completeness`, `schema`, `row_count`, `content`. `content` is reserved
   for query validation (task 6.2) and never produced by dataset checks. Statuses `passed`,
   `failed`, `not_applicable`, `error`; per-table results with an aggregate (failed > error >
   passed > not_applicable). Sources `files` and `engine` are separate results, never merged.
10. **No inference**: row-count expectations use only the scale the caller passes; with `None`
    only scale-independent counts are compared and observed counts are still reported. Tables
    without a defined count are `not_applicable`, not passed.
11. **Defined counts**: TPC-H fixed and per-SF tables (lineitem undefined), TPC-DS dimension
    tables and inventory at the scale model's defined SFs only (interpolated scales undefined),
    ClickBench `hits` 99,997,497, dbOlympics lookup tables from their static `schema.json` rows.
12. **Type comparison by family**: integer widths and decimal precision are `compatible`; a
    different decimal scale or family fails, except integer vs. scale-0 decimal. ClickBench's
    published Parquet types are not canonical (integers for dates, binary strings), so file-level
    ClickBench schema checks compare names only.
13. **Read-only by construction**: file checks list directories, read Parquet footers (every
    file; files that disagree fail) and count native lines. Engine inspection submits only
    `SELECT` statements (`information_schema.columns` once, `count(*)` per table) through the
    ADR-0002 session contract; identifiers and literals are rendered with SQLGlot. Sessions passed
    in stay open; engines passed in get a session that is closed afterwards.
14. **Engine evidence limits**: the legacy adapter cannot return rows, so inspection reports
    `error`. A failed `count(*)` without `information_schema` evidence is `error`, not `failed`.
    A table name found in several schemas without `schema=` is `error` for the schema check.

15. **Review of PR #22**:
    - Engine decimals use `numeric_precision`/`numeric_scale` when reported; a bare
      `NUMBER`/`DECIMAL` without them has an unknown scale and is compatible with integers and
      decimals.
    - `catalog=` reads `<catalog>.information_schema.columns` first, then the unqualified view
      filtered by `table_catalog`. Each step falls back to a `data_type`-only query when the
      engine lacks the numeric columns.
    - File checks use each table's recorded location (`table_locations`); `verify_manifest`
      defaults to the manifest's own tables.
    - The legacy adapter is detected before anything is submitted.
    - An ambiguous table name is `error` at every level.
    - `format="native"` without a native layout is `not_applicable`.

## Consequences

- Attempts can carry a stable dataset identity; services can store manifests next to results.
- A dataset generated at SF1 can be run in strict mode only by deliberately choosing
  `allow_fallback`, and that choice is recorded.
- Engine inspection depends on each engine's `information_schema`; only DuckDB is exercised in
  tests. Delta/Iceberg file-level schema and row counts are left to engine inspection.

## Alternatives considered

- **Writing a manifest from `run()`**: changes generator outputs (an extra file in the data
  folder that loaders might pick up); rejected in favour of `dataset_manifest()` plus
  `write_manifest()`.
- **Hashing table file contents into the ID**: expensive for TB-scale data and not stable across
  writers with identical logical content; generator identity is used instead.
- **Inferring scale from row counts**: contradicts LB-DATA-03.

## Addendum (2026-12-02): checks at any location, Delta snapshots

File checks read through `lakebench.loaders.storage` (local, `file://`, `s3://` with
`storage_options`), so Parquet datasets on S3 are verified without an engine. Delta datasets
are checked from their transaction log and latest snapshot (delta-rs): completeness needs
commits and a readable snapshot; schema comes from the snapshot (canonical types are compared,
including ClickBench, whose loader writes canonical types); row counts come from file
statistics, falling back to Parquet footers. Iceberg is reported as not verifiable until the
Iceberg loader exists. `lakebench_api.verify_dataset` and runner `verify` jobs expose this;
a dataset that does not verify exits 1.

## Addendum (2026-12-02): schema differences warn by default

`verify_dataset` and verify jobs take `schema_policy`: `"warn"` (default) reports schema
differences as warnings (overall `passed_with_warnings`, exit 0) while keeping the schema
check's per-table evidence (`enforced: false`); `"fail"` keeps the earlier strict behaviour.
Only real schema differences (missing/extra columns, type differences, files that disagree)
are relaxed: missing tables, unreadable data and wrong row counts are always enforced, also when
only the schema level is requested. The document format becomes `lakebench.dataset_check/2`
(new status and fields); verify jobs also put `warnings` at the top of the job result. Requested
by the user so datasets with the right tables and rows but differently typed or extra columns
are usable.
