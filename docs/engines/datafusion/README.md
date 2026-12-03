# DataFusion

Run TPC-H, TPC-DS, and ClickBench queries with an embedded
[Apache DataFusion](https://datafusion.apache.org/python/) `SessionContext`
(the `datafusion` Python package, Apache-2.0). This is the initial, query-only flavor:
it reads tables that already exist under a directory and does not load data.
Distributed DataFusion deployments are a different product and are not covered.

```bash
pip install 'lakebench[datafusion]'   # Python >= 3.10
```

The extra pins `datafusion==54.0.0` and `deltalake==1.6.2`. They must move together:
`deltalake` 1.6.2 exports a DataFusion 54 FFI table provider and refuses other
`datafusion` majors, and `datafusion` 54.1.0 already fails with that provider
(`Config value "enable_file_stream_work_stealing" not found`). Wheels exist for
macOS arm64/x86_64, Linux x86_64/aarch64 (manylinux_2_28) and Windows x86_64.

## Usage

```python
from lakebench.benchmarks import TPCH
from lakebench.engines import DataFusion

engine = DataFusion(
    # One table per sub-directory. Local paths, `file://` URIs and Windows drive paths
    # are resolved to an absolute local path.
    schema_or_working_directory_uri="/data/tpch_sf10",
    table_format="delta",                  # or "parquet"
    delta_provider="delta_table_provider", # or "arrow_dataset"
    target_partitions=8,                   # optional; DataFusion defaults to the CPU count
    batch_size=8192,                       # optional
    memory_limit="16G",                    # optional; unbounded if omitted
    memory_pool="auto",                    # "auto" (default), "fair" or "greedy"; see Memory
    config_options={"datafusion.optimizer.max_passes": "3"},  # optional, any datafusion.* key
)

benchmark = TPCH(engine=engine, scenario_name="sf10", scale_factor=10)
benchmark.run(mode="power_test")   # or mode="query"
```

`mode="load"` and `mode="load_and_query"` are rejected (`SUPPORTS_LOAD = False`).
Load the tables with another engine first, for example DuckDB, which writes Delta
through delta-rs.

### Execution contract (`lakebench.execution`)

`engine.open_session(settings)` returns a `DataFusionSession`:

- `settings` are DataFusion configuration keys (`datafusion.execution.batch_size`, ...).
  They are applied with `SET` when the session opens and restored on `close()`.
  Unknown keys fail with `ExecutionError(category="client")` and change nothing.
  `datafusion.runtime.*` keys are rejected as session settings: setting them replaces the
  memory pool or disk manager, and restoring them is not reliable. Pass `memory_limit` or
  `config_options` to the constructor instead. `datafusion.catalog.information_schema`
  is rejected everywhere, because LakeBench reads effective settings from it.
- One session may be open per engine at a time. Sessions share the engine's
  `SessionContext`, so overlapping `SET`/restore would interleave. A second
  `open_session()` raises `ExecutionError(category="client")` until the first is closed.
- `submit()` does not plan or run anything. Planning, execution and draining all
  happen while `batches()` is iterated, so they are inside the runner's timing.
  `batches()` streams `pyarrow.RecordBatch`es from `DataFrame.execute_stream()`.
- `native_id` is always `None` (embedded engine, no query ID).
- `SessionInfo.settings` records the effective `target_partitions`, `batch_size`,
  `memory_limit` and `temp_directory`, every changed setting, the table format, the
  configured provider, the provider and Delta version of each registered table, and the
  memory pool. Register tables before opening the session so they are recorded.

`execute_sql_query` (legacy benchmark path) also drains `execute_stream()` and returns
`{"row_count": "<n>"}`.

## Table providers

Different providers change scan, pushdown and statistics behaviour, so they are not
equivalent performance configurations. The provider is recorded in
`extended_engine_metadata["table_provider"]` and in session settings
(`lakebench.table_provider`, `lakebench.table_providers`).

| `table_provider` | Selected by | Mechanism |
|---|---|---|
| `native_parquet` | `table_format="parquet"` | `SessionContext.register_parquet` listing table over `<root>/<table>/` |
| `delta_table_provider` | `table_format="delta"` (default) | `deltalake.DeltaTable` registered through its `__datafusion_table_provider__` FFI export |
| `arrow_dataset` | `table_format="delta", delta_provider="arrow_dataset"` | `DeltaTable.to_pyarrow_dataset()` through DataFusion's Arrow dataset bridge |

There is no silent fallback between providers: if the Delta FFI provider cannot be
used, registration fails.

## Memory

`memory_limit` bounds DataFusion's memory pool; `memory_pool` picks its kind:

- `fair`: DataFusion's fair spill pool. Spillable operators (sorts, aggregates) get equal
  shares and spill to the OS temp directory (DataFusion's default disk manager).
- `greedy`: reservations are served first come, first served, up to the limit.
- `auto` (default): `greedy` when Delta tables are read through `arrow_dataset` (always the
  case on `s3://`), `fair` otherwise. The pool used is reported as `memory_pool`
  (`fair_spill`, `greedy` or `unbounded`); `memory_pool` without `memory_limit` is rejected.

Since e6.10, memory-bounded runs over `arrow_dataset` (including every `s3://` run) use the
greedy pool unless `memory_pool="fair"` is set, so their timings are not directly comparable
with earlier fair-pool runs. On TPC-H SF1 (all 22 queries) greedy passed every run at 3 GB
and 1 GB, while fair hung in 1 of 3 runs at 3 GB and 2 of 2 at 1 GB. Greedy can, in
principle, fail a query that fair would have spilled (one operator may take the whole pool).

Known limits with DataFusion 54 / deltalake 1.6.2 (measured on TPC-H SF1 q18, 3 GB pool):

- Arrow dataset tables with the fair pool can **hang** (no error, no progress) once
  operators start spilling: 2–6 of 8 runs. The greedy pool and an unbounded pool never hung.
- Hash-join build sides cannot spill. With the deltalake FFI provider the pool accounting
  is far above real use (q18 fails even with an 8 GB pool while the process peaks at about
  1.4 GB unbounded), so memory-bounded runs over FFI tables may need
  `config_options={"datafusion.optimizer.prefer_hash_join": "false"}` (sort-merge joins,
  which spill; about 2x slower overall on SF1) or a larger limit.

## SQL rendering

SQLGlot 30.18.0 has no DataFusion dialect. The engine renders with the `postgres`
profile, chosen by planning and running every query against the empty canonical
schema with each candidate (queries that ran without error):

| Profile | TPC-H (22) | TPC-DS (103) | ClickBench (43) |
|---|---|---|---|
| `postgres` | 22 | 102 (q90: empty-data divide by zero only) | 43 |
| `duckdb` | 21 (q1: `INTERVAL (-111) DAY`) | 100 | not tried |
| `spark`, `trino` | 13 (`date_add`/`add_months` missing) | 86 | not tried |

The canonical TPC queries are read as T-SQL. T-SQL and Postgres both treat `/` as
typed division (integer by integer is integer, which DataFusion also does) and
division by zero as an error, so SQLGlot adds no casts or `NULLIF`s. Postgres sorts
NULLs last by default, so the canonical NULL ordering is rendered explicitly as
`NULLS FIRST`. No DataFusion-specific rewrite rules are registered: no queries are
dropped, no aggregates are approximated, and filters and limits are unchanged.

## Qualification status

What the tests cover (`tests/test_datafusion_engine.py`):

- All 22 TPC-H, 103 TPC-DS and 43 ClickBench queries render, and all of them plan
  in DataFusion against empty Parquet tables built from the canonical DDL.
- On those empty tables all queries run except TPC-DS **q90**, which raises
  `Divide by zero` because both scalar-subquery counts are 0. This is the
  Postgres/T-SQL behaviour, and is kept on purpose. Real data at any advertised scale
  has non-zero counts. Sail has an engine rule that returns NULL here instead; DataFusion
  does not.
- TPC-H q1, q3, q6 and q12 on small generated data match DuckDB exactly for every
  integer and decimal column.
- TPC-H `run(mode="query")` end to end with each of the three providers, and
  identical results across providers.
- Session contract: lazy submit, streaming batches, row counts, settings applied,
  recorded and restored, and cooperative cancellation.

Not qualified yet:

- Results at real scale factors, and performance. No timings have been published.
- TPC-DS and ClickBench results on real data (only planning and empty-data execution
  have been checked).
- Remote storage. Delta tables pass `storage_options` to `deltalake`, but S3/ADLS/GCS
  have not been tested. Native Parquet accepts local paths only, because remote object
  store registration is not implemented. OneLake is not supported.
- Load modes.

## Known semantic differences

- `AVG` over `DECIMAL(p, s)` returns `DECIMAL(p+4, s+4)` truncated at the last
  digit (for example `24.666666`). Spark rounds (`24.666667`) and DuckDB returns
  `DOUBLE`. This is DataFusion's own behaviour; LakeBench does not rewrite it.
- `SUM` over integers returns `BIGINT` (DuckDB returns `HUGEINT`).

## Cancellation

datafusion-python 54 has no API to interrupt a running stream from another
thread. Its only interruption path is Python signal handling (`KeyboardInterrupt`),
which LakeBench does not use. The session therefore declares `cancellation="cooperative"`. `cancel()` returns
`unsupported`, and a pending cancel is enforced before execution starts and between
result batches. At that point the stream is dropped, which stops DataFusion's tasks,
and the attempt fails as cancelled instead of returning a partial result. A query that
takes a long time to produce its first batch runs until that batch arrives.
