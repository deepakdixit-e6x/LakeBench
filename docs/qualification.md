# Qualification matrix and catalog capabilities

`lakebench_api` reports three separate layers for every engine (LB-META-03):

1. **declared**: static capabilities from the engine spec (`describe_engines()`);
2. **installed**: whether the engine's SDK modules can be found (`descriptor.dependencies`);
3. **qualified**: evidence that a combination has actually worked (`describe_compatibility()`).

This page covers the third layer (task 7.1, LB-META-05, T-09) and the catalog capability
descriptors (task 6.4, LB-DATA-08/09, T-14). Both are e6-only (`src/lakebench_api`).

## Compatibility cells

`describe_compatibility()` returns `CompatibilityCell`s keyed by:

| Axis | Field | Values |
|---|---|---|
| Benchmark | `benchmark_id` | `tpch`, `tpcds`, `clickbench`, `dbolympics` |
| Engine flavor | `engine_id` | One ID per product profile: `trino` and `starburst_galaxy` are separate cells. |
| Mode | `workload_mode` | The benchmark's workload modes (`query`, `power_test`, `load`, `load_and_query`). The engine's embedded/remote mode is fixed by its ID. |
| Storage profile | `storage_profile` | `local_delta`, `local_parquet`, `engine_memory` (tables created in an embedded engine's memory), `engine_native` (tables already in a remote engine's own storage/catalog), or `any` when the state does not depend on storage. |

Each cell has a `state`, an optional `evidence` record and a `source` (`bundled` or `external`).

### Evidence states

| State | Meaning |
|---|---|
| `unimplemented` | The adapter rejects the combination (a query-only engine in a load mode, an engine a benchmark does not register), or nothing shows that it works. |
| `rendered` | Every query renders for the engine's SQL profile (a `render` check is required). Unit tests with fake connectors may exist. Nothing ran on the engine. An adapter that implements a mode nobody has run (Databricks SQL warehouse `load`) stays `unimplemented` with a note. |
| `locally_tested` | Ran against a local engine (embedded, or a server in Docker) on small or empty data. Needs at least one `plan`, `load`, `execute` or `compare` check that checked at least one item. |
| `live_qualified` | Ran against the real service or deployment. Needs executed queries (or loaded tables). Bundled evidence never claims it today; deployments attach it. |

### Evidence and checks

`Evidence` records `date`, `environment` (e.g. `clickhouse/clickhouse-server:26.8.52.10 in Docker`),
`lakebench_version`, `lakebench_commit`, `scale`, `notes`, `references` (tests, docs) and a list of
`checks`, at most one per kind:

| Check | Counts |
|---|---|
| `render` | Queries whose SQL was produced for the engine's profile. |
| `plan` | Queries the engine planned (EXPLAIN or a physical plan), usually on empty tables. |
| `load` | Tables loaded (counts are tables, not queries). |
| `execute` | Queries that ran to completion. |
| `compare` | Queries whose results matched a reference engine or pinned references. |

Every check has `total`, `checked`, `passed` and `failing_ids`, with
`passed + len(failing_ids) == checked <= total`. Partial coverage stays visible in two ways
(T-09): `checked < total` (only some queries were tried) and `failing_ids`. A cell's
`full_suite` is true only when every recorded check covered every query with no failure; read
it together with `state`, because a full `render` check is not engine support. `failing_ids` on
the cell is the union over its checks.

The `render` counts in the bundled file are recomputed by
`tests/test_lakebench_api_qualification.py::test_bundled_render_checks_match_current_rendering`,
which renders every query of every benchmark for every registered engine. If rendering changes,
that test fails until the bundled file is updated.

## Attaching external evidence

The service attaches deployment-specific qualification without editing library sources:

```python
import lakebench_api

cells = lakebench_api.describe_compatibility(extra_evidence={
    "format": "lakebench.qualification/1",
    "cells": [{
        "benchmark_id": "tpch",
        "engine_id": "e6data",
        "workload_mode": "query",
        "storage_profile": "engine_native",
        "state": "live_qualified",
        "evidence": {
            "date": "2026-12-20",
            "environment": "e6data cluster <name>, <engine version>",
            "lakebench_version": "2.2.0+e6.2",
            "lakebench_commit": "<sha>",
            "scale": "SF1000",
            "checks": [
                {"kind": "execute", "total": 22, "checked": 22, "passed": 21, "failing_ids": ["q15"]},
            ],
            "references": ["<run id or report URL>"],
        },
    }],
})
```

`extra_evidence` may also be an iterable of `CompatibilityCell` objects or cell mappings.

- An external cell replaces the bundled cell with the same key, and only that cell. A new key
  (for example another storage profile) is added next to the bundled cells.
- External cells are always labelled `source="external"`, whatever the input says.
- External cells must name a registered engine and benchmark and one of the benchmark's
  workload modes, and keys must be unique; otherwise `ValueError` is raised.
- A cell above `unimplemented` must not claim a load mode for an engine without
  `supports_load`, or a benchmark whose `BENCHMARK_IMPL_REGISTRY` does not include the engine,
  and each check's `total` must equal the benchmark's query count (table count for `load`).
- The same validation applies as for bundled cells: dates are real `YYYY-MM-DD` dates, counts
  must add up, states above `unimplemented` need at least one check, and `locally_tested`/
  `live_qualified` need engine checks that checked something.
- Bundled evidence is never modified; the next call without `extra_evidence` returns it unchanged.
- Cells are returned only for registered engines and benchmarks. A third-party engine has no
  cells until evidence is attached for it. Bundled evidence describes the built-in specs only: an
  adapter registered under a built-in ID with `replace=True` (or a replaced benchmark) gets no
  bundled cells.

The document layout is versioned by `format` (`lakebench.qualification/1`); readers ignore
unknown keys inside cells. `CompatibilityCell.to_dict()` also emits the derived `failing_ids` and
`full_suite`, which `from_dict()` ignores.

## Current bundled matrix

Bundled evidence lives in `src/lakebench_api/qualification/bundled.json` (113 cells: 20
`locally_tested`, 42 `rendered`, 51 `unimplemented`, none `live_qualified`). Summary of the
strongest check per cell, `query` and `load` modes (`power_test` is `rendered` wherever `query`
is above `unimplemented`; `load_and_query` is `unimplemented` for query-only adapters, DuckDB
`local execute`, and Databricks SQL warehouse `rendered` because its queries render):

| Engine | TPC-H | TPC-DS | ClickBench | dbOlympics |
|---|---|---|---|---|
| `clickhouse` | local: execute 22/22, compare 21/22 (q8) | local: plan 99/103, execute 98/103, compare 88/103 | local: execute 43/43 (100-row sample) | unimplemented |
| `databricks_sql_warehouse` | rendered | rendered | rendered | unimplemented |
| `datafusion` | local: Parquet execute 22/22 on empty schema, compare 4 of 22; Delta execute 3 of 22 | local: execute 102/103 (q90 on empty data) | local: execute 43/43 on empty schema | unimplemented |
| `duckdb` | local: execute 22/22 (SF0.1, upstream 2.0.0) | local: execute 103/103 (SF0.1, upstream 2.0.0) | local: execute 43/43 (sample, upstream 2.0.0) | local: execute 409/409 on empty schema |
| `e6data` | rendered | rendered | rendered | rendered |
| `snowflake` | rendered | rendered | rendered | unimplemented |
| `starburst_galaxy` | rendered | rendered | rendered | unimplemented |
| `trino` | local: execute 22/22 (tiny), compare 10 of 22 | local: plan 93/103 | local: plan 34/43 | unimplemented |

Load modes: `unimplemented` for every query-only adapter. DuckDB `load` is `locally_tested`
(load phase of the upstream SF0.1 `load_and_query` run). Databricks SQL warehouse `load` is
`unimplemented`: the adapter implements it, but it was never run in this fork.

Sources: `docs/engines/{clickhouse,datafusion,trino,snowflake,e6data}/README.md`,
`reports/coverage/duckdb.md`, `docs/benchmarks/dbolympics.md` and PRs #10, #12, #13, #15, #16,
#17. Known failing query IDs and their causes are in each cell's checks.

Nothing is `live_qualified`: e6data, Databricks SQL warehouse, Snowflake and Starburst Galaxy
have only been tested with fake connectors (task 7.2).

## Catalog capabilities

Catalog access is described separately from engines. `describe_catalogs()` lists every known
provider with the registered engines that support it; `describe_engines()` carries each engine's
`catalogs` entries.

### Providers

| Provider | Kind | Protocol | Engines |
|---|---|---|---|
| `engine_native` | engine catalog | `engine_sql` | clickhouse, databricks_sql_warehouse, e6data, snowflake, starburst_galaxy, trino |
| `storage_path` | storage path | `filesystem` | datafusion, duckdb |
| `unity_catalog_oss` | catalog service | `unity_catalog_rest` | none |
| `databricks_unity_catalog` | catalog service | `databricks_unity_catalog_api` | none |
| `iceberg_rest` | catalog service | `iceberg_rest` | none |
| `hive_metastore` | catalog service | `hive_metastore_thrift` | none |
| `glue` | catalog service | `aws_glue_api` | none |

- Unity Catalog OSS and managed Databricks Unity Catalog are separate providers with different
  protocols. The Databricks SQL warehouse reaches workspace tables through its SQL session
  (`engine_native`); no adapter calls the Unity Catalog API.
- Iceberg REST is a catalog protocol, not the Iceberg table format. Providers carry no table
  formats; formats belong to an engine's support entry, and no engine declares `iceberg`.

### Engine support entries

Each `EngineCatalogSupport` has `provider_id`, `protocol`, `auth_families` (the engine config's
auth IDs, or `none`/`storage_options` for paths), `table_formats` (`engine_managed` when tables
live in the engine and LakeBench does not read or assert their format), all four operations
(`read`, `inspect`, `register`, `write`) with `supported` and an effect `scope`
(`session`, `persistent`, `none`), a `state` and `evidence`.

| Engine | Provider | Read | Inspect | Register | Write | State |
|---|---|---|---|---|---|---|
| `clickhouse` | `engine_native` | yes | no | no | no | locally_tested (Docker) |
| `trino` | `engine_native` | yes | no | no | no | locally_tested (Docker, memory catalog) |
| `databricks_sql_warehouse` | `engine_native` | yes | no | no | persistent (Delta, load) | rendered |
| `e6data`, `snowflake`, `starburst_galaxy` | `engine_native` | yes | no | no | no | rendered |
| `duckdb` | `storage_path` (Delta) | yes | no | session | persistent (Delta, load) | locally_tested (local filesystem) |
| `datafusion` | `storage_path` (Delta, Parquet) | yes | no | session | no | locally_tested (local filesystem) |

`inspect` is unsupported everywhere until engine-visible table inspection exists (task 6.3).
DataFusion already records each registered table's provider and Delta version in session
provenance.

Rules enforced by the model (T-14):

- `unimplemented` support declares no operation and no table format, so speaking a protocol
  never advertises data access, writes or correctness.
- Any supported operation needs evidence, and table formats are declared only with a read,
  register or write operation.
- `live_qualified` catalog support needs evidence that observed the engine-visible snapshot
  identity and schema. Mocked support is recorded as `rendered`: mocks establish contract
  behaviour only.
