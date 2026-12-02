# Custom query sets (`lakebench.query_set/1`)

A custom query set is SQL a user brings for a benchmark's tables, written once in one SQL
dialect and rendered for every engine the same way LakeBench renders its built-in queries.

## Upload format

A folder, a zip of it (the manifest at the zip root or in one top-level folder), or the same
content as a mapping:

```
acme-pov/
  manifest.json
  queries/top_stores.sql
  queries/latest_sale.sql
  overrides/snowflake/top_stores.sql     optional: replaces top_stores for snowflake only
```

```json
{
  "schema": "lakebench.query_set/1",
  "benchmark_id": "tpcds",
  "name": "acme-pov",
  "version": "1",
  "description": "Customer POV queries",
  "dialect": "spark",
  "queries": [
    {"id": "top_stores", "file": "queries/top_stores.sql", "title": "Top stores"},
    {"id": "latest_sale", "file": "queries/latest_sale.sql", "dialect": "trino"}
  ]
}
```

- `dialect` (required): any SQLGlot read dialect (`spark`, `trino`, `duckdb`, `snowflake`,
  `postgres`, `clickhouse`, `databricks`, ...; `ansi` is SQLGlot's generic dialect). A query
  can override it.
- `queries`: run order. Each needs `id` and either `file` or inline `sql`; inline queries may
  carry `"overrides": {"<engine_id>": "<sql>"}`.
- Per query: exactly one read-only `SELECT`/`WITH` statement; **unqualified** table names of
  the benchmark (LakeBench adds catalog/schema per engine); only the benchmark's tables and
  columns; literal values (no scale substitution); UTF-8.
- Ids: `^[a-z0-9_]{1,64}$`, unique, and not a built-in id of the benchmark (`q1`, `q14a`, ...),
  so built-in query-specific rewrite rules never touch custom SQL.
- Limits: 500 queries, 1 MB per file, 64 MB per archive (uncompressed).
- Overrides (`overrides/<engine_id>/<id>.sql`) are the engine's own SQL and are sent exactly as
  written (not parsed, translated or qualified), so they can use syntax SQLGlot does not model;
  table names resolve as that engine resolves them. They are reported as `override`.
- Identity: `query_set_id` is a sha256 over the manifest and every query/override text; runs
  record it with the set's name and version.

`python -m lakebench_api describe query-set-format` (`describe_query_set_format()`) prints
the layout, rules and the manifest's JSON Schema.

## Validate

`lakebench_api.validate_query_set(source, engines=[...], catalog=, schema=)` or
`python -m lakebench_api validate-query-set PATH --engine e6data --engine trino` (exit 0
valid, 1 invalid, 4 bad input) returns `lakebench.query_set_validation/1`:

- `problems`: set-level (manifest schema, missing files, duplicate/built-in ids, unknown
  dialects, engine/benchmark pairs a run refuses, catalog/schema an engine does not take);
- per query: parse errors (in the declared dialect), non-SELECT or multiple statements,
  unknown tables, unknown columns, qualified table names; and per engine `status`,
  `rendered_sql`, `applied_rules`, `override`, or the rendering `error`.

`valid` is true only when nothing is reported.

## Render and run

Rendering follows the built-in path: parse in the declared dialect, apply the benchmark's
shared (`"*"`) rewrite rules and the engine's shared rules, then translate to the engine's
SQLGlot dialect with table qualification. Constructs SQLGlot cannot translate raise
(`unsupported_level=RAISE`) instead of producing SQL known to be wrong. dbOlympics sets use the
dbOlympics renderer (including its e6data rewrites).

- Preview: `describe_queries(benchmark_id, engine_id=..., query_set=<source>)` or
  `describe queries --benchmark tpcds --query-set PATH --engine e6data`.
- Run (the same checks as Validate: a set that does not validate never runs): a runner job with `"workload": {"query_set": {"path": "/work/acme.zip"}}` or
  `{"manifest": {...inline...}}`. The set is loaded and rendered for the job's engine before
  anything connects (problems: invalid job, exit 4); engines that resolve tables in a local
  session (DuckDB, DataFusion) get the referenced tables registered. Attempts carry
  `source_sql_hash` (the uploaded text) and `rendered_sql_hash`; the result's `workload`
  carries the set's identity.

Known limits: e6data renders through SQLGlot's `spark` dialect and DataFusion through
`postgres` (approximations); semantics SQLGlot cannot see (NULL ordering, collation, float
aggregation order) can still differ between engines. Use overrides for those queries.
