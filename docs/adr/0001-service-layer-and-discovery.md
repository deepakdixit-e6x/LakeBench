# ADR-0001: Engine/benchmark descriptors and factory API (`lakebench_api`)

- Status: Accepted (2026-12-01; open questions decided below, per instruction not to block on review)
- Date: 2026-12-01
- Requirements: LB-META-01..07, LB-EXT-01..03, T-01, T-11, T-12
- Upstreamable: No (e6-only layer). Depends on core seams that are upstreamable.

## Context

The benchmarking service needs credential-free discovery of engines and benchmarks, stable IDs,
versioned configuration schemas for generic forms, and a factory that builds an engine from
resolved configuration. Upstream LakeBench has engine classes with positional/keyword
constructors, class-level capability flags (`SUPPORTS_LOAD`, `TABLE_FORMAT`, ...), and
`REQUIRED_MODULES` / `INSTALL_EXTRA` for lazy dependency checks. It has no registry, no
configuration schema and no notion of qualification evidence.

## Direction of calls

The benchmarking service imports and calls LakeBench; nothing flows the other way. LakeBench
does not discover, call, import or register with the service, and has no network endpoint,
callback URL or service client. "Discovery" here only means the service asking LakeBench, in
process, which engines and benchmarks this installed build supports (`describe_engines()`,
`describe_benchmarks()`), so the service needs no hard-coded engine list (spec LB-META-01/07).

```
benchmarking service  --import/call-->  lakebench_api  --import-->  lakebench (core)
```

## Decision

### 1. Package

A new top-level package `lakebench_api` in the same repository and wheel
(`src/lakebench_api/`), requiring Python >= 3.10. It imports `lakebench`; `lakebench` never
imports it. Upstream cherry-picks never include this package.

```
src/lakebench_api/
  __init__.py          # public facade (below)
  descriptors.py       # frozen dataclasses + to_json()
  config_schema.py     # field model -> JSON Schema; validation
  registry.py          # EngineSpec / BenchmarkSpec registry
  engines/             # one module per engine: EngineSpec + config schema + build()
  benchmarks/          # one module per benchmark: BenchmarkSpec + build()
  qualification/       # evidence model + bundled evidence JSON (task 7.1)
```

New dependency for this package only: `jsonschema` (validation). No pydantic.

### 2. Public facade

```python
def describe_engines(*, include_unavailable: bool = True) -> list[EngineDescriptor]: ...
def describe_benchmarks() -> list[BenchmarkDescriptor]: ...
def describe_compatibility() -> list[CompatibilityCell]: ...         # task 7.1

def validate_engine_config(engine_id: str, config: Mapping[str, Any]) -> None: ...  # raises ConfigError
def create_engine(engine_id: str, config: Mapping[str, Any]) -> BaseEngine: ...
def create_benchmark(benchmark_id: str, engine: BaseEngine,
                     config: Mapping[str, Any] | None = None) -> BaseBenchmark: ...

def register_engine(spec: EngineSpec, *, replace: bool = False) -> None: ...
def register_benchmark(spec: BenchmarkSpec, *, replace: bool = False) -> None: ...
```

`describe_*` never imports optional SDKs, opens connections or reads environment/credentials
(T-01). `create_engine` validates config first, then imports the SDK; a missing SDK raises
`lakebench.engines.base.MissingDependenciesError` naming the extra to install.

`benchmark.run(mode, observer, cancellation)` from the spec's API shape is delivered by ADR-0002
(task 4.6) on top of the objects these factories return.

### 3. Registry entries

```python
@dataclass(frozen=True)
class EngineSpec:
    engine_id: str                    # stable, snake_case: "e6data", "duckdb", "datafusion", ...
    spec_version: int                 # bump when this engine's config schema changes incompatibly
    display_name: str
    flavor: str                       # "remote_cluster", "embedded", "sql_warehouse", ...
    mode: Literal["embedded", "remote"]
    engine_class_path: str            # "lakebench.engines.e6data:E6Data" - imported lazily
    install_extra: str | None
    required_modules: tuple[str, ...] # copied from the engine class; checked via find_spec
    sql_rendering_profile: str        # SQLGlot dialect or named profile
    config: ConfigSchema
    capabilities: EngineCapabilities
    build: Callable[[Mapping[str, Any]], BaseEngine]   # maps validated config -> constructor
```

The registry is a module-level dict populated by importing `lakebench_api.engines.*`
modules, which contain only metadata and a `build` function that imports the engine class inside
the call. Adding an engine = adding one module and listing it; no engine-name branches elsewhere
(LB-EXT-01). Third-party adapters can call `register_engine` (T-11 uses a fixture adapter).

### 4. Configuration schema

Engine configuration is authored as a small field model and published as JSON Schema
(draft 2020-12) with LakeBench extension keywords:

```python
@dataclass(frozen=True)
class ConfigField:
    name: str
    type: Literal["string", "integer", "number", "boolean", "object", "array"]
    required: bool = False
    default: Any = None
    enum: tuple | None = None
    secret: bool = False              # -> "x-lakebench-secret": true, "writeOnly": true
    description: str = ""
    minimum: float | None = None
    pattern: str | None = None

@dataclass(frozen=True)
class AuthAlternative:
    auth_id: str                      # "token", "password", "oauth_m2m", "key_pair", ...
    fields: tuple[ConfigField, ...]

@dataclass(frozen=True)
class ConfigSchema:
    schema_version: int
    fields: tuple[ConfigField, ...]
    auth: tuple[AuthAlternative, ...] = ()   # -> "oneOf" over an "auth" object, tagged by "method"
```

Published JSON Schema shape (e6data, abbreviated):

```json
{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "$id": "lakebench:engine/e6data/config/1",
  "type": "object",
  "additionalProperties": false,
  "required": ["host", "catalog_name", "schema_name", "auth"],
  "properties": {
    "host": {"type": "string", "minLength": 1},
    "port": {"type": "integer", "default": 443},
    "catalog_name": {"type": "string"},
    "schema_name": {"type": "string"},
    "auth": {
      "oneOf": [
        {"type": "object", "x-lakebench-auth": "token",
         "required": ["method", "username", "token"],
         "properties": {"method": {"const": "token"},
                        "username": {"type": "string"},
                        "token": {"type": "string", "writeOnly": true, "x-lakebench-secret": true}}}
      ]
    }
  }
}
```

Rules:
- Secrets are values the caller resolves at runtime; descriptors carry only the annotation.
  Secret values never appear in descriptors, results, logs or `repr` (T-12).
- UI labels, ordering, saved connections and secret resolution stay in the service (LB-META-04).
- `config` is the resolved library configuration, not a service connection-profile ID.

### 5. Descriptors and capability states

```python
@dataclass(frozen=True)
class EngineDescriptor:
    descriptor_version: Literal[1]
    engine_id: str
    spec_version: int
    display_name: str
    flavor: str
    mode: str
    sql_rendering_profile: str
    config_schema: dict                      # JSON Schema above
    capabilities: EngineCapabilities         # declared
    dependencies: DependencyStatus           # installed: bool, missing_modules, install_extra
    lakebench_version: str

@dataclass(frozen=True)
class EngineCapabilities:
    table_formats: tuple[str, ...]           # "delta", "parquet", "iceberg", "native"
    supports_load: bool
    supports_registration: bool              # session-local table registration
    registration_scope: Literal["session", "persistent", "none"]
    streaming: Literal["batches", "rows", "buffered", "none"]
    native_query_handle: Literal["on_submit", "after_completion", "none"]
    cancellation: Literal["native", "cooperative", "none"]
    concurrency_modes: tuple[str, ...]       # "sequential" initially
    thread_safety: Literal["instance", "none"]

@dataclass(frozen=True)
class BenchmarkDescriptor:
    descriptor_version: Literal[1]
    benchmark_id: str                        # "tpch", "tpcds", "clickbench", "dbolympics"
    display_name: str
    upstream_source: str
    upstream_version: str
    schema_hash: str                         # sha256 over canonical DDL resources
    query_set_hash: str                      # sha256 over sorted (name, sql) pairs
    table_count: int
    template_query_count: int | None         # TPC-DS: 99
    executable_query_count: int              # TPC-DS: 103
    query_streams: tuple[str, ...]
    generation_scales: ScaleRange | None
    canonical_query_scales: tuple[int, ...]  # TPC: (1000, 10000)
    reference_scales: tuple[int, ...]        # dbOlympics: (1, 10, 100, 1000); others: ()
    workload_modes: tuple[str, ...]          # "load", "query", "power_test", ...
```

Capability is reported in three separate layers (LB-META-03/05):
1. **declared** - static, from the spec;
2. **installed** - `find_spec` on `required_modules`, no import;
3. **qualified** - evidence records (`unimplemented | rendered | locally_tested | live_qualified`)
   per benchmark x engine flavor x mode x storage profile, from bundled JSON plus caller-attached
   evidence (task 7.1).

All descriptors serialize with sorted keys and are versioned by `descriptor_version`; consumers
must ignore unknown fields (LB-META-07).

### 6. Initial engine IDs

| ID | Engine class | Status at ADR time |
|---|---|---|
| `e6data` | `lakebench.engines.e6data:E6Data` | exists |
| `duckdb` | `lakebench.engines.duckdb:DuckDB` | exists |
| `databricks_sql_warehouse` | `lakebench.engines.databricks_sql_warehouse:DatabricksSQLWarehouse` | exists |
| `datafusion` | new | task 5.1 |
| `starburst_galaxy` | new Trino engine + Galaxy profile | task 5.2 |
| `snowflake` | new | task 5.3 |
| `clickhouse` | new | task 5.4 |

Other existing engines (Spark flavors, Fabric, Polars, Daft, Sail) are not registered initially;
registering them later needs only a spec module.

## Consequences

- Service forms and factories become engine-agnostic.
- Two sources of capability truth exist (class flags in core, spec in service). The spec's
  `required_modules` and table-format facts are read from the engine class at registration time
  where possible, without importing optional SDKs (class modules import SDKs lazily already).
- `jsonschema` becomes a dependency of the service layer only.

## Alternatives considered

- **pydantic models for config**: richer validation, but a heavy dependency and its JSON Schema
  output still needs secret/auth extensions; rejected for now.
- **Putting the registry in core `lakebench`**: would make it upstreamable, but upstream has no
  need for service-oriented schemas; keeping it out keeps core changes small. Revisit when
  upstreaming.
- **Separate wheel**: cleaner dependency boundary, but two release artifacts to pin; deferred.

## Decisions on open questions

1. **Engine IDs**: as listed (`e6data`, `duckdb`, `databricks_sql_warehouse`, `datafusion`,
   `starburst_galaxy`, `snowflake`, `clickhouse`). A generic `trino` ID can be added later as a
   separate flavor without renaming Galaxy.
2. **`jsonschema`**: allowed, as a new optional extra `api` (`lakebench[api]`). It is imported
   lazily inside `validate_engine_config` / `create_engine`; `describe_*` works without it (T-01).
3. **Other existing engines**: register only the initial seven now; others on demand.

## Decisions made during implementation (tasks 3.2-3.6)

1. **`EngineSpec.build` takes the engine class**: `build(engine_class, config)` instead of
   `build(config)`. `create_engine` validates, checks the spec's `required_modules` (so an
   adapter module that imports its SDK at top level still fails with the install hint), imports
   the class from `engine_class_path`, runs its `verify_dependencies()` if present, then calls
   `build`. `engine_class_path` stays the single place a spec names its
   class, and fixture adapters can supply any class.
2. **Static capability facts, parity-tested**: specs declare `required_modules`,
   `install_extra`, `sql_rendering_profile` and `supports_load` literally instead of reading
   them from the engine class during discovery, so a third-party spec whose class module imports
   an SDK at top level still describes without importing it. A test asserts the built-in specs
   match the class flags and that `build()` maps only to real constructor parameters.
3. **Installed status without importing parents**: `importlib.util.find_spec("databricks.sql")`
   imports `databricks`; discovery instead resolves submodules on the parent's search path
   (`lakebench_api.registry.module_available`), so no package of an optional SDK is imported.
4. **`BenchmarkSpec` shape** (not fixed by this ADR): `benchmark_id`, `benchmark_class_path`,
   `describe(benchmark_class) -> BenchmarkDescriptor`, `build(benchmark_class, engine, config)`.
   `create_benchmark` passes `config` as constructor keyword arguments. Counts, streams, modes,
   versions and canonical query scales are read from the core class registries.
5. **Hash definition**: per resource, the line `"<name>\t<sha256 of file bytes>\n"`; lines
   sorted, joined, sha256. Bytes are hashed as committed (`.gitattributes` pins LF), so per-file
   digests equal the bundled generation/source manifests (tested). Schema: TPC `ddl/canonical/*.sql`
   (canonical plus variants), ClickBench canonical `ddl.sql` (not the Fabric DW override),
   dbOlympics `schema/schema.json` and `schema/ddl/*.sql`. Queries: TPC `sf<scale>/<query>` for
   every executable query at both pinned scales, ClickBench and dbOlympics query files.
6. **Template counts**: `executable - sum(len(variants) - 1)` from `QUERY_TEMPLATE_VARIANTS`
   (TPC-DS 103 - 4 = 99). ClickBench and dbOlympics are fixed query lists, so
   `template_query_count` is `None`.
7. **Scales**: canonical query scales come from `QUERY_SET_SCALE_FACTORS` (TPC: 1000, 10000);
   dbOlympics reference scales come from its `source_manifest.json`. Generation ranges are
   declared in the spec modules from the generators' validation: TPC any scale > 0, dbOlympics
   any positive integer, ClickBench `None` (single fixed dataset).
8. **dbOlympics `MODE_REGISTRY`**: added `MODE_REGISTRY = ["query", "power_test"]` to the core
   class and used it in `run()`, so workload modes come from a registry for every benchmark.
9. **`ConfigField.min_length`** and **`ConfigSchema.mutually_exclusive`** (published as
   `allOf: [{"not": {"required": [...]}}]`) were added for `minLength` in the e6data example and
   DuckDB's `cost_per_hour` / `cost_per_vcore_hour` exclusivity. Secret fields cannot declare a
   default. DuckDB `storage_options` and e6data `connection_options` are marked secret because
   they may carry credentials or certificates. `ConfigField.forbidden_keys` (published as
   `propertyNames: {not: {enum: [...]}}`) keeps e6data's reserved connector keys out of
   `connection_options`. Validation uses a strict `integer` type (no `443.0`, no booleans) and
   normalizes nested read-only mappings and tuples first.
10. **Validation errors carry no values**: `ConfigError.issues` are `(path, message)` pairs
    built from schema keywords; for the `auth` `oneOf`, only the alternative selected by
    `method` is reported. `jsonschema` messages (which echo instances) are never used.
11. **Declared capabilities reflect current adapters**: cancellation is `none` and native query
    handles are `after_completion`/`none` until the Phase 4 contract work (4.3-4.5) changes the
    adapters; specs bump then. e6data `table_formats` is empty: it is query-only on catalog tables.
12. **Python gate**: `import lakebench_api` raises `ImportError` below 3.10; its tests use
    `pytest.importorskip` so the 3.8/3.9 CI legs skip them. `jsonschema` is also in the `dev`
    dependency group (3.10+) so CI exercises validation.

## Decisions made during implementation (tasks 7.1 and 6.4)

1. **Qualification package**: `lakebench_api.qualification` holds the model
   (`CompatibilityCell`, `Evidence`, `EvidenceCheck`) and `bundled.json`, a
   `lakebench.qualification/1` document. `describe_compatibility(extra_evidence=None)` merges it
   with caller evidence (a document or an iterable of cells); an external cell replaces only the
   bundled cell with the same key and is always labelled `source="external"`. External cells must
   name a registered engine, benchmark and workload mode. Cells are returned only for registered
   engines and benchmarks; there are no synthesized placeholder cells.
2. **Cell key**: benchmark x engine ID x workload mode x storage profile. The ADR's "mode" axis is
   the benchmark workload mode (`query`, `power_test`, `load`, `load_and_query`), named
   `workload_mode` to avoid confusion with the descriptor's embedded/remote `mode`, which the
   engine ID already fixes. Storage profiles: `local_delta`, `local_parquet`, `engine_memory`,
   `engine_native`, or `any` when the state does not depend on storage.
3. **Counts instead of a pass flag**: evidence holds checks (`render`, `plan`, `load`, `execute`,
   `compare`) with `total`, `checked`, `passed` and `failing_ids`, validated so that
   `passed + len(failing_ids) == checked <= total`. `full_suite` is derived and false whenever a
   check is partial or has failures (T-09). `locally_tested` and `live_qualified` require a check
   from a running engine; `live_qualified` requires executed queries.
4. **Honest bundled evidence**: derived from the engine READMEs, `reports/coverage/duckdb.md` and
   PRs #10-#17. Nothing is `live_qualified`. Engines tested only with fake connectors (e6data,
   Databricks SQL warehouse, Snowflake, Starburst Galaxy) are `rendered`. DuckDB TPC/ClickBench
   evidence is the upstream 2.0.0 integration run and says so. Bundled `render` counts are
   recomputed by a test that renders every query for every registered engine.
5. **Catalog capabilities** (`lakebench_api.catalogs`): providers are listed separately from
   engines (`describe_catalogs()`); `EngineSpec.catalogs` / `EngineDescriptor.catalogs` hold
   `EngineCatalogSupport` entries with protocol, auth families (from the config's auth IDs), table
   formats, all four operations (`read`, `inspect`, `register`, `write`) with an effect scope, a
   state and evidence. Unity Catalog OSS, managed Databricks Unity Catalog (as an API), Iceberg
   REST, Hive Metastore and Glue are known providers with no engine support. Remote engines use
   `engine_native` (read; DBSQL also persistent Delta writes on load); DuckDB and DataFusion use
   `storage_path` (session registration; DuckDB writes Delta). `inspect` is unsupported everywhere
   until task 6.3.
6. **Model rules for catalogs (T-14)**: `unimplemented` support has no operations or formats;
   supported operations need evidence; `live_qualified` needs observed engine-visible snapshot
   identity and schema. Unknown provider IDs declared by third-party specs are reported with kind
   `unknown`.
7. **No descriptor version bump**: `EngineDescriptor.catalogs` is an optional field defaulting to
   `()`, read compatibly from older descriptors; `EngineSpec.catalogs` defaults to `()` so
   existing third-party specs keep working. `_Serializable.to_json()` now serializes through
   `to_dict()` so derived keys (cell `failing_ids`, `full_suite`) appear in both.
8. **Review follow-ups (PR #20)**: bundled cells are returned only while the built-in spec object
   is registered for that engine/benchmark ID (a `replace=True` adapter does not inherit them).
   External input is relabelled `external` before validation, whatever `source` it carries.
   States above `unimplemented` need at least one check, and engine checks must have checked at
   least one item; Databricks SQL warehouse `load` is therefore `unimplemented` with a note.
   External cells cannot claim load modes without `supports_load`, benchmarks that do not
   register the engine, or check totals that differ from the benchmark's counts. Dates must be
   real `YYYY-MM-DD` dates. An engine spec may list each catalog provider once; unknown providers
   declared with conflicting protocols are reported with all of them. `CatalogDescriptor.to_dict()`
   includes the derived `implemented`.
9. **Discovery without Python or engine SDKs**: each release publishes
   `lakebench-service-catalog.json` (`lakebench.service_catalog/1`): engine and benchmark
   descriptors with config JSON Schemas, catalog providers, the qualification matrix, dataset
   checks, and the runner image for each engine. A base runner image (no engine extra) answers
   `python -m lakebench_api describe ...` with the same data. The call direction is unchanged: the
   service reads a file or runs the image; LakeBench still has no endpoint. The catalog carries
   no timestamps, so the same build always produces the same bytes.
10. **Data generators are described per benchmark, independent of engines**:
    `BenchmarkDescriptor.generators` (and `describe_generators()`) lists each generator with
    its published scales (1, 100, 1000, 10000 for TPC-H, TPC-DS and dbOlympics; ClickBench is a
    fixed download), output formats, a JSON Schema of **generator options** (row-group size,
    compression, threads, table list, seed, ...), which options apply to which output format,
    requirements (bundled platforms, external executable, network) and the pinned tool.
    `scale_factor`, `output_format` and the target folder are not generator options. Each
    published scale states whether the query set uses its own substitution parameters (TPC
    SF1/SF100 fall back to SF1000) and whether reference answers exist. Generators write files
    only; engines meet the data afterwards (queries over registered tables, or a load phase).
11. **Queries are published, not only executed**: `describe_queries(benchmark_id, scale=,
    engine_id=, mode=, catalog=, schema=, queries=)` (CLI `describe queries`) returns the
    query set a run would execute: the order for the mode (power-test stream or registry), the
    query-parameter scale actually used and whether it is a fallback (TPC SF1/SF100 use
    SF1000 parameters), generator or upstream provenance, and per query the canonical source
    text with its sha256 (equal to the pinned manifests). With an engine, each query is also
    rendered exactly as the runner would send it (same code path as a run; a test compares it
    with a real DuckDB benchmark), with the rewrite rules applied. Rendering never connects
    or imports an engine SDK. Query text is not copied into the service catalog (it is large
    and per engine); services call the API or the CLI.
12. **Query sequences are listed and fetchable**: `BenchmarkDescriptor.query_sequences` lists
    `query` (registry order) and, for TPC-H/TPC-DS, one `stream_<n>` per stored official stream
    (TPC-H 0-40, TPC-DS 0-20), with the query count and whether a run executes it (`query` and
    the power test's stream 0). `describe_queries(sequence=...)` (CLI `--sequence`,
    `--output-dir` for files) returns any of them. Streams other than 0 are the official order of
    the stored stream 0 text (TPC kits also vary substitution parameters per stream); results say
    so in `sequence_note`. Running other streams is not offered.
