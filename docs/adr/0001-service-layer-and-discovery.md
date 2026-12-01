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
