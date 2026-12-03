"""Service-facing discovery and factory API for LakeBench (ADR-0001).

`describe_engines()`, `describe_benchmarks()`, `describe_catalogs()` and
`describe_compatibility()` never import optional engine SDKs, open connections or read
environment variables or credentials. `create_engine()`
validates configuration first, then constructs the engine, which imports its SDK.
"""

import sys

if sys.version_info < (3, 10):  # pragma: no cover - exercised only on old interpreters
    raise ImportError("lakebench_api requires Python 3.10 or newer.")

from typing import Any, Iterable, Mapping  # noqa: E402

from .catalogs import (  # noqa: E402
    CatalogDescriptor,
    CatalogEngineBinding,
    CatalogEvidence,
    CatalogOperation,
    EngineCatalogSupport,
    describe_catalog_providers,
)
from .config_schema import AuthAlternative, ConfigError, ConfigField, ConfigIssue, ConfigSchema  # noqa: E402
from .datasets import describe_dataset_checks  # noqa: E402
from .descriptors import (  # noqa: E402
    DESCRIPTOR_VERSION,
    BenchmarkDescriptor,
    DependencyStatus,
    EngineCapabilities,
    EngineDescriptor,
    GeneratorDescriptor,
    GeneratorRequirements,
    GeneratorTool,
    LoaderBenchmarkSupport,
    LoaderDescriptor,
    PublishedScale,
    QueryDescriptor,
    QuerySequence,
    QuerySetDescriptor,
    ScaleRange,
)
from .qualification import (  # noqa: E402
    EVIDENCE_STATES,
    QUALIFICATION_FORMAT,
    CompatibilityCell,
    Evidence,
    EvidenceCheck,
    bundled_cells,
    external_cells,
    merge,
)
from .registry import (  # noqa: E402
    BenchmarkSpec,
    EngineSpec,
    benchmark_specs,
    dependency_status,
    engine_descriptor,
    engine_specs,
    get_benchmark_spec,
    get_engine_spec,
    is_builtin_benchmark_spec,
    is_builtin_engine_spec,
    load_object,
    register_benchmark,
    register_engine,
    unregister_benchmark,
    unregister_engine,
)
from .service_catalog import (  # noqa: E402
    SERVICE_CATALOG_FORMAT,
    ServiceCatalogError,
    build_service_catalog,
    bundled_images,
)

__all__ = [
    "DESCRIPTOR_VERSION",
    "EVIDENCE_STATES",
    "QUALIFICATION_FORMAT",
    "SERVICE_CATALOG_FORMAT",
    "AuthAlternative",
    "BenchmarkDescriptor",
    "BenchmarkSpec",
    "CatalogDescriptor",
    "CatalogEngineBinding",
    "CatalogEvidence",
    "CatalogOperation",
    "CompatibilityCell",
    "ConfigError",
    "ConfigField",
    "ConfigIssue",
    "ConfigSchema",
    "DependencyStatus",
    "EngineCapabilities",
    "EngineCatalogSupport",
    "EngineDescriptor",
    "EngineSpec",
    "Evidence",
    "EvidenceCheck",
    "GeneratorDescriptor",
    "GeneratorRequirements",
    "GeneratorTool",
    "LoaderBenchmarkSupport",
    "LoaderDescriptor",
    "PublishedScale",
    "QueryDescriptor",
    "QuerySequence",
    "QuerySetDescriptor",
    "ScaleRange",
    "ServiceCatalogError",
    "build_service_catalog",
    "bundled_images",
    "create_benchmark",
    "create_engine",
    "describe_benchmarks",
    "describe_catalogs",
    "describe_compatibility",
    "describe_dataset_checks",
    "describe_engines",
    "describe_generators",
    "describe_loaders",
    "describe_queries",
    "describe_query_set_format",
    "load_query_set",
    "validate_query_set",
    "register_benchmark",
    "register_engine",
    "unregister_benchmark",
    "unregister_engine",
    "validate_engine_config",
    "validate_generator_options",
    "validate_loader_options",
    "verify_dataset",
]


def describe_engines(*, include_unavailable: bool = True) -> list[EngineDescriptor]:
    """Describes every registered engine, sorted by ID.

    With ``include_unavailable=False`` engines whose SDK modules are missing are omitted.
    """
    descriptors = [engine_descriptor(spec) for spec in engine_specs()]
    if include_unavailable:
        return descriptors
    return [descriptor for descriptor in descriptors if descriptor.dependencies.installed]


def describe_benchmarks() -> list[BenchmarkDescriptor]:
    """Describes every registered benchmark, sorted by ID."""
    return [spec.describe(load_object(spec.benchmark_class_path)) for spec in benchmark_specs()]


def describe_generators() -> list[GeneratorDescriptor]:
    """Every registered benchmark's data generators, sorted by generator ID.

    Generators are engine-independent: they write files to a local or mounted folder.
    The same descriptors appear under ``BenchmarkDescriptor.generators``.
    """
    generators = [generator for benchmark in describe_benchmarks() for generator in benchmark.generators]
    return sorted(generators, key=lambda generator: generator.generator_id)


def validate_generator_options(
    generator_id: str, options: Mapping[str, Any], *, output_format: str | None = None
) -> None:
    """Raises `ConfigError` if ``options`` do not satisfy the generator's options schema.

    With ``output_format``, also rejects an unknown format and options that do not apply
    to it (e.g. ``compression`` with ``"native"``). Messages never include option values.
    """
    from .benchmarks._generators import GENERATORS

    spec = GENERATORS.get(generator_id)
    if spec is None:
        raise KeyError(f"Unknown generator '{generator_id}'. Known: {', '.join(sorted(GENERATORS))}.")
    spec.options.validate(options, engine_id=generator_id, schema_id=spec.options_schema_id, kind="generator")
    if output_format is None:
        return
    issues = []
    if output_format not in spec.output_formats:
        issues.append(ConfigIssue("output_format", f"must be one of: {', '.join(spec.output_formats)}"))
    else:
        for name in sorted(options):
            formats = spec.option_formats.get(name)
            if formats is not None and output_format not in formats:
                issues.append(ConfigIssue(name, f"applies only to output format(s): {', '.join(formats)}"))
    if issues:
        raise ConfigError(generator_id, tuple(issues), kind="generator")


def describe_loaders() -> list[LoaderDescriptor]:
    """Engine-independent loaders (generated files -> tables in a format), sorted by ID (ADR-0004).

    Run a loader with `lakebench.loaders.load_dataset`. Describing does not import the writer.
    """
    from .loaders import describe_loader_specs

    return describe_loader_specs()


def validate_loader_options(loader_id: str, options: Mapping[str, Any]) -> None:
    """Raises `ConfigError` if ``options`` do not satisfy the loader's options schema."""
    from .loaders import validate_options

    validate_options(loader_id, options)


def describe_queries(
    benchmark_id: str,
    *,
    scale: float | None = None,
    engine_id: str | None = None,
    mode: str = "query",
    catalog: str | None = None,
    schema: str | None = None,
    queries: Iterable[str] | None = None,
    query_set: Any = None,
    sequence: str | None = None,
) -> QuerySetDescriptor:
    """The SQL a run would execute (canonical source, and rendered for ``engine_id``), in order.

    With ``query_set`` (a custom ``lakebench.query_set/1`` folder, zip or mapping), describes
    that set instead of the built-in queries.

    See `lakebench_api.queries`. Never connects to an engine or imports its SDK.
    """
    from .queries import describe_queries as _describe

    return _describe(
        benchmark_id,
        scale=scale,
        engine_id=engine_id,
        mode=mode,
        catalog=catalog,
        schema=schema,
        queries=queries,
        query_set=query_set,
        sequence=sequence,
    )


def describe_query_set_format() -> dict:
    """The custom query set upload format: layout, limits and the manifest JSON Schema."""
    from .query_sets import MANIFEST_FILE, MANIFEST_SCHEMA, MAX_FILE_BYTES, MAX_QUERIES, QUERY_ID, QUERY_SET_FORMAT

    return {
        "format": QUERY_SET_FORMAT,
        "layout": {
            "manifest": MANIFEST_FILE,
            "queries": "queries/<id>.sql (any path, referenced by 'file')",
            "overrides": "overrides/<engine_id>/<id>.sql (optional, in the engine's own dialect)",
            "archive": "a folder, or a zip of it (manifest at the root or in one top-level folder)",
        },
        "rules": {
            "statement": "exactly one read-only SELECT/WITH statement per query",
            "tables": "unqualified names of the benchmark's tables; LakeBench qualifies them per engine",
            "query_id": QUERY_ID.pattern + "; unique; not a built-in query id of the benchmark",
            "dialect": "any SQLGlot read dialect ('ansi' = SQLGlot's generic dialect); per query override allowed",
            "max_queries": MAX_QUERIES,
            "max_file_bytes": MAX_FILE_BYTES,
            "encoding": "UTF-8",
        },
        "manifest_schema": MANIFEST_SCHEMA,
    }


def load_query_set(source: Any):
    """Loads a custom query set (folder, zip path/bytes, file mapping or inline manifest)."""
    from .query_sets import load_query_set as _load

    return _load(source)


def validate_query_set(
    source: Any,
    *,
    benchmark_id: str | None = None,
    engines: Iterable[str] = (),
    catalog: str | None = None,
    schema: str | None = None,
) -> dict:
    """Validates a custom query set and renders it for ``engines`` (``lakebench.query_set_validation/1``)."""
    from .query_sets import validate_query_set as _validate

    return _validate(source, benchmark_id=benchmark_id, engines=engines, catalog=catalog, schema=schema)


def verify_dataset(
    benchmark_id: str,
    location: str,
    *,
    format: str = "parquet",
    scale: float | None = None,
    tables: Iterable[str] | None = None,
    levels: Iterable[str] | None = None,
    storage_options: Mapping[str, Any] | None = None,
    schema_policy: str = "warn",
    metadata_locations: Mapping[str, str] | None = None,
) -> dict:
    """Engine-independent dataset checks at a local path or s3:// URI (`lakebench.dataset_check/2`).

    See `lakebench_api.verification`.
    """
    from .verification import verify_dataset as _verify

    return _verify(
        benchmark_id,
        location,
        format=format,
        scale=scale,
        tables=tables,
        levels=levels,
        storage_options=storage_options,
        schema_policy=schema_policy,
        metadata_locations=metadata_locations,
    )


def describe_catalogs() -> list[CatalogDescriptor]:
    """Describes every known catalog provider and each registered engine's support for it, sorted by ID.

    A provider with no engine bindings (e.g. Unity Catalog OSS, Iceberg REST) is known but
    implemented by no adapter.
    """
    return describe_catalog_providers({spec.engine_id: tuple(spec.catalogs) for spec in engine_specs()})


def describe_compatibility(extra_evidence: Mapping[str, Any] | Iterable[Any] | None = None) -> list[CompatibilityCell]:
    """Qualification cells (benchmark x engine x workload mode x storage profile), sorted by key.

    Bundled evidence is merged with ``extra_evidence``: a ``lakebench.qualification/1``
    document mapping, or an iterable of `CompatibilityCell` objects or cell mappings. An
    external cell replaces the bundled cell with the same key and is labelled ``external``;
    cells for other keys are added. External cells must name a registered engine and
    benchmark and one of the benchmark's workload modes; a cell above ``unimplemented`` must
    not claim a mode or benchmark the adapter rejects, and its check totals must match the
    benchmark's query (or, for ``load``, table) count.

    Bundled evidence describes the built-in specs only: it is returned for an ID only while
    the built-in spec is registered, not after `register_engine(..., replace=True)` (or
    `register_benchmark`) put another adapter under that ID.
    """
    external = external_cells(extra_evidence)
    engines = {spec.engine_id: spec for spec in engine_specs()}
    benchmarks = {spec.benchmark_id: spec for spec in benchmark_specs()}
    benchmark_classes: dict[str, Any] = {}
    for cell in external:
        if cell.engine_id not in engines:
            raise ValueError(f"External evidence names unknown engine {cell.engine_id!r}.")
        if cell.benchmark_id not in benchmarks:
            raise ValueError(f"External evidence names unknown benchmark {cell.benchmark_id!r}.")
        if cell.benchmark_id not in benchmark_classes:
            benchmark_classes[cell.benchmark_id] = load_object(benchmarks[cell.benchmark_id].benchmark_class_path)
        _check_external_cell(cell, engines[cell.engine_id], benchmark_classes[cell.benchmark_id])
    bundled = [
        cell
        for cell in bundled_cells()
        if cell.engine_id in engines
        and cell.benchmark_id in benchmarks
        and is_builtin_engine_spec(engines[cell.engine_id])
        and is_builtin_benchmark_spec(benchmarks[cell.benchmark_id])
    ]
    return merge(bundled, external)


def _check_external_cell(cell: CompatibilityCell, spec: EngineSpec, benchmark_class: type) -> None:
    label = "/".join(cell.key)
    modes = tuple(benchmark_class.MODE_REGISTRY)
    if cell.workload_mode not in modes:
        raise ValueError(
            f"External evidence {label} names workload mode {cell.workload_mode!r}, which benchmark "
            f"{cell.benchmark_id!r} does not have; expected one of {modes}."
        )
    if cell.state == "unimplemented":
        return
    if cell.workload_mode in ("load", "load_and_query") and not spec.capabilities.supports_load:
        raise ValueError(f"External evidence {label}: engine {cell.engine_id!r} does not support load modes.")
    try:
        engine_class = load_object(spec.engine_class_path)
    except ImportError:
        # A third-party adapter module that imports its SDK at top level: cannot check here.
        engine_class = None
    registry = getattr(benchmark_class, "BENCHMARK_IMPL_REGISTRY", None)
    if engine_class is not None and registry is not None and engine_class not in registry:
        raise ValueError(
            f"External evidence {label}: engine {cell.engine_id!r} is not registered for benchmark "
            f"{cell.benchmark_id!r}."
        )
    for check in cell.evidence.checks if cell.evidence else ():
        expected = len(benchmark_class.TABLE_REGISTRY if check.kind == "load" else benchmark_class.QUERY_REGISTRY)
        if check.total != expected:
            unit = "tables" if check.kind == "load" else "queries"
            raise ValueError(
                f"External evidence {label}: {check.kind} check total {check.total} does not match the "
                f"benchmark's {expected} {unit}."
            )


def validate_engine_config(engine_id: str, config: Mapping[str, Any]) -> None:
    """Raises `ConfigError` if ``config`` does not satisfy the engine's schema."""
    spec = get_engine_spec(engine_id)
    spec.config.validate(config, engine_id=engine_id, schema_id=spec.config_schema_id)


def create_engine(engine_id: str, config: Mapping[str, Any]) -> Any:
    """Validates ``config`` and builds the engine.

    Raises `ConfigError` for invalid configuration, before any SDK import, and
    `lakebench.engines.base.MissingDependenciesError` naming the extra to install
    when the engine's SDK is missing.
    """
    spec = get_engine_spec(engine_id)
    spec.config.validate(config, engine_id=engine_id, schema_id=spec.config_schema_id)
    # Check the spec's modules before importing the class: a third-party adapter module may
    # import its SDK at top level, which would otherwise fail without the install hint.
    _verify_spec_dependencies(spec)
    engine_class = load_object(spec.engine_class_path)
    verify = getattr(engine_class, "verify_dependencies", None)
    if callable(verify):
        verify()
    return spec.build(engine_class, spec.config.apply_defaults(config))


def _verify_spec_dependencies(spec: EngineSpec) -> None:
    """Raises `MissingDependenciesError` naming the extra when a spec's modules cannot be found."""
    status = dependency_status(spec)
    if status.installed:
        return
    from lakebench.engines.base import MissingDependenciesError

    missing = ", ".join(f"`{module}`" for module in status.missing_modules)
    hint = f"pip install lakebench[{spec.install_extra}]" if spec.install_extra else "pip install the missing modules"
    raise MissingDependenciesError(
        f"Engine '{spec.engine_id}' requires {missing}, which is not installed. Run `{hint}`."
    )


def create_benchmark(benchmark_id: str, engine: Any, config: Mapping[str, Any] | None = None) -> Any:
    """Builds a benchmark for an engine created by `create_engine` (or constructed directly)."""
    spec = get_benchmark_spec(benchmark_id)
    return spec.build(load_object(spec.benchmark_class_path), engine, dict(config or {}))
