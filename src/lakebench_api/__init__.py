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
from .descriptors import (  # noqa: E402
    DESCRIPTOR_VERSION,
    BenchmarkDescriptor,
    DependencyStatus,
    EngineCapabilities,
    EngineDescriptor,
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
    load_object,
    register_benchmark,
    register_engine,
    unregister_benchmark,
    unregister_engine,
)

__all__ = [
    "DESCRIPTOR_VERSION",
    "EVIDENCE_STATES",
    "QUALIFICATION_FORMAT",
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
    "ScaleRange",
    "create_benchmark",
    "create_engine",
    "describe_benchmarks",
    "describe_catalogs",
    "describe_compatibility",
    "describe_engines",
    "register_benchmark",
    "register_engine",
    "unregister_benchmark",
    "unregister_engine",
    "validate_engine_config",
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
    benchmark and one of the benchmark's workload modes. Only cells for registered engines
    and benchmarks are returned.
    """
    external = external_cells(extra_evidence)
    engine_ids = {spec.engine_id for spec in engine_specs()}
    benchmarks = {spec.benchmark_id: spec for spec in benchmark_specs()}
    modes: dict[str, tuple[str, ...]] = {}
    for cell in external:
        if cell.engine_id not in engine_ids:
            raise ValueError(f"External evidence names unknown engine {cell.engine_id!r}.")
        if cell.benchmark_id not in benchmarks:
            raise ValueError(f"External evidence names unknown benchmark {cell.benchmark_id!r}.")
        if cell.benchmark_id not in modes:
            benchmark_class = load_object(benchmarks[cell.benchmark_id].benchmark_class_path)
            modes[cell.benchmark_id] = tuple(benchmark_class.MODE_REGISTRY)
        if cell.workload_mode not in modes[cell.benchmark_id]:
            raise ValueError(
                f"External evidence names workload mode {cell.workload_mode!r}, which benchmark "
                f"{cell.benchmark_id!r} does not have; expected one of {modes[cell.benchmark_id]}."
            )
    bundled = [cell for cell in bundled_cells() if cell.engine_id in engine_ids and cell.benchmark_id in benchmarks]
    return merge(bundled, external)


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
