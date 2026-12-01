"""Service-facing discovery and factory API for LakeBench (ADR-0001).

`describe_engines()` and `describe_benchmarks()` never import optional engine SDKs,
open connections or read environment variables or credentials. `create_engine()`
validates configuration first, then constructs the engine, which imports its SDK.
"""

import sys

if sys.version_info < (3, 10):  # pragma: no cover - exercised only on old interpreters
    raise ImportError("lakebench_api requires Python 3.10 or newer.")

from typing import Any, Mapping  # noqa: E402

from .config_schema import AuthAlternative, ConfigError, ConfigField, ConfigIssue, ConfigSchema  # noqa: E402
from .datasets import describe_dataset_checks  # noqa: E402
from .descriptors import (  # noqa: E402
    DESCRIPTOR_VERSION,
    BenchmarkDescriptor,
    DependencyStatus,
    EngineCapabilities,
    EngineDescriptor,
    ScaleRange,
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
    "AuthAlternative",
    "BenchmarkDescriptor",
    "BenchmarkSpec",
    "ConfigError",
    "ConfigField",
    "ConfigIssue",
    "ConfigSchema",
    "DependencyStatus",
    "EngineCapabilities",
    "EngineDescriptor",
    "EngineSpec",
    "ScaleRange",
    "create_benchmark",
    "create_engine",
    "describe_benchmarks",
    "describe_dataset_checks",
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
