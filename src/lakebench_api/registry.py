"""Engine and benchmark registries.

Built-in specs are loaded on first use from the modules listed in
`lakebench_api.engines.BUILTIN_SPEC_MODULES` and
`lakebench_api.benchmarks.BUILTIN_SPEC_MODULES`. Spec modules hold metadata and a
`build` function only; engine classes, and through them optional SDKs, are imported
when an engine is created, never during discovery.
"""

from __future__ import annotations

import importlib
import importlib.machinery
import importlib.util
import re
import sys
import threading
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Callable, Literal, Mapping

from .config_schema import ConfigSchema
from .descriptors import BenchmarkDescriptor, DependencyStatus, EngineCapabilities, EngineDescriptor

if TYPE_CHECKING:
    from .catalogs import EngineCatalogSupport


@dataclass(frozen=True)
class EngineSpec:
    engine_id: str
    #: Bump when this engine's configuration schema changes incompatibly.
    spec_version: int
    display_name: str
    flavor: str
    mode: Literal["embedded", "remote"]
    #: "package.module:ClassName"; imported only by `create_engine`.
    engine_class_path: str
    install_extra: str | None
    required_modules: tuple[str, ...]
    sql_rendering_profile: str
    config: ConfigSchema
    capabilities: EngineCapabilities
    #: Maps (engine class, validated config with defaults applied) to an engine instance.
    build: Callable[[type, Mapping[str, Any]], Any]
    #: Catalog providers the adapter can use (task 6.4). Empty: none declared.
    catalogs: tuple[EngineCatalogSupport, ...] = ()

    def __post_init__(self) -> None:
        providers = [support.provider_id for support in self.catalogs]
        duplicates = sorted({provider for provider in providers if providers.count(provider) > 1})
        if duplicates:
            raise ValueError(f"Engine '{self.engine_id}' declares catalog providers more than once: {duplicates}")

    @property
    def config_schema_id(self) -> str:
        return f"lakebench:engine/{self.engine_id}/config/{self.config.schema_version}"


@dataclass(frozen=True)
class BenchmarkSpec:
    benchmark_id: str
    #: "package.module:ClassName"; imported by `describe` and `build`.
    benchmark_class_path: str
    #: Builds the descriptor from the benchmark class. Must not touch engines or the network.
    describe: Callable[[type], BenchmarkDescriptor]
    #: Maps (benchmark class, engine, config) to a benchmark instance.
    build: Callable[[type, Any, Mapping[str, Any]], Any]


_lock = threading.RLock()
_engines: dict[str, EngineSpec] = {}
_benchmarks: dict[str, BenchmarkSpec] = {}
_builtins_loaded = False
_ID_PATTERN = re.compile(r"[a-z][a-z0-9_]*")


def _load_builtins() -> None:
    global _builtins_loaded
    with _lock:
        if _builtins_loaded:
            return
        from . import benchmarks, engines

        # Import every module before touching the tables, so a failed import leaves the
        # registry unchanged and the next call retries.
        engine_list = [importlib.import_module(name).SPEC for name in engines.BUILTIN_SPEC_MODULES]
        benchmark_list = [importlib.import_module(name).SPEC for name in benchmarks.BUILTIN_SPEC_MODULES]
        for spec in engine_list:
            _engines.setdefault(spec.engine_id, spec)
        for spec in benchmark_list:
            _benchmarks.setdefault(spec.benchmark_id, spec)
        _builtins_loaded = True


def is_builtin_engine_spec(spec: EngineSpec) -> bool:
    """Whether ``spec`` is the spec this LakeBench build ships for its ID (not a replacement)."""
    from . import engines

    return any(importlib.import_module(name).SPEC is spec for name in engines.BUILTIN_SPEC_MODULES)


def is_builtin_benchmark_spec(spec: BenchmarkSpec) -> bool:
    """Whether ``spec`` is the spec this LakeBench build ships for its ID (not a replacement)."""
    from . import benchmarks

    return any(importlib.import_module(name).SPEC is spec for name in benchmarks.BUILTIN_SPEC_MODULES)


def _register(table: dict, key: str, spec: Any, replace: bool, kind: str) -> None:
    if not isinstance(key, str) or not _ID_PATTERN.fullmatch(key):
        raise ValueError(f"{kind} ID must be non-empty snake_case: {key!r}")
    _load_builtins()
    with _lock:
        if key in table and not replace:
            raise ValueError(f"{kind} '{key}' is already registered; pass replace=True to override it.")
        table[key] = spec


def register_engine(spec: EngineSpec, *, replace: bool = False) -> None:
    _register(_engines, spec.engine_id, spec, replace, "Engine")


def register_benchmark(spec: BenchmarkSpec, *, replace: bool = False) -> None:
    _register(_benchmarks, spec.benchmark_id, spec, replace, "Benchmark")


def unregister_engine(engine_id: str) -> None:
    """Removes a registered engine (mainly for tests and adapter reloads)."""
    _load_builtins()
    with _lock:
        _engines.pop(engine_id, None)


def unregister_benchmark(benchmark_id: str) -> None:
    _load_builtins()
    with _lock:
        _benchmarks.pop(benchmark_id, None)


def engine_specs() -> list[EngineSpec]:
    _load_builtins()
    with _lock:
        return [_engines[key] for key in sorted(_engines)]


def benchmark_specs() -> list[BenchmarkSpec]:
    _load_builtins()
    with _lock:
        return [_benchmarks[key] for key in sorted(_benchmarks)]


def get_engine_spec(engine_id: str) -> EngineSpec:
    _load_builtins()
    with _lock:
        try:
            return _engines[engine_id]
        except KeyError:
            raise KeyError(f"Unknown engine '{engine_id}'. Registered engines: {sorted(_engines)}") from None


def get_benchmark_spec(benchmark_id: str) -> BenchmarkSpec:
    _load_builtins()
    with _lock:
        try:
            return _benchmarks[benchmark_id]
        except KeyError:
            raise KeyError(
                f"Unknown benchmark '{benchmark_id}'. Registered benchmarks: {sorted(_benchmarks)}"
            ) from None


def load_object(path: str) -> Any:
    """Imports "package.module:Attribute"."""
    module_name, _, attribute = path.partition(":")
    if not module_name or not attribute:
        raise ValueError(f"Expected 'module:attribute', got {path!r}")
    return getattr(importlib.import_module(module_name), attribute)


def module_available(name: str) -> bool:
    """Whether ``name`` can be imported, resolved without importing it or its parent packages.

    `importlib.util.find_spec("a.b")` imports package ``a``; for SDKs such as
    ``databricks.sql`` that is exactly what discovery must avoid, so submodules are
    located on the parent's search path instead.
    """
    parts = name.split(".")
    locations = None
    try:
        for index in range(len(parts)):
            full_name = ".".join(parts[: index + 1])
            last = index == len(parts) - 1
            if full_name in sys.modules:
                module = sys.modules[full_name]
                # A None entry blocks the import; an imported module may lack __spec__.
                if module is None:
                    return False
                if last:
                    return True
                locations = getattr(module, "__path__", None)
            else:
                if index == 0:
                    # Resolving a top-level name does not import anything.
                    spec = importlib.util.find_spec(full_name)
                else:
                    spec = importlib.machinery.PathFinder.find_spec(full_name, locations)
                if spec is None:
                    return False
                if last:
                    return True
                locations = spec.submodule_search_locations
            if not locations:
                return False
            locations = list(locations)
    except (ImportError, ValueError):
        return False
    return False


def dependency_status(spec: EngineSpec) -> DependencyStatus:
    missing = tuple(module for module in spec.required_modules if not module_available(module))
    return DependencyStatus(installed=not missing, missing_modules=missing, install_extra=spec.install_extra)


def lakebench_version() -> str:
    from importlib.metadata import PackageNotFoundError, version

    try:
        return version("lakebench")
    except PackageNotFoundError:
        return "unknown"


def engine_descriptor(spec: EngineSpec) -> EngineDescriptor:
    return EngineDescriptor(
        engine_id=spec.engine_id,
        spec_version=spec.spec_version,
        display_name=spec.display_name,
        flavor=spec.flavor,
        mode=spec.mode,
        sql_rendering_profile=spec.sql_rendering_profile,
        config_schema=spec.config.to_json_schema(spec.config_schema_id),
        capabilities=spec.capabilities,
        dependencies=dependency_status(spec),
        lakebench_version=lakebench_version(),
        catalogs=tuple(spec.catalogs),
    )
