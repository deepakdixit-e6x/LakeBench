"""Versioned, JSON-serializable descriptors for engines and benchmarks.

Descriptors are plain frozen dataclasses. `to_dict()` returns JSON-compatible data
(tuples become lists) and `to_json()` serializes it with sorted keys, so the same
descriptor always produces the same bytes. `from_dict()` ignores unknown keys, so
consumers can read descriptors written by a newer compatible version (LB-META-07).
"""

from __future__ import annotations

import dataclasses
import json
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal, Mapping

if TYPE_CHECKING:
    from .catalogs import EngineCatalogSupport

#: Version of the descriptor layout. Bump on incompatible changes only; adding an
#: optional field is compatible because readers ignore unknown keys.
DESCRIPTOR_VERSION = 1


def _jsonable(value: Any) -> Any:
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {f.name: _jsonable(getattr(value, f.name)) for f in dataclasses.fields(value)}
    if isinstance(value, Mapping):
        return {str(key): _jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(item) for item in value]
    return value


def to_json(value: Any) -> str:
    """Deterministic JSON: sorted keys, compact separators, ASCII only."""
    return json.dumps(_jsonable(value), sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def _known(cls: type, data: Mapping[str, Any]) -> dict[str, Any]:
    names = {f.name for f in dataclasses.fields(cls)}
    return {key: value for key, value in data.items() if key in names}


def _check_version(data: Mapping[str, Any]) -> None:
    version = data.get("descriptor_version")
    if version != DESCRIPTOR_VERSION:
        raise ValueError(f"Unsupported descriptor_version {version!r}; expected {DESCRIPTOR_VERSION}.")


class _Serializable:
    def to_dict(self) -> dict[str, Any]:
        return _jsonable(self)

    def to_json(self) -> str:
        # Through to_dict(), so subclasses that add derived keys serialize them too.
        return to_json(self.to_dict())


@dataclass(frozen=True)
class ScaleRange(_Serializable):
    """Scale factors a data generator accepts. ``None`` bounds are open."""

    minimum: float | None = None
    maximum: float | None = None
    exclusive_minimum: bool = False
    integer_only: bool = False

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> ScaleRange:
        return cls(**_known(cls, data))


@dataclass(frozen=True)
class EngineCapabilities(_Serializable):
    """Declared (static) engine capabilities. Installed and qualified state are reported separately."""

    table_formats: tuple[str, ...]
    supports_load: bool
    supports_registration: bool
    registration_scope: Literal["session", "persistent", "none"]
    streaming: Literal["batches", "rows", "buffered", "none"]
    native_query_handle: Literal["on_submit", "after_completion", "none"]
    cancellation: Literal["native", "cooperative", "none"]
    concurrency_modes: tuple[str, ...] = ("sequential",)
    thread_safety: Literal["instance", "none"] = "instance"

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> EngineCapabilities:
        values = _known(cls, data)
        for name in ("table_formats", "concurrency_modes"):
            if name in values:
                values[name] = tuple(values[name])
        return cls(**values)


@dataclass(frozen=True)
class DependencyStatus(_Serializable):
    """Whether the engine's optional SDK modules can be found, checked without importing them."""

    installed: bool
    missing_modules: tuple[str, ...]
    install_extra: str | None

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> DependencyStatus:
        values = _known(cls, data)
        values["missing_modules"] = tuple(values.get("missing_modules", ()))
        return cls(**values)


@dataclass(frozen=True)
class EngineDescriptor(_Serializable):
    engine_id: str
    spec_version: int
    display_name: str
    flavor: str
    mode: Literal["embedded", "remote"]
    sql_rendering_profile: str
    config_schema: dict[str, Any] = field(hash=False)
    capabilities: EngineCapabilities
    dependencies: DependencyStatus
    lakebench_version: str
    #: Catalog providers the adapter can use, with operations and evidence (task 6.4).
    #: Added compatibly in descriptor version 1: absent in older descriptors.
    catalogs: tuple[EngineCatalogSupport, ...] = ()
    descriptor_version: int = DESCRIPTOR_VERSION

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> EngineDescriptor:
        from .catalogs import EngineCatalogSupport

        _check_version(data)
        values = _known(cls, data)
        values["capabilities"] = EngineCapabilities.from_dict(values["capabilities"])
        values["dependencies"] = DependencyStatus.from_dict(values["dependencies"])
        values["catalogs"] = tuple(EngineCatalogSupport.from_dict(item) for item in values.get("catalogs", ()))
        return cls(**values)


@dataclass(frozen=True)
class BenchmarkDescriptor(_Serializable):
    benchmark_id: str
    display_name: str
    upstream_source: str
    upstream_version: str
    #: sha256 over the canonical schema resources; see `lakebench_api.benchmarks._common`.
    schema_hash: str
    #: sha256 over the canonical query resources, ordered by name.
    query_set_hash: str
    table_count: int
    #: Distinct query templates for generated query sets (TPC-DS: 99); None for fixed query sets.
    template_query_count: int | None
    #: Executable queries, counting template variants separately (TPC-DS: 103).
    executable_query_count: int
    query_streams: tuple[str, ...]
    generation_scales: ScaleRange | None
    canonical_query_scales: tuple[int, ...]
    reference_scales: tuple[int, ...]
    workload_modes: tuple[str, ...]
    descriptor_version: int = DESCRIPTOR_VERSION

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> BenchmarkDescriptor:
        _check_version(data)
        values = _known(cls, data)
        for name in ("query_streams", "canonical_query_scales", "reference_scales", "workload_modes"):
            values[name] = tuple(values[name])
        if values.get("generation_scales") is not None:
            values["generation_scales"] = ScaleRange.from_dict(values["generation_scales"])
        return cls(**values)
