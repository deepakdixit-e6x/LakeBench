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
class PublishedScale(_Serializable):
    """A scale factor offered for generation, with what the query set does at that scale."""

    scale_factor: int
    #: Scale whose query substitution parameters are used; None when queries have no
    #: scale-dependent parameters (dbOlympics).
    query_scale: int | None
    #: True when ``query_scale`` differs from ``scale_factor`` (TPC SF1/SF100 use SF1000
    #: substitutions, so query selectivity does not match the data).
    query_fallback: bool
    #: Pinned reference answers exist at this scale (dbOlympics validation).
    reference_answers: bool

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> PublishedScale:
        return cls(**_known(cls, data))


@dataclass(frozen=True)
class GeneratorTool(_Serializable):
    """The program that produces the data, as pinned by this build."""

    name: str
    source: str
    #: Source revision the build pins (or the upstream commit to build from).
    source_revision: str | None = None
    #: Version reported by the bundled binary; None when it is not bundled in this install.
    version: str | None = None

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> GeneratorTool:
        return cls(**_known(cls, data))


@dataclass(frozen=True)
class GeneratorRequirements(_Serializable):
    """What the runner environment needs to run the generator."""

    #: Platforms whose LakeBench wheels bundle the generator binary; empty when not bundled.
    bundled_platforms: tuple[str, ...] = ()
    #: Whether this installation contains the bundled binary (install-dependent, like
    #: ``EngineDescriptor.dependencies.installed``).
    bundled_here: bool = False
    #: The caller supplies a generator executable (``executable`` option).
    external_executable: bool = False
    #: The generator downloads data over the network.
    network: bool = False

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> GeneratorRequirements:
        values = _known(cls, data)
        values["bundled_platforms"] = tuple(values.get("bundled_platforms", ()))
        return cls(**values)


@dataclass(frozen=True)
class GeneratorDescriptor(_Serializable):
    """A benchmark's data generator. Engine-independent: it writes files to a folder.

    Engines only meet the data later: remote engines query tables registered over it,
    and engines with ``supports_load`` load it into their own tables (e.g. Delta).
    """

    generator_id: str
    display_name: str
    #: "generated" (scale-dependent synthetic data) or "fixed_download" (one fixed dataset).
    kind: Literal["generated", "fixed_download"]
    generator_class_path: str
    #: Scale factors offered for generation (empty for fixed datasets).
    published_scales: tuple[PublishedScale, ...]
    output_formats: tuple[str, ...]
    default_output_format: str
    #: Where output goes: a local or mounted folder (no object-store URIs).
    target: Literal["local_or_mounted_path"]
    #: JSON Schema of the generator options (row-group size, compression, threads, ...).
    #: ``scale_factor``, ``output_format`` and the target folder are not options.
    options_schema: dict[str, Any] = field(hash=False)
    #: Options that apply only to some output formats, e.g. {"compression": ["parquet"]}.
    option_formats: dict[str, tuple[str, ...]] = field(hash=False)
    requirements: GeneratorRequirements
    tool: GeneratorTool | None = None

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> GeneratorDescriptor:
        values = _known(cls, data)
        values["published_scales"] = tuple(PublishedScale.from_dict(item) for item in values["published_scales"])
        values["output_formats"] = tuple(values["output_formats"])
        values["option_formats"] = {key: tuple(item) for key, item in values.get("option_formats", {}).items()}
        values["requirements"] = GeneratorRequirements.from_dict(values["requirements"])
        if values.get("tool") is not None:
            values["tool"] = GeneratorTool.from_dict(values["tool"])
        return cls(**values)


@dataclass(frozen=True)
class LoaderBenchmarkSupport(_Serializable):
    """How a loader reads one benchmark's generated files."""

    benchmark_id: str
    #: Changes applied while loading (e.g. ClickBench type fixes); empty when none.
    transforms: tuple[str, ...] = ()

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> LoaderBenchmarkSupport:
        values = _known(cls, data)
        values["transforms"] = tuple(values.get("transforms", ()))
        return cls(**values)


@dataclass(frozen=True)
class LoaderDescriptor(_Serializable):
    """An engine-independent loader: generated files in, tables in one format out (ADR-0004)."""

    loader_id: str
    display_name: str
    output_format: str
    input_formats: tuple[str, ...]
    #: URI schemes tested for reading and writing ("file" = local paths). Other schemes that
    #: pyarrow.fs and the writer both understand are passed through untested.
    storage_schemes: tuple[str, ...]
    #: JSON Schema of the loader options (layout and write mode; not dataset identity).
    options_schema: dict[str, Any] = field(hash=False)
    benchmarks: tuple[LoaderBenchmarkSupport, ...]
    install_extra: str
    installed: bool
    #: Writer library and version pinned by this build.
    writer: str
    writer_version: str | None = None
    descriptor_version: int = DESCRIPTOR_VERSION

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> LoaderDescriptor:
        _check_version(data)
        values = _known(cls, data)
        values["input_formats"] = tuple(values["input_formats"])
        values["storage_schemes"] = tuple(values["storage_schemes"])
        values["benchmarks"] = tuple(LoaderBenchmarkSupport.from_dict(item) for item in values["benchmarks"])
        return cls(**values)


STREAM_PARAMETERS_NOTE = (
    "Order of the official TPC stream; the query text is the stored stream 0 output, so substitution "
    "parameters are stream 0's (official stream N SQL also differs in parameters)."
)


@dataclass(frozen=True)
class QuerySequence(_Serializable):
    """One query sequence of a benchmark: an order of its queries that can be listed and fetched."""

    #: ``query`` (registry order 1..N) or ``stream_<n>`` (official power-test stream order).
    sequence_id: str
    mode: str
    #: TPC stream number for stream sequences; None for registry order.
    stream: int | None
    query_count: int
    #: Whether a benchmark run executes this sequence (the runner's power_test uses stream 0).
    runnable: bool
    description: str

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> QuerySequence:
        return cls(**_known(cls, data))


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
    #: Data generators for the benchmark, engine-independent. Added compatibly in
    #: descriptor version 1: absent in older descriptors.
    generators: tuple[GeneratorDescriptor, ...] = ()
    #: Query sequences that can be listed and fetched (`describe_queries(sequence=...)`).
    #: Added compatibly in descriptor version 1.
    query_sequences: tuple[QuerySequence, ...] = ()
    descriptor_version: int = DESCRIPTOR_VERSION

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> BenchmarkDescriptor:
        _check_version(data)
        values = _known(cls, data)
        for name in ("query_streams", "canonical_query_scales", "reference_scales", "workload_modes"):
            values[name] = tuple(values[name])
        if values.get("generation_scales") is not None:
            values["generation_scales"] = ScaleRange.from_dict(values["generation_scales"])
        values["generators"] = tuple(GeneratorDescriptor.from_dict(item) for item in values.get("generators", ()))
        values["query_sequences"] = tuple(QuerySequence.from_dict(item) for item in values.get("query_sequences", ()))
        return cls(**values)


@dataclass(frozen=True)
class QueryDescriptor(_Serializable):
    """One query of a query set: canonical source and, when an engine was given, the rendered SQL."""

    query_id: str
    #: 1-based execution position in the mode's order.
    position: int
    #: Power-test stream progress such as "3/99" (TPC streams); None in query mode.
    progress: str | None
    #: The stored canonical text, byte for byte (generator output or upstream file).
    source_sql: str
    source_sha256: str
    #: SQL for the engine (dialect, rewrite rules, qualification); None without an engine.
    rendered_sql: str | None = None
    #: Registered rewrite rules applied while rendering, in order.
    applied_rules: tuple[str, ...] = ()

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> QueryDescriptor:
        values = _known(cls, data)
        values["applied_rules"] = tuple(values.get("applied_rules", ()))
        return cls(**values)


@dataclass(frozen=True)
class QuerySetDescriptor(_Serializable):
    """The queries a benchmark run executes for a scale and mode (`lakebench_api.describe_queries`)."""

    benchmark_id: str
    mode: str
    #: The data's generation scale as given (None: unknown or fixed dataset).
    generation_scale: float | None
    #: Scale whose query parameters are used; None when queries have no scale parameters.
    query_scale: int | None
    #: True when ``query_scale`` differs from ``generation_scale`` (selectivity does not match).
    query_fallback: bool
    scale_note: str
    #: Pinned reference answers exist at this scale (dbOlympics validation).
    reference_answers: bool
    engine_id: str | None
    dialect: str | None
    catalog: str | None
    schema: str | None
    #: How the stored queries were produced (generator, version, seed, stream, hashes) or sourced.
    provenance: dict[str, Any] = field(hash=False)
    queries: tuple[QueryDescriptor, ...] = ()
    #: The sequence described (``query``, ``stream_<n>``, or ``as_listed`` for custom sets/lists).
    sequence_id: str | None = None
    #: TPC stream number of the order, when a stream order was described.
    stream: int | None = None
    #: Caveats about the sequence (e.g. stream N order with stream 0 parameters).
    sequence_note: str | None = None
    descriptor_version: int = DESCRIPTOR_VERSION

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> QuerySetDescriptor:
        _check_version(data)
        values = _known(cls, data)
        values["queries"] = tuple(QueryDescriptor.from_dict(item) for item in values.get("queries", ()))
        return cls(**values)
