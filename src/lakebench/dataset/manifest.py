"""Versioned dataset generation/preparation manifest (``lakebench.dataset/1``, LB-DATA-01).

A manifest states what a dataset is (benchmark and source version, generation scale,
seed, snapshot/periods, canonical schema hash, generator provenance, format, tables)
and what was checked about it (verification evidence). JSON is deterministic: keys are
sorted, scales that are integral serialize as integers, ``NaN``/``Inf`` are rejected.

``manifest_id`` is the sha256 of the identity-bearing fields only (`IDENTITY_FIELDS`):
copying a dataset to another location, recounting rows or adding verification
evidence does not change it. Locations, files, row counts, non-content generator
parameters (compression, threads, parts), timestamps and evidence are not identity.
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import os
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Mapping, Optional, Tuple

from .checks import CheckResult
from .scale import normalize_scale

SCHEMA = "lakebench.dataset/1"

FORMATS = ("parquet", "native", "delta", "iceberg", "engine_native")

#: Fields hashed into ``manifest_id`` (generator: name, version, executable_sha256,
#: source_revision and identity_parameters; tables: names only).
IDENTITY_FIELDS = (
    "schema",
    "benchmark_id",
    "benchmark_version",
    "generation_scale",
    "seed",
    "snapshot",
    "periods",
    "schema_hash",
    "format",
    "generator",
    "tables",
)


@dataclass(frozen=True)
class GeneratorInfo:
    """How the data was produced: generator build/executable provenance and parameters."""

    name: str
    version: Optional[str] = None
    #: sha256 of the executable or package that produced the data, when known.
    executable_sha256: Optional[str] = None
    source: Optional[str] = None
    #: Source revision the generator was built from, when known.
    source_revision: Optional[str] = None
    #: False when ``source_revision`` is the expected revision but the binary cannot prove it.
    source_revision_verified: Optional[bool] = None
    #: Parameters that change data content (identity), e.g. ``{"compat": "c"}``.
    identity_parameters: Mapping[str, Any] = field(default_factory=dict)
    #: Parameters that change only the physical layout (not identity): compression, threads, parts.
    parameters: Mapping[str, Any] = field(default_factory=dict)
    command: Tuple[str, ...] = ()

    def identity(self) -> Dict[str, Any]:
        return {
            "name": self.name,
            "version": self.version,
            "executable_sha256": self.executable_sha256,
            "source_revision": self.source_revision,
            "identity_parameters": dict(self.identity_parameters),
        }

    def to_dict(self) -> Dict[str, Any]:
        return {
            "name": self.name,
            "version": self.version,
            "executable_sha256": self.executable_sha256,
            "source": self.source,
            "source_revision": self.source_revision,
            "source_revision_verified": self.source_revision_verified,
            "identity_parameters": dict(self.identity_parameters),
            "parameters": dict(self.parameters),
            "command": list(self.command),
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "GeneratorInfo":
        return cls(
            name=data["name"],
            version=data.get("version"),
            executable_sha256=data.get("executable_sha256"),
            source=data.get("source"),
            source_revision=data.get("source_revision"),
            source_revision_verified=data.get("source_revision_verified"),
            identity_parameters=dict(data.get("identity_parameters") or {}),
            parameters=dict(data.get("parameters") or {}),
            command=tuple(data.get("command") or ()),
        )


@dataclass(frozen=True)
class TableEntry:
    name: str
    #: Table folder or URI.
    location: Optional[str] = None
    #: Data files relative to ``location``, sorted.
    files: Tuple[str, ...] = ()
    row_count: Optional[int] = None
    #: Where ``row_count`` came from, e.g. ``parquet_footer`` or ``delta_write``.
    row_count_source: Optional[str] = None
    #: Periods contained in this table (dbOlympics), in order.
    periods: Tuple[str, ...] = ()

    def to_dict(self) -> Dict[str, Any]:
        return {
            "name": self.name,
            "location": self.location,
            "files": list(self.files),
            "row_count": self.row_count,
            "row_count_source": self.row_count_source,
            "periods": list(self.periods),
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "TableEntry":
        return cls(
            name=data["name"],
            location=data.get("location"),
            files=tuple(data.get("files") or ()),
            row_count=data.get("row_count"),
            row_count_source=data.get("row_count_source"),
            periods=tuple(data.get("periods") or ()),
        )


@dataclass(frozen=True)
class DatasetManifest:
    benchmark_id: str
    #: Version of the benchmark source the data follows (e.g. TPC-H ``3.0.1``, dbOlympics commit).
    benchmark_version: Optional[str]
    #: Scale factor the data was generated at; ``None`` for fixed datasets (ClickBench).
    generation_scale: Optional[float]
    #: Canonical schema hash (same definition as ``lakebench_api`` ``schema_hash``).
    schema_hash: Optional[str]
    format: str
    seed: Optional[int] = None
    snapshot: Optional[str] = None
    periods: Tuple[str, ...] = ()
    generator: Optional[GeneratorInfo] = None
    tables: Tuple[TableEntry, ...] = ()
    #: Dataset root folder or URI (not identity).
    location: Optional[str] = None
    #: Scale of pinned reference results matching this dataset, if any (not identity).
    reference_scale: Optional[float] = None
    #: A recorded query-scale resolution (`ScaleResolution.to_dict()`), if any (not identity).
    query_scale_resolution: Optional[Mapping[str, Any]] = None
    #: Checks performed, with their evidence level and outcome (not identity).
    verification: Tuple[CheckResult, ...] = ()
    created_at: Optional[str] = None
    #: Namespaced extension data, e.g. ``{"dbolympics": {...}}`` (not identity).
    extensions: Mapping[str, Any] = field(default_factory=dict)
    schema: str = SCHEMA

    def __post_init__(self):
        if self.schema != SCHEMA:
            raise ValueError(f"Unsupported dataset manifest schema {self.schema!r}; expected {SCHEMA!r}.")
        if self.format not in FORMATS:
            raise ValueError(f"format must be one of: {', '.join(FORMATS)}.")
        object.__setattr__(self, "generation_scale", normalize_scale(self.generation_scale))
        object.__setattr__(self, "reference_scale", normalize_scale(self.reference_scale))
        object.__setattr__(self, "periods", tuple(self.periods))
        object.__setattr__(self, "tables", tuple(sorted(self.tables, key=lambda table: table.name)))
        names = [table.name for table in self.tables]
        duplicates = sorted({name for name in names if names.count(name) > 1})
        if duplicates:
            raise ValueError(f"Duplicate table entries: {', '.join(duplicates)}")
        object.__setattr__(self, "verification", tuple(self.verification))

    # identity ---------------------------------------------------------------------

    def identity(self) -> Dict[str, Any]:
        return {
            "schema": self.schema,
            "benchmark_id": self.benchmark_id,
            "benchmark_version": self.benchmark_version,
            "generation_scale": self.generation_scale,
            "seed": self.seed,
            "snapshot": self.snapshot,
            "periods": list(self.periods),
            "schema_hash": self.schema_hash,
            "format": self.format,
            "generator": self.generator.identity() if self.generator else None,
            "tables": [table.name for table in self.tables],
        }

    @property
    def manifest_id(self) -> str:
        return hashlib.sha256(_canonical_json(self.identity()).encode("utf-8")).hexdigest()

    # evidence ---------------------------------------------------------------------

    def with_verification(self, results: Iterable[CheckResult]) -> "DatasetManifest":
        """A copy with ``results`` appended to the verification evidence (same ``manifest_id``)."""
        return dataclasses.replace(self, verification=self.verification + tuple(results))

    def table(self, name: str) -> Optional[TableEntry]:
        return next((table for table in self.tables if table.name == name), None)

    # serialization ----------------------------------------------------------------

    def to_dict(self) -> Dict[str, Any]:
        data = self.identity()
        data.update(
            {
                "manifest_id": self.manifest_id,
                "generator": self.generator.to_dict() if self.generator else None,
                "tables": [table.to_dict() for table in self.tables],
                "location": self.location,
                "reference_scale": self.reference_scale,
                "query_scale_resolution": dict(self.query_scale_resolution)
                if self.query_scale_resolution is not None
                else None,
                "verification": [result.to_dict() for result in self.verification],
                "created_at": self.created_at,
                "extensions": dict(self.extensions),
            }
        )
        return data

    def to_json(self, indent: Optional[int] = 2) -> str:
        if indent is None:
            return _canonical_json(self.to_dict())
        return json.dumps(self.to_dict(), sort_keys=True, indent=indent, ensure_ascii=False, allow_nan=False) + "\n"

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "DatasetManifest":
        """Parses a manifest; unknown fields are ignored, a stated ``manifest_id`` must match."""
        schema = data.get("schema")
        if schema != SCHEMA:
            raise ValueError(f"Unsupported dataset manifest schema {schema!r}; expected {SCHEMA!r}.")
        generator = data.get("generator")
        manifest = cls(
            benchmark_id=data["benchmark_id"],
            benchmark_version=data.get("benchmark_version"),
            generation_scale=data.get("generation_scale"),
            schema_hash=data.get("schema_hash"),
            format=data["format"],
            seed=data.get("seed"),
            snapshot=data.get("snapshot"),
            periods=tuple(data.get("periods") or ()),
            generator=GeneratorInfo.from_dict(generator) if generator else None,
            tables=tuple(TableEntry.from_dict(table) for table in data.get("tables") or ()),
            location=data.get("location"),
            reference_scale=data.get("reference_scale"),
            query_scale_resolution=data.get("query_scale_resolution"),
            verification=tuple(CheckResult.from_dict(result) for result in data.get("verification") or ()),
            created_at=data.get("created_at"),
            extensions=dict(data.get("extensions") or {}),
        )
        stated = data.get("manifest_id")
        if stated is not None and stated != manifest.manifest_id:
            raise ValueError(
                f"manifest_id {stated} does not match the identity fields (computed {manifest.manifest_id})."
            )
        return manifest

    @classmethod
    def from_json(cls, text: str) -> "DatasetManifest":
        return cls.from_dict(json.loads(text))


def _canonical_json(data: Any) -> str:
    return json.dumps(data, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def write_manifest(manifest: DatasetManifest, path: str, overwrite: bool = False) -> str:
    """Writes ``manifest`` as JSON to a local path; refuses to replace a file unless ``overwrite``."""
    path = os.fspath(path)
    if os.path.exists(path) and not overwrite:
        raise FileExistsError(f"{path} exists; pass overwrite=True to replace it.")
    with open(path, "w", encoding="utf-8", newline="\n") as handle:
        handle.write(manifest.to_json())
    return path


def read_manifest(path: str) -> DatasetManifest:
    with open(os.fspath(path), "r", encoding="utf-8") as handle:
        return DatasetManifest.from_json(handle.read())


# builders ---------------------------------------------------------------------------


def _local_path(location: str) -> Optional[str]:
    location = os.fspath(location)
    if location.startswith("file://"):
        from urllib.parse import urlparse
        from urllib.request import url2pathname

        parsed = urlparse(location)
        return url2pathname(f"//{parsed.netloc}{parsed.path}" if parsed.netloc else parsed.path)
    if "://" in location:
        return None
    return location


def _join(location: str, name: str) -> str:
    return location.rstrip("/") + "/" + name if "://" in location else os.path.join(location, name)


def table_entry(
    benchmark_id: str,
    table: str,
    table_location: str,
    data_format: str = "parquet",
    include_row_counts: bool = True,
    periods: Iterable[str] = (),
) -> TableEntry:
    """Describes one table folder: its data files and, for local Parquet, the footer row count."""
    from .checks import table_data_files

    local = _local_path(table_location)
    files: List[str] = []
    row_count = None
    source = None
    if local is not None and os.path.isdir(local):
        paths = table_data_files(benchmark_id, local, data_format)
        files = sorted(os.path.relpath(path, local).replace(os.sep, "/") for path in paths)
        if include_row_counts and data_format == "parquet" and paths:
            import pyarrow.parquet as pq

            row_count = sum(pq.ParquetFile(path).metadata.num_rows for path in paths)
            source = "parquet_footer"
    return TableEntry(
        name=table,
        location=table_location,
        files=tuple(files),
        row_count=row_count,
        row_count_source=source,
        periods=tuple(periods),
    )


def build_manifest(
    benchmark_id: str,
    location: Optional[str],
    *,
    generation_scale: Optional[float],
    format: str = "parquet",
    seed: Optional[int] = None,
    snapshot: Optional[str] = None,
    periods: Iterable[str] = (),
    generator: Optional[GeneratorInfo] = None,
    tables: Optional[Iterable[str]] = None,
    include_row_counts: bool = True,
    query_scale_resolution: Optional[Mapping[str, Any]] = None,
    created_at: Optional[str] = None,
    extensions: Optional[Mapping[str, Any]] = None,
) -> DatasetManifest:
    """
    Describes a dataset under ``location`` (``<location>/<table>/...``) without writing anything.

    Table files are listed for local or mounted paths; Parquet row counts are read from
    footers when ``include_row_counts``. ``generation_scale`` is what the caller states
    the data was generated at; it is never inferred from paths or names (LB-DATA-03).
    """
    from ._resources import benchmark_version, canonical_schema_hash, check_benchmark_id, table_names

    check_benchmark_id(benchmark_id)
    periods = tuple(periods)
    names = list(tables) if tables is not None else table_names(benchmark_id)
    entries = tuple(
        table_entry(benchmark_id, name, _join(location, name), format, include_row_counts, periods)
        if location is not None
        else TableEntry(name=name, periods=periods)
        for name in names
    )
    reference_scale = None
    if benchmark_id == "dbolympics" and seed == 42 and generation_scale is not None:
        from ._resources import dbolympics_source_manifest

        if normalize_scale(generation_scale) in dbolympics_source_manifest()["reference_scales"]:
            reference_scale = generation_scale
    return DatasetManifest(
        benchmark_id=benchmark_id,
        benchmark_version=benchmark_version(benchmark_id),
        generation_scale=generation_scale,
        schema_hash=canonical_schema_hash(benchmark_id),
        format=format,
        seed=seed,
        snapshot=snapshot,
        periods=periods,
        generator=generator,
        tables=entries,
        location=location,
        reference_scale=reference_scale,
        query_scale_resolution=query_scale_resolution,
        created_at=created_at,
        extensions=dict(extensions or {}),
    )


def manifest_from_dbolympics_generation(
    generation: Mapping[str, Any], location: Optional[str], include_row_counts: bool = True
) -> DatasetManifest:
    """Maps the dbOlympics generator's ``lakebench_generation.json`` to a manifest."""
    from ._resources import dbolympics_source_manifest
    from .checks import DBOLYMPICS_PERIODS

    source = dbolympics_source_manifest()
    command = tuple(str(part) for part in generation.get("command") or ())
    parameters = {}
    if "--threads" in command:
        parameters["threads"] = int(command[command.index("--threads") + 1])
    generator = GeneratorInfo(
        name="dbolympics",
        executable_sha256=generation.get("generator_sha256"),
        source=source["upstream_repository"],
        source_revision=generation.get("expected_source_commit"),
        # The binary's source revision cannot be inferred from the binary itself.
        source_revision_verified=False,
        parameters=parameters,
        command=command,
    )
    return build_manifest(
        "dbolympics",
        location,
        generation_scale=generation["scale_factor"],
        format="parquet",
        seed=generation["seed"],
        snapshot=generation.get("snapshot"),
        periods=DBOLYMPICS_PERIODS,
        generator=generator,
        include_row_counts=include_row_counts,
        extensions={"dbolympics": {"lakebench_generation": dict(generation)}},
    )
