"""Engine-independent dataset loaders (ADR-0004).

    from lakebench.loaders import load_dataset
    manifest = load_dataset(
        "tpch", "/data/tpch_sf1", "s3://bucket/tpch_sf1_delta",
        scale=1, target_storage_options={"aws_region": "us-east-1"},
    )

Generated files (one folder per table) are read from a local path or URI and written as
tables in a format (``delta`` today) to a local path or URI. The result is a
``lakebench.dataset/1`` manifest describing the loaded dataset.
"""

from __future__ import annotations

import dataclasses
from typing import Any, Iterable, Mapping, Optional

from .delta import LOADER_ID as DELTA_LOADER_ID
from .delta import DeltaLoader, LoadError
from .iceberg import LOADER_ID as ICEBERG_LOADER_ID
from .iceberg import IcebergLoader
from .sources import BENCHMARK_IDS, SourceError, TableSource, TransformStats, benchmark_table_sources

LOADERS = {DELTA_LOADER_ID: DeltaLoader, ICEBERG_LOADER_ID: IcebergLoader}
#: Extension key in the output manifest (ADR-0004 §5).
LOAD_EXTENSION = "lakebench.load"

__all__ = [
    "BENCHMARK_IDS",
    "DELTA_LOADER_ID",
    "ICEBERG_LOADER_ID",
    "IcebergLoader",
    "LOADERS",
    "LOAD_EXTENSION",
    "DeltaLoader",
    "LoadError",
    "SourceError",
    "TableSource",
    "TransformStats",
    "benchmark_table_sources",
    "load_dataset",
]


def load_dataset(
    benchmark_id: str,
    source_location: str,
    target_location: str,
    *,
    loader: str = DELTA_LOADER_ID,
    options: Optional[Mapping[str, Any]] = None,
    scale: Optional[float] = None,
    tables: Optional[Iterable[str]] = None,
    source_manifest: Any = None,
    source_storage_options: Optional[Mapping[str, Any]] = None,
    target_storage_options: Optional[Mapping[str, Any]] = None,
    check_row_counts: bool = True,
):
    """Loads a generated dataset into a table format; returns its `DatasetManifest`.

    ``source_manifest`` (the generator's `DatasetManifest`, optional) supplies the dataset
    identity and lineage; its benchmark and scale must agree with the arguments when both
    are given. ``scale`` is required for exact row-count checks on scale-dependent tables.
    Storage options use delta-rs key names (``aws_region``, ``aws_endpoint_url``, ...).
    """
    from lakebench.dataset._resources import benchmark_version, canonical_schema_hash
    from lakebench.dataset.manifest import DatasetManifest, TableEntry

    if loader not in LOADERS:
        raise ValueError(f"Unknown loader '{loader}'. Known: {', '.join(sorted(LOADERS))}.")
    if source_manifest is not None:
        if source_manifest.benchmark_id != benchmark_id:
            raise ValueError("source_manifest is for a different benchmark.")
        if scale is not None and source_manifest.generation_scale not in (None, scale):
            raise ValueError("scale differs from source_manifest.generation_scale.")
        if source_manifest.format != "parquet":
            raise ValueError("source_manifest must describe Parquet files.")
        scale = source_manifest.generation_scale if scale is None else scale
    writer = LOADERS[loader](**dict(options or {}))
    from lakebench.dataset._resources import table_names

    unknown_partitioned = sorted(set(getattr(writer, "partition_by", {}) or {}) - set(table_names(benchmark_id)))
    if unknown_partitioned:
        raise ValueError(f"partition_by names unknown {benchmark_id} table(s): {', '.join(unknown_partitioned)}.")
    from . import storage

    sources = benchmark_table_sources(
        benchmark_id, source_location, storage_options=source_storage_options, tables=tables, scale=scale
    )
    entries = []
    metadata_locations = {}
    transforms = {}
    replaced = {}
    for source in sources:
        table_uri = storage.join(target_location, source.name)
        written = writer.write_table(source, table_uri, target_storage_options, check_row_counts=check_row_counts)
        entries.append(
            TableEntry(
                name=source.name,
                location=table_uri,
                row_count=written["rows"],
                row_count_source="load_write",
                periods=source.periods,
            )
        )
        if written.get("metadata_location"):
            metadata_locations[source.name] = written["metadata_location"]
        if source.transform_description:
            transforms[source.name] = list(source.transform_description)
        stats = written["transform_stats"].to_dict()
        if stats["replaced_invalid_utf8"]:
            replaced[source.name] = stats["replaced_invalid_utf8"]

    extension = {
        "loader": {"id": loader, "version": writer.version(), "options": _jsonable(writer.options)},
        "derived_from": source_manifest.manifest_id if source_manifest is not None else None,
        "source_location": source_location,
        "row_counts_checked": bool(check_row_counts),
        "transforms": transforms,
        "replaced_invalid_utf8": replaced,
    }
    if metadata_locations:
        # Iceberg: engines read or register each table by its metadata file.
        extension["iceberg_metadata_locations"] = dict(sorted(metadata_locations.items()))
    base = dict(
        benchmark_id=benchmark_id,
        benchmark_version=benchmark_version(benchmark_id),
        generation_scale=scale,
        schema_hash=canonical_schema_hash(benchmark_id),
        format=writer_format(loader),
        tables=tuple(entries),
        location=target_location,
    )
    if source_manifest is not None:
        base.update(
            benchmark_version=source_manifest.benchmark_version,
            schema_hash=source_manifest.schema_hash,
            seed=source_manifest.seed,
            snapshot=source_manifest.snapshot,
            periods=source_manifest.periods,
            generator=source_manifest.generator,
            reference_scale=source_manifest.reference_scale,
            query_scale_resolution=source_manifest.query_scale_resolution,
            extensions={**dict(source_manifest.extensions), LOAD_EXTENSION: extension},
        )
    else:
        base["extensions"] = {LOAD_EXTENSION: extension}
    return DatasetManifest(**base)


def writer_format(loader: str) -> str:
    from .delta import OUTPUT_FORMAT as DELTA_FORMAT
    from .iceberg import OUTPUT_FORMAT as ICEBERG_FORMAT

    return {DELTA_LOADER_ID: DELTA_FORMAT, ICEBERG_LOADER_ID: ICEBERG_FORMAT}[loader]


def _jsonable(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {str(key): _jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(item) for item in value]
    if dataclasses.is_dataclass(value):
        return dataclasses.asdict(value)
    return value
