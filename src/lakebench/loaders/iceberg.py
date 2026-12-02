"""Iceberg loader: writes table sources as Iceberg tables with pyiceberg (ADR-0004).

Data files are written by LakeBench (streamed, Parquet with Iceberg field IDs, size-rolled)
and registered in **one** snapshot per table with ``add_files``; no catalog service is
needed. A throwaway local SQLite catalog is used only while writing. Each table is
published by its metadata location (``<table>/metadata/NNNNN-<uuid>.metadata.json``), which
engines read directly (DuckDB ``iceberg_scan``) or register (Trino ``register_table``,
Snowflake ``CREATE ICEBERG TABLE ... METADATA_FILE_PATH``).
"""

from __future__ import annotations

import os
import tempfile
import uuid
from typing import Any, Dict, List, Mapping, Optional

from . import storage
from .delta import LoadError
from .sources import TableSource, TransformStats

LOADER_ID = "pyiceberg"
OUTPUT_FORMAT = "iceberg"
MODES = ("error", "overwrite")
COMPRESSIONS = ("UNCOMPRESSED", "SNAPPY", "GZIP", "BROTLI", "LZ4", "ZSTD")
COMPRESSION_LEVELS = {"ZSTD": (1, 22), "GZIP": (0, 9), "BROTLI": (0, 11)}
FORMAT_VERSIONS = (1, 2)
OPTION_NAMES = (
    "mode",
    "target_file_size",
    "compression",
    "compression_level",
    "max_row_group_size",
    "format_version",
    "properties",
    "batch_rows",
)
DEFAULT_TARGET_FILE_SIZE = 512 * 1024 * 1024


def check_compression_level(compression: str, level: Any) -> Optional[str]:
    if level is None:
        return None
    if isinstance(level, bool) or not isinstance(level, int):
        return "compression_level must be an integer"
    bounds = COMPRESSION_LEVELS.get(compression)
    if bounds is None:
        return f"compression {compression} takes no compression_level"
    if not bounds[0] <= level <= bounds[1]:
        return f"compression_level for {compression} must be between {bounds[0]} and {bounds[1]}"
    return None


def pyiceberg_properties(uri: str, storage_options: Optional[Mapping[str, Any]]) -> Dict[str, str]:
    """pyiceberg FileIO properties for ``uri`` from delta-rs style storage options."""
    if storage.scheme(uri) not in storage.S3_SCHEMES:
        return {}
    options = {str(k).lower(): str(v) for k, v in (storage_options or {}).items()}
    mapping = {
        "s3.access-key-id": ("aws_access_key_id", "access_key_id"),
        "s3.secret-access-key": ("aws_secret_access_key", "secret_access_key"),
        "s3.session-token": ("aws_session_token", "session_token", "aws_token", "token"),
        "s3.region": ("aws_region", "region", "aws_default_region"),
        "s3.endpoint": ("aws_endpoint_url", "aws_endpoint", "endpoint_url", "endpoint"),
    }
    properties = {}
    for prop, keys in mapping.items():
        for key in keys:
            if options.get(key):
                properties[prop] = options[key]
                break
    if properties.get("s3.endpoint"):
        # S3-compatible endpoints (MinIO, S3Mock, ...) generally need path-style requests.
        properties.setdefault("s3.force-virtual-addressing", "false")
    return properties


class IcebergLoader:
    """Writes each table source to ``<target>/<table>`` as an Iceberg table.

    Options (all optional; layout only, not dataset identity):

    - ``mode``: ``"error"`` (default) refuses an existing table; ``"overwrite"`` deletes the existing
      table folder and writes a new table (unlike Delta, the old table is gone if the write fails).
    - ``target_file_size``: data file size in bytes before a new file starts (default 512 MiB).
    - ``compression`` / ``compression_level``: Parquet codec (default ``ZSTD``) and level.
    - ``max_row_group_size``: maximum rows per Parquet row group.
    - ``format_version``: Iceberg table format version, 1 or 2 (default 2).
    - ``properties``: Iceberg table properties.
    - ``batch_rows``: rows per streamed batch (memory, default 65536).

    Partitioning is not offered: data files are registered as written.
    """

    def __init__(self, **options: Any):
        unknown = sorted(set(options) - set(OPTION_NAMES))
        if unknown:
            raise ValueError(f"Unknown Iceberg loader option(s): {', '.join(unknown)}.")
        self.options = dict(options)
        self.mode = options.get("mode", "error")
        if self.mode not in MODES:
            raise ValueError(f"mode must be one of: {', '.join(MODES)}.")
        self.compression = options.get("compression", "ZSTD")
        if self.compression not in COMPRESSIONS:
            raise ValueError(f"compression must be one of: {', '.join(COMPRESSIONS)}.")
        problem = check_compression_level(self.compression, options.get("compression_level"))
        if problem:
            raise ValueError(problem + ".")
        self.format_version = options.get("format_version", 2)
        if self.format_version not in FORMAT_VERSIONS:
            raise ValueError(f"format_version must be one of: {', '.join(map(str, FORMAT_VERSIONS))}.")
        self.target_file_size = int(options.get("target_file_size") or DEFAULT_TARGET_FILE_SIZE)
        self.batch_rows = int(options.get("batch_rows", 65536))
        if self.batch_rows < 1 or self.target_file_size < 1:
            raise ValueError("batch_rows and target_file_size must be positive.")
        properties = options.get("properties") or {}
        if not all(isinstance(k, str) and isinstance(v, str) for k, v in properties.items()):
            raise ValueError("properties must map strings to strings.")
        self.properties = dict(properties)

    @staticmethod
    def version() -> Optional[str]:
        try:
            from importlib.metadata import version

            return version("pyiceberg")
        except Exception:  # pragma: no cover
            return None

    def _catalog(self, workdir: str, uri: str, storage_options):
        from pyiceberg.catalog.sql import SqlCatalog

        properties = {"uri": f"sqlite:///{os.path.join(workdir, 'catalog.db')}", "warehouse": f"file://{workdir}"}
        properties.update(pyiceberg_properties(uri, storage_options))
        catalog = SqlCatalog("lakebench", **properties)
        catalog.create_namespace("lakebench")
        return catalog

    def write_table(
        self,
        source: TableSource,
        table_uri: str,
        storage_options: Optional[Mapping[str, Any]],
        *,
        check_row_counts: bool = True,
    ) -> Dict[str, Any]:
        """Writes one table; returns ``{"rows", "transform_stats", "metadata_location"}``. Raises `LoadError`."""
        import pyarrow.fs as pafs
        import pyarrow.parquet as pq
        from pyiceberg.io.pyarrow import schema_to_pyarrow

        fs, root = storage.filesystem(table_uri, storage_options)
        location = table_uri if not storage.is_local(table_uri) else "file://" + storage.local_path(table_uri)
        metadata_dir = f"{root.rstrip('/')}/metadata"
        if fs.get_file_info(metadata_dir).type != pafs.FileType.NotFound:
            if self.mode == "error":
                raise LoadError(f"Table {source.name}: an Iceberg table already exists at {table_uri}.")
            fs.delete_dir(root)
        stats = TransformStats()
        written: List[str] = []
        rows = 0
        properties = {
            "write.parquet.compression-codec": self.compression.lower(),
            "format-version": str(self.format_version),
            **self.properties,
        }
        workdir = tempfile.mkdtemp(prefix="lakebench-iceberg-")
        try:
            catalog = self._catalog(workdir, table_uri, storage_options)
            table = catalog.create_table(
                f"lakebench.{source.name}", schema=source.target_schema, location=location, properties=properties
            )
            writer_schema = schema_to_pyarrow(table.schema())
            data_dir = f"{root.rstrip('/')}/data"
            fs.create_dir(data_dir)
            writer = None
            out = None
            kwargs: Dict[str, Any] = {"compression": self.compression.lower()}
            if self.options.get("compression_level") is not None:
                kwargs["compression_level"] = int(self.options["compression_level"])

            def close_file():
                nonlocal writer, out
                if writer is not None:
                    writer.close()
                    out.close()
                    writer = out = None

            for batch in source.batches(self.batch_rows, stats):
                if writer is None:
                    name = f"{data_dir}/{uuid.uuid4().hex}.parquet"
                    out = fs.open_output_stream(name)
                    writer = pq.ParquetWriter(out, writer_schema, **kwargs)
                    written.append(name)
                writer.write_batch(batch.cast(writer_schema), row_group_size=self.options.get("max_row_group_size"))
                rows += batch.num_rows
                if out.tell() >= self.target_file_size:
                    close_file()
            close_file()
            expected = source.expected_rows if check_row_counts else None
            if expected is not None and rows != expected:
                raise LoadError(
                    f"Table {source.name}: read {rows} rows, expected {expected} for the stated scale. "
                    "Nothing was committed; the dataset is incomplete or the scale is wrong."
                )
            if written:
                # One snapshot for all files; they carry Iceberg field IDs, so no name mapping is needed.
                table.add_files([_file_uri(table_uri, path) for path in written])
            metadata_location = catalog.load_table(f"lakebench.{source.name}").metadata_location
        except LoadError:
            _remove_table(fs, root)
            raise
        except Exception as error:
            _remove_table(fs, root)
            raise LoadError(f"Table {source.name}: Iceberg write to {table_uri} failed: {error}") from error
        finally:
            import shutil

            shutil.rmtree(workdir, ignore_errors=True)
        return {"rows": rows, "transform_stats": stats, "metadata_location": metadata_location}


def _file_uri(table_uri: str, path: str) -> str:
    """The URI of ``path`` (a path within the table's filesystem) in the table URI's scheme."""
    if storage.is_local(table_uri):
        return "file://" + path
    return f"{storage.scheme(table_uri)}://{path}"


def _remove_table(fs, root: str) -> None:
    try:
        fs.delete_dir(root)
    except Exception:  # nothing written yet, or already gone
        pass
