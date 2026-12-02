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
#: Rows per Parquet row group unless max_row_group_size says otherwise (delta-rs uses the same).
DEFAULT_ROW_GROUP_ROWS = 1024 * 1024
#: Codec names pyarrow's writer takes (UNCOMPRESSED is "none" there).
_PYARROW_CODECS = {"UNCOMPRESSED": "none"}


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
    - ``max_row_group_size``: rows per Parquet row group (default 1,048,576); batches are buffered
      up to this size, so row groups match Delta's.
    - ``format_version``: Iceberg table format version, 1 or 2 (default 2).
    - ``properties``: Iceberg table properties (not ``format-version`` or ``write.*``).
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
        if isinstance(self.format_version, bool) or self.format_version not in FORMAT_VERSIONS:
            raise ValueError(f"format_version must be one of: {', '.join(map(str, FORMAT_VERSIONS))}.")
        target = options.get("target_file_size")
        self.target_file_size = DEFAULT_TARGET_FILE_SIZE if target is None else int(target)
        self.batch_rows = int(options.get("batch_rows", 65536))
        row_group = options.get("max_row_group_size")
        self.max_row_group_size = DEFAULT_ROW_GROUP_ROWS if row_group is None else int(row_group)
        if min(self.batch_rows, self.target_file_size, self.max_row_group_size) < 1:
            raise ValueError("batch_rows, target_file_size and max_row_group_size must be positive.")
        properties = options.get("properties") or {}
        if not all(isinstance(k, str) and isinstance(v, str) for k, v in properties.items()):
            raise ValueError("properties must map strings to strings.")
        reserved = sorted(k for k in properties if k == "format-version" or k.startswith("write."))
        if reserved:
            # LakeBench writes the data files itself: write.* properties would describe files it did
            # not produce that way, and format-version is the format_version option.
            raise ValueError(f"properties may not set {', '.join(reserved)}; use the loader options instead.")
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
        import pyarrow as pa
        import pyarrow.fs as pafs
        import pyarrow.parquet as pq
        from pyiceberg.io.pyarrow import schema_to_pyarrow

        fs, root = storage.filesystem(table_uri, storage_options)
        root = root.rstrip("/")
        if storage.is_local(table_uri) and any(char in root for char in "#?"):
            raise LoadError(
                f"Table {source.name}: Iceberg tables cannot be written to a local path containing '#' or '?' "
                f"({table_uri}); pyiceberg reads such paths as URI fragments or queries."
            )
        location = _location_uri(table_uri, root)
        existing = fs.get_file_info(root).type != pafs.FileType.NotFound
        if existing:
            contents = fs.get_file_info(pafs.FileSelector(root, allow_not_found=True))
            names = {entry.base_name for entry in contents}
            if names and self.mode == "error":
                raise LoadError(
                    f"Table {source.name}: {table_uri} is not empty; use mode 'overwrite' to replace an Iceberg table."
                )
            if names and not names <= {"metadata", "data"}:
                # Never delete what is not an Iceberg table written here (e.g. a Delta table).
                raise LoadError(
                    f"Table {source.name}: {table_uri} holds files other than an Iceberg table; not overwritten."
                )
            if names:
                fs.delete_dir_contents(root)
        stats = TransformStats()
        written: List[str] = []
        rows = 0
        properties = {
            **self.properties,
            "write.parquet.compression-codec": self.compression.lower(),
            "format-version": str(self.format_version),
        }
        workdir = tempfile.mkdtemp(prefix="lakebench-iceberg-")
        state: Dict[str, Any] = {"writer": None, "out": None}

        def close_file(abort: bool = False):
            writer, out = state["writer"], state["out"]
            state["writer"] = state["out"] = None
            if writer is None:
                return
            try:
                writer.close()
            finally:
                if abort and hasattr(out, "abort"):
                    out.abort()  # S3: abandon the multipart upload instead of completing it
                else:
                    out.close()

        try:
            catalog = self._catalog(workdir, table_uri, storage_options)
            table = catalog.create_table(
                f"lakebench.{source.name}", schema=source.target_schema, location=location, properties=properties
            )
            writer_schema = schema_to_pyarrow(table.schema())
            data_dir = f"{root}/data"
            fs.create_dir(data_dir)
            kwargs: Dict[str, Any] = {"compression": _PYARROW_CODECS.get(self.compression, self.compression.lower())}
            if self.options.get("compression_level") is not None:
                kwargs["compression_level"] = int(self.options["compression_level"])
            pending: List[Any] = []
            pending_rows = 0

            def flush():
                nonlocal pending, pending_rows
                if not pending:
                    return
                if state["writer"] is None:
                    name = f"{data_dir}/{uuid.uuid4().hex}.parquet"
                    state["out"] = fs.open_output_stream(name)
                    state["writer"] = pq.ParquetWriter(state["out"], writer_schema, **kwargs)
                    written.append(name)
                chunk = pa.Table.from_batches(pending, schema=writer_schema)
                state["writer"].write_table(chunk, row_group_size=self.max_row_group_size)
                pending, pending_rows = [], 0
                if state["out"].tell() >= self.target_file_size:
                    close_file()

            for batch in source.batches(self.batch_rows, stats):
                pending.append(batch.cast(writer_schema))
                pending_rows += batch.num_rows
                rows += batch.num_rows
                if pending_rows >= self.max_row_group_size:
                    flush()
            flush()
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
        except BaseException as error:
            try:
                close_file(abort=True)
            except Exception:
                pass
            _remove_written(fs, root, written, created=not existing)
            if isinstance(error, LoadError) or not isinstance(error, Exception):
                raise
            raise LoadError(f"Table {source.name}: Iceberg write to {table_uri} failed: {error}") from error
        finally:
            import shutil

            shutil.rmtree(workdir, ignore_errors=True)
        return {"rows": rows, "transform_stats": stats, "metadata_location": metadata_location}


def _file_uri(table_uri: str, path: str) -> str:
    """The URI of ``path`` (a path within the table's filesystem) in the table URI's scheme."""
    if storage.is_local(table_uri):
        # pyiceberg splits file URIs at '#'/'?' and does not decode %-escapes; such paths are
        # rejected before writing (see `write_table`), so the plain form is exact here.
        return "file://" + path
    return f"{storage.scheme(table_uri)}://{path}"


def _location_uri(table_uri: str, root: str) -> str:
    return _file_uri(table_uri, root)


def _remove_written(fs, root: str, written: List[str], *, created: bool) -> None:
    """Removes what this load wrote: the whole folder if it created it, else its data and metadata."""
    try:
        if created:
            fs.delete_dir(root)
            return
        for path in written:
            fs.delete_file(path)
        fs.delete_dir(f"{root}/metadata")
    except Exception:  # nothing written yet, or already gone
        pass
