"""Delta loader: writes table sources as Delta tables with delta-rs (ADR-0004)."""

from __future__ import annotations

from typing import Any, Dict, Mapping, Optional, Sequence

from . import storage
from .sources import TableSource, TransformStats

LOADER_ID = "delta_rs"
OUTPUT_FORMAT = "delta"
MODES = ("error", "overwrite")
COMPRESSIONS = ("UNCOMPRESSED", "SNAPPY", "GZIP", "BROTLI", "LZ4", "ZSTD", "LZ4_RAW")
#: Valid ``compression_level`` per codec; codecs without levels accept none.
COMPRESSION_LEVELS = {"ZSTD": (1, 22), "GZIP": (0, 9), "BROTLI": (0, 11)}


def check_compression_level(compression: str, level: Any) -> Optional[str]:
    """A problem description, or None when ``level`` suits ``compression``."""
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


class LoadError(RuntimeError):
    """A table could not be written, or its written row count is wrong."""


class DeltaLoader:
    """Writes each table source to ``<target>/<table>`` as a Delta table.

    Options (all optional; layout only, not dataset identity):

    - ``mode``: ``"error"`` (default) refuses an existing table; ``"overwrite"`` replaces it.
    - ``target_file_size``: target data file size in bytes.
    - ``compression`` / ``compression_level``: Parquet codec (default ``ZSTD``) and level.
    - ``max_row_group_size``: maximum rows per Parquet row group.
    - ``partition_by``: ``{table: [columns]}``.
    - ``configuration``: Delta table properties, e.g. ``{"delta.appendOnly": "true"}``.
    - ``batch_rows``: rows per streamed batch (memory, default 65536).
    """

    def __init__(self, **options: Any):
        unknown = sorted(set(options) - set(OPTION_NAMES))
        if unknown:
            raise ValueError(f"Unknown Delta loader option(s): {', '.join(unknown)}.")
        self.options = dict(options)
        self.mode = options.get("mode", "error")
        if self.mode not in MODES:
            raise ValueError(f"mode must be one of: {', '.join(MODES)}.")
        compression = options.get("compression", "ZSTD")
        if compression not in COMPRESSIONS:
            raise ValueError(f"compression must be one of: {', '.join(COMPRESSIONS)}.")
        self.compression = compression
        problem = check_compression_level(compression, options.get("compression_level"))
        if problem:
            raise ValueError(problem + ".")
        self.batch_rows = int(options.get("batch_rows", 65536))
        if self.batch_rows < 1:
            raise ValueError("batch_rows must be positive.")
        self.partition_by: Mapping[str, Sequence[str]] = dict(options.get("partition_by") or {})

    @staticmethod
    def version() -> Optional[str]:
        try:
            from importlib.metadata import version

            return version("deltalake")
        except Exception:  # pragma: no cover - metadata missing
            return None

    def _writer_properties(self):
        from deltalake import WriterProperties

        kwargs: Dict[str, Any] = {"compression": self.compression}
        if self.options.get("compression_level") is not None:
            kwargs["compression_level"] = int(self.options["compression_level"])
        if self.options.get("max_row_group_size") is not None:
            kwargs["max_row_group_size"] = int(self.options["max_row_group_size"])
        return WriterProperties(**kwargs)

    def write_table(
        self,
        source: TableSource,
        table_uri: str,
        storage_options: Optional[Mapping[str, Any]],
        *,
        check_row_counts: bool = True,
    ) -> Dict[str, Any]:
        """Writes one table; returns ``{"rows", "transform_stats"}``. Raises `LoadError`."""
        import pyarrow as pa
        from deltalake import write_deltalake

        stats = TransformStats()
        counted = {"rows": 0}
        failure: Dict[str, str] = {}
        expected = source.expected_rows if check_row_counts else None

        def counting():
            for batch in source.batches(self.batch_rows, stats):
                counted["rows"] += batch.num_rows
                yield batch
            if expected is not None and counted["rows"] != expected:
                # Raised inside the stream, so delta-rs aborts before committing anything.
                failure["message"] = (
                    f"Table {source.name}: read {counted['rows']} rows, expected {expected} for the stated "
                    "scale. Nothing was committed; the dataset is incomplete or the scale is wrong."
                )
                raise LoadError(failure["message"])

        reader = pa.RecordBatchReader.from_batches(source.target_schema, counting())
        partition_by = list(self.partition_by.get(source.name) or [])
        if partition_by:
            missing = sorted(set(partition_by) - set(source.target_schema.names))
            if missing:
                raise LoadError(f"Table {source.name}: partition column(s) not in the table: {', '.join(missing)}.")
        try:
            write_deltalake(
                table_uri if not storage.is_local(table_uri) else storage.local_path(table_uri),
                reader,
                mode=self.mode,
                # Overwrite replaces the table, including a different schema or partitioning.
                schema_mode="overwrite" if self.mode == "overwrite" else None,
                # Explicit (possibly empty) list: on overwrite the requested layout replaces the old one.
                partition_by=partition_by if (partition_by or self.mode == "overwrite") else None,
                target_file_size=self.options.get("target_file_size"),
                writer_properties=self._writer_properties(),
                configuration=self.options.get("configuration"),
                storage_options=storage.delta_storage_options(table_uri, storage_options),
            )
        except Exception as error:
            if "message" in failure:
                raise LoadError(failure["message"]) from error
            raise LoadError(f"Table {source.name}: Delta write to {table_uri} failed: {error}") from error
        return {"rows": counted["rows"], "transform_stats": stats}


OPTION_NAMES = (
    "mode",
    "target_file_size",
    "compression",
    "compression_level",
    "max_row_group_size",
    "partition_by",
    "configuration",
    "batch_rows",
)
