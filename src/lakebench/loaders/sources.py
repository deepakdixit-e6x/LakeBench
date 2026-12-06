"""Table sources: what each benchmark's generated files are, as tables (ADR-0004 §2).

A source never writes anything. It lists each table's files, states the target Arrow
schema, and optionally transforms record batches (ClickBench's type fixes). Loaders turn
sources into a table format.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Iterable, Iterator, List, Mapping, Optional, Sequence, Tuple

from . import storage

BENCHMARK_IDS = ("tpch", "tpcds", "dbolympics", "clickbench")

#: ClickBench columns stored as int64 seconds since the epoch.
CLICKBENCH_TIMESTAMP_COLUMNS = ("EventTime", "ClientEventTime", "LocalEventTime")
#: ClickBench column stored as uint16 days since the epoch.
CLICKBENCH_DATE_COLUMN = "EventDate"


class SourceError(ValueError):
    """The source files are missing, incomplete or do not match the expected schema."""


@dataclass
class TransformStats:
    """What a transform changed, recorded in the output manifest."""

    replaced_invalid_utf8: Dict[str, int] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {"replaced_invalid_utf8": dict(sorted(self.replaced_invalid_utf8.items()))}


@dataclass(frozen=True)
class TableSource:
    name: str
    #: Paths within ``filesystem``, in load order.
    files: Tuple[str, ...]
    source_schema: Any
    target_schema: Any
    filesystem: Any = field(repr=False, compare=False)
    #: ``(batch, stats) -> batch`` producing ``target_schema``; None when the files already match.
    transform: Optional[Callable[[Any, TransformStats], Any]] = field(default=None, repr=False, compare=False)
    #: Human-readable description of ``transform`` (recorded in the manifest).
    transform_description: Tuple[str, ...] = ()
    expected_rows: Optional[int] = None
    #: Other valid row counts (`lakebench.dataset.alternative_row_counts`), accepted like ``expected_rows``.
    alternative_rows: Tuple[int, ...] = ()
    periods: Tuple[str, ...] = ()

    def row_count_error(self, rows: int) -> Optional[str]:
        """Why ``rows`` read is not a valid count for this table (None when it is or none is defined)."""
        if self.expected_rows is None or rows == self.expected_rows or rows in self.alternative_rows:
            return None
        expected = " or ".join(str(count) for count in (self.expected_rows, *self.alternative_rows))
        return (
            f"Table {self.name}: read {rows} rows, expected {expected} for the stated scale. "
            "Nothing was committed; the dataset is incomplete or the scale is wrong."
        )

    def batches(self, batch_rows: int, stats: TransformStats) -> Iterator[Any]:
        """Record batches in ``target_schema``, streamed file by file."""
        import pyarrow.parquet as pq

        for path in self.files:
            with self.filesystem.open_input_file(path) as handle:
                parquet = pq.ParquetFile(handle)
                for batch in parquet.iter_batches(batch_size=batch_rows):
                    if self.transform is not None:
                        batch = self.transform(batch, stats)
                    if batch.schema != self.target_schema:
                        batch = batch.cast(self.target_schema)
                    yield batch


def _read_schema(fs: Any, path: str) -> Any:
    import pyarrow.parquet as pq

    with fs.open_input_file(path) as handle:
        return pq.ParquetFile(handle).schema_arrow


def _normalize_views(schema: Any) -> Any:
    """Arrow view types (``string_view``/``binary_view``) become their plain types."""
    import pyarrow as pa

    def plain(data_type):
        if data_type == pa.string_view():
            return pa.string()
        if data_type == pa.binary_view():
            return pa.binary()
        if pa.types.is_list(data_type) or pa.types.is_large_list(data_type):
            return pa.list_(plain(data_type.value_type))
        return data_type

    return pa.schema([field_.with_type(plain(field_.type)) for field_ in schema], metadata=schema.metadata)


def _drop_metadata(schema: Any) -> Any:
    return schema.remove_metadata()


def _table_root(fs: Any, root: str, table: str) -> str:
    return f"{root.rstrip('/')}/{table}"


def _uniform_schema(fs: Any, table: str, files: Sequence[str]) -> Any:
    first = _drop_metadata(_read_schema(fs, files[0]))
    for path in files[1:]:
        observed = _drop_metadata(_read_schema(fs, path))
        if not observed.equals(first):
            raise SourceError(f"Table {table}: {path} has a different schema from {files[0]}.")
    return first


def _tpc_sources(
    benchmark_id: str, fs: Any, root: str, tables: Sequence[str], expected: Mapping, alternatives: Mapping
) -> List[TableSource]:
    sources = []
    for table in tables:
        files = storage.list_files(fs, _table_root(fs, root, table), (".parquet",))
        if not files:
            raise SourceError(f"Table {table}: no Parquet files under {_table_root(fs, root, table)}.")
        schema = _uniform_schema(fs, table, files)
        sources.append(
            TableSource(
                name=table,
                files=tuple(files),
                source_schema=schema,
                target_schema=_normalize_views(schema),
                filesystem=fs,
                expected_rows=expected.get(table),
                alternative_rows=tuple(alternatives.get(table, ())),
            )
        )
    return sources


def _dbolympics_sources(fs: Any, root: str, tables: Sequence[str], expected: Mapping) -> List[TableSource]:
    import pyarrow as pa

    from lakebench.datagen.dbolympics import PERIODS, _arrow_type
    from lakebench.dataset._resources import dbolympics_schema

    registry = {table["name"]: table for table in dbolympics_schema()["tables"]}
    sources = []
    for table in tables:
        files = [f"{_table_root(fs, root, table)}/{period}.parquet" for period in PERIODS]
        missing = [path for path in files if not storage.exists(fs, path)]
        if missing:
            raise SourceError(f"Table {table}: incomplete snapshot, missing {', '.join(missing)}.")
        target = pa.schema(
            [
                pa.field(column["name"], _arrow_type(column["type"]), nullable=column["nullable"])
                for column in registry[table]["columns"]
            ]
        )
        for path in files:
            observed = _drop_metadata(_read_schema(fs, path))
            if not observed.equals(target):
                raise SourceError(f"Table {table}: {path} does not match the canonical dbOlympics schema.")
        sources.append(
            TableSource(
                name=table,
                files=tuple(files),
                source_schema=target,
                target_schema=target,
                filesystem=fs,
                expected_rows=expected.get(table),
                periods=tuple(PERIODS),
            )
        )
    return sources


def _binary_to_utf8(array: Any, column: str, stats: TransformStats) -> Any:
    """UTF-8 strings from binary; invalid sequences become U+FFFD (ADR-0004 §7) and are counted."""
    import pyarrow as pa

    if array.type == pa.binary_view():
        array = array.cast(pa.binary())
    try:
        return array.cast(pa.string())
    except pa.ArrowInvalid:
        values = array.to_pylist()
        replaced = 0
        decoded = []
        for value in values:
            if value is None:
                decoded.append(None)
                continue
            try:
                decoded.append(value.decode("utf-8"))
            except UnicodeDecodeError:
                decoded.append(value.decode("utf-8", "replace"))
                replaced += 1
        stats.replaced_invalid_utf8[column] = stats.replaced_invalid_utf8.get(column, 0) + replaced
        return pa.array(decoded, type=pa.string())


def _clickbench_target(schema: Any) -> Any:
    import pyarrow as pa

    fields = []
    for field_ in schema:
        data_type = field_.type
        if field_.name in CLICKBENCH_TIMESTAMP_COLUMNS and pa.types.is_integer(data_type):
            data_type = pa.timestamp("us", tz="UTC")
        elif field_.name == CLICKBENCH_DATE_COLUMN and pa.types.is_integer(data_type):
            data_type = pa.date32()
        elif pa.types.is_binary(data_type) or pa.types.is_large_binary(data_type) or data_type == pa.binary_view():
            data_type = pa.string()
        elif data_type == pa.string_view():
            data_type = pa.string()
        fields.append(field_.with_type(data_type))
    return pa.schema(fields)


def _clickbench_transform(target: Any) -> Callable[[Any, TransformStats], Any]:
    import pyarrow as pa

    def transform(batch, stats: TransformStats):
        arrays = []
        for index, field_ in enumerate(target):
            array = batch.column(index)
            if array.type == field_.type:
                arrays.append(array)
            elif pa.types.is_timestamp(field_.type):
                arrays.append(array.cast(pa.int64()).cast(pa.timestamp("s", tz="UTC")).cast(field_.type))
            elif field_.type == pa.date32():
                arrays.append(array.cast(pa.int32()).cast(pa.date32()))
            elif field_.type == pa.string() and (
                pa.types.is_binary(array.type) or pa.types.is_large_binary(array.type) or array.type == pa.binary_view()
            ):
                arrays.append(_binary_to_utf8(array, field_.name, stats))
            else:
                arrays.append(array.cast(field_.type))
        return pa.RecordBatch.from_arrays(arrays, schema=target)

    return transform


def _clickbench_sources(fs: Any, root: str, tables: Sequence[str], expected: Mapping) -> List[TableSource]:
    sources = []
    for table in tables:
        files = storage.list_files(fs, _table_root(fs, root, table), (".parquet",))
        if not files:
            raise SourceError(f"Table {table}: no Parquet files under {_table_root(fs, root, table)}.")
        schema = _uniform_schema(fs, table, files)
        target = _clickbench_target(schema)
        sources.append(
            TableSource(
                name=table,
                files=tuple(files),
                source_schema=schema,
                target_schema=target,
                filesystem=fs,
                transform=_clickbench_transform(target),
                transform_description=(
                    "binary text columns -> UTF-8 string (invalid sequences -> U+FFFD, counted)",
                    f"{CLICKBENCH_DATE_COLUMN}: integer days since epoch -> date",
                    ", ".join(CLICKBENCH_TIMESTAMP_COLUMNS) + ": integer seconds since epoch -> timestamp(us, UTC)",
                ),
                expected_rows=expected.get(table),
            )
        )
    return sources


def benchmark_table_sources(
    benchmark_id: str,
    location: str,
    *,
    storage_options: Optional[Mapping[str, Any]] = None,
    tables: Optional[Iterable[str]] = None,
    scale: Optional[float] = None,
    source_format: str = "parquet",
) -> List[TableSource]:
    """Table sources for a generated dataset rooted at ``location`` (one folder per table).

    ``location`` is a local path or URI; ``scale`` is the generation scale the caller
    states (used only for expected row counts). Only Parquet input is supported.
    """
    from lakebench.dataset._resources import alternative_row_counts, expected_row_counts, table_names

    if benchmark_id not in BENCHMARK_IDS:
        raise ValueError(f"Unknown benchmark '{benchmark_id}'. Known: {', '.join(BENCHMARK_IDS)}.")
    if source_format != "parquet":
        raise ValueError("Loaders read Parquet input only; generate with output_format='parquet'.")
    known = table_names(benchmark_id)
    selected = list(known) if tables is None else list(tables)
    unknown = sorted(set(selected) - set(known))
    if not selected or unknown or len(selected) != len(set(selected)):
        raise ValueError(f"tables must be unique {benchmark_id} table names; unknown: {', '.join(unknown) or '-'}.")
    fs, root = storage.filesystem(location, storage_options)
    expected = expected_row_counts(benchmark_id, scale)
    if benchmark_id in ("tpch", "tpcds"):
        alternatives = alternative_row_counts(benchmark_id, scale)
        return _tpc_sources(benchmark_id, fs, root, selected, expected, alternatives)
    if benchmark_id == "dbolympics":
        return _dbolympics_sources(fs, root, selected, expected)
    return _clickbench_sources(fs, root, selected, expected)
