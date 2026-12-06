"""Reusable dataset checks with explicit evidence levels (LB-DATA-03/06/07).

Levels are different kinds of evidence and are never merged:

- ``completeness``: every required table (and for dbOlympics every period, exactly
  once) is present;
- ``schema``: tables have the canonical columns with compatible types;
- ``row_count``: row counts equal the counts the benchmark defines for the stated
  scale (tables without a defined count are ``not_applicable``);
- ``content``: result/content verification. Not produced here; it belongs to query
  validation (task 6.2) and is listed so manifests can carry it.

Each check reports a status per table (partial results, LB-DATA-06) and an overall
status: ``failed`` if any table failed, else ``error`` if any table could not be
checked, else ``passed`` if any table passed, else ``not_applicable``.

Sources: ``files`` checks read a dataset at a local path, ``file://`` or ``s3://`` URI
(directory listings, Parquet footers, Delta transaction logs and snapshots; never data rows). ``engine`` checks inspect what an engine session can see using
read-only ``SELECT`` statements (``information_schema.columns`` and ``count(*)``).
Nothing here creates, replaces or writes tables or files, and no scale is inferred
from a path, schema or catalog name: row-count expectations use only the scale the
caller states.
"""

from __future__ import annotations

import datetime
import os
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from ..datagen.dbolympics import PERIODS as _DBOLYMPICS_PERIODS
from . import _types
from ._resources import (
    alternative_row_counts,
    check_benchmark_id,
    expected_row_counts,
    expected_schema,
    table_names,
)

COMPLETENESS = "completeness"
SCHEMA = "schema"
ROW_COUNT = "row_count"
CONTENT = "content"
LEVELS = (COMPLETENESS, SCHEMA, ROW_COUNT, CONTENT)

PASSED = "passed"
FAILED = "failed"
NOT_APPLICABLE = "not_applicable"
ERROR = "error"
STATUSES = (PASSED, FAILED, NOT_APPLICABLE, ERROR)

FILES = "files"
ENGINE = "engine"
SOURCES = (FILES, ENGINE)

#: dbOlympics snapshot ``through-2025-Q4``: each table is one Parquet file per period.
DBOLYMPICS_PERIODS = tuple(_DBOLYMPICS_PERIODS)

_NATIVE_SUFFIXES = {"tpch": ".tbl", "tpcds": ".dat"}

#: ClickBench's published Parquet stores dates/timestamps as integers and strings as
#: binary; LakeBench casts them on load, so file-level checks compare names only.
_FILE_TYPES_NOT_CANONICAL = ("clickbench",)


@dataclass(frozen=True)
class TableResult:
    table: str
    status: str
    details: Mapping[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {"table": self.table, "status": self.status, "details": dict(self.details)}

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "TableResult":
        return cls(table=data["table"], status=data["status"], details=dict(data.get("details") or {}))


@dataclass(frozen=True)
class CheckResult:
    """Evidence from one check: what was checked, how, at which level, and the outcome per table."""

    check: str
    level: str
    source: str
    method: str
    status: str
    tables: Tuple[TableResult, ...] = ()
    details: Mapping[str, Any] = field(default_factory=dict)
    performed_at: Optional[str] = None

    def __post_init__(self):
        if self.level not in LEVELS:
            raise ValueError(f"level must be one of: {', '.join(LEVELS)}.")
        if self.status not in STATUSES:
            raise ValueError(f"status must be one of: {', '.join(STATUSES)}.")
        if self.source not in SOURCES:
            raise ValueError(f"source must be one of: {', '.join(SOURCES)}.")
        object.__setattr__(self, "tables", tuple(self.tables))

    def table(self, name: str) -> Optional[TableResult]:
        return next((result for result in self.tables if result.table == name), None)

    @property
    def summary(self) -> Dict[str, int]:
        return {status: sum(1 for result in self.tables if result.status == status) for status in STATUSES}

    def to_dict(self) -> Dict[str, Any]:
        return {
            "check": self.check,
            "level": self.level,
            "source": self.source,
            "method": self.method,
            "status": self.status,
            "summary": self.summary,
            "tables": [result.to_dict() for result in self.tables],
            "details": dict(self.details),
            "performed_at": self.performed_at,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "CheckResult":
        return cls(
            check=data["check"],
            level=data["level"],
            source=data["source"],
            method=data["method"],
            status=data["status"],
            tables=tuple(TableResult.from_dict(result) for result in data.get("tables") or ()),
            details=dict(data.get("details") or {}),
            performed_at=data.get("performed_at"),
        )


def aggregate_status(statuses: Iterable[str]) -> str:
    statuses = set(statuses)
    for status in (FAILED, ERROR, PASSED):
        if status in statuses:
            return status
    return NOT_APPLICABLE


def _now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _result(
    check: str, level: str, source: str, method: str, tables: Sequence[TableResult], details: Mapping[str, Any]
) -> CheckResult:
    return CheckResult(
        check=check,
        level=level,
        source=source,
        method=method,
        status=aggregate_status(result.status for result in tables),
        tables=tuple(tables),
        details=dict(details),
        performed_at=_now(),
    )


def _whole_check(
    check: str, level: str, source: str, method: str, tables: Sequence[str], status: str, reason: str, **details
) -> CheckResult:
    return _result(
        check, level, source, method, [TableResult(table, status, {"reason": reason}) for table in tables], details
    )


def _scope(benchmark_id: str, tables: Optional[Iterable[str]]) -> Tuple[List[str], str]:
    check_benchmark_id(benchmark_id)
    known = table_names(benchmark_id)
    if tables is None:
        return known, "all"
    tables = list(dict.fromkeys(tables))
    unknown = sorted(set(tables) - set(known))
    if unknown:
        raise ValueError(f"Unknown {benchmark_id} tables: {', '.join(unknown)}")
    return tables, "all" if set(tables) == set(known) else "subset"


# file-level checks -------------------------------------------------------------------


_NO_LOCATION = "no location is known for this table"


def _matcher(benchmark_id: str, data_format: str):
    if data_format == "parquet":
        return lambda name: name.endswith(".parquet")
    if data_format == "native" and benchmark_id in _NATIVE_SUFFIXES:
        suffix = _NATIVE_SUFFIXES[benchmark_id]
        # TPC-H parallel dbgen output is named <table>.tbl.<step>.
        return lambda name: name.endswith(suffix) or (suffix + ".") in name
    return None


def table_data_files(benchmark_id: str, table_dir: str, data_format: str) -> List[str]:
    """Data files of one local table folder (hidden and ``_``-prefixed entries skipped), sorted."""
    matches = _matcher(benchmark_id, data_format)
    if matches is None:
        return []
    found = []
    for directory, subdirectories, files in os.walk(table_dir):
        subdirectories[:] = sorted(d for d in subdirectories if not d.startswith((".", "_")))
        found.extend(
            os.path.join(directory, name) for name in files if not name.startswith((".", "_")) and matches(name)
        )
    return sorted(found)


@dataclass(frozen=True)
class _TableLocation:
    """Where one table lives: its display location (path or URI) and the filesystem to read it with."""

    display: Optional[str]
    #: Set when the location cannot be opened (unsupported scheme, bad options, ...).
    error: Optional[str] = None
    filesystem: Any = None
    path: Optional[str] = None
    uri: Optional[str] = None
    storage_options: Mapping[str, Any] = field(default_factory=dict)

    def exists_dir(self) -> bool:
        import pyarrow.fs as pafs

        return self.filesystem.get_file_info(self.path).type == pafs.FileType.Directory

    def list(self, matches) -> List[str]:
        """Matching files under the table folder (recursive, hidden/``_`` entries skipped), sorted."""
        import pyarrow.fs as pafs

        base = self.path.rstrip("/")
        found = []
        for entry in self.filesystem.get_file_info(pafs.FileSelector(base, recursive=True)):
            if entry.type != pafs.FileType.File:
                continue
            relative = entry.path[len(base) :].lstrip("/")
            parts = relative.split("/")
            if any(part.startswith((".", "_")) for part in parts) or not matches(parts[-1]):
                continue
            found.append(entry.path)
        return sorted(found)

    def relative(self, path: str) -> str:
        return path[len(self.path.rstrip("/")) :].lstrip("/")


def _table_locations(
    location: Optional[str],
    names: Sequence[str],
    table_locations: Optional[Mapping[str, str]],
    storage_options: Optional[Mapping[str, Any]],
) -> Dict[str, _TableLocation]:
    """Each table's location: ``table_locations[table]`` if given, else ``<location>/<table>``.

    Local paths, ``file://`` and ``s3://`` URIs are read through ``lakebench.loaders.storage``
    with ``storage_options`` (delta-rs key names).
    """
    from urllib.parse import urlparse

    from ..loaders import storage

    recorded = dict(table_locations or {})
    options = dict(storage_options or {})
    filesystems: Dict[Tuple[str, str], Any] = {}  # one filesystem (and region lookup) per store
    result: Dict[str, _TableLocation] = {}
    for table in names:
        uri = recorded.get(table) or (storage.join(os.fspath(location), table) if location is not None else None)
        if uri is None:
            result[table] = _TableLocation(display=None)
            continue
        uri = os.fspath(uri)
        display = storage.local_path(uri) if storage.is_local(uri) else uri
        try:
            key = (storage.scheme(uri), urlparse(uri).netloc if "://" in uri else "")
            if key in filesystems and key[0] in storage.S3_SCHEMES:
                parsed = urlparse(uri)
                filesystem, path = filesystems[key], f"{parsed.netloc}{parsed.path}".rstrip("/")
            else:
                filesystem, path = storage.filesystem(uri, options)
                filesystems[key] = filesystem
        except Exception as exc:  # reported per table, like an unreachable store
            result[table] = _TableLocation(display, error=_error_text(exc), uri=uri)
            continue
        result[table] = _TableLocation(display, None, filesystem, path, uri, options)
    return result


def _file_details(
    benchmark_id: str,
    format: str,
    location: Optional[str],
    scope: str,
    table_locations: Optional[Mapping[str, str]],
) -> Dict[str, Any]:
    details: Dict[str, Any] = {
        "benchmark_id": benchmark_id,
        "format": format,
        "location": None if location is None else os.fspath(location),
        "scope": scope,
    }
    if table_locations:
        details["table_locations"] = dict(sorted(table_locations.items()))
    return details


def _no_native_layout(benchmark_id: str, format: str) -> Optional[str]:
    if format == "native" and benchmark_id not in _NATIVE_SUFFIXES:
        return f"{benchmark_id} has no native file layout"
    return None


def _location_error(table: str, where: _TableLocation) -> Optional[TableResult]:
    if where.error is not None:
        return TableResult(table, ERROR, {"reason": where.error, "location": where.display})
    if where.filesystem is None:
        return TableResult(table, ERROR, {"reason": _NO_LOCATION})
    return None


def _files_or_failure(benchmark_id: str, table: str, where: _TableLocation, data_format: str):
    unusable = _location_error(table, where)
    if unusable is not None:
        return None, unusable
    try:
        if not where.exists_dir():
            return None, TableResult(table, FAILED, {"reason": "table folder is missing", "location": where.display})
        files = where.list(_matcher(benchmark_id, data_format))
    except Exception as exc:  # unreachable store, denied, ...: not checked, not passed
        return None, TableResult(table, ERROR, {"reason": _error_text(exc), "location": where.display})
    if not files:
        return None, TableResult(table, FAILED, {"reason": f"no {data_format} data files", "location": where.display})
    return files, None


# Delta: the transaction log and the latest snapshot -----------------------------------


DELTA_EXTRA_REASON = "Delta checks need the deltalake package (pip install lakebench[delta])"


def _delta_table(where: _TableLocation):
    """The table's latest Delta snapshot, read through delta-rs with the table's storage options."""
    from deltalake import DeltaTable

    from ..loaders import storage

    uri = storage.local_path(where.uri) if storage.is_local(where.uri) else where.uri
    options = storage.delta_storage_options(where.uri, where.storage_options)
    region = getattr(where.filesystem, "region", None)
    lowered = {key.lower() for key in options}
    if region and storage.scheme(where.uri) in storage.S3_SCHEMES and not lowered & {"aws_region", "region"}:
        # The listing resolved the bucket's region; give delta-rs the same one.
        options["AWS_REGION"] = region
    return DeltaTable(uri, storage_options=options or None)


def _delta_arrow_schema(table) -> Any:
    schema = table.schema()
    import pyarrow as pa

    exported = schema.to_arrow() if hasattr(schema, "to_arrow") else schema.to_pyarrow()
    return pa.schema(exported)


DELETION_VECTORS_REASON = (
    "the table enables deletion vectors, which this reader cannot apply, so file statistics may count "
    "deleted rows; inspect the row count through an engine"
)


def _uses_deletion_vectors(table) -> bool:
    protocol = table.protocol()
    features = set(getattr(protocol, "reader_features", None) or ()) | set(
        getattr(protocol, "writer_features", None) or ()
    )
    return "deletionVectors" in features


def _delta_row_count(table) -> Tuple[int, str]:
    """Rows in the latest snapshot: from file statistics when every file has them, else Parquet footers.

    Raises `ValueError` for tables with deletion vectors (physical counts would overcount).
    """
    import pyarrow as pa

    if _uses_deletion_vectors(table):
        raise ValueError(DELETION_VECTORS_REASON)
    actions = pa.table(table.get_add_actions(flatten=True))
    if "num_records" in actions.column_names:
        records = actions.column("num_records")
        if records.null_count == 0:
            return int(sum(records.to_pylist())), "delta_file_statistics"
    return int(table.to_pyarrow_dataset().count_rows()), "parquet_footers"


def _delta_snapshot(table_name: str, where: _TableLocation) -> Tuple[Any, Optional[TableResult]]:
    unusable = _location_error(table_name, where)
    if unusable is not None:
        return None, unusable
    try:
        import deltalake  # noqa: F401
    except ImportError:
        return None, TableResult(table_name, ERROR, {"reason": DELTA_EXTRA_REASON, "location": where.display})
    from deltalake.exceptions import TableNotFoundError

    try:
        return _delta_table(where), None
    except TableNotFoundError as exc:  # the data is not there: a failed dataset
        return None, TableResult(
            table_name, FAILED, {"reason": f"not a Delta table: {_error_text(exc)}", "location": where.display}
        )
    except Exception as exc:  # access, network, region, protocol: could not be checked
        return None, TableResult(
            table_name,
            ERROR,
            {"reason": f"could not read the Delta table: {_error_text(exc)}", "location": where.display},
        )


def check_completeness(
    benchmark_id: str,
    location: Optional[str],
    *,
    format: str = "parquet",
    tables: Optional[Iterable[str]] = None,
    table_locations: Optional[Mapping[str, str]] = None,
    storage_options: Optional[Mapping[str, Any]] = None,
    metadata_locations: Optional[Mapping[str, str]] = None,
) -> CheckResult:
    """
    Every required table has data in its folder; dbOlympics has each period exactly once.

    A table's folder is ``table_locations[table]`` when given (e.g. a manifest's
    ``TableEntry.location``), otherwise ``<location>/<table>``. Locations may be local paths
    or ``s3://`` URIs (``storage_options``). For Delta, the table's transaction log must
    have commits and its latest snapshot must be readable.
    """
    names, scope = _scope(benchmark_id, tables)
    method = {"delta": "delta_log", "iceberg": "iceberg_metadata"}.get(format, "directory_listing")
    details = _file_details(benchmark_id, format, location, scope, table_locations)
    no_layout = _no_native_layout(benchmark_id, format)
    if no_layout:
        return _whole_check(
            "files.completeness", COMPLETENESS, FILES, method, names, NOT_APPLICABLE, no_layout, **details
        )
    if format not in ("parquet", "native", "delta", "iceberg"):
        return _whole_check(
            "files.completeness", COMPLETENESS, FILES, method, names, NOT_APPLICABLE, _unsupported(format), **details
        )
    wheres = _table_locations(location, names, table_locations, storage_options)
    results = []
    for table in names:
        where = wheres[table]
        if format == "delta":
            results.append(_delta_completeness(table, where))
            continue
        if format == "iceberg":
            results.append(_iceberg_completeness(table, where, (metadata_locations or {}).get(table)))
            continue
        files, failure = _files_or_failure(benchmark_id, table, where, format)
        if failure is not None:
            results.append(failure)
            continue
        relative = [where.relative(path) for path in files]
        info: Dict[str, Any] = {"location": where.display, "file_count": len(files)}
        if benchmark_id == "dbolympics" and format == "parquet":
            expected = [f"{period}.parquet" for period in DBOLYMPICS_PERIODS]
            missing = [period for period, name in zip(DBOLYMPICS_PERIODS, expected) if name not in relative]
            unexpected = sorted(set(relative) - set(expected))
            info["periods"] = [period for period in DBOLYMPICS_PERIODS if f"{period}.parquet" in relative]
            if missing or unexpected:
                info.update(missing_periods=missing, unexpected_files=unexpected)
                info["reason"] = "every period must be present exactly once and nothing else"
                results.append(TableResult(table, FAILED, info))
                continue
        results.append(TableResult(table, PASSED, info))
    if benchmark_id == "dbolympics":
        details["periods"] = list(DBOLYMPICS_PERIODS)
    return _result("files.completeness", COMPLETENESS, FILES, method, results, details)


def _unsupported(format: str) -> str:
    return f"no file layout defined for {format}; inspect through an engine"


def _delta_completeness(table: str, where: _TableLocation) -> TableResult:
    unusable = _location_error(table, where)
    if unusable is not None:
        return unusable
    try:
        log = where.path.rstrip("/") + "/_delta_log"
        import pyarrow.fs as pafs

        entries = where.filesystem.get_file_info(pafs.FileSelector(log, allow_not_found=True))
        commits = sorted(e.base_name for e in entries if e.base_name.endswith(".json") and e.base_name[:1].isdigit())
        checkpoints = [e.base_name for e in entries if ".checkpoint." in e.base_name]
    except Exception as exc:
        return TableResult(table, ERROR, {"reason": _error_text(exc), "location": where.display})
    info: Dict[str, Any] = {"location": where.display, "delta_log_commits": len(commits)}
    if checkpoints:
        info["delta_log_checkpoints"] = len(checkpoints)
    if not commits and not checkpoints:
        info["reason"] = "no Delta transaction log"
        return TableResult(table, FAILED, info)
    snapshot, failure = _delta_snapshot(table, where)
    if failure is not None:
        return TableResult(table, failure.status, dict(info, **failure.details))
    info["version"] = int(snapshot.version())
    try:
        info["data_files"] = len(snapshot.file_uris())
    except Exception:  # file listing is informative only
        pass
    return TableResult(table, PASSED, info)


ICEBERG_EXTRA_REASON = "Iceberg checks need the pyiceberg package (pip install lakebench[iceberg])"
ICEBERG_DELETES_REASON = (
    "the snapshot has delete files, which these file statistics do not apply; inspect the row count through an engine"
)


def _iceberg_metadata_files(where: _TableLocation) -> List[str]:
    """Metadata files under ``<table>/metadata``, oldest first (by version number, then name)."""
    import re

    import pyarrow.fs as pafs

    pattern = re.compile(r"^(?:v)?(\d+)(?:-[^/]*)?\.metadata\.json$")
    entries = where.filesystem.get_file_info(
        pafs.FileSelector(where.path.rstrip("/") + "/metadata", allow_not_found=True)
    )
    found = []
    for entry in entries:
        match = pattern.match(entry.base_name)
        if entry.type == pafs.FileType.File and match:
            found.append((int(match.group(1)), entry.base_name, entry.path))
    return [path for _, _, path in sorted(found)]


def _iceberg_table(where: _TableLocation, metadata_path: str):
    from pyiceberg.table import StaticTable

    from ..loaders import storage
    from ..loaders.iceberg import pyiceberg_properties

    if storage.is_local(where.uri):
        if any(char in metadata_path for char in "#?"):
            raise ValueError("pyiceberg cannot read Iceberg metadata at a local path containing '#' or '?'")
        uri = "file://" + metadata_path
    else:
        uri = f"{storage.scheme(where.uri)}://{metadata_path}"
    return StaticTable.from_metadata(uri, properties=pyiceberg_properties(where.uri, where.storage_options))


def _published_metadata_path(where: _TableLocation, published: Optional[str]) -> Optional[str]:
    """``published`` (a metadata URI) as a path in the table's filesystem, or None."""
    if not published:
        return None
    from urllib.parse import unquote, urlparse

    parsed = urlparse(published)
    if parsed.scheme in ("", "file"):
        return unquote(parsed.path) if "%" in parsed.path and parsed.scheme == "file" else parsed.path
    return f"{parsed.netloc}{parsed.path}"


def _version_hint_path(where: _TableLocation) -> Optional[str]:
    """The metadata file named by ``metadata/version-hint.text`` (Hadoop-style tables), if any."""
    hint = where.path.rstrip("/") + "/metadata/version-hint.text"
    try:
        with where.filesystem.open_input_stream(hint) as handle:
            version = handle.read().decode("utf-8").strip()
    except Exception:
        return None
    for candidate in (f"v{version}.metadata.json", f"{version}.metadata.json"):
        path = where.path.rstrip("/") + "/metadata/" + candidate
        try:
            import pyarrow.fs as pafs

            if where.filesystem.get_file_info(path).type == pafs.FileType.File:
                return path
        except Exception:
            continue
    return None


def _iceberg_snapshot(
    table_name: str, where: _TableLocation, published: Optional[str] = None
) -> Tuple[Any, Optional[TableResult]]:
    """The table at its current metadata (FAILED when there is none, ERROR when unreadable).

    The metadata file is, in order: ``published`` (the location a load recorded), the file named
    by ``version-hint.text``, else the highest-numbered ``*.metadata.json``.
    """
    unusable = _location_error(table_name, where)
    if unusable is not None:
        return None, unusable
    try:
        import pyiceberg  # noqa: F401
    except ImportError:
        return None, TableResult(table_name, ERROR, {"reason": ICEBERG_EXTRA_REASON, "location": where.display})
    try:
        chosen = _published_metadata_path(where, published) or _version_hint_path(where)
        if chosen is None:
            metadata = _iceberg_metadata_files(where)
            chosen = metadata[-1] if metadata else None
    except Exception as exc:
        return None, TableResult(table_name, ERROR, {"reason": _error_text(exc), "location": where.display})
    if chosen is None:
        return None, TableResult(table_name, FAILED, {"reason": "no Iceberg metadata", "location": where.display})
    try:
        return (_iceberg_table(where, chosen), chosen), None
    except Exception as exc:
        return None, TableResult(
            table_name,
            ERROR,
            {"reason": f"could not read the Iceberg table: {_error_text(exc)}", "location": where.display},
        )


def _iceberg_completeness(table: str, where: _TableLocation, published: Optional[str] = None) -> TableResult:
    loaded, failure = _iceberg_snapshot(table, where, published)
    if failure is not None:
        return failure
    iceberg, metadata_path = loaded
    snapshot = iceberg.current_snapshot()
    info: Dict[str, Any] = {
        "location": where.display,
        "metadata_file": metadata_path.rsplit("/", 1)[-1],
        "format_version": int(iceberg.metadata.format_version),
    }
    if snapshot is None:
        info["reason"] = "the table has no snapshot (no data committed)"
        return TableResult(table, FAILED, info)
    info["snapshot_id"] = int(snapshot.snapshot_id)
    summary = dict(snapshot.summary.additional_properties) if snapshot.summary else {}
    if "total-data-files" in summary:
        info["data_files"] = int(summary["total-data-files"])
    return TableResult(table, PASSED, info)


def _iceberg_arrow_schema(iceberg) -> Any:
    from pyiceberg.io.pyarrow import schema_to_pyarrow

    return schema_to_pyarrow(iceberg.schema())


def _iceberg_row_count(iceberg) -> Tuple[int, str]:
    snapshot = iceberg.current_snapshot()
    if snapshot is None:
        return 0, "no_snapshot"
    summary = dict(snapshot.summary.additional_properties) if snapshot.summary else {}
    if int(summary.get("total-position-deletes", 0) or 0) or int(summary.get("total-equality-deletes", 0) or 0):
        raise ValueError(ICEBERG_DELETES_REASON)
    if "total-records" in summary:
        return int(summary["total-records"]), "iceberg_snapshot_summary"
    return sum(task.file.record_count for task in iceberg.scan().plan_files()), "iceberg_manifest_files"


def _table_snapshot(format: str, table: str, where: _TableLocation, published: Optional[str] = None):
    """``(handle, failure)`` for Delta or Iceberg; the handle exposes schema, rows and version."""
    if format == "delta":
        snapshot, failure = _delta_snapshot(table, where)
        if failure is not None:
            return None, failure
        return {
            "schema": lambda: _delta_arrow_schema(snapshot),
            "rows": lambda: _delta_row_count(snapshot),
            "version": {"version": int(snapshot.version())},
        }, None
    loaded, failure = _iceberg_snapshot(table, where, published)
    if failure is not None:
        return None, failure
    iceberg, metadata_path = loaded
    current = iceberg.current_snapshot()
    return {
        "schema": lambda: _iceberg_arrow_schema(iceberg),
        "rows": lambda: _iceberg_row_count(iceberg),
        "version": {
            "metadata_file": metadata_path.rsplit("/", 1)[-1],
            "snapshot_id": None if current is None else int(current.snapshot_id),
        },
    }, None


def _compare_columns(
    expected: Sequence[Tuple[str, _types.TypeInfo]], observed: Sequence[Tuple[str, _types.TypeInfo]], compare_types
) -> Dict[str, Any]:
    observed_by_name = {name.lower(): info for name, info in observed}
    expected_names = [name for name, _ in expected]
    outcome: Dict[str, Any] = {
        "missing_columns": [name for name in expected_names if name not in observed_by_name],
        "extra_columns": sorted(set(observed_by_name) - set(expected_names)),
        "type_mismatches": [],
        "compatible_types": [],
        "unchecked_types": [],
    }
    if compare_types:
        for name, expected_type in expected:
            observed_type = observed_by_name.get(name)
            if observed_type is None:
                continue
            verdict = _types.compare(expected_type, observed_type)
            entry = {"column": name, "expected": expected_type.display, "observed": observed_type.display}
            if verdict == _types.MISMATCH:
                outcome["type_mismatches"].append(entry)
            elif verdict == _types.COMPATIBLE:
                outcome["compatible_types"].append(entry)
            elif verdict == _types.UNCHECKED:
                outcome["unchecked_types"].append(entry)
    return {key: value for key, value in outcome.items() if value}


def _schema_status(outcome: Mapping[str, Any]) -> str:
    return FAILED if any(outcome.get(k) for k in ("missing_columns", "extra_columns", "type_mismatches")) else PASSED


def _read_parquet_schema(where: _TableLocation, path: str):
    import pyarrow.parquet as pq

    with where.filesystem.open_input_file(path) as handle:
        return pq.ParquetFile(handle).schema_arrow


def _parquet_rows(where: _TableLocation, path: str) -> int:
    import pyarrow.parquet as pq

    with where.filesystem.open_input_file(path) as handle:
        return pq.ParquetFile(handle).metadata.num_rows


def check_schema(
    benchmark_id: str,
    location: Optional[str],
    *,
    format: str = "parquet",
    tables: Optional[Iterable[str]] = None,
    compare_types: Optional[bool] = None,
    table_locations: Optional[Mapping[str, str]] = None,
    storage_options: Optional[Mapping[str, Any]] = None,
    metadata_locations: Optional[Mapping[str, str]] = None,
) -> CheckResult:
    """Each table has exactly the canonical columns with compatible types.

    Parquet: every file's footer (files must agree). Delta: the latest snapshot's schema.
    """
    names, scope = _scope(benchmark_id, tables)
    if compare_types is None:
        # Delta tables written by LakeBench's loaders carry canonical types (ClickBench included).
        compare_types = format in ("delta", "iceberg") or benchmark_id not in _FILE_TYPES_NOT_CANONICAL
    method = {"delta": "delta_snapshot_schema", "iceberg": "iceberg_table_schema"}.get(format, "parquet_footer")
    details = _file_details(benchmark_id, format, location, scope, table_locations)
    details["types_compared"] = compare_types
    if format not in ("parquet", "delta", "iceberg"):
        reason = _no_native_layout(benchmark_id, format) or (
            "native text files are untyped; the schema is applied on load"
            if format == "native"
            else _unsupported(format)
        )
        return _whole_check("files.schema", SCHEMA, FILES, method, names, NOT_APPLICABLE, reason, **details)
    wheres = _table_locations(location, names, table_locations, storage_options)
    schemas = expected_schema(benchmark_id)
    results = []
    for table in names:
        where = wheres[table]
        if format in ("delta", "iceberg"):
            handle, failure = _table_snapshot(format, table, where, (metadata_locations or {}).get(table))
            if failure is not None:
                results.append(failure)
                continue
            try:
                arrow_schema = handle["schema"]()
            except Exception as exc:
                results.append(TableResult(table, ERROR, {"reason": _error_text(exc), "location": where.display}))
                continue
            observed = [(f.name, _types.from_arrow(f.type)) for f in arrow_schema]
            outcome = _compare_columns(schemas[table.lower()], observed, compare_types)
            status = _schema_status(outcome)
            outcome.update(location=where.display, **handle["version"])
            if status == FAILED:
                outcome["reason"] = "columns or types differ from the canonical schema"
            results.append(TableResult(table, status, outcome))
            continue
        files, failure = _files_or_failure(benchmark_id, table, where, format)
        if failure is not None:
            results.append(failure)
            continue
        try:
            # Every footer is read: a dataset's schema is otherwise taken from one file.
            file_schemas = [_read_parquet_schema(where, path) for path in files]
        except Exception as exc:  # unreadable footer: this table could not be checked
            results.append(TableResult(table, ERROR, {"reason": _error_text(exc)}))
            continue
        first = file_schemas[0]
        observed = [(f.name, _types.from_arrow(f.type)) for f in first]
        outcome = _compare_columns(schemas[table.lower()], observed, compare_types)
        inconsistent = [
            where.relative(path)
            for path, file_schema in zip(files[1:], file_schemas[1:])
            if not file_schema.equals(first, check_metadata=False)
        ]
        if inconsistent:
            outcome["inconsistent_files"] = inconsistent
        status = FAILED if inconsistent else _schema_status(outcome)
        outcome["files_checked"] = len(files)
        outcome["reference_file"] = where.relative(files[0])
        if status == FAILED:
            outcome["reason"] = "columns or types differ from the canonical schema, or files disagree"
        results.append(TableResult(table, status, outcome))
    return _result("files.schema", SCHEMA, FILES, method, results, details)


def _count_lines(where: _TableLocation, path: str) -> int:
    count = 0
    with where.filesystem.open_input_stream(path) as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            count += chunk.count(b"\n")
    return count


def _row_count_result(
    table: str,
    expected: Optional[int],
    observed: int,
    extra: Mapping[str, Any],
    alternatives: Sequence[int] = (),
) -> TableResult:
    info = dict(extra, observed=observed)
    if expected is None:
        info["reason"] = "the benchmark defines no exact row count for this table at the stated scale"
        return TableResult(table, NOT_APPLICABLE, info)
    info["expected"] = expected
    if alternatives:
        # Valid generators disagree on this table's count (`alternative_row_counts`).
        info["alternatives"] = list(alternatives)
    if observed != expected and observed not in alternatives:
        info["reason"] = "row count differs from the count defined for the stated scale"
        return TableResult(table, FAILED, info)
    return TableResult(table, PASSED, info)


def check_row_counts(
    benchmark_id: str,
    location: Optional[str],
    scale: Optional[float],
    *,
    format: str = "parquet",
    tables: Optional[Iterable[str]] = None,
    table_locations: Optional[Mapping[str, str]] = None,
    storage_options: Optional[Mapping[str, Any]] = None,
    metadata_locations: Optional[Mapping[str, str]] = None,
) -> CheckResult:
    """
    Compares row counts with the counts the benchmark defines at ``scale``.

    ``scale`` is the generation scale the caller states (e.g. from the manifest); it is
    never inferred. Parquet counts come from footers, native counts from line counts, Delta
    counts from the latest snapshot (file statistics, else footers).
    """
    from .scale import normalize_scale

    scale = normalize_scale(scale)
    names, scope = _scope(benchmark_id, tables)
    method = {
        "parquet": "parquet_footer",
        "native": "line_count",
        "delta": "delta_snapshot",
        "iceberg": "iceberg_snapshot",
    }.get(format, "none")
    details = _file_details(benchmark_id, format, location, scope, table_locations)
    details.update(scale=scale, scale_source="caller")
    reason = _no_native_layout(benchmark_id, format)
    if reason is None and format not in ("parquet", "native", "delta", "iceberg"):
        reason = _unsupported(format)
    if reason:
        return _whole_check("files.row_count", ROW_COUNT, FILES, method, names, NOT_APPLICABLE, reason, **details)
    wheres = _table_locations(location, names, table_locations, storage_options)
    expected_counts = expected_row_counts(benchmark_id, scale)
    alternative_counts = alternative_row_counts(benchmark_id, scale)
    results = []
    for table in names:
        where = wheres[table]
        if format in ("delta", "iceberg"):
            handle, failure = _table_snapshot(format, table, where, (metadata_locations or {}).get(table))
            if failure is not None:
                results.append(failure)
                continue
            try:
                observed, source = handle["rows"]()
            except ValueError as exc:
                results.append(TableResult(table, ERROR, {"reason": str(exc), "location": where.display}))
                continue
            except Exception as exc:
                results.append(TableResult(table, ERROR, {"reason": _error_text(exc), "location": where.display}))
                continue
            extra = dict(handle["version"], count_source=source)
            results.append(
                _row_count_result(table, expected_counts.get(table), observed, extra, alternative_counts.get(table, ()))
            )
            continue
        files, failure = _files_or_failure(benchmark_id, table, where, format)
        if failure is not None:
            results.append(failure)
            continue
        try:
            if format == "parquet":
                observed = sum(_parquet_rows(where, path) for path in files)
            else:
                observed = sum(_count_lines(where, path) for path in files)
        except Exception as exc:
            results.append(TableResult(table, ERROR, {"reason": _error_text(exc)}))
            continue
        results.append(
            _row_count_result(
                table,
                expected_counts.get(table),
                observed,
                {"files": len(files)},
                alternative_counts.get(table, ()),
            )
        )
    return _result("files.row_count", ROW_COUNT, FILES, method, results, details)


def check_dataset_files(
    benchmark_id: str,
    location: Optional[str],
    scale: Optional[float],
    *,
    format: str = "parquet",
    tables: Optional[Iterable[str]] = None,
    table_locations: Optional[Mapping[str, str]] = None,
    storage_options: Optional[Mapping[str, Any]] = None,
    levels: Optional[Iterable[str]] = None,
    metadata_locations: Optional[Mapping[str, str]] = None,
) -> List[CheckResult]:
    """Runs the completeness, schema and row-count file checks (or the given ``levels``)."""
    tables = None if tables is None else list(tables)
    wanted = list(levels) if levels is not None else [COMPLETENESS, SCHEMA, ROW_COUNT]
    unknown = sorted(set(wanted) - {COMPLETENESS, SCHEMA, ROW_COUNT})
    if unknown:
        raise ValueError(f"File checks support levels {COMPLETENESS}, {SCHEMA}, {ROW_COUNT}; not {', '.join(unknown)}.")
    options: Dict[str, Any] = dict(
        format=format,
        tables=tables,
        table_locations=table_locations,
        storage_options=storage_options,
        metadata_locations=metadata_locations,
    )
    results = []
    if COMPLETENESS in wanted:
        results.append(check_completeness(benchmark_id, location, **options))
    if SCHEMA in wanted:
        results.append(check_schema(benchmark_id, location, **options))
    if ROW_COUNT in wanted:
        results.append(check_row_counts(benchmark_id, location, scale, **options))
    return results


def verify_manifest(
    manifest, tables: Optional[Iterable[str]] = None, storage_options: Optional[Mapping[str, Any]] = None
):
    """
    Runs the file checks at the manifest's stated generation scale; returns a new manifest.

    ``tables`` defaults to the manifest's listed tables (a subset manifest checks only its
    subset). Each table is read from its recorded ``TableEntry.location``, falling back to
    ``<manifest.location>/<table>``.
    """
    table_locations = {table.name: table.location for table in manifest.tables if table.location}
    if manifest.location is None and not table_locations:
        raise ValueError("The manifest has no location to check.")
    if tables is None and manifest.tables:
        tables = [table.name for table in manifest.tables]
    results = check_dataset_files(
        manifest.benchmark_id,
        manifest.location,
        manifest.generation_scale,
        format=manifest.format,
        tables=tables,
        table_locations=table_locations,
        storage_options=storage_options,
        # Iceberg: verify the metadata files the load published.
        metadata_locations=(manifest.extensions.get("lakebench.load") or {}).get("iceberg_metadata_locations"),
    )
    return manifest.with_verification(results)


# engine-visible inspection -----------------------------------------------------------


def _qualified_table(table: str, catalog: Optional[str], schema: Optional[str], dialect: Optional[str]) -> str:
    from sqlglot import exp

    return exp.table_(table, db=schema, catalog=catalog).sql(dialect=dialect)


def _literal(value: str, dialect: Optional[str]) -> str:
    from sqlglot import exp

    return exp.Literal.string(value).sql(dialect=dialect)


def _query_rows(session, sql: str) -> List[tuple]:
    from ..execution.session import CompletedQueryHandle, ExecutionError

    handle = session.submit(sql, kind="query", tag="lakebench.dataset_check")
    try:
        if isinstance(handle, CompletedQueryHandle):
            raise ExecutionError(
                "this engine has no streaming session; its results cannot be read for inspection",
                category="unsupported",
            )
        rows: List[tuple] = []
        for batch in handle.batches():
            if hasattr(batch, "to_pylist"):
                rows.extend(tuple(row.values()) for row in batch.to_pylist())
            else:
                rows.extend(tuple(row) for row in batch)
        return rows
    finally:
        handle.close()


def _error_text(exc: BaseException) -> str:
    return f"{type(exc).__name__}: {exc}"


def _engine_type(
    data_type: Any, precision: Any = None, scale: Any = None, length: Any = None, dialect: Optional[str] = None
) -> _types.TypeInfo:
    """
    TypeInfo of an ``information_schema.columns`` row.

    Some engines report a bare ``NUMBER``/``DECIMAL`` in ``data_type`` and the precision
    and scale in ``numeric_precision``/``numeric_scale`` (Snowflake); SQLGlot would build
    the bare name as ``DECIMAL(38, 0)``. Precision and scale therefore come from the
    numeric columns when reported, and are unknown (not 0) when the type text has none.
    """
    text = "" if data_type is None else str(data_type)
    info = _types.from_sql_text(text, dialect)
    display = text
    if length not in (None, "") and "(" not in text and info.family == _types.STRING:
        display = f"{text}({length})"
    if info.family != _types.DECIMAL:
        return _types.TypeInfo(info.family, display, info.precision, info.scale)
    stated = "(" in text
    precision = _int_or_none(precision)
    scale = _int_or_none(scale)
    if precision is None and stated:
        precision = info.precision
    if scale is None and stated:
        scale = info.scale
    if precision is not None and scale is not None and not stated:
        display = f"{text}({precision},{scale})"
    return _types.TypeInfo(_types.DECIMAL, display, precision, scale)


def _int_or_none(value: Any) -> Optional[int]:
    try:
        return None if value in (None, "") else int(value)
    except (TypeError, ValueError):
        return None


def _columns_queries(
    names: Sequence[str], catalog: Optional[str], schema: Optional[str], dialect: Optional[str]
) -> List[Tuple[str, bool]]:
    """``(sql, extended)`` candidates, most specific first.

    With ``catalog`` the catalog's own ``information_schema`` is read first; engines that
    expose one ``information_schema`` per session (DuckDB) then fall back to the
    unqualified view filtered by ``table_catalog``. Engines without
    ``numeric_precision``/``numeric_scale``/``character_maximum_length`` (Trino) fall back
    to ``data_type`` alone.
    """
    from sqlglot import exp

    filters = ["lower(table_name) IN (" + ", ".join(_literal(t.lower(), dialect) for t in names) + ")"]
    if schema is not None:
        filters.append(f"lower(table_schema) = {_literal(schema.lower(), dialect)}")
    if catalog is not None:
        filters.append(f"lower(table_catalog) = {_literal(catalog.lower(), dialect)}")
    sources = []
    if catalog is not None:
        sources.append(exp.table_("columns", db="information_schema", catalog=catalog).sql(dialect=dialect))
    sources.append("information_schema.columns")
    basic = "table_schema, table_name, column_name, data_type"
    extended = basic + ", numeric_precision, numeric_scale, character_maximum_length"
    where = " WHERE " + " AND ".join(filters) + " ORDER BY table_schema, table_name, ordinal_position"
    return [
        (f"SELECT {columns} FROM {source}{where}", is_extended)
        for source in sources
        for columns, is_extended in ((extended, True), (basic, False))
    ]


def _is_legacy_session(session: Any) -> bool:
    from ..execution.session import LegacySessionAdapter

    return isinstance(session, LegacySessionAdapter)


def _all_error(
    names: Sequence[str], reason: str, details: Mapping[str, Any], columns: bool, row_counts: bool
) -> List[CheckResult]:
    checks = [("engine.completeness", COMPLETENESS, "none")]
    if columns:
        checks.append(("engine.schema", SCHEMA, "information_schema"))
    if row_counts:
        checks.append(("engine.row_count", ROW_COUNT, "count"))
    return [
        _result(check, level, ENGINE, method, [TableResult(t, ERROR, {"reason": reason}) for t in names], details)
        for check, level, method in checks
    ]


_LEGACY_REASON = (
    "this engine has no streaming session (legacy adapter); its results cannot be read for inspection, "
    "so no query was submitted"
)


def inspect_engine_tables(
    session_or_engine: Any,
    benchmark_id: str,
    *,
    scale: Optional[float] = None,
    catalog: Optional[str] = None,
    schema: Optional[str] = None,
    dialect: Optional[str] = None,
    tables: Optional[Iterable[str]] = None,
    columns: bool = True,
    row_counts: bool = True,
    compare_types: bool = True,
) -> List[CheckResult]:
    """
    Inspects benchmark tables as an engine sees them, with read-only ``SELECT`` statements.

    ``session_or_engine`` is an open `QuerySession` (left open) or an engine (a session
    is opened and closed here). Columns come from ``information_schema.columns`` (the
    catalog's own when ``catalog`` is given, filtered by ``catalog``/``schema``); row
    counts from ``SELECT count(*)`` per table. ``scale`` is the generation scale the
    caller states; with ``None`` only scale-independent counts are compared and observed
    counts are still reported. ``dialect`` is the SQLGlot dialect used to quote
    identifiers and to parse reported type names. Returns completeness, schema and
    row-count results with source ``engine``. Engines without a streaming session (the
    legacy adapter) get ``error`` results and no query is submitted.
    """
    from ..execution.session import SessionCapable, open_session
    from .scale import normalize_scale

    scale = normalize_scale(scale)
    names, scope = _scope(benchmark_id, tables)
    details: Dict[str, Any] = {
        "benchmark_id": benchmark_id,
        "scope": scope,
        "catalog": catalog,
        "schema": schema,
        "dialect": dialect,
    }
    owns_session = not hasattr(session_or_engine, "submit")
    if (owns_session and not isinstance(session_or_engine, SessionCapable)) or (
        not owns_session and _is_legacy_session(session_or_engine)
    ):
        engine_name = type(getattr(session_or_engine, "engine", session_or_engine)).__name__
        details.update(engine_id=None, engine_flavor=engine_name)
        return _all_error(names, _LEGACY_REASON, details, columns, row_counts)

    session = open_session(session_or_engine) if owns_session else session_or_engine
    try:
        info = getattr(session, "session_info", None)
        details.update(engine_id=getattr(info, "engine_id", None), engine_flavor=getattr(info, "engine_flavor", None))

        observed_columns: Optional[Dict[str, List[Tuple[str, _types.TypeInfo]]]] = None
        schemas_seen: Dict[str, Dict[str, List[Tuple[str, _types.TypeInfo]]]] = {}
        columns_error = None
        columns_sql = None
        if columns:
            attempts = []
            for sql, extended in _columns_queries(names, catalog, schema, dialect):
                try:
                    rows = _query_rows(session, sql)
                except Exception as exc:
                    attempts.append(_error_text(exc))
                    continue
                columns_sql = sql
                observed_columns = {}
                for row in rows:
                    table_schema, table_name, column_name, data_type = row[:4]
                    numeric = row[4:7] if extended else ()
                    by_schema = schemas_seen.setdefault(str(table_name).lower(), {})
                    by_schema.setdefault(str(table_schema), []).append(
                        (str(column_name).lower(), _engine_type(data_type, *numeric, dialect=dialect))
                    )
                for table_name, by_schema in schemas_seen.items():
                    # Without a schema filter a name may match tables in several schemas.
                    observed_columns[table_name] = next(iter(by_schema.values())) if len(by_schema) == 1 else []
                break
            if observed_columns is None:
                columns_error = "; ".join(attempts)
            elif attempts:
                details["information_schema_fallbacks"] = attempts

        counts: Dict[str, Any] = {}
        count_sql: Dict[str, str] = {}
        if row_counts:
            for table in names:
                count_sql[table] = f"SELECT count(*) FROM {_qualified_table(table, catalog, schema, dialect)}"
                try:
                    rows = _query_rows(session, count_sql[table])
                    counts[table] = int(rows[0][0])
                except Exception as exc:
                    counts[table] = exc
    finally:
        if owns_session:
            session.close()

    # A name listed in several schemas without schema= makes every level ambiguous.
    ambiguous = {
        table: sorted(schemas_seen[table.lower()]) for table in names if len(schemas_seen.get(table.lower(), {})) > 1
    }

    def ambiguous_result(table: str, extra: Optional[Mapping[str, Any]] = None) -> TableResult:
        reason = f"table name found in several schemas ({', '.join(ambiguous[table])}); pass schema="
        return TableResult(table, ERROR, dict(extra or {}, reason=reason))

    results = []
    # completeness: the table is visible through information_schema or answers count(*)
    completeness = []
    for table in names:
        if table in ambiguous:
            completeness.append(ambiguous_result(table))
            continue
        listed = observed_columns is not None and table.lower() in observed_columns
        counted = table in counts and not isinstance(counts[table], Exception)
        evidence = [m for m, ok in (("information_schema", listed), ("count", counted)) if ok]
        if evidence:
            completeness.append(TableResult(table, PASSED, {"visible_via": evidence}))
        elif observed_columns is not None:
            # information_schema answered and does not list the table, and count(*) (if run) failed.
            extra = {"reason": "table is not visible to the engine"}
            if table in counts:
                extra["count_error"] = _error_text(counts[table])
            completeness.append(TableResult(table, FAILED, extra))
        else:
            # A failed count(*) alone cannot tell a missing table from a permission or engine error.
            extra = {"reason": columns_error or "information_schema was not queried"}
            if table in counts:
                extra["count_error"] = _error_text(counts[table])
            completeness.append(TableResult(table, ERROR, extra))
    results.append(
        _result(
            "engine.completeness",
            COMPLETENESS,
            ENGINE,
            "information_schema+count" if columns and row_counts else ("information_schema" if columns else "count"),
            completeness,
            details,
        )
    )

    if columns:
        schema_results = []
        expected_by_table = expected_schema(benchmark_id)
        for table in names:
            if observed_columns is None:
                schema_results.append(TableResult(table, ERROR, {"reason": columns_error}))
                continue
            if table in ambiguous:
                schema_results.append(ambiguous_result(table))
                continue
            observed = observed_columns.get(table.lower())
            if not observed:
                schema_results.append(TableResult(table, FAILED, {"reason": "table is not listed"}))
                continue
            outcome = _compare_columns(expected_by_table[table.lower()], observed, compare_types)
            status = _schema_status(outcome)
            if status == FAILED:
                outcome["reason"] = "columns or types differ from the canonical schema"
            schema_results.append(TableResult(table, status, outcome))
        results.append(
            _result(
                "engine.schema",
                SCHEMA,
                ENGINE,
                "information_schema",
                schema_results,
                dict(details, sql=columns_sql, types_compared=compare_types),
            )
        )

    if row_counts:
        expected_counts = expected_row_counts(benchmark_id, scale)
        alternative_counts = alternative_row_counts(benchmark_id, scale)
        count_results = []
        for table in names:
            observed = counts[table]
            if table in ambiguous:
                extra: Dict[str, Any] = {"sql": count_sql[table]}
                if not isinstance(observed, Exception):
                    extra["observed"] = observed
                count_results.append(ambiguous_result(table, extra))
                continue
            if isinstance(observed, Exception):
                listed = observed_columns is not None and table.lower() in observed_columns
                status = ERROR if (observed_columns is None or listed) else FAILED
                count_results.append(
                    TableResult(table, status, {"reason": _error_text(observed), "sql": count_sql[table]})
                )
                continue
            count_results.append(
                _row_count_result(
                    table,
                    expected_counts.get(table),
                    observed,
                    {"sql": count_sql[table]},
                    alternative_counts.get(table, ()),
                )
            )
        results.append(
            _result(
                "engine.row_count",
                ROW_COUNT,
                ENGINE,
                "count",
                count_results,
                dict(details, scale=scale, scale_source="caller"),
            )
        )
    return results


def describe_checks() -> Dict[str, Any]:
    """Machine-readable description of the check levels, statuses and checks provided here."""
    return {
        "levels": list(LEVELS),
        "statuses": list(STATUSES),
        "sources": list(SOURCES),
        "checks": [
            {
                "check": "files.completeness",
                "level": COMPLETENESS,
                "source": FILES,
                "formats": ["parquet", "native", "delta"],
            },
            {"check": "files.schema", "level": SCHEMA, "source": FILES, "formats": ["parquet"]},
            {"check": "files.row_count", "level": ROW_COUNT, "source": FILES, "formats": ["parquet", "native"]},
            {"check": "engine.completeness", "level": COMPLETENESS, "source": ENGINE, "formats": []},
            {"check": "engine.schema", "level": SCHEMA, "source": ENGINE, "formats": []},
            {"check": "engine.row_count", "level": ROW_COUNT, "source": ENGINE, "formats": []},
        ],
        "not_provided": {CONTENT: "result/content verification is query validation (lakebench.execution validators)"},
    }
