"""Engine-independent dataset verification at a location (local path or s3://).

`verify_dataset(benchmark_id, location, format=..., scale=..., storage_options=...)` runs the
file-level checks of `lakebench.dataset.checks` (completeness, schema, row counts) and returns
a ``lakebench.dataset_check/2`` document: one entry per check with per-table results, and an
overall ``status``.

- Parquet and native text: files under ``<location>/<table>/`` (Parquet footers, line counts).
- Delta: each table's transaction log and latest snapshot (schema, and row counts from file
  statistics or Parquet footers).
- Iceberg: each table's latest ``metadata/*.metadata.json`` and current snapshot (schema, and
  row counts from the snapshot summary; snapshots with delete files report an error).

Row counts are checked against the counts the benchmark defines at the *stated* scale; the
scale is never inferred from paths.
"""

from __future__ import annotations

import math
from typing import Any, Iterable, Mapping, Optional

#: Version 2 adds the ``passed_with_warnings`` status and the ``schema_policy``/``warnings``/
#: ``enforced`` fields (schema differences warn by default).
VERIFY_FORMAT = "lakebench.dataset_check/2"
FORMATS = ("parquet", "native", "delta", "iceberg")
LEVELS = ("completeness", "schema", "row_count")
BENCHMARKS = ("tpch", "tpcds", "clickbench", "dbolympics")

#: Overall status: failed > error > passed; ``passed_with_warnings`` when only non-enforced
#: checks (schema under ``schema_policy="warn"``) failed; ``not_verifiable`` when nothing applied.
STATUSES = ("passed", "passed_with_warnings", "failed", "error", "not_verifiable")
#: ``warn`` (default): schema differences are reported as warnings; ``fail``: they fail verification.
SCHEMA_POLICIES = ("warn", "fail")


class VerificationError(ValueError):
    """The request is invalid (unknown benchmark, format, level, table or scale)."""


def _check_request(benchmark_id, format, scale, levels, tables) -> None:
    if benchmark_id not in BENCHMARKS:
        raise VerificationError(f"benchmark_id must be one of: {', '.join(BENCHMARKS)}.")
    if format not in FORMATS:
        raise VerificationError(f"format must be one of: {', '.join(FORMATS)}.")
    if scale is not None and (
        isinstance(scale, bool) or not isinstance(scale, (int, float)) or not math.isfinite(scale) or scale <= 0
    ):
        raise VerificationError("scale must be a positive number (the scale the data was generated at).")
    if levels is not None:
        if not isinstance(levels, (list, tuple)) or not levels or not all(isinstance(lv, str) for lv in levels):
            raise VerificationError(f"levels must be a non-empty list of: {', '.join(LEVELS)}.")
        unknown = sorted(set(levels) - set(LEVELS))
        if unknown:
            raise VerificationError(f"Unknown levels: {', '.join(unknown)}. Known: {', '.join(LEVELS)}.")
    if tables is not None and (
        not isinstance(tables, (list, tuple)) or not tables or not all(isinstance(t, str) for t in tables)
    ):
        raise VerificationError("tables must be a non-empty list of table names.")


def overall_status(check_statuses: Iterable[str]) -> str:
    statuses = set(check_statuses)
    for status in ("failed", "error", "passed"):
        if status in statuses:
            return status
    return "not_verifiable"


def _schema_warnings(check: dict) -> list[str]:
    """One line per table whose schema differs: what is missing, extra or of another type."""
    lines = []
    for table in check["tables"]:
        if table["status"] != "failed":
            continue
        details = table["details"]
        parts = []
        if details.get("missing_columns"):
            parts.append("missing columns " + ", ".join(details["missing_columns"]))
        if details.get("extra_columns"):
            parts.append("extra columns " + ", ".join(details["extra_columns"]))
        if details.get("type_mismatches"):
            parts.append(
                "type differences "
                + ", ".join(
                    f"{m['column']} ({m['observed']}, expected {m['expected']})" for m in details["type_mismatches"]
                )
            )
        if details.get("inconsistent_files"):
            parts.append("files with a different schema " + ", ".join(details["inconsistent_files"]))
        lines.append(f"{table['table']}: " + ("; ".join(parts) or details.get("reason", "schema differs")))
    return lines


#: Table-level details that make a FAILED schema result a schema difference (relaxable).
_SCHEMA_DIFFERENCES = ("missing_columns", "extra_columns", "type_mismatches", "inconsistent_files")


def _is_schema_difference(table: Mapping[str, Any]) -> bool:
    return table["status"] == "failed" and any(table["details"].get(key) for key in _SCHEMA_DIFFERENCES)


def apply_schema_policy(checks: list[dict], schema_policy: str) -> tuple[str, list[str]]:
    """Marks schema checks enforced or not; returns ``(overall status, warnings)``.

    Under ``warn`` only real schema differences (missing/extra columns, type differences,
    files that disagree) are relaxed. A table that is missing, unreadable or not a table of
    the format keeps its ``failed``/``error`` status and decides the overall status.
    """
    warnings: list[str] = []
    effective = []
    for check in checks:
        if check["level"] != "schema":
            effective.append(check["status"])
            continue
        check["enforced"] = schema_policy == "fail"
        if schema_policy == "fail":
            effective.append(check["status"])
            continue
        relaxed = [table for table in check["tables"] if _is_schema_difference(table)]
        warnings.extend(_schema_warnings({"tables": relaxed}))
        remaining = ["passed" if _is_schema_difference(table) else table["status"] for table in check["tables"]]
        effective.append(_aggregate(remaining) if remaining else check["status"])
    status = overall_status(effective)
    if warnings and status in ("passed", "not_verifiable"):
        status = "passed_with_warnings"
    return status, warnings


def _aggregate(statuses: Iterable[str]) -> str:
    """Per-check roll-up, as in `lakebench.dataset.checks.aggregate_status`."""
    from lakebench.dataset.checks import aggregate_status

    return aggregate_status(statuses)


def verify_dataset(
    benchmark_id: str,
    location: str,
    *,
    format: str = "parquet",
    scale: Optional[float] = None,
    tables: Optional[Iterable[str]] = None,
    levels: Optional[Iterable[str]] = None,
    storage_options: Optional[Mapping[str, Any]] = None,
    metadata_locations: Optional[Mapping[str, str]] = None,
    schema_policy: str = "warn",
) -> dict:
    """Verifies the dataset at ``location`` (one folder per table); never writes anything.

    ``metadata_locations`` (Iceberg, ``{table: metadata URI}``, e.g. from a load manifest's
    ``iceberg_metadata_locations``) pins the metadata file to verify per table.
    ``schema_policy="warn"`` (default) reports schema differences as ``warnings`` without
    failing (overall ``passed_with_warnings``); ``"fail"`` makes them fail verification. Missing
    tables, wrong row counts and unreadable data are never relaxed.
    ``storage_options`` use delta-rs key names (``aws_region``, ``aws_endpoint_url``, ...).
    Raises `VerificationError` for invalid requests; unreadable stores and tables are
    reported per table as ``error``, never as passed.
    """
    from lakebench.dataset.checks import check_dataset_files

    if not isinstance(location, str) or not location:
        raise VerificationError("location must be a local path or URI.")
    tables = None if tables is None else list(tables)
    levels = None if levels is None else list(levels)
    _check_request(benchmark_id, format, scale, levels, tables)
    if schema_policy not in SCHEMA_POLICIES:
        raise VerificationError(f"schema_policy must be one of: {', '.join(SCHEMA_POLICIES)}.")
    try:
        results = check_dataset_files(
            benchmark_id,
            location,
            scale,
            format=format,
            tables=tables,
            storage_options=storage_options,
            levels=levels,
            metadata_locations=metadata_locations,
        )
    except ValueError as error:  # unknown tables
        raise VerificationError(str(error)) from error
    checks = [result.to_dict() for result in results]
    status, warnings = apply_schema_policy(checks, schema_policy)
    return {
        "schema": VERIFY_FORMAT,
        "benchmark_id": benchmark_id,
        "location": location,
        "format": format,
        "scale": scale,
        "tables": tables,
        "levels": levels or list(LEVELS),
        "schema_policy": schema_policy,
        "status": status,
        "warnings": warnings,
        "checks": checks,
    }
