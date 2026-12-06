"""
Dataset manifests, scale resolution and dataset checks (LB-DATA-01..07).

See docs/datasets.md. Nothing in this package writes data, creates tables or opens
engine sessions unless a function says so; `inspect_engine_tables` only issues
read-only ``SELECT`` statements.
"""

from ._resources import alternative_row_counts, canonical_schema_hash, expected_row_counts
from .checks import (
    COMPLETENESS,
    CONTENT,
    DBOLYMPICS_PERIODS,
    ERROR,
    FAILED,
    LEVELS,
    NOT_APPLICABLE,
    PASSED,
    ROW_COUNT,
    SCHEMA,
    STATUSES,
    CheckResult,
    TableResult,
    aggregate_status,
    check_completeness,
    check_dataset_files,
    check_row_counts,
    check_schema,
    describe_checks,
    inspect_engine_tables,
    verify_manifest,
)
from .manifest import (
    FORMATS,
    IDENTITY_FIELDS,
    DatasetManifest,
    GeneratorInfo,
    TableEntry,
    build_manifest,
    manifest_from_dbolympics_generation,
    read_manifest,
    write_manifest,
)
from .manifest import SCHEMA as MANIFEST_SCHEMA
from .scale import (
    ALLOW_FALLBACK,
    SCALE_MODES,
    STRICT,
    ScaleMismatchError,
    ScaleResolution,
    resolve_query_scale,
)

__all__ = [
    "ALLOW_FALLBACK",
    "COMPLETENESS",
    "CONTENT",
    "DBOLYMPICS_PERIODS",
    "ERROR",
    "FAILED",
    "FORMATS",
    "IDENTITY_FIELDS",
    "LEVELS",
    "MANIFEST_SCHEMA",
    "NOT_APPLICABLE",
    "PASSED",
    "ROW_COUNT",
    "SCALE_MODES",
    "SCHEMA",
    "STATUSES",
    "STRICT",
    "CheckResult",
    "DatasetManifest",
    "GeneratorInfo",
    "ScaleMismatchError",
    "ScaleResolution",
    "TableEntry",
    "TableResult",
    "aggregate_status",
    "alternative_row_counts",
    "build_manifest",
    "canonical_schema_hash",
    "check_completeness",
    "check_dataset_files",
    "check_row_counts",
    "check_schema",
    "describe_checks",
    "expected_row_counts",
    "inspect_engine_tables",
    "manifest_from_dbolympics_generation",
    "read_manifest",
    "resolve_query_scale",
    "verify_manifest",
    "write_manifest",
]
