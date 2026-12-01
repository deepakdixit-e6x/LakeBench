"""Versioned, serializable attempt and run records (result model v2, ADR-0002 section 8)."""

from __future__ import annotations

import dataclasses
import json
import math
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from enum import Enum
from typing import Any, Dict, Mapping, Optional, Sequence, Tuple

ATTEMPT_SCHEMA = "lakebench.attempt/1"
RUN_SCHEMA = "lakebench.run/1"

#: Integers beyond this magnitude are encoded as strings so JSON consumers that parse
#: numbers as IEEE-754 doubles do not lose precision.
_MAX_SAFE_INT = 2**53 - 1

STATUSES = ("succeeded", "failed", "timed_out", "cancelled", "unknown")
RUN_OUTCOMES = ("completed", "completed_with_failures", "failed", "cancelled")


@dataclass(frozen=True)
class ErrorInfo:
    #: "engine", "client", "connection", "unsupported", "timeout", "cancelled" or "unknown".
    category: str
    type: str
    detail: str
    code: Optional[str] = None


@dataclass(frozen=True)
class ValidationInfo:
    #: "none", "pinned_reference", "caller_reference", "baseline", "row_count".
    method: str = "none"
    #: "unchecked", "passed", "wrong_result", "validation_error", "not_applicable".
    status: str = "unchecked"
    reference_id: Optional[str] = None
    duration_ns: Optional[int] = None
    differences: Tuple[str, ...] = ()
    detail: Optional[str] = None


@dataclass(frozen=True)
class AttemptRecord:
    """One execution attempt of one query: warm-up, measured, retried, failed or cancelled."""

    # identity
    run_id: str
    query_id: str
    phase: str  # "warmup" or "measured"
    is_warmup: bool
    repetition: int
    attempt: int
    sequence: int  # position of this attempt in the run, from 1
    # provenance
    lakebench_version: Optional[str]
    workload_id: str
    workload_kind: str  # "builtin" or "custom"
    benchmark_id: Optional[str]
    benchmark_version: Optional[str]
    source_sql_hash: str
    rendered_sql_hash: str
    dataset_manifest_id: Optional[str]
    scale_factor: Optional[int]
    snapshot: Optional[str]
    # engine
    engine_id: str
    engine_flavor: Optional[str]
    sdk_name: Optional[str]
    sdk_version: Optional[str]
    engine_version: Optional[str]
    compute: Mapping[str, Any]
    session_settings: Mapping[str, str]
    # outcome
    status: str
    error: Optional[ErrorInfo]
    native_id: Optional[str]
    cancel_outcome: str
    # measurements
    submitted_at: datetime
    completed_at: Optional[datetime]
    client_duration_ns: Optional[int]
    measurement_boundary: str
    capture_policy: str
    row_count: Optional[int]
    engine_timings_ns: Mapping[str, Optional[int]]
    observer_ns_in_boundary: int
    # validation
    validation: ValidationInfo = ValidationInfo()
    # extensions: namespaced adapter metadata, never secrets
    extensions: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    schema: str = ATTEMPT_SCHEMA

    @property
    def succeeded(self) -> bool:
        return self.status == "succeeded"

    def to_dict(self) -> Dict[str, Any]:
        return _encode(dataclasses.asdict(self))

    def to_json(self) -> str:
        return dumps(self.to_dict())

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "AttemptRecord":
        if data.get("schema") != ATTEMPT_SCHEMA:
            raise ValueError(f"Unsupported attempt record schema: {data.get('schema')!r}")
        values = dict(data)
        values["submitted_at"] = _parse_time(values["submitted_at"])
        values["completed_at"] = _parse_time(values.get("completed_at"))
        values["error"] = ErrorInfo(**values["error"]) if values.get("error") else None
        validation = dict(values.get("validation") or {})
        validation["differences"] = tuple(validation.get("differences", ()))
        values["validation"] = ValidationInfo(**validation)
        for name in ("client_duration_ns", "row_count", "observer_ns_in_boundary"):
            values[name] = _int_or_none(values.get(name))
        values["engine_timings_ns"] = {k: _int_or_none(v) for k, v in (values.get("engine_timings_ns") or {}).items()}
        known = {f.name for f in dataclasses.fields(cls)}
        return cls(**{k: v for k, v in values.items() if k in known})


@dataclass(frozen=True)
class RunResult:
    """All attempts of one workload run plus its terminal outcome (LB-CANCEL-05)."""

    run_id: str
    outcome: str
    started_at: datetime
    completed_at: datetime
    attempts: Tuple[AttemptRecord, ...]
    plan: Mapping[str, Any]
    workload: Mapping[str, Any]
    session: Mapping[str, Any]
    #: Queries scheduled but not attempted because the run stopped early.
    not_attempted: Tuple[str, ...] = ()
    cancel_reason: Optional[str] = None
    observer_errors: Tuple[str, ...] = ()
    schema: str = RUN_SCHEMA

    @property
    def measured(self) -> Tuple[AttemptRecord, ...]:
        return tuple(a for a in self.attempts if not a.is_warmup)

    def to_dict(self) -> Dict[str, Any]:
        data = {f.name: getattr(self, f.name) for f in dataclasses.fields(self) if f.name != "attempts"}
        encoded = _encode(data)
        encoded["attempts"] = [attempt.to_dict() for attempt in self.attempts]
        return encoded

    def to_json(self) -> str:
        return dumps(self.to_dict())


def dumps(value: Mapping[str, Any]) -> str:
    """Deterministic JSON: sorted keys, compact separators, no NaN/Infinity."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def format_time(value: datetime) -> str:
    if value.tzinfo is None:
        raise ValueError("Record timestamps must be timezone-aware.")
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _parse_time(value) -> Optional[datetime]:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value
    return datetime.strptime(value, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc)


def _int_or_none(value) -> Optional[int]:
    return None if value is None else int(value)


def _encode(value):
    if isinstance(value, Enum):
        return _encode(value.value)
    if isinstance(value, bool) or value is None or isinstance(value, str):
        return value
    if isinstance(value, int):
        return str(value) if abs(value) > _MAX_SAFE_INT else value
    if isinstance(value, float):
        if math.isnan(value) or math.isinf(value):
            raise ValueError("NaN and infinite values are not serializable in result records.")
        return value
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, datetime):
        return format_time(value)
    if isinstance(value, Mapping):
        return {str(k): _encode(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_encode(v) for v in value]
    raise TypeError(f"Unsupported value in result record: {type(value).__name__}")


def redact(text: str, secrets: Sequence[str]) -> str:
    for secret in secrets:
        if secret:
            text = text.replace(secret, "***")
    return text
