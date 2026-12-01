"""Workloads (built-in or caller-supplied SQL) and run plans (ADR-0002 section 4, LB-WORK-01)."""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, Mapping, Optional, Tuple

_CAPTURE = re.compile(r"^(discard|full|bounded:[1-9][0-9]*)$")


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class ReferenceSpec:
    """Identity of the expected result for a query; the comparison itself is a validator's job."""

    reference_id: str
    row_count: Optional[int] = None


@dataclass(frozen=True)
class QuerySpec:
    query_id: str
    #: SQL exactly as sent to the engine.
    sql: str
    source_sql_hash: str
    rendered_sql_hash: str
    source_dialect: Optional[str] = None
    reference: Optional[ReferenceSpec] = None
    #: Set when the query could not be rendered for the target engine. The runner records
    #: an explicit failed attempt instead of dropping the query (LB-SQL-04).
    render_error: Optional[str] = None

    @classmethod
    def unrenderable(cls, query_id: str, source_sql: str, error: BaseException) -> "QuerySpec":
        return cls(
            query_id=query_id,
            sql="",
            source_sql_hash=sha256_text(source_sql),
            rendered_sql_hash="",
            render_error=f"{type(error).__name__}: {error}",
        )

    @classmethod
    def from_sql(
        cls,
        query_id: str,
        sql: str,
        source_sql: Optional[str] = None,
        source_dialect: Optional[str] = None,
        reference: Optional[ReferenceSpec] = None,
    ) -> "QuerySpec":
        return cls(
            query_id=query_id,
            sql=sql,
            source_sql_hash=sha256_text(source_sql if source_sql is not None else sql),
            rendered_sql_hash=sha256_text(sql),
            source_dialect=source_dialect,
            reference=reference,
        )


@dataclass(frozen=True)
class Workload:
    workload_id: str
    kind: str  # "builtin" or "custom"
    queries: Tuple[QuerySpec, ...]
    benchmark_id: Optional[str] = None
    benchmark_version: Optional[str] = None
    scale_factor: Optional[int] = None
    snapshot: Optional[str] = None
    dataset_manifest_id: Optional[str] = None
    metadata: Mapping[str, str] = field(default_factory=dict)

    def __post_init__(self):
        if self.kind not in ("builtin", "custom"):
            raise ValueError("Workload kind must be 'builtin' or 'custom'.")
        if not self.queries:
            raise ValueError("A workload needs at least one query.")
        ids = [q.query_id for q in self.queries]
        duplicates = sorted({i for i in ids if ids.count(i) > 1})
        if duplicates:
            raise ValueError(f"Duplicate query IDs: {', '.join(duplicates)}")
        if self.kind == "custom" and self.benchmark_id is not None:
            raise ValueError("Custom SQL workloads must not claim a canonical benchmark ID.")

    @property
    def source_hash(self) -> str:
        """Order-sensitive hash over (query ID, source hash) pairs."""
        return sha256_text("\n".join(f"{q.query_id}\t{q.source_sql_hash}" for q in self.queries))

    def describe(self) -> Dict[str, Any]:
        return {
            "workload_id": self.workload_id,
            "kind": self.kind,
            "benchmark_id": self.benchmark_id,
            "benchmark_version": self.benchmark_version,
            "scale_factor": self.scale_factor,
            "snapshot": self.snapshot,
            "dataset_manifest_id": self.dataset_manifest_id,
            "source_hash": self.source_hash,
            "query_ids": [q.query_id for q in self.queries],
            "metadata": dict(self.metadata),
        }


def custom_sql_workload(
    records: Iterable[Mapping[str, Any]],
    workload_id: str = "custom",
    default_dialect: Optional[str] = None,
    metadata: Optional[Mapping[str, str]] = None,
) -> Workload:
    """
    Builds a custom workload from caller records `{"id", "sql", "dialect"?, "reference_id"?}`.

    All problems are reported together before anything runs (LB-WORK-01). The SQL is sent
    as given; it is not rewritten or labelled as a canonical benchmark (LB-WORK-02).
    """
    problems = []
    queries = []
    seen = set()
    for index, record in enumerate(records, 1):
        if not isinstance(record, Mapping):
            problems.append(f"record {index}: must be a mapping")
            continue
        query_id = record.get("id")
        sql = record.get("sql")
        if not isinstance(query_id, str) or not query_id.strip():
            problems.append(f"record {index}: 'id' must be a non-empty string")
            continue
        if query_id in seen:
            problems.append(f"record {index}: duplicate id {query_id!r}")
            continue
        seen.add(query_id)
        if not isinstance(sql, str) or not sql.strip():
            problems.append(f"record {index} ({query_id}): 'sql' must be a non-empty string")
            continue
        unknown = set(record) - {"id", "sql", "dialect", "reference_id"}
        if unknown:
            problems.append(f"record {index} ({query_id}): unknown fields {sorted(unknown)}")
            continue
        reference_id = record.get("reference_id")
        queries.append(
            QuerySpec.from_sql(
                query_id,
                sql,
                source_dialect=record.get("dialect") or default_dialect,
                reference=ReferenceSpec(reference_id) if reference_id else None,
            )
        )
    if problems:
        raise ValueError("Invalid custom SQL workload:\n" + "\n".join(problems))
    return Workload(workload_id=workload_id, kind="custom", queries=tuple(queries), metadata=dict(metadata or {}))


@dataclass(frozen=True)
class RunPlan:
    warmup_runs: int = 0
    repetitions: int = 1
    order: str = "as_listed"  # or "shuffled"
    seed: Optional[int] = None
    stop_on_error: bool = False
    #: Client deadline per attempt, in seconds. Expiry requests cancellation.
    query_timeout_s: Optional[float] = None
    #: "discard", "full" or "bounded:<rows>": rows kept for validation (LB-EXEC-04).
    capture: str = "discard"
    #: Attempts per query and repetition; >1 retries failed attempts (never unknown/cancelled).
    max_attempts: int = 1
    observer_policy: str = "isolate"

    def __post_init__(self):
        for name in ("repetitions", "max_attempts"):
            if getattr(self, name) < 1:
                raise ValueError(f"{name} must be at least 1.")
        if self.warmup_runs < 0:
            raise ValueError("warmup_runs must not be negative.")
        if self.order not in ("as_listed", "shuffled"):
            raise ValueError("order must be 'as_listed' or 'shuffled'.")
        if self.order == "shuffled" and self.seed is None:
            raise ValueError("A shuffled order needs a seed so it can be reproduced.")
        if self.query_timeout_s is not None and self.query_timeout_s <= 0:
            raise ValueError("query_timeout_s must be positive.")
        if not _CAPTURE.match(self.capture):
            raise ValueError("capture must be 'discard', 'full' or 'bounded:<rows>'.")
        if self.observer_policy not in ("isolate", "raise"):
            raise ValueError("observer_policy must be 'isolate' or 'raise'.")

    @property
    def capture_limit(self) -> Optional[int]:
        """Rows to keep: 0 for discard, None for full."""
        if self.capture == "discard":
            return 0
        if self.capture == "full":
            return None
        return int(self.capture.split(":", 1)[1])

    def describe(self) -> Dict[str, Any]:
        return {
            "warmup_runs": self.warmup_runs,
            "repetitions": self.repetitions,
            "order": self.order,
            "seed": self.seed,
            "stop_on_error": self.stop_on_error,
            "query_timeout_s": self.query_timeout_s,
            "capture": self.capture,
            "max_attempts": self.max_attempts,
            "observer_policy": self.observer_policy,
        }
