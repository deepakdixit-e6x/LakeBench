"""Engine session contract and the adapter for engines that predate it (ADR-0002 section 2)."""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any, Dict, Iterator, Mapping, Optional, Sequence

try:  # Python 3.8+
    from typing import Literal, Protocol, runtime_checkable
except ImportError:  # pragma: no cover
    from typing_extensions import Literal, Protocol, runtime_checkable  # type: ignore

from .cancel import CancelOutcome

logger = logging.getLogger(__name__)

#: A result batch: a `pyarrow.RecordBatch`, or a sequence of row tuples for SDKs that
#: return rows. `len(batch)` must be its row count.
Batch = Any


class ExecutionError(Exception):
    """
    An error with a category the runner records without inspecting SDK exception types.

    category: "engine" (the engine rejected or failed the query), "client" (local
    driver/decoding error), "connection" (transport failure; the outcome may be
    unknown), "unsupported" (the adapter cannot run this kind of statement), or
    "unknown" (submission/outcome is uncertain; never resubmit automatically).
    """

    def __init__(
        self, message: str, *, category: str = "engine", code: Optional[str] = None, native_id: Optional[str] = None
    ):
        super().__init__(message)
        self.category = category
        self.code = code
        self.native_id = native_id


@dataclass(frozen=True)
class SessionInfo:
    """Facts about an open session that belong in every attempt's provenance."""

    engine_id: str
    engine_flavor: Optional[str] = None
    sdk_name: Optional[str] = None
    sdk_version: Optional[str] = None
    engine_version: Optional[str] = None
    #: Known compute metadata; unknown values stay None (LB-TIME-06).
    compute: Mapping[str, Any] = field(default_factory=dict)
    #: Effective session settings, including catalog/schema (LB-EXEC-02).
    settings: Mapping[str, str] = field(default_factory=dict)
    #: "on_submit", "after_completion" or "none".
    native_query_handle: str = "none"
    #: "native", "cooperative" or "none".
    cancellation: str = "none"


@runtime_checkable
class QueryHandle(Protocol):
    native_id: Optional[str]

    def batches(self) -> Iterator[Batch]: ...

    def cancel(self) -> CancelOutcome: ...

    def engine_timings(self) -> Dict[str, Optional[int]]: ...

    def close(self) -> None: ...


@runtime_checkable
class QuerySession(Protocol):
    session_info: SessionInfo

    def submit(
        self,
        sql: str,
        *,
        kind: Literal["query", "statement"] = "query",
        tag: Optional[str] = None,
        deadline: Optional[float] = None,
    ) -> QueryHandle: ...

    def close(self) -> None: ...


@runtime_checkable
class SessionCapable(Protocol):
    def open_session(self, settings: Optional[Mapping[str, str]] = None) -> QuerySession: ...


class CompletedQueryHandle:
    """
    Handle for a query that already ran to completion inside `submit`.

    Used by `LegacySessionAdapter`: the result was consumed by the engine method, so
    there are no batches to stream, no native ID until completion, and nothing to cancel.
    """

    def __init__(
        self,
        native_id: Optional[str] = None,
        reported_row_count: Optional[int] = None,
        telemetry: Optional[Mapping[str, Any]] = None,
    ):
        self.native_id = native_id
        self.reported_row_count = reported_row_count
        self.telemetry: Dict[str, Any] = dict(telemetry or {})

    def batches(self) -> Iterator[Batch]:
        return iter(())

    def cancel(self) -> CancelOutcome:
        # The legacy engine methods cannot be interrupted; by the time a handle exists the
        # query is done, but cancellation was never possible, so report that.
        return CancelOutcome.UNSUPPORTED

    def engine_timings(self) -> Dict[str, Optional[int]]:
        return {}

    def close(self) -> None:
        return None


def _engine_id(engine) -> str:
    return getattr(engine, "ENGINE_ID", None) or type(engine).__name__.lower()


class LegacySessionAdapter:
    """
    Runs the existing `execute_sql_query` / `execute_sql_statement` engine methods
    through the session contract.

    The whole query, including result consumption, happens inside `submit`, so client
    timing still covers it. The native ID is taken from returned telemetry (`query_id`)
    after completion; cancellation of a running query is unsupported.
    """

    def __init__(self, engine, settings: Optional[Mapping[str, str]] = None):
        if settings:
            raise ExecutionError(
                f"{type(engine).__name__} does not accept session settings through the legacy adapter.",
                category="unsupported",
            )
        self.engine = engine
        self.session_info = SessionInfo(
            engine_id=_engine_id(engine),
            engine_flavor=type(engine).__name__,
            engine_version=_known(getattr(engine, "version", None)),
            compute={
                "total_cores": _call_or_none(engine, "get_total_cores"),
                "compute_size": _known(_call_or_none(engine, "get_compute_size")),
            },
            settings={
                key: str(value)
                for key, value in (
                    ("catalog", getattr(engine, "catalog_name", None)),
                    ("schema", getattr(engine, "schema_name", None)),
                )
                if value
            },
            native_query_handle="after_completion",
            cancellation="none",
        )

    def submit(
        self,
        sql: str,
        *,
        kind: str = "query",
        tag: Optional[str] = None,
        deadline: Optional[float] = None,
    ) -> CompletedQueryHandle:
        if kind == "statement" and hasattr(self.engine, "execute_sql_statement"):
            telemetry = self.engine.execute_sql_statement(sql, context_decorator=tag)
        else:
            telemetry = self.engine.execute_sql_query(sql, context_decorator=tag)
        telemetry = telemetry if isinstance(telemetry, Mapping) else {}
        native_id = telemetry.get("query_id")
        row_count = telemetry.get("row_count")
        try:
            row_count = int(row_count) if row_count is not None else None
        except (TypeError, ValueError):
            row_count = None
        return CompletedQueryHandle(
            native_id=str(native_id) if native_id else None, reported_row_count=row_count, telemetry=telemetry
        )

    def close(self) -> None:
        return None


def open_session(engine, settings: Optional[Mapping[str, str]] = None):
    """Opens the engine's native session if it has one, otherwise the legacy adapter."""
    if isinstance(engine, SessionCapable):
        return engine.open_session(settings)
    return LegacySessionAdapter(engine, settings)


def _call_or_none(obj, name: str):
    method = getattr(obj, name, None)
    if method is None:
        return None
    try:
        return method()
    except Exception:  # metadata is best effort; never fail a run for it
        logger.debug("Could not read %s from %s", name, type(obj).__name__, exc_info=True)
        return None


def _known(value):
    return None if value in (None, "", "unknown") else value


__all__: Sequence[str] = (
    "Batch",
    "CompletedQueryHandle",
    "ExecutionError",
    "LegacySessionAdapter",
    "QueryHandle",
    "QuerySession",
    "SessionCapable",
    "SessionInfo",
    "open_session",
)
