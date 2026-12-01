"""
Engine-neutral execution contract: sessions, workloads, cancellation, events and
versioned attempt records. See docs/adr/0002-execution-contract-and-result-model.md.
"""

from .cancel import CancellationToken, CancelOutcome
from .events import Event, EventDispatcher, Observer, ObserverError
from .legacy import to_timer_results
from .records import AttemptRecord, ErrorInfo, RunResult, ValidationInfo
from .runner import CapturedResult, WorkloadRunner
from .session import (
    CompletedQueryHandle,
    ExecutionError,
    LegacySessionAdapter,
    QueryHandle,
    QuerySession,
    SessionCapable,
    SessionInfo,
    open_session,
)
from .workload import QuerySpec, ReferenceSpec, RunPlan, Workload, custom_sql_workload

__all__ = [
    "AttemptRecord",
    "CancelOutcome",
    "CancellationToken",
    "CapturedResult",
    "CompletedQueryHandle",
    "ErrorInfo",
    "Event",
    "EventDispatcher",
    "ExecutionError",
    "LegacySessionAdapter",
    "Observer",
    "ObserverError",
    "QueryHandle",
    "QuerySession",
    "QuerySpec",
    "ReferenceSpec",
    "RunPlan",
    "RunResult",
    "SessionCapable",
    "SessionInfo",
    "ValidationInfo",
    "Workload",
    "WorkloadRunner",
    "custom_sql_workload",
    "open_session",
    "to_timer_results",
]
