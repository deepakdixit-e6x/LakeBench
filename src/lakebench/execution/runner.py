"""Runs a workload through a query session (ADR-0002 sections 3-7)."""

from __future__ import annotations

import logging
import random
import threading
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from .cancel import CancellationToken, CancelOutcome
from .events import EventDispatcher, Observer, ObserverError
from .records import AttemptRecord, ErrorInfo, RunResult, ValidationInfo, redact
from .session import ExecutionError, QuerySession
from .workload import QuerySpec, RunPlan, Workload

logger = logging.getLogger(__name__)

#: Where client_duration_ns starts and stops; see ADR-0002 section 3.
MEASUREMENT_BOUNDARY = "submit_to_results_drained_and_closed"

_WATCH_INTERVAL_S = 0.02


@dataclass
class CapturedResult:
    """Rows kept from the timed execution for validation; never re-executed (LB-VAL-02)."""

    batches: List[Any] = field(default_factory=list)
    captured_rows: int = 0
    total_rows: int = 0

    @property
    def truncated(self) -> bool:
        return self.captured_rows < self.total_rows

    def rows(self) -> List[tuple]:
        """Captured rows as tuples, whether batches were Arrow record batches or row lists."""
        out: List[tuple] = []
        for batch in self.batches:
            if hasattr(batch, "columns") and hasattr(batch, "num_rows"):
                # By position: duplicate column names (e.g. a.id, b.id) must not collapse.
                out.extend(zip(*(column.to_pylist() for column in batch.columns)))
            else:
                out.extend(tuple(row) for row in batch)
        return out


Validator = Callable[[QuerySpec, CapturedResult], ValidationInfo]


class _CancelWatcher:
    """
    Waits for caller cancellation or the attempt deadline and cancels the handle once.

    Cancellation that fires before `submit` returns is applied as soon as the handle is
    attached. The watcher never changes the attempt's status by itself; the runner
    decides the status from what the query actually did.
    """

    def __init__(self, token: Optional[CancellationToken], deadline: Optional[float]):
        self.token = token
        self.deadline = deadline
        self.reason: Optional[str] = None  # "cancelled" or "timeout"
        self.outcome = CancelOutcome.NOT_REQUESTED
        self._lock = threading.Lock()
        self._handle = None
        self._cancel_sent = False
        self._done = threading.Event()
        self._thread = None
        if token is not None or deadline is not None:
            self._thread = threading.Thread(target=self._watch, name="lakebench-cancel-watch", daemon=True)
            self._thread.start()

    def _watch(self):
        while not self._done.is_set():
            remaining = None if self.deadline is None else self.deadline - time.monotonic()
            if remaining is not None and remaining <= 0:
                self._fire("timeout")
                return
            if self.token is not None and self.token.cancelled:
                self._fire("cancelled")
                return
            wait = _WATCH_INTERVAL_S if remaining is None else min(_WATCH_INTERVAL_S, remaining)
            # Waiting on _done (not the token) lets stop() return immediately; the token
            # is checked every interval.
            if self._done.wait(wait):
                return

    def _fire(self, reason: str):
        with self._lock:
            if self._done.is_set() or self.reason is not None:
                return
            self.reason = reason
            handle = self._handle
        if handle is not None:
            self._cancel(handle)

    def attach(self, handle):
        with self._lock:
            self._handle = handle
            pending = self.reason is not None
        if pending:
            self._cancel(handle)

    def _cancel(self, handle):
        with self._lock:
            if self._cancel_sent:
                return
            self._cancel_sent = True
        try:
            outcome = CancelOutcome(handle.cancel())
        except Exception:
            logger.warning("Cancelling query %s failed", getattr(handle, "native_id", None), exc_info=True)
            outcome = CancelOutcome.UNKNOWN
        with self._lock:
            self.outcome = outcome

    def stop(self):
        self._done.set()
        if self._thread is not None:
            self._thread.join(timeout=30)


class WorkloadRunner:
    """
    Executes every query of a workload with warm-ups, repetitions and retries, producing
    one `AttemptRecord` per attempt and events for an optional observer.

    The session is owned by the caller and is not closed here.
    """

    def __init__(
        self,
        session: QuerySession,
        workload: Workload,
        plan: Optional[RunPlan] = None,
        *,
        observer: Optional[Observer] = None,
        cancellation: Optional[CancellationToken] = None,
        validator: Optional[Validator] = None,
        run_id: Optional[str] = None,
        secrets: Sequence[str] = (),
        lakebench_version: Optional[str] = None,
    ):
        self.session = session
        self.workload = workload
        self.plan = plan or RunPlan()
        self.cancellation = cancellation
        self.validator = validator
        self.run_id = run_id or str(uuid.uuid4())
        self.secrets = tuple(s for s in secrets if s)
        self.lakebench_version = lakebench_version or _lakebench_version()
        self.events = EventDispatcher(self.run_id, observer, self.plan.observer_policy)

    # -- public -------------------------------------------------------------------------

    def run(self) -> RunResult:
        started_at = _utcnow()
        attempts: List[AttemptRecord] = []
        schedule = self._schedule()
        outcome = None
        not_attempted: Tuple[str, ...] = ()
        info = self.session.session_info
        session_summary = {
            "engine_id": info.engine_id,
            "engine_flavor": info.engine_flavor,
            "sdk_name": info.sdk_name,
            "sdk_version": info.sdk_version,
            "engine_version": info.engine_version,
            "compute": dict(info.compute),
            "settings": dict(info.settings),
            "native_query_handle": info.native_query_handle,
            "cancellation": info.cancellation,
        }
        try:
            self.events.emit(
                "run_started",
                payload={
                    "workload": self.workload.describe(),
                    "plan": self.plan.describe(),
                    "session": session_summary,
                },
            )
            for index, (phase, repetition, query) in enumerate(schedule):
                if self._cancelled():
                    outcome = "cancelled"
                    not_attempted = _labels(schedule[index:])
                    break
                final = None
                for attempt in range(1, self.plan.max_attempts + 1):
                    final = self._attempt(query, phase, repetition, attempt, len(attempts) + 1)
                    attempts.append(final)
                    if final.validation.duration_ns is not None:
                        self.events.emit(
                            "validation_completed",
                            query_id=query.query_id,
                            phase=phase,
                            repetition=repetition,
                            attempt=attempt,
                            payload={
                                "method": final.validation.method,
                                "status": final.validation.status,
                                "reference_id": final.validation.reference_id,
                            },
                        )
                    self.events.emit(
                        "attempt_completed",
                        query_id=query.query_id,
                        phase=phase,
                        repetition=repetition,
                        attempt=attempt,
                        payload=final.to_dict(),
                    )
                    if final.status != "failed" or self._cancelled() or query.render_error is not None:
                        break  # never retry success, timeouts, cancellation, unknown outcomes or render errors
                if final.status == "cancelled" or self._cancelled():
                    outcome = "cancelled"
                    not_attempted = _labels(schedule[index + 1 :])
                    break
                if final.status != "succeeded" and self.plan.stop_on_error:
                    outcome = "failed"
                    not_attempted = _labels(schedule[index + 1 :])
                    break
        except ObserverError:
            outcome = "failed"
            done = {(a.phase, a.repetition, a.query_id) for a in attempts}
            not_attempted = _labels([s for s in schedule if (s[0], s[1], s[2].query_id) not in done])

        if outcome is None:
            measured_ok = all(a.succeeded for a in _final_attempts(attempts) if not a.is_warmup)
            outcome = "completed" if measured_ok else "completed_with_failures"
        result = RunResult(
            run_id=self.run_id,
            outcome=outcome,
            started_at=started_at,
            completed_at=_utcnow(),
            attempts=tuple(attempts),
            plan=self.plan.describe(),
            workload=self.workload.describe(),
            session=session_summary,
            not_attempted=not_attempted,
            cancel_reason=self.cancellation.reason if self.cancellation and self.cancellation.cancelled else None,
            observer_errors=tuple(self.events.errors),
        )
        try:
            self.events.emit(
                "run_completed",
                payload={
                    "outcome": outcome,
                    "attempts": len(attempts),
                    "not_attempted": list(not_attempted),
                },
            )
        except ObserverError:
            # A sink failure must not hide a cancellation or an earlier failure.
            final_outcome = "failed" if outcome in ("completed", "completed_with_failures") else outcome
            result = _replace(result, outcome=final_outcome, observer_errors=tuple(self.events.errors))
        return result

    # -- internals ----------------------------------------------------------------------

    def _cancelled(self) -> bool:
        return self.cancellation is not None and self.cancellation.cancelled

    def _schedule(self) -> List[Tuple[str, int, QuerySpec]]:
        queries = list(self.workload.queries)
        if self.plan.order == "shuffled":
            random.Random(self.plan.seed).shuffle(queries)
        schedule = []
        for repetition in range(1, self.plan.warmup_runs + 1):
            schedule.extend(("warmup", repetition, q) for q in queries)
        for repetition in range(1, self.plan.repetitions + 1):
            schedule.extend(("measured", repetition, q) for q in queries)
        return schedule

    def _attempt(self, query: QuerySpec, phase: str, repetition: int, attempt: int, sequence: int) -> AttemptRecord:
        if query.render_error is None:  # an unrenderable query is never started
            self.events.emit(
                "query_started", query_id=query.query_id, phase=phase, repetition=repetition, attempt=attempt
            )
        limit = self.plan.capture_limit
        captured = CapturedResult()
        handle = None
        native_id = None
        status = "succeeded"
        error = None
        observer_ns = 0
        deadline = None if self.plan.query_timeout_s is None else time.monotonic() + self.plan.query_timeout_s
        watcher = _CancelWatcher(self.cancellation, deadline)
        engine_timings: Dict[str, Optional[int]] = {}
        extensions: Dict[str, Dict[str, Any]] = {}
        telemetry = None
        bookkeeping_ns = 0
        submitted_at = _utcnow()

        start_ns = time.perf_counter_ns()
        try:
            try:
                if query.render_error is not None:
                    raise ExecutionError(query.render_error, category="unsupported")
                handle = self.session.submit(query.sql, kind="query", tag=query.query_id, deadline=deadline)
                native_id = getattr(handle, "native_id", None)
                watcher.attach(handle)
                if native_id:
                    # The one callback inside the timing boundary; its cost is recorded.
                    t0 = time.perf_counter_ns()
                    try:
                        self.events.emit(
                            "native_handle",
                            query_id=query.query_id,
                            phase=phase,
                            repetition=repetition,
                            attempt=attempt,
                            payload={"native_id": native_id},
                        )
                    finally:
                        observer_ns += time.perf_counter_ns() - t0
                for batch in handle.batches():
                    rows = len(batch)
                    captured.total_rows += rows
                    room = rows if limit is None else min(rows, limit - captured.captured_rows)
                    if room > 0:
                        captured.batches.append(batch if room == rows else _head(batch, room))
                        captured.captured_rows += room
                native_id = getattr(handle, "native_id", None) or native_id
            finally:
                if handle is not None:
                    # Read engine metadata while the handle is open; excluded from the duration.
                    t0 = time.perf_counter_ns()
                    try:
                        engine_timings = dict(handle.engine_timings() or {})
                    except Exception:
                        logger.warning("engine_timings() failed for %s", native_id, exc_info=True)
                    telemetry = getattr(handle, "telemetry", None)
                    bookkeeping_ns = time.perf_counter_ns() - t0
                    try:
                        handle.close()
                    except Exception:
                        logger.warning("Closing query handle %s failed", native_id, exc_info=True)
        except ObserverError:
            watcher.stop()
            raise
        except Exception as exc:
            native_id = getattr(handle, "native_id", None) or getattr(exc, "native_id", None) or native_id
            status, error = self._classify(exc, watcher.reason)
        end_ns = time.perf_counter_ns()
        completed_at = _utcnow()
        watcher.stop()

        cancel_outcome = watcher.outcome
        if status == "succeeded" and watcher.reason is not None:
            if cancel_outcome in (CancelOutcome.CONFIRMED, CancelOutcome.REQUESTED):
                # The engine accepted the cancel and the stream ended without an error: the
                # result may be partial, so this is not a successful sample.
                status = "timed_out" if watcher.reason == "timeout" else "cancelled"
                error = ErrorInfo(
                    "timeout" if watcher.reason == "timeout" else "cancelled",
                    "Cancelled",
                    "Query was cancelled; the result stream ended early.",
                )
            elif watcher.reason == "timeout":
                # Completed (cancel unsupported, unknown, or it already finished) after the deadline.
                extensions["lakebench"] = {"deadline_exceeded": True}

        row_count = captured.total_rows
        reported = getattr(handle, "reported_row_count", None)
        if row_count == 0 and reported is not None:
            row_count = reported
        if status != "succeeded":
            row_count = None if row_count == 0 else row_count
        if telemetry:
            extensions["engine"] = {str(k): str(v) for k, v in telemetry.items() if k not in ("query_id",)}

        validation = ValidationInfo(
            method="none",
            status="unchecked",
            reference_id=query.reference.reference_id if query.reference else None,
        )
        if status == "succeeded" and self.validator is not None:
            validation = self._validate(query, captured)

        info = self.session.session_info
        return AttemptRecord(
            run_id=self.run_id,
            query_id=query.query_id,
            phase=phase,
            is_warmup=phase == "warmup",
            repetition=repetition,
            attempt=attempt,
            sequence=sequence,
            lakebench_version=self.lakebench_version,
            workload_id=self.workload.workload_id,
            workload_kind=self.workload.kind,
            benchmark_id=self.workload.benchmark_id,
            benchmark_version=self.workload.benchmark_version,
            source_sql_hash=query.source_sql_hash,
            rendered_sql_hash=query.rendered_sql_hash,
            dataset_manifest_id=self.workload.dataset_manifest_id,
            scale_factor=self.workload.scale_factor,
            snapshot=self.workload.snapshot,
            engine_id=info.engine_id,
            engine_flavor=info.engine_flavor,
            sdk_name=info.sdk_name,
            sdk_version=info.sdk_version,
            engine_version=info.engine_version,
            compute=dict(info.compute),
            session_settings=dict(info.settings),
            status=status,
            error=error,
            native_id=native_id,
            cancel_outcome=cancel_outcome.value,
            submitted_at=submitted_at,
            completed_at=completed_at,
            client_duration_ns=None if query.render_error is not None else end_ns - start_ns - bookkeeping_ns,
            measurement_boundary=MEASUREMENT_BOUNDARY,
            capture_policy=self.plan.capture,
            row_count=row_count,
            engine_timings_ns=engine_timings,
            observer_ns_in_boundary=observer_ns,
            validation=validation,
            extensions=extensions,
        )

    def _classify(self, exc: Exception, watch_reason: Optional[str]) -> Tuple[str, ErrorInfo]:
        detail = redact(str(exc), self.secrets)
        kind = type(exc).__name__
        code = getattr(exc, "code", None)
        if watch_reason == "timeout":
            return "timed_out", ErrorInfo("timeout", kind, detail, code)
        if watch_reason == "cancelled":
            return "cancelled", ErrorInfo("cancelled", kind, detail, code)
        category = exc.category if isinstance(exc, ExecutionError) else "engine"
        if category in ("unknown", "connection"):
            # Submission may have reached the engine; keep identity, never resubmit.
            return "unknown", ErrorInfo(category, kind, detail, code)
        return "failed", ErrorInfo(category, kind, detail, code)

    def _validate(self, query, captured) -> ValidationInfo:
        t0 = time.perf_counter_ns()
        try:
            result = self.validator(query, captured)
        except Exception as exc:
            result = ValidationInfo(
                method="unknown",
                status="validation_error",
                reference_id=query.reference.reference_id if query.reference else None,
                detail=redact(f"{type(exc).__name__}: {exc}", self.secrets),
            )
        return _replace(result, duration_ns=time.perf_counter_ns() - t0)


def _head(batch, rows: int):
    if hasattr(batch, "slice"):
        return batch.slice(0, rows)
    return list(batch)[:rows]


def _labels(items) -> Tuple[str, ...]:
    return tuple(f"{phase}:{repetition}:{query.query_id}" for phase, repetition, query in items)


def _final_attempts(attempts: Sequence[AttemptRecord]) -> List[AttemptRecord]:
    last: Dict[Tuple[str, int, str], AttemptRecord] = {}
    for a in attempts:
        last[(a.phase, a.repetition, a.query_id)] = a
    return list(last.values())


def _replace(obj, **changes):
    import dataclasses

    return dataclasses.replace(obj, **changes)


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _lakebench_version() -> Optional[str]:
    try:
        from importlib.metadata import version

        return version("lakebench")
    except Exception:
        return None
