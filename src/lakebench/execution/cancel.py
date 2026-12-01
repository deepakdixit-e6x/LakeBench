"""Caller-owned cancellation for benchmark runs (ADR-0002 section 6)."""

from __future__ import annotations

import threading
from enum import Enum
from typing import Optional


class CancelOutcome(str, Enum):
    """What is known about cancelling one query attempt (LB-CANCEL-02)."""

    NOT_REQUESTED = "not_requested"
    #: Cancellation was sent to the engine; termination is not confirmed.
    REQUESTED = "requested"
    #: The engine confirmed the query was terminated.
    CONFIRMED = "confirmed"
    #: The query had already finished when cancellation took effect; its result stands.
    ALREADY_COMPLETED = "already_completed"
    #: The adapter cannot cancel a running query.
    UNSUPPORTED = "unsupported"
    #: Cancellation was attempted but its effect is unknown (e.g. the cancel call failed).
    UNKNOWN = "unknown"


class CancellationToken:
    """
    Thread-safe, idempotent cancellation signal owned by the caller.

    LakeBench only reads it; a service can call `cancel()` from any thread, for example
    from a signal handler or a job-control loop. It does not depend on any process,
    container or orchestration library.
    """

    def __init__(self):
        self._event = threading.Event()
        self._lock = threading.Lock()
        self._reason: Optional[str] = None

    def cancel(self, reason: str = "") -> None:
        with self._lock:
            if self._reason is None:
                self._reason = reason
        self._event.set()

    @property
    def cancelled(self) -> bool:
        return self._event.is_set()

    @property
    def reason(self) -> Optional[str]:
        return self._reason

    def wait(self, timeout: Optional[float] = None) -> bool:
        """Blocks until cancelled or `timeout` seconds pass; returns whether cancelled."""
        return self._event.wait(timeout)
