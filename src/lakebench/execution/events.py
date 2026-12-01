"""Transport-neutral run events and observer dispatch (ADR-0002 section 7)."""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Mapping, Optional

from .records import _encode, dumps, format_time

logger = logging.getLogger(__name__)

EVENT_SCHEMA = "lakebench.event/1"

EVENT_TYPES = (
    "run_started",
    "query_started",
    "native_handle",
    "attempt_completed",
    "validation_completed",
    "run_completed",
    "preparation_progress",
)


@dataclass(frozen=True)
class Event:
    type: str
    run_id: str
    seq: int
    at: datetime
    query_id: Optional[str] = None
    phase: Optional[str] = None
    repetition: Optional[int] = None
    attempt: Optional[int] = None
    payload: Mapping[str, Any] = field(default_factory=dict)
    schema: str = EVENT_SCHEMA

    def to_dict(self) -> Dict[str, Any]:
        return {
            "schema": self.schema,
            "type": self.type,
            "run_id": self.run_id,
            "seq": self.seq,
            "at": format_time(self.at),
            "query_id": self.query_id,
            "phase": self.phase,
            "repetition": self.repetition,
            "attempt": self.attempt,
            "payload": _encode(dict(self.payload)),
        }

    def to_json(self) -> str:
        return dumps(self.to_dict())


Observer = Callable[[Event], None]


class ObserverError(RuntimeError):
    """Raised under observer policy "raise" after the failing event's work is recorded."""


class EventDispatcher:
    """
    Calls one observer synchronously, in sequence order.

    Policy "isolate" (default) logs and records observer exceptions and continues, so a
    slow or failing sink cannot lose completed records. Policy "raise" stops the run.
    No delivery guarantee is implied: callers persist what they receive (LB-OUT-04).
    """

    def __init__(self, run_id: str, observer: Optional[Observer] = None, policy: str = "isolate"):
        if policy not in ("isolate", "raise"):
            raise ValueError("observer policy must be 'isolate' or 'raise'.")
        self.run_id = run_id
        self.observer = observer
        self.policy = policy
        self.errors: List[str] = []
        self._seq = 0

    def emit(self, type: str, **fields) -> Event:
        if type not in EVENT_TYPES:
            raise ValueError(f"Unknown event type: {type}")
        self._seq += 1
        event = Event(type=type, run_id=self.run_id, seq=self._seq, at=datetime.now(timezone.utc), **fields)
        if self.observer is not None:
            try:
                self.observer(event)
            except Exception as exc:
                message = f"{type}#{event.seq}: {exc.__class__.__name__}: {exc}"
                self.errors.append(message)
                logger.warning("Observer failed on %s", message, exc_info=True)
                if self.policy == "raise":
                    raise ObserverError(message) from exc
        return event
