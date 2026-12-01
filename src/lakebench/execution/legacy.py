"""Maps v2 attempt records onto the legacy result contract (ADR-0002 section 9)."""

from __future__ import annotations

import json
from typing import Iterable, List, Tuple

from .records import AttemptRecord

#: The legacy Delta result table stores `iteration` as TINYINT.
LEGACY_MAX_ITERATION = 127


def to_timer_results(records: Iterable[AttemptRecord], phase: str = "Query") -> List[Tuple]:
    """
    Converts measured attempts to the 10-field tuples `BaseBenchmark.post_results` reads
    from its timer: `(phase, test_item, sub_phase, start_datetime, duration_ms, iteration,
    success, error_message, execution_telemetry, sql_text)`.

    Warm-ups are excluded and only the last attempt per (query, repetition) is kept, so
    legacy rows keep today's meaning: one row per measured repetition. `start_datetime`
    is local naive time, as before. Repetitions above 127 raise instead of overflowing.
    """
    final = {}
    for record in records:
        if record.is_warmup:
            continue
        final[(record.query_id, record.repetition)] = record
    rows = []
    for record in final.values():
        if record.repetition > LEGACY_MAX_ITERATION:
            raise ValueError(
                f"Repetition {record.repetition} of {record.query_id} exceeds the legacy result table's "
                f"TINYINT iteration column (max {LEGACY_MAX_ITERATION}). Use the v2 records instead."
            )
        telemetry = {
            "attempt_status": record.status,
            "attempt": str(record.attempt),
            "cancel_outcome": record.cancel_outcome,
            "validation_status": record.validation.status,
        }
        if record.client_duration_ns is not None:
            telemetry["client_duration_ns"] = str(record.client_duration_ns)
        if record.native_id:
            telemetry["query_id"] = record.native_id
        if record.row_count is not None:
            telemetry["row_count"] = str(record.row_count)
        if record.validation.differences:
            telemetry["validation_differences"] = json.dumps(list(record.validation.differences))
        for namespace, values in record.extensions.items():
            for key, value in values.items():
                telemetry.setdefault(key if namespace == "engine" else f"{namespace}.{key}", str(value))
        error_message = ""
        if record.error is not None:
            error_message = f"{record.error.type}: {record.error.detail}"
        elif record.validation.status == "wrong_result":
            error_message = "WrongResult: " + "; ".join(record.validation.differences)
        rows.append(
            (
                phase,
                record.query_id,
                None,
                record.submitted_at.astimezone().replace(tzinfo=None),
                (record.client_duration_ns or 0) // 1_000_000,
                record.repetition,
                record.succeeded and record.validation.status != "wrong_result",
                error_message,
                telemetry,
                None,
            )
        )
    return rows
