"""Contract tests for lakebench.execution (ADR-0002; T-02, T-03, T-04, T-08, T-13, T-15)."""

import json
import threading
import time
from datetime import datetime, timezone

import pyarrow as pa
import pytest

from lakebench.execution import (
    AttemptRecord,
    CancellationToken,
    CancelOutcome,
    ExecutionError,
    LegacySessionAdapter,
    QuerySpec,
    ReferenceSpec,
    RunPlan,
    SessionInfo,
    ValidationInfo,
    Workload,
    WorkloadRunner,
    custom_sql_workload,
    open_session,
    to_timer_results,
)
from lakebench.execution.records import RunResult, dumps

# --- fakes -------------------------------------------------------------------------------


class Script:
    """Behaviour of one query in the fake engine."""

    def __init__(
        self,
        batches=((1, 2), (3,)),
        submit_error=None,
        batch_error=None,
        native_id="nid",
        batch_delay=0.0,
        cancel="native",
        on_batch=None,
    ):
        self.batches = batches
        self.submit_error = submit_error
        self.batch_error = batch_error
        self.native_id = native_id
        self.batch_delay = batch_delay
        self.cancel = cancel
        self.on_batch = on_batch


class FakeHandle:
    def __init__(self, script):
        self.script = script
        self.native_id = script.native_id
        self.cancelled = threading.Event()
        self.closed = False
        self.cancel_calls = 0

    def batches(self):
        for index, rows in enumerate(self.script.batches):
            deadline = time.monotonic() + self.script.batch_delay
            while time.monotonic() < deadline:
                if self.cancelled.is_set():
                    raise ExecutionError("query cancelled by server", native_id=self.native_id)
                time.sleep(0.005)
            if self.cancelled.is_set():
                raise ExecutionError("query cancelled by server", native_id=self.native_id)
            if self.script.on_batch:
                self.script.on_batch(index)
            yield [(value,) for value in rows]
        if self.script.batch_error is not None:
            raise self.script.batch_error

    def cancel(self):
        self.cancel_calls += 1
        if self.script.cancel == "unsupported":
            return CancelOutcome.UNSUPPORTED
        if self.script.cancel == "raises":
            raise RuntimeError("cancel endpoint down")
        self.cancelled.set()
        return CancelOutcome.CONFIRMED

    def engine_timings(self):
        return {"execute_ns": 5, "queue_ns": None}

    def close(self):
        self.closed = True


class FakeSession:
    def __init__(self, scripts=None, default=None):
        self.scripts = scripts or {}
        self.default = default or Script()
        self.handles = []
        self.submitted = []
        self.session_info = SessionInfo(
            engine_id="fake",
            engine_flavor="embedded",
            sdk_name="fake-sdk",
            sdk_version="1.0",
            compute={"total_cores": None},
            settings={"schema": "s"},
            native_query_handle="on_submit",
            cancellation="native",
        )

    def submit(self, sql, *, kind="query", tag=None, deadline=None):
        self.submitted.append((tag, sql))
        script = self.scripts.get(tag, self.default)
        if callable(script):
            script = script()
        if script.submit_error is not None:
            raise script.submit_error
        handle = FakeHandle(script)
        self.handles.append(handle)
        return handle

    def close(self):
        pass


def workload(*ids, kind="builtin"):
    return Workload(
        workload_id="w",
        kind=kind,
        queries=tuple(QuerySpec.from_sql(i, f"SELECT '{i}'") for i in ids),
        benchmark_id="bench" if kind == "builtin" else None,
        scale_factor=1,
    )


def run(session, wl, plan=None, **kwargs):
    return WorkloadRunner(session, wl, plan or RunPlan(), lakebench_version="test", **kwargs).run()


# --- T-02: lifecycle, native identity, drained and empty results --------------------------


def test_successful_attempt_drains_all_batches_and_closes_handle():
    events = []
    session = FakeSession()
    result = run(session, workload("q1"), observer=events.append)

    (attempt,) = result.attempts
    assert attempt.status == "succeeded"
    assert attempt.row_count == 3
    assert attempt.native_id == "nid"
    assert attempt.engine_timings_ns == {"execute_ns": 5, "queue_ns": None}
    assert attempt.client_duration_ns > 0
    assert attempt.cancel_outcome == "not_requested"
    assert attempt.validation.status == "unchecked"
    assert session.handles[0].closed
    assert result.outcome == "completed"
    assert [e.type for e in events] == [
        "run_started",
        "query_started",
        "native_handle",
        "attempt_completed",
        "run_completed",
    ]
    assert [e.seq for e in events] == [1, 2, 3, 4, 5]


def test_native_handle_event_arrives_before_results_are_consumed():
    seen = []
    session = FakeSession(default=Script(on_batch=lambda i: seen.append(("batch", i))))
    run(session, workload("q1"), observer=lambda e: seen.append(e.type))
    assert seen.index("native_handle") < seen.index(("batch", 0))


def test_empty_result_succeeds_with_zero_rows():
    result = run(FakeSession(default=Script(batches=())), workload("q1"))
    assert result.attempts[0].status == "succeeded"
    assert result.attempts[0].row_count == 0


@pytest.mark.parametrize(
    ("script", "status", "category"),
    [
        (Script(submit_error=ExecutionError("syntax error", category="engine", code="42000")), "failed", "engine"),
        (Script(batch_error=ValueError("decode failed")), "failed", "engine"),
        (Script(submit_error=ExecutionError("reset", category="connection")), "unknown", "connection"),
    ],
)
def test_errors_are_classified_and_later_queries_still_run(script, status, category):
    session = FakeSession(scripts={"q1": script})
    result = run(session, workload("q1", "q2"))
    first, second = result.attempts
    assert (first.status, first.error.category) == (status, category)
    assert second.status == "succeeded"
    assert result.outcome == "completed_with_failures"


def test_failed_attempts_are_retried_but_unknown_outcomes_are_never_resubmitted():
    calls = {"n": 0}

    def flaky():
        calls["n"] += 1
        return Script(submit_error=RuntimeError("boom")) if calls["n"] == 1 else Script()

    session = FakeSession(
        scripts={"q1": flaky, "q2": Script(submit_error=ExecutionError("lost", category="unknown", native_id="n2"))}
    )
    result = run(session, workload("q1", "q2"), RunPlan(max_attempts=3))

    assert [(a.query_id, a.attempt, a.status) for a in result.attempts] == [
        ("q1", 1, "failed"),
        ("q1", 2, "succeeded"),
        ("q2", 1, "unknown"),
    ]
    assert result.attempts[2].native_id == "n2"
    assert [tag for tag, _ in session.submitted].count("q2") == 1


def test_warmups_and_repetitions_have_distinct_flags_and_indices():
    result = run(FakeSession(), workload("q1", "q2"), RunPlan(warmup_runs=1, repetitions=2))
    assert [(a.phase, a.repetition, a.query_id) for a in result.attempts] == [
        ("warmup", 1, "q1"),
        ("warmup", 1, "q2"),
        ("measured", 1, "q1"),
        ("measured", 1, "q2"),
        ("measured", 2, "q1"),
        ("measured", 2, "q2"),
    ]
    assert [a.sequence for a in result.attempts] == [1, 2, 3, 4, 5, 6]
    assert len(result.measured) == 4


def test_shuffled_order_is_reproducible_from_the_seed():
    ids = [f"q{i}" for i in range(20)]
    order = lambda seed: [
        a.query_id for a in run(FakeSession(), workload(*ids), RunPlan(order="shuffled", seed=seed)).attempts
    ]  # noqa: E731
    assert order(7) == order(7)
    assert order(7) != ids


# --- T-03: cancellation, timeouts and races ---------------------------------------------


def test_cancellation_mid_query_cancels_natively_and_keeps_completed_attempts():
    token = CancellationToken()
    slow = Script(
        batches=((1,), (2,), (3,)), batch_delay=0.2, on_batch=lambda i: token.cancel("user stop") if i == 0 else None
    )
    session = FakeSession(scripts={"q2": slow})
    result = run(session, workload("q1", "q2", "q3"), cancellation=token)

    assert [a.status for a in result.attempts] == ["succeeded", "cancelled"]
    cancelled = result.attempts[1]
    assert cancelled.cancel_outcome == "confirmed"
    assert cancelled.native_id == "nid"
    assert result.outcome == "cancelled"
    assert result.cancel_reason == "user stop"
    assert result.not_attempted == ("measured:1:q3",)
    assert session.handles[1].closed


def test_cancel_before_start_submits_nothing():
    token = CancellationToken()
    token.cancel()
    session = FakeSession()
    result = run(session, workload("q1"), cancellation=token)
    assert session.submitted == []
    assert result.attempts == ()
    assert result.outcome == "cancelled"
    assert result.not_attempted == ("measured:1:q1",)


def test_query_that_finishes_before_cancel_takes_effect_stays_succeeded():
    token = CancellationToken()
    # Cancel arrives during the last batch, but the engine ignores it (unsupported) and completes.
    script = Script(batches=((1,), (2,)), cancel="unsupported", on_batch=lambda i: token.cancel() if i == 1 else None)
    result = run(FakeSession(default=script), workload("q1", "q2"), cancellation=token)
    first = result.attempts[0]
    assert first.status == "succeeded"
    assert first.row_count == 2
    assert result.outcome == "cancelled"
    assert result.not_attempted == ("measured:1:q2",)


def test_client_timeout_is_distinct_from_confirmed_termination():
    result = run(
        FakeSession(default=Script(batches=((1,), (2,)), batch_delay=0.5)),
        workload("q1"),
        RunPlan(query_timeout_s=0.1),
    )
    (attempt,) = result.attempts
    assert attempt.status == "timed_out"
    assert attempt.error.category == "timeout"
    assert attempt.cancel_outcome == "confirmed"
    assert attempt.client_duration_ns < 400_000_000


def test_timeout_without_native_cancel_records_unsupported_and_true_duration():
    script = Script(batches=((1,),), batch_delay=0.3, cancel="unsupported")
    result = run(FakeSession(default=script), workload("q1"), RunPlan(query_timeout_s=0.05))
    (attempt,) = result.attempts
    assert attempt.status == "succeeded"
    assert attempt.cancel_outcome == "unsupported"
    assert attempt.extensions["lakebench"]["deadline_exceeded"] is True
    assert attempt.client_duration_ns >= 250_000_000


def test_failing_cancel_call_records_unknown_outcome():
    script = Script(batches=((1,),), batch_delay=0.2, cancel="raises")
    result = run(FakeSession(default=script), workload("q1"), RunPlan(query_timeout_s=0.05))
    assert result.attempts[0].cancel_outcome == "unknown"


def test_session_is_usable_after_a_cancelled_attempt():
    session = FakeSession(scripts={"q1": Script(batches=((1,),), batch_delay=0.3)})
    run(session, workload("q1"), RunPlan(query_timeout_s=0.05))
    result = run(session, workload("q2"))
    assert result.attempts[0].status == "succeeded"


def test_no_watcher_threads_leak():
    before = {t.name for t in threading.enumerate()}
    token = CancellationToken()
    run(FakeSession(), workload("q1", "q2"), RunPlan(query_timeout_s=5), cancellation=token)
    time.sleep(0.1)
    leaked = [t for t in threading.enumerate() if t.name == "lakebench-cancel-watch" and t.name not in before]
    assert leaked == []


# --- T-04 / T-15: observers and sinks do not change timing, records survive failures ----


def test_slow_observer_outside_the_boundary_does_not_change_measured_latency():
    def slow(event):
        if event.type in ("query_started", "attempt_completed"):
            time.sleep(0.2)

    result = run(FakeSession(default=Script(native_id=None)), workload("q1"), observer=slow)
    assert result.attempts[0].client_duration_ns < 100_000_000
    assert result.attempts[0].observer_ns_in_boundary == 0


def test_in_boundary_native_handle_callback_cost_is_recorded():
    def slow(event):
        if event.type == "native_handle":
            time.sleep(0.05)

    attempt = run(FakeSession(), workload("q1"), observer=slow).attempts[0]
    assert attempt.observer_ns_in_boundary >= 40_000_000


def test_failing_observer_is_isolated_and_records_remain_available():
    def broken(event):
        if event.type == "attempt_completed":
            raise IOError("sink down")

    result = run(FakeSession(), workload("q1", "q2"), observer=broken)
    assert [a.status for a in result.attempts] == ["succeeded", "succeeded"]
    assert len(result.observer_errors) == 2
    assert result.outcome == "completed"


def test_raise_policy_stops_the_run_but_returns_completed_records():
    def broken(event):
        if event.type == "attempt_completed" and event.query_id == "q1":
            raise IOError("sink down")

    result = run(FakeSession(), workload("q1", "q2"), RunPlan(observer_policy="raise"), observer=broken)
    assert result.outcome == "failed"
    assert [a.query_id for a in result.attempts] == ["q1"]
    assert result.not_attempted == ("measured:1:q2",)


def test_incremental_sink_recovers_completed_records_after_a_later_failure():
    sink = []

    def persist(event):
        if event.type == "attempt_completed":
            sink.append(event.to_json())

    session = FakeSession(scripts={"q2": Script(submit_error=RuntimeError("engine crashed"))})
    run(session, workload("q1", "q2"), RunPlan(stop_on_error=True), observer=persist)

    recovered = [AttemptRecord.from_dict(json.loads(line)["payload"]) for line in sink]
    assert [(r.query_id, r.status) for r in recovered] == [("q1", "succeeded"), ("q2", "failed")]


# --- validation hook (LB-VAL-02) -------------------------------------------------------


def test_validator_sees_captured_rows_from_the_timed_run_after_the_boundary():
    seen = {}

    def validator(query, captured):
        seen["rows"] = captured.rows()
        seen["truncated"] = captured.truncated
        return ValidationInfo(method="caller_reference", status="passed", reference_id="r1")

    wl = Workload(
        workload_id="w",
        kind="custom",
        queries=(QuerySpec.from_sql("q1", "SELECT 1", reference=ReferenceSpec("r1")),),
    )
    session = FakeSession()
    result = run(session, wl, RunPlan(capture="bounded:2"), validator=validator)
    assert seen == {"rows": [(1,), (2,)], "truncated": True}
    assert len(session.submitted) == 1  # no second execution for validation
    assert result.attempts[0].validation.status == "passed"
    assert result.attempts[0].validation.duration_ns is not None


def test_arrow_batches_are_counted_and_captured():
    batch = pa.record_batch({"a": [1, 2, 3], "b": ["x", "y", "z"]})
    script = Script()
    script.batches = None

    class ArrowHandle(FakeHandle):
        def batches(self):
            yield batch

    session = FakeSession()
    session.submit = lambda sql, **kw: ArrowHandle(Script())
    captured = {}
    run(
        session,
        workload("q1"),
        RunPlan(capture="full"),
        validator=lambda q, c: captured.setdefault("rows", c.rows()) and ValidationInfo(),
    )
    assert captured["rows"] == [(1, "x"), (2, "y"), (3, "z")]


def test_validator_errors_and_secrets_are_redacted():
    session = FakeSession(scripts={"q2": Script(submit_error=RuntimeError("auth failed for token s3cr3t"))})

    def validator(query, captured):
        raise ValueError("cannot read reference with s3cr3t")

    result = run(session, workload("q1", "q2"), validator=validator, secrets=["s3cr3t"])
    assert result.attempts[0].validation.status == "validation_error"
    assert "s3cr3t" not in result.to_json()


# --- custom SQL workloads (LB-WORK-01/02, T-13) ----------------------------------------


def test_custom_workload_uses_the_same_execution_path_and_is_unchecked():
    wl = custom_sql_workload(
        [{"id": "pov_1", "sql": "SELECT 1", "dialect": "spark"}, {"id": "pov_2", "sql": "SELECT 2"}]
    )
    result = run(FakeSession(), wl)
    assert [a.workload_kind for a in result.attempts] == ["custom", "custom"]
    assert all(a.benchmark_id is None for a in result.attempts)
    assert all(a.validation.status == "unchecked" for a in result.attempts)
    assert result.attempts[0].native_id == "nid"


def test_custom_workload_reports_every_invalid_record_together():
    with pytest.raises(ValueError) as error:
        custom_sql_workload(
            [
                {"id": "a", "sql": "SELECT 1"},
                {"id": "a", "sql": "SELECT 2"},
                {"id": "", "sql": "SELECT 3"},
                {"id": "b", "sql": "  "},
                {"id": "c", "sql": "SELECT 4", "rewrite": True},
                "not a record",
            ]
        )
    message = str(error.value)
    for fragment in ("duplicate id 'a'", "record 3", "record 4 (b)", "record 5 (c)", "record 6"):
        assert fragment in message


def test_custom_workload_cannot_claim_a_canonical_benchmark():
    with pytest.raises(ValueError, match="canonical"):
        Workload(workload_id="w", kind="custom", queries=(QuerySpec.from_sql("q", "SELECT 1"),), benchmark_id="tpch")


@pytest.mark.parametrize(
    "kwargs",
    [{"repetitions": 0}, {"order": "shuffled"}, {"capture": "bounded:0"}, {"query_timeout_s": 0}, {"warmup_runs": -1}],
)
def test_invalid_run_plans_are_rejected(kwargs):
    with pytest.raises(ValueError):
        RunPlan(**kwargs)


# --- T-08: serialization ---------------------------------------------------------------


def test_attempt_records_round_trip_through_deterministic_json():
    result = run(FakeSession(), workload("q1"), RunPlan(warmup_runs=1))
    for attempt in result.attempts:
        text = attempt.to_json()
        assert text == dumps(json.loads(text))  # sorted keys, stable
        assert AttemptRecord.from_dict(json.loads(text)) == attempt
    payload = json.loads(result.to_json())
    assert payload["schema"] == "lakebench.run/1"
    assert payload["attempts"][0]["schema"] == "lakebench.attempt/1"
    assert payload["attempts"][0]["submitted_at"].endswith("Z")


def test_serialization_preserves_large_integers_and_rejects_non_finite_numbers():
    attempt = run(FakeSession(), workload("q1")).attempts[0]
    import dataclasses

    big = dataclasses.replace(attempt, row_count=2**60)
    assert json.loads(big.to_json())["row_count"] == str(2**60)
    assert AttemptRecord.from_dict(json.loads(big.to_json())).row_count == 2**60
    with pytest.raises(ValueError):
        dataclasses.replace(attempt, extensions={"x": {"v": float("nan")}}).to_json()
    with pytest.raises(ValueError):
        dataclasses.replace(attempt, submitted_at=datetime(2026, 1, 1)).to_json()


def test_unknown_schema_versions_are_rejected():
    data = json.loads(run(FakeSession(), workload("q1")).attempts[0].to_json())
    data["schema"] = "lakebench.attempt/99"
    with pytest.raises(ValueError):
        AttemptRecord.from_dict(data)


def test_run_result_is_a_frozen_value():
    result = run(FakeSession(), workload("q1"))
    assert isinstance(result, RunResult)
    with pytest.raises(Exception):
        result.outcome = "x"


# --- legacy compatibility ----------------------------------------------------------------


def test_legacy_mapping_keeps_one_row_per_measured_repetition():
    calls = {"n": 0}

    def flaky():
        calls["n"] += 1
        return Script(submit_error=RuntimeError("boom")) if calls["n"] == 1 else Script()

    session = FakeSession(scripts={"q1": flaky})
    result = run(session, workload("q1"), RunPlan(warmup_runs=1, max_attempts=2))
    rows = to_timer_results(result.attempts)
    assert len(rows) == 1
    phase, item, sub, start, duration_ms, iteration, success, message, telemetry, sql = rows[0]
    assert (phase, item, iteration, success, message) == ("Query", "q1", 1, True, "")
    assert start.tzinfo is None
    assert telemetry["query_id"] == "nid" and telemetry["row_count"] == "3"


def test_legacy_mapping_rejects_repetitions_beyond_tinyint():
    attempt = run(FakeSession(), workload("q1")).attempts[0]
    import dataclasses

    with pytest.raises(ValueError, match="TINYINT"):
        to_timer_results([dataclasses.replace(attempt, repetition=128)])


def test_legacy_engine_runs_through_the_adapter():
    class OldEngine:
        version = "unknown"
        catalog_name = "cat"
        schema_name = "sch"

        def __init__(self):
            self.calls = []

        def execute_sql_query(self, query, context_decorator=None):
            self.calls.append((query, context_decorator))
            return {"query_id": "q-77", "row_count": "12"}

        def get_total_cores(self):
            return None

        def get_compute_size(self):
            return "unknown"

    engine = OldEngine()
    session = open_session(engine)
    assert isinstance(session, LegacySessionAdapter)
    assert session.session_info.native_query_handle == "after_completion"
    assert session.session_info.settings == {"catalog": "cat", "schema": "sch"}
    assert session.session_info.engine_version is None

    token = CancellationToken()
    result = run(session, workload("q1"), RunPlan(query_timeout_s=10), cancellation=token)
    (attempt,) = result.attempts
    assert (attempt.status, attempt.native_id, attempt.row_count) == ("succeeded", "q-77", 12)
    assert attempt.extensions["engine"] == {"row_count": "12"}
    assert engine.calls == [("SELECT 'q1'", "q1")]


def test_legacy_adapter_rejects_session_settings():
    class OldEngine:
        def execute_sql_query(self, query, context_decorator=None):
            return None

    with pytest.raises(ExecutionError) as error:
        open_session(OldEngine(), {"x": "1"})
    assert error.value.category == "unsupported"


def test_records_use_utc_timestamps():
    attempt = run(FakeSession(), workload("q1")).attempts[0]
    assert attempt.submitted_at.tzinfo == timezone.utc


# --- regressions from code review ----------------------------------------------------------


def test_raise_policy_on_validation_event_still_records_the_attempt():
    def broken(event):
        if event.type == "validation_completed":
            raise IOError("sink down")

    result = run(
        FakeSession(),
        workload("q1", "q2"),
        RunPlan(observer_policy="raise"),
        observer=broken,
        validator=lambda q, c: ValidationInfo(method="row_count", status="passed"),
    )
    assert [a.query_id for a in result.attempts] == ["q1"]
    assert result.attempts[0].validation.status == "passed"
    assert result.not_attempted == ("measured:1:q2",)


class QuietCancelHandle(FakeHandle):
    """Ends the stream without raising after a confirmed cancel, as some SDKs do."""

    def batches(self):
        for rows in self.script.batches:
            time.sleep(self.script.batch_delay)
            if self.cancelled.is_set():
                return
            yield [(v,) for v in rows]


def test_confirmed_cancel_with_quietly_ended_stream_is_not_a_success():
    session = FakeSession()
    session.submit = lambda sql, **kw: QuietCancelHandle(Script(batches=((1,), (2,), (3,)), batch_delay=0.1))
    result = run(session, workload("q1"), RunPlan(query_timeout_s=0.05))
    (attempt,) = result.attempts
    assert attempt.status == "timed_out"
    assert attempt.cancel_outcome == "confirmed"
    assert result.outcome == "completed_with_failures"


def test_captured_rows_keep_duplicate_column_names_by_position():
    from lakebench.execution import CapturedResult

    batch = pa.RecordBatch.from_arrays([pa.array([1, 2]), pa.array([10, 20])], names=["id", "id"])
    assert CapturedResult(batches=[batch]).rows() == [(1, 10), (2, 20)]


def test_legacy_adapter_reports_unsupported_cancellation_on_deadline():
    class SlowEngine:
        def execute_sql_query(self, query, context_decorator=None):
            time.sleep(0.15)
            return {"row_count": "1"}

    result = run(open_session(SlowEngine()), workload("q1"), RunPlan(query_timeout_s=0.05))
    (attempt,) = result.attempts
    assert attempt.status == "succeeded"
    assert attempt.cancel_outcome == "unsupported"
    assert attempt.extensions["lakebench"]["deadline_exceeded"] is True


def test_engine_timings_are_read_before_the_handle_is_closed():
    class StrictHandle(FakeHandle):
        def engine_timings(self):
            if self.closed:
                raise RuntimeError("cursor closed")
            return {"execute_ns": 9}

    session = FakeSession()
    session.submit = lambda sql, **kw: StrictHandle(Script())
    assert run(session, workload("q1")).attempts[0].engine_timings_ns == {"execute_ns": 9}


def test_sink_failure_on_run_completed_does_not_hide_cancellation():
    token = CancellationToken()
    token.cancel()

    def broken(event):
        if event.type == "run_completed":
            raise IOError("sink down")

    result = run(FakeSession(), workload("q1"), RunPlan(observer_policy="raise"), observer=broken, cancellation=token)
    assert result.outcome == "cancelled"
    assert result.observer_errors


def test_cancel_watcher_does_not_add_wall_time_per_attempt():
    started = time.monotonic()
    run(
        FakeSession(default=Script(batches=())),
        workload(*[f"q{i}" for i in range(30)]),
        cancellation=CancellationToken(),
    )
    assert time.monotonic() - started < 0.5
