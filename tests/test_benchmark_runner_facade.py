"""benchmark.run(mode, observer=..., cancellation=..., plan=...) on the execution runner (task 4.6, T-13)."""

import sys
from types import SimpleNamespace

import pytest

from lakebench.benchmarks import TPCH
from lakebench.engines import E6Data
from lakebench.engines import e6data as engine_module
from lakebench.execution import CancellationToken, RunPlan


class FakeCursor:
    """Works for both the legacy engine path and the native e6data session."""

    def __init__(self, fail_on=None):
        self._query_id = None
        self.fail_on = fail_on
        self.executed = []

    def execute(self, sql):
        self.executed.append(sql)
        self._query_id = f"qid-{len(self.executed)}"
        if self.fail_on and self.fail_on in sql:
            raise RuntimeError("engine rejected query")
        return self._query_id

    def fetchall_buffer(self):
        yield [(1,), (2,)]

    def cancel(self, query_id):
        pass

    def close(self):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


class FakeConnection:
    def __init__(self, **kwargs):
        self.cursors = []
        self.fail_on = None

    def cursor(self, **kwargs):
        cursor = FakeCursor(self.fail_on)
        self.cursors.append(cursor)
        return cursor

    def close(self):
        pass


@pytest.fixture
def engine(monkeypatch):
    monkeypatch.setitem(sys.modules, "e6data_python_connector", SimpleNamespace(Connection=FakeConnection))
    monkeypatch.setattr(E6Data, "verify_dependencies", classmethod(lambda cls: None))
    monkeypatch.setattr(engine_module, "version", lambda package: "2.3.15")
    return E6Data(host="h", username="u", password="secret-token", catalog_name="benchmark_catalog", schema_name="tpch")


def _benchmark(engine, queries=("q1", "q6")):
    return TPCH(engine=engine, scenario_name="facade", query_list=list(queries), scale_factor=1000)


def test_observer_receives_events_and_results_keep_the_legacy_shape(engine):
    events = []
    benchmark = _benchmark(engine)
    benchmark.run(mode="query", observer=events.append)

    result = benchmark.last_run_result
    assert result.outcome == "completed"
    assert [a.query_id for a in result.attempts] == ["q1", "q6"]
    assert all(a.benchmark_id == "tpch" and a.workload_kind == "builtin" for a in result.attempts)
    assert all(a.native_id and a.native_id.startswith("qid-") for a in result.attempts)
    assert all(a.row_count == 2 for a in result.attempts)
    assert result.attempts[0].source_sql_hash != result.attempts[0].rendered_sql_hash
    assert {"run_started", "attempt_completed", "run_completed"} <= {e.type for e in events}
    assert result.run_id == benchmark.header_detail_dict["run_id"]

    assert [r["test_item"] for r in benchmark.results] == ["q1", "q6"]
    row = benchmark.results[0]
    assert row["success"] is True and row["iteration"] == 1
    assert row["execution_telemetry"]["row_count"] == "2"
    assert "benchmark_catalog.tpch.lineitem" in row["sql_text"]
    assert "secret-token" not in result.to_json()


def test_plan_warmups_and_repetitions(engine):
    benchmark = _benchmark(engine, ["q6"])
    benchmark.run(mode="query", plan=RunPlan(warmup_runs=1, repetitions=2))
    assert [(a.phase, a.repetition) for a in benchmark.last_run_result.attempts] == [
        ("warmup", 1),
        ("measured", 1),
        ("measured", 2),
    ]
    assert [r["iteration"] for r in benchmark.results] == [1, 2]


def test_power_test_uses_the_runner_too(engine):
    benchmark = _benchmark(engine, ["q6"])
    benchmark.run(mode="power_test", plan=RunPlan())
    assert benchmark.last_run_result.workload["workload_id"] == "tpch:power_test"
    assert benchmark.results[0]["mode"] == "power_test"


def test_pre_cancelled_token_runs_nothing(engine):
    token = CancellationToken()
    token.cancel("stop")
    benchmark = _benchmark(engine)
    benchmark.run(mode="query", cancellation=token)
    assert benchmark.last_run_result.outcome == "cancelled"
    assert benchmark.results == []
    assert engine.connection.cursors == []


def test_engine_failures_are_attempt_failures(engine):
    engine.connection.fail_on = "lineitem"
    benchmark = _benchmark(engine, ["q6"])
    benchmark.run(mode="query", plan=RunPlan())
    (attempt,) = benchmark.last_run_result.attempts
    assert attempt.status == "failed"
    assert benchmark.results[0]["success"] is False
    assert "engine rejected query" in benchmark.results[0]["error_message"]


def test_render_failures_are_recorded_not_dropped(engine, monkeypatch):
    benchmark = _benchmark(engine)
    original = benchmark._return_query_definition

    def render(name):
        if name == "q1":
            raise ValueError("unsupported construct")
        return original(name)

    monkeypatch.setattr(benchmark, "_return_query_definition", render)
    benchmark.run(mode="query", plan=RunPlan(max_attempts=3))
    first, second = benchmark.last_run_result.attempts
    assert (first.query_id, first.status, first.error.category) == ("q1", "failed", "unsupported")
    assert first.client_duration_ns is None
    assert second.status == "succeeded"
    assert len(engine.connection.cursors) == 1  # q1 was never submitted or retried


def test_without_runner_options_the_legacy_path_is_unchanged(engine):
    benchmark = _benchmark(engine, ["q6"])
    benchmark.run(mode="query")
    assert not hasattr(benchmark, "last_run_result")
    assert benchmark.results[0]["success"] is True


# --- regressions from code review -------------------------------------------------------------


def test_repeated_and_empty_query_lists_match_the_legacy_path(engine):
    benchmark = _benchmark(engine, ["q6", "q6"])
    benchmark.run(mode="query", plan=RunPlan())
    assert [a.query_id for a in benchmark.last_run_result.attempts] == ["q6", "q6#2"]
    assert [r["test_item"] for r in benchmark.results] == ["q6", "q6"]

    empty = _benchmark(engine, ["q6"])
    empty.query_list = []
    empty.run(mode="query", plan=RunPlan())
    assert empty.results == []


def test_session_settings_need_a_native_session(engine):
    benchmark = _benchmark(engine, ["q6"])
    with pytest.raises(Exception, match="session settings"):
        benchmark.run(mode="query", session_settings={"x": "1"})
    assert engine.connection.cursors == []


def test_engines_with_custom_implementations_fail_before_any_phase(engine, monkeypatch):
    benchmark = _benchmark(engine, ["q6"])
    benchmark.benchmark_impl = object()
    loads = []
    monkeypatch.setattr(benchmark, "_run_load_test", lambda: loads.append(1))
    with pytest.raises(NotImplementedError):
        benchmark.run(mode="power_test", observer=lambda e: None)
    assert loads == []


def test_cancelled_token_skips_the_load_phase(engine, monkeypatch):
    benchmark = _benchmark(engine, ["q6"])
    monkeypatch.setattr(type(engine), "SUPPORTS_LOAD", True)
    loads = []
    monkeypatch.setattr(benchmark, "_run_load_test", lambda: loads.append(1))
    token = CancellationToken()
    token.cancel()
    benchmark.run(mode="load_and_query", cancellation=token)
    assert loads == []
    assert benchmark.last_run_result.outcome == "cancelled"


def test_source_provenance_uses_canonical_text_and_dialect(engine):
    benchmark = _benchmark(engine, ["q6"])
    benchmark.run(mode="query", plan=RunPlan())
    (attempt,) = benchmark.last_run_result.attempts
    assert attempt.source_sql_hash and attempt.source_sql_hash != attempt.rendered_sql_hash


def test_runner_options_do_not_leak_into_later_direct_calls(engine):
    token = CancellationToken()
    benchmark = _benchmark(engine, ["q6"])
    benchmark.run(mode="query", cancellation=token)
    token.cancel()
    benchmark._run_query_test()
    assert benchmark.results[-1]["success"] is True
    assert len(benchmark.results) == 2


def test_unrenderable_queries_emit_no_query_started_event(engine, monkeypatch):
    benchmark = _benchmark(engine, ["q1"])
    monkeypatch.setattr(benchmark, "_return_query_definition", lambda name: (_ for _ in ()).throw(ValueError("x")))
    events = []
    benchmark.run(mode="query", observer=events.append)
    assert "query_started" not in [e.type for e in events]
    assert "client_duration_ns" not in benchmark.results[0]["execution_telemetry"]
