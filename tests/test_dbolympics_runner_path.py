"""dbOlympics through lakebench.execution with pinned-reference validation (tasks 4.6/6.2)."""

import pytest

from lakebench.benchmarks import DBOlympics
from lakebench.benchmarks.dbolympics import dbolympics as benchmark_module
from lakebench.benchmarks.dbolympics._check import reference_rows
from lakebench.benchmarks.dbolympics._resources import resource_bytes
from lakebench.engines import DuckDB
from lakebench.execution import CancellationToken, RunPlan
from tests.conftest import _uninitialized_engine


@pytest.fixture
def duck_engine():
    duckdb = pytest.importorskip("duckdb")
    engine = _uninitialized_engine(DuckDB)
    engine.duckdb = duckdb.connect()
    engine.duckdb.execute(resource_bytes("schema/ddl/duckdb.sql").decode())
    yield engine
    engine.duckdb.close()


def test_all_queries_run_on_the_empty_schema_through_the_runner(duck_engine):
    events = []
    benchmark = DBOlympics(duck_engine, "runner")
    benchmark.run(observer=events.append)

    result = benchmark.last_run_result
    assert result.outcome == "completed", [(a.query_id, a.error) for a in result.attempts if a.status != "succeeded"][
        :5
    ]
    assert len(result.attempts) == 409
    assert all(a.benchmark_id == "dbolympics" and a.snapshot == "through-2025-Q4" for a in result.attempts)
    assert all(a.session_settings.get("integer_division") in ("true", "True") for a in result.attempts)
    assert all(a.validation.status == "unchecked" for a in result.attempts)
    assert len(benchmark.results) == 409
    assert benchmark.results[0]["engine_properties"]["dbolympics_snapshot"] == "through-2025-Q4"
    # Session settings and engine metadata are restored afterwards.
    assert duck_engine.duckdb.execute("SELECT current_setting('integer_division')").fetchone() == (False,)
    assert "dbolympics_snapshot" not in duck_engine.extended_engine_metadata


def test_validation_compares_rows_captured_from_the_timed_run(duck_engine):
    benchmark = DBOlympics(duck_engine, "runner", query_list=["q001", "q002"], validate=True)
    benchmark.run(plan=RunPlan())

    attempts = benchmark.last_run_result.attempts
    assert all(a.capture_policy.startswith("bounded:") for a in attempts)
    for attempt in attempts:
        expected = reference_rows(1, attempt.query_id)
        # Empty tables: the result matches only if the SF1 reference is empty too.
        assert attempt.validation.method == "pinned_reference"
        assert attempt.validation.status == ("passed" if not expected else "wrong_result")
        assert attempt.validation.reference_id == f"dbolympics:seed42:sf1:{attempt.query_id}"
        assert attempt.status == "succeeded"  # correctness does not change execution status
    for row, attempt in zip(benchmark.results, attempts):
        assert row["success"] is (attempt.validation.status == "passed")


def test_reference_errors_become_validation_errors(duck_engine, monkeypatch):
    monkeypatch.setattr(
        benchmark_module, "reference_rows", lambda sf, name: (_ for _ in ()).throw(ValueError("bad zip"))
    )
    benchmark = DBOlympics(duck_engine, "runner", query_list=["q001"], validate=True)
    benchmark.run(plan=RunPlan())
    (attempt,) = benchmark.last_run_result.attempts
    assert attempt.status == "succeeded"
    assert attempt.validation.status == "validation_error"
    assert "bad zip" in attempt.validation.detail


def test_cancellation_stops_the_run(duck_engine):
    token = CancellationToken()
    token.cancel()
    benchmark = DBOlympics(duck_engine, "runner", query_list=["q001", "q002"])
    benchmark.run(cancellation=token)
    assert benchmark.last_run_result.outcome == "cancelled"
    assert benchmark.results == []
