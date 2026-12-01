"""DuckDB session adapter against a real in-process DuckDB (task 4.4, T-02/T-03)."""

import pytest

from lakebench.execution import RunPlan, WorkloadRunner, custom_sql_workload, open_session


def _run(session, *queries, plan=None):
    wl = custom_sql_workload([{"id": f"q{i}", "sql": sql} for i, sql in enumerate(queries, 1)])
    return WorkloadRunner(session, wl, plan or RunPlan(), lakebench_version="test").run()


duckdb = pytest.importorskip("duckdb")


@pytest.fixture
def duck_engine():
    from lakebench.engines.duckdb import DuckDB

    engine = DuckDB.__new__(DuckDB)
    engine.duckdb = duckdb.connect()
    return engine


def test_duckdb_session_streams_and_has_no_native_id(duck_engine):
    session = duck_engine.open_session()
    result = _run(session, "SELECT range AS r FROM range(100000)", plan=RunPlan(capture="bounded:3"))
    (attempt,) = result.attempts
    assert (attempt.status, attempt.row_count, attempt.native_id) == ("succeeded", 100000, None)
    assert session.session_info.native_query_handle == "none"
    assert session.session_info.settings["threads"]


def test_duckdb_deadline_interrupts_a_long_query(duck_engine):
    session = duck_engine.open_session()
    result = _run(session, "SELECT count(*) FROM range(100000000000)", plan=RunPlan(query_timeout_s=0.2))
    (attempt,) = result.attempts
    assert attempt.status == "timed_out"
    assert attempt.client_duration_ns < 5_000_000_000
    # The connection stays usable afterwards (T-03).
    assert _run(session, "SELECT 1").attempts[0].status == "succeeded"


def test_duckdb_session_restores_settings_on_close(duck_engine):
    con = duck_engine.duckdb
    before = con.execute("SELECT current_setting('threads'), current_setting('integer_division')").fetchone()
    session = duck_engine.open_session({"threads": "1", "integer_division": "true"})
    assert _run(session, "SELECT 7 // 2 AS x", plan=RunPlan(capture="full")).attempts[0].status == "succeeded"
    assert session.session_info.settings["threads"] == "1"
    session.close()
    assert con.execute("SELECT current_setting('threads'), current_setting('integer_division')").fetchone() == before


def test_duckdb_invalid_setting_restores_already_applied_ones(duck_engine):
    con = duck_engine.duckdb
    before = con.execute("SELECT current_setting('threads')").fetchone()
    with pytest.raises(Exception):
        duck_engine.open_session({"threads": "1", "no_such_setting_xyz": "1"})
    assert con.execute("SELECT current_setting('threads')").fetchone() == before


def test_duckdb_sql_error_is_failed_and_session_remains_usable(duck_engine):
    session = open_session(duck_engine)
    result = _run(session, "SELECT * FROM missing_table", "SELECT 1")
    assert [a.status for a in result.attempts] == ["failed", "succeeded"]


def test_duckdb_cancel_before_start_is_enforced(duck_engine):
    handle = duck_engine.open_session().submit("SELECT 1")
    assert handle.cancel().value == "requested"
    with pytest.raises(Exception, match="cancelled"):
        list(handle.batches())


def test_duckdb_cancel_after_completion_does_not_interrupt(duck_engine):
    handle = duck_engine.open_session().submit("SELECT 1")
    assert sum(len(b) for b in handle.batches()) == 1
    assert handle.cancel().value == "already_completed"
    assert duck_engine.duckdb.execute("SELECT 2").fetchone() == (2,)


def test_duckdb_accepts_mixed_case_setting_names(duck_engine):
    session = duck_engine.open_session({"TimeZone": "UTC"})
    session.close()
