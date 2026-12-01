"""Session adapters for e6data, DuckDB and Databricks SQL warehouse (tasks 4.3-4.5, T-02/T-03).

e6data and Databricks use fake cursors that mimic each connector's blocking/threading
behaviour; these are contract tests, not live qualification. DuckDB runs for real when
installed.
"""

import threading
import time
from unittest.mock import MagicMock

import pytest

from lakebench.engines.databricks_sql_warehouse import DatabricksSQLWarehouse, DatabricksSQLWarehouseSession
from lakebench.engines.e6data import E6Data, E6DataSession
from lakebench.execution import (
    CancellationToken,
    CancelOutcome,
    ExecutionError,
    RunPlan,
    SessionCapable,
    WorkloadRunner,
    custom_sql_workload,
    open_session,
)
from tests.conftest import _uninitialized_engine


def _run(session, *queries, plan=None, **kwargs):
    wl = custom_sql_workload([{"id": f"q{i}", "sql": sql} for i, sql in enumerate(queries, 1)])
    return WorkloadRunner(session, wl, plan or RunPlan(), lakebench_version="test", **kwargs).run()


# --- e6data ---------------------------------------------------------------------------------


class FakeE6Cursor:
    """Like e6data_grpc.Cursor: execute() sets _query_id after prepare, then blocks until done."""

    def __init__(self, exec_seconds=0.05, batches=((1, 2), (3,)), prepare_error=None, execute_error=None):
        self._query_id = None
        self.exec_seconds = exec_seconds
        self.batches = batches
        self.prepare_error = prepare_error
        self.execute_error = execute_error
        self.cancelled = threading.Event()
        self.cancel_ids = []
        self.closed = False

    def execute(self, sql):
        if self.prepare_error:
            raise self.prepare_error
        self._query_id = "e6-query-1"
        if self.cancelled.wait(self.exec_seconds):
            raise RuntimeError("Query cancelled")
        if self.execute_error:
            raise self.execute_error
        return self._query_id

    def fetchall_buffer(self):
        for batch in self.batches:
            yield [(v,) for v in batch]

    def cancel(self, query_id):
        self.cancel_ids.append(query_id)
        self.cancelled.set()

    def close(self):
        self.closed = True


def _e6_engine(cursor):
    engine = _uninitialized_engine(E6Data)
    engine.catalog_name = "cat"
    engine.schema_name = "sch"
    engine.total_cores = None
    engine.compute_size = None
    engine.extended_engine_metadata = {"connector_version": "2.3.15"}
    engine.connection = MagicMock()
    engine.connection.cursor.return_value = cursor
    return engine


def test_e6data_session_exposes_query_id_before_execution_finishes():
    cursor = FakeE6Cursor(exec_seconds=0.3)
    engine = _e6_engine(cursor)
    session = engine.open_session()
    assert isinstance(engine, SessionCapable)
    assert session.session_info.native_query_handle == "on_submit"
    assert session.session_info.settings == {"catalog": "cat", "schema": "sch"}

    started = time.monotonic()
    handle = session.submit("SELECT 1")
    assert handle.native_id == "e6-query-1"
    assert time.monotonic() - started < 0.2  # did not wait for execute()
    assert [len(b) for b in handle.batches()] == [2, 1]
    handle.close()
    assert cursor.closed
    engine.connection.cursor.assert_called_with(catalog_name="cat", db_name="sch")


def test_e6data_runs_through_the_runner_with_native_id_and_rows():
    events = []
    result = _run(_e6_engine(FakeE6Cursor()).open_session(), "SELECT 1", observer=events.append)
    (attempt,) = result.attempts
    assert (attempt.status, attempt.native_id, attempt.row_count) == ("succeeded", "e6-query-1", 3)
    assert attempt.engine_id == "e6data" and attempt.sdk_version == "2.3.15"
    assert "native_handle" in [e.type for e in events]


def test_e6data_deadline_cancels_the_running_query_by_id():
    cursor = FakeE6Cursor(exec_seconds=5)
    result = _run(_e6_engine(cursor).open_session(), "SELECT 1", plan=RunPlan(query_timeout_s=0.1))
    (attempt,) = result.attempts
    assert attempt.status == "timed_out"
    assert attempt.cancel_outcome == "requested"
    assert attempt.native_id == "e6-query-1"
    assert cursor.cancel_ids == ["e6-query-1"]
    assert attempt.client_duration_ns < 2_000_000_000
    assert cursor.closed


def test_e6data_caller_cancellation_during_execute():
    cursor = FakeE6Cursor(exec_seconds=5)
    token = CancellationToken()
    threading.Timer(0.1, token.cancel).start()
    result = _run(_e6_engine(cursor).open_session(), "SELECT 1", "SELECT 2", cancellation=token)
    assert [a.status for a in result.attempts] == ["cancelled"]
    assert result.outcome == "cancelled"


def test_e6data_prepare_error_is_a_failed_submit_and_closes_the_cursor():
    cursor = FakeE6Cursor(prepare_error=RuntimeError("Syntax error at line 1"))
    result = _run(_e6_engine(cursor).open_session(), "SELEC 1")
    (attempt,) = result.attempts
    assert attempt.status == "failed"
    assert attempt.native_id is None
    assert "Syntax error" in attempt.error.detail
    assert cursor.closed


def test_e6data_grpc_unavailable_is_an_unknown_outcome():
    class Unavailable(Exception):
        def code(self):
            return type("Code", (), {"name": "UNAVAILABLE"})()

        def details(self):
            return "connection reset"

    cursor = FakeE6Cursor(execute_error=Unavailable())
    result = _run(_e6_engine(cursor).open_session(), "SELECT 1", plan=RunPlan(max_attempts=3))
    assert [(a.status, a.native_id) for a in result.attempts] == [("unknown", "e6-query-1")]
    assert result.attempts[0].error.category == "connection"


def test_e6data_session_rejects_settings():
    with pytest.raises(ExecutionError):
        _e6_engine(FakeE6Cursor()).open_session({"x": "1"})


# --- Databricks SQL warehouse ---------------------------------------------------------------


class FakeArrowTable:
    def __init__(self, n):
        self.num_rows = n

    def __len__(self):
        return self.num_rows


class FakeDbsqlCursor:
    """Like databricks.sql Cursor: query_id is published before execute() blocks."""

    def __init__(self, exec_seconds=0.05, tables=(2, 1), description=(("c", "int"),)):
        self.query_id = None
        self.exec_seconds = exec_seconds
        self.tables = list(tables)
        self.description = description
        self.cancelled = threading.Event()
        self.closed = False

    def execute(self, sql):
        self.query_id = "01f0-dbsql"
        if self.cancelled.wait(self.exec_seconds):
            raise RuntimeError("Operation canceled")

    def fetchmany_arrow(self, size):
        return FakeArrowTable(self.tables.pop(0) if self.tables else 0)

    def cancel(self):
        self.cancelled.set()

    def close(self):
        self.closed = True


def _dbsql_engine(cursors):
    engine = DatabricksSQLWarehouse.__new__(DatabricksSQLWarehouse)
    engine.catalog_name = "main"
    engine.schema_name = "tpch"
    engine.version = "2025.40"
    engine.warehouse_id = "wh1"
    engine.warehouse_size = "Small"
    engine.warehouse_type = "PRO"
    engine.serverless = True
    engine.connection = MagicMock()
    engine.connection.cursor.side_effect = list(cursors)
    engine.statements = []
    engine.execute_sql_statement = lambda statement, context_decorator=None: engine.statements.append(statement)
    return engine


def test_dbsql_session_streams_arrow_and_reports_statement_id():
    cursor = FakeDbsqlCursor()
    session = _dbsql_engine([cursor]).open_session()
    info = session.session_info
    assert info.native_query_handle == "on_submit"
    assert info.compute["warehouse_size"] == "Small"
    result = _run(session, "SELECT 1")
    (attempt,) = result.attempts
    assert (attempt.status, attempt.native_id, attempt.row_count) == ("succeeded", "01f0-dbsql", 3)
    assert cursor.closed


def test_dbsql_deadline_cancels_running_statement():
    cursor = FakeDbsqlCursor(exec_seconds=5)
    result = _run(_dbsql_engine([cursor]).open_session(), "SELECT 1", plan=RunPlan(query_timeout_s=0.1))
    (attempt,) = result.attempts
    assert (attempt.status, attempt.cancel_outcome, attempt.native_id) == ("timed_out", "requested", "01f0-dbsql")


class _OneRowFrame:
    """Minimal stand-in for the pandas frame returned by `execute_sql_query(return_data=True)`."""

    def __init__(self, row):
        self._row = row

    @property
    def iloc(self):
        return self

    def __getitem__(self, index):
        return self._row[index[1]]


def test_dbsql_session_settings_restore_previous_values():
    engine = _dbsql_engine([])
    engine.result_caching_enabled = False
    previous = {"use_cached_result": "false", "ansi_mode": None}

    def read(statement, return_data=False):
        name = statement.split()[1]
        if previous[name] is None:
            raise RuntimeError("not set")
        return _OneRowFrame([name, previous[name]])

    engine.execute_sql_query = read
    session = engine.open_session({"use_cached_result": "true", "ansi_mode": "true"})
    assert session.session_info.settings["use_cached_result"] == "true"
    session.close()
    assert engine.statements == [
        "SET use_cached_result = true",
        "SET ansi_mode = true",
        "RESET ansi_mode",
        "SET use_cached_result = false",
    ]


def test_dbsql_session_records_engine_result_caching_state():
    engine = _dbsql_engine([])
    engine.result_caching_enabled = False
    assert engine.open_session().session_info.settings["use_cached_result"] == "false"


@pytest.mark.parametrize("value", ["'false'", "a b", "x;DROP"])
def test_dbsql_session_rejects_values_that_would_be_stored_literally(value):
    with pytest.raises(ExecutionError):
        _dbsql_engine([]).open_session({"use_cached_result": value})


def test_dbsql_session_rejects_injected_setting_names():
    with pytest.raises(ExecutionError):
        _dbsql_engine([]).open_session({"x; DROP TABLE t": "1"})


# --- regressions from code review -------------------------------------------------------------


class NoIdDbsqlCursor(FakeDbsqlCursor):
    """A backend that publishes no ID before execute() returns (e.g. the kernel backend)."""

    def execute(self, sql):
        if self.cancelled.wait(self.exec_seconds):
            raise RuntimeError("Operation canceled")
        self.query_id = "late-id"


def test_submit_returns_without_an_early_id_and_cancel_still_works():
    cursor = NoIdDbsqlCursor(exec_seconds=5)
    started = time.monotonic()
    result = _run(_dbsql_engine([cursor]).open_session(), "SELECT 1", plan=RunPlan(query_timeout_s=0.2))
    (attempt,) = result.attempts
    assert attempt.status == "timed_out"
    assert attempt.cancel_outcome == "requested"
    assert time.monotonic() - started < 2


def test_dbsql_never_uses_the_cursor_repr_as_an_id():
    class ReturnsSelf(NoIdDbsqlCursor):
        def execute(self, sql):
            return self

    attempt = _run(_dbsql_engine([ReturnsSelf(tables=(1,))]).open_session(), "SELECT 1").attempts[0]
    assert attempt.status == "succeeded"
    assert attempt.native_id is None


def test_e6data_cancel_targets_the_live_query_id_after_re_prepare():
    class Reprepares(FakeE6Cursor):
        def execute(self, sql):
            self._query_id = "first"
            time.sleep(0.05)
            self._query_id = "second"  # connector re_auth retried prepare
            if self.cancelled.wait(5):
                raise RuntimeError("Query cancelled")

    cursor = Reprepares()
    result = _run(_e6_engine(cursor).open_session(), "SELECT 1", plan=RunPlan(query_timeout_s=0.3))
    assert cursor.cancel_ids == ["second"]
    assert result.attempts[0].native_id == "second"


def test_closing_an_unconsumed_handle_cancels_the_running_query():
    cursor = FakeE6Cursor(exec_seconds=5)
    handle = _e6_engine(cursor).open_session().submit("SELECT 1")
    started = time.monotonic()
    handle.close()
    assert cursor.cancel_ids == ["e6-query-1"]
    assert cursor.closed
    assert time.monotonic() - started < 2


def test_e6data_error_keeps_original_exception_type():
    cursor = FakeE6Cursor(execute_error=ValueError("bad decode"))
    attempt = _run(_e6_engine(cursor).open_session(), "SELECT 1").attempts[0]
    assert attempt.error.code == "ValueError"


# --- cancel before the native ID exists (PR #16 review) --------------------------------------


class LateIdSdk:
    """Fake SDK: publishes its query ID only after `id_after_s`, then runs until cancelled."""

    def __init__(self, id_after_s, exec_seconds=5.0, never_id=False):
        self.id_after_s = id_after_s
        self.exec_seconds = exec_seconds
        self.never_id = never_id
        self.query_id = None
        self.cancelled = threading.Event()
        self.cancel_ids = []
        self.closed = False

    def execute(self):
        time.sleep(self.id_after_s)
        if not self.never_id:
            self.query_id = "late-1"
        if self.cancelled.wait(self.exec_seconds):
            raise RuntimeError("cancelled by server")

    def fetch(self):
        yield [(1,)]

    def cancel(self, native_id):
        self.cancel_ids.append(native_id)
        self.cancelled.set()

    def handle(self, **kwargs):
        from lakebench.execution.threaded import ThreadedExecuteHandle

        return ThreadedExecuteHandle(
            execute=self.execute,
            read_native_id=lambda: self.query_id,
            fetch=self.fetch,
            cancel=self.cancel,
            close=lambda: setattr(self, "closed", True),
            id_wait_s=0.01,
            **kwargs,
        )


def test_cancel_before_the_id_waits_for_it_and_sends_it():
    sdk = LateIdSdk(id_after_s=0.3)
    handle = sdk.handle()
    assert handle.native_id is None
    assert handle.cancel() == CancelOutcome.REQUESTED
    assert sdk.cancel_ids == ["late-1"]
    with pytest.raises(RuntimeError, match="cancelled by server"):
        list(handle.batches())
    handle.close()


def test_pending_cancel_is_sent_by_batches_when_the_id_appears_late():
    sdk = LateIdSdk(id_after_s=0.4)
    handle = sdk.handle(cancel_id_wait_s=0.05)
    assert handle.cancel() == CancelOutcome.UNKNOWN  # not sent yet, so not "requested"
    assert sdk.cancel_ids == []
    started = time.monotonic()
    with pytest.raises(RuntimeError, match="cancelled by server"):
        list(handle.batches())  # delivers the pending cancel as soon as the ID exists
    assert sdk.cancel_ids == ["late-1"]
    assert time.monotonic() - started < 2
    handle.close()


def test_undeliverable_cancel_stops_batches_and_stays_unknown():
    sdk = LateIdSdk(id_after_s=0, exec_seconds=0.1, never_id=True)
    handle = sdk.handle(cancel_id_wait_s=0.01)
    assert handle.cancel() == CancelOutcome.UNKNOWN
    with pytest.raises(ExecutionError, match="before the engine assigned a query ID"):
        list(handle.batches())
    assert sdk.cancel_ids == []
    handle.close()


def test_cancel_callable_may_report_its_own_outcome():
    sdk = LateIdSdk(id_after_s=0)
    sdk.cancel = lambda native_id: CancelOutcome.ALREADY_COMPLETED
    handle = sdk.handle()
    handle._done.wait(0.1)
    assert handle.cancel() == CancelOutcome.ALREADY_COMPLETED


def test_runner_deadline_before_the_id_still_cancels_e6data():
    class SlowPrepare(FakeE6Cursor):
        def execute(self, sql):
            time.sleep(1.2)  # prepare takes longer than the submit ID wait and the deadline
            return super().execute(sql)

    cursor = SlowPrepare(exec_seconds=10)
    started = time.monotonic()
    result = _run(_e6_engine(cursor).open_session(), "SELECT 1", plan=RunPlan(query_timeout_s=0.2))
    (attempt,) = result.attempts
    assert (attempt.status, attempt.cancel_outcome) == ("timed_out", "requested")
    assert cursor.cancel_ids == ["e6-query-1"]
    assert attempt.native_id == "e6-query-1"
    assert time.monotonic() - started < 4
