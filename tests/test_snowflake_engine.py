"""Snowflake engine contract tests (T-02/T-03) with a fake `snowflake.connector`.

There is no Snowflake account behind these tests. The fakes follow the public API of
snowflake-connector-python 4.8.0 (the pinned version) as read from its source:
`Cursor.execute_async()` returns ``{"queryId": ...}`` once the statement is accepted,
`Connection.get_query_status()` returns a `QueryStatus`, `Cursor.query_result(qid)` loads
the finished query's result, and `fetch_arrow_batches()` raises `NotSupportedError` for
non-Arrow results. The server side (query lifetimes, `SYSTEM$CANCEL_QUERY` answers) is
simulated. Tests against the real connector classes (no network) are at the end and are
skipped when the connector is not installed.
"""

import importlib.machinery
import subprocess
import sys
import threading
import time
import types
from decimal import Decimal
from enum import Enum

import pyarrow as pa
import pytest

from lakebench.benchmarks import TPCDS, TPCH, ClickBench
from lakebench.engines.snowflake import (
    Snowflake,
    SnowflakeSession,
    _StatusPoll,
    cancel_outcome_from_answer,
    classify_snowflake_error,
)
from lakebench.execution import (
    CancellationToken,
    CancelOutcome,
    ExecutionError,
    RunPlan,
    SessionCapable,
    WorkloadRunner,
    custom_sql_workload,
)
from tests.conftest import _uninitialized_engine

# --- fake connector -------------------------------------------------------------------------


class QueryStatus(Enum):  # snowflake.connector.constants.QueryStatus
    RUNNING = 0
    ABORTING = 1
    SUCCESS = 2
    FAILED_WITH_ERROR = 3
    ABORTED = 4
    QUEUED = 5
    FAILED_WITH_INCIDENT = 6
    DISCONNECTED = 7
    RESUMING_WAREHOUSE = 8
    QUEUED_REPARING_WAREHOUSE = 9
    RESTARTED = 10
    BLOCKED = 11
    NO_DATA = 12


class Error(Exception):  # snowflake.connector.errors.Error
    def __init__(self, msg="", errno=-1, sqlstate=None, sfqid=None):
        super().__init__(msg)
        self.msg = msg
        self.errno = errno
        self.sqlstate = sqlstate
        self.sfqid = sfqid


class DatabaseError(Error):
    pass


class ProgrammingError(DatabaseError):
    pass


class OperationalError(DatabaseError):
    pass


class NotSupportedError(DatabaseError):
    pass


class InterfaceError(Error):
    pass


class ForbiddenError(Error):
    pass


class ServiceUnavailableError(Error):
    pass


DEFAULT_TABLE = pa.table(
    {
        "n": pa.array([Decimal("1.10"), None, Decimal("123456789012345678901234.56")], pa.decimal128(38, 2)),
        "s": pa.array(["a", None, "c"]),
    }
)


class Plan:
    def __init__(
        self,
        seconds=0.02,
        tables=(DEFAULT_TABLE,),
        rows=None,
        final="SUCCESS",
        error=None,
        submit_error=None,
        submit_delay=0.0,
        status_error=None,
        no_data=False,
        status_delay=0.0,
    ):
        self.seconds = seconds
        self.tables = list(tables)
        self.rows = rows  # a non-Arrow (JSON) result when set
        self.final = final
        self.error = error
        self.submit_error = submit_error
        self.submit_delay = submit_delay
        self.status_error = status_error
        self.no_data = no_data
        self.status_delay = status_delay  # a status request that hangs (slow network)


class Query:
    def __init__(self, qid, sql, plan, params):
        self.qid = qid
        self.sql = sql
        self.plan = plan
        self.params = params
        self.started = time.monotonic()
        self.cancelled = False


class FakeServer:
    def __init__(self):
        self.lock = threading.Lock()
        self.plans = {}
        self.queries = {}
        self.cancels = []
        self.status_calls = 0
        self.cancel_error = None
        self.cancel_hang = 0.0
        self.cache_value = None  # SHOW PARAMETERS answer; None = the requested value
        self.context = ["BENCH_WH", "BENCH_DB", "TPCH", "BENCH_ROLE", "9.40.1"]
        self.warehouses = [("BENCH_WH", "STARTED", "STANDARD", "X-Small", 1, 2, "STANDARD")]
        self.probe_error = None
        self.arrow_error = None  # raised by fetch_arrow_batches (connector without Arrow support)
        self._counter = 0

    def plan(self, sql, **kwargs):
        self.plans[sql] = Plan(**kwargs)

    def submit(self, sql, params=None):
        plan = self.plans.get(sql, Plan())
        if plan.submit_delay:
            time.sleep(plan.submit_delay)
        if plan.submit_error is not None:
            raise plan.submit_error
        with self.lock:
            self._counter += 1
            qid = f"01b2c3d4-0000-4000-8000-{self._counter:012d}"
            self.queries[qid] = Query(qid, sql, plan, dict(params or {}))
        return qid

    def status(self, qid):
        with self.lock:
            self.status_calls += 1
            query = self.queries.get(qid)
        if query is None:
            return QueryStatus.NO_DATA
        if query.plan.status_error is not None:
            raise query.plan.status_error
        if query.plan.status_delay:
            time.sleep(query.plan.status_delay)
        if query.cancelled:
            return QueryStatus.ABORTED
        if query.plan.no_data:
            return QueryStatus.NO_DATA
        if time.monotonic() - query.started < query.plan.seconds:
            return QueryStatus.RUNNING
        return QueryStatus[query.plan.final]

    def cancel(self, qid):
        self.cancels.append(qid)
        if self.cancel_hang:
            time.sleep(self.cancel_hang)
        if self.cancel_error is not None:
            raise self.cancel_error
        if self.status(qid) == QueryStatus.RUNNING:
            self.queries[qid].cancelled = True
            return f"query [{qid}] terminated."
        return "Identified SQL statement is not currently executing."


class FakeCursor:
    def __init__(self, connection):
        self.connection = connection
        self.server = connection.server
        self.sfqid = None
        self.description = None
        self.closed = False
        self._tables = None
        self._rows = []
        self.async_kwargs = None

    # -- execution --
    def execute(self, sql, **kwargs):
        if self.server.probe_error is not None and sql.startswith(("SELECT CURRENT_", "SHOW PARAMETERS")):
            raise self.server.probe_error
        if sql.startswith("SELECT CURRENT_WAREHOUSE()"):
            self._set_rows([("w",), ("d",), ("s",), ("r",), ("v",)], [tuple(self.server.context)])
        elif sql.startswith("SHOW PARAMETERS LIKE 'USE_CACHED_RESULT'"):
            value = self.server.cache_value or self.connection.kwargs["session_parameters"]["USE_CACHED_RESULT"]
            self._set_rows(
                [("key",), ("value",), ("default",), ("level",)],
                [("USE_CACHED_RESULT", value.lower(), "true", "SESSION")],
            )
        elif sql.startswith("SHOW WAREHOUSES LIKE"):
            columns = ["name", "state", "type", "size", "min_cluster_count", "max_cluster_count", "scaling_policy"]
            self._set_rows([(c,) for c in columns], list(self.server.warehouses))
        elif sql.startswith("SELECT SYSTEM$CANCEL_QUERY('"):
            qid = sql.split("'")[1]
            self._set_rows([("SYSTEM$CANCEL_QUERY",)], [(self.server.cancel(qid),)])
        else:
            qid = self.server.submit(sql)
            while self.server.status(qid) == QueryStatus.RUNNING:
                time.sleep(0.005)
            self.connection.get_query_status_throw_if_error(qid)
            self.sfqid = qid
            self._load(qid)
        return self

    def execute_async(self, sql, _statement_params=None):
        self.async_kwargs = {"_statement_params": _statement_params}
        qid = self.server.submit(sql, _statement_params)
        self.sfqid = qid
        return {"queryId": qid}

    def query_result(self, qid):
        self.sfqid = qid
        self._load(qid)
        return self

    def _load(self, qid):
        plan = self.server.queries[qid].plan
        if plan.rows is not None:
            self._tables = None
            self._set_rows([("c",)], plan.rows)
        else:
            self._tables = list(plan.tables)
            self.description = [(name,) for name in plan.tables[0].column_names] if plan.tables else []
            self._rows = [tuple(r.values()) for t in plan.tables for r in t.to_pylist()]

    def _set_rows(self, description, rows):
        self.description = description
        self._rows = list(rows)

    # -- fetching --
    def fetch_arrow_batches(self):
        if self.server.arrow_error is not None:
            raise self.server.arrow_error
        if self._tables is None:
            raise NotSupportedError("result is not in Arrow format")
        return iter(self._tables)

    def fetchmany(self, size):
        batch, self._rows = self._rows[:size], self._rows[size:]
        return batch

    def fetchone(self):
        return self._rows.pop(0) if self._rows else None

    def fetchall(self):
        rows, self._rows = self._rows, []
        return rows

    def close(self):
        self.closed = True


class FakeConnection:
    def __init__(self, server, **kwargs):
        self.server = server
        self.kwargs = kwargs
        self.closed = False
        self.cursors = []

    def cursor(self):
        cursor = FakeCursor(self)
        self.cursors.append(cursor)
        return cursor

    def get_query_status(self, qid):
        return self.server.status(qid)

    def get_query_status_throw_if_error(self, qid):
        status = self.server.status(qid)
        if self.is_an_error(status):
            error = self.server.queries[qid].plan.error
            if status == QueryStatus.ABORTED:
                raise ProgrammingError("SQL execution canceled", errno=604, sfqid=qid)
            if error is not None:
                raise error
        return status

    @staticmethod
    def is_still_running(status):
        return status in (
            QueryStatus.RUNNING,
            QueryStatus.QUEUED,
            QueryStatus.RESUMING_WAREHOUSE,
            QueryStatus.QUEUED_REPARING_WAREHOUSE,
            QueryStatus.BLOCKED,
            QueryStatus.NO_DATA,
        )

    @staticmethod
    def is_an_error(status):
        return status in (
            QueryStatus.ABORTING,
            QueryStatus.FAILED_WITH_ERROR,
            QueryStatus.ABORTED,
            QueryStatus.FAILED_WITH_INCIDENT,
            QueryStatus.DISCONNECTED,
        )

    def close(self):
        self.closed = True


def _engine(server=None, **attributes):
    """A Snowflake engine without a constructor run; `_connect` returns fake connections."""
    server = server or FakeServer()
    engine = _uninitialized_engine(Snowflake)
    engine.account, engine.user = "acme-test", "bench"
    engine.warehouse, engine.database, engine.schema = "BENCH_WH", "BENCH_DB", "TPCH"
    engine.catalog_name, engine.schema_name = "BENCH_DB", "TPCH"
    engine.role = "BENCH_ROLE"
    engine.query_tag = "lakebench"
    engine.result_cache_enabled = False
    engine.session_parameters = {}
    engine.cancel_timeout_s = 2.0
    engine.compute_size = "X-Small"
    engine.warehouse_info = {"type": "STANDARD", "min_cluster_count": "1", "max_cluster_count": "2"}
    engine.version = "9.40.1"
    engine.auth_method = "password"
    engine._password, engine._oauth_token, engine._pat, engine._private_key_passphrase = "pw-secret", None, None, None
    engine._status_poll = _StatusPoll(0.002, 0.02, 0.05)
    for name, value in attributes.items():
        setattr(engine, name, value)
    engine.server = server
    engine.connections = []

    def connect(session_parameters):
        connection = FakeConnection(server, session_parameters=dict(session_parameters))
        engine.connections.append(connection)
        return connection

    engine._connect = connect
    return engine


def _run(session, *queries, plan=None, **kwargs):
    workload = custom_sql_workload([{"id": f"q{i}", "sql": sql} for i, sql in enumerate(queries, 1)])
    return WorkloadRunner(session, workload, plan or RunPlan(), lakebench_version="test", **kwargs).run()


# --- engine flags, registration and rendering ---------------------------------------------


def test_importing_lakebench_does_not_import_the_connector():
    code = "import sys, lakebench, lakebench.engines, lakebench.benchmarks; print('snowflake' in sys.modules)"
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert out.stdout.strip() == "False"


def test_engine_flags():
    assert (Snowflake.SQLGLOT_DIALECT, Snowflake.SUPPORTS_LOAD, Snowflake.INSTALL_EXTRA) == (
        "snowflake",
        False,
        "snowflake",
    )
    assert Snowflake.REQUIRED_MODULES == ("snowflake.connector",)
    assert (Snowflake.SUPPORTS_MOUNT_PATH, Snowflake.SUPPORTS_SCHEMA_PREP) == (False, False)


BENCHMARKS = {
    "TPCH": (TPCH, {"scale_factor": 1000}, 22),
    "TPCDS": (TPCDS, {"scale_factor": 1000}, 103),
    "ClickBench": (ClickBench, {}, 43),
}


def _benchmark(name, engine):
    benchmark_class, kwargs, _ = BENCHMARKS[name]
    return benchmark_class(
        engine=engine, scenario_name="snowflake-test", input_parquet_folder_uri="file:///x", **kwargs
    )


@pytest.mark.parametrize("name", sorted(BENCHMARKS))
def test_registered_for_query_modes_and_load_is_rejected(name):
    benchmark_class = BENCHMARKS[name][0]
    assert benchmark_class.BENCHMARK_IMPL_REGISTRY[Snowflake] is None
    benchmark = _benchmark(name, _uninitialized_engine(Snowflake))
    assert benchmark.benchmark_impl is None
    for mode in ("load", "load_and_query"):
        with pytest.raises(NotImplementedError, match="Use mode='query'"):
            benchmark.run(mode=mode)


@pytest.mark.parametrize("name", sorted(BENCHMARKS))
def test_every_query_renders_qualified_and_reparses_as_snowflake(name):
    import sqlglot

    engine = _uninitialized_engine(Snowflake)
    engine.catalog_name, engine.schema_name = "bench_db", "tpc"
    benchmark = _benchmark(name, engine)
    assert len(benchmark.QUERY_REGISTRY) == BENCHMARKS[name][2]
    for query_name in benchmark.QUERY_REGISTRY:
        sql = benchmark._return_query_definition(query_name)
        assert "bench_db.tpc." in sql, query_name
        assert "APPROX" not in sql.upper(), query_name
        expression = sqlglot.parse_one(sql, dialect="snowflake")
        tables = list(expression.find_all(sqlglot.exp.Table))
        assert tables, query_name


def test_tpch_rendering_keeps_canonical_null_ordering_and_limits():
    benchmark = _benchmark("TPCH", _uninitialized_engine(Snowflake))
    assert "l_returnflag NULLS FIRST" in benchmark._return_query_definition("q1")
    assert benchmark._return_query_definition("q3").rstrip().endswith("LIMIT 10")


# --- session contract -----------------------------------------------------------------------


def test_session_settings_result_cache_off_and_one_connection_per_session():
    engine = _engine()
    assert isinstance(engine, SessionCapable)
    session = engine.open_session({"statement_timeout_in_seconds": 600})
    info = session.session_info
    (connection,) = engine.connections
    assert connection.kwargs["session_parameters"] == {
        "USE_CACHED_RESULT": "FALSE",
        "QUERY_TAG": "lakebench",
        "STATEMENT_TIMEOUT_IN_SECONDS": "600",
    }
    assert info.settings["USE_CACHED_RESULT"] == "FALSE"
    assert info.settings["QUERY_TAG"] == "lakebench"
    assert (info.settings["database"], info.settings["schema"], info.settings["warehouse"]) == (
        "BENCH_DB",
        "TPCH",
        "BENCH_WH",
    )
    assert info.settings["role"] == "BENCH_ROLE"
    assert info.settings["lakebench.status_poll"] == "min_s=0.002,fraction=0.02,max_s=0.05"
    assert info.settings["lakebench.result_transport"] == "arrow_batches,number_to_decimal"
    assert (info.engine_id, info.engine_flavor, info.engine_version) == ("snowflake", "warehouse", "9.40.1")
    assert (info.native_query_handle, info.cancellation) == ("on_submit", "native")
    assert info.compute["warehouse_size"] == "X-Small"
    assert info.compute["total_cores"] is None  # never inferred (LB-TIME-06)
    other = engine.open_session()
    assert len(engine.connections) == 2 and "STATEMENT_TIMEOUT_IN_SECONDS" not in other.session_info.settings
    session.close()
    assert connection.closed and not engine.connections[1].closed


def test_result_cache_can_be_enabled():
    engine = _engine(result_cache_enabled=True)
    info = engine.open_session().session_info
    assert engine.connections[0].kwargs["session_parameters"]["USE_CACHED_RESULT"] == "TRUE"
    assert info.settings["USE_CACHED_RESULT"] == "TRUE"


def test_open_fails_when_snowflake_reports_a_different_result_cache_setting():
    server = FakeServer()
    server.cache_value = "TRUE"
    engine = _engine(server)
    with pytest.raises(ExecutionError, match="USE_CACHED_RESULT") as raised:
        engine.open_session()
    assert raised.value.category == "client"
    assert engine.connections[0].closed


def test_open_fails_without_a_current_warehouse():
    server = FakeServer()
    server.context[0] = None
    engine = _engine(server)
    with pytest.raises(ExecutionError, match="warehouse"):
        engine.open_session()
    assert engine.connections[0].closed


def test_failed_open_closes_its_connection_and_redacts_secrets():
    server = FakeServer()
    server.probe_error = ProgrammingError("bad login pw-secret", errno=390100)
    engine = _engine(server)
    with pytest.raises(ExecutionError) as raised:
        SnowflakeSession(engine)
    assert (raised.value.category, raised.value.code) == ("engine", "390100")
    assert "pw-secret" not in str(raised.value)
    assert engine.connections[0].closed


def test_invalid_session_parameter_name_opens_nothing():
    engine = _engine()
    with pytest.raises(ExecutionError) as raised:
        engine.open_session({"bad name": "1"})
    assert raised.value.category == "client"
    assert engine.connections == []


def test_query_id_is_observable_on_submit_before_completion():
    server = FakeServer()
    server.plan("SELECT slow", seconds=0.5)
    session = _engine(server).open_session()
    started = time.monotonic()
    handle = session.submit("SELECT slow", tag="q7")
    assert time.monotonic() - started < 0.3
    assert handle.native_id and handle.native_id in server.queries
    assert server.queries[handle.native_id].params == {"QUERY_TAG": "lakebench:q7"}
    batches = list(handle.batches())
    assert time.monotonic() - started >= 0.5
    assert sum(len(b) for b in batches) == 3
    handle.close()
    session.close()


def test_runner_records_native_id_rows_and_query_tag():
    server = FakeServer()
    result = _run(_engine(server).open_session(), "SELECT 1")
    (attempt,) = result.attempts
    assert (attempt.status, attempt.row_count) == ("succeeded", 3)
    assert attempt.native_id in server.queries
    assert server.queries[attempt.native_id].params == {"QUERY_TAG": "lakebench:q1"}
    assert attempt.session_settings["USE_CACHED_RESULT"] == "FALSE"
    assert attempt.engine_timings_ns == {}  # not read: see docs/engines/snowflake/README.md


def test_query_tag_without_engine_tag_is_the_runner_query_id():
    server = FakeServer()
    _run(_engine(server, query_tag=None).open_session(), "SELECT 1")
    (query,) = server.queries.values()
    assert query.params == {"QUERY_TAG": "q1"}


def test_status_polling_backs_off_with_elapsed_time():
    poll = _StatusPoll(0.01, 0.02, 0.5)
    assert poll.interval(0) == 0.01
    assert poll.interval(10) == pytest.approx(0.2)
    assert poll.interval(1000) == 0.5
    with pytest.raises(ValueError):
        _StatusPoll(0, 0.02, 0.5)


def test_decimals_and_nulls_pass_through_unchanged():
    server = FakeServer()
    engine = _engine(server)
    session = engine.open_session()
    handle = session.submit("SELECT n, s FROM t")
    (table,) = list(handle.batches())
    assert table.schema.field("n").type == pa.decimal128(38, 2)
    assert table.column("n").to_pylist() == [Decimal("1.10"), None, Decimal("123456789012345678901234.56")]
    assert table.column("s").to_pylist() == ["a", None, "c"]
    handle.close()


def test_non_arrow_results_fall_back_to_rows():
    server = FakeServer()
    server.plan("SHOW TABLES", rows=[(Decimal("2.50"),), (None,)])
    handle = _engine(server).open_session().submit("SHOW TABLES")
    assert list(handle.batches()) == [[(Decimal("2.50"),), (None,)]]
    handle.close()


def test_empty_result_and_statements_yield_nothing():
    server = FakeServer()
    server.plan("SELECT none", tables=(DEFAULT_TABLE.slice(0, 0),))
    session = _engine(server).open_session()
    handle = session.submit("SELECT none")
    assert list(handle.batches()) == []
    handle.close()
    statement = session.submit("CREATE TABLE t AS SELECT 1 x", kind="statement")
    assert list(statement.batches()) == []
    statement.close()


# --- cancellation ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("answer", "status", "outcome"),
    [
        ("query [01b2c3d4-0000-4000-8000-000000000001] terminated.", "ABORTED", CancelOutcome.CONFIRMED),
        ("query [01b2c3d4-0000-4000-8000-000000000001] terminated.", "RUNNING", CancelOutcome.REQUESTED),
        ("query [01b2c3d4-0000-4000-8000-000000000001] terminated.", "ABORTING", CancelOutcome.REQUESTED),
        ("query [01b2c3d4-0000-4000-8000-000000000001] terminated.", None, CancelOutcome.REQUESTED),
        ("query [01b2c3d4-0000-4000-8000-000000000001] terminated.", "SUCCESS", CancelOutcome.ALREADY_COMPLETED),
        ("Identified SQL statement is not currently executing.", "SUCCESS", CancelOutcome.ALREADY_COMPLETED),
        ("Identified SQL statement is not currently executing.", "FAILED_WITH_ERROR", CancelOutcome.ALREADY_COMPLETED),
        ("Identified SQL statement is not currently executing.", "RUNNING", CancelOutcome.UNKNOWN),
        ("Identified SQL statement is not currently executing.", None, CancelOutcome.UNKNOWN),
        ("", "RUNNING", CancelOutcome.UNKNOWN),
        ("Something else", "ABORTED", CancelOutcome.UNKNOWN),
    ],
)
def test_cancel_answer_mapping(answer, status, outcome):
    assert cancel_outcome_from_answer(answer, status) == outcome


def test_deadline_cancels_the_running_query_and_confirms_it():
    server = FakeServer()
    server.plan("SELECT slow", seconds=5)
    result = _run(_engine(server).open_session(), "SELECT slow", plan=RunPlan(query_timeout_s=0.1))
    (attempt,) = result.attempts
    assert (attempt.status, attempt.cancel_outcome) == ("timed_out", "confirmed")
    assert attempt.native_id == server.cancels[0]
    assert attempt.client_duration_ns < 2_000_000_000


def test_caller_cancellation_stops_the_run():
    server = FakeServer()
    server.plan("SELECT slow", seconds=5)
    token = CancellationToken()
    threading.Timer(0.1, token.cancel).start()
    result = _run(_engine(server).open_session(), "SELECT slow", "SELECT 2", cancellation=token)
    assert [a.status for a in result.attempts] == ["cancelled"]
    assert result.outcome == "cancelled"


def test_cancel_after_completion_is_already_completed_without_a_cancel_query():
    server = FakeServer()
    session = _engine(server).open_session()
    handle = session.submit("SELECT 1")
    handle._done.wait(2)
    assert handle.cancel() == CancelOutcome.ALREADY_COMPLETED  # finished, not yet consumed
    assert sum(len(b) for b in handle.batches()) == 3
    assert handle.cancel() == CancelOutcome.ALREADY_COMPLETED
    assert server.cancels == []
    handle.close()


def test_cancel_waits_briefly_for_the_query_id_and_sends_once():
    server = FakeServer()
    server.plan("SELECT slow", seconds=5, submit_delay=0.3)
    session = _engine(server).open_session()
    handle = session.submit("SELECT slow", deadline=time.monotonic() + 0.05)
    assert handle.native_id is None
    assert handle.cancel() == CancelOutcome.CONFIRMED  # the ID arrived within the cancel's wait
    with pytest.raises(ExecutionError) as raised:
        list(handle.batches())
    assert raised.value.code == "604"
    handle.close()
    assert server.cancels == [handle.native_id]  # close does not cancel again


def test_cancel_before_the_query_id_is_known_is_unknown_and_sent_on_arrival():
    server = FakeServer()
    server.plan("SELECT slow", seconds=5, submit_delay=0.4)
    session = _engine(server).open_session()
    handle = session.submit("SELECT slow", deadline=time.monotonic() + 0.05)
    handle._cancel_id_wait_s = 0.05
    assert handle.cancel() == CancelOutcome.UNKNOWN
    assert server.cancels == []
    with pytest.raises(ExecutionError) as raised:
        list(handle.batches())  # sends the pending cancel once the ID appears
    assert raised.value.code == "604"
    handle.close()
    assert server.cancels == [handle.native_id]  # exactly one SYSTEM$CANCEL_QUERY (review finding 5)


def test_failed_cancel_is_unknown():
    server = FakeServer()
    server.plan("SELECT slow", seconds=5)
    server.cancel_error = ProgrammingError("Insufficient privileges", errno=3001)
    session = _engine(server).open_session()
    handle = session.submit("SELECT slow")
    assert handle.cancel() == CancelOutcome.UNKNOWN
    server.cancel_error = None
    server.queries[handle.native_id].cancelled = True
    handle.close()


def test_slow_cancel_is_bounded_and_unknown():
    server = FakeServer()
    server.plan("SELECT slow", seconds=5)
    server.cancel_hang = 1.0
    session = _engine(server, cancel_timeout_s=0.1).open_session()
    handle = session.submit("SELECT slow")
    started = time.monotonic()
    assert handle.cancel() == CancelOutcome.UNKNOWN
    assert time.monotonic() - started < 0.5
    server.queries[handle.native_id].cancelled = True
    handle.close()


def test_not_running_answer_for_a_running_query_is_unknown():
    server = FakeServer()
    server.plan("SELECT slow", seconds=5)
    session = _engine(server).open_session()
    handle = session.submit("SELECT slow")
    original = server.cancel
    server.cancel = lambda qid: "Identified SQL statement is not currently executing."
    assert handle.cancel() == CancelOutcome.UNKNOWN
    server.cancel = original
    server.queries[handle.native_id].cancelled = True
    handle.close()


def test_closing_the_session_stops_running_queries_without_stalling():
    server = FakeServer()
    server.plan("SELECT slow", seconds=30)
    engine = _engine(server)
    session = engine.open_session()
    handle = session.submit("SELECT slow")
    started = time.monotonic()
    session.close()
    assert time.monotonic() - started < 2
    assert server.cancels == [handle.native_id]
    assert engine.connections[0].closed
    assert all(cursor.closed for cursor in engine.connections[0].cursors)
    handle.close()  # idempotent


def test_close_does_not_stall_when_cancel_cannot_stop_the_query():
    server = FakeServer()
    server.plan("SELECT slow", seconds=30)
    server.cancel_error = ProgrammingError("no privilege", errno=3001)
    session = _engine(server).open_session()
    handle = session.submit("SELECT slow")
    started = time.monotonic()
    handle.close()  # cancel fails; status polling stops so the cursor can close
    assert time.monotonic() - started < 2
    assert handle._cursor.closed


# --- errors ---------------------------------------------------------------------------------


def test_compile_error_is_a_failed_submit_with_errno():
    server = FakeServer()
    server.plan("SELEC 1", submit_error=ProgrammingError("SQL compilation error", errno=1003, sqlstate="42000"))
    session = _engine(server).open_session()
    (attempt,) = _run(session, "SELEC 1").attempts
    assert attempt.status == "failed"
    assert (attempt.error.category, attempt.error.code, attempt.native_id) == ("engine", "1003", None)
    assert all(cursor.closed for cursor in session.connection.cursors)


def test_execution_error_after_acceptance_keeps_the_query_id():
    server = FakeServer()
    server.plan(
        "SELECT 1/0",
        final="FAILED_WITH_ERROR",
        error=ProgrammingError("Division by zero", errno=100051, sqlstate="22012"),
    )
    (attempt,) = _run(_engine(server).open_session(), "SELECT 1/0").attempts
    assert attempt.status == "failed"
    assert (attempt.error.category, attempt.error.code) == ("engine", "100051")
    assert attempt.native_id in server.queries


def test_connection_loss_mid_query_is_unknown_and_not_retried():
    server = FakeServer()
    server.plan("SELECT 1", seconds=0.2, status_error=OperationalError("Failed to execute request", errno=250003))
    result = _run(_engine(server).open_session(), "SELECT 1", plan=RunPlan(max_attempts=3))
    assert [a.status for a in result.attempts] == ["unknown"]
    assert result.attempts[0].native_id in server.queries
    assert result.attempts[0].error.category == "connection"
    assert len(server.queries) == 1  # never resubmitted


def test_missing_status_for_too_long_is_unknown():
    server = FakeServer()
    server.plan("SELECT 1", no_data=True)
    engine = _engine(server)
    engine.NO_DATA_TIMEOUT_S = 0.05
    (attempt,) = _run(engine.open_session(), "SELECT 1").attempts
    assert attempt.status == "unknown"


@pytest.mark.parametrize(
    ("error", "category", "code"),
    [
        (ProgrammingError("Object does not exist", errno=2003, sqlstate="02000"), "engine", "2003"),
        (ProgrammingError("no errno"), "engine", "ProgrammingError"),
        (DatabaseError("internal", errno=1234), "engine", "1234"),
        (OperationalError("Failed to execute request", errno=250003), "connection", "250003"),
        (ServiceUnavailableError("503"), "connection", "ServiceUnavailableError"),
        (ForbiddenError("403"), "engine", "ForbiddenError"),
        (InterfaceError("Cursor is closed", errno=251006), "client", "251006"),
        (NotSupportedError("not arrow"), "client", "NotSupportedError"),
        (type("ConnectionError", (OSError,), {})("reset"), "connection", "ConnectionError"),
        (ValueError("bad"), "client", "ValueError"),
    ],
)
def test_error_classification(error, category, code):
    classified = classify_snowflake_error(error, "native")
    assert (classified.category, classified.code) == (category, code)
    assert classified.native_id == (getattr(error, "sfqid", None) or "native")


def test_error_classification_prefers_the_errors_query_id_and_redacts():
    error = ProgrammingError("token tok-123 rejected", errno=390303, sfqid="01b2c3d4-0000-4000-8000-000000000009")
    classified = classify_snowflake_error(error, None, ("tok-123",))
    assert classified.native_id == "01b2c3d4-0000-4000-8000-000000000009"
    assert "tok-123" not in str(classified)


# --- legacy query path ----------------------------------------------------------------------


def test_execute_sql_query_drains_and_reports_telemetry():
    server = FakeServer()
    engine = _engine(server)
    engine.connection = FakeConnection(server, session_parameters={"USE_CACHED_RESULT": "FALSE"})
    telemetry = engine.execute_sql_query("SELECT 1")
    assert telemetry["row_count"] == "3" and telemetry["query_id"] in server.queries
    assert all(cursor.closed for cursor in engine.connection.cursors)
    assert engine.execute_sql_statement("CREATE TABLE x (a INT)")["query_id"] in server.queries


def test_execute_sql_query_classifies_errors_and_closes_the_cursor():
    server = FakeServer()
    server.plan("SELECT bad", final="FAILED_WITH_ERROR", error=ProgrammingError("invalid identifier", errno=904))
    engine = _engine(server)
    engine.connection = FakeConnection(server, session_parameters={})
    with pytest.raises(ExecutionError) as raised:
        engine.execute_sql_query("SELECT bad")
    assert (raised.value.category, raised.value.code) == ("engine", "904")
    assert all(cursor.closed for cursor in engine.connection.cursors)


# --- construction with a fake connector module ----------------------------------------------


@pytest.fixture
def fake_connector(monkeypatch):
    calls = []
    server = FakeServer()

    def connect(**kwargs):
        if kwargs.get("password") == "wrong pw-secret":
            raise ProgrammingError("Incorrect username or password was specified: wrong pw-secret", errno=390100)
        calls.append(kwargs)
        return FakeConnection(server, **kwargs)

    package = types.ModuleType("snowflake")
    package.__spec__ = importlib.machinery.ModuleSpec("snowflake", None, is_package=True)
    package.__path__ = ["<fake snowflake package>"]  # non-empty: a package with submodules
    module = types.ModuleType("snowflake.connector")
    module.__spec__ = importlib.machinery.ModuleSpec("snowflake.connector", None)
    module.connect = connect
    package.connector = module
    monkeypatch.setitem(sys.modules, "snowflake", package)
    monkeypatch.setitem(sys.modules, "snowflake.connector", module)
    monkeypatch.setattr("lakebench.engines.snowflake._package_version", lambda name: "4.8.0")
    return calls


BASE = {"account": "acme-test", "user": "bench", "warehouse": "bench_wh", "database": "BENCH_DB", "schema": "TPCH"}


def test_password_auth_wiring_and_metadata(fake_connector):
    engine = Snowflake(**BASE, password="pw-secret", role="BENCH_ROLE", query_tag="run-1")
    (kwargs,) = fake_connector
    assert kwargs["password"] == "pw-secret" and "authenticator" not in kwargs
    assert kwargs["session_parameters"] == {"USE_CACHED_RESULT": "FALSE", "QUERY_TAG": "run-1"}
    assert kwargs["arrow_number_to_decimal"] is True
    assert (kwargs["role"], kwargs["warehouse"], kwargs["database"], kwargs["schema"]) == (
        "BENCH_ROLE",
        "bench_wh",
        "BENCH_DB",
        "TPCH",
    )
    assert (engine.catalog_name, engine.schema_name) == ("BENCH_DB", "TPCH")
    assert engine.version == "9.40.1"
    assert engine.get_compute_size() == "X-Small"
    assert engine.get_total_cores() is None
    metadata = engine.extended_engine_metadata
    assert (metadata["auth_method"], metadata["use_cached_result"], metadata["warehouse_type"]) == (
        "password",
        "false",
        "STANDARD",
    )
    assert "pw-secret" not in repr(metadata)
    info = engine.open_session().session_info
    assert "pw-secret" not in repr(info)


def test_key_pair_file_auth_wiring(fake_connector):
    Snowflake(**BASE, private_key_file="/keys/rsa.p8", private_key_passphrase="kp-secret")
    (kwargs,) = fake_connector
    assert kwargs["authenticator"] == "SNOWFLAKE_JWT"
    assert (kwargs["private_key_file"], kwargs["private_key_file_pwd"]) == ("/keys/rsa.p8", "kp-secret")
    assert "password" not in kwargs and "private_key" not in kwargs


def test_key_pair_pem_auth_is_decrypted_to_der(fake_connector):
    pytest.importorskip("cryptography")
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import rsa

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pem = key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.BestAvailableEncryption(b"kp-secret"),
    )
    Snowflake(**BASE, private_key=pem, private_key_passphrase="kp-secret")
    (kwargs,) = fake_connector
    assert kwargs["authenticator"] == "SNOWFLAKE_JWT"
    assert serialization.load_der_private_key(kwargs["private_key"], password=None).key_size == 2048
    with pytest.raises(ValueError, match="not a valid PEM") as raised:
        Snowflake(**BASE, private_key=pem, private_key_passphrase="wrong")
    assert "wrong" not in str(raised.value)


def test_key_pair_pem_auth_wiring(fake_connector, monkeypatch):
    seen = []

    def load(private_key, passphrase):
        seen.append((private_key, passphrase))
        return b"DER"

    monkeypatch.setattr(Snowflake, "_load_private_key", staticmethod(load))
    Snowflake(**BASE, private_key="-----BEGIN PRIVATE KEY-----", private_key_passphrase=b"kp")
    (kwargs,) = fake_connector
    assert (kwargs["authenticator"], kwargs["private_key"]) == ("SNOWFLAKE_JWT", b"DER")
    assert seen == [("-----BEGIN PRIVATE KEY-----", b"kp")]


def test_oauth_and_pat_auth_wiring(fake_connector):
    Snowflake(**BASE, oauth_token="oauth-secret")
    Snowflake(**BASE, programmatic_access_token="pat-secret", enable_result_cache=True)
    oauth, pat = fake_connector
    assert (oauth["authenticator"], oauth["token"]) == ("oauth", "oauth-secret")
    assert (pat["authenticator"], pat["token"]) == ("PROGRAMMATIC_ACCESS_TOKEN", "pat-secret")
    assert pat["session_parameters"]["USE_CACHED_RESULT"] == "TRUE"


def test_connect_errors_are_classified_and_redacted(fake_connector):
    with pytest.raises(ExecutionError) as raised:
        Snowflake(**BASE, password="wrong pw-secret")
    assert (raised.value.category, raised.value.code) == ("engine", "390100")
    assert "pw-secret" not in str(raised.value)


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({}, "exactly one"),
        ({"password": "a", "oauth_token": "b"}, "exactly one"),
        ({"private_key_file": "/k", "private_key": "pem"}, "only one of private_key_file"),
        ({"password": "a", "private_key_passphrase": "p"}, "key-pair"),
        ({"password": "a", "connection_options": {"token": "x"}}, "named engine parameters"),
        ({"password": "a", "session_parameters": {"USE_CACHED_RESULT": True}}, "named engine parameter"),
        ({"password": "a", "session_parameters": {"bad name": 1}}, "Invalid Snowflake session parameter"),
        ({"password": "a", "status_poll_min_s": 0}, "Status polling"),
        ({"password": "a", "query_tag": "x" * 2001}, "query_tag"),
        ({"password": "a", "warehouse": " "}, "warehouse"),
    ],
)
def test_constructor_rejects_bad_configuration(fake_connector, kwargs, message):
    config = dict(BASE)
    config.update(kwargs)
    with pytest.raises(ValueError, match=message):
        Snowflake(**config)
    assert fake_connector == []


def test_session_parameters_and_options_are_passed(fake_connector):
    engine = Snowflake(
        **BASE,
        password="pw",
        session_parameters={"statement_timeout_in_seconds": 3600, "use_cached_result_x": False},
        connection_options={"login_timeout": 30},
        compute_size="Large",
        engine_version="9.1",
    )
    (kwargs,) = fake_connector
    assert kwargs["session_parameters"]["STATEMENT_TIMEOUT_IN_SECONDS"] == "3600"
    assert kwargs["session_parameters"]["USE_CACHED_RESULT_X"] == "FALSE"
    assert kwargs["login_timeout"] == 30
    assert (engine.version, engine.get_compute_size()) == ("9.1", "Large")


def test_unknown_warehouse_metadata_stays_unknown(fake_connector):
    engine = Snowflake(**dict(BASE, warehouse="other_wh"), password="pw")
    assert engine.get_compute_size() == "unknown"
    assert engine.compute_metadata()["warehouse_size"] is None


# --- real connector classes (no network) ----------------------------------------------------


def _real_connector():
    try:
        import snowflake.connector  # noqa: F401
    except Exception:
        pytest.skip("snowflake-connector-python is not installed")
    return sys.modules["snowflake.connector"]


def test_real_connector_errors_are_classified():
    _real_connector()
    from snowflake.connector import errors

    cases = [
        (errors.ProgrammingError(msg="Object does not exist", errno=2003, sqlstate="02000"), "engine", "2003"),
        (errors.OperationalError(msg="Failed to execute request", errno=250003), "connection", "250003"),
        (errors.InterfaceError(msg="Cursor is closed", errno=251006), "client", "251006"),
        (errors.NotSupportedError(msg="not supported"), "client", "NotSupportedError"),
        (errors.DatabaseError(msg="internal", errno=1234), "engine", "1234"),
    ]
    for error, category, code in cases:
        classified = classify_snowflake_error(error, "q")
        assert (classified.category, classified.code) == (category, code), type(error).__name__


def test_real_connector_api_used_by_the_adapter_exists():
    connector = _real_connector()
    from snowflake.connector.constants import QueryStatus as RealQueryStatus

    for name in ("execute_async", "query_result", "fetch_arrow_batches", "fetchmany", "close"):
        assert callable(getattr(connector.cursor.SnowflakeCursor, name)), name
    connection_class = connector.connection.SnowflakeConnection
    for name in ("get_query_status", "get_query_status_throw_if_error", "is_still_running", "is_an_error"):
        assert callable(getattr(connection_class, name)), name
    terminal = {s.name for s in RealQueryStatus if not connection_class.is_still_running(s)}
    assert {"SUCCESS", "FAILED_WITH_ERROR", "FAILED_WITH_INCIDENT", "ABORTED"} <= terminal
    assert connection_class.is_still_running(RealQueryStatus.NO_DATA)


# --- review fixes (PR #17) ------------------------------------------------------------------


class MissingDependencyError(Error):
    pass


@pytest.mark.parametrize(
    "arrow_error",
    [
        # 4.x: nanoarrow extension failed to import (CAN_USE_ARROW_RESULT_FORMAT = False).
        ProgrammingError("The result set in Apache Arrow format is not supported for the platform.", errno=255003),
        ProgrammingError("Currently SnowSQL doesn't support the result set in Apache Arrow format.", errno=255004),
        MissingDependencyError("pyarrow is not installed"),  # 5.x requires_dependency(pyarrow)
    ],
)
def test_connector_without_arrow_falls_back_to_exact_rows(arrow_error):
    server = FakeServer()
    server.arrow_error = arrow_error
    server.plan("SELECT n", rows=[(Decimal("1.10"),), (None,), (Decimal("123456789012345678901234.56"),)])
    session = _engine(server).open_session()
    (attempt,) = _run(session, "SELECT n").attempts
    assert (attempt.status, attempt.row_count) == ("succeeded", 3)
    handle = session.submit("SELECT n")
    assert list(handle.batches()) == [[(Decimal("1.10"),), (None,), (Decimal("123456789012345678901234.56"),)]]
    handle.close()


def test_other_arrow_errors_still_fail_the_query():
    server = FakeServer()
    server.arrow_error = ProgrammingError("chunk download failed", errno=250004)
    (attempt,) = _run(_engine(server).open_session(), "SELECT 1").attempts
    assert (attempt.status, attempt.error.code) == ("failed", "250004")


def test_fallback_status_error_keeps_the_query_id():
    server = FakeServer()
    server.plan("SELECT x", final="FAILED_WITH_INCIDENT")  # status error without a connector error
    handle = _engine(server).open_session().submit("SELECT x")
    with pytest.raises(ExecutionError) as raised:
        list(handle.batches())
    assert (raised.value.code, raised.value.native_id) == ("FAILED_WITH_INCIDENT", handle.native_id)
    assert handle.native_id in server.queries
    handle.close()


def test_session_close_leaves_the_connection_open_while_a_helper_still_runs():
    server = FakeServer()
    server.plan("SELECT slow", seconds=30, status_delay=1.0)
    engine = _engine(server, cancel_timeout_s=0.1)
    session = engine.open_session()
    handle = session.submit("SELECT slow")
    handle._close_wait_s = 0.1
    started = time.monotonic()
    session.close()
    assert time.monotonic() - started < 1.0
    assert handle.executing
    assert not engine.connections[0].closed  # not closed under the running status request
    assert not handle._cursor.closed


def test_engine_rejects_reserved_session_parameters_in_any_case(fake_connector):
    for name in ("Use_Cached_Result", "query_tag"):
        with pytest.raises(ValueError, match="named engine parameter"):
            Snowflake(**BASE, password="pw", session_parameters={name: "x"})
    for option in ("numpy", "converter_class"):
        with pytest.raises(ValueError, match="named engine parameters"):
            Snowflake(**BASE, password="pw", connection_options={option: True})
    with pytest.raises(ValueError, match="string, number or boolean"):
        Snowflake(**BASE, password="pw", session_parameters={"TIMEZONE": {"x": 1}})
    assert fake_connector == []
