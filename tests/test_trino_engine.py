"""Trino / Starburst Galaxy engine contract tests (T-02/T-03) with a fake `trino` client.

The fakes mimic trino 0.340.0's DB-API cursor: `execute()` POSTs (publishing
`query_id`) and then blocks until rows arrive; `cancel()` DELETEs the next URI and
marks the query cancelled. CI installs no `trino` package, so a fake module is placed in
`sys.modules` where an engine is constructed. Live qualification is
tests/integration/test_trino_live.py.
"""

import importlib.machinery
import subprocess
import sys
import threading
import time
import types

import pytest

from lakebench.benchmarks import TPCDS, TPCH, ClickBench
from lakebench.engines.trino import StarburstGalaxy, Trino, TrinoSession, classify_trino_error
from lakebench.execution import (
    CancelOutcome,
    ExecutionError,
    RunPlan,
    SessionCapable,
    WorkloadRunner,
    custom_sql_workload,
)
from tests.conftest import _uninitialized_engine

STATS = {
    "state": "FINISHED",
    "queuedTimeMillis": 2,
    "elapsedTimeMillis": 40,
    "cpuTimeMillis": 25,
    "wallTimeMillis": 30,
    "planningTimeMillis": 5,
    "processedRows": 3,
    "nodes": 1,
}


class TrinoQueryError(Exception):
    def __init__(self, name, query_id):
        super().__init__(f"{name}: query failed")
        self.error_name = name
        self.query_id = query_id


class TrinoUserError(TrinoQueryError):
    pass


class TrinoConnectionError(Exception):
    pass


class HttpError(Exception):
    pass


class OperationalError(Exception):
    """trino.exceptions.OperationalError: fetchone() re-raises HttpError as this."""


class FakeQuery:
    def __init__(self):
        self.query_id = None
        self.cancelled = False
        self.finished = False


class FakeCursor:
    """Like trino.dbapi.Cursor: query_id is set by the POST, then execute() blocks."""

    def __init__(self, exec_seconds=0.05, rows=((1,), (2,), (3,)), post_error=None, execute_error=None, stats=None):
        self.exec_seconds = exec_seconds
        self.rows = [list(r) for r in rows]
        self.post_error = post_error
        self.execute_error = execute_error
        self._stats = dict(STATS if stats is None else stats)
        self._query = None
        self._cancel_event = threading.Event()
        self.cancel_calls = 0
        self.closed = False
        self.sql = None
        self.query_id_value = "20261201_000000_00001_abcde"

    @property
    def query_id(self):
        return self._query.query_id if self._query else None

    @property
    def stats(self):
        return self._stats

    def execute(self, sql):
        self.sql = sql
        self._query = FakeQuery()
        if self.post_error:
            raise self.post_error
        self._query.query_id = self.query_id_value
        if self._cancel_event.wait(self.exec_seconds):
            # Like TrinoQuery.execute(): the wait loop exits quietly once cancelled; the
            # server's USER_CANCELED arrives with the next page, i.e. on iteration.
            return self
        if self.execute_error:
            raise self.execute_error
        return self

    def __iter__(self):
        def rows():
            if self._query.cancelled:
                raise TrinoUserError("USER_CANCELED", self._query.query_id)
            yield from self.rows
            self._query.finished = True

        return rows()

    def fetchall(self):
        return list(iter(self))

    def cancel(self):
        self.cancel_calls += 1
        if self._query is None or self._query.finished:
            return
        self._query.cancelled = True
        self._cancel_event.set()

    def close(self):
        self.cancel()
        self.closed = True


class FakeConnection:
    """Like trino.dbapi.Connection. Session connections first serve the `SELECT 1` probe."""

    def __init__(self, cursors, probe_error=None, probe_first=False, **kwargs):
        self.kwargs = kwargs
        self.cursors = cursors  # shared by all connections of one fake engine
        self.probe_error = probe_error
        self.probe_pending = probe_first
        self.closed = False
        self.probes = []

    def cursor(self):
        if self.probe_pending or not self.cursors:
            self.probe_pending = False
            probe = FakeCursor(exec_seconds=0, rows=((1,),), execute_error=self.probe_error)
            self.probes.append(probe)
            return probe
        return self.cursors.pop(0)

    def close(self):
        self.closed = True


def _engine(*cursors, cls=Trino, probe_error=None):
    engine = _uninitialized_engine(cls)
    engine.catalog_name = "memory"
    engine.schema_name = "tpch"
    engine.roles = {}
    engine.session_properties = {"join_distribution_type": "AUTOMATIC"}
    engine.total_cores = None
    engine.compute_size = None
    engine.version = "483"
    engine.connections = []
    queue = list(cursors)

    def connect(session_properties):
        connection = FakeConnection(
            queue, probe_error=probe_error, probe_first=True, session_properties=dict(session_properties)
        )
        connection._client_session = types.SimpleNamespace(encoding=["json+zstd", "json"])
        engine.connections.append(connection)
        return connection

    engine._connect = connect
    return engine


def _run(session, *queries, plan=None, **kwargs):
    workload = custom_sql_workload([{"id": f"q{i}", "sql": sql} for i, sql in enumerate(queries, 1)])
    return WorkloadRunner(session, workload, plan or RunPlan(), lakebench_version="test", **kwargs).run()


# --- engine flags, registration and rendering ---------------------------------------------


def test_importing_lakebench_does_not_import_trino():
    code = "import sys, lakebench, lakebench.engines, lakebench.benchmarks; print('trino' in sys.modules)"
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert out.stdout.strip() == "False"


def test_engine_flags_and_profiles_are_distinct():
    assert (Trino.SQLGLOT_DIALECT, Trino.SUPPORTS_LOAD, Trino.INSTALL_EXTRA) == ("trino", False, "trino")
    assert Trino.REQUIRED_MODULES == ("trino",)
    assert (Trino.ENGINE_ID, StarburstGalaxy.ENGINE_ID) == ("trino", "starburst_galaxy")
    assert StarburstGalaxy.ENGINE_FLAVOR != Trino.ENGINE_FLAVOR


BENCHMARKS = {"TPCH": (TPCH, {"scale_factor": 1000}, 22), "TPCDS": (TPCDS, {"scale_factor": 1000}, 103)}
BENCHMARKS["ClickBench"] = (ClickBench, {}, 43)


def _benchmark(name, engine):
    benchmark_class, kwargs, _ = BENCHMARKS[name]
    return benchmark_class(engine=engine, scenario_name="trino-test", input_parquet_folder_uri="file:///x", **kwargs)


@pytest.mark.parametrize("name", sorted(BENCHMARKS))
@pytest.mark.parametrize("engine_class", [Trino, StarburstGalaxy])
def test_registered_for_query_modes_and_load_is_rejected(name, engine_class):
    benchmark_class = BENCHMARKS[name][0]
    assert benchmark_class.BENCHMARK_IMPL_REGISTRY[engine_class] is None
    benchmark = _benchmark(name, _uninitialized_engine(engine_class))
    assert benchmark.benchmark_impl is None
    for mode in ("load", "load_and_query"):
        with pytest.raises(NotImplementedError, match="Use mode='query'"):
            benchmark.run(mode=mode)


@pytest.mark.parametrize("name", sorted(BENCHMARKS))
def test_every_query_renders_qualified_for_trino(name):
    engine = _uninitialized_engine(Trino)
    engine.catalog_name, engine.schema_name = "memory", "bench"
    benchmark = _benchmark(name, engine)
    assert len(benchmark.QUERY_REGISTRY) == BENCHMARKS[name][2]
    for query_name in benchmark.QUERY_REGISTRY:
        sql = benchmark._return_query_definition(query_name)
        assert "memory.bench." in sql, query_name
        assert "APPROX" not in sql.upper(), query_name


def test_tpch_rendering_keeps_canonical_null_ordering_and_limits():
    engine = _uninitialized_engine(Trino)
    benchmark = _benchmark("TPCH", engine)
    assert "l_returnflag NULLS FIRST" in benchmark._return_query_definition("q1")
    assert benchmark._return_query_definition("q3").rstrip().endswith("LIMIT 10")


# --- session contract -----------------------------------------------------------------------


def test_session_records_settings_and_exposes_query_id_on_submit():
    cursor = FakeCursor(exec_seconds=0.3)
    engine = _engine(cursor)
    assert isinstance(engine, SessionCapable)
    session = engine.open_session({"query_max_run_time": "10m"})
    info = session.session_info
    assert (info.engine_id, info.engine_flavor, info.native_query_handle, info.cancellation) == (
        "trino",
        "trino",
        "on_submit",
        "native",
    )
    assert info.settings == {
        "catalog": "memory",
        "schema": "tpch",
        "client.encoding": "json+zstd,json",
        "join_distribution_type": "AUTOMATIC",
        "query_max_run_time": "10m",
    }
    (connection,) = engine.connections
    assert connection.kwargs["session_properties"] == {
        "join_distribution_type": "AUTOMATIC",
        "query_max_run_time": "10m",
    }
    assert [p.sql for p in connection.probes] == ["SELECT 1"]  # settings validated on open

    started = time.monotonic()
    handle = session.submit("SELECT 1")
    assert handle.native_id == "20261201_000000_00001_abcde"
    assert time.monotonic() - started < 0.2
    assert [len(b) for b in handle.batches()] == [3]
    assert handle.engine_timings() == {
        "queued_ns": 2_000_000,
        "analysis_ns": None,
        "planning_ns": 5_000_000,
        "finishing_ns": None,
        "elapsed_ns": 40_000_000,
        "cpu_ns": 25_000_000,
        "wall_ns": 30_000_000,
    }
    assert handle.telemetry == {"state": "FINISHED", "nodes": "1", "processed_rows": "3"}
    handle.close()
    assert cursor.closed
    session.close()
    assert connection.closed


def test_sessions_are_independent_connections():
    engine = _engine()
    first, second = engine.open_session({"a": "1"}), engine.open_session({"b": "2"})
    assert [c.kwargs["session_properties"] for c in engine.connections] == [
        {"join_distribution_type": "AUTOMATIC", "a": "1"},
        {"join_distribution_type": "AUTOMATIC", "b": "2"},
    ]
    assert engine.session_properties == {"join_distribution_type": "AUTOMATIC"}  # nothing global
    first.close()
    second.close()


def test_galaxy_session_reports_its_own_engine_id():
    info = _engine(cls=StarburstGalaxy).open_session().session_info
    assert (info.engine_id, info.engine_flavor) == ("starburst_galaxy", "starburst_galaxy")


def test_runner_records_native_id_rows_timings_and_telemetry():
    result = _run(_engine(FakeCursor()).open_session(), "SELECT 1")
    (attempt,) = result.attempts
    assert (attempt.status, attempt.row_count, attempt.native_id) == ("succeeded", 3, "20261201_000000_00001_abcde")
    assert attempt.engine_timings_ns["elapsed_ns"] == 40_000_000
    assert attempt.engine_timings_ns["analysis_ns"] is None  # missing stays None
    assert attempt.extensions["engine"]["processed_rows"] == "3"
    assert attempt.engine_id == "trino" and attempt.engine_version == "483"


def test_statements_drain_without_yielding_rows():
    handle = _engine(FakeCursor()).open_session().submit("CREATE TABLE t AS SELECT 1 x", kind="statement")
    assert list(handle.batches()) == []
    handle.close()


def test_deadline_cancels_the_running_query():
    cursor = FakeCursor(exec_seconds=5)
    result = _run(_engine(cursor).open_session(), "SELECT 1", plan=RunPlan(query_timeout_s=0.1))
    (attempt,) = result.attempts
    assert (attempt.status, attempt.cancel_outcome) == ("timed_out", "requested")
    assert attempt.native_id == "20261201_000000_00001_abcde"
    assert attempt.client_duration_ns < 2_000_000_000
    assert cursor.cancel_calls >= 1 and cursor.closed


def test_caller_cancellation_stops_the_run():
    from lakebench.execution import CancellationToken

    token = CancellationToken()
    threading.Timer(0.1, token.cancel).start()
    result = _run(_engine(FakeCursor(exec_seconds=5)).open_session(), "SELECT 1", "SELECT 2", cancellation=token)
    assert [a.status for a in result.attempts] == ["cancelled"]
    assert result.outcome == "cancelled"


def test_cancel_after_completion_is_already_completed():
    handle = _engine(FakeCursor()).open_session().submit("SELECT 1")
    assert sum(len(b) for b in handle.batches()) == 3
    assert handle.cancel() == CancelOutcome.ALREADY_COMPLETED


class SlowPost(FakeCursor):
    """The coordinator answers the POST (assigning the query ID) only after `post_s`."""

    def __init__(self, post_s, **kwargs):
        super().__init__(**kwargs)
        self.post_s = post_s

    def execute(self, sql):
        self._query = FakeQuery()
        query = self._query
        time.sleep(self.post_s)
        self._query = None  # FakeCursor.execute creates the query again
        result = super().execute(sql)
        self._query.cancelled = self._query.cancelled or query.cancelled
        return result


def test_cancel_before_the_query_id_is_sent_once_the_id_appears():
    cursor = SlowPost(post_s=0.3, exec_seconds=5)
    handle = _engine(cursor).open_session().submit("SELECT 1", deadline=time.monotonic() + 0.05)
    assert handle.native_id is None
    started = time.monotonic()
    assert handle.cancel() == CancelOutcome.REQUESTED  # waited for the ID, then sent
    assert time.monotonic() - started < 2
    assert handle.native_id == "20261201_000000_00001_abcde"
    with pytest.raises(ExecutionError) as raised:
        list(handle.batches())
    assert raised.value.code == "USER_CANCELED"
    handle.close()


def test_runner_deadline_before_the_query_id_still_cancels():
    cursor = SlowPost(post_s=0.4, exec_seconds=5)
    result = _run(_engine(cursor).open_session(), "SELECT 1", plan=RunPlan(query_timeout_s=0.1))
    (attempt,) = result.attempts
    assert (attempt.status, attempt.cancel_outcome) == ("timed_out", "requested")
    assert attempt.native_id == "20261201_000000_00001_abcde"
    assert attempt.client_duration_ns < 3_000_000_000


def test_cancel_stays_unknown_when_the_query_never_gets_an_id():
    cursor = FakeCursor(exec_seconds=0)
    cursor.query_id_value = None  # e.g. the POST never returned an ID before execute ended
    handle = _engine(cursor).open_session().submit("SELECT 1")
    assert handle.cancel() == CancelOutcome.UNKNOWN
    with pytest.raises(ExecutionError, match="before the engine assigned a query ID"):
        list(handle.batches())
    handle.close()


def test_cancel_during_execute_returns_quietly_and_fails_on_iteration():
    """trino 0.340.0: execute() returns after a cancel; USER_CANCELED surfaces when fetching."""
    cursor = FakeCursor(exec_seconds=5)
    handle = _engine(cursor).open_session().submit("SELECT 1")
    assert handle.cancel() == CancelOutcome.REQUESTED
    assert not handle.executing or handle._done.wait(1)
    with pytest.raises(ExecutionError) as raised:
        list(handle.batches())
    assert (raised.value.category, raised.value.code) == ("engine", "USER_CANCELED")
    handle.close()


def test_cancel_retries_until_the_next_uri_is_known():
    class LateUri(FakeCursor):
        attempts = 0

        def cancel(self):
            self.attempts += 1
            if self.attempts >= 3:  # the first DELETEs race the client setting nextUri
                super().cancel()

    cursor = LateUri(exec_seconds=5)
    handle = _engine(cursor).open_session().submit("SELECT 1")
    assert handle.cancel() == CancelOutcome.REQUESTED
    assert cursor.attempts == 3
    with pytest.raises(ExecutionError) as raised:
        list(handle.batches())
    assert raised.value.code == "USER_CANCELED"
    handle.close()


def test_closing_the_session_stops_running_queries():
    cursor = FakeCursor(exec_seconds=5)
    engine = _engine(cursor)
    session = engine.open_session()
    session.submit("SELECT 1")
    started = time.monotonic()
    session.close()
    assert time.monotonic() - started < 2
    assert cursor.closed and engine.connections[0].closed


# --- errors ---------------------------------------------------------------------------------


def test_syntax_error_is_a_failed_submit_with_trino_error_name():
    cursor = FakeCursor(post_error=TrinoUserError("SYNTAX_ERROR", "20261201_q_bad"))
    (attempt,) = _run(_engine(cursor).open_session(), "SELEC 1").attempts
    assert attempt.status == "failed"
    assert (attempt.error.category, attempt.error.code, attempt.native_id) == (
        "engine",
        "SYNTAX_ERROR",
        "20261201_q_bad",
    )
    assert cursor.closed


def test_transport_error_mid_query_is_unknown_and_not_retried():
    cursor = FakeCursor(execute_error=TrinoConnectionError("failed to fetch: connection reset"))
    result = _run(_engine(cursor).open_session(), "SELECT 1", plan=RunPlan(max_attempts=3))
    assert [(a.status, a.native_id) for a in result.attempts] == [("unknown", "20261201_000000_00001_abcde")]
    assert result.attempts[0].error.category == "connection"


@pytest.mark.parametrize(
    ("error", "category", "code"),
    [
        (TrinoUserError("COLUMN_NOT_FOUND", "q1"), "engine", "COLUMN_NOT_FOUND"),
        (TrinoConnectionError("failed to execute"), "connection", "TrinoConnectionError"),
        (HttpError("error 503: service unavailable"), "connection", "HttpError"),
        (HttpError("error 401: Unauthorized"), "engine", "HTTP_401"),
        (type("ConnectionError", (OSError,), {})("reset"), "connection", "ConnectionError"),
        (ValueError("bad decimal"), "client", "ValueError"),
        # Review finding 2: fetchone()/fetchall() wrap HttpError in OperationalError(str(err)).
        (OperationalError("error 503: service unavailable"), "connection", "OperationalError"),
        (OperationalError("error 502: bad gateway"), "connection", "OperationalError"),
        (OperationalError("error 401: Unauthorized"), "engine", "HTTP_401"),
        (OperationalError("Cancel query failed; no running query"), "client", "OperationalError"),
    ],
)
def test_error_classification(error, category, code):
    classified = classify_trino_error(error, "native")
    assert (classified.category, classified.code) == (category, code)
    assert classified.native_id == getattr(error, "query_id", "native")


def test_invalid_session_property_name_opens_nothing():
    engine = _engine()
    with pytest.raises(ExecutionError) as raised:
        engine.open_session({"bad name": "1"})
    assert raised.value.category == "client"
    assert engine.connections == []


def test_failed_open_closes_its_connection():
    engine = _engine(probe_error=TrinoUserError("INVALID_SESSION_PROPERTY", "probe"))
    with pytest.raises(ExecutionError) as raised:
        TrinoSession(engine, {"no_such_property": "1"})
    assert (raised.value.category, raised.value.code) == ("engine", "INVALID_SESSION_PROPERTY")
    assert engine.connections[0].closed


# --- construction with a fake client module -------------------------------------------------


@pytest.fixture
def fake_trino(monkeypatch):
    calls = []
    version_cursor = FakeCursor(exec_seconds=0, rows=(("483",),))

    class Auth:
        def __init__(self, *args):
            self.args = args

    def connect(**kwargs):
        calls.append(kwargs)
        connection = FakeConnection([version_cursor], **kwargs)
        connection._client_session = types.SimpleNamespace(encoding=None)
        return connection

    module = types.ModuleType("trino")
    module.__spec__ = importlib.machinery.ModuleSpec("trino", None)
    module.dbapi = types.SimpleNamespace(connect=connect)
    auth = types.ModuleType("trino.auth")
    auth.BasicAuthentication = type("BasicAuthentication", (Auth,), {})
    auth.JWTAuthentication = type("JWTAuthentication", (Auth,), {})
    module.auth = auth
    monkeypatch.setitem(sys.modules, "trino", module)
    monkeypatch.setitem(sys.modules, "trino.auth", auth)
    monkeypatch.setattr("lakebench.engines.trino._package_version", lambda name: "0.340.0")
    return calls


def test_constructor_connects_with_named_options_and_reads_version(fake_trino):
    engine = Trino(
        host="trino.example.com",
        catalog_name="hive",
        schema_name="tpch_sf1",
        user="bench",
        password="pw",
        roles="analyst",
        session_properties={"query_max_memory": "10GB"},
        client_tags=["lakebench"],
    )
    (kwargs,) = fake_trino
    assert (kwargs["host"], kwargs["port"], kwargs["http_scheme"]) == ("trino.example.com", 443, "https")
    assert (kwargs["catalog"], kwargs["schema"], kwargs["user"]) == ("hive", "tpch_sf1", "bench")
    assert type(kwargs["auth"]).__name__ == "BasicAuthentication" and kwargs["auth"].args == ("bench", "pw")
    assert kwargs["roles"] == {"system": "analyst"}
    assert kwargs["session_properties"] == {"query_max_memory": "10GB"}
    assert engine.version == "483"
    assert engine.get_total_cores() is None and engine.get_compute_size() == "unknown"
    assert engine.extended_engine_metadata["auth_method"] == "basic"
    assert "pw" not in str(engine.extended_engine_metadata)


def test_constructor_jwt_and_plain_http_defaults(fake_trino):
    Trino(host="h", catalog_name="c", schema_name="s", user="u", access_token="tok")
    assert type(fake_trino[0]["auth"]).__name__ == "JWTAuthentication"
    Trino(host="localhost", catalog_name="c", schema_name="s", user="u", http_scheme="http", engine_version="480")
    assert (fake_trino[1]["port"], fake_trino[1]["auth"]) == (8080, None)


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"password": "p", "http_scheme": "http"}, "only sent over https"),
        ({"password": "p", "access_token": "t"}, "only one of"),
        ({"connection_options": {"auth": object()}}, "named engine parameters"),
        ({"session_properties": {"bad name": "1"}}, "Invalid Trino session property"),
        ({"total_cores": 0}, "total_cores"),
        ({"http_scheme": "ftp"}, "http_scheme"),
    ],
)
def test_constructor_rejects_bad_configuration(fake_trino, kwargs, message):
    with pytest.raises(ValueError, match=message):
        Trino(host="h", catalog_name="c", schema_name="s", user="u", **kwargs)
    assert fake_trino == []


def test_galaxy_profile_defaults(fake_trino):
    engine = StarburstGalaxy(
        host="acme-bench.trino.galaxy.starburst.io",
        catalog_name="lake",
        schema_name="tpch",
        user="me@example.com",
        role="accountadmin",
        password="pw",
    )
    (kwargs,) = fake_trino
    assert (kwargs["port"], kwargs["http_scheme"], kwargs["user"]) == (443, "https", "me@example.com/accountadmin")
    assert kwargs["auth"].args == ("me@example.com/accountadmin", "pw")
    assert engine.ENGINE_ID == "starburst_galaxy"
    with pytest.raises(ValueError, match="already names a role"):
        StarburstGalaxy(
            host="h.galaxy.starburst.io",
            catalog_name="c",
            schema_name="s",
            user="me@example.com/a",
            role="b",
            password="p",
        )


def test_execute_sql_query_drains_and_reports_telemetry():
    cursor = FakeCursor(exec_seconds=0)
    engine = _engine()
    engine.connection = FakeConnection([cursor])
    telemetry = engine.execute_sql_query("SELECT 1")
    assert telemetry["query_id"] == "20261201_000000_00001_abcde"
    assert telemetry["row_count"] == "3" and telemetry["processed_rows"] == "3"
    assert cursor.closed


def test_execute_sql_query_classifies_errors_and_closes_the_cursor():
    cursor = FakeCursor(exec_seconds=0, execute_error=TrinoConnectionError("reset"))
    engine = _engine()
    engine.connection = FakeConnection([cursor])
    with pytest.raises(ExecutionError) as raised:
        engine.execute_sql_query("SELECT 1")
    assert raised.value.category == "connection"
    assert cursor.closed


# --- review findings (PR #16) ---------------------------------------------------------------


def test_wrapped_http_5xx_while_fetching_is_a_connection_error():
    cursor = FakeCursor(exec_seconds=0)
    cursor.rows = None  # iteration raises below

    def failing_iter():
        raise OperationalError("error 503: service unavailable")
        yield  # pragma: no cover

    cursor.__class__ = type("Wrapped503", (FakeCursor,), {"__iter__": lambda self: failing_iter()})
    engine = _engine()
    engine.connection = FakeConnection([cursor])
    with pytest.raises(ExecutionError) as raised:
        engine.execute_sql_query("SELECT 1")
    assert raised.value.category == "connection"


class IgnoresCancel(FakeCursor):
    """A cursor whose execute() keeps running after cancel (e.g. a hung HTTP call)."""

    def cancel(self):
        self.cancel_calls += 1

    def close(self):
        self.closed = True


def test_session_close_never_closes_the_connection_under_a_running_execute(caplog):
    cursor = IgnoresCancel(exec_seconds=3.0)
    engine = _engine(cursor)
    session = engine.open_session()
    handle = session.submit("SELECT 1")
    handle._close_wait_s = 0.1
    with caplog.at_level("WARNING"):
        session.close()
    assert not cursor.closed  # the cursor is still in use by execute()
    assert not engine.connections[0].closed
    assert "still executing" in caplog.text
    assert handle._done.wait(5)
    handle.close()  # a later close really closes the cursor
    assert cursor.closed


def test_handle_close_is_idempotent():
    cursor = FakeCursor()
    handle = _engine(cursor).open_session().submit("SELECT 1")
    assert sum(len(b) for b in handle.batches()) == 3
    handle.close()
    calls = cursor.cancel_calls
    handle.close()
    assert cursor.cancel_calls == calls


@pytest.mark.parametrize(
    ("host", "kwargs", "expected"),
    [
        ("https://trino.example.com", {}, ("trino.example.com", "https", 443)),
        ("http://localhost:18080", {}, ("localhost", "http", 18080)),
        ("http://localhost", {"http_scheme": "https"}, ("localhost", "http", 8080)),
        ("https://trino.example.com/", {"port": 8443}, ("trino.example.com", "https", 8443)),
    ],
)
def test_url_hosts_decide_scheme_and_port(fake_trino, host, kwargs, expected):
    Trino(host=host, catalog_name="c", schema_name="s", user="u", engine_version="483", **kwargs)
    (call,) = fake_trino
    assert (call["host"], call["http_scheme"], call["port"]) == expected


@pytest.mark.parametrize(
    ("host", "kwargs", "message"),
    [
        ("http://trino.example.com", {"password": "p"}, "only sent over https"),
        ("http://trino.example.com:8080", {"port": 9090}, "disagree"),
        ("https://trino.example.com/v1", {}, "must not contain a path"),
        ("ftp://trino.example.com", {}, "hostname or an http"),
    ],
)
def test_url_hosts_are_validated(fake_trino, host, kwargs, message):
    with pytest.raises(ValueError, match=message):
        Trino(host=host, catalog_name="c", schema_name="s", user="u", **kwargs)


@pytest.mark.parametrize("timeout", [0, -1, True, "10"])
def test_request_timeout_must_be_positive(fake_trino, timeout):
    with pytest.raises(ValueError, match="request_timeout"):
        Trino(host="h", catalog_name="c", schema_name="s", user="u", request_timeout=timeout)


def test_galaxy_url_host_is_recognised(fake_trino, caplog):
    with caplog.at_level("WARNING", logger="lakebench.engines.trino"):
        StarburstGalaxy(
            host="https://acme-bench.trino.galaxy.starburst.io",
            catalog_name="c",
            schema_name="s",
            user="me@example.com/r",
            password="p",
        )
    assert "not a Galaxy address" not in caplog.text
    assert fake_trino[-1]["host"] == "acme-bench.trino.galaxy.starburst.io"
    with caplog.at_level("WARNING", logger="lakebench.engines.trino"):
        StarburstGalaxy(host="trino.example.com", catalog_name="c", schema_name="s", user="u/r", password="p")
    assert "not a Galaxy address" in caplog.text
