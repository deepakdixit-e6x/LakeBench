"""ClickHouse engine and session adapter with a fake clickhouse-connect client (task 5.4, T-02/T-03).

These are contract tests, not live qualification; tests/integration/test_clickhouse_live.py
runs the same paths against a real server. clickhouse-connect is not needed here.
"""

import importlib.machinery
import json
import sys
import threading
import time
import types
import uuid

import pytest

from lakebench.engines import clickhouse as clickhouse_module
from lakebench.engines.clickhouse import DEFAULT_QUERY_SETTINGS, ClickHouse, ClickHouseSession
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


class FakeServerError(Exception):
    """Like clickhouse_connect DatabaseError: a server exception with numeric code and name."""

    def __init__(self, message, code, name):
        super().__init__(message)
        self.code = code
        self.name = name


class OperationalError(Exception):
    """Like clickhouse_connect OperationalError raised for transport failures (no server code)."""

    code = None


class ProtocolError(Exception):
    """Like urllib3 ProtocolError: the connection broke while streaming."""


class FakeStream:
    def __init__(self, batches, error=None, events=None):
        self.batches = batches
        self.error = error
        self.entered = False
        self.exited = False
        self.events = events if events is not None else []

    def __enter__(self):
        self.entered = True
        return self

    def __exit__(self, *exc):
        self.exited = True
        self.events.append("stream_closed")

    def __iter__(self):
        for batch in self.batches:
            yield batch
        if self.error is not None:
            raise self.error


class FakeClient:
    """
    Mimics clickhouse-connect's HttpClient: `query_arrow_stream` blocks until the server
    sends the first block (or the query is killed), then streams batches.
    """

    def __init__(
        self, exec_seconds=0.05, batches=((1, 2), (3,)), error=None, stream_error=None, kill_status="finished"
    ):
        self.exec_seconds = exec_seconds
        self.batches = [b if isinstance(b, list) else list(b) for b in batches]
        self.error = error
        self.stream_error = stream_error
        self.kill_status = kill_status
        self.killed = threading.Event()
        self.running = set()
        self.queries = []  # (sql, settings)
        self.commands = []
        self.kills = []
        self.streams = []
        self.events = []
        self.closed = False

    def query_arrow_stream(self, sql, settings=None):
        self.queries.append((sql, dict(settings or {})))
        query_id = (settings or {}).get("query_id")
        self.running.add(query_id)
        try:
            if self.killed.wait(self.exec_seconds):
                raise FakeServerError("Code: 394. Query was cancelled.", 394, "QUERY_WAS_CANCELLED")
            if self.error is not None:
                raise self.error
        finally:
            self.running.discard(query_id)
        stream = FakeStream(self.batches, self.stream_error, self.events)
        self.streams.append(stream)
        return stream

    def query_arrow(self, sql, settings=None):
        raise AssertionError("not used")

    def command(self, sql, settings=None):
        self.commands.append((sql, dict(settings or {})))
        if sql == "SELECT version()":
            return "26.8.52.10"
        return None

    def raw_query(self, statement, fmt=None):
        self.kills.append(statement)
        self.events.append("kill")
        if isinstance(self.kill_status, Exception):
            raise self.kill_status
        query_id = statement.split("'")[1]
        if self.kill_status is None or query_id not in self.running:
            return b""
        self.killed.set()
        return (json.dumps({"kill_status": self.kill_status, "query_id": query_id}) + "\n").encode()

    def close(self):
        self.closed = True


def _engine(client, killer=None, query_settings=None):
    engine = _uninitialized_engine(ClickHouse)
    engine.database = "tpch"
    engine.catalog_name = None
    engine.schema_name = "tpch"
    engine.query_settings = dict(query_settings or {})
    engine.total_cores = None
    engine.compute_size = None
    engine.cancel_timeout_s = 10.0
    engine.extended_engine_metadata = {"connector_version": "1.13.0"}
    engine.client = client
    engine._cancel_client = killer or client
    engine._cancel_client_lock = threading.Lock()
    return engine


def _run(session, *queries, plan=None, **kwargs):
    wl = custom_sql_workload([{"id": f"q{i}", "sql": sql} for i, sql in enumerate(queries, 1)])
    return WorkloadRunner(session, wl, plan or RunPlan(), lakebench_version="test", **kwargs).run()


@pytest.fixture
def fast_kill_retries(monkeypatch):
    monkeypatch.setattr(clickhouse_module, "_KILL_NOT_FOUND_INTERVAL_S", 0.01)


# --- session contract ---------------------------------------------------------------------


def test_session_info_records_database_and_effective_settings_without_server_state():
    client = FakeClient()
    engine = _engine(client, query_settings={"max_threads": "8"})
    session = engine.open_session({"max_memory_usage": 10_000_000, "use_query_cache": False})
    assert isinstance(engine, SessionCapable)
    assert isinstance(session, ClickHouseSession)
    info = session.session_info
    assert (info.engine_id, info.engine_flavor, info.sdk_name, info.sdk_version) == (
        "clickhouse",
        "remote_http",
        "clickhouse-connect",
        "1.13.0",
    )
    assert (info.native_query_handle, info.cancellation) == ("on_submit", "native")
    assert info.settings == {
        "database": "tpch",
        "group_by_use_nulls": "1",
        "join_use_nulls": "1",
        "max_threads": "8",
        "max_memory_usage": "10000000",
        "use_query_cache": "0",
    }
    assert info.compute == {"total_cores": None, "compute_size": None}  # unknown stays unknown
    # Settings travel with each query; opening and closing a session sends nothing.
    session.close()
    assert client.commands == [] and client.queries == []


def test_caller_settings_override_defaults_and_are_recorded():
    session = _engine(FakeClient()).open_session({"join_use_nulls": 0})
    assert session.session_info.settings["join_use_nulls"] == "0"


@pytest.mark.parametrize(
    "settings",
    [{"query_id": "x"}, {"database": "other"}, {"session_id": "s"}, {"param_x": 1}, {"bad-name": 1}, {"x": [1]}],
)
def test_invalid_or_reserved_settings_are_rejected(settings):
    with pytest.raises(ExecutionError) as error:
        _engine(FakeClient()).open_session(settings)
    assert error.value.category == "client"


def test_query_id_is_known_at_submit_and_sent_with_the_query():
    client = FakeClient(exec_seconds=0.3)
    session = _engine(client).open_session({"max_threads": 4})
    started = time.monotonic()
    handle = session.submit("SELECT * FROM tpch.lineitem")
    assert time.monotonic() - started < 0.2  # did not wait for the first block
    uuid.UUID(handle.native_id)
    assert [len(b) for b in handle.batches()] == [2, 1]
    handle.close()
    ((sql, settings),) = client.queries
    assert sql == "SELECT * FROM tpch.lineitem"
    assert settings == dict(DEFAULT_QUERY_SETTINGS, max_threads="4", query_id=handle.native_id)
    assert client.streams[0].exited
    assert client.kills == []  # fully drained: nothing to kill on close
    assert handle.cancel() == CancelOutcome.ALREADY_COMPLETED


def test_each_query_gets_a_new_id():
    client = FakeClient(exec_seconds=0)
    result = _run(_engine(client).open_session(), "SELECT 1", "SELECT 2")
    ids = [a.native_id for a in result.attempts]
    assert len(set(ids)) == 2 and [s["query_id"] for _, s in client.queries] == ids
    assert [a.row_count for a in result.attempts] == [3, 3]
    assert result.attempts[0].engine_id == "clickhouse"


def test_statement_runs_as_command():
    client = FakeClient()
    handle = _engine(client).open_session().submit("SYSTEM DROP QUERY CACHE", kind="statement")
    assert list(handle.batches()) == []
    handle.close()
    ((sql, settings),) = client.commands
    assert sql == "SYSTEM DROP QUERY CACHE" and settings["query_id"] == handle.native_id


# --- cancellation -------------------------------------------------------------------------


def test_deadline_kills_by_query_id_from_the_separate_client_and_confirms():
    client = FakeClient(exec_seconds=5)
    killer = FakeClient()
    killer.running = client.running
    killer.killed = client.killed
    result = _run(_engine(client, killer=killer).open_session(), "SELECT 1", plan=RunPlan(query_timeout_s=0.1))
    (attempt,) = result.attempts
    assert (attempt.status, attempt.cancel_outcome) == ("timed_out", "confirmed")
    assert attempt.client_duration_ns < 2_000_000_000
    assert killer.kills == [f"KILL QUERY WHERE query_id = '{attempt.native_id}' SYNC"]
    assert client.kills == []


def test_caller_cancellation_during_execution():
    client = FakeClient(exec_seconds=5)
    token = CancellationToken()
    threading.Timer(0.1, token.cancel).start()
    result = _run(_engine(client).open_session(), "SELECT 1", "SELECT 2", cancellation=token)
    assert [(a.status, a.cancel_outcome) for a in result.attempts] == [("cancelled", "confirmed")]
    assert result.outcome == "cancelled"


def test_pending_kill_is_reported_as_requested():
    client = FakeClient(exec_seconds=5, kill_status="waiting")
    handle = _engine(client).open_session().submit("SELECT 1")
    deadline = time.monotonic() + 2
    while not client.running and time.monotonic() < deadline:
        time.sleep(0.005)
    assert handle.cancel() == CancelOutcome.REQUESTED
    with pytest.raises(ExecutionError):
        list(handle.batches())
    handle.close()


def test_kill_that_finds_nothing_is_unknown_while_the_result_is_unread(fast_kill_retries):
    client = FakeClient(exec_seconds=0.5, kill_status=None)
    handle = _engine(client).open_session().submit("SELECT 1")
    assert handle.cancel() == CancelOutcome.UNKNOWN
    assert len(client.kills) == clickhouse_module._KILL_NOT_FOUND_ATTEMPTS  # retried: may not be registered yet
    list(handle.batches())
    handle.close()


def test_failed_kill_call_is_unknown():
    client = FakeClient(exec_seconds=0.3, kill_status=OperationalError("connection refused"))
    handle = _engine(client).open_session().submit("SELECT 1")
    assert handle.cancel() == CancelOutcome.UNKNOWN
    list(handle.batches())
    handle.close()


def test_kill_on_an_already_drained_query_reports_already_completed(fast_kill_retries):
    client = FakeClient(exec_seconds=0)
    engine = _engine(client)
    handle = engine.open_session().submit("SELECT 1")
    list(handle.batches())
    assert engine.kill_query(handle.native_id, finished=lambda: True) == CancelOutcome.ALREADY_COMPLETED


def test_closing_an_unread_result_kills_the_query():
    client = FakeClient(exec_seconds=0)
    handle = _engine(client).open_session().submit("SELECT 1")
    time.sleep(0.05)  # first block received, nothing read
    client.running.add(handle.native_id)  # still running on the server
    handle.close()
    # Review fix 2: the stream is closed first, then a single ASYNC kill keeps close bounded.
    assert client.kills == [f"KILL QUERY WHERE query_id = '{handle.native_id}' ASYNC"]
    assert client.events == ["stream_closed", "kill"]


def test_kill_only_interpolates_uuids():
    with pytest.raises(ValueError):
        _engine(FakeClient()).kill_query("x' OR 1=1 --")


# --- error classification ------------------------------------------------------------------


def test_server_error_is_a_failed_engine_error_with_the_clickhouse_code():
    client = FakeClient(error=FakeServerError("Code: 62. Syntax error", 62, "SYNTAX_ERROR"))
    result = _run(_engine(client).open_session(), "SELEC 1")
    (attempt,) = result.attempts
    assert (attempt.status, attempt.error.category, attempt.error.code) == ("failed", "engine", "SYNTAX_ERROR")
    uuid.UUID(attempt.native_id)


@pytest.mark.parametrize(
    "error",
    [OperationalError("Error executing HTTP request"), ConnectionResetError("reset"), ProtocolError("broken")],
)
def test_connection_errors_are_unknown_and_never_retried(error):
    client = FakeClient(error=error)
    result = _run(_engine(client).open_session(), "SELECT 1", plan=RunPlan(max_attempts=3))
    assert [(a.status, a.error.category) for a in result.attempts] == [("unknown", "connection")]
    assert len(client.queries) == 1
    assert result.attempts[0].native_id == client.queries[0][1]["query_id"]


def test_broken_stream_is_a_connection_error():
    client = FakeClient(exec_seconds=0, stream_error=ProtocolError("Connection broken: IncompleteRead"))
    result = _run(_engine(client).open_session(), "SELECT 1")
    (attempt,) = result.attempts
    assert (attempt.status, attempt.error.category) == ("unknown", "connection")
    # A broken connection does not prove the server stopped: close kills it (ASYNC, once).
    assert client.kills == [f"KILL QUERY WHERE query_id = '{attempt.native_id}' ASYNC"]


# --- review fixes (PR #15) -------------------------------------------------------------------


def _wait_running(client):
    deadline = time.monotonic() + 2
    while not client.running and time.monotonic() < deadline:
        time.sleep(0.005)


def test_cant_cancel_is_unknown_and_a_complete_result_stays_succeeded():
    # Review fix 1: only `finished` confirms and only `waiting`/`pending` mean requested.
    client = FakeClient(exec_seconds=0.4, kill_status="cant_cancel")
    client.killed = threading.Event()  # cant_cancel: the query keeps running

    def raw_query(statement, fmt=None):
        client.kills.append(statement)
        return (json.dumps({"kill_status": "cant_cancel"}) + "\n").encode()

    client.raw_query = raw_query
    result = _run(_engine(client).open_session(), "SELECT 1", plan=RunPlan(query_timeout_s=0.1))
    (attempt,) = result.attempts
    assert (attempt.status, attempt.cancel_outcome, attempt.row_count) == ("succeeded", "unknown", 3)
    assert attempt.extensions["lakebench"] == {"deadline_exceeded": True}


@pytest.mark.parametrize("status, outcome", [("pending", "requested"), ("waiting", "requested"), ("other", "unknown")])
def test_kill_statuses_map_to_outcomes(status, outcome):
    client = FakeClient(exec_seconds=5, kill_status=status)
    handle = _engine(client).open_session().submit("SELECT 1")
    _wait_running(client)
    assert handle.cancel().value == outcome
    client.killed.set()
    with pytest.raises(ExecutionError):
        list(handle.batches())
    handle.close()


class ArrowInvalid(Exception):
    """Like pyarrow.lib.ArrowInvalid: a client-side decode error, no server code."""


def test_client_decode_error_still_kills_on_close():
    # Review fix 3: a decode error does not end the server query, so close kills it.
    client = FakeClient(exec_seconds=0, stream_error=ArrowInvalid("Invalid IPC message"))
    result = _run(_engine(client).open_session(), "SELECT 1")
    (attempt,) = result.attempts
    assert (attempt.status, attempt.error.category) == ("failed", "client")
    assert client.kills == [f"KILL QUERY WHERE query_id = '{attempt.native_id}' ASYNC"]
    assert client.events == ["stream_closed", "kill"]


def test_server_error_mid_stream_needs_no_kill():
    client = FakeClient(
        exec_seconds=0, stream_error=FakeServerError("Code: 241. Memory limit", 241, "MEMORY_LIMIT_EXCEEDED")
    )
    result = _run(_engine(client).open_session(), "SELECT 1")
    (attempt,) = result.attempts
    assert (attempt.status, attempt.error.code) == ("failed", "MEMORY_LIMIT_EXCEEDED")
    assert client.kills == []


def test_cancel_after_a_server_error_is_already_completed_without_a_kill():
    # Review fix 4: no ~1 s not-found retry loop for a query the server already ended.
    client = FakeClient(error=FakeServerError("Code: 62. Syntax error", 62, "SYNTAX_ERROR"))
    handle = _engine(client).open_session().submit("SELEC 1")
    with pytest.raises(ExecutionError):
        list(handle.batches())
    started = time.monotonic()
    assert handle.cancel() == CancelOutcome.ALREADY_COMPLETED
    assert time.monotonic() - started < 0.05
    handle.close()
    assert client.kills == []


def test_close_stays_bounded_when_the_kill_is_slow():
    client = FakeClient(exec_seconds=0)

    def slow_kill(statement, fmt=None):
        client.kills.append(statement)
        time.sleep(0.2)
        return b""

    client.raw_query = slow_kill
    handle = _engine(client).open_session().submit("SELECT 1")
    time.sleep(0.05)
    started = time.monotonic()
    handle.close()
    assert time.monotonic() - started < 0.5  # one ASYNC attempt, no not-found retries
    assert len(client.kills) == 1


# --- legacy engine methods -----------------------------------------------------------------


class _Batch(list):
    @property
    def num_rows(self):
        return len(self)


def test_execute_sql_query_drains_and_returns_string_telemetry():
    client = FakeClient(exec_seconds=0, batches=(_Batch([1, 2]), _Batch([3])))
    telemetry = _engine(client).execute_sql_query("SELECT 1")
    uuid.UUID(telemetry["query_id"])
    assert telemetry == {"query_id": telemetry["query_id"], "row_count": "3"}
    assert client.queries[0][1]["query_id"] == telemetry["query_id"]


def test_execute_sql_query_classifies_connection_errors():
    client = FakeClient(error=OperationalError("Error executing HTTP request"))
    with pytest.raises(ExecutionError) as error:
        _engine(client).execute_sql_query("SELECT 1")
    assert error.value.category == "connection" and error.value.native_id


# --- construction --------------------------------------------------------------------------


@pytest.fixture
def fake_module(monkeypatch):
    created = []

    def get_client(**kwargs):
        created.append(kwargs)
        return FakeClient()

    module = types.ModuleType("clickhouse_connect")
    module.__spec__ = importlib.machinery.ModuleSpec("clickhouse_connect", None)
    module.get_client = get_client
    monkeypatch.setitem(sys.modules, "clickhouse_connect", module)
    return created


def test_constructor_builds_a_sessionless_non_retrying_tls_client(fake_module):
    engine = ClickHouse(host="ch.example", database="tpch", username="bench", password="pw")
    (kwargs,) = fake_module
    assert kwargs == {
        "host": "ch.example",
        "port": 8443,
        "database": "tpch",
        "secure": True,
        "autogenerate_session_id": False,
        "query_retries": 0,
        "username": "bench",
        "password": "pw",
    }
    assert engine.version == "26.8.52.10"  # from SELECT version()
    assert (engine.catalog_name, engine.schema_name) == (None, "tpch")
    assert engine.get_total_cores() is None and engine.get_compute_size() == "unknown"
    engine.open_session()  # the cancel client is created lazily, on first cancel
    assert len(fake_module) == 1


def test_constructor_access_token_plaintext_port_and_supplied_metadata(fake_module):
    engine = ClickHouse(
        host="localhost",
        access_token="jwt",
        secure=False,
        engine_version="25.8",
        total_cores=16,
        compute_size="16vCPU",
        client_options={"connect_timeout": 5},
    )
    (kwargs,) = fake_module
    assert kwargs["port"] == 8123 and kwargs["access_token"] == "jwt" and "password" not in kwargs
    assert kwargs["connect_timeout"] == 5
    assert (engine.version, engine.get_total_cores(), engine.get_compute_size()) == ("25.8", 16, "16vCPU")
    assert engine._killer() is not engine.client
    assert fake_module[1]["send_receive_timeout"] == 10


@pytest.mark.parametrize("key", ["generic_args", "headers"])
def test_client_options_cannot_override_session_or_retry_options(fake_module, key):
    # Review fix 5.
    with pytest.raises(ValueError, match=key):
        ClickHouse(host="h", password="p", client_options={key: {"query_retries": 2}})


@pytest.mark.parametrize("value", [0, -1, True, "5", float("nan")])
def test_cancel_timeout_must_be_positive(fake_module, value):
    # Review fix 6.
    with pytest.raises(ValueError, match="cancel_timeout_s"):
        ClickHouse(host="h", password="p", cancel_timeout_s=value)


def test_cancel_timeout_keeps_fractions_and_is_capped(fake_module):
    engine = ClickHouse(host="h", password="p", cancel_timeout_s=0.5)
    assert engine.cancel_timeout_s == 0.5
    killer = engine._killer()
    # get_client() truncates timeouts to int (0 disables them), so it gets the ceiling...
    assert (fake_module[1]["connect_timeout"], fake_module[1]["send_receive_timeout"]) == (1, 1)
    urllib3 = pytest.importorskip("urllib3")
    # ...and the exact value is set on the client's timeout.
    assert isinstance(killer.timeout, urllib3.Timeout)
    assert (killer.timeout.connect_timeout, killer.timeout.read_timeout) == (0.5, 0.5)
    capped = ClickHouse(host="h", password="p", cancel_timeout_s=100)
    assert capped.cancel_timeout_s == clickhouse_module.MAX_CANCEL_TIMEOUT_S
    assert 2 * clickhouse_module.MAX_CANCEL_TIMEOUT_S < 30  # runner watcher join


@pytest.mark.parametrize(
    "kwargs, message",
    [
        ({"host": "h"}, "password"),
        ({"host": "h", "password": "p", "access_token": "t"}, "either"),
        ({"host": "", "password": "p"}, "host"),
        ({"host": "h", "password": "p", "client_options": {"session_id": "s"}}, "session_id"),
        ({"host": "h", "password": "p", "query_settings": {"query_id": "x"}}, "managed"),
        ({"host": "h", "password": "p", "total_cores": 0}, "total_cores"),
    ],
)
def test_constructor_validation(fake_module, kwargs, message):
    with pytest.raises(ValueError, match=message):
        ClickHouse(**kwargs)
    assert fake_module == []  # nothing connects before validation passes


def test_missing_sdk_names_the_extra(monkeypatch):
    monkeypatch.setattr(ClickHouse, "missing_dependencies", classmethod(lambda cls: ["clickhouse_connect"]))
    with pytest.raises(ImportError, match=r"lakebench\[clickhouse\]"):
        ClickHouse(host="h", password="p")


# --- benchmark registration and rendering ---------------------------------------------------


def _bench(benchmark_class, database):
    engine = _uninitialized_engine(ClickHouse)
    engine.schema_name = database
    return benchmark_class(engine=engine, scenario_name="render")


@pytest.mark.parametrize("benchmark_name, count", [("TPCH", 22), ("TPCDS", 103), ("ClickBench", 43)])
def test_registered_and_every_query_renders_for_clickhouse(benchmark_name, count):
    import lakebench.benchmarks as benchmarks

    benchmark_class = getattr(benchmarks, benchmark_name)
    assert benchmark_class.BENCHMARK_IMPL_REGISTRY[ClickHouse] is None
    bench = _bench(benchmark_class, "bench_db")
    rendered = {q: bench._return_query_definition(q) for q in bench.QUERY_REGISTRY}
    assert len(rendered) == count


def test_tables_are_qualified_as_database_dot_table():
    from lakebench.benchmarks import TPCH

    sql = _bench(TPCH, "tpch_sf1")._return_query_definition("q3")
    assert "FROM tpch_sf1.customer AS customer" in sql
    assert "tpch_sf1.lineitem" in sql and "tpch_sf1.orders" in sql


def test_load_modes_are_rejected():
    from lakebench.benchmarks import TPCH

    with pytest.raises(NotImplementedError):
        _bench(TPCH, "tpch").run(mode="load")
