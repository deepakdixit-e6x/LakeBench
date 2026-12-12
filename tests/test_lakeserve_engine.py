"""Lakeserve engine and session adapter against a fake Spark Connect client (no PySpark needed)."""

import sys
import threading
import time
import types

import pyarrow as pa
import pytest

from lakebench.execution import CancelOutcome, ExecutionError, RunPlan, WorkloadRunner, custom_sql_workload


class FakeError(Exception):
    """A PySpark Spark Connect error: the class name drives classification, as in PySpark."""

    def __init__(self, message, condition=None):
        super().__init__(message)
        self._condition = condition

    def getCondition(self):
        return self._condition


SparkConnectException = type("SparkConnectException", (Exception,), {})
# PySpark's hierarchy: SparkConnectGrpcException derives from SparkConnectException.
SparkConnectGrpcException = type("SparkConnectGrpcException", (FakeError, SparkConnectException), {})
AnalysisException = type("AnalysisException", (SparkConnectGrpcException,), {})
RetriesExceeded = type("RetriesExceeded", (Exception,), {})


class FakePlanPart:
    def __init__(self):
        self.value = None

    def CopyFrom(self, value):
        self.value = value


class FakePlan:
    def __init__(self):
        self.root = FakePlanPart()
        self.command = FakePlanPart()


class FakeRequest:
    def __init__(self, session_id):
        self.session_id = session_id
        self.operation_id = ""
        self.plan = FakePlan()


class FakeStructType:
    """PySpark's StructType as the result stream announces it (matched by class name)."""

    def __init__(self, names):
        self.names = names


FakeStructType.__name__ = "StructType"


class FakeServer:
    """Answers each SQL text with a script: a list of batches, an exception, or a callable."""

    def __init__(self):
        self.version = "0.2.1"
        self.responses = {}
        self.requests = []
        self.running = set()
        self.interrupts = []
        self.unknown_settings = set()
        #: Operations the server reports as interrupted (None: whatever is running).
        self.interruptible = None
        #: Seconds an interrupt call blocks (an unreachable server that PySpark keeps retrying).
        self.interrupt_delay_s = 0

    def respond(self, sql, response):
        self.responses[sql] = response

    def execute(self, request):
        kind, sql = request.plan.root.value or request.plan.command.value
        self.requests.append((kind, sql, request.operation_id))
        if sql == "SELECT version() AS version":
            response = [pa.record_batch({"version": [self.version]})]
        else:
            response = self.responses.get(sql, [pa.record_batch({"x": [1, 2, 3]})])
        if isinstance(response, Exception):
            raise response
        self.running.add(request.operation_id)
        try:
            names = response[0].schema.names if isinstance(response, list) and response else []
            yield FakeStructType(names)
            if callable(response):
                yield from response(request.operation_id)
            else:
                yield from response
            yield {"metrics": True}
        finally:
            self.running.discard(request.operation_id)


class FakeChannel:
    closed = False

    def close(self):
        self.closed = True


class FakeClient:
    def __init__(self, server, session_id):
        self.server = server
        self.session_id = session_id
        self._channel = FakeChannel()
        self.released = False

    def release_session(self):
        self.released = True

    def close(self):
        # PySpark 4.0/4.1: also shuts down the thread pool every client shares. The engine replaces it.
        raise AssertionError("SparkConnectClient.close() must be replaced by the engine")

    def _execute_plan_request_with_metadata(self):
        return FakeRequest(self.session_id)

    def _execute_and_fetch_as_iterator(self, request, observations):
        assert observations == {}
        return self.server.execute(request)


class FakeConf:
    def __init__(self, server):
        self.server = server
        self.values = {}

    def set(self, name, value):
        if name in self.server.unknown_settings:
            raise AnalysisException(f'Config value "{name}" not found on LakeserveOptions')
        self.values[name] = value


class FakeSpark:
    count = 0

    def __init__(self, server, url):
        FakeSpark.count += 1
        self.url = url
        self.server = server
        self.client = FakeClient(server, f"session-{FakeSpark.count}")
        self.conf = FakeConf(server)

    def interruptOperation(self, op_id):
        self.server.interrupts.append(op_id)
        if self.server.interrupt_delay_s:
            time.sleep(self.server.interrupt_delay_s)
        allowed = self.server.running if self.server.interruptible is None else self.server.interruptible
        return [op_id] if op_id in allowed else []

    def stop(self):
        # PySpark 4.0/4.1 shut down a thread pool shared by every session here: never called.
        raise AssertionError("SparkSession.stop() must not be used")

    @property
    def stopped(self):
        return self.client.released and self.client._channel.closed and self.client._closed


class FakeSQL:
    def __init__(self, sql):
        self.sql = sql

    def plan(self, client):
        return ("relation", self.sql)

    def command(self, client):
        return ("command", self.sql)


@pytest.fixture
def server(monkeypatch):
    """Installs fake `pyspark.sql.connect.{session,plan}` modules backed by one fake server."""
    server = FakeServer()
    server.sessions = []

    class Builder:
        def __getattr__(self, name):
            # builder.remote(...).create() registers the process's default and active session.
            raise AssertionError("SparkSession.builder must not be used")

    def connect(connection):
        if getattr(server, "refuse_connections", False):
            raise SparkConnectGrpcException("<_InactiveRpcError: StatusCode.UNAVAILABLE failed to connect>")
        spark = FakeSpark(server, connection)
        server.sessions.append(spark)
        return spark

    session_module = types.ModuleType("pyspark.sql.connect.session")
    session_module.SparkSession = type(
        "SparkSession", (), {"builder": Builder(), "__new__": lambda cls, connection: connect(connection)}
    )
    plan_module = types.ModuleType("pyspark.sql.connect.plan")
    plan_module.SQL = FakeSQL
    from lakebench.engines.lakeserve import Lakeserve

    # The fake modules have no import spec, so the dependency check is not what is tested here.
    monkeypatch.setattr(Lakeserve, "REQUIRED_MODULES", ())
    for name, module in {
        "pyspark": types.ModuleType("pyspark"),
        "pyspark.sql": types.ModuleType("pyspark.sql"),
        "pyspark.sql.connect": types.ModuleType("pyspark.sql.connect"),
        "pyspark.sql.connect.session": session_module,
        "pyspark.sql.connect.plan": plan_module,
    }.items():
        monkeypatch.setitem(sys.modules, name, module)
    return server


def _engine(**kwargs):
    from lakebench.engines.lakeserve import Lakeserve

    values = dict(host="lakeserve.internal", catalog_name="glue", schema_name="tpch_sf1", password="p@ss;word")
    values.update(kwargs)
    return Lakeserve(**values)


# --- construction ---------------------------------------------------------------------------


def test_connects_with_the_password_and_reads_the_server_version(server):
    engine = _engine()
    (spark,) = server.sessions
    assert spark.url == "sc://lakeserve.internal:15002/;password=p%40ss%3Bword"
    assert engine.version == "0.2.1"
    assert spark.conf.values == {"lakeserve.reuse.rows": "false"}
    metadata = engine.extended_engine_metadata
    assert metadata["auth_method"] == "password" and metadata["sql_rendering_dialect"] == "spark"
    assert metadata["session_settings"] == "lakeserve.reuse.rows=false"
    assert "p@ss" not in repr(metadata)
    assert (engine.catalog_name, engine.schema_name, engine.SQLGLOT_DIALECT) == ("glue", "tpch_sf1", "spark")


def test_url_without_password_and_with_tls(server):
    _engine(password=None, port=443, use_ssl=True)
    assert server.sessions[0].url == "sc://lakeserve.internal:443/;use_ssl=true"
    _engine(password=None)
    assert server.sessions[1].url == "sc://lakeserve.internal:15002"


def test_session_settings_override_the_defaults(server):
    engine = _engine(session_settings={"lakeserve.reuse.rows": True, "spark.sql.ansi.enabled": False})
    assert engine.session_settings == {"lakeserve.reuse.rows": "true", "spark.sql.ansi.enabled": "false"}
    assert server.sessions[0].conf.values == engine.session_settings


def test_configured_version_is_kept_but_the_server_is_still_checked(server):
    engine = _engine(engine_version="0.2.1-custom")
    assert engine.version == "0.2.1-custom"
    assert ("relation", "SELECT version() AS version") == server.requests[0][:2]


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"host": ""}, "host"),
        ({"host": "sc://lakeserve:15002"}, "hostname or IP address"),
        ({"host": "lakeserve:15002"}, "hostname or IP address"),
        ({"catalog_name": " "}, "catalog_name"),
        ({"schema_name": None}, "schema_name"),
        ({"port": 0}, "port"),
        ({"port": True}, "port"),
        ({"total_cores": 0}, "total_cores"),
        ({"session_settings": {"bad name": "1"}}, "setting name"),
    ],
)
def test_invalid_arguments_are_rejected_before_connecting(server, kwargs, message):
    with pytest.raises(ValueError, match=message):
        _engine(**kwargs)
    assert server.sessions == []


def test_unreachable_server_is_a_connection_error(server):
    server.refuse_connections = True
    with pytest.raises(ExecutionError) as raised:
        _engine()
    assert (raised.value.category, raised.value.code) == ("connection", "UNAVAILABLE")


def test_rejected_password_fails_construction_and_releases_the_session(server):
    original = server.execute

    def execute(request):
        raise SparkConnectGrpcException("<_InactiveRpcError: StatusCode.UNAUTHENTICATED a password is required>")
        yield  # pragma: no cover

    server.execute = lambda request: (
        execute(request) if request.plan.root.value[1].startswith("SELECT version") else original(request)
    )
    with pytest.raises(ExecutionError) as raised:
        _engine(password="wrong")
    assert (raised.value.category, raised.value.code) == ("engine", "UNAUTHENTICATED")
    assert server.sessions[0].stopped


def test_client_close_closes_only_its_own_channel(server):
    engine = _engine()
    client = engine.spark.client
    client.close()  # as SparkSession.__del__ would: no shared-pool shutdown (FakeClient.close raises)
    assert client._channel.closed and client._closed and not client.released


def test_load_methods_are_not_supported(server):
    engine = _engine()
    for method in (engine.load_parquet_to_delta, engine.load_delimited_to_delta):
        with pytest.raises(NotImplementedError, match="existing Iceberg tables"):
            method()


# --- legacy engine methods ------------------------------------------------------------------


def test_execute_sql_query_counts_rows_and_reports_the_operation_id(server):
    engine = _engine()
    server.respond("SELECT * FROM t", [pa.record_batch({"a": [1, 2]}), pa.record_batch({"a": [3]})])
    telemetry = engine.execute_sql_query("SELECT * FROM t")
    assert telemetry["row_count"] == "3"
    assert telemetry["query_id"] == server.requests[-1][2]


def test_execute_sql_query_can_return_a_dataframe(server):
    pytest.importorskip("pandas")
    engine = _engine()
    server.respond("SELECT * FROM t", [pa.record_batch({"a": [1, 2]})])
    frame = engine.execute_sql_query("SELECT * FROM t", return_data=True)
    assert frame["a"].tolist() == [1, 2]
    server.respond("SELECT * FROM empty", lambda op_id: iter(()))
    assert engine.execute_sql_query("SELECT * FROM empty", return_data=True).empty


def test_statements_are_sent_as_sql_commands(server):
    engine = _engine()
    telemetry = engine.execute_sql_statement("CREATE DATABASE IF NOT EXISTS glue.x")
    assert server.requests[-1][:2] == ("command", "CREATE DATABASE IF NOT EXISTS glue.x")
    assert telemetry == {"query_id": server.requests[-1][2]}


# --- sessions and query handles -------------------------------------------------------------


def test_each_session_is_a_new_spark_connect_session_with_its_settings(server):
    engine = _engine(session_settings={"lakeserve.reuse.enabled": "false"})
    session = engine.open_session({"lakeserve.max_staleness_secs": 30})
    spark = server.sessions[-1]
    assert spark is not engine.spark and spark.client.session_id != engine.spark.client.session_id
    assert spark.conf.values == {
        "lakeserve.reuse.rows": "false",
        "lakeserve.reuse.enabled": "false",
        "lakeserve.max_staleness_secs": "30",
    }
    info = session.session_info
    assert (info.engine_id, info.engine_flavor, info.sdk_name) == ("lakeserve", "lakeserve", "pyspark")
    assert (info.native_query_handle, info.cancellation, info.engine_version) == ("on_submit", "native", "0.2.1")
    assert info.settings == {
        "catalog": "glue",
        "schema": "tpch_sf1",
        "lakeserve.reuse.rows": "false",
        "lakeserve.reuse.enabled": "false",
        "lakeserve.max_staleness_secs": "30",
    }
    session.close()
    assert spark.stopped and not engine.spark.stopped


def test_boolean_session_settings_are_sent_in_lower_case(server):
    engine = _engine()
    session = engine.open_session({"spark.sql.ansi.enabled": False})
    assert server.sessions[-1].conf.values["spark.sql.ansi.enabled"] == "false"
    assert session.session_info.settings["spark.sql.ansi.enabled"] == "false"


def test_invalid_setting_names_fail_before_connecting(server):
    engine = _engine()
    with pytest.raises(ExecutionError) as raised:
        engine.open_session({"no spaces": "1"})
    assert raised.value.category == "client"
    assert len(server.sessions) == 1


def test_a_setting_the_server_rejects_fails_when_opening(server):
    engine = _engine()
    server.unknown_settings.add("lakeserve.nope")
    with pytest.raises(ExecutionError) as raised:
        engine.open_session({"lakeserve.nope": "1"})
    assert (raised.value.category, raised.value.code) == ("engine", "AnalysisException")
    assert server.sessions[-1].stopped


def test_native_id_is_the_operation_id_and_known_on_submit(server):
    session = _engine().open_session()
    server.respond("SELECT 1", [pa.record_batch({"one": [1]})])
    handle = session.submit("SELECT 1")
    assert handle.native_id and server.requests[-1][1] == "SELECT version() AS version"  # not sent yet
    batches = list(handle.batches())
    assert [batch.num_rows for batch in batches] == [1]  # schema and metrics messages are skipped
    assert server.requests[-1] == ("relation", "SELECT 1", handle.native_id)
    assert handle.cancel() == CancelOutcome.ALREADY_COMPLETED
    handle.close()
    session.close()


def test_batches_can_only_be_read_once(server):
    handle = _engine().open_session().submit("SELECT 1")
    list(handle.batches())
    with pytest.raises(ExecutionError, match="once"):
        list(handle.batches())


def test_cancel_before_the_stream_starts_never_sends_the_query(server):
    handle = _engine().open_session().submit("SELECT 1")
    assert handle.cancel() == CancelOutcome.REQUESTED
    with pytest.raises(ExecutionError) as raised:
        list(handle.batches())
    assert raised.value.code == "OPERATION_CANCELED"
    assert all(request[1] != "SELECT 1" for request in server.requests)


def _blocking(release):
    def response(op_id):
        yield pa.record_batch({"x": [1]})
        while not release.wait(0.01):
            pass
        raise SparkConnectGrpcException("[OPERATION_CANCELED] Operation has been canceled.", "OPERATION_CANCELED")

    return response


def test_cancel_interrupts_the_running_operation(server):
    release = threading.Event()
    server.respond("SELECT slow", _blocking(release))
    session = _engine().open_session()
    handle = session.submit("SELECT slow")
    seen = {}

    def consume():
        try:
            for batch in handle.batches():
                seen.setdefault("rows", 0)
                seen["rows"] += len(batch)
        except ExecutionError as error:
            seen["error"] = error

    consumer = threading.Thread(target=consume)
    consumer.start()
    while handle.native_id not in server.running:
        time.sleep(0.01)
    assert handle.cancel() == CancelOutcome.CONFIRMED
    assert server.interrupts == [handle.native_id]
    release.set()
    consumer.join(5)
    assert seen["rows"] == 1
    assert (seen["error"].category, seen["error"].code, seen["error"].native_id) == (
        "engine",
        "OPERATION_CANCELED",
        handle.native_id,
    )
    handle.close()
    assert server.interrupts == [handle.native_id]  # close does not interrupt again


def test_cancel_reports_unknown_when_the_server_never_lists_the_operation(server, monkeypatch):
    from lakebench.engines import lakeserve

    monkeypatch.setattr(lakeserve, "_CANCEL_RETRY_S", 0.05)
    release = threading.Event()
    server.respond("SELECT slow", _blocking(release))
    server.interruptible = set()
    handle = _engine().open_session().submit("SELECT slow")
    stream = handle.batches()
    next(stream)
    assert handle.cancel() == CancelOutcome.UNKNOWN
    assert len(server.interrupts) >= 2  # retried
    release.set()
    with pytest.raises(ExecutionError):
        list(stream)


def test_closing_an_unfinished_handle_interrupts_it(server):
    release = threading.Event()
    server.respond("SELECT slow", _blocking(release))
    handle = _engine().open_session().submit("SELECT slow")
    stream = handle.batches()
    next(stream)
    handle.close()
    assert server.interrupts == [handle.native_id]
    handle.close()
    assert server.interrupts == [handle.native_id]


def test_closing_the_session_closes_its_handles(server):
    release = threading.Event()
    server.respond("SELECT slow", _blocking(release))
    session = _engine().open_session()
    handle = session.submit("SELECT slow")
    next(handle.batches())
    session.close()
    assert server.interrupts == [handle.native_id]
    assert server.sessions[-1].stopped


def _failing_after_one_batch(op_id):
    yield pa.record_batch({"x": [1]})
    raise SparkConnectGrpcException("<_MultiThreadedRendezvous: StatusCode.UNAVAILABLE>")


def test_a_failed_stream_is_over_so_close_and_cancel_send_no_interrupt(server):
    server.respond("SELECT boom", _failing_after_one_batch)
    handle = _engine().open_session().submit("SELECT boom")
    with pytest.raises(ExecutionError):
        list(handle.batches())
    assert not handle.executing
    assert handle.cancel() == CancelOutcome.ALREADY_COMPLETED
    handle.close()
    assert server.interrupts == []


def test_cancel_is_bounded_when_the_interrupt_call_hangs(server, monkeypatch):
    from lakebench.engines import lakeserve

    monkeypatch.setattr(lakeserve, "_CANCEL_RETRY_S", 0.2)
    release = threading.Event()
    server.respond("SELECT slow", _blocking(release))
    server.interrupt_delay_s = 3
    handle = _engine().open_session().submit("SELECT slow")
    next(handle.batches())
    started = time.monotonic()
    assert handle.cancel() == CancelOutcome.UNKNOWN
    assert time.monotonic() - started < 1
    release.set()


def test_close_interrupts_again_after_an_unconfirmed_cancel(server, monkeypatch):
    from lakebench.engines import lakeserve

    monkeypatch.setattr(lakeserve, "_CANCEL_RETRY_S", 0.05)
    release = threading.Event()
    server.respond("SELECT slow", _blocking(release))
    server.interruptible = set()  # the server has not registered it yet
    handle = _engine().open_session().submit("SELECT slow")
    next(handle.batches())
    assert handle.cancel() == CancelOutcome.UNKNOWN
    sent = len(server.interrupts)
    server.interruptible = None  # now it has
    handle.close()
    assert len(server.interrupts) == sent + 1
    release.set()


def test_engine_errors_carry_the_spark_error_condition(server):
    server.respond("SELECT nope", AnalysisException("cannot resolve attribute", "UNRESOLVED_COLUMN"))
    handle = _engine().open_session().submit("SELECT nope")
    with pytest.raises(ExecutionError) as raised:
        list(handle.batches())
    assert (raised.value.category, raised.value.code, raised.value.native_id) == (
        "engine",
        "UNRESOLVED_COLUMN",
        handle.native_id,
    )


@pytest.mark.parametrize(
    ("error", "category", "code"),
    [
        (RetriesExceeded("retries exceeded"), "connection", "RetriesExceeded"),
        (SparkConnectGrpcException("<_MultiThreadedRendezvous: StatusCode.UNAVAILABLE>"), "connection", "UNAVAILABLE"),
        (SparkConnectGrpcException("StatusCode.DEADLINE_EXCEEDED"), "connection", "DEADLINE_EXCEEDED"),
        (SparkConnectGrpcException("<_InactiveRpcError: StatusCode.UNAUTHENTICATED>"), "engine", "UNAUTHENTICATED"),
        (
            SparkConnectGrpcException("(SparkSQLException) [OPERATION_CANCELED] canceled"),
            "engine",
            "OPERATION_CANCELED",
        ),
        (AnalysisException("plain"), "engine", "AnalysisException"),
        (ValueError("decode failed"), "client", "ValueError"),
    ],
)
def test_error_classification(error, category, code):
    from lakebench.engines.lakeserve import classify_lakeserve_error

    classified = classify_lakeserve_error(error, "op-1")
    assert (classified.category, classified.code, classified.native_id) == (category, code, "op-1")


# --- through the workload runner ------------------------------------------------------------


def test_runner_records_operation_ids_and_settings(server):
    session = _engine().open_session()
    server.respond("SELECT a", [pa.record_batch({"a": [1, 2]})])
    workload = custom_sql_workload([{"id": "a", "sql": "SELECT a"}])
    result = WorkloadRunner(session, workload, RunPlan(), lakebench_version="test").run()
    (attempt,) = result.attempts
    assert (attempt.status, attempt.row_count, attempt.cancel_outcome) == ("succeeded", 2, "not_requested")
    assert attempt.native_id == server.requests[-1][2]
    assert result.session["settings"]["lakeserve.reuse.rows"] == "false"
    session.close()


def test_runner_deadline_interrupts_the_query(server):
    release = threading.Event()

    def slow(op_id):
        yield pa.record_batch({"x": [1]})
        while op_id not in server.interrupts:
            time.sleep(0.01)
        raise SparkConnectGrpcException("[OPERATION_CANCELED] Operation has been canceled.", "OPERATION_CANCELED")

    server.respond("SELECT slow", slow)
    session = _engine().open_session()
    workload = custom_sql_workload([{"id": "slow", "sql": "SELECT slow"}, {"id": "next", "sql": "SELECT 1"}])
    result = WorkloadRunner(session, workload, RunPlan(query_timeout_s=0.3), lakebench_version="test").run()
    release.set()
    slow_attempt, next_attempt = result.attempts
    assert (slow_attempt.status, slow_attempt.cancel_outcome) == ("timed_out", "confirmed")
    assert slow_attempt.native_id in server.interrupts
    assert next_attempt.status == "succeeded"
    session.close()
