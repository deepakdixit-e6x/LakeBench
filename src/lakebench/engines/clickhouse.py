from __future__ import annotations

import json
import logging
import math
import re
import threading
import time
import uuid
from typing import Any, Callable, Dict, Iterator, Mapping, Optional

from ..execution.cancel import CancelOutcome
from ..execution.session import ExecutionError, SessionInfo
from ..execution.threaded import ThreadedExecuteHandle
from .base import BaseEngine

logger = logging.getLogger(__name__)

_SETTING_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

#: Request parameters the adapter manages itself; they are not query settings.
_RESERVED_SETTINGS = frozenset(
    {
        "buffer_size",
        "close_session",
        "compress",
        "database",
        "decompress",
        "default_format",
        "password",
        "query",
        "query_id",
        "session_check",
        "session_id",
        "session_timeout",
        "stacktrace",
        "user",
        "wait_end_of_query",
    }
)

#: Client options set through named engine parameters or fixed by the adapter.
_RESERVED_CLIENT_OPTIONS = frozenset(
    {
        "access_token",
        "autogenerate_query_id",
        "autogenerate_session_id",
        "database",
        "dsn",
        # generic_args/headers can carry any get_client option or HTTP parameter, including
        # the session and retry options fixed above.
        "generic_args",
        "headers",
        "host",
        "interface",
        "password",
        "port",
        "query_retries",
        "secure",
        "session_id",
        "settings",
        "token_provider",
        "username",
    }
)

#: Per-query settings for standard SQL semantics, applied unless the caller overrides them
#: (LB-SQL-02). Without them ClickHouse returns different results for standard queries:
#: - `join_use_nulls=1`: outer joins yield NULL for non-matching rows instead of type
#:   defaults (0, ''); otherwise TPC-H Q13's `count(o_orderkey)` counts unmatched customers.
#: - `group_by_use_nulls=1`: ROLLUP/CUBE/GROUPING SETS subtotal rows have NULL keys
#:   instead of type defaults (TPC-DS Q5, Q14a, Q18, Q67, Q77, Q80).
#: `prefer_column_name_to_alias=1` is deliberately not set: it fixes TPC-DS Q66 but makes
#: ORDER BY resolve a column before a same-named output alias, breaking Q33/Q56/Q60/Q71.
DEFAULT_QUERY_SETTINGS: Mapping[str, str] = {
    "group_by_use_nulls": "1",
    "join_use_nulls": "1",
}

#: Attempts and spacing when KILL QUERY finds no query yet (the HTTP request may not
#: have registered the query on the server when the cancel arrives).
_KILL_NOT_FOUND_ATTEMPTS = 10
_KILL_NOT_FOUND_INTERVAL_S = 0.1

#: KILL QUERY statuses meaning the kill is registered but the query has not stopped yet.
_KILL_PENDING_STATUSES = frozenset({"waiting", "pending"})

#: Upper bound on `cancel_timeout_s`. A KILL can take up to its connect plus read timeout
#: (2 x cancel_timeout_s); the cap keeps that below the runner's 30 s cancellation-watcher join.
MAX_CANCEL_TIMEOUT_S = 14.0


def _setting_value(name: str, value: Any) -> str:
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, (str, int, float)):
        return str(value)
    raise ExecutionError(f"ClickHouse setting {name!r} must be a string, number or boolean.", category="client")


def _validate_settings(settings: Optional[Mapping[str, Any]]) -> Dict[str, str]:
    validated = {}
    for name, value in (settings or {}).items():
        if not isinstance(name, str) or not _SETTING_NAME.match(name):
            raise ExecutionError(f"Invalid ClickHouse setting name: {name!r}", category="client")
        if name.lower() in _RESERVED_SETTINGS or name.lower().startswith("param_"):
            raise ExecutionError(f"ClickHouse setting {name!r} is managed by LakeBench.", category="client")
        validated[name] = _setting_value(name, value)
    return validated


def _ends_query(error: BaseException) -> bool:
    """
    Whether an error proves the query is over on the server: a ClickHouse exception
    (numeric server code). Transport and client-side decode errors do not; the query may
    still be running, so it is killed on close.
    """
    code = getattr(error, "code", None)
    return isinstance(code, int) and not isinstance(code, bool)


def _is_transport_error(error: BaseException) -> bool:
    """urllib3/socket failures, recognised by name so urllib3 is not imported here."""
    names = {klass.__name__ for klass in type(error).__mro__}
    return bool(names & {"HTTPError", "ProtocolError", "ConnectionError", "TimeoutError", "OSError"})


def _classify_clickhouse_error(error: BaseException, native_id: Optional[str]) -> BaseException:
    """
    Maps clickhouse-connect errors to execution error categories.

    A ClickHouse server exception carries its numeric error code and is an engine error.
    Transport failures (connection refused/reset, broken stream, HTTP retry exhaustion
    without a server code) leave the outcome unknown and are `connection` errors.
    """
    if isinstance(error, ExecutionError):
        return error
    code = getattr(error, "code", None)
    name = getattr(error, "name", None)
    error_type = type(error).__name__
    if isinstance(code, int) and not isinstance(code, bool):
        category = "engine"
        code_text = name or str(code)
    elif error_type in ("OperationalError", "StreamFailureError") or _is_transport_error(error):
        category = "connection"
        code_text = error_type
    elif error_type in ("ProgrammingError", "StreamClosedError", "InterfaceError") or "Arrow" in error_type:
        category = "client"
        code_text = error_type
    else:
        category = "engine"
        code_text = error_type
    return ExecutionError(str(error) or error_type, category=category, code=code_text, native_id=native_id)


def _package_version(package: str) -> Optional[str]:
    try:
        from importlib.metadata import version

        return version(package)
    except Exception:
        return None


class ClickHouseSession:
    """
    Query session on a ClickHouse server over the HTTP interface (ADR-0002 session contract).

    Each query gets a client-generated `query_id` (uuid4) sent with the request, so the
    native ID is known at submit without polling. The request runs on a helper thread
    because `query_arrow_stream` blocks until the server sends the first result block.
    Results stream as Arrow record batches, one per ClickHouse block.

    Cancellation sends `KILL QUERY WHERE query_id = ... SYNC` from a separate client.
    The outcome is `confirmed` only when ClickHouse reports the query `finished`
    (terminated); `requested` when the kill is pending; `already_completed` when the
    query is no longer running and its result stream was fully read; `unknown` when the
    query cannot be found (e.g. not yet registered, or on another replica) or the kill
    call fails.

    Settings are per-query settings sent with every request; no session state is changed
    on the server, so nothing needs restoring on close. The effective settings, including
    `DEFAULT_QUERY_SETTINGS`, are recorded in `session_info.settings`.
    """

    def __init__(self, engine: "ClickHouse", settings: Optional[Mapping[str, Any]] = None):
        self.engine = engine
        effective = dict(DEFAULT_QUERY_SETTINGS)
        effective.update(engine.query_settings)
        effective.update(_validate_settings(settings))
        self._settings: Dict[str, str] = effective
        self.session_info = SessionInfo(
            engine_id="clickhouse",
            engine_flavor="remote_http",
            sdk_name="clickhouse-connect",
            sdk_version=engine.extended_engine_metadata.get("connector_version"),
            engine_version=None if engine.version in (None, "", "unknown") else engine.version,
            compute={"total_cores": engine.total_cores, "compute_size": engine.compute_size},
            settings=dict({"database": engine.database}, **effective),
            native_query_handle="on_submit",
            cancellation="native",
        )

    def submit(self, sql: str, *, kind: str = "query", tag: Optional[str] = None, deadline: Optional[float] = None):
        query_id = str(uuid.uuid4())
        settings = dict(self._settings, query_id=query_id)
        client = self.engine.client
        # drained: the whole result was read. ended: the server reported an exception for
        # this query, so it is no longer running and there is nothing left to kill.
        state: Dict[str, Any] = {"stream": None, "drained": False, "ended": False}
        lock = threading.Lock()

        def execute():
            try:
                if kind != "query":
                    client.command(sql, settings=settings)
                    state["drained"] = True
                    return
                stream = client.query_arrow_stream(sql, settings=settings)
                stream.__enter__()
            except BaseException as error:
                state["ended"] = _ends_query(error)
                raise
            with lock:
                state["stream"] = stream

        def fetch() -> Iterator[Any]:
            stream = state["stream"]
            if stream is not None:
                try:
                    yield from stream
                except Exception as error:
                    state["ended"] = _ends_query(error)
                    raise
            state["drained"] = True

        def close():
            # Close the HTTP stream first: a server blocked writing to an unread socket may
            # not act on a KILL until the connection drops.
            with lock:
                stream, state["stream"] = state["stream"], None
            if stream is not None:
                stream.__exit__(None, None, None)
            if not state["drained"] and not state["ended"]:
                # Not fully read and not known to be over (an observer error, or a decode or
                # transport error): stop the query on the server. ASYNC and a single attempt
                # keep close bounded by one KILL round trip.
                self.engine.kill_query(query_id, retry_if_not_found=False, sync=False)

        def cancel(native_id):
            if state["ended"]:
                # The server already reported an exception for this query: it is not running,
                # so there is nothing to cancel and the recorded error stands.
                return CancelOutcome.ALREADY_COMPLETED
            return self.engine.kill_query(query_id, finished=lambda: state["drained"] or state["ended"])

        return ThreadedExecuteHandle(
            execute=execute,
            read_native_id=lambda: query_id,
            fetch=fetch,
            cancel=cancel,
            close=close,
            classify=_classify_clickhouse_error,
            deadline=deadline,
            thread_name="lakebench-clickhouse-execute",
        )

    def close(self) -> None:
        return None


class ClickHouse(BaseEngine):
    """Run query benchmarks against existing tables in a ClickHouse database.

    Connects over the ClickHouse HTTP interface with clickhouse-connect. Tables must
    already exist and be loaded; LakeBench does not load data into ClickHouse.

    Attributes
    ----------
    host : str
        Server hostname.
    database : str, optional
        Database containing the benchmark tables. Defaults to "default".
    username : str, optional
        User name for password authentication. Defaults to "default" when a password
        is given.
    password : str, optional
        Password for `username`. Use "" for a user without a password.
    access_token : str, optional
        JWT access token (ClickHouse Cloud); mutually exclusive with username/password.
    port : int, optional
        HTTP(S) port. Defaults to 8443 with TLS and 8123 without.
    secure : bool, optional
        Use TLS (HTTPS). Defaults to True; plaintext must be chosen explicitly because
        credentials are sent with every request.
    query_settings : mapping, optional
        ClickHouse settings sent with every query (e.g. {"max_threads": 8}).
    client_options : mapping, optional
        Additional clickhouse-connect `get_client` options, such as `verify`,
        `ca_cert`, `connect_timeout` or `send_receive_timeout`.
    total_cores : int, optional
        Remote server cores, if known; never inferred from the client machine.
    compute_size : str, optional
        Remote compute size label used in benchmark results.
    engine_version : str, optional
        Server version; read with `SELECT version()` when not supplied.
    cost_per_hour : float, optional
        Total hourly cost used for estimated query cost.
    cancel_timeout_s : float, optional
        Bound in seconds on the connect and read timeouts of each `KILL QUERY` call made
        to cancel a query. Must be positive; capped at `MAX_CANCEL_TIMEOUT_S` (14 s) so a
        KILL stays within the runner's 30 s cancellation-watcher join.
    """

    SQLGLOT_DIALECT = "clickhouse"
    SUPPORTS_MOUNT_PATH = False
    SUPPORTS_ONELAKE = False
    SUPPORTS_SCHEMA_PREP = False
    SUPPORTS_LOAD = False
    #: Tables are ClickHouse-native (e.g. MergeTree); LakeBench reads no lake format.
    TABLE_FORMAT = "native"
    REQUIRED_MODULES = ("clickhouse_connect", "pyarrow")
    INSTALL_EXTRA = "clickhouse"

    def __init__(
        self,
        host: str,
        database: str = "default",
        username: Optional[str] = None,
        password: Optional[str] = None,
        access_token: Optional[str] = None,
        port: Optional[int] = None,
        secure: bool = True,
        query_settings: Optional[Mapping[str, Any]] = None,
        client_options: Optional[Mapping[str, Any]] = None,
        total_cores: Optional[int] = None,
        compute_size: Optional[str] = None,
        engine_version: Optional[str] = None,
        cost_per_hour: Optional[float] = None,
        cancel_timeout_s: float = 10.0,
    ):
        for name, value in (("host", host), ("database", database)):
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} must be a non-empty string.")
        if access_token is not None:
            if not isinstance(access_token, str) or not access_token:
                raise ValueError("access_token must be a non-empty string.")
            if username is not None or password is not None:
                raise ValueError("Use either access_token or username/password, not both.")
        elif password is None:
            raise ValueError("Supply password (with username) or access_token.")
        if total_cores is not None and (
            isinstance(total_cores, bool) or not isinstance(total_cores, int) or total_cores <= 0
        ):
            raise ValueError("total_cores must be a positive integer when supplied.")
        if (
            isinstance(cancel_timeout_s, bool)
            or not isinstance(cancel_timeout_s, (int, float))
            or not cancel_timeout_s > 0
        ):
            raise ValueError("cancel_timeout_s must be a positive number of seconds.")
        if port is not None and (isinstance(port, bool) or not isinstance(port, int) or port <= 0):
            raise ValueError("port must be a positive integer when supplied.")
        options = dict(client_options or {})
        reserved = _RESERVED_CLIENT_OPTIONS.intersection(options)
        if reserved:
            raise ValueError(f"Use the named engine parameters instead of client_options for: {sorted(reserved)}")
        try:
            validated_settings = _validate_settings(query_settings)
        except ExecutionError as error:
            raise ValueError(str(error)) from None

        super().__init__()
        self.database = database
        # Benchmark queries are qualified as `database.table`; ClickHouse has no catalog.
        self.catalog_name = None
        self.schema_name = database
        self.query_settings: Dict[str, str] = validated_settings
        self.total_cores = total_cores
        self.compute_size = compute_size
        self.cancel_timeout_s = min(float(cancel_timeout_s), MAX_CANCEL_TIMEOUT_S)
        if self.cancel_timeout_s < float(cancel_timeout_s):
            logger.warning("cancel_timeout_s capped at %.0f s", MAX_CANCEL_TIMEOUT_S)
        self._configure_cost_inputs(cost_per_hour=cost_per_hour)
        self._client_kwargs: Dict[str, Any] = dict(
            host=host,
            port=port if port is not None else (8443 if secure else 8123),
            database=database,
            secure=secure,
            # One client serves concurrent requests (queries and KILL); a server session
            # would serialise them, and LakeBench keeps no session state.
            autogenerate_session_id=False,
            # Never resubmit a query after a retryable HTTP status (LB-CANCEL-04).
            query_retries=0,
            **options,
        )
        if access_token is not None:
            self._client_kwargs["access_token"] = access_token
        else:
            self._client_kwargs.update(username=username or "default", password=password)
        self._cancel_client = None
        self._cancel_client_lock = threading.Lock()
        self.client = self._new_client()
        self.version = engine_version or self._server_version() or "unknown"
        self.extended_engine_metadata.update({"database": database, "sql_rendering_dialect": self.SQLGLOT_DIALECT})
        connector_version = _package_version("clickhouse-connect")
        if connector_version:
            self.extended_engine_metadata["connector_version"] = connector_version

    def _new_client(self, **overrides):
        import clickhouse_connect

        return clickhouse_connect.get_client(**dict(self._client_kwargs, **overrides))

    def _server_version(self) -> Optional[str]:
        try:
            return str(self.client.command("SELECT version()"))
        except Exception:
            logger.warning("Could not read the ClickHouse server version", exc_info=True)
            return None

    def get_total_cores(self) -> Optional[int]:
        return self.total_cores

    def get_compute_size(self) -> str:
        return self.compute_size or (f"{self.total_cores}vCore" if self.total_cores is not None else "unknown")

    def _query_settings(self, query_id: str) -> Dict[str, str]:
        return dict(DEFAULT_QUERY_SETTINGS, **self.query_settings, query_id=query_id)

    def execute_sql_query(self, query: str, return_data: bool = False, context_decorator: Optional[str] = None):
        query_id = str(uuid.uuid4())
        settings = self._query_settings(query_id)
        try:
            if return_data:
                return self.client.query_arrow(query, settings=settings).to_pandas()
            # Read every block inside the timed call without retaining rows.
            row_count = 0
            with self.client.query_arrow_stream(query, settings=settings) as stream:
                for batch in stream:
                    row_count += batch.num_rows
        except Exception as error:
            raise _classify_clickhouse_error(error, query_id) from error
        return {"query_id": query_id, "row_count": str(row_count)}

    def execute_sql_statement(self, statement: str, context_decorator: Optional[str] = None):
        query_id = str(uuid.uuid4())
        try:
            self.client.command(statement, settings=self._query_settings(query_id))
        except Exception as error:
            raise _classify_clickhouse_error(error, query_id) from error
        return {"query_id": query_id}

    def load_parquet_to_delta(self, *args, **kwargs):
        raise NotImplementedError("ClickHouse supports query benchmarks on existing tables. Load data separately.")

    def load_delimited_to_delta(self, *args, **kwargs):
        raise NotImplementedError("ClickHouse supports query benchmarks on existing tables. Load data separately.")

    def open_session(self, settings: Optional[Mapping[str, Any]] = None) -> ClickHouseSession:
        """Opens a query session for `lakebench.execution` (query ID on submit, KILL QUERY cancellation)."""
        return ClickHouseSession(self, settings)

    def _killer(self):
        with self._cancel_client_lock:
            if self._cancel_client is None:
                # A separate client, so a cancel never waits behind the query's connection,
                # with its own bound on how long a KILL may take. get_client() truncates
                # timeouts to int (0 would disable them), so the exact float is set on the
                # client's public `timeout` afterwards.
                timeout = self.cancel_timeout_s
                client = self._new_client(connect_timeout=math.ceil(timeout), send_receive_timeout=math.ceil(timeout))
                try:
                    from urllib3 import Timeout  # a clickhouse-connect dependency
                except ImportError:  # pragma: no cover - only without clickhouse-connect
                    pass
                else:
                    client.timeout = Timeout(connect=timeout, read=timeout)
                self._cancel_client = client
            return self._cancel_client

    def kill_query(
        self,
        query_id: str,
        finished: Optional[Callable[[], bool]] = None,
        retry_if_not_found: bool = True,
        sync: bool = True,
    ) -> CancelOutcome:
        """
        Sends `KILL QUERY WHERE query_id = ... SYNC` (or ASYNC) and reports what ClickHouse confirmed.

        `confirmed` only when every matching query reports `kill_status = finished`;
        `requested` when the kill is registered but still pending (`waiting`/`pending`,
        always the case with ASYNC); `unknown` for any other status (e.g. `cant_cancel`),
        when the query is not found, or when the KILL call fails. `finished()` tells
        whether the query already ended on the client side (result fully read, or a server
        error), which turns "not found" into `already_completed`.
        """
        uuid.UUID(query_id)  # only adapter-generated IDs are interpolated
        statement = f"KILL QUERY WHERE query_id = '{query_id}' {'SYNC' if sync else 'ASYNC'}"
        attempts = _KILL_NOT_FOUND_ATTEMPTS if retry_if_not_found else 1
        for attempt in range(attempts):
            try:
                body = self._killer().raw_query(statement, fmt="JSONEachRow")
            except Exception:
                logger.warning("KILL QUERY for %s failed", query_id, exc_info=True)
                return CancelOutcome.UNKNOWN
            statuses = [
                json.loads(line).get("kill_status")
                for line in (body.decode() if isinstance(body, bytes) else str(body)).splitlines()
                if line.strip()
            ]
            if statuses:
                if all(status == "finished" for status in statuses):
                    return CancelOutcome.CONFIRMED
                if all(status == "finished" or status in _KILL_PENDING_STATUSES for status in statuses):
                    return CancelOutcome.REQUESTED
                logger.warning("KILL QUERY for %s returned %s", query_id, statuses)
                return CancelOutcome.UNKNOWN
            if finished is not None and finished():
                return CancelOutcome.ALREADY_COMPLETED
            if attempt + 1 < attempts:
                time.sleep(_KILL_NOT_FOUND_INTERVAL_S)
        if finished is not None and finished():
            return CancelOutcome.ALREADY_COMPLETED
        return CancelOutcome.UNKNOWN

    def close(self):
        for client in (self.client, self._cancel_client):
            if client is not None:
                try:
                    client.close()
                except Exception:
                    logger.debug("Closing a ClickHouse client failed", exc_info=True)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()
