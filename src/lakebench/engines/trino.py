"""Trino (and Trino-compatible product profiles) over the official `trino` Python client."""

from __future__ import annotations

import itertools
import logging
import re
import time
import weakref
from typing import Any, Dict, List, Mapping, Optional, Sequence, Union
from urllib.parse import urlparse

from ..execution.cancel import CancelOutcome
from ..execution.session import ExecutionError, SessionInfo
from ..execution.threaded import ThreadedExecuteHandle
from .base import BaseEngine

logger = logging.getLogger(__name__)

#: Set through named engine parameters; rejected inside `connection_options`.
RESERVED_CONNECTION_OPTIONS = (
    "auth",
    "catalog",
    "client_tags",
    "host",
    "http_scheme",
    "port",
    "request_timeout",
    "roles",
    "schema",
    "session_properties",
    "source",
    "user",
    "verify",
)

#: `name` (system property) or `catalog.name` (catalog property).
_SESSION_PROPERTY_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$")

#: Trino `QueryStats` fields (milliseconds) reported as `engine_timings_ns`. Boundaries are
#: Trino's: `elapsed` is coordinator wall time from creation to completion, `queued` and
#: `planning`/`analysis` are parts of it, `cpu` and `wall` are summed over all tasks.
_STATS_TIMINGS_MS = (
    ("queued_ns", "queuedTimeMillis"),
    ("analysis_ns", "analysisTimeMillis"),
    ("planning_ns", "planningTimeMillis"),
    ("finishing_ns", "finishingTimeMillis"),
    ("elapsed_ns", "elapsedTimeMillis"),
    ("cpu_ns", "cpuTimeMillis"),
    ("wall_ns", "wallTimeMillis"),
)
#: Non-timing statistics kept as string telemetry (attempt `extensions.engine`).
_STATS_TELEMETRY = (
    ("state", "state"),
    ("nodes", "nodes"),
    ("total_splits", "totalSplits"),
    ("processed_rows", "processedRows"),
    ("processed_bytes", "processedBytes"),
    ("physical_input_bytes", "physicalInputBytes"),
    ("peak_memory_bytes", "peakMemoryBytes"),
    ("spilled_bytes", "spilledBytes"),
)

#: Transport-level failures: the statement may or may not have reached the coordinator.
_CONNECTION_ERRORS = ("TrinoConnectionError", "HttpError", "RequestException", "ConnectionError", "Timeout")


_HTTP_STATUS = re.compile(r"^error (\d{3})")


def _class_names(error: BaseException) -> List[str]:
    return [cls.__name__ for cls in type(error).__mro__]


def classify_trino_error(error: BaseException, native_id: Optional[str]) -> ExecutionError:
    """
    Maps trino client errors to execution error categories without importing the client.

    - Query errors reported by Trino (`TrinoQueryError` and subclasses) are `engine`
      errors; `code` is Trino's error name (e.g. `SYNTAX_ERROR`, `USER_CANCELED`).
    - Transport failures and HTTP 5xx responses are `connection` errors, which the runner
      records as `unknown` and never resubmits. Other HTTP statuses (401, 403, 404, ...)
      are answers from the server and count as `engine` errors.
    - Anything else (row decoding, local programming errors) is a `client` error.
    """
    if isinstance(error, ExecutionError):
        return error
    names = _class_names(error)
    message = str(error) or type(error).__name__
    if "TrinoQueryError" in names:
        query_id = getattr(error, "query_id", None) or native_id
        code = getattr(error, "error_name", None) or type(error).__name__
        return ExecutionError(message, category="engine", code=code, native_id=query_id)
    status = _HTTP_STATUS.match(message)
    if "HttpError" in names or ("OperationalError" in names and status):
        # fetchone()/fetchall() re-raise HttpError as OperationalError(str(err)), so the
        # status is read from the message ("error 503: ...") in both cases.
        if status and not status.group(1).startswith("5"):
            return ExecutionError(message, category="engine", code=f"HTTP_{status.group(1)}", native_id=native_id)
        return ExecutionError(message, category="connection", code=type(error).__name__, native_id=native_id)
    if any(name in _CONNECTION_ERRORS for name in names):
        return ExecutionError(message, category="connection", code=type(error).__name__, native_id=native_id)
    return ExecutionError(message, category="client", code=type(error).__name__, native_id=native_id)


def _stats_to_timings(stats: Optional[Mapping[str, Any]]) -> Dict[str, Optional[int]]:
    stats = stats or {}
    timings: Dict[str, Optional[int]] = {}
    for key, field in _STATS_TIMINGS_MS:
        value = stats.get(field)
        timings[key] = int(value) * 1_000_000 if isinstance(value, (int, float)) and value >= 0 else None
    return timings


def _stats_to_telemetry(stats: Optional[Mapping[str, Any]]) -> Dict[str, str]:
    stats = stats or {}
    return {key: str(stats[field]) for key, field in _STATS_TELEMETRY if stats.get(field) is not None}


def _cancel_cursor(cursor, retry_s: float = 1.0) -> CancelOutcome:
    """
    `DELETE`s the query's `nextUri` through `Cursor.cancel()`.

    The client publishes the query ID a moment before it stores `nextUri`; a cancel in
    that gap is a silent no-op, so it is retried until the client reports the query
    cancelled or finished. The cursor exposes no public query object: `_query` is the
    client's `TrinoQuery` (trino 0.340.0, the pinned version), whose `cancelled` and
    `finished` properties are public.
    """
    query = getattr(cursor, "_query", None)
    give_up = time.monotonic() + retry_s
    while True:
        cursor.cancel()  # raises on an unexpected response; the runner records unknown
        if query is None or getattr(query, "cancelled", False):
            return CancelOutcome.REQUESTED
        if getattr(query, "finished", False):
            # Trino sent the last page: the query is complete on the server.
            return CancelOutcome.ALREADY_COMPLETED
        if time.monotonic() >= give_up:
            return CancelOutcome.UNKNOWN
        time.sleep(0.01)


class TrinoQueryHandle(ThreadedExecuteHandle):
    """
    One query on a trino DB-API cursor (ADR-0002 session contract).

    `Cursor.execute()` POSTs the statement, which makes `Cursor.query_id` available, and
    then blocks until the first rows arrive or the query finishes. It therefore runs on a
    helper thread (`ThreadedExecuteHandle`) so the query ID is observable on submit.

    Cancellation calls `Cursor.cancel()`, which sends `DELETE` to the query's current
    `nextUri`; Trino then fails the query with `USER_CANCELED`. A cancel requested
    before the coordinator assigned the ID is held by `ThreadedExecuteHandle` and sent
    once the ID appears; a cancel racing the client storing `nextUri` is retried
    (`_cancel_cursor`). `Cursor.cancel()` only reads the URI and issues one request on the
    connection's `requests` session (urllib3's pool is thread-safe), so calling it from
    the runner's watcher thread while the helper thread fetches is safe.
    """

    def __init__(self, cursor, sql: str, kind: str, batch_rows: int, deadline: Optional[float]):
        self._cursor = cursor

        def fetch():
            rows = iter(cursor)
            while True:
                batch = list(itertools.islice(rows, batch_rows))
                if not batch:
                    return
                if kind == "query":
                    yield batch

        super().__init__(
            execute=lambda: cursor.execute(sql),
            read_native_id=lambda: cursor.query_id,
            fetch=fetch,
            cancel=lambda native_id: _cancel_cursor(cursor),
            close=cursor.close,
            classify=classify_trino_error,
            deadline=deadline,
            thread_name="lakebench-trino-execute",
        )

    def _stats(self) -> Mapping[str, Any]:
        try:
            return dict(self._cursor.stats or {})
        except Exception:
            return {}

    def engine_timings(self) -> Dict[str, Optional[int]]:
        return _stats_to_timings(self._stats())

    @property
    def telemetry(self) -> Dict[str, str]:
        return _stats_to_telemetry(self._stats())


class TrinoSession:
    """
    Query session on a Trino coordinator (ADR-0002 session contract).

    Each session opens its own DB-API connection. Trino session properties are sent by
    the client with every request (`X-Trino-Session`), so `settings` are per connection:
    nothing on the server or in the engine's own connection changes, and there is nothing
    to restore on close. Several sessions on one engine are independent.

    Opening runs `SELECT 1` so unknown session properties or bad credentials fail here,
    not on the first measured query. Statements that change the session (`SET SESSION`,
    `USE`) only affect this session's connection.
    """

    def __init__(self, engine: "Trino", settings: Optional[Mapping[str, str]] = None):
        properties = dict(engine.session_properties)
        for name, value in (settings or {}).items():
            if not isinstance(name, str) or not _SESSION_PROPERTY_NAME.match(name):
                raise ExecutionError(f"Invalid Trino session property name: {name!r}", category="client")
            properties[name] = str(value)
        self.engine = engine
        self._handles: "weakref.WeakSet[TrinoQueryHandle]" = weakref.WeakSet()
        self._connection = engine._connect(session_properties=properties)
        try:
            cursor = self._connection.cursor()
            try:
                cursor.execute("SELECT 1")
                cursor.fetchall()
            finally:
                cursor.close()
        except BaseException as error:
            self._connection.close()
            if isinstance(error, Exception):
                raise classify_trino_error(error, None) from error
            raise

        effective = {"catalog": engine.catalog_name, "schema": engine.schema_name}
        if engine.roles:
            effective["roles"] = ",".join(f"{catalog}={role}" for catalog, role in sorted(engine.roles.items()))
        encoding = engine._requested_encoding(self._connection)
        if encoding is not None:
            # Spooled vs direct result protocol changes how results travel.
            effective["client.encoding"] = encoding
        effective.update(properties)
        self.session_info = SessionInfo(
            engine_id=engine.ENGINE_ID,
            engine_flavor=engine.ENGINE_FLAVOR,
            sdk_name="trino",
            sdk_version=_package_version("trino"),
            engine_version=None if engine.version in ("", "unknown") else engine.version,
            compute={"total_cores": engine.total_cores, "compute_size": engine.compute_size},
            settings=effective,
            native_query_handle="on_submit",
            cancellation="native",
        )

    def submit(self, sql: str, *, kind: str = "query", tag: Optional[str] = None, deadline: Optional[float] = None):
        cursor = self._connection.cursor()
        try:
            handle = TrinoQueryHandle(cursor, sql, kind, self.engine.RESULT_FETCH_BATCH_ROWS, deadline)
        except BaseException:
            cursor.close()
            raise
        self._handles.add(handle)
        return handle

    def close(self) -> None:
        # Never close the HTTP session under a running execute(): stop open queries first.
        for handle in list(self._handles):
            try:
                handle.close()
            except Exception:
                logger.warning("Closing Trino query %s failed", handle.native_id, exc_info=True)
        running = [handle.native_id for handle in list(self._handles) if handle.executing]
        if running:
            logger.warning("Queries %s are still executing; leaving this session's connection open for them.", running)
            return
        self._connection.close()


def _package_version(package: str) -> Optional[str]:
    try:
        from importlib.metadata import version

        return version(package)
    except Exception:
        return None


def _resolve_endpoint(host: str, http_scheme: str, port: Optional[int]):
    """
    Returns (hostname, scheme, port). A host given as a URL decides the scheme (and the
    port, if it has one), as the trino client does; otherwise `http_scheme` applies and
    the port defaults to 443 (https) or 8080 (http).
    """
    if "://" in host:
        parsed = urlparse(host)
        if parsed.scheme not in ("https", "http") or not parsed.hostname:
            raise ValueError("host must be a hostname or an http(s):// URL.")
        if parsed.path not in ("", "/") or parsed.query or parsed.fragment or parsed.username:
            raise ValueError("host URL must not contain a path, query or credentials.")
        if parsed.port is not None and port is not None and parsed.port != port:
            raise ValueError("host URL port and port disagree.")
        http_scheme = parsed.scheme
        port = parsed.port if parsed.port is not None else port
        host = parsed.hostname
    if http_scheme not in ("https", "http"):
        raise ValueError("http_scheme must be 'https' or 'http'.")
    if port is None:
        port = 443 if http_scheme == "https" else 8080
    return host, http_scheme, port


def _non_empty(name: str, value) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be a non-empty string.")
    return value


class Trino(BaseEngine):
    """Run query benchmarks against existing tables through a Trino coordinator.

    Query-only: tables must already exist in ``catalog_name.schema_name``. Benchmark SQL is
    rendered with SQLGlot's ``trino`` dialect and qualified with the catalog and schema.

    Attributes
    ----------
    host : str
        Coordinator hostname (a URL with scheme/port is accepted by the client too).
    catalog_name : str
        Catalog containing the benchmark tables.
    schema_name : str
        Schema containing the benchmark tables.
    user : str
        Trino user. With basic authentication it is also the login name.
    port : int, optional
        Coordinator port. Defaults to 443 for https and 8080 for http.
    http_scheme : {"https", "http"}, optional
        Defaults to https. Credentials are never sent over plain http.
    password : str, optional
        Password for HTTP basic authentication.
    access_token : str, optional
        JWT/OAuth 2.0 access token sent as a bearer token. Obtaining the token
        (including interactive OAuth flows) happens outside LakeBench.
    roles : str or mapping, optional
        Authorization roles: a system role name, or ``{catalog: role}``.
    session_properties : mapping, optional
        Trino session properties sent with every query of the engine and its sessions.
    client_tags : sequence of str, optional
        Client tags, e.g. for resource group selection.
    source : str, optional
        Client source name shown in query history. Defaults to ``lakebench``.
    verify : bool or str, optional
        TLS verification: True, False, or a CA bundle path.
    request_timeout : float, optional
        Per-HTTP-request timeout in seconds (the client's default when omitted).
    connection_options : mapping, optional
        Further `trino.dbapi.connect` keyword arguments (e.g. ``encoding``,
        ``http_headers``, ``max_attempts``); named parameters are rejected here.
    total_cores : int, optional
        Remote cluster cores, if known. Unknown by default; never inferred locally.
    compute_size : str, optional
        Remote cluster size label for results, if known.
    engine_version : str, optional
        Server version. Read with ``SELECT version()`` when omitted.
    cost_per_hour : float, optional
        Total cluster hourly cost used for estimated query cost.
    """

    ENGINE_ID = "trino"
    ENGINE_FLAVOR = "trino"
    SQLGLOT_DIALECT = "trino"
    SUPPORTS_MOUNT_PATH = False
    SUPPORTS_ONELAKE = False
    SUPPORTS_SCHEMA_PREP = False
    SUPPORTS_LOAD = False
    REQUIRED_MODULES = ("trino",)
    INSTALL_EXTRA = "trino"
    #: Rows per batch handed to the runner while draining results.
    RESULT_FETCH_BATCH_ROWS = 10_000

    def __init__(
        self,
        host: str,
        catalog_name: str,
        schema_name: str,
        user: str,
        port: Optional[int] = None,
        http_scheme: str = "https",
        password: Optional[str] = None,
        access_token: Optional[str] = None,
        roles: Optional[Union[str, Mapping[str, str]]] = None,
        session_properties: Optional[Mapping[str, str]] = None,
        client_tags: Optional[Sequence[str]] = None,
        source: str = "lakebench",
        verify: Union[bool, str] = True,
        request_timeout: Optional[float] = None,
        connection_options: Optional[Mapping[str, Any]] = None,
        total_cores: Optional[int] = None,
        compute_size: Optional[str] = None,
        engine_version: Optional[str] = None,
        cost_per_hour: Optional[float] = None,
    ):
        _non_empty("host", host)
        _non_empty("catalog_name", catalog_name)
        _non_empty("schema_name", schema_name)
        _non_empty("user", user)
        host, http_scheme, port = _resolve_endpoint(host, http_scheme, port)
        if password is not None and access_token is not None:
            raise ValueError("Specify only one of password or access_token.")
        if (password is not None or access_token is not None) and http_scheme != "https":
            raise ValueError("Credentials are only sent over https; use an https endpoint.")
        if request_timeout is not None and (
            isinstance(request_timeout, bool)
            or not isinstance(request_timeout, (int, float))
            or not request_timeout > 0
        ):
            raise ValueError("request_timeout must be a positive number of seconds when supplied.")
        if total_cores is not None and (
            isinstance(total_cores, bool) or not isinstance(total_cores, int) or total_cores <= 0
        ):
            raise ValueError("total_cores must be a positive integer when supplied.")
        options = dict(connection_options or {})
        reserved = set(RESERVED_CONNECTION_OPTIONS).intersection(options)
        if reserved:
            raise ValueError(f"Use the named engine parameters instead of connection_options for: {sorted(reserved)}")
        properties = {}
        for name, value in (session_properties or {}).items():
            if not isinstance(name, str) or not _SESSION_PROPERTY_NAME.match(name):
                raise ValueError(f"Invalid Trino session property name: {name!r}")
            properties[name] = str(value)

        super().__init__()
        self.host = host
        self.port = port
        self.http_scheme = http_scheme
        self.catalog_name = catalog_name
        self.schema_name = schema_name
        self.user = user
        self.roles: Dict[str, str] = {"system": roles} if isinstance(roles, str) else dict(roles or {})
        self.session_properties: Dict[str, str] = properties
        self.client_tags = list(client_tags) if client_tags else None
        self.source = source
        self.verify = verify
        self.request_timeout = request_timeout
        self._connection_options = options
        self._password = password
        self._access_token = access_token
        self.total_cores = total_cores
        self.compute_size = compute_size
        self._configure_cost_inputs(cost_per_hour=cost_per_hour)

        self.connection = self._connect(session_properties=self.session_properties)
        self.version = engine_version or self._read_server_version() or "unknown"
        self.extended_engine_metadata.update(
            {
                "trino_client_version": _package_version("trino") or "unknown",
                "engine_profile": self.ENGINE_FLAVOR,
                "catalog_name": catalog_name,
                "schema_name": schema_name,
                "sql_rendering_dialect": self.SQLGLOT_DIALECT,
                "auth_method": "basic" if password is not None else "jwt" if access_token is not None else "none",
            }
        )

    def _auth(self):
        from trino.auth import BasicAuthentication, JWTAuthentication

        if self._password is not None:
            return BasicAuthentication(self.user, self._password)
        if self._access_token is not None:
            return JWTAuthentication(self._access_token)
        return None

    def _connect(self, session_properties: Mapping[str, str]):
        """Opens a new DB-API connection; each has its own client session state."""
        import trino

        kwargs: Dict[str, Any] = dict(
            host=self.host,
            port=self.port,
            user=self.user,
            catalog=self.catalog_name,
            schema=self.schema_name,
            http_scheme=self.http_scheme,
            auth=self._auth(),
            session_properties=dict(session_properties),
            source=self.source,
            verify=self.verify,
        )
        if self.roles:
            kwargs["roles"] = dict(self.roles)
        if self.client_tags:
            kwargs["client_tags"] = list(self.client_tags)
        if self.request_timeout is not None:
            kwargs["request_timeout"] = self.request_timeout
        kwargs.update(self._connection_options)
        return trino.dbapi.connect(**kwargs)

    @staticmethod
    def _requested_encoding(connection) -> Optional[str]:
        """Result encodings the client requests (spooling protocol), or None if unknown."""
        try:
            encoding = connection._client_session.encoding
        except Exception:
            return None
        if not encoding:
            return "direct"
        return ",".join(encoding) if isinstance(encoding, (list, tuple)) else str(encoding)

    def _read_server_version(self) -> Optional[str]:
        try:
            cursor = self.connection.cursor()
            try:
                cursor.execute("SELECT version()")
                rows = cursor.fetchall()
            finally:
                cursor.close()
            return str(rows[0][0]) if rows and rows[0] and rows[0][0] is not None else None
        except Exception:  # metadata is best effort; never fail construction for it
            logger.warning("Could not read the Trino server version; recording it as unknown.", exc_info=True)
            return None

    def get_total_cores(self) -> Optional[int]:
        return self.total_cores

    def get_compute_size(self) -> str:
        return self.compute_size or (f"{self.total_cores}vCore" if self.total_cores is not None else "unknown")

    def execute_sql_query(self, query: str, return_data: bool = False, context_decorator: Optional[str] = None):
        cursor = self.connection.cursor()
        try:
            try:
                cursor.execute(query)
                if return_data:
                    import pandas as pd

                    rows = cursor.fetchall()
                    return pd.DataFrame(rows, columns=[column[0] for column in cursor.description or ()])
                # Drain every row inside the caller's timer without retaining them.
                row_count = 0
                rows = iter(cursor)
                while True:
                    batch = list(itertools.islice(rows, self.RESULT_FETCH_BATCH_ROWS))
                    if not batch:
                        break
                    row_count += len(batch)
            except Exception as error:
                raise classify_trino_error(error, cursor.query_id) from error
            telemetry = {"query_id": str(cursor.query_id), "row_count": str(row_count)}
            telemetry.update(_stats_to_telemetry(cursor.stats))
            return telemetry
        finally:
            cursor.close()  # cancels the query on the server if it did not finish

    def execute_sql_statement(self, statement: str, context_decorator: Optional[str] = None):
        cursor = self.connection.cursor()
        try:
            try:
                cursor.execute(statement)
                cursor.fetchall()
            except Exception as error:
                raise classify_trino_error(error, cursor.query_id) from error
            return {"query_id": str(cursor.query_id)} if cursor.query_id else {}
        finally:
            cursor.close()

    def load_parquet_to_delta(self, *args, **kwargs):
        raise NotImplementedError(
            f"{type(self).__name__} supports query benchmarks on existing catalog tables. Load data separately."
        )

    def load_delimited_to_delta(self, *args, **kwargs):
        raise NotImplementedError(
            f"{type(self).__name__} supports query benchmarks on existing catalog tables. Load data separately."
        )

    def open_session(self, settings: Optional[Mapping[str, str]] = None) -> TrinoSession:
        """Opens a query session for `lakebench.execution` (query ID on submit, native cancel)."""
        return TrinoSession(self, settings)

    def close(self):
        self.connection.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()


class StarburstGalaxy(Trino):
    """Run query benchmarks on a Starburst Galaxy cluster (a Trino-compatible product profile).

    Galaxy clusters are reached over https on port 443 at the host shown in the cluster's
    connection details (typically ``<account>-<cluster>.trino.galaxy.starburst.io``).
    Galaxy authenticates with HTTP basic authentication: the user is the account email (or
    a service account name) followed by ``/<role>``, e.g. ``me@example.com/accountadmin``.
    Pass the role either inside ``user`` or as ``role``.

    This profile shares the Trino adapter, but it is a separate engine with its own ID and
    qualification: passing Trino tests says nothing about Galaxy. Storage formats and
    loading depend on the selected Galaxy catalog and are not inferred from the engine.

    Attributes
    ----------
    host : str
        Cluster hostname from the Galaxy connection details.
    catalog_name : str
        Galaxy catalog containing the benchmark tables.
    schema_name : str
        Schema containing the benchmark tables.
    user : str
        Account email or service account name, optionally with ``/<role>``.
    password : str
        Password of the user or service account.
    role : str, optional
        Galaxy role appended to ``user`` as ``<user>/<role>``.
    port : int, optional
        Cluster port. Defaults to 443.
    session_properties : mapping, optional
        Trino session properties sent with every query.
    client_tags : sequence of str, optional
        Client tags shown in query history.
    source : str, optional
        Client source name. Defaults to ``lakebench``.
    verify : bool or str, optional
        TLS verification: True, False, or a CA bundle path.
    request_timeout : float, optional
        Per-HTTP-request timeout in seconds.
    connection_options : mapping, optional
        Further `trino.dbapi.connect` keyword arguments; named parameters are rejected.
    compute_size : str, optional
        Galaxy cluster size label for results, if known.
    engine_version : str, optional
        Server version. Read with ``SELECT version()`` when omitted.
    cost_per_hour : float, optional
        Total cluster hourly cost used for estimated query cost.
    """

    ENGINE_ID = "starburst_galaxy"
    ENGINE_FLAVOR = "starburst_galaxy"
    GALAXY_HOST_SUFFIX = ".galaxy.starburst.io"

    def __init__(
        self,
        host: str,
        catalog_name: str,
        schema_name: str,
        user: str,
        password: str,
        role: Optional[str] = None,
        port: int = 443,
        session_properties: Optional[Mapping[str, str]] = None,
        client_tags: Optional[Sequence[str]] = None,
        source: str = "lakebench",
        verify: Union[bool, str] = True,
        request_timeout: Optional[float] = None,
        connection_options: Optional[Mapping[str, Any]] = None,
        compute_size: Optional[str] = None,
        engine_version: Optional[str] = None,
        cost_per_hour: Optional[float] = None,
    ):
        _non_empty("user", user)
        _non_empty("password", password)
        if role is not None:
            _non_empty("role", role)
            if "/" in user:
                raise ValueError("user already names a role ('<user>/<role>'); do not also pass role.")
            user = f"{user}/{role}"
        hostname = (urlparse(host).hostname if "://" in str(host) else None) or str(host)
        if not hostname.lower().rstrip(".").endswith(self.GALAXY_HOST_SUFFIX):
            logger.warning("Host %s is not a Galaxy address; check the cluster's connection details.", host)
        super().__init__(
            host=host,
            catalog_name=catalog_name,
            schema_name=schema_name,
            user=user,
            port=port,
            http_scheme="https",
            password=password,
            session_properties=session_properties,
            client_tags=client_tags,
            source=source,
            verify=verify,
            request_timeout=request_timeout,
            connection_options=connection_options,
            compute_size=compute_size,
            engine_version=engine_version,
            cost_per_hour=cost_per_hour,
        )
