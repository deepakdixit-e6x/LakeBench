"""Snowflake (existing warehouse, query-only) over `snowflake-connector-python`."""

from __future__ import annotations

import logging
import re
import threading
import time
import weakref
from typing import Any, Dict, Iterator, List, Mapping, Optional, Tuple, Union

from ..execution.cancel import CancelOutcome
from ..execution.records import redact
from ..execution.session import ExecutionError, SessionInfo
from ..execution.threaded import ThreadedExecuteHandle
from .base import BaseEngine

logger = logging.getLogger(__name__)

#: Set through named engine parameters (or fixed by the adapter); rejected in `connection_options`.
RESERVED_CONNECTION_OPTIONS = (
    "account",
    "arrow_number_to_decimal",
    "authenticator",
    # Converters decide numeric types (the numpy converter turns scaled NUMBER into float64).
    "converter_class",
    "database",
    "numpy",
    "password",
    "private_key",
    "private_key_file",
    "private_key_file_pwd",
    "private_key_passphrase",
    "role",
    "schema",
    "session_parameters",
    "token",
    "user",
    "warehouse",
)

#: Session parameter names (`USE_CACHED_RESULT`, `QUERY_TAG`, ...).
_PARAMETER_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
#: Snowflake query IDs are UUIDs; anything else is never interpolated into SQL.
_QUERY_ID = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
#: Snowflake truncates nothing: QUERY_TAG longer than this is rejected by the server.
_QUERY_TAG_MAX = 2000

#: Connector errnos for "this installation cannot produce Arrow results" (4.x `errorcode`:
#: ER_NO_ARROW_RESULT, ER_NO_PYARROW_SNOWSQL). The connector then requests JSON results.
_NO_ARROW_ERRNOS = (255003, 255004)

#: Query statuses after which a query cannot change any more (`QueryStatus` member names).
_TERMINAL_STATUSES = frozenset({"SUCCESS", "FAILED_WITH_ERROR", "FAILED_WITH_INCIDENT", "ABORTED"})

#: Connector exception classes (matched by name, so classification needs no SDK import)
#: that mean the request may or may not have reached Snowflake.
_CONNECTION_ERRORS = (
    "OperationalError",
    "HttpError",
    "InternalServerError",
    "ServiceUnavailableError",
    "GatewayTimeoutError",
    "BadGatewayError",
    "RequestTimeoutError",
    "OtherHTTPRetryableError",
    "RequestExceedMaxRetryError",
    "TooManyRequests",
    "ConnectionError",
    "TimeoutError",
    "Timeout",
    "RequestException",
)
#: HTTP answers from Snowflake that reject the request: the server decided, so they are engine errors.
_HTTP_ANSWERS = ("BadRequest", "ForbiddenError", "MethodNotAllowed")


def _class_names(error: BaseException) -> List[str]:
    return [cls.__name__ for cls in type(error).__mro__]


def classify_snowflake_error(
    error: BaseException, native_id: Optional[str], secrets: Tuple[str, ...] = ()
) -> ExecutionError:
    """
    Maps snowflake-connector-python errors to execution error categories without importing it.

    - `ProgrammingError` (SQL compilation/execution errors reported by Snowflake, e.g.
      errno 2003 "object does not exist", 604 "SQL execution canceled") and other
      `DatabaseError`s are `engine` errors; `code` is the connector's `errno`.
    - `OperationalError` and HTTP/transport failures are `connection` errors, which the
      runner records as `unknown` and never resubmits.
    - `NotSupportedError` and `InterfaceError` (closed cursor, missing Arrow support) and
      anything else are `client` errors.

    Messages are redacted of the engine's credential values.
    """
    if isinstance(error, ExecutionError):
        return error
    names = _class_names(error)
    message = redact(str(error) or type(error).__name__, secrets)
    query_id = getattr(error, "sfqid", None) or native_id
    # Connector errors carry Snowflake's errno; an OSError's errno is a local OS code.
    errno = None if isinstance(error, OSError) else getattr(error, "errno", None)
    errno_code = str(errno) if isinstance(errno, int) and not isinstance(errno, bool) and errno > 0 else None
    code = errno_code or type(error).__name__
    if "ProgrammingError" in names:
        category = "engine"
    elif "NotSupportedError" in names:
        category = "client"
    elif any(name in _CONNECTION_ERRORS for name in names):
        category = "connection"
    elif "InterfaceError" in names:
        category = "client"
    elif "DatabaseError" in names or any(name in _HTTP_ANSWERS for name in names):
        category = "engine"
    else:
        category = "client"
    return ExecutionError(message, category=category, code=code, native_id=str(query_id) if query_id else None)


def cancel_outcome_from_answer(answer: Optional[str], status_name: Optional[str]) -> CancelOutcome:
    """
    Maps the text returned by `SYSTEM$CANCEL_QUERY` plus the query status read right after
    it to a `CancelOutcome`.

    - ``query [<id>] terminated.``: Snowflake accepted the cancel. `ABORTED` afterwards is
      confirmed termination; `SUCCESS` means the query finished first; any other status
      (still `RUNNING`, `ABORTING`, unknown) is only `requested`.
    - ``Identified SQL statement is not currently executing.``: nothing was cancelled. If
      the query has a terminal status it had already finished; otherwise it is unknown
      (for example, not yet started, or a status that could not be read).
    - Anything else is `unknown`: never `requested` unless Snowflake said it terminated.
    """
    text = (answer or "").strip().lower()
    if "terminated" in text:
        if status_name == "ABORTED":
            return CancelOutcome.CONFIRMED
        if status_name == "SUCCESS":
            return CancelOutcome.ALREADY_COMPLETED
        return CancelOutcome.REQUESTED
    if "not currently executing" in text or "not executing" in text:
        if status_name in _TERMINAL_STATUSES:
            return CancelOutcome.ALREADY_COMPLETED
        return CancelOutcome.UNKNOWN
    return CancelOutcome.UNKNOWN


def _status_name(status: Any) -> Optional[str]:
    name = getattr(status, "name", None)
    return str(name) if name else (str(status) if status is not None else None)


def _arrow_unavailable(error: BaseException) -> bool:
    """Whether `fetch_arrow_batches()` failed only because this result cannot be read as Arrow."""
    names = _class_names(error)
    if "NotSupportedError" in names or "MissingDependencyError" in names or isinstance(error, IndexError):
        return True
    return getattr(error, "errno", None) in _NO_ARROW_ERRNOS


def _arrow_or_row_batches(cursor, batch_rows: int) -> Iterator[Any]:
    """
    Streams the cursor's result as Arrow tables (`fetch_arrow_batches`), falling back to
    row lists (`fetchmany`) when the result is not in Arrow format or the connector cannot
    produce Arrow at all (its nanoarrow extension failed to import, so it asked Snowflake
    for JSON results). Rows come from the connector's default converter, which returns
    `decimal.Decimal` for scaled NUMBER. Empty tables are skipped.
    """
    try:
        iterator = iter(cursor.fetch_arrow_batches())
        first = next(iterator, None)
    except Exception as error:
        # Raised before any batch: the result is not Arrow (e.g. a JSON-format result), the
        # connector has no Arrow support, or (4.x) the result set has no batch to inspect.
        if not _arrow_unavailable(error):
            raise
        while True:
            rows = cursor.fetchmany(batch_rows)
            if not rows:
                return
            yield rows
        return
    if first is None:
        return
    if first.num_rows:
        yield first
    for table in iterator:
        if table.num_rows:
            yield table


def _drain(cursor, batch_rows: int) -> int:
    rows = 0
    for batch in _arrow_or_row_batches(cursor, batch_rows):
        rows += len(batch)
    return rows


class _StatusPoll:
    """
    When to ask Snowflake whether an asynchronously submitted query finished.

    The sleep between status requests grows with the query's elapsed time
    (`fraction` of it), between `min_s` and `max_s`. Completion is therefore detected at
    most about `max(min_s, fraction * elapsed)` (capped at `max_s`) plus one status round
    trip late, which bounds the relative timing error for short and medium queries and
    the absolute error for long ones, without one status request per `min_s` throughout.
    """

    def __init__(self, min_s: float, fraction: float, max_s: float):
        if not (min_s > 0 and max_s >= min_s and 0 <= fraction < 1):
            raise ValueError("Status polling needs 0 < min_s <= max_s and 0 <= fraction < 1.")
        self.min_s = float(min_s)
        self.fraction = float(fraction)
        self.max_s = float(max_s)

    def interval(self, elapsed_s: float) -> float:
        return min(self.max_s, max(self.min_s, elapsed_s * self.fraction))

    def describe(self) -> str:
        return f"min_s={self.min_s:g},fraction={self.fraction:g},max_s={self.max_s:g}"


class SnowflakeQueryHandle(ThreadedExecuteHandle):
    """
    One query on a Snowflake connection (ADR-0002 session contract).

    The blocking `Cursor.execute()` only learns the query ID (`sfqid`) when Snowflake
    answers with the result (or after the server's long-poll window), so it cannot
    publish an early ID. Instead a helper thread submits with `Cursor.execute_async()`,
    which returns the query ID as soon as Snowflake accepts the statement, then polls
    `Connection.get_query_status()` on the schedule of `_StatusPoll` and finally loads the
    result of that same query with `Cursor.query_result(sfqid)`. The connector's own
    `get_results_from_sfqid()` is not used: it waits with 0.5-5 s back-off steps and, in
    the 4.x connector, re-reads the result through a second `RESULT_SCAN` query.

    `batches()` streams the result with `fetch_arrow_batches()` (exact NUMBER as Arrow
    decimal128) and falls back to `fetchmany()` rows for non-Arrow results.

    Cancellation runs `SELECT SYSTEM$CANCEL_QUERY('<sfqid>')` on a separate cursor and
    maps its answer with `cancel_outcome_from_answer`. A cancel that arrives before the
    ID is known uses `ThreadedExecuteHandle`'s pending cancel: it waits briefly for the ID,
    otherwise answers `unknown` and is sent once the ID appears.
    """

    def __init__(
        self,
        session: "SnowflakeSession",
        cursor,
        sql: str,
        kind: str,
        statement_params: Optional[Mapping[str, str]],
        deadline: Optional[float],
    ):
        self._session = session
        self._cursor = cursor
        self._stop = threading.Event()
        self._sfqid: Optional[str] = None
        connection = session.connection
        engine = session.engine
        poll = engine._status_poll
        batch_rows = engine.RESULT_FETCH_BATCH_ROWS

        def execute():
            kwargs = {"_statement_params": dict(statement_params)} if statement_params else {}
            returned = cursor.execute_async(sql, **kwargs)
            sfqid = None
            if isinstance(returned, Mapping):
                sfqid = returned.get("queryId")
            sfqid = sfqid or getattr(cursor, "sfqid", None)
            if not sfqid:
                raise ExecutionError("Snowflake accepted the statement but returned no query ID.", category="unknown")
            self._sfqid = str(sfqid)
            self._wait_until_finished(connection, self._sfqid, poll)
            cursor.query_result(self._sfqid)

        def fetch():
            if kind == "query":
                yield from _arrow_or_row_batches(cursor, batch_rows)
            else:
                _drain(cursor, batch_rows)

        super().__init__(
            execute=execute,
            read_native_id=lambda: self._sfqid,
            fetch=fetch,
            cancel=session._cancel_query,  # returns a CancelOutcome; never raises
            close=cursor.close,
            classify=lambda error, native_id: classify_snowflake_error(error, native_id, engine._secret_values()),
            deadline=deadline,
            thread_name="lakebench-snowflake-execute",
        )

    def _wait_until_finished(self, connection, sfqid: str, poll: _StatusPoll) -> None:
        started = time.monotonic()
        no_data_since: Optional[float] = None
        while True:
            status = connection.get_query_status(sfqid)
            if not connection.is_still_running(status):
                break
            now = time.monotonic()
            if _status_name(status) == "NO_DATA":
                # Snowflake has not registered the query yet; give up only after a while.
                no_data_since = now if no_data_since is None else no_data_since
                if now - no_data_since > self._session.engine.NO_DATA_TIMEOUT_S:
                    raise ExecutionError(
                        f"Snowflake reported no status for query {sfqid}; its outcome is unknown.",
                        category="unknown",
                        native_id=sfqid,
                    )
            else:
                no_data_since = None
            if self._stop.wait(poll.interval(now - started)):
                raise ExecutionError(
                    f"Stopped waiting for Snowflake query {sfqid}: the handle was closed.",
                    category="unknown",
                    native_id=sfqid,
                )
        name = _status_name(status)
        if name == "DISCONNECTED":
            raise ExecutionError(
                f"The Snowflake connection closed while query {sfqid} ran.", category="connection", native_id=sfqid
            )
        if connection.is_an_error(status):
            # Raises the connector's ProgrammingError with Snowflake's errno and message.
            connection.get_query_status_throw_if_error(sfqid)
            raise ExecutionError(
                f"Snowflake query {sfqid} ended with status {name}.", category="engine", code=name, native_id=sfqid
            )

    def cancel(self) -> CancelOutcome:
        if not self._finished and self._done.is_set() and self._error is None:
            # Status polling saw SUCCESS and the result is loaded: nothing left to cancel.
            return CancelOutcome.ALREADY_COMPLETED
        return super().cancel()

    def close(self) -> None:
        # Idempotent (the session also closes handles the runner already closed).
        if self._closed:
            return
        if not self._done.is_set() and not self._cancel_sent:
            try:
                self.cancel()
            except Exception:
                logger.warning("Cancelling Snowflake query %s on close failed", self._sfqid, exc_info=True)
        # Stop status polling so the helper thread exits and the cursor can be closed.
        self._stop.set()
        super().close()


class SnowflakeSession:
    """
    Query session on an existing Snowflake warehouse (ADR-0002 session contract).

    Each session opens its own connection, so its session parameters (including
    `USE_CACHED_RESULT=FALSE` and `QUERY_TAG`) are set at login for that connection only
    and nothing needs restoring: closing the session closes the connection. Opening
    checks the warehouse/database/schema context and the effective result-cache setting,
    so a misconfiguration fails here rather than on the first measured query.

    The Snowflake connector is thread-safe at the connection level (threadsafety 2), so
    status polling (helper thread) and `SYSTEM$CANCEL_QUERY` (watcher thread) share the
    connection, each with its own cursor.
    """

    def __init__(self, engine: "Snowflake", settings: Optional[Mapping[str, Any]] = None):
        parameters = engine._session_parameters(settings)
        self.engine = engine
        self._handles: "weakref.WeakSet[SnowflakeQueryHandle]" = weakref.WeakSet()
        self.connection = engine._connect(parameters)
        try:
            context = engine._read_context(self.connection)
            cache = engine._read_session_parameter(self.connection, "USE_CACHED_RESULT")
        except BaseException as error:
            self._close_connection()
            if isinstance(error, Exception):
                raise classify_snowflake_error(error, None, engine._secret_values()) from error
            raise
        requested_cache = parameters["USE_CACHED_RESULT"].lower()
        if cache is not None and cache.lower() != requested_cache:
            self._close_connection()
            raise ExecutionError(
                f"Snowflake reports USE_CACHED_RESULT={cache} for this session, not {requested_cache}.",
                category="client",
            )
        missing = [name for name in ("warehouse", "database", "schema") if not context.get(name)]
        if missing:
            self._close_connection()
            raise ExecutionError(
                f"The Snowflake session has no current {', '.join(missing)}; check the names and the role's grants.",
                category="client",
            )

        effective: Dict[str, str] = {
            "database": context["database"],
            "schema": context["schema"],
            "warehouse": context["warehouse"],
        }
        if context.get("role"):
            effective["role"] = context["role"]
        effective.update({name: str(value) for name, value in parameters.items()})
        if cache is None:
            effective["lakebench.use_cached_result_verified"] = "false"
        # How results travel and how completion is detected change the client timing.
        effective["lakebench.result_transport"] = "arrow_batches,number_to_decimal"
        effective["lakebench.status_poll"] = engine._status_poll.describe()
        self.session_info = SessionInfo(
            engine_id=engine.ENGINE_ID,
            engine_flavor=engine.ENGINE_FLAVOR,
            sdk_name="snowflake-connector-python",
            sdk_version=_package_version("snowflake-connector-python"),
            engine_version=context.get("version") or (None if engine.version in ("", "unknown") else engine.version),
            compute=engine.compute_metadata(),
            settings=effective,
            native_query_handle="on_submit",
            cancellation="native",
        )

    def submit(self, sql: str, *, kind: str = "query", tag: Optional[str] = None, deadline: Optional[float] = None):
        statement_params = None
        if tag:
            query_tag = f"{self.engine.query_tag}:{tag}" if self.engine.query_tag else str(tag)
            statement_params = {"QUERY_TAG": query_tag[:_QUERY_TAG_MAX]}
        cursor = self.connection.cursor()
        try:
            handle = SnowflakeQueryHandle(self, cursor, sql, kind, statement_params, deadline)
        except BaseException:
            cursor.close()
            raise
        self._handles.add(handle)
        return handle

    def _cancel_query(self, sfqid: str) -> CancelOutcome:
        """Runs SYSTEM$CANCEL_QUERY with a bounded wait; never raises."""
        return self.engine._cancel_query(self.connection, sfqid)

    def _close_connection(self) -> None:
        try:
            self.connection.close()
        except Exception:
            logger.warning("Closing the Snowflake session connection failed", exc_info=True)

    def close(self) -> None:
        # Never close the connection under a running query: stop open queries first.
        for handle in list(self._handles):
            try:
                handle.close()
            except Exception:
                logger.warning("Closing Snowflake query %s failed", handle.native_id, exc_info=True)
        running = [handle.native_id for handle in list(self._handles) if handle.executing]
        if running:
            # A helper thread still uses the connection (status request or result load):
            # leave it open rather than closing it under that call.
            logger.warning(
                "Snowflake queries %s are still executing after close; leaving the session connection open",
                running,
            )
            return
        self._close_connection()


def _package_version(package: str) -> Optional[str]:
    try:
        from importlib.metadata import version

        return version(package)
    except Exception:
        return None


def _non_empty(name: str, value) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be a non-empty string.")
    return value


def _parameter_value(name: str, value: Any) -> str:
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float, str)):
        return str(value)
    raise ValueError(f"Session parameter {name} must be a string, number or boolean.")


def _column_index(description, name: str) -> Optional[int]:
    for index, column in enumerate(description or ()):
        column_name = column[0] if isinstance(column, (tuple, list)) else getattr(column, "name", None)
        if str(column_name).lower() == name:
            return index
    return None


class Snowflake(BaseEngine):
    """Run query benchmarks against existing tables through an existing Snowflake warehouse.

    Query-only: tables must already exist in ``database.schema``. Benchmark SQL is rendered
    with SQLGlot's ``snowflake`` dialect and qualified as ``database.schema.table``. Names
    are unquoted identifiers, so Snowflake resolves them case-insensitively (upper case).
    Loading data into Snowflake native tables is a separate capability and not provided.

    Exactly one authentication method is required: ``password``, a key pair
    (``private_key_file`` or ``private_key`` PEM, with optional ``private_key_passphrase``),
    ``oauth_token``, or ``programmatic_access_token``. Interactive methods (browser SSO,
    MFA prompts) are not supported.

    Attributes
    ----------
    account : str
        Account identifier, e.g. ``myorg-myaccount``.
    user : str
        Login name.
    warehouse : str
        Existing warehouse that runs the queries. It is not created, resized or suspended.
    database : str
        Database containing the benchmark tables.
    schema : str
        Schema containing the benchmark tables.
    role : str, optional
        Role for the session; the user's default role when omitted.
    password : str, optional
        Password authentication.
    private_key_file : str, optional
        Path to a PEM private key (key-pair authentication).
    private_key : bytes or str, optional
        PEM private key content (key-pair authentication).
    private_key_passphrase : str or bytes, optional
        Passphrase of an encrypted private key.
    oauth_token : str, optional
        OAuth access token, obtained outside LakeBench.
    programmatic_access_token : str, optional
        Snowflake programmatic access token (PAT).
    query_tag : str, optional
        Session ``QUERY_TAG``. Each runner query is tagged ``<query_tag>:<query id>``.
    session_parameters : mapping, optional
        Snowflake session parameters for every connection (e.g. ``STATEMENT_TIMEOUT_IN_SECONDS``).
    enable_result_cache : bool, optional
        Keep Snowflake's query result cache. Disabled by default (``USE_CACHED_RESULT=FALSE``)
        so repeated benchmark queries are executed rather than served from the cache.
    connection_options : mapping, optional
        Further `snowflake.connector.connect` keyword arguments (e.g. ``login_timeout``,
        ``network_timeout``, ``host``); named parameters are rejected here.
    compute_size : str, optional
        Warehouse size label for results. Read with ``SHOW WAREHOUSES`` when omitted.
    engine_version : str, optional
        Snowflake version. Read with ``CURRENT_VERSION()`` when omitted.
    cost_per_hour : float, optional
        Total warehouse hourly cost used for estimated query cost.
    status_poll_min_s : float, optional
        Shortest sleep between query status requests on the session path (default 10 ms).
    status_poll_fraction : float, optional
        Sleep between status requests as a fraction of the query's elapsed time (default 0.02).
    status_poll_max_s : float, optional
        Longest sleep between status requests (default 0.5 s).
    cancel_timeout_s : float, optional
        Bound in seconds on one cancel request (`SYSTEM$CANCEL_QUERY` plus a status read).
    """

    ENGINE_ID = "snowflake"
    ENGINE_FLAVOR = "warehouse"
    SQLGLOT_DIALECT = "snowflake"
    SUPPORTS_MOUNT_PATH = False
    SUPPORTS_ONELAKE = False
    SUPPORTS_SCHEMA_PREP = False
    SUPPORTS_LOAD = False
    REQUIRED_MODULES = ("snowflake.connector",)
    INSTALL_EXTRA = "snowflake"
    #: Rows per batch for the `fetchmany` fallback (Arrow batches are sized by Snowflake's result chunks).
    RESULT_FETCH_BATCH_ROWS = 100_000
    #: How long a query may report NO_DATA (not yet registered) before its outcome is unknown.
    NO_DATA_TIMEOUT_S = 60.0

    def __init__(
        self,
        account: str,
        user: str,
        warehouse: str,
        database: str,
        schema: str,
        role: Optional[str] = None,
        password: Optional[str] = None,
        private_key_file: Optional[str] = None,
        private_key: Optional[Union[bytes, str]] = None,
        private_key_passphrase: Optional[Union[bytes, str]] = None,
        oauth_token: Optional[str] = None,
        programmatic_access_token: Optional[str] = None,
        query_tag: Optional[str] = None,
        session_parameters: Optional[Mapping[str, Any]] = None,
        enable_result_cache: bool = False,
        connection_options: Optional[Mapping[str, Any]] = None,
        compute_size: Optional[str] = None,
        engine_version: Optional[str] = None,
        cost_per_hour: Optional[float] = None,
        status_poll_min_s: float = 0.01,
        status_poll_fraction: float = 0.02,
        status_poll_max_s: float = 0.5,
        cancel_timeout_s: float = 10.0,
    ):
        for name, value in (
            ("account", account),
            ("user", user),
            ("warehouse", warehouse),
            ("database", database),
            ("schema", schema),
        ):
            _non_empty(name, value)
        if role is not None:
            _non_empty("role", role)
        methods = [
            name
            for name, value in (
                ("password", password),
                ("key_pair", private_key_file or private_key),
                ("oauth", oauth_token),
                ("pat", programmatic_access_token),
            )
            if value
        ]
        if len(methods) != 1:
            raise ValueError(
                "Specify exactly one of password, private_key_file/private_key, oauth_token or "
                "programmatic_access_token."
            )
        if private_key_file and private_key:
            raise ValueError("Specify only one of private_key_file or private_key.")
        if private_key_passphrase and methods != ["key_pair"]:
            raise ValueError("private_key_passphrase applies only to key-pair authentication.")
        if query_tag is not None and len(query_tag) > _QUERY_TAG_MAX:
            raise ValueError(f"query_tag must be at most {_QUERY_TAG_MAX} characters.")
        if cancel_timeout_s <= 0:
            raise ValueError("cancel_timeout_s must be positive.")
        options = dict(connection_options or {})
        reserved = set(RESERVED_CONNECTION_OPTIONS).intersection(options)
        if reserved:
            raise ValueError(f"Use the named engine parameters instead of connection_options for: {sorted(reserved)}")
        self._status_poll = _StatusPoll(status_poll_min_s, status_poll_fraction, status_poll_max_s)
        parameters = self._validated_parameters(session_parameters)
        for name in ("USE_CACHED_RESULT", "QUERY_TAG"):
            if name in parameters:
                raise ValueError(f"Set {name} with the named engine parameter, not session_parameters.")

        super().__init__()
        self.account = account
        self.user = user
        self.warehouse = warehouse
        self.database = database
        self.schema = schema
        # Names used by benchmark rendering to qualify tables as database.schema.table.
        self.catalog_name = database
        self.schema_name = schema
        self.role = role
        self.query_tag = query_tag
        self.result_cache_enabled = bool(enable_result_cache)
        self.session_parameters: Dict[str, str] = parameters
        self.cancel_timeout_s = float(cancel_timeout_s)
        self._connection_options = options
        self.auth_method = methods[0]
        self._password = password
        self._oauth_token = oauth_token
        self._pat = programmatic_access_token
        self._private_key_file = private_key_file
        self._private_key_passphrase = private_key_passphrase
        self._private_key_der = self._load_private_key(private_key, private_key_passphrase) if private_key else None
        self._configure_cost_inputs(cost_per_hour=cost_per_hour)
        self.compute_size = compute_size
        self.warehouse_info: Dict[str, Optional[str]] = {}

        self.connection = self._connect(self._session_parameters(None))
        try:
            if engine_version is None or compute_size is None:
                self._read_metadata(read_version=engine_version is None, read_warehouse=compute_size is None)
        except BaseException:
            self.connection.close()
            raise
        self.version = engine_version or self.version or "unknown"
        self.extended_engine_metadata.update(
            {
                "snowflake_connector_version": _package_version("snowflake-connector-python") or "unknown",
                "engine_profile": self.ENGINE_FLAVOR,
                "warehouse": warehouse,
                "database": database,
                "schema": schema,
                "sql_rendering_dialect": self.SQLGLOT_DIALECT,
                "auth_method": self.auth_method,
                "use_cached_result": "true" if self.result_cache_enabled else "false",
            }
        )
        if role:
            self.extended_engine_metadata["role"] = role
        for key, value in self.warehouse_info.items():
            if value is not None:
                self.extended_engine_metadata[f"warehouse_{key}"] = value

    # --- configuration ------------------------------------------------------------------

    @staticmethod
    def _validated_parameters(parameters: Optional[Mapping[str, Any]]) -> Dict[str, str]:
        validated: Dict[str, str] = {}
        for name, value in (parameters or {}).items():
            if not isinstance(name, str) or not _PARAMETER_NAME.match(name):
                raise ValueError(f"Invalid Snowflake session parameter name: {name!r}")
            validated[name.upper()] = _parameter_value(name, value)
        return validated

    def _session_parameters(self, settings: Optional[Mapping[str, Any]]) -> Dict[str, str]:
        """Login session parameters: engine parameters, then the session's settings."""
        parameters = {"USE_CACHED_RESULT": "TRUE" if self.result_cache_enabled else "FALSE"}
        if self.query_tag:
            parameters["QUERY_TAG"] = self.query_tag
        parameters.update(self.session_parameters)
        try:
            parameters.update(self._validated_parameters(settings))
        except ValueError as error:
            raise ExecutionError(str(error), category="client") from error
        return parameters

    @staticmethod
    def _load_private_key(private_key: Union[bytes, str], passphrase: Optional[Union[bytes, str]]) -> bytes:
        """Decodes a PEM key (decrypting it with the passphrase) to the DER bytes the connector accepts."""
        from cryptography.hazmat.primitives import serialization

        pem = private_key.encode("utf-8") if isinstance(private_key, str) else private_key
        password = passphrase.encode("utf-8") if isinstance(passphrase, str) else passphrase
        try:
            key = serialization.load_pem_private_key(pem, password=password or None)
        except (TypeError, ValueError) as error:
            # The cryptography message never contains key material, but keep it generic anyway.
            raise ValueError("private_key is not a valid PEM private key for the given passphrase.") from error
        return key.private_bytes(
            encoding=serialization.Encoding.DER,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )

    def _auth_options(self) -> Dict[str, Any]:
        if self.auth_method == "password":
            return {"password": self._password}
        if self.auth_method == "oauth":
            return {"authenticator": "oauth", "token": self._oauth_token}
        if self.auth_method == "pat":
            return {"authenticator": "PROGRAMMATIC_ACCESS_TOKEN", "token": self._pat}
        options: Dict[str, Any] = {"authenticator": "SNOWFLAKE_JWT"}
        if self._private_key_der is not None:
            options["private_key"] = self._private_key_der
        else:
            options["private_key_file"] = self._private_key_file
            if self._private_key_passphrase:
                options["private_key_file_pwd"] = self._private_key_passphrase
        return options

    def _secret_values(self) -> Tuple[str, ...]:
        values = []
        for value in (self._password, self._oauth_token, self._pat, self._private_key_passphrase):
            if isinstance(value, bytes):
                value = value.decode("utf-8", "replace")
            if value:
                values.append(value)
        return tuple(values)

    def _connect(self, session_parameters: Mapping[str, str]):
        """Opens a new connection; each has its own Snowflake session and parameters."""
        import snowflake.connector

        kwargs: Dict[str, Any] = dict(
            account=self.account,
            user=self.user,
            warehouse=self.warehouse,
            database=self.database,
            schema=self.schema,
            session_parameters=dict(session_parameters),
            # Scaled NUMBER columns become Arrow decimal128 instead of float64.
            arrow_number_to_decimal=True,
        )
        if self.role:
            kwargs["role"] = self.role
        kwargs.update(self._connection_options)
        kwargs.update(self._auth_options())
        try:
            return snowflake.connector.connect(**kwargs)
        except Exception as error:
            raise classify_snowflake_error(error, None, self._secret_values()) from error

    # --- metadata -----------------------------------------------------------------------

    @staticmethod
    def _read_context(connection) -> Dict[str, Optional[str]]:
        cursor = connection.cursor()
        try:
            cursor.execute(
                "SELECT CURRENT_WAREHOUSE(), CURRENT_DATABASE(), CURRENT_SCHEMA(), CURRENT_ROLE(), CURRENT_VERSION()"
            )
            row = cursor.fetchone() or (None,) * 5
        finally:
            cursor.close()
        keys = ("warehouse", "database", "schema", "role", "version")
        return {key: (str(value) if value is not None else None) for key, value in zip(keys, row)}

    @staticmethod
    def _read_session_parameter(connection, name: str) -> Optional[str]:
        """The parameter's effective session value, or None if it cannot be read."""
        cursor = connection.cursor()
        try:
            cursor.execute(f"SHOW PARAMETERS LIKE '{name}' IN SESSION")
            rows = cursor.fetchall()
            key_index = _column_index(cursor.description, "key")
            value_index = _column_index(cursor.description, "value")
        except Exception:
            logger.warning("Could not read Snowflake session parameter %s", name, exc_info=True)
            return None
        finally:
            cursor.close()
        if key_index is None or value_index is None:
            return None
        for row in rows:
            if str(row[key_index]).upper() == name:
                return str(row[value_index])
        return None

    def _read_metadata(self, read_version: bool, read_warehouse: bool) -> None:
        """Best effort; unknown values stay None (LB-TIME-06)."""
        if read_version:
            try:
                context = self._read_context(self.connection)
                self.version = context.get("version") or ""
            except Exception:
                logger.warning("Could not read the Snowflake version; recording it as unknown.", exc_info=True)
        if read_warehouse:
            self.warehouse_info = self._read_warehouse_info()
            self.compute_size = self.warehouse_info.get("size")

    def _read_warehouse_info(self) -> Dict[str, Optional[str]]:
        """Size and scaling of the warehouse from SHOW WAREHOUSES (needs a role that can see it)."""
        pattern = self.warehouse.strip('"').replace("\\", "\\\\").replace("'", "''")
        cursor = self.connection.cursor()
        try:
            cursor.execute(f"SHOW WAREHOUSES LIKE '{pattern}'")
            rows = cursor.fetchall()
            description = cursor.description
        except Exception:
            logger.warning("Could not read warehouse metadata; recording it as unknown.", exc_info=True)
            return {}
        finally:
            cursor.close()
        name_index = _column_index(description, "name")
        if name_index is None:
            return {}
        wanted = self.warehouse.strip('"') if self.warehouse.startswith('"') else self.warehouse.upper()
        row = next((r for r in rows if str(r[name_index]) == wanted), None)
        if row is None:
            return {}
        info: Dict[str, Optional[str]] = {}
        for key in (
            "size",
            "type",
            "min_cluster_count",
            "max_cluster_count",
            "scaling_policy",
            "resource_constraint",
            "generation",
        ):
            index = _column_index(description, key)
            value = row[index] if index is not None and index < len(row) else None
            info[key] = str(value) if value not in (None, "") else None
        return info

    def compute_metadata(self) -> Dict[str, Any]:
        """Known warehouse facts. Snowflake does not publish cores per size, so total_cores stays None."""
        return {
            "warehouse": self.warehouse,
            "warehouse_size": self.compute_size,
            "warehouse_type": self.warehouse_info.get("type"),
            "min_cluster_count": self.warehouse_info.get("min_cluster_count"),
            "max_cluster_count": self.warehouse_info.get("max_cluster_count"),
            "scaling_policy": self.warehouse_info.get("scaling_policy"),
            "total_cores": None,
        }

    def get_total_cores(self) -> Optional[int]:
        return None

    def get_compute_size(self) -> str:
        return self.compute_size or "unknown"

    # --- cancellation -------------------------------------------------------------------

    def _cancel_query(self, connection, sfqid: str) -> CancelOutcome:
        """
        Sends `SYSTEM$CANCEL_QUERY` on its own cursor and reads the query status, waiting
        at most `cancel_timeout_s`. Never raises: a failed or slow cancel is `unknown`.
        """
        if not _QUERY_ID.match(sfqid or ""):
            return CancelOutcome.UNKNOWN
        result: Dict[str, Any] = {}

        def run():
            try:
                cursor = connection.cursor()
                try:
                    cursor.execute(f"SELECT SYSTEM$CANCEL_QUERY('{sfqid}')")
                    row = cursor.fetchone()
                finally:
                    cursor.close()
                result["answer"] = str(row[0]) if row and row[0] is not None else ""
                try:
                    result["status"] = _status_name(connection.get_query_status(sfqid))
                except Exception:
                    result["status"] = None
            except Exception as error:
                result["error"] = error

        thread = threading.Thread(target=run, name="lakebench-snowflake-cancel", daemon=True)
        thread.start()
        thread.join(self.cancel_timeout_s)
        if thread.is_alive():
            logger.warning("Cancelling Snowflake query %s did not answer within %.1fs", sfqid, self.cancel_timeout_s)
            return CancelOutcome.UNKNOWN
        if "error" in result:
            logger.warning(
                "Cancelling Snowflake query %s failed: %s",
                sfqid,
                redact(str(result["error"]), self._secret_values()),
            )
            return CancelOutcome.UNKNOWN
        outcome = cancel_outcome_from_answer(result.get("answer"), result.get("status"))
        logger.info(
            "SYSTEM$CANCEL_QUERY(%s) answered %r (status %s)", sfqid, result.get("answer"), result.get("status")
        )
        return outcome

    # --- query execution ----------------------------------------------------------------

    def execute_sql_query(self, query: str, return_data: bool = False, context_decorator: Optional[str] = None):
        """
        Runs a query with the blocking `Cursor.execute()` and drains every result batch
        inside the caller's timer. The query ID is known only after completion.
        """
        cursor = self.connection.cursor()
        try:
            try:
                cursor.execute(query)
                if return_data:
                    import pandas as pd

                    rows = cursor.fetchall()
                    return pd.DataFrame(rows, columns=[column[0] for column in cursor.description or ()])
                row_count = _drain(cursor, self.RESULT_FETCH_BATCH_ROWS)
            except Exception as error:
                raise classify_snowflake_error(error, getattr(cursor, "sfqid", None), self._secret_values()) from error
            telemetry = {"row_count": str(row_count)}
            if getattr(cursor, "sfqid", None):
                telemetry["query_id"] = str(cursor.sfqid)
            return telemetry
        finally:
            cursor.close()

    def execute_sql_statement(self, statement: str, context_decorator: Optional[str] = None):
        cursor = self.connection.cursor()
        try:
            try:
                cursor.execute(statement)
                _drain(cursor, self.RESULT_FETCH_BATCH_ROWS)
            except Exception as error:
                raise classify_snowflake_error(error, getattr(cursor, "sfqid", None), self._secret_values()) from error
            return {"query_id": str(cursor.sfqid)} if getattr(cursor, "sfqid", None) else {}
        finally:
            cursor.close()

    def load_parquet_to_delta(self, *args, **kwargs):
        raise NotImplementedError(
            f"{type(self).__name__} supports query benchmarks on existing Snowflake tables. Load data separately."
        )

    def load_delimited_to_delta(self, *args, **kwargs):
        raise NotImplementedError(
            f"{type(self).__name__} supports query benchmarks on existing Snowflake tables. Load data separately."
        )

    def open_session(self, settings: Optional[Mapping[str, Any]] = None) -> SnowflakeSession:
        """Opens a query session for `lakebench.execution` (query ID on submit, native cancel)."""
        return SnowflakeSession(self, settings)

    def close(self):
        self.connection.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()
