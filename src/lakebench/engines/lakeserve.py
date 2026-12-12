"""Lakeserve (Contrast) over Spark Connect: query-only on Iceberg tables in the server's catalogs.

Lakeserve is a remote SQL server for Apache Iceberg (https://github.com/contrastdata/lakeserve).
Someone else runs it, standalone or as a coordinator with workers, with its catalogs (for
example AWS Glue) configured on the server. LakeBench connects to the coordinator's Spark
Connect endpoint with PySpark and runs queries on tables that already exist there.
"""

from __future__ import annotations

import logging
import re
import threading
import time
import types
import uuid
import weakref
from typing import Any, Dict, Iterator, Mapping, Optional
from urllib.parse import quote

from ..execution.cancel import CancelOutcome
from ..execution.session import Batch, ExecutionError, SessionInfo
from .base import BaseEngine

logger = logging.getLogger(__name__)

#: Session settings every LakeBench session starts with; callers may override them.
#: Lakeserve reuses complete results of earlier queries by default, so a repeated benchmark
#: query would return a kept result instead of running: that reuse is off. Join build reuse
#: (``lakeserve.reuse.enabled``) is left as the server ships it, as in Lakeserve's own
#: benchmarks.
DEFAULT_SESSION_SETTINGS: Mapping[str, str] = {"lakeserve.reuse.rows": "false"}

#: Dotted setting names such as ``lakeserve.reuse.rows`` or ``spark.sql.ansi.enabled``.
_SETTING_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_-]*(\.[A-Za-z_][A-Za-z0-9_-]*)*$")
#: gRPC status names that mean the server could not be reached or did not answer in time.
_CONNECTION_STATUSES = ("UNAVAILABLE", "DEADLINE_EXCEEDED")
#: How long a cancel keeps retrying while the query may not have reached the server yet.
_CANCEL_RETRY_S = 2.0
_CANCEL_POLL_S = 0.05


def _package_version(package: str) -> Optional[str]:
    try:
        from importlib.metadata import version

        return version(package)
    except Exception:
        return None


def _setting_value(value) -> str:
    """Setting values as Lakeserve parses them: booleans in lower case (JSON jobs pass bools)."""
    return str(value).lower() if isinstance(value, bool) else str(value)


def _non_empty(name: str, value) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be a non-empty string.")
    return value


def _error_condition(error: BaseException) -> Optional[str]:
    """The Spark error condition (error class) a server error carries, e.g. OPERATION_CANCELED."""
    for name in ("getCondition", "getErrorClass"):
        method = getattr(error, name, None)
        if callable(method):
            try:
                value = method()
            except Exception:
                value = None
            if value:
                return str(value)
    match = re.search(r"\[([A-Z][A-Z0-9_.]+)\]", str(error))
    return match.group(1) if match else None


def classify_lakeserve_error(error: BaseException, native_id: Optional[str]) -> ExecutionError:
    """Maps PySpark/gRPC errors to execution error categories without importing pyspark or grpc."""
    if isinstance(error, ExecutionError):
        return error
    class_names = [cls.__name__ for cls in type(error).__mro__]
    message = str(error) or type(error).__name__
    code = getattr(error, "code", None)
    status = None
    if callable(code):  # a raw grpc.RpcError
        try:
            status = getattr(code(), "name", None)
        except Exception:
            status = None
    if status is None:
        # PySpark keeps only the text of a gRPC error that carries no Spark error class.
        match = re.search(r"StatusCode\.([A-Z_]+)", message)
        status = match.group(1) if match else None
    if "RetriesExceeded" in class_names or status in _CONNECTION_STATUSES:
        return ExecutionError(message, category="connection", code=status or "RetriesExceeded", native_id=native_id)
    if "SparkConnectException" in class_names or "RpcError" in class_names:
        # The server rejected or failed the statement (or the session/password).
        return ExecutionError(
            message,
            category="engine",
            code=_error_condition(error) or status or type(error).__name__,
            native_id=native_id,
        )
    return ExecutionError(message, category="client", code=type(error).__name__, native_id=native_id)


def _close_own_channel(client) -> None:
    """`SparkConnectClient.close()` without shutting down the thread pool all clients share."""
    try:
        client._channel.close()
    finally:
        client._closed = True


def _guard_client_close(spark) -> None:
    """
    Makes closing this session's client close only its own gRPC channel.

    In PySpark 4.0 and 4.1, `SparkConnectClient.close()` also shuts down the release thread
    pool that every Spark Connect client in the process shares
    (`ExecutePlanResponseReattachableIterator.shutdown()`), and `SparkSession.stop()` and
    `SparkSession.__del__` both call it. Closing or garbage-collecting one session would then
    break result streams of the others ("cannot schedule new futures after shutdown"). PySpark
    builds without a `_channel` attribute are left as they are.
    """
    client = getattr(spark, "client", None)
    if client is not None and getattr(client, "_channel", None) is not None:
        client.close = types.MethodType(_close_own_channel, client)


def _release(spark) -> None:
    """Releases the session on the server and closes its client (see `_guard_client_close`)."""
    client = getattr(spark, "client", None)
    if client is None or not hasattr(client, "release_session"):
        spark.stop()
        return
    try:
        client.release_session()
    except Exception:
        logger.warning("Releasing the Lakeserve session on the server failed", exc_info=True)
    client.close()


class LakeserveQueryHandle:
    """
    One statement on a Lakeserve Spark Connect session (ADR-0002 query handle).

    The client assigns the Spark Connect operation ID before sending, so the native query
    ID is known on submit and `cancel()` interrupts exactly this operation
    (`InterruptRequest` by operation ID). Queries are sent as one SQL relation (PySpark's
    `spark.sql()` would send them twice: once as a command, then as a relation) and their
    Arrow batches are streamed to the runner as the server sends them. Statements (DDL,
    `SET`, `USE`) are sent as SQL commands and return no batches.

    The request is sent when `batches()` starts, inside the runner's timing boundary. This
    uses two PySpark client internals that are the same in 4.0 to 4.3:
    `SparkConnectClient._execute_plan_request_with_metadata()` and
    `SparkConnectClient._execute_and_fetch_as_iterator()`.
    """

    def __init__(self, spark, sql: str, kind: str = "query"):
        if kind not in ("query", "statement"):
            raise ExecutionError(f"Unknown statement kind {kind!r}.", category="client")
        from pyspark.sql.connect.plan import SQL

        self.native_id: Optional[str] = str(uuid.uuid4())
        self.kind = kind
        self._spark = spark
        client = spark.client
        plan = SQL(sql)
        request = client._execute_plan_request_with_metadata()
        request.operation_id = self.native_id
        if kind == "statement":
            request.plan.command.CopyFrom(plan.command(client))
        else:
            request.plan.root.CopyFrom(plan.plan(client))
        self._client = client
        self._request = request
        self._stream: Optional[Iterator[Any]] = None
        self._lock = threading.Lock()
        self._started = False
        #: The result stream ended, successfully or with an error: nothing runs on the server.
        self._done = False
        self._closed = False
        self._cancel_requested = False
        self._interrupt_confirmed = False
        #: Column names the server announced (also known for a result without batches).
        self.column_names: Optional[list] = None

    @property
    def executing(self) -> bool:
        return self._started and not self._done and not self._closed

    def batches(self) -> Iterator[Batch]:
        import pyarrow as pa

        with self._lock:
            if self._cancel_requested:
                raise ExecutionError(
                    "Cancelled before the statement was sent.", category="engine", code="OPERATION_CANCELED"
                )
            if self._started:
                raise ExecutionError("batches() can only be read once per query handle.", category="client")
            self._started = True
            self._stream = self._client._execute_and_fetch_as_iterator(self._request, {})
        try:
            for item in self._stream:
                if isinstance(item, pa.RecordBatch):
                    yield item
                elif self.column_names is None and type(item).__name__ == "StructType":
                    self.column_names = list(getattr(item, "names", []) or [])
        except Exception as error:
            self._done = True
            raise classify_lakeserve_error(error, self.native_id) from error
        # Not in a `finally`: a generator closed early (GeneratorExit) leaves the query running.
        self._done = True

    def _interrupt(self) -> bool:
        """Asks the server to interrupt this operation; True when the server reports it did."""
        interrupted = self._spark.interruptOperation(self.native_id) or []
        return self.native_id in interrupted

    def _interrupt_within(self, timeout_s: float) -> Optional[bool]:
        """
        `_interrupt()` bounded in time: PySpark retries an unreachable server with a backoff of
        minutes, which must not hold the runner's cancel watcher or `close()`. None when the
        call did not return in time; False when it failed or the server did not list the operation.
        """
        result: Dict[str, Any] = {}

        def call():
            try:
                result["interrupted"] = self._interrupt()
            except Exception:
                logger.debug("Interrupting Lakeserve operation %s failed", self.native_id, exc_info=True)
                result["interrupted"] = False

        thread = threading.Thread(target=call, name="lakebench-lakeserve-interrupt", daemon=True)
        thread.start()
        thread.join(max(timeout_s, 0.0))
        if thread.is_alive():
            return None
        if result["interrupted"]:
            self._interrupt_confirmed = True
        return result["interrupted"]

    def _interrupt_until(self, give_up: float) -> CancelOutcome:
        # The stream may have started before the server registered the operation: retry briefly.
        while True:
            interrupted = self._interrupt_within(give_up - time.monotonic())
            if interrupted:
                return CancelOutcome.CONFIRMED
            if self._done:
                return CancelOutcome.ALREADY_COMPLETED
            if interrupted is None or time.monotonic() >= give_up:
                return CancelOutcome.UNKNOWN
            time.sleep(_CANCEL_POLL_S)

    def cancel(self) -> CancelOutcome:
        with self._lock:
            if self._done:
                return CancelOutcome.ALREADY_COMPLETED
            self._cancel_requested = True
            if not self._started:
                # batches() refuses to send it.
                return CancelOutcome.REQUESTED
        return self._interrupt_until(time.monotonic() + _CANCEL_RETRY_S)

    def engine_timings(self) -> Dict[str, Optional[int]]:
        return {}

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._started and not self._done and not self._interrupt_confirmed:
            # Closed before the stream ended (an observer error, or a cancel the server never
            # confirmed): stop it on the server.
            outcome = self._interrupt_until(time.monotonic() + _CANCEL_RETRY_S)
            if outcome == CancelOutcome.UNKNOWN:
                logger.warning("Lakeserve operation %s may still be running after close", self.native_id)
        stream = self._stream
        if stream is not None and hasattr(stream, "close"):
            try:
                stream.close()
            except Exception:
                logger.debug("Closing the result stream of %s failed", self.native_id, exc_info=True)


class LakeserveSession:
    """
    Query session on a Lakeserve coordinator (ADR-0002 session contract).

    Each session is its own Spark Connect session (a new server-side session ID), so its
    settings, current catalog/database and temporary views are independent of the engine's
    and of other sessions. Settings are applied with `spark.conf.set` on open: Lakeserve
    rejects unknown setting names, so a typo fails here, not on the first measured query.
    Opening also reads `version()`, which checks the endpoint and the password.
    """

    def __init__(self, engine: "Lakeserve", settings: Optional[Mapping[str, str]] = None):
        effective = dict(engine.session_settings)
        for name, value in (settings or {}).items():
            if not isinstance(name, str) or not _SETTING_NAME.match(name):
                raise ExecutionError(f"Invalid Lakeserve setting name: {name!r}", category="client")
            effective[name] = _setting_value(value)
        self.engine = engine
        self._handles: "weakref.WeakSet[LakeserveQueryHandle]" = weakref.WeakSet()
        self.spark = engine._connect(effective)
        try:
            server_version = engine._read_server_version(self.spark)
        except BaseException:
            self._stop()
            raise
        self.session_info = SessionInfo(
            engine_id=engine.ENGINE_ID,
            engine_flavor=engine.ENGINE_FLAVOR,
            sdk_name="pyspark",
            sdk_version=_package_version("pyspark"),
            engine_version=engine.configured_version or server_version,
            compute={"total_cores": engine.total_cores, "compute_size": engine.compute_size},
            settings={"catalog": engine.catalog_name, "schema": engine.schema_name, **effective},
            native_query_handle="on_submit",
            cancellation="native",
        )

    def submit(self, sql: str, *, kind: str = "query", tag: Optional[str] = None, deadline: Optional[float] = None):
        try:
            handle = LakeserveQueryHandle(self.spark, sql, kind)
        except ExecutionError:
            raise
        except Exception as error:
            raise classify_lakeserve_error(error, None) from error
        self._handles.add(handle)
        return handle

    def _stop(self) -> None:
        try:
            _release(self.spark)
        except Exception:
            logger.warning("Releasing the Lakeserve session failed", exc_info=True)

    def close(self) -> None:
        for handle in list(self._handles):
            try:
                handle.close()
            except Exception:
                logger.warning("Closing Lakeserve query %s failed", handle.native_id, exc_info=True)
        self._stop()


class Lakeserve(BaseEngine):
    """Run query benchmarks against Iceberg tables served by a Lakeserve coordinator.

    Query-only: LakeBench does not start Lakeserve, load data into it or register tables.
    Tables must already be visible as ``catalog_name.schema_name.<table>``, for example
    Iceberg tables in an AWS Glue database that the server's ``glue`` catalog points at.
    Benchmark SQL is rendered with SQLGlot's ``spark`` dialect and qualified with the
    catalog and schema.

    Attributes
    ----------
    host : str
        Coordinator hostname or IP address.
    catalog_name : str
        Lakeserve catalog holding the benchmark tables (a name from the server's
        ``catalog.list``, e.g. ``glue``; ``lakeserve start`` names its own ``local``).
    schema_name : str
        Database in that catalog (for a Glue catalog, the Glue database).
    port : int, optional
        Spark Connect port. Defaults to 15002.
    password : str, optional
        The server's password (``--password-file`` or ``LAKESERVE_PASSWORD``). Omit it only
        for a server started with ``--no-password``.
    use_ssl : bool, optional
        Connect with TLS. Lakeserve itself speaks plaintext; use this only behind a
        TLS-terminating proxy. Defaults to False.
    session_settings : mapping, optional
        Settings for every session (``lakeserve.*`` and supported ``spark.*``), applied on
        top of `DEFAULT_SESSION_SETTINGS`.
    total_cores : int, optional
        Cores of the coordinator and workers, if known. Never inferred locally.
    compute_size : str, optional
        Deployment size label for results, e.g. ``1x m8gd.16xlarge``.
    engine_version : str, optional
        Server version. Read with ``SELECT version()`` when omitted.
    cost_per_hour : float, optional
        Total deployment hourly cost used for estimated query cost.
    """

    ENGINE_ID = "lakeserve"
    ENGINE_FLAVOR = "lakeserve"
    SQLGLOT_DIALECT = "spark"
    SUPPORTS_MOUNT_PATH = False
    SUPPORTS_ONELAKE = False
    SUPPORTS_SCHEMA_PREP = False
    SUPPORTS_LOAD = False
    REQUIRED_MODULES = ("pyspark", "grpc", "pyarrow")
    INSTALL_EXTRA = "lakeserve"
    DEFAULT_PORT = 15002

    def __init__(
        self,
        host: str,
        catalog_name: str,
        schema_name: str,
        port: int = DEFAULT_PORT,
        password: Optional[str] = None,
        use_ssl: bool = False,
        session_settings: Optional[Mapping[str, Any]] = None,
        total_cores: Optional[int] = None,
        compute_size: Optional[str] = None,
        engine_version: Optional[str] = None,
        cost_per_hour: Optional[float] = None,
    ):
        _non_empty("host", host)
        _non_empty("catalog_name", catalog_name)
        _non_empty("schema_name", schema_name)
        if any(part in host for part in ("://", "/", ";", "@")) or (":" in host and not host.startswith("[")):
            raise ValueError("host must be a hostname or IP address (IPv6 in brackets); give the port separately.")
        if isinstance(port, bool) or not isinstance(port, int) or not 0 < port < 65536:
            raise ValueError("port must be an integer between 1 and 65535.")
        if password is not None and not isinstance(password, str):
            raise ValueError("password must be a string when supplied.")
        if total_cores is not None and (
            isinstance(total_cores, bool) or not isinstance(total_cores, int) or total_cores <= 0
        ):
            raise ValueError("total_cores must be a positive integer when supplied.")
        settings = dict(DEFAULT_SESSION_SETTINGS)
        for name, value in (session_settings or {}).items():
            if not isinstance(name, str) or not _SETTING_NAME.match(name):
                raise ValueError(f"Invalid Lakeserve setting name: {name!r}")
            settings[name] = _setting_value(value)

        super().__init__()
        self.host = host
        self.port = port
        self.catalog_name = catalog_name
        self.schema_name = schema_name
        self.use_ssl = bool(use_ssl)
        self.session_settings: Dict[str, str] = settings
        self.total_cores = total_cores
        self.compute_size = compute_size
        self.configured_version = engine_version
        self._password = password
        self._configure_cost_inputs(cost_per_hour=cost_per_hour)

        self.spark = self._connect(self.session_settings)
        try:
            server_version = self._read_server_version(self.spark)
        except BaseException:
            self.close()
            raise
        self.version = engine_version or server_version or "unknown"
        self.extended_engine_metadata.update(
            {
                "pyspark_version": _package_version("pyspark") or "unknown",
                "catalog_name": catalog_name,
                "schema_name": schema_name,
                "sql_rendering_dialect": self.SQLGLOT_DIALECT,
                "auth_method": "password" if password else "none",
                "session_settings": ",".join(f"{key}={value}" for key, value in sorted(settings.items())),
            }
        )

    def _remote_url(self) -> str:
        parameters = []
        if self._password:
            parameters.append(f"password={quote(self._password, safe='')}")
        if self.use_ssl:
            parameters.append("use_ssl=true")
        suffix = "/;" + ";".join(parameters) if parameters else ""
        return f"sc://{self.host}:{self.port}{suffix}"

    def _connect(self, settings: Mapping[str, str]):
        """Opens a new Spark Connect session with `settings` applied."""
        from pyspark.sql.connect.session import SparkSession

        try:
            # Not `SparkSession.builder.remote(url).create()`: that makes the session the process's
            # default and active Spark Connect session, which `getOrCreate()` elsewhere (Sail's
            # engine, user code) would then return instead of connecting to its own server.
            spark = SparkSession(connection=self._remote_url())
        except Exception as error:
            raise classify_lakeserve_error(error, None) from error
        _guard_client_close(spark)
        try:
            for name, value in settings.items():
                spark.conf.set(name, value)
        except Exception as error:
            try:
                _release(spark)
            except Exception:
                logger.debug("Releasing a Lakeserve session after a settings error failed", exc_info=True)
            raise classify_lakeserve_error(error, None) from error
        return spark

    @staticmethod
    def _read_server_version(spark) -> Optional[str]:
        """`SELECT version()`, which also proves the endpoint and the password work: errors propagate."""
        handle = LakeserveQueryHandle(spark, "SELECT version() AS version")
        try:
            rows = [row for batch in handle.batches() for row in batch.to_pylist()]
        finally:
            handle.close()
        return str(rows[0]["version"]) if rows and rows[0].get("version") is not None else None

    def get_total_cores(self) -> Optional[int]:
        return self.total_cores

    def get_compute_size(self) -> str:
        return self.compute_size or (f"{self.total_cores}vCore" if self.total_cores is not None else "unknown")

    def execute_sql_query(self, query: str, return_data: bool = False, context_decorator: Optional[str] = None):
        if return_data:
            import pyarrow as pa

            handle = LakeserveQueryHandle(self.spark, query)
            try:
                batches = list(handle.batches())
            finally:
                handle.close()
            if batches:
                return pa.Table.from_batches(batches).to_pandas()
            import pandas as pd

            return pd.DataFrame(columns=handle.column_names or [])
        # Count rows inside the caller's timer without keeping them.
        handle = LakeserveQueryHandle(self.spark, query)
        try:
            row_count = sum(len(batch) for batch in handle.batches())
        finally:
            handle.close()
        return {"query_id": handle.native_id, "row_count": str(row_count)}

    def execute_sql_statement(self, statement: str, context_decorator: Optional[str] = None):
        handle = LakeserveQueryHandle(self.spark, statement, kind="statement")
        try:
            for _ in handle.batches():
                pass
        finally:
            handle.close()
        return {"query_id": handle.native_id}

    def load_parquet_to_delta(self, *args, **kwargs):
        raise NotImplementedError(
            "Lakeserve supports query benchmarks on existing Iceberg tables. Load and register data separately."
        )

    def load_delimited_to_delta(self, *args, **kwargs):
        raise NotImplementedError(
            "Lakeserve supports query benchmarks on existing Iceberg tables. Load and register data separately."
        )

    def open_session(self, settings: Optional[Mapping[str, str]] = None) -> LakeserveSession:
        """Opens a query session for `lakebench.execution` (query ID on submit, native cancel)."""
        return LakeserveSession(self, settings)

    def close(self):
        try:
            _release(self.spark)
        except Exception:
            logger.warning("Releasing the Lakeserve session failed", exc_info=True)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()
