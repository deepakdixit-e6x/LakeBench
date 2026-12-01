from __future__ import annotations

from importlib.metadata import version
from typing import Any, Mapping, Optional

from ..execution.session import ExecutionError, SessionInfo
from ..execution.threaded import ThreadedExecuteHandle
from .base import BaseEngine


def _classify_error(error: BaseException, native_id: Optional[str]) -> BaseException:
    """Maps connector (gRPC) errors to execution error categories without importing grpc."""
    code = getattr(error, "code", None)
    code_name = None
    if callable(code):
        try:
            code_name = getattr(code(), "name", None)
        except Exception:
            code_name = None
    category = "connection" if code_name in ("UNAVAILABLE", "DEADLINE_EXCEEDED") else "engine"
    details = getattr(error, "details", None)
    message = details() if callable(details) else str(error)
    return ExecutionError(
        message or type(error).__name__, category=category, code=code_name or type(error).__name__, native_id=native_id
    )


class E6DataSession:
    """
    Query session on an e6data cluster (ADR-0002 session contract).

    The connector's `Cursor.execute()` prepares the statement (assigning the query ID)
    and then blocks until the query finishes. It runs on a helper thread so the query ID
    is observable right after prepare and `Cursor.cancel(query_id)` can stop a running
    query. Reading the ID before `execute()` returns relies on the connector's
    `Cursor._query_id` attribute (connector 2.3.15, the pinned version).
    """

    def __init__(self, engine: "E6Data", settings: Optional[Mapping[str, str]] = None):
        if settings:
            raise ExecutionError("E6Data sessions do not accept session settings yet.", category="unsupported")
        self.engine = engine
        self.session_info = SessionInfo(
            engine_id="e6data",
            engine_flavor="remote_cluster",
            sdk_name="e6data-python-connector",
            sdk_version=engine.extended_engine_metadata.get("connector_version"),
            engine_version=None if engine.version == "unknown" else engine.version,
            compute={"total_cores": engine.total_cores, "compute_size": engine.compute_size},
            settings={"catalog": engine.catalog_name, "schema": engine.schema_name},
            native_query_handle="on_submit",
            cancellation="native",
        )

    def submit(self, sql: str, *, kind: str = "query", tag: Optional[str] = None, deadline: Optional[float] = None):
        cursor = self.engine.connection.cursor(catalog_name=self.engine.catalog_name, db_name=self.engine.schema_name)
        try:
            return ThreadedExecuteHandle(
                execute=lambda: cursor.execute(sql),
                read_native_id=lambda: getattr(cursor, "_query_id", None),
                id_from_result=lambda query_id: query_id,  # execute() returns the query ID
                deadline=deadline,
                fetch=cursor.fetchall_buffer,
                cancel=cursor.cancel,
                close=cursor.close,
                classify=_classify_error,
                thread_name="lakebench-e6data-execute",
            )
        except BaseException:
            cursor.close()
            raise

    def close(self) -> None:
        return None


class E6Data(BaseEngine):
    """Run query benchmarks against tables registered in an e6data catalog.

    Attributes
    ----------
    host : str
        Cluster hostname.
    username : str
        e6data account email.
    password : str
        e6data access token.
    catalog_name : str
        Catalog containing the benchmark tables.
    schema_name : str
        Database containing the benchmark tables.
    port : int, optional
        Cluster port. Defaults to 443 (TLS).
    secure : bool, optional
        Enable TLS for the connector. Defaults to True; the access token is sent to the
        cluster, so plaintext (typically port 80) must be chosen explicitly.
    connection_options : mapping, optional
        Additional connector options, such as ssl_cert, cluster_name and grpc_options.
    total_cores : int, optional
        Remote cluster cores, if known; never inferred from the client machine.
    compute_size : str, optional
        Remote cluster size label used in benchmark results.
    engine_version : str, optional
        Remote engine version, if known.
    cost_per_hour : float, optional
        Total cluster hourly cost used for estimated query cost.
    """

    # Use Spark-compatible SQL rendering: the upstream SQLGlot dependency does
    # not ship e6data's custom E6 dialect. Live compatibility must be checked on
    # the target cluster before comparing benchmark results.
    SQLGLOT_DIALECT = "spark"
    SUPPORTS_MOUNT_PATH = False
    SUPPORTS_ONELAKE = False
    SUPPORTS_SCHEMA_PREP = False
    SUPPORTS_LOAD = False
    REQUIRED_MODULES = ("e6data_python_connector", "pandas")
    INSTALL_EXTRA = "e6data"

    def __init__(
        self,
        host: str,
        username: str,
        password: str,
        catalog_name: str,
        schema_name: str,
        port: int = 443,
        secure: bool = True,
        connection_options: Optional[Mapping[str, Any]] = None,
        total_cores: Optional[int] = None,
        compute_size: Optional[str] = None,
        engine_version: Optional[str] = None,
        cost_per_hour: Optional[float] = None,
    ):
        for name, value in (
            ("host", host),
            ("username", username),
            ("password", password),
            ("catalog_name", catalog_name),
            ("schema_name", schema_name),
        ):
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} must be a non-empty string.")
        if total_cores is not None and (
            isinstance(total_cores, bool) or not isinstance(total_cores, int) or total_cores <= 0
        ):
            raise ValueError("total_cores must be a positive integer when supplied.")
        options = dict(connection_options or {})
        reserved = {"host", "port", "username", "password", "catalog", "database", "secure"}.intersection(options)
        if reserved:
            raise ValueError(f"Use the named engine parameters instead of connection_options for: {sorted(reserved)}")

        super().__init__()
        from e6data_python_connector import Connection

        self.catalog_name = catalog_name
        self.schema_name = schema_name
        self.total_cores = total_cores
        self.compute_size = compute_size
        self.version = engine_version or "unknown"
        self._configure_cost_inputs(cost_per_hour=cost_per_hour)
        self.extended_engine_metadata.update(
            {
                "connector_version": version("e6data-python-connector"),
                "catalog_name": catalog_name,
                "schema_name": schema_name,
                "sql_rendering_dialect": self.SQLGLOT_DIALECT,
            }
        )
        self.connection = Connection(
            host=host,
            port=port,
            username=username,
            password=password,
            catalog=catalog_name,
            database=schema_name,
            secure=secure,
            **options,
        )

    def get_total_cores(self) -> Optional[int]:
        return self.total_cores

    def get_compute_size(self) -> str:
        return self.compute_size or (f"{self.total_cores}vCore" if self.total_cores is not None else "unknown")

    def execute_sql_query(self, query: str, return_data: bool = False, context_decorator: Optional[str] = None):
        with self.connection.cursor(catalog_name=self.catalog_name, db_name=self.schema_name) as cursor:
            query_id = cursor.execute(query)
            if return_data:
                import pandas as pd

                rows = cursor.fetchall()
                return pd.DataFrame(rows, columns=[column[0] for column in cursor.description])

            # Drain server batches within the timer without retaining all rows.
            # Cursor.close() clears the server query handle, including on error.
            row_count = 0
            for batch in cursor.fetchall_buffer():
                row_count += len(batch)
            return {"query_id": str(query_id), "row_count": str(row_count)}

    def execute_sql_statement(self, statement: str, context_decorator: Optional[str] = None):
        return self.execute_sql_query(statement, context_decorator=context_decorator)

    def load_parquet_to_delta(self, *args, **kwargs):
        raise NotImplementedError("E6Data supports query benchmarks on existing catalog tables. Load data separately.")

    def load_delimited_to_delta(self, *args, **kwargs):
        raise NotImplementedError("E6Data supports query benchmarks on existing catalog tables. Load data separately.")

    def open_session(self, settings: Optional[Mapping[str, str]] = None) -> E6DataSession:
        """Opens a query session for `lakebench.execution` (native query ID and cancellation)."""
        return E6DataSession(self, settings)

    def close(self):
        self.connection.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()
