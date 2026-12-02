from __future__ import annotations

import logging
import os
import posixpath
import re
import threading
from importlib.metadata import version
from typing import Any, Dict, Iterator, Mapping, Optional

from ..execution.cancel import CancelOutcome
from ..execution.session import ExecutionError, SessionInfo
from .base import BaseEngine
from .delta_rs import DeltaRs

logger = logging.getLogger(__name__)

_SETTING_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
#: Settings recorded in every session's provenance even when not changed.
_REPORTED_SETTINGS = ("threads", "memory_limit", "temp_directory", "max_temp_directory_size", "integer_division")


class DuckDBQueryHandle:
    """
    Streams one query's Arrow batches. Execution starts in `batches()`, after the runner
    has attached its cancellation watcher, so `cancel()` (`connection.interrupt()`) can
    stop it at any point. DuckDB is embedded: there is no native query ID.
    """

    native_id = None

    def __init__(self, connection, sql: str, kind: str, batch_rows: int):
        self._connection = connection
        self._sql = sql
        self._kind = kind
        self._batch_rows = batch_rows
        self._lock = threading.Lock()
        self._state = "pending"  # pending -> running -> done
        self._cancel_requested = False

    def _check_cancelled(self):
        # An interrupt that lands just before DuckDB starts the query is cleared by DuckDB,
        # so a pending cancel is also enforced here.
        if self._cancel_requested:
            raise ExecutionError("Query cancelled.", category="engine")

    def batches(self) -> Iterator[Any]:
        with self._lock:
            self._check_cancelled()
            self._state = "running"
        try:
            result = self._connection.execute(self._sql)
            self._check_cancelled()
            if self._kind == "query" and result.description is not None:
                reader = (
                    result.to_arrow_reader(self._batch_rows)
                    if hasattr(result, "to_arrow_reader")
                    else result.fetch_record_batch(self._batch_rows)
                )
                for batch in reader:
                    self._check_cancelled()
                    yield batch
        finally:
            with self._lock:
                self._state = "done"

    def cancel(self) -> CancelOutcome:
        with self._lock:
            if self._state == "done":
                return CancelOutcome.ALREADY_COMPLETED
            self._cancel_requested = True
            if self._state == "running":
                # Only interrupt while this query owns the connection.
                self._connection.interrupt()
        return CancelOutcome.REQUESTED

    def engine_timings(self) -> Dict[str, Optional[int]]:
        return {}

    def close(self) -> None:
        return None


class DuckDBSession:
    """
    Query session on the engine's DuckDB connection (ADR-0002 session contract).

    `settings` are applied with `SET` when the session opens and the previous values are
    restored on `close()`, so a run does not leave the connection changed.
    """

    def __init__(self, engine: "DuckDB", settings: Optional[Mapping[str, str]] = None, batch_rows: int = 65536):
        self.engine = engine
        self._connection = engine.duckdb
        self._batch_rows = batch_rows
        self._previous: Dict[str, str] = {}
        try:
            for name, value in (settings or {}).items():
                if not _SETTING_NAME.match(name):
                    raise ExecutionError(f"Invalid DuckDB setting name: {name!r}", category="client")
                previous = self._current(name)
                literal = str(value).replace("'", "''")
                self._connection.execute(f"SET {name} = '{literal}'")
                self._previous[name] = previous  # only settings that were actually changed
        except BaseException:
            self._restore()
            raise
        effective = {name: self._current(name) for name in _REPORTED_SETTINGS}
        effective.update({name: self._current(name) for name in self._previous})
        self.session_info = SessionInfo(
            engine_id="duckdb",
            engine_flavor="embedded",
            sdk_name="duckdb",
            sdk_version=_version_or_none("duckdb"),
            engine_version=_version_or_none("duckdb"),
            compute={"runner_cpu_count": os.cpu_count(), "threads": effective.get("threads")},
            settings={k: v for k, v in effective.items() if v is not None},
            native_query_handle="none",
            cancellation="native",
        )

    def _current(self, name: str) -> Optional[str]:
        try:
            row = self._connection.execute("SELECT current_setting(?)", [name]).fetchone()
        except Exception:
            return None
        return None if row is None or row[0] is None else str(row[0])

    def _restore(self):
        for name, value in reversed(list(self._previous.items())):
            try:
                if value is None:
                    self._connection.execute(f"RESET {name}")
                else:
                    literal = value.replace("'", "''")
                    self._connection.execute(f"SET {name} = '{literal}'")
            except Exception:
                logger.warning("Could not restore DuckDB setting %s", name, exc_info=True)
        self._previous = {}

    def submit(self, sql: str, *, kind: str = "query", tag: Optional[str] = None, deadline: Optional[float] = None):
        return DuckDBQueryHandle(self._connection, sql, kind, self._batch_rows)

    def close(self) -> None:
        self._restore()


def _version_or_none(package: str) -> Optional[str]:
    try:
        return version(package)
    except Exception:
        return None


def _sql_string(value) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def duckdb_s3_secret_sql(storage_options: dict) -> str:
    """``CREATE SECRET`` for DuckDB's S3 access from delta-rs style storage options.

    With keys: KEY_ID/SECRET (and SESSION_TOKEN); otherwise the AWS credential chain. Region,
    and for S3-compatible endpoints ENDPOINT (host[:port]), path-style URLs and USE_SSL.
    """
    from urllib.parse import urlparse

    options = {str(k).lower(): v for k, v in (storage_options or {}).items() if v not in (None, "")}

    def first(*names):
        return next((options[n] for n in names if n in options), None)

    key_id = first("aws_access_key_id", "access_key_id", "key")
    secret = first("aws_secret_access_key", "secret_access_key", "secret")
    token = first("aws_session_token", "session_token", "aws_token", "token")
    region = first("aws_region", "region", "aws_default_region")
    endpoint = first("aws_endpoint_url", "aws_endpoint", "endpoint_url", "endpoint")
    parts = ["TYPE S3"]
    if key_id and secret:
        parts += [f"KEY_ID {_sql_string(key_id)}", f"SECRET {_sql_string(secret)}"]
        if token:
            parts.append(f"SESSION_TOKEN {_sql_string(token)}")
    else:
        parts.append("PROVIDER credential_chain")
    if region:
        parts.append(f"REGION {_sql_string(region)}")
    if endpoint:
        parsed = urlparse(endpoint if "://" in endpoint else f"https://{endpoint}")
        parts += [
            f"ENDPOINT {_sql_string(parsed.netloc)}",
            "URL_STYLE 'path'",
            f"USE_SSL {'false' if parsed.scheme == 'http' else 'true'}",
        ]
    return "CREATE OR REPLACE SECRET lakebench_s3 (" + ", ".join(parts) + ");"


class DuckDB(BaseEngine):
    """Execute LakeBench workloads with an embedded DuckDB connection.

    Attributes
    ----------
    schema_or_working_directory_uri : str
        Base URI used to store Delta tables.
    cost_per_vcore_hour : float, optional
        Retail cost per vCore hour used for estimated job cost.
    cost_per_hour : float, optional
        Total hourly compute cost, mutually exclusive with
        ``cost_per_vcore_hour``.
    storage_options : dict, optional
        Filesystem credentials and options passed to Delta Lake clients.

    Notes
    -----
    Cloud storage credentials are passed through ``storage_options`` or
    discovered from the runtime environment. Delta tables are written through
    delta-rs and queried through DuckDB.
    """

    SQLGLOT_DIALECT = "duckdb"
    SUPPORTS_ONELAKE = True
    SUPPORTS_SCHEMA_PREP = True
    SUPPORTS_MOUNT_PATH = True
    REQUIRES_TABLE_REGISTRATION = True
    REQUIRED_MODULES = (
        "duckdb",
        "deltalake",
        "pyarrow",
    )
    INSTALL_EXTRA = "duckdb"

    def __init__(
        self,
        schema_or_working_directory_uri: str,
        cost_per_vcore_hour: Optional[float] = None,
        cost_per_hour: Optional[float] = None,
        storage_options: Optional[dict[str, Any]] = None,
    ):
        """
        Parameters
        ----------
        schema_or_working_directory_uri : str
            The base URI where tables are stored. This could be an arbitrary directory or
            schema path within a metastore.
        cost_per_vcore_hour : float, optional
            The cost per vCore hour for the compute runtime. If None, cost calculations are auto calculated
            where possible.
        cost_per_hour : float, optional
            The total hourly cost for the compute runtime. Mutually exclusive with ``cost_per_vcore_hour``.
        storage_options : dict, optional
            A dictionary of storage options to pass to the engine for filesystem access. Optional as LakeBench
            will attempt to read from environment variables depeneding on the compute runtime.
        """

        super().__init__(schema_or_working_directory_uri, storage_options)
        import duckdb

        self.duckdb = duckdb.connect()
        self.deltars = DeltaRs()
        self.catalog_name = None
        self.schema_name = None
        if self.schema_or_working_directory_uri.startswith("abfss://"):
            self.duckdb.sql(
                f""" CREATE OR REPLACE SECRET onelake ( TYPE AZURE, PROVIDER ACCESS_TOKEN, ACCESS_TOKEN '{os.getenv("AZURE_STORAGE_TOKEN")}') ;"""
            )
        elif self.schema_or_working_directory_uri.startswith(("s3://", "s3a://")):
            self.duckdb.sql(duckdb_s3_secret_sql(self.storage_options))

        self.version: str = f"{version('duckdb')} (deltalake=={version('deltalake')})"
        self._configure_cost_inputs(
            cost_per_vcore_hour=cost_per_vcore_hour,
            cost_per_hour=cost_per_hour,
            automatic_cost_per_vcore_hour=getattr(self, "_autocalc_usd_cost_per_vcore_hour", None),
        )

    def _create_empty_table(self, table_name: str, ddl: str):
        if not ddl.strip().startswith("CREATE OR REPLACE TABLE"):
            ddl = ddl.replace("CREATE TABLE", "CREATE OR REPLACE TABLE")
        # Create in memory table
        self.duckdb.sql(ddl)

        arrow_df = self.duckdb.sql(f"FROM {table_name}")

        # Write empty in-memory table as Delta
        self.deltars.write_deltalake(
            table_or_uri=posixpath.join(self.schema_or_working_directory_uri, table_name),
            data=arrow_df,
            mode="overwrite",
            storage_options=self.storage_options,
        )
        # Drop the in-memory table
        self.duckdb.sql(f"DROP TABLE IF EXISTS {table_name}")

    def load_parquet_to_delta(
        self,
        parquet_folder_uri: str,
        table_name: str,
        table_is_precreated: bool = False,
        context_decorator: Optional[str] = None,
        column_name_mapping: Optional[Mapping[str, str]] = None,
    ):
        parquet_relation = self.duckdb.sql(
            f""" FROM parquet_scan('{posixpath.join(parquet_folder_uri, "*.parquet")}') """
        )
        resolved_mapping = self._resolve_column_name_mapping(table_name, parquet_relation.columns, column_name_mapping)
        if resolved_mapping:

            def quote_identifier(identifier: str) -> str:
                return f'"{identifier.replace(chr(34), chr(34) * 2)}"'

            projection = ", ".join(
                (
                    f"{quote_identifier(column)} AS {quote_identifier(resolved_mapping[column])}"
                    if column in resolved_mapping
                    else quote_identifier(column)
                )
                for column in parquet_relation.columns
            )
            parquet_relation = parquet_relation.select(projection)
        arrow_df = parquet_relation.fetch_record_batch()
        self.deltars.write_deltalake(
            table_or_uri=posixpath.join(self.schema_or_working_directory_uri, table_name),
            data=arrow_df,
            mode="overwrite",
            storage_options=self.storage_options,
        )

    def load_delimited_to_delta(
        self,
        folder_uri: str,
        table_name: str,
        columns,
        file_pattern: str,
        table_is_precreated: bool = False,
        context_decorator: Optional[str] = None,
        column_name_mapping: Optional[Mapping[str, str]] = None,
    ):
        from ..utils.schema_utils import NATIVE_DELIMITER, TRAILING_DELIMITER_COLUMN, schema_to_sql_types

        def quote_identifier(identifier: str) -> str:
            return f'"{identifier.replace(chr(34), chr(34) * 2)}"'

        sql_types = schema_to_sql_types(columns, self.SQLGLOT_DIALECT)
        # The generators terminate every line with a delimiter, producing one more
        # field than the table has columns.
        sql_types[TRAILING_DELIMITER_COLUMN] = "VARCHAR"
        column_spec = ", ".join(f"{quote_identifier(name)}: '{sql_type}'" for name, sql_type in sql_types.items())
        glob_path = posixpath.join(folder_uri, file_pattern)
        relation = self.duckdb.sql(
            f"""
            FROM read_csv(
                '{glob_path}',
                delim = '{NATIVE_DELIMITER}',
                header = false,
                quote = '',
                escape = '',
                nullstr = '',
                columns = {{{column_spec}}}
            )
            """
        ).select(", ".join(quote_identifier(name) for name, _ in columns))
        resolved_mapping = self._resolve_column_name_mapping(table_name, relation.columns, column_name_mapping)
        if resolved_mapping:
            projection = ", ".join(
                (
                    f"{quote_identifier(column)} AS {quote_identifier(resolved_mapping[column])}"
                    if column in resolved_mapping
                    else quote_identifier(column)
                )
                for column in relation.columns
            )
            relation = relation.select(projection)
        self.deltars.write_deltalake(
            table_or_uri=posixpath.join(self.schema_or_working_directory_uri, table_name),
            data=relation.fetch_record_batch(),
            mode="overwrite",
            storage_options=self.storage_options,
        )

    def open_session(self, settings: Optional[Mapping[str, str]] = None) -> DuckDBSession:
        """Opens a query session for `lakebench.execution`; `settings` are restored on close."""
        return DuckDBSession(self, settings)

    def register_table(self, table_name: str):
        """
        Register a Delta table in DuckDB.
        """
        self.duckdb.sql(f"""
            CREATE OR REPLACE VIEW {table_name} 
            AS SELECT * FROM delta_scan('{posixpath.join(self.schema_or_working_directory_uri, table_name)}')
        """)

    def execute_sql_query(self, query: str, context_decorator: Optional[str] = None):
        """
        Execute a SQL query using DuckDB.
        """
        result = self.duckdb.sql(query).arrow()

    def optimize_table(self, table_name: str):
        fact_table = self.deltars.DeltaTable(
            table_uri=posixpath.join(self.schema_or_working_directory_uri, table_name),
            storage_options=self.storage_options,
        )
        fact_table.optimize.compact()

    def vacuum_table(self, table_name: str, retain_hours: int = 168, retention_check: bool = True):
        fact_table = self.deltars.DeltaTable(
            table_uri=posixpath.join(self.schema_or_working_directory_uri, table_name),
            storage_options=self.storage_options,
        )
        fact_table.vacuum(retain_hours, enforce_retention_duration=retention_check, dry_run=False)
