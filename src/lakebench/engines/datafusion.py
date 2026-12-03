from __future__ import annotations

import json
import logging
import os
import posixpath
import re
import threading
from importlib.metadata import version
from typing import Any, Dict, Iterator, Mapping, Optional, Union
from urllib.parse import urlparse
from urllib.request import url2pathname

from ..execution.cancel import CancelOutcome
from ..execution.session import ExecutionError, SessionInfo
from .base import BaseEngine

logger = logging.getLogger(__name__)

#: DataFusion configuration keys are dotted names under the `datafusion.` namespace.
_SETTING_NAME = re.compile(r"^datafusion\.[A-Za-z0-9_]+(\.[A-Za-z0-9_]+)+$")
#: Settings recorded in every session's provenance even when not changed.
_REPORTED_SETTINGS = (
    "datafusion.execution.target_partitions",
    "datafusion.execution.batch_size",
    "datafusion.runtime.memory_limit",
    "datafusion.runtime.temp_directory",
)

TABLE_FORMATS = ("delta", "parquet")
DELTA_PROVIDERS = ("delta_table_provider", "arrow_dataset")
MEMORY_POOLS = ("auto", "fair", "greedy")
#: `effective_settings()` reads `information_schema.df_settings`, so this must stay on.
_INFORMATION_SCHEMA = "datafusion.catalog.information_schema"
#: Runtime keys replace the memory pool or disk manager on SET; restoring them cannot
#: reliably return the previous pool, so they are set only through the constructor.
_RUNTIME_PREFIX = "datafusion.runtime."


def _check_setting_name(name: str, *, session: bool) -> None:
    """Rejects names that are not DataFusion keys or that LakeBench must control itself."""
    if not isinstance(name, str) or not _SETTING_NAME.match(name):
        raise ValueError(f"Invalid DataFusion setting name: {name!r}")
    if name == _INFORMATION_SCHEMA:
        raise ValueError(f"{name} must stay enabled; LakeBench reads effective settings from it.")
    if session and name.startswith(_RUNTIME_PREFIX):
        raise ValueError(
            f"{name} cannot be a session setting: runtime settings change the memory pool or disk "
            "manager and are not restored reliably. Pass it to the DataFusion constructor instead."
        )


def _local_path(uri: str) -> Optional[str]:
    """
    Returns an absolute local path for a local URI, or None for a remote one.

    Accepts plain paths (relative or absolute, including Windows drive paths such as
    ``C:\\data``, which `urlparse` reports with a one-letter scheme) and ``file:`` URIs.
    """
    parsed = urlparse(uri)
    if parsed.scheme == "file":
        if parsed.netloc not in ("", "localhost"):
            return None
        path = url2pathname(parsed.path)
    elif len(parsed.scheme) == 1:
        return uri.replace(chr(92), "/")  # already absolute: a Windows drive path
    elif parsed.scheme == "" or os.path.isabs(uri):
        path = uri
    else:
        return None
    return os.path.abspath(path).replace(chr(92), "/")


class DataFusionQueryHandle:
    """
    Streams one query's Arrow batches from `DataFrame.execute_stream()`.

    Nothing runs until `batches()` is iterated: `submit` only creates the handle, so the
    runner's timing covers planning, execution and draining. DataFusion is embedded and
    has no native query ID.

    datafusion-python has no API to interrupt a running stream from another thread, so
    `cancel()` reports `unsupported`. A requested cancel is still enforced between
    batches: the stream is dropped (which stops DataFusion's execution tasks) and the
    attempt ends with an error instead of returning a partial result as complete.
    """

    native_id = None

    def __init__(self, ctx, sql: str, kind: str):
        self._ctx = ctx
        self._sql = sql
        self._kind = kind
        self._lock = threading.Lock()
        self._state = "pending"  # pending -> running -> done
        self._cancel_requested = False

    def _check_cancelled(self):
        if self._cancel_requested:
            raise ExecutionError("Query cancelled between result batches.", category="engine")

    def batches(self) -> Iterator[Any]:
        with self._lock:
            if self._cancel_requested:
                # Never started; later cancel() calls report that the attempt is over.
                self._state = "done"
            self._check_cancelled()
            self._state = "running"
        stream = None
        try:
            stream = self._ctx.sql(self._sql).execute_stream()
            for batch in stream:
                self._check_cancelled()
                if self._kind == "query":
                    yield batch.to_pyarrow()
        finally:
            # Dropping the stream releases DataFusion's execution tasks for this query.
            del stream
            with self._lock:
                self._state = "done"

    def cancel(self) -> CancelOutcome:
        with self._lock:
            if self._state == "done":
                return CancelOutcome.ALREADY_COMPLETED
            self._cancel_requested = True
        return CancelOutcome.UNSUPPORTED

    def engine_timings(self) -> Dict[str, Optional[int]]:
        return {}

    def close(self) -> None:
        return None


class DataFusionSession:
    """
    Query session on the engine's DataFusion `SessionContext` (ADR-0002 session contract).

    `settings` are DataFusion configuration keys (for example
    ``datafusion.execution.target_partitions``). They are applied with `SET` when the
    session opens and restored on `close()`, so a run does not leave the context changed.
    Tables must be registered (`DataFusion.register_table`) before the session opens so
    that their providers are part of the session's provenance.
    """

    def __init__(self, engine: "DataFusion", settings: Optional[Mapping[str, str]] = None):
        self.engine = engine
        self._ctx = engine.ctx
        self._previous: Dict[str, Optional[str]] = {}
        self._closed = False
        with engine._session_lock:
            if engine._open_session is not None:
                # Sessions share one SessionContext; overlapping SET/restore would interleave.
                raise ExecutionError(
                    "A DataFusion session is already open on this engine; close it before opening another.",
                    category="client",
                )
            engine._open_session = self
        try:
            for name, value in (settings or {}).items():
                try:
                    _check_setting_name(name, session=True)
                except ValueError as exc:
                    raise ExecutionError(str(exc), category="client") from exc
                previous = engine._current_setting(name)
                try:
                    engine._set(name, str(value))
                except Exception as exc:
                    raise ExecutionError(f"Could not set {name}: {exc}", category="client") from exc
                self._previous[name] = previous  # only settings that were actually changed
            effective = engine.effective_settings(tuple(self._previous))
            recorded = {name: value for name, value in effective.items() if value is not None}
            recorded.update(engine.provider_settings())
            sdk_version = _version_or_none("datafusion")
            self.session_info = SessionInfo(
                engine_id="datafusion",
                engine_flavor="embedded",
                sdk_name="datafusion",
                sdk_version=sdk_version,
                engine_version=sdk_version,
                compute={
                    "runner_cpu_count": os.cpu_count(),
                    "target_partitions": effective.get("datafusion.execution.target_partitions"),
                },
                settings=recorded,
                native_query_handle="none",
                cancellation="cooperative",
            )
        except BaseException:
            self.close()
            raise

    def _restore(self):
        for name, value in reversed(list(self._previous.items())):
            try:
                if value is None:
                    self.engine._reset(name)
                else:
                    self.engine._set(name, value)
            except Exception:
                logger.warning("Could not restore DataFusion setting %s", name, exc_info=True)
        self._previous = {}

    def submit(self, sql: str, *, kind: str = "query", tag: Optional[str] = None, deadline: Optional[float] = None):
        return DataFusionQueryHandle(self._ctx, sql, kind)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            self._restore()
        finally:
            with self.engine._session_lock:
                if self.engine._open_session is self:
                    self.engine._open_session = None


def _version_or_none(package: str) -> Optional[str]:
    try:
        return version(package)
    except Exception:
        return None


class DataFusion(BaseEngine):
    """Execute LakeBench query workloads with an embedded Apache DataFusion `SessionContext`.

    Attributes
    ----------
    schema_or_working_directory_uri : str
        Base URI holding one table per sub-directory (Delta tables or Parquet folders).
    table_format : {"delta", "parquet"}, optional
        Format of the tables under ``schema_or_working_directory_uri``.
    delta_provider : {"delta_table_provider", "arrow_dataset"}, optional
        How Delta tables are exposed to DataFusion.
    target_partitions : int, optional
        ``datafusion.execution.target_partitions``.
    batch_size : int, optional
        ``datafusion.execution.batch_size``.
    memory_limit : int or str, optional
        Memory pool size in bytes or as a size string such as ``"8G"``.
    memory_pool : {"auto", "fair", "greedy"}, optional
        Pool kind for ``memory_limit`` (see `__init__`).
    config_options : mapping, optional
        Additional ``datafusion.*`` configuration keys.
    cost_per_vcore_hour : float, optional
        Retail cost per vCore hour used for estimated job cost.
    cost_per_hour : float, optional
        Total hourly compute cost, mutually exclusive with
        ``cost_per_vcore_hour``.
    storage_options : dict, optional
        Storage options passed to ``deltalake`` for Delta tables.

    Notes
    -----
    This flavor runs queries only (``SUPPORTS_LOAD = False``); load tables with another
    engine (for example DuckDB or delta-rs) first. The table provider is recorded in
    ``extended_engine_metadata["table_provider"]`` and in session settings because
    different providers change pushdown and scan behaviour and are not equivalent
    performance configurations.
    """

    SQLGLOT_DIALECT = "postgres"
    SUPPORTS_ONELAKE = False
    SUPPORTS_SCHEMA_PREP = False
    SUPPORTS_LOAD = False
    SUPPORTS_MOUNT_PATH = True
    REQUIRES_TABLE_REGISTRATION = True
    TABLE_FORMAT = "delta"
    REQUIRED_MODULES = (
        "datafusion",
        "deltalake",
        "pyarrow",
    )
    INSTALL_EXTRA = "datafusion"

    def __init__(
        self,
        schema_or_working_directory_uri: str,
        table_format: str = "delta",
        delta_provider: str = "delta_table_provider",
        target_partitions: Optional[int] = None,
        batch_size: Optional[int] = None,
        memory_limit: Optional[Union[int, str]] = None,
        memory_pool: str = "auto",
        config_options: Optional[Mapping[str, str]] = None,
        cost_per_vcore_hour: Optional[float] = None,
        cost_per_hour: Optional[float] = None,
        storage_options: Optional[dict[str, Any]] = None,
    ):
        """
        Parameters
        ----------
        schema_or_working_directory_uri : str
            The base URI where tables are stored, one table per sub-directory.
        table_format : {"delta", "parquet"}, default "delta"
            ``"delta"`` registers each table as a Delta table; ``"parquet"`` registers each
            table directory with DataFusion's native Parquet listing table.
        delta_provider : {"delta_table_provider", "arrow_dataset"}, default "delta_table_provider"
            Delta tables only. ``"delta_table_provider"`` registers the ``deltalake``
            ``DeltaTable`` as a DataFusion table provider (FFI); ``"arrow_dataset"``
            registers ``DeltaTable.to_pyarrow_dataset()`` through DataFusion's Arrow
            dataset bridge.
        target_partitions : int, optional
            ``datafusion.execution.target_partitions``. DataFusion defaults to the CPU count.
        batch_size : int, optional
            ``datafusion.execution.batch_size``.
        memory_limit : int or str, optional
            Memory pool size in bytes, or a size string such as ``"8G"``. Unbounded when omitted.
        memory_pool : {"auto", "fair", "greedy"}, default "auto"
            Pool kind used with ``memory_limit``. ``"fair"`` is DataFusion's fair spill pool
            (spillable operators get equal shares); ``"greedy"`` serves reservations first come,
            first served. ``"auto"`` picks ``"greedy"`` when Delta tables are read through the
            Arrow dataset bridge (``arrow_dataset``, always on s3://) and ``"fair"`` otherwise:
            with DataFusion 54, queries over Arrow dataset tables can hang (no error, no progress)
            when the fair pool makes operators spill (seen on TPC-H q18 at SF1 with 3 GB).
            The pool used is reported as ``memory_pool``: ``"fair_spill"``, ``"greedy"`` or
            ``"unbounded"``.
        config_options : mapping, optional
            Additional ``datafusion.*`` configuration keys applied with ``SET``.
        cost_per_vcore_hour : float, optional
            The cost per vCore hour for the compute runtime.
        cost_per_hour : float, optional
            The total hourly cost for the compute runtime. Mutually exclusive with ``cost_per_vcore_hour``.
        storage_options : dict, optional
            Storage options passed to ``deltalake`` for Delta tables.
        """
        if table_format not in TABLE_FORMATS:
            raise ValueError(f"table_format must be one of {TABLE_FORMATS}, got {table_format!r}.")
        if memory_pool not in MEMORY_POOLS:
            raise ValueError(f"memory_pool must be one of {MEMORY_POOLS}, got {memory_pool!r}.")
        if memory_pool != "auto" and memory_limit is None:
            raise ValueError("memory_pool needs memory_limit; without a limit the pool is unbounded.")
        if delta_provider not in DELTA_PROVIDERS:
            raise ValueError(f"delta_provider must be one of {DELTA_PROVIDERS}, got {delta_provider!r}.")
        for name, value in (("target_partitions", target_partitions), ("batch_size", batch_size)):
            if value is not None and (isinstance(value, bool) or not isinstance(value, int) or value < 1):
                raise ValueError(f"{name} must be a positive integer, got {value!r}.")

        for name in config_options or {}:
            _check_setting_name(name, session=False)
        if "datafusion.runtime.memory_limit" in (config_options or {}):
            # SET replaces the memory pool with a different pool kind than `memory_limit` uses.
            raise ValueError("Set the memory pool with memory_limit, not config_options.")
        local_path = _local_path(schema_or_working_directory_uri or "")
        if table_format == "parquet" and local_path is None:
            raise ValueError(
                "DataFusion native Parquet tables are supported for local paths only in this flavor; "
                "remote object stores need an object store registration that is not implemented."
            )

        super().__init__(schema_or_working_directory_uri, storage_options)
        if local_path is not None:
            # BaseEngine strips "file:///", which turns an absolute file URI into a relative
            # path; use the resolved absolute path instead.
            self.schema_or_working_directory_uri = local_path
        import datafusion
        from datafusion import RuntimeEnvBuilder, SessionConfig, SessionContext

        self.table_format = table_format
        self.table_provider = "native_parquet" if table_format == "parquet" else delta_provider
        #: The provider asked for; `table_provider` is the one used (they differ on S3, see below).
        self.configured_table_provider = self.table_provider
        from ._object_store import is_s3

        if self.table_provider == "delta_table_provider" and is_s3(schema_or_working_directory_uri):
            # deltalake 1.6.2's FFI table provider cannot reach object stores from DataFusion 54
            # (data reads fail with "No suitable object store", whatever is registered); the Arrow
            # dataset bridge reads through delta-rs's own storage. Reported as the effective provider;
            # tables needing reader features the bridge lacks (deletion vectors) fail clearly.
            self.table_provider = "arrow_dataset"

        config = SessionConfig().with_information_schema(True)
        if target_partitions is not None:
            config = config.with_target_partitions(target_partitions)
        if batch_size is not None:
            config = config.with_batch_size(batch_size)
        runtime = RuntimeEnvBuilder()
        self.memory_pool = "unbounded"
        if memory_limit is not None:
            limit = (
                SessionContext.parse_capacity_limit("datafusion.runtime.memory_limit", memory_limit)
                if isinstance(memory_limit, str)
                else int(memory_limit)
            )
            if limit <= 0:
                raise ValueError(f"memory_limit must be positive, got {memory_limit!r}.")
            if memory_pool == "auto":
                memory_pool = "greedy" if self.table_provider == "arrow_dataset" else "fair"
            if memory_pool == "greedy":
                runtime = runtime.with_greedy_memory_pool(limit)
                self.memory_pool = "greedy"
            else:
                runtime = runtime.with_fair_spill_pool(limit)
                self.memory_pool = "fair_spill"

        self.ctx = SessionContext(config, runtime)
        self._session_lock = threading.Lock()
        self._open_session: Optional[DataFusionSession] = None
        for name, value in (config_options or {}).items():
            self._set(name, str(value))

        self.catalog_name = None
        self.schema_name = None
        self.table_providers: Dict[str, str] = {}
        #: Tables exposed through a lower-case column view (see `_expose_lowercase`).
        self.lowercased_tables: set = set()
        self.table_versions: Dict[str, str] = {}
        self.version: str = f"{datafusion.__version__} (deltalake=={version('deltalake')})"
        effective = self.effective_settings()
        self.extended_engine_metadata.update(
            {
                "table_format": self.table_format,
                "table_provider": self.table_provider,
                "configured_table_provider": self.configured_table_provider,
                "memory_pool": self.memory_pool,
                "sqlglot_dialect": self.SQLGLOT_DIALECT,
            }
        )
        self.extended_engine_metadata.update(
            {name.split(".")[-1]: value for name, value in effective.items() if value is not None}
        )
        self._configure_cost_inputs(
            cost_per_vcore_hour=cost_per_vcore_hour,
            cost_per_hour=cost_per_hour,
            automatic_cost_per_vcore_hour=getattr(self, "_autocalc_usd_cost_per_vcore_hour", None),
        )

    # -- settings -------------------------------------------------------------------------

    def _set(self, name: str, value: str) -> None:
        literal = value.replace("'", "''")
        self.ctx.sql(f"SET {name} = '{literal}'").collect()

    def _reset(self, name: str) -> None:
        self.ctx.sql(f"RESET {name}").collect()

    def _current_setting(self, name: str) -> Optional[str]:
        return self.effective_settings((name,), reported=False).get(name)

    def effective_settings(self, names=(), reported: bool = True) -> Dict[str, Optional[str]]:
        """Reads configuration values from `information_schema.df_settings`."""
        wanted = tuple(_REPORTED_SETTINGS if reported else ()) + tuple(names)
        if not wanted:
            return {}
        quoted = ", ".join("'" + name.replace("'", "''") + "'" for name in wanted)
        rows = self.ctx.sql(f"SELECT name, value FROM information_schema.df_settings WHERE name IN ({quoted})")
        found = {row["name"]: row["value"] for row in rows.to_pylist()}
        return {name: found.get(name) for name in wanted}

    def provider_settings(self) -> Dict[str, str]:
        """Table-provider facts recorded with every session (LB-DATA-09)."""
        settings = {
            "lakebench.table_format": self.table_format,
            "lakebench.table_provider": self.table_provider,
            "lakebench.configured_table_provider": self.configured_table_provider,
            "lakebench.memory_pool": self.memory_pool,
        }
        if self.table_providers:
            settings["lakebench.table_providers"] = json.dumps(self.table_providers, sort_keys=True)
        if self.table_versions:
            settings["lakebench.table_versions"] = json.dumps(self.table_versions, sort_keys=True)
        return settings

    # -- tables and queries ---------------------------------------------------------------

    def table_uri(self, table_name: str) -> str:
        return posixpath.join(self.schema_or_working_directory_uri, table_name)

    def register_table(self, table_name: str):
        """
        Registers a table with the configured provider, replacing an earlier registration.

        - ``native_parquet``: DataFusion's Parquet listing table over the table directory.
        - ``delta_table_provider``: the ``deltalake.DeltaTable`` FFI table provider.
        - ``arrow_dataset``: ``DeltaTable.to_pyarrow_dataset()`` via the Arrow dataset bridge.
        """
        raw_name = f"__lakebench_raw_{table_name}"
        uri = self.table_uri(table_name)
        provider = self.table_provider
        delta_table = None
        if provider == "native_parquet":
            # DataFusion's own (merged) schema, read under a staging name.
            staging = f"__lakebench_new_{table_name}"
            self.ctx.register_parquet(staging, uri)
            try:
                names = [field.name for field in self.ctx.table(staging).schema()]
            finally:
                self.ctx.deregister_table(staging)
            source = None
        else:
            from deltalake import DeltaTable

            delta_table = DeltaTable(uri, storage_options=self.storage_options or None)
            names = list(delta_table.schema().to_arrow().names)
            source = delta_table if provider == "delta_table_provider" else self._arrow_dataset(table_name, delta_table)
        # Reading the schema and checking it happen before the earlier registration is replaced.
        self._check_case_clashes(table_name, names)
        for name in (table_name, raw_name):
            if self.ctx.table_exist(name):
                self.ctx.deregister_table(name)

        def register(name: str) -> None:
            if provider == "native_parquet":
                self.ctx.register_parquet(name, uri)
            elif provider == "delta_table_provider":
                self.ctx.register_table(name, source)
            else:
                self.ctx.register_dataset(name, source)

        lowercased = any(name != name.lower() for name in names)
        if lowercased:
            register(raw_name)
            try:
                self._expose_lowercase(table_name, raw_name, names)
            except Exception:
                self.ctx.deregister_table(raw_name)  # no dangling raw table
                raise
        else:
            register(table_name)  # lower-case tables: registered once, directly, as before
        if delta_table is not None:
            self.table_versions[table_name] = str(delta_table.version())
        (self.lowercased_tables.add if lowercased else self.lowercased_tables.discard)(table_name)
        if self.lowercased_tables:
            self.extended_engine_metadata["column_names_lowercased"] = ",".join(sorted(self.lowercased_tables))
        else:
            self.extended_engine_metadata.pop("column_names_lowercased", None)
        self.table_providers[table_name] = provider

    @staticmethod
    def _check_case_clashes(table_name: str, names) -> None:
        lowered = [name.lower() for name in names]
        clashes = sorted({name for name in lowered if lowered.count(name) > 1})
        if clashes:
            raise ValueError(
                f"Table {table_name} has columns that differ only by case ({', '.join(clashes)}); "
                "they cannot be exposed under lower-case names."
            )

    def _arrow_dataset(self, table_name: str, delta_table):
        try:
            return delta_table.to_pyarrow_dataset()
        except Exception as error:
            if type(error).__name__ != "DeltaProtocolError":
                raise
            raise ValueError(
                f"DataFusion cannot read Delta table {table_name} through the Arrow dataset bridge: {error} "
                "On s3:// this bridge is the only DataFusion path (deltalake's FFI provider cannot reach "
                "DataFusion object stores), so tables with reader features such as deletion vectors are not "
                "supported there; use DuckDB, or a copy of the table without those features."
            ) from error

    def _expose_lowercase(self, table_name: str, raw_name: str, names) -> None:
        """Registers ``table_name`` as a view aliasing each column of ``raw_name`` to lower case.

        DataFusion lower-cases unquoted identifiers, so tables written with upper-case column
        names (e.g. by Spark/Databricks: ``L_SHIPDATE``) would not match the canonical queries.
        A quoted identifier keeps the source case.
        """
        import datafusion

        columns = [datafusion.col('"' + name.replace('"', '""') + '"').alias(name.lower()) for name in names]
        self.ctx.register_view(table_name, self.ctx.table(raw_name).select(*columns))

    def load_parquet_to_delta(self, *args, **kwargs):
        raise NotImplementedError(
            "DataFusion supports query benchmarks on existing tables. Load data with another engine first."
        )

    def load_delimited_to_delta(self, *args, **kwargs):
        raise NotImplementedError(
            "DataFusion supports query benchmarks on existing tables. Load data with another engine first."
        )

    def execute_sql_query(self, query: str, context_decorator: Optional[str] = None):
        """
        Executes a query and drains every result batch; planning alone is not a measured query.
        """
        row_count = 0
        for batch in self.ctx.sql(query).execute_stream():
            row_count += batch.to_pyarrow().num_rows
        return {"row_count": str(row_count)}

    def execute_sql_statement(self, statement: str, context_decorator: Optional[str] = None):
        self.ctx.sql(statement).collect()

    def open_session(self, settings: Optional[Mapping[str, str]] = None) -> DataFusionSession:
        """Opens a query session for `lakebench.execution`; `settings` are restored on close."""
        return DataFusionSession(self, settings)
