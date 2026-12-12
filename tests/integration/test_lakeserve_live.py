"""
Live qualification of the Lakeserve engine against a running server.

Skipped unless ``LAKEBENCH_LAKESERVE_HOST`` is set. LakeBench never starts Lakeserve; for
these tests a single-node server runs in Docker with a host directory mounted read-only:

    docker run -d --name lakeserve -e LAKESERVE_PASSWORD=lakebench -p 15002:15002 \\
      -v /tmp/lakeserve-data:/input:ro ghcr.io/contrastdata/lakeserve:0.2.1 \\
      start --data-dir /data --address 0.0.0.0:15002 --http-address 0.0.0.0:15080

TPC-H and TPC-DS are generated at SF 0.1 with the bundled tpcgen-cli into
``LAKEBENCH_LAKESERVE_DATA_DIR`` (the host side of the mount), then created as Iceberg
tables in the server's catalog with ``CREATE TABLE ... AS SELECT * FROM '<parquet>'``.
DuckDB reads the same Parquet files as the reference for result comparison.

Environment: ``LAKEBENCH_LAKESERVE_HOST`` (required), ``LAKEBENCH_LAKESERVE_PORT`` (15002),
``LAKEBENCH_LAKESERVE_PASSWORD`` (``lakebench``), ``LAKEBENCH_LAKESERVE_CATALOG``
(``local``, the catalog of ``lakeserve start``), ``LAKEBENCH_LAKESERVE_DATA_DIR`` (host
directory, default ``/tmp/lakeserve-data``) and ``LAKEBENCH_LAKESERVE_SERVER_DATA_DIR``
(the same directory inside the server, default ``/input``).
"""

from __future__ import annotations

import decimal
import math
import os
import threading
import time
import warnings
from pathlib import Path

import pytest

HOST = os.environ.get("LAKEBENCH_LAKESERVE_HOST")
pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(not HOST, reason="set LAKEBENCH_LAKESERVE_HOST to run live Lakeserve tests"),
]

PORT = int(os.environ.get("LAKEBENCH_LAKESERVE_PORT", "15002"))
PASSWORD = os.environ.get("LAKEBENCH_LAKESERVE_PASSWORD", "lakebench")
CATALOG = os.environ.get("LAKEBENCH_LAKESERVE_CATALOG", "local")
DATA_DIR = Path(os.environ.get("LAKEBENCH_LAKESERVE_DATA_DIR", "/tmp/lakeserve-data"))
SERVER_DATA_DIR = os.environ.get("LAKEBENCH_LAKESERVE_SERVER_DATA_DIR", "/input")
SCALE_FACTOR = 0.1
SCHEMAS = {"TPCH": "lakebench_tpch_sf0_1", "TPCDS": "lakebench_tpcds_sf0_1"}
#: Long enough to be cancelled mid-flight on any machine.
LONG_QUERY = "SELECT sum(hash(a.id * b.id)) FROM range(0, 2000000) a CROSS JOIN range(0, 2000000) b"
#: Per-query limit for the full TPC-DS pass.
TPCDS_QUERY_TIMEOUT_S = float(os.environ.get("LAKEBENCH_LAKESERVE_QUERY_TIMEOUT_S", "60"))

#: Rendered TPC-DS queries whose SF 0.1 result differs from DuckDB's, with the reason. Keep in
#: sync with docs/engines/lakeserve/README.md ("Known differences").
_EMPTY_ROLLUP = (
    "GROUP BY ROLLUP over no input rows returns no grand-total row (Spark semantics); DuckDB returns one. "
    "The SF1000 query parameters select nothing at SF 0.1."
)
KNOWN_TPCDS_DIFFERENCES = {
    "q27": _EMPTY_ROLLUP,
    "q36": _EMPTY_ROLLUP,
    "q64": (
        "Does not finish: Lakeserve 0.2.1 plans customer_demographics cd1 x cd2 (1.9M rows each) as a nested loop "
        "join on cd1.cd_marital_status <> cd2.cd_marital_status before joining store_sales; Lakeserve's own q64 "
        "text gets the same plan on these tables, with or without compute_table_stats. Cancelled at the limit."
    ),
    "q90": (
        "Division by zero: Lakeserve follows Spark 4's ANSI mode (spark.sql.ansi.enabled=true) and fails where "
        "DuckDB returns NULL; at SF 0.1 the denominator count is 0."
    ),
}


def _engine(schema="lakebench_tpch_sf0_1", **kwargs):
    pytest.importorskip("pyspark")
    from lakebench.engines.lakeserve import Lakeserve

    values = dict(host=HOST, port=PORT, password=PASSWORD, catalog_name=CATALOG, schema_name=schema)
    values.update(kwargs)
    return Lakeserve(**values)


def _benchmark(name, engine):
    from lakebench.benchmarks import TPCDS, TPCH

    benchmark_class = {"TPCH": TPCH, "TPCDS": TPCDS}[name]
    with warnings.catch_warnings():
        # SF 0.1 has no TPC query set of its own; the SF1000 substitutions are used.
        warnings.simplefilter("ignore")
        return benchmark_class(
            engine=engine,
            scenario_name="lakeserve-live",
            scale_factor=1,
            input_parquet_folder_uri="file:///unused",
            query_list=["*"],
        )


def _generate(name):
    from lakebench.datagen import TPCDSDataGenerator, TPCHDataGenerator

    target = DATA_DIR / name.lower()
    if not target.exists():
        generator = TPCHDataGenerator if name == "TPCH" else TPCDSDataGenerator
        generator(scale_factor=SCALE_FACTOR, target_folder_uri=str(target)).run()
    return target


def _create_tables(engine, name):
    """Creates the benchmark's tables as Iceberg tables in the server's catalog from the Parquet files."""
    benchmark = _benchmark(name, engine)
    _generate(name)
    qualified = f"{engine.catalog_name}.{engine.schema_name}"
    engine.execute_sql_statement(f"CREATE DATABASE IF NOT EXISTS {qualified}")
    for table in benchmark.TABLE_REGISTRY:
        source = f"{SERVER_DATA_DIR}/{name.lower()}/{table}/*.parquet"
        engine.execute_sql_statement(f"DROP TABLE IF EXISTS {qualified}.{table}")
        engine.execute_sql_statement(f"CREATE TABLE {qualified}.{table} AS SELECT * FROM '{source}'")


@pytest.fixture(scope="module")
def tpch_engine():
    engine = _engine(SCHEMAS["TPCH"])
    _create_tables(engine, "TPCH")
    yield engine
    engine.close()


@pytest.fixture(scope="module")
def tpcds_engine():
    engine = _engine(SCHEMAS["TPCDS"])
    _create_tables(engine, "TPCDS")
    yield engine
    engine.close()


def _duckdb_reference(name):
    """A DuckDB connection with views over the same Parquet files, and the DuckDB-rendered benchmark."""
    duckdb = pytest.importorskip("duckdb")
    from lakebench.engines.duckdb import DuckDB
    from tests.conftest import _uninitialized_engine

    benchmark = _benchmark(name, _uninitialized_engine(DuckDB))
    connection = duckdb.connect()
    for table in benchmark.TABLE_REGISTRY:
        files = DATA_DIR / name.lower() / table / "*.parquet"
        connection.execute(f"CREATE VIEW {table} AS SELECT * FROM read_parquet('{files}')")
    return connection, benchmark


def _normalized(value):
    if isinstance(value, decimal.Decimal):
        return float(value)
    if isinstance(value, str):
        return value.rstrip(" ")
    return value


def _same(actual, expected):
    actual, expected = _normalized(actual), _normalized(expected)
    if isinstance(actual, float) or isinstance(expected, float):
        if actual is None or expected is None:
            return actual is expected
        # DECIMAL results come back at Lakeserve's scale; AVG and division are DOUBLE in DuckDB.
        return math.isclose(actual, expected, rel_tol=1e-6, abs_tol=1e-6)
    return actual == expected


def _ordered_match(actual, expected):
    return len(actual) == len(expected) and all(
        len(a) == len(e) and all(_same(x, y) for x, y in zip(a, e)) for a, e in zip(actual, expected)
    )


def _sort_key(row):
    return tuple((value is None, str(_normalized(value))) for value in row)


def _rows_match(actual, expected):
    """Same rows in the same order, or in another order where ORDER BY leaves ties (TPC-DS q77)."""
    if _ordered_match(actual, expected):
        return True
    return _ordered_match(sorted(actual, key=_sort_key), sorted(expected, key=_sort_key))


def _fetch(session, sql, timeout_s):
    """Runs one query through a session handle, cancelling it after `timeout_s`; returns row tuples."""
    import pyarrow as pa

    handle = session.submit(sql)
    timer = threading.Timer(timeout_s, handle.cancel)
    timer.start()
    try:
        batches = list(handle.batches())
    finally:
        timer.cancel()
        handle.close()
    if not batches:
        return []
    # Column by column: TPC-DS repeats column names (q39 selects inv1.* and inv2.*).
    return list(zip(*(column.to_pylist() for column in pa.Table.from_batches(batches).columns)))


def _report(title, results):
    passed = [r["test_item"] for r in results if r["success"]]
    failed = {r["test_item"]: r["error_message"] for r in results if not r["success"]}
    print(f"\n{title}: {len(passed)} passed, {len(failed)} failed")
    for name, message in failed.items():
        print(f"  FAIL {name}: {message}")
    return failed


# --- TPC-H ------------------------------------------------------------------------------------


def test_tpch_query_mode_runs_all_22_queries(tpch_engine):
    benchmark = _benchmark("TPCH", tpch_engine)
    benchmark.run(mode="query")
    assert len(benchmark.results) == 22
    assert _report("TPC-H run(mode='query')", benchmark.results) == {}
    telemetry = benchmark.results[0]["execution_telemetry"]
    assert telemetry["query_id"] and int(telemetry["row_count"]) > 0


def test_tpch_query_mode_through_the_runner(tpch_engine):
    from lakebench.execution import RunPlan

    benchmark = _benchmark("TPCH", tpch_engine)
    benchmark.run(
        mode="query", plan=RunPlan(query_timeout_s=300), session_settings={"lakeserve.max_staleness_secs": "60"}
    )
    result = benchmark.last_run_result
    assert _report("TPC-H run(mode='query', plan=RunPlan(query_timeout_s=300))", benchmark.results) == {}
    assert result.outcome == "completed" and len(result.attempts) == 22
    settings = result.session["settings"]
    assert settings["lakeserve.reuse.rows"] == "false" and settings["lakeserve.max_staleness_secs"] == "60"
    for attempt in result.attempts:
        # Some queries select nothing at SF 0.1 with the SF1000 parameters (q18), so rows may be 0.
        assert attempt.status == "succeeded", (attempt.query_id, attempt.error)
        assert attempt.native_id and attempt.cancel_outcome == "not_requested"
        assert attempt.engine_id == "lakeserve" and attempt.engine_version == tpch_engine.version


def test_tpch_results_match_duckdb(tpch_engine):
    connection, reference = _duckdb_reference("TPCH")
    benchmark = _benchmark("TPCH", tpch_engine)
    session = tpch_engine.open_session()
    mismatches = {}
    try:
        for query_name in benchmark.QUERY_REGISTRY:
            actual = _fetch(session, benchmark._return_query_definition(query_name), 300)
            expected = connection.execute(reference._return_query_definition(query_name)).fetchall()
            if not _rows_match(actual, expected):
                mismatches[query_name] = (len(actual), len(expected), actual[:2], expected[:2])
    finally:
        session.close()
        connection.close()
    print(f"\nTPC-H: {22 - len(mismatches)}/22 match DuckDB")
    assert mismatches == {}


# --- TPC-DS -----------------------------------------------------------------------------------


def test_tpcds_queries_run_and_match_duckdb(tpcds_engine):
    connection, reference = _duckdb_reference("TPCDS")
    benchmark = _benchmark("TPCDS", tpcds_engine)
    session = tpcds_engine.open_session()
    differences, durations = {}, {}
    try:
        for query_name in benchmark.QUERY_REGISTRY:
            started = time.monotonic()
            try:
                actual = _fetch(session, benchmark._return_query_definition(query_name), TPCDS_QUERY_TIMEOUT_S)
            except Exception as error:  # noqa: BLE001 - collected and reported
                differences[query_name] = f"error: {str(error).splitlines()[0][:200]}"
                continue
            finally:
                durations[query_name] = round(time.monotonic() - started, 2)
            expected = connection.execute(reference._return_query_definition(query_name)).fetchall()
            if not _rows_match(actual, expected):
                differences[query_name] = f"rows {len(actual)} vs DuckDB {len(expected)}: {actual[:1]} / {expected[:1]}"
    finally:
        session.close()
        connection.close()
    total = len(benchmark.QUERY_REGISTRY)
    slowest = sorted(durations.items(), key=lambda item: -item[1])[:5]
    print(f"\nTPC-DS: {total - len(differences)}/{total} match DuckDB; slowest {slowest}")
    for query_name, message in differences.items():
        print(f"  {query_name}: {message}")
    assert set(differences) == set(KNOWN_TPCDS_DIFFERENCES)


# --- native identity, cancellation, errors, settings ------------------------------------------


def test_cancel_interrupts_the_operation_and_the_session_stays_usable(tpch_engine):
    from lakebench.execution import CancelOutcome, ExecutionError

    session = tpch_engine.open_session()
    try:
        handle = session.submit(LONG_QUERY)
        assert handle.native_id
        outcome = {}

        def consume():
            try:
                outcome["rows"] = sum(len(batch) for batch in handle.batches())
            except ExecutionError as error:
                outcome["error"] = error

        consumer = threading.Thread(target=consume)
        consumer.start()
        time.sleep(1.5)
        assert handle.cancel() == CancelOutcome.CONFIRMED
        consumer.join(30)
        assert not consumer.is_alive()
        handle.close()
        assert (outcome["error"].code, outcome["error"].native_id) == ("OPERATION_CANCELED", handle.native_id)
        follow_up = session.submit("SELECT 42 AS answer")
        assert [row for batch in follow_up.batches() for row in batch.to_pylist()] == [{"answer": 42}]
        follow_up.close()
    finally:
        session.close()


def test_runner_deadline_times_out_and_interrupts_on_the_server(tpch_engine):
    from lakebench.execution import RunPlan, WorkloadRunner, custom_sql_workload

    session = tpch_engine.open_session()
    try:
        workload = custom_sql_workload([{"id": "long", "sql": LONG_QUERY}, {"id": "after", "sql": "SELECT 1"}])
        result = WorkloadRunner(session, workload, RunPlan(query_timeout_s=3), lakebench_version="test").run()
    finally:
        session.close()
    long_attempt, after = result.attempts
    assert (long_attempt.status, long_attempt.cancel_outcome) == ("timed_out", "confirmed")
    assert long_attempt.native_id and long_attempt.client_duration_ns < 15_000_000_000
    assert after.status == "succeeded" and after.row_count == 1


def test_engine_error_is_classified(tpch_engine):
    from lakebench.execution import RunPlan, WorkloadRunner, custom_sql_workload

    session = tpch_engine.open_session()
    try:
        workload = custom_sql_workload(
            [{"id": "bad", "sql": f"SELECT no_such_column FROM {CATALOG}.lakebench_tpch_sf0_1.nation"}]
        )
        (attempt,) = WorkloadRunner(session, workload, RunPlan(), lakebench_version="test").run().attempts
    finally:
        session.close()
    assert attempt.status == "failed" and attempt.error.category == "engine"
    assert attempt.native_id


def test_result_reuse_is_off_by_default(tpch_engine):
    session = tpch_engine.open_session()
    try:
        rows = _fetch(session, "SELECT 1 AS one", 30)
        assert rows == [(1,)]
        assert session.spark.conf.get("lakeserve.reuse.rows") == "false"
    finally:
        session.close()


def test_unknown_setting_fails_when_opening(tpch_engine):
    from lakebench.execution import ExecutionError

    with pytest.raises(ExecutionError) as raised:
        tpch_engine.open_session({"lakeserve.no_such_setting": "1"})
    assert raised.value.category == "engine"


def test_wrong_password_fails_when_connecting():
    from lakebench.execution import ExecutionError

    with pytest.raises(ExecutionError) as raised:
        _engine(password="not-the-password")
    assert raised.value.code == "UNAUTHENTICATED"
