"""
Live qualification of the generic Trino engine against a real coordinator.

Skipped unless ``LAKEBENCH_TRINO_URL`` is set, e.g. ``http://localhost:18080`` for the
``trinodb/trino`` container described in ``docs/engines/trino/README.md``. The tests
use only the container's built-in ``tpch`` and ``memory`` catalogs:

- Trino's ``tpch`` connector generates TPC-H data with unprefixed column names
  (``orderkey``) and DOUBLE prices. LakeBench's canonical queries are never edited
  (LB-SQL-04); instead the canonical DDL is created in the ``memory`` catalog and filled
  from ``tpch.<schema>`` with explicit casts to the canonical names and types.
- TPC-DS and ClickBench tables are created empty from their canonical DDL so every
  rendered query can be checked with ``EXPLAIN``.

Environment: ``LAKEBENCH_TRINO_URL`` (required), ``LAKEBENCH_TRINO_USER``
(default ``lakebench``), ``LAKEBENCH_TRINO_TPCH_SCHEMA`` (default ``tiny``).
"""

from __future__ import annotations

import os
import threading
import time
from decimal import Decimal
from urllib.parse import urlparse

import pytest

URL = os.environ.get("LAKEBENCH_TRINO_URL")
pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(not URL, reason="set LAKEBENCH_TRINO_URL to run live Trino tests"),
]

TPCH_SOURCE_SCHEMA = os.environ.get("LAKEBENCH_TRINO_TPCH_SCHEMA", "tiny")
CATALOG = "memory"
TPCH_SCHEMA = f"lakebench_tpch_{TPCH_SOURCE_SCHEMA}"
TPCDS_SCHEMA = "lakebench_tpcds_empty"
CLICKBENCH_SCHEMA = "lakebench_clickbench_empty"

#: Rendered queries Trino rejects at planning time, with the reason. Keep in sync with
#: docs/engines/trino/README.md ("Known unsupported queries").
_DATE_VS_VARCHAR = "TYPE_MISMATCH: string literal compared with a DATE column (no implicit cast in Trino)"
_GROUPING_ORDER_BY = "INVALID_ARGUMENTS: ORDER BY references a SELECT alias built from grouping()"
KNOWN_EXPLAIN_FAILURES = {
    "TPCH": {},
    "TPCDS": {
        "q16": _DATE_VS_VARCHAR,
        "q32": _DATE_VS_VARCHAR,
        "q36": _GROUPING_ORDER_BY,
        "q58": _DATE_VS_VARCHAR,
        "q70": _GROUPING_ORDER_BY,
        "q83": _DATE_VS_VARCHAR,
        "q86": _GROUPING_ORDER_BY,
        "q92": _DATE_VS_VARCHAR,
        "q94": _DATE_VS_VARCHAR,
        "q95": _DATE_VS_VARCHAR,
    },
    "ClickBench": {
        "q19": "COLUMN_NOT_FOUND: GROUP BY references a SELECT alias",
        "q29": "COLUMN_NOT_FOUND: GROUP BY references a SELECT alias",
        **{q: _DATE_VS_VARCHAR for q in ("q37", "q38", "q39", "q40", "q41", "q42", "q43")},
    },
}

#: Long enough to be cancelled mid-flight on any laptop: generating sf100 data alone
#: takes minutes.
LONG_QUERY = "SELECT count(*) FROM tpch.sf100.lineitem a CROSS JOIN tpch.sf100.orders b WHERE a.orderkey <> b.orderkey"


def _engine(catalog=CATALOG, schema=TPCH_SCHEMA, **kwargs):
    pytest.importorskip("trino")
    from lakebench.engines.trino import Trino

    parsed = urlparse(URL)
    return Trino(
        host=parsed.hostname,
        port=parsed.port,
        http_scheme=parsed.scheme or "http",
        user=os.environ.get("LAKEBENCH_TRINO_USER", "lakebench"),
        catalog_name=catalog,
        schema_name=schema,
        **kwargs,
    )


def _rows(engine, sql):
    cursor = engine.connection.cursor()
    try:
        cursor.execute(sql)
        return cursor.fetchall()
    finally:
        cursor.close()


def _benchmark(name, engine):
    from lakebench.benchmarks import TPCDS, TPCH, ClickBench

    classes = {
        "TPCH": (TPCH, {"scale_factor": 1000}),
        "TPCDS": (TPCDS, {"scale_factor": 1000}),
        "ClickBench": (ClickBench, {}),
    }
    benchmark_class, kwargs = classes[name]
    return benchmark_class(
        engine=engine, scenario_name="trino-live", input_parquet_folder_uri="file:///unused", **kwargs
    )


def _create_canonical_tables(engine, benchmark):
    """Creates the benchmark's canonical tables in engine.catalog_name.schema_name."""
    from lakebench.utils.query_utils import get_table_name_from_ddl, transpile_and_qualify_query

    engine.execute_sql_statement(f"CREATE SCHEMA IF NOT EXISTS {engine.catalog_name}.{engine.schema_name}")
    ddl, dialect = benchmark._resolve_ddl()
    tables = []
    for statement in (s for s in ddl.split(";") if len(s) > 7):
        rendered = transpile_and_qualify_query(statement, dialect, "trino", engine.catalog_name, engine.schema_name)
        table = get_table_name_from_ddl(rendered)
        engine.execute_sql_statement(f"DROP TABLE IF EXISTS {engine.catalog_name}.{engine.schema_name}.{table}")
        engine.execute_sql_statement(rendered)
        tables.append(table)
    return tables


def _canonical_columns(engine, table):
    return _rows(engine, f"DESCRIBE {engine.catalog_name}.{engine.schema_name}.{table}")


@pytest.fixture(scope="module")
def tpch_engine():
    engine = _engine()
    benchmark = _benchmark("TPCH", engine)
    for table in _create_canonical_tables(engine, benchmark):
        columns = _canonical_columns(engine, table)
        # Trino's tpch connector drops the TPC-H prefix (l_orderkey -> orderkey).
        projection = ", ".join(f"CAST({name.split('_', 1)[1]} AS {data_type})" for name, data_type, *_ in columns)
        engine.execute_sql_statement(
            f"INSERT INTO {CATALOG}.{TPCH_SCHEMA}.{table} SELECT {projection} FROM tpch.{TPCH_SOURCE_SCHEMA}.{table}"
        )
    yield engine
    engine.close()


def _report(title, results):
    passed = [r["test_item"] for r in results if r["success"]]
    failed = {r["test_item"]: r["error_message"] for r in results if not r["success"]}
    print(f"\n{title}: {len(passed)} passed, {len(failed)} failed")
    for name, message in failed.items():
        print(f"  FAIL {name}: {message}")
    return failed


def test_tpch_query_mode_runs_all_22_queries(tpch_engine):
    from lakebench.benchmarks import TPCH

    benchmark = TPCH(engine=tpch_engine, scenario_name="trino-live", scale_factor=1000, query_list=["*"])
    benchmark.run(mode="query")
    assert len(benchmark.results) == 22
    assert _report("TPC-H run(mode='query')", benchmark.results) == {}
    telemetry = benchmark.results[0]["execution_telemetry"]
    assert telemetry["query_id"] and int(telemetry["row_count"]) > 0


def test_tpch_query_mode_through_the_runner(tpch_engine):
    from lakebench.benchmarks import TPCH
    from lakebench.execution import RunPlan

    benchmark = TPCH(engine=tpch_engine, scenario_name="trino-live", scale_factor=1000, query_list=["*"])
    benchmark.run(mode="query", plan=RunPlan(query_timeout_s=300), session_settings={"query_max_run_time": "10m"})
    result = benchmark.last_run_result
    assert _report("TPC-H run(mode='query', plan=RunPlan(query_timeout_s=300))", benchmark.results) == {}
    assert result.outcome == "completed"
    assert len(result.attempts) == 22
    assert result.session["settings"]["query_max_run_time"] == "10m"
    for attempt in result.attempts:
        assert attempt.status == "succeeded"
        assert attempt.native_id and attempt.cancel_outcome == "not_requested"
        assert attempt.engine_id == "trino" and attempt.engine_version
        timings = attempt.engine_timings_ns
        assert isinstance(timings["elapsed_ns"], int) and timings["elapsed_ns"] >= 0
        assert isinstance(timings["cpu_ns"], int)
        assert attempt.extensions["engine"]["state"] == "FINISHED"
    q1 = next(a for a in result.attempts if a.query_id == "q1")
    print(f"\nq1 engine_timings_ns={dict(q1.engine_timings_ns)} extensions={q1.extensions}")


# --- exactness against DuckDB on the same data ----------------------------------------------


def _arrow_type(pa, trino_type):
    trino_type = trino_type.lower()
    if trino_type.startswith("decimal"):
        precision, scale = trino_type[len("decimal(") : -1].split(",")
        return pa.decimal128(int(precision), int(scale))
    return {
        "bigint": pa.int64(),
        "integer": pa.int32(),
        "smallint": pa.int16(),
        "double": pa.float64(),
        "date": pa.date32(),
    }.get(trino_type, pa.string())


def _export_to_duckdb(engine, connection, tables):
    """Copies Trino tables into DuckDB through the client and pyarrow (no shared files)."""
    import pyarrow as pa

    for table in tables:
        columns = _canonical_columns(engine, table)
        rows = _rows(engine, f"SELECT * FROM {engine.catalog_name}.{engine.schema_name}.{table}")
        schema = pa.schema([(name, _arrow_type(pa, data_type)) for name, data_type, *_ in columns])
        # Trino returns CHAR(n) blank-padded; DuckDB has no CHAR padding semantics, so the
        # generator's unpadded values are restored (TPC-H data has no trailing blanks).
        is_char = [data_type.lower().startswith("char") for _, data_type, *_ in columns]
        rows = [[v.rstrip(" ") if c and v is not None else v for v, c in zip(row, is_char)] for row in rows]
        arrow = pa.Table.from_pylist([dict(zip(schema.names, row)) for row in rows], schema=schema)
        connection.register(f"{table}_arrow", arrow)
        connection.execute(f"CREATE TABLE {table} AS SELECT * FROM {table}_arrow")


def _same(actual, expected, rounded):
    if isinstance(actual, Decimal) and isinstance(expected, float):
        # Trino keeps AVG(decimal(p, s)) at decimal(p, s), rounded half up; DuckDB returns
        # DOUBLE. Compare at Trino's scale and count it, so the report says so.
        quantum = Decimal(1).scaleb(actual.as_tuple().exponent)
        rounded.append((actual, expected))
        return actual == Decimal(repr(expected)).quantize(quantum, rounding="ROUND_HALF_UP")
    if isinstance(actual, str) and isinstance(expected, str):
        # CHAR(n) values come back blank-padded from Trino, unpadded from DuckDB.
        return actual.rstrip(" ") == expected.rstrip(" ")
    # Exact otherwise: Decimal == Decimal compares values, so sums must agree to the digit.
    return actual == expected and type(actual) is type(expected)


@pytest.mark.parametrize("query_name", ["q1", "q3", "q5", "q6", "q10", "q12", "q13", "q14", "q16", "q19"])
def test_tpch_results_match_duckdb(tpch_engine, query_name):
    duckdb = pytest.importorskip("duckdb")
    from lakebench.engines.duckdb import DuckDB
    from tests.conftest import _uninitialized_engine

    benchmark = _benchmark("TPCH", tpch_engine)
    actual = _rows(tpch_engine, benchmark._return_query_definition(query_name))
    reference_sql = _benchmark("TPCH", _uninitialized_engine(DuckDB))._return_query_definition(query_name)
    with duckdb.connect() as connection:
        _export_to_duckdb(tpch_engine, connection, benchmark.TABLE_REGISTRY)
        expected = [list(row) for row in connection.execute(reference_sql).fetchall()]
    assert len(actual) == len(expected) and actual, (len(actual), len(expected))
    rounded = []
    mismatches = [
        (index, a, e)
        for index, (a_row, e_row) in enumerate(zip(actual, expected))
        for a, e in zip(a_row, e_row)
        if not _same(a, e, rounded)
    ]
    assert not mismatches, mismatches[:5]
    note = f" ({len(rounded)} decimal AVG/division values compared at Trino's scale)" if rounded else ""
    print(f"\n{query_name}: {len(actual)} rows match DuckDB exactly{note}")


# --- native identity, cancellation, error classification -------------------------------------


def _query_state(engine, query_id):
    rows = _rows(engine, f"SELECT state, error_code FROM system.runtime.queries WHERE query_id = '{query_id}'")
    return tuple(rows[0]) if rows else (None, None)


def _wait_for_state(engine, query_id, states, timeout_s=30):
    give_up = time.monotonic() + timeout_s
    state = (None, None)
    while time.monotonic() < give_up:
        state = _query_state(engine, query_id)
        if state[0] in states:
            return state
        time.sleep(0.2)
    return state


def test_native_query_id_is_available_on_submit_and_cancel_stops_the_query(tpch_engine):
    from lakebench.execution import CancelOutcome, ExecutionError

    session = tpch_engine.open_session()
    try:
        started = time.monotonic()
        handle = session.submit(LONG_QUERY)
        submit_s = time.monotonic() - started
        assert handle.native_id, "query ID must be known when submit returns"
        assert submit_s < 5
        assert _wait_for_state(tpch_engine, handle.native_id, ("RUNNING",), 30)[0] == "RUNNING"

        consumed = {}

        def consume():
            try:
                consumed["rows"] = sum(len(b) for b in handle.batches())
            except Exception as error:  # noqa: BLE001 - recorded for the assertion below
                consumed["error"] = error

        consumer = threading.Thread(target=consume)
        consumer.start()
        time.sleep(1)
        assert handle.cancel() == CancelOutcome.REQUESTED
        consumer.join(30)
        assert not consumer.is_alive()
        handle.close()
        state = _wait_for_state(tpch_engine, handle.native_id, ("FAILED", "FINISHED"))
        print(f"\ncancelled {handle.native_id} after submit in {submit_s:.3f}s: state={state} consumer={consumed}")
        assert state == ("FAILED", "USER_CANCELED")
        if "error" in consumed:
            assert isinstance(consumed["error"], ExecutionError)

        # The session (and its connection) stays usable.
        follow_up = session.submit("SELECT 42")
        assert [list(r) for b in follow_up.batches() for r in b] == [[42]]
        follow_up.close()
    finally:
        session.close()


def test_runner_deadline_times_out_and_cancels_on_the_server(tpch_engine):
    from lakebench.execution import RunPlan, WorkloadRunner, custom_sql_workload

    session = tpch_engine.open_session()
    try:
        workload = custom_sql_workload([{"id": "long", "sql": LONG_QUERY}, {"id": "after", "sql": "SELECT 1"}])
        result = WorkloadRunner(session, workload, RunPlan(query_timeout_s=3), lakebench_version="test").run()
    finally:
        session.close()
    long_attempt, after = result.attempts
    print(f"\nlong: status={long_attempt.status} cancel={long_attempt.cancel_outcome} id={long_attempt.native_id}")
    assert (long_attempt.status, long_attempt.cancel_outcome) == ("timed_out", "requested")
    assert long_attempt.native_id
    assert long_attempt.client_duration_ns < 15_000_000_000
    assert _wait_for_state(tpch_engine, long_attempt.native_id, ("FAILED", "FINISHED")) == ("FAILED", "USER_CANCELED")
    assert after.status == "succeeded" and after.row_count == 1


def test_engine_error_is_classified_with_trino_error_name(tpch_engine):
    from lakebench.execution import RunPlan, WorkloadRunner, custom_sql_workload

    session = tpch_engine.open_session()
    try:
        workload = custom_sql_workload([{"id": "bad", "sql": "SELECT no_such_column FROM nation"}])
        (attempt,) = WorkloadRunner(session, workload, RunPlan(), lakebench_version="test").run().attempts
    finally:
        session.close()
    assert attempt.status == "failed"
    assert (attempt.error.category, attempt.error.code) == ("engine", "COLUMN_NOT_FOUND")
    assert attempt.native_id


def test_unknown_session_property_fails_when_opening(tpch_engine):
    from lakebench.execution import ExecutionError

    with pytest.raises(ExecutionError) as raised:
        tpch_engine.open_session({"no_such_property": "1"})
    assert raised.value.category == "engine"


# --- planning coverage for every rendered query ---------------------------------------------


@pytest.mark.parametrize(
    ("name", "schema"), [("TPCH", TPCH_SCHEMA), ("TPCDS", TPCDS_SCHEMA), ("ClickBench", CLICKBENCH_SCHEMA)]
)
def test_every_rendered_query_plans(tpch_engine, name, schema):
    engine = tpch_engine if name == "TPCH" else _engine(schema=schema)
    benchmark = _benchmark(name, engine)
    if name != "TPCH":
        _create_canonical_tables(engine, benchmark)
    failures = {}
    for query_name in benchmark.QUERY_REGISTRY:
        try:
            _rows(engine, "EXPLAIN " + benchmark._return_query_definition(query_name))
        except Exception as error:  # noqa: BLE001 - collected and reported
            failures[query_name] = str(error).splitlines()[0][:300]
    print(f"\n{name}: {len(benchmark.QUERY_REGISTRY) - len(failures)}/{len(benchmark.QUERY_REGISTRY)} plan")
    for query_name, message in failures.items():
        print(f"  {query_name}: {message}")
    assert set(failures) == set(KNOWN_EXPLAIN_FAILURES[name])


def test_url_host_sets_scheme_and_port():
    pytest.importorskip("trino")
    from lakebench.engines.trino import Trino

    engine = Trino(host=URL, user="lakebench", catalog_name="tpch", schema_name="tiny")
    assert (engine.http_scheme, engine.port) == (urlparse(URL).scheme, urlparse(URL).port)
    assert engine.version not in ("", "unknown")
    assert engine.execute_sql_query("SELECT * FROM nation")["row_count"] == "25"
    engine.close()
