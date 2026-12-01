"""
Live ClickHouse tests against a real server (task 5.4, T-03/T-06).

Skipped unless LAKEBENCH_CLICKHOUSE_URL is set, e.g. for the local Docker container
started by scripts/clickhouse_local.sh:

    scripts/clickhouse_local.sh start
    uv sync --group dev --extra clickhouse --extra duckdb
    LAKEBENCH_CLICKHOUSE_URL=http://lakebench:lakebench@localhost:18123 \\
        uv run pytest tests/integration/test_clickhouse_live.py -v -s

Setup creates the TPC-H/TPC-DS tables in ClickHouse from the canonical DDL and copies a
tiny DuckDB-generated dataset into them (test setup only; the engine does not load data).
Results are compared with DuckDB on the same data. The expected classifications below are
the qualification evidence documented in docs/engines/clickhouse/README.md.
"""

from __future__ import annotations

import math
import os
import threading
import time
import uuid
from decimal import ROUND_DOWN, Decimal

import pytest

from tests.integration import clickhouse_support as support

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        not os.environ.get(support.CLICKHOUSE_URL_ENV), reason=f"set {support.CLICKHOUSE_URL_ENV} to run"
    ),
]

clickhouse_connect = pytest.importorskip("clickhouse_connect", reason="requires lakebench[clickhouse]")

TPCH_DB = "lakebench_it_tpch"
TPCDS_DB = "lakebench_it_tpcds"
EXPLAIN_DB = {"tpch": "lakebench_it_tpch_empty", "tpcds": "lakebench_it_tpcds_empty", "clickbench": "lakebench_it_hits"}
LONG_QUERY = "SELECT count() FROM numbers(1000000000000)"

#: Rendered queries ClickHouse rejects at plan time (EXPLAIN on empty tables).
EXPECTED_EXPLAIN_FAILURES = {
    "tpch": {},
    "tpcds": {
        "q47": "UNKNOWN_IDENTIFIER",  # outer query reads `d_year`; the CTE column is named `v1.d_year`
        "q57": "UNKNOWN_IDENTIFIER",  # same pattern as q47
        "q66": "ILLEGAL_AGGREGATION",  # SUM(jan_sales) AS jan_sales resolves to the alias
        "q75": "ILLEGAL_TYPE_OF_ARGUMENT",  # Decimal vs Float64 literal (0.0) has no lossless supertype
    },
    "clickbench": {},
}

#: TPC-H SF0.01 result comparison with DuckDB (everything else must match exactly).
EXPECTED_TPCH_DIFFERENCES = {
    "q1": "float_tolerance",  # AVG returns Float64 on both engines
    "q8": "decimal_division_truncated",  # Decimal / Decimal keeps the dividend scale (4)
}

#: TPC-DS SF0.01 (DuckDB dsdgen) outcomes other than an exact match.
EXPECTED_TPCDS_DIFFERENCES = {
    # AVG/STDDEV return Float64 on both engines.
    "q7": "float_tolerance",
    "q9": "float_tolerance",
    "q12": "float_tolerance",
    "q26": "float_tolerance",
    "q28": "float_tolerance",
    "q39a": "float_tolerance",
    "q89": "float_tolerance",
    # Decimal / Decimal keeps the dividend scale, truncating ratios (LB-SQL-02).
    "q2": "different",
    "q11": "different",
    "q20": "different",
    "q49": "different",
    "q59": "different",
    "q78": "different",
    "q98": "different",
    # stddevSamp of a single value is nan in ClickHouse, NULL in standard SQL.
    "q17": "different",
    # ROLLUP over an empty input returns no grand-total row in ClickHouse.
    "q27": "different",
    "q36": "different",
    # Plan-time failures (see EXPECTED_EXPLAIN_FAILURES).
    "q47": "error",
    "q57": "error",
    "q66": "error",
    "q75": "error",
    # pmc = 0 at SF0.01: Decimal division by zero raises in ClickHouse.
    "q90": "error",
}


def _engine(database):
    from lakebench.engines import ClickHouse

    return ClickHouse(database=database, **support.connection_kwargs())


@pytest.fixture(scope="module")
def admin():
    engine = _engine("default")
    yield engine
    for database in (TPCH_DB, TPCDS_DB, *EXPLAIN_DB.values()):
        engine.client.command(f"DROP DATABASE IF EXISTS `{database}` SYNC")
    engine.close()


@pytest.fixture(scope="module")
def tpch(admin):
    pytest.importorskip("duckdb", reason="DuckDB generates the TPC-H data and the reference results")
    tables = support.create_database(admin.client, TPCH_DB, support.canonical_ddl("tpch", "ddl_v3.0.1.sql"))
    duck = support.generate_tpch_duckdb(0.01)
    counts = support.load_from_duckdb(admin.client, duck, TPCH_DB, tables)
    print(f"\n[clickhouse] server {admin.version}; loaded TPC-H SF0.01 {counts}")
    engine = _engine(TPCH_DB)
    yield engine, duck
    engine.close()
    duck.close()


def _reference_benchmark(benchmark_class):
    from lakebench.engines import DuckDB
    from tests.conftest import _uninitialized_engine

    return benchmark_class(engine=_uninitialized_engine(DuckDB), scenario_name="duckdb-reference")


def _clickhouse_rows(engine, sql):
    table = engine.client.query_arrow(sql, settings=engine._query_settings(str(uuid.uuid4())))
    return [tuple(row.values()) for row in table.to_pylist()]


def _classify(engine, sql, duck, duck_sql):
    try:
        actual = _clickhouse_rows(engine, sql)
    except Exception:
        return "error"
    expected = duck.execute(duck_sql).fetchall()
    outcome = support.compare_rows(actual, expected)
    return outcome if outcome in ("exact", "float_tolerance") else "different"


def test_tpch_query_mode_legacy_path(tpch):
    from lakebench.benchmarks import TPCH

    engine, _ = tpch
    benchmark = TPCH(engine=engine, scenario_name="clickhouse-live")
    benchmark.run(mode="query")
    failed = {r["test_item"]: r["error_message"] for r in benchmark.results if not r["success"]}
    assert failed == {}
    assert len(benchmark.results) == 22
    for result in benchmark.results:
        telemetry = result["execution_telemetry"]
        uuid.UUID(telemetry["query_id"])
        assert int(telemetry["row_count"]) >= 0


def test_tpch_query_mode_runner_with_timeout(tpch):
    from lakebench.benchmarks import TPCH
    from lakebench.execution import RunPlan

    engine, _ = tpch
    benchmark = TPCH(engine=engine, scenario_name="clickhouse-live-runner")
    benchmark.run(mode="query", plan=RunPlan(query_timeout_s=60))
    attempts = benchmark.last_run_result.attempts
    assert len(attempts) == 22
    assert {a.status for a in attempts} == {"succeeded"}
    assert all(uuid.UUID(a.native_id) for a in attempts)
    assert attempts[0].engine_id == "clickhouse" and attempts[0].sdk_name == "clickhouse-connect"
    assert attempts[0].session_settings["database"] == TPCH_DB
    assert attempts[0].session_settings["join_use_nulls"] == "1"
    assert benchmark.last_run_result.outcome == "completed"


def test_tpch_results_match_duckdb(tpch):
    from lakebench.benchmarks import TPCH

    engine, duck = tpch
    clickhouse_benchmark = TPCH(engine=engine, scenario_name="compare")
    reference = _reference_benchmark(TPCH)
    outcomes = {}
    for query in TPCH.QUERY_REGISTRY:
        sql = clickhouse_benchmark._return_query_definition(query)
        duck_sql = reference._return_query_definition(query)
        outcome = _classify(engine, sql, duck, duck_sql)
        if outcome == "different" and query == "q8":
            # Exact once DuckDB's double is truncated to ClickHouse's Decimal scale (4).
            expected = [
                (year, Decimal(repr(share)).quantize(Decimal("0.0001"), rounding=ROUND_DOWN))
                for year, share in duck.execute(duck_sql).fetchall()
            ]
            if support.compare_rows(_clickhouse_rows(engine, sql), expected) == "exact":
                outcome = "decimal_division_truncated"
        outcomes[query] = outcome
    print("\n[clickhouse] TPC-H vs DuckDB:", outcomes)
    differences = {q: o for q, o in outcomes.items() if o != "exact"}
    assert differences == EXPECTED_TPCH_DIFFERENCES


def test_tpcds_results_against_duckdb(admin):
    duckdb = pytest.importorskip("duckdb")
    from lakebench.benchmarks import TPCDS

    tables = support.create_database(admin.client, TPCDS_DB, support.canonical_ddl("tpcds", "ddl_v4.0.0.sql"))
    duck = duckdb.connect()
    duck.execute("INSTALL tpcds")
    duck.execute("LOAD tpcds")
    duck.execute("CALL dsdgen(sf=0.01)")
    support.load_from_duckdb(admin.client, duck, TPCDS_DB, tables)
    engine = _engine(TPCDS_DB)
    clickhouse_benchmark = TPCDS(engine=engine, scenario_name="compare")
    reference = _reference_benchmark(TPCDS)
    outcomes = {
        query: _classify(
            engine,
            clickhouse_benchmark._return_query_definition(query),
            duck,
            reference._return_query_definition(query),
        )
        for query in TPCDS.QUERY_REGISTRY
    }
    engine.close()
    print("\n[clickhouse] TPC-DS vs DuckDB (non-exact):", {q: o for q, o in outcomes.items() if o != "exact"})
    assert {q: o for q, o in outcomes.items() if o != "exact"} == EXPECTED_TPCDS_DIFFERENCES


@pytest.mark.parametrize("benchmark_name", ["tpch", "tpcds", "clickbench"])
def test_explain_on_empty_tables(admin, benchmark_name):
    from lakebench.benchmarks import TPCDS, TPCH, ClickBench

    benchmark_class, ddl_file = {
        "tpch": (TPCH, "ddl_v3.0.1.sql"),
        "tpcds": (TPCDS, "ddl_v4.0.0.sql"),
        "clickbench": (ClickBench, "ddl.sql"),
    }[benchmark_name]
    database = EXPLAIN_DB[benchmark_name]
    support.create_database(admin.client, database, support.canonical_ddl(benchmark_name, ddl_file))
    engine = _engine(database)
    benchmark = benchmark_class(engine=engine, scenario_name="explain")
    failures = {}
    for query in benchmark.QUERY_REGISTRY:
        sql = benchmark._return_query_definition(query)
        try:
            engine.client.command("EXPLAIN " + sql, settings=engine._query_settings(str(uuid.uuid4())))
        except Exception as error:
            failures[query] = getattr(error, "name", None) or type(error).__name__
    engine.close()
    print(
        f"\n[clickhouse] EXPLAIN {benchmark_name}: {len(benchmark.QUERY_REGISTRY) - len(failures)} ok, failures {failures}"
    )
    assert failures == EXPECTED_EXPLAIN_FAILURES[benchmark_name]


# --- cancellation and session usability (T-03) ------------------------------------------


def _running(admin, query_id):
    return int(admin.client.command(f"SELECT count() FROM system.processes WHERE query_id = '{query_id}'"))


def test_cancel_long_running_query_is_confirmed_and_session_stays_usable(admin):
    from lakebench.execution import CancelOutcome, ExecutionError

    engine = _engine("default")
    session = engine.open_session()
    started = time.monotonic()
    handle = session.submit(LONG_QUERY)
    submit_s = time.monotonic() - started
    uuid.UUID(handle.native_id)
    assert submit_s < 0.5  # the ID is generated client-side; submit does not wait for the server

    errors = []

    def consume():
        try:
            for _ in handle.batches():
                pass
        except Exception as error:
            errors.append(error)

    consumer = threading.Thread(target=consume)
    consumer.start()
    deadline = time.monotonic() + 10
    while _running(admin, handle.native_id) == 0 and time.monotonic() < deadline:
        time.sleep(0.05)
    assert _running(admin, handle.native_id) == 1

    cancel_started = time.monotonic()
    outcome = handle.cancel()
    cancel_s = time.monotonic() - cancel_started
    consumer.join(10)
    stream_end_s = time.monotonic() - cancel_started
    handle.close()
    print(
        f"\n[clickhouse] submit {submit_s * 1000:.1f} ms; KILL SYNC {cancel_s * 1000:.1f} ms; stream ended {stream_end_s * 1000:.1f} ms after cancel"
    )

    assert outcome == CancelOutcome.CONFIRMED
    assert not consumer.is_alive()
    assert len(errors) == 1 and isinstance(errors[0], ExecutionError)
    assert errors[0].category == "engine" and errors[0].code == "QUERY_WAS_CANCELLED"
    assert _running(admin, handle.native_id) == 0

    follow_up = session.submit("SELECT 1 AS one")
    assert [batch.to_pylist() for batch in follow_up.batches()] == [[{"one": 1}]]
    follow_up.close()
    assert follow_up.cancel() == CancelOutcome.ALREADY_COMPLETED
    session.close()
    engine.close()


def test_closing_a_partly_read_stream_is_bounded_and_stops_the_query(admin):
    # Review fix 2: the server is blocked writing to an unread socket; close drops the
    # stream first, then kills ASYNC, so it does not wait for a send/receive timeout.
    engine = _engine("default")
    session = engine.open_session({"max_block_size": 1000})
    handle = session.submit("SELECT number, toString(number) FROM numbers(100000000000)")
    first = next(iter(handle.batches()))
    assert len(first) > 0 and _running(admin, handle.native_id) == 1
    started = time.monotonic()
    handle.close()
    close_s = time.monotonic() - started
    deadline = time.monotonic() + 10
    while _running(admin, handle.native_id) and time.monotonic() < deadline:
        time.sleep(0.05)
    print(f"\n[clickhouse] close of a partly read stream took {close_s * 1000:.1f} ms")
    assert close_s < 2.0
    assert _running(admin, handle.native_id) == 0
    follow_up = session.submit("SELECT 1")
    assert sum(len(b) for b in follow_up.batches()) == 1
    follow_up.close()
    engine.close()


def test_runner_deadline_kills_query_then_runs_next(admin):
    from lakebench.execution import RunPlan, WorkloadRunner, custom_sql_workload

    engine = _engine("default")
    session = engine.open_session({"max_threads": 2})
    workload = custom_sql_workload([{"id": "long", "sql": LONG_QUERY}, {"id": "after", "sql": "SELECT 1"}])
    result = WorkloadRunner(session, workload, RunPlan(query_timeout_s=1.0), lakebench_version="test").run()
    long, after = result.attempts
    print(f"\n[clickhouse] timed-out attempt took {long.client_duration_ns / 1e9:.2f}s (deadline 1.0s)")
    assert (long.status, long.cancel_outcome) == ("timed_out", "confirmed")
    assert long.client_duration_ns < 5e9
    assert long.session_settings["max_threads"] == "2"
    assert _running(admin, long.native_id) == 0
    assert (after.status, after.row_count) == ("succeeded", 1)
    engine.close()


def test_caller_cancellation_token_stops_the_run(admin):
    from lakebench.execution import CancellationToken, RunPlan, WorkloadRunner, custom_sql_workload

    engine = _engine("default")
    token = CancellationToken()
    threading.Timer(0.5, token.cancel).start()
    workload = custom_sql_workload([{"id": "long", "sql": LONG_QUERY}, {"id": "never", "sql": "SELECT 1"}])
    result = WorkloadRunner(engine.open_session(), workload, RunPlan(), cancellation=token).run()
    (attempt,) = result.attempts
    assert (attempt.status, attempt.cancel_outcome, result.outcome) == ("cancelled", "confirmed", "cancelled")
    assert _running(admin, attempt.native_id) == 0
    engine.close()


def test_engine_error_is_failed_not_unknown(admin):
    from lakebench.execution import RunPlan, WorkloadRunner, custom_sql_workload

    engine = _engine("default")
    workload = custom_sql_workload(
        [{"id": "bad", "sql": "SELEC 1"}, {"id": "missing", "sql": "SELECT * FROM no_such_table"}]
    )
    result = WorkloadRunner(engine.open_session(), workload, RunPlan(), lakebench_version="test").run()
    assert [(a.status, a.error.category, a.error.code) for a in result.attempts] == [
        ("failed", "engine", "SYNTAX_ERROR"),
        ("failed", "engine", "UNKNOWN_TABLE"),
    ]
    engine.close()


def test_types_keep_decimal_null_and_date_semantics(admin):
    engine = _engine("default")
    handle = engine.open_session().submit(
        "SELECT toDecimal128('12.3456', 4) AS d, CAST(NULL AS Nullable(Decimal(15, 2))) AS nd, "
        "CAST(NULL AS Nullable(Int32)) AS n, toDate32('1998-12-01') AS dt, "
        "toDateTime64('2020-01-01 00:00:00.123', 3, 'UTC') AS ts, "
        "toDateTime('2020-01-01 00:00:00', 'UTC') AS seconds"
    )
    (batch,) = list(handle.batches())
    row = batch.to_pylist()[0]
    assert row["d"] == Decimal("12.3456") and isinstance(row["d"], Decimal)
    assert row["nd"] is None and row["n"] is None
    assert str(row["dt"]) == "1998-12-01"
    assert row["ts"].isoformat().startswith("2020-01-01T00:00:00.123")
    assert not math.isnan(float(row["d"]))
    # Known representation limit (documented): ClickHouse's Arrow output writes DateTime
    # (seconds) as uint32 epoch seconds, not an Arrow timestamp. DateTime64 is a timestamp.
    assert str(batch.schema.field("seconds").type) == "uint32" and row["seconds"] == 1577836800
    engine.close()


def test_clickbench_sample_runs_every_query(admin):
    import pathlib

    from lakebench.benchmarks import ClickBench

    database = "lakebench_it_clickbench"
    support.create_database(admin.client, database, support.canonical_ddl("clickbench", "ddl.sql"))
    sample = pathlib.Path(__file__).parent / "data" / "clickbench_sample.parquet"
    admin.client.insert_arrow("hits", support.clickbench_sample_table(str(sample)), database=database)
    engine = _engine(database)
    benchmark = ClickBench(engine=engine, scenario_name="clickbench-sample")
    benchmark.run(mode="query")
    failed = {r["test_item"]: r["error_message"][:200] for r in benchmark.results if not r["success"]}
    print(
        f"\n[clickhouse] ClickBench sample: {len(benchmark.results) - len(failed)}/{len(benchmark.results)} ok, failed {failed}"
    )
    engine.close()
    admin.client.command(f"DROP DATABASE IF EXISTS `{database}` SYNC")
    assert failed == {}
