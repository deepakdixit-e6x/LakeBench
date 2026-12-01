import datetime
import os
import random
import subprocess
import sys
from decimal import Decimal

import pytest

from lakebench.benchmarks import TPCDS, TPCH, ClickBench
from lakebench.engines import DataFusion
from lakebench.engines.duckdb import DuckDB
from lakebench.execution import CancelOutcome, ExecutionError, RunPlan, WorkloadRunner, custom_sql_workload
from lakebench.utils.schema_utils import schema_to_pyarrow
from tests.conftest import _uninitialized_engine

#: Queries that plan on DataFusion but fail when run on empty tables. q90 divides two
#: scalar-subquery counts; with no rows the denominator is 0, and DataFusion raises like
#: T-SQL/ANSI rather than returning NULL. Real data at any advertised scale has rows.
EMPTY_DATA_EXECUTION_FAILURES = {"TPCDS": {"q90": "Divide by zero"}}

BENCHMARKS = {
    "TPCH": (TPCH, {"scale_factor": 1000}, 22),
    "TPCDS": (TPCDS, {"scale_factor": 1000}, 103),
    "ClickBench": (ClickBench, {}, 43),
}


def _benchmark(name, engine, **kwargs):
    benchmark_class, defaults, _ = BENCHMARKS[name]
    return benchmark_class(
        engine=engine,
        scenario_name="datafusion-test",
        input_parquet_folder_uri="file:///tmp/unused",
        **{**defaults, **kwargs},
    )


# -- no SDK needed ---------------------------------------------------------------------------


def test_importing_lakebench_does_not_import_datafusion():
    code = "import sys, lakebench, lakebench.engines, lakebench.benchmarks; print('datafusion' in sys.modules)"
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert out.stdout.strip() == "False"


def test_engine_flags():
    assert DataFusion.SQLGLOT_DIALECT == "postgres"
    assert DataFusion.SUPPORTS_LOAD is False
    assert DataFusion.REQUIRES_TABLE_REGISTRATION is True
    assert DataFusion.INSTALL_EXTRA == "datafusion"
    assert DataFusion.REQUIRED_MODULES == ("datafusion", "deltalake", "pyarrow")


@pytest.mark.parametrize("name", sorted(BENCHMARKS))
def test_registered_for_query_modes_and_load_is_rejected(name):
    benchmark_class = BENCHMARKS[name][0]
    assert benchmark_class.BENCHMARK_IMPL_REGISTRY[DataFusion] is None
    benchmark = _benchmark(name, _uninitialized_engine(DataFusion))
    assert benchmark.benchmark_impl is None
    for mode in ("load", "load_and_query"):
        with pytest.raises(NotImplementedError, match="Use mode='query'"):
            benchmark.run(mode=mode)


@pytest.mark.parametrize("name", sorted(BENCHMARKS))
def test_every_query_renders_for_datafusion(name):
    benchmark = _benchmark(name, _uninitialized_engine(DataFusion))
    assert len(benchmark.QUERY_REGISTRY) == BENCHMARKS[name][2]
    for query_name in benchmark.QUERY_REGISTRY:
        sql = benchmark._return_query_definition(query_name)
        assert sql.strip(), query_name


def test_rendering_keeps_exact_aggregates_and_explicit_null_ordering():
    benchmark = _benchmark("TPCDS", _uninitialized_engine(DataFusion))
    rendered = {name: benchmark._return_query_definition(name) for name in benchmark.QUERY_REGISTRY}
    assert not any("APPROX" in sql.upper() for sql in rendered.values())
    # T-SQL sorts NULLs first; Postgres (and DataFusion) default to NULLS LAST for ASC,
    # so the canonical order must be rendered explicitly.
    assert "NULLS FIRST" in rendered["q3"]
    # Typed division is kept as written (no float casts added).
    assert "DOUBLE PRECISION" not in rendered["q90"]


# -- DataFusion installed ------------------------------------------------------------------


@pytest.fixture
def pa():
    pytest.importorskip("datafusion")
    pytest.importorskip("deltalake")
    return pytest.importorskip("pyarrow")


def _write_tables(pa, root, tables, table_format="parquet"):
    import pyarrow.parquet as pq

    for table_name, table in tables.items():
        path = os.path.join(root, table_name)
        if table_format == "delta":
            from deltalake import write_deltalake

            write_deltalake(path, table)
        else:
            os.makedirs(path)
            pq.write_table(table, os.path.join(path, "part-0.parquet"))


def _empty_tables(benchmark):
    return {
        name: schema_to_pyarrow(columns).empty_table() for name, columns in benchmark._native_table_columns().items()
    }


@pytest.mark.parametrize("name", sorted(BENCHMARKS))
def test_every_query_plans_and_runs_on_the_empty_canonical_schema(pa, tmp_path, name):
    probe = _benchmark(name, _uninitialized_engine(DataFusion))
    _write_tables(pa, str(tmp_path), _empty_tables(probe))
    engine = DataFusion(str(tmp_path), table_format="parquet")
    benchmark = _benchmark(name, engine)
    for table_name in benchmark.TABLE_REGISTRY:
        engine.register_table(table_name)

    plan_failures, run_failures = {}, {}
    for query_name in benchmark.QUERY_REGISTRY:
        sql = benchmark._return_query_definition(query_name)
        try:
            engine.ctx.sql(sql).execution_plan()
        except Exception as exc:
            plan_failures[query_name] = str(exc).splitlines()[0]
            continue
        try:
            assert "row_count" in engine.execute_sql_query(sql)
        except Exception as exc:
            run_failures[query_name] = str(exc).splitlines()[0]

    assert plan_failures == {}
    expected = EMPTY_DATA_EXECUTION_FAILURES.get(name, {})
    assert set(run_failures) == set(expected), run_failures
    for query_name, message in expected.items():
        assert message in run_failures[query_name]


def _tpch_tables(pa, rows=400, seed=7):
    """Small deterministic TPC-H-shaped tables with values that satisfy the stream-0 filters."""
    rng = random.Random(seed)
    probe = _benchmark("TPCH", _uninitialized_engine(DataFusion))
    pools = {
        "l_returnflag": ["A", "N", "R"],
        "l_linestatus": ["F", "O"],
        "l_shipmode": ["MAIL", "SHIP", "AIR", "RAIL", "TRUCK", "FOB", "REG AIR"],
        "o_orderpriority": ["1-URGENT", "2-HIGH", "3-MEDIUM", "4-NOT SPECIFIED", "5-LOW"],
        "c_mktsegment": ["AUTOMOBILE", "BUILDING", "FURNITURE", "HOUSEHOLD", "MACHINERY"],
    }
    tables = {}
    for table_name, columns in probe._native_table_columns().items():
        schema = schema_to_pyarrow(columns)
        count = rows if table_name in ("lineitem", "orders") else 25
        data = {}
        for field in schema:
            if field.name.endswith("key"):
                values = [rng.randint(1, 25) for _ in range(count)]
            elif pa.types.is_decimal(field.type):
                scale = field.type.scale
                high = 10 if field.name in ("l_discount", "l_tax") else 100000
                values = [Decimal(rng.randint(0, high)).scaleb(-scale) for _ in range(count)]
                if field.name == "l_quantity":
                    values = [Decimal(rng.randint(1, 50)) for _ in range(count)]
            elif pa.types.is_integer(field.type):
                values = [rng.randint(1, 50) for _ in range(count)]
            elif pa.types.is_date(field.type):
                values = [
                    datetime.date(1992, 1, 1) + datetime.timedelta(days=rng.randint(0, 2500)) for _ in range(count)
                ]
            else:
                pool = pools.get(field.name)
                values = [rng.choice(pool) if pool else f"{field.name}-{rng.randint(1, 9)}" for _ in range(count)]
            data[field.name] = pa.array(values, type=field.type)
        tables[table_name] = pa.table(data, schema=schema)
    return tables


def _rows(table):
    return list(zip(*(column.to_pylist() for column in table.columns)))


def _assert_same_rows(actual, expected):
    assert len(actual) == len(expected)
    for actual_row, expected_row in zip(actual, expected):
        assert len(actual_row) == len(expected_row)
        for a, e in zip(actual_row, expected_row):
            if isinstance(e, float) or isinstance(a, float):
                # DuckDB returns AVG(DECIMAL) as DOUBLE; DataFusion returns DECIMAL(p+4, s+4),
                # truncated (not rounded) at the sixth decimal place.
                assert isinstance(a, Decimal) and a.as_tuple().exponent == -6
                assert abs(float(a) - float(e)) < 1e-6
            elif isinstance(a, int) and isinstance(e, Decimal):
                # DuckDB widens SUM(INTEGER) to HUGEINT, which Arrow carries as DECIMAL(38, 0).
                assert e.as_tuple().exponent == 0 and Decimal(a) == e
            else:
                assert a == e and type(a) is type(e)


@pytest.mark.parametrize("query_name", ["q1", "q3", "q6", "q12"])
def test_tpch_results_match_duckdb_exactly(pa, tmp_path, query_name):
    duckdb = pytest.importorskip("duckdb")
    _write_tables(pa, str(tmp_path), _tpch_tables(pa))
    engine = DataFusion(str(tmp_path), table_format="parquet")
    benchmark = _benchmark("TPCH", engine)
    for table_name in benchmark.TABLE_REGISTRY:
        engine.register_table(table_name)
    actual = engine.ctx.sql(benchmark._return_query_definition(query_name)).to_arrow_table()

    reference_sql = _benchmark("TPCH", _uninitialized_engine(DuckDB))._return_query_definition(query_name)
    with duckdb.connect() as connection:
        for table_name in benchmark.TABLE_REGISTRY:
            path = os.path.join(str(tmp_path), table_name, "*.parquet")
            connection.execute(f"CREATE VIEW {table_name} AS SELECT * FROM read_parquet('{path}')")
        expected = connection.execute(reference_sql).to_arrow_table()

    assert actual.num_rows > 0, "fixture data must exercise the query"
    _assert_same_rows(_rows(actual), _rows(expected))


@pytest.mark.parametrize(
    ("table_format", "delta_provider", "provider"),
    [
        ("parquet", "delta_table_provider", "native_parquet"),
        ("delta", "delta_table_provider", "delta_table_provider"),
        ("delta", "arrow_dataset", "arrow_dataset"),
    ],
)
def test_tpch_query_mode_end_to_end_records_the_table_provider(pa, tmp_path, table_format, delta_provider, provider):
    _write_tables(pa, str(tmp_path), _tpch_tables(pa), table_format=table_format)
    engine = DataFusion(str(tmp_path), table_format=table_format, delta_provider=delta_provider, target_partitions=2)
    benchmark = TPCH(engine=engine, scenario_name="e2e", scale_factor=1000, query_list=["q1", "q6", "q12"])
    benchmark.run(mode="query")

    assert [r["test_item"] for r in benchmark.results] == ["q1", "q6", "q12"]
    assert all(r["success"] for r in benchmark.results), [r.get("error_message") for r in benchmark.results]
    assert int(benchmark.results[0]["execution_telemetry"]["row_count"]) > 0
    assert engine.extended_engine_metadata["table_provider"] == provider
    assert engine.extended_engine_metadata["target_partitions"] == "2"
    assert set(engine.table_providers.values()) == {provider}
    assert set(engine.table_providers) == set(TPCH.TABLE_REGISTRY)
    assert bool(engine.table_versions) == (table_format == "delta")


def test_providers_return_identical_results(pa, tmp_path):
    tables = _tpch_tables(pa)
    _write_tables(pa, str(tmp_path / "parquet"), tables)
    _write_tables(pa, str(tmp_path / "delta"), tables, table_format="delta")
    results = []
    for root, table_format, delta_provider in (
        ("parquet", "parquet", "delta_table_provider"),
        ("delta", "delta", "delta_table_provider"),
        ("delta", "delta", "arrow_dataset"),
    ):
        engine = DataFusion(str(tmp_path / root), table_format=table_format, delta_provider=delta_provider)
        engine.register_table("lineitem")
        sql = _benchmark("TPCH", engine)._return_query_definition("q1")
        results.append(_rows(engine.ctx.sql(sql).to_arrow_table()))
    assert results[0] == results[1] == results[2]


def _lineitem_engine(pa, tmp_path, **kwargs):
    _write_tables(pa, str(tmp_path), {"lineitem": _tpch_tables(pa)["lineitem"]})
    engine = DataFusion(str(tmp_path), table_format="parquet", **kwargs)
    engine.register_table("lineitem")
    return engine


def test_runner_streams_batches_and_records_session_provenance(pa, tmp_path):
    engine = _lineitem_engine(pa, tmp_path, batch_size=64, memory_limit="256M")
    workload = custom_sql_workload(
        [
            {"id": "all", "sql": "SELECT l_orderkey, l_extendedprice FROM lineitem"},
            {"id": "count", "sql": "SELECT COUNT(*) AS n FROM lineitem"},
            {"id": "empty", "sql": "SELECT * FROM lineitem WHERE 1 = 0"},
        ]
    )
    session = engine.open_session({"datafusion.execution.batch_size": "50"})
    try:
        result = WorkloadRunner(session, workload, RunPlan(capture="full"), lakebench_version="test").run()
    finally:
        session.close()

    assert result.outcome == "completed"
    by_id = {a.query_id: a for a in result.attempts}
    assert by_id["all"].row_count == 400
    assert by_id["count"].row_count == 1
    assert by_id["empty"].row_count == 0
    assert all(a.native_id is None for a in result.attempts)
    info = session.session_info
    assert info.engine_id == "datafusion" and info.cancellation == "cooperative"
    assert info.native_query_handle == "none"
    assert info.settings["datafusion.execution.batch_size"] == "50"
    assert info.settings["datafusion.runtime.memory_limit"] == "256M"
    assert info.settings["lakebench.table_provider"] == "native_parquet"
    assert '"lineitem": "native_parquet"' in info.settings["lakebench.table_providers"]
    assert result.session["settings"] == dict(info.settings)
    # The session setting was restored on close.
    assert engine.effective_settings()["datafusion.execution.batch_size"] == "64"


def test_submit_does_not_execute_and_batches_stream(pa, tmp_path):
    engine = _lineitem_engine(pa, tmp_path)
    session = engine.open_session({"datafusion.execution.batch_size": "100"})
    try:
        bad = session.submit("SELECT * FROM missing_table")  # nothing planned or run yet
        with pytest.raises(Exception, match="missing_table"):
            list(bad.batches())
        handle = session.submit("SELECT * FROM lineitem")
        assert handle.native_id is None
        batches = list(handle.batches())
        assert len(batches) > 1 and all(isinstance(b, pa.RecordBatch) for b in batches)
        assert sum(len(b) for b in batches) == 400
        assert handle.cancel() == CancelOutcome.ALREADY_COMPLETED
    finally:
        session.close()


def test_pending_cancel_is_enforced_but_reported_unsupported(pa, tmp_path):
    engine = _lineitem_engine(pa, tmp_path)
    handle = engine.open_session().submit("SELECT * FROM lineitem")
    assert handle.cancel() == CancelOutcome.UNSUPPORTED
    with pytest.raises(ExecutionError, match="cancelled"):
        list(handle.batches())


def test_cancel_between_batches_stops_the_stream(pa, tmp_path):
    engine = _lineitem_engine(pa, tmp_path)
    session = engine.open_session({"datafusion.execution.batch_size": "10"})
    handle = session.submit("SELECT * FROM lineitem")
    stream = handle.batches()
    seen = len(next(stream))
    assert handle.cancel() == CancelOutcome.UNSUPPORTED
    with pytest.raises(ExecutionError, match="cancelled"):
        for batch in stream:
            seen += len(batch)
    assert seen < 400
    session.close()


def test_invalid_session_settings_fail_and_leave_the_context_unchanged(pa, tmp_path):
    engine = _lineitem_engine(pa, tmp_path, target_partitions=3)
    with pytest.raises(ExecutionError) as error:
        engine.open_session({"datafusion.execution.target_partitions": "5", "datafusion.no_such.key": "1"})
    assert error.value.category == "client"
    with pytest.raises(ExecutionError, match="Invalid DataFusion setting name"):
        engine.open_session({"target_partitions; DROP": "1"})
    assert engine.effective_settings()["datafusion.execution.target_partitions"] == "3"


def test_constructor_validates_configuration(pa, tmp_path):
    with pytest.raises(ValueError, match="table_format"):
        DataFusion(str(tmp_path), table_format="iceberg")
    with pytest.raises(ValueError, match="delta_provider"):
        DataFusion(str(tmp_path), delta_provider="native")
    with pytest.raises(ValueError, match="batch_size"):
        DataFusion(str(tmp_path), batch_size=0)
    with pytest.raises(ValueError, match="memory_limit"):
        DataFusion(str(tmp_path), config_options={"datafusion.runtime.memory_limit": "1G"})
    with pytest.raises(ValueError, match="local paths only"):
        DataFusion("s3://bucket/tpch", table_format="parquet")
    engine = DataFusion(str(tmp_path), config_options={"datafusion.optimizer.max_passes": "5"}, cost_per_hour=2)
    assert engine.effective_settings(("datafusion.optimizer.max_passes",))["datafusion.optimizer.max_passes"] == "5"
    assert engine.extended_engine_metadata["pricing_source"] == "explicit_cost_per_hour"
    assert engine.extended_engine_metadata["memory_pool"] == "unbounded"


def test_lakebench_api_spec_matches_the_session(pa, tmp_path):
    api = pytest.importorskip("lakebench_api", reason="lakebench_api requires Python 3.10+")
    spec = api.registry.get_engine_spec("datafusion")
    _write_tables(pa, str(tmp_path), {"lineitem": _tpch_tables(pa)["lineitem"]})
    engine = api.create_engine(
        "datafusion",
        {"schema_or_working_directory_uri": str(tmp_path), "table_format": "parquet", "memory_limit": "1G"},
    )
    assert isinstance(engine, DataFusion) and engine.memory_pool == "fair_spill"
    info = engine.open_session().session_info
    assert spec.capabilities.cancellation == info.cancellation
    assert spec.capabilities.native_query_handle == info.native_query_handle
    assert set(spec.capabilities.table_formats) == {"delta", "parquet"}
    assert spec.capabilities.supports_load is DataFusion.SUPPORTS_LOAD
