import hashlib
import io
import json
import zipfile
from datetime import datetime
from decimal import Decimal
from unittest.mock import MagicMock

import pytest
import sqlglot
from sqlglot import exp
from sqlglot.optimizer.scope import traverse_scope

from lakebench.benchmarks import DBOlympics
from lakebench.benchmarks.dbolympics import dbolympics as benchmark_module
from lakebench.benchmarks.dbolympics._check import compare_rows, parse_csv, reference_rows, values_equal
from lakebench.benchmarks.dbolympics._render import POINTS, DBOlympicsE6, expand_templates, render_query
from lakebench.benchmarks.dbolympics._resources import resource_bytes, source_manifest
from lakebench.engines import DuckDB, E6Data
from tests.conftest import _uninitialized_engine


def test_pinned_resources_have_exact_upstream_hashes():
    manifest = source_manifest()
    assert len(DBOlympics.QUERY_REGISTRY) == manifest["query_count"] == 409
    assert len(DBOlympics.TABLE_REGISTRY) == manifest["table_count"] == 251
    for path, expected in manifest["sha256"].items():
        assert hashlib.sha256(resource_bytes(path)).hexdigest() == expected, path


@pytest.mark.parametrize("scale", [1, 10, 100, 1000])
def test_reference_bundles_match_scale_snapshot_and_query_registry(scale):
    with zipfile.ZipFile(io.BytesIO(resource_bytes(f"references/sf{scale}.zip"))) as archive:
        metadata = json.loads(archive.read("MANIFEST.json"))
        assert int(metadata["scale_factor"]) == scale
        assert metadata["loaded"] == "2025-Q4"
        assert metadata["seed"] == 42
        assert {name[:-4] for name in archive.namelist() if name.startswith("q")} == set(DBOlympics.QUERY_REGISTRY)
    assert reference_rows(scale, "q001")


def test_nested_templates_quotes_comments_and_parenthesized_window():
    source = "SELECT '{{nope}}', {{date_trunc('month', {{year_month(coalesce(t, 'a,b'))}})}} -- {{unknown()}}\n"
    rendered = expand_templates(source)
    assert "date_trunc('month', to_char(coalesce(t, 'a,b'), 'YYYY-MM'))" in rendered
    assert "'{{nope}}'" in rendered and "-- {{unknown()}}" in rendered
    assert (
        expand_templates("{{count_distinct_over(x, (PARTITION BY a, b))}}")
        == "COUNT(DISTINCT x) OVER (PARTITION BY a, b)"
    )
    assert "ARRAY[1,2]" in expand_templates("{{equals_any(x, ARRAY[1,2])}}")


@pytest.mark.parametrize(
    "source", ["{{unknown(x)}}", "{{year_month(x,y)}}", "{{year_month}}", "{{year_month(x)", "}}", "{{year_month()}}"]
)
def test_bad_templates_fail_explicitly(source):
    with pytest.raises(ValueError):
        expand_templates(source)


def test_all_customization_points_are_covered():
    assert len(POINTS) == 16
    for name, (params, _) in POINTS.items():
        args = {"window": "(PARTITION BY tenant_id)", "unit": "'month'", "sep": "','"}
        source = "{{" + name + "(" + ", ".join(args.get(param, param) for param in params) + ")}}"
        assert "{{" not in expand_templates(source)
        assert "{{" not in expand_templates(source, e6data=True)


@pytest.mark.parametrize("engine_class", [DuckDB, E6Data])
def test_all_queries_render_without_placeholders_or_approximation(engine_class):
    for name in DBOlympics.QUERY_REGISTRY:
        sql = DBOlympics.render_query(name, engine_class, catalog="benchmark_catalog", schema="dbolympics_delta")
        assert "{{" not in sql and "DBO_" not in sql
        assert "PERCENTILE_APPROX" not in sql.upper()
        expression = sqlglot.parse_one(
            sql, read=DBOlympicsE6 if engine_class is E6Data else engine_class.SQLGLOT_DIALECT
        )
        physical = [
            source
            for scope in traverse_scope(expression)
            for _, source in scope.selected_sources.values()
            if isinstance(source, exp.Table)
        ]
        assert physical, name
        assert all(table.catalog == "benchmark_catalog" and table.db == "dbolympics_delta" for table in physical), name


def test_e6_exact_percentiles_and_microsecond_arithmetic():
    percentile = render_query("SELECT {{percentile_cont(0.5,x)}} FROM orders", E6Data)
    assert "PERCENTILE_CONT" in percentile and "PERCENTILE_APPROX" not in percentile
    seconds = render_query("SELECT {{seconds_between(a,b)}} FROM orders", E6Data)
    assert "TIMESTAMP_DIFF" in seconds and "MICROSECOND" in seconds
    assert "DECIMAL(18, 6)" in seconds
    assert "BIGINT" in render_query("SELECT 7 / 2", E6Data)


@pytest.mark.parametrize("delta_us", [-86400000001, -1000001, -5, -3, -1, 0, 1, 3, 5, 1000001, 86400000001])
def test_e6_temporal_rewrites_match_upstream_arithmetic(delta_us):
    duckdb = pytest.importorskip("duckdb")
    connection = duckdb.connect()
    try:
        # Emulate only the documented native function signatures. The surrounding
        # decimal arithmetic, truncation and tie-to-even CASE run as real SQL.
        connection.execute("CREATE MACRO TIMESTAMP_DIFF(e,s,u) AS DATE_DIFF(u,s,e)")
        connection.execute(
            "CREATE MACRO TIMESTAMP_ADD(u,n,t) AS t + CASE WHEN u='MINUTE' THEN to_minutes(CAST(n AS BIGINT)) ELSE to_microseconds(CAST(n AS BIGINT)) END"
        )
        a = "TIMESTAMP '2025-01-02'"
        b = f"({a} + INTERVAL '{delta_us} microseconds')"
        for point in ("seconds_between", "whole_days_between", "timestamp_midpoint", "date_diff_days"):
            source = "SELECT {{" + point + "(" + a + "," + b + ")}}"
            expected = connection.execute(render_query(source, DuckDB)).fetchone()[0]
            actual = connection.execute(render_query(source, E6Data)).fetchone()[0]
            assert expected == actual, (point, delta_us, expected, actual)
    finally:
        connection.close()


@pytest.mark.parametrize(
    "expected,actual,equal",
    [
        ("9007199254740993", "9007199254740992", False),
        ("+0002", "2", True),
        ("-0", "0", True),
        ("100", "100.005", True),
        ("100", "100.1", False),
        ("1/8", "0.125", True),
        ("3/2*2^-2", "0.375", True),
        ("NULL", "", True),
        ("TRUE", "t", True),
        ("false", "F", True),
        ("2025-01-01 00:00:00.100000", "2025-01-01T00:00:00.1", True),
        ("2025-01-01 00:00:00+00", "2025-01-01 00:00:00+01", False),
        ('{"a":1,"b":[2.0]}', '{"b":[2.00001],"a":1}', True),
        ('{"a":9007199254740993}', '{"a":9007199254740992}', False),
        ('{"a":true}', '{"a":1}', False),
    ],
)
def test_reference_value_comparison(expected, actual, equal):
    assert values_equal(expected, actual) is equal


def test_reference_rows_preserve_order_nulls_and_native_values():
    assert parse_csv('\n"a,b",2\n') == [[""], ["a,b", "2"]]
    expected = [["1", "0.125", "2025-01-01 00:00:00", ""]]
    assert compare_rows(expected, [(1, Decimal("0.125"), datetime(2025, 1, 1), None)]) == []
    assert compare_rows([["1"], ["2"]], [(2,), (1,)])
    assert compare_rows([["1"]], [])


@pytest.fixture
def e6_engine():
    engine = _uninitialized_engine(E6Data)
    engine.catalog_name = "test_catalog"
    engine.schema_name = "dbolympics_sf1_delta"
    engine.connection = MagicMock()
    return engine


@pytest.mark.parametrize("validate", [False, True])
def test_query_execution_and_optional_reference_validation(e6_engine, validate):
    cursor = e6_engine.connection.cursor.return_value.__enter__.return_value
    cursor.execute.return_value = "query-1"
    rows = reference_rows(1, "q001")
    cursor.fetchall_buffer.return_value = iter([rows[:3], rows[3:]])
    benchmark = DBOlympics(e6_engine, "test", query_list=["q001"], validate=validate)
    benchmark.run()
    result = benchmark.results[0]
    assert result["success"] is True
    assert result["execution_telemetry"]["validation_status"] == ("passed" if validate else "unchecked")
    assert result["execution_telemetry"]["query_id"] == "query-1"
    assert result["execution_telemetry"]["row_count"] == str(len(rows))
    assert "test_catalog.dbolympics_sf1_delta.payouts" in result["sql_text"]
    e6_engine.connection.cursor.return_value.__exit__.assert_called_once_with(None, None, None)


def test_wrong_results_are_marked_before_persistence(e6_engine):
    cursor = e6_engine.connection.cursor.return_value.__enter__.return_value
    cursor.fetchall_buffer.return_value = iter([[("wrong",)]])
    e6_engine._append_results_to_delta = MagicMock()
    benchmark = DBOlympics(
        e6_engine, "test", query_list=["q001"], validate=True, save_results=True, result_table_uri="/tmp/results"
    )
    benchmark.run()
    saved = e6_engine._append_results_to_delta.call_args.args[1][0]
    assert saved["success"] is False
    assert saved["execution_telemetry"]["validation_status"] == "wrong_result"
    assert "WrongResult" in saved["error_message"]


@pytest.mark.parametrize("stage", ["render", "execute", "fetch"])
def test_query_errors_are_recorded_and_do_not_skip_following_queries(e6_engine, monkeypatch, stage):
    cursor = e6_engine.connection.cursor.return_value.__enter__.return_value
    cursor.fetchall_buffer.side_effect = lambda: iter([])
    benchmark = DBOlympics(e6_engine, "test", query_list=["q001", "q002"])
    if stage == "render":
        original = benchmark._return_query_definition
        monkeypatch.setattr(
            benchmark,
            "_return_query_definition",
            lambda name: (_ for _ in ()).throw(ValueError("bad render")) if name == "q001" else original(name),
        )
    elif stage == "execute":
        cursor.execute.side_effect = [RuntimeError("bad execute"), "query-2"]
    else:
        cursor.fetchall_buffer.side_effect = [RuntimeError("bad fetch"), iter([])]
    benchmark.run()
    assert [row["success"] for row in benchmark.results] == [False, True]
    assert benchmark.results[0]["execution_telemetry"]["validation_status"] == "error"
    assert "bad " in benchmark.results[0]["error_message"]


def test_validation_runs_after_query_timer_has_finished(e6_engine, monkeypatch):
    cursor = e6_engine.connection.cursor.return_value.__enter__.return_value
    cursor.fetchall_buffer.return_value = iter([])
    benchmark = DBOlympics(e6_engine, "test", query_list=["q001"], validate=True)

    def check_after_timer(expected, actual):
        assert len(benchmark.timer.results) == 1
        assert benchmark.timer.results[0][6] is True
        return []

    monkeypatch.setattr(benchmark_module, "compare_rows", check_after_timer)
    benchmark.run()
    assert benchmark.results[0]["success"] is True


@pytest.mark.parametrize(
    "kwargs",
    [
        {"scale_factor": 0},
        {"scale_factor": True},
        {"query_list": []},
        {"query_list": ["q1"]},
        {"scale_factor": 2, "validate": True},
    ],
)
def test_invalid_benchmark_configuration_fails_before_query(e6_engine, kwargs):
    with pytest.raises(ValueError):
        DBOlympics(e6_engine, "test", **kwargs)
    e6_engine.connection.cursor.assert_not_called()


def test_all_queries_execute_on_the_empty_canonical_duckdb_schema():
    duckdb = pytest.importorskip("duckdb")
    engine = _uninitialized_engine(DuckDB)
    engine.duckdb = duckdb.connect()
    try:
        engine.duckdb.execute(resource_bytes("schema/ddl/duckdb.sql").decode())
        benchmark = DBOlympics(engine, "empty-schema")
        benchmark.run()
        assert len(benchmark.results) == 409
        assert all(result["success"] for result in benchmark.results), [
            (r["test_item"], r["error_message"]) for r in benchmark.results if not r["success"]
        ]
        assert engine.duckdb.execute("SELECT current_setting('integer_division')").fetchone() == (False,)
    finally:
        engine.duckdb.close()


@pytest.mark.parametrize("stage", ["reference", "compare"])
def test_validation_errors_are_recorded_and_do_not_stop_the_run(e6_engine, monkeypatch, stage):
    cursor = e6_engine.connection.cursor.return_value.__enter__.return_value
    cursor.fetchall_buffer.side_effect = lambda: iter([])
    benchmark = DBOlympics(e6_engine, "test", query_list=["q001", "q002"], validate=True)

    def fail_first(*args):
        if fail_first.calls == 0:
            fail_first.calls += 1
            raise UnicodeDecodeError("utf-8", b"\xff", 0, 1, "bad byte")
        return [] if stage == "compare" else original(*args)

    fail_first.calls = 0
    target = "reference_rows" if stage == "reference" else "compare_rows"
    original = getattr(benchmark_module, target)
    monkeypatch.setattr(benchmark_module, target, fail_first)
    if stage == "reference":
        monkeypatch.setattr(benchmark_module, "compare_rows", lambda expected, actual: [])

    benchmark.run()

    assert [row["test_item"] for row in benchmark.results] == ["q001", "q002"]
    first = benchmark.results[0]
    assert first["success"] is True
    assert first["execution_telemetry"]["validation_status"] == "validation_error"
    assert first["execution_telemetry"]["validation_error"].startswith("UnicodeDecodeError")
    assert benchmark.results[1]["execution_telemetry"]["validation_status"] == "passed"
    assert benchmark.timer.results == []


def test_run_metadata_is_not_left_on_a_shared_engine(e6_engine):
    cursor = e6_engine.connection.cursor.return_value.__enter__.return_value
    cursor.fetchall_buffer.side_effect = lambda: iter([])
    e6_engine.extended_engine_metadata = {"existing": "1"}
    benchmark = DBOlympics(e6_engine, "test", query_list=["q001"])
    assert e6_engine.extended_engine_metadata == {"existing": "1"}

    benchmark.run()

    assert benchmark.results[0]["engine_properties"]["dbolympics_snapshot"] == "through-2025-Q4"
    assert e6_engine.extended_engine_metadata == {"existing": "1"}


def test_nested_e6_operations_are_fully_rewritten():
    sql = "SELECT {{add_minutes({{timestamp_midpoint(created_at, updated_at)}}, 5)}} FROM tenants"
    rendered = render_query(sql, E6Data)
    assert "DBO_" not in rendered
    assert rendered.count("TIMESTAMP_ADD") == 2
