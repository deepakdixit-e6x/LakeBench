"""describe_queries: canonical query sets, scale fallback, execution order, engine rendering."""

import importlib.resources
import json
import subprocess
import sys

import pytest

pytestmark = pytest.mark.skipif(sys.version_info < (3, 10), reason="lakebench_api requires Python 3.10+")

SDK_ROOTS = (
    "duckdb",
    "datafusion",
    "snowflake",
    "trino",
    "e6data_python_connector",
    "clickhouse_connect",
    "databricks",
)


def _manifest(benchmark_id, scale):
    package = f"lakebench.benchmarks.{benchmark_id}.resources.queries.canonical.sf{scale}"
    return json.loads(importlib.resources.files(package).joinpath("generation_manifest.json").read_text("utf-8"))


@pytest.mark.parametrize("benchmark_id", ["tpch", "tpcds"])
@pytest.mark.parametrize("scale", [1000, 10000])
def test_tpc_sources_are_the_pinned_generator_output(benchmark_id, scale):
    import lakebench_api as lb

    described = lb.describe_queries(benchmark_id, scale=scale)
    manifest = _manifest(benchmark_id, scale)
    expected = {entry["query"]: entry["ansi_sha256"] for entry in manifest["queries"]}
    assert {q.query_id: q.source_sha256 for q in described.queries} == expected
    assert described.query_scale == scale and described.query_fallback is False
    assert described.provenance["rng_seed"] == 19620718 and described.provenance["scale_factor"] == scale
    assert all(q.rendered_sql is None and q.applied_rules == () for q in described.queries)


def test_clickbench_sources_match_the_upstream_hashes():
    import lakebench_api as lb

    package = "lakebench.benchmarks.clickbench.resources.queries.canonical"
    manifest = json.loads(importlib.resources.files(package).joinpath("source_manifest.json").read_text("utf-8"))
    described = lb.describe_queries("clickbench")
    assert len(described.queries) == 43 and described.query_scale is None
    assert {f"{q.query_id}.sql": q.source_sha256 for q in described.queries} == manifest["sha256"]
    assert described.provenance["upstream_commit"] == manifest["upstream_commit"]


@pytest.mark.parametrize(
    "scale, query_scale, fallback",
    [(1, 1000, True), (100, 1000, True), (1000, 1000, False), (10000, 10000, False), (None, 1000, True)],
)
def test_scale_fallback_is_reported(scale, query_scale, fallback):
    import lakebench_api as lb

    described = lb.describe_queries("tpch", scale=scale, queries=["q11"])
    assert (described.query_scale, described.query_fallback) == (query_scale, fallback)
    # q11's cutoff fraction is the scale-dependent parameter.
    assert ("0.0000000100" in described.queries[0].source_sql) == (query_scale == 10000)


def test_dbolympics_reference_answers_by_scale():
    import lakebench_api as lb

    assert lb.describe_queries("dbolympics", scale=100, queries=["q001"]).reference_answers is True
    assert lb.describe_queries("dbolympics", scale=10000, queries=["q001"]).reference_answers is False


def test_power_test_order_follows_the_stream():
    import lakebench_api as lb
    from lakebench.benchmarks.tpcds import TPCDS

    described = lb.describe_queries("tpcds", scale=1000, mode="power_test")
    plan = TPCDS._query_plan_for_stream(TPCDS.POWER_TEST_STREAM)
    assert [(q.progress, q.query_id) for q in described.queries] == plan
    assert described.queries[0].query_id == "q96" and len(described.queries) == 103
    assert [q.position for q in described.queries] == list(range(1, 104))
    query_mode = lb.describe_queries("tpcds", scale=1000)
    assert [q.query_id for q in query_mode.queries] == list(TPCDS.QUERY_REGISTRY)
    assert all(q.progress is None for q in query_mode.queries)
    # An explicit list runs as given (as _LoadAndQuery runs a query_list): caller order,
    # duplicates kept, no stream progress; ["*"] is the full plan.
    subset = lb.describe_queries("tpcds", scale=1000, mode="power_test", queries=["q1", "q96", "q1"])
    assert [(q.query_id, q.progress) for q in subset.queries] == [("q1", None), ("q96", None), ("q1", None)]
    star = lb.describe_queries("tpcds", scale=1000, mode="power_test", queries=["*"])
    assert [(q.progress, q.query_id) for q in star.queries] == plan
    mixed = lb.describe_queries("tpch", scale=1000, queries=["q5", "*"])
    assert [q.query_id for q in mixed.queries][:2] == ["q5", "q1"] and len(mixed.queries) == 23


def test_explicit_query_list_matches_the_runner_order():
    import warnings

    import lakebench_api as lb
    from lakebench.benchmarks.tpch import TPCH
    from lakebench_api.queries import _render_engine
    from lakebench_api.registry import get_engine_spec, load_object

    engine = _render_engine(load_object(get_engine_spec("trino").engine_class_path), "c", "s")
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        benchmark = TPCH(engine=engine, scenario_name="order", scale_factor=1000, query_list=["q5", "q1", "q5"])
    described = lb.describe_queries("tpch", scale=1000, queries=["q5", "q1", "q5"])
    assert [q.query_id for q in described.queries] == benchmark.query_list


def test_rendered_sql_matches_a_real_duckdb_benchmark(tmp_path):
    pytest.importorskip("duckdb")
    pytest.importorskip("deltalake")
    import warnings

    import lakebench_api as lb
    from lakebench.benchmarks.clickbench import ClickBench
    from lakebench.benchmarks.tpch import TPCH
    from lakebench.engines import DuckDB

    engine = DuckDB(schema_or_working_directory_uri=str(tmp_path))
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        cases = (
            ("tpch", 100, TPCH(engine=engine, scenario_name="parity", scale_factor=100)),
            ("clickbench", None, ClickBench(engine=engine, scenario_name="parity")),
        )
    for benchmark_id, scale, benchmark in cases:
        described = lb.describe_queries(benchmark_id, scale=scale, engine_id="duckdb")
        for query in described.queries:
            assert query.rendered_sql == benchmark._return_query_definition(query.query_id), query.query_id
            assert query.applied_rules == tuple(
                str(rule) for rule in benchmark._applied_query_normalizers.get(query.query_id) or ()
            )


def test_every_engine_renders_every_benchmark_without_sdks():
    code = (
        "import sys, json\n"
        "import lakebench_api as lb\n"
        "counts = {}\n"
        "for d in lb.describe_engines():\n"
        "    engine = d.engine_id\n"
        "    qualify = {} if d.mode == 'embedded' else ({'schema': 's'} if engine == 'clickhouse' else {'catalog': 'c', 'schema': 's'})\n"
        "    for bench, scale in (('tpch', 1000), ('tpcds', 1000), ('clickbench', None), ('dbolympics', 1)):\n"
        "        if bench == 'dbolympics' and engine not in ('duckdb', 'e6data'):\n"
        "            continue\n"
        "        described = lb.describe_queries(bench, scale=scale, engine_id=engine, **qualify)\n"
        "        assert all(q.rendered_sql for q in described.queries), (engine, bench)\n"
        "        counts[f'{engine}/{bench}'] = len(described.queries)\n"
        f"loaded = sorted(m for m in sys.modules if m.split('.')[0] in {SDK_ROOTS!r})\n"
        "print(json.dumps({'counts': counts, 'loaded': loaded}))\n"
    )
    proc = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=900)
    assert proc.returncode == 0, proc.stderr[-2000:]
    result = json.loads(proc.stdout.strip().splitlines()[-1])
    assert result["loaded"] == []
    assert result["counts"]["e6data/tpch"] == 22 and result["counts"]["snowflake/tpcds"] == 103
    assert result["counts"]["trino/clickbench"] == 43 and result["counts"]["duckdb/dbolympics"] == 409
    assert "does not have a matching" not in proc.stderr


def test_rendering_qualifies_tables_and_uses_the_engine_dialect():
    import lakebench_api as lb

    described = lb.describe_queries(
        "tpch", scale=1000, engine_id="snowflake", catalog="DB", schema="TPCH", queries=["q6"]
    )
    query = described.queries[0]
    # Unquoted identifiers are case-insensitive in Snowflake; the renderer lower-cases them.
    assert described.dialect == "snowflake" and "db.tpch.lineitem" in query.rendered_sql.lower()
    assert query.source_sql != query.rendered_sql


@pytest.mark.parametrize(
    "kwargs, message",
    [
        ({"benchmark_id": "nope"}, "nope"),
        ({"benchmark_id": "tpch", "engine_id": "nope"}, "nope"),
        ({"benchmark_id": "tpch", "queries": ["q99"]}, "q99"),
        ({"benchmark_id": "tpch", "mode": "load"}, "mode"),
        ({"benchmark_id": "clickbench", "scale": 1}, "fixed dataset"),
        ({"benchmark_id": "dbolympics", "scale": 1.5}, "whole"),
        ({"benchmark_id": "tpch", "scale": 0}, "positive"),
        ({"benchmark_id": "tpch", "queries": "q6"}, "list of query IDs"),
        ({"benchmark_id": "tpch", "queries": []}, "none given"),
        ({"benchmark_id": "dbolympics", "scale": 1, "engine_id": "snowflake"}, "does not run on snowflake"),
        ({"benchmark_id": "tpch", "engine_id": "duckdb", "catalog": "c"}, "takes no catalog or schema"),
        ({"benchmark_id": "tpch", "engine_id": "duckdb", "schema": "s"}, "takes no catalog or schema"),
        ({"benchmark_id": "tpch", "engine_id": "clickhouse", "catalog": "c", "schema": "s"}, "no catalog"),
    ],
)
def test_invalid_requests(kwargs, message):
    import lakebench_api as lb
    from lakebench_api.queries import QueryError

    benchmark_id = kwargs.pop("benchmark_id")
    with pytest.raises(QueryError, match=message):
        lb.describe_queries(benchmark_id, **kwargs)


def test_descriptor_round_trip_and_cli(tmp_path):
    import lakebench_api as lb

    described = lb.describe_queries("tpch", scale=10, engine_id="trino", catalog="hive", schema="s", queries=["q1"])
    assert lb.QuerySetDescriptor.from_dict(json.loads(described.to_json())) == described

    run = lambda *args: subprocess.run(  # noqa: E731
        [sys.executable, "-m", "lakebench_api", "describe", *args], capture_output=True, text=True, timeout=300
    )
    proc = run(
        "queries",
        "--benchmark",
        "tpch",
        "--scale",
        "10",
        "--engine",
        "trino",
        "--catalog",
        "hive",
        "--schema",
        "s",
        "--query",
        "q1",
    )
    assert proc.returncode == 0, proc.stderr
    assert json.loads(proc.stdout) == described.to_dict()
    assert "does not have a matching" not in proc.stderr
    assert run("queries").returncode == 2  # --benchmark required
    assert run("engines", "--benchmark", "tpch").returncode == 2
    bad = run("queries", "--benchmark", "tpch", "--query", "q99")
    assert bad.returncode == 4 and "q99" in bad.stderr


def test_unsupported_registered_benchmark_is_reported_clearly():
    import lakebench_api as lb
    from lakebench_api.queries import QueryError

    with pytest.raises(QueryError, match="describe_queries supports"):
        lb.describe_queries("mybench")


def test_fallback_warning_is_dropped_only_for_the_describing_thread():
    import logging
    import threading

    from lakebench_api.queries import _DropScaleFallbackWarning

    quiet = _DropScaleFallbackWarning(threading.get_ident())
    record = logging.LogRecord("x", logging.WARNING, "f", 1, "TPC-H scale factor 1 does not have a matching", (), None)
    assert quiet.filter(record) is False
    record.thread = threading.get_ident() + 1
    assert quiet.filter(record) is True


def test_dbolympics_e6data_dialect_is_reported():
    import lakebench_api as lb

    described = lb.describe_queries("dbolympics", scale=1, engine_id="e6data", queries=["q001"])
    assert described.dialect.startswith("e6data")
    assert lb.describe_queries("dbolympics", scale=1, engine_id="duckdb", queries=["q001"]).dialect == "duckdb"
