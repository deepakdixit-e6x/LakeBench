"""Query sequences: listed per benchmark, fetched with describe_queries(sequence=...)."""

import json
import subprocess
import sys

import pytest

pytestmark = pytest.mark.skipif(sys.version_info < (3, 10), reason="lakebench_api requires Python 3.10+")


def _sequences(benchmark_id):
    import lakebench_api as lb

    return {
        s.sequence_id: s
        for s in next(b for b in lb.describe_benchmarks() if b.benchmark_id == benchmark_id).query_sequences
    }


def test_every_stored_stream_is_listed_and_only_stream_0_is_runnable():
    from lakebench.benchmarks.tpcds import TPCDS
    from lakebench.benchmarks.tpch import TPCH

    for benchmark_id, cls, count in (("tpch", TPCH, 22), ("tpcds", TPCDS, 103)):
        sequences = _sequences(benchmark_id)
        assert list(sequences) == ["query"] + [f"stream_{n}" for n in range(len(cls.QUERY_STREAMS))]
        assert sequences["query"].runnable and sequences["query"].query_count == count
        assert sequences["stream_0"].runnable and sequences["stream_0"].mode == "power_test"
        assert not sequences["stream_1"].runnable and "stream 0" in sequences["stream_1"].description
        assert all(s.query_count == count for s in sequences.values())
    assert len(_sequences("tpch")) == 42 and len(_sequences("tpcds")) == 22
    for benchmark_id in ("clickbench", "dbolympics"):
        assert list(_sequences(benchmark_id)) == ["query"]
        assert "same order" in _sequences(benchmark_id)["query"].description


def test_fetching_a_stream_returns_its_official_order():
    import lakebench_api as lb
    from lakebench.benchmarks.tpcds import TPCDS

    described = lb.describe_queries("tpcds", scale=1000, sequence="stream_7")
    assert (described.sequence_id, described.stream, described.mode) == ("stream_7", 7, "power_test")
    assert [(q.progress, q.query_id) for q in described.queries] == TPCDS._query_plan_for_stream(7)
    assert "stream 0" in described.sequence_note
    # The text is the stored stream 0 output: same source as the query sequence, reordered.
    by_id = {q.query_id: q.source_sha256 for q in lb.describe_queries("tpcds", scale=1000).queries}
    assert all(by_id[q.query_id] == q.source_sha256 for q in described.queries)


def test_defaults_and_mode_agreement():
    import lakebench_api as lb
    from lakebench_api.queries import QueryError

    assert lb.describe_queries("tpch", scale=1000).sequence_id == "query"
    power = lb.describe_queries("tpch", scale=1000, mode="power_test")
    assert (power.sequence_id, power.stream, power.sequence_note) == ("stream_0", 0, None)
    assert lb.describe_queries("tpch", scale=1000, mode="power_test", sequence="stream_3").stream == 3
    assert lb.describe_queries("clickbench", mode="power_test").sequence_id == "query"
    assert lb.describe_queries("tpch", scale=1000, queries=["q2", "q1"]).sequence_id == "as_listed"
    with pytest.raises(QueryError, match="Known: query, stream_0"):
        lb.describe_queries("tpch", sequence="stream_99")
    with pytest.raises(QueryError, match="Known: query$|Known: query\\."):
        lb.describe_queries("clickbench", sequence="stream_0")
    custom = {"schema": "lakebench.query_set/1", "benchmark_id": "tpch", "name": "c", "dialect": "spark",
              "queries": [{"id": "a", "sql": "SELECT r_name FROM region"}]}  # fmt: skip
    assert lb.describe_queries("tpch", query_set=custom).sequence_id == "as_listed"
    with pytest.raises(QueryError, match="as_listed"):
        lb.describe_queries("tpch", query_set=custom, sequence="stream_1")


def test_descriptor_round_trip_with_sequences():
    import lakebench_api as lb

    for benchmark in lb.describe_benchmarks():
        assert lb.BenchmarkDescriptor.from_dict(json.loads(benchmark.to_json())) == benchmark
    described = lb.describe_queries("tpch", scale=1000, sequence="stream_2", queries=None)
    assert lb.QuerySetDescriptor.from_dict(json.loads(described.to_json())) == described


def test_cli_writes_query_files_in_sequence_order(tmp_path):
    out = tmp_path / "s7"
    proc = subprocess.run(
        [sys.executable, "-m", "lakebench_api", "describe", "queries", "--benchmark", "tpch", "--scale", "1000",
         "--sequence", "stream_7", "--engine", "trino", "--catalog", "hive", "--schema", "tpch",
         "--output-dir", str(out)],
        capture_output=True, text=True, timeout=300,
    )  # fmt: skip
    assert proc.returncode == 0, proc.stderr
    document = json.loads(proc.stdout)
    index = json.loads((out / "sequence.json").read_text())
    names = sorted(p.name for p in out.glob("*.sql"))
    assert len(names) == 22 and names[0].startswith("001_")
    assert [f["query_id"] for f in index["files"]] == [q["query_id"] for q in document["queries"]]
    first = document["queries"][0]
    assert (out / index["files"][0]["file"]).read_text().strip() == first["rendered_sql"].strip()
    assert "hive.tpch." in first["rendered_sql"] and index["sequence_id"] == "stream_7"
    source_only = tmp_path / "src"
    subprocess.run(
        [sys.executable, "-m", "lakebench_api", "describe", "queries", "--benchmark", "clickbench", "--output-dir", str(source_only)],
        capture_output=True, text=True, timeout=300, check=True,
    )  # fmt: skip
    assert len(list(source_only.glob("*.sql"))) == 43
    assert json.loads((source_only / "sequence.json").read_text())["files"][0]["rendered"] is False
