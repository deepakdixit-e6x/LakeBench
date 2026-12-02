"""Query sequences: listed per benchmark, fetched with describe_queries(sequence=...)."""

import json
import os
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


# --- review follow-ups ---------------------------------------------------------------


def test_module_entry_point_writes_files(tmp_path):
    out = tmp_path / "direct"
    proc = subprocess.run(
        [sys.executable, "-m", "lakebench_api.describe", "queries", "--benchmark", "tpch", "--scale", "1000",
         "--output-dir", str(out)],
        capture_output=True, text=True, timeout=300,
    )  # fmt: skip
    assert proc.returncode == 0, proc.stderr
    assert len(list(out.glob("*.sql"))) == 22


def test_returned_sequence_ids_round_trip_with_the_same_mode():
    import lakebench_api as lb

    for benchmark_id in ("clickbench", "dbolympics"):
        first = lb.describe_queries(benchmark_id, mode="power_test", scale=1 if benchmark_id == "dbolympics" else None)
        again = lb.describe_queries(
            benchmark_id, mode="power_test", sequence=first.sequence_id, scale=first.generation_scale
        )
        assert (again.sequence_id, again.mode) == ("query", "power_test")
    listed = lb.describe_queries("tpch", scale=1000, queries=["q2", "q1"])
    assert listed.sequence_id == "as_listed"
    assert lb.describe_queries("tpch", scale=1000, queries=["q2", "q1"], sequence="as_listed").queries == listed.queries


def test_sequence_and_explicit_list_are_not_combined_silently():
    import lakebench_api as lb
    from lakebench_api.queries import QueryError

    with pytest.raises(QueryError, match="not both"):
        lb.describe_queries("tpcds", scale=1000, sequence="stream_7", queries=["q5", "q1"])
    assert lb.describe_queries("tpcds", scale=1000, sequence="stream_7", queries=["*"]).sequence_id == "stream_7"
    with pytest.raises(QueryError, match="explicit queries list"):
        lb.describe_queries("tpch", sequence="as_listed")
    generator = (name for name in ["q3", "q1"])
    assert [q.query_id for q in lb.describe_queries("tpch", scale=1000, queries=generator).queries] == ["q3", "q1"]


def _describe(*args):
    return subprocess.run(
        [sys.executable, "-m", "lakebench_api", "describe", *args], capture_output=True, text=True, timeout=300
    )


def test_output_dir_is_replaced_as_a_whole_and_protected(tmp_path):
    out = tmp_path / "out"
    assert (
        _describe(
            "queries", "--benchmark", "tpch", "--scale", "1000", "--sequence", "stream_7", "--output-dir", str(out)
        ).returncode
        == 0
    )
    first = sorted(p.name for p in out.glob("*.sql"))
    assert (
        _describe(
            "queries", "--benchmark", "tpch", "--scale", "1000", "--sequence", "stream_3", "--output-dir", str(out)
        ).returncode
        == 0
    )
    second = sorted(p.name for p in out.glob("*.sql"))
    assert len(second) == 22 and second != first  # no files left from stream 7
    assert json.loads((out / "sequence.json").read_text())["sequence_id"] == "stream_3"
    busy = tmp_path / "busy"
    busy.mkdir()
    (busy / "notes.txt").write_text("keep me")
    proc = _describe("queries", "--benchmark", "tpch", "--output-dir", str(busy))
    assert proc.returncode == 4 and "not empty" in proc.stderr and (busy / "notes.txt").exists()
    assert not list(tmp_path.glob(".describe-queries-*"))  # no staging folder left behind


@pytest.mark.skipif(sys.platform == "win32" or os.geteuid() == 0, reason="POSIX permissions, non-root")
def test_unwritable_output_dir_is_an_output_error(tmp_path):
    locked = tmp_path / "locked"
    locked.mkdir()
    locked.chmod(0o500)
    try:
        proc = _describe("queries", "--benchmark", "tpch", "--output-dir", str(locked / "out"))
    finally:
        locked.chmod(0o700)
    assert proc.returncode == 5 and "Could not write output" in proc.stderr


def test_query_only_flags_are_named_in_the_usage_error():
    proc = _describe("benchmarks", "--output-dir", "x")
    assert proc.returncode == 2 and "--output-dir" in proc.stderr and "--sequence" in proc.stderr
