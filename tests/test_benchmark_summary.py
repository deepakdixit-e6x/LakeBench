import logging
from unittest.mock import MagicMock

from lakebench.benchmarks.base import BaseBenchmark
from lakebench.utils.timer import timer


class _TestBenchmark(BaseBenchmark):
    def run(self):
        pass


def _benchmark(results):
    benchmark = object.__new__(_TestBenchmark)
    benchmark.results = results
    benchmark.header_detail_dict = {
        "benchmark": "TestBenchmark",
        "engine": "TestEngine",
    }
    benchmark.mode = "power_test"
    return benchmark


def test_benchmark_summary_logs_stats_phase_durations_and_net_duration(caplog):
    benchmark = _benchmark(
        [
            {"phase": "Load", "duration_ms": 90000, "success": True},
            {"phase": "Query", "duration_ms": 30000, "success": True},
            {"phase": "Query", "duration_ms": 15000, "success": False},
        ]
    )

    with caplog.at_level(logging.INFO, logger="lakebench.benchmarks.base"):
        benchmark._log_benchmark_summary()

    assert "3 total, 2 succeeded, 1 failed (66.67% success)" in caplog.text
    assert "Load: 90.00 seconds (1.50 minutes)" in caplog.text
    assert "Query: 45.00 seconds (0.75 minutes)" in caplog.text
    assert "Net duration: 135.00 seconds (2.25 minutes)" in caplog.text


def test_benchmark_summary_only_includes_results_from_current_run(caplog):
    benchmark = _benchmark(
        [
            {"phase": "Load", "duration_ms": 90000, "success": False},
            {"phase": "Query", "duration_ms": 30000, "success": True},
        ]
    )

    with caplog.at_level(logging.INFO, logger="lakebench.benchmarks.base"):
        benchmark._log_benchmark_summary(result_start_index=1)

    assert "1 total, 1 succeeded, 0 failed (100.00% success)" in caplog.text
    assert "Load:" not in caplog.text
    assert "Query: 30.00 seconds (0.50 minutes)" in caplog.text
    assert "Net duration: 30.00 seconds (0.50 minutes)" in caplog.text


def test_post_results_always_drains_timer_results():
    benchmark = _benchmark([])
    benchmark.engine = MagicMock()
    benchmark.engine.extended_engine_metadata = {}
    benchmark.engine.get_job_cost.return_value = None
    benchmark.save_results = False
    benchmark.result_table_uri = None
    benchmark.timer = timer
    timer.results = [
        ("Query", "q1", None, None, 1000, 1, True, "", {}, "SELECT 1"),
    ]

    BaseBenchmark.post_results(benchmark)

    assert len(benchmark.results) == 1
    assert timer.results == []


def _real_benchmark(engine):
    return _TestBenchmark(engine, scenario_name="s", input_parquet_folder_uri=None, result_table_uri=None)


def test_benchmarks_own_separate_timers():
    """Constructing a benchmark must not clear another benchmark's pending results (T-04)."""
    from lakebench.engines.duckdb import DuckDB
    from tests.conftest import _uninitialized_engine

    first = _real_benchmark(_uninitialized_engine(DuckDB))
    with first.timer(phase="Query", test_item="q1"):
        pass

    second = _real_benchmark(_uninitialized_engine(DuckDB))
    with second.timer(phase="Query", test_item="q2"):
        pass

    assert first.timer is not second.timer
    assert first.timer is not timer
    assert [r[1] for r in first.timer.results] == ["q1"]
    assert [r[1] for r in second.timer.results] == ["q2"]


def test_posted_rows_snapshot_engine_properties():
    from lakebench.engines.duckdb import DuckDB
    from tests.conftest import _uninitialized_engine

    engine = _uninitialized_engine(DuckDB)
    engine.get_job_cost = lambda duration_ms: None
    engine.extended_engine_metadata = {"k": "before"}
    benchmark = _real_benchmark(engine)
    with benchmark.timer(phase="Query", test_item="q1"):
        pass
    benchmark.post_results()
    engine.extended_engine_metadata["k"] = "after"

    assert benchmark.results[0]["engine_properties"] == {"k": "before"}
    assert benchmark.timer.results == []


def test_post_results_still_collects_module_timer_rows_with_warning():
    import pytest

    from lakebench.engines.duckdb import DuckDB
    from tests.conftest import _uninitialized_engine

    engine = _uninitialized_engine(DuckDB)
    engine.get_job_cost = lambda duration_ms: None
    benchmark = _real_benchmark(engine)
    timer.clear_results()
    with timer(phase="Load", test_item="custom"):
        pass

    with pytest.warns(DeprecationWarning, match="module-level"):
        benchmark.post_results()

    assert [r["test_item"] for r in benchmark.results] == ["custom"]
    assert timer.results == []
