import logging

from lakebench.utils.timer import Timer, timer


def test_timer_log_includes_sub_phase(caplog):
    timer.clear_results()

    with caplog.at_level(logging.INFO, logger="lakebench.utils.timer"):
        with timer(phase="Load", sub_phase="analyze", test_item="customer"):
            pass

    assert "Load - analyze - customer" in caplog.text


def test_timer_log_includes_progress_without_changing_result_item(caplog):
    timer.clear_results()

    with caplog.at_level(logging.INFO, logger="lakebench.utils.timer"):
        with timer(phase="Query", test_item="q96", progress="1/103"):
            pass

    assert "Query - 1/103 - q96" in caplog.text
    assert timer.results[0][1] == "q96"
    assert timer.results[0][2] is None


def test_timer_error_log_includes_sub_phase(caplog):
    timer.clear_results()

    with caplog.at_level(logging.ERROR, logger="lakebench.utils.timer"):
        with timer(phase="Load", sub_phase="optimize", test_item="lineitem"):
            raise RuntimeError("failed")

    assert "Error during Load - optimize - lineitem" in caplog.text


def test_duration_uses_monotonic_clock_not_wall_clock(monkeypatch):
    """A wall-clock jump during a timed block must not change the measured duration (LB-TIME-01)."""
    from lakebench.utils import timer as timer_module

    wall = iter([1_000_000.0, 0.0])  # wall clock jumps backwards by ~11.5 days
    monkeypatch.setattr(timer_module.time, "time", lambda: next(wall))
    ticks = iter([5_000_000_000, 5_250_000_000])  # 250 ms of monotonic time
    monkeypatch.setattr(timer_module.time, "perf_counter_ns", lambda: next(ticks))

    t = Timer()
    with t(phase="Query", test_item="q1"):
        pass

    assert t.results[0][4] == 250


def test_timer_instances_do_not_share_results():
    """Separate timers neither see nor clear each other's results (LB-EXEC-07, T-04)."""
    first, second = Timer(), Timer()

    with first(phase="Query", test_item="q1"):
        pass
    with second(phase="Query", test_item="q1"):
        pass
    second.clear_results()

    assert len(first.results) == 1
    assert first.results[0][5] == 1
    assert second.results == []


def test_iteration_counts_are_per_timer():
    first, second = Timer(), Timer()
    for _ in range(2):
        with first(phase="Query", test_item="q1"):
            pass
    with second(phase="Query", test_item="q1"):
        pass

    assert [r[5] for r in first.results] == [1, 2]
    assert second.results[0][5] == 1


def test_failed_block_is_recorded_as_unsuccessful():
    t = Timer()
    with t(phase="Query", test_item="q1"):
        raise ValueError("")

    assert t.results[0][6] is False


def test_module_level_timer_is_kept_for_compatibility():
    timer.clear_results()
    with timer(phase="Query", test_item="q1"):
        pass

    assert len(timer.results) == 1
    timer.clear_results()
    assert timer.results == []


def test_interrupt_is_recorded_as_failure_and_propagates():
    import pytest

    t = Timer()
    with pytest.raises(KeyboardInterrupt):
        with t(phase="Query", test_item="q1"):
            raise KeyboardInterrupt()

    assert t.results[0][6] is False
    assert t.results[0][7] == "KeyboardInterrupt: "


def test_failure_with_empty_message_names_the_error_type():
    t = Timer()
    with t(phase="Query", test_item="q1"):
        raise ValueError()

    assert t.results[0][7] == "ValueError: "


def test_spark_telemetry_failure_keeps_the_timing_row(monkeypatch):
    from unittest.mock import MagicMock

    from lakebench.utils import timer as timer_module

    engine = MagicMock()
    engine.spark_measure_telemetry = True
    engine.capture_metrics.aggregate_stagemetrics_DF.side_effect = IndexError("no stages")
    monkeypatch.setattr(timer_module, "_has_spark_context", lambda e: True)

    t = Timer()
    with t(phase="Query", test_item="q1", engine=engine):
        pass

    assert len(t.results) == 1
    assert t.results[0][6] is True
