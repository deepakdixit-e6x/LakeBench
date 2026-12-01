import importlib.util
import json
from pathlib import Path
from unittest.mock import MagicMock

import pytest


@pytest.fixture
def runner(monkeypatch):
    monkeypatch.setenv("E6DATA_TOKEN", "secret-token")
    script = Path(__file__).resolve().parents[1] / "scripts/run_e6data_tpcds.py"
    spec = importlib.util.spec_from_file_location("e6data_tpcds_runner", script)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


BASE_ARGS = ["--catalog", "cat", "--host", "h", "--username", "u"]


@pytest.mark.parametrize(
    ("extra", "port", "secure"),
    [([], 443, True), (["--insecure"], 80, False), (["--insecure", "--port", "8080"], 8080, False)],
)
def test_port_defaults_follow_tls_choice(runner, extra, port, secure):
    args = runner.parse_args(BASE_ARGS + extra)
    assert args.port == port
    assert args.insecure is not secure


def test_engine_construction_failure_still_writes_a_report(runner, monkeypatch, tmp_path):
    import lakebench.engines as engines

    monkeypatch.setattr(engines, "E6Data", MagicMock(side_effect=ConnectionError("refused")))
    output = tmp_path / "report.json"

    with pytest.raises(ConnectionError):
        runner.main(BASE_ARGS + ["--output", str(output), "--scale-factor", "100"])

    report = json.loads(output.read_text())
    assert report["error"] == "ConnectionError: refused"
    assert report["scale_factor"] == 100
    assert report["completed"] is False
    assert "secret-token" not in output.read_text()


def test_interrupted_iteration_keeps_finished_queries(runner, monkeypatch, tmp_path):
    import lakebench.benchmarks as benchmarks
    import lakebench.engines as engines

    engine = MagicMock()
    engine.__enter__.return_value = engine
    monkeypatch.setattr(engines, "E6Data", MagicMock(return_value=engine))

    benchmark = MagicMock()
    benchmark.results = []
    benchmark.query_list = ["q1", "q2"]
    benchmark.timer.results = [("Query", "q1")]

    def run(mode):
        raise KeyboardInterrupt()

    def post_results():
        benchmark.results.append({"test_item": "q1", "success": True})
        benchmark.timer.results = []

    benchmark.run.side_effect = run
    benchmark.post_results.side_effect = post_results
    monkeypatch.setattr(benchmarks, "TPCDS", MagicMock(return_value=benchmark, QUERY_REGISTRY={"q1", "q2"}))
    output = tmp_path / "report.json"

    with pytest.raises(KeyboardInterrupt):
        runner.main(BASE_ARGS + ["--output", str(output)])

    report = json.loads(output.read_text())
    assert [r["test_item"] for r in report["results"]] == ["q1"]
    assert report["completed"] is False


def test_star_query_selection_is_accepted(runner, monkeypatch, tmp_path):
    import lakebench.engines as engines

    monkeypatch.setattr(engines, "E6Data", MagicMock(side_effect=RuntimeError("stop after validation")))
    with pytest.raises(RuntimeError, match="stop after validation"):
        runner.main(BASE_ARGS + ["--queries", "*", "--output", str(tmp_path / "r.json")])


def test_schema_defaults_from_scale_factor(runner):
    assert runner.parse_args(BASE_ARGS).schema == "tpcds_1000_delta"
    assert runner.parse_args(BASE_ARGS + ["--scale-factor", "100"]).schema == "tpcds_100_delta"
    assert runner.parse_args(BASE_ARGS + ["--scale-factor", "100", "--schema", "x"]).schema == "x"


def test_star_cannot_be_mixed_with_names(runner):
    with pytest.raises(SystemExit, match="cannot be combined"):
        runner.main(BASE_ARGS + ["--queries", "*", "q3"])


def test_interrupt_is_recorded_and_salvage_failure_does_not_mask_it(runner, monkeypatch, tmp_path):
    import lakebench.benchmarks as benchmarks
    import lakebench.engines as engines

    engine = MagicMock()
    engine.__enter__.return_value = engine
    monkeypatch.setattr(engines, "E6Data", MagicMock(return_value=engine))
    benchmark = MagicMock()
    benchmark.results = [{"test_item": "q1", "success": True}]
    benchmark.query_list = ["q1", "q2"]
    benchmark.timer.results = [("Query", "q2")]
    benchmark.run.side_effect = KeyboardInterrupt()
    benchmark.post_results.side_effect = RuntimeError("post failed")
    monkeypatch.setattr(benchmarks, "TPCDS", MagicMock(return_value=benchmark, QUERY_REGISTRY={"q1", "q2"}))
    output = tmp_path / "report.json"

    with pytest.raises(KeyboardInterrupt):
        runner.main(BASE_ARGS + ["--output", str(output)])

    report = json.loads(output.read_text())
    assert report["error"].startswith("KeyboardInterrupt")
