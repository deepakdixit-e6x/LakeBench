import importlib.util
import json
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from lakebench.benchmarks.dbolympics._check import reference_rows
from lakebench.engines import E6Data
from tests.conftest import _uninitialized_engine


@pytest.fixture
def runner():
    script = Path(__file__).resolve().parents[1] / "scripts/run_e6data_dbolympics.py"
    spec = importlib.util.spec_from_file_location("dbolympics_runner", script)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_render_only_requires_no_cluster_credentials(runner, tmp_path, monkeypatch):
    for name in ("E6DATA_HOST", "E6DATA_USERNAME", "E6DATA_TOKEN"):
        monkeypatch.delenv(name, raising=False)
    factory = MagicMock()
    # Preserve the class for dialect selection while detecting constructor calls.
    monkeypatch.setattr(E6Data, "__init__", factory)
    assert (
        runner.main(
            ["--catalog", "bench", "--scale-factor", "1000", "--queries", "q001", "--render-dir", str(tmp_path)]
        )
        == 0
    )
    assert "bench.dbolympics_sf1000_delta.payouts" in (tmp_path / "q001.sql").read_text()
    factory.assert_not_called()


@pytest.mark.parametrize("wrong_results", [False, True])
def test_runner_writes_validation_status_and_returns_failure_code(runner, tmp_path, monkeypatch, wrong_results):
    engine = _uninitialized_engine(E6Data)
    engine.catalog_name = "bench"
    engine.schema_name = "dbolympics_sf1_delta"
    engine.connection = MagicMock()
    cursor = engine.connection.cursor.return_value.__enter__.return_value
    rows = [("wrong",)] if wrong_results else reference_rows(1, "q001")
    cursor.fetchall_buffer.side_effect = lambda: iter([rows])
    monkeypatch.setattr("lakebench.engines.E6Data", lambda **kwargs: engine)
    for name, value in {
        "E6DATA_HOST": "test-host",
        "E6DATA_USERNAME": "test-user",
        "E6DATA_TOKEN": "private-test-token",
    }.items():
        monkeypatch.setenv(name, value)
    output = tmp_path / "report.json"
    code = runner.main(
        ["--catalog", "bench", "--queries", "q001", "--validate", "--iterations", "2", "--output", str(output)]
    )
    report = json.loads(output.read_text())
    assert code == int(wrong_results)
    assert report["completed"] and report["completed_iterations"] == 2
    assert report["scale_factor"] == 1
    assert [r["runner_iteration"] for r in report["results"]] == [1, 2]
    assert all(
        r["execution_telemetry"]["validation_status"] == ("wrong_result" if wrong_results else "passed")
        for r in report["results"]
    )
    assert "private-test-token" not in output.read_text()
    engine.connection.close.assert_called_once()
