"""Runner entrypoint: job files, events, exit codes, cancellation and script/runner parity (T-10)."""

import json
import os
import signal
import subprocess
import sys
import time
from types import SimpleNamespace

import pytest

pytestmark = pytest.mark.skipif(sys.version_info < (3, 10), reason="lakebench_api requires Python 3.10+")


def _job(queries, workdir="/nonexistent/lakebench-runner", **extra):
    job = {
        "schema": "lakebench.job/1",
        "engine": {"id": "duckdb", "config": {"schema_or_working_directory_uri": str(workdir)}},
        "workload": {"custom_sql": {"workload_id": "pov", "queries": queries}},
        "plan": {"repetitions": 1},
    }
    job.update(extra)
    return job


def _run_cli(tmp_path, job, env=None, timeout=60):
    job_file = tmp_path / "job.json"
    job_file.write_text(json.dumps(job))
    events, result = tmp_path / "events.jsonl", tmp_path / "result.json"
    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "lakebench_api.runner",
            "--job",
            str(job_file),
            "--events",
            str(events),
            "--result",
            str(result),
        ],
        capture_output=True,
        text=True,
        timeout=timeout,
        env={**os.environ, **(env or {})},
    )
    return proc, events, result


@pytest.mark.parametrize(
    "job",
    [
        {},
        {"schema": "lakebench.job/1"},
        {"schema": "lakebench.job/1", "engine": {"id": "duckdb"}, "workload": {}},
        _job([{"id": "q", "sql": "SELECT 1"}], plan={"bogus": 1}),
        _job([{"id": "q", "sql": "SELECT 1"}], plan={"repetitions": 0}),
    ],
)
def test_invalid_jobs_are_rejected_before_running(job):
    from lakebench_api.runner import JobError, validate_job

    with pytest.raises(JobError):
        validate_job(job)


def test_missing_env_reference_is_an_invalid_job(tmp_path):
    job = _job([{"id": "q", "sql": "SELECT 1"}], workdir=tmp_path)
    job["engine"]["config"]["storage_options"] = {"token": {"$env": "LAKEBENCH_TEST_UNSET_VAR"}}
    proc, _, result = _run_cli(tmp_path, job)
    assert proc.returncode == 4
    assert "LAKEBENCH_TEST_UNSET_VAR" in proc.stderr
    assert not result.exists()


def test_script_and_runner_produce_equivalent_workload_behaviour(tmp_path):
    """T-10: the same job gives the same attempts in-process and through the runner process."""
    pytest.importorskip("duckdb")
    from lakebench_api.runner import run_job

    queries = [
        {"id": "small", "sql": "SELECT range AS r FROM range(1000)"},
        {"id": "agg", "sql": "SELECT sum(range) AS s FROM range(100)"},
        {"id": "broken", "sql": "SELECT * FROM missing_table"},
    ]
    job = _job(queries, workdir=tmp_path, plan={"warmup_runs": 1, "repetitions": 2})

    in_process = run_job(job)
    proc, events, result_file = _run_cli(tmp_path, job)
    assert proc.returncode == 1, proc.stderr  # completed with a failed query
    from_runner = json.loads(result_file.read_text())

    def shape(result):
        return [
            (a["query_id"], a["phase"], a["repetition"], a["status"], a["row_count"], a["rendered_sql_hash"])
            for a in result["run"]["attempts"]
        ]

    assert shape(in_process) == shape(from_runner)
    assert from_runner["outcome"] == in_process["outcome"] == "completed_with_failures"
    lines = [json.loads(line) for line in events.read_text().splitlines()]
    assert lines[0]["type"] == "run_started" and lines[-1]["type"] == "run_completed"
    assert [e["seq"] for e in lines] == list(range(1, len(lines) + 1))
    assert sum(e["type"] == "attempt_completed" for e in lines) == 9


def test_sigterm_cancels_the_running_query_and_keeps_completed_attempts(tmp_path):
    pytest.importorskip("duckdb")
    job = _job(
        [
            {"id": "quick", "sql": "SELECT 1"},
            {"id": "long", "sql": "SELECT count(*) FROM range(1000000000000)"},
            {"id": "never", "sql": "SELECT 2"},
        ],
        workdir=tmp_path,
    )
    job_file = tmp_path / "job.json"
    job_file.write_text(json.dumps(job))
    events, result = tmp_path / "events.jsonl", tmp_path / "result.json"
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "lakebench_api.runner",
            "--job",
            str(job_file),
            "--events",
            str(events),
            "--result",
            str(result),
        ],
        stderr=subprocess.PIPE,
        text=True,
    )
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if events.exists() and '"query_id":"long"' in events.read_text():
            break
        time.sleep(0.05)
    time.sleep(0.3)
    proc.send_signal(signal.SIGTERM)
    assert proc.wait(timeout=30) == 3, proc.stderr.read()

    run = json.loads(result.read_text())["run"]
    assert run["outcome"] == "cancelled"
    assert [(a["query_id"], a["status"]) for a in run["attempts"]] == [("quick", "succeeded"), ("long", "cancelled")]
    assert run["not_attempted"] == ["measured:1:never"]
    assert run["cancel_reason"] == "signal SIGTERM"


def test_secrets_from_env_are_scrubbed_from_events_and_result(tmp_path):
    pytest.importorskip("duckdb")
    job = _job([{"id": "q", "sql": "SELECT * FROM s3cr3t_value_123"}], workdir=tmp_path)
    job["engine"]["config"]["storage_options"] = {"token": {"$env": "LAKEBENCH_TEST_SECRET"}}
    proc, events, result = _run_cli(tmp_path, job, env={"LAKEBENCH_TEST_SECRET": "s3cr3t_value_123"})
    assert proc.returncode == 1, proc.stderr
    assert "s3cr3t_value_123" not in events.read_text()
    assert "s3cr3t_value_123" not in result.read_text()
    assert "***" in result.read_text()


def test_builtin_benchmark_job_runs_through_the_runner(monkeypatch):
    """A built-in benchmark job uses the same runner path (fake e6data connector, in-process)."""
    import lakebench_api
    from lakebench.engines import E6Data
    from lakebench.engines import e6data as engine_module
    from lakebench_api.runner import run_job
    from tests.test_benchmark_runner_facade import FakeConnection

    monkeypatch.setitem(sys.modules, "e6data_python_connector", SimpleNamespace(Connection=FakeConnection))
    monkeypatch.setattr(E6Data, "verify_dependencies", classmethod(lambda cls: None))
    monkeypatch.setattr(engine_module, "version", lambda package: "2.3.15")
    monkeypatch.setattr(lakebench_api, "_verify_spec_dependencies", lambda spec: None)
    monkeypatch.setenv("E6_TOKEN_FOR_TEST", "tok-secret")

    events = []
    result = run_job(
        {
            "schema": "lakebench.job/1",
            "engine": {
                "id": "e6data",
                "config": {
                    "host": "h",
                    "catalog_name": "benchmark_catalog",
                    "schema_name": "tpch",
                    "auth": {"method": "token", "username": "u", "token": {"$env": "E6_TOKEN_FOR_TEST"}},
                },
            },
            "workload": {
                "benchmark": {
                    "id": "tpch",
                    "mode": "query",
                    "config": {"scenario_name": "svc", "scale_factor": 1000, "query_list": ["q6"]},
                }
            },
            "plan": {},
        },
        observer=events.append,
    )
    assert result["outcome"] == "completed"
    (attempt,) = result["run"]["attempts"]
    assert attempt["benchmark_id"] == "tpch" and attempt["native_id"].startswith("qid-")
    assert "tok-secret" not in json.dumps(result)
    assert any(e.type == "native_handle" for e in events)


# --- regressions from code review -------------------------------------------------------------


@pytest.mark.parametrize(
    "workload",
    [
        {"benchmark": None},
        {"custom_sql": None},
        {"benchmark": {"id": "tpch", "config": []}},
        {"benchmark": {"id": "tpch", "mode": "load"}},
    ],
)
def test_malformed_workloads_exit_4_not_1(tmp_path, workload):
    job = _job([{"id": "q", "sql": "SELECT 1"}], workdir=tmp_path)
    job["workload"] = workload
    proc, _, _ = _run_cli(tmp_path, job)
    assert proc.returncode == 4, proc.stderr


def test_unwritable_events_path_is_an_invalid_job(tmp_path):
    job_file = tmp_path / "job.json"
    job_file.write_text(json.dumps(_job([{"id": "q", "sql": "SELECT 1"}], workdir=tmp_path)))
    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "lakebench_api.runner",
            "--job",
            str(job_file),
            "--events",
            str(tmp_path / "no" / "dir" / "e.jsonl"),
        ],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert proc.returncode == 4


def test_short_env_values_are_not_scrubbed_and_never_corrupt_json(tmp_path):
    pytest.importorskip("duckdb")
    job = _job([{"id": "q443", "sql": "SELECT 443 AS v"}], workdir=tmp_path)
    job["engine"]["config"]["storage_options"] = {"port": {"$env": "LAKEBENCH_TEST_PORT"}}
    proc, events, result = _run_cli(tmp_path, job, env={"LAKEBENCH_TEST_PORT": "443"})
    assert proc.returncode == 0, proc.stderr
    payload = json.loads(result.read_text())
    assert payload["run"]["attempts"][0]["query_id"] == "q443"
    for line in events.read_text().splitlines():
        json.loads(line)


def test_secrets_with_json_special_characters_are_scrubbed(tmp_path):
    pytest.importorskip("duckdb")
    secret = 'ab"c\\d-secret'
    job = _job([{"id": "q", "sql": "SELECT * FROM missing_table"}], workdir=tmp_path)
    job["engine"]["config"]["storage_options"] = {"token": {"$env": "LAKEBENCH_TEST_SECRET"}}
    from lakebench_api import runner

    events = []
    result = runner.run_job(job, observer=events.append, environ={"LAKEBENCH_TEST_SECRET": secret})
    assert result["outcome"] == "completed_with_failures"
    assert secret not in json.dumps(result) and json.dumps(secret)[1:-1] not in json.dumps(result)


def test_run_job_observer_receives_scrubbed_events(tmp_path):
    pytest.importorskip("duckdb")
    from lakebench_api import runner

    job = _job([{"id": "q", "sql": "SELECT * FROM tok_abcdef_123"}], workdir=tmp_path)
    job["engine"]["config"]["storage_options"] = {"token": {"$env": "TOKV"}}
    events = []
    runner.run_job(job, observer=events.append, environ={"TOKV": "tok_abcdef_123"})
    assert events and all("tok_abcdef_123" not in e.to_json() for e in events)


def test_second_signal_stops_immediately_with_exit_3(tmp_path):
    pytest.importorskip("duckdb")
    job = _job([{"id": "long", "sql": "SELECT count(*) FROM range(1000000000000)"}], workdir=tmp_path)
    job_file = tmp_path / "job.json"
    job_file.write_text(json.dumps(job))
    events, result = tmp_path / "events.jsonl", tmp_path / "result.json"
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "lakebench_api.runner",
            "--job",
            str(job_file),
            "--events",
            str(events),
            "--result",
            str(result),
        ],
        stderr=subprocess.PIPE,
        text=True,
    )
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline and not (events.exists() and "query_started" in events.read_text()):
        time.sleep(0.05)
    proc.send_signal(signal.SIGTERM)
    proc.send_signal(signal.SIGTERM)
    assert proc.wait(timeout=30) == 3


def test_benchmark_jobs_use_the_job_run_id_and_support_dbolympics(monkeypatch):
    import lakebench_api
    from lakebench.engines import E6Data
    from lakebench.engines import e6data as engine_module
    from lakebench_api.runner import run_job
    from tests.test_benchmark_runner_facade import FakeConnection

    monkeypatch.setitem(sys.modules, "e6data_python_connector", SimpleNamespace(Connection=FakeConnection))
    monkeypatch.setattr(E6Data, "verify_dependencies", classmethod(lambda cls: None))
    monkeypatch.setattr(engine_module, "version", lambda package: "2.3.15")
    monkeypatch.setattr(lakebench_api, "_verify_spec_dependencies", lambda spec: None)
    engine = {
        "id": "e6data",
        "config": {
            "host": "h",
            "catalog_name": "cat",
            "schema_name": "dbolympics_sf1",
            "auth": {"method": "token", "username": "u", "token": "t-secret-value"},
        },
    }
    result = run_job(
        {
            "schema": "lakebench.job/1",
            "run_id": "svc-run-42",
            "engine": engine,
            "workload": {"benchmark": {"id": "dbolympics", "config": {"scenario_name": "svc", "query_list": ["q001"]}}},
        }
    )
    assert result["run"]["run_id"] == "svc-run-42"
    assert result["run"]["attempts"][0]["benchmark_id"] == "dbolympics"
