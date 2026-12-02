"""Dataset jobs in the runner: datagen and/or load, no engine (ADR-0004)."""

import json
import os
import subprocess
import sys

import pytest

pytestmark = pytest.mark.skipif(sys.version_info < (3, 10), reason="lakebench_api requires Python 3.10+")
pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")
deltalake = pytest.importorskip("deltalake")


def _region_nation(root):
    region = pa.table({"r_regionkey": pa.array(range(5), pa.int32()), "r_name": pa.array(list("abcde"))})
    nation = pa.table({"n_nationkey": pa.array(range(25), pa.int32())})
    for name, table in (("region", region), ("nation", nation)):
        (root / name).mkdir(parents=True, exist_ok=True)
        pq.write_table(table, root / name / f"{name}.parquet")


class FakeTpchGenerator:
    """Stands in for the tpcgen binary (not available on every test platform)."""

    calls = []

    def __init__(self, scale_factor, target_folder_uri, output_format="parquet", **options):
        self.scale_factor = scale_factor
        self.target = target_folder_uri
        self.output_format = output_format
        FakeTpchGenerator.calls.append({"scale_factor": scale_factor, "output_format": output_format, **options})

    def run(self):
        import pathlib

        _region_nation(pathlib.Path(self.target))

    def dataset_manifest(self):
        from lakebench.dataset.manifest import DatasetManifest, GeneratorInfo, TableEntry

        return DatasetManifest(
            benchmark_id="tpch",
            benchmark_version="3.0.1",
            generation_scale=self.scale_factor,
            schema_hash="h",
            format=self.output_format,
            generator=GeneratorInfo(name="fake-tpcgen", version="0"),
            tables=(TableEntry("region", row_count=5), TableEntry("nation", row_count=25)),
            location=self.target,
        )


@pytest.fixture()
def fake_generator(monkeypatch):
    from lakebench_api import dataset_jobs

    FakeTpchGenerator.calls = []
    monkeypatch.setattr(dataset_jobs, "_generator_class", lambda path: FakeTpchGenerator)
    return FakeTpchGenerator


def _job(**sections):
    return {"schema": "lakebench.job/1", **sections}


@pytest.mark.parametrize(
    "job, message",
    [
        (_job(), "engine"),
        (_job(datagen={"generator_id": "nope", "target": "/x", "scale_factor": 1}), "generator_id"),
        (_job(datagen={"generator_id": "tpch_tpcgen", "target": "/x", "scale_factor": 0}), "positive"),
        (_job(datagen={"generator_id": "tpch_tpcgen", "target": "s3://b/x", "scale_factor": 1}), "local"),
        (_job(datagen={"generator_id": "clickbench_download", "target": "/x", "scale_factor": 1}), "null"),
        (_job(datagen={"generator_id": "dbolympics", "target": "/x", "scale_factor": 1.5, "options": {"executable": "/b"}}), "whole"),
        (_job(datagen={"generator_id": "tpch_tpcgen", "target": "/x", "scale_factor": 1, "bogus": 1}), "Unknown datagen"),
        (_job(datagen={"generator_id": "tpch_tpcgen", "target": "/x", "scale_factor": 1, "options": {"compression": "bad"}}), "compression"),
        (
            _job(
                datagen={"generator_id": "tpch_tpcgen", "target": "/x", "scale_factor": 1, "output_format": "native"},
                load={"target": "/y"},
            ),
            "Parquet",
        ),
        (_job(load={"target": "/y"}), "benchmark_id"),
        (_job(load={"target": "/y", "benchmark_id": "tpch", "source": "/x", "options": {"mode": "append"}}), "mode"),
        (_job(load={"target": "/y", "benchmark_id": "tpch", "source": "/x", "loader_id": "x"}), "loader_id"),
        (_job(load={"benchmark_id": "tpch", "source": "/x"}), "load.target"),
        (_job(load={"target": "/y", "benchmark_id": "tpch", "source": "/x"}, cleanup_generated=True), "cleanup_generated"),
        (
            _job(
                datagen={"generator_id": "tpch_tpcgen", "target": "/x", "scale_factor": 1},
                load={"target": "/y", "benchmark_id": "tpcds"},
            ),
            "differs",
        ),
        (_job(engine={"id": "duckdb"}, workload={"custom_sql": {"queries": []}}, load={"target": "/y"}), "not both"),
        (_job(load={"target": "/y", "benchmark_id": "tpch", "source": "/x", "loader_id": ["delta_rs"]}), "loader_id"),
        (_job(datagen={"generator_id": "dbolympics", "target": "/x", "scale_factor": float("inf"), "options": {"executable": "/b"}}), "positive"),
        (_job(load={"target": "/y", "benchmark_id": "tpch", "source": "/x", "tables": ["lineitems"]}), "unknown tpch tables"),
        (_job(load={"target": "/y", "benchmark_id": "tpch", "source": "/x", "scale": "10"}), "load.scale"),
        (
            _job(datagen={"generator_id": "tpch_tpcgen", "target": "/x", "scale_factor": 100}, load={"target": "/y", "scale": 10}),
            "differs",
        ),
        (_job(load={"target": "/y", "benchmark_id": "nope", "source": "/x"}), "benchmark_id"),
    ],
)  # fmt: skip
def test_invalid_dataset_jobs_are_rejected_before_running(job, message):
    from lakebench_api.runner import JobError, validate_job

    with pytest.raises(Exception, match=message) as raised:
        validate_job(job)
    assert isinstance(raised.value, JobError) or "ConfigError" in type(raised.value).__name__


def test_null_output_format_means_the_default():
    from lakebench_api.runner import validate_job

    validate_job(
        _job(datagen={"generator_id": "tpch_tpcgen", "target": "/x", "scale_factor": 1, "output_format": None}, load={"target": "/y"})
    )  # fmt: skip


def test_missing_env_reference_fails_before_generating(tmp_path, fake_generator):
    from lakebench_api.runner import JobError, run_job

    job = _job(
        datagen={"generator_id": "tpch_tpcgen", "scale_factor": 1, "target": str(tmp_path / "raw")},
        load={"target": "s3://b/x", "storage_options": {"aws_secret_access_key": {"$env": "LB_MISSING_SECRET"}}},
    )
    with pytest.raises(JobError, match="LB_MISSING_SECRET"):
        run_job(job, environ={})
    assert fake_generator.calls == [] and not (tmp_path / "raw").exists()


def test_cleanup_needs_a_new_or_empty_folder_and_accepts_file_uris(tmp_path, fake_generator):
    from lakebench_api.runner import JobError, run_job

    (tmp_path / "busy").mkdir()
    (tmp_path / "busy" / "keep.txt").write_text("user data")
    busy = _job(
        datagen={"generator_id": "tpch_tpcgen", "scale_factor": 1, "target": str(tmp_path / "busy")},
        load={"target": str(tmp_path / "d1"), "tables": ["region"]},
        cleanup_generated=True,
    )
    with pytest.raises(JobError, match="new or empty"):
        run_job(busy)
    assert (tmp_path / "busy" / "keep.txt").exists() and fake_generator.calls == []

    uri = _job(
        datagen={"generator_id": "tpch_tpcgen", "scale_factor": 1, "target": (tmp_path / "raw").as_uri()},
        load={"target": str(tmp_path / "d2"), "tables": ["region"]},
        cleanup_generated=True,
    )
    result = run_job(uri)
    assert result["outcome"] == "completed" and "cleanup_error" not in result
    assert not (tmp_path / "raw").exists()


def test_cleanup_failure_does_not_fail_a_loaded_dataset(tmp_path, fake_generator, monkeypatch):
    from lakebench_api import dataset_jobs
    from lakebench_api.runner import run_job

    def refuse(path):
        raise PermissionError("busy mount")

    monkeypatch.setattr(dataset_jobs.shutil, "rmtree", refuse)
    events = []
    result = run_job(
        _job(
            datagen={"generator_id": "tpch_tpcgen", "scale_factor": 1, "target": str(tmp_path / "raw")},
            load={"target": str(tmp_path / "d"), "tables": ["region"]},
            cleanup_generated=True,
        ),
        observer=events.append,
    )
    assert result["outcome"] == "completed" and "busy mount" in result["cleanup_error"]
    assert "loaded" in result["datasets"] and (events[-1].phase, events[-1].payload["status"]) == ("cleanup", "failed")


def test_progress_records_finished_stages(tmp_path, fake_generator):
    from lakebench_api.runner import run_job

    progress = {}
    run_job(
        _job(run_id="p1", datagen={"generator_id": "tpch_tpcgen", "scale_factor": 1, "target": str(tmp_path / "raw")}),
        progress=progress,
    )
    assert progress["run_id"] == "p1" and progress["datasets"]["generated"]["format"] == "parquet"


def test_cli_rejects_bad_options_as_invalid_job(tmp_path):
    bad = _job(
        datagen={
            "generator_id": "tpch_tpcgen",
            "target": str(tmp_path / "raw"),
            "scale_factor": 1,
            "options": {"compression": "bad"},
        }
    )
    proc, result = _cli(tmp_path, bad)
    assert proc.returncode == 4 and "Invalid job" in proc.stderr and "Traceback" not in proc.stderr
    assert result is None


def test_generate_then_load(tmp_path, fake_generator):
    from lakebench_api.runner import run_job

    events = []
    job = _job(
        run_id="r1",
        datagen={"generator_id": "tpch_tpcgen", "scale_factor": 1, "target": str(tmp_path / "raw"), "options": {"num_threads": 2}},
        load={"target": str(tmp_path / "delta"), "tables": ["region", "nation"], "options": {"compression": "SNAPPY"}},
    )  # fmt: skip
    result = run_job(job, observer=events.append)
    assert result["outcome"] == "completed" and result["kind"] == "dataset" and result["run_id"] == "r1"
    assert fake_generator.calls == [{"scale_factor": 1, "output_format": "parquet", "num_threads": 2}]
    generated, loaded = result["datasets"]["generated"], result["datasets"]["loaded"]
    assert generated["format"] == "parquet" and loaded["format"] == "delta"
    assert loaded["extensions"]["lakebench.load"]["derived_from"] == generated["manifest_id"]
    assert {t["name"]: t["row_count"] for t in loaded["tables"]} == {"nation": 25, "region": 5}
    assert deltalake.DeltaTable(str(tmp_path / "delta" / "region")).to_pyarrow_table().num_rows == 5
    # Manifests are written next to the data and read back.
    from lakebench.dataset.manifest import read_manifest

    assert read_manifest(result["manifest_locations"]["loaded"]).manifest_id == loaded["manifest_id"]
    assert os.path.isfile(tmp_path / "raw" / "_lakebench_manifest.json")
    phases = [(e.phase, e.payload["status"]) for e in events]
    assert phases == [("datagen", "started"), ("datagen", "completed"), ("load", "started"), ("load", "completed")]
    assert all(e.type == "preparation_progress" and e.run_id == "r1" for e in events)


def test_cleanup_generated_removes_raw_files_after_load(tmp_path, fake_generator):
    from lakebench_api.runner import run_job

    job = _job(
        datagen={"generator_id": "tpch_tpcgen", "scale_factor": 1, "target": str(tmp_path / "raw")},
        load={"target": str(tmp_path / "delta"), "tables": ["region"]},
        cleanup_generated=True,
    )
    assert run_job(job)["outcome"] == "completed"
    assert not (tmp_path / "raw").exists() and (tmp_path / "delta" / "region").exists()


def test_load_only_job_reads_lineage_from_an_existing_manifest(tmp_path, fake_generator):
    from lakebench_api.runner import run_job

    run_job(_job(datagen={"generator_id": "tpch_tpcgen", "scale_factor": 1, "target": str(tmp_path / "raw")}))
    result = run_job(
        _job(load={"benchmark_id": "tpch", "source": str(tmp_path / "raw"), "target": str(tmp_path / "d"), "tables": ["nation"]})
    )  # fmt: skip
    loaded = result["datasets"]["loaded"]
    assert result["outcome"] == "completed" and "generated" not in result["datasets"]
    assert loaded["generation_scale"] == 1
    assert loaded["extensions"]["lakebench.load"]["derived_from"] is not None


def _cli(tmp_path, job, env=None):
    job_file = tmp_path / "job.json"
    job_file.write_text(json.dumps(job))
    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "lakebench_api",
            "run",
            "--job",
            str(job_file),
            "--result",
            str(tmp_path / "result.json"),
        ],
        capture_output=True,
        text=True,
        timeout=120,
        env={**os.environ, **(env or {})},
    )
    result = json.loads((tmp_path / "result.json").read_text()) if (tmp_path / "result.json").exists() else None
    return proc, result


def test_cli_exit_codes_and_secret_scrubbing(tmp_path):
    _region_nation(tmp_path / "raw")
    # Completed: exit 0.
    ok = _job(
        load={
            "benchmark_id": "tpch",
            "source": str(tmp_path / "raw"),
            "target": str(tmp_path / "d1"),
            "tables": ["region"],
        }
    )
    proc, result = _cli(tmp_path, ok)
    assert proc.returncode == 0, proc.stderr
    assert result["outcome"] == "completed"

    # Load failure (row count): exit 2, failed stage reported, secret value scrubbed from the error.
    (tmp_path / "short").mkdir()
    pq.write_table(pa.table({"r_regionkey": pa.array([1], pa.int32())}), tmp_path / "short" / "r.parquet")
    (tmp_path / "short" / "region").mkdir()
    (tmp_path / "short" / "r.parquet").rename(tmp_path / "short" / "region" / "r.parquet")
    secret_dir = tmp_path / "SECRET-VALUE-123"
    bad = _job(
        load={
            "benchmark_id": "tpch",
            "source": str(tmp_path / "short"),
            "target": str(secret_dir),
            "tables": ["region"],
            "storage_options": {"token": {"$env": "LB_TEST_TOKEN"}},
        }
    )
    (tmp_path / "result.json").unlink()
    proc, result = _cli(tmp_path, bad, env={"LB_TEST_TOKEN": "SECRET-VALUE-123"})
    assert proc.returncode == 2, proc.stderr
    assert result["outcome"] == "failed" and result["failed_stage"] == "load"
    assert "expected 5" in result["error"]
    assert "SECRET-VALUE-123" not in json.dumps(result)

    # Missing environment variable for a secret: invalid job, exit 4, nothing run.
    (tmp_path / "result.json").unlink()
    assert "LB_TEST_TOKEN" not in os.environ
    proc, _ = _cli(tmp_path, bad)
    assert proc.returncode == 4 and "LB_TEST_TOKEN" in proc.stderr


def test_catalog_maps_generators_and_loaders_to_the_dataset_image():
    import lakebench_api as lb

    images = {"base": "img@sha256:b", "dataset": "img@sha256:d"}
    for descriptor in lb.describe_engines():
        images[descriptor.dependencies.install_extra] = f"img@{descriptor.dependencies.install_extra}"
    catalog = lb.build_service_catalog(images)
    assert catalog["images"]["dataset"] == "img@sha256:d"
    runnable = {g.generator_id for g in lb.describe_generators() if not g.requirements.external_executable}
    assert set(catalog["images"]["generators"]) == runnable and "dbolympics" not in runnable
    assert set(catalog["images"]["generators"].values()) == {"img@sha256:d"}
    assert catalog["images"]["loaders"] == {"delta_rs": "img@sha256:d", "pyiceberg": "img@sha256:d"}
    del images["dataset"]
    assert "generators" not in lb.build_service_catalog(images)["images"]
