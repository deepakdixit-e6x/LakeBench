"""verify_dataset and verify jobs: Parquet and Delta datasets, engine-independent."""

import json
import os
import subprocess
import sys

import pytest

pytestmark = pytest.mark.skipif(sys.version_info < (3, 10), reason="lakebench_api requires Python 3.10+")
pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")

REGION = {"r_regionkey": ("int32", range(5)), "r_name": ("string", list("abcde")), "r_comment": ("string", ["c"] * 5)}


def _region(rows=5):
    return pa.table(
        {
            "r_regionkey": pa.array(range(rows), pa.int32()),
            "r_name": pa.array([f"r{i}" for i in range(rows)]),
            "r_comment": pa.array(["c"] * rows),
        }
    )


def _nation():
    return pa.table(
        {
            "n_nationkey": pa.array(range(25), pa.int32()),
            "n_name": pa.array(["n"] * 25),
            "n_regionkey": pa.array([0] * 25, pa.int32()),
            "n_comment": pa.array(["c"] * 25),
        }
    )


def _parquet_dataset(root, region=None):
    for name, table in (("region", region if region is not None else _region()), ("nation", _nation())):
        (root / name).mkdir(parents=True, exist_ok=True)
        pq.write_table(table, root / name / "part-0.parquet")


def _statuses(document):
    return {check["check"]: check["status"] for check in document["checks"]}


def test_parquet_dataset_passes_every_level(tmp_path):
    import lakebench_api as lb

    _parquet_dataset(tmp_path)
    document = lb.verify_dataset("tpch", str(tmp_path), scale=1, tables=["region", "nation"])
    assert document["schema"] == "lakebench.dataset_check/2" and document["status"] == "passed"
    assert _statuses(document) == {
        "files.completeness": "passed",
        "files.schema": "passed",
        "files.row_count": "passed",
    }


def test_wrong_rows_columns_and_missing_tables_fail(tmp_path):
    import lakebench_api as lb

    _parquet_dataset(tmp_path, region=_region(rows=4).drop_columns(["r_comment"]))
    document = lb.verify_dataset("tpch", str(tmp_path), scale=1, tables=["region", "nation"])
    assert document["status"] == "failed"
    schema = next(c for c in document["checks"] if c["check"] == "files.schema")
    region = next(t for t in schema["tables"] if t["table"] == "region")
    assert region["details"]["missing_columns"] == ["r_comment"]
    rows = next(c for c in document["checks"] if c["check"] == "files.row_count")
    assert next(t for t in rows["tables"] if t["table"] == "region")["details"]["expected"] == 5
    # All tables (none given): the six absent tables fail completeness.
    full = lb.verify_dataset("tpch", str(tmp_path), scale=1, levels=["completeness"])
    assert full["checks"][0]["summary"]["failed"] == 6


def test_levels_select_checks_and_a_parquet_folder_is_not_iceberg(tmp_path):
    import lakebench_api as lb

    _parquet_dataset(tmp_path)
    only = lb.verify_dataset("tpch", str(tmp_path), tables=["region"], levels=["row_count"], scale=1)
    assert [c["check"] for c in only["checks"]] == ["files.row_count"]
    iceberg = lb.verify_dataset("tpch", str(tmp_path), format="iceberg", tables=["region"])
    assert iceberg["status"] in ("failed", "error")
    assert "Iceberg" in iceberg["checks"][0]["tables"][0]["details"]["reason"]


@pytest.mark.parametrize(
    "kwargs, message",
    [
        ({"benchmark_id": "nope"}, "benchmark_id"),
        ({"format": "orc"}, "format"),
        ({"scale": 0}, "scale"),
        ({"scale": float("nan")}, "scale"),
        ({"levels": ["content"]}, "levels"),
        ({"levels": "schema"}, "levels"),
        ({"tables": ["regions"]}, "regions"),
        ({"tables": "region"}, "tables"),
        ({"location": ""}, "location"),
    ],
)
def test_invalid_requests(tmp_path, kwargs, message):
    import lakebench_api as lb
    from lakebench_api.verification import VerificationError

    args = {"benchmark_id": "tpch", "location": str(tmp_path), **kwargs}
    with pytest.raises(VerificationError, match=message):
        lb.verify_dataset(args.pop("benchmark_id"), args.pop("location"), **args)


def test_delta_dataset_is_verified_from_its_snapshot(tmp_path):
    deltalake = pytest.importorskip("deltalake")
    import lakebench_api as lb

    deltalake.write_deltalake(str(tmp_path / "region"), _region())
    deltalake.write_deltalake(str(tmp_path / "region"), _region(rows=2), mode="append")
    deltalake.write_deltalake(str(tmp_path / "nation"), _nation())
    document = lb.verify_dataset("tpch", str(tmp_path), format="delta", scale=1, tables=["region", "nation"])
    statuses = {c["check"]: {t["table"]: t for t in c["tables"]} for c in document["checks"]}
    assert statuses["files.completeness"]["region"]["details"]["version"] == 1
    assert statuses["files.completeness"]["region"]["details"]["delta_log_commits"] == 2
    assert statuses["files.row_count"]["region"]["status"] == "failed"  # 7 rows, 5 expected
    assert statuses["files.row_count"]["region"]["details"]["observed"] == 7
    assert statuses["files.row_count"]["nation"]["status"] == "passed"
    assert statuses["files.schema"]["nation"]["status"] == "passed"
    # A folder that is not a Delta table fails completeness; schema/rows report it unreadable.
    (tmp_path / "orders").mkdir()
    broken = lb.verify_dataset("tpch", str(tmp_path), format="delta", tables=["orders"])
    assert {c["status"] for c in broken["checks"]} == {"failed"}


def test_loader_output_verifies_with_canonical_types(tmp_path):
    pytest.importorskip("deltalake")
    import lakebench_api as lb
    from lakebench.loaders import load_dataset

    hits = pa.table(
        {
            "WatchID": pa.array([1, 2], pa.int64()),
            "Title": pa.array([b"a", b"b"], pa.binary()),
            "EventDate": pa.array([1, 2], pa.uint16()),
        }
    )
    (tmp_path / "raw" / "hits").mkdir(parents=True)
    pq.write_table(hits, tmp_path / "raw" / "hits" / "h.parquet")
    load_dataset("clickbench", str(tmp_path / "raw"), str(tmp_path / "delta"), check_row_counts=False)
    document = lb.verify_dataset("clickbench", str(tmp_path / "delta"), format="delta", levels=["schema"])
    schema = document["checks"][0]
    assert schema["details"]["types_compared"] is True
    # Only three of the canonical columns exist; the present ones have canonical types.
    details = schema["tables"][0]["details"]
    assert "type_mismatches" not in details and "Title" not in str(details.get("missing_columns", []))


def _job(**sections):
    return {"schema": "lakebench.job/1", **sections}


def test_verify_job_alone_and_after_load(tmp_path):
    pytest.importorskip("deltalake")
    from lakebench_api.runner import run_job

    _parquet_dataset(tmp_path / "raw")
    events = []
    alone = run_job(
        _job(verify={"benchmark_id": "tpch", "location": str(tmp_path / "raw"), "scale": 1, "tables": ["region", "nation"]}),
        observer=events.append,
    )  # fmt: skip
    assert alone["kind"] == "dataset_check" and alone["outcome"] == "completed"
    assert alone["verification"]["status"] == "passed"
    assert [(e.phase, e.payload["status"]) for e in events] == [("verify", "started"), ("verify", "completed")]

    chained = run_job(
        _job(
            load={"benchmark_id": "tpch", "source": str(tmp_path / "raw"), "target": str(tmp_path / "delta"),
                  "tables": ["region", "nation"], "scale": 1},
            verify={"levels": ["completeness", "row_count"]},
        )
    )  # fmt: skip
    assert chained["kind"] == "dataset" and chained["outcome"] == "completed"
    assert chained["verification"]["format"] == "delta" and chained["verification"]["location"] == str(
        tmp_path / "delta"
    )
    assert chained["verification"]["tables"] == ["region", "nation"]

    failing = run_job(_job(verify={"benchmark_id": "tpch", "location": str(tmp_path / "raw"), "scale": 1}))
    assert failing["outcome"] == "completed_with_failures" and failing["verification"]["status"] == "failed"


@pytest.mark.parametrize(
    "job, message",
    [
        (_job(verify={"benchmark_id": "tpch"}), "verify.location"),
        (_job(verify={"benchmark_id": "tpch", "location": "/x", "format": "orc"}), "verify.format"),
        (_job(verify={"benchmark_id": "tpch", "location": "/x", "bogus": 1}), "Unknown verify"),
        (_job(verify={"benchmark_id": "tpch", "location": "/x", "tables": ["regions"]}), "regions"),
        (_job(verify={"benchmark_id": "tpch", "location": "/x", "levels": ["content"]}), "levels"),
        (_job(verify={"location": "/x"}), "benchmark_id"),
        (_job(load={"benchmark_id": "tpch", "source": "/a", "target": "/b"}, verify={"location": "/c"}), "do not set"),
        (_job(load={"benchmark_id": "tpch", "source": "/a", "target": "/b"}, verify={"scale": 1}), "scale"),
        (_job(datagen={"generator_id": "tpch_tpcgen", "target": "/a", "scale_factor": 1}, verify={}), "loaded tables"),
    ],
)  # fmt: skip
def test_invalid_verify_jobs(job, message):
    from lakebench_api.runner import JobError, validate_job

    with pytest.raises(JobError, match=message):
        validate_job(job)


def test_cli_exit_codes(tmp_path):
    _parquet_dataset(tmp_path / "raw")

    def run(job):
        (tmp_path / "job.json").write_text(json.dumps(job))
        proc = subprocess.run(
            [sys.executable, "-m", "lakebench_api", "run", "--job", str(tmp_path / "job.json"),
             "--result", str(tmp_path / "result.json")],
            capture_output=True, text=True, timeout=120, env=dict(os.environ),
        )  # fmt: skip
        return proc, json.loads((tmp_path / "result.json").read_text()) if proc.returncode in (0, 1, 2) else None

    proc, result = run(
        _job(verify={"benchmark_id": "tpch", "location": str(tmp_path / "raw"), "scale": 1, "tables": ["region"]})
    )
    assert proc.returncode == 0 and result["verification"]["status"] == "passed"
    proc, result = run(_job(verify={"benchmark_id": "tpch", "location": str(tmp_path / "raw"), "scale": 1}))
    assert proc.returncode == 1 and result["outcome"] == "completed_with_failures"
    proc, _ = run(
        _job(
            verify={
                "benchmark_id": "tpch",
                "location": str(tmp_path),
                "storage_options": {"k": {"$env": "LB_NO_SUCH_VAR"}},
            }
        )
    )
    assert proc.returncode == 4


# --- review follow-ups ---------------------------------------------------------------


@pytest.mark.parametrize(
    "verify",
    [
        {"benchmark_id": "tpch", "location": "/x", "levels": 5},
        {"benchmark_id": "tpch", "location": "/x", "tables": 5},
        {"benchmark_id": "tpch", "location": "/x", "levels": [["a"]]},
    ],
)
def test_malformed_verify_sections_are_invalid_jobs(verify):
    from lakebench_api.runner import JobError, validate_job

    with pytest.raises(JobError):
        validate_job(_job(verify=verify))


def test_verify_tables_must_be_loaded():
    from lakebench_api.runner import JobError, validate_job

    job = _job(
        load={"benchmark_id": "tpch", "source": "/a", "target": "/b", "tables": ["region"]},
        verify={"tables": ["nation"]},
    )
    with pytest.raises(JobError, match="does not write"):
        validate_job(job)


def test_load_only_verify_uses_the_scale_from_the_source_manifest(tmp_path):
    pytest.importorskip("deltalake")
    from lakebench.dataset.manifest import DatasetManifest, write_manifest
    from lakebench_api.runner import run_job

    _parquet_dataset(tmp_path / "raw")
    raw = DatasetManifest(
        benchmark_id="tpch", benchmark_version="3.0.1", generation_scale=1, schema_hash="h", format="parquet"
    )
    write_manifest(raw, str(tmp_path / "raw" / "_lakebench_manifest.json"))
    result = run_job(
        _job(load={"benchmark_id": "tpch", "source": str(tmp_path / "raw"), "target": str(tmp_path / "d"),
                   "tables": ["region", "nation"]}, verify={"levels": ["row_count"]})
    )  # fmt: skip
    assert result["verification"]["scale"] == 1
    rows = result["verification"]["checks"][0]["tables"]
    assert {t["table"]: t["status"] for t in rows} == {"region": "passed", "nation": "passed"}


def test_unreadable_delta_tables_are_errors_and_the_listing_region_is_passed_on(tmp_path, monkeypatch):
    pytest.importorskip("deltalake")
    import deltalake

    from lakebench.dataset import checks

    deltalake.write_deltalake(str(tmp_path / "region"), _region())

    def denied(where):
        raise OSError("Access Denied")

    monkeypatch.setattr(checks, "_delta_table", denied)
    result = checks.check_row_counts("tpch", str(tmp_path), 1, format="delta", tables=["region"])
    assert result.status == "error" and "Access Denied" in result.tables[0].details["reason"]
    monkeypatch.undo()

    seen = {}

    class Recorder:
        def __init__(self, uri, storage_options=None):
            seen["options"] = storage_options

    monkeypatch.setattr(deltalake, "DeltaTable", Recorder)
    where = checks._TableLocation("s3://b/t", None, type("FS", (), {"region": "eu-west-1"})(), "b/t", "s3://b/t", {})
    checks._delta_table(where)
    assert seen["options"]["AWS_REGION"] == "eu-west-1"


def test_deletion_vector_tables_do_not_report_physical_row_counts(tmp_path):
    deltalake = pytest.importorskip("deltalake")
    from lakebench.dataset.checks import check_row_counts

    deltalake.write_deltalake(
        str(tmp_path / "region"), _region(), configuration={"delta.enableDeletionVectors": "true"}
    )
    result = check_row_counts("tpch", str(tmp_path), 1, format="delta", tables=["region"])
    assert result.status == "error" and "deletion vectors" in result.tables[0].details["reason"]


def test_locations_that_cannot_be_opened_are_per_table_errors(tmp_path):
    from lakebench.dataset.checks import check_dataset_files

    results = check_dataset_files("tpch", "gs://bucket/tpch", 1, tables=["region"], storage_options={"x": "y"})
    assert [r.status for r in results] == ["error", "error", "error"]
    assert "local and s3://" in results[0].tables[0].details["reason"]


def test_not_verifiable_is_a_completed_job_with_a_warning(tmp_path):
    from lakebench_api.runner import run_job

    _parquet_dataset(tmp_path / "raw")
    # Native files are untyped: a schema-only request has nothing to check.
    result = run_job(_job(verify={"benchmark_id": "tpch", "location": str(tmp_path / "raw"), "format": "native",
                                  "tables": ["region"], "levels": ["schema"]}))  # fmt: skip
    assert result["verification"]["status"] == "not_verifiable"
    assert result["outcome"] == "completed" and "not_verifiable" in result["warning"]


def test_verify_only_failures_keep_the_dataset_check_kind(tmp_path, monkeypatch):
    import lakebench_api.verification as verification
    from lakebench_api.runner import run_job

    def broken(*args, **kwargs):
        raise RuntimeError("verifier fault")

    monkeypatch.setattr(verification, "verify_dataset", broken)
    result = run_job(_job(verify={"benchmark_id": "tpch", "location": str(tmp_path)}))
    assert result["kind"] == "dataset_check" and result["outcome"] == "failed" and result["failed_stage"] == "verify"


# --- schema policy ---------------------------------------------------------------------


def _off_schema(root):
    # Right rows, but region lacks r_comment and has an extra column; nation is fine.
    region = _region().drop_columns(["r_comment"]).append_column("note", pa.array(["x"] * 5))
    _parquet_dataset(root, region=region)


def test_schema_differences_warn_by_default(tmp_path):
    import lakebench_api as lb

    _off_schema(tmp_path)
    document = lb.verify_dataset("tpch", str(tmp_path), scale=1, tables=["region", "nation"])
    assert document["schema_policy"] == "warn" and document["status"] == "passed_with_warnings"
    assert document["warnings"] == ["region: missing columns r_comment; extra columns note"]
    schema = next(c for c in document["checks"] if c["level"] == "schema")
    assert schema["status"] == "failed" and schema["enforced"] is False  # the evidence is kept as is
    assert all(c.get("enforced", True) for c in document["checks"] if c["level"] != "schema")


def test_schema_policy_fail_restores_strict_verification(tmp_path):
    import lakebench_api as lb

    _off_schema(tmp_path)
    document = lb.verify_dataset("tpch", str(tmp_path), scale=1, tables=["region", "nation"], schema_policy="fail")
    assert document["status"] == "failed" and document["warnings"] == []
    with pytest.raises(lb.verification.VerificationError, match="schema_policy"):
        lb.verify_dataset("tpch", str(tmp_path), schema_policy="ignore")


def test_warnings_never_hide_missing_tables_or_wrong_counts(tmp_path):
    import lakebench_api as lb

    region = _region(rows=4).drop_columns(["r_comment"])
    _parquet_dataset(tmp_path, region=region)
    document = lb.verify_dataset("tpch", str(tmp_path), scale=1, tables=["region", "nation"])
    assert document["status"] == "failed"  # row count still fails
    assert document["warnings"] == ["region: missing columns r_comment"]
    only_schema = lb.verify_dataset("tpch", str(tmp_path), tables=["region"], levels=["schema"])
    assert only_schema["status"] == "passed_with_warnings"


def test_verify_jobs_take_the_schema_policy(tmp_path):
    from lakebench_api.runner import JobError, run_job, validate_job

    _off_schema(tmp_path / "raw")
    warn = run_job(_job(verify={"benchmark_id": "tpch", "location": str(tmp_path / "raw"), "scale": 1,
                                "tables": ["region", "nation"]}))  # fmt: skip
    assert warn["outcome"] == "completed" and warn["verification"]["status"] == "passed_with_warnings"
    strict = run_job(_job(verify={"benchmark_id": "tpch", "location": str(tmp_path / "raw"), "scale": 1,
                                  "tables": ["region", "nation"], "schema_policy": "fail"}))  # fmt: skip
    assert strict["outcome"] == "completed_with_failures" and strict["verification"]["status"] == "failed"
    with pytest.raises(JobError, match="schema_policy"):
        validate_job(_job(verify={"benchmark_id": "tpch", "location": "/x", "schema_policy": "maybe"}))


def test_warn_never_relaxes_missing_or_unreadable_tables(tmp_path):
    import lakebench_api as lb

    _off_schema(tmp_path)
    import shutil

    shutil.rmtree(tmp_path / "nation")
    missing = lb.verify_dataset("tpch", str(tmp_path), tables=["region", "nation"], levels=["schema"])
    assert missing["status"] == "failed"
    assert missing["warnings"] == ["region: missing columns r_comment; extra columns note"]
    (tmp_path / "nation").mkdir()
    (tmp_path / "nation" / "broken.parquet").write_bytes(b"not parquet")
    unreadable = lb.verify_dataset("tpch", str(tmp_path), tables=["region", "nation"], levels=["schema"])
    assert unreadable["status"] == "error" and len(unreadable["warnings"]) == 1


def test_warnings_from_every_schema_check_are_kept():
    from lakebench_api.verification import apply_schema_policy

    def check(table, column):
        return {"level": "schema", "status": "failed",
                "tables": [{"table": table, "status": "failed", "details": {"missing_columns": [column]}}]}  # fmt: skip

    status, warnings = apply_schema_policy([check("a", "x"), check("b", "y")], "warn")
    assert status == "passed_with_warnings" and warnings == ["a: missing columns x", "b: missing columns y"]


def test_job_results_surface_schema_warnings(tmp_path):
    from lakebench_api.runner import run_job

    _off_schema(tmp_path / "raw")
    result = run_job(_job(verify={"benchmark_id": "tpch", "location": str(tmp_path / "raw"), "scale": 1,
                                  "tables": ["region", "nation"]}))  # fmt: skip
    assert result["warnings"] == ["region: missing columns r_comment; extra columns note"]
    assert "passed_with_warnings" in result["warning"]
