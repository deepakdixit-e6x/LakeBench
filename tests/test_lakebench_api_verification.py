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
    assert document["schema"] == "lakebench.dataset_check/1" and document["status"] == "passed"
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


def test_levels_select_checks_and_iceberg_is_not_verifiable(tmp_path):
    import lakebench_api as lb

    _parquet_dataset(tmp_path)
    only = lb.verify_dataset("tpch", str(tmp_path), tables=["region"], levels=["row_count"], scale=1)
    assert [c["check"] for c in only["checks"]] == ["files.row_count"]
    iceberg = lb.verify_dataset("tpch", str(tmp_path), format="iceberg", tables=["region"])
    assert iceberg["status"] == "not_verifiable"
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
