"""Registering loaded datasets in AWS Glue (ADR-0006), against moto's in-process Glue."""

import json
import sys

import pytest

pytestmark = pytest.mark.skipif(sys.version_info < (3, 10), reason="deltalake requires Python 3.10+")
pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")
pytest.importorskip("deltalake")
pytest.importorskip("pyiceberg")
pytest.importorskip("boto3")
moto = pytest.importorskip("moto")

DATABASE = "deepak-test-registration"


def _region_nation(root):
    region = pa.table(
        {
            "r_regionkey": pa.array(range(5), pa.int32()),
            "r_name": pa.array(list("abcde")),
            "r_comment": pa.array(list("vwxyz")),
        }
    )
    nation = pa.table(
        {
            "n_nationkey": pa.array(range(25), pa.int32()),
            "n_name": pa.array([f"n{i}" for i in range(25)]),
            "n_regionkey": pa.array([i % 5 for i in range(25)], pa.int32()),
            "n_comment": pa.array(["c"] * 25),
        }
    )
    for name, table in (("region", region), ("nation", nation)):
        (root / name).mkdir(parents=True, exist_ok=True)
        pq.write_table(table, root / name / f"{name}.parquet")


@pytest.fixture(autouse=True)
def local_locations(monkeypatch):
    # moto mocks Glue, not the data: tests register tables written to local folders.
    from lakebench.catalogs import glue

    monkeypatch.setattr(glue, "ALLOW_LOCAL_LOCATIONS", True)


@pytest.fixture()
def aws(monkeypatch):
    for name, value in {
        "AWS_ACCESS_KEY_ID": "testing",
        "AWS_SECRET_ACCESS_KEY": "testing",
        "AWS_DEFAULT_REGION": "us-east-1",
    }.items():
        monkeypatch.setenv(name, value)
    monkeypatch.delenv("AWS_PROFILE", raising=False)
    with moto.mock_aws():
        import boto3

        yield boto3.client("glue", region_name="us-east-1")


@pytest.fixture()
def loaded(tmp_path):
    from lakebench.loaders import load_dataset

    _region_nation(tmp_path / "raw")
    return {
        fmt: load_dataset(
            "tpch", str(tmp_path / "raw"), str(tmp_path / fmt), loader=loader, tables=["region", "nation"]
        )
        for fmt, loader in (("delta", "delta_rs"), ("iceberg", "pyiceberg"))
    }


def test_delta_tables_become_external_delta_entries(aws, loaded):
    from lakebench.catalogs import register_dataset

    result = register_dataset(loaded["delta"], "glue", {"database": DATABASE})
    assert result.status == "completed" and result.namespace_created
    assert {t.catalog_name: t.status for t in result.tables} == {
        f"{DATABASE}.region": "created",
        f"{DATABASE}.nation": "created",
    }
    table = aws.get_table(DatabaseName=DATABASE, Name="nation")["Table"]
    assert table["TableType"] == "EXTERNAL_TABLE"
    assert table["Parameters"]["table_type"] == "DELTA"
    assert table["Parameters"]["spark.sql.sources.provider"] == "delta"
    assert table["Parameters"]["lakebench.manifest_id"] == loaded["delta"].manifest_id
    storage = table["StorageDescriptor"]
    assert [(c["Name"], c["Type"]) for c in storage["Columns"]] == [
        ("n_nationkey", "int"),
        ("n_name", "string"),
        ("n_regionkey", "int"),
        ("n_comment", "string"),
    ]
    assert storage["Location"] == next(t.location for t in loaded["delta"].tables if t.name == "nation")
    assert storage["SerdeInfo"]["Parameters"]["path"] == storage["Location"]


def test_iceberg_tables_are_registered_by_metadata_location(aws, loaded):
    from lakebench.catalogs import register_dataset

    manifest = loaded["iceberg"]
    metadata = manifest.extensions["lakebench.load"]["iceberg_metadata_locations"]
    result = register_dataset(manifest, "glue", {"database": DATABASE}, table_prefix="ice_")
    assert result.status == "completed"
    assert {t.catalog_name: t.metadata_location for t in result.tables} == {
        f"{DATABASE}.ice_region": metadata["region"],
        f"{DATABASE}.ice_nation": metadata["nation"],
    }
    parameters = aws.get_table(DatabaseName=DATABASE, Name="ice_region")["Table"]["Parameters"]
    assert parameters["table_type"] == "ICEBERG" and parameters["metadata_location"] == metadata["region"]
    # The entry is readable through pyiceberg's Glue catalog.
    from pyiceberg.catalog.glue import GlueCatalog

    table = GlueCatalog("check", client=aws).load_table((DATABASE, "ice_region"))
    assert table.scan().to_arrow().num_rows == 5


def test_if_exists_fail_skip_and_replace(aws, loaded):
    from lakebench.catalogs import register_dataset

    manifest = loaded["delta"]
    assert register_dataset(manifest, "glue", {"database": DATABASE}).status == "completed"

    again = register_dataset(manifest, "glue", {"database": DATABASE})
    assert again.status == "failed" and not again.namespace_created
    assert all(t.status == "failed" and "already exists" in t.error for t in again.tables)

    skipped = register_dataset(manifest, "glue", {"database": DATABASE}, if_exists="skip")
    assert skipped.status == "completed" and {t.status for t in skipped.tables} == {"skipped"}

    # Replace points the existing entries at another dataset (here the Iceberg one).
    replaced = register_dataset(loaded["iceberg"], "glue", {"database": DATABASE}, if_exists="replace")
    assert replaced.status == "completed" and {t.status for t in replaced.tables} == {"replaced"}
    assert aws.get_table(DatabaseName=DATABASE, Name="region")["Table"]["Parameters"]["table_type"] == "ICEBERG"


def test_replace_reads_storage_before_touching_the_catalog(aws, loaded, monkeypatch):
    from lakebench.catalogs import _schema, register_dataset

    manifest = loaded["delta"]
    register_dataset(manifest, "glue", {"database": DATABASE})

    def broken(location, storage_options):
        raise OSError("schema unreadable")

    monkeypatch.setattr("lakebench.catalogs.glue.delta_schema", broken)
    result = register_dataset(manifest, "glue", {"database": DATABASE}, if_exists="replace")
    assert result.status == "failed" and all("schema unreadable" in t.error for t in result.tables)
    # The schema read failed before anything was deleted: the entries are untouched.
    assert aws.get_table(DatabaseName=DATABASE, Name="region")["Table"]["Parameters"]["table_type"] == "DELTA"
    assert _schema.hive_type("decimal(15, 2)") == "decimal(15,2)"


class _FailingCreate:
    """A Glue client whose next create_table for a new entry fails (the restore then succeeds)."""

    def __init__(self, client):
        self._client, self.failures = client, 1

    def __getattr__(self, name):
        return getattr(self._client, name)

    def create_table(self, **kwargs):
        if self.failures:
            self.failures -= 1
            raise RuntimeError("CreateTable throttled")
        return self._client.create_table(**kwargs)


def test_failed_replace_restores_the_previous_entry(aws, loaded):
    from lakebench.catalogs import register_dataset

    register_dataset(loaded["delta"], "glue", {"database": DATABASE}, table_prefix="r_")
    before = aws.get_table(DatabaseName=DATABASE, Name="r_region")["Table"]["StorageDescriptor"]["Location"]
    client = _FailingCreate(aws)
    result = register_dataset(
        loaded["delta"], "glue", {"database": DATABASE}, table_prefix="r_", if_exists="replace", client=client
    )
    failed = [t for t in result.tables if t.status == "failed"]
    assert len(failed) == 1 and "throttled" in failed[0].error and "restored" in failed[0].error
    after = aws.get_table(DatabaseName=DATABASE, Name=f"r_{failed[0].name}")["Table"]
    assert after["Parameters"]["table_type"] == "DELTA"
    assert aws.get_table(DatabaseName=DATABASE, Name="r_region")["Table"]["StorageDescriptor"]["Location"] == before


def test_skip_and_replace_refuse_entries_that_are_not_this_table(aws, loaded):
    from lakebench.catalogs import register_dataset

    register_dataset(loaded["delta"], "glue", {"database": DATABASE})
    # skip: an entry for another format or location is not "already registered".
    stale = register_dataset(loaded["iceberg"], "glue", {"database": DATABASE}, if_exists="skip")
    assert stale.status == "failed" and all("not skipped" in t.error for t in stale.tables)
    # replace: a Hive table (partitions a restore could not bring back) is never replaced.
    aws.create_table(
        DatabaseName=DATABASE,
        TableInput={
            "Name": "hive_t",
            "TableType": "EXTERNAL_TABLE",
            "PartitionKeys": [{"Name": "p", "Type": "string"}],
            "StorageDescriptor": {"Columns": [{"Name": "a", "Type": "int"}], "Location": "s3://b/hive_t"},
        },
    )
    import dataclasses

    from lakebench.dataset.manifest import TableEntry

    manifest = dataclasses.replace(
        loaded["delta"], tables=(TableEntry("t", location=loaded["delta"].tables[0].location),)
    )
    hive = register_dataset(manifest, "glue", {"database": DATABASE}, table_prefix="hive_", if_exists="replace")
    assert hive.status == "failed" and "only Delta or Iceberg" in hive.tables[0].error
    assert aws.get_table(DatabaseName=DATABASE, Name="hive_t")["Table"]["PartitionKeys"]


def test_glue_entries_must_be_on_s3(aws, loaded, monkeypatch):
    from lakebench.catalogs import RegistrationError, glue, register_dataset

    monkeypatch.setattr(glue, "ALLOW_LOCAL_LOCATIONS", False)
    with pytest.raises(RegistrationError, match="must be on S3"):
        register_dataset(loaded["delta"], "glue", {"database": DATABASE})
    glue.check_location("s3a://bucket/t")
    assert glue._glue_location("s3a://bucket/t/metadata/v1.json") == "s3://bucket/t/metadata/v1.json"


def test_one_failing_table_does_not_stop_the_others(aws, loaded, monkeypatch):
    from lakebench.catalogs import glue, register_dataset

    real = glue.delta_schema

    def flaky(location, storage_options):
        if location.endswith("region"):
            raise OSError("boom")
        return real(location, storage_options)

    monkeypatch.setattr(glue, "delta_schema", flaky)
    result = register_dataset(loaded["delta"], "glue", {"database": DATABASE})
    assert result.status == "failed"
    assert {t.name: t.status for t in result.tables} == {"region": "failed", "nation": "created"}
    # A rerun with skip completes the dataset.
    monkeypatch.setattr(glue, "delta_schema", real)
    rerun = register_dataset(loaded["delta"], "glue", {"database": DATABASE}, if_exists="skip")
    assert {t.name: t.status for t in rerun.tables} == {"region": "created", "nation": "skipped"}


def test_missing_database_without_create_namespace(aws, loaded):
    from lakebench.catalogs import RegistrationError, register_dataset

    with pytest.raises(RegistrationError, match="does not exist"):
        register_dataset(loaded["delta"], "glue", {"database": DATABASE}, create_namespace=False)


@pytest.mark.parametrize(
    "kwargs, message",
    [
        ({"provider": "hive_metastore"}, "unimplemented"),
        ({"namespace": {"database": "Upper"}}, "lower case"),
        ({"namespace": {"catalog": "x"}}, "database"),
        ({"if_exists": "overwrite"}, "if_exists"),
        ({"table_prefix": "Bad-"}, "table_prefix"),
        ({"options": {"bogus": 1}}, "Unknown Glue option"),
    ],
)
def test_invalid_requests(aws, loaded, kwargs, message):
    from lakebench.catalogs import RegistrationError, register_dataset

    arguments = {"provider": "glue", "namespace": {"database": DATABASE}, **kwargs}
    with pytest.raises(RegistrationError, match=message):
        register_dataset(loaded["delta"], arguments.pop("provider"), arguments.pop("namespace"), **arguments)


def test_parquet_and_iceberg_without_metadata_are_refused(loaded):
    import dataclasses

    from lakebench.catalogs import RegistrationError, dataset_tables

    with pytest.raises(RegistrationError, match="parquet"):
        dataset_tables(dataclasses.replace(loaded["delta"], format="parquet"))
    with pytest.raises(RegistrationError, match="metadata location"):
        dataset_tables(dataclasses.replace(loaded["iceberg"], extensions={}))


def test_hive_types_cover_nested_and_timestamp_ntz():
    from lakebench.catalogs._schema import hive_type

    assert hive_type("timestamp_ntz") == "timestamp"
    assert hive_type({"type": "array", "elementType": "long", "containsNull": True}) == "array<bigint>"
    assert (
        hive_type(
            {
                "type": "struct",
                "fields": [
                    {"name": "a", "type": "short", "nullable": True, "metadata": {}},
                    {"name": "m", "type": {"type": "map", "keyType": "string", "valueType": "double"}},
                ],
            }
        )
        == "struct<a:smallint,m:map<string,double>>"
    )
    with pytest.raises(ValueError):
        hive_type("variant")


# Dataset jobs with a `register` section.


def _job(**sections):
    return {"schema": "lakebench.job/1", **sections}


def test_load_verify_register_job(aws, tmp_path):
    from lakebench_api.runner import run_job

    _region_nation(tmp_path / "raw")
    events = []
    job = _job(
        load={"benchmark_id": "tpch", "source": str(tmp_path / "raw"), "target": str(tmp_path / "ice"),
              "loader_id": "pyiceberg", "tables": ["region", "nation"]},
        verify={},
        register={"provider": "glue", "namespace": {"database": DATABASE}},
    )  # fmt: skip
    result = run_job(job, observer=events.append)
    assert result["outcome"] == "completed", result.get("error")
    assert result["registration"]["status"] == "completed"
    assert {t["catalog_name"] for t in result["registration"]["tables"]} == {
        f"{DATABASE}.region",
        f"{DATABASE}.nation",
    }
    phases = [(e.phase, e.payload["status"]) for e in events]
    assert phases[-2:] == [("register", "started"), ("register", "completed")]


def test_register_only_job_reads_the_manifest(aws, tmp_path):
    from lakebench_api.runner import run_job

    _region_nation(tmp_path / "raw")
    load = {"benchmark_id": "tpch", "source": str(tmp_path / "raw"), "target": str(tmp_path / "delta"),
            "tables": ["region", "nation"]}  # fmt: skip
    assert run_job(_job(load=load))["outcome"] == "completed"
    result = run_job(
        _job(register={"provider": "glue", "namespace": {"database": DATABASE}, "location": str(tmp_path / "delta")})
    )
    assert result["outcome"] == "completed" and result["kind"] == "dataset"
    assert [t["status"] for t in result["registration"]["tables"]] == ["created", "created"]


def test_register_is_skipped_when_verification_fails(aws, tmp_path):
    from lakebench_api.runner import run_job

    _region_nation(tmp_path / "raw")
    load = {"benchmark_id": "tpch", "source": str(tmp_path / "raw"), "target": str(tmp_path / "delta"),
            "tables": ["region", "nation"]}  # fmt: skip
    run_job(_job(load=load))
    # Verify at the wrong scale: the row-count check fails, so nothing is registered.
    job = _job(
        verify={"benchmark_id": "tpch", "location": str(tmp_path / "delta"), "format": "delta", "scale": 10,
                "levels": ["row_count"]},
        register={"provider": "glue", "namespace": {"database": DATABASE}, "location": str(tmp_path / "delta")},
    )  # fmt: skip
    result = run_job(job)
    assert result["outcome"] == "completed_with_failures"
    assert result["registration"]["status"] == "skipped" and "not registered" in result["warning"]
    assert aws.get_databases()["DatabaseList"] == []


def test_failed_registration_fails_the_job(aws, tmp_path):
    from lakebench_api.runner import run_job

    _region_nation(tmp_path / "raw")
    load = {"benchmark_id": "tpch", "source": str(tmp_path / "raw"), "target": str(tmp_path / "delta"),
            "tables": ["region"]}  # fmt: skip
    register = {"provider": "glue", "namespace": {"database": DATABASE}}
    assert run_job(_job(load=load, register=register))["outcome"] == "completed"
    load["options"] = {"mode": "overwrite"}
    result = run_job(_job(load=load, register=register))
    assert result["outcome"] == "failed" and result["failed_stage"] == "register"
    assert "already exists" in result["error"]


@pytest.mark.parametrize(
    "sections, message",
    [
        ({"register": {"provider": "glue", "namespace": {"database": "d"}}}, "register.location"),
        ({"register": {"provider": "unity", "namespace": {"database": "d"}, "location": "/x"}}, "register.provider"),
        ({"register": {"provider": "glue", "namespace": {"database": "D"}, "location": "/x"}}, "lower case"),
        ({"register": {"provider": "glue", "namespace": {"database": "d"}, "location": "/x", "bogus": 1}}, "Unknown register"),
        ({"register": {"provider": "glue", "namespace": {"database": "d"}, "location": "/x", "if_exists": "x"}}, "if_exists"),
        (
            {"load": {"benchmark_id": "tpch", "source": "/r", "target": "/t"},
             "register": {"provider": "glue", "namespace": {"database": "d"}, "location": "/t"}},
            "do not set",
        ),
        (
            {"load": {"benchmark_id": "tpch", "source": "/r", "target": "/t"}, "verify": {"tables": ["region"]},
             "register": {"provider": "glue", "namespace": {"database": "d"}}},
            "does not check",
        ),
        (
            {"verify": {"benchmark_id": "tpch", "location": "/a", "format": "delta"},
             "register": {"provider": "glue", "namespace": {"database": "d"}, "location": "/b"}},
            "same dataset",
        ),
        (
            {"verify": {"benchmark_id": "tpch", "location": "/a", "format": "parquet"},
             "register": {"provider": "glue", "namespace": {"database": "d"}, "location": "/a"}},
            "verify.format",
        ),
        (
            {"datagen": {"generator_id": "tpch_tpcgen", "scale_factor": 1, "target": "/r"},
             "register": {"provider": "glue", "namespace": {"database": "d"}}},
            "add 'load'",
        ),
    ],
)  # fmt: skip
def test_invalid_register_sections(sections, message):
    from lakebench_api.dataset_jobs import DatasetJobError, validate_dataset_job

    with pytest.raises(DatasetJobError, match=message):
        validate_dataset_job(_job(**sections))


def test_job_rejects_local_targets_for_glue(monkeypatch):
    from lakebench.catalogs import glue
    from lakebench_api.dataset_jobs import DatasetJobError, validate_dataset_job

    monkeypatch.setattr(glue, "ALLOW_LOCAL_LOCATIONS", False)
    job = _job(
        load={"benchmark_id": "tpch", "source": "/r", "target": "/work/delta"},
        register={"provider": "glue", "namespace": {"database": "d"}},
    )
    with pytest.raises(DatasetJobError, match="must be on S3"):
        validate_dataset_job(job)
    job["load"]["target"] = "s3://bucket/delta"
    validate_dataset_job(job)


def test_register_only_refuses_a_verify_of_another_format(aws, tmp_path):
    from lakebench_api.runner import run_job

    _region_nation(tmp_path / "raw")
    load = {"benchmark_id": "tpch", "source": str(tmp_path / "raw"), "target": str(tmp_path / "ice"),
            "loader_id": "pyiceberg", "tables": ["region", "nation"]}  # fmt: skip
    run_job(_job(load=load))
    job = _job(
        verify={"benchmark_id": "tpch", "location": str(tmp_path / "ice"), "format": "delta",
                "levels": ["completeness"]},
        register={"provider": "glue", "namespace": {"database": DATABASE}, "location": str(tmp_path / "ice")},
    )  # fmt: skip
    result = run_job(job)
    if result.get("registration", {}).get("status") == "skipped":
        # The Delta checks did not pass on Iceberg data: nothing registered either way.
        assert result["outcome"] == "completed_with_failures"
    else:
        assert result["outcome"] == "failed" and "checked tpch delta" in result["error"]
    assert aws.get_databases()["DatabaseList"] == []


def test_register_secrets_are_scrubbed(aws, tmp_path, monkeypatch):
    from lakebench_api.runner import main

    _region_nation(tmp_path / "raw")
    job = _job(
        load={"benchmark_id": "tpch", "source": str(tmp_path / "raw"), "target": str(tmp_path / "delta"),
              "tables": ["region"]},
        register={"provider": "glue", "namespace": {"database": DATABASE},
                  "options": {"aws_secret_access_key": {"$env": "LB_GLUE_SECRET"}, "aws_access_key_id": "testing",
                              "region": "us-east-1"}},
    )  # fmt: skip
    (tmp_path / "job.json").write_text(json.dumps(job))
    monkeypatch.setenv("LB_GLUE_SECRET", "GLUE-SECRET-987")
    code = main(["--job", str(tmp_path / "job.json"), "--result", str(tmp_path / "result.json")])
    text = (tmp_path / "result.json").read_text()
    assert code == 0, text
    assert "GLUE-SECRET-987" not in text
    assert json.loads(text)["registration"]["status"] == "completed"
