"""Loaders against S3-compatible object storage (any S3-compatible server in Docker). Skipped unless configured.

    docker run -d --name lakebench-s3 -p 19000:9090 adobe/s3mock   # any S3-compatible server works
    LAKEBENCH_S3_ENDPOINT=http://localhost:19000 LAKEBENCH_S3_KEY=lakebench \\
      LAKEBENCH_S3_SECRET=lakebench-secret uv run --extra delta pytest tests/integration/test_loaders_s3_live.py -v
"""

import os
import sys
import uuid

import pytest

ENDPOINT = os.environ.get("LAKEBENCH_S3_ENDPOINT")
pytestmark = [
    pytest.mark.skipif(sys.version_info < (3, 10), reason="deltalake requires Python 3.10+"),
    pytest.mark.skipif(not ENDPOINT, reason="LAKEBENCH_S3_ENDPOINT is not set"),
]


@pytest.fixture()
def s3():
    import pyarrow.fs as pafs

    options = {
        "aws_access_key_id": os.environ["LAKEBENCH_S3_KEY"],
        "aws_secret_access_key": os.environ["LAKEBENCH_S3_SECRET"],
        "aws_region": "us-east-1",
        "aws_endpoint_url": ENDPOINT,
        "aws_allow_http": "true",
    }
    bucket = f"lakebench-it-{uuid.uuid4().hex[:8]}"
    from urllib.parse import urlparse

    endpoint = urlparse(ENDPOINT)
    fs = pafs.S3FileSystem(
        access_key=options["aws_access_key_id"],
        secret_key=options["aws_secret_access_key"],
        region="us-east-1",
        endpoint_override=endpoint.netloc,
        scheme=endpoint.scheme,
        allow_bucket_creation=True,
        allow_bucket_deletion=True,
    )
    fs.create_dir(bucket)
    yield bucket, options, fs
    fs.delete_dir(bucket)


def _raw_tpch(fs, root):
    import pyarrow as pa
    import pyarrow.parquet as pq

    region = pa.table({"r_regionkey": pa.array(range(5), pa.int32()), "r_name": pa.array(list("abcde"))})
    nation = pa.table({"n_nationkey": pa.array(range(25), pa.int32()), "n_regionkey": pa.array([0] * 25, pa.int32())})
    for name, table in (("region", region), ("nation", nation)):
        fs.create_dir(f"{root}/{name}")
        with fs.open_output_stream(f"{root}/{name}/part-0.parquet") as out:
            pq.write_table(table, out)


def test_local_to_s3_and_s3_to_s3(tmp_path, s3):
    import deltalake
    import pyarrow.fs as pafs

    from lakebench.loaders import load_dataset

    bucket, options, fs = s3
    # Local source -> S3 Delta.
    _raw_tpch(pafs.LocalFileSystem(), str(tmp_path / "raw"))
    manifest = load_dataset(
        "tpch", str(tmp_path / "raw"), f"s3://{bucket}/delta_a", tables=["region", "nation"],
        target_storage_options=options,
    )  # fmt: skip
    assert {t.name: t.row_count for t in manifest.tables} == {"nation": 25, "region": 5}
    assert manifest.tables[0].location.startswith(f"s3://{bucket}/delta_a/")
    delta_options = {**options, "AWS_S3_ALLOW_UNSAFE_RENAME": "true"}
    assert (
        deltalake.DeltaTable(f"s3://{bucket}/delta_a/nation", storage_options=delta_options).to_pyarrow_table().num_rows
        == 25
    )

    # S3 source -> S3 Delta (reading through pyarrow.fs with the same options).
    _raw_tpch(fs, f"{bucket}/raw")
    manifest = load_dataset(
        "tpch", f"s3://{bucket}/raw", f"s3://{bucket}/delta_b", tables=["region"],
        source_storage_options=options, target_storage_options=options,
    )  # fmt: skip
    assert manifest.tables[0].row_count == 5
    table = deltalake.DeltaTable(f"s3://{bucket}/delta_b/region", storage_options=delta_options)
    assert sorted(table.to_pyarrow_table().column("r_name").to_pylist()) == list("abcde")


def test_verify_parquet_and_delta_on_s3(tmp_path, s3):
    import lakebench_api as lb
    from lakebench.loaders import load_dataset

    bucket, options, fs = s3
    _raw_tpch(fs, f"{bucket}/raw")
    # The fixture's tables have only a few canonical columns, so schema is checked in unit tests.
    levels = ["completeness", "row_count"]
    parquet = lb.verify_dataset(
        "tpch", f"s3://{bucket}/raw", scale=1, tables=["region", "nation"], levels=levels, storage_options=options
    )
    assert parquet["status"] == "passed", parquet
    load_dataset(
        "tpch", f"s3://{bucket}/raw", f"s3://{bucket}/delta", tables=["region", "nation"],
        source_storage_options=options, target_storage_options=options,
    )  # fmt: skip
    delta = lb.verify_dataset(
        "tpch", f"s3://{bucket}/delta", format="delta", scale=1, tables=["region", "nation"],
        levels=levels, storage_options=options,
    )  # fmt: skip
    assert delta["status"] == "passed", delta
    missing = lb.verify_dataset(
        "tpch", f"s3://{bucket}/nothing", format="delta", tables=["region"], storage_options=options
    )
    assert missing["status"] == "failed"


def test_iceberg_on_s3(tmp_path, s3):
    pytest.importorskip("pyiceberg")
    import pyarrow.fs as pafs

    import lakebench_api as lb
    from lakebench.loaders import load_dataset

    bucket, options, fs = s3
    _raw_tpch(pafs.LocalFileSystem(), str(tmp_path / "raw"))
    manifest = load_dataset(
        "tpch", str(tmp_path / "raw"), f"s3://{bucket}/ice", loader="pyiceberg", tables=["region", "nation"],
        target_storage_options=options,
    )  # fmt: skip
    locations = manifest.extensions["lakebench.load"]["iceberg_metadata_locations"]
    assert locations["nation"].startswith(f"s3://{bucket}/ice/nation/metadata/")
    from pyiceberg.table import StaticTable

    from lakebench.loaders.iceberg import pyiceberg_properties

    table = StaticTable.from_metadata(
        locations["nation"], properties=pyiceberg_properties(locations["nation"], options)
    )
    assert table.scan().to_arrow().num_rows == 25
    verified = lb.verify_dataset(
        "tpch", f"s3://{bucket}/ice", format="iceberg", scale=1, tables=["region", "nation"],
        levels=["completeness", "row_count"], storage_options=options,
    )  # fmt: skip
    assert verified["status"] == "passed", verified


def test_embedded_engines_query_spark_style_delta_on_s3(tmp_path, s3):
    pytest.importorskip("duckdb")
    pytest.importorskip("datafusion")
    import deltalake
    import pyarrow as pa

    from lakebench.engines import DataFusion, DuckDB

    bucket, options, fs = s3
    opts = {**options, "AWS_S3_ALLOW_UNSAFE_RENAME": "true"}
    deltalake.write_deltalake(
        f"s3://{bucket}/t/region", pa.table({"R_REGIONKEY": pa.array(range(5), pa.int32()), "R_NAME": pa.array(list("abcde"))}),
        storage_options=opts,
    )  # fmt: skip
    datafusion_engine = DataFusion(schema_or_working_directory_uri=f"s3://{bucket}/t", storage_options=options)
    datafusion_engine.register_table("region")
    assert datafusion_engine.ctx.sql("SELECT sum(r_regionkey) AS s FROM region").to_pylist() == [{"s": 10}]
    assert datafusion_engine.table_providers["region"] == "arrow_dataset"
    duckdb_engine = DuckDB(schema_or_working_directory_uri=f"s3://{bucket}/t", storage_options=options)
    duckdb_engine.register_table("region")
    assert duckdb_engine.duckdb.sql("SELECT sum(r_regionkey) FROM region").fetchall() == [(10,)]
