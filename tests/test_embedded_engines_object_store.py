"""Embedded engines on Spark-written data and S3 working directories (no s3fs needed to query)."""

import sys

import pytest

pytestmark = pytest.mark.skipif(sys.version_info < (3, 10), reason="engine extras require Python 3.10+")
pa = pytest.importorskip("pyarrow")


def _upper_lineitem(path):
    deltalake = pytest.importorskip("deltalake")
    import datetime
    import decimal

    rows = 4
    deltalake.write_deltalake(
        str(path),
        pa.table(
            {
                "L_ORDERKEY": pa.array(range(rows), pa.int64()),
                "L_QUANTITY": pa.array([decimal.Decimal("10.00")] * rows, pa.decimal128(15, 2)),
                "L_EXTENDEDPRICE": pa.array([decimal.Decimal("100.00")] * rows, pa.decimal128(15, 2)),
                "L_DISCOUNT": pa.array([decimal.Decimal("0.06")] * rows, pa.decimal128(15, 2)),
                "L_SHIPDATE": pa.array([datetime.date(1994, 6, 1)] * rows, pa.date32()),
            }
        ),
    )


def test_datafusion_exposes_upper_case_columns_in_lower_case(tmp_path):
    pytest.importorskip("datafusion")
    deltalake = pytest.importorskip("deltalake")
    from lakebench.engines import DataFusion

    _upper_lineitem(tmp_path / "lineitem")
    deltalake.write_deltalake(str(tmp_path / "nation"), pa.table({"n_nationkey": pa.array([1, 2], pa.int32())}))
    engine = DataFusion(schema_or_working_directory_uri=str(tmp_path))
    engine.register_table("lineitem")
    engine.register_table("nation")
    assert engine.ctx.sql("SELECT count(*) AS c, sum(l_orderkey) AS s FROM lineitem").to_pylist() == [{"c": 4, "s": 6}]
    assert engine.lowercased_tables == {"lineitem"}
    assert engine.extended_engine_metadata["column_names_lowercased"] == "lineitem"
    # Lower-case tables are registered directly, as before (no internal raw table left).
    assert not engine.ctx.table_exist("__lakebench_raw_nation")
    engine.register_table("lineitem")  # re-registration works
    assert engine.ctx.sql("SELECT count(*) AS c FROM lineitem").to_pylist() == [{"c": 4}]


def test_canonical_tpch_query_runs_on_spark_style_columns(tmp_path):
    pytest.importorskip("datafusion")
    import lakebench_api as lb
    from lakebench.engines import DataFusion

    _upper_lineitem(tmp_path / "lineitem")
    engine = DataFusion(schema_or_working_directory_uri=str(tmp_path))
    engine.register_table("lineitem")
    q6 = lb.describe_queries("tpch", scale=1000, engine_id="datafusion", queries=["q6"]).queries[0].rendered_sql
    # Before the fix this failed with "No field named l_shipdate"; the canonical text now resolves.
    rows = engine.ctx.sql(q6).to_pylist()
    assert len(rows) == 1 and list(rows[0]) == ["revenue"]


def test_columns_differing_only_by_case_are_refused(tmp_path):
    pytest.importorskip("datafusion")
    import pyarrow.parquet as pq

    from lakebench.engines import DataFusion

    # Delta itself refuses such columns; plain Parquet can carry them.
    (tmp_path / "region").mkdir()
    pq.write_table(pa.table({"A": [1], "a": [2]}), tmp_path / "region" / "part.parquet")
    engine = DataFusion(schema_or_working_directory_uri=str(tmp_path), table_format="parquet")
    with pytest.raises(ValueError, match="differ only by case"):
        engine.register_table("region")


def test_s3fs_options_mapping():
    from lakebench.engines.base import s3fs_options

    assert s3fs_options(
        {"AWS_ACCESS_KEY_ID": "k", "aws_secret_access_key": "s", "aws_session_token": "t", "aws_region": "eu-west-1",
         "aws_endpoint_url": "http://h:9000", "aws_allow_http": "true", "AWS_S3_ALLOW_UNSAFE_RENAME": "true", "anon": False}
    ) == {"key": "k", "secret": "s", "token": "t", "anon": False,
          "client_kwargs": {"region_name": "eu-west-1", "endpoint_url": "http://h:9000"}}  # fmt: skip


def test_object_store_filesystem_is_created_only_when_used(monkeypatch):
    pytest.importorskip("duckdb")
    pytest.importorskip("deltalake")
    import fsspec

    from lakebench.engines import DuckDB

    calls = []

    def missing(protocol, **kwargs):
        calls.append((protocol, kwargs))
        raise ImportError("No module named 's3fs'")

    monkeypatch.setattr(fsspec, "filesystem", missing)
    engine = DuckDB(schema_or_working_directory_uri="s3://bucket/tpch", storage_options={"aws_region": "us-east-1"})
    assert calls == []  # constructing (and querying) needs no s3fs
    with pytest.raises(ImportError, match="needs the s3fs package"):
        engine.fs
    assert calls == [("s3", {"client_kwargs": {"region_name": "us-east-1"}})]


def test_duckdb_s3_secret_sql():
    from lakebench.engines.duckdb import duckdb_s3_secret_sql

    keyed = duckdb_s3_secret_sql({"aws_access_key_id": "k'1", "aws_secret_access_key": "s", "aws_session_token": "t",
                                  "aws_region": "us-east-1", "aws_endpoint_url": "http://localhost:9000"})  # fmt: skip
    assert keyed == (
        "CREATE OR REPLACE SECRET lakebench_s3 (TYPE S3, KEY_ID 'k''1', SECRET 's', SESSION_TOKEN 't', "
        "REGION 'us-east-1', ENDPOINT 'localhost:9000', URL_STYLE 'path', USE_SSL false);"
    )
    assert duckdb_s3_secret_sql({"aws_region": "eu-west-1"}) == (
        "CREATE OR REPLACE SECRET lakebench_s3 (TYPE S3, PROVIDER credential_chain, REGION 'eu-west-1');"
    )
