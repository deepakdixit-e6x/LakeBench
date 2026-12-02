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
    from lakebench.engines._object_store import s3fs_options

    assert s3fs_options(
        {"AWS_ACCESS_KEY_ID": "k", "aws_secret_access_key": "s", "aws_session_token": "t", "aws_region": "eu-west-1",
         "aws_endpoint_url": "http://h:9000", "aws_allow_http": "true", "AWS_S3_ALLOW_UNSAFE_RENAME": "true", "anon": False,
         "AWS_PROFILE": "p", "AWS_EC2_METADATA_DISABLED": "true"}
    ) == {"key": "k", "secret": "s", "token": "t", "anon": False, "profile": "p",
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
    try:
        engine = DuckDB(schema_or_working_directory_uri="s3://bucket/tpch", storage_options={"aws_region": "us-east-1"})
    except Exception as error:  # DuckDB's httpfs/aws extensions must be downloadable (environment)
        pytest.skip(f"DuckDB S3 extensions unavailable: {error}")
    assert calls == []  # constructing (and querying) needs no s3fs
    with pytest.raises(ImportError, match="needs the s3fs package"):
        engine.fs
    assert calls == [("s3", {"client_kwargs": {"region_name": "us-east-1"}})]


def test_duckdb_s3_secret_options(monkeypatch):
    from lakebench.engines._object_store import duckdb_s3_secret_sql

    monkeypatch.delenv("AWS_REGION", raising=False)
    monkeypatch.setenv("AWS_DEFAULT_REGION", "ap-south-1")
    sql = duckdb_s3_secret_sql({"aws_access_key_id": "k", "aws_secret_access_key": "s"}, scope="s3://lake/", name="x")
    assert (
        sql == "CREATE OR REPLACE SECRET x (TYPE S3, SCOPE 's3://lake/', KEY_ID 'k', SECRET 's', REGION 'ap-south-1');"
    )
    public = duckdb_s3_secret_sql({"skip_signature": "true", "aws_region": "us-east-1"})
    assert "KEY_ID" not in public and "credential_chain" not in public
    vhost = duckdb_s3_secret_sql({"aws_region": "eu-west-1", "aws_endpoint_url": "https://s3.eu-west-1.amazonaws.com",
                                  "aws_virtual_hosted_style_request": "true"})  # fmt: skip
    assert "URL_STYLE 'vhost', USE_SSL true" in vhost
    assert "USE_SSL false" in duckdb_s3_secret_sql({"aws_endpoint_url": "HTTP://minio:9000"})
    with pytest.raises(ValueError, match="cannot carry a path"):
        duckdb_s3_secret_sql({"aws_endpoint_url": "http://gw:8080/s3"})


def test_s3fs_public_bucket_and_object_store_only_keys():
    from lakebench.engines._object_store import s3fs_options

    assert s3fs_options({"skip_signature": "true", "timeout": "30s", "allow_invalid_certificates": "true"}) == {
        "anon": True
    }
    assert s3fs_options({"anon": "false"}) == {"anon": False}
    assert s3fs_options({"anon": "false", "skip_signature": "true"}) == {"anon": True}


def test_datafusion_reports_unsupported_reader_features_clearly(tmp_path):
    pytest.importorskip("datafusion")
    deltalake = pytest.importorskip("deltalake")
    from lakebench.engines import DataFusion

    deltalake.write_deltalake(str(tmp_path / "region"), pa.table({"r_regionkey": [1]}),
                              configuration={"delta.enableDeletionVectors": "true"})  # fmt: skip
    engine = DataFusion(schema_or_working_directory_uri=str(tmp_path), delta_provider="arrow_dataset")
    with pytest.raises(ValueError, match="deletion vectors"):
        engine.register_table("region")
    # The FFI provider (used for local paths by default) reads such tables.
    engine = DataFusion(schema_or_working_directory_uri=str(tmp_path))
    engine.register_table("region")
    assert engine.ctx.sql("SELECT count(*) AS c FROM region").to_pylist() == [{"c": 1}]


def test_duckdb_s3_secret_sql(monkeypatch):
    from lakebench.engines._object_store import duckdb_s3_secret_sql

    monkeypatch.delenv("AWS_REGION", raising=False)
    monkeypatch.delenv("AWS_DEFAULT_REGION", raising=False)

    keyed = duckdb_s3_secret_sql({"aws_access_key_id": "k'1", "aws_secret_access_key": "s", "aws_session_token": "t",
                                  "aws_region": "us-east-1", "aws_endpoint_url": "http://localhost:9000"})  # fmt: skip
    assert keyed == (
        "CREATE OR REPLACE SECRET lakebench_s3 (TYPE S3, KEY_ID 'k''1', SECRET 's', SESSION_TOKEN 't', "
        "REGION 'us-east-1', ENDPOINT 'localhost:9000', URL_STYLE 'path', USE_SSL false);"
    )
    assert duckdb_s3_secret_sql({"aws_region": "eu-west-1"}) == (
        "CREATE OR REPLACE SECRET lakebench_s3 (TYPE S3, PROVIDER credential_chain, VALIDATION 'none', REGION 'eu-west-1');"
    )


def test_scheme_less_endpoint_follows_allow_http():
    from lakebench.engines._object_store import duckdb_s3_secret_sql, s3_settings, s3fs_options

    plain = {"aws_endpoint_url": "localhost:9000", "aws_allow_http": "true"}
    assert s3_settings(plain)["endpoint"] == "http://localhost:9000"
    assert "ENDPOINT 'localhost:9000', URL_STYLE 'path', USE_SSL false" in duckdb_s3_secret_sql(plain)
    assert s3fs_options(plain)["client_kwargs"]["endpoint_url"] == "http://localhost:9000"
    assert s3_settings({"aws_endpoint_url": "minio:9000"})["endpoint"] == "https://minio:9000"


def test_duckdb_on_s3_builds_without_credentials(monkeypatch, tmp_path):
    pytest.importorskip("duckdb")
    pytest.importorskip("deltalake")
    from lakebench.engines import DuckDB

    for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_PROFILE"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("HOME", str(tmp_path))
    try:
        DuckDB(schema_or_working_directory_uri="s3://public-bucket/tpch", storage_options={"aws_region": "us-east-1"})
    except Exception as error:  # the aws extension must be downloadable; that is environment, not this code
        if "Secret Validation" in str(error):
            raise
        pytest.skip(f"DuckDB aws extension unavailable: {error}")


def test_datafusion_effective_provider_on_s3():
    pytest.importorskip("datafusion")
    from lakebench.engines import DataFusion

    engine = DataFusion(
        schema_or_working_directory_uri="s3a://bucket/tpch", storage_options={"aws_region": "us-east-1"}
    )
    assert engine.table_provider == "arrow_dataset"
    assert engine.configured_table_provider == "delta_table_provider"
    assert engine.extended_engine_metadata["table_provider"] == "arrow_dataset"
    assert engine.provider_settings()["lakebench.table_provider"] == "arrow_dataset"
    assert engine.provider_settings()["lakebench.configured_table_provider"] == "delta_table_provider"


def test_case_clash_leaves_previous_registration(tmp_path):
    pytest.importorskip("datafusion")
    import pyarrow.parquet as pq

    from lakebench.engines import DataFusion

    (tmp_path / "region").mkdir()
    pq.write_table(pa.table({"r_regionkey": [1]}), tmp_path / "region" / "part.parquet")
    engine = DataFusion(schema_or_working_directory_uri=str(tmp_path), table_format="parquet")
    engine.register_table("region")
    pq.write_table(pa.table({"A": [1], "a": [2]}), tmp_path / "region" / "part.parquet")
    with pytest.raises(ValueError, match="differ only by case"):
        engine.register_table("region")
    assert not engine.ctx.table_exist("__lakebench_raw_region")
    # The earlier registration is untouched (the listing table still sees the new file; the
    # point is that the name was not dropped).
    assert engine.ctx.table_exist("region")
    assert engine.table_providers["region"] == "native_parquet"


def test_lowercased_metadata_tracks_reregistration(tmp_path):
    pytest.importorskip("datafusion")
    deltalake = pytest.importorskip("deltalake")
    from lakebench.engines import DataFusion

    deltalake.write_deltalake(str(tmp_path / "region"), pa.table({"R_REGIONKEY": [1]}))
    engine = DataFusion(schema_or_working_directory_uri=str(tmp_path))
    engine.register_table("region")
    assert engine.extended_engine_metadata["column_names_lowercased"] == "region"
    deltalake.write_deltalake(
        str(tmp_path / "region"), pa.table({"r_regionkey": [1]}), mode="overwrite", schema_mode="overwrite"
    )
    engine.register_table("region")
    assert "column_names_lowercased" not in engine.extended_engine_metadata
    assert engine.ctx.sql("SELECT r_regionkey FROM region").to_pylist() == [{"r_regionkey": 1}]
