"""Engine-independent loaders (ADR-0004): table sources, Delta writes, manifests, row checks."""

import json
import sys

import pytest

pytestmark = pytest.mark.skipif(sys.version_info < (3, 10), reason="deltalake requires Python 3.10+")
pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")
deltalake = pytest.importorskip("deltalake")


def _write(path, table):
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)


def _tpch_region_nation(root):
    region = pa.table(
        {
            "r_regionkey": pa.array(range(5), pa.int32()),
            "r_name": pa.array([f"R{i}" for i in range(5)], pa.string()),
            "r_comment": pa.array(["c"] * 5, pa.string()),
        }
    )
    nation = pa.table(
        {
            "n_nationkey": pa.array(range(25), pa.int32()),
            "n_name": pa.array([f"N{i}" for i in range(25)], pa.string()),
            "n_regionkey": pa.array([i % 5 for i in range(25)], pa.int32()),
            "n_comment": pa.array(["c"] * 25, pa.string()),
        }
    )
    _write(root / "region" / "region.1.parquet", region.slice(0, 2))
    _write(root / "region" / "sub" / "region.2.parquet", region.slice(2))
    (root / "region" / "_SUCCESS").write_text("")
    (root / "region" / ".hidden.parquet").write_bytes(b"not parquet")
    _write(root / "nation" / "nation.parquet", nation)
    return region, nation


def _read_delta(uri):
    return deltalake.DeltaTable(str(uri)).to_pyarrow_table()


def test_tpch_tables_load_to_delta_with_manifest(tmp_path):
    from lakebench.loaders import LOAD_EXTENSION, load_dataset

    region, nation = _tpch_region_nation(tmp_path / "raw")
    manifest = load_dataset(
        "tpch", str(tmp_path / "raw"), str(tmp_path / "delta"), tables=["region", "nation"], scale=1
    )
    assert manifest.format == "delta" and manifest.benchmark_id == "tpch" and manifest.generation_scale == 1
    rows = {table.name: table.row_count for table in manifest.tables}
    assert rows == {"nation": 25, "region": 5}
    assert all(table.row_count_source == "load_write" for table in manifest.tables)
    assert _read_delta(tmp_path / "delta" / "region").sort_by("r_regionkey").equals(region)
    assert _read_delta(tmp_path / "delta" / "nation").num_rows == 25
    load = manifest.extensions[LOAD_EXTENSION]
    assert load["loader"]["id"] == "delta_rs" and load["loader"]["version"] == deltalake.__version__
    assert load["derived_from"] is None and load["row_counts_checked"] is True
    # The manifest serializes deterministically and reads back.
    from lakebench.dataset.manifest import DatasetManifest

    assert DatasetManifest.from_json(manifest.to_json()).manifest_id == manifest.manifest_id


def test_existing_table_is_refused_unless_overwrite(tmp_path):
    from lakebench.loaders import LoadError, load_dataset

    _tpch_region_nation(tmp_path / "raw")
    args = ("tpch", str(tmp_path / "raw"), str(tmp_path / "delta"))
    load_dataset(*args, tables=["region"])
    with pytest.raises(LoadError, match="region"):
        load_dataset(*args, tables=["region"])
    manifest = load_dataset(*args, tables=["region"], options={"mode": "overwrite"})
    assert manifest.tables[0].row_count == 5
    assert _read_delta(tmp_path / "delta" / "region").num_rows == 5


def test_row_count_mismatch_fails_before_commit(tmp_path):
    from lakebench.loaders import LoadError, load_dataset

    _write(
        tmp_path / "raw" / "region" / "r.parquet",
        pa.table({"r_regionkey": pa.array([1, 2], pa.int32())}),
    )
    with pytest.raises(LoadError, match="read 2 rows, expected 5.*Nothing was committed"):
        load_dataset("tpch", str(tmp_path / "raw"), str(tmp_path / "d1"), tables=["region"])
    # Nothing was committed, so a retry with the default mode is not refused.
    assert not (tmp_path / "d1" / "region" / "_delta_log").exists()
    manifest = load_dataset(
        "tpch", str(tmp_path / "raw"), str(tmp_path / "d1"), tables=["region"], check_row_counts=False
    )
    assert manifest.tables[0].row_count == 2
    assert manifest.extensions["lakebench.load"]["row_counts_checked"] is False


def test_overwrite_replaces_schema_and_partitioning(tmp_path):
    from lakebench.loaders import load_dataset

    _tpch_region_nation(tmp_path / "raw")
    args = ("tpch", str(tmp_path / "raw"), str(tmp_path / "delta"))
    load_dataset(*args, tables=["nation"])
    load_dataset(*args, tables=["nation"], options={"mode": "overwrite", "partition_by": {"nation": ["n_regionkey"]}})
    table = deltalake.DeltaTable(str(tmp_path / "delta" / "nation"))
    assert table.metadata().partition_columns == ["n_regionkey"] and table.to_pyarrow_table().num_rows == 25
    # A changed schema (as after a transform fix) also replaces the table.
    (tmp_path / "raw" / "nation" / "nation.parquet").unlink()
    _write(
        tmp_path / "raw" / "nation" / "nation.parquet",
        pa.table({"n_nationkey": pa.array(range(25), pa.int64()), "n_name": pa.array(["x"] * 25)}),
    )
    load_dataset(*args, tables=["nation"], options={"mode": "overwrite"})
    replaced = deltalake.DeltaTable(str(tmp_path / "delta" / "nation"))
    assert replaced.metadata().partition_columns == []
    assert replaced.to_pyarrow_table().column_names == ["n_nationkey", "n_name"]


def test_sources_reject_missing_mixed_and_unknown_input(tmp_path):
    from lakebench.loaders import SourceError, benchmark_table_sources

    with pytest.raises(SourceError, match="no Parquet files"):
        benchmark_table_sources("tpch", str(tmp_path), tables=["region"])
    _write(tmp_path / "region" / "a.parquet", pa.table({"x": pa.array([1], pa.int32())}))
    _write(tmp_path / "region" / "b.parquet", pa.table({"x": pa.array([1], pa.int64())}))
    with pytest.raises(SourceError, match="different schema"):
        benchmark_table_sources("tpch", str(tmp_path), tables=["region"])
    with pytest.raises(ValueError, match="unknown: nope"):
        benchmark_table_sources("tpch", str(tmp_path), tables=["nope"])
    with pytest.raises(ValueError, match="Parquet input only"):
        benchmark_table_sources("tpch", str(tmp_path), tables=["region"], source_format="native")
    with pytest.raises(ValueError, match="Unknown benchmark"):
        benchmark_table_sources("nope", str(tmp_path))


def test_view_types_are_normalized(tmp_path):
    from lakebench.loaders import load_dataset

    table = pa.table({"r_regionkey": pa.array(range(5), pa.int32()), "r_name": pa.array(["a"] * 5, pa.string_view())})
    _write(tmp_path / "raw" / "region" / "r.parquet", table)
    load_dataset("tpch", str(tmp_path / "raw"), str(tmp_path / "delta"), tables=["region"])
    assert _read_delta(tmp_path / "delta" / "region").schema.field("r_name").type in (pa.string(), pa.large_string())


def _clickbench_parts(root):
    def part(start, titles):
        n = len(titles)
        return pa.table(
            {
                "WatchID": pa.array(range(start, start + n), pa.int64()),
                "Title": pa.array(titles, pa.binary()),
                "EventTime": pa.array([1373846400 + i for i in range(n)], pa.int64()),
                "EventDate": pa.array([15900 + i for i in range(n)], pa.uint16()),
                "ClientEventTime": pa.array([0] * n, pa.int64()),
                "URL": pa.array([b"http://x"] * n, pa.binary()),
            }
        )

    _write(root / "hits" / "hits_0.parquet", part(0, [b"ok", None, "caf\u00e9".encode()]))
    _write(root / "hits" / "hits_1.parquet", part(3, [b"bad\xff\xfe", b"fine"]))


def test_clickbench_types_are_fixed_once(tmp_path):
    import datetime

    from lakebench.loaders import load_dataset

    _clickbench_parts(tmp_path / "raw")
    manifest = load_dataset("clickbench", str(tmp_path / "raw"), str(tmp_path / "delta"), check_row_counts=False)
    hits = _read_delta(tmp_path / "delta" / "hits").sort_by("WatchID")
    schema = hits.schema
    assert schema.field("Title").type in (pa.string(), pa.large_string())
    assert schema.field("EventDate").type == pa.date32()
    assert pa.types.is_timestamp(schema.field("EventTime").type)
    assert schema.field("EventTime").type.tz in ("UTC", "+00:00")
    rows = hits.to_pylist()
    assert rows[0]["EventDate"] == datetime.date(1970, 1, 1) + datetime.timedelta(days=15900)
    assert rows[0]["EventTime"] == datetime.datetime(2013, 7, 15, tzinfo=datetime.timezone.utc)
    assert [r["Title"] for r in rows] == ["ok", None, "caf\u00e9", "bad\ufffd\ufffd", "fine"]
    load = manifest.extensions["lakebench.load"]
    assert load["replaced_invalid_utf8"] == {"hits": {"Title": 1}}
    assert any("EventDate" in step for step in load["transforms"]["hits"])


def test_clickbench_binary_view_columns_get_utf8_replacement(tmp_path):
    from lakebench.loaders import load_dataset

    table = pa.table(
        {
            "WatchID": pa.array([1, 2], pa.int64()),
            "Title": pa.array([b"ok", b"bad\xff"], pa.binary_view()),
            "EventDate": pa.array([1, 2], pa.uint16()),
        }
    )
    _write(tmp_path / "raw" / "hits" / "h.parquet", table)
    manifest = load_dataset("clickbench", str(tmp_path / "raw"), str(tmp_path / "delta"), check_row_counts=False)
    titles = sorted(_read_delta(tmp_path / "delta" / "hits").column("Title").to_pylist())
    assert titles == ["bad\ufffd", "ok"]
    assert manifest.extensions["lakebench.load"]["replaced_invalid_utf8"] == {"hits": {"Title": 1}}


def test_clickbench_expected_rows_apply_without_a_scale(tmp_path):
    from lakebench.loaders import LoadError, load_dataset

    _clickbench_parts(tmp_path / "raw")
    with pytest.raises(LoadError, match="expected 99997497"):
        load_dataset("clickbench", str(tmp_path / "raw"), str(tmp_path / "delta"))


def _dbolympics_table(root):
    from lakebench.datagen.dbolympics import PERIODS, _arrow_type
    from lakebench.dataset._resources import dbolympics_schema

    table = next(
        t
        for t in dbolympics_schema()["tables"]
        if "rows" not in t and all(c["type"]["name"] in ("bigint", "integer", "varchar") for c in t["columns"])
    )
    schema = pa.schema([pa.field(c["name"], _arrow_type(c["type"]), nullable=c["nullable"]) for c in table["columns"]])
    for index, period in enumerate(PERIODS):
        data = {f.name: pa.array([index] if pa.types.is_integer(f.type) else [period], f.type) for f in schema}
        _write(root / table["name"] / f"{period}.parquet", pa.table(data, schema=schema))
    return table["name"], schema


def test_dbolympics_periods_become_one_table(tmp_path):
    from lakebench.datagen.dbolympics import PERIODS
    from lakebench.loaders import SourceError, load_dataset

    name, schema = _dbolympics_table(tmp_path / "raw")
    manifest = load_dataset(
        "dbolympics", str(tmp_path / "raw"), str(tmp_path / "delta"), tables=[name], check_row_counts=False
    )
    entry = manifest.tables[0]
    assert entry.row_count == len(PERIODS) and entry.periods == tuple(PERIODS)
    assert _read_delta(tmp_path / "delta" / name).num_rows == len(PERIODS)

    (tmp_path / "raw" / name / f"{PERIODS[-1]}.parquet").unlink()
    with pytest.raises(SourceError, match="incomplete snapshot"):
        load_dataset("dbolympics", str(tmp_path / "raw"), str(tmp_path / "d2"), tables=[name])


def test_source_manifest_supplies_identity_and_lineage(tmp_path):
    from lakebench.dataset.manifest import DatasetManifest, GeneratorInfo
    from lakebench.loaders import load_dataset

    _tpch_region_nation(tmp_path / "raw")
    raw = DatasetManifest(
        benchmark_id="tpch",
        benchmark_version="3.0.1",
        generation_scale=1,
        schema_hash="abc",
        format="parquet",
        generator=GeneratorInfo(name="tpcgen-cli", version="0.1.0"),
        location=str(tmp_path / "raw"),
    )
    manifest = load_dataset(
        "tpch", str(tmp_path / "raw"), str(tmp_path / "delta"), tables=["region"], source_manifest=raw
    )
    assert manifest.generation_scale == 1 and manifest.generator == raw.generator
    assert manifest.schema_hash == "abc"
    assert manifest.extensions["lakebench.load"]["derived_from"] == raw.manifest_id
    assert manifest.manifest_id != raw.manifest_id  # format is identity
    with pytest.raises(ValueError, match="scale differs"):
        load_dataset("tpch", str(tmp_path / "raw"), str(tmp_path / "x"), scale=10, source_manifest=raw)
    with pytest.raises(ValueError, match="different benchmark"):
        load_dataset("tpcds", str(tmp_path / "raw"), str(tmp_path / "x"), source_manifest=raw)


def test_loader_options(tmp_path):
    from lakebench.loaders import DeltaLoader, load_dataset

    with pytest.raises(ValueError, match="Unknown Delta loader option"):
        DeltaLoader(bogus=1)
    with pytest.raises(ValueError, match="mode"):
        DeltaLoader(mode="append")
    with pytest.raises(ValueError, match="compression"):
        DeltaLoader(compression="zstd(1)")
    with pytest.raises(ValueError, match="between 0 and 9"):
        DeltaLoader(compression="GZIP", compression_level=15)
    with pytest.raises(ValueError, match="between 1 and 22"):
        DeltaLoader(compression="ZSTD", compression_level=0)
    with pytest.raises(ValueError, match="takes no compression_level"):
        DeltaLoader(compression="SNAPPY", compression_level=5)
    DeltaLoader(compression="BROTLI", compression_level=11)
    _tpch_region_nation(tmp_path / "raw0")
    with pytest.raises(ValueError, match="unknown tpch table.*line_item"):
        load_dataset(
            "tpch", str(tmp_path / "raw0"), str(tmp_path / "x"), options={"partition_by": {"line_item": ["a"]}}
        )
    _tpch_region_nation(tmp_path / "raw")
    options = {
        "compression": "SNAPPY",
        "max_row_group_size": 2,
        "partition_by": {"nation": ["n_regionkey"]},
        "configuration": {"delta.appendOnly": "true"},
        "batch_rows": 7,
    }
    manifest = load_dataset("tpch", str(tmp_path / "raw"), str(tmp_path / "delta"), tables=["nation"], options=options)
    table = deltalake.DeltaTable(str(tmp_path / "delta" / "nation"))
    assert table.metadata().partition_columns == ["n_regionkey"]
    assert table.metadata().configuration.get("delta.appendOnly") == "true"
    assert json.loads(manifest.to_json())["extensions"]["lakebench.load"]["loader"]["options"] == options


def test_storage_helpers(tmp_path):
    from lakebench.loaders import storage

    assert storage.scheme("/a/b") == "" and storage.scheme("s3://b/k") == "s3" and storage.scheme("C:\\x") == ""
    assert storage.join("s3://bucket/root/", "t") == "s3://bucket/root/t"
    fs, path = storage.filesystem("s3://bucket/prefix", {"aws_region": "us-east-1"})
    assert path == "bucket/prefix" and fs.region == "us-east-1"
    with pytest.raises(ValueError, match="aws_allow_http"):
        storage.filesystem("s3://b/p", {"aws_endpoint_url": "http://localhost:9000"})
    fs, _ = storage.filesystem("s3://b/p", {"AWS_ENDPOINT_URL": "http://localhost:9000", "AWS_ALLOW_HTTP": "true"})
    assert storage.delta_storage_options("s3://b/t")["AWS_S3_ALLOW_UNSAFE_RENAME"] == "true"
    assert "AWS_S3_ALLOW_UNSAFE_RENAME" not in storage.delta_storage_options(
        "s3://b/t", {"aws_s3_locking_provider": "dynamodb"}
    )
    assert storage.delta_storage_options(str(tmp_path)) == {}
    with pytest.raises(ValueError, match="local and s3:// locations only"):
        storage.filesystem("gs://bucket/p", {"google_service_account": "x"})


def test_s3_bucket_region_is_resolved_when_not_given(monkeypatch):
    import pyarrow.fs as pafs

    from lakebench.loaders import storage

    asked = []
    monkeypatch.setattr(pafs, "resolve_s3_region", lambda bucket: asked.append(bucket) or "eu-west-1")
    fs, _ = storage.filesystem("s3://eu-bucket/raw", {"aws_access_key_id": "k", "aws_secret_access_key": "s"})
    assert fs.region == "eu-west-1" and asked == ["eu-bucket"]
    fs, _ = storage.filesystem("s3://eu-bucket/raw", {"aws_region": "us-west-2"})
    assert fs.region == "us-west-2" and asked == ["eu-bucket"]

    def unreachable(bucket):
        raise OSError("no network")

    monkeypatch.setattr(pafs, "resolve_s3_region", unreachable)
    storage.filesystem("s3://other/raw")  # falls back to the SDK default region


@pytest.mark.parametrize("rows", [35, 75])
def test_tpcds_reason_loads_with_either_generators_row_count(tmp_path, rows):
    # SF1 reason: DuckDB's dsdgen writes 35 rows, tpcgen-cli --compat c 75; both are valid.
    from lakebench.loaders import load_dataset

    reason = pa.table(
        {
            "r_reason_sk": pa.array(range(1, rows + 1), pa.int32()),
            "r_reason_id": pa.array([f"R{i}" for i in range(rows)], pa.string()),
            "r_reason_desc": pa.array(["d"] * rows, pa.string()),
        }
    )
    _write(tmp_path / "raw" / "reason" / "reason.parquet", reason)
    load_dataset("tpcds", str(tmp_path / "raw"), str(tmp_path / "delta"), tables=["reason"], scale=1)
    assert _read_delta(tmp_path / "delta" / "reason").num_rows == rows


def test_tpcds_reason_with_another_count_fails(tmp_path):
    from lakebench.loaders import LoadError, load_dataset

    rows = 10
    reason = pa.table(
        {
            "r_reason_sk": pa.array(range(1, rows + 1), pa.int32()),
            "r_reason_id": pa.array([f"R{i}" for i in range(rows)], pa.string()),
            "r_reason_desc": pa.array(["d"] * rows, pa.string()),
        }
    )
    _write(tmp_path / "raw" / "reason" / "reason.parquet", reason)
    with pytest.raises(LoadError, match="read 10 rows, expected 75 or 35"):
        load_dataset("tpcds", str(tmp_path / "raw"), str(tmp_path / "delta"), tables=["reason"], scale=1)
