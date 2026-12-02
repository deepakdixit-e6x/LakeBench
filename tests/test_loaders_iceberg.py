"""Iceberg loader (pyiceberg): tables by metadata location, one snapshot, field IDs, verification."""

import sys

import pytest

pytestmark = pytest.mark.skipif(sys.version_info < (3, 10), reason="pyiceberg requires Python 3.10+")
pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")
pytest.importorskip("pyiceberg")


def _write(path, table):
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)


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
            "n_regionkey": pa.array([i % 5 for i in range(25)], pa.int32()),
            "n_comment": pa.array(["c"] * 25),
        }
    )


def _raw(root):
    _write(root / "region" / "a.parquet", _region().slice(0, 2))
    _write(root / "region" / "b.parquet", _region().slice(2))
    _write(root / "nation" / "n.parquet", _nation())


def _static(location):
    from pyiceberg.table import StaticTable

    return StaticTable.from_metadata(location)


def test_tpch_tables_load_as_iceberg_with_one_snapshot_and_field_ids(tmp_path):
    from lakebench.loaders import load_dataset

    _raw(tmp_path / "raw")
    manifest = load_dataset(
        "tpch", str(tmp_path / "raw"), str(tmp_path / "ice"), loader="pyiceberg", tables=["region", "nation"], scale=1,
        options={"target_file_size": 1, "batch_rows": 1, "max_row_group_size": 1},
    )  # fmt: skip
    assert manifest.format == "iceberg" and {t.name: t.row_count for t in manifest.tables} == {
        "nation": 25,
        "region": 5,
    }
    load = manifest.extensions["lakebench.load"]
    assert load["loader"]["id"] == "pyiceberg" and load["loader"]["version"] == "0.12.0"
    locations = load["iceberg_metadata_locations"]
    assert set(locations) == {"region", "nation"} and locations["region"].endswith(".metadata.json")
    region = _static(locations["region"])
    assert len(region.metadata.snapshots) == 1  # every file registered in one commit
    assert region.metadata.format_version == 2
    data = region.scan().to_arrow().sort_by("r_regionkey")
    assert data.column("r_name").to_pylist() == [f"r{i}" for i in range(5)]
    files = list((tmp_path / "ice" / "region" / "data").glob("*.parquet"))
    assert len(files) == 5  # one-row row groups and target_file_size=1: one file per row group
    assert pq.ParquetFile(files[0]).schema_arrow.field("r_regionkey").metadata == {b"PARQUET:field_id": b"1"}


def test_duckdb_reads_the_published_metadata_location(tmp_path):
    duckdb = pytest.importorskip("duckdb")
    from lakebench.loaders import load_dataset

    _raw(tmp_path / "raw")
    manifest = load_dataset("tpch", str(tmp_path / "raw"), str(tmp_path / "ice"), loader="pyiceberg", tables=["nation"])
    connection = duckdb.connect()
    try:
        connection.sql("INSTALL iceberg; LOAD iceberg")
    except Exception as error:  # the extension is downloaded on first use
        pytest.skip(f"DuckDB iceberg extension unavailable: {error}")
    location = manifest.extensions["lakebench.load"]["iceberg_metadata_locations"]["nation"]
    assert connection.sql(f"SELECT count(*), sum(n_regionkey) FROM iceberg_scan('{location}')").fetchall() == [(25, 50)]


def test_modes_and_failures_leave_no_partial_table(tmp_path):
    from lakebench.loaders import LoadError, load_dataset

    _raw(tmp_path / "raw")
    args = ("tpch", str(tmp_path / "raw"), str(tmp_path / "ice"))
    load_dataset(*args, loader="pyiceberg", tables=["region"])
    with pytest.raises(LoadError, match="not empty"):
        load_dataset(*args, loader="pyiceberg", tables=["region"])
    assert (tmp_path / "ice" / "region" / "metadata").exists()  # the existing table is untouched
    again = load_dataset(*args, loader="pyiceberg", tables=["region"], options={"mode": "overwrite"})
    assert again.tables[0].row_count == 5
    assert (
        len(_static(again.extensions["lakebench.load"]["iceberg_metadata_locations"]["region"]).metadata.snapshots) == 1
    )
    # A row-count mismatch fails before commit and removes what was written.
    _write(tmp_path / "short" / "region" / "r.parquet", _region(rows=2))
    with pytest.raises(LoadError, match="read 2 rows, expected 5.*Nothing was committed"):
        load_dataset("tpch", str(tmp_path / "short"), str(tmp_path / "bad"), loader="pyiceberg", tables=["region"])
    assert not (tmp_path / "bad" / "region").exists()


def test_clickbench_types_are_canonical_in_iceberg(tmp_path):
    from lakebench.loaders import load_dataset

    hits = pa.table(
        {
            "WatchID": pa.array([1, 2], pa.int64()),
            "Title": pa.array([b"ok", b"bad\xff"], pa.binary()),
            "EventTime": pa.array([1373846400, 1373846401], pa.int64()),
            "EventDate": pa.array([15900, 15901], pa.uint16()),
            "IsMobile": pa.array([0, 1], pa.int16()),
        }
    )
    _write(tmp_path / "raw" / "hits" / "h.parquet", hits)
    manifest = load_dataset(
        "clickbench", str(tmp_path / "raw"), str(tmp_path / "ice"), loader="pyiceberg", check_row_counts=False
    )
    table = _static(manifest.extensions["lakebench.load"]["iceberg_metadata_locations"]["hits"])
    schema = {field.name: str(field.field_type) for field in table.schema().fields}
    assert schema["EventTime"] == "timestamptz" and schema["EventDate"] == "date" and schema["Title"] == "string"
    assert schema["IsMobile"] == "int"  # Iceberg has no 16-bit integer: widened
    assert manifest.extensions["lakebench.load"]["replaced_invalid_utf8"] == {"hits": {"Title": 1}}


def test_loader_options():
    from lakebench.loaders import IcebergLoader

    for bad, message in (
        ({"bogus": 1}, "Unknown Iceberg"),
        ({"mode": "append"}, "mode"),
        ({"format_version": 3}, "format_version"),
        ({"compression": "LZ4_RAW"}, "compression"),
        ({"compression": "GZIP", "compression_level": 15}, "between 0 and 9"),
        ({"compression": "SNAPPY", "compression_level": 1}, "takes no"),
        ({"properties": {"a": 1}}, "properties"),
    ):
        with pytest.raises(ValueError, match=message):
            IcebergLoader(**bad)
    IcebergLoader(format_version=1, compression="BROTLI", compression_level=11, properties={"a": "b"})


def test_s3_properties_mapping():
    from lakebench.loaders.iceberg import pyiceberg_properties

    props = pyiceberg_properties(
        "s3://b/t",
        {"AWS_ACCESS_KEY_ID": "k", "aws_secret_access_key": "s", "aws_region": "eu-west-1",
         "aws_endpoint_url": "http://localhost:9000"},
    )  # fmt: skip
    assert props == {"s3.access-key-id": "k", "s3.secret-access-key": "s", "s3.region": "eu-west-1",
                     "s3.endpoint": "http://localhost:9000", "s3.force-virtual-addressing": "false"}  # fmt: skip
    assert pyiceberg_properties("/local/path", {"aws_region": "x"}) == {}


def test_iceberg_verification(tmp_path):
    from lakebench.dataset.checks import check_dataset_files
    from lakebench.loaders import load_dataset

    _raw(tmp_path / "raw")
    load_dataset("tpch", str(tmp_path / "raw"), str(tmp_path / "ice"), loader="pyiceberg", tables=["region", "nation"])
    results = check_dataset_files("tpch", str(tmp_path / "ice"), 1, format="iceberg", tables=["region", "nation"])
    assert [r.status for r in results] == ["passed", "passed", "passed"]
    rows = results[2].table("nation").details
    assert rows["observed"] == 25 and rows["count_source"] == "iceberg_snapshot_summary"
    # A Parquet folder is not an Iceberg table; an unknown table folder neither.
    raw = check_dataset_files("tpch", str(tmp_path / "raw"), 1, format="iceberg", tables=["region"])
    assert [r.status for r in raw] == ["failed", "failed", "failed"]
    assert raw[0].tables[0].details["reason"] == "no Iceberg metadata"


def test_snapshots_with_delete_files_do_not_report_physical_counts():
    from lakebench.dataset.checks import ICEBERG_DELETES_REASON, _iceberg_row_count

    class Summary:
        additional_properties = {"total-records": "10", "total-position-deletes": "2"}

    class Snapshot:
        summary = Summary()

    class Table:
        def current_snapshot(self):
            return Snapshot()

    with pytest.raises(ValueError, match="delete files"):
        _iceberg_row_count(Table())
    assert "engine" in ICEBERG_DELETES_REASON


def test_api_describes_and_validates_the_iceberg_loader():
    import lakebench_api as lb

    loaders = {d.loader_id: d for d in lb.describe_loaders()}
    assert set(loaders) == {"delta_rs", "pyiceberg"}
    iceberg = loaders["pyiceberg"]
    assert (
        iceberg.output_format == "iceberg" and iceberg.install_extra == "iceberg" and iceberg.writer_version == "0.12.0"
    )
    from lakebench.loaders import iceberg as module

    assert set(iceberg.options_schema["properties"]) == set(module.OPTION_NAMES)
    lb.validate_loader_options("pyiceberg", {"format_version": 1, "compression": "ZSTD", "compression_level": 3})
    with pytest.raises(lb.ConfigError, match="compression_level"):
        lb.validate_loader_options("pyiceberg", {"compression": "SNAPPY", "compression_level": 2})
    with pytest.raises(lb.ConfigError, match="format_version"):
        lb.validate_loader_options("pyiceberg", {"format_version": 3})


def test_dataset_job_loads_iceberg_and_verifies_it(tmp_path):
    import lakebench_api as lb
    from lakebench_api.runner import run_job

    _raw(tmp_path / "raw")
    result = run_job(
        {"schema": "lakebench.job/1",
         "load": {"loader_id": "pyiceberg", "benchmark_id": "tpch", "source": str(tmp_path / "raw"),
                  "target": str(tmp_path / "ice"), "tables": ["region", "nation"], "scale": 1},
         "verify": {}}
    )  # fmt: skip
    assert result["outcome"] == "completed" and result["datasets"]["loaded"]["format"] == "iceberg"
    assert result["verification"]["format"] == "iceberg" and result["verification"]["status"] == "passed"
    alone = lb.verify_dataset("tpch", str(tmp_path / "ice"), format="iceberg", scale=1, tables=["region"])
    assert alone["status"] == "passed"


# --- review follow-ups ---------------------------------------------------------------


def test_never_deletes_data_it_did_not_write(tmp_path):
    deltalake = pytest.importorskip("deltalake")
    from lakebench.loaders import LoadError, load_dataset

    deltalake.write_deltalake(str(tmp_path / "tgt" / "region"), _region())
    _write(tmp_path / "short" / "region" / "r.parquet", _region(rows=2))
    for mode in ("error", "overwrite"):
        with pytest.raises(LoadError, match="not empty|other than an Iceberg table"):
            load_dataset("tpch", str(tmp_path / "short"), str(tmp_path / "tgt"), loader="pyiceberg",
                         tables=["region"], options={"mode": mode})  # fmt: skip
    assert (tmp_path / "tgt" / "region" / "_delta_log").exists()  # the Delta table is untouched


def test_uncompressed_and_row_group_buffering(tmp_path):
    from lakebench.loaders import load_dataset

    _raw(tmp_path / "raw")
    load_dataset("tpch", str(tmp_path / "raw"), str(tmp_path / "ice"), loader="pyiceberg", tables=["nation"],
                 options={"compression": "UNCOMPRESSED", "batch_rows": 2})  # fmt: skip
    (path,) = list((tmp_path / "ice" / "nation" / "data").glob("*.parquet"))
    metadata = pq.ParquetFile(path).metadata
    assert metadata.num_row_groups == 1 and metadata.row_group(0).column(0).compression == "UNCOMPRESSED"
    load_dataset("tpch", str(tmp_path / "raw"), str(tmp_path / "ice2"), loader="pyiceberg", tables=["nation"],
                 options={"batch_rows": 2, "max_row_group_size": 10})  # fmt: skip
    (path,) = list((tmp_path / "ice2" / "nation" / "data").glob("*.parquet"))
    assert [pq.ParquetFile(path).metadata.row_group(i).num_rows for i in range(3)] == [10, 10, 5]


def test_paths_with_spaces_work_and_fragment_characters_are_refused(tmp_path):
    from lakebench.dataset.checks import check_dataset_files
    from lakebench.loaders import LoadError, load_dataset

    _raw(tmp_path / "raw")
    target = tmp_path / "run 1"
    manifest = load_dataset("tpch", str(tmp_path / "raw"), str(target), loader="pyiceberg", tables=["region"])
    assert manifest.tables[0].row_count == 5
    assert [r.status for r in check_dataset_files("tpch", str(target), 1, format="iceberg", tables=["region"])] == [
        "passed", "passed", "passed"]  # fmt: skip
    with pytest.raises(LoadError, match="'#' or '\\?'"):
        load_dataset("tpch", str(tmp_path / "raw"), str(tmp_path / "run#1"), loader="pyiceberg", tables=["region"])
    assert not (tmp_path / "run#1").exists()


def test_option_edge_cases_and_reserved_properties():
    from lakebench.loaders import IcebergLoader

    for bad, message in (
        ({"target_file_size": 0}, "positive"),
        ({"max_row_group_size": 0}, "positive"),
        ({"format_version": True}, "format_version"),
        ({"properties": {"format-version": "1"}}, "format-version"),
        ({"properties": {"write.target-file-size-bytes": "1"}}, "write.target-file-size-bytes"),
    ):
        with pytest.raises(ValueError, match=message):
            IcebergLoader(**bad)


def test_failed_writes_close_and_remove_what_they_wrote(tmp_path, monkeypatch):
    from lakebench.loaders import LoadError, load_dataset, sources

    _raw(tmp_path / "raw")
    original = sources.TableSource.batches

    def failing(self, batch_rows, stats):
        yield from original(self, batch_rows, stats)
        raise RuntimeError("source read failed")

    monkeypatch.setattr(sources.TableSource, "batches", failing)
    with pytest.raises(LoadError, match="source read failed"):
        load_dataset("tpch", str(tmp_path / "raw"), str(tmp_path / "ice"), loader="pyiceberg", tables=["nation"])
    assert not (tmp_path / "ice" / "nation").exists()


def test_loader_needs_sqlalchemy_to_count_as_installed():
    from lakebench_api.loaders import LOADERS

    assert "sqlalchemy" in LOADERS["pyiceberg"].required_modules


def test_verification_uses_the_published_metadata_file(tmp_path):
    import shutil

    from lakebench.dataset.checks import check_row_counts
    from lakebench.loaders import load_dataset

    _raw(tmp_path / "raw")
    manifest = load_dataset("tpch", str(tmp_path / "raw"), str(tmp_path / "ice"), loader="pyiceberg", tables=["nation"])
    published = manifest.extensions["lakebench.load"]["iceberg_metadata_locations"]
    metadata_dir = tmp_path / "ice" / "nation" / "metadata"
    current = next(metadata_dir.glob("00001-*.metadata.json"))
    # An orphan, higher-numbered metadata file (a failed engine commit) pointing at no snapshot.
    shutil.copy(next(metadata_dir.glob("00000-*.metadata.json")), metadata_dir / "00009-orphan.metadata.json")
    by_highest = check_row_counts("tpch", str(tmp_path / "ice"), 1, format="iceberg", tables=["nation"])
    assert by_highest.tables[0].details["metadata_file"] == "00009-orphan.metadata.json"
    pinned = check_row_counts("tpch", str(tmp_path / "ice"), 1, format="iceberg", tables=["nation"],
                              metadata_locations=published)  # fmt: skip
    assert pinned.status == "passed" and pinned.tables[0].details["metadata_file"] == current.name
