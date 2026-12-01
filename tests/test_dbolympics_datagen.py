import json
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from lakebench.datagen import DBOlympicsDataGenerator, prepare_delta_tables
from lakebench.datagen import dbolympics as datagen


def test_generator_invokes_external_binary_with_reproducible_arguments(tmp_path, monkeypatch):
    binary = tmp_path / "dbolympics"
    binary.write_bytes(b"test executable")
    target = tmp_path / "data"
    command = MagicMock(side_effect=lambda *args, **kwargs: target.mkdir())
    monkeypatch.setattr(datagen.subprocess, "run", command)
    generator = DBOlympicsDataGenerator(str(binary), 1000, str(target), num_threads=8)
    report = generator.run()
    command.assert_called_once_with(
        [str(binary), "generate", "--sf", "1000", "--seed", "42", "--out", str(target), "--threads", "8"], check=True
    )
    assert report["scale_factor"] == 1000 and report["seed"] == 42
    assert json.loads((target / "lakebench_generation.json").read_text()) == report
    with pytest.raises(FileExistsError):
        generator.run()


@pytest.mark.parametrize(
    "kwargs", [{"scale_factor": 0}, {"seed": -1}, {"num_threads": 0}, {"target_folder_uri": "s3://bucket/data"}]
)
def test_generator_rejects_invalid_configuration(tmp_path, kwargs):
    binary = tmp_path / "dbolympics"
    binary.touch()
    options = {"executable": str(binary), "scale_factor": 1, "target_folder_uri": str(tmp_path / "data"), **kwargs}
    with pytest.raises(ValueError):
        DBOlympicsDataGenerator(**options)


def _write_periods(root, name, rows=None):
    import pyarrow as pa
    import pyarrow.parquet as pq

    table = next(table for table in datagen.source_schema()["tables"] if table["name"] == name)
    schema = pa.schema(
        [
            pa.field(column["name"], datagen._arrow_type(column["type"]), nullable=column["nullable"])
            for column in table["columns"]
        ]
    )
    folder = root / name
    folder.mkdir(parents=True)
    for period in datagen.PERIODS:
        pq.write_table(pa.Table.from_pylist(rows or [], schema=schema), folder / f"{period}.parquet")


def test_delta_preparation_combines_all_periods_preserves_arrays_and_does_not_overwrite(tmp_path):
    deltalake = pytest.importorskip("deltalake")
    source, output = tmp_path / "source", tmp_path / "delta"
    _write_periods(source, "user_statuses", [{"code": "active", "sort_order": 1}])
    _write_periods(source, "webhooks")
    report = prepare_delta_tables(str(source), str(output), table_list=["user_statuses", "webhooks"])
    assert [table["rows"] for table in report["tables"]] == [5, 0]
    assert report["snapshot"] == "through-2025-Q4" and report["catalog_registration_required"]
    table = deltalake.DeltaTable(str(output / "user_statuses"))
    assert table.to_pyarrow_table().num_rows == 5
    # Open an empty table with list columns, too: no data-type flattening.
    array_schema = deltalake.DeltaTable(str(output / "webhooks")).schema()
    assert "array" in array_schema.to_json()
    with pytest.raises(Exception, match="already exists"):
        prepare_delta_tables(str(source), str(output), table_list=["user_statuses"])


def test_missing_period_is_rejected_before_any_delta_write(tmp_path, monkeypatch):
    _write_periods(tmp_path, "user_statuses")
    (tmp_path / "user_statuses" / "2025-Q4.parquet").unlink()
    writer = MagicMock()
    monkeypatch.setattr("lakebench.engines.delta_rs.DeltaRs", writer)
    with pytest.raises(FileNotFoundError, match="Incomplete 2025-Q4"):
        prepare_delta_tables(str(tmp_path), str(tmp_path / "out"), table_list=["user_statuses"])
    writer.assert_not_called()


def test_wrong_column_schema_is_rejected_before_any_delta_write(tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq

    _write_periods(tmp_path, "user_statuses")
    pq.write_table(pa.table({"wrong_column": [1]}), tmp_path / "user_statuses" / "2025-Q4.parquet")
    with pytest.raises(ValueError, match="canonical dbOlympics schema"):
        prepare_delta_tables(str(tmp_path), str(tmp_path / "out"), table_list=["user_statuses"])


def test_generator_accepts_path_and_rejects_a_file_target(tmp_path):
    binary = tmp_path / "dbolympics"
    binary.touch()
    target = tmp_path / "not_a_dir"
    target.write_text("x")
    generator = DBOlympicsDataGenerator(str(binary), 1, target)
    with pytest.raises(FileExistsError):
        generator.run()
