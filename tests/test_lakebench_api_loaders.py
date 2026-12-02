"""Loader descriptors in lakebench_api stay in sync with lakebench.loaders (ADR-0004)."""

import json
import pathlib
import subprocess
import sys

import pytest

pytestmark = pytest.mark.skipif(sys.version_info < (3, 10), reason="lakebench_api requires Python 3.10+")

ROOT = pathlib.Path(__file__).resolve().parents[1]


def test_delta_loader_descriptor_matches_the_loader(tmp_path):
    import lakebench_api as lb
    from lakebench.loaders import delta, sources

    descriptor = next(d for d in lb.describe_loaders() if d.loader_id == "delta_rs")
    assert descriptor.loader_id == delta.LOADER_ID and descriptor.output_format == delta.OUTPUT_FORMAT
    properties = descriptor.options_schema["properties"]
    assert set(properties) == set(delta.OPTION_NAMES)
    assert tuple(properties["mode"]["enum"]) == delta.MODES
    assert tuple(properties["compression"]["enum"]) == delta.COMPRESSIONS
    assert sorted(b.benchmark_id for b in descriptor.benchmarks) == sorted(sources.BENCHMARK_IDS)
    clickbench = next(b for b in descriptor.benchmarks if b.benchmark_id == "clickbench")
    tpch = next(b for b in descriptor.benchmarks if b.benchmark_id == "tpch")
    assert tpch.transforms == ()
    assert descriptor.storage_schemes == ("file", "s3") and descriptor.install_extra == "delta"
    # The described ClickBench transforms are the ones the source applies.
    import pyarrow as pa
    import pyarrow.parquet as pq

    tmp = tmp_path
    (tmp / "hits").mkdir()
    pq.write_table(pa.table({"EventDate": pa.array([1], pa.uint16())}), tmp / "hits" / "h.parquet")
    (source,) = sources.benchmark_table_sources("clickbench", str(tmp))
    assert clickbench.transforms == source.transform_description


def test_writer_pin_matches_pyproject():
    from lakebench_api.loaders import DELTALAKE_PIN

    text = (ROOT / "pyproject.toml").read_text()
    line = next(line for line in text.splitlines() if line.startswith("delta = ["))
    assert f'"deltalake=={DELTALAKE_PIN};' in line


def test_validate_loader_options():
    import lakebench_api as lb

    lb.validate_loader_options("delta_rs", {})
    lb.validate_loader_options(
        "delta_rs",
        {
            "mode": "overwrite",
            "compression": "ZSTD",
            "compression_level": 3,
            "partition_by": {"orders": ["o_orderdate"]},
        },
    )
    for bad, field in (
        ({"mode": "append"}, "mode"),
        ({"compression": "zstd"}, "compression"),
        ({"target_file_size": 0}, "target_file_size"),
        ({"partition_by": {"orders": []}}, "partition_by.orders"),
        ({"partition_by": {"orders": "o_orderdate"}}, "partition_by"),
        ({"configuration": {"delta.appendOnly": True}}, "configuration"),
        ({"bogus": 1}, "bogus"),
        ({"compression": "GZIP", "compression_level": 15}, "compression_level"),
        ({"compression": "SNAPPY", "compression_level": 1}, "compression_level"),
        ({"compression_level": 0}, "compression_level"),
    ):
        with pytest.raises(lb.ConfigError, match=field) as raised:
            lb.validate_loader_options("delta_rs", bad)
        assert "loader 'delta_rs'" in str(raised.value)
    with pytest.raises(KeyError):
        lb.validate_loader_options("nope", {})


def test_describe_imports_no_writer_and_catalog_lists_loaders():
    code = (
        "import sys\n"
        "import lakebench_api as lb\n"
        "lb.describe_loaders(); lb.build_service_catalog()\n"
        "print(sorted(m for m in sys.modules if m.split('.')[0] in ('deltalake', 'pyiceberg')))\n"
    )
    proc = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=120)
    assert proc.returncode == 0, proc.stderr
    assert proc.stdout.strip() == "[]"

    import lakebench_api as lb

    catalog = lb.build_service_catalog()
    assert [loader["loader_id"] for loader in catalog["loaders"]] == ["delta_rs", "pyiceberg"]
    restored = lb.LoaderDescriptor.from_dict(json.loads(lb.describe_loaders()[0].to_json()))
    assert restored == lb.describe_loaders()[0]
    proc = subprocess.run(
        [sys.executable, "-m", "lakebench_api", "describe", "loaders"], capture_output=True, text=True, timeout=120
    )
    assert proc.returncode == 0 and json.loads(proc.stdout)[0]["loader_id"] == "delta_rs"
