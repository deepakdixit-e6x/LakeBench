"""Data generator descriptors: published scales, formats, generator options, requirements, provenance."""

import json
import pathlib
import sys

import pytest

pytestmark = pytest.mark.skipif(sys.version_info < (3, 10), reason="lakebench_api requires Python 3.10+")

ROOT = pathlib.Path(__file__).resolve().parents[1]


def _by_id():
    import lakebench_api as lb

    return {g.generator_id: g for g in lb.describe_generators()}


def test_every_benchmark_has_one_engine_independent_generator():
    import lakebench_api as lb

    for benchmark in lb.describe_benchmarks():
        assert len(benchmark.generators) == 1, benchmark.benchmark_id
    generators = _by_id()
    assert sorted(generators) == ["clickbench_download", "dbolympics", "tpcds_tpcgen", "tpch_tpcgen"]
    for generator in generators.values():
        text = json.dumps(generator.to_dict())
        # No engine concepts in a generator descriptor.
        assert "engine" not in text.replace("engine-independent", "")
        assert generator.target == "local_or_mounted_path"


def test_published_scales_and_query_parameter_status():
    generators = _by_id()
    for generator_id in ("tpch_tpcgen", "tpcds_tpcgen"):
        scales = {s.scale_factor: s for s in generators[generator_id].published_scales}
        assert list(scales) == [1, 100, 1000, 10000]
        # SF1/SF100 run with SF1000 substitution parameters; SF1000/SF10000 are canonical.
        assert (scales[1].query_scale, scales[1].query_fallback) == (1000, True)
        assert (scales[100].query_scale, scales[100].query_fallback) == (1000, True)
        assert (scales[1000].query_scale, scales[1000].query_fallback) == (1000, False)
        assert (scales[10000].query_scale, scales[10000].query_fallback) == (10000, False)
        assert generators[generator_id].kind == "generated"
        assert generators[generator_id].output_formats == ("parquet", "native")

    dbo = {s.scale_factor: s for s in generators["dbolympics"].published_scales}
    assert list(dbo) == [1, 100, 1000, 10000]
    assert all(s.query_scale is None and not s.query_fallback for s in dbo.values())
    # Pinned reference answers exist at 1/10/100/1000 only.
    assert [s.reference_answers for s in dbo.values()] == [True, True, True, False]

    clickbench = generators["clickbench_download"]
    assert clickbench.kind == "fixed_download" and clickbench.published_scales == ()
    assert clickbench.requirements.network is True


def test_generator_options_are_published_as_json_schema():
    generators = _by_id()
    tpch = generators["tpch_tpcgen"].options_schema
    assert tpch["$schema"].endswith("2020-12/schema") and tpch["additionalProperties"] is False
    assert set(tpch["properties"]) == {
        "target_row_group_size_mb",
        "compression",
        "compression_factor",
        "table_list",
        "num_threads",
    }
    # scale_factor, output_format and the target folder are not generator options.
    assert not {"scale_factor", "output_format", "target_folder_uri"} & set(tpch["properties"])
    assert tpch["properties"]["table_list"]["items"]["enum"][:2] == ["customer", "lineitem"]
    assert generators["tpch_tpcgen"].option_formats["compression"] == ("parquet",)
    # tpcgen-cli `tpcds dat` has no thread option; TPC-H native does.
    assert generators["tpcds_tpcgen"].option_formats["num_threads"] == ("parquet",)
    assert "num_threads" not in generators["tpch_tpcgen"].option_formats
    assert generators["dbolympics"].options_schema["required"] == ["executable"]
    assert generators["dbolympics"].requirements.external_executable is True


def test_table_lists_match_the_generators():
    from lakebench.datagen._tpcds_rs import _TPCDSRsDataGenerator
    from lakebench.datagen._tpch_rs import _TPCHRsDataGenerator
    from lakebench_api.benchmarks._generators import TPCDS_TABLES, TPCH_TABLES

    assert list(TPCH_TABLES) == list(_TPCHRsDataGenerator.GEN_TABLE_REGISTRY)
    assert list(TPCDS_TABLES) == list(_TPCDSRsDataGenerator.GEN_TABLE_REGISTRY)


def test_tool_provenance_matches_the_bundled_binaries():
    from lakebench_api.benchmarks._generators import TPCGEN_COMMIT, TPCGEN_PLATFORMS, TPCGEN_SOURCE

    for platform_dir in TPCGEN_PLATFORMS:
        provenance = json.loads((ROOT / "native" / "tpcgen" / platform_dir / "provenance.json").read_text())
        assert provenance["commit"] == TPCGEN_COMMIT
        assert provenance["repository"] == TPCGEN_SOURCE
    tool = _by_id()["tpch_tpcgen"].tool
    assert (tool.name, tool.source_revision) == ("tpcgen-cli", TPCGEN_COMMIT)
    requirements = _by_id()["tpch_tpcgen"].requirements
    assert requirements.bundled_platforms == TPCGEN_PLATFORMS
    # Installation-dependent: the bundled binary is present only on Linux/Windows x86_64.
    assert requirements.bundled_here == (tool.version is not None)

    from lakebench.benchmarks.dbolympics._resources import source_manifest

    dbo_tool = _by_id()["dbolympics"].tool
    assert dbo_tool.source_revision == source_manifest()["upstream_commit"]


def test_generator_classes_resolve_and_describing_runs_nothing():
    import subprocess

    # Describing reads provenance files only: no engine SDK import, no generator process.
    code = (
        "import subprocess, sys\n"
        "def refuse(*args, **kwargs):\n"
        "    raise AssertionError('describe started a process')\n"
        "subprocess.Popen = refuse\n"
        "import lakebench_api as lb\n"
        "lb.describe_generators()\n"
        "roots = ('duckdb', 'datafusion', 'deltalake', 'pyspark', 'polars', 'daft')\n"
        "print(sorted(m for m in sys.modules if m.split('.')[0] in roots))\n"
    )
    proc = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=120)
    assert proc.returncode == 0, proc.stderr
    assert proc.stdout.strip() == "[]"

    import lakebench_api as lb
    from lakebench_api.registry import load_object

    for generator in lb.describe_generators():
        assert callable(load_object(generator.generator_class_path))


def test_descriptor_round_trip_keeps_generators():
    import lakebench_api as lb

    for benchmark in lb.describe_benchmarks():
        restored = lb.BenchmarkDescriptor.from_dict(json.loads(benchmark.to_json()))
        assert restored == benchmark
    # Older descriptors without generators still read.
    data = lb.describe_benchmarks()[0].to_dict()
    del data["generators"]
    assert lb.BenchmarkDescriptor.from_dict(data).generators == ()


def test_validate_generator_options():
    import lakebench_api as lb

    lb.validate_generator_options("tpch_tpcgen", {"compression": "SNAPPY", "num_threads": 8})
    lb.validate_generator_options("tpch_tpcgen", {"num_threads": 8}, output_format="native")
    lb.validate_generator_options("clickbench_download", {})

    with pytest.raises(lb.ConfigError, match="row_group|target_row_group_size_mb"):
        lb.validate_generator_options("tpch_tpcgen", {"target_row_group_size_mb": 0})
    with pytest.raises(lb.ConfigError, match="table_list"):
        lb.validate_generator_options("tpch_tpcgen", {"table_list": ["lineitem", "not_a_table"]})
    with pytest.raises(lb.ConfigError, match="bogus"):
        lb.validate_generator_options("tpch_tpcgen", {"bogus": 1})
    with pytest.raises(lb.ConfigError, match="compression: applies only to output format"):
        lb.validate_generator_options("tpch_tpcgen", {"compression": "SNAPPY"}, output_format="native")
    with pytest.raises(lb.ConfigError, match="num_threads: applies only"):
        lb.validate_generator_options("tpcds_tpcgen", {"num_threads": 4}, output_format="native")
    with pytest.raises(lb.ConfigError, match="output_format"):
        lb.validate_generator_options("clickbench_download", {}, output_format="native")
    with pytest.raises(lb.ConfigError, match="executable"):
        lb.validate_generator_options("dbolympics", {"seed": 42})
    with pytest.raises(KeyError):
        lb.validate_generator_options("nope", {})


def test_generators_are_in_the_service_catalog_and_cli():
    import subprocess

    import lakebench_api as lb

    catalog = lb.build_service_catalog()
    tpch = next(b for b in catalog["benchmarks"] if b["benchmark_id"] == "tpch")
    assert tpch["generators"][0]["generator_id"] == "tpch_tpcgen"
    proc = subprocess.run(
        [sys.executable, "-m", "lakebench_api", "describe", "generators"], capture_output=True, text=True, timeout=120
    )
    assert proc.returncode == 0, proc.stderr
    assert [g["generator_id"] for g in json.loads(proc.stdout)] == sorted(_by_id())


def test_option_schema_matches_generator_rules():
    import jsonschema

    import lakebench_api as lb
    from lakebench.datagen._tpcgen_rs import _TpcgenRsDataGenerator

    samples = ["ZSTD(1)", "zstd(3)", "SNAPPY", "snappy", "GZIP", "gzip(6)", "BROTLI(4)", "LZ4_RAW", "UNCOMPRESSED"]
    samples += ["ZSTD", "bogus", "ZSTD(x)", "GZIP()", "", "snappy2"]
    schema = _by_id()["tpch_tpcgen"].options_schema["properties"]["compression"]
    for codec in samples:
        accepted_by_generator = bool(_TpcgenRsDataGenerator.COMPRESSION_PATTERN.fullmatch(codec.upper()))
        accepted_by_schema = jsonschema.Draft202012Validator(schema).is_valid(codec)
        assert accepted_by_schema == accepted_by_generator, codec

    with pytest.raises(lb.ConfigError, match="compression_factor"):
        lb.validate_generator_options("tpch_tpcgen", {"compression_factor": 0.5})
    lb.validate_generator_options("tpch_tpcgen", {"compression_factor": 1})
    with pytest.raises(lb.ConfigError, match="seed"):
        lb.validate_generator_options("dbolympics", {"executable": "/x", "seed": 2**64})
    lb.validate_generator_options("dbolympics", {"executable": "/x", "seed": 2**64 - 1})
    # Errors name the generator, not an engine.
    with pytest.raises(lb.ConfigError, match="generator 'tpch_tpcgen'"):
        lb.validate_generator_options("tpch_tpcgen", {"bogus": 1})


def test_bundled_provenance_wins_and_unreadable_files_are_skipped(tmp_path, monkeypatch):
    import importlib.machinery

    from lakebench_api.benchmarks import _generators

    datagen = tmp_path / "pkg" / "src" / "lakebench" / "datagen"
    (datagen / "_bin").mkdir(parents=True)
    (datagen / "_bin" / "tpcgen-cli").write_text("")
    (datagen / "_bin" / "provenance.json").write_text("{not json")
    native = tmp_path / "pkg" / "native" / "tpcgen" / "linux-x86_64"
    native.mkdir(parents=True)
    (native / "tpcgen-cli").write_text("")
    (native / "provenance.json").write_text(json.dumps({"commit": "abc123", "cli_version": "tpcgen-cli 9.9"}))

    spec = importlib.machinery.ModuleSpec("lakebench.datagen", None, is_package=True)
    spec.submodule_search_locations = [str(datagen)]
    monkeypatch.setattr(_generators.importlib.util, "find_spec", lambda name: spec)
    monkeypatch.setattr(_generators.platform, "machine", lambda: "x86_64")
    monkeypatch.setattr(_generators.platform, "system", lambda: "Linux")

    descriptor = _generators.generator_descriptor(_generators.GENERATORS["tpch_tpcgen"])
    assert descriptor.requirements.bundled_here is True
    assert (descriptor.tool.source_revision, descriptor.tool.version) == ("abc123", "tpcgen-cli 9.9")
