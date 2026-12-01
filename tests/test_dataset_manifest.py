"""Dataset manifest, schema identity and query-scale resolution (task 6.1, LB-DATA-01/02, T-07)."""

import dataclasses
import hashlib
import json
import logging
from unittest.mock import MagicMock

import pytest

from lakebench.dataset import (
    ALLOW_FALLBACK,
    STRICT,
    CheckResult,
    DatasetManifest,
    GeneratorInfo,
    ScaleMismatchError,
    TableEntry,
    build_manifest,
    canonical_schema_hash,
    read_manifest,
    resolve_query_scale,
    write_manifest,
)
from lakebench.dataset.manifest import SCHEMA


def _manifest(**overrides):
    fields = dict(
        benchmark_id="tpch",
        benchmark_version="3.0.1",
        generation_scale=1,
        schema_hash=canonical_schema_hash("tpch"),
        format="parquet",
        generator=GeneratorInfo(
            name="tpcgen-cli",
            version="tpcgen-cli 0.1.0",
            executable_sha256="ab" * 32,
            source_revision="eed8a40",
            parameters={"num_threads": 8},
            command=("tpcgen-cli", "tpch", "parquet"),
        ),
        tables=(TableEntry("region", "/data/region", ("region-00001.zstd.parquet",), 5, "parquet_footer"),),
        location="/data",
    )
    fields.update(overrides)
    return DatasetManifest(**fields)


def _evidence():
    return CheckResult(
        check="files.row_count", level="row_count", source="files", method="parquet_footer", status="passed"
    )


# serialization and identity ----------------------------------------------------------------


def test_manifest_round_trips_and_serializes_deterministically(tmp_path):
    manifest = _manifest(
        verification=(_evidence(),), extensions={"e6": {"note": "x"}}, created_at="2026-12-02T00:00:00Z"
    )
    text = manifest.to_json()
    assert text == manifest.to_json()
    assert DatasetManifest.from_json(text) == manifest
    data = json.loads(text)
    assert data["schema"] == SCHEMA == "lakebench.dataset/1"
    assert data["manifest_id"] == manifest.manifest_id
    assert list(data) == sorted(data)
    assert data["verification"][0]["level"] == "row_count"

    path = tmp_path / "manifest.json"
    write_manifest(manifest, str(path))
    assert read_manifest(str(path)) == manifest
    with pytest.raises(FileExistsError):
        write_manifest(manifest, str(path))
    write_manifest(manifest, str(path), overwrite=True)


def test_integral_float_scales_serialize_as_integers():
    assert _manifest(generation_scale=1.0).to_dict()["generation_scale"] == 1
    assert _manifest(generation_scale=1.0).manifest_id == _manifest(generation_scale=1).manifest_id
    assert _manifest(generation_scale=0.01).to_dict()["generation_scale"] == 0.01


def test_manifest_id_hashes_only_identity_fields():
    manifest = _manifest()
    identity = json.dumps(manifest.identity(), sort_keys=True, separators=(",", ":"))
    assert manifest.manifest_id == hashlib.sha256(identity.encode("utf-8")).hexdigest()

    same = [
        dataclasses.replace(manifest, location="s3://elsewhere/tpch"),
        dataclasses.replace(manifest, tables=(TableEntry("region", "/copy/region", ("a.parquet",), None),)),
        manifest.with_verification([_evidence()]),
        dataclasses.replace(manifest, created_at="2027-01-01T00:00:00Z", extensions={"x": {}}),
        dataclasses.replace(
            manifest, generator=dataclasses.replace(manifest.generator, parameters={"num_threads": 1}, command=())
        ),
        dataclasses.replace(manifest, query_scale_resolution={"mode": "allow_fallback"}),
    ]
    assert {other.manifest_id for other in same} == {manifest.manifest_id}

    different = [
        dataclasses.replace(manifest, generation_scale=10),
        dataclasses.replace(manifest, seed=7),
        dataclasses.replace(manifest, format="native"),
        dataclasses.replace(manifest, schema_hash="0" * 64),
        dataclasses.replace(manifest, benchmark_version="3.0.0"),
        dataclasses.replace(manifest, snapshot="through-2025-Q3"),
        dataclasses.replace(manifest, generator=dataclasses.replace(manifest.generator, executable_sha256="cd" * 32)),
        dataclasses.replace(
            manifest, generator=dataclasses.replace(manifest.generator, identity_parameters={"compat": "c"})
        ),
        dataclasses.replace(manifest, tables=manifest.tables + (TableEntry("nation"),)),
    ]
    ids = {other.manifest_id for other in different}
    assert manifest.manifest_id not in ids and len(ids) == len(different)


def test_tables_are_sorted_and_unique():
    manifest = _manifest(tables=(TableEntry("region"), TableEntry("nation")))
    assert [table.name for table in manifest.tables] == ["nation", "region"]
    with pytest.raises(ValueError, match="Duplicate"):
        _manifest(tables=(TableEntry("region"), TableEntry("region")))


def test_from_dict_rejects_wrong_schema_and_tampered_id_and_ignores_unknown_fields():
    data = _manifest().to_dict()
    data["future_field"] = {"anything": 1}
    assert DatasetManifest.from_dict(data) == _manifest()
    with pytest.raises(ValueError, match="manifest_id"):
        DatasetManifest.from_dict(dict(data, generation_scale=10))
    with pytest.raises(ValueError, match="schema"):
        DatasetManifest.from_dict(dict(data, schema="lakebench.dataset/2"))
    with pytest.raises(ValueError, match="format"):
        _manifest(format="csv")
    with pytest.raises(ValueError):
        _manifest(generation_scale=float("nan"))


def test_canonical_schema_hash_matches_benchmark_descriptors():
    api = pytest.importorskip("lakebench_api", reason="lakebench_api requires Python 3.10+")
    descriptors = {descriptor.benchmark_id: descriptor for descriptor in api.describe_benchmarks()}
    for benchmark_id, descriptor in descriptors.items():
        assert canonical_schema_hash(benchmark_id) == descriptor.schema_hash


def test_build_manifest_describes_without_scale_inference_or_writes(tmp_path):
    root = tmp_path / "tpch_sf1000"  # the name must not be read as a scale
    (root / "region").mkdir(parents=True)
    _write_parquet(root / "region" / "part-0.parquet", 5)
    before = sorted(p.name for p in root.rglob("*"))
    manifest = build_manifest("tpch", str(root), generation_scale=None, tables=["region", "nation"])
    assert manifest.generation_scale is None
    assert manifest.table("region").files == ("part-0.parquet",)
    assert manifest.table("region").row_count == 5
    assert manifest.table("nation").files == () and manifest.table("nation").row_count is None
    assert sorted(p.name for p in root.rglob("*")) == before


def _write_parquet(path, rows):
    import pyarrow as pa
    import pyarrow.parquet as pq

    pq.write_table(pa.table({"x": list(range(rows))}), str(path))


# generators ---------------------------------------------------------------------------------


def test_dbolympics_generator_maps_its_generation_record(tmp_path, monkeypatch):
    from lakebench.datagen import DBOlympicsDataGenerator
    from lakebench.datagen import dbolympics as datagen

    binary = tmp_path / "dbolympics"
    binary.write_bytes(b"test executable")
    target = tmp_path / "data"

    def fake_generate(*args, **kwargs):
        target.mkdir()
        for period in datagen.PERIODS:
            (target / "user_statuses").mkdir(exist_ok=True)
            _write_parquet(target / "user_statuses" / f"{period}.parquet", 1)

    monkeypatch.setattr(datagen.subprocess, "run", MagicMock(side_effect=fake_generate))
    generator = DBOlympicsDataGenerator(str(binary), 1, str(target), num_threads=4)
    with pytest.raises(FileNotFoundError):
        generator.dataset_manifest()
    report = generator.run()
    generation_file = (target / "lakebench_generation.json").read_text()

    manifest = generator.dataset_manifest()
    assert (target / "lakebench_generation.json").read_text() == generation_file  # unchanged
    assert set(report) == {"expected_source_commit", "generator_sha256", "scale_factor", "seed", "snapshot", "command"}
    assert manifest.benchmark_id == "dbolympics"
    assert manifest.benchmark_version == report["expected_source_commit"]
    assert (manifest.generation_scale, manifest.seed, manifest.snapshot) == (1, 42, "through-2025-Q4")
    assert manifest.periods == datagen.PERIODS
    assert manifest.reference_scale == 1
    assert manifest.generator.executable_sha256 == hashlib.sha256(b"test executable").hexdigest()
    assert manifest.generator.source_revision == report["expected_source_commit"]
    assert manifest.generator.source_revision_verified is False
    assert manifest.generator.parameters == {"threads": 4}
    assert manifest.table("user_statuses").files == tuple(f"{p}.parquet" for p in datagen.PERIODS)
    assert manifest.table("user_statuses").row_count == 5
    assert len(manifest.tables) == 251
    assert DatasetManifest.from_json(manifest.to_json()) == manifest


def test_dbolympics_reference_scale_requires_seed_42_and_a_reference_scale():
    assert build_manifest("dbolympics", None, generation_scale=10, seed=42).reference_scale == 10
    assert build_manifest("dbolympics", None, generation_scale=10, seed=7).reference_scale is None
    assert build_manifest("dbolympics", None, generation_scale=2, seed=42).reference_scale is None


class _FakeCli:
    provenance = {
        "repository": "https://github.com/mwc360/tpcgen-rs",
        "commit": "eed8a40b6d69b8ed6b5cce88eb3bb6fdcce76c60",
        "cli_version": "tpcgen-cli 0.1.0",
        "binary_name": "tpcgen-cli",
        "binary_sha256": "9f" * 32,
    }
    binary_sha256 = "9f" * 32


@pytest.mark.parametrize("benchmark_id", ["tpch", "tpcds"])
def test_tpc_generators_return_a_manifest_without_writing(tmp_path, monkeypatch, benchmark_id):
    from lakebench.datagen import TPCDSDataGenerator, TPCHDataGenerator, _tpcgen_rs

    monkeypatch.setattr(_tpcgen_rs, "TpcgenCli", _FakeCli)
    generator_class = TPCHDataGenerator if benchmark_id == "tpch" else TPCDSDataGenerator
    generator = generator_class(scale_factor=1, target_folder_uri=str(tmp_path), num_threads=2)
    (tmp_path / "customer").mkdir()
    _write_parquet(tmp_path / "customer" / "customer-00001.zstd.parquet", 3)
    before = sorted(p.name for p in tmp_path.rglob("*"))

    manifest = generator.dataset_manifest()
    assert sorted(p.name for p in tmp_path.rglob("*")) == before
    assert manifest.benchmark_id == benchmark_id
    assert manifest.generation_scale == 1 and manifest.format == "parquet" and manifest.seed is None
    assert manifest.schema_hash == canonical_schema_hash(benchmark_id)
    assert manifest.generator.name == "tpcgen-cli"
    assert manifest.generator.executable_sha256 == "9f" * 32
    assert manifest.generator.source_revision == _FakeCli.provenance["commit"]
    assert manifest.generator.identity_parameters == ({"compat": "c"} if benchmark_id == "tpcds" else {})
    assert manifest.generator.parameters["compression"] == "ZSTD(1)"
    assert manifest.table("customer").row_count == 3
    assert manifest.location == str(tmp_path.resolve())


def test_clickbench_generator_manifest_uses_the_target_as_the_hits_folder(tmp_path):
    from lakebench.datagen import ClickBenchDataGenerator

    hits = tmp_path / "hits"
    hits.mkdir()
    _write_parquet(hits / "hits_0.parquet", 2)
    manifest = ClickBenchDataGenerator(str(hits)).dataset_manifest()
    assert manifest.generation_scale is None
    assert manifest.location == str(tmp_path)
    assert [table.name for table in manifest.tables] == ["hits"]
    assert manifest.table("hits").files == ("hits_0.parquet",) and manifest.table("hits").row_count == 2
    assert manifest.generator.identity_parameters == {"source_folder": "athena_partitioned"}


# scale resolution ---------------------------------------------------------------------------


@pytest.mark.parametrize("benchmark_id", ["tpch", "tpcds"])
def test_strict_mode_accepts_pinned_scales_and_rejects_others(benchmark_id):
    for scale in (1000, 10000, 1000.0):
        resolution = resolve_query_scale(benchmark_id, scale, STRICT)
        assert resolution.query_scale == resolution.generation_scale == int(scale)
        assert resolution.fallback is False
    for scale in (1, 100, 0.01, None):
        with pytest.raises(ScaleMismatchError, match="allow_fallback"):
            resolve_query_scale(benchmark_id, scale, STRICT)


def test_fallback_is_explicit_and_recorded():
    resolution = resolve_query_scale("tpch", 1, ALLOW_FALLBACK)
    assert (resolution.generation_scale, resolution.query_scale, resolution.fallback) == (1, 1000, True)
    assert "SF1000" in resolution.reason
    assert resolution.to_metadata() == {
        "query_scale_mode": "allow_fallback",
        "query_scale": "1000",
        "query_scale_fallback": "true",
    }
    manifest = _manifest(query_scale_resolution=resolution.to_dict())
    restored = DatasetManifest.from_json(manifest.to_json())
    assert restored.query_scale_resolution["fallback"] is True
    assert type(resolution).from_dict(resolution.to_dict()) == resolution


def test_scale_free_benchmarks_and_reference_scales():
    for benchmark_id in ("clickbench", "dbolympics"):
        resolution = resolve_query_scale(benchmark_id, None if benchmark_id == "clickbench" else 1, STRICT)
        assert resolution.query_scale is None and resolution.fallback is False
    assert resolve_query_scale("dbolympics", 100).reference_scale == 100
    assert resolve_query_scale("dbolympics", 3).reference_scale is None
    assert resolve_query_scale("tpch", 1000).reference_scale is None


def test_resolver_accepts_classes_and_rejects_bad_input():
    from lakebench.benchmarks import TPCDS

    assert resolve_query_scale(TPCDS, 1000).benchmark_id == "tpcds"
    with pytest.raises(ValueError, match="mode"):
        resolve_query_scale("tpch", 1000, "loose")
    with pytest.raises(ValueError):
        resolve_query_scale("tpch", 0, ALLOW_FALLBACK)
    with pytest.raises(ValueError, match="Unknown benchmark"):
        resolve_query_scale("tpcx", 1)


def _tpch(**kwargs):
    from lakebench.benchmarks import TPCH
    from lakebench.engines.duckdb import DuckDB
    from tests.conftest import _uninitialized_engine

    return TPCH(
        engine=_uninitialized_engine(DuckDB),
        scenario_name="scale",
        query_list=["q1"],
        input_parquet_folder_uri="file:///tmp/tpch",
        **kwargs,
    )


def test_benchmark_default_keeps_legacy_fallback(caplog):
    with caplog.at_level(logging.WARNING, logger="lakebench.benchmarks.tpch.tpch"):
        benchmark = _tpch(scale_factor=1)
    assert benchmark.query_scale_factor == 1000
    assert benchmark.query_scale_resolution is None
    assert "query_set_scale_mode" not in benchmark.engine.extended_engine_metadata
    assert "Falling back to SF1000" in caplog.text


def test_benchmark_strict_mode_rejects_mismatch_and_fallback_is_recorded():
    with pytest.raises(ScaleMismatchError):
        _tpch(scale_factor=1, query_scale_mode="strict")
    strict = _tpch(scale_factor=1000, query_scale_mode="strict")
    assert strict.query_scale_factor == 1000
    fallback = _tpch(scale_factor=1, query_scale_mode="allow_fallback", dataset_manifest_id="abc")
    assert fallback.query_scale_factor == 1000
    assert fallback.query_scale_resolution.fallback is True
    assert fallback.engine.extended_engine_metadata["query_set_scale_mode"] == "allow_fallback"
    assert fallback.dataset_manifest_id == "abc"


def test_manifest_id_and_scale_resolution_reach_attempt_records(monkeypatch):
    import sys
    from types import SimpleNamespace

    from lakebench.benchmarks import TPCH
    from lakebench.engines import E6Data
    from lakebench.engines import e6data as engine_module
    from tests.test_benchmark_runner_facade import FakeConnection

    monkeypatch.setitem(sys.modules, "e6data_python_connector", SimpleNamespace(Connection=FakeConnection))
    monkeypatch.setattr(E6Data, "verify_dependencies", classmethod(lambda cls: None))
    monkeypatch.setattr(engine_module, "version", lambda package: "2.3.15")
    engine = E6Data(host="h", username="u", password="p", catalog_name="c", schema_name="tpch")
    manifest = _manifest()
    benchmark = TPCH(
        engine=engine,
        scenario_name="manifest",
        query_list=["q1"],
        scale_factor=1,
        query_scale_mode="allow_fallback",
        dataset_manifest_id=manifest.manifest_id,
    )
    from lakebench.execution import RunPlan

    benchmark.run(mode="query", plan=RunPlan())
    (attempt,) = benchmark.last_run_result.attempts
    assert attempt.dataset_manifest_id == manifest.manifest_id
    assert benchmark.last_run_result.workload["metadata"]["query_scale_fallback"] == "true"
