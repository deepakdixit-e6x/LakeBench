"""Descriptor serialization and benchmark descriptor facts (tasks 3.2, 3.5)."""

import hashlib
import importlib.resources
import json

import pytest

api = pytest.importorskip("lakebench_api", reason="lakebench_api requires Python 3.10+")
common = pytest.importorskip("lakebench_api.benchmarks._common")


@pytest.fixture(scope="module")
def benchmarks():
    return {descriptor.benchmark_id: descriptor for descriptor in api.describe_benchmarks()}


@pytest.mark.parametrize(
    "benchmark_id, templates, executable, tables",
    [
        ("tpch", 22, 22, 8),
        ("tpcds", 99, 103, 24),
        ("clickbench", None, 43, 1),
        ("dbolympics", None, 409, 251),
    ],
)
def test_benchmark_counts(benchmarks, benchmark_id, templates, executable, tables):
    descriptor = benchmarks[benchmark_id]
    assert descriptor.template_query_count == templates
    assert descriptor.executable_query_count == executable
    assert descriptor.table_count == tables


def test_benchmark_ids_and_scales(benchmarks):
    assert sorted(benchmarks) == ["clickbench", "dbolympics", "tpcds", "tpch"]
    for benchmark_id in ("tpch", "tpcds"):
        descriptor = benchmarks[benchmark_id]
        assert descriptor.canonical_query_scales == (1000, 10000)
        assert descriptor.reference_scales == ()
        assert descriptor.generation_scales == api.ScaleRange(minimum=0, exclusive_minimum=True)
        assert descriptor.workload_modes == ("load", "query", "power_test", "load_and_query")
    assert len(benchmarks["tpch"].query_streams) == 41
    assert len(benchmarks["tpcds"].query_streams) == 21
    assert benchmarks["tpch"].upstream_version == "3.0.1"
    assert benchmarks["tpcds"].upstream_version == "4.0.0"

    dbolympics = benchmarks["dbolympics"]
    assert dbolympics.reference_scales == (1, 10, 100, 1000)
    assert dbolympics.workload_modes == ("query", "power_test")
    assert dbolympics.generation_scales == api.ScaleRange(minimum=1, integer_only=True)
    assert dbolympics.canonical_query_scales == ()

    clickbench = benchmarks["clickbench"]
    assert clickbench.generation_scales is None
    assert clickbench.query_streams == ()


# Golden hashes: a change means canonical schema or query sources changed. Update them
# only together with the source change, so result provenance stays comparable.
EXPECTED_HASHES = {
    "tpch": (
        "5b6aac62321dce67d49988750f0b112ccc4f9c13de8439ac5660dea52b3e3331",
        "424e2fbb66e10c4f35db2e87f13581c759b704da04c67f1ec8e35baad9c5a47e",
    ),
    "tpcds": (
        "357b04cdd4795468c94657960cad04c67b847c7e6efc90005e7a5bc5dea2abd5",
        "51492a93d756bac809f9cb27fe018a6b1e107ace7fcc3cdff8e9557fa531c229",
    ),
    "clickbench": (
        "dca767f65f023add6cf43fc5201edc0196f370c00c15210422a49811465c3cb5",
        "3f46e0abb270abf304f75884df44125ed510de26c72fc0515b9c7a1e1fe7a6d1",
    ),
    "dbolympics": (
        "6280ef14bbb8073efd6f37b537d2adc83d404ba4b448413b145b0bcf682f4038",
        "ce7070fb592801ecf92bbdfe8fdac05d39fc1b28c82f0e4c8f8ca672b642c915",
    ),
}


@pytest.mark.parametrize("benchmark_id", sorted(EXPECTED_HASHES))
def test_hashes_are_stable(benchmarks, benchmark_id):
    descriptor = benchmarks[benchmark_id]
    assert (descriptor.schema_hash, descriptor.query_set_hash) == EXPECTED_HASHES[benchmark_id]


def test_hash_definition_is_order_independent():
    package = "lakebench.benchmarks.clickbench.resources.queries.canonical"
    entries = (("q1", "q1.sql"), ("q2", "q2.sql"))
    common.resource_set_hash.cache_clear()
    forward = common.resource_set_hash(package, entries)
    backward = common.resource_set_hash(package, tuple(reversed(entries)))
    lines = sorted(f"{name}\t{common.file_sha256(package, relative)}\n" for name, relative in entries)
    assert forward == backward == hashlib.sha256("".join(lines).encode()).hexdigest()


def _manifest(package, name):
    return json.loads(importlib.resources.files(package).joinpath(name).read_text("utf-8"))


@pytest.mark.parametrize("benchmark_id", ["tpch", "tpcds"])
@pytest.mark.parametrize("scale", [1000, 10000])
def test_tpc_query_files_match_generation_manifest(benchmark_id, scale):
    package = f"lakebench.benchmarks.{benchmark_id}.resources.queries.canonical"
    manifest = _manifest(package, f"sf{scale}/generation_manifest.json")
    expected = {entry["query"]: entry["ansi_sha256"] for entry in manifest["queries"]}
    actual = {name: common.file_sha256(package, f"sf{scale}/{name}.sql") for name in expected}
    assert actual == expected


def test_clickbench_query_files_match_source_manifest():
    package = "lakebench.benchmarks.clickbench.resources.queries.canonical"
    manifest = _manifest(package, "source_manifest.json")
    for file_name, digest in manifest["sha256"].items():
        assert common.file_sha256(package, file_name) == digest


def test_dbolympics_resources_match_source_manifest():
    package = "lakebench.benchmarks.dbolympics.resources"
    manifest = _manifest(package, "source_manifest.json")
    hashed = [
        relative
        for relative in manifest["sha256"]
        if relative.startswith(("workload/queries/", "schema/ddl/")) or relative == "schema/schema.json"
    ]
    assert len(hashed) >= 409
    for relative in hashed:
        assert common.file_sha256(package, relative) == manifest["sha256"][relative]


def test_benchmark_descriptor_round_trip_and_deterministic_json(benchmarks):
    for descriptor in benchmarks.values():
        text = descriptor.to_json()
        assert text == descriptor.to_json()
        data = json.loads(text)
        assert data["descriptor_version"] == api.DESCRIPTOR_VERSION
        assert list(data) == sorted(data)
        assert api.BenchmarkDescriptor.from_dict(data) == descriptor


def test_engine_descriptor_round_trip(monkeypatch):
    for descriptor in api.describe_engines():
        data = json.loads(descriptor.to_json())
        data["field_from_a_newer_minor_version"] = {"ignored": True}
        assert api.EngineDescriptor.from_dict(data) == descriptor


def test_unknown_descriptor_version_is_rejected(benchmarks):
    data = benchmarks["tpch"].to_dict()
    data["descriptor_version"] = 2
    with pytest.raises(ValueError, match="descriptor_version"):
        api.BenchmarkDescriptor.from_dict(data)
