"""Service catalog document and the `describe` command (base image discovery without engine SDKs)."""

import json
import os
import subprocess
import sys

import pytest

pytestmark = pytest.mark.skipif(sys.version_info < (3, 10), reason="lakebench_api requires Python 3.10+")

SDK_ROOTS = (
    "duckdb",
    "datafusion",
    "snowflake",
    "trino",
    "e6data_python_connector",
    "clickhouse_connect",
    "databricks",
    "pyspark",
    "polars",
    "daft",
)


def _all_images(**overrides):
    import lakebench_api as lb

    images = {"base": "registry.example/lakebench-runner@sha256:" + "0" * 64}
    for descriptor in lb.describe_engines():
        extra = descriptor.dependencies.install_extra
        images[extra] = f"registry.example/lakebench-runner@sha256:{extra}"
    images.update(overrides)
    return images


def _cli(*args, timeout=120):
    return subprocess.run(
        [sys.executable, "-m", "lakebench_api", *args],
        capture_output=True,
        text=True,
        timeout=timeout,
        env=dict(os.environ),
    )


def test_catalog_contains_every_section_and_is_deterministic():
    import lakebench_api as lb
    from lakebench_api.service_catalog import dumps

    first = lb.build_service_catalog()
    assert dumps(first) == dumps(lb.build_service_catalog())
    assert first["schema"] == lb.SERVICE_CATALOG_FORMAT == "lakebench.service_catalog/1"
    assert first["descriptor_version"] == lb.DESCRIPTOR_VERSION
    assert [e["engine_id"] for e in first["engines"]] == [d.engine_id for d in lb.describe_engines()]
    assert [b["benchmark_id"] for b in first["benchmarks"]] == [d.benchmark_id for d in lb.describe_benchmarks()]
    assert len(first["catalog_providers"]) == len(lb.describe_catalogs())
    assert first["qualification"]["format"] == lb.QUALIFICATION_FORMAT
    assert len(first["qualification"]["cells"]) == len(lb.describe_compatibility())
    assert first["dataset_checks"] == lb.describe_dataset_checks()
    assert "images" not in first
    # Every engine carries its config JSON Schema, so a non-Python service can validate configs.
    assert all(e["config_schema"].get("$schema") for e in first["engines"])
    # The serialized catalog round-trips through the descriptor readers.
    for engine in json.loads(dumps(first))["engines"]:
        assert lb.EngineDescriptor.from_dict(engine).engine_id == engine["engine_id"]


def test_images_map_each_engine_to_the_image_for_its_extra():
    import lakebench_api as lb

    images = _all_images()
    catalog = lb.build_service_catalog(images)
    mapped = catalog["images"]["engines"]
    assert set(mapped) == {d.engine_id for d in lb.describe_engines()}
    assert catalog["images"]["base"] == images["base"]
    # Starburst Galaxy runs in the trino image.
    assert mapped["starburst_galaxy"] == {"extra": "trino", "image": images["trino"]}
    assert mapped["trino"]["image"] == images["trino"]


def test_images_must_cover_every_engine():
    import lakebench_api as lb

    images = _all_images()
    del images["trino"]
    with pytest.raises(lb.ServiceCatalogError, match="starburst_galaxy.*trino|trino"):
        lb.build_service_catalog(images)


def test_images_can_carry_readable_tags():
    import lakebench_api as lb

    digests = _all_images(dataset="registry.example/lakebench-runner@sha256:" + "1" * 64)
    images = {k: {"image": v, "tag": f"registry.example/lakebench-runner:1.0-{k}"} for k, v in digests.items()}
    catalog = lb.build_service_catalog(images)["images"]
    # The pinned reference stays where it was; the tag is added beside it.
    assert catalog["base"] == digests["base"] and catalog["dataset"] == digests["dataset"]
    assert catalog["engines"]["starburst_galaxy"] == {
        "extra": "trino",
        "image": digests["trino"],
        "tag": "registry.example/lakebench-runner:1.0-trino",
    }
    assert catalog["tags"] == {k: f"registry.example/lakebench-runner:1.0-{k}" for k in digests}
    assert set(catalog["loaders"].values()) == {digests["dataset"]}
    # Plain strings still work and add no tags.
    assert "tags" not in lb.build_service_catalog(digests)["images"]


@pytest.mark.parametrize(
    "images",
    [
        ["not", "a", "mapping"],
        {"duckdb": ""},
        {"duckdb": 3},
        {"duckdb": {"tag": "x:1"}},
        {"duckdb": {"image": "x@sha256:1", "tag": ""}},
        {"duckdb": {"image": "x@sha256:1", "digest": "y"}},
    ],
)
def test_malformed_images_are_rejected(images):
    import lakebench_api as lb

    with pytest.raises(lb.ServiceCatalogError):
        lb.build_service_catalog(images)


def test_describe_catalog_writes_file_without_importing_engine_sdks(tmp_path):
    images_file = tmp_path / "images.json"
    images_file.write_text(json.dumps(_all_images()))
    out = tmp_path / "catalog.json"
    code = (
        "import sys\n"
        "from lakebench_api.describe import main\n"
        f"rc = main(['catalog', '--images', {str(images_file)!r}, '--output', {str(out)!r}])\n"
        f"loaded = sorted(m for m in sys.modules if m.split('.')[0] in {SDK_ROOTS!r})\n"
        "print(rc, loaded)\n"
    )
    proc = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=120)
    assert proc.returncode == 0, proc.stderr
    assert proc.stdout.strip() == "0 []"
    catalog = json.loads(out.read_text())
    assert catalog["schema"] == "lakebench.service_catalog/1"
    assert catalog["images"]["engines"]["e6data"]["extra"] == "e6data"


@pytest.mark.parametrize(
    "what, check",
    [
        ("engines", lambda data: isinstance(data, list) and data[0]["engine_id"]),
        ("benchmarks", lambda data: isinstance(data, list) and data[0]["benchmark_id"]),
        ("catalog-providers", lambda data: isinstance(data, list) and data[0]["provider_id"]),
        ("qualification", lambda data: data["format"] == "lakebench.qualification/1"),
        ("dataset-checks", lambda data: "manifest_schema" in data),
    ],
)
def test_describe_sections_print_json(what, check):
    proc = _cli("describe", what)
    assert proc.returncode == 0, proc.stderr
    assert check(json.loads(proc.stdout))


def test_describe_rejects_bad_input(tmp_path):
    assert _cli("describe", "engines", "--images", "x.json").returncode == 2
    assert _cli("describe", "nonsense").returncode == 2
    missing = _cli("describe", "catalog", "--images", str(tmp_path / "missing.json"))
    assert missing.returncode == 4 and "Invalid input" in missing.stderr
    incomplete = tmp_path / "images.json"
    incomplete.write_text(json.dumps({"duckdb": "img@sha256:1"}))
    proc = _cli("describe", "catalog", "--images", str(incomplete))
    assert proc.returncode == 4 and "No image for engine" in proc.stderr and proc.stdout == ""


def test_entrypoint_dispatch_keeps_the_original_job_interface(tmp_path):
    assert _cli("--help").returncode == 0
    assert _cli().returncode == 2
    assert _cli("bogus").returncode == 2
    missing = str(tmp_path / "missing-job.json")
    # Both forms reach the runner, which reports the unreadable job file as invalid (exit 4).
    for args in (("run", "--job", missing), ("--job", missing)):
        proc = _cli(*args)
        assert proc.returncode == 4 and "Invalid job" in proc.stderr, args


def test_describe_review_edge_cases(tmp_path):
    # Not UTF-8: reported as invalid input, not a traceback.
    bad = tmp_path / "bad.json"
    bad.write_bytes(b"\xff\xfe{}")
    proc = _cli("describe", "catalog", "--images", str(bad))
    assert proc.returncode == 4 and "Invalid input" in proc.stderr and "Traceback" not in proc.stderr

    # --output into a missing directory fails with exit 5 and leaves nothing behind.
    target = tmp_path / "missing-dir" / "catalog.json"
    proc = _cli("describe", "engines", "--output", str(target))
    assert proc.returncode == 5 and not target.parent.exists()

    # --output replaces an existing file with the complete document, readable by others.
    out = tmp_path / "engines.json"
    out.write_text("stale")
    assert _cli("describe", "engines", "--output", str(out)).returncode == 0
    assert json.loads(out.read_text())[0]["engine_id"]
    assert out.stat().st_mode & 0o777 == 0o644
    assert [p.name for p in tmp_path.iterdir() if p.name.startswith(".describe-")] == []


def test_describe_tolerates_a_reader_that_closes_early():
    proc = subprocess.run(
        f"{sys.executable} -m lakebench_api describe catalog | head -c 1",
        shell=True,
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert proc.stdout == "{"
    assert "Broken pipe" not in proc.stderr and "Traceback" not in proc.stderr


def test_run_usage_names_the_entrypoint():
    proc = _cli("run")
    assert proc.returncode == 2
    assert "python -m lakebench_api run" in proc.stderr and "__main__.py" not in proc.stderr


def test_bundled_images_file_is_used_without_an_images_argument(tmp_path, monkeypatch):
    import lakebench_api as lb

    images = _all_images(dataset="registry.example/lakebench-runner@sha256:" + "1" * 64)
    del images["base"]  # a base image cannot carry its own digest
    bundled = {k: {"image": v, "tag": f"registry.example/lakebench-runner:1.0-{k}"} for k, v in images.items()}
    path = tmp_path / "images.json"
    path.write_text(json.dumps(bundled))
    monkeypatch.setenv("LAKEBENCH_IMAGES_FILE", str(path))

    assert lb.bundled_images() == bundled
    catalog = lb.build_service_catalog()["images"]
    assert catalog["engines"]["e6data"] == {
        "extra": "e6data",
        "image": images["e6data"],
        "tag": "registry.example/lakebench-runner:1.0-e6data",
    }
    assert catalog["dataset"] == images["dataset"] and "base" not in catalog
    # An explicit mapping wins over the bundled one.
    explicit = _all_images()
    assert lb.build_service_catalog(explicit)["images"]["engines"]["e6data"]["image"] == explicit["e6data"]
    # The CLI reads the same file.
    proc = _cli("describe", "catalog")
    assert proc.returncode == 0, proc.stderr
    assert json.loads(proc.stdout)["images"]["engines"]["trino"]["tag"].endswith("1.0-trino")


def test_bundled_images_absent_or_unreadable(tmp_path, monkeypatch):
    import lakebench_api as lb

    monkeypatch.setenv("LAKEBENCH_IMAGES_FILE", str(tmp_path / "missing.json"))
    with pytest.warns(UserWarning, match="is not a file"):
        assert lb.bundled_images() is None
        assert "images" not in lb.build_service_catalog()

    bad = tmp_path / "bad.json"
    bad.write_text("{not json")
    monkeypatch.setenv("LAKEBENCH_IMAGES_FILE", str(bad))
    with pytest.warns(UserWarning, match="unreadable images file"):
        assert "images" not in lb.build_service_catalog()
    proc = _cli("describe", "catalog")
    assert proc.returncode == 0 and "images" not in json.loads(proc.stdout)


def test_bundled_images_need_not_cover_every_engine(tmp_path, monkeypatch):
    import lakebench_api as lb

    partial = {"e6data": "registry.example/lakebench-runner@sha256:e6data"}
    path = tmp_path / "images.json"
    path.write_text(json.dumps(partial))
    monkeypatch.setenv("LAKEBENCH_IMAGES_FILE", str(path))
    # Baked mapping: uncovered engines are left out. Explicit mapping: still strict.
    assert set(lb.build_service_catalog()["images"]["engines"]) == {"e6data"}
    with pytest.raises(lb.ServiceCatalogError, match="No image for engine"):
        lb.build_service_catalog(partial)
