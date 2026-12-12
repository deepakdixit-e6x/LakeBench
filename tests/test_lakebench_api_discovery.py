"""T-01: discovery without optional SDKs, network access or environment/credential reads."""

import json
import subprocess
import sys
import textwrap

import pytest

api = pytest.importorskip("lakebench_api", reason="lakebench_api requires Python 3.10+")

SDK_MODULES = (
    "clickhouse_connect",
    "e6data_python_connector",
    "snowflake",
    "databricks",
    "datafusion",
    "duckdb",
    "deltalake",
    "pandas",
    "requests",
    "jsonschema",
    "trino",
    "pyspark",
    "grpc",
)

# Runs in a fresh interpreter so modules imported by other tests cannot hide an import.
# Core `lakebench` is imported before the guards: its own import-time side effects
# (fsspec reads its config environment variables) are not part of discovery.
SCRIPT = textwrap.dedent(
    """
    import importlib.abc, json, os, socket, sys

    SDK_MODULES = {sdk_modules!r}
    BLOCK = {block!r}

    class AbsentSDKs(importlib.abc.MetaPathFinder):
        def find_spec(self, name, path=None, target=None):
            if name.split(".")[0] in SDK_MODULES:
                raise ModuleNotFoundError(name)
            return None

    if BLOCK:
        sys.meta_path.insert(0, AbsentSDKs())

    import lakebench.benchmarks, lakebench.engines  # noqa: E401
    import lakebench_api

    def forbidden(*args, **kwargs):
        raise AssertionError("discovery touched the network")

    class NoEnvironment(dict):
        def _fail(self, *args, **kwargs):
            raise AssertionError("discovery read the environment")
        __getitem__ = get = __contains__ = __iter__ = keys = items = values = copy = _fail

    socket.socket = forbidden
    socket.create_connection = forbidden
    socket.getaddrinfo = forbidden
    os.environ = NoEnvironment()
    os.getenv = forbidden

    engines = lakebench_api.describe_engines()
    benchmarks = lakebench_api.describe_benchmarks()
    available = lakebench_api.describe_engines(include_unavailable=False)
    cells = lakebench_api.describe_compatibility()
    catalogs = lakebench_api.describe_catalogs()
    print(json.dumps({{
        "engines": {{d.engine_id: d.dependencies.installed for d in engines}},
        "available": [d.engine_id for d in available],
        "benchmarks": [d.benchmark_id for d in benchmarks],
        "loaded_sdks": sorted(m for m in sys.modules if m.split(".")[0] in SDK_MODULES),
        "json_bytes": len("".join(d.to_json() for d in engines + benchmarks)),
        "cells": len(cells),
        "catalogs": [c.provider_id for c in catalogs],
    }}))
    """
)


def _discover(block):
    script = SCRIPT.format(sdk_modules=SDK_MODULES, block=block)
    completed = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=120)
    assert completed.returncode == 0, completed.stderr
    return json.loads(completed.stdout.strip().splitlines()[-1])


def test_discovery_without_optional_sdks():
    result = _discover(block=True)
    assert result["engines"] == {
        "clickhouse": False,
        "databricks_sql_warehouse": False,
        "datafusion": False,
        "duckdb": False,
        "e6data": False,
        "lakeserve": False,
        "snowflake": False,
        "starburst_galaxy": False,
        "trino": False,
    }
    assert result["available"] == []
    assert result["benchmarks"] == ["clickbench", "dbolympics", "tpcds", "tpch"]
    assert result["loaded_sdks"] == []
    assert result["json_bytes"] > 0
    assert result["cells"] > 0
    assert "unity_catalog_oss" in result["catalogs"]


def test_discovery_does_not_import_installed_sdks():
    result = _discover(block=False)
    assert sorted(result["engines"]) == [
        "clickhouse",
        "databricks_sql_warehouse",
        "datafusion",
        "duckdb",
        "e6data",
        "lakeserve",
        "snowflake",
        "starburst_galaxy",
        "trino",
    ]
    assert result["loaded_sdks"] == []


def test_dependency_status_names_missing_modules_and_extra(monkeypatch):
    spec = api.registry.get_engine_spec("databricks_sql_warehouse")
    monkeypatch.setattr(api.registry, "module_available", lambda name: name != "databricks.sql")
    status = api.registry.dependency_status(spec)
    assert status == api.DependencyStatus(
        installed=False, missing_modules=("databricks.sql",), install_extra="databricks_sql_warehouse"
    )


def test_submodule_lookup_does_not_import_parent_package(tmp_path, monkeypatch):
    package = tmp_path / "lakebench_probe_pkg"
    (package / "sub").mkdir(parents=True)
    (package / "__init__.py").write_text("raise RuntimeError('parent package imported')\n")
    (package / "sub" / "__init__.py").write_text("")
    monkeypatch.syspath_prepend(str(tmp_path))
    assert api.registry.module_available("lakebench_probe_pkg.sub")
    assert not api.registry.module_available("lakebench_probe_pkg.missing")
    assert "lakebench_probe_pkg" not in sys.modules


def test_engine_descriptors_are_sorted_and_versioned():
    descriptors = api.describe_engines()
    assert [d.engine_id for d in descriptors] == [
        "clickhouse",
        "databricks_sql_warehouse",
        "datafusion",
        "duckdb",
        "e6data",
        "lakeserve",
        "snowflake",
        "starburst_galaxy",
        "trino",
    ]
    for descriptor in descriptors:
        assert descriptor.descriptor_version == 1
        assert descriptor.spec_version == 1
        assert descriptor.config_schema["$id"] == f"lakebench:engine/{descriptor.engine_id}/config/1"
    clickhouse = descriptors[0]
    assert (clickhouse.mode, clickhouse.flavor, clickhouse.sql_rendering_profile) == (
        "remote",
        "remote_http",
        "clickhouse",
    )
    assert clickhouse.capabilities.supports_load is False and clickhouse.capabilities.table_formats == ()
    e6data = descriptors[4]
    assert (e6data.mode, e6data.flavor, e6data.sql_rendering_profile) == ("remote", "remote_cluster", "spark")
    assert e6data.capabilities.supports_load is False
    assert descriptors[3].mode == "embedded"
    datafusion = descriptors[2]
    assert (datafusion.mode, datafusion.sql_rendering_profile) == ("embedded", "postgres")
    assert (datafusion.capabilities.streaming, datafusion.capabilities.cancellation) == ("batches", "cooperative")
    snowflake = next(d for d in descriptors if d.engine_id == "snowflake")
    lakeserve = next(d for d in descriptors if d.engine_id == "lakeserve")
    assert (lakeserve.mode, lakeserve.flavor, lakeserve.sql_rendering_profile) == ("remote", "lakeserve", "spark")
    assert lakeserve.capabilities.supports_load is False and lakeserve.capabilities.table_formats == ()
    assert (snowflake.mode, snowflake.flavor, snowflake.sql_rendering_profile) == ("remote", "warehouse", "snowflake")
    assert snowflake.capabilities.supports_load is False and snowflake.capabilities.table_formats == ()
