"""Canonical benchmark facts for dataset manifests and checks.

Schema hash definition (shared with the ``lakebench_api`` benchmark descriptors,
ADR-0001 decision 5): for each resource, the line
``"<name>\\t<sha256 hex of the file bytes>\\n"``; lines are sorted and joined, and the
result is the sha256 hex of that UTF-8 text. Resources are hashed as committed.

Schema resources per benchmark: TPC ``ddl/canonical/*.sql`` (canonical plus variants),
ClickBench canonical ``ddl.sql``, dbOlympics ``schema/schema.json`` and
``schema/ddl/*.sql``.

Python 3.8 has no ``importlib.resources.files``; resources are then read from the
package directory on disk (LakeBench is never imported from a zip).
"""

from __future__ import annotations

import hashlib
import importlib
import importlib.resources
import importlib.util
import json
import os
from functools import lru_cache
from typing import Dict, List, Optional, Tuple

BENCHMARK_IDS = ("clickbench", "dbolympics", "tpcds", "tpch")

_CLASS_NAMES = {"clickbench": "ClickBench", "dbolympics": "DBOlympics", "tpcds": "TPCDS", "tpch": "TPCH"}
_DBOLYMPICS = "lakebench.benchmarks.dbolympics.resources"

#: Published row count of the ClickBench ``hits`` dataset (athena / athena_partitioned).
CLICKBENCH_HITS_ROWS = 99997497

#: TPC-H 3.0.1 clause 4.2.5: fixed cardinalities and per-SF cardinalities. ``lineitem``
#: has no exact formula (it is about 6,000,000 x SF), so its count is not defined here.
TPCH_FIXED_ROWS = {"nation": 25, "region": 5}
TPCH_ROWS_PER_SF = {
    "supplier": 10000,
    "customer": 150000,
    "part": 200000,
    "partsupp": 800000,
    "orders": 1500000,
}


def check_benchmark_id(benchmark_id: str) -> str:
    if benchmark_id not in BENCHMARK_IDS:
        raise ValueError(f"Unknown benchmark '{benchmark_id}'. Known benchmarks: {', '.join(BENCHMARK_IDS)}.")
    return benchmark_id


def _package_dir(package: str) -> str:
    spec = importlib.util.find_spec(package)
    if spec is None or not spec.submodule_search_locations:
        raise ModuleNotFoundError(f"Resource package not found: {package}")
    return list(spec.submodule_search_locations)[0]


def read_resource(package: str, relative: str) -> bytes:
    if hasattr(importlib.resources, "files"):  # Python 3.9+
        return importlib.resources.files(package).joinpath(relative).read_bytes()
    with open(os.path.join(_package_dir(package), *relative.split("/")), "rb") as resource:
        return resource.read()


def _list_files(package: str, directory: str = "") -> List[str]:
    if hasattr(importlib.resources, "files"):
        root = importlib.resources.files(package)
        if directory:
            root = root.joinpath(directory)
        return [item.name for item in root.iterdir() if item.is_file()]
    root_dir = os.path.join(_package_dir(package), *directory.split("/")) if directory else _package_dir(package)
    return [name for name in os.listdir(root_dir) if os.path.isfile(os.path.join(root_dir, name))]


def sql_files(package: str, directory: str = "") -> Tuple[Tuple[str, str], ...]:
    """Every ``*.sql`` file directly in ``directory`` of ``package``, as ``(name, relative path)``."""
    prefix = f"{directory}/" if directory else ""
    return tuple(sorted((name, prefix + name) for name in _list_files(package, directory) if name.endswith(".sql")))


def file_sha256(package: str, relative: str) -> str:
    return hashlib.sha256(read_resource(package, relative)).hexdigest()


@lru_cache(maxsize=None)
def resource_set_hash(package: str, entries: Tuple[Tuple[str, str], ...]) -> str:
    """Hashes ``(name, relative path)`` resources under ``package`` per the module definition."""
    lines = sorted(f"{name}\t{file_sha256(package, relative)}\n" for name, relative in entries)
    return hashlib.sha256("".join(lines).encode("utf-8")).hexdigest()


def _ddl_package(benchmark_id: str) -> str:
    return f"lakebench.benchmarks.{benchmark_id}.resources.ddl.canonical"


def canonical_schema_resources(benchmark_id: str) -> Tuple[str, Tuple[Tuple[str, str], ...]]:
    """``(package, entries)`` hashed into the canonical schema identity of ``benchmark_id``."""
    check_benchmark_id(benchmark_id)
    if benchmark_id in ("tpch", "tpcds"):
        package = _ddl_package(benchmark_id)
        return package, sql_files(package)
    if benchmark_id == "clickbench":
        ddl = benchmark_class("clickbench").DDL_FILE_NAME
        return _ddl_package("clickbench"), ((ddl, ddl),)
    schema = (("schema/schema.json", "schema/schema.json"),) + tuple(
        (f"schema/ddl/{name}", relative) for name, relative in sql_files(_DBOLYMPICS, "schema/ddl")
    )
    return _DBOLYMPICS, schema


def canonical_schema_hash(benchmark_id: str) -> str:
    """The canonical schema hash, equal to ``lakebench_api`` ``BenchmarkDescriptor.schema_hash``."""
    package, entries = canonical_schema_resources(benchmark_id)
    return resource_set_hash(package, entries)


def benchmark_class(benchmark_id: str):
    """The core benchmark class (imported lazily; engine SDKs are not imported)."""
    check_benchmark_id(benchmark_id)
    module = importlib.import_module(f"lakebench.benchmarks.{benchmark_id}")
    return getattr(module, _CLASS_NAMES[benchmark_id])


def benchmark_version(benchmark_id: str) -> str:
    return benchmark_class(benchmark_id).VERSION


def table_names(benchmark_id: str) -> List[str]:
    return list(benchmark_class(benchmark_id).TABLE_REGISTRY)


@lru_cache(maxsize=1)
def dbolympics_schema() -> dict:
    return json.loads(read_resource(_DBOLYMPICS, "schema/schema.json"))


@lru_cache(maxsize=1)
def dbolympics_source_manifest() -> dict:
    return json.loads(read_resource(_DBOLYMPICS, "source_manifest.json"))


@lru_cache(maxsize=None)
def expected_schema(benchmark_id: str) -> Dict[str, Tuple[Tuple[str, object], ...]]:
    """Canonical ``{table: ((column, TypeInfo), ...)}`` with lower-case table and column names."""
    from . import _types

    check_benchmark_id(benchmark_id)
    if benchmark_id == "dbolympics":
        return {
            table["name"].lower(): tuple(
                (column["name"].lower(), _types.from_dbolympics(column["type"])) for column in table["columns"]
            )
            for table in dbolympics_schema()["tables"]
        }
    from lakebench.utils.schema_utils import table_schemas_from_ddl

    ddl = read_resource(_ddl_package(benchmark_id), benchmark_class(benchmark_id).DDL_FILE_NAME).decode("utf-8")
    return {
        table: tuple((column, _types.from_sqlglot(data_type)) for column, data_type in columns)
        for table, columns in table_schemas_from_ddl(ddl, dialect="spark").items()
    }


def expected_row_counts(benchmark_id: str, scale: Optional[float]) -> Dict[str, Optional[int]]:
    """Exact row counts where the benchmark defines them for ``scale``; ``None`` where it does not.

    ``scale`` is the generation scale the caller states. It is never inferred from data,
    paths or schema names (LB-DATA-03); with ``scale=None`` only scale-independent counts
    are defined.
    """
    tables = table_names(benchmark_id)
    counts: Dict[str, Optional[int]] = {table: None for table in tables}
    if benchmark_id == "tpch":
        counts.update(TPCH_FIXED_ROWS)
        if scale is not None and scale > 0:
            for table, per_sf in TPCH_ROWS_PER_SF.items():
                exact = per_sf * scale
                if abs(exact - round(exact)) < 1e-6:
                    counts[table] = int(round(exact))
    elif benchmark_id == "tpcds":
        from lakebench.datagen._tpcds_rs import _TPCDSRsDataGenerator as model

        # Exact only at the scale factors the TPC-DS scaling model defines; between them
        # the generator interpolates, so other scales stay undefined here.
        if scale is not None and scale > 0 and scale in model.DEFINED_SCALE_FACTORS:
            for table in list(model.ROW_COUNT_SCALING) + ["inventory"]:
                counts[table] = model._expected_row_count(table, scale)
    elif benchmark_id == "clickbench":
        counts["hits"] = CLICKBENCH_HITS_ROWS
    else:
        # Lookup tables carry their static rows in schema.json, at every scale.
        for table in dbolympics_schema()["tables"]:
            if "rows" in table:
                counts[table["name"]] = len(table["rows"])
    return counts


def alternative_row_counts(benchmark_id: str, scale: Optional[float]) -> Dict[str, Tuple[int, ...]]:
    """Other valid exact row counts, for tables where valid generators disagree at ``scale``.

    `expected_row_counts` gives LakeBench's own generator's count; checks also accept these.
    TPC-DS ``reason``: tpcgen-cli ``--compat c`` writes 75 rows at every scale, while DuckDB's
    dsdgen (and ``--compat trino``) scales it (35 at SF1).
    """
    if benchmark_id != "tpcds" or scale is None or scale <= 0:
        return {}
    from lakebench.datagen._tpcds_rs import _TPCDSRsDataGenerator as model

    if scale not in model.DEFINED_SCALE_FACTORS:
        return {}
    index = model.DEFINED_SCALE_FACTORS.index(scale)
    expected = model._expected_row_count("reason", scale)
    others = sorted({series[index] for series in model.REASON_ROWS_BY_GENERATOR.values()} - {expected})
    return {"reason": tuple(others)} if others else {}
