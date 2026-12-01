from __future__ import annotations

import importlib.resources
import json

from ..registry import BenchmarkSpec
from ._common import build_with_kwargs, describe_load_and_query, resource_set_hash

QUERIES = "lakebench.benchmarks.clickbench.resources.queries.canonical"
DDL = "lakebench.benchmarks.clickbench.resources.ddl.canonical"


def describe(benchmark_class: type):
    manifest = json.loads(
        importlib.resources.files(QUERIES).joinpath(benchmark_class.QUERY_SET_MANIFEST_FILE_NAME).read_text("utf-8")
    )
    return describe_load_and_query(
        benchmark_class,
        benchmark_id="clickbench",
        display_name="ClickBench",
        upstream_source=manifest["upstream_repository"],
        schema_hash=resource_set_hash(DDL, ((benchmark_class.DDL_FILE_NAME, benchmark_class.DDL_FILE_NAME),)),
        query_set_hash=resource_set_hash(
            QUERIES, tuple((name, f"{name}.sql") for name in benchmark_class.QUERY_REGISTRY)
        ),
        # Fixed upstream query list, not generated from templates.
        templated=False,
        # The dataset is a single fixed download; there is no scale factor.
        generation_scales=None,
    )


SPEC = BenchmarkSpec(
    benchmark_id="clickbench",
    benchmark_class_path="lakebench.benchmarks.clickbench:ClickBench",
    describe=describe,
    build=build_with_kwargs,
)
