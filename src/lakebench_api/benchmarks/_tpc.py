"""Shared descriptor logic for the qgen-generated TPC-H and TPC-DS query sets."""

from __future__ import annotations

from ..descriptors import BenchmarkDescriptor
from ._common import POSITIVE_SCALE, describe_load_and_query, resource_set_hash, sql_files


def describe_tpc(
    benchmark_class: type, *, benchmark_id: str, display_name: str, upstream_source: str
) -> BenchmarkDescriptor:
    resources = f"lakebench.benchmarks.{benchmark_id}.resources"
    queries = tuple(
        (f"sf{scale}/{name}", f"sf{scale}/{name}.sql")
        for scale in benchmark_class.QUERY_SET_SCALE_FACTORS
        for name in benchmark_class.QUERY_REGISTRY
    )
    return describe_load_and_query(
        benchmark_class,
        benchmark_id=benchmark_id,
        display_name=display_name,
        upstream_source=upstream_source,
        # Canonical DDL plus its partitioned/clustered/simple variants.
        schema_hash=resource_set_hash(f"{resources}.ddl.canonical", sql_files(f"{resources}.ddl.canonical")),
        query_set_hash=resource_set_hash(f"{resources}.queries.canonical", queries),
        templated=True,
        generation_scales=POSITIVE_SCALE,
    )
