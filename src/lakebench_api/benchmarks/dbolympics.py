from __future__ import annotations

from ..descriptors import BenchmarkDescriptor, ScaleRange
from ..registry import BenchmarkSpec
from ._common import build_with_kwargs, query_sequences, resource_set_hash, sql_files
from ._generators import generator_descriptors

RESOURCES = "lakebench.benchmarks.dbolympics.resources"


def describe(benchmark_class: type) -> BenchmarkDescriptor:
    from lakebench.benchmarks.dbolympics._resources import source_manifest

    manifest = source_manifest()
    schema = (("schema/schema.json", "schema/schema.json"),) + tuple(
        (f"schema/ddl/{name}", relative) for name, relative in sql_files(RESOURCES, "schema/ddl")
    )
    queries = tuple((name, f"workload/queries/{name}.sql") for name in benchmark_class.QUERY_REGISTRY)
    return BenchmarkDescriptor(
        benchmark_id="dbolympics",
        display_name="dbOlympics",
        upstream_source=manifest["upstream_repository"],
        upstream_version=benchmark_class.VERSION,
        schema_hash=resource_set_hash(RESOURCES, schema),
        query_set_hash=resource_set_hash(RESOURCES, queries),
        table_count=len(benchmark_class.TABLE_REGISTRY),
        # Fixed upstream query files, not generated from templates.
        template_query_count=None,
        executable_query_count=len(benchmark_class.QUERY_REGISTRY),
        query_streams=(),
        # The pinned generator accepts any positive integer scale factor.
        generation_scales=ScaleRange(minimum=1, integer_only=True),
        canonical_query_scales=(),
        reference_scales=tuple(manifest["reference_scales"]),
        workload_modes=tuple(benchmark_class.MODE_REGISTRY),
        generators=generator_descriptors("dbolympics"),
        query_sequences=query_sequences(benchmark_class),
    )


SPEC = BenchmarkSpec(
    benchmark_id="dbolympics",
    benchmark_class_path="lakebench.benchmarks.dbolympics:DBOlympics",
    describe=describe,
    build=build_with_kwargs,
)
