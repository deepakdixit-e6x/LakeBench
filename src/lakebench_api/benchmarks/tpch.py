from __future__ import annotations

from ..registry import BenchmarkSpec
from ._common import build_with_kwargs
from ._tpc import describe_tpc


def describe(benchmark_class: type):
    return describe_tpc(
        benchmark_class, benchmark_id="tpch", display_name="TPC-H", upstream_source="https://www.tpc.org/tpch/"
    )


SPEC = BenchmarkSpec(
    benchmark_id="tpch",
    benchmark_class_path="lakebench.benchmarks.tpch:TPCH",
    describe=describe,
    build=build_with_kwargs,
)
