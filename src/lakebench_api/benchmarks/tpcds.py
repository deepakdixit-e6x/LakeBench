from __future__ import annotations

from ..registry import BenchmarkSpec
from ._common import build_with_kwargs
from ._tpc import describe_tpc


def describe(benchmark_class: type):
    return describe_tpc(
        benchmark_class, benchmark_id="tpcds", display_name="TPC-DS", upstream_source="https://www.tpc.org/tpcds/"
    )


SPEC = BenchmarkSpec(
    benchmark_id="tpcds",
    benchmark_class_path="lakebench.benchmarks.tpcds:TPCDS",
    describe=describe,
    build=build_with_kwargs,
)
