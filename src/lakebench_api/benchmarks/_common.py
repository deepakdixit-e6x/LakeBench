"""Shared helpers for benchmark descriptors.

Hash definition (schema_hash and query_set_hash): for each resource, the line
``"<name>\\t<sha256 hex of the file bytes>\\n"``; lines are sorted and joined, and
the result is the sha256 hex of that UTF-8 text. Resource bytes are hashed as
committed (``.gitattributes`` pins LF for canonical benchmark sources), so the
per-file digests match the bundled source/generation manifests.
"""

from __future__ import annotations

import hashlib
import importlib.resources
from functools import lru_cache
from typing import Iterable

from ..descriptors import STREAM_PARAMETERS_NOTE, BenchmarkDescriptor, QuerySequence, ScaleRange
from ._generators import generator_descriptors

#: TPC data generators accept any scale factor greater than zero.
POSITIVE_SCALE = ScaleRange(minimum=0, exclusive_minimum=True)


def file_sha256(package: str, relative: str) -> str:
    return hashlib.sha256(importlib.resources.files(package).joinpath(relative).read_bytes()).hexdigest()


@lru_cache(maxsize=None)
def resource_set_hash(package: str, entries: tuple[tuple[str, str], ...]) -> str:
    """Hashes ``(name, relative path)`` resources under ``package`` per the module definition."""
    lines = sorted(f"{name}\t{file_sha256(package, relative)}\n" for name, relative in entries)
    return hashlib.sha256("".join(lines).encode("utf-8")).hexdigest()


def sql_files(package: str, directory: str = "") -> tuple[tuple[str, str], ...]:
    """Every ``*.sql`` file directly in ``directory`` of ``package``, named by file name."""
    root = importlib.resources.files(package)
    if directory:
        root = root.joinpath(directory)
    prefix = f"{directory}/" if directory else ""
    return tuple(
        sorted(
            (item.name, prefix + item.name) for item in root.iterdir() if item.is_file() and item.name.endswith(".sql")
        )
    )


def template_count(benchmark_class: type) -> int:
    """Executable queries minus extra template variants (TPC-DS q14a/q14b count as one template)."""
    variants = getattr(benchmark_class, "QUERY_TEMPLATE_VARIANTS", {})
    return len(benchmark_class.QUERY_REGISTRY) - sum(len(names) - 1 for names in variants.values())


def describe_load_and_query(
    benchmark_class: type,
    *,
    benchmark_id: str,
    display_name: str,
    upstream_source: str,
    schema_hash: str,
    query_set_hash: str,
    templated: bool,
    generation_scales: ScaleRange | None,
    reference_scales: Iterable[int] = (),
) -> BenchmarkDescriptor:
    """Descriptor for `_LoadAndQuery` benchmarks, with counts and modes read from the class registries."""
    return BenchmarkDescriptor(
        benchmark_id=benchmark_id,
        display_name=display_name,
        upstream_source=upstream_source,
        upstream_version=benchmark_class.VERSION,
        schema_hash=schema_hash,
        query_set_hash=query_set_hash,
        table_count=len(benchmark_class.TABLE_REGISTRY),
        template_query_count=template_count(benchmark_class) if templated else None,
        executable_query_count=len(benchmark_class.QUERY_REGISTRY),
        query_streams=tuple(str(number) for number in range(len(getattr(benchmark_class, "QUERY_STREAMS", ())))),
        generation_scales=generation_scales,
        canonical_query_scales=tuple(getattr(benchmark_class, "QUERY_SET_SCALE_FACTORS", None) or ()),
        reference_scales=tuple(reference_scales),
        workload_modes=tuple(benchmark_class.MODE_REGISTRY),
        generators=generator_descriptors(benchmark_id),
        query_sequences=query_sequences(benchmark_class),
    )


def build_with_kwargs(benchmark_class: type, engine, config):
    if "engine" in config:
        from ..config_schema import ConfigError, ConfigIssue

        raise ConfigError(
            benchmark_class.__name__,
            (ConfigIssue("engine", "pass the engine as the engine argument, not in config"),),
            kind="benchmark",
        )
    return benchmark_class(engine=engine, **config)


def query_sequences(benchmark_class: type) -> tuple[QuerySequence, ...]:
    """``query`` (registry order) plus one sequence per stored power-test stream."""
    registry = len(benchmark_class.QUERY_REGISTRY)
    streams = getattr(benchmark_class, "QUERY_STREAMS", ()) or ()
    power_stream = getattr(benchmark_class, "POWER_TEST_STREAM", None)
    same_order = "" if streams else "; power_test runs the same order"
    sequences = [
        QuerySequence(
            sequence_id="query",
            mode="query",
            stream=None,
            query_count=registry,
            runnable=True,
            description=f"All queries in registry order (q1..qN){same_order}.",
        )
    ]
    for number in range(len(streams)):
        plan = benchmark_class._query_plan_for_stream(number)
        runnable = number == power_stream
        description = f"Official TPC stream {number} order ({len(streams[number])} templates)."
        if runnable:
            description += " The order power_test runs."
        else:
            description += " " + STREAM_PARAMETERS_NOTE
        sequences.append(
            QuerySequence(
                sequence_id=f"stream_{number}",
                mode="power_test",
                stream=number,
                query_count=len(plan),
                runnable=runnable,
                description=description,
            )
        )
    return tuple(sequences)
