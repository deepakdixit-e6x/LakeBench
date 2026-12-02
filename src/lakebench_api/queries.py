"""Benchmark queries as data: the exact SQL a run would execute, without running it.

`describe_queries(benchmark_id, scale=..., engine_id=..., mode=...)` returns the query set
for a scale (with the query-parameter scale actually used and whether it is a fallback), the
execution order for the mode, the generator provenance, and per query the canonical source
text with its sha256. With ``engine_id`` it also renders each query for that engine (its SQL
dialect and registered rewrite rules, recorded per query). Rendering never connects: the
engine object is built without running its constructor, and no engine SDK is imported.
"""

from __future__ import annotations

import contextlib
import hashlib
import importlib.resources
import json
import logging
import math
import threading
from typing import Any, Iterable, Optional

from .descriptors import QueryDescriptor, QuerySetDescriptor

MODES = ("query", "power_test")
_TPC = ("tpch", "tpcds")
SUPPORTED_BENCHMARKS = ("tpch", "tpcds", "clickbench", "dbolympics")
#: Engines whose constructor always clears catalog_name, so a run never qualifies with it.
_CLEARS_CATALOG = {"clickhouse"}
_MANIFEST_FIELDS = {
    "tpch": (
        "tpch_specification_version",
        "qgen_version",
        "release_output",
        "rng_seed",
        "stream",
        "ansi_mode",
        "qgen_sha256",
        "distributions_sha256",
        "query_stream_sha256",
        "query_count",
    ),
    "tpcds": (
        "tpcds_tools_version",
        "rng_seed",
        "qualification_mode",
        "dialect",
        "dsqgen_sha256",
        "templates_list_sha256",
        "query_stream_sha256",
        "query_count",
    ),
}


class QueryError(ValueError):
    """Unknown benchmark, engine, mode, query or scale."""


def _benchmark_class(benchmark_id: str):
    from .registry import get_benchmark_spec, load_object

    if benchmark_id not in SUPPORTED_BENCHMARKS:
        raise QueryError(f"describe_queries supports {', '.join(SUPPORTED_BENCHMARKS)}; not {benchmark_id!r}.")
    try:
        spec = get_benchmark_spec(benchmark_id)
    except KeyError as error:
        raise QueryError(str(error)) from error
    return load_object(spec.benchmark_class_path)


def _check_scale(benchmark_id: str, scale: Optional[float]) -> Optional[float]:
    if scale is None:
        return None
    if isinstance(scale, bool) or not isinstance(scale, (int, float)) or not math.isfinite(scale) or scale <= 0:
        raise QueryError("scale must be a positive number.")
    if benchmark_id == "clickbench":
        raise QueryError("ClickBench is a fixed dataset; omit scale.")
    if benchmark_id == "dbolympics" and int(scale) != scale:
        raise QueryError("dbOlympics scales are whole numbers.")
    return int(scale) if float(scale).is_integer() else float(scale)


def _order(benchmark_class, mode: str, stream: Optional[int] = None) -> list[tuple[Optional[str], str]]:
    """``(progress, query_id)`` in execution order: registry order, or a power-test stream."""
    streams = getattr(benchmark_class, "QUERY_STREAMS", ())
    if mode == "power_test" and streams:
        number = benchmark_class.POWER_TEST_STREAM if stream is None else stream
        return list(benchmark_class._query_plan_for_stream(number))
    return [(None, name) for name in benchmark_class.QUERY_REGISTRY]


def _resolve_sequence(benchmark_class, benchmark_id: str, mode: str, sequence: Optional[str]):
    """``(mode, stream, sequence_id, note)`` for a ``sequence`` id from `BenchmarkDescriptor.query_sequences`."""
    from .benchmarks._common import query_sequences

    available = {seq.sequence_id: seq for seq in query_sequences(benchmark_class)}
    if sequence is None:
        streams = getattr(benchmark_class, "QUERY_STREAMS", ()) or ()
        if mode == "power_test" and streams:
            sequence = f"stream_{benchmark_class.POWER_TEST_STREAM}"
        else:
            sequence = "query"
        chosen = available[sequence]
        return mode, chosen.stream, sequence, None
    if sequence not in available:
        raise QueryError(f"Unknown {benchmark_id} sequence {sequence!r}. Known: {', '.join(available)}.")
    chosen = available[sequence]
    note = None if chosen.runnable else chosen.description
    return chosen.mode, chosen.stream, sequence, note


def _tpc_package(benchmark_id: str, query_scale: int) -> str:
    return f"lakebench.benchmarks.{benchmark_id}.resources.queries.canonical.sf{query_scale}"


def _source_text(benchmark_id: str, query_id: str, query_scale: Optional[int]) -> bytes:
    if benchmark_id in _TPC:
        return (
            importlib.resources.files(_tpc_package(benchmark_id, query_scale)).joinpath(f"{query_id}.sql").read_bytes()
        )
    if benchmark_id == "clickbench":
        package = "lakebench.benchmarks.clickbench.resources.queries.canonical"
        return importlib.resources.files(package).joinpath(f"{query_id}.sql").read_bytes()
    from lakebench.benchmarks.dbolympics._resources import resource_bytes

    return resource_bytes(f"workload/queries/{query_id}.sql")


def _provenance(benchmark_id: str, query_scale: Optional[int]) -> dict[str, Any]:
    if benchmark_id in _TPC:
        manifest = json.loads(
            importlib.resources.files(_tpc_package(benchmark_id, query_scale))
            .joinpath("generation_manifest.json")
            .read_text("utf-8")
        )
        provenance = {key: manifest[key] for key in _MANIFEST_FIELDS[benchmark_id] if key in manifest}
        provenance["scale_factor"] = manifest["scale_factor"]
        provenance["generator"] = "qgen" if benchmark_id == "tpch" else "dsqgen"
        return provenance
    if benchmark_id == "clickbench":
        package = "lakebench.benchmarks.clickbench.resources.queries.canonical"
        manifest = json.loads(importlib.resources.files(package).joinpath("source_manifest.json").read_text("utf-8"))
        keys = ("upstream_repository", "upstream_path", "upstream_commit", "upstream_blob_sha", "upstream_url")
        return {key: manifest[key] for key in keys if key in manifest}
    from lakebench.benchmarks.dbolympics._resources import source_manifest

    manifest = source_manifest()
    keys = ("upstream_repository", "upstream_commit", "snapshot", "reference_scales")
    return {key: manifest[key] for key in keys if key in manifest}


class _DropScaleFallbackWarning(logging.Filter):
    """Drops the fallback warning only for records logged by this thread (others are untouched)."""

    def __init__(self, thread_id: int):
        super().__init__()
        self.thread_id = thread_id

    def filter(self, record: logging.LogRecord) -> bool:
        return record.thread != self.thread_id or "does not have a matching" not in str(record.msg)


@contextlib.contextmanager
def _quiet_scale_fallback():
    """The fallback is reported in the descriptor; the benchmark's run-time warning is noise here."""
    loggers = [logging.getLogger(f"lakebench.benchmarks.{name}.{name}") for name in _TPC]
    quiet = _DropScaleFallbackWarning(threading.get_ident())
    for logger in loggers:
        logger.addFilter(quiet)
    try:
        yield
    finally:
        for logger in loggers:
            logger.removeFilter(quiet)


def _render_engine(engine_class, catalog: Optional[str], schema: Optional[str]):
    """An engine object for rendering only: its constructor (and any connection) never runs."""
    engine = engine_class.__new__(engine_class)
    engine.version = "render-only"
    engine.cost_per_vcore_hour = None
    engine.cost_per_hour = None
    engine.extended_engine_metadata = {}
    engine.storage_options = {}
    engine.schema_or_working_directory_uri = "file:///lakebench-render-only"
    engine.runtime = "render_only"
    engine.operating_system = "unknown"
    engine.catalog_name = catalog
    engine.schema_name = schema
    engine.get_total_cores = lambda: 1
    engine.get_compute_size = lambda: "render-only"
    return engine


def describe_queries(
    benchmark_id: str,
    *,
    scale: Optional[float] = None,
    engine_id: Optional[str] = None,
    mode: str = "query",
    catalog: Optional[str] = None,
    schema: Optional[str] = None,
    queries: Optional[Iterable[str]] = None,
    query_set: Any = None,
    sequence: Optional[str] = None,
) -> QuerySetDescriptor:
    """The queries a run of ``benchmark_id`` would execute, in order, optionally rendered for an engine.

    ``sequence`` picks one of `BenchmarkDescriptor.query_sequences` (``query``, ``stream_<n>``);
    it sets the mode, so ``mode`` must stay at its default or agree with it. Streams other than
    the power test's are listed for inspection: their order is official, their query text is the
    stored stream 0 output (``sequence_note`` says so).

    ``scale`` is the data's generation scale. TPC-H/TPC-DS ship query parameters for SF1000
    and SF10000; other scales (and ``None``) use the SF1000 set and report
    ``query_fallback=True``. ``catalog``/``schema`` qualify table names when rendering.
    ``queries`` describes a run with that query list: caller order, duplicates kept, ``"*"``
    expanded, no stream progress (as the runner executes an explicit list). Engines that read
    tables by path (embedded) take no ``catalog``/``schema``; ClickHouse takes no ``catalog``.
    Benchmark/engine pairs a run would refuse (e.g. dbOlympics on Snowflake) raise `QueryError`.
    """
    if mode not in MODES:
        raise QueryError(f"mode must be one of: {', '.join(MODES)}.")
    if query_set is not None:
        if sequence not in (None, "as_listed"):
            raise QueryError("A custom query set has one sequence: its manifest order ('as_listed').")
        return _describe_custom(benchmark_id, query_set, scale, engine_id, mode, catalog, schema, queries)
    benchmark_class = _benchmark_class(benchmark_id)
    if queries is not None and not isinstance(queries, str):
        queries = list(queries)  # iterated more than once below
    explicit_list = queries is not None and not isinstance(queries, str) and queries != ["*"]
    if sequence == "as_listed":
        if not explicit_list:
            raise QueryError("sequence 'as_listed' describes an explicit queries list; pass queries=[...].")
        sequence = None
    elif sequence is not None and explicit_list:
        raise QueryError("Pass either sequence or an explicit queries list (described as listed), not both.")
    requested_mode = mode
    streams = getattr(benchmark_class, "QUERY_STREAMS", ()) or ()
    mode, stream, sequence_id, sequence_note = _resolve_sequence(benchmark_class, benchmark_id, mode, sequence)
    if sequence is not None and requested_mode != mode:
        if not streams and requested_mode in benchmark_class.MODE_REGISTRY:
            # Without streams, power_test runs the registry order: 'query' describes it too.
            mode = requested_mode
        elif requested_mode != "query":
            raise QueryError(f"sequence {sequence!r} is a {mode} sequence, not {requested_mode}.")
    if mode not in benchmark_class.MODE_REGISTRY:
        raise QueryError(f"{benchmark_id} has no {mode} mode.")
    scale = _check_scale(benchmark_id, scale)

    from lakebench.dataset.scale import ALLOW_FALLBACK, resolve_query_scale

    resolution = resolve_query_scale(benchmark_id, scale, ALLOW_FALLBACK)
    query_scale = int(resolution.query_scale) if resolution.query_scale is not None else None

    if isinstance(queries, str):
        raise QueryError("queries must be a list of query IDs, e.g. ['q1'].")
    wanted = None if queries is None else list(queries)
    if wanted is None or wanted == ["*"]:
        order = _order(benchmark_class, mode, stream)
    else:
        sequence_id, stream, sequence_note = "as_listed", None, None
        # A run with an explicit query_list executes it as given: caller order, duplicates
        # kept, '*' expanded to the registry, no stream progress (as `_LoadAndQuery` does).
        expanded = []
        for name in wanted:
            expanded.extend(benchmark_class.QUERY_REGISTRY if name == "*" else [name])
        unknown = sorted(set(expanded) - set(benchmark_class.QUERY_REGISTRY))
        if not expanded or unknown:
            raise QueryError(f"Unknown {benchmark_id} queries: {', '.join(unknown) or '(none given)'}.")
        order = [(None, name) for name in expanded]

    render = None
    dialect = None
    benchmark = None
    if engine_id is not None:
        from .registry import get_engine_spec, load_object

        try:
            engine_spec = get_engine_spec(engine_id)
        except KeyError as error:
            raise QueryError(str(error)) from error
        engine_class = load_object(engine_spec.engine_class_path)
        dialect = engine_class.SQLGLOT_DIALECT
        registered = tuple(getattr(benchmark_class, "BENCHMARK_IMPL_REGISTRY", {}) or ())
        if registered and not issubclass(engine_class, registered):
            raise QueryError(f"{benchmark_id} does not run on {engine_id}.")
        # Follow the engine's own rules: embedded engines and ClickHouse never qualify with these.
        if engine_spec.mode == "embedded" and (catalog or schema):
            raise QueryError(f"{engine_id} reads tables by path; it takes no catalog or schema.")
        if engine_id in _CLEARS_CATALOG and catalog:
            raise QueryError(f"{engine_id} takes a schema (database) but no catalog.")
        if benchmark_id == "dbolympics":
            from lakebench.engines.e6data import E6Data

            if issubclass(engine_class, E6Data):
                dialect = "e6data (dbOlympics renderer, Spark-based)"
        if benchmark_id == "dbolympics":

            def render(name: str):
                sql = benchmark_class.render_query(name, engine_class, schema=schema, catalog=catalog)
                return sql, ()

        else:
            engine = _render_engine(engine_class, catalog, schema)
            kwargs: dict[str, Any] = {}
            if benchmark_id in _TPC:
                kwargs = {"scale_factor": scale, "query_scale_mode": ALLOW_FALLBACK}
            with _quiet_scale_fallback():
                benchmark = benchmark_class(engine=engine, scenario_name="describe-queries", **kwargs)

            def render(name: str):
                sql = benchmark._return_query_definition(name)
                rules = getattr(benchmark, "_applied_query_normalizers", {}).get(name) or ()
                return sql, tuple(str(rule) for rule in rules)

    described = []
    for position, (progress, name) in enumerate(order, start=1):
        source = _source_text(benchmark_id, name, query_scale)
        rendered, rules = render(name) if render is not None else (None, ())
        described.append(
            QueryDescriptor(
                query_id=name,
                position=position,
                progress=progress,
                source_sql=source.decode("utf-8"),
                source_sha256=hashlib.sha256(source).hexdigest(),
                rendered_sql=rendered,
                applied_rules=rules,
            )
        )
    return QuerySetDescriptor(
        benchmark_id=benchmark_id,
        mode=mode,
        generation_scale=scale,
        query_scale=query_scale,
        query_fallback=bool(resolution.fallback),
        scale_note=resolution.reason,
        reference_answers=resolution.reference_scale is not None,
        engine_id=engine_id,
        dialect=dialect,
        catalog=catalog,
        schema=schema,
        provenance=_provenance(benchmark_id, query_scale),
        queries=tuple(described),
        sequence_id=sequence_id,
        stream=stream,
        sequence_note=sequence_note,
    )


def _describe_custom(benchmark_id, source, scale, engine_id, mode, catalog, schema, queries):
    """A custom query set described like a built-in one: the set's order, source and rendered SQL."""
    from .query_sets import QuerySetError, _check_engine_pair, _engine_classes, load_query_set, render_custom_query

    _benchmark_class(benchmark_id)
    scale = _check_scale(benchmark_id, scale)
    try:
        query_set = load_query_set(source)
    except QuerySetError as error:
        raise QueryError(str(error)) from error
    if query_set.benchmark_id != benchmark_id:
        raise QueryError(f"The query set is for {query_set.benchmark_id}, not {benchmark_id}.")
    selected = list(query_set.queries)
    if queries is not None:
        if isinstance(queries, str):
            raise QueryError("queries must be a list of query IDs, e.g. ['q1'].")
        by_id = {q.query_id: q for q in query_set.queries}
        expanded = []
        for name in queries:
            expanded.extend(by_id if name == "*" else [name])
        unknown = sorted(set(expanded) - set(by_id))
        if not expanded or unknown:
            raise QueryError(f"Unknown queries in {query_set.name}: {', '.join(unknown) or '(none given)'}.")
        selected = [by_id[name] for name in expanded]
    dialect = None
    engine = None
    if engine_id is not None:
        (spec, cls) = _engine_classes([engine_id])[engine_id]
        problem = _check_engine_pair(query_set, engine_id, spec, cls, catalog, schema)
        if problem:
            raise QueryError(problem + ".")
        engine = (spec, cls)
        dialect = cls.SQLGLOT_DIALECT
        from lakebench.engines.e6data import E6Data

        if benchmark_id == "dbolympics" and issubclass(cls, E6Data):
            dialect = "e6data (dbOlympics renderer, Spark-based)"
    described = []
    for position, query in enumerate(selected, start=1):
        rendered, rules = None, ()
        if engine is not None:
            try:
                rendered, rules, _ = render_custom_query(
                    query_set, query, engine_id, engine[0], engine[1], catalog=catalog, schema=schema
                )
            except Exception as error:
                raise QueryError(f"{query.query_id}: cannot render for {engine_id}: {error}") from error
        described.append(
            QueryDescriptor(
                query_id=query.query_id,
                position=position,
                progress=None,
                source_sql=query.sql,
                source_sha256=query.source_sha256,
                rendered_sql=rendered,
                applied_rules=tuple(rules),
            )
        )
    return QuerySetDescriptor(
        benchmark_id=benchmark_id,
        mode=mode,
        generation_scale=scale,
        query_scale=None,
        query_fallback=False,
        scale_note="custom query set: no scale-dependent parameters",
        reference_answers=False,
        engine_id=engine_id,
        dialect=dialect,
        catalog=catalog,
        schema=schema,
        provenance={"query_set": query_set.identity(), "description": query_set.description},
        queries=tuple(described),
        sequence_id="as_listed",
    )
