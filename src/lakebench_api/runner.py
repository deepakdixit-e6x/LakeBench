"""
Runner entrypoint for external job executors (task 7.3, T-10).

The benchmarking service starts this in a Docker container (later a Kubernetes pod) with a job
file; nothing here knows about Docker, Kubernetes or the service. A plain Python script calling
`run_job()` gets the same workload behaviour.

    python -m lakebench_api.runner --job job.json --events events.jsonl --result result.json

Dataset jobs (generate and/or load data, no engine) use ``datagen``/``load`` sections instead
of ``engine``/``workload``; see `lakebench_api.dataset_jobs`.

Job file (`lakebench.job/1`)::

    {
      "schema": "lakebench.job/1",
      "run_id": "optional",
      "engine": {"id": "duckdb", "config": {...}},
      "workload": {"benchmark": {"id": "tpch", "mode": "power_test", "config": {...}}}
               | {"custom_sql": {"workload_id": "pov", "queries": [{"id": "q1", "sql": "..."}]}},
      "plan": {"warmup_runs": 0, "repetitions": 1, "query_timeout_s": 600, ...},
      "session_settings": {...}
    }

Secret values are never put in the job file: values in `engine.config`,
`workload.benchmark.config` and `session_settings` may be `{"$env": "NAME"}`, resolved from the
environment inside the runner. Resolved string values of at least 6 characters are treated as
secrets and replaced by "***" in every string of every event and of the result (shorter values,
such as ports, are not secrets and are not scrubbed).

Exit codes: 0 completed, 1 completed with failed queries, 2 run failed, 3 cancelled,
4 invalid job or configuration, 5 unexpected runner error.

SIGTERM/SIGINT during the query phase cancel the running query and let the run finish its
bookkeeping (exit 3, result written). Outside the query phase (connecting, loading) or on a
second signal, the runner stops at once with exit 3 and a result without attempts.
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import logging
import os
import signal
import sys
import threading
from datetime import datetime, timezone
from typing import Any, Callable, Mapping, Optional, Sequence

from lakebench.execution import (
    CancellationToken,
    Event,
    RunPlan,
    WorkloadRunner,
    custom_sql_workload,
    open_session,
)
from lakebench.execution.records import dumps

from . import create_benchmark, create_engine
from .config_schema import ConfigError

logger = logging.getLogger(__name__)

JOB_SCHEMA = "lakebench.job/1"
RESULT_SCHEMA = "lakebench.job_result/1"

EXIT_CODES = {"completed": 0, "completed_with_failures": 1, "failed": 2, "cancelled": 3}
EXIT_INVALID_JOB = 4
EXIT_RUNNER_ERROR = 5

_PLAN_FIELDS = {
    "warmup_runs",
    "repetitions",
    "order",
    "seed",
    "stop_on_error",
    "query_timeout_s",
    "capture",
    "max_attempts",
    "observer_policy",
}


#: Resolved `$env` values shorter than this are not treated as secrets (see module docstring).
MIN_SECRET_LENGTH = 6


class JobError(ValueError):
    """The job file is invalid; nothing was run."""


def resolve_env_refs(value: Any, environ: Mapping[str, str], secrets: list) -> Any:
    """Replaces `{"$env": "NAME"}` with the environment value and remembers it as a secret."""
    if isinstance(value, Mapping):
        if set(value) == {"$env"}:
            name = value["$env"]
            if not isinstance(name, str) or name not in environ:
                raise JobError(f"Environment variable referenced by the job is not set: {name!r}")
            secrets.append(environ[name])
            return environ[name]
        return {key: resolve_env_refs(item, environ, secrets) for key, item in value.items()}
    if isinstance(value, list):
        return [resolve_env_refs(item, environ, secrets) for item in value]
    return value


def _secret_values(secrets: Sequence[Any]) -> list:
    return sorted({s for s in secrets if isinstance(s, str) and len(s) >= MIN_SECRET_LENGTH}, key=len, reverse=True)


def _scrub(text: str, secrets: Sequence[Any]) -> str:
    for secret in _secret_values(secrets):
        text = text.replace(secret, "***")
    return text


def _scrub_obj(value: Any, secrets: Sequence[Any]) -> Any:
    """Scrubs secrets from string values (and keys) of a JSON-like structure, never from its syntax."""
    if not _secret_values(secrets):
        return value
    if isinstance(value, str):
        return _scrub(value, secrets)
    if isinstance(value, Mapping):
        return {_scrub_obj(k, secrets): _scrub_obj(v, secrets) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_scrub_obj(v, secrets) for v in value]
    return value


def _scrub_event(event: Event, secrets: Sequence[Any]) -> Event:
    if not _secret_values(secrets):
        return event
    return dataclasses.replace(event, payload=_scrub_obj(dict(event.payload), secrets))


def _plan(job: Mapping[str, Any]) -> RunPlan:
    plan = job.get("plan") or {}
    if not isinstance(plan, Mapping):
        raise JobError("'plan' must be an object.")
    unknown = set(plan) - _PLAN_FIELDS
    if unknown:
        raise JobError(f"Unknown plan fields: {sorted(unknown)}")
    try:
        return RunPlan(**plan)
    except (TypeError, ValueError) as error:
        raise JobError(f"Invalid plan: {error}") from error


def validate_job(job: Any) -> None:
    if not isinstance(job, Mapping) or job.get("schema") != JOB_SCHEMA:
        raise JobError(f"Job must be an object with schema {JOB_SCHEMA!r}.")
    from .dataset_jobs import DatasetJobError, is_dataset_job, validate_dataset_job

    if is_dataset_job(job):
        try:
            validate_dataset_job(job)
        except DatasetJobError as error:
            raise JobError(str(error)) from error
        return
    engine = job.get("engine")
    if not isinstance(engine, Mapping) or not isinstance(engine.get("id"), str):
        raise JobError("'engine' must be an object with an 'id'.")
    if not isinstance(engine.get("config", {}), Mapping):
        raise JobError("'engine.config' must be an object.")
    workload = job.get("workload")
    if not isinstance(workload, Mapping) or len(set(workload) & {"benchmark", "custom_sql", "query_set"}) != 1:
        raise JobError("'workload' must contain exactly one of 'benchmark', 'custom_sql' or 'query_set'.")
    if "query_set" in workload:
        _query_set_source(workload["query_set"])
    if "benchmark" in workload:
        benchmark = workload["benchmark"]
        if not isinstance(benchmark, Mapping) or not isinstance(benchmark.get("id"), str):
            raise JobError("'workload.benchmark' must be an object with an 'id'.")
        if not isinstance(benchmark.get("config", {}), Mapping):
            raise JobError("'workload.benchmark.config' must be an object.")
        if benchmark.get("mode") == "load":
            raise JobError("mode 'load' runs no queries; the runner supports query modes only.")
    if "custom_sql" in workload:
        custom = workload["custom_sql"]
        if not isinstance(custom, Mapping) or not isinstance(custom.get("queries"), list):
            raise JobError("'workload.custom_sql' must be an object with a 'queries' list.")
    if not isinstance(job.get("session_settings", {}) or {}, Mapping):
        raise JobError("'session_settings' must be an object.")
    _plan(job)


def _query_set_source(spec: Any):
    """The query set source of ``workload.query_set``: an inline manifest or a path (folder/zip)."""
    if not isinstance(spec, Mapping) or len(set(spec) & {"manifest", "path"}) != 1:
        raise JobError(
            "'workload.query_set' must contain exactly one of 'manifest' (inline) or 'path' (folder or zip)."
        )
    unknown = set(spec) - {"manifest", "path", "benchmark_id"}
    if unknown:
        raise JobError(f"Unknown workload.query_set fields: {sorted(unknown)}")
    if "manifest" in spec and not isinstance(spec["manifest"], Mapping):
        raise JobError("'workload.query_set.manifest' must be an object.")
    if "path" in spec and (not isinstance(spec["path"], str) or not spec["path"]):
        raise JobError("'workload.query_set.path' must be a folder or zip path.")
    return spec.get("manifest") if "manifest" in spec else spec["path"]


def _query_set_workload(spec: Mapping[str, Any], engine_id: str, engine) -> Any:
    """Loads, checks and renders the set for the job's engine; every problem is an invalid-job error.

    Returns ``(query_set, workload, rendered_sql_by_id, engine_dialect)``.
    """
    from lakebench.execution import QuerySpec, Workload

    from .queries import QueryError
    from .query_sets import (
        QuerySetError,
        _check_engine_pair,
        _engine_classes,
        benchmark_schema,
        load_query_set,
        query_problems,
        render_custom_query,
    )

    try:
        query_set = load_query_set(_query_set_source(spec))
    except QuerySetError as error:
        raise JobError(str(error)) from error
    if spec.get("benchmark_id") not in (None, query_set.benchmark_id):
        raise JobError(f"The query set is for {query_set.benchmark_id}, not {spec['benchmark_id']}.")
    # The same per-query checks as validate_query_set: a set that does not validate never runs.
    schema_map = benchmark_schema(query_set.benchmark_id)
    invalid = [f"{q.query_id}: {problem}" for q in query_set.queries for problem in query_problems(q, schema_map)]
    if invalid:
        raise JobError(f"Query set {query_set.name} is invalid:\n" + "\n".join(invalid))
    try:
        (engine_spec, engine_class) = _engine_classes([engine_id], require_dependencies=True)[engine_id]
    except QueryError as error:
        raise JobError(str(error)) from error
    catalog = getattr(engine, "catalog_name", None) if engine is not None else None
    schema = getattr(engine, "schema_name", None) if engine is not None else None
    problem = _check_engine_pair(query_set, engine_id, engine_spec, engine_class, None, None)
    if problem:
        raise JobError(problem + ".")
    specs, problems, rendered_by_id = [], [], {}
    for query in query_set.queries:
        try:
            rendered, rules, is_override = render_custom_query(
                query_set, query, engine_id, engine_spec, engine_class, catalog=catalog, schema=schema
            )
        except Exception as error:
            problems.append(f"{query.query_id}: {type(error).__name__}: {error}")
            continue
        rendered_by_id[query.query_id] = rendered
        specs.append(QuerySpec.from_sql(query.query_id, rendered, source_sql=query.sql, source_dialect=query.dialect))
    if problems:
        raise JobError(f"Query set {query_set.name} does not render for {engine_id}:\n" + "\n".join(problems))
    metadata = {
        "query_set_id": query_set.query_set_id,
        "query_set_name": query_set.name,
        "query_set_version": query_set.version or "",
        "benchmark_id": query_set.benchmark_id,
    }
    workload = Workload(
        workload_id=f"query_set:{query_set.name}", kind="custom", queries=tuple(specs), metadata=metadata
    )
    return query_set, workload, rendered_by_id, engine_class.SQLGLOT_DIALECT


def run_job(
    job: Mapping[str, Any],
    *,
    observer: Optional[Callable[[Event], None]] = None,
    cancellation: Optional[CancellationToken] = None,
    environ: Optional[Mapping[str, str]] = None,
    progress: Optional[dict] = None,
) -> dict:
    """
    Runs one job in-process and returns the job result (JSON-serializable, secrets scrubbed).

    Raises `JobError` / `ConfigError` for invalid jobs before anything connects.
    """
    validate_job(job)
    secrets: list = []
    environ = os.environ if environ is None else environ
    from .dataset_jobs import DatasetJobError, is_dataset_job, run_dataset_job

    if is_dataset_job(job):

        def emit(event: Event) -> None:
            if observer is not None:
                observer(_scrub_event(event, secrets))

        try:
            payload = run_dataset_job(
                job,
                emit=emit,
                cancellation=cancellation,
                resolve=lambda value: resolve_env_refs(value, environ, secrets),
                progress=progress,
            )
        except DatasetJobError as error:
            raise JobError(str(error)) from error
        return _scrub_obj(json.loads(dumps(payload)), secrets)
    engine_config = resolve_env_refs(job["engine"].get("config") or {}, environ, secrets)
    session_settings = resolve_env_refs(job.get("session_settings") or {}, environ, secrets) or None
    benchmark_config = None
    if "benchmark" in job["workload"]:
        benchmark_config = dict(resolve_env_refs(job["workload"]["benchmark"].get("config") or {}, environ, secrets))
    plan = _plan(job)
    workload_spec = job["workload"]
    started_at = datetime.now(timezone.utc)

    def scrubbed_observer(event: Event) -> None:
        if observer is not None:
            observer(_scrub_event(event, secrets))

    if "query_set" in workload_spec:
        # Structural and rendering problems are found before anything connects.
        _query_set_workload(workload_spec["query_set"], job["engine"]["id"], None)
    engine = create_engine(job["engine"]["id"], engine_config)
    try:
        if "benchmark" in workload_spec:
            spec = workload_spec["benchmark"]
            if job.get("run_id") is not None:
                benchmark_config.setdefault("run_id", job["run_id"])
            benchmark = create_benchmark(spec["id"], engine, benchmark_config)
            mode = spec.get("mode") or ("query" if spec["id"] == "dbolympics" else "power_test")
            try:
                benchmark.run(
                    mode=mode,
                    observer=scrubbed_observer,
                    cancellation=cancellation,
                    plan=plan,
                    session_settings=session_settings,
                )
            except NotImplementedError as error:
                # e.g. an engine-specific implementation without runner support: a job problem.
                raise JobError(str(error)) from error
            result = getattr(benchmark, "last_run_result", None)
            if result is None:
                raise JobError("The job ran no queries (empty query list?).")
        elif "query_set" in workload_spec:
            query_set, workload, rendered_by_id, dialect = _query_set_workload(
                workload_spec["query_set"], job["engine"]["id"], engine
            )
            if getattr(engine, "REQUIRES_TABLE_REGISTRATION", False):
                # Engines that resolve tables in a local session (DuckDB, DataFusion) need the
                # benchmark tables the SQL that runs reads (overrides included) registered first.
                from .query_sets import tables_to_register

                for table in tables_to_register(query_set, rendered_by_id, dialect):
                    engine.register_table(table)
            session = open_session(engine, session_settings)
            try:
                result = WorkloadRunner(
                    session,
                    workload,
                    plan,
                    observer=scrubbed_observer,
                    cancellation=cancellation,
                    run_id=job.get("run_id"),
                    secrets=_secret_values(secrets),
                ).run()
            finally:
                session.close()
        else:
            spec = workload_spec["custom_sql"]
            workload = custom_sql_workload(
                spec["queries"],
                workload_id=spec.get("workload_id", "custom"),
                default_dialect=spec.get("dialect"),
            )
            session = open_session(engine, session_settings)
            try:
                result = WorkloadRunner(
                    session,
                    workload,
                    plan,
                    observer=scrubbed_observer,
                    cancellation=cancellation,
                    run_id=job.get("run_id"),
                    secrets=_secret_values(secrets),
                ).run()
            finally:
                session.close()
    finally:
        close = getattr(engine, "close", None)
        if callable(close):
            try:
                close()
            except Exception:
                logger.warning("Closing engine %s failed", job["engine"]["id"], exc_info=True)

    payload = {
        "schema": RESULT_SCHEMA,
        "engine_id": job["engine"]["id"],
        "workload": _workload_summary(workload_spec, locals().get("query_set")),
        "started_at": started_at.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        "outcome": result.outcome,
        "run": result.to_dict(),
    }
    return _scrub_obj(json.loads(dumps(payload)), secrets)


def _terminate_children() -> None:
    """Best effort on Linux: SIGTERM this process's direct children (e.g. a running tpcgen-cli).

    ``os._exit`` does not stop child processes; in a container they end with it, but a runner
    started on a host would leave them running.
    """
    parent = str(os.getpid())
    try:
        entries = os.listdir("/proc")
    except OSError:
        return
    for entry in entries:
        if not entry.isdigit():
            continue
        try:
            with open(f"/proc/{entry}/stat", encoding="utf-8") as handle:
                fields = handle.read().rsplit(")", 1)[1].split()
            if fields[1] == parent:
                os.kill(int(entry), signal.SIGTERM)
        except (OSError, IndexError, ValueError):
            continue


def _workload_summary(workload_spec: Mapping[str, Any], query_set: Any) -> dict:
    if "custom_sql" in workload_spec:
        return {"custom_sql": {"workload_id": workload_spec["custom_sql"].get("workload_id", "custom")}}
    if "query_set" in workload_spec and query_set is not None:
        return {"query_set": query_set.identity()}
    return dict(workload_spec)


class _JsonLinesObserver:
    """Appends each event as one JSON line and flushes, so a crash loses at most one event."""

    def __init__(self, path: Optional[str], secrets: Sequence[str]):
        self._file = open(path, "a", encoding="utf-8") if path else None
        self._secrets = secrets
        self._lock = threading.Lock()

    def __call__(self, event: Event) -> None:
        if self._file is None:
            return
        line = dumps(_scrub_obj(event.to_dict(), self._secrets))
        with self._lock:
            self._file.write(line + "\n")
            self._file.flush()

    def close(self):
        if self._file is not None:
            self._file.close()


def main(
    argv: Optional[Sequence[str]] = None,
    environ: Optional[Mapping[str, str]] = None,
    *,
    prog: Optional[str] = None,
) -> int:
    parser = argparse.ArgumentParser(prog=prog, description="Run one LakeBench job file.")
    parser.add_argument("--job", required=True, help="Path to the job JSON file, or '-' for stdin.")
    parser.add_argument("--events", help="Append events as JSON Lines to this file.")
    parser.add_argument("--result", help="Write the job result JSON to this file (default: stdout).")
    args = parser.parse_args(argv)
    environ = os.environ if environ is None else environ

    try:
        text = sys.stdin.read() if args.job == "-" else open(args.job, encoding="utf-8").read()
        job = json.loads(text)
        validate_job(job)
        secrets: list = []
        if "engine" in job:
            resolve_env_refs(job["engine"].get("config") or {}, environ, secrets)
            resolve_env_refs((job["workload"].get("benchmark") or {}).get("config") or {}, environ, secrets)
            resolve_env_refs(job.get("session_settings") or {}, environ, secrets)
        else:
            load = job.get("load") or {}
            resolve_env_refs(load.get("storage_options") or {}, environ, secrets)
            resolve_env_refs(load.get("source_storage_options") or {}, environ, secrets)
            resolve_env_refs((job.get("verify") or {}).get("storage_options") or {}, environ, secrets)
            register = job.get("register") or {}
            resolve_env_refs(register.get("storage_options") or {}, environ, secrets)
            resolve_env_refs(register.get("options") or {}, environ, secrets)
        observer = _JsonLinesObserver(args.events, secrets)
    except (OSError, json.JSONDecodeError, JobError, ConfigError) as error:
        print(f"Invalid job: {error}", file=sys.stderr)
        return EXIT_INVALID_JOB

    token = CancellationToken()
    in_query_phase = {"active": False}

    def tracking_observer(event: Event) -> None:
        if event.type == "run_started":
            in_query_phase["active"] = True
        elif event.type == "run_completed":
            in_query_phase["active"] = False
        observer(event)

    def write_result(payload) -> int:
        text = json.dumps(payload, sort_keys=True, indent=2) + "\n"
        try:
            if args.result:
                with open(args.result, "w", encoding="utf-8") as handle:
                    handle.write(text)
            else:
                sys.stdout.write(text)
                sys.stdout.flush()
        except OSError as error:
            print(f"Runner error: could not write result: {error}", file=sys.stderr)
            return EXIT_RUNNER_ERROR
        return EXIT_CODES.get(payload["outcome"], EXIT_RUNNER_ERROR)

    def stop_now(name: str) -> None:
        # Signal handlers run on the main thread, which only waits for the worker, so this
        # runs promptly even while the engine SDK blocks the worker in native code.
        print(f"Stopped by signal {name} outside the query phase or on a repeated signal.", file=sys.stderr)
        observer.close()
        payload = {"schema": RESULT_SCHEMA, "outcome": "cancelled", "cancel_reason": f"signal {name}"}
        if "engine" in job:
            payload.update(engine_id=job["engine"]["id"], run=None)
        else:
            # Keep what finished (e.g. the generated manifest) and stop a running generator.
            _terminate_children()
            payload.update(
                kind="dataset",
                run_id=progress.get("run_id"),
                datasets=_scrub_obj(json.loads(dumps(dict(progress.get("datasets") or {}))), secrets),
            )
        code = write_result(payload)
        os._exit(code)

    def on_signal(signum, frame):
        name = signal.Signals(signum).name
        first = not token.cancelled
        token.cancel(f"signal {name}")
        if first and in_query_phase["active"]:
            return  # the runner cancels the running query and finishes cleanly
        stop_now(name)

    outcome: dict = {}
    progress: dict = {}

    def work():
        try:
            outcome["result"] = run_job(
                job, observer=tracking_observer, cancellation=token, environ=environ, progress=progress
            )
        except BaseException as error:  # re-raised on the main thread
            outcome["error"] = error

    worker = threading.Thread(target=work, name="lakebench-job", daemon=True)
    handlers = {}
    for name in ("SIGTERM", "SIGINT"):
        if hasattr(signal, name):
            handlers[name] = signal.signal(getattr(signal, name), on_signal)
    try:
        worker.start()
        while worker.is_alive():
            worker.join(0.1)
    finally:
        for name, previous in handlers.items():
            signal.signal(getattr(signal, name), previous)
        observer.close()

    error = outcome.get("error")
    if isinstance(error, (JobError, ConfigError)):
        print(f"Invalid job: {_scrub(str(error), secrets)}", file=sys.stderr)
        return EXIT_INVALID_JOB
    if error is not None:  # report, never leak secrets
        print(f"Runner error: {_scrub(f'{type(error).__name__}: {error}', secrets)}", file=sys.stderr)
        return EXIT_RUNNER_ERROR
    result = outcome["result"]
    return write_result(result)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    raise SystemExit(main())
