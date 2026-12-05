"""Dataset jobs: generate data and/or load it into a table format (ADR-0004), in the runner.

A dataset job has a ``datagen`` section, a ``load`` section, or both (generate to a local
folder, then load from there)::

    {
      "schema": "lakebench.job/1",
      "datagen": {"generator_id": "tpch_tpcgen", "scale_factor": 100, "output_format": "parquet",
                  "target": "/work/tpch_sf100", "options": {"num_threads": 8}},
      "load": {"loader_id": "delta_rs", "target": "s3://bucket/tpch_sf100_delta",
               "options": {"compression": "ZSTD"},
               "storage_options": {"aws_access_key_id": {"$env": "AWS_ACCESS_KEY_ID"}, ...}},
      "cleanup_generated": false
    }

Without ``datagen``, ``load`` names ``benchmark_id`` and ``source``. Engines are never
involved. The result (``lakebench.job_result/1``, ``kind: "dataset"``) carries the generated
and loaded dataset manifests; each manifest is also written next to its data as
``_lakebench_manifest.json`` (``_``-prefixed, so loaders skip it).

An optional ``register`` section registers the loaded tables in a catalog (ADR-0006): after the
load (and after ``verify``, only if it passed), or alone for a dataset loaded earlier (then with
``location`` and ``storage_options``)::

    "register": {"provider": "glue", "namespace": {"database": "tpch_sf100"},
                 "table_prefix": "", "if_exists": "fail", "create_namespace": true,
                 "options": {"region": "us-east-1"}}
"""

from __future__ import annotations

import math
import os
import shutil
import uuid
from datetime import datetime, timezone
from typing import Any, Callable, Dict, Mapping, Optional

from lakebench.execution import CancellationToken, Event

from .config_schema import ConfigError

MANIFEST_FILE = "_lakebench_manifest.json"
DATASET_KEYS = ("datagen", "load", "verify", "register")
_VERIFY_FIELDS = {"benchmark_id", "location", "format", "scale", "tables", "levels", "storage_options", "schema_policy"}
#: With a load, verify reads the loaded tables; these come from the load and may not be set.
_VERIFY_DERIVED = {"benchmark_id", "location", "format", "storage_options"}
_DATAGEN_FIELDS = {"generator_id", "scale_factor", "output_format", "target", "options"}
_REGISTER_FIELDS = {
    "provider",
    "namespace",
    "table_prefix",
    "if_exists",
    "create_namespace",
    "options",
    "location",
    "storage_options",
}
#: Verification statuses after which loaded tables are registered.
_REGISTRABLE_VERIFICATION = ("passed", "passed_with_warnings")
_LOAD_FIELDS = {
    "loader_id",
    "benchmark_id",
    "source",
    "target",
    "scale",
    "tables",
    "options",
    "storage_options",
    "source_storage_options",
    "check_row_counts",
}


class DatasetJobError(ValueError):
    """The dataset section of a job is invalid (reported as an invalid job, exit 4)."""


def is_dataset_job(job: Mapping[str, Any]) -> bool:
    return any(key in job for key in DATASET_KEYS)


def _object(value: Any, name: str) -> Mapping[str, Any]:
    if value is None:
        return {}
    if not isinstance(value, Mapping):
        raise DatasetJobError(f"'{name}' must be an object.")
    return value


def _generator_spec(generator_id: Any):
    from .benchmarks._generators import GENERATORS

    if not isinstance(generator_id, str) or generator_id not in GENERATORS:
        raise DatasetJobError(f"'datagen.generator_id' must be one of: {', '.join(sorted(GENERATORS))}.")
    return GENERATORS[generator_id]


def _check_scale(spec, scale: Any) -> None:
    if spec.kind == "fixed_download":
        if scale is not None:
            raise DatasetJobError(f"'datagen.scale_factor' must be null for {spec.generator_id} (a fixed dataset).")
        return
    if not _positive_number(scale):
        raise DatasetJobError("'datagen.scale_factor' must be a positive number.")
    if spec.benchmark_id == "dbolympics" and int(scale) != scale:
        raise DatasetJobError("'datagen.scale_factor' must be a whole number for dbolympics.")


def _positive_number(value: Any) -> bool:
    return not isinstance(value, bool) and isinstance(value, (int, float)) and math.isfinite(value) and value > 0


def _output_format(spec, datagen: Mapping[str, Any]) -> str:
    return datagen.get("output_format") or spec.default_output_format


def validate_dataset_job(job: Mapping[str, Any]) -> None:
    """Validates the dataset sections (structure, generator and loader options) without running anything."""
    from . import validate_generator_options, validate_loader_options
    from .loaders import LOADERS

    if "workload" in job or "engine" in job:
        raise DatasetJobError("A job is either a benchmark job (engine + workload) or a dataset job, not both.")
    datagen = job.get("datagen")
    load = job.get("load")
    if datagen is not None:
        datagen = _object(datagen, "datagen")
        unknown = sorted(set(datagen) - _DATAGEN_FIELDS)
        if unknown:
            raise DatasetJobError(f"Unknown datagen fields: {unknown}")
        spec = _generator_spec(datagen.get("generator_id"))
        _check_scale(spec, datagen.get("scale_factor"))
        output_format = _output_format(spec, datagen)
        target = datagen.get("target")
        if not isinstance(target, str) or not target:
            raise DatasetJobError("'datagen.target' must be a local folder path.")
        if "://" in target and not target.startswith("file://"):
            raise DatasetJobError("'datagen.target' must be a local or mounted path: generators write locally.")
        validate_generator_options(
            spec.generator_id, _object(datagen.get("options"), "datagen.options"), output_format=output_format
        )
        if load is not None and output_format != "parquet":
            raise DatasetJobError("Loading needs Parquet: set 'datagen.output_format' to 'parquet'.")
    if load is not None:
        load = _object(load, "load")
        unknown = sorted(set(load) - _LOAD_FIELDS)
        if unknown:
            raise DatasetJobError(f"Unknown load fields: {unknown}")
        loader_id = load.get("loader_id", "delta_rs")
        if not isinstance(loader_id, str) or loader_id not in LOADERS:
            raise DatasetJobError(f"'load.loader_id' must be one of: {', '.join(sorted(LOADERS))}.")
        if not isinstance(load.get("target"), str) or not load["target"]:
            raise DatasetJobError("'load.target' must be a local path or URI.")
        if datagen is None:
            if not isinstance(load.get("benchmark_id"), str) or not isinstance(load.get("source"), str):
                raise DatasetJobError("Without 'datagen', 'load' needs 'benchmark_id' and 'source'.")
        else:
            generated_for = _generator_spec(datagen.get("generator_id")).benchmark_id
            if load.get("benchmark_id") not in (None, generated_for):
                raise DatasetJobError("'load.benchmark_id' differs from the generator's benchmark.")
            if load.get("source") not in (None, datagen.get("target")):
                raise DatasetJobError("With 'datagen', 'load.source' must be omitted (it is the datagen target).")
        benchmark_id = load.get("benchmark_id") or _generator_spec(datagen.get("generator_id")).benchmark_id
        from lakebench.loaders import BENCHMARK_IDS

        if benchmark_id not in BENCHMARK_IDS:
            raise DatasetJobError(f"'load.benchmark_id' must be one of: {', '.join(BENCHMARK_IDS)}.")
        tables = load.get("tables")
        if tables is not None:
            from lakebench.dataset._resources import table_names

            if not isinstance(tables, list) or not tables or not all(isinstance(t, str) for t in tables):
                raise DatasetJobError("'load.tables' must be a non-empty list of table names.")
            unknown_tables = sorted(set(tables) - set(table_names(benchmark_id)))
            if unknown_tables:
                raise DatasetJobError(
                    f"'load.tables' names unknown {benchmark_id} tables: {', '.join(unknown_tables)}."
                )
        scale = load.get("scale")
        if scale is not None:
            if not _positive_number(scale):
                raise DatasetJobError("'load.scale' must be a positive number.")
            if datagen is not None and datagen.get("scale_factor") != scale:
                raise DatasetJobError("'load.scale' differs from 'datagen.scale_factor'; omit it when generating.")
        if not isinstance(load.get("check_row_counts", True), bool):
            raise DatasetJobError("'load.check_row_counts' must be true or false.")
        for name in ("storage_options", "source_storage_options"):
            _object(load.get(name), f"load.{name}")
        validate_loader_options(loader_id, _object(load.get("options"), "load.options"))
    verify = job.get("verify")
    register = job.get("register")
    if datagen is None and load is None and verify is None and register is None:
        raise DatasetJobError("A dataset job needs 'datagen', 'load', 'verify', 'register' or a combination.")
    if verify is not None and datagen is not None and load is None:
        raise DatasetJobError("'verify' checks loaded tables (with 'load') or an existing location (alone).")
    if verify is not None:
        _validate_verify(_object(verify, "verify"), datagen, load)
    if register is not None:
        _validate_register(_object(register, "register"), datagen, load, verify)
    if not isinstance(job.get("cleanup_generated", False), bool):
        raise DatasetJobError("'cleanup_generated' must be true or false.")
    if job.get("cleanup_generated") and (datagen is None or load is None):
        raise DatasetJobError("'cleanup_generated' needs both 'datagen' and 'load'.")


def _generator_class(class_path: str):
    from .registry import load_object

    return load_object(class_path)


def create_generator(
    generator_id: str,
    *,
    target: str,
    scale_factor: Optional[float] = None,
    output_format: Optional[str] = None,
    options: Optional[Mapping[str, Any]] = None,
):
    """A generator instance for ``generator_id`` writing under the dataset root ``target``.

    Every generator writes one folder per table under ``target`` (ClickBench: ``target/hits``).
    """
    from . import validate_generator_options

    spec = _generator_spec(generator_id)
    _check_scale(spec, scale_factor)
    options = dict(options or {})
    output_format = output_format or spec.default_output_format
    validate_generator_options(generator_id, options, output_format=output_format)
    cls = _generator_class(spec.generator_class_path)
    target = os.path.abspath(target[len("file://") :] if target.startswith("file://") else target)
    if generator_id in ("tpch_tpcgen", "tpcds_tpcgen"):
        return cls(scale_factor=scale_factor, target_folder_uri=target, output_format=output_format, **options)
    if generator_id == "dbolympics":
        return cls(
            executable=options["executable"],
            scale_factor=int(scale_factor),
            target_folder_uri=target,
            seed=options.get("seed", 42),
            num_threads=options.get("num_threads"),
        )
    return cls(target_mount_folder_uri=os.path.join(target, "hits"), **options)


def _write_manifest(manifest: Any, location: str, storage_options: Optional[Mapping[str, Any]]) -> str:
    from lakebench.loaders import storage

    fs, root = storage.filesystem(location, storage_options)
    path = f"{root.rstrip('/')}/{MANIFEST_FILE}"
    with fs.open_output_stream(path) as handle:
        handle.write(manifest.to_json().encode("utf-8"))
    return storage.join(location, MANIFEST_FILE)


def _validate_verify(verify: Mapping[str, Any], datagen, load) -> None:
    from .verification import FORMATS, VerificationError, _check_request

    unknown = sorted(set(verify) - _VERIFY_FIELDS)
    if unknown:
        raise DatasetJobError(f"Unknown verify fields: {unknown}")
    if load is not None:
        derived = sorted(set(verify) & _VERIFY_DERIVED)
        if derived:
            raise DatasetJobError(f"With 'load', 'verify' checks the loaded tables; do not set {derived}.")
        if "scale" in verify:
            raise DatasetJobError("With 'load', the verify scale is the load/datagen scale; do not set it.")
        benchmark_id = load.get("benchmark_id") or _generator_spec((datagen or {}).get("generator_id")).benchmark_id
        output_format = _loader_format(load.get("loader_id", "delta_rs"))
        scale = load.get("scale") if datagen is None else datagen.get("scale_factor")
    else:
        if not isinstance(verify.get("location"), str) or not verify["location"]:
            raise DatasetJobError("'verify.location' must be a local path or URI.")
        benchmark_id = verify.get("benchmark_id")
        output_format = verify.get("format", "parquet")
        scale = verify.get("scale")
        if output_format not in FORMATS:
            raise DatasetJobError(f"'verify.format' must be one of: {', '.join(FORMATS)}.")
        _object(verify.get("storage_options"), "verify.storage_options")
    from .verification import SCHEMA_POLICIES

    if verify.get("schema_policy", "warn") not in SCHEMA_POLICIES:
        raise DatasetJobError(f"'verify.schema_policy' must be one of: {', '.join(SCHEMA_POLICIES)}.")
    levels = verify.get("levels")
    tables = verify.get("tables")
    try:
        _check_request(benchmark_id, output_format, scale, levels, tables)
    except VerificationError as error:
        raise DatasetJobError(f"verify: {error}") from error
    if tables is not None:
        from lakebench.dataset._resources import table_names

        if load is not None and load.get("tables") is not None:
            not_loaded = sorted(set(tables) - set(load["tables"]))
            if not_loaded:
                raise DatasetJobError(f"'verify.tables' names tables the load does not write: {', '.join(not_loaded)}.")
        unknown_tables = sorted(set(tables) - set(table_names(benchmark_id)))
        if unknown_tables:
            raise DatasetJobError(f"'verify.tables' names unknown {benchmark_id} tables: {', '.join(unknown_tables)}.")


def _validate_register(register: Mapping[str, Any], datagen, load, verify) -> None:
    from lakebench.catalogs import _TABLE_PREFIX, IF_EXISTS, PROVIDERS, RegistrationError, glue

    unknown = sorted(set(register) - _REGISTER_FIELDS)
    if unknown:
        raise DatasetJobError(f"Unknown register fields: {unknown}")
    provider = register.get("provider")
    if provider not in PROVIDERS:
        raise DatasetJobError(f"'register.provider' must be one of: {', '.join(PROVIDERS)}.")
    try:
        glue.check_namespace(register.get("namespace"))
        glue.check_options(_object(register.get("options"), "register.options"))
    except RegistrationError as error:
        raise DatasetJobError(f"register: {error}") from error
    if register.get("if_exists", "fail") not in IF_EXISTS:
        raise DatasetJobError(f"'register.if_exists' must be one of: {', '.join(IF_EXISTS)}.")
    if not isinstance(register.get("create_namespace", True), bool):
        raise DatasetJobError("'register.create_namespace' must be true or false.")
    prefix = register.get("table_prefix", "")
    if not isinstance(prefix, str) or not _TABLE_PREFIX.match(prefix):
        raise DatasetJobError("'register.table_prefix' may contain only lower-case letters, digits and '_'.")
    location = load.get("target") if load is not None else register.get("location")
    if load is not None:
        given = sorted({"location", "storage_options"} & set(register))
        if given:
            raise DatasetJobError(f"With 'load', 'register' registers the loaded tables; do not set {given}.")
    else:
        if datagen is not None:
            raise DatasetJobError("'register' registers loaded tables: add 'load', or register an existing dataset.")
        if not isinstance(register.get("location"), str) or not register["location"]:
            raise DatasetJobError("Without 'load', 'register.location' must name the loaded dataset's folder.")
        _object(register.get("storage_options"), "register.storage_options")
    try:
        glue.check_location(location)
    except RegistrationError as error:
        raise DatasetJobError(f"register: {error}") from error
    if verify is not None:
        # Registered tables must all have been verified.
        checked = verify.get("tables")
        if load is None:
            if verify.get("location") != register.get("location"):
                raise DatasetJobError("'verify.location' and 'register.location' must be the same dataset.")
            if checked is not None:
                raise DatasetJobError(
                    "'register' registers every table of the dataset: 'verify.tables' must be omitted."
                )
            if verify.get("format", "parquet") not in ("delta", "iceberg"):
                raise DatasetJobError(
                    "With 'register', 'verify.format' must be the dataset's format (delta or iceberg)."
                )
        elif checked is not None:
            registered = load.get("tables")
            if registered is None:
                from lakebench.dataset._resources import table_names

                benchmark_id = (
                    load.get("benchmark_id") or _generator_spec((datagen or {}).get("generator_id")).benchmark_id
                )
                registered = table_names(benchmark_id)
            unverified = sorted(set(registered) - set(checked))
            if unverified:
                raise DatasetJobError(
                    "'register' would register tables 'verify' does not check: " + ", ".join(unverified) + "."
                )


def _read_dataset_manifest(location: str, storage_options: Optional[Mapping[str, Any]]):
    """The ``_lakebench_manifest.json`` of a dataset folder (local or S3)."""
    from lakebench.dataset.manifest import DatasetManifest
    from lakebench.loaders import storage

    fs, root = storage.filesystem(location, storage_options)
    with fs.open_input_stream(f"{root.rstrip('/')}/{MANIFEST_FILE}") as handle:
        return DatasetManifest.from_json(handle.read().decode("utf-8"))


def _loader_format(loader_id: Any) -> str:
    from .loaders import LOADERS

    spec = LOADERS.get(loader_id) if isinstance(loader_id, str) else None
    if spec is None:
        raise DatasetJobError(f"'load.loader_id' must be one of: {', '.join(sorted(LOADERS))}.")
    return spec.output_format


def _verify_request(job: Mapping[str, Any]) -> Dict[str, Any]:
    """Arguments for `verify_dataset`: from the verify section, or derived from the load."""
    verify, load, datagen = job["verify"], job.get("load"), job.get("datagen")
    if load is None:
        return {
            "benchmark_id": verify["benchmark_id"],
            "location": verify["location"],
            "format": verify.get("format", "parquet"),
            "scale": verify.get("scale"),
            "tables": verify.get("tables"),
            "levels": verify.get("levels"),
            "schema_policy": verify.get("schema_policy", "warn"),
        }
    benchmark_id = load.get("benchmark_id") or _generator_spec((datagen or {}).get("generator_id")).benchmark_id
    return {
        "benchmark_id": benchmark_id,
        "location": load["target"],
        "format": _loader_format(load.get("loader_id", "delta_rs")),
        "scale": load.get("scale") if datagen is None else datagen.get("scale_factor"),
        "tables": verify.get("tables") or load.get("tables"),
        "levels": verify.get("levels"),
        "schema_policy": verify.get("schema_policy", "warn"),
    }


def run_dataset_job(
    job: Mapping[str, Any],
    *,
    emit: Callable[[Event], None],
    cancellation: Optional[CancellationToken],
    resolve: Callable[[Any], Any],
    progress: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Runs the dataset stages; returns the result payload (not yet scrubbed).

    ``resolve`` replaces ``{"$env": ...}`` references (and records secrets). Stage failures
    (generator or load errors) give ``outcome: "failed"``; invalid input raises.
    """
    from lakebench.dataset.manifest import read_manifest
    from lakebench.loaders import load_dataset

    validate_dataset_job(job)
    datagen = job.get("datagen")
    load = job.get("load")
    # Everything that can make the job invalid is checked before any data is generated.
    source_storage = target_storage = verify_storage = None
    if load is not None:
        source_storage = resolve(load.get("source_storage_options") or {}) or None
        target_storage = resolve(load.get("storage_options") or {}) or None
    verify = job.get("verify")
    if verify is not None:
        verify_storage = target_storage if load is not None else resolve(verify.get("storage_options") or {}) or None
    register = job.get("register")
    register_storage = register_options = None
    if register is not None:
        register_storage = (
            target_storage if load is not None else resolve(register.get("storage_options") or {}) or None
        )
        register_options = resolve(register.get("options") or {}) or None
    if job.get("cleanup_generated"):
        from lakebench.loaders import storage

        raw = storage.local_path(datagen["target"])
        if os.path.exists(raw) and (not os.path.isdir(raw) or os.listdir(raw)):
            raise DatasetJobError(
                "'cleanup_generated' deletes 'datagen.target' after loading, so it must be a new or empty folder."
            )
    run_id = job.get("run_id") or uuid.uuid4().hex
    progress = progress if progress is not None else {}
    progress["run_id"] = run_id
    started_at = datetime.now(timezone.utc)
    seq = {"n": 0}

    def event(phase: str, status: str, **payload: Any) -> None:
        seq["n"] += 1
        emit(
            Event(
                type="preparation_progress",
                run_id=run_id,
                seq=seq["n"],
                at=datetime.now(timezone.utc),
                phase=phase,
                payload={"status": status, **payload},
            )
        )

    datasets: Dict[str, Any] = {}
    manifests: Dict[str, str] = {}
    progress["datasets"] = datasets
    result: Dict[str, Any] = {
        "schema": "lakebench.job_result/1",
        "kind": "dataset",
        "run_id": run_id,
        "started_at": started_at.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        "datasets": datasets,
        "manifest_locations": manifests,
    }

    def cancelled() -> bool:
        return cancellation is not None and cancellation.cancelled

    generated = None
    loaded = None
    stage = None
    try:
        if datagen is not None:
            stage = "datagen"
            event("datagen", "started", generator_id=datagen["generator_id"], scale_factor=datagen.get("scale_factor"))
            generator = create_generator(
                datagen["generator_id"],
                target=datagen["target"],
                scale_factor=datagen.get("scale_factor"),
                output_format=datagen.get("output_format") or None,
                options=datagen.get("options"),
            )
            generator.run()
            generated = generator.dataset_manifest()
            manifests["generated"] = _write_manifest(generated, datagen["target"], None)
            datasets["generated"] = generated.to_dict()
            event("datagen", "completed", tables=len(generated.tables), manifest_id=generated.manifest_id)
        if load is not None and not cancelled():
            stage = "load"
            source = load.get("source") or datagen["target"]
            benchmark_id = load.get("benchmark_id") or _generator_spec(datagen["generator_id"]).benchmark_id
            if generated is None:
                generated = _existing_manifest(source, source_storage, read_manifest)
            event("load", "started", loader_id=load.get("loader_id", "delta_rs"), target=load["target"])
            loaded = load_dataset(
                benchmark_id,
                source,
                load["target"],
                loader=load.get("loader_id", "delta_rs"),
                options=load.get("options"),
                scale=load.get("scale"),
                tables=load.get("tables"),
                source_manifest=generated,
                source_storage_options=source_storage,
                target_storage_options=target_storage,
                check_row_counts=load.get("check_row_counts", True),
            )
            manifests["loaded"] = _write_manifest(loaded, load["target"], target_storage)
            datasets["loaded"] = loaded.to_dict()
            event("load", "completed", tables=len(loaded.tables), manifest_id=loaded.manifest_id)
    except (ConfigError, DatasetJobError):
        raise
    except Exception as error:
        result["outcome"] = "failed"
        result["failed_stage"] = stage
        result["error"] = f"{type(error).__name__}: {error}"
        event(stage or "datagen", "failed", error=result["error"])
        return result
    if job.get("cleanup_generated") and "loaded" in datasets and not cancelled():
        from lakebench.loaders import storage

        raw = storage.local_path(datagen["target"])
        try:
            shutil.rmtree(raw)
            event("cleanup", "completed", removed=raw)
        except OSError as error:
            # The data was loaded and committed: report the leftover files, not a failed job.
            result["cleanup_error"] = f"{type(error).__name__}: {error}"
            event("cleanup", "failed", error=result["cleanup_error"])
    if datagen is None and load is None and register is None:
        result["kind"] = "dataset_check"
    if verify is not None and not cancelled():
        from .verification import verify_dataset

        request = _verify_request(job)
        if request["scale"] is None and "loaded" in datasets:
            # The load may take its scale from the source manifest; verify at that scale.
            request["scale"] = datasets["loaded"].get("generation_scale")
        if "loaded" in datasets:
            # Iceberg: verify exactly the metadata files the load published.
            load_extension = datasets["loaded"].get("extensions", {}).get("lakebench.load", {})
            request["metadata_locations"] = load_extension.get("iceberg_metadata_locations")
        event("verify", "started", location=request["location"], format=request["format"])
        try:
            verification = verify_dataset(**request, storage_options=verify_storage)
        except Exception as error:  # a validated request; an unexpected verifier fault
            result["outcome"] = "failed"
            result["failed_stage"] = "verify"
            result["error"] = f"{type(error).__name__}: {error}"
            event("verify", "failed", error=result["error"])
            return result
        result["verification"] = verification
        event("verify", "completed", verification_status=verification["status"])
    if register is not None and not cancelled():
        failure = _run_register(register, loaded, register_storage, register_options, result, event)
        if failure is not None:
            return failure
    result["outcome"] = "cancelled" if cancelled() else "completed"
    verified = result.get("verification", {}).get("status")
    if result["outcome"] == "completed" and verified in ("failed", "error"):
        # The stages ran, but the dataset did not verify: exit 1, like a run with failed queries.
        result["outcome"] = "completed_with_failures"
    elif verified == "not_verifiable":
        result["warning"] = "no requested check applies to this dataset (status not_verifiable)"
    if result.get("registration", {}).get("status") == "skipped":
        # Registration was asked for and did not happen: not a clean success.
        if result["outcome"] == "completed":
            result["outcome"] = "completed_with_failures"
        note = f"tables not registered: {result['registration']['reason']}"
        result["warning"] = f"{result['warning']}; {note}" if result.get("warning") else note
    if result.get("verification", {}).get("warnings"):
        # Surfaced at the top so callers that read only outcome/exit codes still see them.
        result["warnings"] = list(result["verification"]["warnings"])
        result.setdefault("warning", "the dataset verified with schema warnings (status passed_with_warnings)")
    if cancelled():
        result["cancel_reason"] = cancellation.reason
    return result


def _run_register(register, loaded, storage_options, options, result, event) -> Optional[Dict[str, Any]]:
    """Registers the dataset; returns the failed result, or None to continue."""
    from lakebench.catalogs import register_dataset

    verification = result.get("verification")
    if verification is not None and verification.get("status") not in _REGISTRABLE_VERIFICATION:
        reason = f"verification status is {verification.get('status')!r}; only verified tables are registered"
        result["registration"] = {"status": "skipped", "reason": reason}
        event("register", "skipped", reason=reason)
        return None
    namespace = dict(register["namespace"])
    event("register", "started", provider=register["provider"], namespace=namespace)
    try:
        manifest = loaded if loaded is not None else _read_dataset_manifest(register["location"], storage_options)
        if loaded is None and verification is not None:
            # A verify-only section must have checked this dataset as what it is.
            checked = (verification.get("benchmark_id"), verification.get("format"))
            if checked != (manifest.benchmark_id, manifest.format):
                raise DatasetJobError(
                    f"'verify' checked {checked[0]} {checked[1]} data, but the dataset at register.location is "
                    f"{manifest.benchmark_id} {manifest.format}; nothing was registered."
                )
        registration = register_dataset(
            manifest,
            register["provider"],
            namespace,
            table_prefix=register.get("table_prefix", ""),
            if_exists=register.get("if_exists", "fail"),
            create_namespace=register.get("create_namespace", True),
            storage_options=storage_options,
            options=options,
        )
    except Exception as error:
        result["outcome"] = "failed"
        result["failed_stage"] = "register"
        result["error"] = f"{type(error).__name__}: {error}"
        event("register", "failed", error=result["error"])
        return result
    result["registration"] = registration.to_dict()
    if registration.status == "failed":
        failed = [table for table in registration.tables if table.status == "failed"]
        result["outcome"] = "failed"
        result["failed_stage"] = "register"
        result["error"] = f"{len(failed)} of {len(registration.tables)} table(s) not registered: " + "; ".join(
            f"{table.catalog_name}: {table.error}" for table in failed
        )
        event("register", "failed", error=result["error"])
        return result
    event(
        "register",
        "completed",
        tables=len(registration.tables),
        statuses={table.catalog_name: table.status for table in registration.tables},
    )
    return None


def _existing_manifest(source: str, storage_options, read_manifest):
    """The generator manifest next to ``source`` when present and local (lineage for load-only jobs)."""
    from lakebench.loaders import storage

    if not storage.is_local(source):
        return None
    path = os.path.join(storage.local_path(source), MANIFEST_FILE)
    if not os.path.isfile(path):
        return None
    manifest = read_manifest(path)
    return manifest if manifest.format == "parquet" else None
