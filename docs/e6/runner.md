# LakeBench runner (job files, Docker)

`python -m lakebench_api run` (also `python -m lakebench_api.runner`) runs one **job file** and writes JSON Lines events plus one
result JSON. The benchmarking service starts it in a Docker container (later a Kubernetes pod);
the runner knows nothing about either. Calling `lakebench_api.runner.run_job(job)` from a script
gives the same workload behaviour (T-10, tested).

## Job file (`lakebench.job/1`)

```json
{
  "schema": "lakebench.job/1",
  "run_id": "optional, otherwise generated",
  "engine": {"id": "e6data", "config": {
    "host": "cluster.example", "catalog_name": "cat", "schema_name": "tpcds_1000_delta",
    "auth": {"method": "token", "username": "bench@example.com", "token": {"$env": "E6DATA_TOKEN"}}
  }},
  "workload": {"benchmark": {"id": "tpcds", "mode": "power_test",
                             "config": {"scenario_name": "svc", "scale_factor": 1000}}},
  "plan": {"warmup_runs": 1, "repetitions": 3, "query_timeout_s": 1800},
  "session_settings": {}
}
```

- `engine.config` follows the engine's config schema from `describe_engines()`.
- `workload` is either `benchmark` (an ID from `describe_benchmarks()`, constructor `config`, `mode`)
  or `custom_sql` (`{"workload_id", "dialect"?, "queries": [{"id", "sql", "dialect"?, "reference_id"?}]}`).
- `plan` fields are `RunPlan` fields: `warmup_runs`, `repetitions`, `order`, `seed`,
  `stop_on_error`, `query_timeout_s`, `capture`, `max_attempts`, `observer_policy`.
- **Secrets never go in the job file.** Values in `engine.config`, `workload.benchmark.config`
  and `session_settings` may be `{"$env": "NAME"}`; the runner reads them from its environment.
  Resolved string values of 6+ characters are scrubbed (as `***`) from every string in events,
  the result and error output; shorter values such as ports are not treated as secrets.
- `run_id`, when given, is used for built-in benchmarks and custom SQL alike.
- `mode: "load"` is rejected (the runner runs query workloads).

## Outputs

- `--events PATH`: one `lakebench.event/1` JSON object per line, flushed per event (a crash loses
  at most the event being written). `seq` increases by one per event.
- `--result PATH` (default stdout): `lakebench.job_result/1` with `outcome` and the full
  `lakebench.run/1` record (`run.attempts[]` are `lakebench.attempt/1`).

## Exit codes

| Code | Meaning |
|---|---|
| 0 | completed |
| 1 | completed with failed queries |
| 2 | run failed (stop_on_error or observer policy `raise`) |
| 3 | cancelled (SIGTERM/SIGINT, e.g. `docker stop`) |
| 4 | invalid job or engine/benchmark configuration (nothing ran) |
| 5 | unexpected runner error |

On SIGTERM during the query phase the running query is cancelled where the engine supports it,
completed attempts are kept, and the result is still written. Outside the query phase
(connecting, loading) or on a second signal the runner stops immediately with exit 3 and a
result whose `run` is null. Verified with `docker stop` on the DuckDB image.

## Images

One image per engine extra keeps unrelated SDKs out (LB-EXT-03), plus a **base** image with no
engine extra:

```bash
docker build -f docker/runner/Dockerfile --build-arg EXTRAS=duckdb -t lakebench-runner:duckdb .
docker run --rm -v "$PWD/jobs:/jobs" lakebench-runner:duckdb \
  run --job /jobs/job.json --events /jobs/events.jsonl --result /jobs/result.json

docker build -f docker/runner/Dockerfile -t lakebench-runner:base .   # EXTRAS empty
docker run --rm lakebench-runner:base describe catalog > lakebench-service-catalog.json
```

The entrypoint is `python -m lakebench_api` with two commands: `run` (a job, as above) and
`describe` (below). `--job ...` without `run` still works, so existing invocations are unchanged.

The image installs the locked versions (`uv export --locked`) of `api` plus the chosen extras
(`EXTRAS` is space-separated; empty means none), runs as a non-root user, and uses Python 3.11 by
default (`--build-arg PYTHON_VERSION=...`). The service pins an image digest plus the LakeBench
release/commit (LB-EXT-05).

A job for an engine whose SDK is not in the image fails with exit 5 and
`MissingDependenciesError ... Run pip install lakebench[<extra>]`; use the image the service
catalog names for that engine.

## Discovery without engine SDKs (`describe`)

`describe` prints JSON built only from the `describe_*` functions, which never import an engine
SDK, connect, or read credentials, so it works in the base image (and in every engine image):

| Command | Output |
|---|---|
| `describe catalog [--images FILE]` | The whole service catalog (`lakebench.service_catalog/1`) |
| `describe engines` | Engine descriptors, each with its config JSON Schema and capabilities |
| `describe benchmarks` | Benchmark descriptors (query counts, scales, workload modes, hashes, generators) |
| `describe generators` | Data generators: published scales, output formats, generator options, requirements |
| `describe loaders` | Loaders (generated files to tables): output format, storage schemes, options, benchmarks |
| `describe catalog-providers` | Catalog providers and each engine's support |
| `describe qualification` | The qualification matrix (`lakebench.qualification/1`) |
| `describe dataset-checks` | Dataset manifest schema and available checks |

`--output FILE` writes to a file instead of stdout. Exit codes: 0 written, 2 usage error, 4
invalid `--images` file (unreadable, malformed, or missing an image for a registered engine), 5
output could not be written.

### Service catalog (`lakebench.service_catalog/1`)

One deterministic JSON document per build (sorted keys, no timestamps):

| Key | Content |
|---|---|
| `schema`, `lakebench_version`, `descriptor_version` | Format and build identity |
| `generated_by` | Python version and the engines whose SDKs were installed where it was generated |
| `engines`, `benchmarks`, `catalog_providers` | Descriptor lists, sorted by ID (benchmarks include their generators) |
| `loaders` | Loader descriptors (generated files to tables), sorted by ID |
| `qualification` | The qualification matrix document |
| `dataset_checks` | Dataset manifest schema, identity fields, formats, scale modes, checks |
| `images` | Only with `--images`: `base` and, per engine, `{"extra", "image"}` |

`engines[].dependencies.installed` describes the environment that produced the document. Each
release generates the catalog in the base image, so it is `false` for every engine there;
`images.engines.<engine_id>.image` says which image runs the engine (Starburst Galaxy runs in the
`trino` image).

`--images` takes a JSON object mapping each engine extra, and optionally `base`, to an image
reference, e.g. `{"base": "ghcr.io/...@sha256:...", "trino": "ghcr.io/...@sha256:..."}`. Every
registered engine must be covered, so a release never publishes a catalog with an engine that has
no image. In Python the same document comes from `lakebench_api.build_service_catalog(images)`.
