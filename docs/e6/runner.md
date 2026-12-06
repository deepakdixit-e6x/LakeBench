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

## Custom query sets

`"workload": {"query_set": {"path": "/work/acme.zip"}}` (or `{"manifest": {...}}` inline) runs a
custom `lakebench.query_set/1` set on the job's engine, rendered like built-in queries. See
`docs/e6/query-sets.md` for the format, `validate-query-set` and preview.

## Dataset jobs (generate and load, no engine)

A job with `datagen`, `load`, `verify` and/or `register` sections instead of `engine`/`workload` prepares data
(ADR-0004). It runs in the **dataset image** (`…-dataset`: LakeBench, the API layer, the
bundled `tpcgen-cli`, and the loader extras), which needs no engine SDK. The dataset image is
multi-arch (linux/amd64 and linux/arm64, one tag); the other runner images are linux/amd64.

```json
{
  "schema": "lakebench.job/1",
  "run_id": "tpch-sf100-delta",
  "datagen": {"generator_id": "tpch_tpcgen", "scale_factor": 100, "output_format": "parquet",
              "target": "/work/tpch_sf100", "options": {"num_threads": 16}},
  "load": {"loader_id": "delta_rs", "target": "s3://bucket/tpch_sf100_delta",
           "options": {"compression": "ZSTD", "target_file_size": 268435456},
           "storage_options": {"aws_access_key_id": {"$env": "AWS_ACCESS_KEY_ID"},
                               "aws_secret_access_key": {"$env": "AWS_SECRET_ACCESS_KEY"},
                               "aws_region": "us-east-1"}},
  "cleanup_generated": true
}
```

- `datagen`: `generator_id`, `scale_factor` (`null` for ClickBench), `output_format`
  (default `parquet`), `target` (a **local or mounted** folder: generators write locally),
  `options` (generator options, validated against `describe generators`).
- `load`: `loader_id` (default `delta_rs`), `target` (local path or `s3://`), `options`
  (validated against `describe loaders`), `storage_options` / `source_storage_options`
  (values may be `{"$env": ...}`; resolved values are secrets and scrubbed), `tables`,
  `scale`, `check_row_counts`. Without `datagen`, also `benchmark_id` and `source`.
  On slow links to S3, large Delta uploads can time out (`Generic S3 error ... error sending
  request` after retries); a longer delta-rs request timeout fixes it, e.g.
  `"storage_options": {..., "timeout": "600s"}`. Tables already written are committed, so rerun
  with `"options": {"mode": "overwrite"}`.
- `cleanup_generated`: delete `datagen.target` after a successful load. The folder must be new
  or empty (checked before generating). A cleanup error is reported as `cleanup_error`; the
  job still completes, since the data was loaded.

Both sections, `$env` references, `load.tables` and `load.scale` are validated before
anything runs (exit 4). The result has `kind: "dataset"`,
`datasets.generated` / `datasets.loaded` (dataset manifests) and `manifest_locations`; each
manifest is also written next to its data as `_lakebench_manifest.json`. A failed stage
gives `outcome: "failed"`, `failed_stage` and `error` (exit 2). Events are
`preparation_progress` with `phase` `datagen`/`load`/`cleanup` and `payload.status`.
A signal stops the job at once (exit 3): a running generator process is terminated, the
result keeps the datasets that finished, and an interrupted load commits nothing.
`images.generators` in the service catalog leaves out generators that need a caller-supplied
executable (dbOlympics), which the dataset image does not contain.

### Verify (dataset checks, no engine)

A `verify` section checks a dataset at a location, alone or after a load:

```json
{"schema": "lakebench.job/1",
 "verify": {"benchmark_id": "tpch", "location": "s3://bucket/tpch_sf100_delta", "format": "delta",
            "scale": 100, "levels": ["completeness", "schema", "row_count"],
            "storage_options": {"aws_access_key_id": {"$env": "AWS_ACCESS_KEY_ID"}, "aws_region": "us-east-1"}}}
```

- Alone: `benchmark_id`, `location` (local path or `s3://`) and `format` (`parquet`, `native`,
  `delta`, `iceberg`). `scale` is the
  generation scale; row counts are compared with the benchmark's counts at that scale.
  `tables` and `levels` narrow the checks. `schema_policy`: `"warn"` (default; schema differences
  become `verification.warnings` and status `passed_with_warnings`, exit 0) or `"fail"`.
- After `load` (`"verify": {}`): checks the loaded tables (Delta or Iceberg, by the loader) at
  `load.target` with the load's storage options and scale; only `tables`, `levels` and `schema_policy` may be set.
- The result carries `verification` (`lakebench.dataset_check/2`: per check and per table) and
  `kind: "dataset_check"` for a verify-only job. A dataset that does not verify gives
  `outcome: "completed_with_failures"` (exit 1); events are `preparation_progress` with phase
  `verify`. The same checks are available as `lakebench_api.verify_dataset(...)`.

### Register (catalog entries, no engine)

A `register` section registers loaded Delta or Iceberg tables in a catalog (ADR-0006), so
engines read them by name. AWS Glue today; Unity Catalog OSS later.

```json
{"schema": "lakebench.job/1",
 "load": {"loader_id": "pyiceberg", "benchmark_id": "tpch", "source": "/work/raw",
          "target": "s3://bucket/tpch_sf1_iceberg", "storage_options": {"aws_region": "us-east-1"}},
 "verify": {},
 "register": {"provider": "glue", "namespace": {"database": "tpch_sf1"},
              "table_prefix": "", "if_exists": "fail", "create_namespace": true,
              "options": {"region": "us-east-1"}}}
```

- With `load`: runs after the load, and after `verify` when present, only if it passed
  (`passed` or `passed_with_warnings`; otherwise `registration.status` is `skipped`, the
  outcome is `completed_with_failures` and `warning` says why). Tables must be on S3
  (`s3://` or `s3a://`; Glue entries use `s3://`).
  `verify.tables`, when set, must cover every loaded table.
- Alone (a dataset loaded earlier): `location` (the loaded dataset's folder; its
  `_lakebench_manifest.json` is read) and `storage_options`. With a verify-only section, both
  must name the same location, `verify.tables` must be omitted, and `verify.format` and
  `benchmark_id` must match the dataset (checked against its manifest).
- `namespace`: `{"database": ...}` for Glue (lower case, created when missing unless
  `create_namespace` is false). `table_prefix`: lower-case letters, digits, `_`.
  `if_exists`: `fail` (default), `skip` (only when the existing entry is this table: same
  format and location or metadata file; otherwise the table fails) or `replace` (the catalog
  entry only: storage is read first, then the entry is deleted and registered again, and
  restored if registering fails; only Delta/Iceberg entries without Glue partition keys are
  replaced; data is never touched).
- Glue `options`: `region` (default: the storage options' region, then `AWS_REGION`),
  `catalog_id`, `endpoint_url`, `profile`, `aws_access_key_id`, `aws_secret_access_key`,
  `aws_session_token` (values may be `{"$env": ...}`; scrubbed). Without credentials the AWS
  default chain applies. Needs `glue:GetDatabase`, `CreateDatabase`, `GetTable`, `CreateTable`,
  `DeleteTable`, and `s3:GetObject` on the dataset (Delta schema, Iceberg metadata, manifest).
- Delta tables become `EXTERNAL_TABLE` entries at the table location with
  `table_type=DELTA`, `spark.sql.sources.provider=delta` and columns from the Delta log;
  Iceberg tables are registered by the metadata file the load published
  (`table_type=ICEBERG`, `metadata_location`).
- The result carries `registration` (`provider`, `namespace`, `status`, one entry per table
  with `catalog_name`, `location`, `metadata_location` and `status`
  `created | skipped | replaced | failed`). Every table is attempted; if any fails the job is
  `failed` with `failed_stage: "register"` (exit 2), entries already created are kept, and a
  rerun with `if_exists: "skip"` completes the dataset. Events: phase `register`.
- In Python: `lakebench.catalogs.register_dataset(manifest, "glue", {"database": ...}, ...)`.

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
| `describe queries --benchmark B [--scale S] [--engine E] [--mode M] [--catalog C --schema S] [--query Q]` | The queries a run executes, in order: canonical source text and sha256, query-parameter scale (and fallback), provenance; with `--engine`, the SQL rendered for that engine and the rewrite rules applied |
| `describe queries --benchmark B --sequence stream_7 [--engine E] --output-dir DIR` | One query sequence (`BenchmarkDescriptor.query_sequences`: `query`, `stream_<n>`) in its order; `--output-dir` writes `NNN_<id>.sql` per query (rendered when `--engine` is given) and `sequence.json` |
| `describe query-set-format` | The custom query set upload format and manifest JSON Schema |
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
| `images` | Only with `--images`: `base`, `dataset`, per engine `{"extra", "image", "tag"}`, `tags` (readable `name:tag` per image key), and `generators` / `loaders` (each mapped to the dataset image) |

`engines[].dependencies.installed` describes the environment that produced the document. Each
release generates the catalog in the base image, so it is `false` for every engine there;
`images.engines.<engine_id>.image` says which image runs the engine (Starburst Galaxy runs in the
`trino` image).

`--images` takes a JSON object mapping each engine extra, and optionally `base` and `dataset`, to an image
reference, e.g. `{"base": "ghcr.io/...@sha256:...", "trino": "ghcr.io/...@sha256:..."}`. Every
registered engine must be covered, so a release never publishes a catalog with an engine that has
no image. In Python the same document comes from `lakebench_api.build_service_catalog(images)`.

A value may also be `{"image": "<digest reference>", "tag": "<name:tag>"}`, which records the
readable tag the image was pushed as. The release does this, so its catalog lists, for example,
`images.engines.duckdb = {"extra": "duckdb", "image": "ghcr.io/<owner>/lakebench-runner@sha256:...",
"tag": "ghcr.io/<owner>/lakebench-runner:2.2.0-e6.11-duckdb"}` and `images.tags` maps `base`,
`dataset` and every extra to its tag. Pull and pin `image` (the digest); `tag` names the same
image for people and can be moved by a rebuild of the release.

The release **base image carries this mapping** for the dataset and engine images: the release
builds it last, bakes the pushed images' digests and tags into `/opt/lakebench/images.json`
(`$LAKEBENCH_IMAGES_FILE` overrides the path), and checks it before pushing. So `describe catalog` in the release
base image reports `images.engines.*` and `images.dataset` with no `--images` file (an explicit
`--images` still wins). The baked mapping is optional: engines it does not cover are left
out, and an unreadable file is a warning, not an error. The base image's own digest cannot be inside itself, so `images.base` is
absent there; take it from the release notes or the release catalog asset. Images built locally
(without `--build-arg IMAGES_JSON=...`) have no mapping, so `images` is absent. In Python:
`lakebench_api.bundled_images()`.
