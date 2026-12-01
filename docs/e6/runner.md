# LakeBench runner (job files, Docker)

`python -m lakebench_api.runner` runs one **job file** and writes JSON Lines events plus one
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

One image per engine extra keeps unrelated SDKs out (LB-EXT-03):

```bash
docker build -f docker/runner/Dockerfile --build-arg EXTRAS=duckdb -t lakebench-runner:duckdb .
docker run --rm -v "$PWD/jobs:/jobs" lakebench-runner:duckdb \
  --job /jobs/job.json --events /jobs/events.jsonl --result /jobs/result.json
```

The image installs the locked versions (`uv export --frozen`) of `api` plus the chosen extra,
runs as a non-root user, and uses Python 3.11 by default (`--build-arg PYTHON_VERSION=...`).
The service pins an image digest plus the LakeBench release/commit (LB-EXT-05).
