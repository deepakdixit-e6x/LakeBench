# Benchmarking Service Work: Task Sequence

Ordered tasks derived from [benchmarking-service.md](benchmarking-service.md), split per
[upstream-split.md](upstream-split.md).

Conventions:
- One task = one `feature/*` branch cut from `e6-staging` = one PR into `e6-staging`. Nothing
  targets `main` or upstream for now; upstream activity happens later (see last section).
- **Upstream** column: `Yes` = upstreamable, `Maybe` = pitch upstream, `No` = e6-only. Every PR
  description states this (see `.github/pull_request_template.md`).
- `Yes`/`Maybe` tasks must stay free of e6-only code (registry, service package, runner scripts)
  so they can later be cherry-picked onto `main` cleanly.
- **Live** = needs a real cluster/credentials; everything else must be testable locally/in CI.

## Phase 0: Setup

| # | Task | Upstream | Depends | Done when |
|---|---|---|---|---|
| 0.1 | Commit requirements docs; push `e6-staging` | No | none | Branch on origin |
| 0.2 | Baseline test run on `e6-staging` (`uv run pytest`); record failures/skips | No | 0.1 | Known-green baseline |
| 0.3 | Packaging/version policy for staging builds (e.g. `X.Y.Z+e6.N`), `uv.lock` policy (no lock churn in upstream PRs) | No | 0.1 | Documented in README/docs |

## Phase 1: Land existing work

| # | Task | Upstream | Depends | Done when |
|---|---|---|---|---|
| 1.1 | PR `feature/e6data-query-runner` (`599e529`) → `e6-staging` | Yes | 0.1 | Merged; e6data tests pass |
| 1.2 | dbOlympics benchmark (`f503ad5`) on `e6-staging`, including the e6data runner script. dbOlympics' rendering depends on the e6data engine (`DBOlympicsE6` dialect), so it stays stacked on 1.1 | Yes | 1.1 | PR merged |
| 1.3 | ~~e6data dbOlympics runner script~~ folded into 1.2; strip `scripts/run_e6data_dbolympics.py` and `tests/test_dbolympics_runner.py` when upstreaming | n/a | n/a | n/a |

## Phase 2: Core seams (L2, upstreamable)

| # | Task | Req | Upstream | Depends | Tests |
|---|---|---|---|---|---|
| 2.1 | Monotonic timing: `perf_counter_ns` durations, UTC timestamps | LB-TIME-01/02 | Yes | 0.2 | Clock-skew unit test |
| 2.2 | Per-instance run state; `timer.results` kept as compat shim | LB-EXEC-07 | Yes | 2.1 | T-04 |
| 2.3 | Attempt status (success/error/timeout/cancelled/unknown), warm-up flag, repetition/attempt index, widen iteration column; legacy Delta mapping | LB-TIME-04/05, LB-OUT-05 | Yes | 2.2 | T-08 (legacy part) |
| 2.4 | Native query ID in telemetry; remote engines report unknown compute | LB-EXEC-05 (partial), LB-TIME-06 | Yes | 2.3 | Unit tests per engine |
| 2.5 | First-class query-only engines (no placeholder load/optimize/schema) | LB-META-06, LB-DATA-05 | Yes | 1.1 | e6data/DBSQL as query-only |
| 2.6 | `on_query_complete` callback hook, outside timed boundary | LB-OUT-02/04 (minimal) | Yes | 2.3 | Slow callback doesn't change duration |
| 2.7 | Custom SQL workload (`{id, sql, dialect}` records, dup/invalid rejection, unchecked status) | LB-WORK-01/02 | Yes | 2.3 | T-13 (partial) |

## Phase 3: Service layer foundation (L1, private): parallel with Phase 2

| # | Task | Req | Upstream | Depends | Tests |
|---|---|---|---|---|---|
| 3.1 | ADR: package location/name (e.g. `src/lakebench_api`), public facade, type signatures | LB-EXEC-01, §API shape | No | 0.1 | Reviewed ADR |
| 3.2 | Descriptor types + versioned deterministic JSON serialization | LB-META-02/03 | No | 3.1 | Round-trip tests |
| 3.3 | Registry + lazy factory `create_engine(id, config)`; register existing engines without importing SDKs | LB-META-01/07, LB-EXT-03 | No | 3.2 | T-01, T-11 |
| 3.4 | Config schemas: types/defaults/enums, auth alternatives, secret annotations, pre-session validation | LB-META-04 | No | 3.3 | T-12 |
| 3.5 | Benchmark descriptors: counts (templates vs. variants), hashes, streams, gen/query/reference scales | LB-META-02, LB-DATA-02 | No | 3.2, 1.2 | Hashes stable vs. sources |
| 3.6 | `describe_engines()` / `describe_benchmarks()` public API | LB-META-01 | No | 3.3–3.5 | T-01 in env with no extras |

## Phase 4: Execution contract (L3)

Contract lives in core `lakebench` (not the service package) so it stays upstreamable; the
upstream pitch happens later.

| # | Task | Req | Upstream | Depends | Tests |
|---|---|---|---|---|---|
| 4.0 | ADR: session contract (open/execute/stream/cancel/close), cancellation semantics | LB-EXEC-01, LB-CANCEL-* | Maybe | 2.3 | Reviewed ADR |
| 4.1 | Session interface, result model v2, event stream (sequence, phase, native-handle event), observer failure policy | LB-EXEC-01..06, LB-OUT-01..04 | Maybe | 4.0, 2.6 | T-02 contract suite (fixture adapter), T-08, T-15 |
| 4.2 | Cancellation token + deadlines; requested/confirmed/already-completed/unsupported/unknown | LB-CANCEL-01..05 | Maybe | 4.1 | T-03 |
| 4.3 | e6data on contract: early query ID, drain all batches, cancel, cleanup | §e6data | Yes | 4.2, 1.1 | T-02 local; **Live** cancel |
| 4.4 | DuckDB on contract: resources/threads/spill, registration profile, restore mutated settings | §DuckDB | Yes | 4.2 | T-02, T-03 (embedded) |
| 4.5 | Databricks SQL warehouse on contract: statement ID, session settings, cancel | §DBSQL | Yes | 4.2 | T-02 local; **Live** |
| 4.6 | `benchmark.run(mode, observer, cancellation)` facade; built-in and custom SQL share path | §API shape, LB-WORK-02 | No | 4.3–4.4, 2.7, 3.6 | T-13 |

## Phase 5: New engines (L4, upstreamable engine + contract wiring)

Each task: verify/pin SDK + licence, optional extra, dialect rules, render all advertised queries,
contract suite. Engine code is upstreamable; its descriptor/config schema registration goes in a
separate e6-only PR (or a clearly separated commit) so the engine can be cherry-picked alone.

| # | Task | Upstream | Depends | Tests |
|---|---|---|---|---|
| 5.1 | DataFusion (embedded `SessionContext`; observable table provider; terminal execution in timing) | Yes | 4.1 | T-02, T-05, T-06 embedded |
| 5.2 | Trino engine + Starburst Galaxy profile | Yes | 4.1 | T-02, T-05; **Live** Galaxy |
| 5.3 | Snowflake (query-only; noninteractive auth; query tag) | Yes | 4.1 | T-02, T-05; **Live** |
| 5.4 | ClickHouse (clickhouse-connect HTTP; query_id; settings) | Yes | 4.1 | T-02, T-05; **Live** |
| 5.5 | Register 5.1–5.4 in service registry with config schemas | No | 3.4, 5.x | T-11, T-12 |

## Phase 6: Data and validation (L5)

| # | Task | Req | Upstream | Depends | Tests |
|---|---|---|---|---|---|
| 6.1 | Generation/preparation manifest; strict-reproducibility scale fallback policy | LB-DATA-01..04 | Maybe | 3.5 | T-07 |
| 6.2 | Validation framework: methods, bounded capture from the timed run, ordered/unordered + tolerance, pre-sink validation | LB-VAL-01..05 | Maybe | 4.1 | dbOlympics refs SF1 pass |
| 6.3 | Dataset schema/completeness/row-count checks; engine-visible table inspection | LB-DATA-03/06/07 | No | 4.1 | Evidence levels reported |
| 6.4 | Catalog capability descriptors (UC OSS vs. managed UC, Iceberg REST), provider/snapshot provenance | LB-DATA-08/09 | No | 3.3 | T-14 |

## Phase 7: Qualification and release (L6)

| # | Task | Upstream | Depends | Tests |
|---|---|---|---|---|
| 7.1 | Qualification matrix model (benchmark × flavor × mode × storage; evidence states; external attach) | No | 3.6 | T-09 |
| 7.2 | **Live** qualification: e6data, DuckDB, DataFusion first; then DBSQL, Snowflake, Galaxy, ClickHouse | No | 4.x, 5.x, 6.2 | T-06 |
| 7.3 | Docker runner entrypoint (thin; events → JSONL); parity with plain script | No | 4.6 | T-10 |
| 7.4 | Reproducible build from `e6-staging`; Python/SQLGlot/platform matrix; release tag | No | 7.1–7.3 | LB-EXT-04/05 |

## Later: upstream activities

Deferred. When started, cut branches from `main` and cherry-pick the merged `Yes`/`Maybe` PRs from
`e6-staging` (the PR's "Upstreamable" section lists anything to strip). Suggested order:
2.1/2.2 → 1.2 → 1.1 → 2.3–2.7 → 5.1 → 5.2–5.4; open an upstream issue before 4.0–4.2, 6.1, 6.2.

## Critical path

0.1 → 2.1 → 2.2 → 2.3 → 4.0 → 4.1 → 4.2 → (4.3/4.4/4.5, 5.x in parallel) → 4.6 → 6.2 → 7.2 → 7.4

Phase 1 and Phase 3 run in parallel with Phase 2.

## Progress log

- 2026-12-01: 0.1 done (docs, PR template, CI triggers on `e6-staging`). 0.2 baseline on `main`
  `3f32876`: ruff clean; 814 passed, 29 skipped, 2 failed locally. Both failures are in
  `tests/test_tpc_native_format.py` and only occur on macOS arm64 (no bundled tpcgen-cli binary);
  they pass on Linux CI.
- 2026-12-01: 0.3 merged (#1), 1.1 merged (#2), 1.2 in review.
- 2026-12-01: 3.1 accepted (ADR-0001). 3.2-3.6 in review on `feature/lakebench-api-discovery`:
  `src/lakebench_api` descriptors, config schemas, registry/factories, specs for `e6data`,
  `duckdb`, `databricks_sql_warehouse` and the four benchmarks; T-01, T-11, T-12 tests.
  Implementation decisions are recorded in ADR-0001.
- 2026-12-02: merged into `e6-staging`:
  - #3 dbOlympics (1.2, 1.3 folded in); #4 monotonic timing + per-benchmark timer (2.1, 2.2);
    #6 DBSQL full result consumption (2.4); #7 e6data TLS default + runner hardening.
  - #5 ADR-0001/0002 accepted; open questions decided and recorded (no review gates, per user).
  - #8 `lakebench.execution` (4.0-4.2, 2.3 attempt status/legacy mapping, 2.6 observer, 2.7 custom
    SQL workload). #9 `lakebench_api` (3.2-3.6). #10 native sessions for e6data/DuckDB/DBSQL
    (4.3-4.5). #11 `benchmark.run(observer, cancellation, plan, session_settings)` for TPC-H,
    TPC-DS, ClickBench (4.6). #12 dbOlympics on the runner + pinned-reference validator (4.6, 6.2
    first method).
  - Every PR had a high-effort code review; all findings fixed with regression tests.
- 2026-12-02: in progress: #13 DataFusion (5.1, review fixes underway); ClickHouse (5.4, tested
  against clickhouse-server in Docker). Then Trino/Galaxy (5.2) and Snowflake (5.3), which can only
  be tested with fakes until credentials exist.
- 2026-12-02: 5.2 in review (#16): Trino engine + separate Starburst Galaxy profile; Trino live-qualified against `trinodb/trino:483` in Docker (TPC-H tiny 22/22), Galaxy not qualified (no account).
- 2026-12-02: 5.4 ClickHouse in review as #15 (`feature/clickhouse-engine`): query-only engine on
  clickhouse-connect 1.13.0, client-side `query_id`, `KILL QUERY` cancellation, per-query
  settings (`join_use_nulls`/`group_by_use_nulls` defaults), `lakebench_api` spec. Locally
  qualified against clickhouse-server 26.8.52.10 in Docker (TPC-H 22/22; TPC-DS 99/103 plan;
  ClickBench 43/43; known failures and result differences in `docs/engines/clickhouse`); not
  qualified against ClickHouse Cloud. Code-review findings fixed with regression tests.
- 2026-12-02: 5.3 Snowflake in review on `feature/snowflake-engine`: query-only adapter over
  snowflake-connector-python 4.8.0 (`execute_async` for the query ID on submit, status polling,
  `SYSTEM$CANCEL_QUERY`, result cache off by default, exact decimals). Not qualified: no
  Snowflake account; tested with a fake connector. `lakebench_api` spec `snowflake`.
- 2026-12-02: 6.1 and 6.3 in review on `feature/dataset-manifest-checks`: `lakebench.dataset`
  (core, Maybe) with the `lakebench.dataset/1` manifest and stable `manifest_id`,
  `resolve_query_scale` (strict / allow_fallback; opt-in `query_scale_mode` on TPC-H/TPC-DS,
  default unchanged), read-only `dataset_manifest()` on every generator, and completeness /
  schema / row-count checks over files and through engine sessions with per-table evidence.
  `lakebench_api.describe_dataset_checks()` (No). Decisions in ADR-0003, usage in
  `docs/datasets.md`. Engine inspection tested against DuckDB only.
- Still open: 2.5 (largely covered by `SUPPORTS_LOAD` and query-only engines), 6.1, 6.3, 6.4, 7.x.
- 2026-12-02: 7.1 and 6.4 in review on `feature/qualification-catalogs`:
  `describe_compatibility(extra_evidence)` over a bundled `lakebench.qualification/1` matrix (113
  cells: 20 locally tested, 42 rendered, 51 unimplemented, none live-qualified) with external
  evidence attach; `describe_catalogs()` and per-engine catalog support (engine-native read,
  DuckDB/DataFusion session path registration, DuckDB/DBSQL writes; UC OSS, managed UC, Iceberg
  REST, Hive Metastore and Glue known but unimplemented). See `docs/qualification.md`.
- Still open: 2.5 (largely covered by `SUPPORTS_LOAD` and query-only engines), 6.1, 6.3, 7.2-7.4.
  Nothing is live-qualified; e6data, DBSQL, Snowflake and Galaxy need real endpoints (deferred
  by the user).
- 2026-12-02: 7.3 runner in review: `python -m lakebench_api.runner` job files (`lakebench.job/1`),
  JSONL events, exit codes, SIGTERM cancellation, `$env` secret references scrubbed from outputs;
  `docker/runner/Dockerfile` per engine extra. T-10 parity tested; `docker stop` verified.
- 2026-12-02: 7.4 release workflow in review (`.github/workflows/e6-release.yml`): tag-driven
  build of wheels/sdist, per-extra runner images on GHCR with digests in the GitHub Release.
- 2026-12-02: ADR-0004 dataset loaders: `lakebench.loaders` (Delta via delta-rs, local or S3), table sources for TPC-H/TPC-DS/dbOlympics/ClickBench, `describe_loaders()`; S3 verified against S3Mock.
- 2026-12-02: release v2.2.0-e6.2 prepared (service catalog, base image, generator and loader descriptors, Delta loader).
- 2026-12-02: dataset jobs (`datagen`/`load`) and one `dataset` image that generates and loads; tpcgen-cli runs as a non-root user (no unconditional chmod).
- 2026-12-02: release v2.2.0-e6.3 prepared (dataset image and dataset jobs).
- 2026-12-02: `describe_queries` / `describe queries`: canonical and engine-rendered query sets per benchmark, scale and mode.
- 2026-12-02: release v2.2.0-e6.4 prepared (describe_queries).
- 2026-12-02: `verify_dataset` and runner `verify` jobs: Parquet/native/Delta checks at local or s3:// locations (ADR-0003 addendum).
- 2026-12-02: release v2.2.0-e6.5 prepared (verify_dataset and verify jobs).
- 2026-12-02: custom query sets (`lakebench.query_set/1`, ADR-0005): validate, preview and run with SQLGlot rendering.
- 2026-12-02: release v2.2.0-e6.6 prepared (custom query sets).
- 2026-12-02: query sequences (`query`, `stream_<n>`) listed per benchmark and fetchable via `describe_queries(sequence=)` / `--output-dir`.
- 2026-12-02: release v2.2.0-e6.7 prepared (query sequences).
- 2026-12-02: Iceberg loader (`pyiceberg`) and Iceberg verification; one dataset image with delta + iceberg (ADR-0004 addendum).
- 2026-12-02: verify schema_policy (warn by default; passed_with_warnings).
- 2026-12-03: release v2.2.0-e6.8 prepared (Iceberg loader, verification schema warnings).
- 2026-12-02: embedded engines on Spark-written data and S3: DataFusion lower-case column views and S3 reads, lazy object-store filesystem, DuckDB S3 secret.
- 2026-12-03: release v2.2.0-e6.9 prepared (embedded engines on Spark-written data and S3).
- 2026-12-03: DataFusion memory_pool (auto/fair/greedy): greedy for arrow_dataset tables, where the fair pool's spilling can hang.
- 2026-12-03: release v2.2.0-e6.10 prepared (DataFusion memory_pool; greedy for arrow_dataset).
- 2026-12-03: service catalog records each runner image's readable tag (`images.tags`, `images.engines.<id>.tag`) beside its digest.
- 2026-12-03: release base image bakes the other runner images' digests/tags ($LAKEBENCH_IMAGES_FILE); `describe catalog` there reports images without --images.
- 2026-12-03: TPC-DS `reason` row counts fixed (35 at SF1 ... 75 at SF100000, measured from tpcgen-cli); the static 75 failed every TPC-DS load.
- 2026-12-05: ADR-0006 (plan): register loaded datasets in AWS Glue (first) and Unity Catalog OSS (later); every engine must read Glue-registered tables; Iceberg is the cross-engine Glue format. Not implemented yet.
- 2026-12-05: ADR-0006 phase 1: `lakebench.catalogs` Glue registration (Delta and Iceberg), dataset-job `register` section, `glue` extra, Glue registration capability in catalog descriptors; tested against moto.
- 2026-12-05: release v2.2.0-e6.11 prepared (catalog image tags and bundled image map, TPC-DS reason row counts, Glue registration).
- 2026-12-06: TPC-DS `reason` row count: expected 75 again (tpcgen-cli --compat c, every scale); loads and data checks also accept DuckDB dsdgen's per-scale count (`alternative_row_counts`, 35 at SF1), whichever generator wrote the data (fixes the #48 regression).
- 2026-12-06: tpcgen-cli 4.0.0 (upstream release, contains the pinned fork's changes; byte-identical output) bundled for Linux x86_64/aarch64, macOS arm64 and Windows x86_64; aarch64 and macOS arm64 wheels; multi-arch dataset image; arm64 CI lane. Trailing empty parts are no longer written, and the wrapper accepts that.
- 2026-12-06: release v2.2.0-e6.12 prepared (TPC-DS reason row-count fix, tpcgen-cli 4.0.0 for arm64, multi-arch dataset image).
- 2026-12-12: Lakeserve engine (remote, query-only, Spark Connect; LakeBench does not start it): `lakebench[lakeserve]`, `lakeserve` runner image, result reuse (`lakeserve.reuse.rows`) off by default, operation ID on submit and native interrupt; locally tested against lakeserve 0.2.1 (TPC-H 22/22 and TPC-DS 99/103 match DuckDB at SF 0.1; q64 planner issue).
