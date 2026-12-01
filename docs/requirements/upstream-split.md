# Benchmarking Service Work: Upstream vs. e6 Split

Companion to [benchmarking-service.md](benchmarking-service.md). Requirement IDs refer to that document.

**Test for upstream:** would an ordinary LakeBench user in a notebook want it, and does it fit the
existing model (engine classes, benchmark classes, timer, Delta result log)?

## Branching model

- `main`: tracks upstream LakeBench.
- `e6-staging`: integration branch. Every feature PR below merges here. This is the deployable
  package the benchmarking service pins.
- `feature/*`: one branch per task, always cut from `e6-staging` and merged back via PR. Each PR
  states `Upstreamable: Yes | Maybe | No` (PR template). Upstream PRs are a later, separate
  activity: cherry-pick merged `Yes`/`Maybe` work onto `main`.

## 1. Upstream: engine and benchmark additions

| Item | Req | Notes |
|---|---|---|
| e6data engine (query-only) | Engine §e6data | Exists on `feature/dbolympics-benchmark` (`599e529`); drop e6-specific runner scripts from the upstream PR |
| DataFusion engine | Engine §DataFusion | Embedded, easy for upstream to test |
| Snowflake engine | Engine §Snowflake | Query-only first; native load later |
| Trino engine + Starburst Galaxy profile | Engine §Galaxy, LB-EXT-02 | Generic Trino upstream; Galaxy as a config profile |
| ClickHouse engine (clickhouse-connect) | Engine §ClickHouse | |
| dbOlympics benchmark | LB-VAL-03 | Exists on `feature/dbolympics-benchmark` (`f503ad5`); submit separately from e6data engine |
| SQL dialect/transpile rules per new engine | LB-SQL-01..04, T-05 | Ships with each engine PR |

## 2. Upstream: core fixes and seams

Upstreaming these keeps the private layer thin.

| Item | Req | Upstream value |
|---|---|---|
| Monotonic timing (`perf_counter` durations, UTC timestamps) | LB-TIME-01 | `time.time()` durations are a correctness bug |
| Per-instance timer/results instead of module-global `timer.results` | LB-EXEC-07, T-04 | Benchmarks in one process share results today; keep compat shim |
| Explicit attempt status (success/error/timeout) instead of log-and-swallow | LB-TIME-05 | Small schema addition |
| Warm-up flag; widen iteration column | LB-TIME-04, LB-OUT-05 | Removes tiny-int limit |
| Native query ID captured in telemetry | LB-EXEC-05 (partial) | Upstream needs the ID recorded; early emission is ours |
| Remote engines report unknown compute instead of runner cores | LB-TIME-06 | Already wrong for DBSQL / Fabric DW upstream |
| First-class query-only engines (no placeholder load/optimize) | LB-META-06, LB-DATA-05 | Extends `SUPPORTS_LOAD` / `TABLE_FORMAT` |
| Optional `on_query_complete` callback | LB-OUT-02 (minimal) | One hook; our event system builds on it |
| Custom SQL workload (`{id, sql, dialect}` records) | LB-WORK-01/02 | POV CSV parsing stays private (LB-WORK-03) |

## 3. Pitch upstream (issue first); keep if rejected

| Item | Req | Risk |
|---|---|---|
| Common session contract: open/execute/stream/cancel/close | LB-EXEC-01..04, 06 | Touches every engine, incl. Spark/Fabric we can't test |
| Cooperative cancellation + native cancel hook | LB-CANCEL-01..05, T-03 | Subtle race/uncertain-submission semantics |
| Streaming results + bounded capture | LB-EXEC-04 | Changes query method return shape |
| Validation framework (reference / baseline / row-count / unchecked) | LB-VAL-01/02/04/05 | dbOlympics refs go upstream regardless |
| Datagen manifest; separate generation/query/reference scales | LB-DATA-01..04 | Design-heavy |
| Versioned result model v2, deterministic serialization | LB-OUT-01, 05, T-08 | Upstream may keep its Delta schema; we map onto it |

## 4. Keep in e6 (service integration layer)

Lives on `e6-staging`, ideally as a separate package (e.g. `lakebench_api`) that wraps LakeBench engines; the service calls it, never the reverse.

| Item | Req |
|---|---|
| Registry, `describe_engines()` / `describe_benchmarks()`, stable IDs, `create_engine(id, config)` | LB-META-01..03, 07, T-01, T-11 |
| JSON config schemas: auth alternatives, secret annotations, validation | LB-META-04, T-12 |
| Compatibility/qualification matrix with evidence states | LB-META-05, T-09, L6 |
| Catalog capability descriptors (UC OSS vs. managed UC, Iceberg REST), snapshot provenance | LB-DATA-08/09, T-14 |
| Full event stream (native-handle event, sequence numbers), observer failure policy, sink adapters | LB-OUT-02..04, T-15 |
| Early native-handle emission and cancellation wrappers, if section 3 is rejected | LB-EXEC-05, LB-CANCEL-* |
| Strict-reproducibility scale policy; dataset completeness checks | LB-DATA-02/03/06/07 |
| POV CSV → query records; Docker/K8s runner entrypoints; `scripts/run_e6data_*` | LB-WORK-03, T-10 |
| Pinned reproducible build/release | LB-EXT-05 |

## Order

See [task-sequence.md](task-sequence.md). All work lands on `e6-staging` first; upstream
activity (cherry-picks to `main`, upstream issues/PRs) is deferred.
