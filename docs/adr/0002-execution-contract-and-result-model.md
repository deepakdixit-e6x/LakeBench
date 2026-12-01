# ADR-0002: Execution contract, cancellation, events and result model v2

- Status: Accepted (2026-12-01; open questions decided below, per instruction not to block on review)
- Date: 2026-12-01
- Requirements: LB-EXEC-01..08, LB-TIME-01..06, LB-CANCEL-01..05, LB-OUT-01..05, LB-WORK-01/02,
  LB-VAL-02/05, T-02, T-03, T-08, T-13, T-15
- Upstreamable: Maybe. Lives in core `lakebench` (Python >= 3.8, no new dependencies) so it can be
  pitched upstream later; the service layer (ADR-0001) only builds on it.

## Context

Today a query is timed as `with timer(...): engine.execute_sql_query(sql)`. Adapters differ in
signature and return shape, results are fully consumed inside the adapter, native query IDs are
only known after completion (if at all), failures are logged and recorded as a 10-field tuple,
there is no cancellation, and results go to a positional tuple -> legacy dict -> Delta table with
`iteration TINYINT` and local naive timestamps.

## Decision

### 1. Layers

```
lakebench.execution            (new core package, upstream "Maybe")
  session.py     QuerySession / QueryHandle protocols, LegacySessionAdapter
  cancel.py      CancellationToken, CancelOutcome
  workload.py    QuerySpec, Workload, RunPlan; built-in and custom SQL workloads
  runner.py      WorkloadRunner: warm-ups, repetitions, attempts, timing, events
  records.py     AttemptRecord, RunResult (result model v2) + JSON codec
  events.py      Event types, Observer protocol, observer failure policy
  legacy.py      v2 -> legacy result rows (existing post_results / Delta sink)
```

Existing benchmark classes keep their `run(mode=...)` API and delegate query phases to
`WorkloadRunner` (task 4.6). Engines that do not implement `QuerySession` run through
`LegacySessionAdapter`, so Spark/Fabric/Polars/Daft/Sail keep working unchanged.

### 2. Session contract

```python
class QuerySession(Protocol):
    session_info: SessionInfo                  # effective settings, engine/SDK versions, compute metadata
    def submit(self, sql: str, *, kind: Literal["query", "statement"] = "query",
               tag: str | None = None, deadline: float | None = None) -> QueryHandle: ...
    def close(self) -> None: ...

class QueryHandle(Protocol):
    native_id: str | None                      # set as soon as the engine accepts the query
    def batches(self) -> Iterator["pyarrow.RecordBatch"]: ...   # streams; raises on engine error
    def cancel(self) -> CancelOutcome: ...
    def engine_timings(self) -> dict[str, int | None]: ...      # vendor ns timings; None = unknown
    def close(self) -> None: ...

class SessionCapable(Protocol):                # implemented by engines that support the contract
    def open_session(self, settings: Mapping[str, str] | None = None) -> QuerySession: ...
```

- `submit` returns once the engine has accepted the statement; `native_id` is then observable
  (LB-EXEC-05). Adapters whose SDK only exposes an ID after completion set it when known and
  declare `native_query_handle = "after_completion"`.
- `batches()` is the only result transport. Consumption is driven by the runner, which drains
  every batch within the timing boundary and retains at most the configured capture
  (LB-EXEC-03/04). pandas is not part of the contract.
- Lazy engines (DataFusion, Polars) perform terminal execution inside `batches()`; building a
  plan in `submit` is not a completed query.
- Statements vs queries: `kind="statement"` is for setup/DDL and is never timed as a benchmark
  query. Multi-statement operations are separate submits.
- Default catalog/schema and session settings are fixed at `open_session` and recorded in
  `session_info`; adapters must not change them implicitly afterwards (LB-EXEC-02). Settings an
  adapter mutates (e.g. DuckDB integer division for dbOlympics) are restored on `close`.
- `LegacySessionAdapter` wraps `execute_sql_query`: `submit` runs the whole query, `batches()`
  yields nothing, `native_id` comes from returned telemetry (`query_id`) when present, `cancel`
  returns `UNSUPPORTED`.

### 3. Timing boundary

`client_duration_ns` = `perf_counter_ns` from immediately before `submit` to after the last batch
is consumed and `handle.close()` returns (LB-TIME-02). Excluded: SQL rendering, reference loading,
result comparison, observer callbacks, sink writes. Capture into memory for validation happens
inside the boundary and is recorded as `measurement.capture_policy` (`discard`, `bounded:<rows>`,
`full`). UTC wall-clock `submitted_at` / `completed_at` are recorded for correlation only.

### 4. Workloads and run plan

```python
@dataclass(frozen=True)
class QuerySpec:
    query_id: str                    # unique within a workload
    sql: str                         # already rendered for the target engine
    source_sql_hash: str             # sha256 of canonical/source text
    rendered_sql_hash: str
    source_dialect: str | None
    reference: ReferenceSpec | None = None   # None -> validation status "unchecked"

@dataclass(frozen=True)
class RunPlan:
    warmup_runs: int = 0
    repetitions: int = 1
    order: Literal["as_listed", "shuffled"] = "as_listed"
    seed: int | None = None          # recorded; required when shuffled
    stop_on_error: bool = False
    query_timeout_s: float | None = None
    capture: str = "discard"
```

Built-in benchmarks produce `QuerySpec`s from their existing rendering; custom SQL produces them
from caller records (`id`, `sql`, `dialect`) after duplicate/empty checks (LB-WORK-01). Both go
through the same runner (LB-WORK-02, T-13). Custom workloads are labelled
`workload_kind="custom"`, never as a canonical benchmark.

### 5. Attempts and outcomes

One `AttemptRecord` per execution attempt, including warm-ups, failures, timeouts and
cancellations (LB-TIME-05). The runner does not retry by default; if retries are enabled each
retry is a new attempt with the same `(query_id, phase, repetition)` and the next `attempt` index.
Status:

| status | meaning |
|---|---|
| `succeeded` | all batches consumed, handle closed |
| `failed` | engine or client error (`error.category`: `engine`, `client`, `connection`, `unsupported`) |
| `timed_out` | client deadline expired; `cancel` outcome recorded separately |
| `cancelled` | caller cancellation took effect before completion |
| `unknown` | submission/outcome uncertain (e.g. connection lost after submit); `native_id` kept, SQL not resubmitted (LB-CANCEL-04) |

### 6. Cancellation and deadlines

```python
class CancellationToken:
    def cancel(self, reason: str = "") -> None: ...    # thread-safe, idempotent
    @property
    def cancelled(self) -> bool: ...
    def wait(self, timeout: float) -> bool: ...

class CancelOutcome(Enum):
    NOT_REQUESTED, REQUESTED, CONFIRMED, ALREADY_COMPLETED, UNSUPPORTED, UNKNOWN
```

- The token is caller-owned (a `threading.Event` underneath); no Docker/Kubernetes/service
  imports (LB-CANCEL-01).
- The runner checks the token before each attempt. While a query is in flight, a watcher thread
  waits on the token or the per-query deadline and calls `handle.cancel()` once.
- A query that completes before cancel takes effect stays `succeeded`; the cancel outcome is
  `ALREADY_COMPLETED` (LB-CANCEL-04). Client timeout vs confirmed server termination are distinct
  fields (LB-CANCEL-02).
- After cancellation the run ends with `RunResult.outcome = "cancelled"`; completed attempts
  remain in the result and in already-delivered events (LB-CANCEL-05).
- Blocking SDK calls that ignore deadlines are documented per adapter; the service's process-level
  hard kill stays outside the library (LB-CANCEL-03).

### 7. Events and observers

```python
@dataclass(frozen=True)
class Event:
    schema: Literal["lakebench.event/1"]
    type: Literal["run_started", "query_started", "native_handle", "attempt_completed",
                  "validation_completed", "run_completed", "preparation_progress"]
    run_id: str
    seq: int                          # monotonically increasing per run
    at: str                           # UTC ISO-8601, microseconds, "Z"
    query_id: str | None
    phase: Literal["warmup", "measured", "setup", "validation"] | None
    repetition: int | None
    attempt: int | None
    payload: dict                     # e.g. AttemptRecord.to_dict() for attempt_completed

Observer = Callable[[Event], None]
```

- Observers are called synchronously **outside** the timing boundary, in `seq` order
  (LB-OUT-04). `native_handle` fires after `submit` returns but before batch consumption starts,
  so the clock is running; this is the one in-boundary callback and its duration is recorded in
  `measurement.observer_ns_in_boundary` so it is visible, not hidden.
- Observer exceptions are caught, logged and recorded in `RunResult.observer_errors`; the run
  continues and records remain available (policy `"isolate"`, default). Policy `"raise"` aborts
  the run after recording the current attempt.
- No delivery guarantees are claimed; the service persists records itself (LB-OUT-03).

### 8. Result model v2

```python
@dataclass(frozen=True)
class AttemptRecord:
    schema: Literal["lakebench.attempt/1"]
    # identity
    run_id: str; query_id: str; phase: str; is_warmup: bool; repetition: int; attempt: int
    # provenance
    lakebench_version: str; benchmark_id: str | None; workload_kind: Literal["builtin", "custom"]
    benchmark_version: str | None; source_sql_hash: str; rendered_sql_hash: str
    dataset_manifest_id: str | None; scale_factor: int | None; snapshot: str | None
    # engine
    engine_id: str; engine_flavor: str | None; sdk_name: str | None; sdk_version: str | None
    engine_version: str | None; compute: dict          # unknown values stay null (LB-TIME-06)
    session_settings: dict[str, str]
    # outcome
    status: str; error: ErrorInfo | None; native_id: str | None; cancel_outcome: str
    # measurements
    submitted_at: str; completed_at: str | None
    client_duration_ns: int | None; measurement_boundary: str; capture_policy: str
    row_count: int | None; engine_timings_ns: dict[str, int | None]
    # validation
    validation: ValidationInfo        # method, status ("unchecked" by default), reference id, diffs
    # extensions
    extensions: dict[str, dict]       # namespaced, e.g. {"e6data": {...}}; no secrets
```

JSON codec (LB-OUT-01, T-08): keys sorted; timestamps UTC ISO-8601 with `Z`; durations as integer
nanoseconds; `Decimal` and integers outside the IEEE-754 safe range as strings with a declared
type in the extension schema; `NaN`/`Inf` rejected. `ErrorInfo.detail` is redacted of configured
secret values before the record is built.

### 9. Legacy compatibility (task 2.3 gate)

- `BaseBenchmark.results`, `post_results()` and the existing Delta sink keep the current 24
  columns and types. `legacy.py` maps each measured (non-warm-up) `AttemptRecord` to the existing
  row: `duration_ms = client_duration_ns // 1_000_000`, `iteration = repetition`,
  `success = status == "succeeded"`, `error_message = "<type>: <detail>"`,
  `start_datetime` = local naive time (unchanged semantics).
- `iteration TINYINT`: repetitions above 127 cannot be written to the legacy table. The mapping
  raises a clear error before writing instead of overflowing. A new opt-in Delta sink schema v2
  (`lakebench.attempt/1` flattened, `INT`/`BIGINT` counters, UTC timestamps, all attempts) is
  added for new tables; existing tables are never migrated implicitly.
- Warm-up attempts and retried attempts are included in v2 output only; the legacy rows keep
  today's meaning (one row per measured repetition).

### 10. Validation hook

The runner hands captured batches (bounded by `capture`) to the validator after the timing
boundary closes; validation never re-executes the query (LB-VAL-02). The legacy sink receives a
row only after validation status is known (LB-VAL-05). Validation methods themselves are task 6.2.

## Consequences

- One code path for built-in and custom workloads; service observers get native IDs early.
- Engines need an adapter implementation to get streaming, early IDs and cancellation; others
  degrade to `LegacySessionAdapter` and declare it.
- Added thread use (cancellation watcher) in core.

## Alternatives considered

- **Callbacks inside `execute_sql_query`** (minimal change): cannot provide early native IDs or
  cancellation without changing every adapter signature anyway.
- **asyncio-based contract**: most target SDKs are synchronous; a thread-based watcher is simpler
  and works on Python 3.8.
- **Retrying by default**: hides failures in latency statistics; rejected (LB-TIME-05).

## Decisions on open questions

1. **Legacy `iteration TINYINT`**: raise a clear error before writing a repetition above 127 to the
   legacy Delta table. Never clamp or wrap; never alter an existing table's column type.
2. **v2 Delta sink**: not part of this work. The library provides the versioned JSON codec and
   in-memory `RunResult`; the service persists JSON (to S3). A v2 Delta sink can be added later
   on demand. The legacy Delta sink keeps working through the legacy mapping.
3. **Default capture**: `discard`. When validation is requested and a reference exists, the runner
   uses `bounded:<n>` with `n` = reference row count + 1 (enough to detect extra rows).

## Implementation decisions (task 4.1/4.2, recorded without review per instruction)

- **Batches**: `QueryHandle.batches()` may yield `pyarrow.RecordBatch` or a sequence of row tuples
  (row-oriented SDKs such as e6data); `len(batch)` is the row count. Avoids forcing an Arrow
  conversion inside the timing boundary for SDKs that return rows.
- **Connection errors** (`ExecutionError(category="connection")`) are recorded as `unknown`, like
  `category="unknown"`: the statement may have reached the engine, so it is never retried.
- **Retries** apply only to `failed`; `timed_out`, `cancelled` and `unknown` are never retried.
- **Deadline without native cancel**: if the adapter cannot cancel and the query completes after
  the deadline, the attempt stays `succeeded` with its true duration,
  `cancel_outcome="unsupported"` and `extensions.lakebench.deadline_exceeded=true`.
- **Observer policy "raise"** during the in-boundary `native_handle` event aborts that attempt
  without a record; for all other events the current attempt is recorded first.
- **Run outcome** values: `completed`, `completed_with_failures` (some measured attempt's final
  status is not `succeeded`), `failed` (stop_on_error or observer "raise"), `cancelled`.
  Scheduled-but-not-run items are listed as `phase:repetition:query_id`.
- **Shuffled order** is drawn once per run from `seed` and reused for every pass.
- **Legacy mapping** (`to_timer_results`) reports a wrong-result validation as `success=False`,
  matching the existing dbOlympics behaviour.
- **Cancel accepted, stream ends quietly**: if the watcher fired and the handle reported
  `confirmed` or `requested`, an attempt whose stream ended without an error is recorded as
  `cancelled`/`timed_out`, not `succeeded`, because the result may be partial. Only a handle
  answering `already_completed` (or `unsupported`/`unknown`) keeps a completed attempt
  `succeeded`.
- **Legacy adapter** cancellation is `unsupported` (its query has finished inside `submit`).
- **Engine timings** are read before `handle.close()`; that read is excluded from
  `client_duration_ns`.
- **Native sessions (tasks 4.3-4.5)**: e6data and Databricks SQL warehouse run their blocking
  `Cursor.execute()` on a helper thread (`ThreadedExecuteHandle`) so the query ID is observable
  as soon as the SDK assigns it and the watcher can cancel mid-execution. e6data reads the
  connector's private `Cursor._query_id` (pinned connector 2.3.15); Databricks reads the public
  `Cursor.query_id`, documented as set before `execute()` blocks, and `Cursor.cancel()` is
  documented as thread-safe. Cancellation is reported as `requested` (neither SDK confirms).
  DuckDB starts execution in `batches()` (after the watcher is attached) and cancels with
  `connection.interrupt()`; it has no native query ID. Session settings: DuckDB `SET`s and
  restores previous values on close; Databricks `SET key = value` (values validated, not quoted,
  because the value text is stored literally) and restores the previously read value, or
  `RESET` if it could not be read; e6data accepts none yet. None of this is live-qualified.
- **Submit never blocks indefinitely for an ID**: `ThreadedExecuteHandle` waits at most
  `id_wait_s` (1 s, capped by the deadline) for the SDK to publish an ID, so the watcher can
  always cancel. Cancel uses the live ID (SDKs may re-prepare). Closing a handle whose query is
  still running cancels it first and never closes a cursor under a running `execute()`.
- **Cancel before the native ID exists** (PR #16 review): `ThreadedExecuteHandle.cancel()` waits
  up to `cancel_id_wait_s` (5 s) for the SDK to publish the ID and then sends the cancel. If the
  ID is still missing the cancel stays pending: `batches()` sends it as soon as the ID appears,
  and raises instead of returning results while it is undelivered. The outcome is `requested`
  only when a cancel was actually sent, otherwise `unknown`. A cancel callable may return its own
  `CancelOutcome` (e.g. `already_completed`).
- **DuckDB cancel race**: DuckDB clears an interrupt issued before a query starts, so the handle
  also enforces a pending cancel before execution and between batches.
- **ClickHouse (task 5.4)**: the query ID is generated client-side (uuid4) and sent as
  `query_id`, so it is known at submit. `query_arrow_stream` blocks until the first block,
  so it runs on `ThreadedExecuteHandle`. Cancel is `KILL QUERY WHERE query_id = ... SYNC`
  from a separate client; it reports `confirmed` only for `kill_status = finished`.
  `ThreadedExecuteHandle`'s `cancel` callable may therefore return a `CancelOutcome`
  (any other value still means `requested`). Settings are per-query (no server session
  state to restore); `join_use_nulls=1` and `group_by_use_nulls=1` are defaults for
  standard SQL results. Locally qualified in Docker, not against ClickHouse Cloud.
- **Snowflake (task 5.3)**: the blocking `Cursor.execute()` publishes `sfqid` only with the
  result, so sessions submit with `Cursor.execute_async()` (ID on acceptance), poll
  `get_query_status` on a helper thread (sleep `clamp(0.02 x elapsed, 10 ms, 500 ms)`,
  recorded as `lakebench.status_poll`) and load the same query's result with
  `Cursor.query_result(sfqid)`; `get_results_from_sfqid` is avoided (0.5-5 s back-off, and a
  `RESULT_SCAN` re-query in 4.x). Cancel is `SYSTEM$CANCEL_QUERY` on a separate cursor,
  bounded and mapped to `confirmed` only when the status afterwards is `ABORTED`.
  `USE_CACHED_RESULT=FALSE` is a login session parameter of each per-session connection and
  is read back on open. Not qualified: no Snowflake account.
