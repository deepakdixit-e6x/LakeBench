# Snowflake

Run TPC-H, TPC-DS and ClickBench queries against tables that already exist in Snowflake,
on an existing warehouse, through
[`snowflake-connector-python`](https://github.com/snowflakedb/snowflake-connector-python)
(Apache-2.0, pinned to 4.8.0).

**Not qualified: no Snowflake account was available.** Everything below was built from the
connector's public API and source code and is tested with a fake connector. Nothing has
run against Snowflake. See [What is unverified](#what-is-unverified).

```bash
pip install 'lakebench[snowflake]'   # Python >= 3.10
```

The engine is query-only (`SUPPORTS_LOAD = False`): `run(mode="load")` and
`run(mode="load_and_query")` are rejected and no Delta mount or working directory is used.
Loading data into Snowflake native tables is a separate capability that this adapter does
not provide; load the tables beforehand.

## Python API

```python
from lakebench.benchmarks import TPCH
from lakebench.engines import Snowflake
from lakebench.execution import RunPlan

engine = Snowflake(
    account="myorg-myaccount",
    user="BENCH",
    warehouse="BENCH_WH",
    database="TPCH_DB",
    schema="SF100",
    role="BENCH_ROLE",
    private_key_file="/secrets/rsa_key.p8",   # or password=, oauth_token=, programmatic_access_token=
    private_key_passphrase="...",
    query_tag="lakebench-run-42",
)
benchmark = TPCH(engine=engine, scenario_name="sf100", scale_factor=100)
benchmark.run(mode="query", plan=RunPlan(query_timeout_s=600))
```

Configuration:

- Context: `account`, `user`, `warehouse`, `database`, `schema`, optional `role`. The
  warehouse must exist; it is never created, resized, resumed or suspended by LakeBench
  (auto-resume applies as configured on the warehouse).
- Authentication, exactly one, all non-interactive:
  - `password`;
  - key pair: `private_key_file` (passed to the connector with `private_key_file_pwd`),
    or `private_key` as PEM text/bytes, decrypted locally with `private_key_passphrase`
    and handed to the connector as DER (the 4.x connector only accepts DER bytes);
  - `oauth_token` (`authenticator="oauth"`): an OAuth access token obtained elsewhere;
  - `programmatic_access_token` (`authenticator="PROGRAMMATIC_ACCESS_TOKEN"`).
  Browser SSO, MFA prompts and the connector's interactive OAuth flows are not exposed.
- `query_tag`: session `QUERY_TAG`. Each query the runner submits is tagged
  `<query_tag>:<query id>` (or just the query ID) through a per-statement parameter, so
  query history can be joined to attempt records.
- `session_parameters`: Snowflake session parameters for every connection, e.g.
  `{"STATEMENT_TIMEOUT_IN_SECONDS": 3600}`. Names are upper-cased; values are strings,
  numbers or booleans. `USE_CACHED_RESULT` and `QUERY_TAG` have their own parameters.
- `enable_result_cache` (default `False`): see below.
- `connection_options`: further `snowflake.connector.connect` arguments such as
  `login_timeout`, `network_timeout` or `host`. Named parameters are rejected here.
- `compute_size`, `engine_version`, `cost_per_hour`: read or left unknown when omitted
  (see [Compute metadata](#compute-metadata)).
- `status_poll_min_s`, `status_poll_fraction`, `status_poll_max_s`, `cancel_timeout_s`:
  see [Measurement notes](#measurement-notes).

Identifiers: queries are qualified as `database.schema.table` with unquoted identifiers,
so Snowflake resolves them case-insensitively (as upper case). Tables, databases and
schemas created with quoted lower/mixed-case names will not be found. ClickBench's
mixed-case column names (`SearchPhrase`, `EventTime`, ...) likewise assume an unquoted
(upper-case) table definition.

## Service configuration (`lakebench_api`)

`lakebench_api` describes the engine as `snowflake` (flavor `warehouse`, rendering profile
`snowflake`, query-only, `native_query_handle = "on_submit"`, `cancellation = "native"`).
Its configuration schema has the context fields above and one `auth` alternative per
method: `password` (`password`), `key_pair_file` (`private_key_file`, optional
`private_key_passphrase`), `key_pair` (PEM `private_key`, optional `private_key_passphrase`),
`oauth` (`token`) and `pat` (`token`). Password, private key, passphrase, tokens and
`connection_options` are marked secret (`writeOnly`, `x-lakebench-secret`). The schema
enforces what the engine checks: `connection_options` rejects the named connection
arguments (and `numpy`/`converter_class`, which would change numeric types);
`session_parameters` values must be strings, numbers or booleans and its keys must not be
`USE_CACHED_RESULT` or `QUERY_TAG` in any letter case; `query_tag` is at most 2000
characters; `status_poll_fraction` is below 1; and `status_poll_min_s <= status_poll_max_s`
is checked by `validate_engine_config` as a cross-field rule.

## Result cache

Snowflake serves a repeated identical query from its 24-hour result cache without running
it, which would make every repetition after the first meaningless as a timing. The adapter
therefore sets `USE_CACHED_RESULT=FALSE` as a login session parameter on every connection
by default (the same reasoning as `use_cached_result` for Databricks SQL warehouses).
Opening a session reads the parameter back with `SHOW PARAMETERS ... IN SESSION` and fails
if Snowflake reports a different value. The effective value is in every attempt's
`session_settings`. `enable_result_cache=True` (or a session setting
`{"USE_CACHED_RESULT": "TRUE"}`) keeps the cache, and that is recorded the same way.

The warehouse's local disk cache is not affected by this parameter; warm-up runs exist for
that.

## Execution contract

- **Rendering**: SQLGlot `snowflake` dialect. All 22 TPC-H, 103 TPC-DS and 43 ClickBench
  queries render and re-parse with SQLGlot's Snowflake dialect (tested). Canonical NULL
  ordering is kept explicit (`NULLS FIRST` where Snowflake's default differs), limits and
  filters are unchanged, and no exact aggregate becomes an approximate one (LB-SQL-04).
- **Exact numerics**: connections are opened with `arrow_number_to_decimal=True`. Without
  it, the 4.x connector converts scaled `NUMBER(p, s)` columns to Arrow `float64`
  (`CArrowTableIterator::convertScaledFixedNumberColumnToDoubleColumn`); with it they become
  `decimal128(38, s)`. Scale-0 numbers stay integers. The row fallback (`fetchmany`)
  returns `decimal.Decimal`. NULLs stay null/None.
- **Legacy path** (`run(mode="query")`): `execute_sql_query` uses the blocking
  `Cursor.execute()` and drains every Arrow batch inside the timer; it returns `query_id`
  (`cursor.sfqid`, known after completion) and `row_count`.
- **Sessions** (`run(..., plan=...)`, `open_session(settings)`): each session opens its own
  connection, so session parameters are per connection and nothing needs restoring;
  `close()` closes it. Opening runs `SELECT CURRENT_WAREHOUSE(), CURRENT_DATABASE(), ...`
  and fails if the warehouse, database or schema is not current (wrong name or missing
  grant). If opening fails, the connection is closed. `SessionInfo.settings` records
  database, schema, warehouse, role, the session parameters, the result transport and the
  status polling schedule.
- **Native query ID on submit**: see below. `SessionInfo.native_query_handle = "on_submit"`.
- **Results**: `Cursor.fetch_arrow_batches()` (Snowflake result chunks as Arrow tables),
  with a `fetchmany()` fallback for results that are not in Arrow format (some `SHOW`/DDL
  results) and for a connector that cannot produce Arrow at all (its nanoarrow extension
  failed to import: `ProgrammingError` errno 255003/255004, or 5.x `MissingDependencyError`;
  the connector then asks Snowflake for JSON results). Rows use the connector's default
  converter, which returns `Decimal` for scaled NUMBER; `numpy`/`converter_class` options
  are rejected for that reason. Every batch is consumed inside the timing boundary.
- **Cancellation** (`cancellation = "native"`): `SELECT SYSTEM$CANCEL_QUERY('<sfqid>')` on a
  separate cursor of the session's connection (the connector declares `threadsafety = 2`:
  connections may be shared between threads, cursors may not), followed by one
  `get_query_status`. The call is bounded by `cancel_timeout_s` (10 s) on a helper thread
  and never raises. Outcomes:

  | `SYSTEM$CANCEL_QUERY` answer | status read afterwards | `CancelOutcome` |
  |---|---|---|
  | `query [<id>] terminated.` | `ABORTED` | `confirmed` |
  | `query [<id>] terminated.` | `SUCCESS` | `already_completed` |
  | `query [<id>] terminated.` | anything else or unreadable | `requested` |
  | `Identified SQL statement is not currently executing.` | terminal (`SUCCESS`, `FAILED_*`, `ABORTED`) | `already_completed` |
  | `Identified SQL statement is not currently executing.` | running or unreadable | `unknown` |
  | anything else, an error, or no answer within `cancel_timeout_s` | | `unknown` |

  When status polling has already seen `SUCCESS`, `cancel()` answers `already_completed`
  without a request. A cancel before Snowflake has returned the query ID uses
  `ThreadedExecuteHandle`'s pending cancel: it waits up to 5 s for the ID and sends the
  cancel then; otherwise it answers `unknown` and the cancel is sent as soon as the ID
  arrives. Either way `SYSTEM$CANCEL_QUERY` is sent at most once per query.
  `Cursor.abort_query()` is not used: it returns a bare boolean whose meaning differs
  between connector 4.x (request accepted) and 5.x (query aborted).
- **Close cannot stall**: closing a handle whose query still runs cancels it, stops status
  polling and closes the cursor once the helper thread exits (at most 30 s; the cursor is
  left open rather than closed under a running call). Closing a session closes its open
  handles first, then the connection; if a helper thread is still inside a connector call
  after that wait, the connection is left open with a warning instead.
- **Errors**: `ProgrammingError` and other `DatabaseError`s are `engine` errors with
  `code` = the connector's `errno` (for example `2003` object does not exist, `604` SQL
  execution canceled). `OperationalError` and HTTP/transport failures are `connection`
  errors, which the runner records as `unknown` and never resubmits. `InterfaceError`,
  `NotSupportedError` and local errors are `client` errors. Error text is redacted of the
  configured password, tokens and key passphrase.
- **Engine timings**: not reported (`engine_timings_ns` is empty). Snowflake's
  compilation/queued/execution breakdown is only in query history
  (`INFORMATION_SCHEMA.QUERY_HISTORY_BY_SESSION` or `ACCOUNT_USAGE.QUERY_HISTORY`), which
  is another query per attempt that needs the warehouse and can lag behind completion.
  The connector's public status API returns only the status. Join query history on the
  recorded `native_id` / `QUERY_TAG` afterwards instead.

## Measurement notes

The blocking `Cursor.execute()` does not expose the query ID until Snowflake returns the
result: the 4.x connector sets `cursor.sfqid` only after `_execute_helper` returns (the
server holds the request up to its long-poll window and the client follows
`getResultUrl` internally), and 5.x sets it from the response. A helper thread running
`execute()` (`ThreadedExecuteHandle`, as for Databricks) would therefore give no early ID.

So a session query is submitted with `Cursor.execute_async()`, which returns the query ID
as soon as Snowflake accepts the statement (one round trip). A helper thread then polls
`Connection.get_query_status(sfqid)` and, once the status is terminal, loads the result
of the same query with `Cursor.query_result(sfqid)` (`GET /queries/<id>/result`). The
connector's `get_results_from_sfqid()` is deliberately not used: it waits with
0.5 s, 0.5 s, 1 s, 1.5 s, 2 s, 4 s, 5 s back-off steps, and in 4.x it fetches the result
through a second query, `SELECT * FROM TABLE(RESULT_SCAN('<id>'))`.

Polling adds latency compared with the blocking call's server-side long poll. The schedule
bounds it relative to the query's duration: the sleep between status requests is
`clamp(status_poll_fraction × elapsed, status_poll_min_s, status_poll_max_s)`, by default
`clamp(0.02 × elapsed, 10 ms, 500 ms)`. Completion is detected at most one sleep plus one
status round trip late, so the added client time is about one round trip plus 10 ms for
short queries, about 2 % of the duration for queries between 0.5 s and 25 s, and at most
500 ms beyond that. Status requests are cheap metadata calls (no warehouse); there are at
most about 50 in the first 0.5 s (fewer with a real round trip), about 200 more up to
25 s, then two per second. Loading the result adds one round trip. The schedule is recorded in every attempt's `session_settings` as
`lakebench.status_poll`. The legacy path (`execute_sql_query`) uses the blocking call and
has none of this overhead, but its query ID is only known after completion.

## Compute metadata

`compute_size` and warehouse type and scaling are read from `SHOW WAREHOUSES LIKE
'<warehouse>'` when `compute_size` is not given (the role must be able to see the
warehouse; otherwise they stay unknown). The Snowflake version comes from
`CURRENT_VERSION()`. Snowflake publishes no core counts for warehouse sizes, so
`total_cores` is always unknown; the runner's CPU count is never substituted (LB-TIME-06).

## What is unverified

Without a Snowflake account none of this has been observed against the service:

- That `execute_async` + `get_query_status` + `query_result` returns the complete result
  for every benchmark query, including multi-chunk results fetched from cloud storage,
  and that `fetch_arrow_batches()` streams them with bounded memory.
- The real added latency of status polling (round-trip time to the account) and whether
  long runs hit monitoring-endpoint rate limits.
- The exact `SYSTEM$CANCEL_QUERY` answer texts and the status Snowflake reports for a
  cancelled query (`ABORTED` versus `FAILED_WITH_ERROR` with errno 604). The mapping
  only claims `confirmed` for `ABORTED`.
- That login session parameters (`USE_CACHED_RESULT`, `QUERY_TAG`) apply as expected and
  that a per-statement `QUERY_TAG` overrides the session tag.
- `SHOW WAREHOUSES` column names (`size`, `type`, `min_cluster_count`, ...).
- Key-pair, OAuth and PAT authentication against a real account (only the connector's
  argument validation was exercised, offline).
- SQL semantics of the rendered queries on Snowflake. All queries render and re-parse,
  but none has run. Points to check on first contact:
  - ClickBench Q29 uses `REGEXP_REPLACE(Referer, '^https?://(?:www\\.)?([^/]+)/.*$', '\\1')`.
    Snowflake regular expressions are POSIX ERE; the non-capturing group `(?:...)` may be
    rejected, in which case the query must fail visibly (it must not be rewritten in a way
    that changes its result).
  - ClickBench assumes `EventTime` is a `TIMESTAMP` and `EventDate` a `DATE` (Q19 uses
    `DATE_PART(MINUTE, EventTime)`, Q43 `DATE_TRUNC('MINUTE', EventTime)` and compares
    `EventDate` with string literals).
  - Decimal division follows Snowflake's scale rules, which can differ in the last digits
    from other engines; validation tolerances apply.
- Connector 5.x: the adapter uses only methods present in both 4.8.0 and 5.2.0 (checked in
  their source), but it is tested and pinned against 4.8.0 only.

## Live qualification checklist

1. Create a role/warehouse/database with TPC-H SF1 loaded, and a key pair for the user.
2. Run `tests/test_snowflake_engine.py` with the connector installed (the real-class tests
   run then), then TPC-H SF1 with `RunPlan(repetitions=2)`; check `USE_CACHED_RESULT` in
   the records and that repetition 2 is not a cache hit in query history.
3. Compare `client_duration_ns` with query history `TOTAL_ELAPSED_TIME` for the same
   `native_id` to measure the polling overhead.
4. Cancel a long query (`RunPlan(query_timeout_s=1)` on a slow query); record the cancel
   answer and status; confirm the attempt is `timed_out` and the query ends in history.
5. Run ClickBench; record whether Q29 is accepted.
