# Trino and Starburst Galaxy

Run TPC-H, TPC-DS and ClickBench queries against tables that already exist in a Trino
catalog, through the official [`trino` Python client](https://github.com/trinodb/trino-python-client)
(Apache-2.0, pinned to 0.340.0). Two engines share one adapter:

| Engine | `ENGINE_ID` | Qualification |
|---|---|---|
| `Trino` | `trino` | Locally qualified against `trinodb/trino:483` in Docker (see below). |
| `StarburstGalaxy` | `starburst_galaxy` | **Not qualified**: no Galaxy account was available. |

Galaxy reuses the Trino adapter, but it is a separate product profile with its own engine
ID, descriptor and qualification (LB-EXT-02). Passing the Trino tests says nothing about
Galaxy.

```bash
pip install 'lakebench[trino]'
```

Both engines are query-only (`SUPPORTS_LOAD = False`): `run(mode="load")` and
`run(mode="load_and_query")` are rejected. Which table formats and storage a catalog
offers depends on the selected catalog (Hive, Iceberg, Delta Lake, memory, ...); LakeBench
does not infer it from the engine.

## Python API

```python
from lakebench.benchmarks import TPCH
from lakebench.engines import Trino
from lakebench.execution import RunPlan

engine = Trino(
    host="trino.example.com",         # https on 443 by default
    catalog_name="iceberg",
    schema_name="tpch_sf100",
    user="bench",
    password="...",                   # HTTP basic auth, or access_token="<JWT/OAuth token>"
    session_properties={"join_distribution_type": "AUTOMATIC"},
)
benchmark = TPCH(engine=engine, scenario_name="sf100", scale_factor=100)
benchmark.run(mode="query", plan=RunPlan(query_timeout_s=600))
print(benchmark.last_run_result.attempts[0].engine_timings_ns)
```

Configuration:

- `host`, `port` (443 for https, 8080 for http when omitted), `http_scheme` (`https`
  default). A host given as a URL (`http://localhost:18080`) decides the scheme and port.
  Credentials are refused over plain http. `request_timeout` must be positive.
- Authentication, all non-interactive: `password` (HTTP basic), `access_token` (sent as
  a bearer token; works for JWT and for an OAuth 2.0 access token obtained elsewhere), or
  none (an unsecured coordinator, e.g. the local container). The client's interactive
  OAuth 2.0 redirect flow and Kerberos are not exposed.
- `roles` (a system role or `{catalog: role}`), `session_properties`, `client_tags`,
  `source` (default `lakebench`), `verify`, `request_timeout`.
- `connection_options`: further `trino.dbapi.connect` arguments such as `encoding`
  (spooling protocol), `http_headers` or `max_attempts`. Named parameters are rejected
  here.
- Compute metadata (`total_cores`, `compute_size`) is unknown unless supplied; it is
  never derived from the client machine. `engine_version` is read with
  `SELECT version()` when omitted.

## Execution contract

- **Rendering**: SQLGlot `trino` dialect; table references are qualified as
  `catalog.schema.table`. Canonical queries are not edited (LB-SQL-04).
- **Legacy path** (`run(mode="query")`): `execute_sql_query` drains every row inside the
  timer and returns `query_id`, `row_count` and Trino query statistics as telemetry.
- **Sessions** (`run(..., plan=...)`, `open_session(settings)`): each session opens its
  own client connection. Settings are Trino session properties sent with every request
  (`X-Trino-Session`), so nothing global changes and nothing needs restoring. They are
  validated with `SELECT 1` while opening, and recorded in `SessionInfo.settings`
  together with catalog, schema, roles and the requested result encoding
  (`client.encoding`). Sessions are independent, so several may be open at once.
- **Native query ID on submit**: `Cursor.execute()` POSTs the statement (which assigns
  the query ID) and then blocks until rows arrive, so it runs on a helper thread
  (`ThreadedExecuteHandle`); `submit` returns as soon as `Cursor.query_id` is set.
- **Cancellation**: `Cursor.cancel()` sends `DELETE` on the query's current `nextUri`,
  which Trino turns into `USER_CANCELED`. It issues a single request on the
  connection's `requests` session and is safe to call from the runner's watcher thread
  (verified live). A cancel issued before the coordinator assigned the query ID waits
  for the ID (up to 5 s, then it stays pending and is sent as soon as the ID appears;
  results are not returned meanwhile). If the cancel races the client setting `nextUri`,
  it is retried for up to 1 s. The outcome is `requested`
  (the server confirmation is not awaited); `already_completed` once the last page
  has arrived.
- **Results**: rows are fetched in batches of 10,000 row lists. The client converts
  values to Python types (DECIMAL to `Decimal`, DATE to `date`), which is part of the
  client-observed time.
- **Engine timings** (`engine_timings_ns`) from the final `QueryStats`:
  `queued_ns`, `analysis_ns`, `planning_ns`, `finishing_ns`, `elapsed_ns`, `cpu_ns`
  and `wall_ns` (Trino reports milliseconds; `cpu`/`wall` are summed over tasks).
  Missing fields stay `None`. State, node count, splits, processed rows/bytes, peak
  memory and spilled bytes go to the attempt's `extensions.engine`.
- **Errors**: Trino query errors are `engine` errors with Trino's error name as the code
  (`SYNTAX_ERROR`, `USER_CANCELED`, ...). Transport failures and HTTP 5xx (also when the
  client re-raises them as `OperationalError`) are `connection` errors (recorded as `unknown`, never resubmitted); other HTTP statuses
  are `engine`; local decoding errors are `client`.

## Local qualification with Docker

```bash
docker run -d --name lakebench-trino -p 18080:8080 trinodb/trino:483
uv sync --group dev --extra trino --extra duckdb
LAKEBENCH_TRINO_URL=http://localhost:18080 uv run pytest tests/integration/test_trino_live.py -v -s
docker rm -f lakebench-trino
```

The container's `tpch` catalog generates TPC-H data with unprefixed column names
(`orderkey`) and DOUBLE prices, so it cannot run the canonical queries directly. The
test creates the canonical TPC-H DDL in the `memory` catalog and fills it from
`tpch.tiny` with explicit casts (set `LAKEBENCH_TRINO_TPCH_SCHEMA=sf1` for SF1). TPC-DS
and ClickBench tables are created empty from their canonical DDL so every rendered
query can be planned with `EXPLAIN`.

Results on `trinodb/trino:483`, trino client 0.340.0, TPC-H `tiny`:

- `TPCH(...).run(mode="query")`: 22/22 queries succeed.
- `TPCH(...).run(mode="query", plan=RunPlan(query_timeout_s=300))`: 22/22 succeed;
  every attempt has a native query ID, engine timings and `state=FINISHED`.
- q1, q3, q5, q6, q10, q12, q13, q14, q16 and q19 match DuckDB on the same data
  (exported through the client). Integers, strings and decimal sums are identical.
  Trino keeps `AVG(decimal(p, s))` and decimal division at `decimal(p, s)` (rounded
  half up) where DuckDB returns DOUBLE, so those values (q1's averages, q14's
  percentage) agree at Trino's result scale. `CHAR(n)` values come back blank-padded.
- A long cross join on `tpch.sf100` has its query ID 3 ms after submit; after
  `cancel()` `system.runtime.queries` shows `FAILED` / `USER_CANCELED`, and the same
  session runs the next query. A runner deadline (`query_timeout_s=3`) records
  `timed_out` with `cancel_outcome=requested`, and the server shows `USER_CANCELED`.
- An unknown column fails as `engine` / `COLUMN_NOT_FOUND` with the query ID; an
  unknown session property fails when the session is opened.

## Known unsupported queries

All 22 TPC-H, 103 TPC-DS and 43 ClickBench queries render. These plan-time failures
on Trino 483 are dialect differences in the canonical SQL; they fail explicitly with
Trino's error and are not rewritten (no reviewed compatibility rule exists yet):

| Benchmark | Queries | Trino error |
|---|---|---|
| TPC-DS | q16, q32, q58, q83, q92, q94, q95 | `TYPE_MISMATCH`: a string literal is compared with a DATE column; Trino has no implicit varchar-to-date coercion |
| TPC-DS | q36, q70, q86 | `INVALID_ARGUMENTS`: ORDER BY refers to a SELECT alias computed from `grouping()` |
| ClickBench | q19, q29 | `COLUMN_NOT_FOUND`: GROUP BY refers to a SELECT alias |
| ClickBench | q37-q43 | `TYPE_MISMATCH`: `EventDate` (DATE) compared with string literals |

TPC-DS planned 93/103 and ClickBench 34/43 on empty tables; they were not executed on
data.

## Starburst Galaxy

```python
from lakebench.engines import StarburstGalaxy

engine = StarburstGalaxy(
    host="<account>-<cluster>.trino.galaxy.starburst.io",
    catalog_name="my_catalog",
    schema_name="tpch_sf100",
    user="me@example.com",
    role="accountadmin",      # sent as user "me@example.com/accountadmin"
    password="...",
)
```

Defaults: https on port 443, HTTP basic authentication with the Galaxy
`<email or service account>/<role>` user string, following Starburst's client
connection documentation. A host outside `*.galaxy.starburst.io` is accepted with a
warning.

Untested without a Galaxy account:

- Authentication and the `user/role` convention, and service-account logins.
- Whether `SELECT version()`, `system.runtime.queries` and `DELETE nextUri` cancellation
  behave as on open-source Trino.
- Whether Galaxy answers with the spooling protocol for the client's default
  `encoding`, and the effect on timings.
- Query semantics against Galaxy catalogs (the known-unsupported list above is from
  Trino 483 only), and which catalogs/table formats are available.
- `QueryStats` field availability for engine timings.
