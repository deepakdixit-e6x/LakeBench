# ClickHouse

Run TPC-H, TPC-DS and ClickBench queries against existing tables in a ClickHouse
database over the HTTP interface, using
[clickhouse-connect](https://github.com/ClickHouse/clickhouse-connect) (Apache-2.0).
The adapter pins clickhouse-connect 1.13.0, which requires Python 3.10 or newer.

```bash
pip install 'lakebench[clickhouse]'
```

Status: locally qualified against `clickhouse/clickhouse-server:26.8.52.10` in Docker
(see [Qualification](#qualification)). Not live-qualified against ClickHouse Cloud.

## Python API

```python
import os

from lakebench.benchmarks import TPCH
from lakebench.engines import ClickHouse

with ClickHouse(
    host=os.environ["CLICKHOUSE_HOST"],
    database="tpch_sf100",          # tables are qualified as `database.table`
    username="default",
    password=os.environ["CLICKHOUSE_PASSWORD"],
    # access_token=...,             # ClickHouse Cloud JWT instead of username/password
    # port=8443, secure=True,       # defaults: TLS on, 8443 (8123 when secure=False)
    # query_settings={"max_threads": 16},
    # client_options={"send_receive_timeout": 3600, "verify": True},
    # total_cores=..., compute_size=..., engine_version=..., cost_per_hour=...,
) as engine:
    benchmark = TPCH(engine=engine, scenario_name="clickhouse-tpch", scale_factor=100)
    benchmark.run(mode="query")
```

- **Query-only.** `SUPPORTS_LOAD = False`: tables must already exist and be loaded;
  `mode="load"`/`"load_and_query"` raise. Querying native tables and loading data are
  separate capabilities, and loading is not implemented. `TABLE_FORMAT` is `native`.
- **Qualification.** ClickHouse has no catalog. Benchmark queries are rendered with the
  `clickhouse` SQLGlot dialect and table references are qualified as `database.table`.
- **Compute metadata** stays unknown unless supplied (`total_cores`, `compute_size`,
  `cost_per_hour`). The engine version is read with `SELECT version()` unless
  `engine_version` is given.
- **Authentication**: `username` + `password` (use `password=""` for a user without
  one), or `access_token` (a ClickHouse Cloud JWT). They are mutually exclusive.
  `client_options` passes other `clickhouse_connect.get_client` options (TLS
  verification, CA certificate, timeouts); connection fields, session/retry options and the pass-through
  `generic_args`/`headers` are rejected there.

## Execution contract

`ClickHouse` implements `open_session()` (ADR-0002):

| Aspect | Behaviour |
|---|---|
| Native query ID | Generated client-side (uuid4) and sent as `query_id` with each request, so it is known at submit (`native_query_handle="on_submit"`) without polling. |
| Streaming | `client.query_arrow_stream` (ArrowStream format); one Arrow record batch per ClickHouse block. The request runs on a helper thread (`ThreadedExecuteHandle`) because the call blocks until the first block arrives. |
| Cancellation | `KILL QUERY WHERE query_id = '<id>' SYNC` from a separate client. Its connect and read timeouts are `cancel_timeout_s` (default 10 s, must be > 0, capped at 14 s so a KILL stays within the runner's 30 s cancellation-watcher join). `confirmed` only when every match reports `kill_status = finished`; `requested` for `waiting`/`pending`; `unknown` for any other status (e.g. `cant_cancel`), when the query is not found (not yet registered, or on another replica; retried for up to 1 s) or the KILL call fails; `already_completed` when the result was fully read or the server already reported an exception for the query (then no KILL is sent). Closing a handle whose result is unread (observer error, client-side decode error, broken connection) first closes the HTTP stream and then sends one `KILL QUERY ... ASYNC`, so close is bounded by a single KILL round trip. |
| Settings | Per-query settings sent with every request; no server session state is changed, so nothing needs restoring. Effective settings (with `database`) are recorded in `session_info.settings` and every attempt record. Session settings override engine `query_settings`, which override the defaults below. Adapter-managed names (`query_id`, `session_id`, `database`, `param_*`, ...) are rejected. |
| Errors | A server exception (numeric ClickHouse code) is `engine`, with the symbolic code name (e.g. `SYNTAX_ERROR`). Transport failures (connection refused/reset, broken stream, HTTP errors without a server code) are `connection`, recorded as an `unknown` outcome and never resubmitted. |
| Retries | The client is created with `query_retries=0` and no server session. clickhouse-connect still replays a read-only request once if the server closes the connection before sending response headers; the replay reuses the same `query_id`, so ClickHouse rejects it while the first execution is still running. |
| Thread safety | One engine client serves sequential queries plus concurrent KILLs; separate benchmark instances should use separate engines. |

### Standard SQL defaults

ClickHouse deviates from standard SQL in ways that change benchmark results. These
per-query settings are applied by default (and recorded) so results match standard SQL:

| Setting | Why |
|---|---|
| `join_use_nulls = 1` | Outer joins otherwise fill non-matching rows with type defaults (0, ''), so TPC-H Q13's `count(o_orderkey)` counts customers without orders. |
| `group_by_use_nulls = 1` | ROLLUP/CUBE/GROUPING SETS subtotal rows otherwise carry default keys instead of NULL (TPC-DS Q5, Q14a, Q18, Q67, Q77, Q80). |

`prefer_column_name_to_alias = 1` is not set: it fixes TPC-DS Q66 but makes ORDER BY
resolve a column before a same-named output alias, which breaks Q33, Q56, Q60 and Q71.
`allow_lossy_numeric_supertype` is not set because it would silently convert Decimal to
Float64 (LB-SQL-04).

### Result representation

- `Decimal(P, S)` columns arrive as Arrow `decimal128` and convert to Python `Decimal`.
- `Nullable(T)` NULLs stay NULL (`None`).
- `Date`/`Date32` arrive as Arrow `date32`; `DateTime64` as an Arrow timestamp with its
  time zone.
- `DateTime` (seconds) arrives as **`uint32` epoch seconds**: ClickHouse's Arrow output
  has no timestamp mapping for it. TPC-H/TPC-DS results contain no `DateTime` columns;
  custom workloads that compare `DateTime` values must convert explicitly.
- `String` arrives as Arrow `string` (clickhouse-connect sets
  `output_format_arrow_string_as_string`).

## Known unsupported queries and semantic differences

Never dropped or rewritten: these queries are submitted as rendered and fail explicitly
(or are reported as differing) rather than being altered to pass (LB-SQL-04).

**Fail at plan time** (EXPLAIN on empty tables, ClickHouse 26.8.52.10):

| Query | Error | Cause |
|---|---|---|
| TPC-DS q47 | `UNKNOWN_IDENTIFIER` | The outer query reads `d_year` from CTE `v2`, whose column is selected as `v1.d_year`; ClickHouse names that column `v1.d_year`. |
| TPC-DS q57 | `UNKNOWN_IDENTIFIER` | Same pattern as q47. |
| TPC-DS q66 | `ILLEGAL_AGGREGATION` | `SUM(jan_sales) AS jan_sales`: ClickHouse resolves the inner `jan_sales` to the alias (see `prefer_column_name_to_alias` above). |
| TPC-DS q75 | `ILLEGAL_TYPE_OF_ARGUMENT` | `0.0` renders as a Float64 literal; Decimal vs Float64 in a conditional has no lossless common type. |

All 22 TPC-H, the other 99 TPC-DS and all 43 ClickBench queries plan.

**Run, but results differ from standard SQL** (TPC-DS dsdgen SF0.01 compared with
DuckDB on the same data):

| Queries | Cause |
|---|---|
| TPC-H q8; TPC-DS q2, q11, q20, q49, q59, q78, q98 | `Decimal / Decimal` keeps the dividend's scale and truncates (e.g. `0.0370` vs `0.03707...`); a rounded ratio can then differ in the last reported digit (q2, q78), and ratio comparisons can change row sets (q11). There is no server setting for this. |
| TPC-DS q17 | `stddevSamp` of a single value is `nan` instead of NULL. |
| TPC-DS q27, q36 | `ROLLUP` over an empty input returns no grand-total row (standard SQL returns one). Data dependent: only when the filtered input is empty. |
| TPC-DS q90 | At SF0.01 the denominator is 0 and ClickHouse raises `ILLEGAL_DIVISION` for Decimal division by zero. Data dependent. |

Results compared within floating-point tolerance (AVG/STDDEV return Float64 on both
engines): TPC-H q1; TPC-DS q7, q9, q12, q26, q28, q39a, q89. All other TPC-H (20) and
TPC-DS (81) queries matched DuckDB exactly on value.

## Qualification

Locally qualified against `clickhouse/clickhouse-server:26.8.52.10` in Docker with
clickhouse-connect 1.13.0 (`tests/integration/test_clickhouse_live.py`):

- TPC-H SF0.01 (DuckDB `dbgen`) loaded into MergeTree tables derived from the canonical
  DDL: all 22 queries succeed through `TPCH(...).run(mode="query")` and through
  `run(mode="query", plan=RunPlan(query_timeout_s=60))`; 20 match DuckDB exactly, q1
  within float tolerance, q8 after truncating DuckDB's ratio to 4 decimal places.
- TPC-DS SF0.01 (DuckDB `dsdgen`): see the lists above.
- ClickBench: all 43 queries run on the committed 100-row sample.
- Cancellation of `SELECT count() FROM numbers(1000000000000)`: submit returns in under
  1 ms with the query ID, `KILL QUERY ... SYNC` confirms in about 0.1 s, the result
  stream ends with `QUERY_WAS_CANCELLED`, the query leaves `system.processes`, and the
  same session runs the next query. A 1 s `RunPlan.query_timeout_s` deadline yields
  `timed_out` / `confirmed` in about 1.0 s.

Not qualified: ClickHouse Cloud (TLS, JWT access tokens, multi-replica services where a
KILL may reach a different replica and report `unknown`), large scale factors, and
`DateTime` result comparison.

### Running the live tests

```bash
scripts/clickhouse_local.sh start        # clickhouse/clickhouse-server:26.8.52.10 on localhost:18123
uv sync --group dev --extra clickhouse --extra duckdb
LAKEBENCH_CLICKHOUSE_URL=http://lakebench:lakebench@localhost:18123 \
    uv run pytest tests/integration/test_clickhouse_live.py -v -s
scripts/clickhouse_local.sh stop
```

The tests create their own databases (`lakebench_it_*`), generate data with DuckDB's
`tpch`/`tpcds` extensions (downloaded on first use) and copy it in with
`clickhouse_connect.insert_arrow`. That is test setup only.
