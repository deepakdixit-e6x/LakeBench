# Lakeserve

Run TPC-H, TPC-DS and ClickBench queries against Iceberg tables served by
[Lakeserve](https://github.com/contrastdata/lakeserve) (Apache-2.0), a SQL server for Apache
Iceberg that speaks Apache Spark Connect. LakeBench connects to its coordinator with PySpark
(`pyspark[connect]` 4.x).

```bash
pip install 'lakebench[lakeserve]'
```

**Lakeserve is a remote engine: LakeBench does not start it.** Whoever runs Lakeserve
(standalone, or a coordinator with workers, as in
[Lakeserve's benchmarks](https://github.com/contrastdata/lakeserve-benchmarks)) gives LakeBench
the coordinator's Spark Connect endpoint and password, the same way an e6data or Databricks
endpoint is given. Starting, stopping and cache resets belong to that deployment.

The engine is query-only (`SUPPORTS_LOAD = False`): tables must already exist in a catalog
configured on the server. `run(mode="load")` and `run(mode="load_and_query")` are rejected.
Lakeserve reads Iceberg tables only.

## Tables: Iceberg in AWS Glue

The intended path is LakeBench's own datasets: a dataset job loads TPC-H or TPC-DS as Iceberg and
registers it in AWS Glue (`register` section, [ADR-0006](../../adr/0006-catalog-registration.md));
Lakeserve's `glue` catalog then serves those tables. On the Lakeserve side
([catalogs](https://github.com/contrastdata/lakeserve/blob/main/docs/catalogs.md)):

```toml
[catalog]
default_catalog = "glue"
list = [
  { name = "glue", type = "glue", region = "us-east-1", warehouse = "s3://<bucket>/<prefix>" },
]
```

Lakeserve uses the default AWS credential chain (instance profile or IRSA role) for Glue and S3; it
needs `glue:GetTable`/`GetDatabase` and `s3:GetObject` on the dataset prefix. In LakeBench,
`catalog_name` is the catalog's name (`glue`) and `schema_name` the Glue database, so queries read
`glue.<database>.<table>`.

## Python API

```python
from lakebench.benchmarks import TPCDS
from lakebench.engines import Lakeserve
from lakebench.execution import RunPlan

engine = Lakeserve(
    host="lakeserve-coordinator.internal",   # Spark Connect on 15002 by default
    password="...",                          # the server's --password-file / LAKESERVE_PASSWORD
    catalog_name="glue",
    schema_name="tpcds_sf100",
    compute_size="1x m8gd.16xlarge",
)
benchmark = TPCDS(engine=engine, scenario_name="sf100", scale_factor=100)
benchmark.run(mode="query", plan=RunPlan(query_timeout_s=300))
```

Configuration:

- `host`, `port` (default `15002`). The host is a hostname or IP address (IPv6 in brackets).
- `password`: the only credential Lakeserve accepts over Spark Connect (it rejects `token`). Omit it
  only for a server started with `--no-password`. It is sent in the Spark Connect URL and never
  recorded in results.
- `use_ssl` (default false): Lakeserve's endpoint is plaintext HTTP/2; set it only when a
  TLS-terminating proxy sits in front of the coordinator.
- `session_settings`: Lakeserve session settings (`lakeserve.*` and the `spark.*` settings it
  supports), applied to every session. Unknown names fail when a session opens.
- `total_cores`, `compute_size`, `cost_per_hour`: deployment metadata for results; never inferred.
- `engine_version`: read with `SELECT version()` (e.g. `0.2.1`) when omitted. Spark Connect itself
  always reports Spark `4.2.0`, so that value is not used.

Service job (`lakebench.job/1`, [runner](../../e6/runner.md)):

```json
"engine": {"id": "lakeserve", "config": {
  "host": "lakeserve-coordinator.internal", "catalog_name": "glue", "schema_name": "tpcds_sf100",
  "auth": {"method": "password", "password": {"$env": "LAKESERVE_PASSWORD"}},
  "compute_size": "1x m8gd.16xlarge"
}}
```

The release publishes a `lakeserve` runner image (`<version>-lakeserve`).

## Result reuse is off by default

Lakeserve reuses the complete result of an earlier query over the same data by default
(`lakeserve.reuse.rows = true`), so a repeated benchmark query would return a kept result
without running. Every LakeBench session sets **`lakeserve.reuse.rows = false`**; it is recorded
in each run's session settings. Join build reuse (`lakeserve.reuse.enabled`) stays as the server
ships it (on), as in Lakeserve's own benchmarks. Both can be overridden with `session_settings`.

## Execution

- Each LakeBench session is its own Spark Connect session (its own settings, current database and
  temporary views).
- A query is sent as one SQL relation (PySpark's `spark.sql()` would send it twice) and its Arrow
  batches stream to the runner as they arrive. Statements (DDL, `SET`) are sent as SQL commands.
- The Spark Connect operation ID is assigned by LakeBench before sending, so the native query ID is
  known on submit, and cancellation (`cancel()`, a timeout, the runner's cancellation token)
  interrupts exactly that operation. The server confirms the interrupt (`cancel_outcome =
  confirmed`) and the query fails with `OPERATION_CANCELED`.
- Errors: Spark error conditions (`OPERATION_CANCELED`, ...) or gRPC statuses (`UNAUTHENTICATED`)
  become the error code; `UNAVAILABLE`, `DEADLINE_EXCEEDED` and exhausted client retries are
  `connection` errors.
- The adapter uses two PySpark Spark Connect client internals
  (`_execute_plan_request_with_metadata`, `_execute_and_fetch_as_iterator`), the same in 4.0 to
  4.3; the extra allows `pyspark[connect]>=4.0,<5`. Closing a session closes only its own gRPC
  channel: in PySpark 4.0 and 4.1, `SparkConnectClient.close()` (from `SparkSession.stop()` or
  garbage collection) also shuts down a thread pool every session in the process shares.
- An unreachable server is retried by PySpark with backoff (its default policy, several minutes)
  before the run fails with a `connection` error.

## Qualification

Locally tested against `ghcr.io/contrastdata/lakeserve:0.2.1` (`lakeserve start`, single node,
Docker) with pyspark 4.0.1: TPC-H and TPC-DS generated at SF 0.1 by the bundled tpcgen-cli, created
as Iceberg tables in the server's local catalog, and compared with DuckDB reading the same Parquet
files ([`tests/integration/test_lakeserve_live.py`](../../../tests/integration/test_lakeserve_live.py)).

- TPC-H: all 22 queries run and match DuckDB.
- TPC-DS: 101 of 103 statements run; 99 match DuckDB.
- ClickBench: rendered only.
- AWS Glue: the same 0.2.1 image with a `glue` catalog (us-east-1), run on a laptop, read the TPC-H
  SF1 Iceberg tables a LakeBench dataset job loaded to S3 and registered in Glue; all 22 queries
  succeeded through the runner (hyphenated database names are quoted). A sized Lakeserve deployment
  next to the data has not been qualified yet.

### Known differences (TPC-DS, SF 0.1)

| Query | What happens |
|---|---|
| q64 | Does not finish. Lakeserve 0.2.1 plans `customer_demographics cd1 × cd2` (1.9M rows each, at every scale) as a nested loop join on `cd1.cd_marital_status <> cd2.cd_marital_status` before joining `store_sales`. Lakeserve's own q64 text gets the same plan on these tables, with or without `compute_table_stats`; 0.1.10 ran out of memory on it. Lakeserve's published SF1 run (its own sorted tables) finishes q64. |
| q90 | `Division by zero`: Lakeserve follows Spark 4's ANSI mode, where DuckDB returns NULL. At SF 0.1 the denominator count is 0 with the SF1000 query parameters. `session_settings={"spark.sql.ansi.enabled": "false"}` returns NULL. |
| q27, q36 | No row where DuckDB returns one: `GROUP BY ROLLUP` over no input rows returns no grand-total row (Spark semantics). The SF1000 parameters select nothing at SF 0.1. |

## Local test

```bash
mkdir -p /tmp/lakeserve-data
docker run -d --name lakeserve -e LAKESERVE_PASSWORD=lakebench -p 15002:15002 \
  -v /tmp/lakeserve-data:/input:ro ghcr.io/contrastdata/lakeserve:0.2.1 \
  start --data-dir /data --address 0.0.0.0:15002 --http-address 0.0.0.0:15080
uv sync --group dev --extra lakeserve --extra duckdb --extra tpch_datagen --extra tpcds_datagen
LAKEBENCH_LAKESERVE_HOST=127.0.0.1 uv run pytest tests/integration/test_lakeserve_live.py -v -s
docker rm -f lakeserve
```

The test generates the data into `/tmp/lakeserve-data` (`LAKEBENCH_LAKESERVE_DATA_DIR`), which the
server sees as `/input` (`LAKEBENCH_LAKESERVE_SERVER_DATA_DIR`).
