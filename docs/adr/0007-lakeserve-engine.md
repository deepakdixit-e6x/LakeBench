# ADR-0007: Lakeserve as a remote, query-only engine

Status: accepted and implemented (2026-12-12). Scope agreed with the user: Lakeserve is a remote
engine that LakeBench does not launch, like e6data and Databricks.

## Context

[Lakeserve](https://github.com/contrastdata/lakeserve) (Contrast, Apache-2.0) is a Rust SQL server
for Apache Iceberg, forked from Sail and built on DataFusion. It runs standalone or as a coordinator
with workers on local NVMe, reads Iceberg tables through a catalog configured on the server (AWS
Glue, Iceberg REST or a local warehouse), and serves clients over Apache Spark Connect (and HTTP).
Its [benchmarks](https://github.com/contrastdata/lakeserve-benchmarks) start Lakeserve on dedicated
EC2 machines and drive it from a client over Spark Connect. There is no Python package: it ships as
a binary and a container image, with no Kubernetes packaging.

## Decisions

1. **Remote engine, not launched by LakeBench.** `mode="remote"`, `flavor="lakeserve"`. The
   deployment (standalone or distributed, NVMe, catalog configuration, IAM, restarts and cache
   resets for cold runs) belongs to whoever runs Lakeserve; LakeBench takes the coordinator's
   host, port and password. LakeBench's runner image never contains Lakeserve.
2. **Query-only on existing Iceberg tables** (`SUPPORTS_LOAD = False`). Tables are addressed as
   `catalog.schema.table` with the server's catalog name (e.g. `glue`) and database. The
   intended source is a LakeBench dataset loaded as Iceberg and registered in Glue (ADR-0006).
   Catalog support is declared as `engine_native` with table format `iceberg`: LakeBench reaches
   the catalog only through Lakeserve's SQL session.
3. **Spark Connect through PySpark** (`lakebench[lakeserve]`: `pyspark[connect]>=4.0,<5`,
   pyarrow, pandas). Password authentication only (Lakeserve rejects `token`); no TLS unless a
   proxy terminates it (`use_ssl`). Spark SQL rendering (`sql_rendering_profile="spark"`).
4. **Native query identity and cancellation.** LakeBench assigns the Spark Connect operation ID
   before sending, so `native_query_handle="on_submit"`, and `cancel()` interrupts that operation
   (`cancellation="native"`; the server confirms). Queries are sent once as a SQL relation and
   streamed as Arrow batches. This uses two PySpark client internals that are stable from 4.0 to
   4.3, hence the `<5` bound; the live test catches a change.
5. **Result reuse off by default.** Lakeserve returns kept complete results of earlier queries
   unless `lakeserve.reuse.rows=false`; every LakeBench session sets it (overridable, recorded in
   the run's session settings). Join build reuse stays as shipped, as in Lakeserve's benchmarks.
6. **Closing a session closes only its own gRPC channel.** In PySpark 4.0/4.1,
   `SparkConnectClient.close()` (called by `SparkSession.stop()` and `SparkSession.__del__`) also
   shuts down a thread pool every Spark Connect session in the process shares, which broke the
   other sessions' result streams. The adapter replaces each client's `close()` when it connects
   and releases sessions on the server explicitly.
7. **Qualification**: unit tests with a fake Spark Connect client; a live test against the
   `ghcr.io/contrastdata/lakeserve:0.2.1` container (single node) with TPC-H/TPC-DS SF 0.1,
   compared with DuckDB, run in CI. Known differences are listed in
   `docs/engines/lakeserve/README.md`. The same image with a `glue` catalog read LakeBench's
   Glue-registered TPC-H SF1 Iceberg tables (22/22 queries); a sized deployment is still to qualify.

Upstreamable: Maybe (the engine and its tests); the `lakebench_api` spec and release wiring: No.

## Consequences

- Cold-cache protocols (restart, empty the block cache and page cache) cannot be driven by
  LakeBench; LakeBench measures what the deployment serves (warm unless the operator resets it).
- Lakeserve-side planner issues surface as engine failures or timeouts (q64 at SF 0.1 with 0.2.1);
  they are recorded, not worked around in the SQL.
