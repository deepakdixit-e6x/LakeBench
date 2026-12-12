# Integration Tests

Each test file runs all supported benchmarks for a single engine. Tests are marked `@pytest.mark.integration` and are **not** collected by default — you must opt in via the commands below.

> **Scale factor:** Data is generated at SF 0.1 (≈ 10% of SF 1) to keep CI runs fast.

---

## Prerequisites

- [uv](https://docs.astral.sh/uv/) installed
- Java 17+ on `PATH` (Spark / Sail only)

---

## Running a single engine

### DuckDB
```bash
uv sync --group dev --extra duckdb --extra tpch_datagen --extra tpcds_datagen
uv run pytest tests/integration/test_duckdb.py -v -s
```

### Lakeserve (live server)
Needs a running Lakeserve server; skipped unless `LAKEBENCH_LAKESERVE_HOST` is set. LakeBench never starts Lakeserve; the test generates TPC-H/TPC-DS SF 0.1 into a directory the server has mounted (see [docs/engines/lakeserve](../../docs/engines/lakeserve/README.md#local-test)).
```bash
mkdir -p /tmp/lakeserve-data
docker run -d --name lakeserve -e LAKESERVE_PASSWORD=lakebench -p 15002:15002 -v /tmp/lakeserve-data:/input:ro \
  ghcr.io/contrastdata/lakeserve:0.2.1 start --data-dir /data --address 0.0.0.0:15002 --http-address 0.0.0.0:15080
uv sync --group dev --extra lakeserve --extra duckdb --extra tpch_datagen --extra tpcds_datagen
LAKEBENCH_LAKESERVE_HOST=127.0.0.1 uv run pytest tests/integration/test_lakeserve_live.py -v -s
docker rm -f lakeserve
```

### ClickHouse (live server)
Needs a running ClickHouse server; skipped unless `LAKEBENCH_CLICKHOUSE_URL` is set. Data is generated with DuckDB's `tpch`/`tpcds` extensions.
```bash
scripts/clickhouse_local.sh start
uv sync --group dev --extra clickhouse --extra duckdb
LAKEBENCH_CLICKHOUSE_URL=http://lakebench:lakebench@localhost:18123 uv run pytest tests/integration/test_clickhouse_live.py -v -s
scripts/clickhouse_local.sh stop
```

### Daft
> Unsupported as of LakeBench 2.0.0 and excluded from CI: Daft cannot read the Arrow `Utf8View` the TPC generators emit, so every TPC-H, TPC-DS, and ELTBench table fails to load. The tests are skipped unless you opt in, so support can be re-checked in one command once Daft handles the type.
```bash
uv sync --group dev --extra daft --extra tpch_datagen --extra tpcds_datagen
LAKEBENCH_RUN_DAFT_INTEGRATION=1 uv run pytest tests/integration/test_daft.py -v -s
```

### Polars
```bash
uv sync --group dev --extra polars --extra tpch_datagen --extra tpcds_datagen
uv run pytest tests/integration/test_polars.py -v -s
```

### Spark
> `spark` and `sail` extras are mutually exclusive — use a separate venv if you need both.
```bash
uv sync --group dev --extra spark --extra tpch_datagen --extra tpcds_datagen
uv run pytest tests/integration/test_spark.py -v -s
```

### Sail
```bash
uv sync --group dev --extra sail --extra tpch_datagen --extra tpcds_datagen
uv run pytest tests/integration/test_sail.py -v -s
```

### Trino (live coordinator in Docker)
> Skipped unless `LAKEBENCH_TRINO_URL` is set. Uses only the container's built-in `tpch` and `memory` catalogs; see [docs/engines/trino](../../docs/engines/trino/README.md).
```bash
docker run -d --name lakebench-trino -p 18080:8080 trinodb/trino:483
uv sync --group dev --extra trino --extra duckdb
LAKEBENCH_TRINO_URL=http://localhost:18080 uv run pytest tests/integration/test_trino_live.py -v -s
docker rm -f lakebench-trino
```

---

## Running a single benchmark for an engine

Each test module has one function per benchmark named `test_<benchmark>_<engine>`. Pass it after `::` to run only that scenario:

```bash
# TPC-H only for DuckDB
uv run pytest tests/integration/test_duckdb.py::test_tpch_duckdb -v -s

# ELTBench only for Spark
uv run pytest tests/integration/test_spark.py::test_eltbench_spark -v -s

# ClickBench only for Polars
uv run pytest tests/integration/test_polars.py::test_clickbench_polars -v -s
```

Available test names per engine follow the pattern `test_{tpch,tpcds,clickbench,eltbench}_{engine}`.

---

## Running DuckDB and Polars together

DuckDB and Polars share no conflicts and can run in one sync:

```bash
uv sync --group dev --extra duckdb --extra polars \
        --extra tpch_datagen --extra tpcds_datagen
uv run pytest tests/integration/test_duckdb.py \
              tests/integration/test_polars.py -v -s
```

Daft must be synced on its own: it pins `deltalake` to 1.5.x (Daft cannot read the Arrow `Utf8View` parquet that `deltalake` 1.6.x emits from `MERGE`), so `daft` is declared as conflicting with `duckdb`, `polars`, and `sail` in `[tool.uv]`.

---

## Benchmarks per engine

| Benchmark  | DuckDB | Daft | Polars | Spark | Sail |
|------------|:------:|:----:|:------:|:-----:|:----:|
| TPC-H      | ✅     | ❌   | ✅     | ✅    | ✅   |
| TPC-DS     | ✅     | ❌   | ✅     | ✅    | ✅   |
| ClickBench | ✅     | —    | ✅     | ✅    | ✅   |
| ELTBench   | ✅     | ❌   | ✅     | ✅    | ✅   |

Daft's ❌ entries are the `Utf8View` load failure described above, not missing coverage; the tests exist and are skipped by default.

ClickBench uses the committed 100-row sample at `tests/integration/data/clickbench_sample.parquet`.

---

## Pass / fail semantics

- **Individual query failures** → `UserWarning`, test still passes.
- **All queries fail** or **all tables fail to load** → test fails.
- **Engine crash before any results** → `UserWarning`, test still passes (graceful degradation).

### Loaders on S3 (any S3-compatible server in Docker)
> Skipped unless `LAKEBENCH_S3_ENDPOINT` is set. Checks local → S3 and S3 → S3 Delta loads (ADR-0004).

```bash
docker run -d --name lakebench-s3 -p 19000:9090 adobe/s3mock
LAKEBENCH_S3_ENDPOINT=http://localhost:19000 LAKEBENCH_S3_KEY=lakebench LAKEBENCH_S3_SECRET=lakebench-secret \
  uv run --extra delta pytest tests/integration/test_loaders_s3_live.py -v
```
The same file covers the Iceberg loader on S3 (`--extra delta --extra iceberg`).
