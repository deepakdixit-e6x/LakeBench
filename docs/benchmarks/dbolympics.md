# dbOlympics in LakeBench

LakeBench includes a query-only integration of [dbOlympics](https://github.com/dbolympics/dbolympics),
pinned to commit `0526939d825d3d613318ec33a63d9aed7423ce07`. It runs the 409 queries
against 251 already registered tables containing the **complete snapshot through
2025-Q4**. Engines initially supported are e6data and DuckDB.

The upstream benchmark measures an initial load and four quarterly loads, runs
queries after each load, manages containers, enforces timeouts, and collects
hardware measurements. This integration measures queries against a fixed final
snapshot; it does not implement those orchestration stages or hard query timeouts.
Label these results as LakeBench dbOlympics snapshot runs, rather than as runs
of the complete upstream methodology.

## Prepare data for e6data

The generator creates Parquet independently of the engine. For e6data, convert
the files into Delta tables, then register those locations in your catalog.

### 1. Build the pinned upstream generator

With Git, Cargo and a Rust toolchain satisfying upstream's Cargo manifest:

```bash
git clone https://github.com/dbolympics/dbolympics.git /path/to/dbolympics
git -C /path/to/dbolympics checkout 0526939d825d3d613318ec33a63d9aed7423ce07
cargo build --release --locked --manifest-path /path/to/dbolympics/Cargo.toml --bin dbolympics
export DBO_GENERATOR=/path/to/dbolympics/target/release/dbolympics
```

The simulator is **not bundled** with LakeBench. The wrapper records the binary's
SHA256; it cannot verify that a supplied executable was built from a particular
Git commit. Build from the checkout above to reproduce the imported workload.

### 2. Generate seed-42 Parquet

From the LakeBench checkout:

```bash
uv sync --extra e6data
```

```python
import os
from lakebench.datagen import DBOlympicsDataGenerator

DBOlympicsDataGenerator(
    executable=os.environ["DBO_GENERATOR"],
    scale_factor=1,  # Validate SF1 before scaling to 1000.
    target_folder_uri="/data/dbolympics/sf1",
    seed=42,
    num_threads=8,
).run()
```

The output is `<root>/<table>/<period>.parquet`, with periods
`2024-and-earlier`, `2025-Q1`, `2025-Q2`, `2025-Q3`, and `2025-Q4`.
Use a new or empty output directory. Run the Python snippet in a script or notebook.
SF1000 represents roughly 1 TB of CSV-equivalent data, not 1 TB of compressed
Parquet or Delta. The generator's physical output size differs by format.

### 3. Convert all periods to Delta

```bash
uv run --extra e6data python scripts/prepare_dbolympics_delta.py \
  --input-dir /data/dbolympics/sf1 \
  --output-uri s3://YOUR_BUCKET/dbolympics/sf1_delta \
  --manifest reports/dbolympics_sf1_delta_tables.json
```

The Python client needs credentials for the target storage. Delta-rs can use
its supported environment credentials; Python callers can also pass
`storage_options` to `lakebench.datagen.prepare_delta_tables`.

Conversion streams batches and combines all five periods exactly once. UUIDs
and JSON remain strings, matching the upstream Parquet representation; arrays,
decimals and microsecond timestamps retain their types. All requested inputs
are checked before writing starts. Existing Delta tables raise an error unless
`--overwrite` is explicitly supplied. `--tables` permits a preparation subset;
running all 409 queries requires all 251 tables. A write failure can leave some
tables prepared; conversion is not a transaction across all tables.

### 4. Register tables

Use your existing catalog registration process to expose each Delta location
listed in the JSON manifest as `<catalog>.dbolympics_sf1_delta.<table_name>`.
Preserve canonical names and column types. Refresh/sync e6data's catalog as
needed, and check the tables are queryable before benchmarking.

This step depends on your catalog provider. The preparation script produces
Delta tables and a location manifest; it does not create catalog entries.

### 5. Render, smoke-test, then run

Inspect SQL without a connection:

```bash
uv run --extra e6data python scripts/run_e6data_dbolympics.py \
  --catalog YOUR_CATALOG --scale-factor 1 \
  --render-dir /tmp/dbolympics-rendered
```

Configure the cluster:

```bash
export E6DATA_HOST='your-cluster-hostname'
export E6DATA_USERNAME='your-email'
export E6DATA_TOKEN='your-access-token'
```

Smoke-test one query against the pinned reference, then run all queries:

```bash
uv run --extra e6data python scripts/run_e6data_dbolympics.py \
  --catalog YOUR_CATALOG --scale-factor 1 --queries q001 --validate

uv run --extra e6data python scripts/run_e6data_dbolympics.py \
  --catalog YOUR_CATALOG --scale-factor 1 --validate
```

For the separately prepared SF1000 dataset:

```bash
uv run --extra e6data python scripts/run_e6data_dbolympics.py \
  --catalog YOUR_CATALOG --schema dbolympics_sf1000_delta \
  --scale-factor 1000 --validate --iterations 3
```

The default schema is `dbolympics_sf<SCALE>_delta`. Connections use TLS on port
443; add `--port 80 --insecure` for a plaintext endpoint. `--cluster-name` and
`--ssl-cert` forward optional connector settings. JSON reports are written under
`reports/e6data/`, or to `--output`. Completed queries are retained if a later
query is interrupted. Any query execution, rendering or validation failure
produces exit status 1. An interrupted run exits unsuccessfully and has
`completed=false` in its report. Reports contain SQL, timings, errors, validation
status and connector query IDs; credentials are excluded.

## Python API and DuckDB baseline

```python
from lakebench.benchmarks import DBOlympics

benchmark = DBOlympics(
    engine=engine,  # E6Data, or DuckDB with its tables already registered.
    scenario_name="dbolympics-sf1",
    scale_factor=1,
    query_list=["q001"],  # Omit for all 409.
    validate=True,
)
benchmark.run(mode="query")
print(benchmark.results)
```

For a DuckDB baseline, prepare Delta tables locally, construct LakeBench's
`DuckDB` engine with that Delta root, and call `engine.register_table(name)`
for every name in `DBOlympics.TABLE_REGISTRY` before running. Existing native
DuckDB tables on `engine.duckdb` are also supported. The benchmark temporarily
sets DuckDB's `integer_division=true` to match upstream and restores the previous
setting on exit.

## Validation and timing

Pinned seed-42 references are bundled for SF1, SF10, SF100 and SF1000, always for
the fully loaded 2025-Q4 snapshot. `validate=True` requires one of those scales.
The scale factor selects references and labels the run; it does not inspect or
resize the existing dataset. A different seed or incomplete snapshot will not
match the bundled references.

Validation compares ordered rows, exact integers, and other numbers with
`abs(actual - expected) <= 1e-4 + 1e-4 * abs(expected)`. It handles reference
rationals, JSON objects/arrays, booleans, timestamp trailing zeros and CSV NULLs
following the pinned upstream checker. These rules intentionally consider NULL
and empty strings equivalent. Validation is separate from query timing and is
completed before results can be persisted to a Delta result log.

`execution_telemetry.validation_status` is `passed`, `wrong_result`, `error`, or
`unchecked`. Validation is opt-in. Execution success without validation does
not assert correctness. With validation enabled, rows are captured in memory;
otherwise the runner consumes and discards result batches. Timing includes
execution and fetching/decoding the entire result, including e6data cursor
cleanup. References, SQL rendering and comparison are outside query timing.

e6data SQL uses the dbOlympics-specific rendering profile documented in
[query normalization](../query-normalization/dbolympics.md). Parsing and local
DuckDB tests do not establish live e6data compatibility. Validate on the target
cluster before reporting performance comparisons. Result cache policy and any
warm-up runs must be configured and reported by the operator.

## Updating upstream resources

The importer requires a clean checkout at the explicit pin in
`scripts/import_dbolympics.py`. Changing the pin requires reviewing upstream
schema/query/renderer/checker changes and updating compatibility rules and tests.

```bash
uv run python scripts/import_dbolympics.py /path/to/dbolympics
```

Canonical queries and schema are copied verbatim. Deterministic compressed ZIP
bundles preserve the reference CSV bytes. `resources/source_manifest.json`
records per-file hashes, upstream commit, snapshot and scale coverage. Upstream
renderer/checker source and documentation accompany the import for review.
License and schema attribution are listed in `THIRD-PARTY-NOTICES.md`.
