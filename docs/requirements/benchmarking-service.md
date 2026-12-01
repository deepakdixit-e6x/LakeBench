# LakeBench Requirements for the Benchmarking Service

**Review Page:** [LakeBench Changes for the Benchmarking Service](https://chatgpt.com/space/page_a42b86da92fc8191bf92b52e27be8f31)

**Status:** Final requirements; implementation and qualification pending · **Revision:** 1.0 · **Date:** 2026-12-01  
**Implementation repository:** `/Users/deepakdixit/work/sources/e6data/LakeBench`  
**Inspected baseline:** `feature/dbolympics-benchmark`, commit `f503ad5fe8c8171b23a9a508dcdc64444c4953fe`  
**Companion specification:** [e6data Self Service Benchmarking Service Requirements](https://chatgpt.com/space/page_357098d597308191a7f2e4f4c86226d4)

# Purpose and boundary

Make LakeBench a consistent, extensible benchmarking library that an ordinary Python script, notebook, CLI wrapper, or external service can use. Add or qualify the requested engine adapters and expose the library facts needed to select and execute supported workloads reliably.

The external service will initially run these APIs inside Docker runner containers and later Kubernetes runner pods. That deployment transition must not require LakeBench to know about either environment.

## Library scope

- Versioned benchmark definitions, schema, source provenance, query streams and scale semantics.

- Data generation and reusable preparation/loading operations that belong to an engine/benchmark.

- Engine adapters, session lifecycle, SQL rendering, query execution, fetching, timing and native cancellation hooks.

- Benchmark validation, structured execution events/results, and existing report/export facilities.

- Configuration/capability metadata useful to Python callers, CLI tools and external applications.

## External service scope

Users, authentication/authorization, saved connection profiles, secret storage, customer dataset inventory, active-job database/queues, Docker/Kubernetes lifecycle, cloud/catalog provisioning, S3 history/artifact transport, scheduling, dashboards and cross-run reporting remain outside LakeBench. The service stores authoritative run history in S3 and may rebuild its reporting index from it; neither the bucket layout nor that index is a library persistence contract.

LakeBench accepts resolved adapter configuration through its public API. It does not accept service customer IDs, database connection-profile IDs, Kubernetes names or a dependency on the service backend.

# Current state

These observations describe the inspected branch, not the latest public PyPI release.

| Area | Existing behavior | Required improvement |
|---|---|---|
| e6data | Connector-based query-only adapter; catalog/schema; query ID and row count; cursor cleanup | Live qualification and common execution/cancellation/result contract |
| DuckDB | Embedded adapter; Delta preparation/registration paths | Explicit compute/storage capabilities and common streaming/result contract |
| Databricks | Spark and SQL warehouse adapters exist | Treat execution flavors separately and qualify the SQL warehouse path for service use |
| DataFusion, Snowflake, Galaxy, ClickHouse | No adapters for these targets in the inspected engine exports | Add adapters and qualification coverage |
| Benchmark selection | Class registries and constructor conventions | Stable discovery descriptors with no live connection required |
| Execution signatures | Query methods differ across adapters | Consistent public API with backward-compatible shims |
| Timing | Module-level `timer.results`; wall-clock duration measurement | Instance-owned run state and monotonic elapsed timing |
| Errors | Timer records many query failures and logs them rather than rethrowing | Explicit attempt statuses and run outcome, independent of Python exceptions |
| Data formats | Base engine defaults to Delta and filesystem-oriented setup | Allow remote query-only engines and explicit native/file table formats |
| Results | Shared result schema and engine-specific telemetry | Versioned serializable records, early native query handles and incremental completion events |
| dbOlympics | Query-only snapshot on e6data/DuckDB with reference checking | Qualify additional engine cells through the same adapter contract |

Current executable registries contain TPC-H: 22 queries / 8 tables; TPC-DS: 103 executable query variants / 24 tables; ClickBench: 43 queries / 1 table; dbOlympics: 409 queries / 251 tables. TPC-DS's 99 templates and executable variants must not be conflated in metadata.

# Initial engine scope

All seven requested targets are initial product requirements. Existing implementation and live-qualified support are different states.

| Stable engine ID, proposed | Target and interface | Adapter work |
|---|---|---|
| `e6data` | Existing remote cluster through `e6data-python-connector` | Normalize and qualify the existing adapter; expose native handle/cancellation and full-result consumption |
| `duckdb` | Embedded DuckDB session | Preserve current functionality; expose resources, table registration, streaming results and cleanup consistently |
| `datafusion` | Embedded DataFusion Python `SessionContext` | New adapter with explicit table providers, session/resource settings, SQL compatibility and lazy-result execution |
| `databricks_sql_warehouse` | Existing SQL warehouse through the supported connector | Normalize existing adapter; native statement/query identity, session settings and cancellation |
| `snowflake` | Existing Snowflake warehouse through its Python connector | New adapter with account/warehouse/database/schema/role context, authentication, streaming, query identity and cancellation |
| `starburst_galaxy` | Galaxy endpoint using the Trino Python client interface | New adapter/profile with endpoint/authentication, catalog/schema, session context, query identity and cancellation |
| `clickhouse` | Remote ClickHouse through an explicitly selected supported Python client | New adapter with endpoint/database/authentication, query settings, streaming, native query identity and cancellation |

Databricks Spark remains an existing, separately described flavor. Distributed DataFusion services, Starburst Enterprise and generic Trino can be future profiles; supporting an embedded DataFusion library or a Galaxy endpoint does not automatically qualify those different products.

Do not select exact new SDK versions in this specification. Implementation must verify the supported API, Python/platform compatibility and licensing, then pin and test the chosen versions. Each adapter uses optional dependencies so the core library and unrelated engines remain usable without those SDKs.

# Capability and configuration descriptors

**LB-META-01:** Add public discovery of benchmarks, engine execution flavors and supported preparation/execution/validation modes. Discovery must not import every optional SDK, contact a database, read customer secrets or require a live engine instance.

**LB-META-02:** A benchmark descriptor includes ID, display name, upstream source/version, schema/query hashes, table count, template/executable query counts, supported query streams, generation scales/ranges, canonical query parameter scales, reference-result scales/snapshots, and declared workload modes.

**LB-META-03:** An engine descriptor includes stable ID/version, display name, embedded/remote mode, supported Python/platform/dependency profiles, SQL rendering profile, versioned connection configuration schema, authentication alternatives, secret-field classifications, table/storage/catalog capabilities, streaming behavior, cancellation level and supported workload/concurrency modes. Return declared capability separately from installed SDK/profile availability and qualified evidence.

**LB-META-04:** Publish a JSON-serializable, versioned configuration schema with types, required/optional fields, defaults, enums, mutually exclusive authentication alternatives, secret annotations and validation constraints. Validate resolved configuration before opening a session. Generic external forms and factories must accept a newly registered adapter without an engine-name branch in application code. Labels for product workflows, wizard ordering, saved connections and secret resolution remain outside the library.

**LB-META-05:** Publish technical compatibility per benchmark × engine flavor × mode × storage profile. Distinguish unimplemented, rendered, locally tested and live-qualified evidence; allow the service to attach deployment-specific qualification without changing canonical library sources.

**LB-META-06:** Incomplete capabilities are explicit. A query-only adapter does not need placeholder methods that pretend to load Delta, optimize tables, or create schemas.

# Dataset and scale contract

**LB-DATA-01:** Define a serializable generation/preparation manifest containing benchmark/source version, scale, seed, periods/snapshot, canonical schema identity, generator build or executable provenance, format, table files/locations and verification evidence.

**LB-DATA-02:** Keep generation scale, query substitution scale and reference-result scale separate. Current TPC query sets are pinned at SF1000 and SF10000, while generators can produce other scales. Expose fallback selection explicitly. A strict reproducibility mode rejects a mismatched canonical query scale unless the caller deliberately permits and records the fallback.

**LB-DATA-03:** Do not infer a 1 TB dataset from a schema name. Validation reports the checks actually performed. A schema/completeness check, row-count check and content/result verification are different levels of evidence.

**LB-DATA-04:** Generation APIs operate independently of engines. They report output artifacts, resource requirements where known, progress and terminal status. Large generation and conversion operations can execute outside a query-run process without depending on a service queue.

**LB-DATA-05:** Preparation supports engine-specific formats rather than assuming Delta for every adapter. Describe Parquet/native text, Delta, Iceberg or engine-native storage only where implemented and tested. Result-log storage is independent of benchmark-table storage.

**LB-DATA-06:** Loading/registration operations preserve schema and logical data semantics, include all required periods exactly once, and report partial completion per table. Existing-data query mode must not create or replace tables implicitly. Declare whether registration is session-local or persistent and whether it changes shared catalog state; registration is distinct from loading data.

**LB-DATA-07:** Provide reusable schema/completeness checks and engine-visible table inspection where supported. Customer-specific catalog creation and provider-level synchronization remain externally orchestrated.

# Common execution API

**LB-EXEC-01:** Introduce one public adapter execution contract covering session open/configure, execute, consume results, observe native identity, cancel, and close. Existing engine constructor and query methods retain compatibility through adapters/shims unless a separately reviewed breaking release is chosen.

**LB-EXEC-02:** Distinguish statements, queries and supported multi-statement benchmark operations. Parameter passing, default catalog/database/schema and identifier qualification are explicit. Avoid changing a user's data context through unrecorded global state.

**LB-EXEC-03:** Execution must wait for completion and fully consume results for the selected timing mode. Lazy engines must perform terminal execution inside that boundary; plan construction alone is not a measured query.

**LB-EXEC-04:** Stream batches by default with bounded retained memory. Callers may discard results, capture bounded results for validation, or consume them through an explicit result interface. Returning a pandas frame is an optional convenience, not a mandatory adapter transport.

**LB-EXEC-05:** Native query/statement identity becomes observable as soon as submission is accepted, not only after result fetching completes. Include enough non-secret execution identity for the caller to persist it, correlate query history and request cancellation.

**LB-EXEC-06:** Connection or cursor creation, session initialization, warm-ups, measured queries, validation and cleanup have defined lifecycle boundaries. On failure, release client resources and use native query cleanup/cancellation semantics as appropriate.

**LB-EXEC-07:** Declare adapter thread/session safety. Separate benchmark instances must not share timer buffers, result collections or session mutation unintentionally. Initially, service runner processes remain isolated; the library must still remove shared mutable execution state for ordinary Python users.

**LB-EXEC-08:** The library controls reusable query workload behavior; the external service controls process/container scheduling. Supported concurrency modes require a documented implementation and qualification, rather than one generic concurrent flag for every adapter.

# Timing, warm ups and attempts

**LB-TIME-01:** Use a monotonic high-resolution clock for elapsed durations and UTC wall-clock timestamps for correlation. Clock adjustments must not change measured latency or produce negative elapsed values.

**LB-TIME-02:** Define client-observed duration from query submission through full result consumption and required client cleanup. Exclude SQL rendering, dataset preparation, warm-up scheduling, reference loading, result comparison and report publication. If a configured capture/spooling policy adds work during consumption, record that policy and its inclusion in the client metric.

**LB-TIME-03:** Record engine-reported queue/compile/execute/fetch timings separately when available. Their measurement boundaries are adapter/vendor specific. Missing metrics remain null rather than being synthesized from client-observed duration.

**LB-TIME-04:** Warm-ups and measured repetitions have distinct flags and indices. Preserve query order, stream selection and any random seed. Initial session settings and persistent-connection policy are part of run metadata.

**LB-TIME-05:** Keep every execution attempt, including failed/retried attempts. A timeout or retry does not silently become a successful fast sample. Return outcome facts so callers can decide which samples qualify for statistics.

**LB-TIME-06:** Record actual embedded compute resources and known remote compute metadata. Unknown remote cores/version/size stay unknown; never substitute the runner's CPU count as remote warehouse capacity.

# Cancellation and deadlines

**LB-CANCEL-01:** Expose cooperative cancellation and a native query cancellation hook where the adapter supports it. Accept a caller-owned cancellation signal without importing Docker/Kubernetes/service libraries.

**LB-CANCEL-02:** Distinguish a client wait timeout from confirmed remote query termination. Return cancellation requested, cancellation confirmed, already completed, unsupported, or unknown as applicable.

**LB-CANCEL-03:** A caller deadline propagates to supported driver operations. Document limits of blocking/native SDK calls and provide safe cleanup semantics. The service's process-level hard deadline remains outside the library.

**LB-CANCEL-04:** Cancellation after a query finishes must not relabel a completed sample as cancelled. Uncertain submission must retain any known native identity and uncertainty status instead of automatically resubmitting SQL.

**LB-CANCEL-05:** Completed attempt records remain accessible after cancellation or a later failure. A benchmark-level terminal outcome records incomplete work separately from already completed queries.

# Structured events and results

**LB-OUT-01:** Add a documented, versioned result model with deterministic serialization. It must not require the caller to parse human-readable logs, positional timer tuples, pandas objects or adapter-specific return shapes.

**LB-OUT-02:** Provide optional structured event callbacks for preparation progress, query start, native-handle availability, query completion, validation completion and benchmark completion. Each event identifies benchmark execution, query, phase, repetition/attempt, timestamp and sequence where applicable.

**LB-OUT-03:** Keep events transport neutral. The service runner may translate them to JSON Lines, persistent records or messages. LakeBench must not depend on an HTTP callback URL, broker, application database or object-store upload destination to execute a benchmark.

**LB-OUT-04:** Define callback failure policy. Slow report persistence must not be silently included in timed query execution. Completion records remain available to the caller if an observer fails. Do not claim delivery guarantees that a synchronous Python callback cannot provide.

**LB-OUT-05:** Retain the current results interface and existing Delta result sink through a compatibility mapping. Version any new schema and account for nullable metadata, decimal precision, timestamps and repetition indices that exceed the legacy tiny-integer column. Export precision-preserving numeric encodings explicitly.

Required attempt-record groups for the versioned result contract:

| Group | Required facts |
|---|---|
| Identity | Library execution ID, query ID/name, phase, warm-up/measured flag, repetition and attempt index |
| Provenance | LakeBench build, benchmark/source version, SQL hash/artifact reference, dataset manifest identity, scale and snapshot |
| Engine | Engine ID/flavor, SDK/version, known engine version/compute metadata and effective session settings |
| Outcome | Success/error/timeout/cancelled/unknown, error category/code and redacted detail, native query handle |
| Measurements | UTC timestamps, client duration and measurement boundary, row count, optional vendor timings |
| Validation | Method, status, reference/baseline identity, comparison duration and bounded differences/artifact reference |
| Extensions | Namespaced, serializable adapter metadata with declared units and no secret values |

Service experiment IDs, users, connection-profile IDs and backend execution IDs can be attached in the external runner's envelope. They are not library persistence concepts.

# SQL compatibility and validation

**LB-SQL-01:** Keep canonical benchmark inputs immutable and versioned. Parse, apply registered semantic-preserving structural rules, qualify real table references, and render the target dialect. No per-customer SQL fork inside the service.

**LB-SQL-02:** Do not treat a compatible client protocol or successful parse as full SQL compatibility. Preserve integer/decimal arithmetic, exact versus approximate aggregates, NULL ordering, timestamps/time zones, strings/collation, arrays/JSON, and result ordering required by the workload.

**LB-SQL-03:** Each new adapter selects a rendering profile supported by the pinned SQLGlot versions or supplies reviewed compatibility rules. DataFusion is not automatically DuckDB SQL; Galaxy is a specific Trino-compatible product profile. The existing e6data Spark-compatible profile also requires live qualification.

**LB-SQL-04:** Unsupported constructs fail explicitly or produce an explicitly unavailable query/capability. Never drop queries, alter limits/filters, weaken arithmetic, or replace exact aggregates with approximate functions to produce a passing benchmark.

**LB-VAL-01:** Validation is independent of execution success and has explicit methods: pinned reference comparison, caller-supplied references, cross-engine/baseline consistency, row-count-only checks, or unchecked. Report method and coverage with the outcome.

**LB-VAL-02:** Result comparison runs outside query timing against results from that same execution where capture is enabled. Specify ordered versus unordered comparison and type/numeric tolerance per benchmark. Avoid a hidden second query execution presented as validation of the timed query.

**LB-VAL-03:** Preserve dbOlympics's pinned seed-42 references for SF1/SF10/SF100/SF1000 and the fully loaded 2025-Q4 snapshot. Its query-only integration must remain distinguishable from upstream incremental/container methodology.

**LB-VAL-04:** TPC-H/TPC-DS/ClickBench do not gain independent reference verification merely by being listed. Establish a reference strategy and provenance before advertising it. A baseline agreement check or row count is labeled according to its actual strength.

**LB-VAL-05:** Validate before committing a final correctness-bearing result to an existing result sink. Incomplete validation, mismatches and execution errors remain separate statuses and preserve useful diagnostics.

# Engine specific requirements

## e6data

Keep catalog/schema-based execution of registered tables. Expose query identity promptly, consume all connector batches, release handles and qualify cancellation against the actual supported connector version. Preserve unknown remote metadata rather than inventing values. Separate query-only support from future loading/registration support.

## DuckDB

Expose embedded resource limits, threads, spill/storage settings and registration profile. Support the advertised Delta/Parquet/native-table paths explicitly. Preserve upstream workload session requirements such as dbOlympics integer division, and restore mutated settings after the run.

## DataFusion

Add the embedded Python binding as the initial flavor. Make table-provider selection observable, including file/native table providers and any Arrow-dataset bridge. Different providers can change pushdown/execution behavior and must not be represented as equivalent performance configurations. Include terminal execution and result consumption in timing. Distributed DataFusion deployments require a separately identified integration and qualification.

## Databricks SQL warehouse

Use the existing SQL warehouse adapter as the initial flavor. Expose catalog/schema, warehouse identity and supported session settings, native query handle, result streaming, cleanup and cancellation. Cluster/warehouse provisioning and Unity Catalog administration remain external operations.

## Snowflake

Implement an optional connector-based adapter for an existing warehouse. Configure account, warehouse, database/schema and role as applicable; support the selected noninteractive authentication modes. Preserve query ID and supported query-tag/session metadata, exact numeric types and NULLs, and verify fetch/cancellation behavior. Native-table load capability is distinct from query execution and must not require a Delta mount.

## Starburst Galaxy

Use a Trino-client-backed adapter with explicit Galaxy configuration, endpoint authentication, catalog/schema, roles/session properties where supported, native query identity and result iteration. Storage and loading capabilities depend on the selected catalog; they are not inferred solely from the engine name. Test cancellation and query semantics on Galaxy itself before declaring Galaxy qualification.

## ClickHouse

Choose and document a client/transport profile, initially a supported remote client such as ClickHouse Connect's HTTP interface. Configure endpoint/database/authentication/settings. Preserve query ID, cancellation semantics, streaming and numeric/null/time representations. Querying native tables and loading/converting data are distinct capabilities. Embedded chDB, if added later, is a different compute flavor.

# Extensibility and packaging

**LB-EXT-01:** Adding an engine requires an adapter, technical descriptor/configuration type, dependency profile, SQL compatibility rules where necessary, contract tests and qualification evidence. Core benchmark definitions and external service workflow logic must not require engine-name branches for each addition.

**LB-EXT-02:** Shared protocol bases may support multiple product profiles, but qualification remains profile specific. Do not advertise a new vendor based only on inheritance from another engine's class.

**LB-EXT-03:** Keep optional SDK imports lazy and missing-dependency messages actionable. Heavy generators, embedded engines and remote connectors can be packaged into separate external runner images without adding a dependency on those images to the library.

**LB-EXT-04:** Preserve the declared Python/SQLGlot compatibility policy unless explicitly revised. Test supported combinations and publish architecture/native-binary restrictions. The service may standardize its own runner Python version independently.

**LB-EXT-05:** Publish a reproducible library build containing the new capabilities. The service pins a release or source commit plus image digest; it must not assume the existing `lakebench` package name/version on PyPI contains local branch changes.

# Suggested public API shape

Required public facade behavior is shown below; implementation may wrap existing classes or introduce a small typed session interface while preserving these semantics and reviewed compatibility:

```python
# Versioned JSON-serializable descriptors; no SDK import or live connection.
describe_benchmarks()
describe_engines()  # Includes configuration schemas and dependency/capability profiles.

# Resolved library configuration. Secrets are runtime values supplied by caller.
engine = create_engine(engine_id, config=resolved_adapter_config)
benchmark = create_benchmark(benchmark_id, engine=engine, config=benchmark_config)

# Observer is an ordinary Python callback. Cancellation is caller-owned.
result = benchmark.run(
    mode=mode,
    observer=observer,
    cancellation=cancellation_signal,
)

# Built-in and caller-supplied SQL workloads use the same execution contract.
# Existing library result/report facilities remain available.
```

The facade must support credential-free discovery, stable-ID construction, caller-owned observers/cancellation, reusable built-in/custom-SQL execution and versioned results. Concrete class organization and compatibility adapters are implementation details recorded in a library ADR. The external service job specification remains a separate contract.

# Test and qualification requirements

| ID | Required evidence |
|---|---|
| T-01 | Discovery works with no optional engine SDK installed and makes no network/credential reads. |
| T-02 | A reusable adapter contract suite covers session lifecycle, native identity, fully drained results, empty results, supported types, error classification and cleanup. |
| T-03 | Tests cover query timeout, cancellation races, unknown remote state, interrupted fetch and subsequent session usability. |
| T-04 | Distinct benchmark instances do not clear or contaminate each other's results; callback/report work does not change timed boundaries. |
| T-05 | Every advertised benchmark query renders from the pinned canonical source under supported SQLGlot versions. Exact aggregates and literal/filter/order semantics are preserved. |
| T-06 | Actual engine execution tests, embedded or remote as appropriate, compare results at advertised scales and configurations. A mocked connector or empty-schema test does not count as live qualification. |
| T-07 | Generation/preparation tests preserve decimals, timestamps, arrays/JSON and required snapshots; reject incomplete input and unsafe overwrite defaults. |
| T-08 | Result/event schemas serialize and round-trip with stable versions, nullable fields and precise numbers; legacy interfaces/sinks retain reviewed compatibility. |
| T-09 | Each of the seven initial engines has an explicit capability/qualification matrix; partial coverage cannot be presented as full-suite support. |
| T-10 | The same library call and benchmark input produce equivalent workload behavior from a Python script, Docker runner and later Kubernetes runner. Deployment orchestration is outside this suite. |

# Delivery sequence and traceability

| Work package | Library deliverable | External service dependency |
|---|---|---|
| L1 | Descriptors and configuration/capability discovery | S-CAT-01 through S-CAT-06; connection/configuration UI |
| L2 | Instance-owned execution state, result/event model, monotonic timing and compatibility shims | S-RUN-01 through S-RUN-07; S-REP-01 through S-REP-07 |
| L3 | Normalize e6data/DuckDB/Databricks and add early query handles and cancellation | Initial Docker vertical slices; S-OPS-01 through S-OPS-05 |
| L4 | DataFusion, Snowflake, Galaxy and ClickHouse adapters with contract tests | Complete seven-engine Docker scope |
| L5 | Data manifests, inspection/preparation capabilities and benchmark-specific correctness coverage | S-DATA-01 through S-DATA-07; qualified comparison cells |
| L6 | Live qualification matrix, compatibility testing and reproducible release | Docker release acceptance and pinned service runner images |

Engine onboarding and qualification should proceed incrementally; all seven requested engines remain scope. Kubernetes deployment later consumes the same completed library release contract and does not introduce Kubernetes changes here.

Before publishing the new API, record concrete type signatures, result-schema migration/legacy mappings, cancellation guarantees, reference strategies, supported SDK/Python/platform versions and qualified storage/scale cells. Required behavior is specified here; implementation evidence must distinguish declared support from live qualification.

# Requirements carried forward from service review

The six service review threads affect this companion even though the LakeBench Page had no returned comment threads at review time. They establish the boundary below; service workflow and appearance remain outside this repository.

| Decision | LakeBench obligation | External service obligation |
|---|---|---|
| Engines are discovered from LakeBench | Stable descriptors, versioned configuration schemas, adapter factories and explicit capability/dependency states | Generic forms; join runner availability/qualification; refresh on a pinned library upgrade |
| Durable history lives in S3 | Transport-neutral, incrementally observable results/events and existing exports | S3 writes, manifests, retries, retention, report-index rebuilding and active-job recovery |
| Consider Unity Catalog OSS | Explicit implemented engine-side catalog access, inspection and storage capabilities | Host/provision catalog, test majority interoperability, orchestrate registration and keep per-engine bindings |
| Preserve POV behavior and appearance | Reusable caller-supplied SQL workload through the common execution path | POV UI/CSV parsing, runner spike, dispatch ADR, Docker first and later Kubernetes |

# Discovery and catalog extension contract

**LB-META-07:** Register adapters through one library registry with stable IDs and descriptors. `describe_engines()` and `create_engine(id, config)` use that registry. Describe missing dependency profiles without importing their optional SDKs; actual construction may fail with an actionable missing-extra message. Descriptor schema versions and unknown optional fields permit compatible service upgrades. Adding a described adapter must not require changing service UI/API engine lists.

**LB-DATA-08:** Catalog capabilities identify provider/protocol, supported authentication families, storage formats, read/inspection/registration/write operations, session-local versus persistent effects and known qualification evidence separately. Distinguish Unity Catalog OSS from managed Databricks Unity Catalog and Iceberg REST from the underlying table format. Protocol compatibility alone must not advertise Delta access, write support or benchmark correctness.

**LB-DATA-09:** An optional shared-catalog integration must expose effective table provider, resolved table/snapshot identity and engine-visible schema where supported, plus explicit unsupported or unknown states. Preserve provider choices in execution provenance, especially native DataFusion providers versus Arrow bridges. Customer/provider provisioning, catalog services, credential vending infrastructure and the cross-engine adoption decision remain external.

The service's proposed catalog-default gate is an observed shared-snapshot read on e6data and at least four of the seven initial engines, followed by workload qualification. This is service acceptance policy, not a current library support claim. Existing registered e6data Delta tables and other engine-native bindings continue to work without deploying Unity Catalog OSS.

# Reusable custom SQL workload

**LB-WORK-01:** Accept caller-supplied query records through a documented custom-SQL workload interface, without creating a separate engine runner. Each record has a stable query ID, SQL text and source dialect/rendering profile; the workload records ordering, source hash/version and optional validation references. Reject duplicate IDs and invalid records before execution.

**LB-WORK-02:** Reuse the same adapter/session, full-result timing, warm-up/repetition, cancellation, native-handle, result/event and error contracts as built-in benchmarks. Query results without references remain explicitly unchecked. Do not label arbitrary uploaded SQL as a canonical TPC/dbOlympics workload or silently rewrite it into one.

**LB-WORK-03:** CSV upload, sample templates, browser validation and connection ownership belong to the external service. It parses verified POV-format CSV into library query records. The library interface accepts Python/serializable records and requires no Django, HTTP or CSV-upload service. Any explicit statement/multi-statement support uses the declared adapter operation contract; SQL parsing alone is not an authorization boundary.

# Additional contract acceptance

| ID | Required evidence |
|---|---|
| T-11 | Register a fixture adapter with a new ID/schema and show discovery plus stable-ID construction work without an engine-specific service change. Discovery succeeds without optional SDKs or credentials. |
| T-12 | Descriptor/config schemas serialize with stable versions and correctly validate authentication alternatives, required fields and secret annotations. Secret runtime values never appear in descriptors or result provenance. |
| T-13 | Custom SQL and a built-in workload exercise identical timing, cancellation, native-handle and attempt-result semantics; missing references remain unchecked. |
| T-14 | Catalog capability tests distinguish read/registration/write and unsupported providers/formats. Claimed live catalog support includes engine-visible snapshot/schema evidence; mocks establish contract behavior only. |
| T-15 | A caller can persist incremental results with a fake sink, recover completed records after later failure, and observe sink failures without changing measured latency. Library execution does not require S3 credentials or an object-storage SDK. |

These requirements extend L1 (discovery), L2/L3 (custom workload execution/results) and L5/L6 (catalog capability evidence and qualification). POV runtime investigation, its interface and the service's S3 implementation are not LakeBench work packages.


# Sources

- Inspected LakeBench: `src/lakebench/engines/`, `benchmarks/base.py`, `utils/timer.py`, `utils/query_utils.py`, benchmark registries, and the dbOlympics integration at the baseline commit above.

- [DataFusion Python](https://datafusion.apache.org/python/) and [SQL/terminal execution](https://datafusion.apache.org/python/user-guide/dataframe/index.html).

- [Starburst Galaxy Python support](https://docs.starburst.io/starburst-galaxy/python/index.html) and [Trino client](https://docs.starburst.io/clients/python/trino-client.html).

- [Snowflake Python connector](https://docs.snowflake.com/en/developer-guide/python-connector/python-connector-example).

- [ClickHouse Connect](https://clickhouse.com/docs/integrations/language-clients/python/index).

