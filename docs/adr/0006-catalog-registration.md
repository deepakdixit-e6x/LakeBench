# ADR-0006: Registering loaded datasets in AWS Glue and Unity Catalog OSS

Status: accepted as the plan (2026-12-05); not implemented yet. Scope and defaults agreed with
the user. Glue comes first; Unity Catalog OSS follows once a server is deployed.

## Context

The loaders (ADR-0004) write Delta and Iceberg tables to S3 by path, with no catalog.
ADR-0004 left registering those tables in a catalog as "a later, optional stage", and the
requirements gave it to the service (`docs/requirements/benchmarking-service.md`,
"Consider Unity Catalog OSS"). The service now wants LakeBench to register what it loads, so
every engine can read the same tables through a shared catalog.

The catalog model (`lakebench_api/catalogs.py`, LB-DATA-08) already names `glue` and
`unity_catalog_oss` as known providers with no implementation. It describes what an engine
can read from a catalog, not what the loader can write into one.

## Decisions

1. **LakeBench registers; the service provisions.** LakeBench writes catalog entries for
   tables it loaded (metadata only; data is never read, rewritten or deleted). Deploying and
   configuring catalog servers, IAM, Lake Formation grants, and each engine's own catalog
   connection stay outside LakeBench.
2. **Engine-independent library code**: a new `lakebench.catalogs` package with
   `register_dataset(manifest, provider, namespace, *, table_prefix="", if_exists="fail",
   create_namespace=True, storage_options=None, options=None)`, one module per
   provider (`glue`, `unity_oss`). Input is the loader's `lakebench.dataset/1` manifest
   (table locations; for Iceberg, `iceberg_metadata_locations`), so a dataset loaded earlier
   can be registered later. One result per table: catalog name, format, location, metadata
   location (Iceberg), status `created | skipped | replaced | failed` (with the error).
   A failing table does not stop the others; the job fails if any table failed. Entries
   already created are kept (no rollback), so a rerun with `if_exists: skip` completes a
   partly registered dataset.
3. **Dataset jobs get an optional `register` section.** With `load`, it runs after the load
   (and after `verify` when present). With `verify`, it runs only if verification passed
   (`passed` or `passed_with_warnings`), and `verify.tables` must cover every table being
   registered (checked when the job is validated). Without `verify`, it runs straight after the
   load, which has already checked row counts. Alone, it registers an existing dataset: it then
   takes `location` (the loaded dataset's folder, whose `_lakebench_manifest.json` is read) and
   `storage_options` (S3 credentials, `{"$env": ...}` allowed), like a verify-only job; with
   `load` both come from the load and may not be set.

   ```json
   "register": {"provider": "glue",
                "namespace": {"database": "deepak-test-tpch_sf1"},
                "table_prefix": "", "if_exists": "fail", "create_namespace": true,
                "options": {"region": "us-east-1", "catalog_id": "...", "endpoint_url": "..."}}
   ```

   For Unity Catalog OSS, `namespace` is `{"catalog": ..., "schema": ...}` and `options`
   carry `uri` and `token` (as `{"$env": ...}`). The job result gains a `registration`
   block and `register` events. Registration is not dataset identity, so manifests do not
   change.
4. **Defaults** (agreed): the database (Glue) or catalog and schema (Unity) are always named
   explicitly; `if_exists` defaults to `fail` (also `skip`, `replace`); missing namespaces are
   created (`create_namespace: true`).
5. **`replace` is delete-then-register** of the catalog entry only. The old definition is read
   first (Glue `GetTable`, Unity `GET /tables`); if registering the new entry fails, the old
   one is restored and the table is reported `failed`. pyiceberg's Glue
   `register_table(..., overwrite=True)` raises `NotImplementedError` (pyiceberg 0.12, checked
   in source) and Unity Catalog OSS cannot change a table's `storage_location`. Readers see no
   table for the moment between the two calls.
6. **How each format is registered**

   | | AWS Glue | Unity Catalog OSS (0.7.0) |
   |---|---|---|
   | Iceberg | pyiceberg `GlueCatalog.register_table(id, metadata_location)`: `EXTERNAL_TABLE` with `table_type=ICEBERG`, `metadata_location` (needs `boto3`); pyiceberg reads each table's `metadata.json` from S3 to do this | Unity Catalog's Iceberg REST catalog (IRC) at `/api/2.1/unity-catalog/iceberg`, via pyiceberg `RestCatalog.register_table`. **Unconfirmed**: the 0.7.0 release notes describe the IRC as read/write with a register endpoint, but this is unproven; if the container refuses it, fall back to the tables API with `data_source_format=ICEBERG` if accepted, else Delta only on Unity |
   | Delta | `boto3` `glue.create_table`: `EXTERNAL_TABLE` at the S3 location, `Parameters` `table_type=DELTA`, `spark.sql.sources.provider=delta`, `EXTERNAL=TRUE`, columns from the Delta schema | `POST /api/2.1/unity-catalog/tables`: `table_type=EXTERNAL`, `data_source_format=DELTA`, `storage_location=s3://...`, `columns` required (the server does not read the Delta log) |

   Column types come from the Delta schema: Hive types for Glue, `type_name`/`type_text`/
   `type_json` for Unity Catalog, built on `lakebench/dataset/_types.py`.
7. **Every service engine must read Glue-registered tables; Unity Catalog OSS later.** These
   are the engines the benchmarking service runs (the seven initial engines plus Trino);
   LakeBench's other adapters (Spark, Databricks Spark, Polars, Daft, Sail, Fabric) are out of
   scope. What each engine can read through Glue (vendor docs, 2026-12-05; "verify" = not
   confirmed by the docs read, to be proven by qualification runs):

   | Engine | Iceberg via Glue | Delta via Glue | Engine-side setup (outside LakeBench) | LakeBench work |
   |---|---|---|---|---|
   | e6data | yes | yes | e6data catalog of type AWS Glue | qualify only |
   | Databricks SQL warehouse | yes (catalog federation; `storage_root` needed) | verify (implied, not named) | Glue connection + foreign catalog | qualify |
   | Snowflake | yes (catalog integration `CATALOG_SOURCE = GLUE`) | no | catalog integration + external volume; Iceberg tables created per table or a catalog-linked database | qualify; possibly a per-table Snowflake step |
   | Starburst Galaxy | yes (S3 catalog, Glue metastore) | verify | Galaxy S3 catalog with Glue metastore | qualify |
   | Trino | yes (`iceberg.catalog.type=glue`) | yes for Databricks-style entries; verify ours | catalog properties (`hive.metastore=glue`) | qualify the Delta entry shape |
   | ClickHouse | yes (`DataLakeCatalog`, `catalog_type='glue'`, 25.12+) | no | `CREATE DATABASE ... ENGINE = DataLakeCatalog` | qualify; adapter may create the database |
   | DuckDB | yes (iceberg extension, `ATTACH ... (TYPE iceberg, ENDPOINT_TYPE 'glue')`) | no native | none | **adapter**: Glue binding (Iceberg via ATTACH; Delta by resolving the Glue location, then the existing path reader); Iceberg reading is new |
   | DataFusion | no native | no native | none | **adapter**: resolve the Glue entry to a location or metadata file; Iceberg reading is new |

   Consequence: **Iceberg is the only format every engine can read through Glue.** Datasets
   meant for all engines through Glue are loaded as Iceberg; Delta registration stays for the
   engines that read it (e6data, Trino, Databricks, Galaxy to verify) and for embedded
   engines through LakeBench's location resolution.
8. **Descriptors**: each provider gets a registration capability (formats, operations, effect
   `persistent`, evidence state), and engines gain `glue` catalog-support entries as their
   reads are qualified; `describe catalog` exposes both.
9. **Dependencies**: a `glue` extra (`boto3`, `pyiceberg[glue]`) and `moto` as a test
   dependency; Unity Catalog needs no new
   SDK (REST, and pyiceberg's REST client is already installed). Both go into the dataset
   image.

## Test plan

- **Glue without AWS**: moto (in-process AWS mock) for databases, tables, Delta and Iceberg
  registration, `if_exists` modes, partial failure and replace rollback; runs in CI (skipped
  unless both `boto3` and `moto` are installed).
- **Glue live** (agreed): AWS profile `eks-perf-dev`; Glue databases prefixed `deepak-test-`;
  data under `s3://e6-benchmark-service/data/` (test datasets under `.../data/deepak-test/`).
  Load TPC-H SF1 as Delta and as Iceberg, register both, read back with Athena and then each
  engine as its catalog connection is available.
- **Unity Catalog OSS** (later): integration tests against the `unitycatalog/unitycatalog:v0.7.0`
  container with S3Mock data (skipped unless configured), then the deployed server.
- **Engine qualification**: each engine reads the registered TPC-H tables and runs the query
  suite; results recorded as evidence in the catalog-support descriptors.

## Phases

1. Registration core, column-type mapping, the dataset-job `register` section, Glue (Delta and
   Iceberg) with moto tests; live registration on `eks-perf-dev`. About 3 days.
2. Engine reads through Glue: DuckDB and DataFusion adapters (Glue binding, Iceberg reads);
   per-engine setup notes and qualification runs for the remote engines (needs their
   credentials). About 3–5 days, mostly qualification.
3. Unity Catalog OSS (Delta via the tables API, Iceberg via IRC) once a server is deployed.
   About 2–3 days.

Upstreamable: the `lakebench.catalogs` registration code — Maybe; dataset-job and service
wiring — No.

## Open risks

- Delta entries in Glue have no single standard; Athena, Spark on EMR and Trino each expect
  slightly different shapes. The Databricks-style entry is the target, proven per engine.
- Permissions: `glue:GetDatabase`, `CreateDatabase`, `GetTable`, `CreateTable`, `DeleteTable`,
  plus `s3:GetObject` on the dataset prefix (Iceberg registration and register-only jobs read
  metadata and the manifest). Lake Formation may need grants beyond these.
- Hyphenated Glue database names (`deepak-test-...`, the prefix the user chose) need quoting in
  SQL on some engines (Athena, Spark/Hive, Trino, ClickHouse backticks) and Athena documents
  only lowercase letters, digits and underscores. If an engine cannot read them even when
  quoted, test databases switch to `deepak_test_` with the user's agreement.
- Unity Catalog OSS 0.7.0, not confirmed from its docs: whether its tables API accepts
  `ICEBERG` (IRC is used instead), the IRC register request body, and whether an S3 table
  needs an external location before registration. To confirm against the container.
- Snowflake reads Glue Iceberg tables only after a Snowflake-side table or catalog-linked
  database exists; whether LakeBench should create those is decided in phase 2.
