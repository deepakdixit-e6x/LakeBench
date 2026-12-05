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
   `register_dataset(manifest, provider, namespace, if_exists, options)`, one module per
   provider (`glue`, `unity_oss`). Input is the loader's `lakebench.dataset/1` manifest
   (table locations; for Iceberg, `iceberg_metadata_locations`), so a dataset loaded earlier
   can be registered later. One result per table: catalog name, format, location, metadata
   location (Iceberg), status `created | skipped | replaced`.
3. **Dataset jobs get an optional `register` section**, run after `load` and `verify` (only
   when verification passed), or alone on an existing dataset (its manifest is read from
   `_lakebench_manifest.json`):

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
5. **`replace` is delete-then-register** of the catalog entry only. pyiceberg's Glue
   `register_table(..., overwrite=True)` raises `NotImplementedError` (pyiceberg 0.12, checked
   in source) and Unity Catalog OSS cannot change a table's `storage_location`. Readers see no
   table for the moment between the two calls.
6. **How each format is registered**

   | | AWS Glue | Unity Catalog OSS (0.7.0) |
   |---|---|---|
   | Iceberg | pyiceberg `GlueCatalog.register_table(id, metadata_location)`: `EXTERNAL_TABLE` with `table_type=ICEBERG`, `metadata_location` (needs `boto3`) | Unity Catalog's Iceberg REST catalog (IRC) at `/api/2.1/unity-catalog/iceberg`, via pyiceberg `RestCatalog.register_table` |
   | Delta | `boto3` `glue.create_table`: `EXTERNAL_TABLE` at the S3 location, `Parameters` `table_type=DELTA`, `spark.sql.sources.provider=delta`, `EXTERNAL=TRUE`, columns from the Delta schema | `POST /api/2.1/unity-catalog/tables`: `table_type=EXTERNAL`, `data_source_format=DELTA`, `storage_location=s3://...`, `columns` required (the server does not read the Delta log) |

   Column types come from the Delta schema: Hive types for Glue, `type_name`/`type_text`/
   `type_json` for Unity Catalog, built on `lakebench/dataset/_types.py`.
7. **Every engine LakeBench supports must read Glue-registered tables; Unity Catalog OSS
   later.** What each engine can read through Glue (vendor docs, 2026-12-05; "verify" = not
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
9. **Dependencies**: a `glue` extra (`boto3`, `pyiceberg[glue]`); Unity Catalog needs no new
   SDK (REST, and pyiceberg's REST client is already installed). Both go into the dataset
   image.

## Test plan

- **Glue without AWS**: moto (in-process AWS mock) for databases, tables, Delta and Iceberg
  registration, `if_exists` modes; runs in CI (skipped without `boto3`).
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
- Lake Formation may need grants beyond `glue:GetDatabase`, `CreateDatabase`, `GetTable`,
  `CreateTable`, `DeleteTable`.
- Hyphenated Glue database names (`deepak-test-...`) need quoting in SQL on some engines
  (Spark/Hive, Trino, ClickHouse backticks); the live tests will show where.
- Unity Catalog OSS 0.7.0, not confirmed from its docs: whether its tables API accepts
  `ICEBERG` (IRC is used instead), the IRC register request body, and whether an S3 table
  needs an external location before registration. To confirm against the container.
- Snowflake reads Glue Iceberg tables only after a Snowflake-side table or catalog-linked
  database exists; whether LakeBench should create those is decided in phase 2.
