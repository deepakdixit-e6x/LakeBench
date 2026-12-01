"""Databricks SQL warehouse: remote engine over Unity Catalog tables."""

from __future__ import annotations

from typing import Any, Mapping

from ..catalogs import CatalogEvidence, engine_native_support
from ..config_schema import AuthAlternative, ConfigField, ConfigSchema
from ..descriptors import EngineCapabilities
from ..registry import EngineSpec

CONFIG = ConfigSchema(
    schema_version=1,
    fields=(
        ConfigField("server_hostname", "string", required=True, min_length=1, description="Workspace hostname."),
        ConfigField("warehouse_name", "string", required=True, min_length=1),
        ConfigField("catalog_name", "string", required=True, min_length=1),
        ConfigField("schema_name", "string", required=True, min_length=1),
        ConfigField("schema_uri", "string", description="Storage location assigned to the schema."),
        ConfigField("enable_result_caching", "boolean", default=False),
        ConfigField("cost_per_hour", "number", minimum=0, description="Total warehouse hourly cost."),
        ConfigField("dbu_rate", "number", minimum=0, description="Serverless price per DBU override."),
    ),
    auth=(
        AuthAlternative(
            "token",
            (
                ConfigField(
                    "access_token",
                    "string",
                    required=True,
                    min_length=1,
                    secret=True,
                    description="Personal access token.",
                ),
            ),
        ),
    ),
)


def build(engine_class: type, config: Mapping[str, Any]):
    return engine_class(
        server_hostname=config["server_hostname"],
        warehouse_name=config["warehouse_name"],
        catalog_name=config["catalog_name"],
        schema_name=config["schema_name"],
        access_token=config["auth"]["access_token"],
        schema_uri=config.get("schema_uri"),
        enable_result_caching=config["enable_result_caching"],
        cost_per_hour=config.get("cost_per_hour"),
        dbu_rate=config.get("dbu_rate"),
    )


#: Workspace tables addressed as `catalog.schema.table` through the SQL session. Whether the
#: workspace catalog is managed Unity Catalog or hive_metastore is not inspected; no adapter
#: calls the Unity Catalog API (see provider `databricks_unity_catalog`).
CATALOGS = (
    engine_native_support(
        CONFIG,
        state="rendered",
        evidence=CatalogEvidence(
            date="2026-12-02",
            environment="Databricks SQL warehouse adapter unit tests with a fake connector",
            notes="Unit tests with a fake connector only; no Databricks account or cluster was available. Establishes the adapter contract, not catalog access.",
            references=("tests/test_native_sessions.py", "docs/engines/databricks-sql-warehouse/README.md"),
        ),
        table_formats=("delta",),
        write="persistent",
        operation_notes={"write": "Load modes create Delta tables in the configured workspace schema."},
    ),
)


SPEC = EngineSpec(
    engine_id="databricks_sql_warehouse",
    spec_version=1,
    display_name="Databricks SQL Warehouse",
    flavor="sql_warehouse",
    mode="remote",
    engine_class_path="lakebench.engines.databricks_sql_warehouse:DatabricksSQLWarehouse",
    install_extra="databricks_sql_warehouse",
    required_modules=("databricks.sql", "pandas", "requests"),
    sql_rendering_profile="spark",
    config=CONFIG,
    capabilities=EngineCapabilities(
        table_formats=("delta",),
        supports_load=True,
        supports_registration=False,
        registration_scope="persistent",
        streaming="batches",
        native_query_handle="on_submit",
        cancellation="native",
    ),
    build=build,
    catalogs=CATALOGS,
)
