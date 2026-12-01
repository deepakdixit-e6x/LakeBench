"""DuckDB: embedded engine over Delta tables written with delta-rs."""

from __future__ import annotations

from typing import Any, Mapping

from ..catalogs import CatalogEvidence, EngineCatalogSupport, catalog_operations
from ..config_schema import ConfigField, ConfigSchema
from ..descriptors import EngineCapabilities
from ..registry import EngineSpec

CONFIG = ConfigSchema(
    schema_version=1,
    fields=(
        ConfigField(
            "schema_or_working_directory_uri",
            "string",
            required=True,
            min_length=1,
            description="Base URI where Delta tables are stored.",
        ),
        ConfigField("cost_per_vcore_hour", "number", minimum=0, description="Cost per vCore hour."),
        ConfigField("cost_per_hour", "number", minimum=0, description="Total hourly compute cost."),
        ConfigField(
            "storage_options",
            "object",
            secret=True,
            description="Filesystem options passed to delta-rs; may contain storage credentials.",
        ),
    ),
    mutually_exclusive=(("cost_per_vcore_hour", "cost_per_hour"),),
)


def build(engine_class: type, config: Mapping[str, Any]):
    return engine_class(
        schema_or_working_directory_uri=config["schema_or_working_directory_uri"],
        cost_per_vcore_hour=config.get("cost_per_vcore_hour"),
        cost_per_hour=config.get("cost_per_hour"),
        storage_options=config.get("storage_options"),
    )


#: Delta tables by path: registered as session views for queries, written with delta-rs on load.
CATALOGS = (
    EngineCatalogSupport(
        provider_id="storage_path",
        protocol="filesystem",
        auth_families=("none", "storage_options"),
        table_formats=("delta",),
        operations=catalog_operations(
            read=True,
            register="session",
            write="persistent",
            notes={
                "inspect": "Engine-visible table inspection is not implemented yet (task 6.3).",
                "register": "register_table() exposes <root>/<table> to the DuckDB connection.",
                "write": "Load modes write Delta tables under schema_or_working_directory_uri.",
            },
        ),
        state="locally_tested",
        evidence=CatalogEvidence(
            date="2026-09-15",
            environment="DuckDB, local filesystem (upstream integration suite, LakeBench 2.0.0)",
            notes="load_and_query at SF0.1 wrote and registered local Delta tables. ADLS Gen2/OneLake paths "
            "are supported by the adapter but were not tested in this fork.",
            references=("tests/integration/test_duckdb.py", "reports/coverage/duckdb.md"),
        ),
    ),
)


SPEC = EngineSpec(
    engine_id="duckdb",
    spec_version=1,
    display_name="DuckDB",
    flavor="embedded",
    mode="embedded",
    engine_class_path="lakebench.engines.duckdb:DuckDB",
    install_extra="duckdb",
    required_modules=("duckdb", "deltalake", "pyarrow"),
    sql_rendering_profile="duckdb",
    config=CONFIG,
    capabilities=EngineCapabilities(
        table_formats=("delta",),
        supports_load=True,
        supports_registration=True,
        registration_scope="session",
        streaming="batches",
        native_query_handle="none",
        cancellation="native",
    ),
    build=build,
    catalogs=CATALOGS,
)
