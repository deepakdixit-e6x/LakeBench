"""DuckDB: embedded engine over Delta tables written with delta-rs."""

from __future__ import annotations

from typing import Any, Mapping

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
)
