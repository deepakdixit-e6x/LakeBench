"""DataFusion: embedded `SessionContext` over existing Delta or Parquet tables (query only)."""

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
            description="Base URI holding one table per sub-directory.",
        ),
        ConfigField(
            "table_format",
            "string",
            default="delta",
            enum=("delta", "parquet"),
            description="Format of the tables; parquet uses DataFusion's native listing table (local paths only).",
        ),
        ConfigField(
            "delta_provider",
            "string",
            default="delta_table_provider",
            enum=("delta_table_provider", "arrow_dataset"),
            description="How Delta tables are exposed: the deltalake FFI table provider or an Arrow dataset bridge.",
        ),
        ConfigField("target_partitions", "integer", minimum=1, description="datafusion.execution.target_partitions."),
        ConfigField("batch_size", "integer", minimum=1, description="datafusion.execution.batch_size."),
        ConfigField(
            "memory_limit",
            "string",
            pattern=r"^[0-9]+(\.[0-9]+)?[KMG]$",
            description="Fair spill memory pool size, e.g. '8G'. Unbounded when omitted.",
        ),
        ConfigField(
            "config_options",
            "object",
            forbidden_keys=("datafusion.runtime.memory_limit", "datafusion.catalog.information_schema"),
            description="Additional datafusion.* configuration keys applied with SET.",
        ),
        ConfigField("cost_per_vcore_hour", "number", minimum=0, description="Cost per vCore hour."),
        ConfigField("cost_per_hour", "number", minimum=0, description="Total hourly compute cost."),
        ConfigField(
            "storage_options",
            "object",
            secret=True,
            description="Storage options passed to deltalake; may contain storage credentials.",
        ),
    ),
    mutually_exclusive=(("cost_per_vcore_hour", "cost_per_hour"),),
)


def build(engine_class: type, config: Mapping[str, Any]):
    return engine_class(
        schema_or_working_directory_uri=config["schema_or_working_directory_uri"],
        table_format=config["table_format"],
        delta_provider=config["delta_provider"],
        target_partitions=config.get("target_partitions"),
        batch_size=config.get("batch_size"),
        memory_limit=config.get("memory_limit"),
        config_options=config.get("config_options"),
        cost_per_vcore_hour=config.get("cost_per_vcore_hour"),
        cost_per_hour=config.get("cost_per_hour"),
        storage_options=config.get("storage_options"),
    )


SPEC = EngineSpec(
    engine_id="datafusion",
    spec_version=1,
    display_name="DataFusion",
    flavor="embedded",
    mode="embedded",
    engine_class_path="lakebench.engines.datafusion:DataFusion",
    install_extra="datafusion",
    required_modules=("datafusion", "deltalake", "pyarrow"),
    sql_rendering_profile="postgres",
    config=CONFIG,
    capabilities=EngineCapabilities(
        table_formats=("delta", "parquet"),
        supports_load=False,
        supports_registration=True,
        registration_scope="session",
        streaming="batches",
        native_query_handle="none",
        cancellation="cooperative",
    ),
    build=build,
)
