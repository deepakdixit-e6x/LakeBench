"""DataFusion: embedded `SessionContext` over existing Delta or Parquet tables (query only)."""

from __future__ import annotations

from typing import Any, Mapping

from ..catalogs import CatalogEvidence, EngineCatalogSupport, catalog_operations
from ..config_schema import ConfigField, ConfigIssue, ConfigSchema
from ..descriptors import EngineCapabilities
from ..registry import EngineSpec


def _memory_pool_needs_limit(config: Mapping[str, Any]) -> list:
    if config.get("memory_pool", "auto") != "auto" and config.get("memory_limit") is None:
        return [ConfigIssue("memory_pool", "needs memory_limit; without a limit the pool is unbounded")]
    return []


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
            description="Memory pool size, e.g. '8G'. Unbounded when omitted.",
        ),
        ConfigField(
            "memory_pool",
            "string",
            default="auto",
            enum=("auto", "fair", "greedy"),
            description=(
                "Pool kind used with memory_limit. auto: greedy when Delta is read through arrow_dataset "
                "(always on s3://; the fair pool's spilling can hang there), fair otherwise. Reported as "
                "memory_pool: fair_spill, greedy or unbounded."
            ),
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
    cross_field_checks=(_memory_pool_needs_limit,),
)


def build(engine_class: type, config: Mapping[str, Any]):
    return engine_class(
        schema_or_working_directory_uri=config["schema_or_working_directory_uri"],
        table_format=config["table_format"],
        delta_provider=config["delta_provider"],
        target_partitions=config.get("target_partitions"),
        batch_size=config.get("batch_size"),
        memory_limit=config.get("memory_limit"),
        memory_pool=config.get("memory_pool", "auto"),
        config_options=config.get("config_options"),
        cost_per_vcore_hour=config.get("cost_per_vcore_hour"),
        cost_per_hour=config.get("cost_per_hour"),
        storage_options=config.get("storage_options"),
    )


#: Existing Delta or Parquet tables by path, registered in the session's SessionContext.
CATALOGS = (
    EngineCatalogSupport(
        provider_id="storage_path",
        protocol="filesystem",
        auth_families=("none", "storage_options"),
        table_formats=("delta", "parquet"),
        operations=catalog_operations(
            read=True,
            register="session",
            notes={
                "inspect": "Not implemented (task 6.3). Session provenance records each registered table's "
                "provider and Delta version.",
                "register": "Delta through the deltalake FFI provider or an Arrow dataset; Parquet as a native "
                "listing table (local paths only).",
                "write": "Query-only adapter: no load.",
            },
        ),
        state="locally_tested",
        evidence=CatalogEvidence(
            date="2026-12-02",
            environment="datafusion 54.0.0, deltalake 1.6.2, local filesystem",
            notes="All three providers registered local tables in tests. Remote object storage untested.",
            references=("tests/test_datafusion_engine.py", "docs/engines/datafusion/README.md"),
        ),
    ),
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
    catalogs=CATALOGS,
)
