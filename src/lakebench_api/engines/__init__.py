"""Engine spec modules. Each module defines ``SPEC: EngineSpec`` and nothing that imports an SDK.

Adding a built-in engine means adding a module here and listing it below.
"""

BUILTIN_SPEC_MODULES = (
    "lakebench_api.engines.clickhouse",
    "lakebench_api.engines.databricks_sql_warehouse",
    "lakebench_api.engines.datafusion",
    "lakebench_api.engines.duckdb",
    "lakebench_api.engines.e6data",
    "lakebench_api.engines.lakeserve",
    "lakebench_api.engines.snowflake",
    "lakebench_api.engines.starburst_galaxy",
    "lakebench_api.engines.trino",
)
