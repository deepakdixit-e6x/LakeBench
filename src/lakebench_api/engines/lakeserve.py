"""Lakeserve: remote, query-only engine on Iceberg tables over Spark Connect.

LakeBench does not start Lakeserve: whoever runs it (standalone, or a coordinator with
workers) gives the Spark Connect endpoint and password, and configures its catalogs (for
example AWS Glue) on the server.
"""

from __future__ import annotations

from typing import Any, Mapping

from ..catalogs import CatalogEvidence, engine_native_support
from ..config_schema import AuthAlternative, ConfigField, ConfigSchema
from ..descriptors import EngineCapabilities
from ..registry import EngineSpec

CONFIG = ConfigSchema(
    schema_version=1,
    fields=(
        ConfigField("host", "string", required=True, min_length=1, description="Coordinator hostname or IP address."),
        ConfigField("port", "integer", default=15002, minimum=1, maximum=65535, description="Spark Connect port."),
        ConfigField(
            "catalog_name",
            "string",
            required=True,
            min_length=1,
            description="Lakeserve catalog holding the tables (a name from the server's catalog.list, e.g. glue).",
        ),
        ConfigField(
            "schema_name",
            "string",
            required=True,
            min_length=1,
            description="Database in that catalog (for a Glue catalog, the Glue database).",
        ),
        ConfigField(
            "use_ssl",
            "boolean",
            default=False,
            description="TLS; Lakeserve itself is plaintext, so only behind a TLS-terminating proxy.",
        ),
        ConfigField(
            "session_settings",
            "object",
            description=(
                "Lakeserve session settings (lakeserve.*, supported spark.*) for every session. "
                "lakeserve.reuse.rows defaults to false so no query returns a kept result."
            ),
        ),
        ConfigField("total_cores", "integer", minimum=1, description="Coordinator and worker cores, if known."),
        ConfigField("compute_size", "string", description="Deployment size label for results."),
        ConfigField("engine_version", "string", description="Server version; read with version() when omitted."),
        ConfigField("cost_per_hour", "number", minimum=0, description="Total deployment hourly cost."),
    ),
    auth=(
        AuthAlternative(
            "password",
            (
                ConfigField(
                    "password",
                    "string",
                    required=True,
                    min_length=1,
                    secret=True,
                    description="The server's password (--password-file or LAKESERVE_PASSWORD).",
                ),
            ),
            description="The coordinator's Spark Connect password.",
        ),
        AuthAlternative("none", (), description="A server started with --no-password."),
    ),
)


def build(engine_class: type, config: Mapping[str, Any]):
    auth = config["auth"]
    return engine_class(
        host=config["host"],
        port=config["port"],
        catalog_name=config["catalog_name"],
        schema_name=config["schema_name"],
        password=auth.get("password"),
        use_ssl=config["use_ssl"],
        session_settings=config.get("session_settings"),
        total_cores=config.get("total_cores"),
        compute_size=config.get("compute_size"),
        engine_version=config.get("engine_version"),
        cost_per_hour=config.get("cost_per_hour"),
    )


#: Tables already exist in a catalog configured on the server (AWS Glue, an Iceberg REST
#: catalog or a local warehouse); LakeBench reaches them only through Lakeserve's SQL session.
CATALOGS = (
    engine_native_support(
        CONFIG,
        state="locally_tested",
        table_formats=("iceberg",),
        evidence=CatalogEvidence(
            date="2026-12-12",
            environment="ghcr.io/contrastdata/lakeserve:0.2.1 (lakeserve start) in Docker, pyspark 4.0.1",
            notes=(
                "TPC-H/TPC-DS SF 0.1 created as Iceberg tables in the server's local catalog, queried through "
                "the adapter and compared with DuckDB. Also a server with a glue catalog (us-east-1) read the "
                "TPC-H SF1 Iceberg tables LakeBench loaded and registered in Glue: 22/22 queries through the runner."
            ),
            references=("tests/integration/test_lakeserve_live.py", "docs/engines/lakeserve/README.md"),
        ),
        notes="Lakeserve reads Iceberg tables only; Glue or Iceberg REST catalogs are configured on the server.",
    ),
)


SPEC = EngineSpec(
    engine_id="lakeserve",
    spec_version=1,
    display_name="Lakeserve",
    flavor="lakeserve",
    mode="remote",
    engine_class_path="lakebench.engines.lakeserve:Lakeserve",
    install_extra="lakeserve",
    required_modules=("pyspark", "grpc", "pyarrow"),
    sql_rendering_profile="spark",
    config=CONFIG,
    capabilities=EngineCapabilities(
        # Query-only: tables already exist in the server's catalogs, so LakeBench reads or writes no files.
        table_formats=(),
        supports_load=False,
        supports_registration=False,
        registration_scope="none",
        streaming="batches",
        native_query_handle="on_submit",
        cancellation="native",
    ),
    build=build,
    catalogs=CATALOGS,
)
