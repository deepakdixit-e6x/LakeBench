"""e6data: query-only engine on existing catalog tables."""

from __future__ import annotations

from typing import Any, Mapping

from ..catalogs import CatalogEvidence, engine_native_support
from ..config_schema import AuthAlternative, ConfigField, ConfigSchema
from ..descriptors import EngineCapabilities
from ..registry import EngineSpec

#: Set through named fields; `E6Data` rejects them inside connection_options.
RESERVED_CONNECTION_OPTIONS = ("catalog", "database", "host", "password", "port", "secure", "username")

CONFIG = ConfigSchema(
    schema_version=1,
    fields=(
        ConfigField("host", "string", required=True, min_length=1, description="Cluster hostname."),
        ConfigField("port", "integer", default=443, minimum=1, description="Cluster port."),
        ConfigField("catalog_name", "string", required=True, min_length=1),
        ConfigField("schema_name", "string", required=True, min_length=1),
        ConfigField("secure", "boolean", default=True, description="Use TLS."),
        ConfigField(
            "connection_options",
            "object",
            # Options such as ssl_cert can be sensitive; connection settings have named fields.
            secret=True,
            forbidden_keys=RESERVED_CONNECTION_OPTIONS,
            description="Additional connector options, such as cluster_name or grpc_options.",
        ),
        ConfigField("total_cores", "integer", minimum=1, description="Remote cluster cores, if known."),
        ConfigField("compute_size", "string", description="Cluster size label for results."),
        ConfigField("engine_version", "string", description="Remote engine version, if known."),
        ConfigField("cost_per_hour", "number", minimum=0, description="Total cluster hourly cost."),
    ),
    auth=(
        AuthAlternative(
            "token",
            (
                ConfigField("username", "string", required=True, min_length=1, description="Account email."),
                ConfigField("token", "string", required=True, min_length=1, secret=True, description="Access token."),
            ),
        ),
    ),
)


def build(engine_class: type, config: Mapping[str, Any]):
    auth = config["auth"]
    return engine_class(
        host=config["host"],
        username=auth["username"],
        password=auth["token"],
        catalog_name=config["catalog_name"],
        schema_name=config["schema_name"],
        port=config["port"],
        secure=config["secure"],
        connection_options=config.get("connection_options"),
        total_cores=config.get("total_cores"),
        compute_size=config.get("compute_size"),
        engine_version=config.get("engine_version"),
        cost_per_hour=config.get("cost_per_hour"),
    )


CATALOGS = (
    engine_native_support(
        CONFIG,
        state="rendered",
        evidence=CatalogEvidence(
            date="2026-12-02",
            environment="e6data adapter unit tests with a fake connector",
            notes="Unit tests with a fake connector only; no e6data account or cluster was available. Establishes the adapter contract, not catalog access.",
            references=("tests/test_e6data_engine.py", "tests/test_native_sessions.py"),
        ),
    ),
)


SPEC = EngineSpec(
    engine_id="e6data",
    spec_version=1,
    display_name="e6data",
    flavor="remote_cluster",
    mode="remote",
    engine_class_path="lakebench.engines.e6data:E6Data",
    install_extra="e6data",
    required_modules=("e6data_python_connector", "pandas"),
    sql_rendering_profile="spark",
    config=CONFIG,
    capabilities=EngineCapabilities(
        # Query-only: tables already exist in the catalog, so LakeBench reads or writes no table format.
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
