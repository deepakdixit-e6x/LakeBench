"""Trino: remote, query-only engine on existing catalog tables via the trino Python client.

Qualified locally against open-source Trino (trinodb/trino:483). Starburst Galaxy has its
own spec (`starburst_galaxy`) and qualification; it is not implied by this one.
"""

from __future__ import annotations

from typing import Any, Mapping

from ..catalogs import CatalogEvidence, engine_native_support
from ..config_schema import AuthAlternative, ConfigField, ConfigSchema
from ..descriptors import EngineCapabilities
from ..registry import EngineSpec

#: Set through named fields; the engine rejects them inside connection_options.
RESERVED_CONNECTION_OPTIONS = (
    "auth",
    "catalog",
    "client_tags",
    "host",
    "http_scheme",
    "port",
    "request_timeout",
    "roles",
    "schema",
    "session_properties",
    "source",
    "user",
    "verify",
)

#: Query-only on existing tables: storage and formats depend on the selected catalog, so
#: none are declared. Shared with the Galaxy profile, which runs the same session adapter.
CAPABILITIES = EngineCapabilities(
    table_formats=(),
    supports_load=False,
    supports_registration=False,
    registration_scope="none",
    streaming="batches",
    native_query_handle="on_submit",
    cancellation="native",
)


def common_fields() -> tuple[ConfigField, ...]:
    """Connection fields shared by Trino-protocol profiles."""
    return (
        ConfigField("catalog_name", "string", required=True, min_length=1),
        ConfigField("schema_name", "string", required=True, min_length=1),
        ConfigField("session_properties", "object", description="Trino session properties sent with every query."),
        ConfigField("client_tags", "array", description="Client tags, e.g. for resource group selection."),
        ConfigField("source", "string", default="lakebench", min_length=1, description="Client source name."),
        ConfigField("verify", "boolean", description="Verify the server's TLS certificate (default true)."),
        ConfigField("ca_bundle_path", "string", min_length=1, description="CA bundle used to verify TLS."),
        ConfigField(
            "request_timeout", "number", exclusive_minimum=0, description="Per-HTTP-request timeout in seconds."
        ),
        ConfigField(
            "connection_options",
            "object",
            # May carry headers or credentials (e.g. http_headers); named settings have fields.
            secret=True,
            forbidden_keys=RESERVED_CONNECTION_OPTIONS,
            description="Additional trino.dbapi.connect options, such as encoding or max_attempts.",
        ),
        ConfigField("compute_size", "string", description="Cluster size label for results, if known."),
        ConfigField("engine_version", "string", description="Server version; read with version() when omitted."),
        ConfigField("cost_per_hour", "number", minimum=0, description="Total cluster hourly cost."),
    )


def common_kwargs(config: Mapping[str, Any]) -> dict[str, Any]:
    return dict(
        catalog_name=config["catalog_name"],
        schema_name=config["schema_name"],
        session_properties=config.get("session_properties"),
        client_tags=config.get("client_tags"),
        source=config["source"],
        verify=config["ca_bundle_path"] if config.get("ca_bundle_path") else config.get("verify", True),
        request_timeout=config.get("request_timeout"),
        connection_options=config.get("connection_options"),
        compute_size=config.get("compute_size"),
        engine_version=config.get("engine_version"),
        cost_per_hour=config.get("cost_per_hour"),
    )


CONFIG = ConfigSchema(
    schema_version=1,
    fields=(
        ConfigField("host", "string", required=True, min_length=1, description="Coordinator hostname."),
        ConfigField("port", "integer", minimum=1, description="Coordinator port; 443 (https) or 8080 (http)."),
        ConfigField(
            "http_scheme",
            "string",
            default="https",
            enum=("https", "http"),
            description="Credentials are only sent over https.",
        ),
        ConfigField("user", "string", required=True, min_length=1, description="Trino user."),
        ConfigField("roles", "object", description="Authorization roles by catalog; use 'system' for a system role."),
        ConfigField("total_cores", "integer", minimum=1, description="Remote cluster cores, if known."),
        *common_fields(),
    ),
    mutually_exclusive=(("verify", "ca_bundle_path"),),
    auth=(
        AuthAlternative("none", (), description="Unauthenticated coordinator (e.g. a local container)."),
        AuthAlternative(
            "basic",
            (ConfigField("password", "string", required=True, min_length=1, secret=True),),
            description="HTTP basic authentication with the user's password.",
        ),
        AuthAlternative(
            "jwt",
            (
                ConfigField(
                    "access_token",
                    "string",
                    required=True,
                    min_length=1,
                    secret=True,
                    description="JWT or OAuth 2.0 access token, sent as a bearer token.",
                ),
            ),
            description="Bearer token obtained outside LakeBench.",
        ),
    ),
)


def build(engine_class: type, config: Mapping[str, Any]):
    auth = config["auth"]
    return engine_class(
        host=config["host"],
        port=config.get("port"),
        http_scheme=config["http_scheme"],
        user=config["user"],
        password=auth.get("password"),
        access_token=auth.get("access_token"),
        roles=config.get("roles"),
        total_cores=config.get("total_cores"),
        **common_kwargs(config),
    )


#: Tables already exist in the selected Trino catalog; its connector (Hive, Iceberg, Delta Lake,
#: memory, ...) is configured on the server and not inferred by LakeBench.
CATALOGS = (
    engine_native_support(
        CONFIG,
        state="locally_tested",
        evidence=CatalogEvidence(
            date="2026-12-02",
            environment="trinodb/trino:483 in Docker, trino client 0.340.0",
            notes="Queries read tables in the container's memory catalog created by the test setup.",
            references=("tests/integration/test_trino_live.py", "docs/engines/trino/README.md"),
        ),
    ),
)


SPEC = EngineSpec(
    engine_id="trino",
    spec_version=1,
    display_name="Trino",
    flavor="trino",
    mode="remote",
    engine_class_path="lakebench.engines.trino:Trino",
    install_extra="trino",
    required_modules=("trino",),
    sql_rendering_profile="trino",
    config=CONFIG,
    capabilities=CAPABILITIES,
    build=build,
    catalogs=CATALOGS,
)
