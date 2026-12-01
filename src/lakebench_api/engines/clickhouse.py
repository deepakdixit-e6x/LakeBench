"""ClickHouse: query-only engine on existing tables over the HTTP interface."""

from __future__ import annotations

from typing import Any, Mapping

from ..catalogs import CatalogEvidence, engine_native_support
from ..config_schema import AuthAlternative, ConfigField, ConfigSchema
from ..descriptors import EngineCapabilities
from ..registry import EngineSpec

#: Set through named fields or fixed by the adapter; `ClickHouse` rejects them in client_options.
RESERVED_CLIENT_OPTIONS = (
    "access_token",
    "autogenerate_query_id",
    "autogenerate_session_id",
    "database",
    "dsn",
    "generic_args",
    "headers",
    "host",
    "interface",
    "password",
    "port",
    "query_retries",
    "secure",
    "session_id",
    "settings",
    "token_provider",
    "username",
)

CONFIG = ConfigSchema(
    schema_version=1,
    fields=(
        ConfigField("host", "string", required=True, min_length=1, description="Server hostname."),
        ConfigField("port", "integer", minimum=1, description="HTTP(S) port. Defaults to 8443 with TLS, 8123 without."),
        ConfigField("secure", "boolean", default=True, description="Use TLS (HTTPS)."),
        ConfigField(
            "database",
            "string",
            default="default",
            min_length=1,
            description="Database holding the benchmark tables; queries use database.table.",
        ),
        ConfigField(
            "query_settings",
            "object",
            description='ClickHouse settings sent with every query, e.g. {"max_threads": 8}.',
        ),
        ConfigField(
            "client_options",
            "object",
            # Options such as client_cert_key can be sensitive; connection settings have named fields.
            secret=True,
            forbidden_keys=RESERVED_CLIENT_OPTIONS,
            description="Additional clickhouse-connect get_client options (verify, ca_cert, timeouts).",
        ),
        ConfigField("total_cores", "integer", minimum=1, description="Remote server cores, if known."),
        ConfigField("compute_size", "string", description="Compute size label for results."),
        ConfigField("engine_version", "string", description="Server version; read with SELECT version() if omitted."),
        ConfigField("cost_per_hour", "number", minimum=0, description="Total hourly cost."),
        ConfigField(
            "cancel_timeout_s",
            "number",
            default=10.0,
            minimum=0.1,
            description="Bound in seconds on each KILL QUERY call; values above 14 are capped.",
        ),
    ),
    auth=(
        AuthAlternative(
            "password",
            (
                ConfigField("username", "string", default="default", min_length=1, description="User name."),
                # min_length 0: a user without a password is configured with "".
                ConfigField("password", "string", required=True, secret=True, description="Password."),
            ),
        ),
        AuthAlternative(
            "access_token",
            (
                ConfigField(
                    "access_token",
                    "string",
                    required=True,
                    min_length=1,
                    secret=True,
                    description="ClickHouse Cloud JWT access token.",
                ),
            ),
        ),
    ),
)


def build(engine_class: type, config: Mapping[str, Any]):
    auth = config["auth"]
    credentials = (
        {"access_token": auth["access_token"]}
        if auth["method"] == "access_token"
        else {"username": auth.get("username", "default"), "password": auth["password"]}
    )
    return engine_class(
        host=config["host"],
        database=config["database"],
        port=config.get("port"),
        secure=config["secure"],
        query_settings=config.get("query_settings"),
        client_options=config.get("client_options"),
        total_cores=config.get("total_cores"),
        compute_size=config.get("compute_size"),
        engine_version=config.get("engine_version"),
        cost_per_hour=config.get("cost_per_hour"),
        cancel_timeout_s=config["cancel_timeout_s"],
        **credentials,
    )


#: Tables already exist in a ClickHouse database (`database.table`); ClickHouse has no catalog layer.
CATALOGS = (
    engine_native_support(
        CONFIG,
        state="locally_tested",
        evidence=CatalogEvidence(
            date="2026-12-02",
            environment="clickhouse/clickhouse-server:26.8.52.10 in Docker, clickhouse-connect 1.13.0",
            notes="Benchmark queries read MergeTree tables created by the test setup. Not tested on ClickHouse Cloud.",
            references=("tests/integration/test_clickhouse_live.py", "docs/engines/clickhouse/README.md"),
        ),
    ),
)


SPEC = EngineSpec(
    engine_id="clickhouse",
    spec_version=1,
    display_name="ClickHouse",
    flavor="remote_http",
    mode="remote",
    engine_class_path="lakebench.engines.clickhouse:ClickHouse",
    install_extra="clickhouse",
    required_modules=("clickhouse_connect", "pyarrow"),
    sql_rendering_profile="clickhouse",
    config=CONFIG,
    capabilities=EngineCapabilities(
        # Query-only: tables already exist in ClickHouse, so LakeBench reads or writes no table format.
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
