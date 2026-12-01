"""Snowflake: query-only engine on existing tables through an existing warehouse."""

from __future__ import annotations

from typing import Any, Mapping

from ..catalogs import CatalogEvidence, engine_native_support
from ..config_schema import AuthAlternative, ConfigField, ConfigIssue, ConfigSchema
from ..descriptors import EngineCapabilities
from ..registry import EngineSpec

#: Set through named fields or fixed by the adapter; `Snowflake` rejects them in connection_options.
RESERVED_CONNECTION_OPTIONS = (
    "account",
    "arrow_number_to_decimal",
    "authenticator",
    "converter_class",
    "database",
    "numpy",
    "password",
    "private_key",
    "private_key_file",
    "private_key_file_pwd",
    "private_key_passphrase",
    "role",
    "schema",
    "session_parameters",
    "token",
    "user",
    "warehouse",
)

#: Session parameters with their own fields (`enable_result_cache`, `query_tag`); matched
#: case-insensitively, as Snowflake parameter names are.
RESERVED_SESSION_PARAMETERS = ("QUERY_TAG", "USE_CACHED_RESULT")
#: Snowflake rejects a longer QUERY_TAG; per-query tags are truncated to it.
QUERY_TAG_MAX_LENGTH = 2000


def _poll_bounds_ordered(config: Mapping[str, Any]) -> list:
    if config["status_poll_min_s"] > config["status_poll_max_s"]:
        return [ConfigIssue("status_poll_min_s", "must be <= status_poll_max_s")]
    return []


CONFIG = ConfigSchema(
    schema_version=1,
    fields=(
        ConfigField("account", "string", required=True, min_length=1, description="Account identifier (org-account)."),
        ConfigField("user", "string", required=True, min_length=1, description="Login name."),
        ConfigField("warehouse", "string", required=True, min_length=1, description="Existing warehouse to run on."),
        ConfigField(
            "database",
            "string",
            required=True,
            min_length=1,
            description="Database holding the benchmark tables; queries use database.schema.table.",
        ),
        ConfigField("schema", "string", required=True, min_length=1, description="Schema holding the tables."),
        ConfigField("role", "string", min_length=1, description="Session role; the user's default when omitted."),
        ConfigField(
            "query_tag",
            "string",
            max_length=QUERY_TAG_MAX_LENGTH,
            description="Session QUERY_TAG; runner queries are tagged '<tag>:<query id>'.",
        ),
        ConfigField(
            "session_parameters",
            "object",
            forbidden_keys=RESERVED_SESSION_PARAMETERS,
            forbidden_keys_ignore_case=True,
            value_types=("string", "number", "boolean"),
            description='Snowflake session parameters, e.g. {"STATEMENT_TIMEOUT_IN_SECONDS": 3600}.',
        ),
        ConfigField(
            "enable_result_cache",
            "boolean",
            default=False,
            description="Keep Snowflake's result cache (USE_CACHED_RESULT). Off by default for valid timings.",
        ),
        ConfigField(
            "connection_options",
            "object",
            # Options such as proxy credentials can be sensitive; credentials have named fields.
            secret=True,
            forbidden_keys=RESERVED_CONNECTION_OPTIONS,
            description="Additional snowflake.connector.connect options (login_timeout, network_timeout, host).",
        ),
        ConfigField(
            "compute_size", "string", description="Warehouse size label; read with SHOW WAREHOUSES if omitted."
        ),
        ConfigField(
            "engine_version", "string", description="Snowflake version; read with CURRENT_VERSION() if omitted."
        ),
        ConfigField("cost_per_hour", "number", minimum=0, description="Total warehouse hourly cost."),
        ConfigField(
            "status_poll_min_s",
            "number",
            default=0.01,
            minimum=0.001,
            description="Shortest sleep between query status requests (session path).",
        ),
        ConfigField(
            "status_poll_fraction",
            "number",
            default=0.02,
            minimum=0,
            exclusive_maximum=1,
            description="Sleep between status requests as a fraction of the elapsed query time.",
        ),
        ConfigField(
            "status_poll_max_s",
            "number",
            default=0.5,
            minimum=0.001,
            description="Longest sleep between query status requests.",
        ),
        ConfigField(
            "cancel_timeout_s",
            "number",
            default=10.0,
            minimum=0.1,
            description="Bound in seconds on one SYSTEM$CANCEL_QUERY request.",
        ),
    ),
    auth=(
        AuthAlternative(
            "password",
            (ConfigField("password", "string", required=True, min_length=1, secret=True, description="Password."),),
        ),
        AuthAlternative(
            "key_pair_file",
            (
                ConfigField(
                    "private_key_file", "string", required=True, min_length=1, description="Path to a PEM private key."
                ),
                ConfigField(
                    "private_key_passphrase",
                    "string",
                    min_length=1,
                    secret=True,
                    description="Passphrase of an encrypted private key.",
                ),
            ),
            description="Key-pair (JWT) authentication with a private key file.",
        ),
        AuthAlternative(
            "key_pair",
            (
                ConfigField(
                    "private_key",
                    "string",
                    required=True,
                    min_length=1,
                    secret=True,
                    description="PEM private key content.",
                ),
                ConfigField(
                    "private_key_passphrase",
                    "string",
                    min_length=1,
                    secret=True,
                    description="Passphrase of an encrypted private key.",
                ),
            ),
            description="Key-pair (JWT) authentication with the PEM key content.",
        ),
        AuthAlternative(
            "oauth",
            (
                ConfigField(
                    "token",
                    "string",
                    required=True,
                    min_length=1,
                    secret=True,
                    description="OAuth access token obtained outside LakeBench.",
                ),
            ),
        ),
        AuthAlternative(
            "pat",
            (
                ConfigField(
                    "token",
                    "string",
                    required=True,
                    min_length=1,
                    secret=True,
                    description="Programmatic access token.",
                ),
            ),
        ),
    ),
    cross_field_checks=(_poll_bounds_ordered,),
)


def _credentials(auth: Mapping[str, Any]) -> dict:
    method = auth["method"]
    if method == "password":
        return {"password": auth["password"]}
    if method == "oauth":
        return {"oauth_token": auth["token"]}
    if method == "pat":
        return {"programmatic_access_token": auth["token"]}
    key = (
        {"private_key_file": auth["private_key_file"]}
        if method == "key_pair_file"
        else {"private_key": auth["private_key"]}
    )
    if auth.get("private_key_passphrase"):
        key["private_key_passphrase"] = auth["private_key_passphrase"]
    return key


def build(engine_class: type, config: Mapping[str, Any]):
    return engine_class(
        account=config["account"],
        user=config["user"],
        warehouse=config["warehouse"],
        database=config["database"],
        schema=config["schema"],
        role=config.get("role"),
        query_tag=config.get("query_tag"),
        session_parameters=config.get("session_parameters"),
        enable_result_cache=config["enable_result_cache"],
        connection_options=config.get("connection_options"),
        compute_size=config.get("compute_size"),
        engine_version=config.get("engine_version"),
        cost_per_hour=config.get("cost_per_hour"),
        status_poll_min_s=config["status_poll_min_s"],
        status_poll_fraction=config["status_poll_fraction"],
        status_poll_max_s=config["status_poll_max_s"],
        cancel_timeout_s=config["cancel_timeout_s"],
        **_credentials(config["auth"]),
    )


CATALOGS = (
    engine_native_support(
        CONFIG,
        state="rendered",
        evidence=CatalogEvidence(
            date="2026-12-02",
            environment="Snowflake adapter unit tests with a fake connector",
            notes="Unit tests with a fake connector only; no Snowflake account or cluster was available. Establishes the adapter contract, not catalog access.",
            references=("tests/test_snowflake_engine.py", "docs/engines/snowflake/README.md"),
        ),
    ),
)


SPEC = EngineSpec(
    engine_id="snowflake",
    spec_version=1,
    display_name="Snowflake",
    flavor="warehouse",
    mode="remote",
    engine_class_path="lakebench.engines.snowflake:Snowflake",
    install_extra="snowflake",
    required_modules=("snowflake.connector",),
    sql_rendering_profile="snowflake",
    config=CONFIG,
    capabilities=EngineCapabilities(
        # Query-only: tables already exist in Snowflake, so LakeBench reads or writes no table format.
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
