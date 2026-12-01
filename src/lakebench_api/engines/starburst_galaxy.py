"""Starburst Galaxy: a Trino-compatible product profile, query-only on existing catalog tables.

It runs the Trino session adapter but is a separate engine with its own descriptor and
qualification (LB-EXT-02). Not yet qualified on Galaxy itself; see
docs/engines/trino/README.md. Storage and table formats depend on the Galaxy catalog,
so none are declared.
"""

from __future__ import annotations

from typing import Any, Mapping

from ..catalogs import CatalogEvidence, engine_native_support
from ..config_schema import AuthAlternative, ConfigField, ConfigSchema
from ..registry import EngineSpec
from .trino import CAPABILITIES, common_fields, common_kwargs

CONFIG = ConfigSchema(
    schema_version=1,
    fields=(
        ConfigField(
            "host",
            "string",
            required=True,
            min_length=1,
            description="Cluster host from the Galaxy connection details, e.g. <account>-<cluster>.trino.galaxy.starburst.io.",
        ),
        ConfigField("port", "integer", default=443, minimum=1, description="Cluster port (TLS)."),
        ConfigField("role", "string", min_length=1, description="Galaxy role, sent as '<user>/<role>'."),
        *common_fields(),
    ),
    mutually_exclusive=(("verify", "ca_bundle_path"),),
    auth=(
        AuthAlternative(
            "basic",
            (
                ConfigField(
                    "user",
                    "string",
                    required=True,
                    min_length=1,
                    description="Account email or service account, optionally with '/<role>'.",
                ),
                ConfigField("password", "string", required=True, min_length=1, secret=True),
            ),
            description="HTTP basic authentication, as Galaxy clients use.",
        ),
    ),
)


def build(engine_class: type, config: Mapping[str, Any]):
    auth = config["auth"]
    return engine_class(
        host=config["host"],
        port=config["port"],
        user=auth["user"],
        password=auth["password"],
        role=config.get("role"),
        **common_kwargs(config),
    )


CATALOGS = (
    engine_native_support(
        CONFIG,
        state="rendered",
        evidence=CatalogEvidence(
            date="2026-12-02",
            environment="Trino adapter unit tests with a fake client",
            notes="Unit tests with a fake connector only; no Starburst Galaxy account or cluster was available. Establishes the adapter contract, not catalog access.",
            references=("tests/test_trino_engine.py", "docs/engines/trino/README.md"),
        ),
    ),
)


SPEC = EngineSpec(
    engine_id="starburst_galaxy",
    spec_version=1,
    display_name="Starburst Galaxy",
    flavor="starburst_galaxy",
    mode="remote",
    engine_class_path="lakebench.engines.trino:StarburstGalaxy",
    install_extra="trino",
    required_modules=("trino",),
    sql_rendering_profile="trino",
    config=CONFIG,
    capabilities=CAPABILITIES,
    build=build,
    catalogs=CATALOGS,
)
