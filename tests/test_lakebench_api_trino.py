"""lakebench_api specs for the Trino and Starburst Galaxy profiles (e6-staging only)."""

import pytest

from lakebench.engines.trino import StarburstGalaxy, Trino
from tests.test_trino_engine import fake_trino  # noqa: F401 - pytest fixture

api = pytest.importorskip("lakebench_api", reason="lakebench_api requires Python 3.10+")

LOCAL = {
    "host": "localhost",
    "http_scheme": "http",
    "user": "bench",
    "catalog_name": "memory",
    "schema_name": "tpch",
    "auth": {"method": "none"},
}


def test_trino_spec_builds_an_unauthenticated_local_engine(fake_trino):  # noqa: F811
    pytest.importorskip("jsonschema")
    engine = api.create_engine("trino", LOCAL)
    assert type(engine) is Trino
    assert (fake_trino[-1]["port"], fake_trino[-1]["auth"]) == (8080, None)


def test_galaxy_spec_builds_its_own_profile(fake_trino):  # noqa: F811
    pytest.importorskip("jsonschema")
    engine = api.create_engine(
        "starburst_galaxy",
        {
            "host": "acme-bench.trino.galaxy.starburst.io",
            "catalog_name": "lake",
            "schema_name": "tpch",
            "role": "accountadmin",
            "auth": {"method": "basic", "user": "me@example.com", "password": "pw"},
        },
    )
    assert type(engine) is StarburstGalaxy
    assert (fake_trino[-1]["port"], fake_trino[-1]["user"]) == (443, "me@example.com/accountadmin")


@pytest.mark.parametrize(
    ("engine_id", "overrides"),
    [
        ("trino", {"verify": False, "ca_bundle_path": "/ca.pem"}),
        ("trino", {"connection_options": {"auth": "x"}}),
        ("trino", {"auth": {"method": "basic"}}),
        ("trino", {"request_timeout": 0}),  # review finding 5: must be > 0
        ("trino", {"request_timeout": -1.5}),
        ("starburst_galaxy", {"auth": {"method": "none"}}),  # Galaxy has no unauthenticated mode
    ],
)
def test_specs_reject_invalid_configuration(engine_id, overrides):
    pytest.importorskip("jsonschema")
    config = {**LOCAL, **overrides}
    if engine_id == "starburst_galaxy":
        config = {k: v for k, v in config.items() if k not in ("http_scheme", "user")}
    with pytest.raises(api.ConfigError):
        api.validate_engine_config(engine_id, config)


def test_profiles_are_separate_descriptors():
    descriptors = {d.engine_id: d for d in api.describe_engines()}
    trino, galaxy = descriptors["trino"], descriptors["starburst_galaxy"]
    assert (trino.flavor, galaxy.flavor) == ("trino", "starburst_galaxy")
    assert trino.sql_rendering_profile == galaxy.sql_rendering_profile == "trino"
    assert trino.capabilities.table_formats == galaxy.capabilities.table_formats == ()
    assert trino.capabilities.supports_load is galaxy.capabilities.supports_load is False
