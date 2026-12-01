"""lakebench_api spec for Snowflake: schema, secrets, auth alternatives and factory (task 5.3)."""

import json

import pytest

api = pytest.importorskip("lakebench_api", reason="lakebench_api requires Python 3.10+")
jsonschema = pytest.importorskip("jsonschema")

from tests.test_snowflake_engine import fake_connector  # noqa: E402,F401  (fixture)

SECRET = "S3CRET-VALUE-never-printed"
BASE = {"account": "acme-test", "user": "bench", "warehouse": "bench_wh", "database": "BENCH_DB", "schema": "TPCH"}
AUTH = {
    "password": {"method": "password", "password": SECRET},
    "key_pair_file": {"method": "key_pair", "private_key_file": "/keys/rsa.p8", "private_key_passphrase": SECRET},
    "oauth": {"method": "oauth", "token": SECRET},
    "pat": {"method": "pat", "token": SECRET},
}


def _config(auth="password", **overrides):
    config = dict(BASE, auth=AUTH[auth])
    config.update(overrides)
    return config


def _issues(config):
    with pytest.raises(api.ConfigError) as caught:
        api.validate_engine_config("snowflake", config)
    for text in (str(caught.value), repr(caught.value.issues)):
        assert SECRET not in text
    return {(issue.path, issue.message) for issue in caught.value.issues}


def test_schema_offers_four_noninteractive_auth_methods_and_marks_secrets():
    schema = {d.engine_id: d for d in api.describe_engines()}["snowflake"].config_schema
    alternatives = {a["x-lakebench-auth"]: a for a in schema["properties"]["auth"]["oneOf"]}
    assert set(alternatives) == {"password", "key_pair", "oauth", "pat"}
    for method, field in (
        ("password", "password"),
        ("key_pair", "private_key"),
        ("key_pair", "private_key_passphrase"),
        ("oauth", "token"),
        ("pat", "token"),
    ):
        prop = alternatives[method]["properties"][field]
        assert prop["writeOnly"] is True and prop["x-lakebench-secret"] is True, (method, field)
    assert "x-lakebench-secret" not in alternatives["key_pair"]["properties"]["private_key_file"]
    assert schema["properties"]["connection_options"]["x-lakebench-secret"] is True
    assert schema["properties"]["enable_result_cache"]["default"] is False
    assert schema["required"] == ["account", "user", "warehouse", "database", "schema", "auth"]
    assert SECRET not in json.dumps(schema)


@pytest.mark.parametrize("auth", sorted(AUTH))
def test_valid_configs(auth):
    api.validate_engine_config("snowflake", _config(auth))


def test_invalid_configs_never_echo_secrets():
    assert ("warehouse", "is required") in _issues({k: v for k, v in _config().items() if k != "warehouse"})
    assert _issues(_config(connection_options={"password": SECRET}))
    assert _issues(_config(connection_options={"authenticator": "externalbrowser"}))
    assert _issues(_config(session_parameters={"USE_CACHED_RESULT": True}))
    assert _issues(_config(session_parameters={"QUERY_TAG": "x"}))
    assert _issues(_config(cancel_timeout_s=0))
    assert _issues(dict(BASE, auth={"method": "oauth"}))
    assert _issues(dict(BASE, auth={"method": "pat", "token": SECRET, "password": SECRET}))
    assert _issues(dict(BASE, auth={"method": "externalbrowser"}))


class _Recorder:
    def __init__(self, **kwargs):
        self.kwargs = kwargs


@pytest.mark.parametrize(
    ("auth", "expected"),
    [
        ("password", {"password": SECRET}),
        (
            "key_pair_file",
            {"private_key_file": "/keys/rsa.p8", "private_key": None, "private_key_passphrase": SECRET},
        ),
        ("oauth", {"oauth_token": SECRET}),
        ("pat", {"programmatic_access_token": SECRET}),
    ],
)
def test_build_maps_each_auth_method(auth, expected):
    spec = api.registry.get_engine_spec("snowflake")
    built = spec.build(_Recorder, spec.config.apply_defaults(_config(auth))).kwargs
    for name, value in expected.items():
        assert built[name] == value
    assert (built["enable_result_cache"], built["status_poll_max_s"], built["cancel_timeout_s"]) == (False, 0.5, 10.0)


def test_create_engine_builds_snowflake(fake_connector):  # noqa: F811
    engine = api.create_engine("snowflake", _config("pat", query_tag="run-1", role="BENCH_ROLE"))
    (kwargs,) = fake_connector
    assert (kwargs["authenticator"], kwargs["token"]) == ("PROGRAMMATIC_ACCESS_TOKEN", SECRET)
    assert kwargs["session_parameters"] == {"USE_CACHED_RESULT": "FALSE", "QUERY_TAG": "run-1"}
    assert SECRET not in repr(engine.extended_engine_metadata)
    info = engine.open_session().session_info
    assert SECRET not in repr(info)
