"""lakebench_api spec for ClickHouse: schema, secrets, auth alternatives and factory (task 5.4)."""

import sys
from types import SimpleNamespace

import pytest

api = pytest.importorskip("lakebench_api", reason="lakebench_api requires Python 3.10+")
jsonschema = pytest.importorskip("jsonschema")

from lakebench.engines import ClickHouse  # noqa: E402

SECRET = "S3CRET-VALUE-never-printed"
PASSWORD_CONFIG = {
    "host": "ch.example",
    "database": "tpch_sf10",
    "auth": {"method": "password", "username": "bench", "password": SECRET},
}
TOKEN_CONFIG = {"host": "ch.example", "auth": {"method": "access_token", "access_token": SECRET}}


def _issues(config):
    with pytest.raises(api.ConfigError) as caught:
        api.validate_engine_config("clickhouse", config)
    for text in (str(caught.value), repr(caught.value.issues)):
        assert SECRET not in text
    return {(issue.path, issue.message) for issue in caught.value.issues}


def test_schema_marks_secrets_and_offers_password_or_token():
    schema = {d.engine_id: d for d in api.describe_engines()}["clickhouse"].config_schema
    alternatives = {a["x-lakebench-auth"]: a for a in schema["properties"]["auth"]["oneOf"]}
    assert set(alternatives) == {"password", "access_token"}
    for method, field in (("password", "password"), ("access_token", "access_token")):
        prop = alternatives[method]["properties"][field]
        assert prop["writeOnly"] is True and prop["x-lakebench-secret"] is True
    assert "x-lakebench-secret" not in alternatives["password"]["properties"]["username"]
    assert schema["properties"]["client_options"]["x-lakebench-secret"] is True
    assert schema["properties"]["secure"]["default"] is True
    assert schema["required"] == ["host", "auth"]


def test_valid_configs():
    api.validate_engine_config("clickhouse", PASSWORD_CONFIG)
    api.validate_engine_config("clickhouse", TOKEN_CONFIG)
    # A user without a password is configured with an empty string.
    api.validate_engine_config("clickhouse", dict(PASSWORD_CONFIG, auth={"method": "password", "password": ""}))


def test_invalid_configs_never_echo_secrets():
    assert ("host", "is required") in _issues({"auth": PASSWORD_CONFIG["auth"]})
    assert _issues(dict(PASSWORD_CONFIG, client_options={"password": SECRET}))
    # generic_args/headers could override the adapter's session and retry options.
    assert _issues(dict(PASSWORD_CONFIG, client_options={"generic_args": {"query_retries": 2}}))
    assert _issues(dict(PASSWORD_CONFIG, client_options={"headers": {"X": "1"}}))
    assert _issues(dict(PASSWORD_CONFIG, cancel_timeout_s=0))
    assert _issues(dict(PASSWORD_CONFIG, port="8443"))
    assert _issues(dict(TOKEN_CONFIG, auth={"method": "access_token", "access_token": SECRET, "username": "x"}))


@pytest.fixture
def fake_clickhouse_connect(monkeypatch):
    created = []

    class Client:
        def command(self, sql, settings=None):
            return "26.8.52.10"

        def close(self):
            pass

    def get_client(**kwargs):
        created.append(kwargs)
        return Client()

    monkeypatch.setitem(sys.modules, "clickhouse_connect", SimpleNamespace(get_client=get_client))
    monkeypatch.setattr(ClickHouse, "verify_dependencies", classmethod(lambda cls: None))
    monkeypatch.setattr(api.registry, "module_available", lambda name: True)
    return created


def test_create_engine_with_password(fake_clickhouse_connect):
    engine = api.create_engine("clickhouse", dict(PASSWORD_CONFIG, query_settings={"max_threads": 8}))
    assert isinstance(engine, ClickHouse)
    (kwargs,) = fake_clickhouse_connect
    assert kwargs == {
        "host": "ch.example",
        "port": 8443,
        "database": "tpch_sf10",
        "secure": True,
        "autogenerate_session_id": False,
        "query_retries": 0,
        "username": "bench",
        "password": SECRET,
    }
    assert engine.query_settings == {"max_threads": "8"}
    assert engine.cancel_timeout_s == 10.0
    assert SECRET not in repr(engine.extended_engine_metadata)


def test_create_engine_with_access_token(fake_clickhouse_connect):
    api.create_engine("clickhouse", dict(TOKEN_CONFIG, secure=False, port=8124))
    (kwargs,) = fake_clickhouse_connect
    assert (kwargs["access_token"], kwargs["port"], kwargs["database"]) == (SECRET, 8124, "default")
    assert "username" not in kwargs and "password" not in kwargs
