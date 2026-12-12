"""Configuration schemas, validation and factories (T-11, T-12; tasks 3.3, 3.4)."""

import inspect
import json
import sys
import textwrap
from types import MappingProxyType, ModuleType, SimpleNamespace
from unittest.mock import MagicMock

import pytest

api = pytest.importorskip("lakebench_api", reason="lakebench_api requires Python 3.10+")
jsonschema = pytest.importorskip("jsonschema")

from lakebench.engines import E6Data  # noqa: E402
from lakebench.engines import e6data as e6data_module  # noqa: E402
from lakebench.engines.base import MissingDependenciesError  # noqa: E402

SECRET = "S3CRET-VALUE-never-printed"

E6DATA_CONFIG = {
    "host": "cluster.example",
    "catalog_name": "benchmark_catalog",
    "schema_name": "tpch",
    "auth": {"method": "token", "username": "bench@example.com", "token": SECRET},
}


def _issues(engine_id, config):
    with pytest.raises(api.ConfigError) as caught:
        api.validate_engine_config(engine_id, config)
    error = caught.value
    for text in (str(error), repr(error), repr(error.issues)):
        assert SECRET not in text
    return {(issue.path, issue.message) for issue in error.issues}


# --- T-11: fixture adapter registered with a new ID and schema -------------------------


class FixtureEngine:
    """Adapter stand-in that is not a BaseEngine subclass."""

    def __init__(self, endpoint, user=None, password=None, api_key=None, retries=3):
        self.endpoint = endpoint
        self.user = user
        self.password = password
        self.api_key = api_key
        self.retries = retries


def _build_fixture(engine_class, config):
    auth = config["auth"]
    return engine_class(
        endpoint=config["endpoint"],
        user=auth.get("user"),
        password=auth.get("password"),
        api_key=auth.get("api_key"),
        retries=config["retries"],
    )


def _fixture_spec(engine_id="fixture_engine", required_modules=("json",), install_extra=None):
    return api.EngineSpec(
        engine_id=engine_id,
        spec_version=3,
        display_name="Fixture Engine",
        flavor="fixture",
        mode="remote",
        engine_class_path=f"{__name__}:FixtureEngine",
        install_extra=install_extra,
        required_modules=required_modules,
        sql_rendering_profile="ansi",
        config=api.ConfigSchema(
            schema_version=2,
            fields=(
                api.ConfigField("endpoint", "string", required=True, min_length=1),
                api.ConfigField("retries", "integer", default=3, minimum=0),
                api.ConfigField("profile", "string", enum=("fast", "safe")),
            ),
            auth=(
                api.AuthAlternative(
                    "password",
                    (
                        api.ConfigField("user", "string", required=True),
                        api.ConfigField("password", "string", required=True, secret=True),
                    ),
                ),
                api.AuthAlternative("api_key", (api.ConfigField("api_key", "string", required=True, secret=True),)),
            ),
        ),
        capabilities=api.EngineCapabilities(
            table_formats=(),
            supports_load=False,
            supports_registration=False,
            registration_scope="none",
            streaming="none",
            native_query_handle="none",
            cancellation="none",
        ),
        build=_build_fixture,
    )


@pytest.fixture
def fixture_engine():
    spec = _fixture_spec()
    api.register_engine(spec)
    yield spec
    api.unregister_engine(spec.engine_id)


def test_fixture_adapter_discovery_and_construction(fixture_engine):
    descriptors = {d.engine_id: d for d in api.describe_engines()}
    descriptor = descriptors["fixture_engine"]
    assert descriptor.spec_version == 3
    assert descriptor.config_schema["$id"] == "lakebench:engine/fixture_engine/config/2"
    assert descriptor.dependencies.installed is True
    methods = [alt["x-lakebench-auth"] for alt in descriptor.config_schema["properties"]["auth"]["oneOf"]]
    assert methods == ["password", "api_key"]

    engine = api.create_engine(
        "fixture_engine", {"endpoint": "https://fixture", "auth": {"method": "api_key", "api_key": SECRET}}
    )
    assert isinstance(engine, FixtureEngine)
    assert (engine.endpoint, engine.api_key, engine.retries) == ("https://fixture", SECRET, 3)
    assert SECRET not in json.dumps([d.to_dict() for d in api.describe_engines()])


def test_duplicate_registration_requires_replace(fixture_engine):
    with pytest.raises(ValueError, match="already registered"):
        api.register_engine(fixture_engine)
    api.register_engine(fixture_engine, replace=True)
    with pytest.raises(ValueError, match="snake_case"):
        api.register_engine(_fixture_spec(engine_id="Bad-ID"))


def test_unknown_engine_id():
    with pytest.raises(KeyError, match="Unknown engine 'nope'"):
        api.create_engine("nope", {})


def test_fixture_adapter_missing_sdk_names_extra():
    spec = _fixture_spec(
        engine_id="fixture_missing", required_modules=("lakebench_missing_sdk_for_tests",), install_extra="fixture"
    )
    api.register_engine(spec)
    try:
        descriptor = {d.engine_id: d for d in api.describe_engines()}["fixture_missing"]
        assert descriptor.dependencies.missing_modules == ("lakebench_missing_sdk_for_tests",)
        assert "fixture_missing" not in {d.engine_id for d in api.describe_engines(include_unavailable=False)}
        with pytest.raises(MissingDependenciesError, match=r"lakebench\[fixture\]"):
            api.create_engine("fixture_missing", {"endpoint": "x", "auth": {"method": "api_key", "api_key": SECRET}})
    finally:
        api.unregister_engine("fixture_missing")


# --- T-12: schema serialization, auth alternatives and secrets ---------------------------


def test_published_schemas_are_valid_and_stable():
    for descriptor in api.describe_engines():
        schema = descriptor.config_schema
        jsonschema.Draft202012Validator.check_schema(schema)
        assert schema["$schema"] == "https://json-schema.org/draft/2020-12/schema"
        assert schema["additionalProperties"] is False
        assert json.dumps(schema, sort_keys=True) == json.dumps(
            api.registry.get_engine_spec(descriptor.engine_id).config.to_json_schema(schema["$id"]), sort_keys=True
        )


def test_e6data_schema_shape():
    schema = {d.engine_id: d for d in api.describe_engines()}["e6data"].config_schema
    assert schema["required"] == ["host", "catalog_name", "schema_name", "auth"]
    assert schema["properties"]["port"] == {
        "type": "integer",
        "default": 443,
        "minimum": 1,
        "description": "Cluster port.",
    }
    (token_auth,) = schema["properties"]["auth"]["oneOf"]
    assert token_auth["x-lakebench-auth"] == "token"
    assert token_auth["required"] == ["method", "username", "token"]
    assert token_auth["properties"]["method"] == {"const": "token"}
    token = token_auth["properties"]["token"]
    assert token["writeOnly"] is True and token["x-lakebench-secret"] is True
    assert "x-lakebench-secret" not in token_auth["properties"]["username"]


def test_secret_annotations():
    secrets = {spec.engine_id: spec.config.secret_paths() for spec in api.registry.engine_specs()}
    assert secrets == {
        "clickhouse": ("auth.access_token", "auth.password", "client_options"),
        "databricks_sql_warehouse": ("auth.access_token",),
        "datafusion": ("storage_options",),
        "duckdb": ("storage_options",),
        "e6data": ("auth.token", "connection_options"),
        "lakeserve": ("auth.password",),
        "snowflake": (
            "auth.password",
            "auth.private_key",
            "auth.private_key_passphrase",
            "auth.token",
            "connection_options",
        ),
        "starburst_galaxy": ("auth.password", "connection_options"),
        "trino": ("auth.access_token", "auth.password", "connection_options"),
    }
    with pytest.raises(ValueError, match="cannot declare a default"):
        api.ConfigField("token", "string", secret=True, default="x")


def test_valid_config_passes():
    api.validate_engine_config("e6data", E6DATA_CONFIG)
    api.validate_engine_config("duckdb", {"schema_or_working_directory_uri": "/tmp/lakebench", "cost_per_hour": 1.5})


def test_missing_secret_fails():
    config = dict(E6DATA_CONFIG, auth={"method": "token", "username": "bench@example.com"})
    assert _issues("e6data", config) == {("auth.token", "is required")}


def test_missing_required_field_fails():
    config = {key: value for key, value in E6DATA_CONFIG.items() if key != "host"}
    assert _issues("e6data", config) == {("host", "is required")}


def test_mixed_auth_methods_fail(fixture_engine):
    config = {
        "endpoint": "x",
        "auth": {"method": "password", "user": "u", "password": SECRET, "api_key": SECRET},
    }
    assert _issues("fixture_engine", config) == {("auth.api_key", "is not a recognised field")}


def test_unknown_or_missing_auth_method_fails(fixture_engine):
    expected = {("auth.method", "must be one of ['password', 'api_key']")}
    assert _issues("fixture_engine", {"endpoint": "x", "auth": {"method": "kerberos", "password": SECRET}}) == expected
    assert _issues("fixture_engine", {"endpoint": "x", "auth": {"api_key": SECRET}}) == expected


def test_unknown_field_fails():
    assert _issues("e6data", dict(E6DATA_CONFIG, hostname="typo")) == {("hostname", "is not a recognised field")}


def test_type_enum_and_range_errors_do_not_echo_values(fixture_engine):
    issues = _issues(
        "fixture_engine",
        {"endpoint": 5, "retries": -1, "profile": SECRET, "auth": {"method": "api_key", "api_key": [SECRET]}},
    )
    assert issues == {
        ("endpoint", "must be of type string"),
        ("retries", "must be >= 0"),
        ("profile", "must be one of ['fast', 'safe']"),
        ("auth.api_key", "must be of type string"),
    }


def test_mutually_exclusive_fields():
    config = {"schema_or_working_directory_uri": "/tmp/x", "cost_per_hour": 1, "cost_per_vcore_hour": 0.1}
    assert _issues("duckdb", config) == {("", "set at most one of ['cost_per_hour', 'cost_per_vcore_hour']")}


def test_secret_values_absent_from_descriptor_json():
    text = json.dumps([d.to_dict() for d in api.describe_engines()])
    assert SECRET not in text
    assert "x-lakebench-secret" in text


# --- Factories on built-in specs ----------------------------------------------------------


@pytest.fixture
def connector(monkeypatch):
    connection = MagicMock()
    factory = MagicMock(return_value=connection)
    monkeypatch.setitem(sys.modules, "e6data_python_connector", SimpleNamespace(Connection=factory))
    monkeypatch.setattr(E6Data, "verify_dependencies", classmethod(lambda cls: None))
    # pandas is not part of the dev environment; the spec-level check runs before the class import.
    monkeypatch.setattr(api.registry, "module_available", lambda name: True)
    monkeypatch.setattr(e6data_module, "version", lambda package: "2.3.15")
    return SimpleNamespace(factory=factory, connection=connection)


def test_create_engine_builds_e6data(connector):
    engine = api.create_engine("e6data", dict(E6DATA_CONFIG, total_cores=64))
    assert isinstance(engine, E6Data)
    connector.factory.assert_called_once_with(
        host="cluster.example",
        port=443,
        username="bench@example.com",
        password=SECRET,
        catalog="benchmark_catalog",
        database="tpch",
        secure=True,
    )
    assert engine.get_total_cores() == 64
    assert SECRET not in repr(engine.extended_engine_metadata)


def test_invalid_config_fails_before_connecting(connector):
    with pytest.raises(api.ConfigError):
        api.create_engine("e6data", dict(E6DATA_CONFIG, port="443"))
    connector.factory.assert_not_called()


def test_create_engine_reports_missing_extra(monkeypatch):
    from lakebench.engines.duckdb import DuckDB

    monkeypatch.setattr(DuckDB, "REQUIRED_MODULES", ("lakebench_missing_sdk_for_tests",))
    with pytest.raises(MissingDependenciesError, match=r"lakebench\[duckdb\]"):
        api.create_engine("duckdb", {"schema_or_working_directory_uri": "/tmp/lakebench"})


def test_create_benchmark_uses_registered_class(connector):
    from lakebench.benchmarks import DBOlympics

    engine = api.create_engine("e6data", E6DATA_CONFIG)
    benchmark = api.create_benchmark("dbolympics", engine, {"scenario_name": "api", "query_list": ["q001"]})
    assert isinstance(benchmark, DBOlympics)
    assert benchmark.query_list == ["q001"]
    with pytest.raises(KeyError, match="Unknown benchmark"):
        api.create_benchmark("tpcx", engine)


# --- Built-in specs agree with the engine classes they construct -----------------------------


class _Recorder:
    def __init__(self, **kwargs):
        self.kwargs = kwargs


def _full_config(spec):
    config = {}
    samples = {"string": "x", "integer": 2, "number": 1.0, "boolean": True, "object": {}, "array": []}
    for field in spec.config.fields:
        config[field.name] = samples[field.type]
    if spec.config.auth:
        alternative = spec.config.auth[0]
        config["auth"] = {"method": alternative.auth_id, **{f.name: samples[f.type] for f in alternative.fields}}
    return config


@pytest.mark.parametrize(
    "engine_id",
    [
        "e6data",
        "duckdb",
        "databricks_sql_warehouse",
        "datafusion",
        "clickhouse",
        "snowflake",
        "trino",
        "starburst_galaxy",
    ],
)
def test_builtin_spec_matches_engine_class(engine_id):
    spec = api.registry.get_engine_spec(engine_id)
    engine_class = api.load_object(spec.engine_class_path)
    assert spec.required_modules == tuple(engine_class.REQUIRED_MODULES)
    assert spec.install_extra == engine_class.INSTALL_EXTRA
    assert spec.sql_rendering_profile == engine_class.SQLGLOT_DIALECT
    assert spec.capabilities.supports_load == engine_class.SUPPORTS_LOAD

    built = spec.build(_Recorder, spec.config.apply_defaults(_full_config(spec)))
    parameters = inspect.signature(engine_class.__init__).parameters
    assert set(built.kwargs) <= set(parameters) - {"self"}
    required = {
        name
        for name, parameter in parameters.items()
        if name != "self" and parameter.default is inspect.Parameter.empty
    }
    assert required <= set(built.kwargs)


# --- Review fixes (PR #9) ------------------------------------------------------------------


@pytest.mark.parametrize(
    "overrides, path",
    [({"port": 443.0}, "port"), ({"total_cores": 64.0}, "total_cores"), ({"total_cores": True}, "total_cores")],
)
def test_integer_fields_reject_floats_and_booleans(overrides, path):
    assert _issues("e6data", dict(E6DATA_CONFIG, **overrides)) == {(path, "must be of type integer")}


def test_dependencies_checked_before_importing_adapter_module(tmp_path, monkeypatch):
    (tmp_path / "lakebench_probe_adapter.py").write_text(
        textwrap.dedent(
            """
            import lakebench_missing_sdk_for_tests  # SDK imported at module top level

            class ProbeEngine:
                pass
            """
        )
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    spec = api.EngineSpec(
        **{
            **_fixture_spec().__dict__,
            "engine_id": "probe_adapter",
            "engine_class_path": "lakebench_probe_adapter:ProbeEngine",
            "required_modules": ("lakebench_missing_sdk_for_tests",),
            "install_extra": "probe",
        }
    )
    api.register_engine(spec)
    try:
        with pytest.raises(MissingDependenciesError, match=r"lakebench\[probe\]"):
            api.create_engine("probe_adapter", {"endpoint": "x", "auth": {"method": "api_key", "api_key": SECRET}})
        assert "lakebench_probe_adapter" not in sys.modules
    finally:
        api.unregister_engine("probe_adapter")


def test_read_only_mappings_and_tuples_are_accepted(connector):
    config = MappingProxyType(
        {
            **E6DATA_CONFIG,
            "auth": MappingProxyType(dict(E6DATA_CONFIG["auth"])),
            "connection_options": MappingProxyType({"grpc_options": (("keepalive", 1),)}),
        }
    )
    api.validate_engine_config("e6data", config)
    api.validate_engine_config(
        "duckdb", {"schema_or_working_directory_uri": "/tmp/x", "storage_options": MappingProxyType({"a": "b"})}
    )
    api.create_engine("e6data", config)
    kwargs = connector.factory.call_args.kwargs
    assert kwargs["password"] == SECRET
    assert kwargs["grpc_options"] == (("keepalive", 1),)


def test_reserved_connection_options_rejected_by_schema(connector):
    schema = api.registry.get_engine_spec("e6data").config.to_json_schema("x")
    options = schema["properties"]["connection_options"]
    assert options["x-lakebench-secret"] is True
    assert sorted(options["propertyNames"]["not"]["enum"]) == sorted(
        ["host", "port", "username", "password", "catalog", "database", "secure"]
    )
    issues = _issues("e6data", dict(E6DATA_CONFIG, connection_options={"password": SECRET, "cluster_name": "c"}))
    assert issues == {("connection_options", "must not contain the key 'password'; use the named field instead")}
    connector.factory.assert_not_called()


def test_failed_builtin_load_is_retried(monkeypatch):
    registry = api.registry
    engines_package = sys.modules["lakebench_api.engines"]
    original = engines_package.BUILTIN_SPEC_MODULES
    monkeypatch.setattr(registry, "_engines", {})
    monkeypatch.setattr(registry, "_benchmarks", {})
    monkeypatch.setattr(registry, "_builtins_loaded", False)
    monkeypatch.setattr(engines_package, "BUILTIN_SPEC_MODULES", original + ("lakebench_api.engines.does_not_exist",))
    with pytest.raises(ModuleNotFoundError):
        registry.engine_specs()
    assert registry._builtins_loaded is False
    assert registry._engines == {}
    monkeypatch.setattr(engines_package, "BUILTIN_SPEC_MODULES", original)
    assert [spec.engine_id for spec in registry.engine_specs()] == [
        "clickhouse",
        "databricks_sql_warehouse",
        "datafusion",
        "duckdb",
        "e6data",
        "lakeserve",
        "snowflake",
        "starburst_galaxy",
        "trino",
    ]


def test_module_available_handles_unusual_sys_modules_entries(tmp_path, monkeypatch):
    (tmp_path / "child.py").write_text("")
    parent = ModuleType("lakebench_probe_parent")  # no __spec__, as some loaders leave it
    parent.__path__ = [str(tmp_path)]
    monkeypatch.setitem(sys.modules, "lakebench_probe_parent", parent)
    monkeypatch.setitem(sys.modules, "lakebench_probe_blocked", None)
    assert api.registry.module_available("lakebench_probe_parent.child")
    assert not api.registry.module_available("lakebench_probe_parent.missing")
    assert not api.registry.module_available("lakebench_probe_blocked")
    assert not api.registry.module_available("lakebench_probe_blocked.child")
    assert "lakebench_probe_parent.child" not in sys.modules


@pytest.mark.parametrize("engine_id", ["", "1abc", "_abc", "Abc", "a-b", "a b", "ab\n"])
def test_invalid_engine_ids_rejected(engine_id):
    with pytest.raises(ValueError, match="snake_case"):
        api.register_engine(_fixture_spec(engine_id=engine_id))


def test_valid_engine_id_with_digits(monkeypatch):
    api.register_engine(_fixture_spec(engine_id="a1_b2"))
    api.unregister_engine("a1_b2")


def test_create_benchmark_rejects_engine_in_config(connector):
    engine = api.create_engine("e6data", E6DATA_CONFIG)
    with pytest.raises(api.ConfigError, match="Invalid configuration for benchmark") as caught:
        api.create_benchmark("dbolympics", engine, {"engine": engine, "scenario_name": "api"})
    assert caught.value.issues[0].path == "engine"
