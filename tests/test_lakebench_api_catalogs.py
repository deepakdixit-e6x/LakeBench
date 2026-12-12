"""T-14: catalog capability descriptors (task 6.4, LB-DATA-08/09)."""

import dataclasses
import json

import pytest

api = pytest.importorskip("lakebench_api", reason="lakebench_api requires Python 3.10+")
catalogs = pytest.importorskip("lakebench_api.catalogs")

CATALOG_SERVICES = ("databricks_unity_catalog", "glue", "hive_metastore", "iceberg_rest", "unity_catalog_oss")


@pytest.fixture(scope="module")
def providers():
    return {descriptor.provider_id: descriptor for descriptor in api.describe_catalogs()}


@pytest.fixture(scope="module")
def engines():
    return {descriptor.engine_id: descriptor for descriptor in api.describe_engines()}


def _support(engines, engine_id, provider_id):
    return next(support for support in engines[engine_id].catalogs if support.provider_id == provider_id)


def _evidence(**kwargs):
    return api.CatalogEvidence(date="2026-12-02", environment="mock", **kwargs)


def test_known_providers_are_listed_sorted_and_versioned(providers):
    assert list(providers) == sorted(providers)
    assert set(providers) == {"engine_native", "storage_path", *CATALOG_SERVICES}
    for descriptor in providers.values():
        assert descriptor.descriptor_version == api.DESCRIPTOR_VERSION


def test_catalog_services_are_known_but_unimplemented(providers, engines):
    for provider_id in CATALOG_SERVICES:
        descriptor = providers[provider_id]
        assert descriptor.kind == "catalog_service"
        assert descriptor.engines == () and not descriptor.implemented
        for engine in engines.values():
            assert provider_id not in {support.provider_id for support in engine.catalogs}


def test_unity_catalog_oss_is_distinct_from_managed_unity_catalog(providers):
    oss, managed = providers["unity_catalog_oss"], providers["databricks_unity_catalog"]
    assert oss.protocol != managed.protocol
    assert "databricks_unity_catalog" in oss.distinct_from and "unity_catalog_oss" in managed.distinct_from


def test_iceberg_rest_is_a_protocol_not_a_table_format(providers, engines):
    iceberg = providers["iceberg_rest"]
    assert iceberg.protocol == "iceberg_rest" and "table_format:iceberg" in iceberg.distinct_from
    # Providers carry no table formats; formats belong to an engine's support entry.
    assert "table_formats" not in iceberg.to_dict()
    for engine in engines.values():
        assert "iceberg" not in engine.capabilities.table_formats
        for support in engine.catalogs:
            # Speaking the REST protocol never implies Iceberg access; only a tested read does (Lakeserve).
            assert support.provider_id != "iceberg_rest" or not support.table_formats
            if "iceberg" in support.table_formats:
                assert (engine.engine_id, support.provider_id) == ("lakeserve", "engine_native")
                assert support.supports("read") and support.state in ("locally_tested", "live_qualified")


def test_read_registration_and_write_are_distinguished(engines):
    duckdb = _support(engines, "duckdb", "storage_path")
    assert [(op.operation, op.supported, op.scope) for op in duckdb.operations] == [
        ("read", True, "none"),
        ("inspect", False, "none"),
        ("register", True, "session"),
        ("write", True, "persistent"),
    ]
    datafusion = _support(engines, "datafusion", "storage_path")
    assert datafusion.supports("read") and datafusion.supports("register") and not datafusion.supports("write")
    assert datafusion.operation("register").scope == "session"
    assert datafusion.table_formats == ("delta", "parquet")
    clickhouse = _support(engines, "clickhouse", "engine_native")
    assert clickhouse.supports("read")
    assert not (clickhouse.supports("register") or clickhouse.supports("write") or clickhouse.supports("inspect"))
    dbsql = _support(engines, "databricks_sql_warehouse", "engine_native")
    assert dbsql.supports("write") and dbsql.operation("write").scope == "persistent"
    assert not dbsql.supports("register")


def test_catalog_support_agrees_with_declared_engine_capabilities(engines):
    for engine in engines.values():
        assert engine.catalogs, engine.engine_id
        capabilities = engine.capabilities
        registers = [s for s in engine.catalogs if s.supports("register")]
        writes = [s for s in engine.catalogs if s.supports("write")]
        assert bool(registers) == capabilities.supports_registration, engine.engine_id
        assert bool(writes) == capabilities.supports_load, engine.engine_id
        for support in registers:
            assert support.operation("register").scope == capabilities.registration_scope
        if capabilities.table_formats:
            formats = {fmt for support in engine.catalogs for fmt in support.table_formats}
            assert formats == set(capabilities.table_formats), engine.engine_id


def test_auth_families_come_from_the_engine_config(engines):
    assert _support(engines, "clickhouse", "engine_native").auth_families == ("password", "access_token")
    assert _support(engines, "trino", "engine_native").auth_families == ("none", "basic", "jwt")
    assert set(_support(engines, "snowflake", "engine_native").auth_families) >= {"password", "key_pair", "oauth"}
    assert _support(engines, "duckdb", "storage_path").auth_families == ("none", "storage_options")


def test_built_in_catalog_evidence_is_honest(engines):
    for engine in engines.values():
        for support in engine.catalogs:
            assert support.state != "live_qualified", engine.engine_id
            # Nothing implements inspection yet (task 6.3).
            assert not support.supports("inspect")
    for engine_id in ("e6data", "databricks_sql_warehouse", "snowflake", "starburst_galaxy"):
        assert _support(engines, engine_id, "engine_native").state == "rendered"


@pytest.mark.parametrize(
    "kwargs, message",
    [
        ({"state": "unimplemented"}, "unimplemented support cannot declare"),
        ({"evidence": None}, "needs evidence"),
        ({"table_formats": ()}, "table formats"),
        ({"state": "live_qualified"}, "snapshot"),
        ({"operations": catalogs.catalog_operations(read=True)[:3]}, "must list"),
    ],
)
def test_invalid_support_entries_are_rejected(kwargs, message):
    values = dict(
        provider_id="unity_catalog_oss",
        protocol="unity_catalog_rest",
        auth_families=("token",),
        table_formats=("delta",),
        operations=catalogs.catalog_operations(read=True),
        state="rendered",
        evidence=_evidence(),
    )
    values.update(kwargs)
    with pytest.raises(ValueError, match=message):
        api.EngineCatalogSupport(**values)


def test_protocol_without_operations_advertises_no_format():
    with pytest.raises(ValueError, match="table formats"):
        api.EngineCatalogSupport(
            provider_id="iceberg_rest",
            protocol="iceberg_rest",
            auth_families=("oauth",),
            table_formats=("delta",),
            operations=catalogs.catalog_operations(),
            state="unimplemented",
        )
    unsupported = api.EngineCatalogSupport(
        provider_id="iceberg_rest",
        protocol="iceberg_rest",
        auth_families=("oauth",),
        table_formats=(),
        operations=catalogs.catalog_operations(),
        state="unimplemented",
    )
    assert not any(op.supported for op in unsupported.operations)


def test_operation_scopes_are_validated():
    with pytest.raises(ValueError, match="scope"):
        api.CatalogOperation("write", True, "none")
    with pytest.raises(ValueError, match="scope"):
        api.CatalogOperation("register", False, "session")
    with pytest.raises(ValueError, match="unknown operations"):
        catalogs.catalog_operations(notes={"delete": "no"})


def test_live_catalog_claim_needs_engine_visible_snapshot_and_schema():
    values = dict(
        provider_id="unity_catalog_oss",
        protocol="unity_catalog_rest",
        auth_families=("token",),
        table_formats=("delta",),
        operations=catalogs.catalog_operations(read=True),
        state="live_qualified",
    )
    with pytest.raises(ValueError, match="snapshot"):
        api.EngineCatalogSupport(**values, evidence=_evidence(snapshot_identity_observed=True))
    live = api.EngineCatalogSupport(
        **values, evidence=_evidence(snapshot_identity_observed=True, engine_visible_schema_observed=True)
    )
    assert live.state == "live_qualified"


@pytest.fixture
def mocked_uc_engine():
    """A fixture adapter whose Unity Catalog OSS access is only mocked."""
    base = api.registry.get_engine_spec("duckdb")
    support = api.EngineCatalogSupport(
        provider_id="unity_catalog_oss",
        protocol="unity_catalog_rest",
        auth_families=("token",),
        table_formats=("delta",),
        operations=catalogs.catalog_operations(read=True, register="session"),
        state="rendered",
        evidence=_evidence(notes="Contract test against a mocked UC OSS server."),
    )
    spec = dataclasses.replace(base, engine_id="fixture_uc_engine", catalogs=(support,))
    api.register_engine(spec)
    yield spec
    api.unregister_engine(spec.engine_id)


def test_mocked_catalog_support_is_visible_but_never_live(mocked_uc_engine):
    providers = {descriptor.provider_id: descriptor for descriptor in api.describe_catalogs()}
    uc = providers["unity_catalog_oss"]
    assert [binding.engine_id for binding in uc.engines] == ["fixture_uc_engine"]
    assert uc.implemented and uc.engines[0].support.state == "rendered"
    # Managed UC is unaffected by an OSS binding.
    assert providers["databricks_unity_catalog"].engines == ()


def test_unknown_provider_ids_from_engines_are_reported_as_unknown():
    base = api.registry.get_engine_spec("duckdb")
    support = dataclasses.replace(base.catalogs[0], provider_id="nessie")
    spec = dataclasses.replace(base, engine_id="fixture_nessie_engine", catalogs=(support,))
    api.register_engine(spec)
    try:
        providers = {descriptor.provider_id: descriptor for descriptor in api.describe_catalogs()}
        assert providers["nessie"].kind == "unknown"
        assert [binding.engine_id for binding in providers["nessie"].engines] == ["fixture_nessie_engine"]
    finally:
        api.unregister_engine(spec.engine_id)


def test_catalog_descriptors_round_trip(providers, engines):
    for descriptor in providers.values():
        data = json.loads(descriptor.to_json())
        data["field_from_a_newer_minor_version"] = 1
        assert api.CatalogDescriptor.from_dict(data) == descriptor
    for engine in engines.values():
        data = json.loads(engine.to_json())
        assert [entry["provider_id"] for entry in data["catalogs"]] == [s.provider_id for s in engine.catalogs]
        # Descriptors written before catalogs existed still read.
        del data["catalogs"]
        assert api.EngineDescriptor.from_dict(data).catalogs == ()


# --- Review regressions -----------------------------------------------------------------------


def test_duplicate_providers_in_one_engine_spec_are_rejected():
    base = api.registry.get_engine_spec("duckdb")
    with pytest.raises(ValueError, match="more than once"):
        dataclasses.replace(base, engine_id="fixture_dup", catalogs=(base.catalogs[0], base.catalogs[0]))


def test_conflicting_protocols_for_an_unknown_provider_are_flagged():
    base = api.registry.get_engine_spec("duckdb")
    first = dataclasses.replace(base.catalogs[0], provider_id="nessie", protocol="nessie_rest")
    second = dataclasses.replace(base.catalogs[0], provider_id="nessie", protocol="iceberg_rest")
    specs = [
        dataclasses.replace(base, engine_id="fixture_nessie_a", catalogs=(first,)),
        dataclasses.replace(base, engine_id="fixture_nessie_b", catalogs=(second,)),
    ]
    for spec in specs:
        api.register_engine(spec)
    try:
        nessie = {d.provider_id: d for d in api.describe_catalogs()}["nessie"]
        assert nessie.kind == "unknown"
        assert nessie.protocol == "iceberg_rest | nessie_rest"
        assert "conflicting protocols" in nessie.description
    finally:
        for spec in specs:
            api.unregister_engine(spec.engine_id)


@pytest.mark.parametrize("date", ["2026-02-30", "2026-12-02\n", "20261202", "yesterday"])
def test_catalog_evidence_dates_must_be_real_iso_dates(date):
    with pytest.raises(ValueError, match="YYYY-MM-DD"):
        api.CatalogEvidence(date=date, environment="mock")


def test_catalog_descriptor_dict_includes_implemented(providers):
    assert providers["engine_native"].to_dict()["implemented"] is True
    assert providers["unity_catalog_oss"].to_dict()["implemented"] is False
    assert json.loads(providers["storage_path"].to_json())["implemented"] is True
