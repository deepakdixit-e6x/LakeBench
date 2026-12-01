"""T-09: qualification matrix completeness, honest evidence, external evidence (task 7.1)."""

import dataclasses
import importlib.resources
import json
import warnings

import pytest

api = pytest.importorskip("lakebench_api", reason="lakebench_api requires Python 3.10+")
qualification = pytest.importorskip("lakebench_api.qualification")

from tests.conftest import _uninitialized_engine  # noqa: E402

QUERY_MODES = ("query", "power_test", "load_and_query")


@pytest.fixture(scope="module")
def cells():
    return api.describe_compatibility()


@pytest.fixture(scope="module")
def benchmarks():
    return {descriptor.benchmark_id: descriptor for descriptor in api.describe_benchmarks()}


@pytest.fixture(scope="module")
def engines():
    return {descriptor.engine_id: descriptor for descriptor in api.describe_engines()}


def _by_key(cells):
    return {cell.key: cell for cell in cells}


def _cells_for(cells, benchmark_id, engine_id, mode):
    return [c for c in cells if (c.benchmark_id, c.engine_id, c.workload_mode) == (benchmark_id, engine_id, mode)]


# --- Completeness and honesty of the bundled matrix (T-09) -------------------------------


def test_every_registered_engine_benchmark_and_mode_has_a_cell(cells, benchmarks, engines):
    assert len(engines) == 8
    for engine_id in engines:
        for benchmark_id, descriptor in benchmarks.items():
            for mode in descriptor.workload_modes:
                assert _cells_for(cells, benchmark_id, engine_id, mode), (benchmark_id, engine_id, mode)


def test_cells_only_name_registered_engines_benchmarks_and_modes(cells, benchmarks, engines):
    for cell in cells:
        assert cell.engine_id in engines
        assert cell.workload_mode in benchmarks[cell.benchmark_id].workload_modes


def test_bundled_evidence_never_claims_live_qualification(cells):
    assert all(cell.source == "bundled" for cell in cells)
    assert not [cell.key for cell in cells if cell.state == "live_qualified"]


def test_engines_without_endpoints_are_rendered_at_most(cells):
    for cell in cells:
        if cell.engine_id in ("e6data", "databricks_sql_warehouse", "snowflake", "starburst_galaxy"):
            assert cell.state in ("unimplemented", "rendered"), cell.key


def test_states_match_declared_capabilities_and_benchmark_registries(cells, engines):
    from lakebench_api.registry import benchmark_specs, load_object

    impl = {
        spec.benchmark_id: {cls.__name__ for cls in load_object(spec.benchmark_class_path).BENCHMARK_IMPL_REGISTRY}
        for spec in benchmark_specs()
    }
    for cell in cells:
        engine = engines[cell.engine_id]
        class_name = api.registry.get_engine_spec(cell.engine_id).engine_class_path.partition(":")[2]
        if class_name not in impl[cell.benchmark_id]:
            assert cell.state == "unimplemented", cell.key
        if cell.workload_mode in ("load", "load_and_query") and not engine.capabilities.supports_load:
            assert cell.state == "unimplemented", cell.key


def test_check_totals_match_benchmark_descriptors(cells, benchmarks):
    for cell in cells:
        if cell.evidence is None:
            continue
        descriptor = benchmarks[cell.benchmark_id]
        for check in cell.evidence.checks:
            expected = descriptor.table_count if check.kind == "load" else descriptor.executable_query_count
            assert check.total == expected, (cell.key, check.kind)
            assert set(check.failing_ids) <= _item_ids(cell.benchmark_id, check.kind), (cell.key, check.failing_ids)


def _item_ids(benchmark_id, kind):
    from lakebench_api.registry import get_benchmark_spec, load_object

    benchmark_class = load_object(get_benchmark_spec(benchmark_id).benchmark_class_path)
    return set(benchmark_class.TABLE_REGISTRY if kind == "load" else benchmark_class.QUERY_REGISTRY)


def test_engine_evidence_cells_record_where_and_when(cells):
    for cell in cells:
        if cell.state in ("locally_tested", "live_qualified"):
            assert cell.evidence.environment and cell.evidence.date and cell.evidence.lakebench_version
            assert cell.evidence.references, cell.key


def test_query_mode_cells_above_unimplemented_carry_a_render_check(cells):
    for cell in cells:
        if cell.state != "unimplemented" and cell.workload_mode in QUERY_MODES:
            assert cell.evidence.check("render") is not None, cell.key


def test_partial_coverage_is_never_full_suite(cells):
    by_key = _by_key(cells)
    clickhouse_tpcds = by_key[("tpcds", "clickhouse", "query", "engine_native")]
    assert clickhouse_tpcds.state == "locally_tested" and not clickhouse_tpcds.full_suite
    assert clickhouse_tpcds.evidence.check("plan").failing_ids == ("q47", "q57", "q66", "q75")
    assert "q90" in clickhouse_tpcds.failing_ids
    trino_clickbench = by_key[("clickbench", "trino", "query", "engine_native")]
    assert trino_clickbench.evidence.check("plan").passed == 34 and not trino_clickbench.full_suite
    # Checked fewer queries than the suite has, with no failures: still not full suite.
    datafusion_delta = by_key[("tpch", "datafusion", "query", "local_delta")]
    execute = datafusion_delta.evidence.check("execute")
    assert (execute.checked, execute.total, execute.failing_ids) == (3, 22, ())
    assert not datafusion_delta.full_suite
    for cell in cells:
        if cell.failing_ids or (cell.evidence and any(c.checked < c.total for c in cell.evidence.checks)):
            assert not cell.full_suite, cell.key
        if cell.state == "unimplemented":
            assert not cell.full_suite


def test_known_local_results_are_recorded(cells):
    by_key = _by_key(cells)
    expected = {
        ("tpch", "clickhouse", "query", "engine_native"): ("execute", 22, ()),
        ("clickbench", "clickhouse", "query", "engine_native"): ("execute", 43, ()),
        ("tpch", "trino", "query", "engine_native"): ("execute", 22, ()),
        ("tpcds", "trino", "query", "engine_native"): ("plan", 93, None),
        ("tpcds", "datafusion", "query", "local_parquet"): ("execute", 102, ("q90",)),
        ("dbolympics", "duckdb", "query", "engine_memory"): ("execute", 409, ()),
    }
    for key, (kind, passed, failing) in expected.items():
        cell = by_key[key]
        assert cell.state == "locally_tested"
        check = cell.evidence.check(kind)
        assert check.passed == passed, key
        if failing is not None:
            assert check.failing_ids == failing, key


# --- Rendered evidence is recomputed, not trusted -------------------------------------------


def _engine_class(engine_id):
    return api.registry.load_object(api.registry.get_engine_spec(engine_id).engine_class_path)


def _render_failures(benchmark_id, engine_id):
    """Renders every query of the benchmark for the engine; returns the IDs that fail."""
    from lakebench_api.registry import get_benchmark_spec, load_object

    benchmark_class = load_object(get_benchmark_spec(benchmark_id).benchmark_class_path)
    engine_class = _engine_class(engine_id)
    failures = []
    if benchmark_id == "dbolympics":
        for name in benchmark_class.QUERY_REGISTRY:
            try:
                benchmark_class.render_query(name, engine_class, catalog="cat", schema="sch")
            except Exception:
                failures.append(name)
        return len(benchmark_class.QUERY_REGISTRY), failures
    engine = _uninitialized_engine(engine_class)
    if api.registry.get_engine_spec(engine_id).mode == "remote":
        engine.catalog_name, engine.schema_name = "cat", "sch"
    kwargs = {"scale_factor": 1000} if benchmark_id in ("tpch", "tpcds") else {}
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        benchmark = benchmark_class(engine=engine, scenario_name="render", **kwargs)
    for name in benchmark.QUERY_REGISTRY:
        try:
            assert benchmark._return_query_definition(name).strip()
        except Exception:
            failures.append(name)
    return len(benchmark.QUERY_REGISTRY), failures


def test_bundled_render_checks_match_current_rendering(cells):
    computed = {}
    for cell in cells:
        check = cell.evidence.check("render") if cell.evidence else None
        if check is None:
            continue
        key = (cell.benchmark_id, cell.engine_id)
        if key not in computed:
            computed[key] = _render_failures(*key)
        total, failures = computed[key]
        assert (check.total, check.checked, check.passed, list(check.failing_ids)) == (
            total,
            total,
            total - len(failures),
            failures,
        ), cell.key
    # Every registered engine/benchmark pair that the core benchmark registry supports was rendered.
    assert len(computed) == 8 * 3 + 2


# --- Model validation ---------------------------------------------------------------------


def _evidence(*checks, **kwargs):
    values = dict(date="2026-12-02", environment="local", lakebench_version="2.2.0+e6.1", checks=checks)
    values.update(kwargs)
    return api.Evidence(**values)


def test_check_counts_must_be_consistent_with_failing_ids():
    api.EvidenceCheck("execute", 22, 22, 20, ("q1", "q2"))
    with pytest.raises(ValueError, match="must equal checked"):
        api.EvidenceCheck("execute", 22, 22, 22, ("q1",))
    with pytest.raises(ValueError, match="exceeds total"):
        api.EvidenceCheck("execute", 22, 23, 23)
    with pytest.raises(ValueError, match="Duplicate"):
        api.EvidenceCheck("execute", 22, 2, 0, ("q1", "q1"))
    with pytest.raises(ValueError, match="check kind"):
        api.EvidenceCheck("vibes", 22, 22, 22)
    with pytest.raises(ValueError, match="non-negative"):
        api.EvidenceCheck("execute", 22, -1, -1)


def test_states_require_matching_evidence():
    render = api.EvidenceCheck("render", 22, 22, 22)
    execute = api.EvidenceCheck("execute", 22, 22, 22)
    api.CompatibilityCell("tpch", "duckdb", "query", "local_delta", "unimplemented")
    with pytest.raises(ValueError, match="needs evidence"):
        api.CompatibilityCell("tpch", "duckdb", "query", "local_delta", "rendered")
    with pytest.raises(ValueError, match="running engine"):
        api.CompatibilityCell("tpch", "duckdb", "query", "local_delta", "locally_tested", _evidence(render))
    with pytest.raises(ValueError, match="executed queries"):
        api.CompatibilityCell(
            "tpch", "duckdb", "query", "local_delta", "live_qualified", _evidence(api.EvidenceCheck("plan", 22, 22, 22))
        )
    with pytest.raises(ValueError, match="Unknown evidence state"):
        api.CompatibilityCell("tpch", "duckdb", "query", "local_delta", "qualified", _evidence(execute))
    with pytest.raises(ValueError, match="YYYY-MM-DD"):
        _evidence(execute, date="yesterday")
    with pytest.raises(ValueError, match="one check per kind"):
        _evidence(execute, execute)
    full = api.CompatibilityCell("tpch", "duckdb", "query", "local_delta", "live_qualified", _evidence(render, execute))
    assert full.full_suite and full.failing_ids == ()


# --- JSON round trip --------------------------------------------------------------------------


def test_bundled_file_is_canonical_and_round_trips():
    resource = importlib.resources.files("lakebench_api.qualification").joinpath("bundled.json")
    text = resource.read_text("utf-8")
    document = json.loads(text)
    assert document["format"] == api.QUALIFICATION_FORMAT
    bundled = qualification.parse_document(document, source="bundled")
    assert qualification.dumps_document(bundled) == text
    assert qualification.parse_document(json.loads(qualification.dumps_document(bundled)), source="bundled") == bundled


def test_cell_round_trip_ignores_unknown_and_derived_fields(cells):
    for cell in cells:
        data = json.loads(cell.to_json())
        assert data["full_suite"] == cell.full_suite and data["failing_ids"] == list(cell.failing_ids)
        data["field_from_a_newer_minor_version"] = {"ignored": True}
        assert api.CompatibilityCell.from_dict(data) == cell


def test_unknown_document_format_is_rejected():
    with pytest.raises(ValueError, match="Unsupported qualification format"):
        api.describe_compatibility({"format": "lakebench.qualification/2", "cells": []})
    with pytest.raises(ValueError, match="Unsupported qualification format"):
        api.describe_compatibility({"cells": []})
    with pytest.raises(TypeError):
        api.describe_compatibility("not a document")


# --- External evidence ------------------------------------------------------------------------


def _live_e6data_tpch(passed=21, failing=("q15",)):
    return api.CompatibilityCell(
        "tpch",
        "e6data",
        "query",
        "engine_native",
        "live_qualified",
        _evidence(
            api.EvidenceCheck("render", 22, 22, 22),
            api.EvidenceCheck("execute", 22, 22, passed, failing),
            environment="e6data cluster (deployment X)",
            scale="SF1000",
        ),
    )


def test_external_evidence_replaces_only_its_own_cell(cells):
    external = _live_e6data_tpch()
    merged = api.describe_compatibility([external])
    by_key = _by_key(merged)
    assert len(merged) == len(cells)
    attached = by_key[external.key]
    assert attached.source == "external" and attached.state == "live_qualified"
    assert attached.failing_ids == ("q15",) and not attached.full_suite
    for cell in merged:
        if cell.key != external.key:
            assert cell == _by_key(cells)[cell.key] and cell.source == "bundled"
    # Bundled evidence is unchanged for the next caller.
    assert api.describe_compatibility() == cells


def test_external_evidence_for_a_new_key_is_added_and_documents_are_accepted(cells):
    cell = dataclasses.replace(_live_e6data_tpch(passed=22, failing=()), storage_profile="unity_catalog_delta")
    document = {"format": api.QUALIFICATION_FORMAT, "cells": [cell.to_dict()]}
    merged = api.describe_compatibility(document)
    assert len(merged) == len(cells) + 1
    added = _by_key(merged)[cell.key]
    assert added.source == "external" and added.full_suite
    # The bundled rendered cell for the default storage profile is still there.
    assert _by_key(merged)[("tpch", "e6data", "query", "engine_native")].state == "rendered"


def test_external_cells_are_labelled_external_even_if_they_claim_bundled():
    data = _live_e6data_tpch().to_dict()
    data["source"] = "bundled"
    merged = _by_key(api.describe_compatibility([data]))
    assert merged[_live_e6data_tpch().key].source == "external"


@pytest.mark.parametrize(
    "change, message",
    [
        ({"engine_id": "not_an_engine"}, "unknown engine"),
        ({"benchmark_id": "tpcx"}, "unknown benchmark"),
        ({"benchmark_id": "dbolympics", "workload_mode": "load"}, "workload mode"),
    ],
)
def test_external_evidence_must_name_registered_ids(change, message):
    cell = dataclasses.replace(_live_e6data_tpch(), **change)
    with pytest.raises(ValueError, match=message):
        api.describe_compatibility([cell])


def test_duplicate_external_cells_are_rejected():
    with pytest.raises(ValueError, match="Duplicate qualification cell"):
        api.describe_compatibility([_live_e6data_tpch(), _live_e6data_tpch()])


def test_unregistered_engines_drop_their_bundled_cells(cells):
    spec = api.registry.get_engine_spec("snowflake")
    api.unregister_engine("snowflake")
    try:
        remaining = api.describe_compatibility()
        assert remaining and not [cell for cell in remaining if cell.engine_id == "snowflake"]
    finally:
        api.register_engine(spec)
    assert api.describe_compatibility() == cells


# --- Review regressions -----------------------------------------------------------------------


def test_replaced_built_in_engine_does_not_inherit_bundled_evidence(cells):
    builtin = api.registry.get_engine_spec("clickhouse")
    replacement = dataclasses.replace(builtin, display_name="Another ClickHouse adapter")
    api.register_engine(replacement, replace=True)
    try:
        assert not [cell for cell in api.describe_compatibility() if cell.engine_id == "clickhouse"]
        # External evidence for the replacement is still accepted and returned.
        external = _by_key(cells)[("tpch", "clickhouse", "query", "engine_native")]
        assert _by_key(api.describe_compatibility([external]))[external.key].source == "external"
    finally:
        api.register_engine(builtin, replace=True)
    assert api.describe_compatibility() == cells


def test_replaced_built_in_benchmark_does_not_inherit_bundled_evidence(cells):
    builtin = api.registry.get_benchmark_spec("clickbench")
    api.register_benchmark(dataclasses.replace(builtin), replace=True)
    try:
        assert not [cell for cell in api.describe_compatibility() if cell.benchmark_id == "clickbench"]
    finally:
        api.register_benchmark(builtin, replace=True)
    assert api.describe_compatibility() == cells


@pytest.mark.parametrize("claimed", ["bundled", "vendor", None])
def test_external_mappings_with_any_source_are_relabelled_external(claimed):
    data = _live_e6data_tpch().to_dict()
    data["source"] = claimed
    for evidence in ([data], {"format": api.QUALIFICATION_FORMAT, "cells": [data]}):
        assert _by_key(api.describe_compatibility(evidence))[_live_e6data_tpch().key].source == "external"


def test_rendered_and_above_need_at_least_one_check():
    with pytest.raises(ValueError, match="at least one check"):
        api.CompatibilityCell("tpch", "databricks_sql_warehouse", "load", "engine_native", "rendered", _evidence())


def test_dbsql_load_is_unimplemented_not_rendered(cells):
    for benchmark_id in ("tpch", "tpcds", "clickbench"):
        load = _cells_for(cells, benchmark_id, "databricks_sql_warehouse", "load")
        assert [(cell.state, cell.storage_profile) for cell in load] == [("unimplemented", "any")]
        assert "never run" in load[0].notes


def test_locally_tested_needs_an_engine_check_that_checked_something():
    evidence = _evidence(api.EvidenceCheck("render", 22, 22, 22), api.EvidenceCheck("plan", 22, 0, 0))
    with pytest.raises(ValueError, match="at least one item"):
        api.CompatibilityCell("tpch", "duckdb", "query", "local_delta", "locally_tested", evidence)


@pytest.mark.parametrize(
    "change, message",
    [
        ({"engine_id": "clickhouse", "workload_mode": "load"}, "does not support load modes"),
        ({"engine_id": "clickhouse", "workload_mode": "load_and_query"}, "does not support load modes"),
        ({"engine_id": "snowflake", "benchmark_id": "dbolympics"}, "not registered for benchmark"),
    ],
)
def test_external_evidence_cannot_claim_combinations_the_adapter_rejects(change, message):
    cell = dataclasses.replace(_live_e6data_tpch(), **change)
    if cell.benchmark_id == "dbolympics":
        cell = dataclasses.replace(cell, evidence=_evidence(api.EvidenceCheck("execute", 409, 409, 409)))
    with pytest.raises(ValueError, match=message):
        api.describe_compatibility([cell])
    # Recording that the combination is unimplemented is allowed.
    unimplemented = dataclasses.replace(cell, state="unimplemented", evidence=None)
    assert _by_key(api.describe_compatibility([unimplemented]))[unimplemented.key].state == "unimplemented"


@pytest.mark.parametrize(
    "kind, total, change",
    [
        ("execute", 99, {}),
        ("load", 22, {"engine_id": "duckdb", "workload_mode": "load", "storage_profile": "local_delta"}),
    ],
)
def test_external_check_totals_must_match_the_benchmark(kind, total, change):
    evidence = _evidence(api.EvidenceCheck(kind, total, total, total))
    cell = dataclasses.replace(_live_e6data_tpch(), evidence=evidence, **change)
    with pytest.raises(ValueError, match="check total"):
        api.describe_compatibility([cell])


@pytest.mark.parametrize("date", ["2026-02-30", "2026-12-02\n", "20261202", "2026-1-2", 20261202])
def test_evidence_dates_must_be_real_iso_dates(date):
    with pytest.raises(ValueError, match="YYYY-MM-DD"):
        _evidence(api.EvidenceCheck("render", 22, 22, 22), date=date)
