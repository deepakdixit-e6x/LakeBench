"""Custom query sets (lakebench.query_set/1): loading, validation, rendering, running."""

import io
import json
import subprocess
import sys
import zipfile

import pytest

pytestmark = pytest.mark.skipif(sys.version_info < (3, 10), reason="lakebench_api requires Python 3.10+")

GOOD = {
    "top_stores": "SELECT s_store_name, SUM(ss_net_paid) AS paid FROM store_sales JOIN store ON ss_store_sk = s_store_sk "
    "GROUP BY s_store_name ORDER BY paid DESC LIMIT 10",
    "latest_sale": "SELECT ss_item_sk, ss_net_paid FROM store_sales "
    "QUALIFY ROW_NUMBER() OVER (PARTITION BY ss_item_sk ORDER BY ss_net_paid DESC) = 1",
}


def _manifest(queries=None, **extra):
    queries = queries if queries is not None else [{"id": k, "sql": v} for k, v in GOOD.items()]
    return {"schema": "lakebench.query_set/1", "benchmark_id": "tpcds", "name": "acme", "version": "1",
            "dialect": "spark", "queries": queries, **extra}  # fmt: skip


def _folder(tmp_path, overrides=None):
    root = tmp_path / "acme"
    (root / "queries").mkdir(parents=True)
    entries = []
    for query_id, sql in GOOD.items():
        (root / "queries" / f"{query_id}.sql").write_text(sql)
        entries.append({"id": query_id, "file": f"queries/{query_id}.sql"})
    for (engine_id, query_id), sql in (overrides or {}).items():
        (root / "overrides" / engine_id).mkdir(parents=True, exist_ok=True)
        (root / "overrides" / engine_id / f"{query_id}.sql").write_text(sql)
    (root / "manifest.json").write_text(json.dumps(_manifest(entries)))
    return root


def _zip_bytes(root, nested=True):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        for path in root.rglob("*"):
            if path.is_file():
                name = path.relative_to(root.parent if nested else root).as_posix()
                archive.write(path, name)
    return buffer.getvalue()


def test_folder_zip_mapping_and_inline_forms_load_identically(tmp_path):
    from lakebench_api import load_query_set

    root = _folder(tmp_path)
    folder = load_query_set(str(root))
    nested_zip = load_query_set(_zip_bytes(root, nested=True))
    flat_zip_path = tmp_path / "flat.zip"
    flat_zip_path.write_bytes(_zip_bytes(root, nested=False))
    flat = load_query_set(str(flat_zip_path))
    mapping = load_query_set({p.relative_to(root).as_posix(): p.read_bytes() for p in root.rglob("*") if p.is_file()})
    assert folder.query_set_id == nested_zip.query_set_id == flat.query_set_id == mapping.query_set_id
    assert [q.query_id for q in folder.queries] == ["top_stores", "latest_sale"]
    inline = load_query_set(_manifest())
    assert [q.sql for q in inline.queries] == list(GOOD.values())
    # The identity covers the SQL text: changing one query changes it.
    changed = _manifest()
    changed["queries"][0]["sql"] += " -- edited"
    assert load_query_set(changed).query_set_id != inline.query_set_id


@pytest.mark.parametrize(
    "manifest, message",
    [
        ({**_manifest(), "schema": "x"}, "schema"),
        ({**_manifest(), "benchmark_id": "nope"}, "benchmark_id"),
        ({**_manifest(), "dialect": "klingon"}, "unknown SQLGlot dialect"),
        (_manifest([{"id": "Bad-Id", "sql": "SELECT 1"}]), "does not match"),
        (_manifest([{"id": "q1", "sql": "SELECT 1"}]), "built-in"),
        (_manifest([{"id": "a", "sql": "SELECT 1"}, {"id": "a", "sql": "SELECT 2"}]), "duplicate"),
        (_manifest([{"id": "a"}]), "queries/0"),
        (_manifest([{"id": "a", "sql": "SELECT 1", "file": "x.sql"}]), "queries/0"),
        (_manifest([{"id": "a", "sql": "SELECT 1", "dialect": "klingon"}]), "unknown SQLGlot dialect"),
        ({**_manifest(), "extra": 1}, "Additional properties"),
        (_manifest([]), "should be non-empty|too short"),
    ],
)  # fmt: skip
def test_manifest_problems_are_all_reported(manifest, message):
    from lakebench_api.query_sets import QuerySetError, load_query_set

    with pytest.raises(QuerySetError, match=message):
        load_query_set(manifest)


def test_file_problems(tmp_path):
    from lakebench_api.query_sets import QuerySetError, load_query_set

    root = _folder(tmp_path)
    (root / "queries" / "top_stores.sql").unlink()
    (root / "overrides" / "trino").mkdir(parents=True)
    (root / "overrides" / "trino" / "nope.sql").write_text("SELECT 1")
    with pytest.raises(QuerySetError) as raised:
        load_query_set(str(root))
    text = "\n".join(raised.value.problems)
    assert "file queries/top_stores.sql is missing" in text and "no query with id 'nope'" in text
    with pytest.raises(QuerySetError, match="manifest.json is missing"):
        load_query_set({"queries/a.sql": "SELECT 1"})
    evil = io.BytesIO()
    with zipfile.ZipFile(evil, "w") as archive:
        archive.writestr("../manifest.json", "{}")
    with pytest.raises(QuerySetError, match="unsafe path"):
        load_query_set(evil.getvalue())


def test_validation_reports_every_query_problem_and_renders_per_engine():
    from lakebench_api import validate_query_set

    queries = [
        {"id": "ok", "sql": GOOD["top_stores"]},
        {"id": "bad_col", "sql": "SELECT ss_net_paidx FROM store_sales"},
        {"id": "bad_tab", "sql": "SELECT * FROM store_salez"},
        {"id": "dml", "sql": "DELETE FROM store_sales"},
        {"id": "two", "sql": "SELECT 1 FROM item; SELECT 2 FROM item"},
        {"id": "fq", "sql": "SELECT i_item_sk FROM hive.tpcds.item"},
        {"id": "syntax", "sql": "SELEC i_item_sk FROM item"},
        {"id": "cte", "sql": "WITH x AS (SELECT i_item_sk FROM item) SELECT * FROM x"},
    ]
    report = validate_query_set(_manifest(queries), engines=["e6data", "duckdb"])
    assert report["schema"] == "lakebench.query_set_validation/1" and report["valid"] is False
    by_id = {q["id"]: q for q in report["queries"]}
    assert by_id["ok"]["problems"] == [] and by_id["cte"]["problems"] == []
    assert "unknown columns" in by_id["bad_col"]["problems"][0]
    assert by_id["bad_tab"]["problems"] == ["unknown tables: store_salez"]
    assert "read-only" in by_id["dml"]["problems"][0] and "one statement" in by_id["two"]["problems"][0]
    assert "unqualified" in by_id["fq"]["problems"][0]
    assert by_id["syntax"]["problems"][0].startswith("parse:") and "\x1b" not in by_id["syntax"]["problems"][0]
    assert by_id["syntax"]["engines"]["e6data"] == {"status": "error", "error": "the query does not parse"}
    assert by_id["ok"]["engines"]["duckdb"]["status"] == "ok" and by_id["ok"]["engines"]["duckdb"]["override"] is False
    clean = validate_query_set(_manifest(), engines=["e6data", "snowflake", "trino"], catalog="c", schema="s")
    assert clean["valid"] is True
    trino = clean["queries"][1]["engines"]["trino"]["rendered_sql"]
    assert "QUALIFY" not in trino and "c.s.store_sales" in trino  # Trino has no QUALIFY: rewritten


def test_engine_pairs_and_catalog_rules_follow_the_runner():
    from lakebench_api import validate_query_set

    embedded = validate_query_set(_manifest(), engines=["duckdb"], catalog="c")
    assert embedded["valid"] is False and "takes no catalog" in embedded["problems"][0]
    dbo = {"schema": "lakebench.query_set/1", "benchmark_id": "dbolympics", "name": "d", "dialect": "postgres",
           "queries": [{"id": "x", "sql": "SELECT 1"}]}  # fmt: skip
    refused = validate_query_set(dbo, engines=["snowflake"])
    assert "does not run on snowflake" in refused["problems"][0]
    mismatch = validate_query_set(_manifest(), benchmark_id="tpch")
    assert "not tpch" in mismatch["problems"][0]


def test_overrides_are_used_verbatim_for_their_engine(tmp_path):
    from lakebench_api import load_query_set, validate_query_set

    root = _folder(tmp_path, overrides={("snowflake", "top_stores"): "SELECT COUNT(*) FROM store -- sf only"})
    assert load_query_set(str(root)).queries[0].overrides == {"snowflake": "SELECT COUNT(*) FROM store -- sf only"}
    report = validate_query_set(str(root), engines=["snowflake", "trino"])
    top = report["queries"][0]["engines"]
    assert top["snowflake"]["override"] is True and top["snowflake"]["applied_rules"] == ["override"]
    assert "COUNT(*)" in top["snowflake"]["rendered_sql"] and top["trino"]["override"] is False


def test_describe_queries_with_a_query_set():
    import lakebench_api as lb

    described = lb.describe_queries("tpcds", engine_id="trino", catalog="c", schema="s", query_set=_manifest())
    assert [q.query_id for q in described.queries] == ["top_stores", "latest_sale"]
    assert described.provenance["query_set"]["name"] == "acme" and described.query_fallback is False
    assert all(q.rendered_sql and q.source_sql in GOOD.values() for q in described.queries)
    with pytest.raises(lb.queries.QueryError, match="not tpch"):
        lb.describe_queries("tpch", query_set=_manifest())


def test_running_a_query_set_on_duckdb(tmp_path):
    pytest.importorskip("duckdb")
    pytest.importorskip("deltalake")
    import pyarrow as pa
    import pyarrow.parquet as pq

    from lakebench.loaders import load_dataset
    from lakebench_api.runner import run_job

    region = pa.table({"r_regionkey": pa.array(range(5), pa.int32()), "r_name": pa.array(list("abcde")),
                       "r_comment": pa.array(["c"] * 5)})  # fmt: skip
    nation = pa.table({"n_nationkey": pa.array(range(25), pa.int32()), "n_name": pa.array(["n"] * 25),
                       "n_regionkey": pa.array([i % 5 for i in range(25)], pa.int32()), "n_comment": pa.array(["c"] * 25)})  # fmt: skip
    for name, table in (("region", region), ("nation", nation)):
        (tmp_path / "raw" / name).mkdir(parents=True)
        pq.write_table(table, tmp_path / "raw" / name / "p.parquet")
    load_dataset("tpch", str(tmp_path / "raw"), str(tmp_path / "delta"), tables=["region", "nation"])
    manifest = {"schema": "lakebench.query_set/1", "benchmark_id": "tpch", "name": "pov", "dialect": "spark",
                "queries": [{"id": "per_region", "sql": "SELECT r_name, COUNT(*) AS n FROM nation JOIN region "
                             "ON n_regionkey = r_regionkey GROUP BY r_name"},
                            {"id": "last", "sql": "SELECT r_name FROM region QUALIFY ROW_NUMBER() OVER (ORDER BY r_regionkey DESC) = 1"}]}  # fmt: skip
    result = run_job({"schema": "lakebench.job/1",
                      "engine": {"id": "duckdb", "config": {"schema_or_working_directory_uri": str(tmp_path / "delta")}},
                      "workload": {"query_set": {"manifest": manifest}}, "plan": {"repetitions": 2}})  # fmt: skip
    assert result["outcome"] == "completed"
    assert result["workload"]["query_set"]["name"] == "pov"
    rows = {(a["query_id"], a["repetition"]): a["row_count"] for a in result["run"]["attempts"]}
    assert rows == {("per_region", 1): 5, ("last", 1): 1, ("per_region", 2): 5, ("last", 2): 1}
    hashes = {a["query_id"]: a["source_sql_hash"] for a in result["run"]["attempts"]}
    import hashlib

    assert hashes["last"] == hashlib.sha256(manifest["queries"][1]["sql"].encode()).hexdigest()


def test_invalid_query_set_jobs_fail_before_connecting():
    from lakebench_api.runner import JobError, run_job

    job = {"schema": "lakebench.job/1", "engine": {"id": "snowflake", "config": {}},
           "workload": {"query_set": {"manifest": _manifest([{"id": "bad", "sql": "SELEC 1"}])}}}  # fmt: skip
    with pytest.raises(JobError, match="is invalid"):
        run_job(job)
    with pytest.raises(JobError, match="exactly one of 'manifest'"):
        run_job({**job, "workload": {"query_set": {}}})


def test_cli_format_and_validate(tmp_path):
    root = _folder(tmp_path)
    run = lambda *args: subprocess.run(
        [sys.executable, "-m", "lakebench_api", *args], capture_output=True, text=True, timeout=300
    )  # noqa: E731
    fmt = run("describe", "query-set-format")
    assert (
        fmt.returncode == 0
        and json.loads(fmt.stdout)["manifest_schema"]["properties"]["schema"]["const"] == "lakebench.query_set/1"
    )
    ok = run("validate-query-set", str(root), "--engine", "trino")
    assert ok.returncode == 0 and json.loads(ok.stdout)["valid"] is True
    (root / "queries" / "top_stores.sql").write_text("SELECT nope FROM store_sales")
    bad = run("validate-query-set", str(root))
    assert bad.returncode == 1 and json.loads(bad.stdout)["valid"] is False
    assert run("validate-query-set", str(tmp_path / "missing")).returncode == 4
    described = run(
        "describe",
        "queries",
        "--benchmark",
        "tpcds",
        "--query-set",
        str(_folder(tmp_path / "again")),
        "--engine",
        "duckdb",
    )
    assert described.returncode == 0 and json.loads(described.stdout)["provenance"]["query_set"]["name"] == "acme"


# --- review follow-ups ---------------------------------------------------------------


def test_overrides_are_sent_exactly_as_written_even_if_sqlglot_cannot_parse_them():
    from lakebench_api import validate_query_set

    odd = "SELECT DATE_DIFF('day', d_date, d_date) FROM date_dim WITH NATIVE_ONLY_HINT"
    manifest = _manifest([{"id": "a", "sql": GOOD["top_stores"], "overrides": {"e6data": odd}}])
    report = validate_query_set(manifest, engines=["e6data", "trino"])
    engines = report["queries"][0]["engines"]
    assert engines["e6data"] == {"status": "ok", "dialect": "spark", "rendered_sql": odd,
                                 "applied_rules": ["override"], "override": True}  # fmt: skip
    assert engines["trino"]["override"] is False and report["valid"] is True


def test_tables_to_register_follow_the_sql_that_runs():
    from lakebench_api.query_sets import load_query_set, tables_to_register

    qs = load_query_set(
        _manifest([{"id": "a", "sql": "WITH item AS (SELECT * FROM item WHERE i_item_sk > 1) SELECT * FROM item"}])
    )
    assert tables_to_register(qs, {"a": qs.queries[0].sql}, "duckdb") == ["item"]
    # An override reading another table: the rendered (override) SQL decides.
    assert tables_to_register(qs, {"a": "SELECT * FROM store"}, "duckdb") == ["store"]
    # Unparseable SQL that will run: register every benchmark table rather than miss one.
    everything = tables_to_register(qs, {"a": "SELECT ??? FROM"}, "duckdb")
    assert "store_sales" in everything and len(everything) == 24


def test_runs_reject_what_validation_rejects():
    from lakebench_api.runner import JobError, run_job

    job = {"schema": "lakebench.job/1", "engine": {"id": "duckdb", "config": {"schema_or_working_directory_uri": "/x"}},
           "workload": {"query_set": {"manifest": _manifest([{"id": "a", "sql": "SELECT i_item_sk FROM hive.other.item"}])}}}  # fmt: skip
    with pytest.raises(JobError, match="unqualified"):
        run_job(job)
    job["engine"]["id"] = "nope"
    job["workload"]["query_set"]["manifest"] = _manifest()
    with pytest.raises(JobError, match="nope"):
        run_job(job)


def test_missing_engine_sdk_names_the_extra(monkeypatch):
    import lakebench_api.registry as registry
    from lakebench.engines.base import MissingDependenciesError
    from lakebench_api.query_sets import _engine_classes

    monkeypatch.setattr(registry, "module_available", lambda name: False)
    with pytest.raises(MissingDependenciesError, match="pip install lakebench"):
        _engine_classes(["trino"], require_dependencies=True)
    assert _engine_classes(["trino"])["trino"][1].__name__ == "Trino"  # validation needs no SDK


def test_unreadable_sources_are_reported_not_raised(tmp_path):
    from lakebench_api import validate_query_set
    from lakebench_api.query_sets import QuerySetError, load_query_set

    report = validate_query_set(b"not a zip at all")
    assert report["valid"] is False and "cannot read the query set" in report["problems"][0]
    root = _folder(tmp_path)
    (root / "queries" / "dangling.sql").symlink_to(tmp_path / "does-not-exist")
    with pytest.raises(QuerySetError, match="cannot read the query set"):
        load_query_set(str(root))


def test_manifest_checks_need_jsonschema(monkeypatch):
    from lakebench_api.query_sets import QuerySetError, load_query_set

    monkeypatch.setitem(sys.modules, "jsonschema", None)
    with pytest.raises(QuerySetError, match="needs jsonschema"):
        load_query_set(_manifest())


def test_file_paths_are_normalized_and_kept_inside_the_set(tmp_path):
    from lakebench_api.query_sets import QuerySetError, load_query_set

    root = _folder(tmp_path)
    manifest = json.loads((root / "manifest.json").read_text())
    manifest["queries"][0]["file"] = "queries/./top_stores.sql"
    (root / "manifest.json").write_text(json.dumps(manifest))
    assert load_query_set(str(root)).queries[0].sql == GOOD["top_stores"]
    manifest["queries"][0]["file"] = "../acme/queries/top_stores.sql"
    (root / "manifest.json").write_text(json.dumps(manifest))
    with pytest.raises(QuerySetError, match="outside the query set"):
        load_query_set(str(root))


def test_describe_custom_star_empty_and_dbolympics_dialect():
    import lakebench_api as lb

    assert len(lb.describe_queries("tpcds", query_set=_manifest(), queries=["*"]).queries) == 2
    with pytest.raises(lb.queries.QueryError, match="none given"):
        lb.describe_queries("tpcds", query_set=_manifest(), queries=[])
    dbo = {"schema": "lakebench.query_set/1", "benchmark_id": "dbolympics", "name": "d", "dialect": "postgres",
           "queries": [{"id": "x", "sql": "SELECT 1"}]}  # fmt: skip
    assert lb.describe_queries("dbolympics", engine_id="e6data", query_set=dbo).dialect.startswith("e6data")
