"""Dataset completeness/schema/row-count checks and engine-visible inspection (task 6.3, LB-DATA-03/06/07)."""

import hashlib
import os

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from lakebench.dataset import (
    COMPLETENESS,
    DBOLYMPICS_PERIODS,
    ERROR,
    FAILED,
    NOT_APPLICABLE,
    PASSED,
    ROW_COUNT,
    SCHEMA,
    CheckResult,
    DatasetManifest,
    build_manifest,
    check_completeness,
    check_dataset_files,
    check_row_counts,
    check_schema,
    describe_checks,
    expected_row_counts,
    inspect_engine_tables,
    verify_manifest,
)
from lakebench.dataset._resources import read_resource
from lakebench.utils.schema_utils import schema_to_pyarrow, table_schemas_from_ddl

# TPC-H at SF0.001: supplier 10, customer 150, part 200, partsupp 800, orders 1500.
SCALE = 0.001
ROWS = {
    "customer": 150,
    "lineitem": 6000,
    "nation": 25,
    "orders": 1500,
    "part": 200,
    "partsupp": 800,
    "region": 5,
    "supplier": 10,
}


def _tpch_arrow_schemas():
    ddl = read_resource("lakebench.benchmarks.tpch.resources.ddl.canonical", "ddl_v3.0.1.sql").decode("utf-8")
    return {table: schema_to_pyarrow(columns) for table, columns in table_schemas_from_ddl(ddl).items()}


def _write_table(folder, schema, rows, name="part-0.parquet"):
    folder.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_arrays([pa.nulls(rows, f.type) for f in schema], schema=schema), str(folder / name))


@pytest.fixture
def tpch_root(tmp_path):
    root = tmp_path / "tpch_sf1000"  # a misleading name: the scale must never be inferred from it
    for table, schema in _tpch_arrow_schemas().items():
        _write_table(root / table, schema, ROWS[table])
    return root


def _snapshot(root):
    state = {}
    for directory, _, files in os.walk(root):
        state[directory] = None
        for name in files:
            path = os.path.join(directory, name)
            with open(path, "rb") as handle:
                state[path] = (os.path.getmtime(path), hashlib.sha256(handle.read()).hexdigest())
    return state


def _statuses(result: CheckResult):
    return {table.table: table.status for table in result.tables}


# file checks ------------------------------------------------------------------------------


def test_complete_tpch_dataset_passes_every_level_and_reports_undefined_counts(tpch_root):
    before = _snapshot(tpch_root)
    completeness, schema, row_count = check_dataset_files("tpch", str(tpch_root), SCALE)
    assert _snapshot(tpch_root) == before  # checks write nothing

    assert (completeness.level, completeness.source, completeness.status) == (COMPLETENESS, "files", PASSED)
    assert (schema.level, schema.status) == (SCHEMA, PASSED)
    assert (row_count.level, row_count.status) == (ROW_COUNT, PASSED)
    assert set(_statuses(completeness).values()) == {PASSED}
    # lineitem has no exact count in TPC-H: not applicable, with the observed count kept.
    assert _statuses(row_count)["lineitem"] == NOT_APPLICABLE
    assert row_count.table("lineitem").details["observed"] == 6000
    assert row_count.table("supplier").details == {"files": 1, "observed": 10, "expected": 10}
    assert row_count.details["scale"] == SCALE and row_count.details["scale_source"] == "caller"
    assert row_count.summary == {PASSED: 7, FAILED: 0, NOT_APPLICABLE: 1, ERROR: 0}


def test_scale_is_never_inferred_from_names(tpch_root):
    row_count = check_row_counts("tpch", str(tpch_root), None)
    assert _statuses(row_count)["supplier"] == NOT_APPLICABLE
    assert _statuses(row_count)["region"] == PASSED  # fixed count, independent of scale
    assert row_count.details["scale"] is None


def test_missing_table_is_reported_per_table(tpch_root):
    import shutil

    shutil.rmtree(tpch_root / "region")
    completeness, schema, row_count = check_dataset_files("tpch", str(tpch_root), SCALE)
    for result in (completeness, schema, row_count):
        assert result.status == FAILED
        assert _statuses(result)["region"] == FAILED
        assert _statuses(result)["nation"] in (PASSED, NOT_APPLICABLE)
    assert completeness.table("region").details["reason"] == "table folder is missing"
    assert completeness.summary[PASSED] == 7


def test_wrong_column_type_fails_schema_only(tpch_root):
    schema = _tpch_arrow_schemas()["nation"]
    wrong = pa.schema([pa.field(f.name, pa.int64()) if f.name == "n_name" else f for f in schema])
    _write_table(tpch_root / "nation", wrong, 25)

    assert check_completeness("tpch", str(tpch_root)).status == PASSED
    result = check_schema("tpch", str(tpch_root))
    assert (result.level, result.status) == (SCHEMA, FAILED)
    assert _statuses(result)["nation"] == FAILED and _statuses(result)["region"] == PASSED
    (mismatch,) = result.table("nation").details["type_mismatches"]
    assert mismatch["column"] == "n_name" and mismatch["observed"] == "int64"
    assert check_row_counts("tpch", str(tpch_root), SCALE).status == PASSED


def test_missing_and_extra_columns_and_disagreeing_files_fail_schema(tpch_root):
    schema = _tpch_arrow_schemas()["region"]
    _write_table(tpch_root / "region", pa.schema(list(schema)[:-1] + [pa.field("extra", pa.int32())]), 5)
    result = check_schema("tpch", str(tpch_root), tables=["region"])
    details = result.table("region").details
    assert details["missing_columns"] == ["r_comment"] and details["extra_columns"] == ["extra"]

    _write_table(tpch_root / "region", schema, 5)
    _write_table(tpch_root / "region", pa.schema([pa.field("x", pa.int32())]), 1, name="part-1.parquet")
    details = check_schema("tpch", str(tpch_root), tables=["region"]).table("region").details
    assert details["inconsistent_files"] == ["part-1.parquet"]


def test_compatible_physical_types_pass_with_a_note(tpch_root):
    schema = _tpch_arrow_schemas()["region"]
    widened = pa.schema([pa.field(f.name, pa.int64()) if f.name == "r_regionkey" else f for f in schema])
    _write_table(tpch_root / "region", widened, 5)
    assert check_schema("tpch", str(tpch_root), tables=["region"]).status == PASSED


def test_row_count_mismatch_fails_row_count_only(tpch_root):
    _write_table(tpch_root / "supplier", _tpch_arrow_schemas()["supplier"], 11)
    result = check_row_counts("tpch", str(tpch_root), SCALE)
    assert (result.level, result.status) == (ROW_COUNT, FAILED)
    assert result.table("supplier").details["expected"] == 10
    assert result.table("supplier").details["observed"] == 11
    assert check_schema("tpch", str(tpch_root)).status == PASSED


def test_subset_scope_and_unknown_tables(tpch_root):
    result = check_completeness("tpch", str(tpch_root), tables=["region", "nation"])
    assert result.details["scope"] == "subset" and len(result.tables) == 2
    with pytest.raises(ValueError, match="Unknown tpch tables"):
        check_completeness("tpch", str(tpch_root), tables=["regions"])


def test_unreachable_remote_locations_report_errors_not_passes():
    # Nothing listens on port 9: the store cannot be read, so nothing is passed or failed.
    unreachable = {"aws_endpoint_url": "http://127.0.0.1:9", "aws_allow_http": "true", "aws_region": "us-east-1",
                   "aws_access_key_id": "k", "aws_secret_access_key": "s"}  # fmt: skip
    result = check_completeness("tpch", "s3://bucket/tpch", tables=["region"], storage_options=unreachable)
    assert result.status == ERROR and set(_statuses(result).values()) == {ERROR}


def test_tables_without_any_location_are_errors():
    result = check_completeness("tpch", None, tables=["region"])
    assert result.status == ERROR and result.table("region").details["reason"] == "no location is known for this table"


def test_native_files_are_counted_by_lines_and_schema_is_not_applicable(tmp_path):
    root = tmp_path / "native"
    (root / "region").mkdir(parents=True)
    (root / "region" / "region.tbl").write_text("".join(f"{i}|R{i}|c|\n" for i in range(5)))
    (root / "nation").mkdir()
    (root / "nation" / "nation.tbl.1").write_text("".join(f"{i}|N|0|c|\n" for i in range(20)))
    (root / "nation" / "nation.tbl.2").write_text("".join(f"{i}|N|0|c|\n" for i in range(5)))
    tables = ["region", "nation"]
    assert check_completeness("tpch", str(root), format="native", tables=tables).status == PASSED
    assert check_schema("tpch", str(root), format="native", tables=tables).status == NOT_APPLICABLE
    assert check_row_counts("tpch", str(root), None, format="native", tables=tables).status == PASSED


def test_known_row_counts():
    assert expected_row_counts("tpch", 1)["orders"] == 1500000 and expected_row_counts("tpch", 1)["lineitem"] is None
    assert expected_row_counts("tpch", 0.0001)["supplier"] == 1
    tpcds = expected_row_counts("tpcds", 1)
    assert tpcds["date_dim"] == 73049 and tpcds["store_sales"] is None and tpcds["inventory"] == 11745000
    assert expected_row_counts("tpcds", 2)["item"] is None  # between defined scales: undefined
    assert expected_row_counts("clickbench", None) == {"hits": 99997497}
    assert expected_row_counts("dbolympics", 1)["user_statuses"] == 4


# dbOlympics ------------------------------------------------------------------------------


def _write_dbolympics(root, table, rows=None, periods=DBOLYMPICS_PERIODS):
    from lakebench.datagen import dbolympics as datagen

    spec = next(t for t in datagen.source_schema()["tables"] if t["name"] == table)
    schema = pa.schema([pa.field(c["name"], datagen._arrow_type(c["type"])) for c in spec["columns"]])
    for index, period in enumerate(periods):
        data = (rows or []) if index == 0 else []
        (root / table).mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist(data, schema=schema), str(root / table / f"{period}.parquet"))


def test_dbolympics_periods_must_be_present_exactly_once(tmp_path):
    tables = ["user_statuses", "webhooks"]
    lookup = [{"code": c, "sort_order": i} for i, c in enumerate(["active", "invited", "suspended", "deactivated"], 1)]
    _write_dbolympics(tmp_path, "user_statuses", lookup)
    _write_dbolympics(tmp_path, "webhooks")
    completeness, schema, row_count = check_dataset_files("dbolympics", str(tmp_path), 1, tables=tables)
    assert (completeness.status, schema.status, row_count.status) == (PASSED, PASSED, PASSED)
    assert completeness.table("webhooks").details["periods"] == list(DBOLYMPICS_PERIODS)
    assert row_count.table("user_statuses").details["expected"] == 4  # static lookup rows
    assert _statuses(row_count)["webhooks"] == NOT_APPLICABLE

    os.remove(tmp_path / "webhooks" / "2025-Q3.parquet")
    result = check_completeness("dbolympics", str(tmp_path), tables=tables)
    assert result.status == FAILED and _statuses(result) == {"user_statuses": PASSED, "webhooks": FAILED}
    assert result.table("webhooks").details["missing_periods"] == ["2025-Q3"]

    _write_dbolympics(tmp_path, "webhooks")
    pq.write_table(
        pq.read_table(str(tmp_path / "webhooks" / "2025-Q1.parquet")), str(tmp_path / "webhooks" / "dup.parquet")
    )
    result = check_completeness("dbolympics", str(tmp_path), tables=tables)
    assert result.table("webhooks").details["unexpected_files"] == ["dup.parquet"]


# manifests ---------------------------------------------------------------------------------


def test_verification_attaches_to_a_manifest_without_changing_its_identity(tpch_root):
    manifest = build_manifest("tpch", str(tpch_root), generation_scale=SCALE)
    verified = verify_manifest(manifest)
    assert verified.manifest_id == manifest.manifest_id
    assert [(r.check, r.level, r.status) for r in verified.verification] == [
        ("files.completeness", COMPLETENESS, PASSED),
        ("files.schema", SCHEMA, PASSED),
        ("files.row_count", ROW_COUNT, PASSED),
    ]
    assert DatasetManifest.from_json(verified.to_json()) == verified


def test_describe_checks_lists_levels():
    description = describe_checks()
    assert description["levels"] == ["completeness", "schema", "row_count", "content"]
    assert {check["check"] for check in description["checks"]} >= {"files.schema", "engine.row_count"}


# engine-visible inspection ------------------------------------------------------------------


class FakeHandle:
    native_id = None

    def __init__(self, rows):
        self._rows = rows
        self.closed = False

    def batches(self):
        if isinstance(self._rows, Exception):
            raise self._rows
        yield self._rows

    def cancel(self):
        raise AssertionError("not cancelled")

    def engine_timings(self):
        return {}

    def close(self):
        self.closed = True


class FakeSession:
    """Answers information_schema and count(*) queries from in-memory tables."""

    session_info = None

    def __init__(self, tables, counts):
        # {table: [(column, data_type) or (column, data_type, precision, scale, length)]}
        self.tables = tables
        self.counts = counts
        self.schemas = ["tpch_sf1000"]
        self.sql = []
        self.kinds = []
        #: Substrings of information_schema queries this fake rejects (to emulate engines).
        self.reject = []

    def submit(self, sql, *, kind="query", tag=None, deadline=None):
        self.sql.append(sql)
        self.kinds.append(kind)
        if "information_schema" in sql:
            if any(fragment in sql for fragment in self.reject):
                return FakeHandle(RuntimeError("unsupported information_schema query"))
            extended = "numeric_precision" in sql
            rows = [
                (schema, t) + (tuple(c) + (None,) * (5 - len(c)) if extended else tuple(c[:2]))
                for schema in self.schemas
                for t, columns in self.tables.items()
                if f"'{t}'" in sql
                for c in columns
            ]
            return FakeHandle(rows)
        table = sql.rsplit(" ", 1)[-1].split(".")[-1]
        if table not in self.counts:
            return FakeHandle(RuntimeError(f"Table {table} does not exist"))
        return FakeHandle([(self.counts[table],)])

    def close(self):
        pass


def _engine_tpch():
    columns = {
        "region": [("r_regionkey", "INTEGER"), ("r_name", "VARCHAR"), ("r_comment", "VARCHAR")],
        "nation": [
            ("n_nationkey", "INTEGER"),
            ("n_name", "VARCHAR"),
            ("n_regionkey", "INTEGER"),
            ("n_comment", "VARCHAR"),
        ],
        "supplier": [
            ("s_suppkey", "BIGINT"),
            ("s_name", "VARCHAR"),
            ("s_address", "VARCHAR"),
            ("s_nationkey", "INTEGER"),
            ("s_phone", "VARCHAR"),
            ("s_acctbal", "DECIMAL(15,2)"),
            ("s_comment", "VARCHAR"),
        ],
    }
    return FakeSession(columns, {"region": 5, "nation": 25, "supplier": 10})


def test_engine_inspection_passes_and_only_reads():
    session = _engine_tpch()
    results = inspect_engine_tables(
        session, "tpch", scale=SCALE, schema="tpch_sf1000", tables=["region", "nation", "supplier"], dialect="duckdb"
    )
    assert [(r.check, r.level, r.source, r.status) for r in results] == [
        ("engine.completeness", COMPLETENESS, "engine", PASSED),
        ("engine.schema", SCHEMA, "engine", PASSED),
        ("engine.row_count", ROW_COUNT, "engine", PASSED),
    ]
    assert all(sql.startswith("SELECT ") for sql in session.sql) and set(session.kinds) == {"query"}
    assert "lower(table_schema) = 'tpch_sf1000'" in session.sql[0]
    assert session.sql[1] == "SELECT count(*) FROM tpch_sf1000.region"
    # The schema name says SF1000; the counts are compared at the stated SF0.001.
    assert results[2].details["scale"] == SCALE


def test_engine_inspection_reports_missing_table_type_mismatch_and_count_mismatch():
    session = _engine_tpch()
    del session.tables["region"], session.counts["region"]
    session.tables["nation"][1] = ("n_name", "INTEGER")
    session.counts["supplier"] = 9
    completeness, schema, row_count = inspect_engine_tables(
        session, "tpch", scale=SCALE, tables=["region", "nation", "supplier"]
    )
    assert _statuses(completeness) == {"region": FAILED, "nation": PASSED, "supplier": PASSED}
    assert _statuses(schema) == {"region": FAILED, "nation": FAILED, "supplier": PASSED}
    assert schema.table("nation").details["type_mismatches"][0]["column"] == "n_name"
    assert _statuses(row_count) == {"region": FAILED, "nation": PASSED, "supplier": FAILED}
    assert row_count.table("supplier").details["expected"] == 10


def test_engine_inspection_without_scale_reports_observed_counts_as_not_applicable():
    (_, _, row_count) = inspect_engine_tables(_engine_tpch(), "tpch", tables=["region", "supplier"])
    assert _statuses(row_count) == {"region": PASSED, "supplier": NOT_APPLICABLE}
    assert row_count.table("supplier").details["observed"] == 10


def test_engine_inspection_errors_when_the_session_cannot_return_rows():
    from lakebench.execution import LegacySessionAdapter

    class LegacyEngine:
        def execute_sql_query(self, sql, context_decorator=None):
            return {}

    engine = LegacyEngine()
    engine.calls = []
    engine.execute_sql_query = lambda sql, context_decorator=None: engine.calls.append(sql) or {}
    for target in (LegacySessionAdapter(engine), engine):
        results = inspect_engine_tables(target, "tpch", tables=["region"])
        assert [r.status for r in results] == [ERROR, ERROR, ERROR]
        assert "no streaming session" in results[1].table("region").details["reason"]
    assert engine.calls == []  # detected before anything was submitted


# DuckDB end to end (skipped when DuckDB is not installed) -------------------------------------


def test_duckdb_generated_tpch_passes_file_and_engine_checks(tmp_path):
    duckdb = pytest.importorskip("duckdb")
    from lakebench.engines.duckdb import DuckDB

    root = tmp_path / "tpch"
    connection = duckdb.connect()
    connection.execute("CALL dbgen(sf=0.01)")
    for (table,) in connection.execute("SHOW TABLES").fetchall():
        (root / table).mkdir(parents=True)
        connection.execute(f"COPY {table} TO '{root / table / 'data.parquet'}' (FORMAT 'parquet')")
        connection.execute(f"DROP TABLE {table}")
    before = _snapshot(root)
    results = check_dataset_files("tpch", str(root), 0.01)
    assert [r.status for r in results] == [PASSED, PASSED, PASSED], [r.to_dict() for r in results if r.status != PASSED]
    assert _snapshot(root) == before

    for table in ("region", "nation", "supplier"):
        connection.execute(f"CREATE VIEW {table} AS SELECT * FROM read_parquet('{root / table / '*.parquet'}')")
    engine = DuckDB.__new__(DuckDB)
    engine.duckdb = connection
    catalog_before = connection.execute("SELECT table_name, table_type FROM information_schema.tables").fetchall()
    session = engine.open_session()
    try:
        results = inspect_engine_tables(
            session, "tpch", scale=0.01, schema="main", tables=["region", "nation", "supplier"], dialect="duckdb"
        )
    finally:
        session.close()
    assert [r.status for r in results] == [PASSED, PASSED, PASSED], [r.to_dict() for r in results]
    session = engine.open_session()
    try:
        # DuckDB has no memory.information_schema: the unqualified view is read instead.
        results = inspect_engine_tables(
            session, "tpch", scale=0.01, catalog="memory", schema="main", tables=["supplier"], dialect="duckdb"
        )
    finally:
        session.close()
    assert [r.status for r in results] == [PASSED, PASSED, PASSED], [r.to_dict() for r in results]
    assert (
        connection.execute("SELECT table_name, table_type FROM information_schema.tables").fetchall() == catalog_before
    )


def test_engine_inspection_flags_a_table_name_found_in_several_schemas():
    session = _engine_tpch()
    session.schemas = ["a", "b"]
    results = inspect_engine_tables(session, "tpch", tables=["region"])
    # Every level is ambiguous, including the unqualified count(*) that happened to answer.
    for result in results:
        assert result.status == ERROR and "several schemas" in result.table("region").details["reason"]
    assert results[2].table("region").details["observed"] == 5


def test_engine_inspection_reads_snowflake_number_precision_and_scale():
    session = FakeSession(
        {
            "supplier": [
                ("s_suppkey", "NUMBER", 38, 0, None),
                ("s_name", "TEXT", None, None, 25),
                ("s_address", "TEXT", None, None, 40),
                ("s_nationkey", "NUMBER", 38, 0, None),
                ("s_phone", "TEXT", None, None, 15),
                ("s_acctbal", "NUMBER", 15, 2, None),
                ("s_comment", "TEXT", None, None, 101),
            ]
        },
        {"supplier": 10},
    )
    _, schema, _ = inspect_engine_tables(session, "tpch", tables=["supplier"], dialect="snowflake")
    assert schema.status == PASSED, schema.to_dict()
    assert "numeric_precision, numeric_scale" in session.sql[0]
    compatible = {entry["column"]: entry["observed"] for entry in schema.table("supplier").details["compatible_types"]}
    assert compatible["s_suppkey"] == "NUMBER(38,0)"  # integer stored as a scale-0 decimal

    session.tables["supplier"][5] = ("s_acctbal", "NUMBER", 15, 4, None)
    _, schema, _ = inspect_engine_tables(session, "tpch", tables=["supplier"], dialect="snowflake")
    assert schema.table("supplier").details["type_mismatches"][0]["column"] == "s_acctbal"


def test_bare_decimal_without_precision_columns_is_not_a_mismatch():
    session = FakeSession({"region": [("r_regionkey", "NUMBER"), ("r_name", "TEXT"), ("r_comment", "TEXT")]}, {})
    session.reject = ["numeric_precision"]  # like Trino: no numeric columns
    _, schema = inspect_engine_tables(session, "tpch", tables=["region"], dialect="snowflake", row_counts=False)
    assert schema.status == PASSED
    assert "numeric_precision" not in schema.details["sql"]
    assert schema.details["information_schema_fallbacks"]


def test_catalog_reads_the_catalogs_information_schema_and_falls_back():
    session = _engine_tpch()
    inspect_engine_tables(session, "tpch", catalog="My Lake", schema="tpch", tables=["region"], dialect="snowflake")
    assert 'FROM "My Lake".information_schema.columns' in session.sql[0]
    assert "lower(table_catalog) = 'my lake'" in session.sql[0]
    assert session.sql[-1] == 'SELECT count(*) FROM "My Lake".tpch.region'

    session = _engine_tpch()
    session.reject = ["Lake.information_schema"]  # e.g. DuckDB has one information_schema per session
    completeness, schema, _ = inspect_engine_tables(session, "tpch", catalog="Lake", tables=["region"])
    assert completeness.status == PASSED and schema.status == PASSED
    assert "FROM information_schema.columns" in schema.details["sql"]


def test_verify_manifest_defaults_to_the_manifests_tables(tpch_root):
    import shutil

    for table in list(ROWS):
        if table != "lineitem":
            shutil.rmtree(tpch_root / table)
    manifest = build_manifest("tpch", str(tpch_root), generation_scale=SCALE, tables=["lineitem"])
    verified = verify_manifest(manifest)
    assert [r.status for r in verified.verification] == [PASSED, PASSED, NOT_APPLICABLE]
    assert [t.table for t in verified.verification[0].tables] == ["lineitem"]


def test_checks_use_recorded_table_locations(tmp_path):
    from lakebench.datagen import ClickBenchDataGenerator

    target = tmp_path / "clickbench_download"  # not named "hits"
    target.mkdir()
    ddl = read_resource("lakebench.benchmarks.clickbench.resources.ddl.canonical", "ddl.sql").decode("utf-8")
    columns = table_schemas_from_ddl(ddl)["hits"]
    pq.write_table(pa.table({name: [1] for name, _ in columns}), str(target / "hits_0.parquet"))
    manifest = ClickBenchDataGenerator(str(target)).dataset_manifest()
    verified = verify_manifest(manifest)
    completeness, schema, row_count = verified.verification
    assert (completeness.status, schema.status) == (PASSED, PASSED)
    assert completeness.table("hits").details["location"] == str(target)
    assert row_count.table("hits").details["observed"] == 1 and row_count.status == FAILED


@pytest.mark.parametrize("benchmark_id", ["clickbench", "dbolympics"])
def test_native_format_without_a_native_layout_is_not_applicable(tmp_path, benchmark_id):
    results = check_dataset_files(
        benchmark_id, str(tmp_path), 1 if benchmark_id == "dbolympics" else None, format="native"
    )
    assert [r.status for r in results] == [NOT_APPLICABLE] * 3
    assert "no native file layout" in results[0].tables[0].details["reason"]


def test_clickbench_manifest_without_a_target_folder_raises_value_error():
    from lakebench.datagen import ClickBenchDataGenerator

    with pytest.raises(ValueError, match="target_mount_folder_uri"):
        ClickBenchDataGenerator().dataset_manifest()


@pytest.mark.parametrize(("rows", "status"), [(75, "passed"), (35, "passed"), (10, "failed")])
def test_tpcds_reason_accepts_either_generators_count(tmp_path, rows, status):
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    folder = tmp_path / "reason"
    folder.mkdir()
    pq.write_table(pa.table({"r_reason_sk": list(range(rows))}), folder / "reason.parquet")
    result = check_row_counts("tpcds", str(tmp_path), 1, tables=["reason"])
    table = result.table("reason")
    assert table.status == status
    assert table.details["expected"] == 75 and table.details["alternatives"] == [35]
