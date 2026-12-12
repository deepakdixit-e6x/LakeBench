"""Declared engine capabilities must match what the session adapters report."""

import sys

import pytest

from tests.test_lakeserve_engine import server  # noqa: F401 - fake Spark Connect server fixture

pytestmark = pytest.mark.skipif(sys.version_info < (3, 10), reason="lakebench_api requires Python 3.10+")


def _session_info(engine_id, request):
    from tests.test_native_sessions import FakeDbsqlCursor, FakeE6Cursor, _dbsql_engine, _e6_engine

    if engine_id == "e6data":
        return _e6_engine(FakeE6Cursor()).open_session().session_info
    if engine_id == "databricks_sql_warehouse":
        return _dbsql_engine([FakeDbsqlCursor()]).open_session().session_info
    if engine_id in ("trino", "starburst_galaxy"):
        from lakebench.engines.trino import StarburstGalaxy, Trino
        from tests.test_trino_engine import _engine

        session = _engine(cls=Trino if engine_id == "trino" else StarburstGalaxy).open_session()
        info = session.session_info
        session.close()
        assert info.engine_id == engine_id  # each profile reports its own identity
        return info
    if engine_id == "lakeserve":
        from tests.test_lakeserve_engine import _engine as lakeserve_engine

        request.getfixturevalue("server")
        session = lakeserve_engine().open_session()
        session.close()
        return session.session_info
    if engine_id == "clickhouse":
        from tests.test_clickhouse_engine import FakeClient, _engine

        return _engine(FakeClient()).open_session().session_info
    if engine_id == "snowflake":
        from tests.test_snowflake_engine import _engine

        session = _engine().open_session()
        session.close()
        return session.session_info
    if engine_id == "datafusion":
        pytest.importorskip("datafusion")
        import tempfile

        from lakebench.engines.datafusion import DataFusion

        engine = DataFusion(tempfile.mkdtemp(), table_format="parquet")
        session = engine.open_session()
        session.close()
        return session.session_info
    duckdb = pytest.importorskip("duckdb")
    from lakebench.engines.duckdb import DuckDB

    engine = DuckDB.__new__(DuckDB)
    engine.duckdb = duckdb.connect()
    return engine.open_session().session_info


@pytest.mark.parametrize(
    "engine_id",
    [
        "e6data",
        "databricks_sql_warehouse",
        "duckdb",
        "datafusion",
        "clickhouse",
        "snowflake",
        "trino",
        "starburst_galaxy",
        "lakeserve",
    ],
)
def test_declared_capabilities_match_session_info(engine_id, request):
    from lakebench_api import describe_engines

    descriptor = next(d for d in describe_engines() if d.engine_id == engine_id)
    info = _session_info(engine_id, request)
    assert descriptor.capabilities.native_query_handle == info.native_query_handle
    assert descriptor.capabilities.cancellation == info.cancellation
    assert descriptor.flavor == info.engine_flavor
