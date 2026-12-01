"""Test-only helpers for the live ClickHouse integration tests.

Creates benchmark tables in ClickHouse from LakeBench's canonical DDL and loads a tiny
DuckDB-generated TPC-H dataset into them with clickhouse-connect. This is test setup,
not an engine load capability: `ClickHouse.SUPPORTS_LOAD` stays False.
"""

from __future__ import annotations

import datetime
import decimal
import importlib.resources
import math
import os
from typing import Dict, List, Optional, Sequence, Tuple
from urllib.parse import unquote, urlparse

CLICKHOUSE_URL_ENV = "LAKEBENCH_CLICKHOUSE_URL"
#: Pinned server image the live tests were qualified against (see docs/engines/clickhouse).
CLICKHOUSE_IMAGE = "clickhouse/clickhouse-server:26.8.52.10"


def connection_kwargs(url: Optional[str] = None) -> Dict[str, object]:
    """Parses `http(s)://user:password@host:port` into ClickHouse engine arguments."""
    parsed = urlparse(url or os.environ[CLICKHOUSE_URL_ENV])
    if parsed.scheme not in ("http", "https"):
        raise ValueError(f"{CLICKHOUSE_URL_ENV} must be an http:// or https:// URL")
    secure = parsed.scheme == "https"
    return {
        "host": parsed.hostname,
        "port": parsed.port or (8443 if secure else 8123),
        "secure": secure,
        "username": unquote(parsed.username or "default"),
        "password": unquote(parsed.password or ""),
    }


def _clickhouse_type(data_type) -> str:
    from sqlglot import exp

    kind = data_type.this
    params = [p.sql() for p in data_type.expressions]
    T = exp.DataType.Type
    if kind == T.BIGINT:
        return "Int64"
    if kind == T.INT:
        return "Int32"
    if kind == T.SMALLINT:
        return "Int16"
    if kind == T.TINYINT:
        return "Int8"
    if kind == T.DECIMAL:
        if len(params) != 2:
            raise ValueError(f"DECIMAL without explicit precision and scale: {data_type.sql()}")
        return f"Decimal({params[0]}, {params[1]})"
    if kind in (T.CHAR, T.VARCHAR, T.NCHAR, T.NVARCHAR, T.TEXT):
        # ClickHouse String has no length limit or padding; CHAR(n) values are generated
        # without trailing pad, so comparisons and lengths are unchanged.
        return "String"
    if kind == T.DATE:
        # Date32 covers 1900-2299 (TPC-DS date_dim starts in 1900; Date starts in 1970).
        return "Date32"
    if kind in (T.TIMESTAMP, T.DATETIME):
        return "DateTime64(6)"
    if kind == T.TIMESTAMPTZ:
        # Spark's TIMESTAMP (how the canonical DDL is read) is an instant.
        return "DateTime64(6, 'UTC')"
    if kind == T.DOUBLE:
        return "Float64"
    if kind == T.FLOAT:
        return "Float32"
    if kind == T.BOOLEAN:
        return "Bool"
    raise ValueError(f"No ClickHouse mapping for {data_type.sql()}")


def clickhouse_ddl(canonical_ddl: str, database: str) -> List[Tuple[str, str]]:
    """
    Converts canonical LakeBench DDL to ClickHouse MergeTree DDL, preserving types.

    NOT NULL columns map to the plain type; other columns to `Nullable(type)`.
    Returns `(table_name, create_statement)` pairs.
    """
    import sqlglot
    from sqlglot import exp

    tables = []
    for statement in sqlglot.parse(canonical_ddl, read="spark"):
        if statement is None or not isinstance(statement, exp.Create):
            continue
        schema = statement.this
        table = schema.this.name
        columns = []
        for column in schema.expressions:
            if not isinstance(column, exp.ColumnDef):
                continue
            ch_type = _clickhouse_type(column.args["kind"])
            not_null = any(isinstance(c.kind, exp.NotNullColumnConstraint) for c in column.constraints)
            columns.append(f"`{column.name}` {ch_type if not_null else f'Nullable({ch_type})'}")
        tables.append(
            (
                table,
                f"CREATE TABLE `{database}`.`{table}` (\n  "
                + ",\n  ".join(columns)
                + "\n) ENGINE = MergeTree ORDER BY tuple()",
            )
        )
    return tables


def canonical_ddl(benchmark: str, file_name: str) -> str:
    package = f"lakebench.benchmarks.{benchmark}.resources.ddl.canonical"
    with importlib.resources.path(package, file_name) as path:
        return path.read_text()


def create_database(client, database: str, ddl: str) -> List[str]:
    client.command(f"DROP DATABASE IF EXISTS `{database}` SYNC")
    client.command(f"CREATE DATABASE `{database}`")
    names = []
    for table, statement in clickhouse_ddl(ddl, database):
        client.command(statement)
        names.append(table)
    return names


def generate_tpch_duckdb(scale_factor: float = 0.01):
    """A DuckDB connection holding TPC-H tables from DuckDB's `tpch` extension (dbgen)."""
    import duckdb

    connection = duckdb.connect()
    connection.execute("INSTALL tpch")
    connection.execute("LOAD tpch")
    connection.execute(f"CALL dbgen(sf={scale_factor})")
    return connection


def _zero_null_slots(table):
    """
    Zeroes the value slots under NULLs in fixed-width columns, keeping the NULLs.

    DuckDB leaves arbitrary values under NULL slots. ClickHouse stores them under its
    null map and still evaluates them: dates fail the Date32 range check on insert and
    decimals raise DECIMAL_OVERFLOW in arithmetic, although the rows are NULL.
    """
    import pyarrow as pa
    import pyarrow.compute as pc

    columns = []
    for column in table.columns:
        kind = column.type
        fixed_width = pa.types.is_integer(kind) or pa.types.is_floating(kind) or pa.types.is_decimal(kind)
        if column.null_count and (fixed_width or pa.types.is_date32(kind)):
            zero = pa.scalar(decimal.Decimal(0) if pa.types.is_decimal(kind) else 0, kind)
            chunks = []
            for chunk in column.chunks:
                if chunk.offset:
                    chunk = pa.array(chunk.to_pylist(), type=kind)  # offset-0 buffers
                filled = pc.fill_null(chunk, zero)
                chunks.append(pa.Array.from_buffers(kind, len(chunk), [chunk.buffers()[0], filled.buffers()[1]]))
            column = pa.chunked_array(chunks, kind)
        columns.append(column)
    return pa.table(columns, schema=table.schema)


def load_from_duckdb(client, duck, database: str, tables: Sequence[str]) -> Dict[str, int]:
    """Copies each DuckDB table into the ClickHouse table of the same name (test setup only)."""
    counts = {}
    for table in tables:
        result = duck.execute(f"SELECT * FROM {table}")
        fetch = getattr(result, "to_arrow_table", None) or result.fetch_arrow_table
        arrow_table = _zero_null_slots(fetch())
        client.insert_arrow(table, arrow_table, database=database)
        counts[table] = arrow_table.num_rows
    return counts


# --- result comparison ------------------------------------------------------------------


def _normalize(value):
    if isinstance(value, datetime.datetime):
        return value.replace(tzinfo=None)
    return value


def compare_rows(actual: Sequence[Sequence], expected: Sequence[Sequence], float_rel_tol: float = 1e-9) -> str:
    """
    Compares ordered result rows. Returns "exact", "float_tolerance" (equal except for
    floating-point values within `float_rel_tol`), or a short description of the first
    difference.
    """
    if len(actual) != len(expected):
        return f"row count {len(actual)} != {len(expected)}"
    tolerance_used = False
    for index, (row_a, row_e) in enumerate(zip(actual, expected)):
        if len(row_a) != len(row_e):
            return f"row {index}: {len(row_a)} columns != {len(row_e)}"
        for column, (a, e) in enumerate(zip(row_a, row_e)):
            a, e = _normalize(a), _normalize(e)
            if a == e and type(a) is type(e):
                continue
            if a is None or e is None:
                return f"row {index} col {column}: {a!r} != {e!r}"
            if isinstance(a, float) or isinstance(e, float):
                if isinstance(a, (int, float, decimal.Decimal)) and isinstance(e, (int, float, decimal.Decimal)):
                    if math.isclose(float(a), float(e), rel_tol=float_rel_tol, abs_tol=1e-12):
                        tolerance_used = True
                        continue
                return f"row {index} col {column}: {a!r} != {e!r}"
            if a == e:
                # Same value, different exact type (e.g. int vs Decimal('3')).
                continue
            return f"row {index} col {column}: {a!r} != {e!r}"
    return "float_tolerance" if tolerance_used else "exact"


def clickbench_sample_table(path: str):
    """The committed 100-row ClickBench sample, with raw epoch/binary columns typed per the DDL."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    table = pq.read_table(path)
    columns = []
    for field, column in zip(table.schema, table.columns):
        if field.name == "EventTime":
            column = column.cast(pa.timestamp("s")).cast(pa.timestamp("us", tz="UTC"))
        elif field.name == "EventDate":
            column = column.cast(pa.date32())
        elif pa.types.is_binary(field.type):
            column = column.cast(pa.string())
        columns.append(column)
    return pa.table(columns, names=table.schema.names)
