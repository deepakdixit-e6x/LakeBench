"""Engine-neutral column type families used by the dataset schema checks.

Expected types come from canonical DDL (SQLGlot ``DataType``) or the dbOlympics
``schema.json`` type kinds; observed types come from Parquet footers (PyArrow) or
from an engine's ``information_schema`` (type text parsed with SQLGlot). All of them
are reduced to a `TypeInfo` so they can be compared without engine-specific rules.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping, Optional

INTEGER = "integer"
DECIMAL = "decimal"
FLOAT = "float"
STRING = "string"
BINARY = "binary"
DATE = "date"
TIMESTAMP = "timestamp"
BOOLEAN = "boolean"
ARRAY = "array"
UNKNOWN = "unknown"

#: Comparison outcomes for one column.
MATCH = "match"
COMPATIBLE = "compatible"
MISMATCH = "mismatch"
UNCHECKED = "unchecked"


@dataclass(frozen=True)
class TypeInfo:
    family: str
    display: str
    precision: Optional[int] = None
    scale: Optional[int] = None

    def to_dict(self) -> dict:
        data = {"family": self.family, "type": self.display}
        if self.family == DECIMAL:
            data["precision"] = self.precision
            data["scale"] = self.scale
        return data


_SQL_FAMILIES = {
    INTEGER: (
        "TINYINT",
        "UTINYINT",
        "SMALLINT",
        "USMALLINT",
        "INT",
        "UINT",
        "MEDIUMINT",
        "UMEDIUMINT",
        "BIGINT",
        "UBIGINT",
        "INT128",
        "UINT128",
        "INT256",
        "UINT256",
        "HUGEINT",
        "UHUGEINT",
    ),
    DECIMAL: ("DECIMAL", "NUMERIC", "BIGDECIMAL", "DECIMAL32", "DECIMAL64", "DECIMAL128", "DECIMAL256", "NUMBER"),
    FLOAT: ("FLOAT", "DOUBLE", "REAL", "DOUBLE_PRECISION"),
    STRING: (
        "CHAR",
        "NCHAR",
        "VARCHAR",
        "NVARCHAR",
        "TEXT",
        "STRING",
        "NAME",
        "BPCHAR",
        "UUID",
        "JSON",
        "JSONB",
        "LONGTEXT",
        "MEDIUMTEXT",
        "TINYTEXT",
        "FIXEDSTRING",
    ),
    BINARY: ("BINARY", "VARBINARY", "BLOB", "BYTEA", "LONGBLOB", "MEDIUMBLOB", "TINYBLOB"),
    DATE: ("DATE", "DATE32"),
    TIMESTAMP: (
        "TIMESTAMP",
        "TIMESTAMPNTZ",
        "TIMESTAMPTZ",
        "TIMESTAMPLTZ",
        "TIMESTAMP_S",
        "TIMESTAMP_MS",
        "TIMESTAMP_NS",
        "DATETIME",
        "DATETIME2",
        "DATETIME64",
    ),
    BOOLEAN: ("BOOLEAN", "BIT"),
    ARRAY: ("ARRAY", "LIST"),
}
_SQL_FAMILY_BY_NAME = {name: family for family, names in _SQL_FAMILIES.items() for name in names}


def from_sqlglot(data_type: Any) -> TypeInfo:
    """Type family of a SQLGlot ``exp.DataType``."""
    name = data_type.this.name if hasattr(data_type.this, "name") else str(data_type.this)
    display = data_type.sql()
    family = _SQL_FAMILY_BY_NAME.get(name.upper(), UNKNOWN)
    if family == DECIMAL:
        parameters = [int(p.name) for p in data_type.expressions if getattr(p, "name", "").isdigit()]
        precision = parameters[0] if parameters else None
        scale = parameters[1] if len(parameters) > 1 else (0 if parameters else None)
        return TypeInfo(DECIMAL, display, precision, scale)
    if name.upper() in ("NULLABLE", "LOWCARDINALITY") and data_type.expressions:
        # ClickHouse wrappers: Nullable(T), LowCardinality(T).
        inner = from_sqlglot(data_type.expressions[0])
        return TypeInfo(inner.family, display, inner.precision, inner.scale)
    return TypeInfo(family, display)


def from_sql_text(text: Optional[str], dialect: Optional[str] = None) -> TypeInfo:
    """Type family of type text reported by an engine (e.g. ``information_schema.columns.data_type``)."""
    if not text:
        return TypeInfo(UNKNOWN, str(text))
    from sqlglot import exp

    try:
        data_type = exp.DataType.build(text, dialect=dialect)
    except Exception:  # unparseable engine-specific type: leave the column unchecked
        return TypeInfo(UNKNOWN, text)
    info = from_sqlglot(data_type)
    return TypeInfo(info.family, text, info.precision, info.scale)


def from_arrow(arrow_type: Any) -> TypeInfo:
    """Type family of a PyArrow ``DataType`` (Parquet footer schema)."""
    import pyarrow as pa

    display = str(arrow_type)
    types = pa.types
    if types.is_dictionary(arrow_type):
        inner = from_arrow(arrow_type.value_type)
        return TypeInfo(inner.family, display, inner.precision, inner.scale)
    if types.is_integer(arrow_type):
        return TypeInfo(INTEGER, display)
    if types.is_decimal(arrow_type):
        return TypeInfo(DECIMAL, display, arrow_type.precision, arrow_type.scale)
    if types.is_floating(arrow_type):
        return TypeInfo(FLOAT, display)
    if types.is_string(arrow_type) or types.is_large_string(arrow_type) or _is_string_view(arrow_type):
        return TypeInfo(STRING, display)
    if types.is_binary(arrow_type) or types.is_large_binary(arrow_type) or types.is_fixed_size_binary(arrow_type):
        return TypeInfo(BINARY, display)
    if types.is_date(arrow_type):
        return TypeInfo(DATE, display)
    if types.is_timestamp(arrow_type):
        return TypeInfo(TIMESTAMP, display)
    if types.is_boolean(arrow_type):
        return TypeInfo(BOOLEAN, display)
    if types.is_list(arrow_type) or types.is_large_list(arrow_type) or types.is_fixed_size_list(arrow_type):
        return TypeInfo(ARRAY, display)
    return TypeInfo(UNKNOWN, display)


def _is_string_view(arrow_type: Any) -> bool:
    import pyarrow as pa

    check = getattr(pa.types, "is_string_view", None)
    return bool(check and check(arrow_type))


_DBOLYMPICS_FAMILIES = {
    "bigint": INTEGER,
    "integer": INTEGER,
    "smallint": INTEGER,
    "double": FLOAT,
    "boolean": BOOLEAN,
    "varchar": STRING,
    "uuid": STRING,
    "json": STRING,
    "date": DATE,
    "timestamp": TIMESTAMP,
    "decimal": DECIMAL,
    "array": ARRAY,
}


def from_dbolympics(kind: Mapping[str, Any]) -> TypeInfo:
    """Type family of a dbOlympics ``schema.json`` column type."""
    name = kind["name"]
    family = _DBOLYMPICS_FAMILIES.get(name, UNKNOWN)
    if name == "decimal":
        return TypeInfo(DECIMAL, f"decimal({kind['precision']},{kind['scale']})", kind["precision"], kind["scale"])
    if name == "array":
        return TypeInfo(ARRAY, f"array<{from_dbolympics(kind['element']).display}>")
    if name == "varchar" and kind.get("length"):
        return TypeInfo(family, f"varchar({kind['length']})")
    return TypeInfo(family, name)


def compare(expected: TypeInfo, observed: TypeInfo) -> str:
    """``match``, ``compatible`` (same logical values, different physical type), ``mismatch`` or ``unchecked``."""
    if UNKNOWN in (expected.family, observed.family):
        return UNCHECKED
    if expected.family == observed.family:
        if expected.family == DECIMAL:
            if expected.scale is not None and observed.scale is not None and expected.scale != observed.scale:
                return MISMATCH
            if expected.precision != observed.precision:
                return COMPATIBLE
        return MATCH
    # Engines without an integer type (e.g. Snowflake NUMBER(38,0)) store integers as
    # scale-0 decimals; the values are identical.
    families = {expected.family, observed.family}
    if families == {INTEGER, DECIMAL}:
        decimal = expected if expected.family == DECIMAL else observed
        if decimal.scale in (0, None):  # None: scale not reported (bare NUMBER)
            return COMPATIBLE
    return MISMATCH
