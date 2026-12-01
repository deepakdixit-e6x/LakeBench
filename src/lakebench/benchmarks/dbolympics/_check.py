"""Ordered, value-based reference checks following upstream bench/src/check.rs.

Exact integers stay exact; other numbers use upstream's atol=rtol=1e-4.
Python fractions avoid converting large reference integers/rationals to float.
"""

import csv
import hashlib
import io
import json
import re
import zipfile
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from fractions import Fraction
from functools import lru_cache

from ._resources import resource_bytes, source_manifest

_INT = re.compile(r"^[+-]?\d+$")
_NUMBER = re.compile(r"^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$")
_RATIONAL = re.compile(r"^([+-]?\d+)(?:/(\d+))?(?:\*2\^([+-]?\d+))?$")
_TIMESTAMP = re.compile(r"^(\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2}:\d{2})(?:\.(\d+))?([+-]\d{2}(?::?\d{2})?)?$")
TOLERANCE = Fraction(1, 10000)


def cell_text(value) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, datetime):
        return value.isoformat(sep=" ")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, (list, dict)):
        return json.dumps(value, default=str)
    if isinstance(value, bytes):
        return value.decode("utf-8")
    return str(value)


def _number(text):
    try:
        if _NUMBER.fullmatch(text):
            return Fraction(Decimal(text))
        match = _RATIONAL.fullmatch(text)
        if match and ("/" in text or "*2^" in text):
            return Fraction(int(match[1]), int(match[2] or 1)) * Fraction(2) ** int(match[3] or 0)
    except (InvalidOperation, ValueError, ZeroDivisionError):
        pass
    return None


def _json_equal(expected, actual):
    if isinstance(expected, bool) or isinstance(actual, bool):
        return type(expected) is type(actual) and expected == actual
    if isinstance(expected, int) and isinstance(actual, int):
        return expected == actual
    if isinstance(expected, (int, Decimal)) and isinstance(actual, (int, Decimal)):
        a, b = Fraction(expected), Fraction(actual)
        return abs(a - b) <= TOLERANCE + TOLERANCE * abs(a)
    if isinstance(expected, dict) and isinstance(actual, dict):
        return expected.keys() == actual.keys() and all(
            _json_equal(value, actual[key]) for key, value in expected.items()
        )
    if isinstance(expected, list) and isinstance(actual, list):
        return len(expected) == len(actual) and all(_json_equal(a, b) for a, b in zip(expected, actual))
    return type(expected) is type(actual) and expected == actual


def values_equal(expected: str, actual: str) -> bool:
    if expected == actual or (expected in ("", "NULL") and actual in ("", "NULL")):
        return True
    if expected.lower() in ("t", "true") and actual.lower() in ("t", "true"):
        return True
    if expected.lower() in ("f", "false") and actual.lower() in ("f", "false"):
        return True
    if _INT.fullmatch(expected) and _INT.fullmatch(actual):
        return int(expected) == int(actual)
    a, b = _number(expected), _number(actual)
    if a is not None and b is not None:
        return abs(a - b) <= TOLERANCE + TOLERANCE * abs(a)
    a, b = _TIMESTAMP.fullmatch(expected), _TIMESTAMP.fullmatch(actual)
    if a and b:
        return (a[1], a[2], (a[3] or "").rstrip("0"), a[4]) == (b[1], b[2], (b[3] or "").rstrip("0"), b[4])
    if expected.lstrip().startswith(("{", "[")) and actual.lstrip().startswith(("{", "[")):
        try:
            return _json_equal(json.loads(expected, parse_float=Decimal), json.loads(actual, parse_float=Decimal))
        except (ValueError, InvalidOperation):
            pass
    return False


def parse_csv(text: str) -> list:
    # Upstream treats a blank CSV line as one empty/NULL field.
    return [row or [""] for row in csv.reader(io.StringIO(text, newline=""))]


def compare_rows(expected, actual, limit: int = 5) -> list:
    differences = []
    if len(expected) != len(actual):
        differences.append(f"row count {len(expected)} vs {len(actual)}")
    for index, (left, right) in enumerate(zip(expected, actual), 1):
        if len(differences) >= limit:
            break
        if len(left) != len(right):
            differences.append(f"row {index}: {len(left)} vs {len(right)} columns")
            continue
        bad = [
            f"col {column}: {a!r} vs {cell_text(b)!r}"
            for column, (a, b) in enumerate(zip(left, right), 1)
            if not values_equal(a, cell_text(b))
        ]
        if bad:
            differences.append(f"row {index}: " + "; ".join(bad[:3]))
    return differences


@lru_cache(maxsize=4)
def _reference_bundle(scale_factor: int) -> bytes:
    manifest = source_manifest()
    if scale_factor not in manifest["reference_scales"]:
        raise ValueError(
            f"No pinned dbOlympics references for SF{scale_factor}; available: {manifest['reference_scales']}."
        )
    relative = f"references/sf{scale_factor}.zip"
    data = resource_bytes(relative)
    if hashlib.sha256(data).hexdigest() != manifest["sha256"][relative]:
        raise ValueError(f"Reference bundle checksum mismatch: {relative}")
    return data


def reference_rows(scale_factor: int, query_name: str) -> list:
    with zipfile.ZipFile(io.BytesIO(_reference_bundle(scale_factor))) as archive:
        metadata = json.loads(archive.read("MANIFEST.json"))
        if int(metadata["scale_factor"]) != scale_factor or metadata["loaded"] != "2025-Q4" or metadata["seed"] != 42:
            raise ValueError("Reference scale, snapshot or seed does not match the dbOlympics contract.")
        return parse_csv(archive.read(f"{query_name}.csv").decode("utf-8"))


def normalize_arrow_value(value):
    """
    Maps values that Arrow and DB-API cursors represent differently onto the DB-API form
    the references are compared against. Arrow intervals (`MonthDayNano`) become the
    `timedelta` DuckDB's DB-API returns, which counts a month as 30 days.
    """
    if type(value).__name__ == "MonthDayNano" and hasattr(value, "months"):
        return timedelta(days=value.months * 30 + value.days, microseconds=value.nanoseconds // 1000)
    if isinstance(value, list):
        return [normalize_arrow_value(v) for v in value]
    if isinstance(value, dict):
        return {k: normalize_arrow_value(v) for k, v in value.items()}
    return value
