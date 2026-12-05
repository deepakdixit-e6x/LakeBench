"""Column types for catalog entries, from a Delta table's own schema (its transaction log)."""

from __future__ import annotations

import json
import re
from typing import Any, Dict, List, Mapping, Optional, Tuple

#: Delta primitive types (protocol names) to Hive/Glue column types.
_HIVE_PRIMITIVES = {
    "string": "string",
    "long": "bigint",
    "integer": "int",
    "short": "smallint",
    "byte": "tinyint",
    "float": "float",
    "double": "double",
    "boolean": "boolean",
    "binary": "binary",
    "date": "date",
    "timestamp": "timestamp",
    # Hive and Glue have no separate type for timestamps without a time zone.
    "timestamp_ntz": "timestamp",
}
_DECIMAL = re.compile(r"^decimal\(\s*(\d+)\s*,\s*(\d+)\s*\)$")


def hive_type(delta_type: Any) -> str:
    """The Hive type text of a Delta type (a primitive name or a struct/array/map object)."""
    if isinstance(delta_type, str):
        if delta_type in _HIVE_PRIMITIVES:
            return _HIVE_PRIMITIVES[delta_type]
        match = _DECIMAL.match(delta_type)
        if match:
            return f"decimal({match.group(1)},{match.group(2)})"
        raise ValueError(f"No Hive type for Delta type {delta_type!r}.")
    kind = delta_type.get("type")
    if kind == "struct":
        fields = ",".join(f"{item['name']}:{hive_type(item['type'])}" for item in delta_type["fields"])
        return f"struct<{fields}>"
    if kind == "array":
        return f"array<{hive_type(delta_type['elementType'])}>"
    if kind == "map":
        return f"map<{hive_type(delta_type['keyType'])},{hive_type(delta_type['valueType'])}>"
    raise ValueError(f"No Hive type for Delta type {delta_type!r}.")


def delta_schema(
    table_uri: str, storage_options: Optional[Mapping[str, Any]]
) -> Tuple[List[Dict[str, Any]], List[str]]:
    """``(fields, partition_columns)`` of the Delta table at ``table_uri`` (Delta schema JSON fields)."""
    try:
        from deltalake import DeltaTable
    except ImportError as error:  # pragma: no cover - depends on the installed extras
        raise ImportError("Registering Delta tables needs deltalake: pip install 'lakebench[delta]'.") from error
    from lakebench.loaders import storage

    location = storage.local_path(table_uri) if storage.is_local(table_uri) else table_uri
    table = DeltaTable(location, storage_options=storage.delta_storage_options(table_uri, storage_options))
    fields = json.loads(table.schema().to_json())["fields"]
    return fields, list(table.metadata().partition_columns)


def hive_columns(fields: List[Mapping[str, Any]]) -> List[Dict[str, str]]:
    """Glue ``Columns`` entries (``Name``, ``Type``) for Delta schema fields."""
    return [{"Name": item["name"], "Type": hive_type(item["type"])} for item in fields]
