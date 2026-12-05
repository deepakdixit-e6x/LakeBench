"""Registering loaded datasets in catalogs (ADR-0006).

    from lakebench.catalogs import register_dataset
    result = register_dataset(
        manifest, "glue", {"database": "tpch_sf1"},
        storage_options={"aws_region": "us-east-1"}, options={"region": "us-east-1"},
    )

The input is a loader's ``lakebench.dataset/1`` manifest (`lakebench.loaders.load_dataset`):
its table locations and, for Iceberg, the metadata file each table was published with.
Registration writes catalog entries only; data is never read, rewritten or deleted (Iceberg
registration reads each table's metadata file).

Every table is attempted; one failing does not stop the others. Entries already created are
kept, so a rerun with ``if_exists="skip"`` completes a partly registered dataset.
"""

from __future__ import annotations

import re
from dataclasses import asdict, dataclass, field
from typing import Any, Dict, List, Mapping, Optional, Tuple

IF_EXISTS = ("fail", "skip", "replace")
#: Providers that can register datasets today (catalog provider IDs, as in `lakebench_api.catalogs`).
PROVIDERS = ("glue",)
#: Dataset formats that can be registered.
FORMATS = ("delta", "iceberg")
#: Extension key of the loader's manifest (see `lakebench.loaders.LOAD_EXTENSION`).
_LOAD_EXTENSION = "lakebench.load"
_TABLE_PREFIX = re.compile(r"^[a-z0-9_]*$")


class RegistrationError(ValueError):
    """The request cannot be registered as given (provider, namespace, format, missing metadata)."""


@dataclass
class TableRegistration:
    #: Table name in the dataset (e.g. ``lineitem``).
    name: str
    #: Fully qualified catalog name (e.g. ``tpch_sf1.lineitem``).
    catalog_name: str
    format: str
    location: str
    #: ``created``, ``skipped`` (already there, ``if_exists="skip"``), ``replaced`` or ``failed``.
    status: str = "failed"
    metadata_location: Optional[str] = None
    error: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return {key: value for key, value in asdict(self).items() if value is not None}


@dataclass
class RegistrationResult:
    provider: str
    namespace: Dict[str, str]
    if_exists: str
    #: Whether this run created the namespace (Glue database).
    namespace_created: bool = False
    tables: List[TableRegistration] = field(default_factory=list)

    @property
    def status(self) -> str:
        """``completed`` when no table failed, else ``failed``."""
        return "failed" if any(table.status == "failed" for table in self.tables) else "completed"

    def to_dict(self) -> Dict[str, Any]:
        return {
            "provider": self.provider,
            "namespace": dict(self.namespace),
            "if_exists": self.if_exists,
            "namespace_created": self.namespace_created,
            "status": self.status,
            "tables": [table.to_dict() for table in self.tables],
        }


def dataset_tables(manifest: Any) -> Tuple[str, List[Tuple[str, str, Optional[str]]]]:
    """``(format, [(name, location, metadata_location)])`` of a loaded dataset's manifest."""
    data_format = manifest.format
    if data_format not in FORMATS:
        raise RegistrationError(
            f"Only loaded {' or '.join(FORMATS)} datasets can be registered; this manifest describes "
            f"{data_format!r} data."
        )
    metadata = {}
    if data_format == "iceberg":
        extension = dict(manifest.extensions or {}).get(_LOAD_EXTENSION) or {}
        metadata = dict(extension.get("iceberg_metadata_locations") or {})
        missing = sorted(table.name for table in manifest.tables if table.name not in metadata)
        if missing:
            raise RegistrationError(
                "The manifest has no Iceberg metadata location for: " + ", ".join(missing) + ". Iceberg tables "
                "are registered by the metadata file the loader published; reload them with this LakeBench."
            )
    return data_format, [(table.name, table.location, metadata.get(table.name)) for table in manifest.tables]


def register_dataset(
    manifest: Any,
    provider: str,
    namespace: Mapping[str, str],
    *,
    table_prefix: str = "",
    if_exists: str = "fail",
    create_namespace: bool = True,
    storage_options: Optional[Mapping[str, Any]] = None,
    options: Optional[Mapping[str, Any]] = None,
    client: Any = None,
) -> RegistrationResult:
    """Registers every table of a loaded dataset in ``provider``; returns a `RegistrationResult`.

    ``namespace``: ``{"database": ...}`` for Glue. ``table_prefix`` is prepended to each table
    name (lower-case letters, digits, ``_``). ``storage_options`` (delta-rs key names) read the
    tables' schema (Delta) or metadata (Iceberg). ``options`` configure the catalog client
    (Glue: ``region``, ``catalog_id``, ``endpoint_url``, ``profile`` and AWS credential keys).
    ``client`` is an already built catalog client (tests, callers sharing a session).

    Raises `RegistrationError` for an invalid request; per-table failures are reported in the
    result instead.
    """
    if provider not in PROVIDERS:
        raise RegistrationError(
            f"Unknown or unimplemented catalog provider {provider!r}; one of: {', '.join(PROVIDERS)}."
        )
    if if_exists not in IF_EXISTS:
        raise RegistrationError(f"if_exists must be one of: {', '.join(IF_EXISTS)}.")
    if not isinstance(table_prefix, str) or not _TABLE_PREFIX.match(table_prefix):
        raise RegistrationError("table_prefix may contain only lower-case letters, digits and '_'.")
    data_format, tables = dataset_tables(manifest)
    from . import glue

    return glue.register(
        data_format,
        tables,
        namespace,
        table_prefix=table_prefix,
        if_exists=if_exists,
        create_namespace=create_namespace,
        storage_options=storage_options,
        options=options,
        client=client,
        manifest_id=getattr(manifest, "manifest_id", None),
    )


__all__ = [
    "FORMATS",
    "IF_EXISTS",
    "PROVIDERS",
    "RegistrationError",
    "RegistrationResult",
    "TableRegistration",
    "dataset_tables",
    "register_dataset",
]
