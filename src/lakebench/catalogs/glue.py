"""AWS Glue Data Catalog registration (ADR-0006).

Delta tables become ``EXTERNAL_TABLE`` entries at the table location with
``table_type=DELTA`` (Athena) and ``spark.sql.sources.provider=delta`` (Spark, Trino), with
columns from the Delta log. Iceberg tables are registered by their metadata file through
pyiceberg's Glue catalog (``table_type=ICEBERG``, ``metadata_location``).
"""

from __future__ import annotations

import os
from typing import Any, Dict, List, Mapping, Optional, Tuple

from . import RegistrationError, RegistrationResult, TableRegistration
from ._schema import delta_schema, hive_columns

#: Catalog client options (the ``options`` of a Glue registration).
OPTION_NAMES = (
    "region",
    "catalog_id",
    "endpoint_url",
    "profile",
    "aws_access_key_id",
    "aws_secret_access_key",
    "aws_session_token",
)
#: Fields of a Glue ``GetTable`` result that ``CreateTable`` accepts back (for restoring on replace).
_TABLE_INPUT_FIELDS = (
    "Name",
    "Description",
    "Owner",
    "Retention",
    "StorageDescriptor",
    "PartitionKeys",
    "ViewOriginalText",
    "ViewExpandedText",
    "TableType",
    "Parameters",
    "TargetTable",
)
#: Tests point Glue entries at local folders (moto mocks Glue, not the data); never set otherwise.
ALLOW_LOCAL_LOCATIONS = False
_PARQUET_SERDE = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
_PARQUET_INPUT = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
_PARQUET_OUTPUT = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"


def _error_code(error: Exception) -> Optional[str]:
    return getattr(error, "response", {}).get("Error", {}).get("Code")


def check_namespace(namespace: Any) -> str:
    """The Glue database name of ``namespace`` (``{"database": ...}``)."""
    if not isinstance(namespace, Mapping) or set(namespace) != {"database"}:
        raise RegistrationError('A Glue namespace is {"database": "<name>"}.')
    database = namespace["database"]
    if not isinstance(database, str) or not database.strip() or len(database) > 255:
        raise RegistrationError("The Glue database name must be a non-empty string of at most 255 characters.")
    if database != database.lower():
        # Glue stores names in lower case; refusing avoids registering under a different name than asked.
        raise RegistrationError(f"Glue database names are lower case: use {database.lower()!r}.")
    return database


def check_options(options: Optional[Mapping[str, Any]]) -> Dict[str, Any]:
    options = dict(options or {})
    unknown = sorted(set(options) - set(OPTION_NAMES))
    if unknown:
        raise RegistrationError(f"Unknown Glue option(s): {', '.join(unknown)}; known: {', '.join(OPTION_NAMES)}.")
    return options


def glue_client(options: Mapping[str, Any], storage_options: Optional[Mapping[str, Any]] = None):
    """A boto3 Glue client. The region falls back to the storage options, then the environment."""
    try:
        import boto3
    except ImportError as error:  # pragma: no cover - depends on the installed extras
        raise ImportError("Registering in AWS Glue needs boto3: pip install 'lakebench[glue]'.") from error
    from lakebench.engines._object_store import s3_settings

    region = options.get("region") or s3_settings(storage_options).get("region")
    session = boto3.Session(
        profile_name=options.get("profile"),
        region_name=region or os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION"),
        aws_access_key_id=options.get("aws_access_key_id"),
        aws_secret_access_key=options.get("aws_secret_access_key"),
        aws_session_token=options.get("aws_session_token"),
    )
    return session.client("glue", endpoint_url=options.get("endpoint_url"))


def _glue_location(location: str) -> str:
    # Athena and other Glue readers address S3 as s3://; the loaders also accept s3a://.
    return "s3://" + location[len("s3a://") :] if location.lower().startswith("s3a://") else location


def delta_table_input(
    name: str, location: str, fields: List[Mapping[str, Any]], manifest_id: Optional[str] = None
) -> Dict[str, Any]:
    """The Glue ``TableInput`` of a Delta table (columns from its log; partitions stay Delta's)."""
    location = _glue_location(location)
    parameters = {"table_type": "DELTA", "spark.sql.sources.provider": "delta", "EXTERNAL": "TRUE"}
    if manifest_id:
        parameters["lakebench.manifest_id"] = manifest_id
    return {
        "Name": name,
        "Description": "Delta table registered by LakeBench.",
        "TableType": "EXTERNAL_TABLE",
        "Parameters": parameters,
        "StorageDescriptor": {
            # Every column, partition columns included: Delta, not Glue, manages partitions.
            "Columns": hive_columns(fields),
            "Location": location,
            "InputFormat": _PARQUET_INPUT,
            "OutputFormat": _PARQUET_OUTPUT,
            "SerdeInfo": {
                "SerializationLibrary": _PARQUET_SERDE,
                # Spark data source tables read their location from the serde `path` parameter.
                "Parameters": {"serialization.format": "1", "path": location},
            },
        },
    }


def _ensure_database(glue, database: str, catalog: Dict[str, str], create: bool) -> bool:
    try:
        glue.get_database(Name=database, **catalog)
        return False
    except Exception as error:
        if _error_code(error) != "EntityNotFoundException":
            raise
    if not create:
        raise RegistrationError(f"Glue database {database!r} does not exist (create_namespace is false).")
    try:
        glue.create_database(
            DatabaseInput={"Name": database, "Description": "Created by LakeBench for registered datasets."},
            **catalog,
        )
    except Exception as error:
        if _error_code(error) != "AlreadyExistsException":  # created concurrently: fine
            raise
        return False
    return True


def _get_table(glue, database: str, name: str, catalog: Dict[str, str]) -> Optional[Dict[str, Any]]:
    try:
        return glue.get_table(DatabaseName=database, Name=name, **catalog)["Table"]
    except Exception as error:
        if _error_code(error) == "EntityNotFoundException":
            return None
        raise


def _table_type(existing: Mapping[str, Any]) -> str:
    return str((existing.get("Parameters") or {}).get("table_type", "")).upper()


def _differs(existing: Mapping[str, Any], data_format: str, location: str, metadata_location: Optional[str]):
    """Why an existing entry is not the requested table (None when it is)."""
    kind = _table_type(existing)
    if kind != data_format.upper():
        return f"it is a {kind or 'non-Delta/Iceberg'} table, not {data_format}"
    if data_format == "iceberg":
        current = (existing.get("Parameters") or {}).get("metadata_location")
        if current != metadata_location:
            return f"its metadata_location is {current}, not {metadata_location}"
        return None
    current = (existing.get("StorageDescriptor") or {}).get("Location", "")
    if current.rstrip("/") != location.rstrip("/"):
        return f"its location is {current}, not {location}"
    return None


def _not_replaceable(existing: Mapping[str, Any]) -> Optional[str]:
    """Why an existing entry cannot be replaced without losing what a restore could not bring back."""
    if _table_type(existing) not in ("DELTA", "ICEBERG"):
        # Hive tables carry partitions (and other state) that delete + create would drop.
        return "only Delta or Iceberg entries are replaced"
    if existing.get("PartitionKeys"):
        return "it has Glue partition keys, which a failed replace could not restore"
    return None


def _read_iceberg_metadata(catalog, metadata_location: str) -> None:
    """Reads the metadata file (as registration will) so a bad location fails before anything changes."""
    from pyiceberg.serializers import FromInputFile

    FromInputFile.table_metadata(catalog._load_file_io(location=metadata_location).new_input(metadata_location))


def check_location(uri: str) -> None:
    """Glue entries must point at object storage engines can read (``s3://``/``s3a://``)."""
    from lakebench.loaders import storage

    if storage.scheme(uri) not in storage.S3_SCHEMES and not ALLOW_LOCAL_LOCATIONS:
        raise RegistrationError(f"Glue tables must be on S3 (s3:// or s3a://), not {uri!r}.")


def register(
    data_format: str,
    tables: List[Tuple[str, str, Optional[str]]],
    namespace: Mapping[str, str],
    *,
    table_prefix: str,
    if_exists: str,
    create_namespace: bool,
    storage_options: Optional[Mapping[str, Any]],
    options: Optional[Mapping[str, Any]],
    client: Any = None,
    manifest_id: Optional[str] = None,
) -> RegistrationResult:
    database = check_namespace(namespace)
    options = check_options(options)
    for _, location, _ in tables:
        check_location(location)
    glue = client if client is not None else glue_client(options, storage_options)
    catalog = {"CatalogId": options["catalog_id"]} if options.get("catalog_id") else {}
    result = RegistrationResult("glue", {"database": database}, if_exists)
    result.namespace_created = _ensure_database(glue, database, catalog, create_namespace)
    iceberg = _iceberg_catalog(glue, options, storage_options, tables) if data_format == "iceberg" else None

    for table_name, location, metadata_location in tables:
        name = (table_prefix + table_name).lower()
        glue_metadata = _glue_location(metadata_location) if metadata_location else None
        entry = TableRegistration(
            name=table_name,
            catalog_name=f"{database}.{name}",
            format=data_format,
            location=_glue_location(location),
            metadata_location=glue_metadata,
        )
        result.tables.append(entry)
        try:
            existing = _get_table(glue, database, name, catalog)
            if existing is not None and if_exists == "fail":
                raise RegistrationError(f"{entry.catalog_name} already exists (if_exists is 'fail').")
            if existing is not None and if_exists == "skip":
                stale = _differs(existing, data_format, entry.location, glue_metadata)
                if stale:
                    raise RegistrationError(f"{entry.catalog_name} already exists but {stale}; not skipped.")
                entry.status = "skipped"
                continue
            if existing is not None:
                problem = _not_replaceable(existing)
                if problem:
                    raise RegistrationError(f"{entry.catalog_name} is not replaced: {problem}.")
            # Everything that reads storage happens before any catalog change.
            if data_format == "delta":
                fields, _ = delta_schema(location, storage_options)
                table_input = delta_table_input(name, location, fields, manifest_id)

                def create() -> None:
                    glue.create_table(DatabaseName=database, TableInput=table_input, **catalog)

            else:
                _read_iceberg_metadata(iceberg, glue_metadata)

                def create() -> None:
                    iceberg.register_table((database, name), glue_metadata)

            if existing is None:
                create()
                entry.status = "created"
                continue
            # replace: delete the catalog entry (never data), register, restore the old entry on failure.
            previous = {key: existing[key] for key in _TABLE_INPUT_FIELDS if key in existing}
            glue.delete_table(DatabaseName=database, Name=name, **catalog)
            try:
                create()
            except Exception as error:
                try:
                    glue.create_table(DatabaseName=database, TableInput=previous, **catalog)
                    restored = "the previous entry was restored"
                except Exception as restore_error:
                    restored = f"restoring the previous entry also failed: {restore_error}"
                raise RuntimeError(f"{error} ({restored})") from error
            entry.status = "replaced"
        except Exception as error:
            entry.status = "failed"
            entry.error = f"{type(error).__name__}: {error}"
    return result


def _iceberg_catalog(glue, options: Mapping[str, Any], storage_options, tables):
    """pyiceberg's Glue catalog on the same client; its FileIO reads the tables' metadata files."""
    from pyiceberg.catalog.glue import GlueCatalog

    from lakebench.loaders.iceberg import pyiceberg_properties

    properties: Dict[str, str] = {}
    if tables:
        properties.update(pyiceberg_properties(tables[0][1], storage_options))
    if options.get("catalog_id"):
        properties["glue.id"] = options["catalog_id"]
    return GlueCatalog("lakebench", client=glue, **properties)
