"""Catalog/provider capability descriptors (task 6.4, LB-DATA-08/09, T-14).

Catalog access is described separately from engines. A *provider* is where table
metadata comes from (`KNOWN_PROVIDERS`); an engine spec lists the providers its adapter
can use as `EngineCatalogSupport` entries, each with its protocol, authentication
families, table formats, the four operations (read, inspect, register, write) with
their effect scope, and an evidence state from `lakebench_api.qualification`.

Rules the model enforces:
- Every support entry lists all four operations; unsupported ones are explicit.
- ``unimplemented`` means no supported operation and no table format: speaking a
  catalog protocol alone never advertises Delta access, writes or correctness.
- A supported operation needs evidence; ``live_qualified`` additionally needs observed
  engine-visible snapshot identity and schema (T-14). Mocks reach ``rendered`` at most
  by convention: they establish contract behaviour, not catalog support.

Only what the adapters implement today is declared: remote engines read tables that
already exist in their own catalog (``engine_native``); DuckDB and DataFusion register
Delta/Parquet paths in their session (``storage_path``), and DuckDB writes Delta tables
when loading. Unity Catalog OSS, managed Databricks Unity Catalog (as an API), Iceberg
REST, Hive Metastore and AWS Glue are known providers no adapter implements.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal, Mapping

from .descriptors import DESCRIPTOR_VERSION, _check_version, _known, _Serializable
from .qualification import EVIDENCE_STATES, EvidenceState, is_iso_date, state_rank

if TYPE_CHECKING:
    from .config_schema import ConfigSchema

CatalogOperationName = Literal["read", "inspect", "register", "write"]
#: Every support entry lists these, in this order.
CATALOG_OPERATIONS: tuple[str, ...] = ("read", "inspect", "register", "write")
EffectScope = Literal["session", "persistent", "none"]

#: Table formats are named as in `EngineCapabilities.table_formats`, plus
#: ``engine_managed``: tables live in the engine's own storage/catalog and LakeBench
#: neither reads files directly nor asserts their format.
ENGINE_MANAGED = "engine_managed"


@dataclass(frozen=True)
class CatalogOperation(_Serializable):
    operation: CatalogOperationName
    supported: bool
    #: Effect of the operation: ``session`` (gone when the engine/session closes),
    #: ``persistent`` (outlives it), ``none`` (no effect, e.g. read, or unsupported).
    scope: EffectScope = "none"
    notes: str = ""

    def __post_init__(self) -> None:
        if self.operation not in CATALOG_OPERATIONS:
            raise ValueError(f"Unknown catalog operation {self.operation!r}; expected one of {CATALOG_OPERATIONS}.")
        if self.scope not in ("session", "persistent", "none"):
            raise ValueError(f"Unknown scope {self.scope!r}.")
        if not self.supported and self.scope != "none":
            raise ValueError(f"Unsupported operation {self.operation!r} cannot have scope {self.scope!r}.")
        if self.supported and self.operation in ("register", "write") and self.scope == "none":
            raise ValueError(f"A supported {self.operation!r} operation needs a session or persistent scope.")

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> CatalogOperation:
        return cls(**_known(cls, data))


def catalog_operations(
    *,
    read: bool = False,
    inspect: bool = False,
    register: EffectScope | None = None,
    write: EffectScope | None = None,
    notes: Mapping[str, str] | None = None,
) -> tuple[CatalogOperation, ...]:
    """All four operations; ``register``/``write`` take the effect scope when supported."""
    notes = dict(notes or {})
    unknown = set(notes) - set(CATALOG_OPERATIONS)
    if unknown:
        raise ValueError(f"Notes for unknown operations: {sorted(unknown)}")
    return (
        CatalogOperation("read", read, "none", notes.get("read", "")),
        CatalogOperation("inspect", inspect, "none", notes.get("inspect", "")),
        CatalogOperation("register", register is not None, register or "none", notes.get("register", "")),
        CatalogOperation("write", write is not None, write or "none", notes.get("write", "")),
    )


@dataclass(frozen=True)
class CatalogEvidence(_Serializable):
    """Evidence for a catalog support entry."""

    #: ISO date (YYYY-MM-DD).
    date: str
    environment: str
    notes: str = ""
    #: The engine reported the table/snapshot identity it resolved (e.g. a Delta version).
    snapshot_identity_observed: bool = False
    #: The schema the engine sees was read back and checked.
    engine_visible_schema_observed: bool = False
    references: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if not is_iso_date(self.date):
            raise ValueError(f"Catalog evidence date must be YYYY-MM-DD, got {self.date!r}.")
        if not self.environment:
            raise ValueError("Catalog evidence needs an environment.")

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> CatalogEvidence:
        values = _known(cls, data)
        values["references"] = tuple(values.get("references", ()))
        return cls(**values)


@dataclass(frozen=True)
class EngineCatalogSupport(_Serializable):
    """How one engine adapter uses one catalog provider."""

    provider_id: str
    #: Wire/API protocol the adapter uses for this provider (e.g. "engine_sql", "filesystem").
    protocol: str
    #: Authentication families accepted for this access path (auth IDs or "storage_options", "none").
    auth_families: tuple[str, ...]
    #: Formats the adapter can read/register/write through this provider. Empty when nothing is supported.
    table_formats: tuple[str, ...]
    operations: tuple[CatalogOperation, ...]
    state: EvidenceState
    evidence: CatalogEvidence | None = None
    notes: str = ""

    def __post_init__(self) -> None:
        names = tuple(operation.operation for operation in self.operations)
        if names != CATALOG_OPERATIONS:
            raise ValueError(f"operations must list {CATALOG_OPERATIONS} in order, got {names}.")
        rank = state_rank(self.state)
        supported = [operation.operation for operation in self.operations if operation.supported]
        if rank == 0 and supported:
            raise ValueError(f"{self.provider_id}: unimplemented support cannot declare operations {supported}.")
        if rank > 0 and not supported:
            raise ValueError(f"{self.provider_id}: state {self.state!r} without any supported operation.")
        if rank > 0 and self.evidence is None:
            raise ValueError(f"{self.provider_id}: state {self.state!r} needs evidence.")
        data_operations = {"read", "register", "write"} & set(supported)
        if bool(self.table_formats) != bool(data_operations):
            raise ValueError(
                f"{self.provider_id}: table formats are declared only with a read, register or write operation."
            )
        if self.state == "live_qualified" and not (
            self.evidence.snapshot_identity_observed and self.evidence.engine_visible_schema_observed
        ):
            raise ValueError(
                f"{self.provider_id}: live_qualified catalog support needs observed engine-visible snapshot "
                "identity and schema."
            )

    def operation(self, name: str) -> CatalogOperation:
        for operation in self.operations:
            if operation.operation == name:
                return operation
        raise KeyError(name)

    def supports(self, name: str) -> bool:
        return self.operation(name).supported

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> EngineCatalogSupport:
        values = _known(cls, data)
        for name in ("auth_families", "table_formats"):
            values[name] = tuple(values.get(name, ()))
        values["operations"] = tuple(CatalogOperation.from_dict(item) for item in values["operations"])
        if values.get("evidence") is not None:
            values["evidence"] = CatalogEvidence.from_dict(values["evidence"])
        return cls(**values)


def auth_families(config: ConfigSchema) -> tuple[str, ...]:
    """The auth alternative IDs of an engine configuration schema, or ``("none",)`` without any."""
    return tuple(alternative.auth_id for alternative in config.auth) or ("none",)


def engine_native_support(
    config: ConfigSchema,
    *,
    state: EvidenceState,
    evidence: CatalogEvidence,
    table_formats: tuple[str, ...] = (ENGINE_MANAGED,),
    write: EffectScope | None = None,
    notes: str = "",
    operation_notes: Mapping[str, str] | None = None,
) -> EngineCatalogSupport:
    """Read access to tables that already exist in the engine's own catalog, through its SQL session."""
    return EngineCatalogSupport(
        provider_id="engine_native",
        protocol="engine_sql",
        auth_families=auth_families(config),
        table_formats=table_formats,
        operations=catalog_operations(
            read=True,
            write=write,
            notes={
                "inspect": "Engine-visible table inspection is not implemented yet (task 6.3).",
                **(operation_notes or {}),
            },
        ),
        state=state,
        evidence=evidence,
        notes=notes,
    )


@dataclass(frozen=True)
class DatasetRegistration(_Serializable):
    """LakeBench registering loaded datasets in this catalog (ADR-0006), independent of engines."""

    #: Dataset formats that can be registered.
    formats: tuple[str, ...]
    #: Accepted ``if_exists`` behaviours.
    if_exists: tuple[str, ...]
    #: Namespace fields a registration names (e.g. ``("database",)`` for Glue).
    namespace_fields: tuple[str, ...]
    state: EvidenceState
    evidence: tuple[CatalogEvidence, ...] = ()
    #: Registered entries outlive the job.
    scope: EffectScope = "persistent"
    notes: str = ""

    def __post_init__(self) -> None:
        if self.state not in EVIDENCE_STATES or self.state == "unimplemented":
            raise ValueError(f"Registration state must be an implemented evidence state, got {self.state!r}.")
        if state_rank(self.state) > state_rank("rendered") and not self.evidence:
            raise ValueError(f"Registration state {self.state!r} needs evidence.")

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> DatasetRegistration:
        values = _known(cls, data)
        for name in ("formats", "if_exists", "namespace_fields"):
            values[name] = tuple(values.get(name, ()))
        values["evidence"] = tuple(CatalogEvidence.from_dict(item) for item in values.get("evidence", ()))
        return cls(**values)


@dataclass(frozen=True)
class CatalogProvider:
    """A provider known to this LakeBench version (static metadata)."""

    provider_id: str
    display_name: str
    kind: Literal["engine_catalog", "storage_path", "catalog_service", "unknown"]
    protocol: str
    description: str
    #: Providers or concepts this one must not be confused with.
    distinct_from: tuple[str, ...] = ()
    #: LakeBench can register loaded datasets here (None: it cannot).
    registration: DatasetRegistration | None = None


#: Glue registration (lakebench.catalogs.glue); see ADR-0006.
GLUE_REGISTRATION = DatasetRegistration(
    formats=("delta", "iceberg"),
    if_exists=("fail", "skip", "replace"),
    namespace_fields=("database",),
    state="live_qualified",
    evidence=(
        CatalogEvidence(
            date="2026-12-05",
            environment="AWS Glue Data Catalog (us-east-1); read back with Athena engine version 3",
            notes=(
                "TPC-H SF1 loaded to S3 as Delta (delta_rs) and Iceberg (pyiceberg), verified, and registered by "
                "a dataset job (8 tables each). Athena read both: lineitem count 6001215, a Q1-style aggregate "
                "and a customer/nation join. Also covered by moto tests (tests/test_catalog_registration.py)."
            ),
            engine_visible_schema_observed=True,
        ),
    ),
    notes=(
        "Delta: EXTERNAL_TABLE with table_type=DELTA and spark.sql.sources.provider=delta, columns from the "
        "Delta log. Iceberg: registered by metadata location through pyiceberg's Glue catalog. Needs the "
        "`glue` extra (and `delta` for Delta tables)."
    ),
)


KNOWN_PROVIDERS: tuple[CatalogProvider, ...] = (
    CatalogProvider(
        "engine_native",
        "Engine-native catalog",
        "engine_catalog",
        "engine_sql",
        "The engine's own catalog, reached through its SQL session (an e6data catalog, a Databricks "
        "workspace catalog, a Snowflake database, a ClickHouse database, a Trino/Galaxy catalog). It is "
        "configured outside LakeBench; LakeBench does not identify the provider behind it.",
    ),
    CatalogProvider(
        "storage_path",
        "Storage path registration",
        "storage_path",
        "filesystem",
        "Tables addressed by storage path (local filesystem, or object storage through delta-rs) and "
        "registered in an embedded engine's session. No catalog service is involved.",
    ),
    CatalogProvider(
        "unity_catalog_oss",
        "Unity Catalog OSS",
        "catalog_service",
        "unity_catalog_rest",
        "Open-source Unity Catalog server and its REST API. No adapter implements it.",
        ("databricks_unity_catalog",),
    ),
    CatalogProvider(
        "databricks_unity_catalog",
        "Databricks Unity Catalog (managed)",
        "catalog_service",
        "databricks_unity_catalog_api",
        "Managed Unity Catalog in a Databricks workspace, used through its API. No adapter calls that "
        "API; the Databricks SQL warehouse adapter reaches workspace tables through its SQL session "
        "(engine_native).",
        ("unity_catalog_oss",),
    ),
    CatalogProvider(
        "iceberg_rest",
        "Iceberg REST catalog",
        "catalog_service",
        "iceberg_rest",
        "The Apache Iceberg REST catalog protocol. It is a catalog protocol, not the Iceberg table "
        "format: supporting it would not by itself mean Iceberg or Delta data access, writes or "
        "benchmark correctness. No adapter implements it.",
        ("table_format:iceberg",),
    ),
    CatalogProvider(
        "hive_metastore",
        "Hive Metastore",
        "catalog_service",
        "hive_metastore_thrift",
        "Hive Metastore service. No adapter implements it.",
    ),
    CatalogProvider(
        "glue",
        "AWS Glue Data Catalog",
        "catalog_service",
        "aws_glue_api",
        "AWS Glue Data Catalog. LakeBench registers loaded datasets in it (dataset job `register`); "
        "no engine adapter reads through it yet.",
        registration=GLUE_REGISTRATION,
    ),
)


@dataclass(frozen=True)
class CatalogEngineBinding(_Serializable):
    engine_id: str
    support: EngineCatalogSupport

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> CatalogEngineBinding:
        return cls(engine_id=data["engine_id"], support=EngineCatalogSupport.from_dict(data["support"]))


@dataclass(frozen=True)
class CatalogDescriptor(_Serializable):
    """A catalog provider and every registered engine's support for it."""

    provider_id: str
    display_name: str
    kind: str
    protocol: str
    description: str
    distinct_from: tuple[str, ...]
    #: Registered engines that declare support (any state), sorted by engine ID. Empty: no adapter.
    engines: tuple[CatalogEngineBinding, ...]
    descriptor_version: int = DESCRIPTOR_VERSION
    #: LakeBench registering loaded datasets in this catalog; None when it cannot.
    registration: DatasetRegistration | None = None

    @property
    def implemented(self) -> bool:
        """Some registered engine supports at least one operation through this provider."""
        return any(binding.support.state != "unimplemented" for binding in self.engines)

    def to_dict(self) -> dict[str, Any]:
        data = super().to_dict()
        # Derived; ignored by from_dict.
        data["implemented"] = self.implemented
        return data

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> CatalogDescriptor:
        _check_version(data)
        values = _known(cls, data)
        values["distinct_from"] = tuple(values.get("distinct_from", ()))
        values["engines"] = tuple(CatalogEngineBinding.from_dict(item) for item in values.get("engines", ()))
        if values.get("registration") is not None:
            values["registration"] = DatasetRegistration.from_dict(values["registration"])
        return cls(**values)


def describe_catalog_providers(
    engine_catalogs: Mapping[str, tuple[EngineCatalogSupport, ...]],
) -> list[CatalogDescriptor]:
    """Known providers (plus any provider an engine declares that this version does not know), sorted by ID."""
    providers = {provider.provider_id: provider for provider in KNOWN_PROVIDERS}
    bindings: dict[str, list[CatalogEngineBinding]] = {provider_id: [] for provider_id in providers}
    unknown_protocols: dict[str, set[str]] = {}
    for engine_id in sorted(engine_catalogs):
        for support in engine_catalogs[engine_id]:
            if support.provider_id not in providers:
                unknown_protocols.setdefault(support.provider_id, set()).add(support.protocol)
            bindings.setdefault(support.provider_id, []).append(CatalogEngineBinding(engine_id, support))
    for provider_id, protocols in unknown_protocols.items():
        description = "Declared by a registered engine; not a provider known to this LakeBench version."
        if len(protocols) > 1:
            # Engines disagree on what this provider speaks: report it rather than pick one.
            description += f" Engines declare conflicting protocols: {', '.join(sorted(protocols))}."
        providers[provider_id] = CatalogProvider(
            provider_id,
            provider_id,
            "unknown",
            " | ".join(sorted(protocols)) if len(protocols) > 1 else next(iter(protocols)),
            description,
        )
    return [
        CatalogDescriptor(
            provider_id=provider.provider_id,
            display_name=provider.display_name,
            kind=provider.kind,
            protocol=provider.protocol,
            description=provider.description,
            distinct_from=provider.distinct_from,
            engines=tuple(bindings[provider_id]),
            registration=provider.registration,
        )
        for provider_id, provider in sorted(providers.items())
    ]


__all__ = [
    "CATALOG_OPERATIONS",
    "ENGINE_MANAGED",
    "EVIDENCE_STATES",
    "KNOWN_PROVIDERS",
    "CatalogDescriptor",
    "CatalogEngineBinding",
    "CatalogEvidence",
    "CatalogOperation",
    "CatalogProvider",
    "DatasetRegistration",
    "EngineCatalogSupport",
    "auth_families",
    "catalog_operations",
    "describe_catalog_providers",
    "engine_native_support",
]
