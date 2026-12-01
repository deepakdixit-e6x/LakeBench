"""Qualification evidence per benchmark x engine x workload mode x storage profile (task 7.1).

LB-META-05 / T-09. Evidence is reported separately from declared capabilities and
installed dependencies (LB-META-03). Each `CompatibilityCell` says how far a combination
has been shown to work:

- ``unimplemented``: the adapter rejects the combination, or nothing shows it works.
- ``rendered``: every query renders for the engine's SQL profile; unit tests with fake
  connectors may exist. Nothing ran on the engine.
- ``locally_tested``: ran against a local engine instance (embedded, or a server in
  Docker) on small or empty data. Counts and failing query IDs say how much.
- ``live_qualified``: ran against the real service/deployment. Bundled evidence never
  claims this today; a deployment attaches it as external evidence.

The library bundles `bundled.json` (format ``lakebench.qualification/1``). A caller (the
benchmarking service) can attach its own evidence through
``describe_compatibility(extra_evidence=...)`` without changing library sources: an
external cell replaces the bundled cell with the same key and is labelled ``external``.

Partial coverage is explicit: every check carries total, checked and passed counts plus
the failing query IDs, and `CompatibilityCell.full_suite` is true only when every
recorded check covered every query without a failure (T-09).
"""

from __future__ import annotations

import dataclasses
import datetime
import importlib.resources
import json
import re
from dataclasses import dataclass
from functools import lru_cache
from typing import Any, Iterable, Literal, Mapping

from ..descriptors import _known, _Serializable

#: Identifies the bundled/external evidence document layout. Bump the suffix on
#: incompatible changes; readers ignore unknown keys inside cells.
QUALIFICATION_FORMAT = "lakebench.qualification/1"

EvidenceState = Literal["unimplemented", "rendered", "locally_tested", "live_qualified"]
#: Weakest to strongest.
EVIDENCE_STATES: tuple[str, ...] = ("unimplemented", "rendered", "locally_tested", "live_qualified")

CheckKind = Literal["render", "plan", "load", "execute", "compare"]
#: render: the SQL was produced; plan: the engine planned it (EXPLAIN or physical plan);
#: load: tables were loaded (counts are tables); execute: queries ran to completion;
#: compare: results matched a reference engine or pinned references.
CHECK_KINDS: tuple[str, ...] = ("render", "plan", "load", "execute", "compare")
#: Checks that involve a running engine; ``locally_tested`` and above need one.
ENGINE_CHECK_KINDS = frozenset({"plan", "load", "execute", "compare"})

EvidenceSource = Literal["bundled", "external"]

#: Storage profile for cells whose state does not depend on storage (e.g. a mode the
#: adapter rejects).
ANY_STORAGE = "any"

_DATE = re.compile(r"\d{4}-\d{2}-\d{2}")


def is_iso_date(value: Any) -> bool:
    """A real calendar date written exactly as YYYY-MM-DD (no trailing characters)."""
    if not isinstance(value, str) or not _DATE.fullmatch(value):
        return False
    try:
        datetime.date.fromisoformat(value)
    except ValueError:
        return False
    return True


def state_rank(state: str) -> int:
    """Position of ``state`` in `EVIDENCE_STATES` (higher is stronger)."""
    try:
        return EVIDENCE_STATES.index(state)
    except ValueError:
        raise ValueError(f"Unknown evidence state {state!r}; expected one of {EVIDENCE_STATES}.") from None


@dataclass(frozen=True)
class EvidenceCheck(_Serializable):
    """One kind of check and its counts. Counts are queries, or tables for ``load``."""

    kind: CheckKind
    #: Queries (tables for ``load``) in the benchmark.
    total: int
    #: How many were attempted. ``checked < total`` is partial coverage.
    checked: int
    passed: int
    failing_ids: tuple[str, ...] = ()
    #: The data the check ran on, e.g. "TPC-H SF0.01 (DuckDB dbgen)" or "empty canonical schema".
    data: str = ""
    notes: str = ""

    def __post_init__(self) -> None:
        if self.kind not in CHECK_KINDS:
            raise ValueError(f"Unknown check kind {self.kind!r}; expected one of {CHECK_KINDS}.")
        for name in ("total", "checked", "passed"):
            value = getattr(self, name)
            if not isinstance(value, int) or isinstance(value, bool) or value < 0:
                raise ValueError(f"{name} must be a non-negative integer, got {value!r}.")
        if len(set(self.failing_ids)) != len(self.failing_ids):
            raise ValueError(f"Duplicate failing IDs in a {self.kind} check: {self.failing_ids}.")
        if self.passed + len(self.failing_ids) != self.checked:
            raise ValueError(
                f"{self.kind} check: passed ({self.passed}) + failing IDs ({len(self.failing_ids)}) "
                f"must equal checked ({self.checked})."
            )
        if self.checked > self.total:
            raise ValueError(f"{self.kind} check: checked ({self.checked}) exceeds total ({self.total}).")

    @property
    def complete(self) -> bool:
        """Every query (table) was checked and passed."""
        return self.checked == self.total and self.passed == self.total

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> EvidenceCheck:
        values = _known(cls, data)
        values["failing_ids"] = tuple(values.get("failing_ids", ()))
        return cls(**values)


@dataclass(frozen=True)
class Evidence(_Serializable):
    """Where, when and with what a cell's state was established."""

    #: ISO date (YYYY-MM-DD) the evidence was produced.
    date: str
    #: Engine and environment, e.g. "clickhouse/clickhouse-server:26.8.52.10 in Docker".
    environment: str
    lakebench_version: str
    lakebench_commit: str | None = None
    #: Scale or dataset, e.g. "SF0.01", "empty canonical schema", "100-row sample".
    scale: str | None = None
    checks: tuple[EvidenceCheck, ...] = ()
    notes: str = ""
    #: Tests, docs or PRs that hold the evidence.
    references: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if not is_iso_date(self.date):
            raise ValueError(f"Evidence date must be YYYY-MM-DD, got {self.date!r}.")
        if not self.environment:
            raise ValueError("Evidence needs an environment.")
        if not self.lakebench_version:
            raise ValueError("Evidence needs a lakebench_version.")
        kinds = [check.kind for check in self.checks]
        if len(set(kinds)) != len(kinds):
            raise ValueError(f"At most one check per kind; got {kinds}.")

    def check(self, kind: str) -> EvidenceCheck | None:
        return next((check for check in self.checks if check.kind == kind), None)

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Evidence:
        values = _known(cls, data)
        values["checks"] = tuple(EvidenceCheck.from_dict(item) for item in values.get("checks", ()))
        values["references"] = tuple(values.get("references", ()))
        return cls(**values)


@dataclass(frozen=True)
class CompatibilityCell(_Serializable):
    """Evidence for one benchmark x engine (flavor) x workload mode x storage profile."""

    benchmark_id: str
    #: Engine IDs identify the flavor (``trino`` and ``starburst_galaxy`` are separate).
    engine_id: str
    #: Benchmark workload mode ("query", "power_test", "load", ...). The engine's
    #: embedded/remote mode is fixed by its ID.
    workload_mode: str
    #: e.g. "local_delta", "local_parquet", "engine_memory", "engine_native", or "any".
    storage_profile: str
    state: EvidenceState
    evidence: Evidence | None = None
    notes: str = ""
    source: EvidenceSource = "bundled"

    def __post_init__(self) -> None:
        for name in ("benchmark_id", "engine_id", "workload_mode", "storage_profile"):
            if not isinstance(getattr(self, name), str) or not getattr(self, name):
                raise ValueError(f"{name} must be a non-empty string.")
        rank = state_rank(self.state)
        if self.source not in ("bundled", "external"):
            raise ValueError(f"source must be 'bundled' or 'external', got {self.source!r}.")
        if rank == 0:
            return
        if self.evidence is None or not self.evidence.checks:
            raise ValueError(f"{self._label()}: state {self.state!r} needs evidence with at least one check.")
        if rank >= state_rank("locally_tested") and not any(
            check.kind in ENGINE_CHECK_KINDS and check.checked > 0 for check in self.evidence.checks
        ):
            raise ValueError(
                f"{self._label()}: state {self.state!r} needs a plan, load, execute or compare check "
                "from a running engine that checked at least one item."
            )
        if self.state == "live_qualified" and not any(
            check.kind in ("load", "execute", "compare") and check.checked > 0 for check in self.evidence.checks
        ):
            raise ValueError(f"{self._label()}: live_qualified needs executed queries (or loaded tables).")

    def _label(self) -> str:
        return "/".join(self.key)

    @property
    def key(self) -> tuple[str, str, str, str]:
        return (self.benchmark_id, self.engine_id, self.workload_mode, self.storage_profile)

    @property
    def failing_ids(self) -> tuple[str, ...]:
        """Every query (or table) that failed any recorded check, sorted."""
        if self.evidence is None:
            return ()
        return tuple(sorted({item for check in self.evidence.checks for item in check.failing_ids}))

    @property
    def full_suite(self) -> bool:
        """True only if there is evidence and every recorded check covered every item without a failure.

        Read it together with `state`: a full ``render`` check is not engine support.
        """
        if self.state == "unimplemented" or self.evidence is None or not self.evidence.checks:
            return False
        return all(check.complete for check in self.evidence.checks)

    def to_dict(self) -> dict[str, Any]:
        data = super().to_dict()
        # Derived views, so consumers need not recompute them; ignored by from_dict.
        data["failing_ids"] = list(self.failing_ids)
        data["full_suite"] = self.full_suite
        return data

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> CompatibilityCell:
        values = _known(cls, data)
        if values.get("evidence") is not None:
            values["evidence"] = Evidence.from_dict(values["evidence"])
        return cls(**values)


def parse_document(data: Mapping[str, Any], *, source: EvidenceSource) -> tuple[CompatibilityCell, ...]:
    """Reads a ``lakebench.qualification/1`` document; every cell is labelled ``source``.

    Raises `ValueError` for another format or duplicate cell keys.
    """
    if not isinstance(data, Mapping) or data.get("format") != QUALIFICATION_FORMAT:
        found = data.get("format") if isinstance(data, Mapping) else type(data).__name__
        raise ValueError(f"Unsupported qualification format {found!r}; expected {QUALIFICATION_FORMAT!r}.")
    cells = tuple(_cell_from_mapping(item, source) for item in data.get("cells", ()))
    _check_unique(cells)
    return cells


def _cell_from_mapping(item: Any, source: EvidenceSource) -> CompatibilityCell:
    if not isinstance(item, Mapping):
        raise TypeError(f"Unsupported evidence item {type(item).__name__}; expected a cell mapping.")
    # The reader decides the source; whatever the input says is replaced before validation.
    return CompatibilityCell.from_dict({**item, "source": source})


def to_document(cells: Iterable[CompatibilityCell]) -> dict[str, Any]:
    """The JSON-compatible document for ``cells`` (sorted by key). ``source`` is kept per cell."""
    ordered = sorted(cells, key=lambda cell: cell.key)
    _check_unique(ordered)
    return {"format": QUALIFICATION_FORMAT, "cells": [cell.to_dict() for cell in ordered]}


def dumps_document(cells: Iterable[CompatibilityCell]) -> str:
    """Canonical text of a document: sorted keys, two-space indent, trailing newline."""
    return json.dumps(to_document(cells), sort_keys=True, indent=2, ensure_ascii=True) + "\n"


def _check_unique(cells: Iterable[CompatibilityCell]) -> None:
    seen: set[tuple[str, ...]] = set()
    for cell in cells:
        if cell.key in seen:
            raise ValueError(f"Duplicate qualification cell {'/'.join(cell.key)}.")
        seen.add(cell.key)


BUNDLED_RESOURCE = "bundled.json"


@lru_cache(maxsize=1)
def bundled_cells() -> tuple[CompatibilityCell, ...]:
    """The evidence shipped with this LakeBench build."""
    text = importlib.resources.files(__name__).joinpath(BUNDLED_RESOURCE).read_text("utf-8")
    return parse_document(json.loads(text), source="bundled")


def external_cells(extra_evidence: Any) -> tuple[CompatibilityCell, ...]:
    """Normalizes caller evidence: a document mapping, or an iterable of cells or cell mappings."""
    if extra_evidence is None:
        return ()
    if isinstance(extra_evidence, Mapping):
        return parse_document(extra_evidence, source="external")
    if isinstance(extra_evidence, (str, bytes)):
        raise TypeError("extra_evidence must be a qualification document mapping or an iterable of cells, not text.")
    cells = []
    for item in extra_evidence:
        if isinstance(item, CompatibilityCell):
            cell = item
        elif isinstance(item, Mapping):
            cell = _cell_from_mapping(item, "external")
        else:
            raise TypeError(f"Unsupported evidence item {type(item).__name__}; expected CompatibilityCell or mapping.")
        cells.append(dataclasses.replace(cell, source="external"))
    _check_unique(cells)
    return tuple(cells)


def merge(bundled: Iterable[CompatibilityCell], external: Iterable[CompatibilityCell]) -> list[CompatibilityCell]:
    """External cells replace bundled cells with the same key; other cells are kept. Sorted by key."""
    merged = {cell.key: cell for cell in bundled}
    for cell in external:
        merged[cell.key] = cell
    return [merged[key] for key in sorted(merged)]


__all__ = [
    "ANY_STORAGE",
    "CHECK_KINDS",
    "EVIDENCE_STATES",
    "QUALIFICATION_FORMAT",
    "CompatibilityCell",
    "Evidence",
    "EvidenceCheck",
    "bundled_cells",
    "dumps_document",
    "external_cells",
    "merge",
    "parse_document",
    "state_rank",
    "to_document",
]
