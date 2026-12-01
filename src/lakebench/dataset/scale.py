"""Generation, query-substitution and reference-result scales (LB-DATA-02).

The three scales are separate facts:

- **generation scale**: the scale factor the data was generated at (dataset identity);
- **query substitution scale**: the scale whose pinned query parameters are rendered.
  TPC-H and TPC-DS ship parameter sets only for SF1000 and SF10000
  (``QUERY_SET_SCALE_FACTORS``); ClickBench and dbOlympics queries have no scale
  parameters;
- **reference-result scale**: the scale of pinned expected results (dbOlympics
  SF1/10/100/1000 at seed 42; none for the others).

`resolve_query_scale` picks the substitution scale. ``strict`` mode rejects a
generation scale without a pinned query set; ``allow_fallback`` uses the benchmark's
fallback set and says so in the returned `ScaleResolution`, which callers record in
the manifest or workload metadata.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, Optional, Tuple

STRICT = "strict"
ALLOW_FALLBACK = "allow_fallback"
SCALE_MODES = (STRICT, ALLOW_FALLBACK)


class ScaleMismatchError(ValueError):
    """Strict reproducibility mode found no query set pinned at the generation scale."""


@dataclass(frozen=True)
class ScaleResolution:
    benchmark_id: str
    mode: str
    generation_scale: Optional[float]
    #: Scale of the rendered query parameters; ``None`` when queries have no scale parameters.
    query_scale: Optional[float]
    #: Scale of pinned reference results matching this dataset; ``None`` when there are none.
    reference_scale: Optional[float]
    canonical_query_scales: Tuple[float, ...]
    #: True when ``query_scale`` differs from ``generation_scale`` (only in ``allow_fallback``).
    fallback: bool
    reason: str

    def to_dict(self) -> Dict[str, Any]:
        return {
            "benchmark_id": self.benchmark_id,
            "mode": self.mode,
            "generation_scale": self.generation_scale,
            "query_scale": self.query_scale,
            "reference_scale": self.reference_scale,
            "canonical_query_scales": list(self.canonical_query_scales),
            "fallback": self.fallback,
            "reason": self.reason,
        }

    def to_metadata(self) -> Dict[str, str]:
        """Flat string form for `Workload.metadata` / engine metadata."""
        return {
            "query_scale_mode": self.mode,
            "query_scale": "" if self.query_scale is None else str(self.query_scale),
            "query_scale_fallback": str(self.fallback).lower(),
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "ScaleResolution":
        return cls(
            benchmark_id=data["benchmark_id"],
            mode=data["mode"],
            generation_scale=data.get("generation_scale"),
            query_scale=data.get("query_scale"),
            reference_scale=data.get("reference_scale"),
            canonical_query_scales=tuple(data.get("canonical_query_scales") or ()),
            fallback=bool(data.get("fallback")),
            reason=data.get("reason", ""),
        )


def normalize_scale(scale: Any) -> Optional[float]:
    """``None``, or the scale as an ``int`` when integral (so ``1.0`` and ``1`` serialize alike)."""
    if scale is None:
        return None
    if isinstance(scale, bool) or not isinstance(scale, (int, float)):
        raise ValueError(f"scale must be a number, got {scale!r}.")
    if scale != scale or scale in (float("inf"), float("-inf")) or scale <= 0:
        raise ValueError(f"scale must be a finite number greater than zero, got {scale!r}.")
    if isinstance(scale, float) and scale.is_integer():
        return int(scale)
    return scale


def _benchmark_id_and_class(benchmark: Any):
    from ._resources import BENCHMARK_IDS, benchmark_class

    if isinstance(benchmark, str):
        return benchmark, benchmark_class(benchmark)
    cls = benchmark if isinstance(benchmark, type) else type(benchmark)
    for benchmark_id in BENCHMARK_IDS:
        if issubclass(cls, benchmark_class(benchmark_id)):
            return benchmark_id, cls
    raise ValueError(f"{cls.__name__} is not a known canonical benchmark.")


def resolve_query_scale(benchmark: Any, generation_scale: Optional[float], mode: str = STRICT) -> ScaleResolution:
    """
    Chooses the query substitution scale for data generated at ``generation_scale``.

    ``benchmark`` is a benchmark ID (``"tpch"``), class or instance. ``generation_scale``
    must be stated by the caller; ``None`` means unknown and never matches a pinned
    query set. Raises `ScaleMismatchError` in ``strict`` mode when no query set is
    pinned at the generation scale.
    """
    if mode not in SCALE_MODES:
        raise ValueError(f"mode must be one of: {', '.join(SCALE_MODES)}.")
    benchmark_id, cls = _benchmark_id_and_class(benchmark)
    generation_scale = normalize_scale(generation_scale)
    canonical = tuple(getattr(cls, "QUERY_SET_SCALE_FACTORS", None) or ())
    reference_scale = _reference_scale(benchmark_id, generation_scale)

    if not canonical:
        return ScaleResolution(
            benchmark_id=benchmark_id,
            mode=mode,
            generation_scale=generation_scale,
            query_scale=None,
            reference_scale=reference_scale,
            canonical_query_scales=(),
            fallback=False,
            reason="queries have no scale-dependent substitution parameters",
        )
    if generation_scale is not None and generation_scale in canonical:
        return ScaleResolution(
            benchmark_id=benchmark_id,
            mode=mode,
            generation_scale=generation_scale,
            query_scale=generation_scale,
            reference_scale=reference_scale,
            canonical_query_scales=canonical,
            fallback=False,
            reason="query set pinned at the generation scale",
        )
    stated = "unknown" if generation_scale is None else f"SF{generation_scale}"
    pinned = ", ".join(f"SF{scale}" for scale in canonical)
    if mode == STRICT:
        raise ScaleMismatchError(
            f"{benchmark_id}: no query set is pinned at generation scale {stated} (pinned: {pinned}). "
            f"Use mode='{ALLOW_FALLBACK}' to run the fallback query set deliberately and record it."
        )
    fallback_scale = cls.QUERY_SET_FALLBACK_SCALE_FACTOR
    return ScaleResolution(
        benchmark_id=benchmark_id,
        mode=mode,
        generation_scale=generation_scale,
        query_scale=fallback_scale,
        reference_scale=reference_scale,
        canonical_query_scales=canonical,
        fallback=True,
        reason=(
            f"no query set pinned at generation scale {stated} (pinned: {pinned}); "
            f"using SF{fallback_scale} substitutions, so query selectivity does not match the data"
        ),
    )


def _reference_scale(benchmark_id: str, generation_scale: Optional[float]) -> Optional[float]:
    if benchmark_id != "dbolympics" or generation_scale is None:
        return None
    from ._resources import dbolympics_source_manifest

    return generation_scale if generation_scale in dbolympics_source_manifest()["reference_scales"] else None
