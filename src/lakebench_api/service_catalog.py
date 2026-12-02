"""The service catalog: everything a service needs to know about one LakeBench build, as one JSON document.

`build_service_catalog()` collects the engine and benchmark descriptors (with their config
JSON Schemas), the catalog providers, the qualification matrix and the dataset checks. It
uses only the ``describe_*`` functions, so it never imports an engine SDK and works in an
installation with no engine extras (the base runner image).

The document is deterministic for a given build: it carries no timestamps, keys are
sorted when serialized, and lists are sorted by ID. Each release publishes the document as
the ``lakebench-service-catalog.json`` asset, with ``images`` naming the runner image that
runs each engine, so a service can read it without Python or pulling any image.

With a ``dataset`` image, ``images.generators`` and ``images.loaders`` map every generator
(except those needing a caller-supplied executable, such as dbOlympics) and loader to it.

``engines[].dependencies.installed`` describes the environment that produced the
document. The release document is produced in the base image, where no engine SDK is
installed, so it is ``false`` for every engine there; ``images`` says where each engine runs.
"""

from __future__ import annotations

import json
import platform
from typing import Any, Mapping

from .descriptors import DESCRIPTOR_VERSION
from .qualification import to_document
from .registry import lakebench_version

SERVICE_CATALOG_FORMAT = "lakebench.service_catalog/1"

#: Key of the image without engine extras in an images mapping.
BASE_IMAGE_KEY = "base"
#: Key of the dataset image (generators + loaders, no engine SDK) in an images mapping.
DATASET_IMAGE_KEY = "dataset"


class ServiceCatalogError(ValueError):
    """The images mapping is malformed or does not cover every registered engine."""


def _engine_images(engines: list[dict[str, Any]], images: Mapping[str, Any]) -> dict[str, Any]:
    """Maps each engine to the image built with its install extra; every engine must have one."""
    if not isinstance(images, Mapping):
        raise ServiceCatalogError("images must be a JSON object mapping an extra (or 'base') to an image reference.")
    for key, ref in images.items():
        if not isinstance(key, str) or not isinstance(ref, str) or not ref.strip():
            raise ServiceCatalogError(f"images[{key!r}] must be a non-empty image reference string.")
    by_engine = {}
    missing = []
    for engine in engines:
        extra = engine["dependencies"]["install_extra"]
        ref = images.get(extra) if extra else images.get(BASE_IMAGE_KEY)
        if ref is None:
            missing.append(f"{engine['engine_id']} (extra {extra!r})")
            continue
        by_engine[engine["engine_id"]] = {"extra": extra, "image": ref}
    if missing:
        raise ServiceCatalogError("No image for engine(s): " + ", ".join(missing) + ".")
    result: dict[str, Any] = {"engines": by_engine}
    for key in (BASE_IMAGE_KEY, DATASET_IMAGE_KEY):
        if key in images:
            result[key] = images[key]
    return result


def _dataset_images(document: dict[str, Any], images: Mapping[str, Any]) -> None:
    """Generators and loaders run in the dataset image (one image generates and loads)."""
    ref = images.get(DATASET_IMAGE_KEY)
    if ref is None:
        return
    # Generators needing an executable the caller supplies (dbOlympics) are not runnable there.
    generators = sorted(
        g["generator_id"]
        for b in document["benchmarks"]
        for g in b.get("generators", ())
        if not g["requirements"]["external_executable"]
    )
    document["images"]["generators"] = {generator_id: ref for generator_id in generators}
    document["images"]["loaders"] = {loader["loader_id"]: ref for loader in document["loaders"]}


def build_service_catalog(images: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """Builds the ``lakebench.service_catalog/1`` document.

    ``images`` maps an engine extra (e.g. ``"e6data"``, ``"trino"``) and optionally
    ``"base"`` to an image reference, preferably pinned by digest. When given, every
    registered engine must have an image for its extra, or `ServiceCatalogError` is raised.
    """
    # Imported here because the package __init__ re-exports this module.
    from . import (
        describe_benchmarks,
        describe_catalogs,
        describe_compatibility,
        describe_dataset_checks,
        describe_engines,
        describe_loaders,
    )

    engines = [descriptor.to_dict() for descriptor in describe_engines()]
    document: dict[str, Any] = {
        "schema": SERVICE_CATALOG_FORMAT,
        "lakebench_version": lakebench_version(),
        "descriptor_version": DESCRIPTOR_VERSION,
        "generated_by": {
            "python": platform.python_version(),
            "installed_engines": sorted(e["engine_id"] for e in engines if e["dependencies"]["installed"]),
        },
        "engines": engines,
        "benchmarks": [descriptor.to_dict() for descriptor in describe_benchmarks()],
        "loaders": [descriptor.to_dict() for descriptor in describe_loaders()],
        "catalog_providers": [descriptor.to_dict() for descriptor in describe_catalogs()],
        "qualification": to_document(describe_compatibility()),
        "dataset_checks": describe_dataset_checks(),
    }
    if images is not None:
        document["images"] = _engine_images(engines, images)
        _dataset_images(document, images)
    return document


def dumps(document: Any) -> str:
    """Deterministic, readable JSON (sorted keys, two-space indent, trailing newline)."""
    return json.dumps(document, sort_keys=True, indent=2, ensure_ascii=True) + "\n"
