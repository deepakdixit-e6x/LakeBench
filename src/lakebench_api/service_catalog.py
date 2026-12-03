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

The release base image also carries that mapping (``/opt/lakebench/images.json``), so
``describe catalog`` inside it reports ``images`` without an ``--images`` file.
"""

from __future__ import annotations

import json
import os
import platform
import warnings
from typing import Any, Mapping

from .descriptors import DESCRIPTOR_VERSION
from .qualification import to_document
from .registry import lakebench_version

SERVICE_CATALOG_FORMAT = "lakebench.service_catalog/1"

#: Key of the image without engine extras in an images mapping.
BASE_IMAGE_KEY = "base"
#: Key of the dataset image (generators + loaders, no engine SDK) in an images mapping.
DATASET_IMAGE_KEY = "dataset"
#: Environment variable overriding where the baked images file is read from.
IMAGES_FILE_ENV = "LAKEBENCH_IMAGES_FILE"
#: Where the release base image bakes its images file (docker/runner/Dockerfile, IMAGES_JSON).
DEFAULT_IMAGES_FILE = "/opt/lakebench/images.json"


class ServiceCatalogError(ValueError):
    """The images mapping is malformed or does not cover every registered engine."""


def _image_entries(images: Mapping[str, Any]) -> dict[str, dict[str, str]]:
    """Normalizes each images value to ``{"image": ref}`` plus ``"tag"`` when one is given.

    A value is either the image reference (preferably pinned by digest) or an object
    ``{"image": ref, "tag": name:tag}`` that also names the readable tag the image was pushed as.
    """
    if not isinstance(images, Mapping):
        raise ServiceCatalogError("images must be a JSON object mapping an extra (or 'base') to an image reference.")
    entries = {}
    for key, value in images.items():
        if not isinstance(key, str):
            raise ServiceCatalogError(f"images key {key!r} must be a string.")
        if not isinstance(value, Mapping):
            if not isinstance(value, str) or not value.strip():
                raise ServiceCatalogError(f"images[{key!r}] must be a non-empty image reference string.")
            entries[key] = {"image": value}
            continue
        entry = dict(value)
        unknown = set(entry) - {"image", "tag"}
        if unknown:
            raise ServiceCatalogError(f"images[{key!r}] has unknown field(s): {', '.join(sorted(map(str, unknown)))}.")
        if not isinstance(entry.get("image"), str) or not entry["image"].strip():
            raise ServiceCatalogError(f"images[{key!r}].image must be a non-empty image reference string.")
        if "tag" in entry and (not isinstance(entry["tag"], str) or not entry["tag"].strip()):
            raise ServiceCatalogError(f"images[{key!r}].tag must be a non-empty name:tag string.")
        entries[key] = entry
    return entries


def _engine_images(
    engines: list[dict[str, Any]], entries: Mapping[str, dict[str, str]], strict: bool = True
) -> dict[str, Any]:
    """Maps each engine to the image built with its install extra.

    ``strict``: every engine must have one (an explicit mapping); otherwise (the baked mapping)
    engines it does not cover are left out.
    """
    by_engine = {}
    missing = []
    for engine in engines:
        extra = engine["dependencies"]["install_extra"]
        entry = entries.get(extra) if extra else entries.get(BASE_IMAGE_KEY)
        if entry is None:
            missing.append(f"{engine['engine_id']} (extra {extra!r})")
            continue
        by_engine[engine["engine_id"]] = {"extra": extra, **entry}
    if missing and strict:
        raise ServiceCatalogError("No image for engine(s): " + ", ".join(missing) + ".")
    result: dict[str, Any] = {"engines": by_engine}
    for key in (BASE_IMAGE_KEY, DATASET_IMAGE_KEY):
        if key in entries:
            result[key] = entries[key]["image"]
    tags = {key: entry["tag"] for key, entry in entries.items() if "tag" in entry}
    if tags:
        # Readable name:tag per image key (base, dataset, each extra); `image` stays the pin.
        result["tags"] = tags
    return result


def _dataset_images(document: dict[str, Any], images: Mapping[str, dict[str, str]]) -> None:
    """Generators and loaders run in the dataset image (one image generates and loads)."""
    entry = images.get(DATASET_IMAGE_KEY)
    if entry is None:
        return
    ref = entry["image"]
    # Generators needing an executable the caller supplies (dbOlympics) are not runnable there.
    generators = sorted(
        g["generator_id"]
        for b in document["benchmarks"]
        for g in b.get("generators", ())
        if not g["requirements"]["external_executable"]
    )
    document["images"]["generators"] = {generator_id: ref for generator_id in generators}
    document["images"]["loaders"] = {loader["loader_id"]: ref for loader in document["loaders"]}


def bundled_images() -> dict[str, Any] | None:
    """The images mapping baked into this installation, or None when there is none.

    Release base images carry the dataset and engine images' references (digest + tag) in
    ``/opt/lakebench/images.json`` (``$LAKEBENCH_IMAGES_FILE`` overrides the path); the base
    image's own digest cannot be inside itself, so it is not in the file. Other images and
    installations have no such file. The mapping is optional, so a problem with it is a warning
    (and None), never an error.
    """
    override = os.environ.get(IMAGES_FILE_ENV)
    path = override or DEFAULT_IMAGES_FILE
    if not os.path.isfile(path):
        if override:
            warnings.warn(f"${IMAGES_FILE_ENV}={override} is not a file; catalog has no images.", stacklevel=2)
        return None
    try:
        with open(path, encoding="utf-8") as handle:
            images = json.load(handle)
        _image_entries(images)
    except (OSError, ValueError) as exc:  # ServiceCatalogError is a ValueError
        warnings.warn(f"Ignoring unreadable images file {path}: {exc}", stacklevel=2)
        return None
    return images


def build_service_catalog(images: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """Builds the ``lakebench.service_catalog/1`` document.

    ``images`` maps an engine extra (e.g. ``"e6data"``, ``"trino"``) and optionally
    ``"base"`` / ``"dataset"`` to an image reference, preferably pinned by digest, or to
    ``{"image": ref, "tag": name:tag}`` to also record the readable tag (reported under
    ``images.tags`` and ``images.engines.<id>.tag``). When given, every registered engine must
    have an image for its extra, or `ServiceCatalogError` is raised. Without ``images`` the
    mapping baked into the installation (`bundled_images`) is used, if there is one, and
    engines it does not cover are left out of ``images.engines``.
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
    strict = images is not None
    if images is None:
        images = bundled_images()
    if images is not None:
        entries = _image_entries(images)
        document["images"] = _engine_images(engines, entries, strict=strict)
        _dataset_images(document, entries)
    return document


def dumps(document: Any) -> str:
    """Deterministic, readable JSON (sorted keys, two-space indent, trailing newline)."""
    return json.dumps(document, sort_keys=True, indent=2, ensure_ascii=True) + "\n"
