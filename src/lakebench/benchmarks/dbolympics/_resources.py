import importlib.resources
import json
from functools import lru_cache

PACKAGE = "lakebench.benchmarks.dbolympics.resources"


def resource_bytes(relative: str) -> bytes:
    if hasattr(importlib.resources, "files"):  # Python 3.9+
        return importlib.resources.files(PACKAGE).joinpath(relative).read_bytes()
    with importlib.resources.path(PACKAGE, "source_manifest.json") as manifest:
        return manifest.parent.joinpath(relative).read_bytes()


@lru_cache(maxsize=1)
def source_manifest() -> dict:
    return json.loads(resource_bytes("source_manifest.json"))


@lru_cache(maxsize=1)
def source_schema() -> dict:
    return json.loads(resource_bytes("schema/schema.json"))
