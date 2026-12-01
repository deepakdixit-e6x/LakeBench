"""Service-facing description of dataset manifests and checks (tasks 6.1, 6.3).

The manifest, scale resolver and checks live in core `lakebench.dataset`; this module
only publishes what a service needs to build forms and validate stored manifests.
"""

from __future__ import annotations

from typing import Any

from lakebench.dataset import FORMATS, IDENTITY_FIELDS, MANIFEST_SCHEMA, SCALE_MODES, describe_checks


def describe_dataset_checks() -> dict[str, Any]:
    """Manifest schema version, identity fields, formats, scale modes and the available checks."""
    description = describe_checks()
    description.update(
        manifest_schema=MANIFEST_SCHEMA,
        manifest_identity_fields=list(IDENTITY_FIELDS),
        formats=list(FORMATS),
        scale_modes=list(SCALE_MODES),
    )
    return description
