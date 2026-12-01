"""`lakebench_api.describe_dataset_checks()` (tasks 6.1, 6.3)."""

import json

import pytest

api = pytest.importorskip("lakebench_api", reason="lakebench_api requires Python 3.10+")


def test_describe_dataset_checks_is_json_and_names_levels_and_manifest_schema():
    description = api.describe_dataset_checks()
    assert json.loads(json.dumps(description)) == description
    assert description["manifest_schema"] == "lakebench.dataset/1"
    assert description["levels"] == ["completeness", "schema", "row_count", "content"]
    assert description["statuses"] == ["passed", "failed", "not_applicable", "error"]
    assert description["scale_modes"] == ["strict", "allow_fallback"]
    assert "generation_scale" in description["manifest_identity_fields"]
    assert "location" not in description["manifest_identity_fields"]
