"""Dataset job with the real bundled tpcgen-cli: generate TPC-H SF0.01, then load it as Delta.

Runs where the bundled generator exists (`PLATFORM_DIRECTORIES`); CI runs it in the DuckDB and
arm64 lanes.
"""

import platform
import sys

import pytest

from lakebench.datagen._tpcgen_cli import PLATFORM_DIRECTORIES

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(sys.version_info < (3, 10), reason="lakebench_api requires Python 3.10+"),
    pytest.mark.skipif(
        (platform.system().lower(), platform.machine().lower()) not in PLATFORM_DIRECTORIES,
        reason="no bundled tpcgen-cli for this platform",
    ),
]


def test_generate_and_load_tpch(tmp_path):
    deltalake = pytest.importorskip("deltalake")
    from lakebench_api.runner import run_job

    events = []
    result = run_job(
        {
            "schema": "lakebench.job/1",
            "datagen": {"generator_id": "tpch_tpcgen", "scale_factor": 0.01, "target": str(tmp_path / "raw")},
            "load": {"target": str(tmp_path / "delta")},
            "cleanup_generated": True,
        },
        observer=events.append,
    )
    assert result["outcome"] == "completed", result.get("error")
    generated, loaded = result["datasets"]["generated"], result["datasets"]["loaded"]
    assert generated["generator"]["name"] == "tpcgen-cli" and generated["generation_scale"] == 0.01
    rows = {table["name"]: table["row_count"] for table in loaded["tables"]}
    # Exact TPC-H counts at SF0.01 (checked by the loader before committing).
    assert rows["region"] == 5 and rows["nation"] == 25 and rows["lineitem"] > 0 and len(rows) == 8
    assert deltalake.DeltaTable(str(tmp_path / "delta" / "lineitem")).to_pyarrow_table().num_rows == rows["lineitem"]
    assert not (tmp_path / "raw").exists()
    assert [e.payload["status"] for e in events][-1] == "completed"
