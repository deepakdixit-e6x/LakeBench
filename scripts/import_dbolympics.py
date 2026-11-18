"""Import immutable dbOlympics resources from the pinned upstream checkout."""

import argparse
import hashlib
import io
import json
import subprocess
import tarfile
import zipfile
from pathlib import Path

UPSTREAM_COMMIT = "0526939d825d3d613318ec33a63d9aed7423ce07"
DESTINATION = Path(__file__).resolve().parents[1] / "src/lakebench/benchmarks/dbolympics/resources"


def import_resources(checkout: Path, destination: Path = DESTINATION):
    commit = subprocess.check_output(["git", "-C", str(checkout), "rev-parse", "HEAD"], text=True).strip()
    if commit != UPSTREAM_COMMIT:
        raise ValueError(f"Expected upstream commit {UPSTREAM_COMMIT}, got {commit}.")
    # Never import local edits under a supposedly immutable upstream revision.
    dirty = subprocess.check_output(
        ["git", "-C", str(checkout), "status", "--porcelain", "--untracked-files=no"], text=True
    )
    if dirty.strip():
        raise ValueError("Upstream checkout has tracked modifications.")
    destination.mkdir(parents=True, exist_ok=True)
    files = [
        "LICENSE",
        "schema/schema.json",
        "schema/ddl/standard.sql",
        "schema/ddl/duckdb.sql",
        "schema/LICENSE-heron",
        "schema/NOTICE-heron",
        "schema/README.md",
        "bench/src/dialect.rs",
        "bench/src/check.rs",
        "docs/DIALECTS.md",
        "docs/NUMERICS.md",
        "docs/RUNNER.md",
        "systems/duckdb/system.toml",
    ]
    files.extend(f"workload/queries/q{number:03}.sql" for number in range(1, 410))
    # Read Git blobs, not working-tree bytes: core.autocrlf must not change the
    # canonical resource hashes when this importer runs on Windows.
    archived = subprocess.check_output(
        ["git", "-C", str(checkout), "archive", "--format=tar", commit, *files, "workload/results"]
    )
    with tarfile.open(fileobj=io.BytesIO(archived)) as source_archive:
        source_files = {
            member.name: source_archive.extractfile(member).read() for member in source_archive if member.isfile()
        }
    hashes = {}
    for relative in files:
        target = destination / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(source_files[relative])
        hashes[relative] = hashlib.sha256(source_files[relative]).hexdigest()
    for scale in (1, 10, 100, 1000):
        relative = f"references/sf{scale}.zip"
        target = destination / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        prefix = f"workload/results/sf{scale}/through-2025-Q4/"
        with zipfile.ZipFile(target, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=9) as archive:
            for name in sorted(name for name in source_files if name.startswith(prefix)):
                info = zipfile.ZipInfo(name[len(prefix) :], date_time=(1980, 1, 1, 0, 0, 0))
                info.compress_type = zipfile.ZIP_DEFLATED
                info.create_system = 3
                info.external_attr = 0o100644 << 16
                archive.writestr(info, source_files[name])
        hashes[relative] = hashlib.sha256(target.read_bytes()).hexdigest()
    manifest = {
        "upstream_repository": "https://github.com/dbolympics/dbolympics",
        "upstream_commit": commit,
        "query_count": 409,
        "table_count": 251,
        "snapshot": "through-2025-Q4",
        "reference_scales": [1, 10, 100, 1000],
        "license": "MIT; schema derived from heron under Apache-2.0",
        "sha256": hashes,
    }
    (destination / "source_manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("checkout", type=Path)
    import_resources(parser.parse_args().checkout)
