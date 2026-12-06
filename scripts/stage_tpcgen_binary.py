"""Stages a tpcgen-cli binary from an upstream tpcgen-cli wheel into native/tpcgen/<platform>/.

    python scripts/stage_tpcgen_binary.py --platform linux-aarch64 --license LICENSE \
        --wheel tpcgen_cli-4.0.0-py3-none-manylinux_2_17_aarch64.manylinux2014_aarch64.whl

Writes the binary and its provenance.json (release, commit, wheel and binary SHA-256). The
binary is run (``--version``, ``tpcds --help``) when it can execute on this host; pass
``--skip-smoke-test`` for another platform's binary and give ``--cli-version`` instead.
"""

import argparse
import hashlib
import json
import stat
import subprocess
import zipfile
from pathlib import Path
from typing import List, Optional

UPSTREAM_REPOSITORY = "https://github.com/datafusion-contrib/tpcgen-rs"
UPSTREAM_RELEASE = "v4.0.0"
UPSTREAM_COMMIT = "2a9b8868aa1006aded4176abff45318a9e808ba4"
#: Directory under native/tpcgen -> binary name.
PLATFORMS = {
    "linux-x86_64": "tpcgen-cli",
    "linux-aarch64": "tpcgen-cli",
    "macos-arm64": "tpcgen-cli",
    "windows-x86_64": "tpcgen-cli.exe",
}
ROOT = Path(__file__).resolve().parents[1]


def extract_binary(wheel_path: Path, output_directory: Path, binary_name: str) -> Path:
    with zipfile.ZipFile(wheel_path) as wheel:
        candidates = [name for name in wheel.namelist() if name.endswith(f"/scripts/{binary_name}")]
        if len(candidates) != 1:
            raise RuntimeError(f"Expected one {binary_name} script in {wheel_path}, found {len(candidates)}.")
        binary_path = output_directory / binary_name
        binary_path.write_bytes(wheel.read(candidates[0]))

    binary_path.chmod(binary_path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return binary_path


def run_smoke_test(binary_path: Path) -> str:
    version = subprocess.run(
        [str(binary_path), "--version"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()
    subprocess.run(
        [str(binary_path), "tpcds", "--help"],
        capture_output=True,
        text=True,
        check=True,
    )
    return version


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as file_handle:
        for chunk in iter(lambda: file_handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def main(argv: Optional[List[str]] = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--wheel", type=Path, required=True, help="Upstream tpcgen-cli wheel for --platform.")
    parser.add_argument("--platform", choices=sorted(PLATFORMS), required=True)
    parser.add_argument("--license", type=Path, help="Upstream LICENSE; copied to native/tpcgen/LICENSE.tpcgen-rs.")
    parser.add_argument("--skip-smoke-test", action="store_true", help="The binary cannot run on this host.")
    parser.add_argument("--cli-version", help="Version text (`tpcgen-cli --version`) when not smoke-tested.")
    args = parser.parse_args(argv)
    if args.skip_smoke_test and not args.cli_version:
        parser.error("--skip-smoke-test needs --cli-version.")

    output_directory = ROOT / "native" / "tpcgen" / args.platform
    output_directory.mkdir(parents=True, exist_ok=True)
    binary_path = extract_binary(args.wheel, output_directory, PLATFORMS[args.platform])
    version = args.cli_version if args.skip_smoke_test else run_smoke_test(binary_path)
    if args.license:
        (ROOT / "native" / "tpcgen" / "LICENSE.tpcgen-rs").write_bytes(args.license.read_bytes())

    provenance = {
        "repository": UPSTREAM_REPOSITORY,
        "release": UPSTREAM_RELEASE,
        "commit": UPSTREAM_COMMIT,
        "cli_version": version,
        "platform": args.platform,
        "binary_name": binary_path.name,
        "binary_sha256": sha256(binary_path),
        "upstream_wheel": args.wheel.name,
        "upstream_wheel_sha256": sha256(args.wheel),
        "smoke_tested": not args.skip_smoke_test,
    }
    provenance_path = output_directory / "provenance.json"
    provenance_path.write_text(json.dumps(provenance, indent=2) + "\n", encoding="utf-8")

    print(f"binary={binary_path}")
    print(f"provenance={provenance_path}")


if __name__ == "__main__":
    main()
