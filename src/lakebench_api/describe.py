"""``describe`` command: prints LakeBench discovery data as JSON, without engine SDKs.

    python -m lakebench_api describe catalog [--images images.json] [--output FILE]
    python -m lakebench_api describe engines | benchmarks | generators | loaders | catalog-providers | qualification | dataset-checks

Works in an installation with no engine extras (the base runner image): every section
comes from the ``describe_*`` functions, which never import SDKs, connect or read
credentials. Output is deterministic JSON; ``--output`` replaces the file atomically. Exit codes: 0 written
(or the reader of stdout closed early), 4 invalid input (an unreadable, malformed or incomplete
``--images`` file), 5 output could not be written.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import sys
import tempfile
from typing import Any, Callable, Optional, Sequence

from . import (
    describe_benchmarks,
    describe_catalogs,
    describe_compatibility,
    describe_dataset_checks,
    describe_engines,
    describe_generators,
    describe_loaders,
)
from .qualification import to_document
from .service_catalog import build_service_catalog, dumps

EXIT_OK = 0
EXIT_INVALID_INPUT = 4
EXIT_OUTPUT_ERROR = 5


SECTIONS: dict[str, Callable[[], Any]] = {
    "engines": lambda: [d.to_dict() for d in describe_engines()],
    "benchmarks": lambda: [d.to_dict() for d in describe_benchmarks()],
    "generators": lambda: [d.to_dict() for d in describe_generators()],
    "loaders": lambda: [d.to_dict() for d in describe_loaders()],
    "catalog-providers": lambda: [d.to_dict() for d in describe_catalogs()],
    "qualification": lambda: to_document(describe_compatibility()),
    "dataset-checks": describe_dataset_checks,
}


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m lakebench_api describe",
        description="Print LakeBench discovery data as JSON (no engine SDKs needed).",
    )
    parser.add_argument("what", choices=["catalog", *SECTIONS], help="'catalog' prints the whole service catalog.")
    parser.add_argument(
        "--images",
        help="catalog only: JSON file mapping each engine extra (and optionally 'base') to its runner image.",
    )
    parser.add_argument("--output", help="Write to this file instead of stdout.")
    args = parser.parse_args(argv)

    if args.images and args.what != "catalog":
        parser.error("--images applies to 'catalog' only.")
    try:
        if args.what == "catalog":
            images = None
            if args.images:
                with open(args.images, encoding="utf-8") as handle:
                    images = json.load(handle)
            document = build_service_catalog(images)
        else:
            document = SECTIONS[args.what]()
    except (OSError, ValueError) as error:  # ValueError: bad JSON, bad UTF-8, ServiceCatalogError
        print(f"Invalid input: {error}", file=sys.stderr)
        return EXIT_INVALID_INPUT

    text = dumps(document)
    if args.output:
        # Write to a temporary file in the same directory, then rename: a failed write never
        # leaves a truncated document behind for a later step to read.
        directory = os.path.dirname(os.path.abspath(args.output))
        try:
            fd, tmp = tempfile.mkstemp(prefix=".describe-", suffix=".tmp", dir=directory)
            try:
                with os.fdopen(fd, "w", encoding="utf-8") as handle:
                    handle.write(text)
                os.chmod(tmp, 0o644)  # mkstemp creates 0600; the catalog is not secret
                os.replace(tmp, args.output)
            except BaseException:
                with contextlib.suppress(OSError):
                    os.unlink(tmp)
                raise
        except OSError as error:
            print(f"Could not write output: {error}", file=sys.stderr)
            return EXIT_OUTPUT_ERROR
        return EXIT_OK
    try:
        sys.stdout.write(text)
        sys.stdout.flush()
    except BrokenPipeError:
        # The reader closed early (e.g. `| head`): not an error. Point stdout at devnull so the
        # interpreter's final flush does not report the broken pipe again.
        os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())
    except OSError as error:
        print(f"Could not write output: {error}", file=sys.stderr)
        return EXIT_OUTPUT_ERROR
    return EXIT_OK


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
