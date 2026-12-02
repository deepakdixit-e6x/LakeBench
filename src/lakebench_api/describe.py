"""``describe`` command: prints LakeBench discovery data as JSON, without engine SDKs.

    python -m lakebench_api describe catalog [--images images.json] [--output FILE]
    python -m lakebench_api describe engines | benchmarks | catalog-providers | qualification | dataset-checks

Works in an installation with no engine extras (the base runner image): every section
comes from the ``describe_*`` functions, which never import SDKs, connect or read
credentials. Output is deterministic JSON. Exit codes: 0 written, 4 invalid input
(an unreadable or incomplete ``--images`` file), 5 output could not be written.
"""

from __future__ import annotations

import argparse
import json
import sys
from typing import Any, Callable, Optional, Sequence

from . import (
    describe_benchmarks,
    describe_catalogs,
    describe_compatibility,
    describe_dataset_checks,
    describe_engines,
)
from .qualification import to_document
from .service_catalog import ServiceCatalogError, build_service_catalog, dumps

EXIT_OK = 0
EXIT_INVALID_INPUT = 4
EXIT_OUTPUT_ERROR = 5


SECTIONS: dict[str, Callable[[], Any]] = {
    "engines": lambda: [d.to_dict() for d in describe_engines()],
    "benchmarks": lambda: [d.to_dict() for d in describe_benchmarks()],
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
    except (OSError, json.JSONDecodeError, ServiceCatalogError) as error:
        print(f"Invalid input: {error}", file=sys.stderr)
        return EXIT_INVALID_INPUT

    text = dumps(document)
    try:
        if args.output:
            with open(args.output, "w", encoding="utf-8") as handle:
                handle.write(text)
        else:
            sys.stdout.write(text)
            sys.stdout.flush()
    except OSError as error:
        print(f"Could not write output: {error}", file=sys.stderr)
        return EXIT_OUTPUT_ERROR
    return EXIT_OK


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
