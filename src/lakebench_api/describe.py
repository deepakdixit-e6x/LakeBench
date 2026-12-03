"""``describe`` command: prints LakeBench discovery data as JSON, without engine SDKs.

    python -m lakebench_api describe catalog [--images images.json] [--output FILE]
    python -m lakebench_api describe engines | benchmarks | generators | loaders | catalog-providers | qualification | dataset-checks
    python -m lakebench_api describe queries --benchmark tpch --scale 1000 [--engine e6data] [--mode power_test]
        [--catalog C --schema S] [--query q1 --query q2] [--sequence stream_7] [--query-set PATH]
        [--output-dir DIR]   (NNN_<id>.sql per query plus sequence.json)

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
from typing import Any, Callable, Mapping, Optional, Sequence

from . import (
    describe_benchmarks,
    describe_catalogs,
    describe_compatibility,
    describe_dataset_checks,
    describe_engines,
    describe_generators,
    describe_loaders,
    describe_queries,
    describe_query_set_format,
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
    "query-set-format": describe_query_set_format,
    "catalog-providers": lambda: [d.to_dict() for d in describe_catalogs()],
    "qualification": lambda: to_document(describe_compatibility()),
    "dataset-checks": describe_dataset_checks,
}


class OutputDirectoryError(ValueError):
    """The output directory holds files that are not a previous ``--output-dir`` result."""


def write_query_files(document: Mapping[str, Any], directory: str) -> list[str]:
    """Writes ``NNN_<id>.sql`` per query (rendered SQL if present, else source) and ``sequence.json``.

    Files are written to a temporary folder next to ``directory`` and swapped in at the end, so
    a failure leaves no partial result. ``directory`` must be new, empty, or a previous result
    (it holds ``sequence.json``), which is replaced as a whole.
    """
    import shutil

    target = os.path.abspath(directory)
    if os.path.exists(target):
        if not os.path.isdir(target):
            raise OutputDirectoryError(f"{directory} is not a directory")
        entries = os.listdir(target)
        if entries and "sequence.json" not in entries:
            raise OutputDirectoryError(f"{directory} is not empty and is not a previous --output-dir result")
    parent = os.path.dirname(target)
    os.makedirs(parent, exist_ok=True)
    staging = tempfile.mkdtemp(prefix=".describe-queries-", dir=parent)
    try:
        width = max(3, len(str(len(document["queries"]))))
        written = []
        for query in document["queries"]:
            name = f"{query['position']:0{width}d}_{query['query_id']}.sql"
            text = query["rendered_sql"] if query.get("rendered_sql") is not None else query["source_sql"]
            with open(os.path.join(staging, name), "w", encoding="utf-8", newline="\n") as handle:
                handle.write(text.rstrip("\n") + "\n")
            written.append(name)
        index = {key: value for key, value in document.items() if key != "queries"}
        index["files"] = [
            {
                "file": name,
                "query_id": query["query_id"],
                "position": query["position"],
                "progress": query.get("progress"),
                "source_sha256": query["source_sha256"],
                "rendered": query.get("rendered_sql") is not None,
            }
            for name, query in zip(written, document["queries"])
        ]
        with open(os.path.join(staging, "sequence.json"), "w", encoding="utf-8") as handle:
            handle.write(dumps(index))
        os.chmod(staging, 0o755)  # mkdtemp creates 0700; query files are not secret
        if os.path.exists(target):
            shutil.rmtree(target)  # empty, or a previous result (checked above)
        os.replace(staging, target)
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    return written


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m lakebench_api describe",
        description="Print LakeBench discovery data as JSON (no engine SDKs needed).",
    )
    parser.add_argument(
        "what", choices=["catalog", "queries", *SECTIONS], help="'catalog' prints the whole service catalog."
    )
    parser.add_argument(
        "--images",
        help=(
            "catalog only: JSON file mapping each engine extra (and optionally 'base', 'dataset') to its "
            'runner image reference, or to {"image": <reference>, "tag": <name:tag>}. '
            "Default: the file in $LAKEBENCH_IMAGES_FILE (baked into release base images), if present."
        ),
    )
    parser.add_argument("--output", help="Write to this file instead of stdout.")
    queries = parser.add_argument_group("queries", "Options for 'describe queries'.")
    queries.add_argument("--benchmark", help="Benchmark ID (tpch, tpcds, clickbench, dbolympics).")
    queries.add_argument("--scale", type=float, help="The data's generation scale (omit for ClickBench).")
    queries.add_argument("--engine", help="Engine ID to render the SQL for (omit for canonical text only).")
    queries.add_argument("--mode", default="query", choices=["query", "power_test"], help="Execution order.")
    queries.add_argument("--catalog", help="Catalog to qualify table names with when rendering.")
    queries.add_argument("--schema", help="Schema to qualify table names with when rendering.")
    queries.add_argument("--query", action="append", help="Only this query ID (repeatable).")
    queries.add_argument("--query-set", help="A custom query set (folder or zip) instead of the built-in queries.")
    queries.add_argument("--sequence", help="A query sequence id (query, stream_<n>; see describe benchmarks).")
    queries.add_argument(
        "--output-dir",
        help="Also write one .sql file per query (NNN_<id>.sql, rendered SQL when --engine is given) and "
        "sequence.json to this folder.",
    )
    args = parser.parse_args(argv)

    query_flags = ("benchmark", "scale", "engine", "catalog", "schema", "query", "query_set", "sequence", "output_dir")
    if args.what == "queries":
        if not args.benchmark:
            parser.error("describe queries needs --benchmark.")
    elif any(getattr(args, name) is not None for name in query_flags) or args.mode != "query":
        parser.error(
            "--benchmark/--scale/--engine/--mode/--catalog/--schema/--query/--query-set/--sequence/--output-dir "
            "apply to 'queries' only."
        )

    if args.images and args.what != "catalog":
        parser.error("--images applies to 'catalog' only.")
    try:
        if args.what == "catalog":
            images = None
            if args.images:
                with open(args.images, encoding="utf-8") as handle:
                    images = json.load(handle)
            document = build_service_catalog(images)
        elif args.what == "queries":
            scale = args.scale
            if scale is not None and scale.is_integer():
                scale = int(scale)
            document = describe_queries(
                args.benchmark,
                scale=scale,
                engine_id=args.engine,
                mode=args.mode,
                catalog=args.catalog,
                schema=args.schema,
                queries=args.query,
                query_set=args.query_set,
                sequence=args.sequence,
            ).to_dict()
        else:
            document = SECTIONS[args.what]()
    except (OSError, ValueError) as error:  # ValueError: bad JSON, bad UTF-8, ServiceCatalogError
        print(f"Invalid input: {error}", file=sys.stderr)
        return EXIT_INVALID_INPUT

    if args.what == "queries" and args.output_dir:
        try:
            write_query_files(document, args.output_dir)
        except OutputDirectoryError as error:
            print(f"Invalid input: {error}", file=sys.stderr)
            return EXIT_INVALID_INPUT
        except OSError as error:
            print(f"Could not write output: {error}", file=sys.stderr)
            return EXIT_OUTPUT_ERROR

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
