"""Run dbOlympics queries on an existing, fully loaded 2025-Q4 e6data snapshot.

Example:
    uv run --extra e6data python scripts/run_e6data_dbolympics.py --catalog CATALOG --scale-factor 1000

Set E6DATA_HOST, E6DATA_USERNAME and E6DATA_TOKEN. Use --validate to check the
seed-42 reference results, or --render-dir to inspect SQL without connecting.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path

logger = logging.getLogger(__name__)


def positive_int(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("Must be a positive integer.")
    return number


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--catalog", default=os.environ.get("E6DATA_CATALOG"))
    parser.add_argument("--schema", help="Default: dbolympics_sf<SCALE>_delta.")
    parser.add_argument("--host", default=os.environ.get("E6DATA_HOST"))
    parser.add_argument("--username", default=os.environ.get("E6DATA_USERNAME"))
    parser.add_argument("--scale-factor", type=positive_int, default=1)
    parser.add_argument("--queries", nargs="+", help="Subset, e.g. q001 q010; default: all 409 queries.")
    parser.add_argument("--validate", action="store_true", help="Compare to pinned seed-42, through-2025-Q4 results.")
    parser.add_argument("--iterations", type=positive_int, default=1)
    parser.add_argument("--port", type=positive_int, default=443)
    parser.add_argument("--insecure", action="store_true", help="Disable TLS; normally used with --port 80.")
    parser.add_argument("--cluster-name")
    parser.add_argument("--ssl-cert", type=Path)
    parser.add_argument(
        "--output", type=Path, help="JSON report; default: reports/e6data/dbolympics_sf<SCALE>_<timestamp>.json."
    )
    parser.add_argument(
        "--render-dir", type=Path, help="Only write rendered SQL to this directory; no credentials or cluster required."
    )
    args = parser.parse_args(argv)
    from lakebench.benchmarks import DBOlympics
    from lakebench.engines import E6Data

    args.schema = args.schema or f"dbolympics_sf{args.scale_factor}_delta"
    queries = args.queries or DBOlympics.QUERY_REGISTRY
    if set(queries) - set(DBOlympics.QUERY_REGISTRY):
        parser.error("Use canonical query IDs q001 through q409.")
    if args.validate and args.scale_factor not in (1, 10, 100, 1000):
        parser.error("Pinned references are available for SF1, SF10, SF100 and SF1000.")
    if not args.catalog or not args.catalog.strip():
        parser.error("Supply --catalog or E6DATA_CATALOG.")
    if args.render_dir:
        args.render_dir.mkdir(parents=True, exist_ok=True)
        for name in queries:
            sql = DBOlympics.render_query(name, E6Data, catalog=args.catalog, schema=args.schema)
            (args.render_dir / f"{name}.sql").write_text(sql + "\n", encoding="utf-8")
        print(f"Rendered {len(queries)} queries to {args.render_dir}")
        return 0
    for name in ("host", "username"):
        if not getattr(args, name) or not getattr(args, name).strip():
            parser.error(f"Supply --{name} or E6DATA_{name.upper()}.")
    if not os.environ.get("E6DATA_TOKEN", "").strip():
        parser.error("Set E6DATA_TOKEN.")
    if args.port > 65535:
        parser.error("--port must be between 1 and 65535.")
    if args.ssl_cert and not args.ssl_cert.is_file():
        parser.error("--ssl-cert must point to an existing PEM certificate file.")

    started = datetime.now(timezone.utc)
    output = (
        args.output
        or Path("reports/e6data") / f"dbolympics_sf{args.scale_factor}_{started.strftime('%Y%m%dT%H%M%S%fZ')}.json"
    )
    output.parent.mkdir(parents=True, exist_ok=True)
    report = {
        "benchmark": "DBOlympics",
        "upstream_commit": DBOlympics.VERSION,
        "snapshot": "through-2025-Q4",
        "methodology": "query-only snapshot",
        "scale_factor": args.scale_factor,
        "catalog": args.catalog,
        "schema": args.schema,
        "host": args.host,
        "port": args.port,
        "secure": not args.insecure,
        "validate": args.validate,
        "queries": queries,
        "requested_iterations": args.iterations,
        "completed_iterations": 0,
        "completed": False,
        "started_at": started.isoformat(),
        "results": [],
    }
    options = {}
    if args.cluster_name:
        options["cluster_name"] = args.cluster_name
    if args.ssl_cert:
        options["ssl_cert"] = str(args.ssl_cert)
    with E6Data(
        host=args.host,
        username=args.username,
        password=os.environ["E6DATA_TOKEN"],
        catalog_name=args.catalog,
        schema_name=args.schema,
        port=args.port,
        secure=not args.insecure,
        connection_options=options,
    ) as engine:
        benchmark = DBOlympics(
            engine,
            scenario_name=f"e6data-dbolympics-sf{args.scale_factor}-delta",
            scale_factor=args.scale_factor,
            query_list=queries,
            validate=args.validate,
        )
        try:
            for iteration in range(1, args.iterations + 1):
                start_index = len(benchmark.results)
                logger.info("Run %s/%s", iteration, args.iterations)
                try:
                    benchmark.run()
                finally:
                    report["results"].extend(
                        {**result, "runner_iteration": iteration} for result in benchmark.results[start_index:]
                    )
                    output.write_text(json.dumps(report, indent=2, default=str) + "\n", encoding="utf-8")
                report["completed_iterations"] = iteration
            report["completed"] = True
        finally:
            report["finished_at"] = datetime.now(timezone.utc).isoformat()
            output.write_text(json.dumps(report, indent=2, default=str) + "\n", encoding="utf-8")
            logger.info("Results saved to %s", output.resolve())
    failed = sum(not result["success"] for result in report["results"])
    logger.info(
        "Finished: %s queries, %s failed; validation %s",
        len(report["results"]),
        failed,
        "enabled" if args.validate else "unchecked",
    )
    return int(failed > 0)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    raise SystemExit(main())
