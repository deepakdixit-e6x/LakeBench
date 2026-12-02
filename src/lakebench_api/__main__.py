"""``python -m lakebench_api``: the runner image entrypoint.

python -m lakebench_api describe ...      discovery JSON, no engine SDKs needed
python -m lakebench_api run --job ...     run a job file
python -m lakebench_api --job ...         same as ``run`` (the original image interface)
"""

import sys

USAGE = (
    "usage: python -m lakebench_api {describe,run,validate-query-set} ...\n"
    "       python -m lakebench_api --job JOB [--events FILE] [--result FILE]\n"
)


def main(argv=None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    if argv and argv[0] == "validate-query-set":
        from .query_sets import main as validate_main

        return validate_main(argv[1:])
    if argv and argv[0] == "describe":
        from .describe import main as describe_main

        return describe_main(argv[1:])
    if argv[:1] in (["-h"], ["--help"]):
        sys.stdout.write(USAGE)
        return 0
    if argv and argv[0] == "run":
        argv = argv[1:]
    elif not argv or not argv[0].startswith("-"):
        sys.stderr.write(USAGE)
        return 2
    import logging

    from .runner import main as run_main

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    return run_main(argv, prog="python -m lakebench_api run")


if __name__ == "__main__":
    sys.exit(main())
