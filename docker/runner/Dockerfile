# LakeBench runner image (task 7.3).
#
# One image per engine profile keeps heavy SDKs out of unrelated runners (LB-EXT-03):
#   docker build -f docker/runner/Dockerfile --build-arg EXTRAS=duckdb -t lakebench-runner:duckdb .
#   docker build -f docker/runner/Dockerfile --build-arg EXTRAS=e6data -t lakebench-runner:e6data .
# EXTRAS is a space-separated list. Left empty (the default) it builds the base image: LakeBench
# and the API layer with no engine SDK, which still answers every `describe` call:
#   docker build -f docker/runner/Dockerfile -t lakebench-runner:base .
#   docker run --rm lakebench-runner:base describe catalog
#
# Run a job (`run` may be omitted; secrets come from the environment, referenced in the job as {"$env": "NAME"}):
#   docker run --rm -v "$PWD/jobs:/jobs" -e E6DATA_TOKEN lakebench-runner:e6data \
#     run --job /jobs/job.json --events /jobs/events.jsonl --result /jobs/result.json
#
# The container stops gracefully on SIGTERM (docker stop): the running query is cancelled
# where the engine supports it, completed attempts are kept, and the exit code is 3.

ARG PYTHON_VERSION=3.11
FROM python:${PYTHON_VERSION}-slim AS build

ARG EXTRAS=""
COPY --from=ghcr.io/astral-sh/uv:0.12.23 /uv /usr/local/bin/uv
WORKDIR /src
COPY pyproject.toml uv.lock README.md LICENSE THIRD-PARTY-NOTICES.md hatch_build.py ./
COPY src ./src
COPY native ./native
# Install exactly the locked versions of the requested extras plus the API layer.
RUN extra_args="--extra api"; for extra in ${EXTRAS}; do extra_args="$extra_args --extra $extra"; done \
 && uv export --locked --no-dev --no-emit-project $extra_args -o /tmp/requirements.txt \
 && uv venv /opt/venv \
 && VIRTUAL_ENV=/opt/venv uv pip install --no-cache -r /tmp/requirements.txt \
 && VIRTUAL_ENV=/opt/venv uv pip install --no-cache --no-deps .

FROM python:${PYTHON_VERSION}-slim
ARG EXTRAS=""
LABEL org.opencontainers.image.title="lakebench-runner" \
      org.opencontainers.image.description="LakeBench job runner (extras: ${EXTRAS:-none})"
COPY --from=build /opt/venv /opt/venv
ENV PATH="/opt/venv/bin:${PATH}" PYTHONUNBUFFERED=1
# IMAGES_JSON (release base image only): the other runner images' references, written to
# /opt/lakebench/images.json, so `describe catalog` reports images.* without an --images file.
# Left empty (every other image, local builds) no file is written and the catalog has no images.
ARG IMAGES_JSON=""
RUN if [ -n "$IMAGES_JSON" ]; then mkdir -p /opt/lakebench && printf '%s' "$IMAGES_JSON" > /opt/lakebench/images.json; fi
RUN useradd --create-home --uid 10001 runner
USER runner
WORKDIR /home/runner
ENTRYPOINT ["python", "-m", "lakebench_api"]
