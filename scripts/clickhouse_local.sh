#!/usr/bin/env bash
# Starts or stops a local ClickHouse server in Docker for tests/integration/test_clickhouse_live.py.
#
#   scripts/clickhouse_local.sh start   # then:
#   LAKEBENCH_CLICKHOUSE_URL=http://lakebench:lakebench@localhost:18123 \
#       uv run pytest tests/integration/test_clickhouse_live.py -v -s
#   scripts/clickhouse_local.sh stop
#
# The image tag is pinned to the version the adapter was qualified against
# (see docs/engines/clickhouse/README.md). The credentials are local test values only.
set -euo pipefail

IMAGE="${LAKEBENCH_CLICKHOUSE_IMAGE:-clickhouse/clickhouse-server:26.8.52.10}"
NAME="${LAKEBENCH_CLICKHOUSE_CONTAINER:-lakebench-clickhouse}"
PORT="${LAKEBENCH_CLICKHOUSE_PORT:-18123}"

case "${1:-}" in
  start)
    docker run -d --rm --name "$NAME" -p "127.0.0.1:${PORT}:8123" \
      -e CLICKHOUSE_USER=lakebench -e CLICKHOUSE_PASSWORD=lakebench \
      -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 \
      --ulimit nofile=262144:262144 "$IMAGE" >/dev/null
    for _ in $(seq 1 60); do
      if curl -sf "http://localhost:${PORT}/ping" >/dev/null; then
        echo "ClickHouse ${IMAGE} ready: LAKEBENCH_CLICKHOUSE_URL=http://lakebench:lakebench@localhost:${PORT}"
        exit 0
      fi
      sleep 1
    done
    echo "ClickHouse did not become ready" >&2
    exit 1
    ;;
  stop)
    docker stop "$NAME" >/dev/null
    ;;
  *)
    echo "usage: $0 start|stop" >&2
    exit 2
    ;;
esac
