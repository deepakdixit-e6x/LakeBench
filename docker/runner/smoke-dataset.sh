#!/usr/bin/env bash
# Smoke test of a dataset runner image (release workflow, before pushing it):
# generate TPC-H SF0.01 with the bundled tpcgen-cli, load it as Delta and as Iceberg, verify both.
#   docker/runner/smoke-dataset.sh ghcr.io/<owner>/lakebench-runner:<version>-dataset
set -euo pipefail
ref="$1"
work="$(mktemp -d)" && chmod 777 "$work"
printf '%s' '{"schema":"lakebench.job/1","datagen":{"generator_id":"tpch_tpcgen","scale_factor":0.01,"target":"/work/raw"},"load":{"target":"/work/delta"},"verify":{}}' > "$work/delta.json"
printf '%s' '{"schema":"lakebench.job/1","load":{"loader_id":"pyiceberg","benchmark_id":"tpch","source":"/work/raw","target":"/work/iceberg"},"verify":{}}' > "$work/iceberg.json"
for job in delta iceberg; do
  docker run --rm -v "$work:/work" "$ref" run --job "/work/$job.json" --result "/work/$job-result.json"
  jq -e '.outcome == "completed" and (.datasets.loaded.tables | length) == 8 and .verification.status == "passed"' "$work/$job-result.json"
done
# The generator used the binary bundled for this image's architecture.
docker run --rm --entrypoint python "$ref" -c 'import platform, json, lakebench.datagen._tpcgen_cli as c; cli = c.TpcgenCli(); print(platform.machine(), json.dumps(cli.provenance["platform"]), cli.provenance["cli_version"])'
