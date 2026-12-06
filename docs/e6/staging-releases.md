# e6-staging builds and releases

`e6-staging` is the integration branch for e6 work on LakeBench and the source of the
deployable package used by the benchmarking service.

## Version scheme

- `pyproject.toml` version on `e6-staging` is `<upstream base>+e6.<N>`, e.g. `2.2.0+e6.1`.
  - `<upstream base>` is the upstream LakeBench version `e6-staging` was last synced to.
  - `<N>` increases for each e6 release cut from `e6-staging`; it restarts at 1 when the
    upstream base changes.
- The `+e6.N` local version label keeps staging builds distinguishable from PyPI `lakebench`
  releases. It is recorded in benchmark results as `lakebench_version`.
- Local version labels cannot be uploaded to PyPI; that is intended. Staging builds are published
  only as GitHub Release assets on the fork.

## Releasing

1. Bump `<N>` in `pyproject.toml` (and the root package line in `uv.lock`) in a PR into
   `e6-staging`. The first release uses the current `2.2.0+e6.1`.
2. After merge, tag that `e6-staging` commit `v<version>` with `+` replaced by `-` (git tags may
   not contain `+`), e.g. `git tag v2.2.0-e6.1 && git push origin v2.2.0-e6.1`.
3. `.github/workflows/e6-release.yml` then:
   - checks the tag matches the pyproject version and the commit is on `e6-staging`;
   - checks `uv.lock` matches `pyproject.toml` (`--locked`) and runs the unit tests on Python
     3.8, 3.11 and 3.13;
   - builds the sdist, wheels with the bundled tpcgen-cli for manylinux x86_64, manylinux
     aarch64 and macOS arm64, and a `py3-none-any` wheel without it; a check fails the build if
     a wheel bundles another platform's binary;
   - builds the dataset image for linux/arm64 on an ARM runner (smoke-tested there) and joins it
     with the linux/amd64 build under one multi-arch tag;
   - builds and pushes the base runner image (no engine extra) and one runner image per engine
     extra to `ghcr.io/<owner>/lakebench-runner:<tag without v>-<extra>`, e.g.
     `2.2.0-e6.1-duckdb` and `2.2.0-e6.1-base` (see `docs/e6/runner.md`);
   - runs `describe catalog` in the pushed base image with every image digest, producing
     `lakebench-service-catalog.json` (engines, config schemas, benchmarks, qualification matrix,
     engine-to-image mapping); the step fails if any engine has no image or the catalog's version
     differs from the tag;
   - publishes a GitHub Release with the wheels, sdist, the service catalog, `SHA256SUMS` and a
     table of image digests.
4. Consumers read `lakebench-service-catalog.json` from the release to discover engines and pick
   images, and pin the release tag/commit plus the runner image digest (LB-EXT-05); they must not
   assume PyPI `lakebench` contains e6 changes. Re-running the workflow for an existing tag
   (`workflow_dispatch`) rebuilds images; pin digests, not tags.

## Lockfile policy

- `uv.lock` changes only when a PR changes dependencies, and in that PR only. Do not include
  unrelated lock refreshes.
- PRs marked `Upstreamable: Yes|Maybe` keep dependency changes in `pyproject.toml`/`uv.lock`
  minimal so they can be cherry-picked onto `main`.
- The upstream lock pins registry URLs from Microsoft's public package feed. A plain local
  `uv lock` rewrites them to pypi.org and bumps the lock `revision`; do not commit that churn.
  Lock against the same feed instead:

  ```bash
  UV_DEFAULT_INDEX=https://packagefeedproxy.microsoft.io/pypi/simple uv lock
  ```
