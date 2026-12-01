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

1. Bump `<N>` in `pyproject.toml` in a PR into `e6-staging`.
2. After merge, tag the merge commit `v<version>` with `+` replaced by `-` (git tags may not
   contain `+`), e.g. `v2.2.0-e6.1`.
3. Build with `uv build` (Linux x86_64 wheels also need the native tpcgen binary; see
   `.github/workflows/native-wheels.yml`) and attach the wheel and sdist to a GitHub Release for
   that tag.
4. Consumers pin the release tag/commit plus the runner image digest (LB-EXT-05); they must not
   assume PyPI `lakebench` contains e6 changes.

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
