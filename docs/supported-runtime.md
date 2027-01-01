# Supported runtime

> Moved from the "Supported Runtime" section of the [README at `0517658`](https://github.com/pselamy/polymarket-insider-tracker/blob/0517658/README.md), with the corrections in [#474](https://github.com/pselamy/polymarket-insider-tracker/issues/474).
> Records that cite `README.md` line numbers refer to earlier versions of that file.

- CPython 3.11, 3.12, and 3.13 are supported. Python 3.10 and 3.14+ are intentionally rejected by
  project metadata until their complete locked matrices are approved.
- Ubuntu 24.04 x86_64 is the blocking Linux reference environment. This does not certify every Linux
  distribution, libc, or architecture.
- Apple Silicon macOS (`arm64`) is supported. The last recorded local run with
  Docker services is from September 2026; CI does not test it.
- uv `>=0.11,<0.12` and the checked-in `uv.lock` define reproducible installation. CI installs uv
  0.11.26 exactly; later uv versions must first be admitted by an approved support change.

Run `uv run --env-file .env python scripts/verify.py --profile all` for the complete local gate, or select `static`,
`compatibility`, or `services` for the independently runnable profiles described in [Verification profiles](verification-profiles.md).
See the [runtime verification contract](../specs/002-reproducible-runtime/contracts/runtime-verification.md) for gate
membership and exit codes, and the [reproducible runtime quickstart](../specs/002-reproducible-runtime/quickstart.md)
for local service setup.
