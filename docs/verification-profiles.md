# Verification profiles

> Moved from the "Development" section of the [README at `0517658`](https://github.com/pselamy/polymarket-insider-tracker/blob/0517658/README.md), with the corrections in [#474](https://github.com/pselamy/polymarket-insider-tracker/issues/474).
> Records that cite `README.md` line numbers refer to earlier versions of that file.

See [CONTRIBUTING.md](../CONTRIBUTING.md) for setup, tests, and pull requests.

Install the git hooks and run the complete hook set with the locked runner:

```bash
uv sync --locked --all-extras
uv run --locked prek install
uv run --locked prek run --all-files
```

```bash
uv run python scripts/verify.py --profile static
uv run python scripts/verify.py --profile compatibility
uv run --env-file .env python scripts/verify.py --profile services
uv run --env-file .env python scripts/verify.py --profile all
```

The `static` profile checks the lock, Black formatting across the repository, Ruff lint/import rules
over `src`, `tests` and `scripts`, strict mypy, strict Pyright, Vulture dead code detection, Complexipy cognitive complexity analysis, and Ruff C901/E902 cyclomatic and missing-path checks.
Unit tests use working fakes and real values instead of `unittest.mock`; an AST policy test rejects
direct imports, attribute access and literal dynamic imports of that framework, Redis is `fakeredis` verified by the services-profile contract, and mainly
external boundaries (alert channels, the CLOB SDK, the Polygon RPC, webhook servers) are faked. Pyright is an additional checker, not a mypy replacement. Its canonical
scope is the production package, the scripts, the quality tools, the migrations, the tests and `conftest.py`, configured for the lowest supported Python version:

```bash
uv run --isolated --locked --all-extras --python 3.11 pyright
```

`pyproject.toml` keeps that scope in strict mode with no exclusions or baseline. The local stubs under
`typings/` describe only the external `py-clob-client` APIs consumed by the package.
Vulture runs as its own required CI job and verifier gate over `src`, `tests`, `scripts`, `alembic`,
`conftest.py`, and `quality`. It runs at its default confidence
with no baseline, allowlist, ignore list, decorator exemption, or path exclusion:

```bash
uv run --isolated --locked --all-extras --python 3.11 vulture src tests scripts alembic conftest.py quality
```

Complexipy runs as its own required CI job and verifier gate over `src`, `tests`, `scripts`, `alembic`,
`conftest.py`, and `quality`. It enforces a strict maximum cognitive
complexity of 5 for functions and module-level control flow. Explicit flags disable inline suppression,
report-only mode, automatic snapshots, snapshot creation, and cwd-config exclusions:

```bash
uv run --isolated --locked --all-extras --python 3.11 python scripts/complexipy_gate.py src tests scripts alembic conftest.py quality --max-complexity-allowed 5 --no-ignore --ignore-complexity=false --snapshot-ignore=true --snapshot-create=false --exclude=. --check-script=true
```

The launcher validates the exact visible arguments, resolves only the six scope paths to absolute paths,
and invokes the pinned CLI from a fresh temporary working directory. That prevents any repository-working-
directory TOML—including `[diff]` settings—from changing success semantics. `--exclude=.` is a non-matching
CLI pattern and does not exclude repository files.

The static profile also runs Ruff C901 with a maximum per-function cyclomatic complexity of 10 and E902 for missing paths over `src`, `tests`, `scripts`, `alembic`, and `conftest.py`, with inline suppression, Git ignores, and path exclusions disabled.

The `compatibility` profile checks the lock, locked imports, the deterministic test suite and the hermetic story gate. The `services`
profile performs real local probes and the disposable migration cycle, and runs the Redis contract tests and the services story gate.
`--help` lists the individual commands. Before running the `services` profile against a Redis you want to keep, read [which Redis databases it uses](service-checks.md#verify-services-and-migrations-safely).

See the [runtime verification contract](../specs/002-reproducible-runtime/contracts/runtime-verification.md) for the exact
profile membership, exit statuses, and migration safety rules. For the enrolled Relentless CI checks listed in
[Relentless CI adoption](relentless-ci-adoption.md), run:

```bash
uv run --locked --group dev python -m quality.verify
```
