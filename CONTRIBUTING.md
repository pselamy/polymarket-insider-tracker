# Contributing

Thank you for helping improve this project. Open an issue to discuss a change before starting a large pull request.

## Setup

Install Git, Python 3.11, 3.12, or 3.13, uv 0.11, mise, and Docker with Compose. The checked-in `mise.toml` and `mise.lock` pin the tools used by the security checks. From a clone, run:

```bash
uv sync --locked --all-extras
uv run --locked prek install
```

This installs the locked dependencies and the Git hooks using prek. Run the hooks on all files with `uv run --locked prek run --all-files`.

## Verify changes

If you have no services running, first run `uv run python scripts/verify.py --profile static`. Then copy the example configuration and start the local services as described in the [quickstart](specs/002-reproducible-runtime/quickstart.md), and run the complete local runtime gate:

```bash
uv run --env-file .env python scripts/verify.py --profile all
```

For faster feedback, run `uv run python scripts/verify.py --profile static` or `uv run python scripts/verify.py --profile compatibility`. The `services` profile checks local PostgreSQL, Redis, and migrations. See the [runtime verification contract](specs/002-reproducible-runtime/contracts/runtime-verification.md) for what each profile covers. Also run `uv run --locked --group dev python -m quality.verify` for the enrolled repository checks.

## Tests

Use arrange, act, and assert, with one assertion per test case. Use property-based tests where an invariant fits. New or changed logic should come with tests that fail when the logic is broken; maintainers can help with the mutation run. Do not weaken or delete tests to make a change pass. See the [constitution](.specify/memory/constitution.md) and [mutation testing design](docs/testing/mutation-retrofit-design.md).

## Commits and review

Use Conventional Commits for commit messages and pull request titles, such as `docs: explain setup` or `fix(ingestor): handle an error`. Push your branch and open a draft pull request against `main`. Explain the change and how you verified it. A maintainer reviews the pull request, the required checks must pass, and the owner merges it. See the [slice index](specs/README.md) for the workflow.

## Repository map

- `quality/`: repository verification tools and enrolled checks.
- `backlog.json`: tracked work and its status.
- `specs/` and `.specify/`: feature specifications, plans, contracts, and Spec Kit guidance.
- `.agents/`: managed agent skills.
- `typings/`: local type stubs for external APIs.
- `docs/requirements/`: the requirements register and related records.
- `docs/decisions/`: the decision register.
