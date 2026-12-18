# Quickstart: Featured Useful Features (011)

**Date**: 2026-12-17  
**Activate feature**:

```bash
export SPECIFY_FEATURE_DIRECTORY=specs/011-featured-useful-features
.specify/scripts/bash/check-prerequisites.sh --json --require-tasks --include-tasks
```

Use only after `$speckit-tasks` has produced `tasks.md`. For plan-only checkout, tasks are not required yet.

## Prerequisites

- CPython 3.11–3.13 via `uv` + checked-in lock (`uv sync --locked --all-extras --python 3.13`)
- Local Postgres + Redis per [002 quickstart](../002-reproducible-runtime/quickstart.md) when running disposable spot-checks
- Featuring-audit dry-run: archive + featuring enabled; Discord/Telegram delivery **off**
- Never use burn-in DB as audit scratch; never log secrets

## Static gate (every Useful change)

```bash
uv run python scripts/verify.py --profile static
uv run --isolated --locked --all-extras --python 3.11 python scripts/complexipy_gate.py \
  src tests scripts alembic conftest.py quality \
  --max-complexity-allowed 5 --no-ignore --ignore-complexity=false \
  --snapshot-ignore=true --snapshot-create=false --exclude=. --check-script=true
```

## Targeted Useful tests

```bash
uv run pytest tests/ingestor/test_useful_*.py -q
```

Expected coverage as tasks land:

- Matrix exact cover vs Data.md Useful inventory
- `merge_useful_payload` preserves `core`
- Clock / market-count producers (U1)
- Same-pass rematerialize Core+Useful
- Wash/λ persist + gated readiness (U3)
- Funding-cluster / identity fail-closed (U4)

## Disposable spot-check (before G-053 Closed)

```bash
.venv/bin/python scripts/useful_fp_wash_spotcheck.py --i-am-using-disposable-db
```

1. Disposable Postgres only (copy schema; not burn-in; not prod).
2. Load a small known trade set with hydrate/funding fixtures as needed.
3. Run enrichment through Useful materialization (dry-run featuring OK).
4. Assert:
   - `payload["useful"]` present beside `payload["core"]`
   - wash/λ fields may exist with gated analysis readiness
   - match-once / fingerprint unchanged vs Core expectations
5. Record receipt under `specs/011-featured-useful-features/evidence/` (append-only).

Fixture evidence (2026-12-17): `uv`/`.venv` `pytest tests/ingestor/test_useful_*.py` — 29 passed.

## What not to do

- Do not send real Discord/Telegram from Useful validation
- Do not mark Core wash promotion or G-050 KPI done
- Do not claim G-052 Closed from Useful work
- Do not nest Useful under `payload["core"]`

## Next Spec Kit steps

1. Domain requirements-quality checklist (human-owned `[x]`) — `$speckit-checklist` if used
2. `$speckit-tasks`
3. `$speckit-analyze`
4. Human validation
5. `$speckit-implement`
