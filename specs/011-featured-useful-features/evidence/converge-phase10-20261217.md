# Phase 10 convergence evidence — 2026-12-17 / 2026-12-18 UTC

## T049–T053

- `useful_snapshot_build.py` loads market/wallet priors, hydrate lifetime inputs, funding owner/token, tape counterparties, and computes wash / convention λ / buy imbalance (gated readiness retained).
- Receipt-path test asserts `payload["useful"]` beside `payload["core"]` on `live_as_of` and `fully_enriched` (`tests/ingestor/test_trade_features_from_receipt_path.py`).
- Fixture suite: `.venv/bin/python -m pytest tests/ingestor/test_useful_*.py tests/ingestor/test_trade_features_from_receipt_path.py -q` → **33 passed**.

## T054

- `scripts/useful_fp_wash_spotcheck.py` accepts `--database-url` for disposable live sampling; latch-only run wrote `useful-spotcheck-20261218T044341Z.md`.

## T055

- Useful modules + spot-check script: `.venv/bin/complexipy … --max-complexity-allowed 5` → **no failures**.
- Ruff on Useful touchpoints → clean.
- Full-tree `scripts/complexipy_gate.py` over canonical scope → **exit 1** with pre-existing debt outside 011 (same class of blockers noted historically on 010); 011-owned Useful surface is green. Full `verify.py --profile static` still requires supported `uv` pin (`>=0.11,<0.12`); this checkout’s Homebrew `uv 0.12.7` refuses the lock — ran equivalent gates via `.venv/bin/python` instead.

## G-053

Remains **Open** until a follow-up converge confirms no further artifact gaps and disposable live spot-check (with scratch URL) is recorded if required for close.
