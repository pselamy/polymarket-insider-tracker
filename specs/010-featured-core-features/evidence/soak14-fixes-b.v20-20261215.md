# Soak14 follow-up fixes (`b.v20`)

**Date:** 2026-12-15  
**Pin:** `DEFAULT_FEATURE_VERSION` / audit → **`b.v20`**  
**Decisions:** [`soak14-deep-critical-analysis-20261215.md`](./soak14-deep-critical-analysis-20261215.md) Fail A/B (Fail C = strata after bind)

## Implemented

| Fail | Change |
| --- | --- |
| **B Core miss bind** | `_funding_arm_binds_payload` includes `miss`; agreed miss + `transfer_logs_v3` attaches identity + payload sidecars (keeps S-030 hit→miss demotion; refuses later hit on miss trade; refuses stale schema) |
| **A1 Parallel enrichment** | `ARCHIVE_ENRICHMENT_CONCURRENCY` (default 1; featuring-audit **3**); N claim loops; Postgres `FOR UPDATE SKIP LOCKED` on claim |
| **A2 Creation defer** | Skip creation binsearch when pending `insert_time` ≥ **3** (same threshold as heavy-hydrate defer); reason `deferred_insert_backlog` |

## Verification

- Unit: `tests/ingestor/test_core_funding_arm_bind.py`, `tests/ingestor/test_funding_transfer.py`, `tests/test_config.py`
- Live next soak: S-023 near-zero NA with concurrency 3; FE miss rows show `wallet_created_at` + `funding_capital_kind` / `funding_exactness_reason` after rematerialize under `b.v20`

## Ops

- Rematerialize FE on scratch with `--expect-feature-version b.v20` after deploy so stored rows pick up miss bind.
- Do not treat longer lookback as the capacity fix.
