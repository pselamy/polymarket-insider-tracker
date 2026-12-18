# Alchemy creation smoke (pre-soak14)

**Date:** 2026-12-14  
**RPC:** Alchemy Polygon primary (keyed; not logged) + publicnode fallback  
**Command:** `requeue_wallet_funding_honesty.py --refresh-upgradeable-arms --one-per-wallet --limit 20 --process-limit 6`

## Results

| Check | Result |
| --- | --- |
| Processed | **6** |
| `wallet_created_at` written | **6/6** |
| `transfer_logs_v3` | **6/6** |
| `funding_capital_kind` | **6× `no_usdc_in_window`** |
| `InvalidAddress` / publicnode `ClientResponseError` | **0** in this pass |
| Exactness | `creation_outside_lookback` (older proxies vs 250k window — expected; not a creation-write failure) |
| `funding_route` | n/a (no external hit) |
| Hydrate | `skipped_budget` on these items (creation binsearch consumed RPC cap) |

## Disposition

D-002 creation write path is **live-proven** under Alchemy. Proceed to 2h soak under `b.v18` for FE honesty + route/exact/coverage rates.

## Follow-up: hydrate clock (fixed before soak14)

Hydrate `skipped_budget` on all 6 was caused by `BudgetLedger.hydrate_time_exhausted` measuring from **attempt** `started_at`, so funding/creation (>45s) exhausted hydrate seconds before the hydrate arm ran.

**Fix:** `mark_hydrate_clock_start()` at hydrate-arm entry; hydrate seconds count only after that. Wall-clock for the whole attempt is unchanged. Tests: `tests/ingestor/test_hydrate_clock_start.py`.
