# Batch: S-030 funding honesty + prior-prints hot-market dual-query (2026-12-14)

**Intent:** Land two soak9 follow-ups together for one live confirmation soak (not one soak per fix).

## Changes

| ID | Fix | Proof so far |
| --- | --- | --- |
| **S-030** | Funding arm reuses **latest `proxy_funding` status** (not sibling trade). `_bound_funding_dim` demotes trade `hit`/`partial` when latest dim is not success-class. | Unit: `test_funding_reuses_latest_dim_miss_not_sibling_hit`, `test_bound_funding_demotes_trade_hit_when_dim_miss`. Live force on scratch: obs `deea9948…` / wallet `0x246be8a4…` `hit→miss` aligned with dim. |
| **Prior prints** | When newest-first `PRIOR_PRINTS_LIMIT` page would hide a lag cutoff, fetch a supplemental newest page **at/before each blocked lag** and clear `prior_prints_truncated` when no lag remains blocked. | Unit: `blocked_price_before_lags`, supplemented 24h clears limit bias. Live soak: expect ↓ `price_before_24h=prior_prints_limit` vs soak9 **76**. |

## Out of this batch

Hydrate heavy-tail strategy (T047), genesis/identity, size-ratio analytics contract, `funding_route`.

## Next soak pass criteria

1. New FE/eligible after mark: **0** rows with trade `funding_lookup_status=hit` and latest dim `miss`.
2. `prior_prints_limit` on `price_before_24h` not stuck at soak9 hot-condition rates when dual-query can see ≤24h prints.
3. No S-027/S-028/S-017/S-018 regressions.
