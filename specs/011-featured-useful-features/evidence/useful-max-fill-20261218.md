# Useful max fill (tape + hydrate) — 2026-12-18

## Shipped (versioned producers)

| Field | Formula / source | Gate |
| --- | --- | --- |
| `lifetime_last_trade_ts`, `lifetime_volume_usdc` | Hydrate trade walk now persists `last_trade_ts` + `lifetime_volume_usdc` | `gated_hydrate` until hit |
| `lifetime_dormancy_days` | Days since last prior trade | hydrate hit |
| `lifetime_skill_pvalue` | `useful.skill.v1` — continuity-corrected normal right-tail vs `expected_wins` | hydrate hit |
| `lifetime_realized_pnl`, `lifetime_roi` | Closed-walk `realized_pnl_sum` / `cost_basis_sum` (`useful` ROI = pnl/cost) | hydrate hit |
| `size_vs_wallet_median` | Trade notional / median archive wallet prior notional | hydrate hit |
| `bot_cadence_score` | `useful.bot_cadence.v1` — `1/(1+CV)` of inter-arrival gaps | hydrate hit |
| `wallet_round_trip_share` | `useful.round_trip.v1` — near-flat opposite-side pairs ≤10m | hydrate hit |
| `lambda_percentile` | `useful.lambda_pct.v1` — subject 1h λ vs same-market hourly history | persist under `gated_lambda` |
| `size_over_implied_depth` | `useful.depth.v1` — notional × \|λ\| / 0.01 | persist under `gated_lambda` |
| `co_trading_score` | `useful.cotrade.v1` — 10m peer wallets / 24h peer wallets | persist under `gated_funding_cluster`; ok when funding ready |

## Parked (still null stubs)

- `prior_category_win_rate`, `prior_dormancy_after_win` — need category maps / archive resolution
- `wallet_self_cluster_share` — needs funding-cohort volume graph (beyond tape co-trade)

## Honesty

- Never `ok`+null for shipped fields; missing inputs use explicit `*_missing` codes.
- Path A `useful_sync_entry` unchanged.
- Does **not** close G-047–052 / G-050.
- Hydrate `_CURRENT_PAYLOAD_KEYS` now requires `last_trade_ts`, `lifetime_volume_usdc`, `realized_pnl_sum`, `cost_basis_sum` so stale wallet rows re-walk before Useful can fill the new lifetime fields.

## Tests

- `tests/ingestor/test_wallet_hydrate_fetch.py` — pnl/cost/volume/last_ts
- `tests/ingestor/test_useful_lifetime_gates.py`
- `tests/ingestor/test_useful_funding_cluster.py`
- `tests/ingestor/test_useful_signed_flow_metrics.py`
- `tests/ingestor/test_useful_cotrade_metrics.py`
