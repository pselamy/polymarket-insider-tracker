# Useful max-fill verification soak — start

| Item | Value |
| --- | --- |
| Mark | `2026-12-18T16:14:16Z` |
| Wall end | `2026-12-18T16:59:16Z` (2700s) |
| Tracker PID | 57927 |
| Stopper PID | 57942 |
| Health | `:8089` |
| Env | `.env.featuring-audit` dry-run |
| Tree | `d61b615` (Useful max-fill + hydrate current-key bump) |
| Preflight | Abandoned 6 leftover pending |

## Watch (new formulas)

On post-mark `trade_features` with `payload.useful`:

| Field | Expect |
| --- | --- |
| Lifetime dormancy / skill / pnl / roi / median / cadence / round-trip | Non-null + `ok` on **fresh** hydrate `hit`; else `gated_hydrate` or `*_missing` |
| Hydrate wallet payload | New keys present after re-walk (`last_trade_ts`, `lifetime_volume_usdc`, `realized_pnl_sum`, `cost_basis_sum`) |
| `lambda_percentile`, `size_over_implied_depth` | May persist under `gated_lambda` |
| `co_trading_score` | Persist under `gated_funding_cluster`; `ok` only when exact-funding ready |
| Parked | `prior_category_win_rate`, `prior_dormancy_after_win`, `wallet_self_cluster_share` stay null |

Also keep Path A / honesty watches from [`next-soak-watchlist-20261218.md`](./next-soak-watchlist-20261218.md).
