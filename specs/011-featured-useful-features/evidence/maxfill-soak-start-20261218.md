# Useful max-fill verification soak — start

| Item | Value |
| --- | --- |
| Mark | `2026-12-18T16:18:15Z` (restart after epoch-ts fix) |
| Wall end | `2026-12-18T17:03:15Z` (2700s) |
| Tracker PID | 58333 |
| Stopper PID | 58336 |
| Health | `:8089` |
| Env | `.env.featuring-audit` dry-run |
| Tree | `f474303` (max-fill + hydrate key bump + epoch ts parse) |
| Preflight | Abandoned leftovers; prior mark `16:14:16Z` aborted after warm-up found dormancy miss |

## Prior warm-up lesson (`16:14:16Z`)

Hydrate wallets had new keys, and skill/PnL/median/cadence/round-trip/λ/co-trade already populated under expected gates — but `lifetime_dormancy_days` stayed `missing_lifetime_ts` because Useful snapshot ignored hydrate epoch ints. Fixed in `f474303`.

## Watch (new formulas)

| Field | Expect |
| --- | --- |
| Lifetime dormancy / skill / pnl / roi / median / cadence / round-trip | Non-null + `ok` on **fresh** hydrate `hit`; else `gated_hydrate` or `*_missing` |
| Hydrate wallet payload | New keys present after re-walk |
| `lambda_percentile`, `size_over_implied_depth` | May persist under `gated_lambda` |
| `co_trading_score` | Persist under `gated_funding_cluster`; `ok` only when exact-funding ready |
| Parked | category/dormancy-after-win / self-cluster stay null |

Also keep Path A / honesty watches from [`next-soak-watchlist-20261218.md`](./next-soak-watchlist-20261218.md).
