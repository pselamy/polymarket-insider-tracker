# Useful prior-cap remediation soak — start

| Item | Value |
| --- | --- |
| Mark | `2026-12-18T19:13:37Z` |
| Wall end | `2026-12-18T19:58:37Z` (2700s) |
| Tracker PID | 67291 |
| Stopper PID | 67302 |
| Health | `:8089` (200) |
| Env | `.env.featuring-audit` dry-run |
| Tree | `2cf369d` (prior-cap remediation) |
| Feature version | `b.v20` |
| Preflight | Abandoned **80** leftover pending/claimed/running work items |

## Why this soak

Validates prior-cap remediation ([`prior-cap-remediation-plan-20261218.md`](./prior-cap-remediation-plan-20261218.md)):

1. Market 7d counts/z/wash/λ/cotrade uncapped (no LIMIT 500 undercount)
2. First-entry / hedge SQL uncapped
3. Full-archive `size_vs_wallet_median`
4. Cadence/round-trip `v2` newest-500 contract
5. `cross_market_same_event` without trade/cid caps
6. Core concentration uncapped FP-once
7. Carry-forward: outcome share bounds + hydrate honesty

## Watch

See [`next-soak-watchlist-20261218.md`](./next-soak-watchlist-20261218.md).

## Logs

- Tracker: `/tmp/useful_priorcap_tracker.log`
- Stopper: `/tmp/useful_priorcap_stopper.log`
- Mark: `/tmp/useful_priorcap_mark.txt`
