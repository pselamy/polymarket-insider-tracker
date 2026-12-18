# Useful fix-watch soak — start

| Item | Value |
| --- | --- |
| Mark | `2026-12-18T17:35:04Z` |
| Wall end | `2026-12-18T18:20:04Z` (2700s) |
| Tracker PID | 61730 |
| Stopper PID | 61732 |
| Health | `:8089` |
| Env | `.env.featuring-audit` dry-run |
| Tree | `9d03a5d` (share_of_side bound + FE rematerialize on hydrate_upgrade) |
| Feature version | `b.v20` |
| Preflight | Abandoned **51** leftover pending/claimed/running work items |

## Why this soak

Validates the two fixes from the max-fill deep dive ([`maxfill-soak-deep-critical-analysis-20261218.md`](./maxfill-soak-deep-critical-analysis-20261218.md)):

1. `share_of_side_volume` ∈ (0, 1] on new FE `ok` rows
2. After `hydrate_upgrade` → hit, FE Useful lifetime is not stuck at stale `gated_hydrate`

## Watch

See [`next-soak-watchlist-20261218.md`](./next-soak-watchlist-20261218.md) (share + FE-after-upgrade rows). Also Path A / honesty / capacity (insert vs upgrade latency).

## Logs

- Tracker: `/tmp/useful_fixwatch_tracker.log`
- Stopper: `/tmp/useful_fixwatch_stopper.log`
- Mark: `/tmp/useful_fixwatch_mark.txt`
