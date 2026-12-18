# Path A verification soak — start

| Item | Value |
| --- | --- |
| Mark | `2026-12-18T15:00:07Z` |
| Wall end | `2026-12-18T15:45:07Z` (2700s) |
| Tracker PID | 53783 |
| Health | `:8089` |
| Env | `.env.featuring-audit` dry-run |
| Preflight | Abandoned 3 leftover pending/claimed |

**Watchlist:** [`next-soak-watchlist-20261218.md`](./next-soak-watchlist-20261218.md)

## Warm-up census (~T+3m)

| Check | Result (n=8 since mark) |
| --- | --- |
| `useful` + `core` | 8/8; nested 0 |
| wash volumes JSON type | number 8 / string 0 |
| `counterparty_wallets` status | `gated_funding_cluster` 8 / `ok` 0 |
| `similar_size_count_5m` | `ok` 8; gated_funding 0 |
| `insider_knowledge_phase` | `ok` 8 (`late` 6, `mid` 2); uncomputed 0 |
| `cross_market_same_event` | `ok` 8; event_map_missing 0 |

Soak continues to wall end for final census.
