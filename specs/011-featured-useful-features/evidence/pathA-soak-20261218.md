# Path A verification soak — final

**Mark→end:** `2026-12-18T15:00:07Z` → `2026-12-18T15:45:07Z` (45m wall).  
**Machine census:** [`pathA-soak-census-20261218.json`](./pathA-soak-census-20261218.json)  
**Start note:** [`pathA-soak-start-20261218.md`](./pathA-soak-start-20261218.md)  
**Watchlist:** [`next-soak-watchlist-20261218.md`](./next-soak-watchlist-20261218.md)

Stopper SIGTERM at wall. Dry-run featuring-audit scratch.

## Cohort

| Metric | n |
| --- | ---: |
| FE rows in wall (`b.v20`) | **194** |
| Both `core` + `useful` | **194 / 194** |
| Nested useful-in-core | **0** |
| live / fully_enriched | 97 / 97 |

## Watchlist results

| Watch | Result |
| --- | --- |
| Sibling Useful | **PASS** — 194/194; nested 0 |
| Wash volumes as numbers | **PASS** — number **190**, string **0** (rest null wash field, not strings) |
| `counterparty_wallets` gated | **PASS** — `gated_funding_cluster` **193**, `ok` **1** (exact-funding gate clear) |
| Path A size counts | **PASS** — `similar_size_count_5m` / `exact_*` `ok` **194**; funding-gated **0**; full similar 5m nonzero **42/97** (max 58) |
| `insider_knowledge_phase` | **PASS** — `ok` **192** (early 10 / mid 22 / late 160); `lifecycle_bounds_missing` **2**; `heuristic_uncomputed` **0** |
| `cross_market_same_event` | **PASS** — `ok` **192** (true **16**); `event_map_missing` **2** |
| Cluster stubs still gated | **PASS** — `co_trading_score` `gated_funding_cluster` **193** |

## Enrichment (in wall)

`insert_time` completed **46** (+1 pending at stop); `hydrate_upgrade` **39**; `classifier_control` **50** completed / **5** pending.

## Verdict

**Path A + honesty remediations verified on live featuring-audit.** No soak regression vs ops-proof sibling shape. Ready for commit/push of Path A code + this evidence when requested.
