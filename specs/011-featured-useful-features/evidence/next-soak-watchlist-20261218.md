# Next featuring-audit soak — watchlist

**Last closed:** prior-cap soak (`19:13:37Z`→`19:58:37Z`, `2cf369d`) — market/archive/sibling/Core uncapping + cadence v2 + share/hydrate carry-forward **PASS** ([deep analysis](./priorcap-soak-deep-critical-analysis-20261218.md)).

## Closed this round (do not re-open without new regression)

| Watch | Evidence |
| --- | --- |
| `share_of_side_volume` ∈(0,1] token+side 7d | 164/164 exact; 0 `>1`; 6× `1.0` |
| Market 7d counts uncapped | binders 28; t1h 28/28; u24 25/28 (±1) |
| Full-archive `size_vs_wallet_median` | whales 3/3 |
| Cadence/round-trip `v2` newest-500 | 73/73 + 75/75 formula match |
| First-entry / hedge SQL | 108/108 |
| `cross_market_same_event` uncapped | 164/164; FN0 |
| Core concentration uncapped | 161/161 |
| FE rematerialize on hydrate hit | 0 stale hit+gated |

## Must check on next featuring-audit FE run

| Watch | Expect |
| --- | --- |
| `first_funding_token` | When funder-ready and token absent: status **`funding_token_missing`**, never `ok`+null (honesty fix landed; no spot-check this turn) |

## Standing / deferred (analysis or other gaps — not G-053 reopen)

| Watch | Expect |
| --- | --- |
| `unique_traders_24h` ±1 on hot binders | Stay ≤1 abs; investigate only if grows |
| `insider_knowledge_phase` | early/mid/late or `lifecycle_bounds_missing` — not `heuristic_uncomputed` |
| CP / wash / λ | persist under gates until funding / wash exclusions / λ KPI |
| `size_over_implied_depth` extremes | **Defer** until λ work; stay `gated_lambda` |
| Skill p ~0 on whales | Analysis stratify; not a soak fail |
| Upgrade latency | hydrate_upgrade p50 may stay high with FE rewrite + whale SQL; fail only if insert pending climbs |
| `hit\|partial`→Useful `ok` | Census artifact unless latest-wallet join still shows it |

Also: monitor-queue drops on restart; FE `wallet_created_at` fill.

**G-053** is already Closed (`g053-close-20261218.md`). Parked wash/λ/funding-writer work is upstream of Useful readiness flips, not a re-converge of 011.
