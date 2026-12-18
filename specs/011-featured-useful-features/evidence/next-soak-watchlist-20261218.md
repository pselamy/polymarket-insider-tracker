# Next featuring-audit soak — watchlist

**Last closed:** fix-watch soak (`17:35:04Z`→`18:20:04Z`, `9d03a5d`) — share ∈(0,1] PASS; FE rematerialize PASS.

**Pending code to verify:** prior-cap remediation (uncapped market 7d; SQL first-entry/hedge; full-archive median; cadence/round-trip v2 newest-500; uncapped cross-market; uncapped Core concentration) + prior outcome-share/hydrate align.

## Must verify on new FE rows

| Watch | Expect |
| --- | --- |
| `share_of_side_volume` | ∈ (0, 1]; outcome (`token_id`)+side uncapped 7d; first print → `1.0`; **0** `>1` |
| Market counts on binders | Hot markets (≥500 priors/7d): `trades_1h` / `unique_traders_24h` match uncapped FP-once SQL (no newest-500 undercount) |
| Hydrate honesty | `trades.wallet_hydrate_status` matches Useful lifetime gate after FE write |
| `size_vs_wallet_median` | Matches full-archive SQL median on whale wallets (archive fill count >500) |
| Cadence / round-trip | Fill under `useful.bot_cadence.v2` / `useful.round_trip.v2` newest-500 contract (not lifetime) |
| `cross_market_same_event` | No systematic FN vs event-aware uncapped recompute (old cid25/trade100 bias gone) |
| Core concentration | `event_concentration` / `category_concentration` match full FP-once share (no LIMIT 200) |
| Sibling shape | `payload.useful` beside `core`; 0 nested |
| Path A size / cross-market | still `ok` numeric / bool; cluster scores gated |
| Insert queue | pending `insert_time` stays drained (whale median/concentration SQL must not backlog) |

## Standing / deferred

| Watch | Expect |
| --- | --- |
| `insider_knowledge_phase` | early/mid/late or `lifecycle_bounds_missing` — not `heuristic_uncomputed` |
| CP / wash / λ | persist under gates until funding / wash exclusions / λ KPI |
| `size_over_implied_depth` extremes | **Defer** until λ work; stay `gated_lambda` |
| Skill p ~0 on whales | Analysis stratify; not a soak fail |
| Upgrade latency | hydrate_upgrade p50 may stay high with FE rewrite + whale SQL; fail only if insert pending climbs |

Also: monitor-queue drops on restart; FE `wallet_created_at` fill.
