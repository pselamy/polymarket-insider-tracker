# Next featuring-audit soak — watchlist

**Last closed:** fix-watch soak (`17:35:04Z`→`18:20:04Z`, `9d03a5d`) — share ∈(0,1] PASS; FE rematerialize PASS.

**Pending code to verify (outcome share + hydrate align):** tree with uncapped `token_id` share + trade hydrate restamp on Useful/FE write.

## Must verify on new FE rows

| Watch | Expect |
| --- | --- |
| `share_of_side_volume` | ∈ (0, 1]; **outcome (`token_id`) + same side + uncapped 7d**; first print on that outcome-side → `1.0`; **0** `>1` |
| Share vs busy markets | Hot markets (&gt;500 priors) still match full 7d SQL sum (no newest-500 bias) |
| Hydrate honesty | After FE write, `trades.wallet_hydrate_status` matches Useful lifetime gate story (no `partial` trade + `ok` lifetime from a later wallet hit without restamp) |
| Sibling shape | `payload.useful` beside `core`; 0 nested |
| Path A size / cross-market | still `ok` numeric / bool; cluster scores gated |
| Insert queue | pending `insert_time` stays drained (share SQL must not grow the queue) |

## Standing / deferred

| Watch | Expect |
| --- | --- |
| `insider_knowledge_phase` | early/mid/late or `lifecycle_bounds_missing` — not `heuristic_uncomputed` |
| CP / wash / λ | persist under gates until funding / wash exclusions / λ KPI |
| `size_over_implied_depth` extremes | **Defer** until λ work; stay `gated_lambda` |
| Skill p ~0 on whales | Analysis stratify; not a soak fail |
| Upgrade latency | hydrate_upgrade p50 may stay high with FE rewrite; fail only if insert pending climbs |

Also: monitor-queue drops on restart; FE `wallet_created_at` fill.
