# Next featuring-audit soak — watchlist (post-`88bad64`)

**Closed on fix-watch soak** (`17:35:04Z`→`18:20:04Z`, tree `9d03a5d`): share ∈(0,1] **PASS**; hit FE Useful rematerialize **PASS** — see [`fixwatch-soak-20261218.md`](./fixwatch-soak-20261218.md). Remaining rows below are standing Useful/featuring watches for later soaks:

| Watch | Expect on new FE rows (`b.v20+`) |
| --- | --- |
| `insider_knowledge_phase` | Non-null `early`/`mid`/`late` when market open+end present; else `lifecycle_bounds_missing` — **not** `heuristic_uncomputed` |
| `counterparty_wallets` | Values may persist; `field_status` = `gated_funding_cluster` until exact-funding gate clears (`ok` only when gate ready) |
| Wash volumes | `volume_24h_ex_wash` / `size_vs_volume_24h_ex_wash` are **numbers**, not JSON strings; status stays `gated_wash` until exclusions complete |
| Sibling shape | Still `payload.useful` beside `core`; 0 nested |
| §6 Path A size / cross-market | `similar_size_*` / `exact_size_*` numeric under `ok` (not null+`gated_funding_cluster`); `cross_market_same_event` bool or `event_map_missing`; cluster scores still gated |
| **`share_of_side_volume`** | **Watch (fix landed):** all FE `ok` values ∈ **(0, 1]**; first print on side → `1.0`; **0** rows `>1` (was 28/99 under prior-only denom) |
| **FE after `hydrate_upgrade`** | **Watch (fix landed):** when trade/wallet hydrate is `hit`, FE Useful lifetime statuses are `ok` (or honest non-hydrate gates) — **not** stale `gated_hydrate` from a partial-era FE insert; `live_as_of` stays frozen |

Also keep eyes on (non-blocking): monitor-queue drops on restart; FE `wallet_created_at` fill; insert vs `hydrate_upgrade` latency split (replace may add a bit of FE rewrite cost on upgrade).

## Deferred / decided from fix-watch deep dive

| Item | Decision |
| --- | --- |
| Share `PRIOR_LIMIT=500` bias | Prefer **no biasing cap** for share (SQL aggregate / uncapped 7d) as long as insert queue does not grow — validate on next soak |
| Share grain | Prefer **outcome (`token_id`)** over BUY/SELL-side for insider detection (align Data.md + producer) |
| `size_over_implied_depth` explosions | **Defer** until λ KPI / signed-flow work; keep gated; consider clamp/log then |
| Skill p ~0 on whales | Analysis stratify; not a producer bug |
| Trade `partial` vs wallet `hit` vs Useful `ok` | Unify honesty sources so one hydrate story is obvious (restamp trade and/or Useful uses same status as FE write) |
