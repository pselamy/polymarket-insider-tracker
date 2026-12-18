# Useful fix-watch soak — deep critical analysis (independent field dive)

**Cohort:** `trade_features` / **`b.v20`**, materialized `2026-12-18T17:35:04Z`→`2026-12-18T18:20:04Z` on `featuring_audit_scratch`, **n=270** (135×`live_as_of` + 135×`fully_enriched`).
**Machine census:** [`fixwatch-soak-deep-census-20261218.json`](./fixwatch-soak-deep-census-20261218.json) · rollup [`fixwatch-soak-census-20261218.json`](./fixwatch-soak-census-20261218.json)
**Method:** Field inventory + **independent SQL/Python joins** (FE ↔ trades ↔ wallets; share recomputes; dormancy math; bounds; Path A mono; rematerialize timing; latency). FE-focused unless noted.
**Tree:** `9d03a5d` (share bound + FE rematerialize). Dry-run featuring-audit; wall SIGTERM (+ hung-tracker kill).

---

## Executive verdict

**Primary soak watches: PASS.** The two max-fill bugs stay fixed under independent dive:

1. **`share_of_side_volume`** — FE **135/135** `ok`, **0** `>1`, all ∈ (0, 1] (min ~0.0013, max ~0.999).
2. **FE rematerialize on hydrate upgrade** — trade `hit` → Useful lifetime **`ok` 68/68**; **0** stale `hit`+`gated_hydrate`.

**Shape / honesty: PASS.** Sibling Useful **135/135** FE; nested **0**; Useful **`ok`+null = 0**; λ/wash/funding families never unexpectedly `ok`.

**New suspicions (not the closed bugs):**

| Item | Verdict | Notes |
| --- | --- | --- |
| Share ∈(0,1] + rematerialize | **PASS** | Closed watches hold |
| Share vs naive full-tape recompute | **WATCH** | Payload ≠ unlimited prior join; priors are **condition + side + 7d + newest 500** (`_PRIOR_LIMIT`). Busy markets truncate. |
| Data.md “outcome” vs code | **WATCH (semantic)** | Code pools **BUY/SELL on `condition_id`**, not `token_id` outcome. |
| `size_over_implied_depth` extremes | **WATCH** | Max ~3e11 with \|λ\| ~3e5; status stays `gated_lambda` (honest). Thin-book / numeric. |
| `lifetime_skill_pvalue` mass near 0 | **WATCH** | **41/84** `ok` values `<1e-10` (1 exact `1.0`). Featured whales vs skill.v1 — stratify, don’t treat as bug. |
| Trade `partial` + wallet `hit` + Useful `ok` | **OBSERVE** | **15** rows: Useful reads wallet dim; trade stamp lags. Not stale-FE. |
| Insert / upgrade latency | **WATCH** | insert p50 **16.8s**; hydrate_upgrade p50 **82.9s**, **37/46** ≥60s (replace cost). |
| Parked / funding / wash | **Expected** | category/self-cluster null; CP/`co_trade` never `ok` (funding `miss` 135); wash share **0.0** under gate |

---

## Method notes

Independent of the rollup census:

- Joined every FE Useful payload to `trades` + latest `wallets`.
- Asserted `ok`+null, unexpected `ok` under wash/λ/funding gates.
- Recomputed dormancy days from ISO `lifetime_last_trade_ts`.
- Recomputed `share_of_side_volume` under several prior definitions (token vs condition; fill vs wallet; 7d; `PRIOR_LIMIT=500`).
- Bounds `[0,1]` / `[-1,1]` for skill, cadence, round-trip, λ%, imbalance, co-trade, share.
- Path A similar≥exact and 5m≤24h≤72h monotonicity.
- Rematerialize timing: FE `materialized_at` vs wallet hit `known_at`.
- Latency percentiles on completed enrichment work.

---

## Global honesty

| Check | Result |
| --- | --- |
| Sibling `payload.useful` | **135/135** FE |
| Nested under `core` | **0** |
| `ok` + null | **0** |
| Unexpected `ok` on wash/λ/funding fields | **0** |
| Path A funding-gated | **0** |
| Depth without `kyle_lambda_1h` | **0** |

---

## Fix watches (closed)

### `share_of_side_volume`

| FE metric | n |
| --- | ---: |
| `ok` | 135 |
| `>1` | **0** |
| ∈ (0, 1] | **135** |
| Exact `1.0` (first print) | **0** this wall |

No first-on-side print in cohort (max 0.999). Bounds fix holds.

**Recompute note:** Unlimited token/all-time joins disagree with payload (**~129** deltas). Matching improves with **condition_id + side + 7d window** (producer inputs). Still imperfect once markets exceed **`_PRIOR_LIMIT=500`** newest priors — see suspicions.

### FE after hydrate upgrade

| Stratum (trade hyd \| wallet hyd → Useful first-trade status) | n |
| --- | ---: |
| `hit\|hit` → `ok` | **68** |
| `partial\|partial` → `gated_hydrate` | **51** |
| `partial\|hit` → `ok` | **15** |
| `skipped_budget\|hit` → `ok` | **1** |
| `hit` + Useful still `gated_hydrate` | **0** |

Persist-under-gate: gated rows still carry non-null `lifetime_last_trade_ts` / `volume` (**51**) — expected honesty pattern, not overclaim (`dormancy` stays null under gate).

**2** rows: Useful `ok` but FE `materialized_at` **&lt;** latest wallet hit `known_at` by ~4–8s (another hit walk after FE). Not the old stale-gated failure mode.

---

## New / formula fields — independent notes

### Lifetime (hydrate-gated)

| Field | ok n | Notes |
| --- | ---: | --- |
| `lifetime_dormancy_days` | 84 | **0** day mismatches; **0** last_ts ≥ trade_ts |
| `lifetime_skill_pvalue` | 84 | **0** oob; **41** `&lt;1e-10`; **1** `=1.0`; p50 ~0 |
| `lifetime_roi` / PnL | 81 / 84 | **0** sign mismatches; PnL max ~1.3e7 / min ~-4.7e5 (whales) |
| `share_of_lifetime_volume` | 84 | **0** `>1`; max ~0.30 |
| `size_vs_wallet_median` | 84 | max ~1456×; **27** `>100`; **4** `>1000` |
| `bot_cadence_score` | 83 | ∈(0,1]; max ~0.69 |
| `wallet_round_trip_share` | 84 | max ~0.29; many zeros |
| `lifetime_is_first_trade` | 84 | **0** `true` / **84** `false` — featured notional band rarely first prints |

Parked: `prior_category_win_rate` / `prior_dormancy_after_win` null + `gated_hydrate` **135**.

### Path A / clocks / peers

| Check | Result |
| --- | --- |
| similar/exact mono + similar≥exact | **135/135**; **0** violations |
| `cross_market_same_event` | true **51** / false **84**; all `ok` |
| `insider_knowledge_phase` | late 120 / early 12 / mid 3; all `ok` |
| `hour_et` | 12–13 only (soak local afternoon); weekday **4** |
| `secs_since_first_entry` negatives | **0** |
| `fills_in_tx` | **135** `ok` |

### λ / wash / funding / co-trade

| Check | Result |
| --- | --- |
| λ / imbalance / depth / percentile | all `gated_lambda`; **0** oob on values present |
| Depth max | ~**3.3e11** (λ ~-3.8e5) — numeric thin-book; gated |
| Wash volumes | numbers; `market_wash_share_24h` **0.0** ×133 (stub under gate) |
| Funding | `miss` **135/135**; CP / co-trade / identity never `ok` |
| `co_trading_score` | 133 non-null under gate; 23 zeros / 10 ones; p50 ~0.40 |

---

## Suspicions worth tracking

### 1. Share prior window + `PRIOR_LIMIT` (WATCH)

Producer priors (`useful_snapshot_build._load_market_priors`): **`condition_id`**, **`trade_ts` in [t−7d, t)**, **`ORDER BY trade_ts DESC LIMIT 500`**.

Busy markets (**42** FE rows with &gt;500 same-side priors in 7d) compute share on a **newest-500 subset**, not full 7d “so far.” Independent full-window recomputes therefore disagree — not a census glitch.

### 2. “Outcome” vs BUY/SELL side (WATCH / doc)

Data.md: *“share of all volume into this **outcome** so far.”*  
Code: same-**side** (BUY/SELL) volume on the **condition**, not `token_id`. Yes/No buys are pooled. Either retarget to token or tighten Data.md wording.

### 3. Skill p-values piled at ~0 (WATCH)

Featured large wallets → many resolved wins vs `useful.skill.v1` null → tiny p-values. Fine for gating/honesty; bad as a raw ranking feature without stratification.

### 4. Implied depth explosions (WATCH)

`size_over_implied_depth` can be astronomical when \|λ\| is huge; remains `gated_lambda`. Cap or log-scale for analysis; not a status bug.

### 5. Capacity (WATCH)

| Trigger | n | p50 | p90 | max | ≥60s |
| --- | ---: | ---: | ---: | ---: | ---: |
| `insert_time` | 133 | 16.8s | 27.5s | 37.2s | 0 |
| `hydrate_upgrade` | 46 | 82.9s | 102s | 111s | **37** |

Insert still elevated vs early Useful ops (~0.3s). Upgrade latency includes FE rewrite — expected; watch under higher concurrency.

### 6. Trade hydrate stamp lag (OBSERVE)

**15** `partial` trade + `hit` wallet + Useful `ok` — Prefer Useful `field_status` / wallet dim over `trades.wallet_hydrate_status` alone when studying lifetime readiness.

---

## What does *not* look like an issue

- Share **>1** (gone).
- Stale FE Useful on trade `hit` (gone).
- Dormancy math, ROI/PnL signs, Path A mono, clock bounds, negative secs-since-entry.
- Fake `ok` under wash/λ/funding gates.
- Parked stubs / wash-zero / funding-miss CP — fail-closed as designed.

---

## Verdict one-liner

Fix-watch soak **clears the two shipped bugs** under independent queries; remaining heat is **prior-window/limit semantics for share**, **outcome-vs-side wording**, **skill/depth heavy tails**, and **upgrade latency** — analysis hazards, not honesty regressions.
