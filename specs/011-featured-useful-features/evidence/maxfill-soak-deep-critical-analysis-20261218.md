# Useful max-fill soak — deep critical analysis (independent field dive)

**Cohort:** `trade_features` / **`b.v20`**, materialized `2026-12-18T16:18:15Z`→`2026-12-18T17:03:15Z` on `featuring_audit_scratch`, **n=198** (99×`live_as_of` + 99×`fully_enriched`; **99** obs; **70** eligible trades).
**Machine census (rollup):** [`maxfill-soak-deep-census-20261218.json`](./maxfill-soak-deep-census-20261218.json)
**Method:** Census for coverage + **independent SQL/Python joins** (trade ↔ Useful ↔ wallets) for contradictions, formula bounds, rematerialize timing, and recomputation of extremes. FE-focused checks use `order_as_of_contract='fully_enriched'` (**n=99**) unless noted.
**Tree:** `f474303` / `656ac49`. Dry-run featuring-audit; stopper SIGTERM at wall.

---

## Executive verdict

**Shape + honesty: PASS.** Sibling Useful **198/198**, nested **0**, **48** keys, rollup `gated` **198**, Useful **`ok`+null = 0**. Path A size counts and knowledge-phase remediations hold. New lifetime/λ/co-trade producers fire under the right gates.

**Real issues found (not census artifacts):**

1. **`share_of_side_volume` can exceed 1 (ISSUE).** FE **28/99** rows `>1` (10 `>10`; max **460**). Independent recompute: producer is `notional / prior_same_side_notional` and **excludes the subject fill**. Top offender: $5352 SELL vs $11.63 prior side → **460.3**, matches payload. Data.md describes “share of all volume into this outcome so far” (implies a fraction); live semantics are “multiple of prior side tape.” **Misleading for analysis as a share.**
2. **FE Useful frozen through hydrate upgrade (ISSUE / lag).** **13/99** FE rows: trade column + latest wallet are `hit`, but Useful lifetime statuses remain `gated_hydrate`. Timing proof: FE `materialized_at` is **before** wallet `hit` `known_at` (partial row at FE time; hit seconds later). Values for `lifetime_last_trade_ts` / volume often **persist under gate** from the partial payload; dormancy/skill stay null+gated. Not overclaim — **under-claim / stale snapshot**.
3. **Insert latency regression (CAPACITY WATCH).** Insert_time p50 **15.1s** / max **47.7s** after hydrate current-key forced re-walks (earlier Useful ops soak ~0.3s). Still &lt;60s; expect this while stale wallets upgrade.

**Not issues (cleared by dive):** dormancy math **0** mismatches when `ok`; skill/cadence/round-trip/λ-percentile/imbalance/co-trade **0** out-of-bounds; similar≥exact and 5m≤24h≤72h **monotonic** on all FE; ROI/PnL sign **0** mismatches; depth never without `kyle_lambda_1h`; Path A never funding-gated; CP never `ok` this wall (funding `miss` **99/99**).

| Item | Verdict | Evidence |
| --- | --- | --- |
| Sibling shape / `ok`+null | **PASS** | 198/198; ok+null 0 |
| Path A / knowledge phase | **PASS** | size ok 198; phase ok 97 FE |
| New lifetime formulas | **PASS on true hit-at-FE** | 47 FE dormancy `ok`; math ok |
| λ / wash / co-trade gates | **PASS** | persist under gate; bounds ok |
| `share_of_side_volume` | **ISSUE** | 28 FE &gt;1; matches prior-only denom |
| FE after hydrate_upgrade | **ISSUE (stale)** | 13 hit-now / gated-Useful; mat &lt; hit known_at |
| Insert p50 after key bump | **WATCH** | 15s p50 |
| Parked stubs | **Expected** | category / self-cluster null |
| G-047–052 / G-050 | **Open** | — |

---

## Method notes

Independent checks beyond the census JSON:

- Joined every FE Useful payload to `trades` (+ latest `wallets` for hydrate lag cases).
- Asserted status/value contradictions (`ok`+null, unexpected `ok` under locked gates).
- Recomputed dormancy from ISO `lifetime_last_trade_ts` vs `trade_ts`.
- Recomputed top `share_of_side_volume` offenders from admitted `trades` priors.
- Checked numeric bounds `[0,1]` / `[-1,1]` for skill, cadence, round-trip, λ percentile, imbalance, co-trade.
- Checked Path A similar≥exact and window monotonicity.
- Timed FE `materialized_at` vs wallet `known_at` for hit+gated lifetime rows.

---

## Global honesty

| Check | Result |
| --- | --- |
| Useful `ok` + null value | **0** (all rows) |
| Unexpected λ/wash `ok` | **0** |
| Funding CP `ok` | **0** (funding_lookup `miss` on all 99 FE) |
| Co-trade `ok` | **0** |
| Identity `same_owner_signer` `ok` | **0** |
| Partial hydrate with lifetime `ok` | **0** |

Persist-under-gate is intentional for wash/λ/co-trade and also appears for lifetime last/volume while status is `gated_hydrate` (**52** FE rows have last_ts value + `gated_hydrate`).

---

## Ready family — independent notes

### Clocks / lifecycle

| Field | FE findings |
| --- | --- |
| `hour_et` / `weekday` / `off_hours` | 11→90, 12→9; weekday 4; off_hours **always false** (daytime wall) |
| `secs_since_market_open` | **0** negatives; 2×`market_open_missing` |
| `insider_knowledge_phase` | **97** `ok` (late 87 / early 7 / mid 3); **2** `lifecycle_bounds_missing` — remediation holds |

### Market counts / zscore

`trades_*`, `unique_traders_24h` all `ok` on full wall. `size_zscore_market` 4×`size_history_thin` only — honest.

### Path A sync-entry

| Check | Result |
| --- | --- |
| Any `gated_funding_cluster` on size counts | **0** |
| `similar < exact` | **0** |
| 5m ≤ 24h ≤ 72h monotonic | **99/99** similar and exact |
| `cross_market_same_event` | 97 ok (True 30); 2 `event_map_missing` |

### Tape peers

| Field | Dive |
| --- | --- |
| `fills_in_tx` | 100% ok; receipt ok 76 / partial 23 on FE (fills still ok when receipt partial path allows count) |
| `secs_since_first_entry` / `hedged` | ~55% ok; rest honest missing |
| `split_order_pattern` | ok ⇒ always True (heuristic threshold) |
| **`share_of_side_volume`** | See issue § below |

### ISSUE — `share_of_side_volume`

Code (`useful_tape_peers._share_of_side`): `notional / sum(prior same-side notionals)`. Subject fill **not** in the denominator.

| FE metric | n |
| --- | ---: |
| `ok` with value | 97 |
| value **&gt; 1** | **28** |
| value **&gt; 10** | **10** |
| max | **460.31** |

Recompute of top row: notional **5352.01** SELL, market prior same-side 7d sum **11.627** (1 print) → **460.309** (= payload). Same pattern for $10k BUY vs $33.86 prior → **295.37**.

Data.md: “Wallet's share of all volume into this outcome so far.” A true share should usually lie in **[0,1]** if the subject is included (or be clearly labeled as “vs prior tape”). **Treat as a semantic bug / documentation mismatch**, not a census glitch.

Related: `size_vs_volume_24h_ex_wash` also exceeds 1 (max ~295) under wash gate — same “subject vs prior window” shape; less severe because it is explicitly a size-vs-volume ratio, not named “share.”

---

## Gated families — independent notes

### Wash

- JSON typeof `volume_24h_ex_wash`: **number** 192 / null 6 (string bug from ops soak is gone).
- `market_wash_share_24h` **always 0.0** when non-null — expected while `wash_exclusions_complete=false` (share stub, not live wash fraction).

### λ / depth / imbalance

| Check | Result |
| --- | --- |
| Any field `ok` | **0** |
| `lambda_percentile` oob | **0** (FE non-null 53; in [0,1]) |
| `buy_imbalance_1h` oob | **0** |
| `size_over_implied_depth` without `kyle_lambda_1h` | **0** |
| Depth negatives | **0** |

Percentile fill &lt; λ fill is expected (needs history windows). Depth extremes are thin-book × size, not status errors.

### Funding / co-trade / identity

| Check | Result |
| --- | --- |
| `funding_lookup_status` on FE | **miss 99/99** |
| CP lists | non-empty gated (honesty PASS vs older ok-on-tape) |
| `co_trading_score` | 96/99 non-null; **0** oob; 22 zeros / 24 ones; p50 ~0.34; **0** `ok` |
| `first_funding_token` / `same_owner_signer` | null + gated |
| `wallet_self_cluster_share` | null stub |

---

## Lifetime / hydrate — independent notes

### Strata (FE)

| trade `wallet_hydrate_status` | n | dormancy `ok` | dormancy `gated_hydrate` |
| --- | ---: | ---: | ---: |
| hit | 60 | **47** | **13** |
| partial | 39 | 0 | 39 |

Among dormancy `ok` (**47**): **0** last_ts ≥ trade_ts; **0** recomputed-day mismatches.

### ISSUE — 13× hit column + gated Useful

Sample pattern (all 13 checked):

1. FE Useful materializes while latest wallet is **`partial` truncated** (`known_at` ≈ `materialized_at`).
2. Lifetime fields correctly **`gated_hydrate`**; last_ts/volume may still be present under gate.
3. `hydrate_upgrade` writes a later **`hit`** wallet (`known_at` **after** FE mat by ~8–135s).
4. Trade/wallet columns now read `hit`, but FE Useful payload is **not rewritten**.

Example: obs `0287921c…` FE mat `16:40:32Z`, partial wallet `16:40:32Z`, hit wallet `16:40:40Z` — Useful still gated.

**Implication:** Stratifying studies on `trades.wallet_hydrate_status=hit` **overstates** lifetime Useful readiness unless you also require Useful field_status `ok` (or rematerialize on upgrade).

### New formula sanity (FE `ok` only)

| Field | n ok | Bounds / notes |
| --- | ---: | --- |
| `lifetime_skill_pvalue` | 47 | **0** oob; min ~0; max ~1; p50 ~0.08 |
| `lifetime_roi` | 47 | sign matches PnL (**0** mismatches); max ~1.49 |
| `lifetime_realized_pnl` | 47 | heavy tails (whales) — stratify, don’t treat as bug |
| `size_vs_wallet_median` | 41 | max ~3500× — large vs thin archive median |
| `bot_cadence_score` | 36 | in (0,1]; max ~0.50 (no ultra-regular bots this wall) |
| `wallet_round_trip_share` | 41 | in [0,1]; many **0**; max ~0.14 |
| `lifetime_is_first_trade` | 47 | all **False** (no empty-hit first trades) |
| Parked category / dormancy-after-win | 0 | null + gated |

---

## Live vs fully_enriched

- Status/key-set mismatch: **0**.
- Field_status map mismatch: **80** (enrichment catch-up).
- Largest value deltas: lifetime last/volume, CPs, skill, dormancy/pnl/roi — expected as hydrate/funding arms finish between contracts.

---

## Ops side effects

| Metric | Value |
| --- | --- |
| Insert_time | n=70; p50 **15.1s**; max **47.7s**; 0 ≥60s |
| Hydrate_upgrade | n=50; p50 **74.8s**; max **120.7s** |
| getLogs timeout | 2 (`0xc011…`, code -32002) |
| RPC_RATE_LIMIT | 0 |
| Tracebacks | 0 (+4 Unclosed session on SIGTERM) |

---

## What looks like an issue (priority)

1. **`share_of_side_volume` >1** — **fix landed** (wallet share with subject included → ∈(0,1]). **Watch on next soak:** 0 FE `ok` values `>1`; first-print → `1.0`.
2. **Stale FE after `hydrate_upgrade`** — **fix landed** (`hydrate_upgrade`/`retry` replace FE Core+Useful same pass; `live_as_of` frozen). **Watch on next soak:** hit wallets must not leave FE Useful lifetime as `gated_hydrate` from a partial-era insert.
3. **Capacity:** current-key re-walks made insert_time ~50× slower than the prior Useful ops soak; acceptable here, watch under higher concurrency (upgrade FE rewrite adds a little more).
4. **Non-blocking:** wash share stuck at 0; co-trade never `ok` without funding; parked stubs; extreme PnL/median on whales.

See also [`next-soak-watchlist-20261218.md`](next-soak-watchlist-20261218.md).

---

## Verdict one-liner

This soak found two concrete bugs (**share_of_side_volume** prior-only denom; **FE not rewritten on hydrate_upgrade**). Both have code fixes; next featuring-audit soak should confirm clean bounds and hit↔Useful alignment.
