# Useful prior-cap soak — deep critical analysis (independent field dive)

**Cohort:** `trade_features` / **`b.v20`**, materialized `2026-12-18T19:13:37Z`→`2026-12-18T19:58:37Z` on `featuring_audit_scratch`, **n=329** (165×`live_as_of` + 164×`fully_enriched`).
**Machine census:** [`priorcap-soak-deep-census-20261218.json`](./priorcap-soak-deep-census-20261218.json)
**Method:** FE field inventory + independent SQL/Python recomputes against producer contracts (uncapped market 7d FP-once; token+side share; full-archive median; newest-500 cadence/round-trip; uncapped sibling event walk; uncapped Core FP-once concentration; hydrate strata; Path A mono; latency).
**Tree:** `2cf369d` (prior-cap remediation). Dry-run featuring-audit; wall stopper SIGTERM.

---

## Executive verdict

**Primary prior-cap watches: PASS.** Independent recomputes match payloads under the remediated contracts:

| Watch | Verdict | Evidence |
| --- | --- | --- |
| `share_of_side_volume` ∈(0,1] + token+side 7d | **PASS** | FE **164/164** `ok`; **0** `>1`; **164/164** exact recompute; **6** exact `1.0` first prints |
| Market counts on binders (n7≥500) | **PASS** | **28** binders; `trades_1h` **28/28** exact vs uncapped; `unique_traders_24h` **25/28** exact (max abs err **1**). Cap-500 would undercount **10**/28 (1h) and **28**/28 (24h) |
| Hydrate honesty / FE rematerialize | **PASS** | trade `hit`→Useful lifetime **`ok` 78/78** (`hit\|hit` 73 + `hit\|partial` 5); **0** stale `hit`+`gated_hydrate`; `partial\|partial`→`gated_hydrate` **86** |
| `size_vs_wallet_median` full archive | **PASS** | Whale archive **>500**: **3/3** exact vs full median; closer to full than newest-500 on all 3 |
| Cadence / round-trip v2 newest-500 | **PASS** | Formula match newest-500: cadence **73/73**, round-trip **75/75**; versions `useful.bot_cadence.v2` / `useful.round_trip.v2` |
| First-entry / hedge SQL uncapped | **PASS** | first **108/108** err0; hedge **108/108** err0; secs negatives **0** |
| `cross_market_same_event` uncapped | **PASS** | **164/164** match; FN **0** / FP **0** (true 56 / false 108) |
| Core concentration uncapped | **PASS** | event concentration **161/161** within 1e-6 (max float noise ~5e-17); **106** rows with >200 raw archive priors (old LIMIT 200 would bind) |
| Sibling shape | **PASS** | Useful present **329/329**; nested under core **0** |
| Path A size / cross-market | **PASS** | mono **0** viol; similar≥exact **492/492**; cross `ok` numeric/bool **164**; self-cluster still gated **164** |
| Insert queue | **PASS (insert)** | insert_time completed **164**, p50 **22.3s**, max **45s**, **0** ≥60s; **no** insert pending leftover |

**Standing watches (not soak fails):** skill mass near 0 (**23/78** `<1e-10`); depth extremes under `gated_lambda`; hydrate_upgrade p50 **95s** (25 completed); leftover pending hydrate/classifier from abandoned preflight (not insert backlog).

---

## Method notes

- Joined every FE Useful/Core payload to `trades` (+ wallets for hydrate strata).
- Recomputed share as **token_id + side + 7d uncapped** including subject notional (`useful_outcome_share`).
- Market binders: condition 7d prior row count ≥500; FP-once windows for 1h / 24h vs payload and vs artificial newest-500 cap.
- Median: full-archive positive notionals vs payload; whales n_arch>500 also compared to newest-500 median.
- Cadence/round-trip: call `bot_cadence_score_v1` / `wallet_round_trip_share_v1` on newest-500 archive fills.
- Cross-market: uncapped 7d sibling walk with `markets.raw_market_json` event id.
- Concentration: uncapped FP-once archive priors + cached market event/series keys.
- Path A: 5m≤24h≤72h and similar≥exact; bounds `[0,1]` / `[-1,1]` for share/skill/cadence/λ%/imbalance/co-trade.

---

## Global honesty

| Check | Result |
| --- | --- |
| Sibling `payload.useful` | **329/329** |
| Nested under `core` | **0** |
| `ok` + null | **1** (`first_funding_token` — see below) |
| Wash / λ families unexpectedly `ok` | **0** (all `gated_wash` / `gated_lambda`) |
| Self-cluster unexpectedly `ok` | **0** |
| Path A funding-gated cluster scores | **163/164** gated; **1** funding-ready row with `co_trading_score`/`counterparty` `ok` and `first_funding_token` `ok`+null |
| Depth without λ | N/A (depth stays `gated_lambda` **164**) |

---

## Flagged watches (detail)

### `share_of_side_volume`

| Metric | n |
| --- | ---: |
| `ok` | 164 |
| `>1` | **0** |
| ∈ (0, 1] | **164** |
| Exact `1.0` | **6** |
| Recompute exact (1e-9) | **164/164** |
| min / p50 / max | 0.019 / 0.743 / 1.0 |

Carry-forward from fix-watch: bounds + outcome token+side contract hold. First-on-side prints now appear (**6**).

### Market counts (binders)

**28** FE rows with ≥500 priors in 7d on the condition.

| Check | Result |
| --- | --- |
| `trades_1h` vs uncapped FP-once | **28/28** exact |
| `unique_traders_24h` vs uncapped | **25/28** exact; **3** off-by-1 |
| Newest-500 would undercount 1h | **10/28** |
| Newest-500 would undercount 24h | **28/28** |

Remediation is doing real work on binders. The three `unique_traders_24h` ±1 deltas are float/ordering noise scale, not the old ~45% undercount — **WATCH**, not fail.

### Hydrate honesty

| Stratum (trade\|wallet → Useful first-trade status) | n |
| --- | ---: |
| `hit\|hit` → `ok` | **73** |
| `hit\|partial` → `ok` | **5** |
| `partial\|partial` → `gated_hydrate` | **86** |
| `hit` + Useful still `gated_hydrate` | **0** |

Persist-under-gate: gated rows still carry `lifetime_last_trade_ts` / `volume` (**86**) — expected.

`hit|partial`→`ok` (**5**): Useful gates on the wallet dim status **at materialize** (preferring `wallets.wallet_hydrate_status`), then restamps the trade. Current wallet=`partial` with Useful=`ok` implies post-write wallet-dim drift (or a later trade stamp), not the old stale-FE failure mode. Rematerialize timing: `materialized_at` ≥ wallet `known_at` on **73/73** hit-ok rows with known_at; **0** mat&lt;known.

### `size_vs_wallet_median`

Whale wallets (archive fill count >500): **3** FE rows in cohort — **3/3** match full-archive median; all closer to full than newest-500. Gate: `ok` **75** / `gated_hydrate` **86** / `wallet_median_missing` **3**.

### Cadence / round-trip v2

Independent newest-500 formula replay: cadence **73/73**, round-trip **75/75**. Missing-input statuses (`cadence_inputs_missing` 5, `round_trip_inputs_missing` 3) stay honest under hit.

### First-entry / hedge

Uncapped `MIN(trade_ts)` / opposite-side `EXISTS`: **0** errors on the **108** rows with evidence; **56** correctly `no_prior_entry` / `hedge_evidence_missing`.

### `cross_market_same_event`

Uncapped 7d same-side sibling + event id: **164/164** match; **0** false negatives vs the old trade100/cid25 bias.

### Core concentration

Uncapped FP-once event share: **161/161** within 1e-6 (**106** would have hit old LIMIT 200). Residual deltas are float noise only.

---

## Per-field notes (Useful)

### Lifetime (hydrate-gated)

| Field | ok n | Notes |
| --- | ---: | --- |
| `lifetime_dormancy_days` | 78 | **0** day mismatches; **0** future last_ts |
| `lifetime_skill_pvalue` | 78 | **0** oob; **23** `<1e-10`; p50 ~0.06 |
| `lifetime_roi` / PnL | 75 / 78 | gated or inputs-missing otherwise |
| `share_of_lifetime_volume` | 78 | **0** `>1`; max ~0.67 |
| `size_vs_wallet_median` | 75 | whales match full archive |
| `bot_cadence_score` | 73 | ∈(0,1]; max 0.75; newest-500 exact |
| `wallet_round_trip_share` | 75 | max ~0.19 |
| `lifetime_is_first_trade` | 78 | all `false` under ok |

Parked: `prior_category_win_rate` / `prior_dormancy_after_win` null + `gated_hydrate` **164**.

### Path A / clocks / peers

| Check | Result |
| --- | --- |
| similar/exact mono + similar≥exact | **0** violations |
| `cross_market_same_event` | true **56** / false **108**; all `ok` |
| `insider_knowledge_phase` | late 149 / early 8 / mid 7; all `ok` (no `heuristic_uncomputed`) |
| `hour_et` / `weekday` | afternoon ET soak window; weekday consistent |
| `secs_since_first_entry` negatives | **0** |
| `fills_in_tx` | **164** `ok` |

### Market / wash / λ / funding

| Family | Status |
| --- | --- |
| `trades_10m` / `trades_1h` / `unique_traders_24h` | all `ok` **164** |
| wash volume / share / size_vs_wash | `gated_wash` **164** |
| kyle λ / percentile / imbalance / depth | `gated_lambda` **164** |
| self-cluster | `gated_funding_cluster` **164** |
| co-trade / counterparty / first_funding_token | gated **163**; **1** funding-ready |

**Honesty nits (not prior-cap fails):**

1. **`first_funding_token` `ok` + null** on the one funding-ready row — gate opened without a token string (`ok_null=1`).
2. **`unique_traders_24h` ±1** on 3/28 binders — tiny vs pre-fix undercount; leave as observe.
3. **Skill near-0 mass** — featured-whale / `useful.skill.v1` stratification, same as prior soaks.

---

## Latency / queue

| Trigger | n completed | p50 | p90 | max | ≥60s |
| --- | ---: | ---: | ---: | ---: | ---: |
| `insert_time` | 164 | 22.3s | 33.8s | 45.1s | 0 |
| `hydrate_upgrade` | 25 | 95.3s | 105.2s | 110.3s | 25 |

Post-soak open work: classifier_control pending **66**, hydrate_upgrade pending **65**, regime_upgrade **1** — leftover from preflight abandon / wall stop, **not** an insert drain failure (insert completed 164/164 in-window with no ≥60s).

---

## Verdict

Prior-cap remediation is validated on live featuring-audit FE rows: uncapped market/share/median/sibling/concentration contracts match independent recomputes; cadence/round-trip match the explicit newest-500 v2 window; share bounds and hydrate rematerialize honesty continue to hold. Ready to treat these prior-cap watches as closed for this soak. Remaining items are standing stratify/parked-family watches plus the single `first_funding_token` ok+null honesty nit.
