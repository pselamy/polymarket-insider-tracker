# Soak12 deep critical analysis (field-by-field)

**Cohort:** eligible + `receipt∈{ok,partial}` + `fully_enriched`/`b.v14`, observed `2026-12-14T15:00:58Z`→`2026-12-14T17:44:07Z`, **n=242** (planned-2h FE **n=128**).  
**Machine census:** [`soak12-field-census-20261214.json`](./soak12-field-census-20261214.json)  
**Post-run receipt:** [`soak12-s023-post-run-20261214T174407Z.json`](./soak12-s023-post-run-20261214T174407Z.json)  
**Method:** full Core field census + targeted SQL/Python probes on featuring-audit scratch. No soak9/soak11 summary reused as truth for this window.

**Process scope (important):** tracker carried **Wave 0** (eligible-first claim + heavy-defer) plus earlier S-030 / prior-prints dual-query. **D-001 lookback pin, D-002 creation writer, and T050 route classifier were not in the running process** (landed mid-soak; no restart). Live identity/route/exact results below are therefore **pre-writer baselines**, not a fail of those slices.

---

## Executive verdict

**The issues this soak was meant to prove are largely fixed for capacity and honesty; coverage tails remain.**

| Open item (plan) | Fixed in soak12 live? | Evidence |
| --- | --- | --- |
| **S-023** under selective heavy | **YES (planned 2h)** | `not_attempted` **0/128**; full overrun only **12/254** in last ~3m |
| **T047 / hydrate heavy tail** | **IMPROVED vs soak9; not closed** | New-dim trunc **75%→59%**; elig hydrate hit **46%→66%** (2h **75%**). Extreme ~199k trunc remains |
| **S-030** funding trade/dim skew | **YES** | hit/hit **2**; hit/miss **0** (soak9 was 20/21 skewed) |
| **`prior_prints_limit` on 24h** | **YES** | **0** `prior_prints_limit` status (soak9 had 76) |
| **Size-ratio analysis hostility** | **Contract shipped; raw still hostile** | All **242/242** ratios **>10**; p50 **510**. Peer/log transforms tame it (peer p50≈1.0) |
| **D-002 genesis / identity / exact** | **Code landed; not live in this process** | New dims `wallet_created_at` **0**; `first_funding_exact` **0**; all 108 new funding `missing_wallet_created_at` |
| **D-001 longer lookback** | **Code/config landed; not live in this process** | Still 80k-class lookback behavior in-process |
| **`funding_route`** | **Code landed; not live in this process** | **242/242** `funding_route_not_produced` |
| Honesty S-027/S-028/S-017/S-018 | **HELD** | All **0** |

Three things that still stand out as analysis risk:

1. **Hydrate truncated partial is still the majority of new dims (140/236)** — heavy helped mid-tail (hits up to ~98k trades) but 199k-class wallets remain unbound.  
2. **External funding remains almost entirely miss (240/242 FE)** — only **2** real `first_funder` fills; exact/cluster/route/identity still empty until D-002/D-001 run live.  
3. **`size_vs_market_median_24h` retired from Core at `b.v15`** — soak12 showed 242/242 FE ratios >10 (p50≈510) under the ≥$3k gate; not a meaningful Core signal. Offline peer/log studies may still use pre-`b.v15` rows.

---

## Were the targeted defects fixed?

### 1. S-023 enrichment completion — **PASS planned 2h**

| Window | eligible | not_attempted | Notes |
| --- | ---: | ---: | --- |
| Planned 2h | 128 | **0** | Must-pass |
| Full ~2h43m (stopper died; manual SIGTERM) | 254 | **12** | All after `17:41:26Z` |

**Root source:** soak11 stalled at ~30m because heavy walks (~p90 96s) + mixed queue lost insert_time pace. Wave 0: (a) claim prefers `featuring_reason=eligible` then `insert_time→retry→control→regime`; (b) defer selective heavy while pending `insert_time≥3`. Pre-soak abandoned non-insert backlog.

**Disposition:** Treat planned wall as S-023 truth (same pattern as soak9). Overrun NA is ops cost of late stop, not mid-window failure.

### 2. T047 selective heavy — **IMPROVED, residual extreme tail**

| Stratum | soak9 | soak11 | soak12 full |
| --- | ---: | ---: | ---: |
| New-dim trunc share | 75% (684/911) | 42% (23/55) | **59% (140/236)** |
| New-dim hit share | 24% | 58% | **40% (94/236)** |
| Elig FE hydrate hit/(hit+partial) | 46% | 84% | **66%** (2h **75%**) |
| Hit `trade_count` max (sample) | — | ~70k | **~98k** |
| Trunc `trade_count` | ~49k+ | ~199k | **~199k** |

**Root source:** truncated payload `truncated=true` when trades walk binds. Selective heavy (200 pages / 120s) finishes mid-heavy wallets; backlog deferral intentionally keeps standard 50 pages when insert_time queue is deep — that trades some trunc↑ vs soak11 for S-023 stability.

**Disposition:** Do not claim T047 closed. Stratify studies on `wallet_hydrate_status=hit` for lifetime fields; extreme tail needs product ceiling decision (not blind `b.v3`).

### 3. S-030 funding sibling skew — **PASS**

| trade funding | latest dim | n |
| --- | --- | ---: |
| miss | miss | **240** |
| hit | hit | **2** |
| hit | miss | **0** |

**Root source (closed):** dim-authoritative reuse + bind demote (soak10). Soak12 confirms no regression: **0** `funding_hit_no_evidence`; both hits carry a real external `first_funder`.

### 4. Prior-prints dual-query — **PASS**

`price_before_24h` status: **ok 60 / prior_print_absent 182 / prior_prints_limit 0**.  
Tape FP in window: **363,214 / 363,214 (100%)**. Sparse 24h fill is absent priors, not cap-bind.

### 5. Size-ratio contract — **shipped; raw still hostile**

| Metric | soak12 FE |
| --- | ---: |
| fill (status ok) | 100% (values stored as JSON **strings**) |
| p50 / p90 / max | **510 / 2021 / 90435** |
| ratio > 10 | **242 / 242** |
| peer (notional / eligible median) p50 | **≈1.00** |
| `log10(1+ratio)` p50 | **≈2.71** |

**Root source:** formula `notional / median(FP 24h notionals)` under ≥$3k gate vs micro-tape medians — same as soak9. Contract: [`contracts/size-ratio-analytics.md`](../contracts/size-ratio-analytics.md).

### 6. D-002 / D-001 / route — **not exercised live this soak**

| Signal | New dims / FE |
| --- | --- |
| `proxy_funding.wallet_created_at` | **0 / 108** |
| `first_funding_exact=true` | **0** |
| exactness_reason | **108/108 `missing_wallet_created_at`** |
| protocol funders | **0** |
| FE `funding_route` | **242× `funding_route_not_produced`** |
| FE identity trio | **242× `identity_not_produced`** |
| FE `secs_funding_to_first_bet` numeric | **0** (no negatives emitted) |

**Root source:** Transfer path never wrote creation/route in this process. Code for binsearch creation, lookback pin, and route classify exists for the **next** funding-capable soak/restart. Negative-secs guard also not in-process; vacuum of numeric secs is from miss-dominated arms + hydrate-partial on the 2 hits.

---

## Invariants (checked)

| Check | Result |
| --- | --- |
| Arm echo Core vs trade (`wallet_hydrate_status`, `funding_lookup_status`) | **0** mismatches (242/242) |
| `lifetime_wins ≤ lifetime_resolved_bets` | **0** bad / 158 ok |
| S-027 hit+null+`ok` | **0** |
| S-028 protocol funders on FE | **0** |
| Protocol on new `proxy_funding` | **0 / 108** |
| S-017 prior ok+null | **0** |
| S-018 hit funder ok+null | **0** |
| Drift / vol-order / BUY payoff | Not fully counted when values are strings; spot types show size fields are strings — coerce in analysis |

---

## Field-by-field critical read (full FE n=242)

### §2 single-trade

| Field | fill% | Critique |
| --- | ---: | --- |
| `bet_outcome_prob` / `payoff_multiple` / `max_profit_usdc` | ~77 | **55** `buy_side_exposure_proxy` — SELL side honesty. Working. |
| `size_vs_market_median_24h` | 100 | **All >10**; p50 **510**. **Retired from Core at `b.v15`** after this soak. Values are JSON **strings**. |
| `size_vs_volume_24h` | 100 | p50 **0.24**; **6 > 100**; max ~1055. Less extreme than median ratio; still thin-window sensitive. |
| `secs_to_deadline` | 100 | **20 negatives**; **16** with `is_deadline_contract=True`, **4** without. Signed delta — gate on deadline flag. |

### §3 market context

| Field | fill% | Critique |
| --- | ---: | --- |
| `could_outcome_be_knowable` | 100 | **242/242 True** — tautological with featuring gate. |
| `proposal_pending` | 100 | **2 True / 240 False** — rare True works (not stuck-all-False). |
| `price_before_1m` / `1h` / `24h` | high / mid / **24.8** | 24h: **60 ok / 182 absent / 0 limit**. Dual-query held; fill tracks FP aging, not cap. |
| `price_drift_1h` | tracks 1h | Inherits prior status. |
| `volume_1h` / `volume_24h_rebuilt` | high | Present when FP tape dense (100% FP). |
| `category_concentration` | 90.9 | **6** `category_key_missing`; **16** status=`ok` with **null value** (also `event_concentration` null+`ok` on same rows). **Honesty smell** — sparse null should not be `ok` (S-015-class). Not introduced by Wave 0. |
| `outcome_rank_in_event` | high | Filled even when category null on those 16. |

### §4–5 wallet / funding

| Field | fill% | Critique |
| --- | ---: | --- |
| `lifetime_*` / `wallet_age_at_trade` | **65.3** | Exact match hydrate hit **158**; partial **82** → `wallet_hydrate_partial`; miss **2**. Bind honesty correct. |
| `lifetime_is_first_trade` | 65.3 | **0** hit+null+`ok`. S-027 held. New wallets hit_null **0**. |
| `first_funder` (+ clocks, tx, deposits) | **0.8** | **2** ok (same external funder wallet); **240** `funding_lookup_miss`. |
| `first_funding_exact` | 0 | Never true; cluster → `exact_funding_required` on the 2 hits. |
| `funding_source` | miss-honest | Miss → null + miss reason; hits echo transfer_logs. |
| `funding_route` | 0 | All `funding_route_not_produced` — writer not in process. |
| `owner_address` / `wallet_type` / `wallet_created_at` | 0 | All `identity_not_produced`. |
| `secs_funding_to_first_bet` | 0 | No numeric values; **0** negatives. Hits blocked by `wallet_hydrate_partial` on secs. |
| Cluster / fanout / prior-winner | 0 | Gated on exact; miss → funding incomplete. |

### Arms / ops

| Signal | Result |
| --- | --- |
| Budget pin on trades | **b.v2** |
| `skipped_budget` | **0** eligible |
| New wallet dims | 236; hit 94; trunc partial 140; hit_null 0 |
| New `proxy_funding` | 108; miss 107; hit 1; exact 0; protocol 0 |
| Pending at stop | insert_time **12**, classifier_control **155**, regime **4** |

---

## What stands out (beyond the plan checklist)

1. **Category/event `ok`+null (16 rows)** — residual honesty defect unrelated to S-023/T047; worth a small Core stamp fix before the next soak claims “no ok+null anywhere.”  
2. **Size fields stored as strings in FE JSON** — analysis scripts must coerce; not a featuring bug but easy to mis-count fill.  
3. **Funding hit rate is still near-zero for research** — S-030 honesty is fixed, but coverage unlock is D-002+D-001 live, not more soak walls.  
4. **Heavy deferral vs trunc tradeoff is real** — soak12 trunc share (59%) is worse than short soak11 (42%) but S-023 is clean; that is an intentional capacity trade.  
5. **Stopper reliability** — file stopper armed then vanished; manual SIGTERM ~43m late. Prefer mark-relative stopper that survives shell death for next soak.

---

## Coverage levers still open (ranked)

1. **Restart featuring-audit with D-002/D-001/route + RPC 64 / lookback 250k** — prove `wallet_created_at>0`, `first_funding_exact>0`, route fill on funding hits.  
2. **Fix category/event null+`ok` honesty** — small producer stamp.  
3. **Extreme hydrate tail (~199k)** — product: stratify-on-hit permanently, or selective heavier than 200 with capacity proof.  
4. **Size-ratio studies** — adopt peer/log contract; optional Core string→number hygiene.  
5. **Do not** blind-bump enrichment to `b.v3`.

---

## Artifacts

- Census: [`soak12-field-census-20261214.json`](./soak12-field-census-20261214.json)  
- S-023 receipt: [`soak12-s023-20261214.md`](./soak12-s023-20261214.md)  
- Wave 0 note: [`s023-eligible-first-heavy-defer-20261214.md`](./s023-eligible-first-heavy-defer-20261214.md)  
- Size contract: [`../contracts/size-ratio-analytics.md`](../contracts/size-ratio-analytics.md)  
- Compare: [`soak9-deep-critical-analysis-20261213.md`](./soak9-deep-critical-analysis-20261213.md)
