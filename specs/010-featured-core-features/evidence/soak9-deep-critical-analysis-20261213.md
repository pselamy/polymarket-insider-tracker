# Soak9 deep critical analysis (field-by-field)

**Cohort:** eligible + `receipt∈{ok,partial}` + `fully_enriched`/`b.v14`, observed `2026-12-13T22:10:06Z`→`2026-12-14T02:44:55Z`, **n=869**.  
**Machine census:** [`soak9-field-census-20261214.json`](./soak9-field-census-20261214.json)  
**Post-run receipt:** [`soak9-2h-post-run-20261214T024806Z.json`](./soak9-2h-post-run-20261214T024806Z.json)  
**Method:** full Core field census + targeted SQL/Python root-cause probes against scratch Postgres. No soak7 summary reused as truth.

---

## Executive verdict

Honesty wins from the pre-soak package **mostly held** (S-027/S-028/S-017/S-018 = 0; formula invariants 0 mismatches). Coverage moved on series/category and 24h priors.

Three things are **not fine**:

1. **Funding trade/dim status skew (new defect):** **20/21** FE rows with `trades.funding_lookup_status=hit` have **latest `proxy_funding` = `miss`**. Core echoes `funding_lookup_status=hit` + `funding_hit_no_evidence`. Root cause: shared-arm reuse copies a **sibling trade’s** old `hit` even when the **latest dim is `miss`**.
2. **Hydrate budget still fails the heavy tail:** new soak dims **684 truncated partial / 221 hit**; eligible FE still **~53% hydrate partial**.
3. **Size ratios are analysis-hostile by construction under a $3k featuring gate:** `size_vs_market_median_24h` **p50≈439**, **852/864 > 10** — not a compute bug; featured notionals vs micro-tape medians.

---

## Invariants (checked)

| Check | Result |
| --- | --- |
| `price_drift_1h ≈ price − price_before_1h` | **0 / 681** mismatches |
| `volume_1h ≤ volume_24h` | **0 / 851** |
| `lifetime_wins ≤ lifetime_resolved_bets` | **0 / 389** |
| BUY `payoff_multiple ≈ 1/prob` | **0 / 769** |
| Arm echo Core vs trade columns | **0** mismatches |
| S-027 hit+null+`ok` | **0** |
| S-028 protocol funders on FE | **0** |
| Protocol on new `proxy_funding` | **0 / 341** |

---

## Defect: funding `hit` trade vs `miss` dim (propose S-030)

### Evidence

| trade funding | latest dim | n |
| --- | --- | ---: |
| miss | miss | 826 |
| partial | miss | 22 |
| **hit** | **miss** | **20** |
| hit | hit | 1 |

All 8 wallets behind trade=`hit` **once had** a hit dim (Dec 3–5); **latest** is miss with `inbound_count=0`, `exactness_reason=missing_wallet_created_at`. Only one wallet still has a live hit dim (with a real external funder).

Core for the 20 skewed rows: `funding_lookup_status=hit`, `funding_source=transfer_logs`, `first_funder` null + `funding_hit_no_evidence`.

### Root cause (code path + per-row proof)

`load_shared_arm_reuse` → `_funding_reuse_allowed` allows reuse when latest dim is a current-schema **miss** (miss is not in `funding_dim_blocks_reuse`). Then `_sibling_status` returns **any** sibling trade status in `{hit, miss, partial, …}` **with no ORDER BY and no dim agreement**. Stale sibling `hit` stamps the new trade. Core `_bound_funding_dim` (unlike hydrate) does **not** require latest dim status ∈ `{hit,partial}` before keeping trade arm status — it attaches the latest miss payload under trade `hit` → `funding_hit_no_evidence`.

**Per-row re-probe (enrich `finished_at` / FE `materialized_at` vs dim history):** of 21 FE trade=`hit` rows, **20/20 skewed** classify as sibling-reuse while dim already `miss` at stamp time; **1/21** is aligned trade=`hit`/dim=`hit` with a real funder. Alternate hypothesis “stamped under hit then dim rewritten after FE” = **0** for this soak9 FE cohort. Precondition for stale sibling hits: those wallets’ dims earlier flipped `hit→miss` (Dec 12–13 rescans, `missing_wallet_created_at`, inbound wiped to 0) — that rewrite is a separate upstream fact; it does not stamp the soak9 FE rows (sibling reuse does).

Hydrate skew is milder/opposite: **18** trade=`partial` with dim=`hit` (dim upgraded; trade lagging). Bind correctly withholds lifetime on trade partial.

### Impact

Funding “hit rate” on trades (**21**) massively overstates usable funding evidence (**1** non-null `first_funder`). Studies that filter `funding_lookup_status=hit` without checking `first_funder` / field_status will lie.

### Fix direction

Reuse funding **status from latest dim**, not sibling trade; or require `sibling_status == latest_dim.status`; block sibling reuse when dim is miss. Mirror hydrate bind: require dim success class before attaching payload.

---

## What clearly isn’t working (coverage / ops)

| Issue | Evidence | Disposition |
| --- | --- | --- |
| Truncated hydrate under `b.v2` | New dims: **684** trunc partial vs **221** hit; sample payload `trade_count=49000`, `truncated=true` | Budget incomplete for heavy wallets |
| Enrichment lag on overrun | **27** eligible `not_attempted`, all in last **~6 min** before SIGTERM | Ops/stopper; first 2h had **0** |
| Identity / route / cluster | 0% fill; correct explained reasons | Deferred writers (D-002 / CV-021 / exact) |
| External funding sparse | **826/869** miss; **20** hit_no_evidence; **1** real funder | Lookback + no `wallet_created_at` + protocol filter |
| Profiler POA spam | **~3744** `extraData` warnings | Monitor-path RPC; not archive Transfer middleware |

---

## Field-by-field critical read

### §2 single-trade

| Field | fill% | Critique |
| --- | ---: | --- |
| `bet_outcome_prob` / `payoff_multiple` / `max_profit_usdc` | 88.5 | **100** nulls all `buy_side_exposure_proxy`; sides BUY **769** / SELL **100** — exact match. Working. |
| `size_vs_market_median_24h` | 99.4 | **p50≈439, max≈6.07e5, >10 in 852/864.** Formula is `notional / median(FP notionals 24h)`. Extreme example: notional≈$6013 vs tape median≈$9.92 on **n=3** priors → ratio hundreds–thousands. **Not a bug**; featuring ≥$3k vs micro tape. Unusable as a raw anomaly score without log-scale / peer cohort. |
| `size_vs_volume_24h` | 99.4 | **max≈2326**; **18 > 100**; **155** rows with `vol24h < notional`; **27** with `vol24h < $100`. Thin/weak FP windows dominate extremes. |
| `secs_to_deadline` | 100 | **62% negative** (539/869); only **7** of those have `is_deadline_contract=True`. Contracted signed delta; most “deadlines” are past `endDate` on non-deadline heuristics. Do not treat as urgency without `is_deadline_contract`. |

### §3 market context

| Field | fill% | Critique |
| --- | ---: | --- |
| `could_outcome_be_knowable` | 100 | **869/869 True.** Tautological with featuring gate (`private_edge_possible` only). Not an independent signal in this cohort. |
| `is_deadline_contract` | 100 | **50 True / 819 False** — sparse cue; OK. |
| `proposal_pending` | 100 | **1 True / 868 False** — rare; path works (not stuck-all-False like pre-S-025). |
| `price_before_1m` | 99.5 | **4** `prior_print_absent` — healthy. |
| `price_before_1h` / `price_drift_1h` | 78.4 | **172** absent, **16** `prior_prints_limit`; drift identity perfect. |
| `price_before_24h` | 49.2 | **428** ok, **365** absent, **76** `prior_prints_limit`. Huge vs soak7 2.9% — continuous FP tape aging. Limit cases: 48h window can be capped so oldest loaded print is newer than trade−24h (`PRIOR_PRINTS_LIMIT=5000`, newest-first). Sample limit token had 2502 FP prints in 48h (under cap) — verify whether match-once truncation or token-hot path still flags limit; treat **76** as “cap may hide 24h print,” not absence. |
| `volume_*_rebuilt` | 97.9–99.4 | **5–18** ok+null empty windows. Mono vol OK. |
| `outcome_rank_in_event` | 100 | Present; not deep-audited here. |

### §4 wallet / funding

| Field | fill% | Critique |
| --- | ---: | --- |
| Identity trio | 0 | `identity_not_produced` ×869 — expected until creation writer. |
| `funding_route` | 0 | `funding_route_not_produced` ×869 — expected. |
| Cluster / fanout / prior-winner (8) | 0 | miss/partial/`exact_funding_required` — **0** `first_funding_exact=true`. |
| `funding_source` | 5.0 | **43** ok (hit+partial arms); includes skewed hit+empty. |
| `first_funder` (+ clocks, ratio, …) | 0.1 | **1** real fill; **20** hit_no_evidence from S-030 skew; **22** partial; **826** miss. |
| `secs_funding_to_first_bet` | 0.1 | Single populated value **≈ −320 days** — lookback funding vs hydrate first trade; expected while inexact. |
| `lifetime_*` / `wallet_age_at_trade` | 44.8 | Tracks hydrate **hit=389** exactly; ok_null **0**. Partial/skip/fail reasons granular. |
| `lifetime_is_first_trade` | 44.8 | **All False** on hits. Dim check: hit wallets `trade_count` **min=2**, **0** with count=1. Cohort truth for ≥$3k completed hydrates — signal unused here, not a stamp bug. |
| `wallet_history_complete` | 100 | True iff hydrate hit — consistent. |

### §5 archive wallet

| Field | fill% | Critique |
| --- | ---: | --- |
| `category_concentration` | 92.1 | **20** `category_key_missing`; **49** ok+null. Sample ok+null: series present (`nba-2026`, `dota-2`) but **0–2** prior trades — sparse share, contracted. |
| `event_concentration` | 94.0 | **52** ok+null — same sparse-prior pattern. |

### §6 burst / in-market

| Field | fill% | Critique |
| --- | ---: | --- |
| `avg_entry_price` | 93.6 | **56** ok+null, **all SELL** — inventory path; OK. |
| Burst id / originator / secs | 95.2 | **42** ok+null sparse bursts. |
| `fills_in_market_so_far` / ranks | ~100 | Heavy tails (rank max 1058) — busy markets; OK. |
| Same-side wallet counts | 100 | High; not smell-tested beyond mono. |

---

## Suspicious → confirmed explanations

| Suspicion | Resolution |
| --- | --- |
| Funding hit≈21 but funder fill≈1 | **S-030** trade/dim skew, not missing SQL |
| `size_vs_median` p50 huge | Featured vs micro median; verified against tape |
| All `lifetime_is_first_trade=False` | No trade_count=1 among hydrate-hit dims |
| `could_outcome_be_knowable` all True | Featuring gate selects private-edge only |
| 27 not_attempted | Only last 6 minutes before kill |
| `prior_prints_limit` (76) | **All 76** = condition-grain raw FP prints in 48h lookback **≥5000** (min 5090) **and** oldest loaded print after match-once newer than trade−24h. Earlier “under-cap sample” was a wrong grain (token vs `condition_id`). Concentrated in **3** hot conditions. |

---

## Certainty closures (previously open)

### 1. Funding dim `hit → miss` (inbound wipe) — **CLOSED**

**Precondition for S-030 stale sibling hits.** For every skewed wallet, every historical `hit` dim’s `first_funder` was **`0xc417fd8e…` (Polymarket settlement proxy ∈ `POLYMARKET_PROTOCOL_CONTRACTS`)**. The sole aligned soak9 hit uses a non-protocol funder (`0xf778…`).

**Mechanism:** `_protocol_funder_needs_rescan` → `funding_dim_blocks_reuse` refuses dim/sibling short-circuit while a transfer runner is available → fresh `lookup_funding_from_transfers` → `_is_external_inbound` / `transfers_to_funding_result` strip protocol funders → `inbound_count=0` → status **`miss`**. Exactness label is **`missing_wallet_created_at`** (genesis unset) even when emptiness is from protocol strip — `_reason_for` prioritizes genesis over `no_inbound`.

This is intentional S-028 honesty on rescan, not RPC failure. It leaves old trade rows stamped `hit` and enables S-030 once latest dim is miss (miss does **not** block sibling reuse).

### 2. `prior_prints_limit` — **CLOSED**

Replayed producer inputs for all 76 rows: classification **`A_cap_hides_24h` = 76/76**. `PRIOR_PRINTS_LIMIT=5000` on `condition_id` 48h window; `lag_blocked_by_prior_prints_limit` true because truncated and oldest retained print > trade−24h. Not a status bug. `price_before_1m` still ok on all 76; `price_before_1h` limit on 16/76 (shorter lag less often blocked).

### 3. Identity / `funding_route` / cluster at 0% — **CLOSED**

| Path | Proof |
| --- | --- |
| Identity trio | `wallet_funding_core` only echoes `owner_address` / `wallet_type` / `wallet_created_at` from funding bind. Transfer writer **never sets** them (only `_with_prior_identity` carries prior). Scratch DB: **`proxy_funding.wallet_created_at` / `owner_address` = 0 rows non-null**. Status `identity_not_produced` is correct. |
| `funding_route` | Hard-coded `None` in producer (`# needs first-funding tx classify`). Status `funding_route_not_produced`. |
| Cluster / fanout / prior-winner | `exact_funder_cluster_values` returns all-null unless `first_funding_exact is True`. DB: **0** `first_funding_exact=true` ever. Hit-arm nulls stamp `exact_funding_required` (21); miss/partial stamp funding incomplete. |

### 4. Negative `secs_funding_to_first_bet` — **CLOSED**

Single FE fill (aligned wallet `0xdb595e…`): `first_funded_at=2026-12-13T05:33:26Z` (lookback Transfer hit, `first_funding_exact=False`, `genesis_bound=null`, `covered_from_block` recent) vs hydrate `lifetime_first_trade_ts≈2026-01-27` (`trade_count=1237`). `_secs_between(funded, first_trade) = first_trade − funded ≈ −320 days`. **Not a clock bug** — inexact lookback “first funding” is later than true lifetime first Polymarket trade. Field is analysis-unsafe until genesis/exact funding.

### 5. Hydrate truncation / size-ratio “unusable” 

- Truncation root cause was already closed (`truncated=true` under `b.v2` page/wall). Remediation choice is product, not an open mechanism.  
- Size-ratio extremity is closed as formula+cohort economics, not a defect.

---

## Coverage improvement levers (ranked)

1. **Fix S-030 funding sibling reuse / bind** — restores honest funding arm stratum; unlocks clean hit vs miss analysis.  
2. **Hydrate heavy-tail strategy** — `b.v2` insufficient (684 trunc partials). Options: selective higher budget, defer closed-positions, or stratify studies on `wallet_hydrate_status=hit` permanently.  
3. **Funding genesis / lookback (D-001/D-002)** — miss dominated by `missing_wallet_created_at`; only path to exact + cluster + sane `secs_funding_*`.  
4. **Size-ratio analytics contract** — log-scale or peer-notional cohort; raw ratio misleading under $3k gate.  
5. **`prior_prints_limit` hot markets** — raise cap or dual query for 24h lag when truncated (3 conditions drove all 76).  
6. **Identity / `funding_route` writers** — still absent; nothing to “tune” in Core.

---

## What we should not “fix” as coverage

- Forcing `lifetime_is_first_trade=True` without trade_count=1 evidence.  
- Treating `could_outcome_be_knowable` as a feature inside private-edge-only featuring.  
- Chasing 100% `secs_to_deadline` positive.  
- Re-including protocol funders to raise `first_funder` fill.

---

## Artifacts

- Census JSON: [`soak9-field-census-20261214.json`](./soak9-field-census-20261214.json)  
- Summary soak notes: [`soak9-2h-20261213.md`](./soak9-2h-20261213.md)  
- Shorter critique: [`soak9-critical-analysis-20261213.md`](./soak9-critical-analysis-20261213.md)
