# Soak21 deep critical analysis (field-by-field)

**Cohort:** eligible + `receipt∈{ok,partial}` + `fully_enriched` / **`b.v20`**, observed `2026-12-17T22:43:51Z`→`2026-12-18T00:43:51Z`, **n=354**.
**Machine census:** [`soak21-field-census-20261217.json`](./soak21-field-census-20261217.json)
**Start note:** [`soak21-start-20261217.md`](./soak21-start-20261217.md)

**Process scope:** concurrency **2**; heavy hydrate only on `hydrate_upgrade` (truncated insert walks enqueue upgrade); creation-only funding rescan defers when pending `insert_time` ≥ 3 (null-creation still not reusable); archive and live-tracer `eth_getLogs` on **publicnode**; creation `eth_getCode` on **Alchemy**. Lookback **250k** / RPC **64** / heavy hydrate **200/120**. Stopper SIGTERM at the planned wall. Tracker exited. Health down. Leftover monitor stopped after status.

---

## Executive verdict

**S-023 passed.** Every eligible trade in the wall finished enrichment (`not_attempted` **0** / **354**). Insert-path durations collapsed vs soak20 (p50/p90/max **7.1s / 21.5s / 39.9s** vs **11.6 / 107 / 139**), with **0** jobs ≥60s on `insert_time`. `hydrate_upgrade` carried the heavy work (**124** completed in-wall, **67** still pending after stop) without starving live inserts. New funding dims again resolve creation **125/125**. Alchemy rate-limits stayed at **0**.

Tradeoffs to watch (not S-023 failures): **24** publicnode `eth_getLogs` timeouts (all mid-range; **0** invalid block range) with matching `funding_trace_incomplete`; FE `wallet_created_at` fill **83.9%** because deferred/old `transfer_logs_v2` dims were not rescanned under insert pressure (new writers still **still_null=0**); census “hydrate hit missing clock **7**” is trade-column vs FE skew after late upgrades — **FE Core hit missing clock = 0**.

| Open item | Live soak21? | Evidence |
| --- | --- | --- |
| **Alchemy `RPC_RATE_LIMIT`** | **PASS** | **0** lines in `/tmp/soak21_tracker.log` |
| **Funding logs off Alchemy** | **YES** | `funding_logs_rpc` / tracer on `polygon-bor.publicnode.com`; creation on Alchemy |
| **Creation writer (new dims)** | **PASS** | New dims **125/125** have `wallet_created_at`. **`still_null=0`**. Reasons: `code_binsearch` **102**, `prior_dim` **23** |
| **FE creation bind** | **PARTIAL** | Core created **297/354**. **57** `identity_not_produced` (33 `missing_wallet_created_at` + 24 old v2 dims). **39/57** later gained creation on a newer dim |
| **Tip-chunk / getLogs** | **MIXED** | **0** `invalid block range`. **24** timeouts → **24** `funding_trace_incomplete` (concurrency-2 publicnode pressure) |
| **S-023 completion** | **PASS** | eligible **354**; `ok`+`partial` **354**; **`not_attempted` 0**. Every 10m bucket `na=0` |
| **Stopper** | **PASS** | SIGTERM `00:43:51Z`; pipeline stopped; health down |
| **`ok`+null honesty** | **PASS (protocol sidecars)** | only `first_protocol_funder` / `last_protocol_funder` (**266/354** `ok`+null). **88** filled where protocol inbound is true |
| **`b.v20` bind** | **PASS shape** | FE+live contracts **354/354** `b.v20`. Capital kind on **330** (24 old v2 miss without kind) |
| **Archive chunk honesty** | **PASS** | new dims **125/125** `truncated=false` |
| **First-trade clock (FE Core)** | **PASS** | FE hydrate=`hit` missing `lifetime_first_trade_ts` **0**. Trade/FE skew on **7** upgraded rows (see below) |
| **External funding** | **None this wall** | new dims **0** external / **0** hit. FE `has_external_inbound` false on bound rows. `protocol_only` **37** new dims / **88** FE |

---

## Were the targeted defects fixed?

### 1. S-023 eligible completion — **PASS**

| Metric | Soak20 | Soak21 |
| --- | ---: | ---: |
| tape rows in wall | 334257 | **229144** |
| eligible | 332 | **354** |
| `ok`+`partial` | 176 | **354** |
| `not_attempted` | 156 (47%) | **0** |
| insert_time completed in wall | 176 | **354** |
| item duration p50 / p90 / max | 11.6s / 107s / 139s | **7.1s / 21.5s / 39.9s** |
| insert jobs ≥60s | 61 | **0** |

Every 10-minute bucket finished with `na=0` (first bucket partial mark minute through `00:40Z`). Pending `insert_time` after stop: **0**. Remaining backlog is secondary: `hydrate_upgrade` **67**, `classifier_control` **108**, `regime_upgrade` **7**.

### 2. Heavy hydrate off insert path — **PASS**

| Surface | Result |
| --- | --- |
| `hydrate_upgrade` completed in wall | **124** (p50 **78.6s**, p90 **97.6s**, max **125.6s**) |
| `hydrate_upgrade` pending after stop | **67** |
| New `wallets` rows in wall | partial+`truncated=true` **304**, hit **42** |
| Insert duration split | `<2s` **142**, `2–10s` **71**, `10–60s` **141**, `≥60s` **0** |

Heavy work moved to the upgrade trigger. Insert jobs no longer sit in the ≥60s tail that froze soak20 after ~44 minutes.

### 3. Creation writer + deferral — **PASS writer; expected FE lag**

| New dim vs its previous row | n |
| --- | ---: |
| No older dim, creation resolved | **42** |
| Older dim had null creation, this scan resolved it | **60** |
| Same timestamp copied forward (`prior_dim`) | **23** |
| Still null | **0** |

All **125** new `proxy_funding` rows have creation (`code_binsearch` **102**, `prior_dim` **23**). **0** unresolved / get_code / head failures in the log.

FE Core `wallet_created_at` is **297/354**. The **57** gaps are not new-writer failures:

- **33** bind `missing_wallet_created_at` (as-of dim still null at materialize)
- **24** bind old `transfer_logs_v2` dims without capital-kind fields (`funding_lookup_miss` on kind/exactness)
- **39/57** later gained creation on a post-trade dim (deferral then catch-up)
- Latest dim across the cohort: created on **336/354** (18 still null at analysis time)

This is the intended tradeoff of creation-only deferral under insert pressure: live inserts stay free; null-creation remains non-reusable and drains when backlog clears.

### 4. Tip-chunk / getLogs — **0 invalid-range; more timeouts**

| | Soak20 | Soak21 |
| --- | ---: | ---: |
| `invalid block range` | 0 | **0** |
| `eth_getLogs` failures | 1 | **24** |
| `funding_trace_incomplete` | 1 | **24** |
| Failure shape | 1 timeout | **24 timeouts** (`-32002 request timed out`) |

No tip-chunk invalid-range regression. The incomplete count rose with concurrency **2** on publicnode (often settlement-proxy / busy addresses). That path still does not write featuring funding; archive Transfer dims stayed `truncated=false`.

### 5. Hydrate clock — **PASS on FE Core**

| Surface | Result |
| --- | --- |
| FE Core hydrate | hit **132**, partial **221**, skipped_budget **1** |
| FE Core hit missing `lifetime_first_trade_ts` | **0** |
| Census trade-hit ∧ Core-null clock | **7** — trade column upgraded to `hit` after FE froze on insert-time `partial` |
| `lifetime_is_first_trade` true | **0** |

Do not treat the census **7** as a missing-clock defect; rematerialize-after-upgrade would align trade/Core, but Core honesty on the frozen FE row is `wallet_hydrate_partial`.

### 6. Protocol / external — **PASS shape; no external hit**

New dims: `creation_outside_lookback` **86**, `protocol_only_inbound` **37**, `no_inbound` **2**. All `truncated=false` / `pruned=false` / `transfer_logs_v3`. Protocol funders on new dims: settlement proxy **33**, ConditionalTokens **4**.

FE: `protocol_only` **88**, `no_usdc_in_window` **242**, unbound kind **24** (v2). External inbound **0**. Hit clocks / route / cluster stay empty by gate.

---

## Field-by-field (FE n=354, `b.v20` `fully_enriched`)

Fill = non-null value. Status counts are `field_status`. `ok`+null called out only where non-zero. Both contracts **354** `live_as_of` and **354** `fully_enriched`, `b.v20`.

### Trade tape

| Column | Nulls | Critique |
| --- | ---: | --- |
| Required tape / receipt locators | 0 | Present. |
| `receipt_status` | 0 | ok **242** / partial **112**. |
| Arm status columns | 0 | Funding echo **354/354**. Hydrate Core vs trade: **7** trade=`hit` / Core=`partial` after late upgrade. |
| `outcome` / repair | — | Raw outcome null **45**. Repair: `not_needed` **309**, `ok` **35**, `not_attempted` **10**. |
| Notional / side | — | $3k–$5k **101**, ≥$5k **253**. BUY **333**, SELL **21**. Distinct wallets **97**. |

### Single-trade

| Field | fill | Critique |
| --- | ---: | --- |
| `bet_outcome_prob` / payoff / max_profit | 94.1% (333) | `buy_side_exposure_proxy` **21** (= SELL). |
| `size_vs_volume_24h` | 98.0% (347) | p50 **0.165**, max **796**. **3** values >100 — same thin-prior-window shape as soak20 (not a unit bug). |
| `secs_to_deadline` | 100% | **49** negative (short-lived / past-end markets this wall). p50 **2289s**. |

### Market context

| Field | fill | Critique |
| --- | ---: | --- |
| `could_outcome_be_knowable` | 100% true | Featuring-gate tautology. |
| `proposal_pending` | 100% | All false. |
| `price_before_1m` | 99.2% (351) | Strong. |
| `price_before_1h` | 66.9% (237) | `prior_print_absent` **117** — younger mix than soak20’s 96%. |
| `price_before_24h` | **43.2% (153)** | Better than soak20’s 18.8%; still mostly young markets. |
| Volumes | 97–98% | Honest `volume_window_empty` sparse. |

### Wallet / hydrate

| Field | fill | Critique |
| --- | ---: | --- |
| Core hydrate hit lifetimes | 37.3% (132) | Matches FE hit **132**. Partial **221** + skipped_budget **1**. |
| `wallet_history_complete` | 100% | true on hits. |
| `wallet_created_at` | **83.9% (297)** | Gaps = deferred/old dims (above), not new-writer nulls. |
| `owner_address` / `wallet_type` | 0% | `identity_not_produced` **354**. |

### Funding / protocol

| Field | fill | Critique |
| --- | ---: | --- |
| `funding_lookup_status` | 100% miss | No external hit. |
| `funding_capital_kind` | 93.2% (330) | `protocol_only` **88** / `no_usdc_in_window` **242** / unbound **24**. |
| Protocol sidecars | 24.9% (88) | `ok`+null **266** when no protocol inbound. |
| External hit clocks / route / cluster | 0% | Gated; no external deposit. |

### Cluster / burst

| Field | fill | Critique |
| --- | ---: | --- |
| Exact-funding cluster fields | 0% | No external funder. |
| `same_side_wallets_*` / burst | high | Burst formed **332/354**; `burst_not_formed` **22**. |

---

## Watch-list outcomes (soak21 prove list)

| Watch item | Result |
| --- | --- |
| Eligible `not_attempted` near 0 | **PASS** — **0** |
| Insert durations improve vs soak20 | **PASS** — p90 **21.5s** (was 107s); **0** ≥60s insert jobs |
| `hydrate_upgrade` appears without starving insert | **PASS** — **124** done / **67** pending; insert pending **0** |
| Creation defer without reusable null-creation; new dims resolve | **PASS** — new dims **125/125**; FE lag as documented |
| Concurrency 2 ⇒ no Alchemy `RPC_RATE_LIMIT` | **PASS** — **0** |
| Stopper at mark+2h | **PASS** |

---

## What this means

1. **The S-023 package worked.** Concurrency 2 + heavy-off-insert + creation-rescan deferral cleared the soak20 failure mode under a similar eligible load (354 vs 332) on a slightly lighter tape.
2. **Heavy hydrate still costs ~80–125s**, but it no longer occupies the insert claim path. Drain the remaining **67** upgrades offline or on the next soak’s idle capacity.
3. **Creation deferral trades FE fill for insert latency.** New writers remain clean; rematerialize / post-backlog rescans close most of the **57** FE gaps (**39** already have a newer created dim).
4. **Publicnode timeout rate rose (24).** Not an Alchemy CU problem; watch tracer incomplete hops under concurrency 2. Archive Transfer honesty held (`truncated=false`).
5. **No external deposit again** — newest-external and exact cluster gates stay unexercised.
6. **Next optional polish (not blocking):** rematerialize FE after `hydrate_upgrade` completes (clears trade/Core hydrate skew); continue draining deferred creation when `pending_insert` is low; consider tracer timeout retries if incomplete hops matter for research.

**Bottom line:** soak21 is the first wall in this series with **full eligible receipt completion** under always-on creation + heavy hydrate. S-023 is closed for capacity; remaining items are secondary drain and known deferred identity/route work.
