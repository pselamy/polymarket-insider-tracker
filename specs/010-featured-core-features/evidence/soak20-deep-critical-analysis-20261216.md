# Soak20 deep critical analysis (field-by-field)

**Cohort:** eligible + `receipt∈{ok,partial}` + `fully_enriched` / **`b.v20`**, observed `2026-12-16T14:25:50Z`→`2026-12-16T16:25:50Z`, **n=176**.
**Machine census:** [`soak20-field-census-20261216.json`](./soak20-field-census-20261216.json)
**Start note:** [`soak20-start-20261216.md`](./soak20-start-20261216.md)

**Process scope:** concurrency **1**; archive and live-tracer `eth_getLogs` on **publicnode**; creation `eth_getCode` and its block timestamp on **Alchemy**, always (no insert-backlog skip); tip-chunk retry / 8-block shorten; newest-external last-deposit walk; heavy hydrate not queue-gated; mature miss rescan once a day. Lookback **250k** / RPC **64** / heavy hydrate **200/120**. Stopper SIGTERM at the planned wall. The tracker logged pipeline-stopped and exited. Health is down. The leftover monitor was stopped at status time.

---

## Executive verdict

**Creation coverage and tip-chunk recovery landed. S-023 did not: after ~44 minutes the eligible queue stopped finishing, and 156 of 332 eligible trades ended `not_attempted` (47%).** Archive funding rows are complete windows again (`truncated=false`), with the first real `protocol_only` capital-kind cohort this series has seen. There is still no external USDC deposit on the featured cohort.

| Open item | Live soak20? | Evidence |
| --- | --- | --- |
| **Alchemy `RPC_RATE_LIMIT`** | **PASS** | **0** lines in `/tmp/soak20_tracker.log` |
| **Funding logs off Alchemy** | **YES** | `funding_logs_rpc` / tracer on `polygon-bor.publicnode.com`; creation on Alchemy |
| **Creation always runs** | **PASS** | New dims **58/58** have `wallet_created_at`. **`still_null=0`**. Reasons: `code_binsearch` **53**, `prior_dim` **5**. FE Core bind **176/176** |
| **Tip-chunk recovery** | **PASS vs soak19** | **0** `invalid block range`. **1** `eth_getLogs` failure (`request timed out`) and **1** `funding_trace_incomplete` (hops=1) |
| **S-023 completion** | **FAIL** | eligible **332**; `ok`+`partial` **176**; **`not_attempted` 156 (47%)**. First NA `15:09:57Z` |
| **Stopper** | **PASS** | SIGTERM `16:25:50Z`; pipeline stopped; health down |
| **`ok`+null honesty** | **PASS (protocol sidecars)** | only `first_protocol_funder` / `last_protocol_funder` (**133/176** `ok`+null). The other **43** are filled where `has_protocol_inbound` is true |
| **`b.v20` miss / protocol bind** | **PASS** | capital-kind echo **176/176**; `wallet_created_at` Core **176/176**; `protocol_only` **43** |
| **Archive chunk honesty** | **PASS** | new dims **58/58** `truncated=false`. Empty / protocol-only windows, not unmarked holes |
| **First-trade clock** | **PASS** | hydrate-hit missing clock **0**. `lifetime_first_trade_ts` fill **60/60** of hydrate hits |
| **External funding** | **None this wall** | new dims **0** external. FE `has_external_inbound` false **176**. `protocol_only` **25** new dims / **43** FE rows |

---

## Were the targeted defects fixed?

### 1. Creation skip — **PASS**

| New dim vs its previous row | n |
| --- | ---: |
| No older dim, creation resolved | **16** |
| Older dim had null creation, this scan resolved it | **37** |
| Same timestamp copied forward (`prior_dim`) | **5** |
| Still null | **0** |

Every new `proxy_funding` row has a creation timestamp. Payload `creation_reason` is `code_binsearch` (**53**) or `prior_dim` (**5**). **0** `wallet_created_at unresolved`, **0** `creation get_code failed`, **0** `creation head` failures.

On the featured cohort, dim and Core both carry `wallet_created_at` on **176/176**. Soak19’s silent `missing_wallet_created_at` group (**97** on FE) is gone.

### 2. Live-tracer tip chunk — **PASS vs soak19’s 9**

Soak19 had **9** `invalid block range params` failures, all on the remainder tip chunk. Soak20 has **0** of that error. The one `eth_getLogs` failure is a mid-range `request timed out` (`99070552–99079551`) on the settlement-proxy address during a live tracer walk, followed by one `funding_trace_incomplete` with `hops=1`. That path still does not write a featuring funding row.

### 3. Hydrate clock + ConnectError — **PASS on this wall’s FE rows**

| Surface | Result |
| --- | --- |
| FE `wallet_hydrate_status` | hit **60**, partial **116**, skipped_budget **0**, failed **0** |
| New `wallets` rows | partial+`truncated=true` **76**, hit **16**, failed **0** |
| Hydrate hit missing `first_trade_ts` | **0** |
| Lifetime Core fill | **60/176**, matching hydrate hit |
| First-trade clock | **60/60** of hydrate hits |
| `lifetime_is_first_trade` true | **0** (no empty first-trade hit this wall) |

No `ConnectError` failed hydrate in this wall. The soak19 missing-clock shape is absent on FE.

### 4. Last-deposit / protocol honesty — **PASS shape; no external deposit to test “newest”**

New `proxy_funding` rows (`known_at` in the wall):

| Group | n | `wallet_created_at` | exactness | truncated | kind |
| --- | ---: | ---: | --- | --- | --- |
| miss, no USDC, creation older than the 250k window | **32** | 32 | `creation_outside_lookback` | false | `no_usdc_in_window` |
| miss, protocol USDC only | **25** | 25 | `protocol_only_inbound` | false | `protocol_only` |
| miss, no USDC, creation inside the window | **1** | 1 | `no_inbound` | false | `no_usdc_in_window` |

All **58** are `writer_schema=transfer_logs_v3`, `pruned=false`, external inbound **0**. Protocol-only funders on new dims: settlement proxy `0xc417fd8e…` **24**, ConditionalTokens `0x4d97dcd9…` **1**.

On FE: `funding_capital_kind` is `no_usdc_in_window` **133**, `protocol_only` **43**. `first_funder` / `last_funder` stay empty on those 43 (status `funding_protocol_only`), which is the external-only gate. `first_protocol_funder` / `last_protocol_funder` fill **43**, `ok`+null **133**. There was no external hit, so the newest-deposit walk was not exercised on a multi-deposit wallet.

### 5. Heavy hydrate without queue gate — **ran; contributed to the backlog**

New wallet rows are still mostly truncated partial (**76**), with **16** complete hits. Selective heavy is no longer blocked at pending insert ≥ 3. Item duration shows the cost: of **176** completed insert jobs, **61** took ≥60s, **30** took 10–60s, **27** took 2–10s, **58** finished under 2s (reuse). p50 **11.6s**, p90 **106.6s**, max **139.1s** (soak19 p50 was **0.5s** on a lighter mix).

### 6. S-023 — **FAIL**

| Metric | Soak19 | Soak20 |
| --- | ---: | ---: |
| tape rows in wall | 231516 | **334257** |
| eligible | 163 | **332** |
| `ok`+`partial` | 163 | **176** |
| `not_attempted` | 0 | **156 (47%)** |
| insert_time completed in wall | 163 | **176** |
| item duration p50 / p90 / max | 0.5s / 35s / 140s | **11.6s / 107s / 139s** |

First `not_attempted` at **15:09:57Z** (~44 minutes after the mark). From the **15:10Z** 10-minute bucket onward, every bucket is `done=0` and NA grows (11 → 17 → 20 → 21 → 17 → 25 → 25 → 19). Pending after stop: **156** `insert_time`, **236** `classifier_control`.

Eligible rate roughly doubled vs soak19 (332 vs 163) on a larger tape (334k vs 231k). Combined with always-on creation rescans of prior nulls (**37** this wall) and ungated heavy hydrate, concurrency 1 could not keep up after the first three-quarters of an hour.

### 7. Named sparse-null honesty — **PASS**

On n=176, `ok`+null is **0** for category, event, volume, burst, `avg_entry_price`, `size_vs_volume_24h`, and price-before priors.

`first_protocol_funder` and `last_protocol_funder` are `ok`+null on **133/176**. Those are the rows with `has_protocol_inbound=false`. The **43** protocol-only rows fill both.

`size_vs_market_median_24h` remains absent (**0** keys).

---

## Field-by-field (FE n=176, `b.v20` `fully_enriched`)

Fill = non-null value. Status counts are `field_status`. `ok`+null is called out only where it is non-zero. Both contracts are present: **176** `live_as_of` and **176** `fully_enriched`, both `b.v20`.

### Trade tape

| Column | Nulls | Critique |
| --- | ---: | --- |
| `observation_id`, `transaction_hash`, `proxy_wallet`, `condition_id`, `token_id`, `side`, `price`, `size_shares`, `notional_usdc`, `source`, `archive_start_at` | 0 | Required tape present. |
| `onchain_direction`, `block_number`, `log_index`, `fill_fingerprint` | 0 | Receipt locators landed. |
| `receipt_status` | 0 | ok **112** / partial **64**. |
| `funding_lookup_status` / `wallet_hydrate_status` / `gamma_enrichment_status` | 0 | Status columns populated. Core echoes funding and hydrate **176/176**. |
| `info_knowability_regime` / `knowability_label_source` | 0 | Present. Core `could_outcome_be_knowable` is **true on 176/176** (featuring gate). |
| `outcome` / `outcome_index` | **28** | Repair status: `not_needed` **148**, `ok` **28**. The 28 raw nulls are the 28 repaired rows. |
| `outcome_repaired` / `outcome_index_repaired` | **148** | Null when repair was not needed. |
| Notional band | — | $3k–$5k **64**, ≥$5k **112**. |
| Sides | — | BUY **154**, SELL **22**. Distinct wallets among eligible `ok`+`partial` **62**. |

### Single-trade

| Field | fill | Status | Critique |
| --- | ---: | --- | --- |
| `bet_outcome_prob` | 87.5% (154) | ok 154, `buy_side_exposure_proxy` 22 | Matches SELL count. min 0.14, p50 0.56, max 0.999. |
| `payoff_multiple` | 87.5% (154) | same | min 1.001, p50 1.79, max 7.17. |
| `max_profit_usdc` | 87.5% (154) | same | min 3.12, p50 4407, max 60493. |
| `size_vs_volume_24h` | 98.9% (174) | ok 174, `volume_window_empty` 2 | min 0.004, p50 0.072, max **279**. **1** value >100. No `ok`+null. |
| `secs_to_deadline` | 100% (176) | ok 176 | **1** negative (at or past end). min −35281, p50 411222, max 3679656. |
| `size_vs_market_median_24h` | — | — | Retired. **0** keys. |

### Market context

| Field | fill | Status | Critique |
| --- | ---: | --- | --- |
| `could_outcome_be_knowable` | 100% | ok 176, value **true** 176 | Tautological under this featuring gate. |
| `is_deadline_contract` | 100% | ok 176 | Present (boolean). |
| `proposal_pending` | 100% | ok 176 | All false this wall (`max=0`). |
| `price_before_1m` | 100% (176) | ok 176 | Complete. |
| `price_before_1h` | 96.0% (169) | ok 169, `prior_print_absent` 7 | Honest. |
| `price_drift_1h` | 96.0% (169) | same 7 absent | Tracks the 1h prior. min −0.57, p50 0.04, max 0.68. |
| `price_before_24h` | **18.8% (33)** | ok 33, `prior_print_absent` 143 | Lower fill than soak19’s 46.6%. Still labeled. |
| `volume_1h_rebuilt` | 95.5% (168) | ok 168, `volume_window_empty` 8 | Honest. |
| `volume_24h_rebuilt` | 98.9% (174) | ok 174, `volume_window_empty` 2 | Honest. |
| `outcome_rank_in_event` | 100% | ok 176 | min 1, p50 1, max 2. |

### Wallet / hydrate / archive concentration

| Field | fill | Status | Critique |
| --- | ---: | --- | --- |
| `wallet_hydrate_status` | 100% | ok 176 | hit 60 / partial 116. Echoes the trade column. |
| `wallet_history_complete` | 100% | ok 176 | true on the hydrate hits (**60**). |
| `lifetime_is_first_trade` | 34.1% (60) | ok 60, partial 116 | Fill = hydrate hit. **0** true. |
| `lifetime_trades` | 34.1% | same | p50 2689, max 53661. |
| `lifetime_markets` | 34.1% | same | p50 481, max 7322. |
| `lifetime_resolved_bets` | 34.1% | same | p50 362, max 7812. |
| `lifetime_wins` | 34.1% | same | p50 304, max 4665. |
| `lifetime_expected_wins` | 34.1% | same | p50 197, max 5341. |
| `lifetime_first_trade_ts` | 34.1% (60) | ok 60, partial 116 | Matches hydrate hit. No missing-clock hit. |
| `wallet_age_at_trade` | 34.1% (60) | same | Same rows. min ~1.1 days, p50 ~267 days, max ~1044 days. |
| `archive_start_at` | 100% | ok 176 | Filled. |
| `category_concentration` | 98.3% (173) | ok 173, `archive_priors_absent` 3 | No `ok`+null. p50 0.41, max 1. |
| `event_concentration` | 98.3% (173) | ok 173, `archive_priors_absent` 3 | p50 0.13, max 1. |

### Funding / identity / genesis

| Field | fill | Status | Critique |
| --- | ---: | --- | --- |
| `funding_lookup_status` | 100% | ok 176 | miss **176**. Echoes the trade column. |
| `funding_source` | 100% | ok 176 | `transfer_logs` on all 176. |
| `funding_capital_kind` | 100% | ok 176 | `no_usdc_in_window` **133**, `protocol_only` **43**. |
| `funding_exactness_reason` | 100% | ok 176 | `creation_outside_lookback` **132**, `protocol_only_inbound` **43**, `no_inbound` **1**. |
| `creation_in_window` | 100% | ok 176 | true **2**, false **174**. |
| `has_external_inbound` | 100% | ok 176 | false **176**. |
| `has_protocol_inbound` | 100% | ok 176 | true **43**, false **133**. |
| `external_inbound_count` | 100% | ok 176 | 0. |
| `protocol_inbound_count` | 100% | ok 176 | 0 on empty windows; up to **18** on protocol-only rows. |
| `first_protocol_funder` | 24.4% (43) | **ok 176**, value null on **133** | Empty sidecar when no protocol inbound. |
| `last_protocol_funder` | 24.4% (43) | same | Same. |
| `wallet_created_at` | **100% (176)** | ok 176 | Soak19 gap closed. |
| `owner_address` | 0% | `identity_not_produced` 176 | Never written. |
| `wallet_type` | 0% | `identity_not_produced` 176 | Never written. |
| `first_funder` and the rest of the hit clocks (`first_funded_at`, `first_funded_tx_hash`, `first_funding_usdc`, `first_funding_exact`, `last_funder`, `last_deposit_at`, `last_deposit_usdc`, `last_deposit_to_trade_secs`, `funding_to_notional_ratio`) | 0% | miss **133** / `funding_protocol_only` **43** | No external deposit. Protocol-only rows stay off the external hit fields. |
| `funding_route` | 0% | `funding_route_not_produced` 176 | No external hit to route. |
| `secs_funding_to_first_bet` | 0% | miss / protocol_only | Needs an external funding clock. |

### In-market

| Field | fill | Status | Critique |
| --- | ---: | --- | --- |
| `avg_entry_price` | 89.8% (158) | ok 158, `inventory_flat` 18 | min 0.20, p50 0.52, max 0.999. |
| `fills_in_market_so_far` | 100% | ok 176 | min 1, p50 8, max 77. |
| `wallet_entry_rank` | 100% | ok 176 | min 1, p50 24, max 172. |

### Cluster / burst

| Field | fill | Status | Critique |
| --- | ---: | --- | --- |
| `wallets_same_first_funder`, `funder_fanout`, `funding_cluster_id`, `funding_cluster_size`, `cluster_wallets_in_this_market`, `cluster_same_side_share`, `counterparty_in_same_cluster`, `funded_by_prior_winner` | 0% | miss 176 | No external funder, so the exact-funding gate never opens. |
| `same_side_wallets_5m` / `_30m` / `_2h` | 100% | ok 176 | p50 28 / 51 / 55. max 81 / 160 / 189. |
| `burst_notional_2h` | 100% | ok 176 | min 3575, p50 64717, max 479686. |
| `burst_id` | 93.2% (164) | ok 164, `burst_not_formed` 12 | Honest. |
| `is_burst_originator` | 93.2% | same | Honest. |
| `secs_after_burst_start` | 93.2% | same | min 0, p50 1071, max 2641. |

---

## Watch-list outcomes (pre-soak checklist)

| Watch item | Result |
| --- | --- |
| New funding rows resolve `wallet_created_at` (or settled `no_code` / `invalid_address`) | **PASS** — 58/58 created; reasons only `code_binsearch` / `prior_dim` |
| `invalid block range` / incomplete tip count below soak19’s 9 | **PASS** — 0 invalid-range; 1 timeout incomplete |
| Hydrate hit + first-trade flag has `first_trade_ts` | **PASS** — 0 missing-clock hits; clock fill matches hydrate hits |
| External deposit → newest `last_funder` | **N/A** — no external deposit |
| Truncated prior gets heavy walk | **Likely yes** — ungated; 16 new hits vs 76 truncated; duration tail ≥60s on 61 jobs |
| `RPC_RATE_LIMIT` empty | **PASS** |
| Stopper at mark+2h | **PASS** |

---

## What this means

1. **The creation and tip-chunk fixes worked.** Every new funding dim has a creation time, and the soak19 tip rejection pattern did not repeat.
2. **S-023 failed under a heavier eligible load and heavier per-trade work.** Always-on creation (including rescanning prior nulls), ungated heavy hydrate, and roughly 2× eligible trades left 156 featured trades with no receipt attempt after 15:09Z. Concurrency 1 cannot absorb that mix on a busy wall.
3. **Protocol-only inbound is real and labeled.** 25 new dims / 43 FE rows show Polymarket payout USDC without treating it as external funding. Sidecar funder fields fill only when the flag is true.
4. **Archive empty / protocol windows stayed honest** (`truncated=false`). Do not read “no external deposit” as a scan failure.
5. **`b.v20` bind held** on capital kind and creation. `owner_address` and `wallet_type` remain unproduced. `could_outcome_be_knowable` is true on every featured row because the featuring gate requires it.
6. **Next capacity move is about backlog, not Alchemy getLogs.** Rate limits stayed at 0. The open problem is finishing eligible enrichment under concurrency 1 when creation + heavy hydrate both run.
