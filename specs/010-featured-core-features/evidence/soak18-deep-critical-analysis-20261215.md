# Soak18 deep critical analysis (field-by-field)

**Cohort:** eligible + `receipt∈{ok,partial}` + `fully_enriched` / **`b.v20`**, observed `2026-12-15T23:12:32Z`→`2026-12-16T01:12:32Z`, **n=274**.  
**Machine census:** [`soak18-field-census-20261215.json`](./soak18-field-census-20261215.json)  
**Start note:** [`soak18-start-20261215.md`](./soak18-start-20261215.md)

**Process scope:** concurrency **1**; funding `eth_getLogs` on **publicnode** (Alchemy kept for receipts); young-miss rescan cooldown 30m; block-timestamp cache; `b.v20` agreed-miss Core bind; lookback **250k** / RPC **64** / heavy hydrate **200/120**. Stopper SIGTERM at planned wall. Tracker logged pipeline-stopped, then hung until a later force-kill.

---

## Executive verdict

**Alchemy 429s are gone and S-023 held for the full 2h. Publicnode scan holes are being stored as clean misses, and this window wrote no new `wallet_created_at`.**

| Open item | Live soak18? | Evidence |
| --- | --- | --- |
| **Alchemy `RPC_RATE_LIMIT`** | **PASS** | **0** lines in `/tmp/soak18_tracker.log` for the whole wall |
| **Funding logs off Alchemy** | **YES** | `funding_logs_rpc selected host=polygon-bor.publicnode.com` |
| **S-023 completion** | **PASS (tail only)** | eligible **295**; `ok`+`partial` **274**; `not_attempted` **21**, all at/after `01:09:02Z` |
| **Stopper** | **PASS, exit hung** | SIGTERM `01:12:32Z`; health down; PID stayed until force-kill |
| **`ok`+null honesty** (named sparse fields) | **PASS** | category/event/volume/burst/avg_entry/`size_vs_volume`/priors **0** `ok`+null |
| **`b.v20` miss bind** | **PASS where the dim has the value** | capital-kind echo **274/274**; `wallet_created_at` Core **41/41** of dims that have it |
| **New creation this window** | **FAIL** | new `proxy_funding` **116/116** `wallet_created_at` null; logs **48** `binsearch_unresolved`, **4** `rpc_failed`, **2** `head_unresolved` |
| **External funding / exact** | **Near-zero, and misses are not trustworthy** | new dims **1** hit / **115** miss, all `truncated=false` despite **5,786** failed `eth_getLogs` chunks |
| **FE both contracts** | **PASS** | **274** `live_as_of` + **274** `fully_enriched`, both `b.v20`; arm echo **274/274** |

---

## Were the targeted defects fixed?

### 1. Alchemy throughput — **PASS on 429s**

`RPC_RATE_LIMIT` stayed **0**. Funding Transfer scans did not hit Alchemy. Monthly CU slope is still an Alchemy-UI check; this log cannot see compute units. Peak 429s, which were the soak15/16 failure, did not recur.

### 2. S-023 — **PASS**

| Metric | Soak14 | Soak18 |
| --- | ---: | ---: |
| eligible | 390 | **295** |
| `ok`+`partial` | 43 | **274** |
| `not_attempted` | 347 (89%), cliff ~18m | **21 (7%)**, first at **`01:09:02Z`** (~3.5m before wall) |
| insert completed in wall | 43 | **273** |
| item duration p50 / p90 / max | 248s / 251s | **14s / 40s / 145s** |

10-minute buckets stay `not_attempted=0` from `23:10Z` through `00:50Z`. The last bucket (`01:10Z`) is **0 done / 15 NA** — stop residue, not a mid-run cliff. Pending after stop: **21** `insert_time`, **148** `classifier_control`, **3** `regime_upgrade`. Control backlog is expected; it is not the S-023 cohort.

Speed caveat: p50 ~14s is real, and part of that speed is failed publicnode chunks returning immediately (next section). Do not read p50 as “full 250k scans succeeded quickly.”

### 3. Publicnode `eth_getLogs` — **FAIL (false-clean misses)**

**5,786** `eth_getLogs chunk … failed` lines. New funding rows still say `truncated=false` and `pruned=false`.

Code path: `TransferLogScanner._fetch_chunk_with_handling` returns `(None, False)` on a non-prune error, and `_scan_log_chunks` treats that as an empty chunk and keeps walking. `_scan_token` then sets `truncated=False` unless the whole call raises. A holey scan is stored as a complete miss (`inbound_count=0`, `funding_capital_kind=no_usdc_in_window`, `exactness_reason=missing_wallet_created_at`).

| New `proxy_funding` (`known_at` in wall) | n |
| --- | ---: |
| rows / wallets | **116 / 116** |
| miss / hit / partial | **115 / 1 / 0** |
| `truncated=false` and `pruned=false` | **116** |
| `writer_schema=transfer_logs_v3` | **116** |
| `wallet_created_at` / `owner_address` | **0 / 0** |
| `no_usdc_in_window` + inbound 0 | **115** |
| `external` + inbound 6 | **1** |

The single external hit is wallet `0x9a3fa4…914a`, funder `0x2c0367…58b1`, **755 USDC**, route `router_or_deposit`. It appears on **2** FE rows (two trades). `first_funding_exact=false` because creation is missing. Ratios **5.43** and **6.58**.

### 4. Creation — **FAIL on new scans; bind PASS on old dims**

This window did not resolve creation (publicnode binsearch). Latest-dim vs Core on the FE cohort:

| Check | Result |
| --- | ---: |
| FE rows with a latest funding dim | **274/274** |
| latest dim has `wallet_created_at` | **41** |
| Core `wallet_created_at` filled | **41** |
| capital-kind equal dim↔Core | **274/274** |

The 41 created timestamps are reused earlier dims (Alchemy-era rows), not scans from this wall. `b.v20` miss-bind is doing its job. Creation itself did not.

### 5. Named sparse-null honesty — **PASS**

On n=274 FE, these `ok`+null smells are **0**: category, event, `volume_1h_rebuilt`, burst, `avg_entry_price`, `size_vs_volume_24h`, price-before priors (S-017), hit/`first_funder` (S-018 / S-027).

The only `ok`+null pair in the payload is `first_protocol_funder` and `last_protocol_funder` (**274/274**). `has_protocol_inbound` is **false on all 274**, so those nulls are empty sidecars, not a fake hit.

`size_vs_market_median_24h` is absent (**0/274**).

### 6. Hydrate — **partial-heavy, honest**

| Surface | Result |
| --- | --- |
| FE `wallet_hydrate_status` | hit **131**, partial **140**, skipped_budget **3** |
| New `wallets` rows | partial+`truncated=true` **128**, hit **44** |
| Lifetime Core fill | **~48%** (131/274), status matches hydrate |
| Arm echo vs trade column | **274/274** |

---

## Field-by-field (FE n=274, `b.v20` `fully_enriched`)

Fill = non-null value. Status counts are the `field_status` distribution. `ok`+null is called out only where it is non-zero.

### Trade tape (eligible `ok`/`partial`, n=274)

| Column | Nulls | Critique |
| --- | ---: | --- |
| `observation_id`, `transaction_hash`, `proxy_wallet`, `condition_id`, `token_id`, `side`, `price`, `size_shares`, `notional_usdc`, `source`, `archive_start_at` | 0 | Required tape present. |
| `onchain_direction`, `block_number`, `log_index`, `fill_fingerprint` | 0 | Receipt locators landed on the completed cohort. |
| `receipt_status` | 0 | ok **186** / partial **88**. |
| `funding_lookup_status` / `wallet_hydrate_status` / `gamma_enrichment_status` | 0 | Status columns populated; Core echoes funding and hydrate. |
| `info_knowability_regime` / `knowability_label_source` | 0 | Present. Core `could_outcome_be_knowable` is still **true on 274/274** (featuring-tautological; do not overweight). |
| `outcome` / `outcome_index` | **26** | 24 of those have `outcome_repaired` set. Repair status: `not_needed` **248**, `ok` **24**, `not_attempted` **2**. |
| `outcome_repaired` / `outcome_index_repaired` | **250** | Null when repair was not needed. |
| Notional band | — | $3k–$5k **111**, ≥$5k **163**. |
| Sides | — | BUY **254**, SELL **20**. |

### §2 single-trade

| Field | fill | Status | Critique |
| --- | ---: | --- | --- |
| `bet_outcome_prob` | 92.7% (254) | ok 254, `buy_side_exposure_proxy` 20 | Matches SELL count. Honest. |
| `payoff_multiple` | 92.7% (254) | same | Same. |
| `max_profit_usdc` | 92.7% (254) | same | Same. |
| `size_vs_volume_24h` | 99.6% (273) | ok 273, `volume_window_empty` 1 | min **0.004**, p50 in census, max **944**, **1** value >100. No `ok`+null. |
| `secs_to_deadline` | 100% (274) | ok 274 | **63** negative (at/past end). Stratify with `is_deadline_contract`. |
| `size_vs_market_median_24h` | — | — | Retired. **0** keys. |

### §3 market context

| Field | fill | Status | Critique |
| --- | ---: | --- | --- |
| `could_outcome_be_knowable` | 100% | ok 274, value **true** 274 | Tautological under this featuring gate. |
| `is_deadline_contract` | 100% | ok 274 | false on most rows; true on the deadline slice (see value combos in the query behind the census). |
| `proposal_pending` | 100% | ok 274 | Almost all false; **2** true. |
| `price_before_1m` | 100% | ok 274 | Filled. |
| `price_before_1h` | 92.7% (254) | ok 254, `prior_print_absent` 20 | Named sparse. |
| `price_drift_1h` | 92.7% (254) | same 20 absent | Tracks the 1h prior. |
| `price_before_24h` | **58.0% (159)** | ok 159, `prior_print_absent` 115 | Much healthier than soak14’s 0/43 (that cohort was the early cliff survivors). Still a large absent slice, honestly labeled. |
| `volume_1h_rebuilt` | 98.9% (271) | ok 271, `volume_window_empty` 3 | Honest. |
| `volume_24h_rebuilt` | 99.6% (273) | ok 273, `volume_window_empty` 1 | Honest. |
| `outcome_rank_in_event` | 100% | ok 274 | Filled. |

### §4 wallet / hydrate / archive concentration

| Field | fill | Status | Critique |
| --- | ---: | --- | --- |
| `wallet_hydrate_status` | 100% | ok 274 | hit 131 / partial 140 / skipped_budget 3. Echoes the trade column. |
| `wallet_history_complete` | 100% | ok 274 | true lines up with hydrate **hit** (131); false with partial/skipped. |
| `lifetime_is_first_trade` | 47.8% (131) | ok 131, partial 140, skipped 3 | Fill = hydrate hit. |
| `lifetime_trades` | 47.8% | same | Same. |
| `lifetime_markets` | 47.8% | same | Same. |
| `lifetime_resolved_bets` | 47.8% | same | Same. |
| `lifetime_wins` | 47.8% | same | Same. |
| `lifetime_expected_wins` | 47.8% | same | Same. |
| `lifetime_first_trade_ts` | 47.1% (129) | ok 129, partial 142, skipped 3 | Two hydrate hits lack a first-trade clock. |
| `wallet_age_at_trade` | 47.1% (129) | same | Same two. |
| `archive_start_at` | 100% | ok 274 | Filled. |
| `category_concentration` | 85.4% (234) | ok 234, `category_key_missing` 34, `archive_priors_absent` 6 | Named sparse. No `ok`+null. |
| `event_concentration` | 96.4% (264) | ok 264, `archive_priors_absent` 10 | Named sparse. |

### §4 funding / identity / genesis

| Field | fill | Status | Critique |
| --- | ---: | --- | --- |
| `funding_lookup_status` | 100% | ok 274 | miss **272**, hit **2**. Echoes the trade column. |
| `funding_source` | 100% | ok 274 | `transfer_logs` on all 274, including misses (writer id, not a hit). |
| `funding_capital_kind` | 100% | ok 274 | `no_usdc_in_window` **272**, `external` **2**. Matches dims. **Do not treat the 272 as proven-empty** while chunk failures are unmarked. |
| `funding_exactness_reason` | 100% | ok 274 | `missing_wallet_created_at` **233**, `creation_outside_lookback` **41**. |
| `creation_in_window` | 100% | ok 274 | value **false** on all 274. Consistent with no in-window creation; not evidence that creation was searched successfully this wall. |
| `has_external_inbound` | 100% | ok 274 | true only on the **2** hit rows. |
| `has_protocol_inbound` | 100% | ok 274 | **false** on all 274. |
| `external_inbound_count` | 100% | ok 274 | 0 except the external hit. |
| `protocol_inbound_count` | 100% | ok 274 | 0. |
| `first_protocol_funder` | 0% | **ok 274, value null** | Only `ok`+null in the payload. Matches `has_protocol_inbound=false`. |
| `last_protocol_funder` | 0% | **ok 274, value null** | Same. |
| `wallet_created_at` | **15.0% (41)** | ok 41, `identity_not_produced` 233 | Bind works. The 41 are older dims, not this wall’s scans. |
| `owner_address` | 0% | `identity_not_produced` 274 | Never written. |
| `wallet_type` | 0% | `identity_not_produced` 274 | Never written. |
| `first_funder` | 0.7% (2) | miss 272, ok 2 | Same wallet twice. Not a protocol address. |
| `first_funded_at` | 0.7% (2) | same | Clock present on the hit (block-time path worked for that row). |
| `first_funded_tx_hash` | 0.7% (2) | same | Present on the hit. |
| `first_funding_usdc` | 0.7% (2) | same | **755**. |
| `first_funding_exact` | 0.7% (2) | miss 272, ok 2 | Value **false** on both hits. `exact_true` **0**. |
| `last_funder` / `last_deposit_at` / `last_deposit_usdc` | 0.7% (2) | same | Present only on the hit. |
| `last_deposit_to_trade_secs` | 0.7% (2) | same | Present only on the hit. |
| `funding_to_notional_ratio` | 0.7% (2) | same | **5.43** and **6.58**. |
| `funding_route` | 0.7% (2) | `funding_route_not_produced` 272, ok 2 | `router_or_deposit`. |
| `secs_funding_to_first_bet` | 0% | miss 272, `wallet_hydrate_partial` 1, `inexact_funding_clock` 1 | Needs exact funding plus a clock. Neither hit qualifies. |

### §5 in-market

| Field | fill | Status | Critique |
| --- | ---: | --- | --- |
| `avg_entry_price` | 94.2% (258) | ok 258, `inventory_flat` 16 | Honest. |
| `fills_in_market_so_far` | 100% | ok 274 | Filled. |
| `wallet_entry_rank` | 100% | ok 274 | Filled. |

### §6 cluster / burst

| Field | fill | Status | Critique |
| --- | ---: | --- | --- |
| `wallets_same_first_funder` | 0% | miss 272, `exact_funding_required` 2 | Exact-gated. The 2 hits are inexact. |
| `funder_fanout` | 0% | same | Same. |
| `funding_cluster_id` | 0% | same | Same. |
| `funding_cluster_size` | 0% | same | Same. |
| `cluster_wallets_in_this_market` | 0% | same | Same. |
| `cluster_same_side_share` | 0% | same | Same. |
| `counterparty_in_same_cluster` | 0% | same | Same. |
| `funded_by_prior_winner` | 0% | same | Same. |
| `same_side_wallets_5m` / `_30m` / `_2h` | 100% | ok 274 | Filled. |
| `burst_notional_2h` | 100% | ok 274 | Filled. |
| `burst_id` | 96.4% (264) | ok 264, `burst_not_formed` 10 | Honest. |
| `is_burst_originator` | 96.4% | same | Same. |
| `secs_after_burst_start` | 96.4% | same | Same. |

---

## What this means

1. **Capacity at concurrency 1 is enough for this eligible rate** once getLogs are not stalling on Alchemy 429s. S-023 does not need concurrency 2/3 to pass a 2h wall at the current featuring cutoff.
2. **Moving getLogs to publicnode removed Alchemy 429s and damaged scan honesty.** Failed chunks are dropped on the floor and the row is labeled a complete miss. Coverage numbers (`no_usdc_in_window` 272/274) are not usable for research until a failed chunk forces `truncated` / `partial`.
3. **Creation did not move to publicnode successfully.** `binsearch_unresolved` dominates. Identity on FE is only as good as older Alchemy dims. A small creation/`eth_getCode` path can stay on Alchemy without putting Transfer scans back on Alchemy.
4. **`b.v20` bind is proven** on this cohort: capital-kind, exactness, and creation echo the latest dim, including misses. The gap is the dim contents, not the bind.

## Next change (not done here)

Mark a funding scan `truncated` (status `partial`, exactness `truncated`) when any `eth_getLogs` chunk fails for a reason other than pruned history. Keep getLogs off Alchemy. Leave creation resolution on Alchemy if publicnode binsearch stays unresolved. Do not raise concurrency until scans are honest.
