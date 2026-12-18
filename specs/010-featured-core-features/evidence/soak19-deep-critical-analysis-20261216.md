# Soak19 deep critical analysis (field-by-field)

**Cohort:** eligible + `receipt∈{ok,partial}` + `fully_enriched` / **`b.v20`**, observed `2026-12-16T06:04:45Z`→`2026-12-16T08:04:45Z`, **n=163**.
**Machine census:** [`soak19-field-census-20261216.json`](./soak19-field-census-20261216.json)
**Start note:** [`soak19-start-20261216.md`](./soak19-start-20261216.md)

**Process scope:** concurrency **1**; archive and live-tracer `eth_getLogs` on **publicnode**; creation `eth_getCode` and its block timestamp on **Alchemy**; a failed archive chunk sets `truncated`; a failed tracer chunk is an incomplete hop. Young-miss cooldown 30m. Lookback **250k** / RPC **64** / heavy hydrate **200/120**. Stopper SIGTERM at the planned wall. The tracker logged pipeline-stopped and exited. Health is down.

---

## Executive verdict

**S-023 held for the whole 2h with zero `not_attempted`. Creation search on Alchemy produced new `wallet_created_at` values. Archive funding scans in this wall are complete empty windows, not unmarked holes. There is still no external USDC deposit on the eligible cohort.**

| Open item | Live soak19? | Evidence |
| --- | --- | --- |
| **Alchemy `RPC_RATE_LIMIT`** | **PASS** | **0** lines in `/tmp/soak19_tracker.log` |
| **Funding logs off Alchemy** | **YES** | one `funding_logs_rpc selected host=polygon-bor.publicnode.com`; tracer logs on the same host |
| **Creation on Alchemy** | **PASS on scans that ran** | `funding_creation_rpc selected host=polygon-mainnet.g.alchemy.com`. **0** `wallet_created_at unresolved`, **0** `creation get_code failed`. New dims **75/97** have `wallet_created_at`, and none of those timestamps were copied from an older row |
| **S-023 completion** | **PASS** | eligible **163**; `ok`+`partial` **163**; `not_attempted` **0** |
| **Stopper** | **PASS** | SIGTERM `08:04:45Z`; pipeline stopped; health down |
| **`ok`+null honesty** | **PASS** | only `first_protocol_funder` / `last_protocol_funder` (**163/163**), and `has_protocol_inbound` is false on all 163 |
| **`b.v20` miss bind** | **PASS** | capital-kind echo **163/163**; `wallet_created_at` Core **66/66** of dims bound to these rows |
| **Archive chunk honesty** | **PASS, no holes this wall** | new dims **97/97** `truncated=false`. The **9** `eth_getLogs` failures are the live tracer (`invalid block range params`), each logged `funding_trace_incomplete` |
| **External funding** | **None this wall** | new dims **0** external / **97** `no_usdc_in_window`. Eligible FE funding status **miss 163** |

---

## Were the targeted defects fixed?

### 1. Alchemy throughput — **PASS on 429s**

`RPC_RATE_LIMIT` stayed **0**. Transfer scans did not use Alchemy. Creation `eth_getCode` did, and it did not log a failure. Monthly CU slope is still an Alchemy-UI check.

### 2. S-023 — **PASS, including the last bucket**

| Metric | Soak18 | Soak19 |
| --- | ---: | ---: |
| tape rows in wall | 224959 | **231516** |
| eligible | 295 | **163** |
| `ok`+`partial` | 274 | **163** |
| `not_attempted` | 21 (7%), first at 01:09Z | **0** |
| insert_time completed in wall | 273 | **163** |
| item duration p50 / p90 / max | 14s / 40s / 145s | **0.5s / 35s / 140s** |

Every 10-minute bucket from `06:00Z` through `07:50Z` is `not_attempted=0`. Pending after stop: **0** `insert_time`, **127** `classifier_control`, **2** `regime_upgrade`.

The p50 is a mix, not a claim that every scan took half a second. **87** insert jobs finished in under 2s (reuse). **73** took at least 10s (a real scan). p90 **35s** and max **140s** are the scan tail.

Eligible count is lower than soak18 (163 vs 295) on a similar tape (231k vs 225k rows). The queue was easier. The pass is still real: nothing eligible was left at the wall.

### 3. Archive `eth_getLogs` — **PASS (complete misses)**

New `proxy_funding` rows (`known_at` in the wall):

| Group | n | `wallet_created_at` | exactness | truncated |
| --- | ---: | ---: | --- | --- |
| miss, no USDC, creation older than the 250k window | **74** | 74 | `creation_outside_lookback` | false |
| miss, no USDC, creation not resolved | **22** | 0 | `missing_wallet_created_at` | false |
| miss, no USDC, creation inside the window | **1** | 1 | `no_inbound` | false |

All **97** are `writer_schema=transfer_logs_v3`, `pruned=false`, inbound 0, `funding_capital_kind=no_usdc_in_window`. **0** partial, **0** external, **0** `first_funding_exact`.

The **9** chunk failures are not these rows. Each is `profiler._funding_rpc` on the live tracer, error `invalid block range params`, followed by `funding_trace_incomplete` with `hops=0`. That path does not write a featuring funding row. Archive scans in this wall did not log a chunk failure, so these 97 empty windows are successful empty responses.

The one in-window creation (`0x51b3f53f…`, exactness `no_inbound`) is a `classifier_control` trade, not one of the 163 eligible rows.

### 4. Creation — **PASS on searches that ran; 22 deferred**

| New dim vs its previous row | n |
| --- | ---: |
| No older dim, creation resolved | **27** |
| Older dim had null creation, this scan resolved it | **48** |
| Same timestamp copied forward | **0** |
| Still null | **22** |

Of the 48 newly resolved wallets, **43** were previous `transfer_logs_v2` misses (those rows are not reused, so this wall re-scanned them). **3** were pending stubs, **1** was a v2 partial with `truncated=true`, **1** was a miss with no schema.

The 22 nulls have no creation-failure log. Split: **7** first-seen wallets, **14** previous v2 misses, **1** previous v2 truncated partial. That matches the insert-backlog defer (skip creation while pending `insert_time` ≥ 3), which returns no timestamp and does not log `unresolved`.

On the eligible FE rows, the latest dim at materialize time has `wallet_created_at` on **66/163**, and Core has the same **66/163**. Capital kind matches **163/163**. The gap against the 75 new timestamps is row mix: many eligible trades bind an older dim, and the in-window creation above is not in this cohort.

### 5. Named sparse-null honesty — **PASS**

On n=163, `ok`+null is **0** for category, event, volume, burst, `avg_entry_price`, `size_vs_volume_24h`, and price-before priors.

`first_protocol_funder` and `last_protocol_funder` are `ok`+null on **163/163**. `has_protocol_inbound` is false on all 163, so those nulls are empty sidecars.

`size_vs_market_median_24h` is absent (**0/163**).

### 6. Hydrate — **partial-heavy, honest, no budget skips**

| Surface | Result |
| --- | --- |
| FE `wallet_hydrate_status` | hit **83**, partial **80**, skipped_budget **0** |
| New `wallets` rows | partial+`truncated=true` **71**, hit **34**, failed **1** |
| Lifetime Core fill | **83/163**, matching hydrate hit |
| First-trade clock | **82/163**. **1** hydrate hit has no `lifetime_first_trade_ts` (status on that field is partial) |
| Arm echo vs trade column | **163/163** |

`wallet_history_complete` is true on **83**, the hydrate hits.

---

## Field-by-field (FE n=163, `b.v20` `fully_enriched`)

Fill = non-null value. Status counts are `field_status`. `ok`+null is called out only where it is non-zero. Both contracts are present: **163** `live_as_of` and **163** `fully_enriched`, both `b.v20`.

### Trade tape

| Column | Nulls | Critique |
| --- | ---: | --- |
| `observation_id`, `transaction_hash`, `proxy_wallet`, `condition_id`, `token_id`, `side`, `price`, `size_shares`, `notional_usdc`, `source`, `archive_start_at` | 0 | Required tape present. |
| `onchain_direction`, `block_number`, `log_index`, `fill_fingerprint` | 0 | Receipt locators landed. |
| `receipt_status` | 0 | ok **104** / partial **59**. |
| `funding_lookup_status` / `wallet_hydrate_status` / `gamma_enrichment_status` | 0 | Status columns populated. Core echoes funding and hydrate **163/163**. |
| `info_knowability_regime` / `knowability_label_source` | 0 | Present. Core `could_outcome_be_knowable` is **true on 163/163** (featuring gate). |
| `outcome` / `outcome_index` | **24** | Repair status: `not_needed` **139**, `ok` **24**. The 24 raw nulls are the 24 repaired rows. |
| `outcome_repaired` / `outcome_index_repaired` | **139** | Null when repair was not needed. |
| Notional band | — | $3k–$5k **88**, ≥$5k **75**. |
| Sides | — | BUY **135**, SELL **28**. Distinct wallets **71**. |

### Single-trade

| Field | fill | Status | Critique |
| --- | ---: | --- | --- |
| `bet_outcome_prob` | 82.8% (135) | ok 135, `buy_side_exposure_proxy` 28 | Matches SELL count. min 0.20, p50 0.73, max 0.999. |
| `payoff_multiple` | 82.8% (135) | same | min 1.001, p50 1.36, max 5.10. |
| `max_profit_usdc` | 82.8% (135) | same | min 3.07, p50 1551, max 75625. |
| `size_vs_volume_24h` | 98.2% (160) | ok 160, `volume_window_empty` 3 | min 0.005, p50 0.067, max **162**. **1** value >100. No `ok`+null. |
| `secs_to_deadline` | 100% (163) | ok 163 | **45** negative (at or past end). min −10577, p50 521720, max 1981736. Stratify with `is_deadline_contract` (**20** true). |
| `size_vs_market_median_24h` | — | — | Retired. **0** keys. |

### Market context

| Field | fill | Status | Critique |
| --- | ---: | --- | --- |
| `could_outcome_be_knowable` | 100% | ok 163, value **true** 163 | Tautological under this featuring gate. |
| `is_deadline_contract` | 100% | ok 163 | **20** true. |
| `proposal_pending` | 100% | ok 163 | **4** true. |
| `price_before_1m` | 98.8% (161) | ok 161, `prior_print_absent` 2 | Honest. |
| `price_before_1h` | 78.5% (128) | ok 128, `prior_print_absent` 35 | Honest. |
| `price_drift_1h` | 78.5% (128) | same 35 absent | Tracks the 1h prior. min −0.35, p50 0.05, max 0.59. |
| `price_before_24h` | **46.6% (76)** | ok 76, `prior_print_absent` 87 | Lower fill than soak18's 58% (159/274). Still labeled. |
| `volume_1h_rebuilt` | 93.3% (152) | ok 152, `volume_window_empty` 11 | Honest. |
| `volume_24h_rebuilt` | 98.2% (160) | ok 160, `volume_window_empty` 3 | Honest. |
| `outcome_rank_in_event` | 100% | ok 163 | min 1, p50 2, max 2. |

### Wallet / hydrate / archive concentration

| Field | fill | Status | Critique |
| --- | ---: | --- | --- |
| `wallet_hydrate_status` | 100% | ok 163 | hit 83 / partial 80. Echoes the trade column. |
| `wallet_history_complete` | 100% | ok 163 | true **83**, lined up with hydrate hit. |
| `lifetime_is_first_trade` | 50.9% (83) | ok 83, partial 80 | Fill = hydrate hit. **1** true. |
| `lifetime_trades` | 50.9% | same | p50 2521, max 94010. |
| `lifetime_markets` | 50.9% | same | p50 481, max 9775. |
| `lifetime_resolved_bets` | 50.9% | same | p50 214, max 9743. |
| `lifetime_wins` | 50.9% | same | p50 192, max 8803. |
| `lifetime_expected_wins` | 50.9% | same | p50 108, max 9043. |
| `lifetime_first_trade_ts` | 50.3% (82) | ok 82, partial 81 | One hydrate hit lacks the clock. |
| `wallet_age_at_trade` | 50.3% (82) | same | Same row. min ~6.6 days, p50 ~166 days, max ~936 days. |
| `archive_start_at` | 100% | ok 163 | Filled. |
| `category_concentration` | 95.7% (156) | ok 156, `category_key_missing` 4, `archive_priors_absent` 3 | No `ok`+null. p50 0.46, max 1. |
| `event_concentration` | 98.2% (160) | ok 160, `archive_priors_absent` 3 | p50 0.064, max 1. |

### Funding / identity / genesis

| Field | fill | Status | Critique |
| --- | ---: | --- | --- |
| `funding_lookup_status` | 100% | ok 163 | miss **163**. Echoes the trade column. |
| `funding_source` | 100% | ok 163 | `transfer_logs` on all 163. Writer id, including misses. |
| `funding_capital_kind` | 100% | ok 163 | `no_usdc_in_window` **163**. Matches dims. These eligible rows did not see a failed archive chunk. |
| `funding_exactness_reason` | 100% | ok 163 | `missing_wallet_created_at` **97**, `creation_outside_lookback` **66**. |
| `creation_in_window` | 100% | ok 163 | value **false** on all 163. The one in-window creation this wall is a control trade, outside this cohort. |
| `has_external_inbound` | 100% | ok 163 | false **163**. |
| `has_protocol_inbound` | 100% | ok 163 | false **163**. |
| `external_inbound_count` | 100% | ok 163 | 0. |
| `protocol_inbound_count` | 100% | ok 163 | 0. |
| `first_protocol_funder` | 0% | **ok 163, value null** | Empty sidecar. |
| `last_protocol_funder` | 0% | **ok 163, value null** | Same. |
| `wallet_created_at` | **40.5% (66)** | ok 66, `identity_not_produced` 97 | Bind matches the dim. The 66 are rows whose latest dim has a creation time. |
| `owner_address` | 0% | `identity_not_produced` 163 | Never written. |
| `wallet_type` | 0% | `identity_not_produced` 163 | Never written. |
| `first_funder` and the rest of the hit clocks (`first_funded_at`, `first_funded_tx_hash`, `first_funding_usdc`, `first_funding_exact`, `last_funder`, `last_deposit_at`, `last_deposit_usdc`, `last_deposit_to_trade_secs`, `funding_to_notional_ratio`) | 0% | miss 163 | No external deposit on this cohort. |
| `funding_route` | 0% | `funding_route_not_produced` 163 | No hit to route. |
| `secs_funding_to_first_bet` | 0% | miss 163 | Needs an external funding clock. |

### In-market

| Field | fill | Status | Critique |
| --- | ---: | --- | --- |
| `avg_entry_price` | 88.3% (144) | ok 144, `inventory_flat` 19 | min 0.20, p50 0.77, max 0.999. |
| `fills_in_market_so_far` | 100% | ok 163 | min 1, p50 6, max 66. |
| `wallet_entry_rank` | 100% | ok 163 | min 1, p50 46, max 216. |

### Cluster / burst

| Field | fill | Status | Critique |
| --- | ---: | --- | --- |
| `wallets_same_first_funder`, `funder_fanout`, `funding_cluster_id`, `funding_cluster_size`, `cluster_wallets_in_this_market`, `cluster_same_side_share`, `counterparty_in_same_cluster`, `funded_by_prior_winner` | 0% | miss 163 | No external funder, so the exact-funding gate never opens. |
| `same_side_wallets_5m` / `_30m` / `_2h` | 100% | ok 163 | p50 21 / 41 / 51. max 85 / 165 / 180. |
| `burst_notional_2h` | 100% | ok 163 | min 3324, p50 45763, max 374250. |
| `burst_id` | 93.3% (152) | ok 152, `burst_not_formed` 11 | Honest. |
| `is_burst_originator` | 93.3% | same | Honest. |
| `secs_after_burst_start` | 93.3% | same | min 0, p50 1490, max 6224. |

---

## What this means

1. **Concurrency 1 kept the eligible queue finished for the whole wall**, with a lighter eligible rate than soak18 (163 vs 295). The last 10 minutes did not leave a tail.
2. **Creation on Alchemy worked when the search ran.** 75 new timestamps, 0 copied from an older row, 0 getCode failures. 48 of those wallets previously had a null creation time. The 22 nulls are the backlog defer, not a publicnode archive rejection.
3. **The empty funding windows in this wall are usable as empty.** Archive chunk failures were 0, and every new dim says `truncated=false`. Do not treat that as "external funding is rare forever." This 2h eligible cohort simply had no external USDC deposit. Cluster and route fields stay empty for that reason.
4. **The live tracer still has a publicnode range rejection** (`invalid block range params`, 9 wallets, 0 hops). Those hops are marked incomplete, so they are not stored as a proven miss. They are not the featuring funding rows.
5. **`b.v20` bind held** on capital kind and creation. `owner_address` and `wallet_type` remain unproduced. `could_outcome_be_knowable` is true on every featured row because the featuring gate requires it.
