# Contract: Core Coverage Matrix

**Feature**: `010-featured-core-features`  
**Owns**: FR-001, FR-001a, SC-001

## Purpose

Inventory every Data.md **§§1–6** Priority=`Core` field with producer, storage grain, Partial/null rule, readiness, and evidence. This contract is the acceptance diff surface for G-052.

## Normative source

[`Data.md`](../../../Data.md) field tables in sections 1–6 (and wallet-history dualism constraints that apply to those fields).

**Out of matrix:** Data.md §§7–8 label/after-trade Core rows (Phase C); §9 provenance unless required by a §§1–6 Core row.

## Required columns

| Column | Required values |
| --- | --- |
| `field_id` | Exact Data.md field / group name |
| `section` | `1`…`6` |
| `storage_grain` | `trades` / `markets` / `trade_features` / `wallets` / `proxy_funding` / documented join |
| `producer` | Owning module/arm or `a0`/`a1`/`007` inherited |
| `partial_null_rule` | Short rule; must cite status column when Partial |
| `readiness` | `ready` \| `gated_wallet_funding` \| `gated_lambda` \| `not_ready` |
| `evidence` | Fixture path and/or disposable spot-check receipt |

## Readiness rules

- `not_ready` is allowed only during staged implement **before** G-052 close; at close it MUST be cleared or converted to a locked gate.
- Locked gates at G-052 close: **`gated_wallet_funding`**, **`gated_lambda`** only.
- Inherited A0/A1/007 facts may be `ready` when existing tests/evidence already prove them; still list them (no silent omission).

## Validation

1. Parse Data.md §§1–6 Core rows → set S.  
2. Parse matrix → set M.  
3. Require S ⊆ M and M ⊆ S (exact cover).  
4. For G-052 Closed claim: every row `readiness ∈ {ready, gated_wallet_funding, gated_lambda}`.

## Status

Inventory authored for US1 (T004/T013). Rows with `not_ready` are staged until later user stories flip them to `ready` or a locked gate; G-052 stays Open until close rules pass.

**λ / signed overweight:** No Data.md §§1–6 Priority=`Core` λ rows exist today (kyle / signed imbalance remain Useful). The `gated_lambda` readiness value and `lambda_overweight_ready` API still apply if any Core overweight row is added; do not treat Useful λ as Core-ready.

## Inventory

| field_id | section | storage_grain | producer | partial_null_rule | readiness | evidence |
| --- | --- | --- | --- | --- | --- | --- |
| `observation_id` | 1 | trades | a0 | required on admitted trade or null with documented miss | ready | tests/ingestor (trades insert) |
| `transaction_hash` | 1 | trades | a0 | required on admitted trade or null with documented miss | ready | tests/ingestor (trades insert) |
| `receipt_status` | 1 | trades | 007+010-honesty | null when receipt_status not ok/partial | ready | tests/ingestor/test_core_producer_honesty.py |
| `gamma_enrichment_status` | 1 | trades | 007+010-honesty | status column owns Partial | ready | tests/ingestor/test_core_producer_honesty.py |
| `log_index`, `block_number` | 1 | trades | 007+010-honesty | null until receipt supplies locators | ready | tests/ingestor/test_core_producer_honesty.py |
| `trade_ts` | 1 | trades | a0 | required on admitted trade or null with documented miss | ready | tests/ingestor (trades insert) |
| `proxy_wallet` | 1 | trades | a0 | required on admitted trade or null with documented miss | ready | tests/ingestor (trades insert) |
| `condition_id`, `token_id`, `outcome`, `outcome_index` | 1 | trades | a0 | required on admitted trade or null with documented miss | ready | tests/ingestor (trades insert) |
| `outcome_repaired`, `outcome_index_repaired`, `outcome_repair_status` | 1 | trades | a0 | required on admitted trade or null with documented miss | ready | tests/ingestor (trades insert) |
| `side` | 1 | trades | a0 | required on admitted trade or null with documented miss | ready | tests/ingestor (trades insert) |
| `onchain_direction` | 1 | trades | 007+010-honesty | null until receipt supplies locators | ready | tests/ingestor/test_core_producer_honesty.py |
| `price` | 1 | trades | a0 | required on admitted trade or null with documented miss | ready | tests/ingestor (trades insert) |
| `size_shares`, `notional_usdc` | 1 | trades | a0 | required on admitted trade or null with documented miss | ready | tests/ingestor (trades insert) |
| `exchange_version` | 1 | trades | a0 | required on admitted trade or null with documented miss | ready | tests/ingestor (trades insert) |
| `title`, `slug`, `event_slug` | 1 | markets | a1+010-honesty | null when markets snapshot missing at trade_ts | ready | tests/ingestor/test_core_producer_honesty.py |
| `source` | 1 | trades | a0 | required on admitted trade or null with documented miss | ready | tests/ingestor (trades insert) |
| `raw_row_json` | 1 | trades | a0 | required on admitted trade or null with documented miss | ready | tests/ingestor (trades insert) |
| `wallet_history_complete`, `archive_start_at` | 1 | trades | wallet_funding_core | required on admitted trade or null with documented miss | gated_wallet_funding | tests/ingestor/test_wallet_funding_core.py; producer under `b.v8` still gated; A-013/A-014 |
| `bet_outcome_prob` | 2 | trade_features | single_trade_core | null + `field_status=buy_side_exposure_proxy` when not BUY; never fake-ok | ready | tests/ingestor/test_core_snapshots.py; core-field-honesty |
| `payoff_multiple` | 2 | trade_features | single_trade_core | null + `field_status=buy_side_exposure_proxy` when not BUY; never fake-ok | ready | tests/ingestor/test_core_snapshots.py; core-field-honesty |
| `max_profit_usdc` | 2 | trade_features | single_trade_core | null + `field_status=buy_side_exposure_proxy` when not BUY; never fake-ok | ready | tests/ingestor/test_core_snapshots.py; core-field-honesty |
| `size_vs_market_median_24h` | 2 | — | — | **Retired `b.v15+`** — omitted from Core payload (not meaningful under featuring notional gate) | retired | soak12 deep analysis; `single_trade_core` no longer emits key |
| `size_vs_volume_24h` | 2 | trade_features | single_trade_core | null + `volume_window_empty` when 24h FP-once volume missing/≤0 (`b.v18+`); wash denom → reject | ready | tests/ingestor/test_core_snapshots.py |
| `secs_to_deadline` | 2 | trade_features | single_trade_core | null when end_date missing at trade_ts; negatives = at/past end; stratify with `is_deadline_contract` (no separate `deadline_state` Core field) | ready | tests/ingestor/test_core_snapshots.py; Data.md |
| `question`, `description`, `resolution_source` | 3 | markets | a1 | null when markets snapshot missing at trade_ts | ready | tests/ingestor (markets/knowability) |
| `event_id`, `event_title`, `sibling_markets` | 3 | markets | a1 | null when markets snapshot missing at trade_ts | ready | tests/ingestor (markets/knowability) |
| `tags` | 3 | markets | a1 | null when markets snapshot missing at trade_ts | ready | tests/ingestor (markets/knowability) |
| `category` | 3 | markets | a1 | null when markets snapshot missing at trade_ts | ready | tests/ingestor (markets/knowability) |
| `category_source`, `category_tag_slug` | 3 | markets | a1 | null when markets snapshot missing at trade_ts | ready | tests/ingestor (markets/knowability) |
| `series_slug`, `series_recurrence` | 3 | markets | a1 | null when markets snapshot missing at trade_ts | ready | tests/ingestor (markets/knowability) |
| `knowability_template_id` | 3 | markets | a1 | null when markets snapshot missing at trade_ts | ready | tests/ingestor (markets/knowability) |
| `info_knowability_regime` | 3 | markets | a1 | null when markets snapshot missing at trade_ts | ready | tests/ingestor (markets/knowability) |
| `knowability_label_source` | 3 | markets | a1 | null when markets snapshot missing at trade_ts | ready | tests/ingestor (markets/knowability) |
| `knowability_confidence`, `knowability_model_version` | 3 | markets | a1 | null when markets snapshot missing at trade_ts | ready | tests/ingestor (markets/knowability) |
| `could_outcome_be_knowable` | 3 | trade_features | market_context_core | null when unknown/missing (`ok`); legacy unmapped → `field_status=regime_unmapped`; **do not overweight in featured FE soaks** (tautological under private-edge featuring) | ready | tests/ingestor/test_market_context_core.py; core-field-honesty `b.v4`; Data.md |
| `is_deadline_contract` | 3 | trade_features | market_context_core | boolean from question cues / endDate presence | ready | tests/ingestor/test_market_context_core.py; rematerialize `b.v3` |
| `uma_resolution_status` | 3 | markets | a1 | null when markets snapshot missing at trade_ts | ready | tests/ingestor (markets/knowability) |
| `proposal_pending` | 3 | trade_features | market_context_core | false when UMA statuses missing; true on proposed | ready | tests/ingestor/test_market_context_core.py; rematerialize `b.v3` |
| `market_created_at`, `end_date` | 3 | markets | a1 | null when markets snapshot missing at trade_ts | ready | tests/ingestor (markets/knowability) |
| `outcome_rank_in_event` | 3 | trade_features | market_context_core | null + `sibling_prices_missing` when Gamma prices absent; 1=favourite | ready | tests/ingestor/test_market_context_core.py; core-field-honesty `b.v5` |
| `price_before` (1 min, 1 h, 24 h) | 3 | trade_features | market_context_core | null when no prior FP-once print ≤ lag (`ok`); cap-bind → null + `prior_prints_limit`; lookback 48h (`b.v9`) so 24h lag is inside window | ready | tests/ingestor/test_market_context_core.py; core-field-honesty `b.v9` |
| `price_drift_1h` | 3 | trade_features | market_context_core | null when `price_before_1h` null; inherits `prior_prints_limit` when 1h blocked | ready | tests/ingestor/test_market_context_core.py; core-field-honesty `b.v4` |
| `volume_24h_rebuilt`, `volume_1h_rebuilt` | 3 | trade_features | market_context_core | null + `volume_window_empty` when empty FP-once window (`b.v16+`); never wash-cleaned | ready | tests/ingestor/test_market_context_core.py |
| `owner_address`, `wallet_type` | 4 | trade_features | wallet_funding_core | null + `identity_not_produced` until creation writer (`b.v9`) | gated_wallet_funding | tests/ingestor/test_wallet_funding_core.py; A-013/A-014 or 010 equivalent |
| `wallet_created_at` | 4 | trade_features | wallet_funding_core | null + `identity_not_produced` until written; agreed miss + v3 binds creation (`b.v20+`) | gated_wallet_funding | tests/ingestor/test_core_funding_arm_bind.py; A-013/A-014 or 010 equivalent |
| `first_funded_at`, `first_funder` | 4 | trade_features | wallet_funding_core | external-only; protocol-only → null + `funding_protocol_only` (`b.v17+`); else miss/partial reasons; clock null with block/tx → `funding_clock_missing` | gated_wallet_funding | tests/ingestor/test_wallet_funding_core.py; A-013/A-014 or 010 equivalent |
| `first_funded_tx_hash` | 4 | trade_features | wallet_funding_core | null + status until wallet/funding honesty | gated_wallet_funding | tests/ingestor/test_core_wallet_funding_gates.py; A-013/A-014 or 010 equivalent |
| `first_funding_usdc` | 4 | trade_features | wallet_funding_core | birth deposit on external hit (`b.v19+`); protocol-only → null + `funding_protocol_only`; else miss/hit-null reasons | gated_wallet_funding | tests/ingestor/test_wallet_funding_core.py; tests/ingestor/test_funding_transfer.py |
| `funding_exactness_reason`, `creation_in_window` | 4 | trade_features | wallet_funding_core | Transfer genesis / lookback honesty sidecars (`b.v19+`); echo payload `exactness_reason`; agreed miss binds under `b.v20+` | gated_wallet_funding | tests/ingestor/test_wallet_funding_core.py; tests/ingestor/test_core_funding_arm_bind.py |
| `funding_capital_kind`, `has_external_inbound`, `has_protocol_inbound` | 4 | trade_features | wallet_funding_core | Transfer capital stratum + booleans (`b.v17+` / `transfer_logs_v3`) | gated_wallet_funding | tests/ingestor/test_wallet_funding_core.py; tests/ingestor/test_funding_transfer.py |
| `external_inbound_count`, `protocol_inbound_count` | 4 | trade_features | wallet_funding_core | window counts after protocol split (`b.v17+`) | gated_wallet_funding | tests/ingestor/test_funding_transfer.py |
| `first_protocol_funder`, `last_protocol_funder` | 4 | trade_features | wallet_funding_core | protocol sidecar; never copied into `first_funder` (`b.v17+`) | gated_wallet_funding | tests/ingestor/test_wallet_funding_core.py |
| `funding_source` | 4 | trade_features | wallet_funding_core | null + status until wallet/funding honesty | gated_wallet_funding | tests/ingestor/test_core_wallet_funding_gates.py; A-013/A-014 or 010 equivalent |
| `first_funding_exact` | 4 | trade_features | wallet_funding_core | null + status until wallet/funding honesty | gated_wallet_funding | tests/ingestor/test_core_wallet_funding_gates.py; A-013/A-014 or 010 equivalent |
| `funding_route` | 4 | trade_features | wallet_funding_core | null + `funding_route_not_produced` until route classifier (`b.v9`) | gated_wallet_funding | tests/ingestor/test_wallet_funding_core.py; A-013/A-014 or 010 equivalent |
| `secs_funding_to_first_bet` | 4 | trade_features | wallet_funding_core | null + status until wallet/funding honesty | gated_wallet_funding | tests/ingestor/test_core_wallet_funding_gates.py; A-013/A-014 or 010 equivalent |
| `last_deposit_at`, `last_funder`, `last_deposit_usdc` | 4 | trade_features | wallet_funding_core | null + status until wallet/funding honesty | gated_wallet_funding | tests/ingestor/test_core_wallet_funding_gates.py; A-013/A-014 or 010 equivalent |
| `last_deposit_to_trade_secs` | 4 | trade_features | wallet_funding_core | null + status until wallet/funding honesty | gated_wallet_funding | tests/ingestor/test_core_wallet_funding_gates.py; A-013/A-014 or 010 equivalent |
| `funding_to_notional_ratio` | 4 | trade_features | wallet_funding_core | null + status until wallet/funding honesty | gated_wallet_funding | tests/ingestor/test_core_wallet_funding_gates.py; A-013/A-014 or 010 equivalent |
| `funding_lookup_status` | 4 | trade_features | wallet_funding_core | status column owns Partial; Core null until honesty | gated_wallet_funding | tests/ingestor/test_core_wallet_funding_gates.py; A-013/A-014 or 010 equivalent |
| `wallet_hydrate_status` | 4 | trade_features | wallet_funding_core | status column owns Partial; Core null until honesty | gated_wallet_funding | tests/ingestor/test_core_wallet_funding_gates.py; A-013/A-014 or 010 equivalent |
| `lifetime_first_trade_ts` | 4 | trade_features | wallet_funding_core | null + status until wallet/funding honesty | gated_wallet_funding | tests/ingestor/test_core_wallet_funding_gates.py; A-013/A-014 or 010 equivalent |
| `wallet_age_at_trade` | 4 | trade_features | wallet_funding_core | null + status until wallet/funding honesty | gated_wallet_funding | tests/ingestor/test_core_wallet_funding_gates.py; A-013/A-014 or 010 equivalent |
| `lifetime_trades`, `lifetime_markets` | 4 | trade_features | wallet_funding_core | null + status until wallet/funding honesty | gated_wallet_funding | tests/ingestor/test_core_wallet_funding_gates.py; A-013/A-014 or 010 equivalent |
| `lifetime_resolved_bets`, `lifetime_wins` | 4 | trade_features | wallet_funding_core | null + status until wallet/funding honesty | gated_wallet_funding | tests/ingestor/test_core_wallet_funding_gates.py; A-013/A-014 or 010 equivalent |
| `lifetime_expected_wins` | 4 | trade_features | wallet_funding_core | null + status until wallet/funding honesty | gated_wallet_funding | tests/ingestor/test_core_wallet_funding_gates.py; A-013/A-014 or 010 equivalent |
| `event_concentration` | 4 | trade_features | archive_wallet_core | uncapped FP-once archive priors; null + `event_key_missing` when event_id absent; null + `archive_priors_absent` when key present but prior total 0 (`b.v16+`) | gated_wallet_funding | tests/ingestor/test_archive_wallet_core.py; A-013/A-014 or 010 equivalent |
| `category_concentration` | 4 | trade_features | archive_wallet_core | uncapped FP-once archive priors; null + `category_key_missing` when series_slug absent; null + `archive_priors_absent` when key present but prior total 0 (`b.v16+`) | gated_wallet_funding | tests/ingestor/test_archive_wallet_core.py; A-013/A-014 or 010 equivalent |
| `avg_entry_price` | 5 | trade_features | wallet_in_market_core | null + `inventory_flat` when inventory ≤ 0 after fills (`b.v16+`) | ready | tests/ingestor/test_wallet_in_market_core.py |
| `fills_in_market_so_far` | 5 | trade_features | wallet_in_market_core | count of wallet legs in market ≤ subject (tape order) | ready | tests/ingestor/test_wallet_in_market_core.py; `b.v6` |
| `wallet_entry_rank` | 5 | trade_features | wallet_in_market_core | first-entry rank on (token, side) by tape order; 1=first | ready | tests/ingestor/test_wallet_in_market_core.py; `b.v6` |
| `wallets_same_first_funder` | 6 | trade_features | wallet_funding_core | null when producer status not ok; never fake-ok | gated_wallet_funding | tests/ingestor/test_core_wallet_funding_gates.py; A-013/A-014 or 010 equivalent |
| `funder_fanout` | 6 | trade_features | wallet_funding_core | null when producer status not ok; never fake-ok | gated_wallet_funding | tests/ingestor/test_core_wallet_funding_gates.py; A-013/A-014 or 010 equivalent |
| `funding_cluster_id`, `funding_cluster_size` | 6 | trade_features | wallet_funding_core | null when producer status not ok; never fake-ok | gated_wallet_funding | tests/ingestor/test_core_wallet_funding_gates.py; A-013/A-014 or 010 equivalent |
| `cluster_wallets_in_this_market` | 6 | trade_features | wallet_funding_core | exact low-fanout only; FP match-once notionals ≤ trade_ts | gated_wallet_funding | tests/ingestor/test_funding_cluster_core.py; A-013/A-014 |
| `cluster_same_side_share` | 6 | trade_features | wallet_funding_core | exact low-fanout only; same-token share of FP-once notional | gated_wallet_funding | tests/ingestor/test_funding_cluster_core.py; A-013/A-014 |
| `counterparty_in_same_cluster` | 6 | trade_features | wallet_funding_core | exact low-fanout only; other cluster wallet shares subject FP | gated_wallet_funding | tests/ingestor/test_funding_cluster_core.py; A-013/A-014 |
| `funded_by_prior_winner` | 6 | trade_features | wallet_funding_core | exact only; funder hydrate hit + wins>expected_wins; else null | gated_wallet_funding | tests/ingestor/test_funding_cluster_core.py; A-013/A-014 |
| `same_side_wallets_5m`, `_30m`, `_2h` | 6 | trade_features | same_side_burst_core | distinct matching-side wallets before subject; subject excluded | ready | tests/ingestor/test_same_side_burst_core.py; `b.v6` |
| `burst_notional_2h` | 6 | trade_features | same_side_burst_core | FP match-once matching-side notional in 2h incl. subject | ready | tests/ingestor/test_same_side_burst_core.py; `b.v6` |
| `burst_id` | 6 | trade_features | same_side_burst_core | null + `burst_not_formed` when <3 wallets in 2h (`b.v16+`); else origin observation_id | ready | tests/ingestor/test_same_side_burst_core.py |
| `is_burst_originator` | 6 | trade_features | same_side_burst_core | null + `burst_not_formed` when no burst (`b.v16+`); else subject==origin | ready | tests/ingestor/test_same_side_burst_core.py |
| `secs_after_burst_start` | 6 | trade_features | same_side_burst_core | null + `burst_not_formed` when no burst (`b.v16+`); else seconds since origin | ready | tests/ingestor/test_same_side_burst_core.py |
