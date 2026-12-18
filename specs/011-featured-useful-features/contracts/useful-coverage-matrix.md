# Contract: Useful Coverage Matrix

**Slice**: 011-featured-useful-features  
**Owns**: Exact cover of Data.md §§1–6 Priority=`Useful` field ownership for G-053  
**Does not own**: Core matrix (010), Optional catalog, Phase C labels

## Purpose

Every Data.md Priority=`Useful` field appears in exactly one matrix row with an honest storage owner, producer, analysis readiness, and validation wave. This is the FR-001 / FR-014 gate artifact.

## Required columns

| Column | Required | Description |
| --- | --- | --- |
| `data_md_ref` | yes | § + field citation |
| `field_name` | yes | Domain name |
| `storage_owner` | yes | `trade_features.useful` \| `trades` \| `markets` \| `other_native` \| `dual_listed_core` |
| `producer` | yes | Module/function, or `native` / `core_owned` |
| `analysis_readiness` | yes | Per [useful-readiness.md](./useful-readiness.md) |
| `gate_reason` | when not ready/dual | Why analysis must not claim ready |
| `wave` | yes | `U1` \| `U2` \| `U3` \| `U4` |
| `notes` | no | Dual-list, denorm deferred, etc. |

## Exact-cover rules

1. **Include** every Priority=`Useful` row in Data.md §§1–6 (and Delivery B.2 Useful references that name a field).
2. **Exclude** Priority=`Core` (unless dual-listed citation), Priority=`Optional`, Phase C/D labels.
3. Dual-listed: one row with `storage_owner=dual_listed_core` and `analysis_readiness=dual_listed_core`; do not invent a second Useful owner.
4. Native-first: if the fact lives on `trades`/`markets`/other owned grain, set that `storage_owner` and `producer=native` unless a later task adds an explicit denorm.
5. Machine check (tasks): test fails if Data.md Useful inventory and matrix keys disagree.

## Machine-check columns

Exact-cover tests parse the **Inventory** table below (same schema as 010 Core matrix):

| Column | Values |
| --- | --- |
| `field_id` | Exact Data.md Variable cell (compound groups stay one id) |
| `section` | `1`…`6` |
| `storage_grain` | `trades` / `markets` / `trade_features` / join |
| `producer` | Owning module or `native` / `core_owned` |
| `partial_null_rule` | Short Partial/null rule |
| `readiness` | `ready` \| `gated_wash` \| `gated_lambda` \| `gated_funding_cluster` \| `gated_hydrate` \| `gated_identity` \| `dual_listed_core` \| `not_ready` (staged only) |
| `evidence` | Fixture / spot-check pointer |

G-053 close: every row `readiness` ∈ CLOSE set (no `not_ready`).

## Inventory

| field_id | section | storage_grain | producer | partial_null_rule | readiness | evidence |
| --- | --- | --- | --- | --- | --- | --- |
| `observed_at` | 1 | trades | native | local collector clock; ingest_lag derived | ready | native trades column |
| `counterparty_wallets` | 1 | trades | useful_funding_cluster | null until tape pair or receipt | gated_funding_cluster | tests/ingestor/test_useful_funding_cluster.py |
| `fills_in_tx` | 1 | trades | useful_tape_peers | Incomplete unless receipt ok/partial | ready | tests/ingestor/test_useful_tape_peers.py |
| `neg_risk` | 1 | trades | native | durable on trades/markets | ready | native cite |
| `size_zscore_market` | 2 | trade_features | useful_market_counts | full prior-7d history (no row cap); biased if featured-only | ready | tests/ingestor/test_useful_market_counts.py |
| `size_vs_volume_24h_ex_wash` | 2 | trade_features | useful_wash | Partial under featuring; not Core denom | gated_wash | tests/ingestor/test_useful_wash_lambda.py |
| `kyle_lambda_1h`, `kyle_lambda_24h` | 2 | trade_features | useful_signed_flow | persist early; overweight gated | gated_lambda | tests/ingestor/test_useful_wash_lambda.py |
| `lambda_percentile` | 2 | trade_features | useful_signed_flow | `useful.lambda_pct.v1`; persist early; overweight gated | gated_lambda | tests/ingestor/test_useful_wash_lambda.py / test_useful_signed_flow_metrics.py |
| `size_over_implied_depth` | 2 | trade_features | useful_signed_flow | `useful.depth.v1`; inherits λ nulls; overweight gated | gated_lambda | tests/ingestor/test_useful_wash_lambda.py / test_useful_signed_flow_metrics.py |
| `size_vs_wallet_median` | 2 | trade_features | useful_lifetime | full-archive prior median (SQL; no newest-N); stratify hydrate | gated_hydrate | tests/ingestor/test_useful_lifetime_gates.py / test_useful_wallet_size.py |
| `secs_since_market_open` | 2 | trade_features | useful_clocks | null when market open missing | ready | tests/ingestor/test_useful_clocks.py |
| `hour_et`, `weekday`, `off_hours` | 2 | trade_features | useful_clocks | from trade_ts America/New_York | ready | tests/ingestor/test_useful_clocks.py |
| `insider_knowledge_phase` | 3 | trade_features | useful_clocks | soft early/mid/late of [open,end]; Partial if bounds missing; not ground truth | ready | tests/ingestor/test_useful_clocks.py |
| `event_outcome_count` | 3 | markets | native | from markets grain | ready | native cite |
| `volume_24h_ex_wash` | 3 | trade_features | useful_wash | Partial under featuring; not Core denom | gated_wash | tests/ingestor/test_useful_wash_lambda.py |
| `market_wash_share_24h` | 3 | trade_features | useful_wash | Partial under featuring | gated_wash | tests/ingestor/test_useful_wash_lambda.py |
| `trades_10m`, `trades_1h` | 3 | trade_features | useful_market_counts | FP-once full 7d admitted tape (no row cap) | ready | tests/ingestor/test_useful_market_counts.py |
| `unique_traders_24h` | 3 | trade_features | useful_market_counts | full 7d admitted tape (no row cap) | ready | tests/ingestor/test_useful_market_counts.py |
| `buy_imbalance_1h` | 3 | trade_features | useful_signed_flow | convention-signed; overweight gated | gated_lambda | tests/ingestor/test_useful_wash_lambda.py |
| `first_funding_token` | 4 | trade_features | useful_funding_cluster | null when decode fails / no exact funder; never ok+null | gated_funding_cluster / funding_token_missing | tests/ingestor/test_useful_funding_cluster.py |
| `lifetime_last_trade_ts` | 4 | trade_features | useful_lifetime | hydrate dualism | gated_hydrate | tests/ingestor/test_useful_lifetime_gates.py |
| `lifetime_is_first_trade` | 4 | trade_features | useful_lifetime | true only on hydrate hit empty walk | gated_hydrate | tests/ingestor/test_useful_lifetime_gates.py |
| `lifetime_volume_usdc` | 4 | trade_features | useful_lifetime | hydrate dualism | gated_hydrate | tests/ingestor/test_useful_lifetime_gates.py |
| `share_of_lifetime_volume` | 4 | trade_features | useful_lifetime | hydrate hit required for primary | gated_hydrate | tests/ingestor/test_useful_lifetime_gates.py |
| `lifetime_skill_pvalue` | 4 | trade_features | useful_lifetime | `useful.skill.v1` from hydrate closed tallies | gated_hydrate | tests/ingestor/test_useful_lifetime_gates.py |
| `lifetime_realized_pnl`, `lifetime_roi` | 4 | trade_features | useful_lifetime | hydrate closed `realized_pnl_sum` / `cost_basis_sum` | gated_hydrate | tests/ingestor/test_useful_lifetime_gates.py |
| `lifetime_dormancy_days` | 4 | trade_features | useful_lifetime | days since hydrate `last_trade_ts` | gated_hydrate | tests/ingestor/test_useful_lifetime_gates.py |
| `prior_category_win_rate` | 4 | trade_features | useful_lifetime | Partial without archive resolution (parked) | gated_hydrate | tests/ingestor/test_useful_lifetime_gates.py |
| `prior_dormancy_after_win` | 4 | trade_features | useful_lifetime | Partial without archive resolution (parked) | gated_hydrate | tests/ingestor/test_useful_lifetime_gates.py |
| `wallet_round_trip_share` | 4 | trade_features | useful_lifetime | `useful.round_trip.v2` newest 500 prior admitted fills | gated_hydrate | tests/ingestor/test_useful_lifetime_gates.py |
| `wallet_self_cluster_share` | 4 | trade_features | useful_funding_cluster | null stub until cluster formula; readiness stays gated_funding_cluster (never ok+null) | gated_funding_cluster | tests/ingestor/test_useful_funding_cluster.py |
| `bot_cadence_score` | 4 | trade_features | useful_lifetime | `useful.bot_cadence.v2` newest 500 prior fills inter-arrival CV | gated_hydrate | tests/ingestor/test_useful_lifetime_gates.py |
| `secs_since_first_entry` | 5 | trade_features | useful_tape_peers | uncapped MIN first entry; null when no prior in-market entry | ready | tests/ingestor/test_useful_tape_peers.py |
| `split_order_pattern` | 5 | trade_features | useful_tape_peers | Partial without enough fills | ready | tests/ingestor/test_useful_tape_peers.py |
| `share_of_side_volume` | 5 | trade_features | useful_tape_peers | Uncapped 7d outcome (`token_id`)+side; subject included | ready | tests/ingestor/test_useful_tape_peers.py / test_useful_outcome_share.py |
| `hedged` | 5 | trade_features | useful_tape_peers | uncapped EXISTS opposite side; Partial without opposite-side evidence | ready | tests/ingestor/test_useful_tape_peers.py |
| `adding_into_rise` | 5 | trade_features | useful_tape_peers | Partial without prior prints | ready | tests/ingestor/test_useful_tape_peers.py |
| `co_trading_score` | 6 | trade_features | useful_funding_cluster | tape co-occurrence (`useful.cotrade.v1`); persist under funding gate; never ok+null | gated_funding_cluster | tests/ingestor/test_useful_funding_cluster.py / test_useful_cotrade_metrics.py |
| `same_owner_signer` | 6 | trade_features | useful_funding_cluster | gated_identity without owner_address | gated_identity | tests/ingestor/test_useful_funding_cluster.py |
| `similar_size_count_5m`, `_24h`, `_72h` | 6 | trade_features | useful_sync_entry | side-filter → FP-once; ±10% notional band | ready | tests/ingestor/test_useful_sync_entry.py |
| `exact_size_count_5m`, `_24h`, `_72h` | 6 | trade_features | useful_sync_entry | side-filter → FP-once; quantized notional ($0.01) | ready | tests/ingestor/test_useful_sync_entry.py |
| `cross_market_same_event` | 6 | trade_features | useful_sync_entry | wallet same-direction on event siblings (uncapped 7d EXISTS); Partial if event map missing | ready | tests/ingestor/test_useful_sync_entry.py |

## Change control

- Matrix edits that change readiness semantics require spec/plan note and tests.
- Closing G-053 requires: exact cover + every non-gated row `ready` with producer evidence for its wave.
