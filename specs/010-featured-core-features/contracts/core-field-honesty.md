# Contract: Core Field Honesty (bias traceback)

**Feature**: `010-featured-core-features`  
**Owns**: field-level bias / explained-null provenance on Core snapshots  
**Builds on**: [`core-snapshots.md`](./core-snapshots.md), [`core-coverage-matrix.md`](./core-coverage-matrix.md)

## Purpose

Every Core field on `trade_features.payload["core"]` MUST answer:

1. Is this value analysis-safe for primary use?
2. If not (or if null for a non-sparse reason), what is the named source?

Null alone is not an explanation (Data.md Partial rule).

## Payload shape (`feature_version` ≥ `b.v4`)

```json
{
  "core": {
    "status": "ok | degraded | rejected_wash_denominator | …",
    "fields": { "<field_id>": "<value or null>" },
    "field_status": { "<field_id>": "ok | <reason_code>" }
  }
}
```

- `field_status` MUST list every key present in `fields`.
- `ok` = definitionally complete (value present, or an intentional sparse null under a successful producer where the contract still allows `ok` — e.g. §5/§6 tape Core). Absent prior prints are **not** `ok` under `feature_version` ≥ `b.v14` (use `prior_print_absent`).
- Closed reason codes live in `ingestor.archive.core_bias` (`CORE_FIELD_REASONS`).

## Reason classes

| Class | Codes (initial) | Top-level `core.status` |
| --- | --- | --- |
| Bias (can hide or change a value) | `prior_prints_limit`, `rejected_wash_denominator`, `regime_unmapped` | `degraded` (or hard `rejected_*`) |
| Explained null (producer contract) | `buy_side_exposure_proxy`, `sibling_prices_missing`, `prior_print_absent`, `volume_window_empty`, `archive_priors_absent`, `burst_not_formed`, `inventory_flat`, `identity_not_produced`, `funding_route_not_produced`, `wallet_hydrate_partial`, `wallet_hydrate_miss`, `wallet_hydrate_failed`, `wallet_hydrate_pending`, `wallet_hydrate_skipped_budget`, `funding_lookup_partial`, `funding_lookup_miss`, `funding_lookup_failed`, `funding_lookup_pending`, `funding_lookup_skipped_budget`, `funding_clock_missing`, `funding_hit_no_evidence`, `funding_protocol_only`, `exact_funding_required`, `category_key_missing`, `event_key_missing` | does **not** force `degraded` |
| Complete | `ok` | `ok` when no bias codes fire |

### `prior_prints_limit`

Prior-print SQL is bounded by `PRIOR_PRINTS_LOOKBACK` (**48h**, must exceed the longest `price_before_*` lag of 24h) and `PRIOR_PRINTS_LIMIT`. When the cap binds and the oldest loaded print is still newer than a lag cutoff, that lag’s `price_before_*` (and dependent `price_drift_1h` when sourced from a blocked 1h) MUST be null with reason `prior_prints_limit`.

### `prior_print_absent`

Under `feature_version` ≥ `b.v14`, when the prior-print window is **not** truncation-blocked and no convertible print exists at/before the lag cutoff, that lag’s `price_before_*` (and dependent `price_drift_1h` when sourced from an absent 1h) MUST be null with reason `prior_print_absent` — never `ok`.

### `buy_side_exposure_proxy`

§2 prob / payoff / max-profit use API `BUY` as `exposure_increases`. Non-BUY → null those fields with this reason (inventory truth not available).

### `rejected_wash_denominator`

Wash-cleaned volume offered as Core `size_vs_volume_24h` denominator → reject (FR-011).

### `regime_unmapped`

`could_outcome_be_knowable` null because regime is outside the current knowability.v5 map (e.g. legacy labels).

### `sibling_prices_missing`

`outcome_rank_in_event` null when trade-time Gamma `outcomePrices` / token ids are absent or the trade token is not in that map (Data.md: missing siblings → null).

### Sparse §5 / §6 tape Core (named nulls under `b.v16+`)

Under `feature_version` ≥ `b.v16`, sparse §5/§6 nulls MUST NOT use bare `ok`:

| Code | When |
| --- | --- |
| `inventory_flat` | `avg_entry_price` null because inventory ≤ 0 after the subject fill |
| `burst_not_formed` | `burst_id` / `is_burst_originator` / `secs_after_burst_start` null because <3 matching-side wallets in a quiet-bounded 2h span |
| `volume_window_empty` | `volume_1h_rebuilt` / `volume_24h_rebuilt` null because FP-once window has no notionals; also `size_vs_volume_24h` when 24h FP-once volume is missing/≤0 (`b.v18+`) |
| `archive_priors_absent` | `event_concentration` / `category_concentration` null when the subject key is present but archive prior notional total is 0 |

Same-side wallet window counts remain `ok` with value `0` (definitionally complete). Pre-`b.v16` rows may still show `ok`+null for the cases above.

### Wallet/funding explained nulls (`feature_version` ≥ `b.v9`)

Never stamp `ok` for nulls that mean “arm/producer did not supply this”:

| Code | When |
| --- | --- |
| `identity_not_produced` | `owner_address` / `wallet_type` / `wallet_created_at` null (creation/Dune path not written) |
| `funding_route_not_produced` | `funding_route` null (Transfer path does not classify route yet) |
| `wallet_hydrate_partial` / `wallet_hydrate_miss` / `wallet_hydrate_failed` / `wallet_hydrate_pending` / `wallet_hydrate_skipped_budget` | lifetime_* / age null because hydrate status is the named non-hit state (also funder hydrate for `funded_by_prior_winner`) |
| `funding_lookup_partial` / `funding_lookup_miss` / `funding_lookup_failed` / `funding_lookup_pending` / `funding_lookup_skipped_budget` | `funding_source` / funder / deposit / cluster null because funding lookup status is the named non-hit state |
| `funding_clock_missing` | `first_funded_at` / `last_deposit_at` (and derived `secs_*`) null while funding hit still has block and/or tx evidence |
| `funding_hit_no_evidence` | funding status is `hit`, but inbound evidence for the field is absent — clocks without block/tx, **and** null `funding_source` / funder / tx hash / deposit fields (never stamp those `ok` on hit+null). `funding_to_notional_ratio` inherits deposit absence; if a deposit exists but the ratio is still null, leave `ok` (incomputable/sparse). |
| `funding_protocol_only` | Transfer scan found only Polymarket protocol/settlement USDC inbounds (no external); external `first_funder` / clocks / deposits stay null. Capital-kind sidecar fields (`funding_capital_kind`, protocol counts/funders) may still be `ok`. |
| `exact_funding_required` | cluster / fanout / prior-winner null because `first_funding_exact` is not true |
| `category_key_missing` | `category_concentration` null because subject `series_slug` is absent |
| `event_key_missing` | `event_concentration` null because subject `event_id` is absent |

`funding_hit_no_evidence` and `event_key_missing` land under `feature_version` `b.v11`. Granular hydrate/funding non-hit reason split lands under `feature_version` `b.v12`. `prior_print_absent` and hit+null funder-detail honesty land under `feature_version` `b.v14`. `size_vs_market_median_24h` retirement lands under `b.v15`. Named sparse nulls (`volume_window_empty`, `archive_priors_absent`, `burst_not_formed`, `inventory_flat`) land under `b.v16`. Dual capital-kind funding (`funding_capital_kind`, protocol sidecar, `funding_protocol_only`, writer schema `transfer_logs_v3`) lands under `b.v17`. `size_vs_volume_24h` empty-denominator → `volume_window_empty` lands under `b.v18`. Genesis honesty sidecars (`funding_exactness_reason`, `creation_in_window`) and Core `first_funding_usdc` (birth deposit, distinct from `last_deposit_usdc`) land under `b.v19`. Agreed funding **`miss`** dims with current `transfer_logs_v3` payload (plus identity columns) bind into Core under `b.v20` so creation/capital/genesis sidecars are not stuck behind hit-only attach.

Honest sparse nulls under a successful arm (e.g. hydrate `hit` but optional skill key absent; exact funding with high fanout → no cluster id) stay `ok`.

## Primary analysis gate

Primary studies require per-field `field_status=ok` for fields used as inputs (plus tape `data_complete` where relevant). Rows with bias reasons are sensitivity / stratified only.

## Extending the catalog

New type-(3) safety caps or producer proxies MUST:

1. Add a closed reason code to `core_bias`.
2. Detect bind at materialize time (never emit `ok` + a compromised value).
3. Document the code here and on the matrix `partial_null_rule`.
4. Bump `feature_version` when stored honesty semantics change.
