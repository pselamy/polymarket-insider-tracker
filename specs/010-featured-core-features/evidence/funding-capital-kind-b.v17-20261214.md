# Dual capital-kind funding (`b.v17` / `transfer_logs_v3`)

**Date:** 2026-12-14  
**Pin:** `DEFAULT_FEATURE_VERSION` / audit → **`b.v17`**  
**Writer schema:** `transfer_logs_v3` (v2 non-reusable)

## Problem

Soak13 (and earlier) showed almost all funding dims as `miss` with `inbound_count=0` after Polymarket protocol contracts were stripped from `first_funder` (S-026/S-028). Analysis could not tell **true empty lookbacks** from **protocol-payout-only** wallets, and stuffing protocol addresses back into `first_funder` would re-poison cluster/route studies.

## Approach (keep external-only + protocol sidecar)

1. **`first_funder` / `last_funder` / clocks / deposits stay external-only.** `funding_lookup_status=hit` still requires ≥1 external inbound.
2. Transfer payload records both strata:
   - `funding_capital_kind`: `external` | `protocol_only` | `no_usdc_in_window`
   - `has_external_inbound` / `has_protocol_inbound`
   - `external_inbound_count` / `protocol_inbound_count` (`inbound_count` = external count for back-compat)
   - `first_protocol_funder` / `last_protocol_funder` (+ block keys on payload)
3. Core emits the capital-kind fields and stamps external funder/clock nulls as **`funding_protocol_only`** when kind is `protocol_only` (explained; does not force `degraded`).
4. Exactness reason prefers `protocol_only_inbound` over `missing_wallet_created_at` when the window has protocol but no external inbound.

## Analysis use

- Primary external-funding studies: `field_status=ok` on `first_funder` (implies external hit).
- Stratify misses: `funding_capital_kind` / `funding_protocol_only` vs `no_usdc_in_window` / plain `funding_lookup_miss`.
- Never treat `first_protocol_funder` as cluster/exact funder input.

## Verification

- Unit: `tests/ingestor/test_funding_transfer.py`, `tests/ingestor/test_wallet_funding_core.py`, `tests/ingestor/test_funding_sync_currency.py`
- Contracts: `core-field-honesty.md`, `core-coverage-matrix.md`, `Data.md` §4 funding rows
- Live: next soak under `b.v17` should show non-zero `protocol_only` where settlement inbounds exist, with **0** protocol addresses in Core `first_funder` (S-028).

## Ops

- Requeue / reuse: non-`transfer_logs_v3` payloads are not current; honesty requeue script targets `writer_schema!=transfer_logs_v3`.
