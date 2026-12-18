# Field clarity: genesis meta + birth deposit (`b.v19`)

**Date:** 2026-12-14  
**Pin:** `DEFAULT_FEATURE_VERSION` / audit → **`b.v19`**

## Scope (implemented)

| Change | Why |
| --- | --- |
| Core `funding_exactness_reason` | Echo Transfer payload `exactness_reason` so `first_funding_exact=false` is stratifiable (`creation_outside_lookback`, `genesis_empty_prefix`, `protocol_only_inbound`, `missing_wallet_created_at`, …) |
| Core `creation_in_window` | Bool: creation block fell inside Transfer lookback; false + `created_at` set ⇒ not genesis-exact in this window |
| Core `first_funding_usdc` | Birth deposit size (first **external** inbound); distinct from `last_deposit_usdc` (may be a later top-up) |
| Docs | Data.md §3/§4 notes; honesty + matrix; knowability FE ban; `secs_to_deadline` negatives + no `deadline_state` Core field |

## Explicitly out of scope

- Knowability stamp rewrite / new Core regime fields
- `deadline_state` as a Core column (derivable from `secs_to_deadline` + `is_deadline_contract`)
- Dormancy / peer / `history_family` producers

## Verification

- Unit: `tests/ingestor/test_funding_transfer.py`, `tests/ingestor/test_wallet_funding_core.py`
- Pins: `archive_defaults.DEFAULT_FEATURE_VERSION`, `.env.example`, `.env.featuring-audit`, `scripts/core_rebuild_fully_enriched.py --expect-feature-version`
- Live: next soak under `b.v19` should show non-null `funding_exactness_reason` / `creation_in_window` on completed Transfer arms, and `first_funding_usdc` on external hits
