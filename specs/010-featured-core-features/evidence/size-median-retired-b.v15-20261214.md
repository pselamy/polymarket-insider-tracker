# Retire `size_vs_market_median_24h` from Core (`b.v15`)

**Date:** 2026-12-14  
**Trigger:** soak12 deep analysis — FE cohort n=242, field fill 100%, **all ratios >10**, p50≈510 under featuring notional gate ≥$3k.

## Decision

Drop the field from Core producers (`single_trade_core`) and bump `DEFAULT_FEATURE_VERSION` / audit pins to **`b.v15`**. Keep `size_vs_volume_24h`.

## Contract updates

- [`../contracts/size-ratio-analytics.md`](../contracts/size-ratio-analytics.md) — retirement notice
- [`../contracts/core-coverage-matrix.md`](../contracts/core-coverage-matrix.md) — matrix row `retired`
- `Data.md` §2 — Priority/Table cleared; Notes record drop rationale

## Code

- `produce_single_trade_core` no longer emits value or `field_status` for the key
- `SingleTradeCoreInputs` no longer carries median notionals
- Spotcheck `scripts/size_ratio_analytics_spotcheck.py` is historical-only (`b.v14` and earlier)

## Verification

```text
.venv/bin/pytest tests/ingestor/test_core_snapshots.py tests/test_config.py tests/ingestor/test_archive_feature_pin.py -q
→ 129 passed (2026-12-14)
```
