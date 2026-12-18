# Size-ratio analytics (retired Core field)

**`size_vs_market_median_24h` is retired from Core as of `feature_version` `b.v15`.**

## Why

Under the featuring notional gate (≥$3k), subject notionals sit far above typical FP-once market medians (often micro-tape). Soak12: **242/242** FE ratios **>10**, p50≈510. The formula was honest but not a useful Core anomaly signal.

## What remains

| Surface | Status |
| --- | --- |
| Core `single_trade_core` | **Does not emit** `size_vs_market_median_24h` (no value, no `field_status`) |
| `size_vs_volume_24h` | **Still Core** — notional / admitted 24h FP-once volume |
| Offline studies | If needed: peer ratio (eligible vs eligible median) or `log10(1+raw)` on historical `b.v14` rows only |

## Historical

Pre-`b.v15` FE rows may still contain the field. Do not treat its presence on old snapshots as current contract.
