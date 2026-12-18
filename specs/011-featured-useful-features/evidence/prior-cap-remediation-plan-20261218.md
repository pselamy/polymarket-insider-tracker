# Prior-cap remediation — 2026-12-18

## Baseline (featuring_audit_scratch, 250 FE+Useful rows)

| Cap | Bind rate | Accuracy when bound |
| --- | --- | --- |
| Market 7d LIMIT 500 | 38.8% | ~45% undercount on `trades_1h` / `unique_traders_24h` |
| Wallet×condition LIMIT 500 | 0% (max 132) | Semantics wrong if ever >500 |
| Archive wallet LIMIT 500 | 36% | ~40% median relative error; cadence sees 499 vs ~45k gaps |
| Sibling trade 100 + cid 25 | 65.6% / 52.8% | ~33% FN on random true `cross_market_same_event` |
| Core archive LIMIT 200 | 55.6% | Tail abs delta up to ~0.38 (condition-share proxy) |

Uncapped 7d market pull stayed &lt;50ms; uncapped lifetime wallet pulls hit ~180–280ms on whales.

## Locked fixes (implemented)

1. **Market priors** — full 7d, no row cap (`_load_market_priors`).
2. **First entry / hedge** — uncapped `MIN(trade_ts)` / `EXISTS` opposite side.
3. **`size_vs_wallet_median`** — full-archive median via `load_wallet_prior_median_notional`.
4. **Cadence / round-trip** — explicit newest-500 contract (`useful.bot_cadence.v2` / `useful.round_trip.v2`).
5. **`cross_market_same_event`** — uncapped 7d sibling walk with event cache (no trade/cid caps).
6. **Core concentration** — uncapped FP-once archive priors; market keys cached per condition.

## Next soak

See [`next-soak-watchlist-20261218.md`](./next-soak-watchlist-20261218.md).
