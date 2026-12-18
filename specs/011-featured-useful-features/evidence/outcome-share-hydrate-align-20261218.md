# Outcome share + hydrate honesty align — 2026-12-18

## Changes

1. **`share_of_side_volume`** — uncapped SQL sum on **`token_id` + side** over prior **7d** (subject included). No `PRIOR_LIMIT` bias for this field. Data.md + matrix updated.
2. **Hydrate honesty** — on Useful/FE build, `trades.wallet_hydrate_status` is restamped to the wallet dim status Useful used, so trade column and Useful lifetime gate tell the same story.

## Next soak watches

See [`next-soak-watchlist-20261218.md`](./next-soak-watchlist-20261218.md): outcome share bounds; busy-market uncapped match; trade↔Useful hydrate alignment; insert queue not growing from share SQL.
