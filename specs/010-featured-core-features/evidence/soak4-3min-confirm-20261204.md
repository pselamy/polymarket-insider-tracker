# Soak4 3-minute confirm (2026-12-04)

**Window:** 19:08:08Z–19:11:23Z featuring-audit scratch, `ARCHIVE_FEATURE_VERSION=b.v9`, dry-run `:8088`.

## Passes

- Tape: **9,592** inserts (~3.2k/min); poller reached `running`.
- **No** `ExtraDataLengthError` / `funding block timestamp RPC failed` in soak log.
- Transfer clocks: POA attach backfilled **15** prior hits; live Transfer wrote **`transfer_logs_v2` hit** with `first_funded_at` (wallet `0x73b18f…`, block `98394685`).
- Honesty (`b.v9`): reasons observed — `identity_not_produced`, `funding_route_not_produced`, `funding_lookup_incomplete`, `wallet_hydrate_incomplete`, `category_key_missing`, `buy_side_exposure_proxy` (no fake-`ok` for those classes on new rows).
- Feature pin: **b.v9** rows 5 → **15**.

## Caveats (do not treat tip soak as Core-complete)

- Only `order_as_of_contract=live_as_of` for b.v9 (no `fully_enriched` yet in this window).
- Example: obs `78d0b26a…` trade/funding **hit** + clocks on `proxy_funding`, but Core still echoes `funding_lookup_status=not_attempted` / `funding_lookup_incomplete` (frozen before arms finished).
- Soak-window ≥$5k: **8** trades; **3** with b.v9; **5** still `not_attempted` at stop — enrich lag under catch-up.
- `price_before_24h` still 0/15 on this tiny b.v9 set (sparse/`ok`); needs denser rematerialize cohort to judge lookback fix fill rate.
- Monitor queue drops under catch-up (expected isolation cost; not tape loss).

## Disposition

Green for a longer featuring collection run. Deep Core field analysis requires enrich drain + `fully_enriched` rematerialize (or equivalent recompute) after arms complete — not `live_as_of` alone.
