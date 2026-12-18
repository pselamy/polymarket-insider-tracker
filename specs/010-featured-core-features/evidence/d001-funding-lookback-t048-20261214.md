# D-001 / T048 — Funding lookback + young-wallet re-enrich (2026-12-14)

**Config:** `ARCHIVE_FUNDING_MAX_LOOKBACK_BLOCKS` (0 → profiler default 80_000). Featuring-audit pin **250_000**. Wired through `build_transfer_funding_runner(..., max_lookback_blocks=)`.

**Young wallet:** `funding_dim_blocks_reuse` forces rescan on `miss` when `wallet_created_at` age &lt; 7 days (delayed inbound deposits).

**Protocol filter unchanged** — no re-including settlement payouts.

**Pass:** unit coverage on reuse path + config plumb. Live: ↑ external `first_funder` without protocol addresses; S-028 = 0.
