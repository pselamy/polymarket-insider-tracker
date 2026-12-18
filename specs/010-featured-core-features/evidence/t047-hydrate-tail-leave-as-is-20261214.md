# T047 extreme hydrate tail — leave as-is

**Date:** 2026-12-14  
**Decision:** Do **not** raise hydrate pages/time or bump enrichment to `b.v3` for ~199k-trade wallets.

## Why

Soak12 selective heavy (200 pages / 120s) already reaches mid-heavy hits (~98k trades). Residual trunc share (59% of new dims) is dominated by ~199k-class wallets. Further page/time bumps risk S-023 capacity regressions under eligible-first + heavy-defer.

## Analysis rule

Primary lifetime / `wallet_age_at_trade` studies MUST stratify on `wallet_hydrate_status=hit` (soak12 FE: **158/242**). Truncated `partial` rows stay honesty-correct (`wallet_hydrate_partial`) and are sensitivity-only.

## Revisit when

A dedicated capacity soak proves S-023 still holds under a heavier selective pin, with measured trunc↓ on the extreme tail.
