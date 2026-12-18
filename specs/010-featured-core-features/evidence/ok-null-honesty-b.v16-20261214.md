# Named sparse nulls for soak12 honesty smells (`b.v16`)

**Date:** 2026-12-14  
**Pin:** `DEFAULT_FEATURE_VERSION` / audit → **`b.v16`** (after `b.v15` median retirement).

## Fixes

| Smell (soak12) | Code | Stamp |
| --- | --- | --- |
| category/event `ok`+null with key present (16) | `archive_priors_absent` | `archive_wallet_core` |
| `volume_1h_rebuilt` `ok`+null (9) | `volume_window_empty` | `market_context_core` |
| burst membership `ok`+null (22) | `burst_not_formed` | `same_side_burst_core` |
| `avg_entry_price` `ok`+null on flat inventory (22) | `inventory_flat` | `wallet_in_market_core` |

Contract: [`../contracts/core-field-honesty.md`](../contracts/core-field-honesty.md).

## Ops

- Stopper: `scripts/soak_wall_stopper.py` (mark-relative, durable log, SIGTERM by pid-file).
- T047 leave-as-is: [`t047-hydrate-tail-leave-as-is-20261214.md`](./t047-hydrate-tail-leave-as-is-20261214.md).
