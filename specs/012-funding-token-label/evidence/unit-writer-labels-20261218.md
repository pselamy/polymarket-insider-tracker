# Unit writer labels — 2026-12-18

**Scope**: Deterministic proof for 012 USDC.e / native USDC labeling (quickstart pytest path).  
**Environment**: local `.venv` — no burn-in DB.

## Commands

```bash
.venv/bin/python -m pytest \
  tests/ingestor/test_funding_transfer.py \
  tests/ingestor/test_useful_funding_cluster.py \
  tests/ingestor/test_wallet_funding_core.py \
  tests/ingestor/test_core_funding_arm_bind.py -q
```

**Result**: 57 passed.

## Assertions covered

| Case | Evidence |
|---|---|
| Bridged external hit → `first_funding_token == "USDC.e"` | `test_transfers_hit_lookback_not_exact`, `test_scan_inbound_carries_scanned_token` |
| Native external hit → `"native USDC"` | `test_native_external_hit_emits_native_usdc_label` |
| Unmapped token → key omitted | `test_unmapped_token_omits_first_funding_token` |
| Miss / protocol-only → no invent | `test_protocol_only_inbound_is_miss_with_capital_kind`, `test_empty_window_capital_kind_no_usdc` |
| Never invent `pUSD` | `test_funding_token_label_maps_scanned_contracts_only` |
| Useful `ok` + label / `funding_token_missing` | `tests/ingestor/test_useful_funding_cluster.py` |
| Core `first_funding_usdc` unchanged | `test_wallet_funding_core` + `test_core_funding_arm_bind` green |

## Live rematerialize (T018)

Still required for FR-007 scratch rematerialize receipt (fresh funding hit + Useful `ok` on featuring-audit). Unit path does not substitute that disposable soak.
