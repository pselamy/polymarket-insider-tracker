# Soak13 follow-up fixes (`b.v18`)

**Date:** 2026-12-14  
**Baseline:** [`soak13-deep-critical-analysis-20261214.md`](./soak13-deep-critical-analysis-20261214.md)

| Issue | Fix | Pin / schema |
| --- | --- | --- |
| D-002 `get_code` `InvalidAddress` | EIP-55 checksum via `evm_ids.checksum_evm_address` before creation RPC | Writer path (no schema bump) |
| `size_vs_volume_24h` `ok`+null | Empty/missing 24h FP-once volume → `volume_window_empty` | **`b.v18`** |
| `funding_route` 1/2 hits | Attach route **before** block-time RPCs; normalize tx hash / `to` address; log `skipped_budget` | T050 harden |
| Capital-kind (protocol vs empty miss) | Already landed | `b.v17` / `transfer_logs_v3` |
| T047 hydrate trunc | Leave-as-is (no budget bump) | — |

**Verify next soak:** non-zero `wallet_created_at` where proxies have code; `size_vs_volume_24h` 0× `ok`+null; funding hits with tx carry `funding_route` unless budget-starved (logged).
