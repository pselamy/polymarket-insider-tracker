# Short smoke: b.v18 requeue (not a 5‑min organic soak)

**Date:** 2026-12-14  
**Command:** `requeue_wallet_funding_honesty.py --refresh-upgradeable-arms --one-per-wallet --limit 30 --process-limit 8` on `featuring_audit_scratch`  
**Log:** `/tmp/smoke_b18_requeue.log`  
**Why not organic 5‑min soak:** funding hits / route / exact are too rare in 5 minutes (soak13: 2 hits / 2h).

## Results (8 processed)

| Check | Result |
| --- | --- |
| `InvalidAddress` in log | **0** (soak13 failure mode cleared for address format) |
| `transfer_logs_v3` new dims | **8/8** |
| `funding_capital_kind` | **8× `no_usdc_in_window`** (sidecar live) |
| `wallet_created_at` | **0/8** |
| Creation RPC | **8× `ClientResponseError`** on `get_code` (publicnode HTTP), not InvalidAddress |
| `funding_route` / external hit | **0** (no external inbound in sample) |
| `size_vs_volume_24h` honesty | **not exercised** (needs Core rematerialize / soak FE) |

## Disposition

- Capital-kind writer path: **smoke PASS**  
- D-002 checksum vs InvalidAddress: **smoke PASS**; live creation still blocked by **RPC HTTP errors** → prove on 2h with stable Polygon RPC / retries  
- Route / exact / size honesty: **defer to next 2h soak** under `b.v18`
