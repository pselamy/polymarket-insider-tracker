# Useful ops-watch remediations — 2026-12-18

Follow-ups from [`useful-ops-deep-critical-analysis-20261218.md`](./useful-ops-deep-critical-analysis-20261218.md).

| Watch | Change |
| --- | --- |
| `insider_knowledge_phase` always `heuristic_uncomputed` | Wired soft **early/mid/late** lifecycle heuristic from market open→end in `useful_clocks`; Partial `lifecycle_bounds_missing` when bounds absent. Matrix producer → `useful_clocks`. |
| `counterparty_wallets` `field_status=ok` vs matrix `gated_funding_cluster` | `field_status` now follows funding-cluster gate (values still persist early). Ready only when exact-funding gate clears. |
| Wash volumes as JSON strings | `volume_24h_ex_wash` / `size_vs_volume_24h_ex_wash` persist as **floats**. |

**Tests:** `tests/ingestor/test_useful_{clocks,funding_cluster,wash_lambda,producer_honesty,coverage_matrix,tape_peers}.py` — 18 passed.

**Not in this change:** §6 size/cross-market live formulas (still fail-closed stubs); G-053 product close.
