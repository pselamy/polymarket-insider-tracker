# Useful ops proof — featuring-audit scratch (2026-12-18)

Live disposable confirmation that enrichment materializes sibling `payload["useful"]` beside `payload["core"]` on the same `trade_features` row / `feature_version=b.v20`.

## Setup

| Item | Value |
| --- | --- |
| Env | `.env.featuring-audit` (scratch DB `featuring_audit_scratch`) |
| Launcher | `scripts/launch_featuring_soak.py` |
| Health | `http://127.0.0.1:8089/health` |
| Tracker PID | 40694 |
| Mark | `2026-12-18T05:01:37Z` |
| Wall | 2700s (end `2026-12-18T05:46:37Z`) |
| Preflight | Abandoned **182** leftover `pending`/`claimed` enrichment work items |
| Dry-run | Yes (no Discord/Telegram delivery) |

Machine census JSON: [`useful-ops-proof-census-20261218.json`](./useful-ops-proof-census-20261218.json)

## Census at ~T+4m (`2026-12-18T05:05:36Z`)

| Metric | Count |
| --- | --- |
| `trade_features` rows `b.v20` total | 2300 |
| with `payload.core` | 2300 |
| with `payload.useful` (all-time) | 12 |
| materialized ≥ mark | **12** |
| ≥ mark with both `core` and `useful` | **12 / 12** |
| ≥ mark `useful` nested under `core` | **0** |
| ≥ mark `live_as_of` / `fully_enriched` | 6 / 6 |
| ≥ mark `useful.status=gated` | 12 |
| ≥ mark `useful.status=ready` | 0 |

Pre-mark FE rows remain Core-only (no in-place Useful rewrite of frozen historical snapshots) — expected.

## Payload shape (sample `fully_enriched`)

Top-level keys: `core`, `strength`, `useful` (Useful is a sibling, not nested).

Useful field union (48 keys) includes tape/clock (`off_hours`, `secs_since_market_open`, `hour_et`, `weekday`), market counts, lifetime/hydrate, wash-ex, λ / imbalance, and funding-cluster fields. Snapshot `useful.status` is `gated` while wash/λ/hydrate/funding/identity field_status codes remain honest (`ok`, `gated_wash`, `gated_lambda`, `gated_hydrate`, `gated_funding_cluster`, `gated_identity`, …).

Example field_status mix on one row: `hour_et`/`off_hours`/`trades_1h` → `ok`; `kyle_lambda_*` → `gated_lambda` with numeric values still persisted; lifetime ROI → `gated_hydrate` with null value.

## Health / queue

- Health `status=degraded` (outcome_repair lag only); `featured_enrichment=up`; ingestion active; ~8.3k events by T+4m.
- Enrichment since mark: 9 completed, 1 pending (`hydrate_upgrade`) at census time.

## Verdict

**Pass** for ops proof of FR-003 sibling Useful materialization on live featuring-audit: every post-mark `trade_features` row written during this soak carries `payload["useful"]` beside `payload["core"]` for both `live_as_of` and `fully_enriched`.

Does **not** by itself close G-053 (product close bar / Optional still separate). Does not close G-052 or G-050 KPI.
