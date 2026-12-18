# Useful prior-cap remediation soak — final

**Mark:** `2026-12-18T19:13:37Z` → wall `2026-12-18T19:58:37Z`  
**Tree:** `2cf369d`  
**Machine census:** [`priorcap-soak-deep-census-20261218.json`](./priorcap-soak-deep-census-20261218.json)  
**Deep analysis:** [`priorcap-soak-deep-critical-analysis-20261218.md`](./priorcap-soak-deep-critical-analysis-20261218.md)  
**Start:** [`priorcap-soak-start-20261218.md`](./priorcap-soak-start-20261218.md)

Stopper SIGTERM at wall. Dry-run featuring-audit. Preflight abandoned **80** leftover work items before start.

## Cohort

| Metric | Value |
| --- | ---: |
| `trade_features` rows post-mark | **329** (165 live + 164 FE) |
| Sibling `payload.useful` | **329/329** (0 nested under core) |
| `insert_time` completed | **164** (p50 22.3s; 0 ≥60s) |
| `hydrate_upgrade` completed | **25** (p50 95.3s) |

## Watch results

| Watch | Result |
| --- | --- |
| `share_of_side_volume` ∈ (0, 1] + token/side 7d | **PASS** — FE `ok` **164/164**; **0** `>1`; **164/164** exact recompute; **6** exact `1.0` |
| Market counts on binders (n7≥500) | **PASS** — **28** binders; `trades_1h` **28/28**; `unique_traders_24h` **25/28** (max err 1); cap-500 would undercount 10/28 (1h) and 28/28 (24h) |
| Hydrate honesty / FE rematerialize | **PASS** — trade `hit`→Useful `ok` **78/78**; **0** stale `hit`+`gated_hydrate` |
| `size_vs_wallet_median` full archive | **PASS** — whale n_arch>500 **3/3** exact vs full median |
| Cadence / round-trip v2 newest-500 | **PASS** — formula match **73/73** cadence, **75/75** round-trip |
| First-entry / hedge uncapped SQL | **PASS** — **108/108** / **108/108** err0 |
| `cross_market_same_event` uncapped | **PASS** — **164/164** match; FN0 FP0 |
| Core concentration uncapped | **PASS** — **161/161** within 1e-6; **106** >200-prior binders |
| Path A size / cross-market | **PASS** — mono0; similar≥exact; cross `ok` 164; cluster still gated |
| Insert queue drain | **PASS** — insert completed in-window; no insert pending backlog |

## Verdict

Prior-cap remediation verified on live featuring-audit. Treat market/archive/sibling/Core uncapping + cadence v2 + carry-forward share/hydrate watches as **closed** for this soak. Standing: skill near-0 stratify; λ/wash/funding parked families; `first_funding_token` ok+null nit on one funding-ready row; hydrate_upgrade latency.
