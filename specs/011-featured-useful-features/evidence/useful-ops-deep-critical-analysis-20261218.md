# Useful ops soak — deep critical analysis (011-first)

**Cohort:** `trade_features` / **`b.v20`**, materialized `2026-12-18T05:01:37Z`→`2026-12-18T05:46:37Z` on `featuring_audit_scratch`, **n=144** (72 `live_as_of` + 72 `fully_enriched`; **72** distinct observations).
**Machine census:** [`useful-ops-deep-census-20261218.json`](./useful-ops-deep-census-20261218.json)
**Ops proof receipt:** [`useful-ops-proof-20261218.md`](./useful-ops-proof-20261218.md)
**Process:** dry-run featuring-audit; health `:8089`; concurrency 2; funding `eth_getLogs` on publicnode; stopper SIGTERM at wall. Tracker exited cleanly (plus known aiohttp “Unclosed client session” noise on shutdown).

Focus is **011 Useful** sibling materialization and honesty. Core / enrichment / ingest side effects are secondary watches.

---

## Executive verdict

**011 ops shape: PASS.** Every post-mark FE row carries sibling `payload["useful"]` beside `payload["core"]` (**144/144**; nested-under-core **0**). Same-pass rematerialize holds: every observation has both contracts, identical Useful field key sets, rollup `useful.status=gated` on all rows (expected while wash/λ/hydrate/funding/identity gates remain). Matrix field cover on the FE Useful namespace is complete for the hard-coded §§1–6 Useful snapshot set (**48/48**; no missing / no extras vs that set).

**Honesty: mostly PASS with three watch items.** Clocks, market counts, and tape-peer “ready” fields fill cleanly (`ok`+non-null; **0** `ok`+null in Useful). Wash and λ **persist under gate** (`gated_wash` / `gated_lambda`, never promoted to `ok` this wall). Funding-cluster **scores** stay null + `gated_*`. Watches: (1) `counterparty_wallets` uses `field_status=ok` whenever tape CPs exist while matrix analysis readiness is still `gated_funding_cluster`; (2) `insider_knowledge_phase` is **never** computed (`heuristic_uncomputed` **144/144**); (3) §6 size/cross-market counts are **stub-null** for the whole wall (fail-closed, not live formulas).

**Side effects:** S-023 insert path still healthy (`insert_time` p50 **0.3s**, max **34s**, **0** ≥60s). Heavy work on `hydrate_upgrade`. Alchemy `RPC_RATE_LIMIT` **0**. No getLogs timeouts / invalid ranges this short wall. Restart loss-event **1** (expected beyond-horizon). Monitor-queue drops **5107** under cold-start ingest burst — not a Useful defect, but noisy. Core `ok`+null limited to protocol-funder sidecars (same class as soak21). FE `wallet_created_at` fill **71/144** — creation lag, not Useful regression.

| Open item | This wall? | Evidence |
| --- | --- | --- |
| Sibling `payload["useful"]` | **PASS** | 144/144 both keys; nested **0** |
| Same-pass live + full | **PASS** | 72/72 pairs; field-set mismatch **0**; status mismatch **0** |
| Matrix FE Useful cover | **PASS shape** | 48 keys; missing/extra **[]** |
| Wash/λ persist + gated | **PASS** | wash `ok` **0**; λ `ok` **0**; values often non-null under gate |
| Clocks / market counts ready | **PASS** | `hour_et`/`off_hours`/`trades_*`/`size_zscore`/`share_of_side_volume` all `ok` 144 |
| Funding-cluster scores | **FAIL-CLOSED OK** | size/cross-market/cluster scores null + gated |
| `counterparty_wallets` status vs matrix | **WATCH** | `ok` 144 with tape lists; matrix readiness still gated |
| `insider_knowledge_phase` | **WATCH** | `heuristic_uncomputed` 144; value always null |
| Core protocol `ok`+null | **PASS (sidecar)** | only first/last protocol funder (52) |
| Insert vs hydrate split | **PASS** | insert max 34s; hydrate p50 ~78s |
| Alchemy rate limit | **PASS** | 0 |
| G-053 close | **Not from this alone** | product close bar still open |

---

## 011 — shape and contracts

### Sibling namespace + versions

| Check | Result |
| --- | --- |
| Top-level keys | `core` 144, `useful` 144, `strength` 144 |
| Useful nested in Core | **0** |
| `feature_version` | `b.v20` 144 |
| `fingerprint_version` / budget | `b.v2` / `b.v2` 144 |
| Rollup `useful.status` | `gated` **144** (no `ready` / `error`) |

Pre-mark FE rows remain Core-only — frozen snapshots were not rewritten in place (expected).

### Live vs `fully_enriched` (same observation)

| Metric | n |
| --- | ---: |
| Pairs with both contracts | **72** |
| Useful rollup status mismatch | **0** |
| Useful field-key set mismatch | **0** |
| `field_status` map mismatch | **19** |
| Notable value deltas live→full | `counterparty_wallets` **46**, `lifetime_is_first_trade` **19**, λ **3**, tape counts **1** each |

Status-map / value drift on rematerialize is mostly enrichment catch-up (CPs, hydrate first-trade flag), not a sibling-merge bug. Field inventory stays stable across contracts.

---

## 011 — ready-family fields

Matrix `ready` producers that should claim analysis when inputs exist:

| Field | `ok` | Other status | Fill | Notes |
| --- | ---: | --- | ---: | --- |
| `hour_et`, `weekday`, `off_hours` | 144 | — | 100% | All trades in hour **0** ET → `off_hours=true` (overnight wall; sane) |
| `secs_since_market_open` | 144 | — | 100% | p50 ~86k s; max ~27M (old markets) |
| `trades_10m`, `trades_1h`, `unique_traders_24h`, `size_zscore_market` | 144 | — | 100% | |
| `fills_in_tx` | 144 | — | 100% | mostly 1; max 2 |
| `share_of_side_volume`, `adding_into_rise` | 144 | — | 100% | |
| `secs_since_first_entry` | 94 | `no_prior_entry` 50 | 65% | honest Partial |
| `hedged` | 94 | `hedge_evidence_missing` 50 | — | honest Partial |
| `split_order_pattern` | 82 | `split_evidence_thin` 62 | — | honest Partial |
| `insider_knowledge_phase` | **0** | `heuristic_uncomputed` **144** | 0% | **never produced this wall** |

**Useful `ok`+null: 0** across the ready family — stronger than Core’s protocol sidecars.

### Watch: `insider_knowledge_phase`

Matrix lists readiness `ready` with Partial heuristic. Live path wrote **null + `heuristic_uncomputed` on every row**. That is fail-soft honesty, not silent overclaim — but it means Useful Priority analysis still has **no** knowledge-phase signal from this soak. Treat as incomplete producer wiring / deferred heuristic, not as a green ready field.

---

## 011 — gated families (FR-007 / fail-closed)

### Wash (`gated_wash`)

| Field | status | non-null | `ok` |
| --- | --- | ---: | ---: |
| `volume_24h_ex_wash`, `market_wash_share_24h`, `size_vs_volume_24h_ex_wash` | `gated_wash` 144 | 144 / 144 / 144 | **0** |

Values persist under gate (e.g. volume strings like `"5393.07…"`). **No** wash field flipped to `ok` — analysis must not overweight; materialization is visible. Minor type note: wash volumes landed as **JSON strings**, not numbers (exporter/coercion watch).

### λ / signed flow (`gated_lambda`)

| Field | `gated_lambda` | non-null | `ok` |
| --- | ---: | ---: | ---: |
| `kyle_lambda_1h` / `_24h` | 144 | 140 | **0** |
| `lambda_percentile`, `size_over_implied_depth`, `buy_imbalance_1h` | 144 | (see census) | **0** |

λ values are small convention magnitudes (p50 ~0; max ~0.006). Persist-early + gate holds.

### Hydrate / lifetime (`gated_hydrate`)

Most lifetime fields are **null + `gated_hydrate` 144** (ROI, PnL, dormancy, priors, bot cadence, wallet median, round-trip share).

| Exception | Pattern |
| --- | --- |
| `lifetime_is_first_trade` | `ok` **45** (all `false`) + `gated_hydrate` **99** |
| Core hydrate on full rows | hit **30**, partial **41**, skipped_budget **1** |

When hydrate is good enough to deny “first trade”, status flips to `ok` with value `false`. Remaining gated rows stay null — dualism-aware, not overclaiming skill/ROI.

### Funding-cluster / identity

| Field | Live behavior |
| --- | --- |
| `first_funding_token`, `wallet_self_cluster_share`, `co_trading_score` | null + `gated_funding_cluster` 144 |
| `exact_size_*`, `similar_size_*`, `cross_market_same_event` | null + `gated_funding_cluster` 144 (**stub placeholders**) |
| `same_owner_signer` | null + `gated_identity` 144 |
| `counterparty_wallets` | **non-null lists + `field_status=ok` 144** |

Producer intentionally marks CP `ok` when tape counterparties exist (`cp_status = ok if counterparty_wallets else fund_status`) while leaving cluster scores gated. Matrix analysis readiness for CP is still `gated_funding_cluster`. **Do not treat `field_status=ok` as analysis-ready for CP** until readiness exporters enforce the matrix layer (contract already separates the layers; this soak shows the tension in raw JSON).

Live→full CP list changes on **46/72** pairs — receipt/tape enrichment between contracts, expected.

---

## Side effects (non-011, keep an eye)

### Enrichment latency (S-023 posture)

| Trigger | completed | p50 / p90 / max | ≥60s | leftover pending |
| --- | ---: | --- | ---: | ---: |
| `insert_time` | 14 | 0.29 / 20.4 / **34.2s** | **0** | 0 |
| `classifier_control` | 58 | 27.8 / 40.0 / 154.7s | 2 | 1 |
| `hydrate_upgrade` | 38 | 78.5 / 90.1 / 99.2s | 29 | 2 |

Insert path stays short; heavy hydrate stays on upgrade. Cohort is small vs soak21 (72 full vs 354) because this was a **45m Useful proof**, not a 2h Core soak — do not over-read completion rates vs soak21 eligible tape.

Tape observed in wall: **~80k** rows; FE materializations **72** observations — featuring selectivity, not Useful dropouts (Useful present on **100%** of FE rows written).

### Core honesty (unchanged class)

- Core `ok`+null: only `first_protocol_funder` / `last_protocol_funder` (**52**) — soak21-class protocol sidecars.
- `wallet_created_at` on FE: present **71**, null **73** — creation/bind lag under insert pressure; not introduced by Useful merge.
- Useful merge did not strip Core keys.

### Logs / ops noise

| Probe | Count |
| --- | ---: |
| Alchemy `RPC_RATE_LIMIT` | **0** |
| `invalid block range` / getLogs timeout / `funding_trace_incomplete` | **0** |
| Restart `loss event` (beyond horizon) | **1** |
| Gamma `/markets` 422 retries | 45 (then sync succeeded historically) |
| `monitor queue full` drops | **5107** (cold-start ingest burst) |
| Unclosed aiohttp sessions on stop | 4 |
| Funding hosts | publicnode (archive + trace) |

Monitor-queue drops and shutdown session warnings are **process hygiene**, not Useful correctness. Worth a future ops pass if health/alerting cares about dropped monitor callbacks.

---

## Were 011 goals met on this run?

| Goal | Verdict |
| --- | --- |
| Sibling Useful namespace on live FE path | **Yes** |
| Same-pass rematerialize with Core | **Yes** |
| Persist wash/λ early, gate analysis | **Yes** |
| Fail-closed funding-cluster / identity | **Yes** (scores); CP status semantics **watch** |
| Clocks + market counts ready | **Yes** |
| Knowledge-phase heuristic | **Not delivered** (honest uncomputed) |
| §6 size/cross-market live formulas | **Not delivered** (null stubs) |
| Close G-053 | **No** — still needs product close bar; this is strong live evidence only |

---

## Recommended follow-ups (not blockers for ops proof)

1. ~~Exporter / CP `field_status=ok` vs matrix gate~~ — **done** 2026-12-18: CP status follows funding-cluster gate ([`useful-ops-watch-fixes-20261218.md`](./useful-ops-watch-fixes-20261218.md)).
2. ~~`insider_knowledge_phase`~~ — **done** 2026-12-18: early/mid/late lifecycle heuristic in `useful_clocks`.
3. ~~§6 counts~~ — **Path A** 2026-12-18: tape `useful_sync_entry` (±10% similar / $0.01 exact); cluster scores still gated ([`section6-decide-20261218.md`](./section6-decide-20261218.md)).
4. ~~Wash numeric types~~ — **done** 2026-12-18: wash volumes persist as floats.
5. **Ops:** monitor-queue capacity on restart; optional append end-of-wall census refresh into ops-proof receipt (deep census already covers full wall).

---

## Method

- Cohort SQL on scratch `trade_features` in the soak mark window; per-field status/value census in [`useful-ops-deep-census-20261218.json`](./useful-ops-deep-census-20261218.json).
- Log probes on `/tmp/useful_ops_tracker.log`.
- No Discord/Telegram delivery (dry-run). No burn-in DB.
