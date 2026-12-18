# Core field coverage improvement plan

**Owns:** actionable work to raise honest fill rates on Data.md §§1–6 Core (soak7 baseline n=312 `fully_enriched` / `b.v14`).  
**Live verification:** every implemented lever must show movement on disposable featuring-audit Postgres via receipts below.

## Live receipts on scratch (2026-12-13)

| Stage | Artifact | Notes |
| --- | --- | --- |
| Baseline | [`core-field-fill-20261213T172202Z.json`](./core-field-fill-20261213T172202Z.json) | n=479 `fully_enriched` / `b.v14`; `markets_with_series_slug_pct`=**0.0**; `lifetime_is_first_trade` ok_null=**64** |
| Requeue drain | `requeue_wallet_funding_honesty.py --refresh-upgradeable-arms --one-per-wallet --limit 30 --process-limit 15` | 30 requeued, 15 live-processed (Polygon + Data API); sample hydrate **hit** upgrades observed |
| Post-sample | [`core-field-fill-post-requeue-sample-*.json`](./) (if present) | Stored `trade_features` moves only after **rematerialize**; compare wallet dims + recompute spotcheck for arm fields |

---

## Live verification commands (after each change)

1. **Unit/fixture proof (required before soak):**  
   `pytest tests/ingestor/test_enrichment_arm_reuse.py tests/ingestor/test_wallet_hydrate.py tests/ingestor/test_funding_transfer.py`
2. **Re-enrich poisoned dims (scratch):**  
   `uv run --env-file .env.featuring-audit python scripts/requeue_wallet_funding_honesty.py --i-am-using-disposable-db --refresh-upgradeable-arms --one-per-wallet --limit 500 --process-limit 200`
3. **Fill receipt (before/after):**  
   `uv run --env-file .env.featuring-audit python scripts/core_field_fill_spotcheck.py --i-am-using-disposable-db --order-as-of-contract fully_enriched --feature-version b.v14 --limit 5000`
4. **Soak / monitor:** [`soak8-next-run-monitor-20261213.md`](./soak8-next-run-monitor-20261213.md)

---

## Implemented now (prove on next live pass)

| ID | Root cause | Fields helped | Code / ops | Live pass criterion |
| --- | --- | --- | --- | --- |
| **CV-001** | Sibling + inner reuse returned pre-fix hydrate hits without `lifetime_is_first_trade` | `lifetime_is_first_trade`, lifetime counts on affected rows | `hydrate_dim_blocks_reuse` (S-027) | 0 FE hit+null+`ok` |
| **CV-002** | Sibling reuse kept protocol settlement/CTF funders | `first_funder`, clocks, ratio, cluster inputs | `funding_dim_blocks_reuse` protocol leg (S-028) | 0 protocol funders on FE |
| **CV-003** | Sibling + inner reuse froze **truncated** hydrate `partial` after first trade burned page budget | All `lifetime_*`, `wallet_age_at_trade` | `hydrate_dim_blocks_reuse` partial+truncated (S-029) | ↓ `wallet_hydrate_partial` + ↑ hydrate `hit`; ↓ truncated partial dims |
| **CV-004** | Sibling reuse froze **truncated/pruned** funding `partial` | `first_funder`, clocks, partial-funded details | `funding_dim_blocks_reuse` scan-incomplete leg | ↓ funding `partial` where only RPC cap bound |
| **CV-005** | Poisoned dims not re-queued | Same as above | `requeue_wallet_funding_honesty.py --refresh-upgradeable-arms` | Candidate count > 0 pre-soak; post-drain fill receipt delta |

---

## Phase A — Ops / data (no producer lie)

| ID | Root cause | Fields | Action | Owner | Live pass |
| --- | --- | --- | --- | --- | --- |
| **CV-010** | Scratch lacks ≥24h **continuous fingerprinted tape** | `price_before_24h`, weakly `price_before_1h` | Run continuous ingest ≥24h before trusting 24h features; optional weak-FP historical backfill (spec decision) | Ops | `price_before_24h` fill tracks count of tokens with FP prior ≥24h |
| **CV-011** | Heavy wallets exceed hydrate page/time budget (soak9: **trades walk** binds; all trunc `trade_count`≥7k) | All `lifetime_*` | `b.v2` standard 50/45s + **selective heavy** 200/120s + wall 180 ([`enrichment-budget-heavy-selective-20261214.md`](./enrichment-budget-heavy-selective-20261214.md)); not blind `b.v3` | Config + evidence | ↓ trunc-partial share / ↑ hydrate hit vs soak9; S-023 stable |
| **CV-012** | Enrichment wall / RPC cap skips arms (`skipped_budget`) | Arms + dependent Core | Measure per-item wall; tune `ARCHIVE_ENRICHMENT_RPC_CAP` / worker interval (S-023 regression watch) | Ops | 100% eligible enriched; `skipped_budget` not rising |
| **CV-013** | Transfer lookback finds no **external** inbound (protocol filtered) | Funding detail family | **D-001** lookback + **`b.v17` capital-kind sidecar** (`protocol_only` vs `no_usdc_in_window`; keep `first_funder` external-only) | Build (D-001 live); capital-kind landed 2026-12-14 | ↑ non-null `first_funder` without protocol; stratify protocol-only misses |

---

## Phase B — Build (scoped producers)

| ID | Root cause | Fields | Action | Depends | Live pass |
| --- | --- | --- | --- | --- | --- |
| **CV-020** | No wallet creation writer (Dune / factory); soak13 `InvalidAddress` on mixed-case proxy | `owner_address`, `wallet_type`, `wallet_created_at` | **D-002** creation path + **checksum before `get_code`** ([`d002-wallet-creation-t049-20261214.md`](./d002-wallet-creation-t049-20261214.md)) | Live prove | Non-null `wallet_created_at` where proxy has code; `identity_not_produced` only when truly absent |
| **CV-021** | No tx route classifier; soak13 route starved after creation RPCs | `funding_route` | T050 classify + attach **before** block clocks; normalize tx/`to` ([`t050-funding-route-20261214.md`](./t050-funding-route-20261214.md)) | CV-013 hits | `funding_route` on hits with tx unless budget skip logged |
| **CV-022** | `first_funding_exact` never true (no genesis block) | Cluster family (8 fields), `first_funding_exact`, exact-gated skills | Genesis transfer + `wallet_created_at` (**D-002**) | CV-020 | `first_funding_exact=true` > 0 on scratch with creation coverage |
| **CV-023** | Subject `markets.series_slug` null (nested Gamma miss + true one-offs) | `category_concentration` | **(1) Done:** nested `events[0].seriesSlug` extract + `backfill_series_slug_from_raw.py` ([`series-slug-audit-20261213.md`](./series-slug-audit-20261213.md)). **(2)** Deferred: knowability/tag fallback for markets with no series | Gamma audit | ↑ `markets_with_series_slug_pct`; ↓ `category_key_missing` |
| **CV-024** | Dust deposit vs large trade | `funding_to_notional_ratio` extremes | **D-004:** versioned floor or window policy in Data.md — no silent clamp | Human spec | Documented reason codes; fewer >100 outliers if policy emits bound reason |

---

## Phase C — Correct sparsity (do not force 100%)

| Field(s) | Why fill < 100% is honest | Action |
| --- | --- | --- |
| `bet_outcome_prob`, `payoff_multiple`, `max_profit_usdc` | SELL → `buy_side_exposure_proxy` | None (stratify on status) |
| `avg_entry_price` | SELL inventory path | Filter BUYs in studies |
| `event_concentration`, burst fields | No priors / no burst | None |
| `price_before_1h`, `price_drift_1h` | No FP prior in lag window | CV-010 tape density |
| `secs_funding_to_first_bet` negatives | Inexact lookback funding | CV-022 exact funding |
| `funding_source` on miss | Miss → null + `funding_lookup_miss` | None |
| `proposal_pending` rare True | Market state | None |

---

## Field → lever map (soak7 under-100% only)

| Field | soak7 fill% | Primary lever(s) |
| --- | ---: | --- |
| `category_concentration` | 0 | CV-023 |
| Cluster / fanout / `funded_by_prior_winner` (8) | 0 | CV-022 |
| `funding_route` | 0 | CV-021 |
| Identity (3) | 0 | CV-020 |
| Funding details (8) | 2.6 | CV-002, CV-004, CV-005, CV-013 |
| `price_before_24h` | 2.9 | CV-010 |
| `lifetime_is_first_trade` | 26 | CV-001, CV-003, CV-005 |
| Lifetime counts (7) | 36.2 | CV-003, CV-011, CV-005 |
| `price_before_1h`, `price_drift_1h` | 45.2 | CV-010 |
| BUY payoff trio | 84.6 | — (contract) |
| `event_concentration` | 88.1 | — (sparse) |
| `avg_entry_price` | 89.4 | — (SELL) |
| Burst trio | 96.8 | — (sparse) |
| Volume / size ratio (4) | 99.0 | — (3 empty windows) |
| `price_before_1m` | 99.4 | CV-010 marginal |

---

## Task backlog (slice 010)

| Task | Description | Blocks |
| --- | --- | --- |
| **T043** | S-029 truncated partial hydrate/funding reuse denial + tests | CV-003, CV-004 |
| **T044** | `--refresh-upgradeable-arms` requeue + document in quickstart | CV-005 |
| **T045** | `core_field_fill_spotcheck.py` + soak before/after receipts | All |
| **T046** | Gamma `seriesSlug` audit on FE markets (CV-023 step 1) | Category fill |
| **T047** | Budget pin bump proposal for hydrate pages/time (CV-011) | Lifetime hit rate |
| **T048** | D-001 lookback/RPC — **landed** [`d001-funding-lookback-t048-20261214.md`](./d001-funding-lookback-t048-20261214.md) | Funding fill |
| **T049** | D-002 creation writer — **landed** [`d002-wallet-creation-t049-20261214.md`](./d002-wallet-creation-t049-20261214.md) | Identity, exact, cluster |
| **T050** | `funding_route` classifier — **landed** [`t050-funding-route-20261214.md`](./t050-funding-route-20261214.md) | Route fill |

---

## Smell register linkage

| Smell | Coverage lever |
| --- | --- |
| S-027 | CV-001 |
| S-028 | CV-002 |
| S-029 (new) | CV-003, CV-004 |
| D-001 … D-006 | CV-010–CV-024 |