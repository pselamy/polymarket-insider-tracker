# Tasks: Featured Core Features (Phase B.1)

**Input**: Design documents from `specs/010-featured-core-features/`  
**Prerequisites**: [plan.md](./plan.md), [spec.md](./spec.md), [research.md](./research.md), [data-model.md](./data-model.md), [contracts/](./contracts/), [quickstart.md](./quickstart.md)  
**Gaps**: G-052 Open until matrix + non-gated producers + materialization; does **not** close G-047–G-051  
**Tests**: Included — Spec SC / quickstart and constitution III require fixture evidence; disposable spot-check for FP-dedupe

**Activate**: `SPECIFY_FEATURE_DIRECTORY=specs/010-featured-core-features`

## Format: `[ID] [P?] [Story?] Description`

---

## Phase 1: Setup

**Purpose**: Wire slice docs and activation hygiene for 010

- [x] T001 Confirm `SPECIFY_FEATURE_DIRECTORY=specs/010-featured-core-features` in [README.md](./README.md) and [specs/README.md](../README.md); point gap G-052 at plan/tasks
- [x] T002 [P] Ensure [evidence/](./evidence/) exists with a short README stating scratch-only disposable receipts (never burn-in)
- [x] T003 [P] Add matrix authoring stub section in [contracts/core-coverage-matrix.md](./contracts/core-coverage-matrix.md) (table header ready for inventory rows)

---

## Phase 2: Foundational (Blocking)

**Purpose**: Inventory + shared readiness/dedupe primitives before story producers

**⚠️ CRITICAL**: No user-story producer work until the matrix scaffold and shared helpers exist

- [x] T004 Inventory every Data.md §§1–6 Priority=`Core` field into [contracts/core-coverage-matrix.md](./contracts/core-coverage-matrix.md) (exact cover; mark inherited a0/a1/007 vs todo)
- [x] T005 [P] Add failing matrix-cover check in `tests/ingestor/test_core_coverage_matrix.py` that diffs Data.md §§1–6 Core vs the matrix contract
- [x] T006 [P] Write failing fingerprint match-once dedupe tests in `tests/ingestor/test_fingerprint_match_once.py` (shared strong log → count once)
- [x] T007 Implement `dedupe_by_strong_fingerprint` (or equivalent) in `src/polymarket_insider_tracker/ingestor/archive/fingerprint.py`
- [x] T008 [P] Write failing readiness-gate tests in `tests/ingestor/test_core_readiness.py` for wallet/funding fail-closed, λ overweight fail-closed, and FR-006 weak-only match-once barred from primary readiness unless `sensitivity_only`
- [x] T009 Implement readiness helpers in `src/polymarket_insider_tracker/ingestor/archive/core_readiness.py` per [contracts/core-readiness.md](./contracts/core-readiness.md) (include weak-only sensitivity gate)
- [x] T010 Create `src/polymarket_insider_tracker/ingestor/archive/core_producers.py` skeleton exporting a staged producer registry (no fake-ok paths)

**Checkpoint**: Matrix inventory present; dedupe + readiness tests can fail-then-pass; producers registry exists empty/staged

---

## Phase 3: User Story 1 — Core Coverage Matrix Is Owned (Priority: P1) 🎯 MVP

**Goal**: Durable exact-cover matrix with readiness/evidence columns; G-052 close rules enforceable  
**Independent Test**: Matrix cover test green; sample rows show inherited vs gated vs not_ready correctly

### Tests

- [x] T011 [P] [US1] Extend `tests/ingestor/test_core_coverage_matrix.py` for close-rule assertions (`not_ready` forbidden at close except via locked gates)
- [x] T012 [P] [US1] Add fixture asserting Useful/Optional rows are absent from the matrix in `tests/ingestor/test_core_coverage_matrix.py`

### Implementation

- [x] T013 [US1] Fill remaining matrix rows/evidence placeholders in [contracts/core-coverage-matrix.md](./contracts/core-coverage-matrix.md) until cover test passes
- [x] T014 [US1] Document G-052 close checklist pointer in [specs/audit/gap-register.md](../audit/gap-register.md) (remain Open; no false Closed)
- [x] T015 [US1] Add matrix validation helper used by tests in `src/polymarket_insider_tracker/ingestor/archive/core_matrix.py` (parse Data.md + matrix)

**Checkpoint**: US1 MVP — matrix owns §§1–6 Core inventory and close rules

---

## Phase 4: User Story 2 — Honest Core Producers Replace Stubs (Priority: P1)

**Goal**: Non-gated Core-feeding producers never fake arm success; statuses explain nulls  
**Independent Test**: Fixtures for receipt/markets miss, `skipped_budget`, pending/failed → Core fields null with status

### Tests

- [x] T016 [P] [US2] Write failing honest-status producer tests in `tests/ingestor/test_core_producer_honesty.py`
- [x] T017 [P] [US2] Write failing tests that hydrate/funding Core readiness stays gated without honesty receipt in `tests/ingestor/test_core_readiness.py`

### Implementation

- [x] T018 [US2] Implement status-aware wrappers/hooks in `src/polymarket_insider_tracker/ingestor/archive/core_producers.py` for markets/receipt-dependent Core reads
- [x] T019 [US2] Wire producer honesty checks into enrichment completion path in `src/polymarket_insider_tracker/ingestor/archive/enrichment_arms.py` (or enrichment orchestration) without blocking insert
- [x] T020 [US2] Update matrix readiness/evidence for honesty-covered §1 status / locator Core rows in [contracts/core-coverage-matrix.md](./contracts/core-coverage-matrix.md)

**Checkpoint**: Fake-ok paths rejected in fixtures; gated families remain fail-closed

---

## Phase 5: User Story 3 — Core Snapshots + Fingerprint Grain (Priority: P1)

**Goal**: Materialize non-gated Core derived fields into `trade_features`; immutable `live_as_of`; `fully_enriched` carries post-locator Core; match-once dedupe  
**Independent Test**: Snapshot fixtures + shared-log dedupe; disposable spot-check script path ready

### Tests

- [x] T021 [P] [US3] Write failing Core snapshot payload tests in `tests/ingestor/test_core_snapshots.py` (`live_as_of` immutable; `fully_enriched` gains Core content)
- [x] T022 [P] [US3] Write failing admitted-tape denominator tests in `tests/ingestor/test_core_snapshots.py` (no featured-only size-vs-market base; wash-cleaned volume must not appear as Core `size_vs_volume_24h` denominator — FR-011)
- [x] T023 [P] [US3] Add disposable spot-check harness test (dry latch) in `tests/ingestor/test_core_fp_spotcheck.py`

### Implementation

- [x] T024 [US3] Extend `src/polymarket_insider_tracker/ingestor/archive/trade_features.py` to accept/merge Core payload sections under order-as-of rules
- [x] T025 [US3] Implement **wave-1** non-gated derived Core producers in `src/polymarket_insider_tracker/ingestor/archive/core_producers.py`: Data.md §2 `bet_outcome_prob`, `payoff_multiple`, `max_profit_usdc`, `size_vs_market_median_24h`, `size_vs_volume_24h` (admitted-tape FP-once, not wash), `secs_to_deadline` (trade-time markets end date). Remaining §§3–6 non-gated Core stay matrix-tracked for later waves / inherited `ready` where A0/A1/007 already prove them — do not silently omit
- [x] T026 [US3] Call Core materialize after fingerprint/`fully_enriched` path in `src/polymarket_insider_tracker/ingestor/archive/enrichment_arms.py`
- [x] T027 [US3] Add `scripts/core_fp_dedupe_spotcheck.py` with `--i-am-using-disposable-db` latch; write receipt under [evidence/](./evidence/)
- [x] T028 [US3] Update matrix rows for materialized derived Core to `ready` with fixture/spot-check evidence in [contracts/core-coverage-matrix.md](./contracts/core-coverage-matrix.md)
- [x] T029 [US3] Alembic revision only if matrix requires new columns — otherwise document “payload-only” in [data-model.md](./data-model.md) evidence note

**Checkpoint**: Non-gated derived Core snapshots real; FP dedupe proven in fixtures (+ spot-check when scratch available)

---

## Phase 6: User Story 4 — Wallet/Funding Core Dualism-Safe (Priority: P2)

**Goal**: Matrix + readiness keep wallet/funding Core gated until honesty evidence; dualism stratification required  
**Independent Test**: Readiness fails closed; optional draft producers do not flip readiness

### Tests

- [x] T030 [P] [US4] Write failing stratification tests in `tests/ingestor/test_core_wallet_funding_gates.py`

### Implementation

- [x] T031 [US4] Mark all §4 / funding Core matrix rows `gated_wallet_funding` with evidence pointers in [contracts/core-coverage-matrix.md](./contracts/core-coverage-matrix.md)
- [x] T032 [P] [US4] Optional draft producer stubs in `src/polymarket_insider_tracker/ingestor/archive/core_producers.py` that cannot set readiness ready without honesty receipt hook
- [x] T033 [US4] Document equivalent-acceptance path for future A-013/A-014 receipts in [contracts/core-readiness.md](./contracts/core-readiness.md) (no false ready)

**Checkpoint**: Wallet/funding Core cannot be claimed ready without honesty evidence

---

## Phase 7: User Story 5 — Signed-Flow / λ Gate (Priority: P2)

**Goal**: Convention side + FP-dedupe canonical leg available; λ overweight remains gated  
**Independent Test**: Overweight readiness fails without G-050 publish artifact; convention path uses API `side`

### Tests

- [x] T034 [P] [US5] Write failing λ-gate tests in `tests/ingestor/test_core_signed_flow_gates.py`

### Implementation

- [x] T035 [US5] Implement convention canonical-leg helper using fingerprint dedupe in `src/polymarket_insider_tracker/ingestor/archive/core_producers.py` (or `signed_flow_kpi.py` extension)
- [x] T036 [US5] Matrix-mark λ / signed-imbalance overweight rows `gated_lambda` in [contracts/core-coverage-matrix.md](./contracts/core-coverage-matrix.md)
- [x] T037 [US5] Ensure readiness API rejects overweight without KPI publish pointer in `src/polymarket_insider_tracker/ingestor/archive/core_readiness.py`

**Checkpoint**: λ overweight cannot be marked ready; convention inputs documented

---

## Phase 8: Polish & Cross-Cutting

- [x] T038 [P] Run [quickstart.md](./quickstart.md) fixture scenarios; append notes under [evidence/](./evidence/)
- [x] T039 [P] Update [docs/research-archive-roadmap.md](../../docs/research-archive-roadmap.md) / [Data.md](../../Data.md) delivery pointers only if needed for honesty (no Priority rewrites)
- [x] T040 Update G-052 disposition with evidence pointers in [specs/audit/gap-register.md](../audit/gap-register.md) — remain Open until close criteria met
- [x] T041 Run `uv run python scripts/verify.py --profile static` and `uv run --locked --group dev python -m quality.verify`; fix without suppressions — **partial**: mypy + complexipy + 010-src pyright green; full-tree pyright/`quality.verify` still blocked by pre-existing debt (see [`evidence/quickstart-fixtures-20261201.md`](./evidence/quickstart-fixtures-20261201.md))
- [ ] T042 Human validation gate: requirements checklist [checklists/b1-core-features.md](./checklists/b1-core-features.md) already approved 2026-11-30 — before converge/G-052 close, re-confirm no regressions and that matrix close criteria (ready-or-two-gates) are met

### Field coverage (post–soak7)

- [x] T043 Refuse hydrate/funding reuse for truncated partial dims (`hydrate_dim_blocks_reuse` / `funding_dim_blocks_reuse`) + regression tests — evidence [field-coverage-improvement-plan.md](./evidence/field-coverage-improvement-plan.md) CV-003/CV-004; **live confirm pending**
- [x] T044 Add `requeue_wallet_funding_honesty.py --refresh-upgradeable-arms` + quickstart pointer — CV-005; **live confirm pending**
- [x] T045 Land `scripts/core_field_fill_spotcheck.py`; store before/after JSON receipts on featuring-audit scratch — CV-005; **live receipt pending**
- [x] T046 Audit FE `markets.series_slug` vs Gamma `seriesSlug`; nested `events[0]` extract + backfill — CV-023; evidence [`evidence/series-slug-audit-20261213.md`](./evidence/series-slug-audit-20261213.md) (pass-1 top-level miss corrected; warm + `backfill_series_slug_from_raw.py`)
- [x] T047 Versioned enrichment budget bump on featuring-audit — CV-011; pin `b.v2` pages **50** / **45s** / wall **120** ([`evidence/enrichment-budget-b.v2-20261213.md`](./evidence/enrichment-budget-b.v2-20261213.md)); **soak proof pending next run**
- [x] T048 Implement D-001 external funding lookback/RPC slice per [pre-soak-deferred-register-20261205.md](./evidence/pre-soak-deferred-register-20261205.md) — CV-013 ([evidence/d001-funding-lookback-t048-20261214.md](./evidence/d001-funding-lookback-t048-20261214.md))
- [x] T049 Implement D-002 / A-014 wallet creation writer — CV-020/CV-022 ([evidence/d002-wallet-creation-t049-20261214.md](./evidence/d002-wallet-creation-t049-20261214.md))
- [x] T050 Implement `funding_route` classifier from `first_funded_tx_hash` — CV-021 ([evidence/t050-funding-route-20261214.md](./evidence/t050-funding-route-20261214.md))

---

## Dependencies & Execution Order

### Phase Dependencies

- Phase 1 → Phase 2 → US1 (matrix MVP) → US2 (honesty) → US3 (snapshots/dedupe) → US4/US5 (gates) → Polish
- US4 and US5 can proceed in parallel after US3 checkpoint
- US1 is the MVP demo (matrix ownership) even before producers ship

### User Story Dependencies

| Story | Depends on | Notes |
| --- | --- | --- |
| US1 | Phase 2 | Matrix inventory |
| US2 | US1 | Honesty against matrix rows |
| US3 | US2 + T007 | Needs dedupe + honest status context |
| US4 | Phase 2 | Can draft after T009; finalize after US1 matrix |
| US5 | T007 + T009 | Needs dedupe + readiness |

### Parallel Opportunities

- T002/T003; T005/T006/T008; T011/T012; T016/T017; T021/T022/T023; T030; T034; T038/T039

---

## Parallel Example: User Story 3

```bash
# After US2 checkpoint:
# - tests/ingestor/test_core_snapshots.py
# - tests/ingestor/test_core_fp_spotcheck.py
# Then implement trade_features + core_producers + spotcheck script
```

---

## Implementation Strategy

### MVP First (US1)

1. Phase 1–2 foundational helpers  
2. US1 matrix exact cover + close rules  
3. **Stop and validate** matrix ownership before large producer work  

### Incremental Delivery

1. US2 honesty hooks  
2. US3 Core snapshots + FP dedupe (+ disposable spot-check when scratch available)  
3. US4/US5 explicit gates (no false ready)  
4. Polish + static gates; G-052 stays Open until ready-or-two-gates  

### Notes

- Do not tick reviewer checklist items.  
- Do not close G-047–G-051 from this slice.  
- Prefer payload-only `trade_features` changes; migrate only if matrix demands.  
- Complexipy ≤5 / C901 ≤10 / no suppressions.
