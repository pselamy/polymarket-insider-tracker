# Tasks: Featured Useful Features (Phase B.2)

**Input**: Design documents from `specs/011-featured-useful-features/`  
**Prerequisites**: [plan.md](./plan.md), [spec.md](./spec.md), [research.md](./research.md), [data-model.md](./data-model.md), [contracts/](./contracts/), [quickstart.md](./quickstart.md)  
**Gaps**: **G-053 Closed** 2026-12-18 ([`evidence/g053-close-20261218.md`](./evidence/g053-close-20261218.md)); does **not** close G-052 / G-047–G-051; does **not** publish G-050 KPI  
**Tests**: Included — Spec FR-014 / SC-009 and constitution III require fixture evidence; disposable spot-check for wash/match-once/live-input Useful aggregates  
**Human gate**: Reviewer must approve [checklists/b2-useful-features.md](./checklists/b2-useful-features.md) before `$speckit-implement` treats requirements quality as settled

**Activate**: `SPECIFY_FEATURE_DIRECTORY=specs/011-featured-useful-features`

## Format: `[ID] [P?] [Story?] Description`

---

## Phase 1: Setup

**Purpose**: Wire slice docs and activation hygiene for 011

- [x] T001 Confirm `SPECIFY_FEATURE_DIRECTORY=specs/011-featured-useful-features` in [README.md](./README.md) and [specs/README.md](../README.md); point gap G-053 at plan/tasks
- [x] T002 [P] Ensure [evidence/](./evidence/) exists with a short README stating scratch-only disposable receipts (never burn-in)
- [x] T003 [P] Confirm matrix authoring columns in [contracts/useful-coverage-matrix.md](./contracts/useful-coverage-matrix.md) are ready for full inventory (seed commitments already present)

---

## Phase 2: Foundational (Blocking)

**Purpose**: Exact-cover inventory + sibling payload merge + readiness primitives before story producers

**⚠️ CRITICAL**: No user-story producer work until the matrix scaffold and shared Useful helpers exist

- [x] T004 Inventory every Data.md §§1–6 Priority=`Useful` field into [contracts/useful-coverage-matrix.md](./contracts/useful-coverage-matrix.md) (exact cover; mark `native` / `dual_listed_core` / staged waves U1–U4)
- [x] T005 [P] Add failing matrix-cover check in `tests/ingestor/test_useful_coverage_matrix.py` that diffs Data.md §§1–6 Useful vs the matrix contract
- [x] T006 [P] Write failing sibling-payload merge tests in `tests/ingestor/test_useful_snapshots.py` (`merge_useful_payload` preserves `core`; never nests under `core`)
- [x] T007 Implement `merge_useful_payload` in `src/polymarket_insider_tracker/ingestor/archive/trade_features.py` per [contracts/useful-snapshots.md](./contracts/useful-snapshots.md)
- [x] T008 [P] Write failing Useful readiness-gate tests in `tests/ingestor/test_useful_readiness.py` for `gated_wash`, `gated_lambda`, `gated_funding_cluster`, `gated_hydrate`, `gated_identity`, and Core readiness unchanged
- [x] T009 Implement readiness helpers in `src/polymarket_insider_tracker/ingestor/archive/useful_readiness.py` per [contracts/useful-readiness.md](./contracts/useful-readiness.md)
- [x] T010 Create Useful producer package skeleton: `src/polymarket_insider_tracker/ingestor/archive/useful_producers.py` (registry) plus empty family modules `useful_clocks.py` / `useful_market_counts.py` (no fake-ok paths; domain names only)

**Checkpoint**: Matrix inventory present; merge + readiness tests can fail-then-pass; producer registry exists empty/staged

---

## Phase 3: User Story 1 — Useful Coverage Matrix Is Owned (Priority: P1) 🎯 MVP

**Goal**: Durable exact-cover matrix with readiness/wave/evidence columns; G-053 close rules enforceable  
**Independent Test**: Matrix cover test green; sample rows show native / dual_listed_core / gated / not_ready correctly; Core/Optional absent

### Tests

- [x] T011 [P] [US1] Extend `tests/ingestor/test_useful_coverage_matrix.py` for close-rule assertions (unnamed deferrals forbidden; only locked gates at close)
- [x] T012 [P] [US1] Add fixture asserting Core-only and Optional rows are absent from the Useful matrix in `tests/ingestor/test_useful_coverage_matrix.py`

### Implementation

- [x] T013 [US1] Fill remaining matrix rows/evidence placeholders in [contracts/useful-coverage-matrix.md](./contracts/useful-coverage-matrix.md) until cover test passes
- [x] T014 [US1] Document G-053 close checklist pointer in [specs/audit/gap-register.md](../audit/gap-register.md) (remain Open; no false Closed)
- [x] T015 [US1] Add matrix validation helper used by tests in `src/polymarket_insider_tracker/ingestor/archive/useful_matrix.py` (parse Data.md + matrix)

**Checkpoint**: US1 MVP — matrix owns §§1–6 Useful inventory and close rules

---

## Phase 4: User Story 2 — Honest Useful Producers on Shared Platform Rules (Priority: P1)

**Goal**: Sibling Useful namespace on shared `trade_features` contracts; same-pass rematerialize with Core; honest statuses; fingerprint-once for shared denominators  
**Independent Test**: Rematerialize fixture updates Core+Useful together; budget/arm failure explains Useful nulls; Core payload untouched by Useful-only merge

### Tests

- [x] T016 [P] [US2] Write failing same-pass rematerialize tests in `tests/ingestor/test_useful_snapshots.py` (`fully_enriched` rewrites Useful with Core)
- [x] T017 [P] [US2] Write failing honesty/status tests in `tests/ingestor/test_useful_producer_honesty.py` (`skipped_budget`, arm miss → explained null; no fake ready)
- [x] T018 [P] [US2] Write failing fingerprint match-once reuse tests for Useful aggregates sharing Core denominators in `tests/ingestor/test_useful_fingerprint_once.py`

### Implementation

- [x] T019 [US2] Extend the existing Core snapshot writer path (`src/polymarket_insider_tracker/ingestor/archive/enrichment_arms.py`, using `core_snapshot_build.py` helpers as needed) so Useful materialize runs in the same writer pass as Core on `fully_enriched`
- [x] T020 [US2] Wire Useful producer honesty hooks into the enrichment materialize path without blocking trades insert
- [x] T021 [US2] Update matrix readiness/evidence for honesty-covered platform rows in [contracts/useful-coverage-matrix.md](./contracts/useful-coverage-matrix.md)

**Checkpoint**: Sibling payload + same-pass rematerialize proven; fake-ok paths rejected

---

## Phase 5: User Story 3 — Tape/Clock + Simple Market Counts (Priority: P1)

**Goal**: First producer wave: clock/calendar Useful and simple market-count Useful with fixtures  
**Independent Test**: Known `trade_ts` / market open / side windows → expected fields; missing open → explained null

### Tests

- [x] T022 [P] [US3] Write failing clock/calendar producer tests in `tests/ingestor/test_useful_clocks.py` using Data.md names only: `hour_et`, `weekday`, `off_hours`, `secs_since_market_open`
- [x] T023 [P] [US3] Write failing market-count producer tests in `tests/ingestor/test_useful_market_counts.py` (`trades_10m`, `trades_1h`, `unique_traders_24h`; fingerprint-once where Data.md requires)
- [x] T024 [P] [US3] Write failing peer tests in `tests/ingestor/test_useful_tape_peers.py` for the locked wave-1 peer set: (a) native-cite — `observed_at`/ingest lag, `neg_risk`, `event_outcome_count`, `fills_in_tx` (matrix citation; no mandatory Useful mirror); (b) derived — `secs_since_first_entry`, `share_of_side_volume`, `hedged`, `adding_into_rise`, `split_order_pattern` must assert producer `ready` **or** explicit matrix `not_ready`/gate (never silent omit)

### Implementation

- [x] T025 [US3] Implement clock producers in `src/polymarket_insider_tracker/ingestor/archive/useful_clocks.py` (`hour_et`, `weekday`, `off_hours`, `secs_since_market_open`)
- [x] T026 [US3] Implement market-count producers in `src/polymarket_insider_tracker/ingestor/archive/useful_market_counts.py` (admitted-tape bases; FP-once)
- [x] T027 [US3] Register first-wave (tape/clock + counts + locked peers) producers and call them from Useful materialize in `src/polymarket_insider_tracker/ingestor/archive/useful_producers.py`
- [x] T028 [US3] Mark the locked wave-1 set in [contracts/useful-coverage-matrix.md](./contracts/useful-coverage-matrix.md) as `ready`, native-cite, or explicit `not_ready`/gate with fixture evidence — no silent holes for US3 peers
- [x] T029 [US3] Alembic revision only if matrix requires new native columns — otherwise document payload-only / native-cite in [data-model.md](./data-model.md)

**Checkpoint**: First Useful producer wave lands; matrix U1 cells honest

---

## Phase 6: User Story 4 — Lifetime / Hydrate-Adjacent Useful (Priority: P2)

**Goal**: Lifetime Useful extras respect hydrate dualism; dual-listed Core fields cited not re-owned  
**Independent Test**: Incomplete hydrate → not analysis-ready; `lifetime_is_first_trade` dual_listed_core

### Tests

- [x] T030 [P] [US4] Write failing hydrate-stratification tests in `tests/ingestor/test_useful_lifetime_gates.py`

### Implementation

- [x] T031 [US4] Implement lifetime/hydrate Useful producers (or honest stubs that cannot flip readiness without hydrate `hit`) in `src/polymarket_insider_tracker/ingestor/archive/useful_producers.py` / dedicated `useful_lifetime.py` if complexity requires
- [x] T032 [US4] Matrix-mark hydrate-dependent rows `gated_hydrate` or `dual_listed_core` with evidence in [contracts/useful-coverage-matrix.md](./contracts/useful-coverage-matrix.md)
- [x] T033 [US4] Ensure readiness API rejects hydrate-dependent Useful without required status in `src/polymarket_insider_tracker/ingestor/archive/useful_readiness.py`

**Checkpoint**: Lifetime Useful cannot be claimed ready without hydrate honesty

---

## Phase 7: User Story 5 — λ / Imbalance / Wash-Ex Useful (Priority: P2)

**Goal**: Persist λ/wash-ex Useful early; gate analysis-readiness / overweight; never promote wash to Core  
**Independent Test**: Values may exist with `gated_wash`/`gated_lambda`; primary overweight rejected without G-050; wash ≠ Core denominator

### Tests

- [x] T034 [P] [US5] Write failing persist-early + gated-readiness tests in `tests/ingestor/test_useful_wash_lambda.py`
- [x] T035 [P] [US5] Write failing assertion that wash-ex Useful never appears as Core denominator in `tests/ingestor/test_useful_wash_lambda.py`

### Implementation

- [x] T036 [US5] Implement wash-ex / λ / imbalance Useful producers that write fields with gated readiness in `src/polymarket_insider_tracker/ingestor/archive/useful_producers.py` (or `useful_signed_flow.py` / `useful_wash.py` if split for complexipy)
- [x] T037 [US5] Matrix-mark wash/λ overweight rows with persist-early + gated readiness in [contracts/useful-coverage-matrix.md](./contracts/useful-coverage-matrix.md)
- [x] T038 [US5] Enforce gated readiness in `src/polymarket_insider_tracker/ingestor/archive/useful_readiness.py` (G-050 pointer required for λ overweight ready)

**Checkpoint**: Wash/λ Useful visible but not claimable as primary-ready; Core untouched

---

## Phase 8: User Story 6 — Funding-Cluster / Cross-Wallet Useful (Priority: P3)

**Goal**: Cross-wallet / funding-cluster Useful fail closed without exact funding / identity  
**Independent Test**: No exact funder → null + status; no `owner_address` → `gated_identity`

### Tests

- [x] T039 [P] [US6] Write failing funding-cluster / identity fail-closed tests in `tests/ingestor/test_useful_funding_cluster.py`

### Implementation

- [x] T040 [US6] Implement cross-wallet / funding-cluster Useful producers with fail-closed readiness in `src/polymarket_insider_tracker/ingestor/archive/useful_producers.py` (or `useful_funding_cluster.py`)
- [x] T041 [US6] Matrix-mark cluster/identity rows `gated_funding_cluster` / `gated_identity` in [contracts/useful-coverage-matrix.md](./contracts/useful-coverage-matrix.md)
- [x] T042 [US6] Wire readiness helpers so protocol-only inbound never counts as external funder edges

**Checkpoint**: Cluster Useful cannot invent edges; long-lived gates allowed under FR-001a

---

## Phase 9: Polish & Cross-Cutting

- [x] T043 [P] Add disposable Useful spot-check script `scripts/useful_fp_wash_spotcheck.py` with `--i-am-using-disposable-db` latch; document under [quickstart.md](./quickstart.md)
- [x] T044 [P] Run [quickstart.md](./quickstart.md) fixture scenarios; append notes under [evidence/](./evidence/)
- [x] T045 [P] Update [docs/research-archive-roadmap.md](../../docs/research-archive-roadmap.md) delivery pointers for B.2 progress (no Priority rewrites)
- [x] T046 Update G-053 disposition with evidence pointers in [specs/audit/gap-register.md](../audit/gap-register.md) — remain Open until close criteria met
- [x] T047 Run `uv run python scripts/verify.py --profile static` and complexipy gate; fix without suppressions
- [x] T048 Human validation: requirements checklist [checklists/b2-useful-features.md](./checklists/b2-useful-features.md) approved; then `$speckit-analyze` / implement / converge as authorized

---

## Dependencies & Execution Order

### Phase Dependencies

- **Setup (Phase 1)**: No dependencies
- **Foundational (Phase 2)**: Depends on Setup — **BLOCKS** all user stories
- **US1 (Phase 3)**: After Foundational — MVP matrix
- **US2 (Phase 4)**: After Foundational; should follow US1 matrix fill for evidence columns (soft)
- **US3 (Phase 5)**: After US2 merge/rematerialize path exists
- **US4–US6 (Phases 6–8)**: After US2; can proceed sequentially by priority; US5/US6 must not claim G-053 Closed alone
- **Polish (Phase 9)**: After desired stories; G-053 Closed only when matrix ready-or-locked-gates **and** U1–U4 evidence complete

### User Story Dependencies

| Story | Depends on | Independently testable? |
| --- | --- | --- |
| US1 Matrix | Foundational | Yes (docs + cover test) |
| US2 Platform rules | Foundational (+ US1 preferred) | Yes (merge/rematerialize fixtures) |
| US3 Tape/clock | US2 materialize path | Yes (clock/count fixtures) |
| US4 Lifetime | US2 + readiness | Yes (hydrate gate fixtures) |
| US5 Wash/λ | US2 + readiness | Yes (persist+gate fixtures) |
| US6 Funding cluster | US2 + readiness | Yes (fail-closed fixtures) |

### Parallel Opportunities

- T002/T003; T005/T006/T008; T011/T012; T016–T018; T022–T024; T034/T035; polish T043–T045

### MVP scope

Complete Phase 1–3 (Setup + Foundational + US1 matrix). Optionally stop after US3 for first useful producer wave before lifetime/wash/cluster.

---

## Notes

- Domain naming: no `rule6` / `section3` / `US3` / `T025` identifiers in Python modules — story/task labels belong only in this file and comments/docs
- Do not redefine Core readiness or nest Useful under `payload["core"]`
- Staged merges before G-053 close MUST NOT claim Closed
- Complexipy ≤5 / C901 ≤10: split Useful family modules rather than one mega-producer

---

## Phase 10: Convergence

**Purpose**: Close remaining gaps between 011 artifacts and the live Useful materialize path (converge 2026-12-17). G-053 stays Open until these land and close bar re-checked.

- [x] T049 Wire admitted-tape prior fills into `src/polymarket_insider_tracker/ingestor/archive/useful_snapshot_build.py` (reuse Core market/wallet fill loaders) so `trades_10m`/`trades_1h`/`unique_traders_24h` and tape-peer Useful are non-empty on real enrichment when priors exist per US3 / FR-004 (partial)
- [x] T050 Load hydrate/archive lifetime inputs into `produce_lifetime_useful` when `wallet_hydrate_status=hit` via `useful_snapshot_build.py` / `useful_lifetime.py` per US4 / FR-005 (partial)
- [x] T051 Compute wash-ex and λ / imbalance Useful values when inputs exist in `useful_wash.py` / `useful_signed_flow.py` (and snapshot inputs), persisting early while keeping gated readiness per US5 / FR-007 / FR-008 (partial)
- [x] T052 Resolve `owner_address` and `counterparty_wallets` from identity / tape / receipt when available in `useful_snapshot_build.py` / `useful_funding_cluster.py` per US6 / FR-006 (partial)
- [x] T053 Add fixture/integration coverage that the enrichment materialize path writes `payload["useful"]` beside `payload["core"]` in `tests/ingestor/test_useful_snapshots.py` (or dedicated path test) per FR-003a / SC-004 (partial)
- [x] T054 Extend `scripts/useful_fp_wash_spotcheck.py` to query a disposable DB for match-once / wash-sensitive Useful aggregates under `--i-am-using-disposable-db`; append receipt under `specs/011-featured-useful-features/evidence/` per FR-014 (partial)
- [x] T055 Run `scripts/verify.py --profile static` and the documented complexipy gate over the full source scope; append a pass/fail receipt under `specs/011-featured-useful-features/evidence/` per T047 / Constitution V (partial)
