# Tasks: Funding Token Label (transfer_logs)

**Input**: Design documents from `specs/012-funding-token-label/`  
**Prerequisites**: [plan.md](./plan.md), [spec.md](./spec.md), [research.md](./research.md), [data-model.md](./data-model.md), [contracts/funding-token-label.md](./contracts/funding-token-label.md), [quickstart.md](./quickstart.md)  
**Gaps**: **G-055** Open — 012 closes USDC.e + native labeling; **pUSD scan expansion deferred** (must stay visible)  
**Tests**: Included — Spec FR-007 / SC-001–SC-003 and constitution III  
**Activate**: `SPECIFY_FEATURE_DIRECTORY=specs/012-funding-token-label`

## Format: `[ID] [P?] [Story?] Description`

---

## Phase 1: Setup

**Purpose**: Slice hygiene and deferred-follow-on visibility

- [ ] T001 Confirm activation docs in [README.md](./README.md) and [specs/README.md](../README.md); G-055 points at plan/tasks in [specs/audit/gap-register.md](../audit/gap-register.md)
- [ ] T002 [P] Create [evidence/](./evidence/) with a short README (scratch-only disposable receipts; never burn-in)
- [ ] T003 [P] Verify pUSD deferred follow-on is visible in G-055 + [README.md](./README.md) and matches Polish T020 (FR-009); do not invent extra backlog text beyond T020

---

## Phase 2: Foundational (Blocking)

**Purpose**: Label map + inbound token identity before proof wiring

**⚠️ CRITICAL**: No proof/Useful story work until inbound carries `token` and the closed map exists

- [ ] T004 [P] Add failing tests for label map / inbound `token` in `tests/ingestor/test_funding_transfer.py` (bridged→`USDC.e`, native→`native USDC`; unknown→None; never invent `pUSD`)
- [ ] T004a [P] Add failing assert that a non–transfer_logs / unmappable proof path does not invent a vocabulary label and that funding-ready does not require a logs rescan solely for the token (FR-004 / FR-004a) in `tests/ingestor/test_funding_transfer.py` (or adjacent funding proof unit if clearer)
- [ ] T005 Implement closed label helpers and constants usage in `src/polymarket_insider_tracker/ingestor/archive/funding_transfer.py` per [contracts/funding-token-label.md](./contracts/funding-token-label.md)
- [ ] T006 Extend `InboundTransfer` with `token: str` and thread token through `_scan_token` / `_inbound_from_log` / merge paths in `src/polymarket_insider_tracker/ingestor/archive/funding_transfer.py` (FR-003; Complexipy ≤5)

**Checkpoint**: Inbounds retain token; map unit tests can fail-then-pass

---

## Phase 3: User Story 1 — Funding proof carries first deposit token (Priority: P1) 🎯 MVP

**Goal**: External-hit transfer_logs proofs set `first_funding_token`; Useful can become `ok` after rematerialize  
**Independent Test**: Fixture external first inbound on bridged/native → proof label; Useful path already reads key

### Tests

- [ ] T007 [P] [US1] Extend `tests/ingestor/test_funding_transfer.py` so external-hit proofs assert `first_funding_token` (`USDC.e` / `native USDC`) and miss/protocol-only omit it
- [ ] T008 [P] [US1] Confirm `tests/ingestor/test_useful_funding_cluster.py` still covers `ok` + label and `funding_token_missing` (add case only if gap)

### Implementation

- [ ] T009 [US1] On external-hit proof assembly in `src/polymarket_insider_tracker/ingestor/archive/funding_transfer.py`, set `first_funding_token` from earliest external inbound’s mapped token; keep `writer_schema=transfer_logs_v3` (FR-001, FR-010)
- [ ] T010 [US1] Confirm `src/polymarket_insider_tracker/ingestor/archive/useful_snapshot_build.py` `_funding_fields` still reads `payload["first_funding_token"]` unchanged; only edit if a failing test proves otherwise—do not weaken gates

**Checkpoint**: MVP — labeled proofs + Useful honesty path ready for unit green

---

## Phase 4: User Story 2 — Labels are stable and auditable (Priority: P1)

**Goal**: Exact vocabulary only; unknown contracts never claim Data.md names  
**Independent Test**: Contract/fixture table matches [contracts/funding-token-label.md](./contracts/funding-token-label.md)

### Tests

- [ ] T011 [P] [US2] Assert exact-string equality for emitted labels in `tests/ingestor/test_funding_transfer.py` (no aliases like `USDC` alone for native)
- [ ] T012 [P] [US2] Assert unmapped token address omits/nulls `first_funding_token` in `tests/ingestor/test_funding_transfer.py`

### Implementation

- [ ] T013 [US2] Document contract→label table in [contracts/funding-token-label.md](./contracts/funding-token-label.md) / [data-model.md](./data-model.md) if implement drifts; keep emit set USDC.e + native only (FR-002, FR-009)

**Checkpoint**: Vocabulary locked in tests + docs

---

## Phase 5: User Story 3 — No regression to funding exactness or Core amounts (Priority: P2)

**Goal**: Exactness, funders, and `first_funding_usdc` unchanged  
**Independent Test**: Existing funding_transfer / enrichment reuse fixtures stay green aside from additive token asserts

### Tests

- [ ] T014 [P] [US3] Re-run and extend `tests/ingestor/test_funding_transfer.py` / related enrichment tests so `first_funding_exact`, funders, and amounts match pre-012 expectations for hit/miss/protocol/truncated cases
- [ ] T015 [P] [US3] Re-run `tests/ingestor/test_wallet_funding_core.py` (and `tests/ingestor/test_core_funding_arm_bind.py` if touched) to confirm Core `first_funding_usdc` / funding readiness unchanged when proof gains an additive token key

### Implementation

- [ ] T016 [US3] Fix any accidental semantic drift in `src/polymarket_insider_tracker/ingestor/archive/funding_transfer.py` while adding the label (FR-006)

**Checkpoint**: Additive-only change vs funding honesty contracts

---

## Phase 6: Polish & Cross-Cutting

**Purpose**: Evidence, gates, deferred follow-on

- [ ] T017 Run [quickstart.md](./quickstart.md) deterministic pytest commands; fix Complexipy/Ruff/Black on touched files
- [ ] T018 Disposable featuring-audit (or scratch) funding refresh + FE rematerialize; append receipt under [evidence/](./evidence/) proving Useful `ok` + label and **0** `ok`+null (FR-007, SC-001–SC-002)
- [ ] T019 [P] Update G-055 disposition notes in [specs/audit/gap-register.md](../audit/gap-register.md) when USDC.e/native labeling is verified; keep **pUSD scan expansion** explicitly Open/deferred
- [ ] T020 [P] Deferred follow-on (do **not** implement in 012): lock canonical Polygon pUSD contract → add to `_scan_tokens` → emit `pUSD` — track only in G-055 / README / this checkbox as backlog

---

## Dependencies & Execution Order

### Phase Dependencies

- **Setup (Phase 1)**: Immediate
- **Foundational (Phase 2)**: After Setup — **blocks** US1–US3
- **US1 (Phase 3)**: After Foundational — MVP
- **US2 (Phase 4)**: After US1 proof wiring (same module; sequential preferred)
- **US3 (Phase 5)**: After US1 (regression harness)
- **Polish (Phase 6)**: After US1–US3 unit green; T018 needs deployable writer

### User Story Dependencies

- **US1**: Foundational only
- **US2**: Builds on US1 emit path (same file)
- **US3**: Validates US1/US2 did not break exactness

### Parallel Opportunities

- T001–T003 setup docs in parallel
- T004 tests before/with T005–T006 (TDD)
- T007/T008, T011/T012, T014/T015 test tasks [P] within phase
- T019/T020 docs [P] during polish

---

## Parallel Example: User Story 1

```bash
# After foundational inbound+map:
# T007 + T008 tests in parallel, then T009 proof wiring, then T010 Useful path check
```

---

## Implementation Strategy

### MVP First (US1)

1. Phase 1–2 → token on inbound + map  
2. Phase 3 US1 → proof label  
3. Stop; unit-validate US1  
4. US2/US3 tightening → polish + disposable evidence  

### Notes

- Do not emit `pUSD` in 012  
- Do not mass-backfill historical `proxy_funding`  
- Do not bump `writer_schema` off `transfer_logs_v3`  
- Domain naming only; Complexipy ≤5 on touched helpers  
