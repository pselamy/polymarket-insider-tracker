# B.2 Useful Features Requirements Checklist: Featured Useful Features

**Purpose**: Before coding, check that the written B.2 requirements are clear and complete enough to build from. This is a review of the *docs*, not a test that the code works yet.  
**Created**: 2026-12-17  
**Feature**: [spec.md](../spec.md) · [plan.md](../plan.md) · [research.md](../research.md)

**Note**: This is a reviewer-owned requirements-quality checklist.  
**Review Ownership**: You (the repository owner of this fork), or someone you designate, decide each `[x]` (constitution).  
**Marker Semantics**: `[x]` means “this requirement is written clearly enough.” It does **not** mean the feature is implemented.  
**Implementation Gate**: Agents must not tick these boxes for you.

**Focus**: Phase B.2 Useful §§1–6 delivery (coverage matrix, sibling Useful payload, staged producers, gated wash/λ/funding/hydrate, same-pass rematerialize). **Depth**: Standard.  
**Defaults applied** (user said “go next”): audience = repository owner; exclude Optional/Phase C/execution NFR sprawl.

## Scope & Out of Bounds

- [x] CHK001 Does B.2 clearly limit inventory to Data.md **§§1–6** Priority=`Useful` (excluding §§7–8 labels / Phase C)? [Completeness, Spec §Clarifications, §FR-010]
- [x] CHK002 Are Core readiness (G-052), Optional catalog, wash→Core promotion, closing G-047–G-051, G-050 KPI publish, and execution explicitly out of acceptance? [Completeness, Spec §FR-008–FR-011; Plan §Summary]
- [x] CHK003 Is Useful materialization required to stay **non-blocking** relative to observation emission and trades insert? [Clarity, Spec §FR-012]
- [x] CHK004 Is proceeding while G-052 remains Open explicitly allowed without authorizing Useful→Core promotion? [Clarity, Spec §Assumptions; Clarifications]

## Coverage Matrix & Finish Line

- [x] CHK005 Is every §§1–6 Useful row required to appear in the coverage matrix with producer, grain, Partial/null rule, readiness, and wave? [Completeness, Spec §FR-001; Contract §useful-coverage-matrix]
- [x] CHK006 Is native-grain-first ownership specified when the fact already lives on `trades`/`markets` (no mandatory Useful-payload mirror)? [Clarity, Spec §FR-001; Clarifications Q5]
- [x] CHK007 Is G-053 / slice completion locked as matrix complete **and** every row either analysis-ready **or** under only the four locked gates (wash Partial; λ/G-050 overweight; funding-cluster/identity; hydrate dualism)? [Measurability, Spec §FR-001a]
- [x] CHK008 Are intermediate staged merges allowed **without** claiming G-053 Closed? [Clarity, Spec §Clarifications; Plan §Summary]
- [x] CHK009 Are dual-listed Core+Useful names required to cite Core ownership without re-implementing or demoting Core producers? [Consistency, Spec §US1 §4, §US4 §3; Research Decision 1]

## Sibling Payload, Snapshots & Rematerialize

- [x] CHK010 Is Useful required to live in a **sibling** `payload["useful"]` namespace (never nested under `payload["core"]`)? [Clarity, Spec §FR-003; Clarifications Q1]
- [x] CHK011 Are `feature_version`, `fingerprint_version`, and `order_as_of_contract` required for order-/match-sensitive Useful writes on the same `trade_features` row as Core, with frozen `live_as_of` immutable? [Completeness, Spec §FR-003; Research Decision 6]
- [x] CHK012 Must `fully_enriched` rematerialize rewrite Useful in the **same pass** as Core (no lagging Useful-only path)? [Clarity, Spec §FR-003a; Clarifications Q4]
- [x] CHK013 Are match-once Useful aggregates required to use the same fingerprint-dedupe rules as 010 (including maker+taker shared locators)? [Consistency, Spec §FR-004; SC-003]

## Staged Producer Waves

- [x] CHK014 Is the first implement wave after the matrix locked to tape/clock + simple market counts (and peers listed in US3)? [Completeness, Spec §US3; Clarifications Q2]
- [x] CHK015 Are later waves ordered lifetime/hydrate → wash-ex/λ → cross-wallet/funding-cluster with unshipped rows explicitly not analysis-ready (not silently omitted)? [Consistency, Spec §Clarifications; Plan §Useful field validation waves]
- [x] CHK016 Are missing market-open / event-map / input failures required to explain nulls rather than invent Gamma/RPC facts? [Edge Case, Spec §US3 §3; §FR-002]

## Gated Families (Wash, λ, Funding, Hydrate)

- [x] CHK017 May λ / wash-ex Useful values be **persisted early** while analysis-readiness / overweight stays gated until exclusions or G-050 KPI criteria are met? [Clarity, Spec §FR-007–FR-008; Clarifications Q3]
- [x] CHK018 Is wash-cleaned Useful forbidden as a Core denominator or as if Core-clean? [Consistency, Spec §FR-008; SC-006]
- [x] CHK019 Must funding-cluster / owner-dependent Useful fail closed without exact funding / identity (protocol-only ≠ external funder)? [Completeness, Spec §FR-006; US6]
- [x] CHK020 Must hydrate-dependent lifetime Useful expose `wallet_hydrate_status` stratification and stay not analysis-ready when hydrate is incomplete for the field’s definition? [Completeness, Spec §FR-005; US4]

## Evidence & Safety

- [x] CHK021 Is the evidence bar locked as deterministic fixtures for every non-gated Useful producer plus disposable spot-check only for new live inputs / wash / match-once-sensitive aggregates? [Measurability, Spec §FR-014; SC-009]
- [x] CHK022 Is burn-in / application DB forbidden as audit scratch, with disposable safety latch required? [Safety, Spec §Assumptions; Quickstart]
- [x] CHK023 Are dry-run notification / no-execution rules restated for Useful materialization? [Consistency, Spec §FR-013; Constitution IV]

## Notes

- Reviewer: tick `[x]` only for requirements quality, never for implementation progress.
- After review, agents may proceed to `$speckit-tasks` / implement; unchecked items should be resolved in spec/plan before coding that area.
- Generated 2026-12-17 with standard depth.
- **Post-analyze remediation 2026-12-17:** Field names aligned to Data.md (`off_hours`, `secs_since_market_open`); wave-1 peer set locked in matrix seed + T022–T028; plan doc tree refreshed.
- **2026-12-17:** Owner approved CHK001–CHK023 (“I've checked”) before `$speckit-implement`.
