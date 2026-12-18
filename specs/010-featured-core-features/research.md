# Research: Featured Core Features (Phase B.1)

**Feature**: `010-featured-core-features`  
**Date**: 2026-11-30

## Decision 1 — Scope boundary is Data.md §§1–6 Core only

**Decision:** The coverage matrix and G-052 acceptance inventory **only** Priority=`Core` rows in Data.md **sections 1–6** (plus the locked wallet-history dualism notes that bind those sections). Sections **7–8** (labels / after-trade) stay Phase C. Section **9** provenance stays with owning slices unless a §§1–6 Core row already requires a provenance stamp.

**Rationale:** Data.md Delivery phases B.1 and the roadmap name §§1–6 Core. Label Core rows would falsely pull C into B.1.

**Alternatives considered:** Include all Priority=`Core` anywhere in Data.md (rejected — mixes C into B.1); defer matrix to Useful (rejected — G-052 owns Core).

## Decision 2 — G-052 close = ready-or-two-gates

**Decision:** Close G-052 only when the matrix is complete and every §§1–6 Core row is analysis-ready **or** explicitly gated under (1) wallet/funding honesty or (2) λ / signed-imbalance overweight awaiting G-050 KPI. No other silent deferrals. Staged merges allowed before close.

**Rationale:** Spec clarification 2026-11-30 (Option A). Makes “staged” compatible with an honest finish line.

**Alternatives considered:** Close after tape/receipt stage only (rejected — leaves derived Core holes); require λ + wallet/funding ready too (rejected — blocks on deferred 007 gates).

## Decision 3 — Evidence bar: fixtures + narrow disposable spot-check

**Decision:** Every non-gated Core producer needs deterministic fixtures. Disposable-cohort spot-checks are required only for fingerprint-dedupe match-once aggregates and newly introduced live enrichment producers. Not a full Core-field disposable re-audit.

**Rationale:** Spec clarification Option B; reuses 007 scratch safety latches without another multi-day hunt.

**Alternatives considered:** Fixtures-only (weaker for FP-dedupe live grain); full cohort audit of all Core fields (costly, not essential after 007 receipt/FP spine).

## Decision 4 — Coverage matrix is a first-class contract artifact

**Decision:** Author `contracts/core-coverage-matrix.md` (and/or machine-checkable companion) during implement/plan tasks as the FR-001 inventory. Plan treats “diff matrix vs Data.md §§1–6 Core” as an acceptance check (SC-001).

**Rationale:** Without a durable matrix, stubs reappear as implied-complete.

**Alternatives considered:** Informal checklist in tasks only (rejected — not durable); generate solely from code introspection (rejected — Data.md is normative).

## Decision 5 — Materialize Core derived fields into versioned `trade_features` payloads

**Decision:** Extend the existing `trade_features` grain (007) so Core derived snapshots are real payload fields under `feature_version` + `fingerprint_version` + `order_as_of_contract`. Keep `live_as_of` immutable; use `fully_enriched` for post-locator rematerialize (already wired). Do not invent a parallel Core-only table in this slice unless the matrix proves a grain conflict.

**Rationale:** 007 already owns the snapshot PK and order-as-of contracts; B.1 upgrades MAY→MUST for Core content.

**Alternatives considered:** New `core_features` table (extra migration/complexity); denormalize all Core derived onto `trades` (rejects order-as-of dual writes).

## Decision 6 — Fingerprint-dedupe helper for match-once Core

**Decision:** Add an explicit library helper (and fixtures) that collapses maker+taker observations sharing strong fingerprint material before match-once Core aggregates (volume, size-vs-market denominators, convention canonical leg). Document that observation_id counts are not Core match-once truth.

**Rationale:** 007 A-005 evidence showed ~583 shared strong logs; G-049 notes FP dedupe for Core producers.

**Alternatives considered:** Leave dedupe to analysts (rejected — overclaim risk); dedupe on weak keys only (rejected — weak not primary).

## Decision 7 — Wallet/funding Core stay producer-optional until honesty evidence

**Decision:** Implement may draft wallet/funding producers, but analysis-readiness stays failed-closed until 007 A-013/A-014 (or equivalent 010 acceptance receipts) land. Matrix rows remain gated, not omitted.

**Rationale:** Spec FR-008; avoids G-051-class “Core complete” branding.

**Alternatives considered:** Block all of 010 until A-013/A-014 (rejected in clarify); mark wallet/funding Useful temporarily (rejected — Data.md Priority is Core).

## Decision 8 — λ / signed imbalance overweight stays out of 010 publish

**Decision:** Convention API `side` on fingerprint-deduped canonical leg may feed non-overweight signed inputs where Data.md allows. λ / imbalance **overweight** readiness remains gated on 007/G-050 KPI publish. 010 does not close G-050.

**Rationale:** Spec US5 / FR-009–FR-010; mint/merge deferred/not blocking.

**Alternatives considered:** Treat wallet-side agree-only cohort as gate publish (rejected); implement λ Core as ready now (rejected).

## Decision 9 — Prefer extending 007 archive package over new top-level modules

**Decision:** Place Core producers, readiness gates, and matrix checks under `ingestor/archive/` (+ tests), extending `trade_features.py`, fingerprint helpers, and enrichment completion hooks. Config stays `ArchiveSettings` feature/fingerprint versions.

**Rationale:** Matches brownfield structure; Complexipy/C901 discipline; one writer path for snapshots.

**Alternatives considered:** Separate `features/` package (indirection without clear boundary win).

## Decision 10 — Analyze remediations (2026-11-30)

**Decision:** Wave-1 Core derived producers are the Data.md §2 Core `trade_features` fields (`bet_outcome_prob`, `payoff_multiple`, `max_profit_usdc`, `size_vs_volume_24h`, `secs_to_deadline`). `size_vs_market_median_24h` was in the original six and is **retired at `b.v15`** (not meaningful under the featuring notional gate). FR-006 weak-only primary bar is an explicit readiness gate + fixture. Wash-cleaned volume is forbidden as the Core `size_vs_volume_24h` denominator (FR-011) alongside featured-only bases.

**Rationale:** Speckit-analyze findings U1–U3.

**Alternatives considered:** Leave “selected §3–§6” unnamed (rejected); treat FR-006 as implied by strong-dedupe tests only (rejected).
