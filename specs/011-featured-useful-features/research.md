# Research: Featured Useful Features (011)

**Date**: 2026-12-17  
**Spec**: [spec.md](./spec.md)  
**Plan**: [plan.md](./plan.md)

Phase 0 decisions for B.2 Useful ownership under the 007 featuring platform and 010 Core snapshot path. All NEEDS CLARIFICATION items from specify/clarify are resolved; this file records implementation research choices.

## Decision 1: Sibling `payload["useful"]` (not Core nest)

**Decision:** Persist Useful materialization as `trade_features.payload["useful"]` with `{status, fields, field_status}`, parallel to `payload["core"]`. Do **not** nest Useful keys under `payload["core"]`.

**Rationale:** Clarification Session 2026-12-17 Q1 locked sibling namespaces. Core readiness contracts (010) must not be redefined by Useful presence. Dual-listed fields (e.g. `lifetime_is_first_trade`) keep Core as owner of the analysis-facing value; Useful may cite or omit a duplicate.

**Alternatives considered:**
- Nest under `core.useful_*` — rejected; conflates readiness and reopens Core contract churn.
- Separate `useful_features` table — rejected until matrix proves Core grain is insufficient; prefer same row / same `feature_version`.

## Decision 2: Extend `merge_core_payload` pattern with `merge_useful_payload`

**Decision:** Add `merge_useful_payload(payload, *, status, fields, field_status)` beside `merge_core_payload` in `trade_features.py`. `fully_enriched` rematerialize MUST call Core then Useful in one writer pass (clarification Q4).

**Rationale:** Existing Core merge is the proven fingerprint/order-as-of path. Same-pass rewrite avoids Core-ready / Useful-stale windows that would break FR-010 and dual-listed honesty.

**Alternatives considered:**
- Deferred Useful-only job after Core rematerialize — rejected by clarify Q4.
- Inline Useful fields into Core merge dict — rejected by Decision 1.

## Decision 3: Staged producer waves (tape first)

**Decision:** Implement and fixture-validate in this order after the coverage matrix exists:

1. Tape / clocks / simple market counts (`hour_et`, `weekday`, `off_hours`, `secs_since_market_open`, `trades_10m` / `trades_1h`, `unique_traders_24h`, related Data.md Useful tape/clock rows).
2. Lifetime / hydrate Useful rows that are not already Core-owned.
3. Wash-trading exclusions and λ-family (persist when inputs exist; gate analysis readiness — Decision 4).
4. Cross-wallet / funding-cluster Useful (fail-closed without exact funding / identity).

**Rationale:** Clarification Q2; tape/clock fields are cheap, local, and unblock matrix “ready” cells without Alchemy/RPC. Matches soak21 capacity reality: do not pile Useful hydrate onto insert-critical path.

**Alternatives considered:**
- Big-bang all Useful producers — rejected; violates staged FR-006 and capacity lessons from S-023.
- Wash/λ before clocks — rejected; higher dependency risk, lower early coverage proof.

## Decision 4: Persist wash / λ early; gate readiness only

**Decision:** When inputs exist, write wash-ex and λ-related Useful fields into `payload["useful"].fields` / `field_status` with honest provenance. Analysis-facing **readiness** for those fields remains `gated_wash`, `gated_lambda`, or stricter until exclusions/inputs are complete (FR-007, clarification Q3). Do **not** promote wash stats into Core.

**Rationale:** Separates “we computed what we could” from “safe to use in Priority=Useful analysis claims.” Aligns with G-050 remaining open for Core wash promotion and with constitution II (no fake ready).

**Alternatives considered:**
- Omit fields until fully ungated — rejected; loses research visibility and contradicts clarify Q3.
- Mark `ready` whenever a number exists — rejected; dishonest under incomplete wash-ex.

## Decision 5: Native grain first for market / trade facts

**Decision:** Matrix rows whose Data.md home is already `trades`, `markets`, or another owned grain list that grain as storage owner. Do **not** require a Useful-payload mirror for those facts in the first implement wave (clarification Q5). Optional denormalized copies only when a later task proves repeat query cost or join pain.

**Rationale:** Avoids duplicate truth and payload bloat. Useful payload focuses on derived / join-shaped / status-bearing fields that are not already first-class columns.

**Alternatives considered:**
- Mirror every Useful Data.md row into payload — rejected; duplicate sources of truth.
- Skip native grains from the matrix — rejected; FR-001 exact cover requires every Useful row to appear once.

## Decision 6: Reuse Core signed-flow / fingerprint / order-as-of machinery

**Decision:** Useful snapshots share the existing `trade_features` row identity, `feature_version`, fingerprint match-once, and order-as-of semantics. Useful producers consume the same enrichment context Core uses where inputs overlap (hydrate, funding, identity). No parallel fingerprint scheme.

**Rationale:** FR-002 / FR-003; 010 already proved the grain. Divergent versioning would break rematerialize and audit joins.

**Alternatives considered:**
- Independent Useful feature_version — rejected; splits archive continuity.
- Redis-only Useful cache — rejected; not durable research storage.

## Decision 7: Readiness vocabulary (Useful-specific)

**Decision:** Analysis-facing Useful readiness uses an explicit enum documented in `contracts/useful-readiness.md`:

| Value | Meaning |
| --- | --- |
| `ready` | Safe for Priority=Useful analysis claims |
| `gated_wash` | Waiting on wash-trading exclusions |
| `gated_lambda` | Waiting on λ inputs / series completeness |
| `gated_funding_cluster` | Waiting on exact funding / cluster inputs |
| `gated_hydrate` | Waiting on lifetime/hydrate completeness |
| `gated_identity` | Waiting on identity linkage required by the field |
| `not_ready` | Inputs missing for non-gate reasons (error, unknown) |
| `dual_listed_core` | Field’s analysis-facing owner is Core; Useful does not claim separate readiness |

Per-field `field_status` remains honest (`ok`, `missing`, `deferred`, `error`, …) and is **not** the same as analysis readiness.

**Rationale:** FR-004 / FR-005; mirrors Core’s fail-closed posture without reusing Core’s exact enum (Core must stay owned by 010).

## Decision 8: Capacity and non-blocking insert

**Decision:** Useful producers run on the existing async enrichment / rematerialize path. No synchronous Useful work on the trades-insert hot path. Prefer local DB/tape inputs for wave 1; defer RPC-heavy Useful until hydrate/funding arms already run for Core (reuse results — do not double-fetch).

**Rationale:** FR-012; soak21 S-023 lessons; constitution IV.

**Alternatives considered:**
- New Useful-only poller with its own concurrency — deferred; unnecessary until matrix proves Core path cannot host Useful waves.

## Decision 9: Gap and roadmap ownership

**Decision:** This slice owns **G-053** through converge. It does **not** close G-052 (Core remaining) or publish G-050 KPI. Roadmap B.2 remains the product home; 011 is the Spec Kit vehicle.

**Rationale:** Spec FR-014 / out-of-scope; gap-register already names 011 for G-053.

## Decision 10: Verification profile

**Decision:** Static + targeted `test_useful_*` on every Useful PR; disposable Postgres spot-check for wash / match-once / live-input Useful aggregates before claiming G-053 Closed (FR-014). Featuring-audit dry-run may persist Useful when archive+featuring on; no Discord/Telegram.

**Rationale:** Constitution III; AGENTS.md dry-run rules; 010’s fixture-first + narrow live spot-check pattern.

## Open implementation notes (not NEEDS CLARIFICATION)

- Exact Data.md Useful row inventory is enumerated in `contracts/useful-coverage-matrix.md` during US1 (tasks); research locks **process**, not the full cell list.
- If matrix proves a new Postgres column is required, prefer Alembic + native grain over payload-only when the fact is query-critical (Decision 5).
- Complexipy: split Useful modules by family (`useful_clocks`, `useful_market_counts`, wash/λ, cross-wallet) so no function exceeds cognitive complexity 5.
