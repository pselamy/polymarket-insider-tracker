# Contract: Core Analysis Readiness

**Feature**: `010-featured-core-features`  
**Owns**: FR-005, FR-006, FR-008, FR-009, FR-010, FR-016, SC-003–SC-006, SC-009

## Gates

| Gate | Pass when | Fail closed when |
| --- | --- | --- |
| Match-once Core aggregate (strong) | Locked strong fingerprint rematerialize; observations sharing strong material counted once | Observation double-count of shared strong logs |
| Match-once Core aggregate (weak-only) | Explicitly labeled `sensitivity_only` (or equivalent) stratum under locked `fingerprint_version` | Weak-only keys presented as primary Core-ready without sensitivity label (FR-006) |
| Order-dependent Core | Declared `order_as_of_contract`; no silent mix in one primary study | Reading stale `live_as_of` strength after locators without `fully_enriched` |
| Wallet/funding Core | Honesty evidence receipt (007 A-013/A-014 or 010 equivalent) + stratification statuses present | Missing honesty receipt; unlabeled lifetime↔archive hybrid |
| λ / signed-imbalance overweight | Published signed-flow disagreement KPI per 007/G-050 | Agree-only wallet-side sample alone; mint/merge absence used as excuse to skip |

## Evidence

- **Fixtures:** required for every non-gated Core producer.  
- **Disposable spot-check:** required for fingerprint-dedupe match-once and new live enrichment producers; scratch DB + safety latch; not a full Core-field cohort audit.  
- **Burn-in DB:** never used as scratch.

## Convention signed inputs

Market-tape signed inputs that are not “overweight λ” still MUST use API `side` on the fingerprint-deduped convention canonical leg. Arrival-order-as-aggressor is rejected.

## Wallet/funding honesty acceptance (equivalent path)

Wallet/funding Core readiness stays **`gated_wallet_funding`** until honesty evidence lands. Accepted evidence:

1. **007 disposable audits A-013 / A-014** (hydrate dualism + funding exactness) with receipts under `specs/007-featured-enrichment/evidence/`, **or**
2. **010 equivalent**: fixtures + disposable spot-check proving (a) `wallet_hydrate_status` / funding status stratification on every primary cohort and (b) no silent lifetime↔archive hybrid.

Draft producers MAY emit candidate values with status `draft`. They MUST NOT flip matrix readiness to `ready` or return `wallet_funding_dualism_ready(...).ready is True` without the honesty receipt hook above. Missing A-013/A-014 is not an excuse to invent Core-ready funding fields.

### 010-equivalent tooling (in progress)

- Fixtures: `tests/ingestor/test_wallet_funding_honesty.py`, hydrate walk fakes, Transfer result mapping.
- Disposable latch: `scripts/core_wallet_funding_honesty_spotcheck.py` (dry-run + live; rejects stub payload + success status; joins latest dimension rows).
- Workers + `requeue_wallet_funding_honesty.py --process-limit` wire Data API hydrate + Transfer funding runners; stub `pending` is upgradeable.
- Scratch evidence: [`../evidence/wallet-funding-honesty-20261204T050327Z.json`](../evidence/wallet-funding-honesty-20261204T050327Z.json) — V4 freeze honesty (N=500 / 0). Rematerialize **R** [`../evidence/core-field-recompute-20261204T050450Z.json`](../evidence/core-field-recompute-20261204T050450Z.json) under `b.v8` (500/0) after exact market cluster + `funded_by_prior_winner` producers. Genesis Transfer + exact-only fanout/cluster/prior-winner; inexact/high-fanout/missing funder skill stays null. `funding_route` + Dune creation deferred this round. Matrix stays `gated_wallet_funding`.
