<!--
Sync Impact Report
- Version change: 2.0.0 -> 2.1.0
- Bump rationale: MINOR — codifies three standing owner-approved engineering constraints
  (PIT-DEC-013) without removing or incompatibly redefining existing principles or governance.
- Modified sections:
  - Product and Operational Boundaries: codified that the command-line interface is built on
    absl-py (PIT-DEC-004, PIT-DEC-006, PIT-DEC-007).
  - Development Workflow and Quality Gates: added rule 10 prohibiting bespoke ratchet or checker
    scripts in favor of standard tool configuration set at the target value or review backed by
    mutation testing (PIT-DEC-003, PIT-DEC-015); added rule 11 codifying the issue #240 test
    standard (arrange-act-assert, one assertion per test case, property-based tests where an
    invariant fits, mutation testing, and never weakening or deleting tests to make a change
    pass). Rules 1-9 remain unchanged.
- Added sections: none
- Removed sections: none
- Historical proposal reconciled: specs/audit/constitution-amendment-proposal.md verified as the
  already-applied v1.0.1 Spec Kit artifact-ownership amendment (commit 9942e84); all five items
  remain intact.
- Checked templates under .specify/templates/ (none made stale by v2.1.0; left unchanged):
  - .specify/templates/checklist-template.md (no stale statements)
  - .specify/templates/constitution-template.md (no stale statements)
  - .specify/templates/plan-template.md (no stale statements; reads constitution dynamically)
  - .specify/templates/spec-template.md (no stale statements)
  - .specify/templates/tasks-template.md (no stale statements)
- Checked agent guidance files:
  - AGENTS.md: updated to reflect the v2.1.0 absl-py CLI requirement, prohibition on bespoke
    ratchet/checker scripts, and issue #240 test standard.
  - specs/002-reproducible-runtime/contracts/agent-guidance.md: checked, no stale statements.
- Migration and compatibility notes:
  - Runtime migration of the CLI from argparse to absl-py proceeds through Feature 005
    (specs/005-readme-promised-cli, draft PR #262) under owner-approved Principle V migration
    notes (PIT-DEC-006, PIT-DEC-007); this amendment changes no runtime code.
  - Existing repository scripts such as scripts/mutation_gate.py are governed by PIT-DEC-003 and
    PIT-DEC-015 (replace with standard tool configuration and delete if supported; otherwise leave
    untouched without extending).
  - Issue #240 test-standard retrofit proceeds per module without weakening or deleting tests.
- Follow-up TODOs: none
-->
# Polymarket Insider Tracker Constitution

## Core Principles

### I. Research and Monitoring Only
The project MUST remain a read-only research and monitoring system. It MUST NOT place, simulate as
real, recommend, or automate trades. Detection output MUST be described as evidence for further
investigation, never proof of illegal conduct or financial advice. The legal and financial
disclaimers in public documentation MUST remain visible unless an approved specification changes
the product boundary. This protects users from mistaking probabilistic signals for established
facts or execution advice.

### II. Truthful, Source-Grounded Contracts
Every public capability, setup instruction, default, threshold, configuration field, and data-source
claim MUST match executable behavior. External integration decisions MUST be grounded in the current
official provider documentation and confirmed with a bounded live-safe smoke test when practical.
Library-only or experimental code MUST NOT be presented as wired production behavior. When an
external service withdraws a capability, the product contract MUST be revised explicitly rather
than relying on an undocumented or obsolete interface.

### III. End-to-End Evidence Over Isolated Coverage
Unit-test count and line coverage are insufficient completion evidence. Every change to the monitoring
path MUST preserve or add deterministic coverage of the applicable flow: ingest a trade, enrich or
profile it, detect and score signals, persist the assessment, and dispatch or safely suppress an
alert. Failure, retry, deduplication, restart, and degraded-dependency behavior MUST be tested at the
level where the contract is observable. The documented clean-checkout quick start and a bounded
live-safe external integration smoke test MUST pass before a release or convergence claim.

### IV. Safe Effects and Durable Research Records
Development, CI, and smoke verification MUST use fakes or dry-run behavior and MUST NOT send a real
Discord or Telegram alert without explicit authorization. Dry runs MUST have no delivery side
effects and MUST NOT poison later real-delivery deduplication state. Signal-bearing risk assessments
are durable research records: their persisted inputs, scores, thresholds, and disposition MUST be
sufficient to explain or replay an evaluation. Persistence failures MUST be observable while never
blocking an otherwise authorized alert attempt.

### V. Compatibility, Reproducibility, and Reviewability
Public Python APIs, CLI flags, environment variables, storage schema, and documented workflows MUST
remain compatible unless an approved specification authorizes a break and supplies a migration path.
Supported Python versions MUST agree across project metadata, the lockfile, CI, and documentation.
All required lint, format, type-check, migration, and test gates MUST be blocking and green, unless
Patrick approves a time-bounded documented exception. Changes MUST be delivered as bounded Spec Kit
slices and reviewable commits; unrelated refactors are out of scope.

## Product and Operational Boundaries

- The supported product is a Python monitoring pipeline using public Polymarket data, Polygon
  profiling, Redis, PostgreSQL, heuristic or explicitly validated statistical detection, persisted
  assessments, health reporting, and optional Discord or Telegram delivery.
- Trading execution, a web UI, monetization, and unrelated product expansion are prohibited without
  a separately approved specification.
- A roadmap, changelog note, dormant module, or test suite does not by itself make a capability part
  of the implemented product contract. Backtesting or calibration work requires its own approved
  bounded specification; stored assessments may support that future work without implying it exists.
- External integrations MUST be rate-bounded, recover from transient failure where practical, expose
  stale or degraded state, and avoid logging secrets or full credential-bearing URLs.
- Database migrations MUST include a downgrade path and MUST be exercised against the supported
  database driver before release.
- The command-line interface MUST be built on `absl-py` (`PIT-DEC-004`, `PIT-DEC-006`,
  `PIT-DEC-007`). Migration from the pre-existing `argparse` implementation proceeds through
  Feature 005 under the owner-approved Principle V compatibility and migration notes.

## Development Workflow and Quality Gates

1. Brownfield work MUST start from a clean, current upstream baseline and an explicit gap register
   that traces each material promise to code, tests, live evidence, an approved slice, or a documented
   deferral with owner and rationale.
2. Each material slice MUST follow the applicable Spec Kit sequence: specify, clarify, plan,
   reviewer-owned domain requirements-quality checklists, tasks, analyze, human validation,
   implement, and converge. The built-in `checklists/requirements.md` remains the author-owned
   spec-quality checklist.
3. Specifications own what and why; plans own implementation details. Assumptions affecting product
   scope, security, data semantics, compatibility, or user experience MUST be reviewed by Patrick
   before implementation.
4. Agents MUST leave newly generated reviewer-owned domain checklist items unchecked. Only Patrick
   or a human reviewer he designates may mark those requirements-quality criteria satisfied.
5. Bug fixes and behavior changes MUST begin with a failing regression test when practical. If that
   is infeasible, the plan MUST record why and define equivalent reproducible evidence.
6. Implementation MUST proceed in dependency-ordered, independently reviewable slices. Tests and
   documentation MUST change with the behavior they verify.
7. Before every per-slice Spec Kit command, the intended feature directory MUST be activated
   explicitly. Ignored local pointer state MUST NOT select a slice implicitly on a multi-feature
   branch or fresh clone.
8. Every slice MUST update its owned gap-register entries and record any approved deferral before
   convergence.
9. A pull request may be prepared only after required checks and convergence pass. Verify remote required
   checks at the exact head; do not bypass branch protection. Once independent review
   and required checks pass, merge changes within the authorized task without requesting
   separate human merge approval. After merging, verify the resulting commit/tree and
   main CI before reporting completion.
10. Bespoke ratchet or checker scripts are prohibited (`PIT-DEC-003`, `PIT-DEC-015`). Standards
    MUST be enforced by a standard tool's own configuration set at the target value rather than by
    scripts that count, baseline, compare against a stored threshold, or police another check.
    Where no standard tool can enforce a standard, it MUST be enforced by review backed by
    mutation testing. Existing repository scripts MUST NOT be extended with new bespoke ratchet
    logic and MUST be replaced by standard tool configuration or removed where the pinned tool
    supports the requirement.
11. Tests MUST follow the test standard tracked in issue `#240`: structure each test with
    arrange-act-assert, make one assertion per test case, write property-based tests where an
    invariant fits, and verify effectiveness with mutation testing. Existing tests MUST NEVER be
    weakened or deleted to make a change pass.

## Governance

This constitution governs specifications, plans, tasks, implementation, reviews, and release claims.
An amendment requires a documented rationale, Patrick's approval, an update to affected Spec Kit
artifacts, and a migration or compatibility note when behavior changes. Versions follow semantic
versioning: MAJOR for incompatible governance changes, MINOR for new or materially expanded
principles, and PATCH for non-semantic clarification. Every specification, pull request, and
convergence review MUST record compliance or an explicit approved exception. Unapproved exceptions
are defects and block completion.

**Version**: 2.1.0 | **Ratified**: 2026-09-06 | **Last Amended**: 2026-12-14
