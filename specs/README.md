# Spec Kit Feature Workspace

This directory holds the Spec Kit feature slices, cross-slice story matrix, and audit records for
`polymarket-insider-tracker`.

## Authoritative Product and Governance Records

- [Constitution](../.specify/memory/constitution.md) — project principles, operational boundaries, and quality gates.
- [Requirement Register](../docs/requirements/REGISTER.md) — single reconciled register of atomic functional and non-functional requirements (`PIT-FR-*` / `PIT-NFR-*`).
- [Product Requirements Document (PRD)](../docs/product/PRD.md) — product purpose, capabilities, CLI summary, operating requirements, known gaps, and roadmap.
- [Decision Register](../docs/decisions/README.md) — recorded owner product, compatibility, and governance decisions (`PIT-DEC-*`).
- [Gap Register](audit/gap-register.md) — brownfield gap inventory and slice ownership.
- [Story Matrix](story-matrix.json) — cross-slice user stories and executable acceptance clauses; see [the story gate](../docs/testing/story-matrix.md).

## Branch and Pull-Request Discipline

Earlier brownfield slices (`001`–`004`) originated on a shared adoption branch
(`codex/spec-kit-brownfield-adoption`), and GitHub Spec Kit v1.0.4 decouples each feature directory
from the Git branch.

Current work follows fork-based branch and pull-request discipline:

- Changes are authored on dedicated bot-authored branches pushed to a fork remote and opened as
  draft pull requests against `main` on the upstream repository.
- Before merge, each pull request is reviewed by a different model than the author alongside
  required automated verification gates.
- Merge into `main` happens on the owner side after review and required checks pass, as required by
  [constitution workflow rule 9](../.specify/memory/constitution.md#development-workflow-and-quality-gates)
  (lines 125–129);
  the bot implementer never approves or merges pull requests.

## Activate One Slice Explicitly

Because `.specify/feature.json` is ignored local pointer state and can select the wrong feature
after another command runs, set the intended directory explicitly before every per-feature Spec Kit
command:

```bash
SPECIFY_FEATURE_NO_PERSIST=1 SPECIFY_FEATURE_DIRECTORY=specs/002-reproducible-runtime <speckit command>
```

Replace the directory value for the active slice. The no-persist setting prevents feature selection
from updating the local pointer. Never rely on the ignored pointer when reviewing or
executing a different feature, and never run two feature-writing commands concurrently in the same
checkout.

## Feature Slices

Numeric prefixes record specification creation order, not execution or dependency order.

| Order | Slice | Current State |
|---|---|---|
| 1 | [`002-reproducible-runtime`](002-reproducible-runtime/spec.md) | Implemented and merged on `main` (foundation PR `#111`, followed by quality and governance PRs `#115`–`#118`, `#135`, `#139`, `#174`, `#257`; owned gaps `G-007`–`G-012`, `G-013a`, `G-034` closed in [`audit/gap-register.md`](audit/gap-register.md)). Five follow-up delivery items in [`tasks.md`](002-reproducible-runtime/tasks.md) (`AG006`–`AG007`, `CX004`–`CX006`) remain unticked even though PRs `#118` and `#135` merged; 39 reviewer-owned checklist items remain unchecked. |
| 2 | [`001-supported-trade-ingestion`](001-supported-trade-ingestion/spec.md) | Implemented and merged on `main` (initial trade polling PR `#121`, migrated to Data API v2 default in PRs `#144`, `#152`, `#156`, CLOB API key cleanup `#205`; [`tasks.md`](001-supported-trade-ingestion/tasks.md) 28/28 checked). Custom-URL v2 alignment (`PIT-FR-006`, `PIT-FR-067`) and v1-to-v2 documentation updates remain open in [`docs/requirements/REGISTER.md`](../docs/requirements/REGISTER.md), historical `001` entries in [`audit/gap-register.md`](audit/gap-register.md) still carry pre-merge text, and 39 reviewer-owned checklist items remain unchecked. |
| 3 | [`003-safe-observable-operation`](003-safe-observable-operation/spec.md) | Implemented and merged on `main` (PR `#122`, with `AGENTS.md` G-018 reconciliation in PR `#124`; [`tasks.md`](003-safe-observable-operation/tasks.md) 25/25 checked; owned gaps `G-014`–`G-021`, `G-030a`, `G-033` closed in [`audit/gap-register.md`](audit/gap-register.md)). 21 reviewer-owned checklist items remain unchecked. |
| 4 | [`004-truthful-detection-contract`](004-truthful-detection-contract/spec.md) | Pre-T027 implementation merged on `main` (`004.1` assessment envelope, size-only scoring, `0.80` default threshold with `0.450` ceiling disclosure across PRs `#187`, `#191`, `#198`, `#204`, `#239`, `#241`). Incomplete or gated items: effective alert-threshold display on alert surfaces (`T019a` / `PIT-FR-039`, open PR `#244` / `#247`), wallet-subject qualification gate `T027` Part B (run 1 failed Q1 in PR `#236`; amendment PR `#237` / `#248` awaits owner decision, keeping two-group wallet scoring `PIT-FR-025`/`PIT-FR-101` deferred and `T015b`/`T019b` gated). T018 live Gamma schema qualification is recorded in its [receipt](004-truthful-detection-contract/evidence/t018-gamma-schema-receipt.md), and T020 has existing service CI evidence in [tasks.md](004-truthful-detection-contract/tasks.md). 23 reviewer-owned checklist items remain unchecked. |
| 5 | [`005-readme-promised-cli`](005-readme-promised-cli/spec.md) | Specification (PR `#260`) and owner clarifications (PR `#261`) merged on `main`; implementation plan in draft pull request `#262`. No `tasks.md` or reviewer-owned domain checklist has been generated yet. |
| 6 | [`006-new-account-group-signal`](006-new-account-group-signal/spec.md) | Draft specification for owner review (issue `#460`). Research only, with no scoring change. Its definitions and numbers are proposed for pre-registration in pull request `#475`. No plan, `tasks.md` or reviewer-owned domain checklist exists. |

## Checklist Ownership

- `checklists/requirements.md` is the built-in author-owned specification-quality checklist created by
  `$speckit-specify` and maintained by `$speckit-clarify`.
- Other `checklists/<domain>.md` files are reviewer-owned requirements-quality checklists generated
  later by `$speckit-checklist` from the approved review focus.
- Agents leave new reviewer-owned checklist items unchecked. The repository owner (Patrick) or a
  human reviewer he designates owns the `[x]` decision. Checked items mean the written requirements
  passed review, not that code is complete.

## Reviewer-Owned Checklist Status (`specs/001`–`specs/004`)

Across slices `001` through `004`, **122** human-owned reviewer checklist items are unchecked (`0`
checked). The repository owner owns these checklists, all 122 items remain unchecked awaiting his
review, and no claim is made that any item has been reviewed or satisfied.

| Slice | Reviewer Checklist File | Unchecked | Checked |
|---|---|---:|---:|
| `001-supported-trade-ingestion` | [`checklists/ingestion.md`](001-supported-trade-ingestion/checklists/ingestion.md) | 39 | 0 |
| `002-reproducible-runtime` | [`checklists/agent-guidance.md`](002-reproducible-runtime/checklists/agent-guidance.md) | 4 | 0 |
| `002-reproducible-runtime` | [`checklists/runtime.md`](002-reproducible-runtime/checklists/runtime.md) | 35 | 0 |
| `003-safe-observable-operation` | [`checklists/operational.md`](003-safe-observable-operation/checklists/operational.md) | 21 | 0 |
| `004-truthful-detection-contract` | [`checklists/domain-requirements.md`](004-truthful-detection-contract/checklists/domain-requirements.md) | 23 | 0 |
| **Total (`001`–`004`)** | **5 reviewer-owned files** | **122** | **0** |

(`002-reproducible-runtime` totals **39** unchecked items across its two reviewer checklists.
`005-readme-promised-cli` currently has only the author-owned
[`checklists/requirements.md`](005-readme-promised-cli/checklists/requirements.md) and no
reviewer-owned domain checklist yet.)

## Required Per-Slice Order

Use individual skills in this order:

1. specify
2. clarify
3. plan
4. reviewer-owned domain checklist
5. tasks
6. analyze
7. human validation
8. implement
9. converge

Do not use the bundled legacy workflow as a shortcut because it omits required intermediate gates.
Each slice must update its owned entries in [`audit/gap-register.md`](audit/gap-register.md) before
convergence.
