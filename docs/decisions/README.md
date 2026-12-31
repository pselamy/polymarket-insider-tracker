# Polymarket Insider Tracker — Decision Register

> Note: GitHub `decision`-labelled issues for the December 2026 entries below are created when the issue tracker is next updated.

Product and scope decisions for `pselamy/polymarket-insider-tracker`. Every decision gets an entry here and a `decision`-labelled GitHub issue on the day it is made so scope never has to be re-decided.

## PIT-DEC-001 — Revive public tracker, distil to core features, requirements first

- **Status:** Confirmed by Patrick (`chat 2026-12-03 18:06 ET` / `23:09Z`); Step 1 requirements inventory completed by #252 and #265; issue #251 closed
- **Decision:** Resume work on `pselamy/polymarket-insider-tracker` and distil the repository to its most important features supporting `detect-informed-money`, starting with cited canonical functional and non-functional requirements before making any code changes or cuts. Keep the repository slim, public, MIT-licensed, and free of any BFF layer.
- **Reason:** Restores focus and outside-user usefulness around core informed-money detection without re-introducing monorepo bloat or unreviewed feature removals.
- **Boundary:** Requirements inventory and decision hygiene only until Patrick reviews the core-vs-cut requirements list; no feature cuts, refactors, or pushes to implementation code yet.
- **Deferred:** Actual feature removals, deprecations, and code cleanup beyond canonical requirements extraction.
- **Revisit trigger:** Patrick reviews the canonical FR/NFR inventory (`core` vs `cut` table with external-user issue citations) and approves the cut/keep plan.
- **Source:** Patrick (`chat 2026-12-03 18:06 ET` / `CLAUDE 23:09Z`); tracked in [#251](https://github.com/pselamy/polymarket-insider-tracker/issues/251).

## PIT-DEC-002 — Enumerate README promises and exposed API first, then cut dead code

- **Status:** Confirmed by owner (2026-12-09); inventory delivered in [PR #253](https://github.com/pselamy/polymarket-insider-tracker/pull/253), dead-code cuts C1–C3 merged in [PR #255](https://github.com/pselamy/polymarket-insider-tracker/pull/255), and single reconciled register merged in [PR #263](https://github.com/pselamy/polymarket-insider-tracker/pull/263)
- **Decision:** Before cutting code, inventory every promise `README.md` makes and every API already exposed so functional and non-functional requirements are enumerated first; then cut the dead-code items confirmed outside every promise and exposed API. Owner words: `"I think it's important to cut the dead code items, but I think it's also important to understand what the README says we're going to deliver. I think understanding that and understanding the API that we've already exposed, in order to enumerate functional and non-functional requirements, is the very first step that needs to be taken on the Polymarket repo."` Supersedes `PIT-FR-027` (experimental sniper module) and `PIT-FR-050` (obsolete WebSocket handler) upon deletion in [PR #255](https://github.com/pselamy/polymarket-insider-tracker/pull/255), while preserving deprecated `POLYMARKET_API_KEY` (`PIT-FR-051`, `PIT-FR-052`).
- **Reason:** Prevents deleting live documented behavior or exposed surfaces by grounding every cut in a verified inventory of README promises and public APIs.
- **Boundary:** Applies to dead-code cleanup and requirements enumeration for `pselamy/polymarket-insider-tracker`; only items confirmed outside every README promise and exposed API are eligible for dead-code removal.
- **Deferred:** Removal of the deprecated `POLYMARKET_API_KEY` shim (`PIT-FR-052`) and disposition of additional unreachable code identified during the audit (tracked in `PIT-DEC-014` and under Open decisions).
- **Revisit trigger:** Any newly discovered dead-code candidate outside the completed inventory, or a future deprecation-window closure for `POLYMARKET_API_KEY`.
- **Source:** Owner, in conversation with the supervising session (decision log entry of 2026-12-09); tracked in [#251](https://github.com/pselamy/polymarket-insider-tracker/issues/251), delivered across [PR #253](https://github.com/pselamy/polymarket-insider-tracker/pull/253), [PR #255](https://github.com/pselamy/polymarket-insider-tracker/pull/255), and [PR #263](https://github.com/pselamy/polymarket-insider-tracker/pull/263).

## PIT-DEC-003 — No bespoke ratchet or checker scripts; enforce standards via standard tool configuration

- **Status:** Confirmed by owner (2026-12-13); standing rule applicable to this repository and scheduled for codification in `.specify/memory/constitution.md` (`PIT-DEC-013`)
- **Decision:** Prohibit bespoke ratchet or checker scripts. Standards must be enforced by an off-the-shelf tool's own rules and configuration set at the target value (fixing existing violations rather than baselining them in a script). Do not add scripts whose job is to count, compare against a stored number or base commit, or police another check; inventory and replace existing ratchet/checker scripts with standard tool configuration or delete them. Where no standard tool can enforce a standard (such as arrange-act-assert test structure), enforce it through review backed by mutation testing. Owner words: `"I don't like creating scripts to serve as ratchets. I think they're an anti-pattern, and before you know it, 25% of your repository ends up being composed of these scripts, and they become tautological in nature."` Reinforces `PIT-NFR-014`, `PIT-NFR-043`, and `PIT-NFR-044` and governs mutation-gate handling (`PIT-DEC-015`).
- **Reason:** Prevents repository bloat from self-referential policing scripts and keeps enforcement inside standard, well-understood tools and mutation testing.
- **Boundary:** Fleet-wide standing engineering rule applied to `pselamy/polymarket-insider-tracker` across `scripts/`, `quality/`, and CI workflows; planted-violation fixtures remain allowed only where a standard tool's own test mechanism runs them.
- **Deferred:** Replacement or retirement of existing repository scripts (`scripts/mutation_gate.py` is governed by `PIT-DEC-015`; obsolete custom secret-scanner scripts in [PR #137](https://github.com/pselamy/polymarket-insider-tracker/pull/137) are governed by `PIT-DEC-010` and `PIT-DEC-011`).
- **Revisit trigger:** Only if the owner explicitly authorizes a narrow exception where no off-the-shelf tool configuration or mutation check can cover a critical invariant.
- **Source:** Owner, in conversation with the supervising session (decision log entry of 2026-12-13); governs [#240](https://github.com/pselamy/polymarket-insider-tracker/issues/240), [PR #137](https://github.com/pselamy/polymarket-insider-tracker/pull/137), and `PIT-DEC-013`/`PIT-DEC-015`.

## PIT-DEC-004 — Requirements-then-PRD-then-CLI-design process, `absl-py`, and Spec Kit cheat-sheet north star

- **Status:** Confirmed by owner (2026-12-13); requirements register merged in [PR #263](https://github.com/pselamy/polymarket-insider-tracker/pull/263), PRD merged in [PR #264](https://github.com/pselamy/polymarket-insider-tracker/pull/264) (`e317f18`), CLI design in draft [PR #262](https://github.com/pselamy/polymarket-insider-tracker/pull/262)
- **Decision:** Follow a strict documentation sequence before CLI implementation: enumerate and cite every functional and non-functional requirement, then author a PRD, then produce a design document that specifies every detail of the command-line interface unambiguously. Owner words: `"Before we do anything, we need to make sure we enumerate and cite every last functional and non-functional requirement. Then we can have a PRD, and then we'll have a design document. In the design document, I need to understand, in great detail and with no ambiguity, what every single piece of the CLI interface looks like."` Adopt `absl-py` for the command line (`PIT-FR-126`), use Spec Kit with the [GitHub Spec Kit cheat sheet](https://github.com/github/spec-kit/blob/main/docs/cheat-sheet.md) as the north star (owner words: `"not spec of specs"`), and retain `"the best in CI checks (the ones that work anyway)"`.
- **Reason:** Ensures product promises, CLI behavior, and tool choices are fully specified and agreed before implementation begins, while keeping Spec Kit usage aligned with upstream practice rather than custom meta-specifications.
- **Boundary:** Applies to `pselamy/polymarket-insider-tracker`; CLI implementation remains gated on the requirements register, PRD, and unambiguous CLI design document.
- **Deferred:** Runtime migration of `src/polymarket_insider_tracker/__main__.py` from `argparse` to `absl-py` (`PIT-FR-126`) and verification of `absl-py` across CPython 3.11–3.13 (tracked in draft [PR #262](https://github.com/pselamy/polymarket-insider-tracker/pull/262)).
- **Revisit trigger:** If `absl-py` proves incompatible with a required CPython 3.11–3.13 runtime or CLI compatibility contract during design verification, or if the owner changes the Spec Kit workflow.
- **Source:** Owner, in conversation with the supervising session (decision log entry of 2026-12-13); tracked in [PR #260](https://github.com/pselamy/polymarket-insider-tracker/pull/260), [PR #261](https://github.com/pselamy/polymarket-insider-tracker/pull/261), draft [PR #262](https://github.com/pselamy/polymarket-insider-tracker/pull/262), [PR #263](https://github.com/pselamy/polymarket-insider-tracker/pull/263), and [PR #264](https://github.com/pselamy/polymarket-insider-tracker/pull/264).

## PIT-DEC-005 — The command line is a product delivering README-promised capabilities

- **Status:** Confirmed by owner (2026-12-13); recorded in `specs/005-readme-promised-cli/spec.md` ([PR #260](https://github.com/pselamy/polymarket-insider-tracker/pull/260))
- **Decision:** Treat the command-line interface as a supported public product client measured directly against the labeled capabilities promised in `README.md`, not merely an internal launcher. Owner words: `"launcher or product? it's a cli. it should do what we promised in the readme. lots of people are starring our project for some reason. that's why we need to deliver on the labeled capabilities."` Drives Feature 005 CLI and documentation alignment (`PIT-FR-040`, `PIT-FR-042`, `PIT-FR-129`, `PIT-FR-130`, `PIT-NFR-023`).
- **Reason:** External users discover and evaluate the repository through `README.md`; every labeled capability must work as advertised or be truthfully disclosed.
- **Boundary:** Covers the public CLI surface and `README.md` promises within the read-only research scope of `pselamy/polymarket-insider-tracker`; does not authorize trading execution, a web UI, or a BFF layer.
- **Deferred:** Package/container distribution beyond checkout-only v1 (`PIT-DEC-009`) and backtesting/calibration workflows (`PIT-FR-028`, `PIT-FR-155`).
- **Revisit trigger:** A future owner decision to change product positioning, add a non-CLI client, or narrow the README capability contract.
- **Source:** Owner, in conversation with the supervising session (decision log entry of 2026-12-13); tracked in [PR #260](https://github.com/pselamy/polymarket-insider-tracker/pull/260) and [PR #264](https://github.com/pselamy/polymarket-insider-tracker/pull/264).

## PIT-DEC-006 — Feature 005 clarifications: default `0.80` threshold, verified headline, flat CLI command, v2 custom URLs

- **Status:** Confirmed by owner by adopting recommendations (2026-12-13); clarified in `specs/005-readme-promised-cli/spec.md` ([PR #261](https://github.com/pselamy/polymarket-insider-tracker/pull/261))
- **Decision:** Decided by adopting four recommended answers to the Feature 005 clarification questions (owner words: `"You should talk to Gemini Neon to figure out what reasonable responses to each of your four questions are, and I'll go with whatever it recommends."`):
  1. **Alert threshold (`PIT-FR-030`, `PIT-FR-107`, `PIT-FR-109`):** Keep default `DETECTOR_ALERT_THRESHOLD=0.80` and the unreachable-default-path disclosure (slice 004 `D2 = R0` stands); the newcomer walkthrough shows the default disclosure plus a dry run with `DETECTOR_ALERT_THRESHOLD=0.40`.
  2. **README headline (`PIT-FR-001`, `PIT-FR-065`):** Reword the `README.md` headline to `"Monitor public Polymarket trades for size anomalies, niche-market context, and wallet observations."` and limit package and CLI short descriptions to verified capabilities.
  3. **CLI shape (`PIT-FR-040`, `PIT-FR-126`, `PIT-FR-127`, `PIT-FR-128`):** Ship one flat installed command `polymarket-insider-tracker` under `absl-py` sharing the exact entry point of `python -m polymarket_insider_tracker`, preserving the five current hyphenated flags (`--version`, `--config-check`, `--log-level`, `--dry-run`, `--health-port`); keep `scripts/runtime_services.py`, `scripts/trades_smoke.py`, and `scripts/verify.py` as standalone repository scripts with no sub-commands.
  4. **Custom `POLYMARKET_TRADES_URL` (`PIT-FR-005`, `PIT-FR-006`, `PIT-FR-067`):** Change the code so every accepted custom HTTP(S) trades URL uses the Data API v2 `{data, pagination}` envelope (failing closed with `incompatible-schema` on v1 arrays), keep the retired official v1 URL rejected at configuration load, and document a migration note for any private v1-format proxy.
- **Reason:** Resolves all four specification ambiguities cleanly without weakening truthfulness disclosures, inventing sub-commands, or preserving a split v1/v2 custom-proxy path that contradicted `README.md`.
- **Boundary:** Specification-level clarifications for Feature 005; exact `absl-py` flag registration, help rendering, and error behavior must be verified against `absl-py` documentation and runtime tests during planning and implementation.
- **Deferred:** Code and `README.md` implementation of `PIT-FR-001`, `PIT-FR-065`, `PIT-FR-006`, `PIT-FR-067`, `PIT-FR-040`, `PIT-FR-126`, and `PIT-FR-109` until the CLI design is finalized.
- **Revisit trigger:** Owner adjudication of T027 Part B (which would change the pre-T027 `0.450` ceiling), or an incompatibility found while verifying `absl-py` during Feature 005 planning.
- **Source:** Owner, in conversation with the supervising session (decision log entry of 2026-12-13, decided by adopting delegated recommendations); recorded in [PR #261](https://github.com/pselamy/polymarket-insider-tracker/pull/261) and tracked in draft [PR #262](https://github.com/pselamy/polymarket-insider-tracker/pull/262).

## PIT-DEC-007 — Feature 005 CLI compatibility choices under Constitution Principle V

- **Status:** Confirmed by owner by adopting recommendations (2026-12-14); recorded in draft [PR #262](https://github.com/pselamy/polymarket-insider-tracker/pull/262)
- **Decision:** Decided by adopting all five recommendations for the Constitution Principle V compatibility items in the Feature 005 CLI plan (owner words: `"I want to go with all five recommendations. I approve defaults."` followed, when asked to disambiguate the three items where recommendations and defaults differed, by `"Recommendations, please."`), governing `PIT-FR-043`, `PIT-FR-126`, and `PIT-FR-127`:
  1. **Prefix abbreviations (e.g., `--dry`):** Break approved — reject argparse-style prefix abbreviations and document a migration note.
  2. **`--help` / `--version` eager ordering:** Keep today's behavior.
  3. **Python helpers `create_parser()` and `apply_cli_overrides()`:** Break approved — replace with the new `cli_flags` API and document a migration note.
  4. **`create_parser()` concrete return type:** Break approved (moot because item 3 removes `create_parser()`).
  5. **Out-of-range `--health-port` error message:** Keep today's error message.
- **Reason:** Allows a clean, idiomatic `absl-py` migration without reproducing deprecated `argparse` internals or ambiguous flag prefix matching, while preserving user-visible help/version precedence and validation messaging.
- **Boundary:** Authorizes only these three breaking changes (each requiring a documented migration note per Constitution Principle V) and preserves all other pre-existing CLI invocations, flags, and environment variables (`PIT-FR-043`).
- **Deferred:** Implementation of the `absl-py` migration, migration notes, and cross-version Python 3.11–3.13 verification until draft [PR #262](https://github.com/pselamy/polymarket-insider-tracker/pull/262) is finalized and merged.
- **Revisit trigger:** If finalizing draft [PR #262](https://github.com/pselamy/polymarket-insider-tracker/pull/262) uncovers any additional CLI or Python-helper compatibility break requiring Principle V approval.
- **Source:** Owner, in conversation with the supervising session (decision log entry of 2026-12-14, decided by adopting recommendations); tracked in draft [PR #262](https://github.com/pselamy/polymarket-insider-tracker/pull/262).

## PIT-DEC-008 — Document at-most-once delivery on a failed trade callback

- **Status:** Confirmed by owner by adopting recommendation (2026-12-14); runtime requirement recorded as delivered (`PIT-FR-074`) and README update tracked as open (`PIT-FR-075`) in [PR #263](https://github.com/pselamy/polymarket-insider-tracker/pull/263)
- **Decision:** Decided by adopting the recommendation (owner word: `"recommendations"`): keep current `TradePoller` behavior of at-most-once delivery when a trade callback raises an exception (logging and counting `callback_errors`, recording observation identity, and advancing the boundary without retrying or stalling) and update `README.md` and `specs/005-readme-promised-cli/spec.md` to document at-most-once semantics rather than `"exactly once"`. Governs `PIT-FR-074` (delivered) and `PIT-FR-075` (open documentation fix).
- **Reason:** Matches verified runtime behavior (`src/polymarket_insider_tracker/ingestor/trade_poller.py`) and pinned tests (`tests/ingestor/test_trade_poller.py`); claiming `"exactly once"` without a full end-to-end idempotency, acknowledgment, and dead-letter contract across detection, persistence, and alerting is inaccurate.
- **Boundary:** Documentation alignment only; leaves `TradePoller` delivery and boundary-advancement behavior unchanged.
- **Deferred:** Any future at-least-once or effectively-once callback-retry design with downstream idempotency keys and acknowledgment semantics.
- **Revisit trigger:** An operational requirement to retry failed trade callbacks with an approved end-to-end idempotency and dead-letter specification.
- **Source:** Owner, in conversation with the supervising session (decision log entry of 2026-12-14, decided by adopting recommendation); recorded in [PR #263](https://github.com/pselamy/polymarket-insider-tracker/pull/263) and [PR #264](https://github.com/pselamy/polymarket-insider-tracker/pull/264), and tracked in draft [PR #262](https://github.com/pselamy/polymarket-insider-tracker/pull/262).

## PIT-DEC-009 — Commit v1 PRD to checkout-only distribution

- **Status:** Confirmed by owner by adopting recommendation (2026-12-14); reflected in [PR #264](https://github.com/pselamy/polymarket-insider-tracker/pull/264) (`e317f18`, `docs/product/PRD.md`)
- **Decision:** Decided by adopting the recommendation (owner word: `"recommendations"`): commit the v1 Product Requirements Document to checkout-only distribution (`git clone`, `uv sync --locked --all-extras`, and local Docker Compose PostgreSQL/Redis) without promising PyPI wheel or container-image publishing milestones in v1. Aligns with `PIT-FR-061`, `PIT-FR-063`, and `PIT-NFR-015`.
- **Reason:** Matches the existing repository quick-start (`README.md`) and `pyproject.toml`, keeping v1 focused on delivering the labeled CLI capabilities (`PIT-DEC-005`) rather than building unreleased packaging infrastructure first.
- **Boundary:** Applies to v1 distribution commitments in `docs/product/PRD.md`; does not prevent adding `[project.scripts]` (`PIT-FR-040`) for local locked installs.
- **Deferred:** PyPI package publishing, OCI container image publishing, and release-signing automation to a post-v1 specification.
- **Revisit trigger:** After Feature 005 ships, if user demand warrants a separate specification for PyPI or container releases.
- **Source:** Owner, in conversation with the supervising session (decision log entry of 2026-12-14, decided by adopting recommendation); recorded in [PR #264](https://github.com/pselamy/polymarket-insider-tracker/pull/264).

## PIT-DEC-010 — Retire `#246`/`#250` Git source-binding and native report-recovery outcomes

- **Status:** Confirmed by owner by adopting recommendation (2026-12-14); pending tracker cleanup after outcome inventory
- **Decision:** Decided by adopting the recommendation (owner word: `"recommendations"`): explicitly retire the undelivered Git object/blob source-binding and native report-recovery outcomes tracked under [#246](https://github.com/pselamy/polymarket-insider-tracker/issues/246) and [#250](https://github.com/pselamy/polymarket-insider-tracker/issues/250) (originating in draft [PR #137](https://github.com/pselamy/polymarket-insider-tracker/pull/137)). Retain only the namespaced-credential negative controls tracked under [#249](https://github.com/pselamy/polymarket-insider-tracker/issues/249).
- **Reason:** Current security verification relies on pinned `gitleaks` in CI (`fetch-depth: 0`, locked toolchain) plus `quality/security_gate.py`'s cutover-ancestor and empty-report checks; maintaining custom Git object/blob binding and report-recovery scripts conflicts with the standing no-bespoke-checkers rule (`PIT-DEC-003`).
- **Boundary:** Retires only the Git source-binding and native report-recovery outcomes of `#246`/`#250`; does not retire `#249`'s namespaced-credential negative controls and does not bypass the outcome inventory required before closing obsolete PRs (`PIT-DEC-011`).
- **Deferred:** Updating/closing `#246` and `#250` in GitHub until the tracker is next updated and the `#249` outcome inventory completes.
- **Revisit trigger:** If pinned `gitleaks` or the current security gate proves unable to bind scans reliably to the checked-out Git history without bespoke tooling.
- **Source:** Owner, in conversation with the supervising session (decision log entry of 2026-12-14, decided by adopting recommendation); concerns [#246](https://github.com/pselamy/polymarket-insider-tracker/issues/246), [#249](https://github.com/pselamy/polymarket-insider-tracker/issues/249), [#250](https://github.com/pselamy/polymarket-insider-tracker/issues/250), and [PR #137](https://github.com/pselamy/polymarket-insider-tracker/pull/137).

## PIT-DEC-011 — Close obsolete PR `#129` and PR `#137` after completing their outcome inventory

- **Status:** Confirmed by owner by adopting recommendation (2026-12-14); pending outcome inventory before closure
- **Decision:** Decided by adopting the recommendation (owner word: `"recommendations"`): close obsolete implementation pull requests [PR #129](https://github.com/pselamy/polymarket-insider-tracker/pull/129) and [PR #137](https://github.com/pselamy/polymarket-insider-tracker/pull/137) only after completing a full outcome inventory confirming every distinct outcome is accounted for as delivered with citation, tracked in a durable open issue (such as [#249](https://github.com/pselamy/polymarket-insider-tracker/issues/249)), or explicitly retired (`PIT-DEC-010`).
- **Reason:** [PR #129](https://github.com/pselamy/polymarket-insider-tracker/pull/129) targets files that no longer exist on `main` (`.gitleaks.toml`, `scripts/secret_scan.py`) and [PR #137](https://github.com/pselamy/polymarket-insider-tracker/pull/137) introduces ten custom `scripts/_secret_*.py` modules conflicting with `PIT-DEC-003`; neither can merge cleanly, yet closing without an inventory would risk losing live negative-control requirements.
- **Boundary:** Conditional authorization to close [PR #129](https://github.com/pselamy/polymarket-insider-tracker/pull/129) and [PR #137](https://github.com/pselamy/polymarket-insider-tracker/pull/137) strictly after the outcome inventory is completed; does not authorize silent retirement of any uninventoried outcome.
- **Deferred:** Executing the PR closures in GitHub until the outcome inventory finishes and the tracker is updated.
- **Revisit trigger:** If the outcome inventory uncovers an unaddressed requirement in [PR #129](https://github.com/pselamy/polymarket-insider-tracker/pull/129) or [PR #137](https://github.com/pselamy/polymarket-insider-tracker/pull/137) that needs a separate owner decision before closure.
- **Source:** Owner, in conversation with the supervising session (decision log entry of 2026-12-14, decided by adopting recommendation); concerns [PR #129](https://github.com/pselamy/polymarket-insider-tracker/pull/129), [PR #137](https://github.com/pselamy/polymarket-insider-tracker/pull/137), [#246](https://github.com/pselamy/polymarket-insider-tracker/issues/246), [#249](https://github.com/pselamy/polymarket-insider-tracker/issues/249), and [#250](https://github.com/pselamy/polymarket-insider-tracker/issues/250).

## PIT-DEC-012 — Add Spec Kit integrations for other agents calling Spec Kit directly

- **Status:** Amended by `PIT-DEC-025` (2026-12-14); originally confirmed by owner by adopting recommendation (2026-12-14); pending verification in the Spec Kit audit
- **Decision:** Decided by adopting the recommendation (owner word: `"recommendations"`): add Spec Kit agent integrations under `.specify/integrations/` alongside the existing Codex integration for the other agents that invoke Spec Kit directly in this repository, verifying supported integration names against the [GitHub Spec Kit cheat sheet](https://github.com/github/spec-kit/blob/main/docs/cheat-sheet.md) (`PIT-DEC-004`) during the Spec Kit configuration audit.
- **Reason:** Keeps `.specify/` aligned with the actual agent tools used directly in this repository while preserving the single upstream Spec Kit structure.
- **Boundary:** Covers only Spec Kit integration manifests for agents that call Spec Kit directly in `pselamy/polymarket-insider-tracker`; does not reintroduce copied tool-specific skill trees prohibited by `AGENTS.md`.
- **Deferred:** Selecting and installing the verified integration manifests and updating their audit checksums during the Spec Kit configuration audit.
- **Revisit trigger:** Whenever the set of agents invoking Spec Kit directly in this repository changes, or upstream Spec Kit changes its integration manifest format.
- **Source:** Owner, in conversation with the supervising session (decision log entry of 2026-12-14, decided by adopting recommendation); aligns with `PIT-DEC-004` and `.specify/integration.json`. Amended by `PIT-DEC-025`.

## PIT-DEC-013 — Amend `.specify/memory/constitution.md` to v2.1.0

- **Status:** Confirmed by owner by adopting recommendation (2026-12-14); v2.1.0 amendment authored in draft [PR #266](https://github.com/pselamy/polymarket-insider-tracker/pull/266)
- **Decision:** Decided by adopting the recommendation (owner word: `"recommendations"`): amend `.specify/memory/constitution.md` from v2.0.0 to v2.1.0 (with a Sync Impact Report) to codify `absl-py` for the CLI (`PIT-DEC-004`, `PIT-FR-126`), the standing ban on bespoke ratchet/checker scripts (`PIT-DEC-003`), and the 2026-11-10 test standard tracked in [#240](https://github.com/pselamy/polymarket-insider-tracker/issues/240) (arrange-act-assert, one assertion per test case, property-based testing where invariants fit, and mutation testing).
- **Reason:** All three rules are standing repository-wide engineering constraints that govern every future Spec Kit slice and therefore belong in the constitution rather than scattered notes.
- **Boundary:** Scoped to amending `.specify/memory/constitution.md` to v2.1.0 and synchronizing dependent Spec Kit templates/guidance; does not alter product scope or Principle I read-only boundaries.
- **Deferred:** Reviewing and merging draft [PR #266](https://github.com/pselamy/polymarket-insider-tracker/pull/266) for the v2.1.0 constitution amendment and Sync Impact Report.
- **Revisit trigger:** Any future constitutional principle addition, modification, or removal requiring owner approval under the constitution's governance section.
- **Source:** Owner, in conversation with the supervising session (decision log entry of 2026-12-14, decided by adopting recommendation); concerns [#240](https://github.com/pselamy/polymarket-insider-tracker/issues/240), `.specify/memory/constitution.md`, `specs/audit/constitution-amendment-proposal.md`, and draft [PR #266](https://github.com/pselamy/polymarket-insider-tracker/pull/266).

## PIT-DEC-014 — Schedule removal of unused `RiskScorer` Redis parameters and legacy `TradesSourceClient` after v2-envelope change

- **Status:** Confirmed by owner by adopting recommendation (2026-12-14, partial disposition of `docs/requirements/DEAD-CODE.md` extra candidates); scheduled after `PIT-FR-006`/`PIT-FR-067`
- **Decision:** Decided by adopting the recommendation (owner word: `"recommendations"`): schedule removal of two of the three additional unreachable-code candidates listed in `docs/requirements/DEAD-CODE.md`:
  1. Unused `redis` and `key_prefix` parameters (and `DEFAULT_REDIS_KEY_PREFIX`) on `RiskScorer` (`src/polymarket_insider_tracker/detector/scorer.py`), consistent with `PIT-FR-035` (`RiskScorer` performs zero Redis I/O).
  2. Legacy v1 `TradesSourceClient` (`src/polymarket_insider_tracker/ingestor/trades_source.py`), strictly after the custom-URL v2-envelope change (`PIT-FR-006`, `PIT-FR-067`) refactors callers off it.
  Leave the third candidate (`wallet_relationships` table and `RelationshipRepository`) undecided for explicit owner disposition (tracked under Open decisions below).
- **Reason:** Eliminates confirmed dead constructor parameters and retired v1 client code once its remaining custom-path and smoke-helper callers move onto the v2 client, while honoring the rule that nothing is cut before the owner decides on each candidate (`PIT-DEC-001`, `PIT-DEC-002`).
- **Boundary:** Schedules future cleanup with Constitution Principle V migration notes only; zero code deletions occur before `PIT-FR-006`/`PIT-FR-067` lands, and `wallet_relationships` / `RelationshipRepository` must not be touched without a separate owner decision.
- **Deferred:** Execution of the `RiskScorer` parameter and `TradesSourceClient` removals until after the v2-envelope custom-URL change lands; disposition of `wallet_relationships` / `RelationshipRepository` (Open decisions).
- **Revisit trigger:** Completion of the v2-envelope custom-URL change (`PIT-FR-006`, `PIT-FR-067`), or an owner decision on `wallet_relationships`.
- **Source:** Owner, in conversation with the supervising session (decision log entry of 2026-12-14, decided by adopting recommendation); concerns `docs/requirements/DEAD-CODE.md` and [PR #253](https://github.com/pselamy/polymarket-insider-tracker/pull/253).

## PIT-DEC-015 — Move mutation floor into standard tool configuration and delete `scripts/mutation_gate.py` if supported

- **Status:** Confirmed by owner by adopting recommendation (2026-12-14); pending verification of pinned mutation tool capabilities
- **Decision:** Decided by adopting the recommendation (owner word: `"recommendations"`): move the mutation-testing floor (and equivalent-mutant handling) for [#240](https://github.com/pselamy/polymarket-insider-tracker/issues/240) into the pinned mutation tool's own configuration and delete `scripts/mutation_gate.py` if the pinned tool natively supports it; otherwise leave `scripts/mutation_gate.py` untouched without extending it.
- **Reason:** Directly applies the standing no-bespoke-ratchet-scripts rule (`PIT-DEC-003`) to mutation testing while avoiding breaking or weakening existing mutation enforcement if the pinned tool version lacks native floor configuration.
- **Boundary:** Applies to mutation-testing configuration and `scripts/mutation_gate.py` under [#240](https://github.com/pselamy/polymarket-insider-tracker/issues/240); never extends `scripts/mutation_gate.py` with new bespoke ratchet logic and never weakens existing mutation coverage.
- **Deferred:** Live verification of native floor/equivalent configuration support in the pinned mutation tool (`mutmut==3.8.0` in `.github/workflows/mutation.yml` or `cosmic-ray==8.7.0` in `pyproject.toml`) and subsequent module enrollment under [#240](https://github.com/pselamy/polymarket-insider-tracker/issues/240).
- **Revisit trigger:** Completion of the pinned mutation-tool configuration check, or a later upgrade to a mutation tool release that adds native floor/equivalent configuration.
- **Source:** Owner, in conversation with the supervising session (decision log entry of 2026-12-14, decided by adopting recommendation); concerns [#240](https://github.com/pselamy/polymarket-insider-tracker/issues/240) and `PIT-DEC-003`.

## PIT-DEC-016 — Clear owner read hold on PR `#252` and extend the decision register

- **Status:** Confirmed by owner by adopting recommendation (2026-12-14); [PR #252](https://github.com/pselamy/polymarket-insider-tracker/pull/252) merged as `7bb23bb`, register extension merged in [PR #265](https://github.com/pselamy/polymarket-insider-tracker/pull/265) as `bdae9ef`
- **Decision:** Decided by adopting the recommendation (owner word: `"recommendations"`): clear the owner's `[HOLD — MINE TO READ]` gate on [PR #252](https://github.com/pselamy/polymarket-insider-tracker/pull/252), merge `docs/decisions/README.md` with `PIT-DEC-001` onto `main`, and extend the register with the December 2026 decisions and open decisions.
- **Reason:** Establishes `docs/decisions/README.md` on `main` so every product, compatibility, and governance decision has one durable public citation inside the repository.
- **Boundary:** Clears the read hold on [PR #252](https://github.com/pselamy/polymarket-insider-tracker/pull/252) and authorizes extending `docs/decisions/README.md` without altering `PIT-DEC-001`.
- **Deferred:** Creating `decision`-labelled GitHub issues for the December 2026 entries until the issue tracker is next updated.
- **Revisit trigger:** Not expected; clearance is complete and [PR #252](https://github.com/pselamy/polymarket-insider-tracker/pull/252) is merged.
- **Source:** Owner, in conversation with the supervising session (decision log entry of 2026-12-14, decided by adopting recommendation); concerns [#251](https://github.com/pselamy/polymarket-insider-tracker/issues/251) and [PR #252](https://github.com/pselamy/polymarket-insider-tracker/pull/252).

## PIT-DEC-017 — Fix documentation for `OPEN-01`..`OPEN-03`; add no new HTTP endpoint

- **Status:** Confirmed by owner by adopting recommendation (2026-12-14); tracked as open documentation requirements `PIT-FR-084` and `PIT-FR-143` in [PR #263](https://github.com/pselamy/polymarket-insider-tracker/pull/263)
- **Decision:** Decided by adopting the recommendation (owner word: `"recommendations"`): resolve the three story-matrix blocked clauses `OPEN-01` (`README.md` `"Status"` vs Python `IngestionStatus`), `OPEN-02` (`docs/requirements/EXPOSED-API.md` `EA-52` `/health` keys), and `OPEN-03` (`README.md` `/ready` omitting `"components"`) solely by fixing documentation to match current verified production responses, without adding or changing any HTTP endpoint. Governs `PIT-FR-084` and `PIT-FR-143`.
- **Reason:** Production `/health` and `/ready` already expose component and stream status accurately (`PIT-FR-055`, `PIT-FR-056`), while `IngestionStatus` is a Python interface (`PIT-FR-015`); aligning documentation resolves the contract drift without inventing unrequested HTTP API surface.
- **Boundary:** Docs-only remediation across `README.md`, `docs/requirements/EXPOSED-API.md`, and `specs/story-matrix.json`; zero runtime or HTTP route changes.
- **Deferred:** Applying the `README.md` updates (`PIT-FR-084`, `PIT-FR-143`) and landing the `EXPOSED-API.md` `EA-52` correction (also carried in [PR #256](https://github.com/pselamy/polymarket-insider-tracker/pull/256), see `PIT-DEC-018`).
- **Revisit trigger:** An explicit future specification requesting a dedicated HTTP status endpoint exposing `IngestionStatus` fields.
- **Source:** Owner, in conversation with the supervising session (decision log entry of 2026-12-14, decided by adopting recommendation); concerns `specs/story-matrix.json`, [PR #256](https://github.com/pselamy/polymarket-insider-tracker/pull/256), draft [PR #262](https://github.com/pselamy/polymarket-insider-tracker/pull/262), and [PR #263](https://github.com/pselamy/polymarket-insider-tracker/pull/263).

## PIT-DEC-018 — Refresh and merge PR `#256` after completing its outcome inventory

- **Status:** Confirmed by owner by adopting recommendation (2026-12-14); pending outcome inventory and refresh of [PR #256](https://github.com/pselamy/polymarket-insider-tracker/pull/256)
- **Decision:** Decided by adopting the recommendation (owner word: `"recommendations"`): complete a full outcome inventory of open [PR #256](https://github.com/pselamy/polymarket-insider-tracker/pull/256) (`docs/testing/story-coverage.md` and its `docs/requirements/EXPOSED-API.md` `EA-52` correction), refresh it to current `main`, and merge it.
- **Reason:** [PR #256](https://github.com/pselamy/polymarket-insider-tracker/pull/256) was already rebased onto `main` after [PR #257](https://github.com/pselamy/polymarket-insider-tracker/pull/257) and [PR #258](https://github.com/pselamy/polymarket-insider-tracker/pull/258) and carries an undelivered `EA-52` correction (`OPEN-02`, `PIT-DEC-017`) plus story-coverage audit material that would be lost if closed without inventory.
- **Boundary:** Docs-only refresh and merge of [PR #256](https://github.com/pselamy/polymarket-insider-tracker/pull/256) after reconciling citations against current `main`.
- **Deferred:** Executing the inventory, refreshing line references to `main`, and merging [PR #256](https://github.com/pselamy/polymarket-insider-tracker/pull/256).
- **Revisit trigger:** If the outcome inventory finds conflicting or obsolete audit claims in [PR #256](https://github.com/pselamy/polymarket-insider-tracker/pull/256) that require folding into another docs PR instead of merging directly.
- **Source:** Owner, in conversation with the supervising session (decision log entry of 2026-12-14, decided by adopting recommendation); concerns [PR #256](https://github.com/pselamy/polymarket-insider-tracker/pull/256), [PR #257](https://github.com/pselamy/polymarket-insider-tracker/pull/257), and [PR #258](https://github.com/pselamy/polymarket-insider-tracker/pull/258).

## PIT-DEC-019 — Create missing `priority:p0` and `priority:p1` GitHub labels

- **Status:** Confirmed by owner by adopting recommendation (2026-12-14); pending next tracker update
- **Decision:** Decided by adopting the recommendation (owner word: `"recommendations"`): create the missing `priority:p0` and `priority:p1` labels in GitHub before issue-tracker updates apply P0/P1 priorities, aligning the repository's four-tier `P0`–`P3` scheme with existing `priority:p2` and `priority:p3` labels.
- **Reason:** Existing open issues ([#240](https://github.com/pselamy/polymarket-insider-tracker/issues/240), [#247](https://github.com/pselamy/polymarket-insider-tracker/issues/247), [#248](https://github.com/pselamy/polymarket-insider-tracker/issues/248)) already use `priority:p2` and `priority:p3`; adding `priority:p0` and `priority:p1` keeps priority labeling consistent instead of mixing `priority:high`/`priority:medium` with `priority:p2`/`priority:p3`.
- **Boundary:** Repository label hygiene only; does not modify existing issue bodies or close any issues.
- **Deferred:** Creating the two labels in GitHub until the issue tracker is next updated.
- **Revisit trigger:** If the owner later adopts a different repository-wide priority taxonomy.
- **Source:** Owner, in conversation with the supervising session (decision log entry of 2026-12-14, decided by adopting recommendation); aligns with existing labels on [#240](https://github.com/pselamy/polymarket-insider-tracker/issues/240), [#247](https://github.com/pselamy/polymarket-insider-tracker/issues/247), and [#248](https://github.com/pselamy/polymarket-insider-tracker/issues/248).

## PIT-DEC-020 — Keep issue `#93` open as a low-priority support report

- **Status:** Confirmed by owner by adopting recommendation (2026-12-14); pending support-note update on [#93](https://github.com/pselamy/polymarket-insider-tracker/issues/93)
- **Decision:** Decided by adopting the recommendation (owner word: `"recommendations"`): keep external support issue [#93](https://github.com/pselamy/polymarket-insider-tracker/issues/93) (`"Problem with websocket and pipeline"`) open as a low-priority support report honoring the owner's 2026-11-22 comment, and post a brief note that `websocket.py` was removed in [PR #255](https://github.com/pselamy/polymarket-insider-tracker/pull/255) (`PIT-FR-050`) while awaiting any reproducible failure on the current supported polling path.
- **Reason:** Directly honors the owner's prior public retention instruction on [#93](https://github.com/pselamy/polymarket-insider-tracker/issues/93) without silently closing an external user's support thread after dead-code removal.
- **Boundary:** Keeps [#93](https://github.com/pselamy/polymarket-insider-tracker/issues/93) open with a status note only; does not reintroduce WebSocket ingestion (`PIT-FR-049`, `PIT-FR-050`, `PIT-FR-139`).
- **Deferred:** Posting the [PR #255](https://github.com/pselamy/polymarket-insider-tracker/pull/255) update comment on [#93](https://github.com/pselamy/polymarket-insider-tracker/issues/93) until the issue tracker is next updated.
- **Revisit trigger:** If the reporter supplies a reproducible current-version failure with redacted logs, or if the owner decides to close stale image-only support reports.
- **Source:** Owner, in conversation with the supervising session (decision log entry of 2026-12-14, decided by adopting recommendation); concerns [#93](https://github.com/pselamy/polymarket-insider-tracker/issues/93) and [PR #255](https://github.com/pselamy/polymarket-insider-tracker/pull/255).

## PIT-DEC-021 — Keep the owner's planning backlog outside this public repository

- **Status:** Superseded by `PIT-DEC-022` (2026-12-14); originally a conservative default recorded by the supervising session (2026-12-14; publication left unchosen by the owner, reversible at the owner's word)
- **Decision:** The owner's planning backlog is kept outside this repository. Public product records committed here remain the requirement register (`docs/requirements/REGISTER.md`), the Product Requirements Document (`docs/product/PRD.md`, merged in [PR #264](https://github.com/pselamy/polymarket-insider-tracker/pull/264) as `e317f18`), this decision register (`docs/decisions/README.md`, extended in [PR #265](https://github.com/pselamy/polymarket-insider-tracker/pull/265) as `bdae9ef`), Spec Kit feature artifacts (`specs/`), and GitHub issues and pull requests.
- **Reason:** Conservative public-repository hygiene: keeps internal planning machinery out of the public MIT repository unless the owner explicitly chooses to publish it.
- **Boundary:** Applies to all commits, pull requests, and documentation in `pselamy/polymarket-insider-tracker`; public docs must remain self-contained and free of private planning artifacts or local paths.
- **Deferred:** Any future publication of internal planning artifacts unless explicitly requested by the owner.
- **Revisit trigger:** The owner directs that planning records be brought into the public repository.
- **Source:** Owner, in conversation with the supervising session (decision log entry of 2026-12-14; publication not chosen by the owner, conservative default adopted by the supervising session and reversible at the owner's word). Superseded by `PIT-DEC-022`.

## PIT-DEC-022 — Commit `backlog.json` to the public repository and validate externally

- **Status:** Confirmed by owner (2026-12-14); supersedes `PIT-DEC-021`; `backlog.json` committed at repository root
- **Decision:** Publish the sanitized planning backlog (`backlog.json`) in the public repository while keeping the validator, its schema files, and any copy of its code outside the repository, and adding no CI job, script, or test that runs or reimplements the validator (`PIT-DEC-003`). Owner words: "Backlog only: commit `backlog.json`, keep the validator out of the repository, and validate from the jump box." Supersedes `PIT-DEC-021`.
- **Reason:** Makes the structured planning backlog publicly inspectable alongside the requirement register, PRD, decision register, and GitHub issues without importing external validation machinery or bespoke checker scripts (`PIT-DEC-003`) into the repository.
- **Boundary:** Commits only the public-safe, externally validated `backlog.json` at the repository root and updates documentation pointers; GitHub issues remain the live tracker. No validator code, schema files, CI job, script, or test running or reimplementing the validator may be added to `pselamy/polymarket-insider-tracker`.
- **Deferred:** None; future backlog updates are validated externally before commit.
- **Revisit trigger:** A future owner decision to remove `backlog.json` from the repository or adopt a different planning workflow.
- **Source:** Owner, in conversation with the supervising session (owner decision of 2026-12-14); supersedes `PIT-DEC-021` and aligns with `PIT-DEC-003`.

## PIT-DEC-023 — Switch git-hook runner from `pre-commit` to `prek` after the current epic

- **Status:** Confirmed by owner (2026-12-14); tracked in [#315](https://github.com/pselamy/polymarket-insider-tracker/issues/315) under epic [#268](https://github.com/pselamy/polymarket-insider-tracker/issues/268), sequenced after epic [#270](https://github.com/pselamy/polymarket-insider-tracker/issues/270)
- **Decision:** Switch the repository's git-hook runner from `pre-commit` to a pinned `prek` while keeping the same hooks and `.pre-commit-config.yaml`, tracked as a story under epic [#268](https://github.com/pselamy/polymarket-insider-tracker/issues/268) and executed after the current epic ([#270](https://github.com/pselamy/polymarket-insider-tracker/issues/270)). Owner words: `"file it as a story under #268 and do it after the current epic"`.
- **Reason:** Migrates the git-hook runner without interrupting active epic [#270](https://github.com/pselamy/polymarket-insider-tracker/issues/270), while preserving existing hook coverage, `tests/tooling/test_precommit_drift.py` assertions, and the standing ban on bespoke checker scripts (`PIT-DEC-003`).
- **Boundary:** Scoped to replacing the `pre-commit` development dependency with a pinned `prek` (updating `uv.lock` with no other dependency change), verifying every hook in `.pre-commit-config.yaml` runs under `prek` on a clean checkout (reporting rather than dropping any hook `prek` cannot run), keeping `tests/tooling/test_precommit_drift.py` unchanged in what it asserts, updating contributor docs and CI references from `pre-commit` to `prek`, and adding no homemade checker script (`PIT-DEC-003`).
- **Deferred:** Implementation of [#315](https://github.com/pselamy/polymarket-insider-tracker/issues/315) until after epic [#270](https://github.com/pselamy/polymarket-insider-tracker/issues/270).
- **Revisit trigger:** If `prek` proves unable to run required hooks from `.pre-commit-config.yaml` cleanly during implementation of [#315](https://github.com/pselamy/polymarket-insider-tracker/issues/315).
- **Source:** Owner, in conversation with the supervising session (owner decision of 2026-12-14); tracked in [#315](https://github.com/pselamy/polymarket-insider-tracker/issues/315) under epic [#268](https://github.com/pselamy/polymarket-insider-tracker/issues/268).

## PIT-DEC-024 — Upgrade Spec Kit from `1.0.4` to `1.5.0` in its own pull request

- **Status:** Amended by `PIT-DEC-029` (2026-12-15); originally confirmed by owner (2026-12-14); tracked in [#283](https://github.com/pselamy/polymarket-insider-tracker/issues/283) under epic [#268](https://github.com/pselamy/polymarket-insider-tracker/issues/268)
- **Decision:** Upgrade the repository's Spec Kit files for the existing `codex` integration from `v1.0.4` to `v1.5.0` in a dedicated pull request (`specify integration upgrade codex`), picking up `SPECIFY_FEATURE_NO_PERSIST=1`, script and template fixes, and upstream `workflow.yml` `1.0.2`. Owner words: `"move from 1.0.4 to 1.5.0 in its own pull request"`.
- **Reason:** Closes the 35-release version gap and `SPECIFY_FEATURE_NO_PERSIST` audit findings in `specs/audit/spec-kit-configuration-audit.md` (Section 5 and Section 9 Question 4) in an isolated, manifest-verified pull request.
- **Boundary:** Scoped to upgrading the existing `codex` Spec Kit integration from `v1.0.4` to `v1.5.0` in its own pull request (verifying manifest SHA-256 hashes and `specify integration status --json`, documenting `SPECIFY_FEATURE_NO_PERSIST=1` in `AGENTS.md` and `specs/README.md`, and refreshing `specs/audit/spec-kit-configuration-audit.md`); installs no further Spec Kit agent integration (`PIT-DEC-025`) and adds no bespoke checker script (`PIT-DEC-003`).
- **Deferred:** Executing the dedicated `v1.0.4` → `v1.5.0` upgrade pull request tracked in [#283](https://github.com/pselamy/polymarket-insider-tracker/issues/283).
- **Revisit trigger:** A future upstream Spec Kit release fixing a defect or adding a required capability beyond `v1.5.0`.
- **Source:** Owner, in conversation with the supervising session (owner decision of 2026-12-14); resolves Section 9 Question 4 of `specs/audit/spec-kit-configuration-audit.md` and tracked in [#283](https://github.com/pselamy/polymarket-insider-tracker/issues/283).

## PIT-DEC-025 — Keep `.claude/skills` prohibited and install no further Spec Kit agent integrations (amends `PIT-DEC-012`)

- **Status:** Confirmed by owner (2026-12-14); amends `PIT-DEC-012`; resolves Section 9 Questions 1–3 of `specs/audit/spec-kit-configuration-audit.md`
- **Decision:** Amends `PIT-DEC-012`. Keep the `AGENTS.md` ban on `.claude/skills` copied tool-specific skill trees (owner words: `"keep the ban"`). Across the remaining Spec Kit agent-integration questions in `specs/audit/spec-kit-configuration-audit.md` Section 9: no further Spec Kit agent integration is installed; Codex's integration (`codex`) remains the single owner of the shared skill files; and the Gemini CLI (`gemini`) integration stays uninstalled.
- **Reason:** Resolves the `claude` policy conflict against `AGENTS.md` and the `agy`/`codex` multi-install collision on `.agents/skills/speckit-*` documented in `specs/audit/spec-kit-configuration-audit.md` Section 7 without adding additional per-agent integration manifests.
- **Boundary:** Amends `PIT-DEC-012` so `.specify/integration.json` remains `["codex"]` only; does not install `claude`, `agy`, or `gemini`; preserves `AGENTS.md` and other existing repository files unchanged; and narrows [#283](https://github.com/pselamy/polymarket-insider-tracker/issues/283) to upgrading the existing `codex` integration to `v1.5.0` (`PIT-DEC-024`).
- **Deferred:** None for agent-integration installation; the `codex`-only `v1.0.4` → `v1.5.0` upgrade is tracked separately under `PIT-DEC-024` and [#283](https://github.com/pselamy/polymarket-insider-tracker/issues/283).
- **Revisit trigger:** An explicit future owner decision to change the `.claude/skills` policy or adopt an additional Spec Kit agent integration.
- **Source:** Owner, in conversation with the supervising session (owner decision of 2026-12-14); amends `PIT-DEC-012` and resolves Section 9 Questions 1–3 of `specs/audit/spec-kit-configuration-audit.md`.

## PIT-DEC-026 — T027 Part B wallet gate

- **Status:** Confirmed by owner (2026-12-15)
- **Decision:** Decided by adopting a recommendation (owner words: "as recommended"): Merge PR #237 as a record of the post-run amendment; it does not pass the gate. A fresh pre-registered run is required (#325), with the owner’s written authorization of the request budget before it starts. The wallet group stays non-scoring until a PASS (PIT-FR-089); PIT-FR-025 and PIT-FR-101 remain deferred.
- **Reason:** A post-run amendment does not establish a pre-registered qualification.
- **Boundary:** The fresh run and authorization are tracked in #325.
- **Deferred:** Implementation where tracked above.
- **Revisit trigger:** A future owner decision or new evidence affecting this decision.
- **Source:** Owner decision of 2026-12-15.

## PIT-DEC-027 — Remove unused wallet relationships storage

- **Status:** Confirmed by owner (2026-12-15)
- **Decision:** Decided by adopting a recommendation (owner words: "as recommended"): Schedule removal of the unused wallet_relationships table, ORM model, and RelationshipRepository with a reversible Alembic migration and a Principle V migration note (#323). Graph or cluster detection is not planned.
- **Reason:** Unused storage has no runtime writer and no planned graph or cluster use.
- **Boundary:** Implementation is tracked in #323.
- **Deferred:** Implementation where tracked above.
- **Revisit trigger:** A future owner decision or new evidence affecting this decision.
- **Source:** Owner decision of 2026-12-15.

## PIT-DEC-028 — Confirm PRD users and roadmap order

- **Status:** Confirmed by owner (2026-12-15)
- **Decision:** Decided by adopting a recommendation (owner words: "as recommended"): Confirm the target users and roadmap order in PRD sections 2 and 9 as written.
- **Reason:** The documented audience and order are accepted by the owner.
- **Boundary:** Correct plainly stale status statements in those sections.
- **Deferred:** Implementation where tracked above.
- **Revisit trigger:** A future owner decision or new evidence affecting this decision.
- **Source:** Owner decision of 2026-12-15.

## PIT-DEC-029 — Amend Spec Kit upgrade target to v1.4.2

- **Status:** Confirmed by owner (2026-12-15)
- **Decision:** Decided by adopting a recommendation (owner words: "as recommended"): Amend PIT-DEC-024 to upgrade the existing integration to v1.4.2, not v1.5.0, in a dedicated pull request (#283). PR #318 is closed unmerged.
- **Reason:** v1.5.0 adds a third-party Python file under .specify/scripts/bash/ rejected by the repository formatting, coverage and source-scope gates; the owner’s rules forbid exemptions. v1.4.2 contains no Python file there and includes SPECIFY_FEATURE_NO_PERSIST, introduced in v1.0.11.
- **Boundary:** The upgrade remains tracked in #283; no exemptions are authorized.
- **Deferred:** Implementation where tracked above.
- **Revisit trigger:** A future owner decision or new evidence affecting this decision.
- **Source:** Owner decision of 2026-12-15.

## PIT-DEC-030 — Remove Apple Silicon advisory CI job

- **Status:** Confirmed by owner (2026-12-15)
- **Decision:** Decided by adopting a recommendation (owner words: "as recommended"): Remove the Apple Silicon advisory job from per-change CI, tracked in #324.
- **Reason:** The advisory job has not produced useful results and obscures CI status.
- **Boundary:** Implementation and verification are tracked in #324.
- **Deferred:** Implementation where tracked above.
- **Revisit trigger:** A future owner decision or new evidence affecting this decision.
- **Source:** Owner decision of 2026-12-15.

## PIT-DEC-031 — Retire the remaining security-gate inventory decisions

- **Status:** Confirmed by owner (2026-12-17)
- **Decision:** Retire all 33 rows marked owner decision in the [security-gate outcome inventory](../security/security-gate-outcome-inventory.md): the fallback scanner and related proposals from PR #129 and the policy, governance, worker, historical-record and mixed proposals from PR #137.
- **Reason:** The fallback scanner is a bespoke checker contrary to `PIT-DEC-003`; the PR #137 proposals and records concern work already retired by `PIT-DEC-010`.
- **Boundary:** Retires exactly those 33 inventory rows. It does not change #249's retained negative controls, delivered in PR #357, and does not itself close PRs #129 or #137 or issues #246, #249 or #250.
- **Deferred:** Tracker cleanup of #246, #249 and #250, and closure of PRs #129 and #137 under `PIT-DEC-011`, for the supervisor. PR #244 was closed as superseded by #352; issue #251 was closed as completed by #252 and #265.
- **Revisit trigger:** New evidence of an unaccounted security requirement or a future owner decision to restore a retired outcome.
- **Source:** Owner, in conversation with the supervising session on 2026-12-17; verbatim answer: "yes" to "Should I retire those 33 inventory items, and close #244 and #251 on GitHub?"

## PIT-DEC-032 — Require a positive delivery deduplication window

- **Status:** Confirmed by owner (2026-12-18).
- **Decision:** Reject `DETECTOR_DEDUP_WINDOW_SECONDS=0` at configuration load with `gt=0` and a clear validation message; do not introduce a deduplication-disabled mode. Operators using zero must choose a positive value.
- **Reason:** Redis requires a positive expiry, so invalid configuration must fail before delivery.
- **Source:** Owner decision adopting the supervisor recommendation for [#330](https://github.com/pselamy/polymarket-insider-tracker/issues/330): "You can choose all your recommended options for those."

## PIT-DEC-033 — The README opens with the promise as a goal

- **Status:** Proposed in [PR #477](https://github.com/pselamy/polymarket-insider-tracker/pull/477); it takes effect when the owner merges it. It replaces item 2 of PIT-DEC-006 for `README.md` only.
- **Decision:** `README.md` line 3 is exactly `**Goal: detect informed money before the market moves.**`. The line under it says what works today, including that no alert can fire with default settings. Package metadata, the package docstring and the command-line help keep the PIT-DEC-006 headline.
- **Reason:** The owner asked for the opening of the first README back ([#456](https://github.com/pselamy/polymarket-insider-tracker/issues/456)). Nothing measures lead time yet, so the sentence is a goal and not a claim.
- **Boundary:** The words of the promise may appear only in that one line. `tests/test_cli_contract_drift.py` enforces this.
- **Revisit trigger:** The replay in [#455](https://github.com/pselamy/polymarket-insider-tracker/issues/455) shows what the detector would have found.

## Open decisions

None at present.
