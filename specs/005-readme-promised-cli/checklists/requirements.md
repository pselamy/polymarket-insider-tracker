# Specification Quality Checklist: Command Line That Delivers the README's Labeled Capabilities

**Purpose**: Validate specification completeness and quality before proceeding to planning
**Created**: 2026-12-13
**Updated**: 2026-12-14
**Feature**: [spec.md](../spec.md)

## Content Quality

- [ ] No implementation details (languages, frameworks, APIs)
- [x] Focused on user value and business needs
- [ ] Written for non-technical stakeholders
- [x] All mandatory sections completed

## Requirement Completeness

- [x] No [NEEDS CLARIFICATION] markers remain
- [x] Requirements are testable and unambiguous
- [x] Success criteria are measurable
- [x] Success criteria are technology-agnostic (no implementation details)
- [x] All acceptance scenarios are defined
- [x] Edge cases are identified
- [x] Scope is clearly bounded
- [x] Dependencies and assumptions identified

## Feature Readiness

- [x] All functional requirements have clear acceptance criteria
- [x] User scenarios cover primary flows
- [ ] Feature meets measurable outcomes defined in Success Criteria
- [ ] No implementation details leak into specification

## Notes

- **Zero `[NEEDS CLARIFICATION]` markers remain** (down from 3). Owner answers from 2026-12-13 are
  recorded in `## Clarifications` (`### Session 2026-12-13`) and applied with concrete, testable
  acceptance criteria:
  1. `FR-046` — Default `DETECTOR_ALERT_THRESHOLD=0.80` and unreachable-default-path disclosure kept
     unchanged (slice 004 `FR-002` and `D2 = R0` stand unchanged); newcomer story demonstrates the
     default disclosure and a dry run at `0.40`. Split state: delivered for the unchanged `0.80`
     default and the three disclosure surfaces; remains `OPEN` for the newcomer walkthrough in
     `README.md`.
  2. `FR-001` — `README.md` line 3 headline reworded to exactly `"Monitor public Polymarket trades
     for size anomalies, niche-market context, and wallet observations."`, with matching short
     descriptions (package metadata and CLI `--help`) stating only verified capabilities. Clarified;
     remains `OPEN` for implementation.
  3. `FR-061` & `FR-058` — One flat installed command (`polymarket-insider-tracker`) running the
     same entry point as `python -m polymarket_insider_tracker`, moving from `argparse` to
     `absl-py` (owner decision, 2026-12-13, `PIT-DEC-004`, `PIT-DEC-006`), preserving all five hyphenated flags and keeping
     `scripts/runtime_services.py`, `scripts/trades_smoke.py`, and `scripts/verify.py` as
     repository scripts with no sub-commands. Amended on 2026-12-14 (`PIT-DEC-007`) to explicitly authorize Principle V breaks `#1` (treating `argparse` prefix
     abbreviations as unknown flags — exiting `2` whenever no eager `--help`/`-h` or `--version`
     fires, and deferred when eager help/version fires per `#2`), `#3` (replacing `create_parser()` / `argparse.Namespace`
     helpers with the `cli_flags` API: `parse_cli_flags`, `ParsedCliFlags`,
     `registered_flag_names`, `apply_cli_overrides(settings, parsed)`), and `#4` (moot under `#3`;
     no `argparse` shim or second parser) with documented migration paths, and to explicitly
     preserve `#2` (eager left-to-right `--help`/`--version` ordering) and `#5` (unchanged
     out-of-range `--health-port` message echoing `<N>`). Clarified and approved; remains `OPEN`
     for implementation.
  4. `FR-021` — Every accepted custom HTTP(S) `POLYMARKET_TRADES_URL` uses the v2 envelope, the
     retired official v1 URL remains rejected at configuration load, a private proxy serving the old
     v1 format fails closed with terminal `incompatible-schema` without advancing the boundary, and
     the Principle V migration note documents this change. Clarified; remains `OPEN` for
     implementation.
- **Exact requirement row counts per verification marker** (audited against revision `4380f24`,
  with all re-cited lines re-opened during clarification):
  - **Total requirement rows**: **81** (65 Functional Requirements + 16 Non-Functional Requirements)
    - Functional Requirements Part I (README Promises, `FR-001`–`FR-054`, including `FR-026a`,
      `FR-033a`, `FR-033b`, `FR-052a`): **58**
    - Functional Requirements Part II (Proposed Feature 005 Additions, `FR-055`–`FR-061`): **7**
    - Non-Functional Requirements Part I (README Promises, `NFR-001`–`NFR-009`): **9**
    - Non-Functional Requirements Part II (Proposed Additions & Constitutional Boundaries,
      `NFR-010`–`NFR-016`): **7**
  - **`*verified*`**: **81** (65 FR + 16 NFR) — every cited `path:line` range (including relevant
    defaults, conditions, and alternative branches) was opened and read in full at `4380f24` and
    confirms the stated behavior or gap.
  - **`*located*`**: **0**
  - **`*unchecked*`**: **0**
- **Implementation state breakdown at revision `4380f24`** (all 81 rows):
  - **`OPEN`**: **23** (18 FR + 5 NFR) — ready for `$speckit-plan` and implementation:
    - FR Part I (11): `FR-001`, `FR-014` *(delivered for default `DETECTOR_PERSIST_ASSESSMENTS=true`;
      OPEN documentation nuance)*, `FR-021`, `FR-030`, `FR-033`, `FR-033a`, `FR-033b`, `FR-034`
      *(delivered for core ordering/dedup; OPEN for callback-failure `at-most-once` wording)*,
      `FR-043`, `FR-046` *(delivered for unchanged `0.80` default and three disclosure surfaces;
      OPEN for newcomer walkthrough demonstrating the default disclosure and a `0.40` dry run)*,
      `FR-054` *(delivered for root `LICENSE:1-21`; OPEN for `pyproject.toml` `[project]` MIT
      `license` metadata, `PIT-NFR-024`, scheduled with `[project.scripts]` in `#285`)*
    - FR Part II (7): `FR-055`, `FR-056`, `FR-057`, `FR-058`, `FR-059`, `FR-060`, `FR-061`
    - NFR Part I (1): `NFR-004`
    - NFR Part II (4): `NFR-012`, `NFR-013`, `NFR-014`, `NFR-015`
  - **Deferred**: **2** (`FR-026a`, `FR-044`)
  - **Delivered**: **56** (45 FR + 11 NFR)
- **Source-verification policy** (kept here rather than in Success Criteria so Success Criteria
  remain user-facing and technology-agnostic): every requirement row must remain `*verified*`
  against the target revision before `$speckit-plan` begins.
- **Deliberate source-citation exception**: the spec cites repository file paths, line numbers,
  CLI options, environment variables, HTTP routes, Redis key formats, and Prometheus metric names
  because Patrick requires every functional and non-functional requirement to be enumerated and
  cited. That is why the "no implementation details" and "non-technical stakeholders" items remain
  unchecked; Success Criteria (`SC-001`–`SC-007`) remain strictly user-facing and
  technology-agnostic.
- **Readiness status** (`12/16` items checked, up from `9/16`): the 4 unchecked items are the 3
  deliberate source-citation items above plus `Feature meets measurable outcomes defined in Success
  Criteria` (which stays unchecked until implementation closes the 23 `OPEN` rows). Specification
  clarification is complete and ready for `$speckit-plan`.
