# Polymarket Insider Tracker — Decision Register

Product and scope decisions for `pselamy/polymarket-insider-tracker`. Every decision gets an entry here and a `decision`-labelled GitHub issue on the day it is made so scope never has to be re-decided.

## PIT-DEC-001 — Revive public tracker, distil to core features, requirements first

- **Status:** Confirmed by Patrick (`chat 2026-12-03 18:06 ET` / `23:09Z`); Step 1 requirements inventory in progress (`#251`)
- **Decision:** Resume work on `pselamy/polymarket-insider-tracker` and distil the repository to its most important features supporting `detect-informed-money`, starting with cited canonical functional and non-functional requirements before making any code changes or cuts. Keep the repository slim, public, MIT-licensed, and free of any BFF layer.
- **Reason:** Restores focus and outside-user usefulness around core informed-money detection without re-introducing monorepo bloat or unreviewed feature removals.
- **Boundary:** Requirements inventory and decision hygiene only until Patrick reviews the core-vs-cut requirements list; no feature cuts, refactors, or pushes to implementation code yet.
- **Deferred:** Actual feature removals, deprecations, and code cleanup beyond canonical requirements extraction.
- **Revisit trigger:** Patrick reviews the canonical FR/NFR inventory (`core` vs `cut` table with external-user issue citations) and approves the cut/keep plan.
- **Source:** Patrick (`chat 2026-12-03 18:06 ET` / `CLAUDE 23:09Z`); tracked in [#251](https://github.com/pselamy/polymarket-insider-tracker/issues/251).
