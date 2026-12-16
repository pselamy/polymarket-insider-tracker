# PR #256 outcome inventory

Inventory against main `cd47438c85a8d7739da5213f6057184385b723c3` for #279 and PIT-DEC-018. Each original outcome remains proposed in this PR; none is retired. The registry status is not proof of execution or current unresolved product gaps.

| Original outcome | Disposition and current evidence |
|---|---|
| EXPOSED-API EA-52 correction | Proposed here: EA-52 and its historical correction now identify `components.ingestion` and `streams.trades`; `src/polymarket_insider_tracker/ingestor/health.py:674` and `ingestor/alert_path_health.py:54` construct the body. |
| Story inventory: API-01–16 | Retained in `story-coverage.md`, with clause witnesses from unchanged `specs/story-matrix.json`; individual test IDs are not independent certification. |
| Story inventory: OPS-01–04 | Retained, including dry run, delivery, deduplication, failure, ambiguity, persistence and terminal failure witnesses. |
| Story inventory: PIPE-01–03 and ASSESS-01–03 | Retained, including continuity, restart, loss and assessment outcomes; current database-checker substitution is disclosed. |
| Story inventory: CLI, PRES and GATE | Retained, including shutdown, timing, preservation, collection and execution certification witnesses. |
| Story inventory: OPEN-01–09 | All registry entries retained as blocked; current `/ready` documentation and resolved default ports distinguished from stale registry state. #280 tracks registry alignment. |
| Current gate and evidence limits | Retained: hermetic/services configurations, Redis re-exports, HTTP witnesses, dry-run isolation and G-018 evidence. |
| Historical proof by breaking | Retained as historical service-scrubbed observations, with missing receipts and no claim of present mutation sensitivity. |
| Conditional suite shape | Retained as proposals: additive phase, assertion bindings, real-service failure scenarios, timing, and no test deletions. |
| Preservation and diagnostics | Retained: pre-deletion ledger, cross-stage dry-run assertions, lifecycle and concurrency, and conditional fail-closed external diagnostics; no claim of implementation. |
| Adversarial review findings 1–9 | Each remains mapped to its audit section in the review response table in `story-coverage.md`. |

Main changed since the previous base `4380f247`: the story registry itself is unchanged, the pipeline HTTP witness uses the v2 fake, and the continuity story substitutes an available database checker. This refresh does not certify the suite or CI. The README OPEN-01 clarification is in the companion #279 PR; OPEN-03 is already documented on main. The supervisor owns review and merge.
