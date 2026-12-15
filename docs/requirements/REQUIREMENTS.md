# Requirements

> **Register of record:** [REGISTER.md](REGISTER.md) is now the single reconciled requirement register of record; this file remains as the 54-row legacy inventory reconciled by `specs/story-matrix.json` and `tests/stories/test_story_index.py`.

Functional (FR) and non-functional (NFR) requirements of `polymarket-insider-tracker`, derived from
the [README promises](README-PROMISES.md) (RP) and the [exposed API](EXPOSED-API.md) (EA).
Rows marked *(proposed)* are not README promises: they come from a gap the RP/EA audit exposed
(something the README is silent about, or a slice spec requires) and need owner acceptance.
Audited against `origin/main` at `49f8770` on 2026-12-10.

These ids are local to `docs/requirements/`. They are not the `FR-0nn` ids used inside
`specs/00x-*/spec.md`, which belong to individual slices.

Status values:

- **DELIVERED**: the code meets the requirement on the default configuration and a test covers it.
- **OPEN**: the README promises it (or an exposed surface implies it) and the code does not do it,
  does it only off the default path, or nothing measures it.

## Functional requirements

| ID | Requirement | Source | Status |
|---|---|---|---|
| FR-01 | Acquire public Polymarket trades by polling the anonymous Data API trades query every `POLYMARKET_TRADES_POLL_INTERVAL_SECONDS` (default 5, range 1-60) without sending any credential. | RP-02, RP-64, RP-65, EA-21, EA-23, EA-54 | DELIVERED |
| FR-02 | Support `all` (default) and `taker-only` participant coverage. | RP-54, EA-22 | DELIVERED |
| FR-03 | Validate and sort rows, drop exact repeats by a composite observation identity, and pass each new observation to detection once, oldest first. *(Amended 2026-12-14 per `PIT-DEC-008`: supersedes "once" with at-most-once delivery on callback failure — a trade whose downstream callback fails is logged, counted, recorded as observed, and is not retried without stalling the boundary.)* | RP-67 | DELIVERED |
| FR-04 | Keep a durable complete-through boundary, a recent identity window and loss events in Redis; enter `possible-data-loss` with a frozen boundary when continuity cannot be proven; record `horizon-expired`, `restart-beyond-horizon` and `continuity-mismatch` loss events before re-anchoring. | RP-68, RP-69, RP-70, EA-24, EA-65 | DELIVERED |
| FR-05 | Reject the retired official v1 trades URL at configuration load with a migration message. | RP-53, EA-21 | DELIVERED |
| FR-06 | The README description of acquisition (page size, recovery request, reachable depth, request-rate figures) must match what runs on the default URL. Today it describes the v1 client (10,000-row page, `offset=10000`); the default `/v2/trades` URL runs a cursor walk of 1,000-row pages, up to 20 pages / 20,000 rows. | RP-65, RP-66, RP-66a, EA-54, EA-55, EA-U4 | OPEN |
| FR-07 | Resolve the README/code disagreement on custom URLs. The README says custom proxies "must serve the documented v2 envelope"; the code deliberately sends only a `/v2/trades` path to the v2 client and any other path to the v1 client. Either the README or the selection rule must change. | RP-53 ("custom HTTP(S) proxies must serve the documented v2 envelope"), EA-55, EA-U4 | OPEN |
| FR-08 | Start trade acquisition before the market-metadata crawl finishes; use metadata only to repair outcomes and enrich detection. | RP-71 | DELIVERED |
| FR-09 | Flag a trade whose notional exceeds `DETECTOR_SIZE_VOLUME_THRESHOLD` (default 0.02, strict `>`) of usable 24-hour Gamma volume observed within 600 s. | RP-03, RP-41, EA-33, EA-56 | DELIVERED |
| FR-10 | Document the accepted `DETECTOR_SIZE_VOLUME_THRESHOLD` range as finite and `> 0`. The README says `(0.0, 1.0]`; spec 004 research R03 deliberately allows ratios above 1, and `tests/test_config.py` pins that. The README is wrong, not the code. | RP-61, EA-33, EA-U7 | OPEN (README fix) |
| FR-11 | Apply the niche-market modifier (1.5× size confidence, or 0.20 base) when 24-hour volume is below $50,000, or by category only when no volume was observed. | RP-04, RP-43 | DELIVERED |
| FR-12 | Record low-activity proxy-wallet observations (Polygon nonce below `DETECTOR_FRESH_TRANSACTION_BOUNDARY`, default 5, on trades ≥ $1,000) in the evidence envelope with null confidence and zero score contribution. | RP-05, RP-44, EA-32 | DELIVERED |
| FR-13 | Trace funding transfers for wallets with a fresh-wallet signal and persist them as research context that never changes score, signal count or alert text. | RP-06, RP-45, EA-58, EA-62 | DELIVERED |
| FR-14 | Compute a risk score from the documented immutable weights (size 0.35, niche 0.25, pre-T027 ceiling 0.450; fresh wallet 0.40 and 1.2× two-group bonus apply only post-T027 once qualified), quantized to 0.001, and decide alerts with inclusive `>=` against `DETECTOR_ALERT_THRESHOLD`. | RP-07, RP-40, RP-59, EA-30 | DELIVERED (pre-T027 single-group scoring; post-T027 two-group 1.2× scoring gated on T027 qualification — see `REGISTER.md` `PIT-FR-025`, `PIT-FR-029`, `PIT-FR-101`) |
| FR-15 | Report whether the configured threshold is reachable (`reachable`/`unreachable`, threshold, ceiling) in the startup log, `--config-check` and `/health`. | RP-38, RP-39, EA-43, EA-48, EA-52 | DELIVERED |
| FR-16 | With default configuration, a qualifying trade must be able to produce an alert. Today the default threshold 0.80 is above the attainable ceiling 0.450, so no alert is ever sent on defaults. Meeting this needs an owner decision: lower the default threshold, or qualify the wallet group (T027). | RP-01, RP-08, RP-38, EA-U1, EA-U2, EA-U3 | OPEN |
| FR-17 | Persist every signal-bearing and detector-failure assessment (when `DETECTOR_PERSIST_ASSESSMENTS=true`, the default) with `scoring_algorithm_version = "004.1"` and its evidence document; label older rows `legacy-unversioned`. | RP-48, RP-62, EA-34, EA-61 | DELIVERED |
| FR-18 | Deliver an alert to Discord (webhook embed) and Telegram (MarkdownV2 message) when the corresponding settings are present. | RP-08, RP-58, EA-27, EA-28, EA-29, EA-45, EA-46, EA-59 | DELIVERED (mechanism; see FR-16 for reachability) |
| FR-19 | Deduplicate per channel with `alert:dedup:<channel>:<wallet>:<market>` for `DETECTOR_DEDUP_WINDOW_SECONDS` (default 3600), keep a failed channel eligible for retry, and hold a 60-second `alert:ambiguous:…` claim around every send (45 s logical deadline, renewed while a send is still running). | RP-36, RP-37, EA-31, EA-66 | DELIVERED |
| FR-20 | Document every configuration key the code reads. `DETECTOR_DEDUP_WINDOW_SECONDS` is read and undocumented. | RP-51, EA-31 | OPEN |
| FR-21 | `--dry-run` / `DRY_RUN=true`: process and persist assessments with `delivery_disposition="dry_run"`, make no notification call, and write no deduplication key. | RP-26, RP-35, RP-63, EA-05, EA-36 | DELIVERED |
| FR-22 | *(proposed; spec 004 FR-017)* Alerts must state that heuristic signals support research and are neither proof of illegal activity nor financial advice. The README says so for itself; no alert format includes the sentence. | RP-49, EA-47 | OPEN |
| FR-23 | Keep the README sample alert identical to the formatter's output. | RP-50, EA-44, EA-47 | DELIVERED |
| FR-24 | Provide `--version`, `--config-check`, `--log-level`, `--dry-run`, `--health-port` with the documented meanings and the exit codes 0/1/2/130. | RP-23 to RP-27, EA-01 to EA-07 | DELIVERED |
| FR-25 | Validate configuration and print a redacted summary without starting the pipeline (`--config-check`). | RP-24, EA-03, EA-48 | DELIVERED |
| FR-26 | Accept the deprecated `POLYMARKET_WS_URL` (WebSocket scheme only) and `POLYMARKET_API_KEY` with a warning, and never use either. | RP-56, RP-57, EA-25, EA-26 | DELIVERED |
| FR-27 | Accept one canonical `postgresql+psycopg://` `DATABASE_URL` for application and Alembic; normalize bare `postgresql://` and `postgresql+asyncpg://` with a warning; reject asyncpg query options. | RP-17, RP-82, EA-17, EA-16 | DELIVERED |
| FR-28 | Serve `/live`, `/ready`, `/health` and `/metrics` on `HEALTH_PORT` (default 8080) with the documented status codes and fields. | RP-28 to RP-34, RP-72, EA-49 to EA-53 | DELIVERED |
| FR-29 | Stop cleanly on SIGINT/SIGTERM, running cleanup callbacks. | RP-76, EA-01 | DELIVERED |
| FR-30 | Provide a service probe and a disposable-database migration cycle (`scripts/runtime_services.py`) that never downgrades or drops the configured application database. | RP-15, RP-19, RP-21, EA-10, EA-16 | DELIVERED |
| FR-31 | Provide an on-demand, bounded, aggregate-only live smoke check that makes no request without `--live`. | RP-73, EA-11 | DELIVERED |
| FR-32 | Detect informed money before the market moves (README headline). No component measures lead time over price moves, and the one recall run (T027 Part B run 1) is a FAIL. | RP-01 | OPEN |
| FR-33 | Backtesting and statistical calibration. Disclosed as deferred. | RP-47 | OPEN (deferred by the README) |

## Non-functional requirements

| ID | Category | Requirement | Source | Status |
|---|---|---|---|---|
| NFR-01 | Performance / rate | Bound request rate: at most 30 trade-source attempt starts per rolling 10 s per v2 client (the default path; the v1 client counts but does not cap requests) (below the 300 cited by the spec 001 v2 amendment); default healthy cadence is one cycle per 5 s. Discord sends are paced at 30 per minute; CLOB requests go through a token-bucket limiter. The README's "about 1% of 200 per 10 s" figure is v1-era and must be updated. | RP-65, EA-23, EA-45, EA-57 | DELIVERED (bound); README figure OPEN under FR-06 |
| NFR-02 | Data freshness | `/ready` returns 503 when the trade source has never connected or its last completed fetch is older than the staleness threshold; `/health` and metrics expose last success, last trade and provider lag. | RP-30, RP-72, RP-81, EA-51, EA-52, EA-53 | DELIVERED |
| NFR-03 | Data freshness / completeness | The recovery horizon (default 600 s, 60-3600) bounds identity retention and loss detection; it is not a completeness guarantee, and loss is recorded, not hidden. | RP-66, RP-69, RP-70, EA-24 | DELIVERED |
| NFR-04 | Reliability | Retry transient provider failures with bounded backoff (`degraded`); stop on terminal responses (HTTP 400/401/403/404/410 or incompatible body) with state `failed`. | RP-80, EA-54 | DELIVERED |
| NFR-05 | Reliability | Two concurrent dispatches for one wallet/market/channel never both deliver; an ambiguous send cannot release its claim while still running. | RP-37, EA-66 | DELIVERED |
| NFR-06 | Reliability | A persistence failure must not block the pipeline. Assessment-insert failures are recorded as a processing error (visible in `/health` `last_error`); wallet and funding persistence failures are logged as warnings only. | RP-31, RP-62, EA-52, EA-64 | DELIVERED |
| NFR-07 | Security / secrets | No Polymarket credential is needed or sent. | RP-57, RP-64, EA-26 | DELIVERED |
| NFR-08 | Security / secrets | Credentials and credential-bearing URLs never appear in logs, `/health`, `--config-check`, or validation errors. | RP-32, EA-42, EA-48, EA-52 | DELIVERED |
| NFR-09 | Security / exposure *(proposed)* | The health server binds `0.0.0.0` with no authentication. The README does not say which interface it listens on. The bind address and its exposure must be documented or made configurable. | RP-28, EA-49 | OPEN |
| NFR-10 | Privacy *(proposed)* | Alerts send wallet addresses, market titles, trade sizes and Polygonscan links to Discord and Telegram, third-party services. The README makes no statement about what data leaves the host. That must be documented. | RP-08, EA-45, EA-46, EA-47 | OPEN |
| NFR-11 | Observability | Prometheus metrics for events, stream status, health and the `polymarket_ingest_*` family; logs to stdout with redaction. The README list omits `polymarket_event_latency_seconds` and names the `polymarket_ingest_` family only by prefix. | RP-33, RP-72, EA-42, EA-53 | DELIVERED (doc gap noted) |
| NFR-12 | Observability | `/health` overall status and `polymarket_health_status` come from the same snapshot and cannot disagree. | RP-34, EA-52, EA-53 | DELIVERED |
| NFR-13 | Packaging | Reproducible install from a checkout with `uv sync --locked` against `uv.lock`, uv `>=0.11,<0.12` (CI pins 0.11.26). The package has no console-script entry and is not published; it runs as `python -m polymarket_insider_tracker` from a checkout. | RP-12, RP-16, EA-01 | DELIVERED |
| NFR-14 | Supported Python versions | CPython 3.11, 3.12, 3.13 (`requires-python >=3.11,<3.14`); CI tests all three on Ubuntu 24.04 and 3.13 on macOS 14 arm64 (advisory). | RP-09, RP-10, RP-11 | DELIVERED |
| NFR-15 | Licence | MIT, `LICENSE` file at the repository root. `pyproject.toml` carries no `license` field, so package metadata does not state it. | RP-84 | DELIVERED (metadata gap noted) |
| NFR-16 | Test isolation | Tests and the foundation path never contact Polymarket, Polygon, Discord or Telegram; the smoke check runs only with `--live` and never in tests or CI. | RP-15, RP-73, EA-11, EA-41 | DELIVERED |
| NFR-17 | Test quality | No `unittest.mock`; Redis fakes are checked against real Redis by a shared contract. | RP-20, RP-78 | DELIVERED |
| NFR-18 | Code quality gates | Lock check, Black, Ruff, strict mypy, strict Pyright, Vulture, Complexipy (max 5) via `scripts/verify.py --profile static`. | RP-13, RP-77, EA-09, EA-12 | DELIVERED |
| NFR-19 | Usability | Foundation quick start completes in under 5 minutes, excluding first image download. Individual steps are timed; the full sequence has no recorded timing. | RP-14 | OPEN |
| NFR-20 | Usability | Default local ports must not collide. Compose `ADMINER_PORT` (8080, `--profile tools`) equals the default `HEALTH_PORT` (8080). | RP-79, EA-37, EA-39, EA-U6 | OPEN |
| NFR-21 | Scope | Read-only research and monitoring; no order placement or trade execution code. | RP-83 | DELIVERED |

## Open items

| ID | Short title |
|---|---|
| FR-06 | README describes v1 acquisition, depth and rate figures; default runs v2 |
| FR-07 | README and code disagree on which client a custom URL gets |
| FR-10 | README states a wrong range for `DETECTOR_SIZE_VOLUME_THRESHOLD` |
| FR-16 | Default configuration can never alert (0.80 vs 0.450) |
| FR-20 | `DETECTOR_DEDUP_WINDOW_SECONDS` undocumented |
| FR-22 | Alerts carry no research-only / not-advice statement (proposed) |
| FR-32 | "Detect informed money before the market moves" is unmeasured |
| FR-33 | Backtesting and calibration (deferred) |
| NFR-09 | Health server binds all interfaces without authentication; undocumented (proposed) |
| NFR-10 | No statement of what data is sent to Discord/Telegram (proposed) |
| NFR-19 | "Under 5 minutes" quick start not measured end to end |
| NFR-20 | Default port collision between Adminer and the health server |

## Test-suite state

One full run of the existing suite, recorded on 2026-12-10:

| Item | Value |
|---|---|
| Revision | `49f8770` (this branch adds only these four Markdown files) |
| Python / uv | CPython 3.13.14, uv 0.11.21, `uv sync --locked --all-extras --python 3.13` |
| Command | `uv run --locked python -m pytest -q -o addopts="" -p no:cacheprovider` (no `.env`; no service tests: `RUN_SERVICE_TESTS` unset) |
| Result | **25 failed, 5217 passed, 17 skipped**, 195 warnings, 330 s |

All 25 failures are in repository tooling tests and come from the audit environment, not from
product code. In this sandbox `TMPDIR` points to `.tmp/` inside the checkout, so pytest's temporary
directories land in the working tree:

- `tests/tooling/test_traceability.py` (22 tests): `ValueError: dangling artifact or non-canonical
  path '.tmp/pytest-of-dev/…'`.
- `tests/tooling/test_gate_negatives.py` (2 tests): `scripts/verify.py --profile static` fails its
  `format` gate on files under `.tmp/`.
- `tests/test_harness_isolation.py::test_deterministic_suite_runs_outside_the_repository_checkout`:
  asserts the temporary directory is outside the checkout.

Re-running those three files with `TMPDIR=/tmp/pit-tmp`, after deleting the `.tmp/pytest-of-dev`
directory the first run created, gave **56 passed, 0 failed**. Taken together: 5,242 tests pass and
17 are skipped when `TMPDIR` is outside the checkout.

The suite does not prove the OPEN items above. In particular it runs alert delivery only with
lowered thresholds or hand-built assessments, so a green run says nothing about FR-16.

## Story coverage

Every FR/NFR ID above is reconciled against `specs/story-matrix.json`. Each ID either maps to
stories or states why it is out of story scope. `tests/stories/test_story_index.py` fails on any
drift, in both directions: every story->requirement edge must be mirrored by a
requirement->story edge and vice versa. The OPEN items and FR-06, FR-07, NFR-10 and NFR-20 are
registered as `BLOCKED` clauses and are never reported green. See
[docs/testing/story-matrix.md](../testing/story-matrix.md).

Story coverage as of Row 135 Phase 2 Wave 2 (2026-12-11): 84 clauses, 75 active, 9 blocked
(OPEN-01..09), 0 gap. That wave covered the NFR-06 split (wallet and funding persistence failures
stay warnings, OPS-03.AC-3) and the FR-04 `possible-data-loss` visibility (PIPE-03.AC-3) with
production-assembly stories, along with ambiguous-delivery holds, `/ready` dependency priority and
startup-stage signals. Evidence: [docs/testing/story-gate-verification.md](../testing/story-gate-verification.md).
