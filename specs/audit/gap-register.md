# Brownfield Gap Register

**Audit date**: 2026-09-06
**Upstream anchor**: `main` at `b54dbd3596ab7075ba28676f3194461ae4b48cd5`
**Adoption branch**: `codex/spec-kit-brownfield-adoption`
**Scope**: repository structure, public promises, runtime wiring, dependencies, storage,
tests, CI, current provider contracts, and a safe end-to-end monitoring workflow

## Evidence Baseline

The audit used the current upstream checkout, repository history and issue tracker,
deterministic local commands, and bounded read-only provider probes. No real alert was
sent and no trade was placed.

| Evidence | Result |
|---|---|
| `ruff check src tests` | Pass |
| `ruff format --check src tests` | Fail: `tests/detector/test_size_anomaly.py` |
| `mypy src` | Fail: 5 errors; CI currently ignores this failure |
| Clean `uv sync --all-extras --python 3.11 && uv run pytest -q` on Apple Silicon | 679 passed, 1 skipped, 23 errors because the async database runtime lacks `greenlet` |
| Same test command after diagnostic-only `greenlet` install | 702 passed, 1 skipped |
| Full suite coverage after diagnostic-only install | 88% total; orchestration and database paths remain materially lower |
| Documented PostgreSQL migration command | Fail: no PostgreSQL driver is installed |
| Current public trade source probe | Official public trade query returns wallet-bearing trade rows |
| Configured WebSocket protocol probe | No trade event; subscription envelope does not match the configured channel contract |
| Default primary Polygon endpoint probe | HTTP 401; the documented fallback endpoint responds |
| Latest upstream CI run at the anchor commit | Failed overall because format checking failed |

Primary external references:

- [GitHub Spec Kit guide for existing projects](https://github.com/github/spec-kit/blob/main/docs/guides/existing-projects.md)
- [GitHub Spec Kit agentic SDD workflow](https://github.com/github/spec-kit/blob/main/docs/reference/agentic-sdd.md)
- [Polymarket public trades contract](https://docs.polymarket.com/api-reference/core/get-trades-for-a-user-or-markets)
- [Polymarket API rate limits](https://docs.polymarket.com/api-reference/rate-limits)
- [Polymarket Market WebSocket contract](https://docs.polymarket.com/api-reference/wss/market)
- [Polymarket changelog](https://docs.polymarket.com/changelog/predictions)
- [SQLAlchemy asynchronous installation notes](https://docs.sqlalchemy.org/en/20/orm/extensions/asyncio.html#asyncio-platform-installation-notes-including-apple-m1)
- [Latest failed upstream CI run](https://github.com/pselamy/polymarket-insider-tracker/actions/runs/27736522053)
- [Open issue #93](https://github.com/pselamy/polymarket-insider-tracker/issues/93)

## Severity and Disposition

- **Blocker**: the advertised primary workflow cannot run or cannot receive the data it needs.
- **High**: the workflow can report success while materially failing, can suppress a valid alert,
  or makes an important public promise that the runtime does not implement.
- **Medium**: reproducibility, support, or documentation is misleading but does not alone stop all use.
- **Disposition**: every gap maps to a proposed slice or an explicit deferral. “Document” means align
  the public contract with verified behavior, not hide a defect.

## Gap Inventory

| ID | Severity | Layer | Observed gap | Evidence | Proposed disposition |
|---|---|---|---|---|---|
| G-001 | Blocker | Ingestion | The configured endpoint and subscription envelope implement different protocols, so the tracker does not receive the wallet-bearing trade events its pipeline requires. | `.env.example`, `config.py`, `ingestor/websocket.py`; official Market WebSocket contract; live-safe probe | Slice 001 → Implemented in slice 001 (local commit on `feat/slice-001-implementation-agy`, unmerged, review pending): `TradePoller` polls the documented public trades query and the WebSocket handler is deprecated; live smoke reachable with 0 invalid rows. **Open** until the identity-tuple decision in [slice 001 smoke evidence](../001-supported-trade-ingestion/evidence/smoke.md) is recorded and the PR merges. |
| G-002 | High | Public contract | README names a second WebSocket host, while settings and tests default to the CLOB Market channel; neither current contract supports the implemented anonymous `activity/trades` subscription. | `README.md`, `.env.example`, `config.py`, tests | Slice 001 → Implemented in slice 001 (local commit on `feat/slice-001-implementation-agy`, unmerged, review pending): `POLYMARKET_WS_URL` has no default, warns, and is never used; README, `.env.example`, config, and tests agree on `POLYMARKET_TRADES_*`. **Open** until merged. |
| G-003 | High | Provider drift | Current Polymarket documentation limits RTDS to comments and crypto prices. The code depends on a legacy activity-trade topic. | Official changelog dated 2026-01-16 | Slice 001 → Implemented in slice 001 (local commit on `feat/slice-001-implementation-agy`, unmerged, review pending): acquisition no longer depends on the legacy activity topic. **Open** until merged. |
| G-004 | High | Startup | Trade ingestion waits for a full sequential market metadata crawl. A report in issue #93 shows 85,594 markets taking 204.35 seconds before the failed connection attempt. | `metadata_sync.py`; issue #93 screenshot | Slice 001 → Implemented in slice 001 (local commit on `feat/slice-001-implementation-agy`, unmerged, review pending): the poller task starts before the metadata crawl, which runs as a tracked background task (`tests/test_pipeline.py::TestIngestionWiring`). **Open** until merged. |
| G-005 | High | Ingestion correctness | Repeated reads, overlapping time windows, equal timestamps, restarts, and provider caching have no specified replay or duplicate-processing contract. | Current stream-only implementation; official trade query pagination/window contract | Slice 001 → Implemented in slice 001 (local commit on `feat/slice-001-implementation-agy`, unmerged, review pending): composite identity, durable Redis boundary, proof rule, recovery page, `possible-data-loss`, loss events, deterministic replay/restart tests. **Open**: live evidence shows the provider back-fills `outcomeIndex`, so the approved identity tuple is unstable for newest rows; decision requested in the smoke evidence. |
| G-006 | Medium | Compatibility | `POLYMARKET_WS_URL` is a public setting, but a supported replacement source needs a deliberate migration/deprecation path rather than silent reinterpretation. | README/config/tests | Slice 001 → Implemented in slice 001 (local commit on `feat/slice-001-implementation-agy`, unmerged, review pending): deprecation window with `WebSocketSettingDeprecationWarning` at load and `--config-check`, scheme validation unchanged, `TradeStreamHandler` warns on construction. **Open** until merged. |
| G-007 | Blocker | Setup/database | The documented `DATABASE_URL` migration command cannot import a PostgreSQL driver. The running pipeline creates an async engine from the same sync-style URL. | `.env.example`, `alembic/env.py`, `storage/database.py`; reproduced `ModuleNotFoundError: psycopg2` | **Closed by slice 002**: locked Psycopg 3, canonical URL normalization, Alembic, async query, and disposable real-PostgreSQL proof; see [verification](../002-reproducible-runtime/evidence/verification.md). |
| G-008 | Blocker | Dependencies | A clean Apple Silicon install omits `greenlet`, causing 23 async database test errors. SQLAlchemy documents the async extra as the portable installation contract. | `pyproject.toml`; clean test run; SQLAlchemy official docs | **Closed by slice 002**: `sqlalchemy[asyncio]` locks `greenlet` on every supported interpreter; all Apple/Linux matrices pass; see [verification](../002-reproducible-runtime/evidence/verification.md). |
| G-009 | High | CI | The latest main build is red because the repository is not format-clean. | CI run 27736522053; local format check | **Closed by slice 002**: the formatter delta is applied and the blocking static job is green; see [CI evidence](../002-reproducible-runtime/evidence/verification.md#github-actions-evidence). |
| G-010 | High | Type safety | Strict type checking has five current errors and is explicitly non-blocking in CI. | `mypy src`; `.github/workflows/ci.yml` | **Closed by slice 002**: all five concrete errors are fixed, strict mypy reports 42 clean source files, and CI fails closed; see [verification](../002-reproducible-runtime/evidence/verification.md). |
| G-011 | High | Version support | Metadata promises every Python version from 3.11 upward, while CI validates only 3.11 and a default local sync selected 3.13 without an explicit support contract. | `pyproject.toml`; CI workflow; local setup | **Closed by slice 002**: metadata, lock, docs, local evidence, and blocking Linux jobs agree on Python 3.11/3.12/3.13; 3.10 and 3.14 are rejected; see [verification](../002-reproducible-runtime/evidence/verification.md). |
| G-012 | High | Migration verification | CI starts PostgreSQL and Redis but unit tests use fakes/SQLite; migrations and the documented database driver are not exercised against the service. | CI workflow and test fixtures | **Closed by slice 002**: local and blocking Linux service gates probe pinned real services and prove upgrade/downgrade/re-upgrade plus cleanup in a disposable database; see [verification](../002-reproducible-runtime/evidence/verification.md). |
| G-013a | Medium | Quick-start setup | “Only database and Redis” and “under two minutes” are not reproducible because required database dependencies are absent. | README plus G-007/G-008 | **Closed by slice 002**: the locked non-destructive foundation path is documented and completed from an uncached clean checkout in 92s under the approved five-minute boundary; see [timing evidence](../002-reproducible-runtime/evidence/verification.md#clean-checkout-timing). |
| G-013b | High | Quick-start operation | The documented first run cannot reach useful monitoring promptly because ingestion is invalid and startup blocks on metadata. | README plus G-001/G-004 | Slice 001 → Implemented in slice 001 (local commit on `feat/slice-001-implementation-agy`, unmerged, review pending): first run anchors within one cycle and delivers within the next; startup does not wait for the crawl. **Open** until merged and the services profile runs. |
| G-014 | High | Readiness | `--config-check` validates shapes and notification presence, then says “ready to run” without reaching the database, Redis, Polygon, or trade source. | `__main__.py` | **Closed by slice 003**: `--config-check` clarified as offline syntax/structure validation; live readiness separated into `/ready` HTTP endpoint probing database, Redis, and ingestion; see [verification](../003-safe-observable-operation/evidence/verification.md). Round-3 follow-up (2026-09-11): recoverable `degraded`/`possible-data-loss` ingestion now surfaces as a `degraded` component with its error (never `up`), readiness fails only for `down` components per FR-002, and stream staleness follows acquisition progress so a quiet market stays healthy. Round-4 follow-up (2026-09-11): readiness now gates on a recent **successful** acquisition — a running poller that never reached the source (or whose last completed fetch is stale) reports `down` and fails readiness, and acquisition freshness reflects completed fetches, never request starts. |
| G-015 | High | Health | Health/metrics code exists but is not wired into the pipeline; `--health-port` is parsed and ignored. | `ingestor/health.py`, `pipeline.py`, `__main__.py` | **Closed by slice 003**: Health HTTP server (`/live`, `/ready`, `/health`, `/metrics`) wired into `Pipeline` lifecycle; `--health-port` flag override implemented; see [verification](../003-safe-observable-operation/evidence/verification.md). |
| G-016 | High | Failure propagation | A terminal background ingestion failure increments an error counter but leaves the pipeline in `RUNNING`; the CLI can wait forever while monitoring nothing. | `pipeline.py` | **Closed by slice 003**: Background worker failure transitions pipeline to `PipelineState.ERROR`, sets stop event, and main CLI exits with code 1 (`EXIT_ERROR`); see [verification](../003-safe-observable-operation/evidence/verification.md). |
| G-017 | High | External defaults | The default primary Polygon endpoint currently returns HTTP 401, preventing default wallet profiling until retries/fallback and contradicting a no-key quick start. | `config.py`, README, bounded JSON-RPC probe | **Closed by slice 003**: Default Polygon RPC URL set to `https://polygon-rpc.com`; strict URL parsing rejects invalid schemes; see [verification](../003-safe-observable-operation/evidence/verification.md). |
| G-018 | High | Effect safety | A threshold-passing dry run sets the delivery dedup key before delivery is skipped, so a later real run can suppress the alert. | `detector/scorer.py` then `pipeline.py` ordering | **Closed by slice 003**: `RiskScorer` decoupled from Redis deduplication; `dry_run` mode records 0 Redis keys and 0 channel deliveries, recording `dry_run` disposition; see [verification](../003-safe-observable-operation/evidence/verification.md). Phase-3 follow-up (2026-09-11): the residual check-then-send race on the delivery keys is closed by an atomic in-flight claim (`SET NX EX` on the ambiguity key with the dedup key re-checked under the claim); concurrent dispatches of one identity can no longer both deliver. Round-3 follow-up (2026-09-11): the claim now carries a unique ownership token released only by compare-and-delete, and every channel send is bounded below the claim lease, so lease expiry can neither permit a concurrent duplicate send nor let a stale owner delete a newer claim. Round-4 follow-up (2026-09-11): the send deadline is logical — a cancellation-resisting send is classified ambiguous at the deadline while a background guard renews the owned claim until the send truly terminates, so the claim cannot expire mid-flight and a late result is never recorded as delivered. |
| G-019 | High | Effect safety | A failed multi-channel delivery also retains the dedup key, suppressing retry for the configured window. | scorer/pipeline/dispatcher ordering | **Closed by slice 003**: Channel-scoped delivery tracking in `AlertHistory` (`alert:dedup:<channel>:<wallet>:<market>`); failed channels remain eligible for retry while successful channels deduplicate; see [verification](../003-safe-observable-operation/evidence/verification.md). |
| G-020 | Medium | Ownership | `AlertHistory` and `RiskScorer` implement separate dedup concepts, but only the scorer path is live, obscuring the authoritative delivery lifecycle. | `alerter/history.py`, `detector/scorer.py`, `pipeline.py` | **Closed by slice 003**: Deduplication unified in `AlertHistory` and `AlertDispatcher`; `RiskScorer` is purely compute-only with zero Redis operations; see [verification](../003-safe-observable-operation/evidence/verification.md). |
| G-021 | High | End-to-end evidence | There is no deterministic test that drives a trade through ingestion, enrichment/profiling, detection, scoring, persistence, and safe delivery suppression. | Test inventory; orchestration coverage | **Closed by slice 003**: Deterministic end-to-end integration tests in `tests/integration/test_end_to_end.py` exercise complete pipeline from ingestion to alerting and dry-run suppression; see [verification](../003-safe-observable-operation/evidence/verification.md). |
| G-022 | High | Detection dataflow | Market daily volume is cached, but the live pipeline does not pass it into size analysis; real volume impact is therefore always zero and niche classification can fall back to “unknown.” | `metadata_sync.py`, `size_anomaly.py`, `pipeline.py` | **Implemented pre-T027 by slice 004; live verification pending (T018, awaiting external authorization)**: `GammaVolumeRefresh` (`ingestor/gamma_volume_refresh.py`) and `VolumeStore` (`ingestor/volume_store.py`) decouple Gamma 24h volume acquisition stamps (600 s recency rule, 1,200 s TTL) from CLOB metadata sync; `SizeAnomalyDetector` (`detector/size_anomaly.py`, `detector/volume_state.py`) classifies all 8 volume states (`available`, `unavailable`, `unqualified`, `missing`, `invalid`, `nonpositive`, `invalid_time`, `stale`) without fabricating measured zero (`volume_impact_measured` is `None` when unmeasured); persistence stores `NULL` for unmeasured `volume_impact`/`book_impact` (`pipeline.py`, `assessment_row.py`); and `AlertFormatter` (`alerter/formatter.py`, `alerter/_volume_comparison.py`) renders the truthful `Size vs 24h volume` line; live Gamma probe T018 remains pending external authorization; see [implementation-validation](../004-truthful-detection-contract/evidence/implementation-validation.md). |
| G-023 | High | Signal semantics | README promises wallet age under 48 hours, but for nonzero nonces the Polygon client cannot discover the first transaction without an indexer; the live decision is generally nonce-based with age unknown. | README, `profiler/chain.py`, `profiler/analyzer.py`, fresh-wallet detector | **Closed in pre-T027 posture by slice 004**: `FreshWalletDetector` classifies unknown-age low-activity wallets (`nonce < B`, default `B = 5` via `DETECTOR_FRESH_TRANSACTION_BOUNDARY`) as `LOW_ACTIVITY_UNKNOWN_AGE` with zero age bonus; in the shipped pre-T027 `004.1` envelope (`wallet_group_status = unqualified_pre_T027`), the wallet group is recorded as a non-scoring observation with `confidence: null`, `factors: {}`, and `0.0` score contribution while `AlertFormatter` and persisted DTOs normalize under `specs/004-truthful-detection-contract/data-model.md` §2a without claiming wallet age; the exact-`0.50` unknown-age scoring confidence rule is deferred to post-T027 (`T009c` post-T027 / follow-up `O6`; [implementation-validation](../004-truthful-detection-contract/evidence/implementation-validation.md)). |
| G-024 | High | Scoring contract | README and the tracked skill document a default threshold of 0.6; runtime and changelog use 0.80. | README, docs skill, config/scorer/changelog | **Closed by slice 004**: `DEFAULT_ALERT_THRESHOLD = 0.80` (inclusive `>=`, quantized to `0.001`) is consistent across `detector/scorer.py`, `config.py`, `.env.example`, `README.md`, and `CHANGELOG.md`; per-assessment effective thresholds and `004.1` evidence envelopes are persisted and reconstructable (`detector/evidence_document.py`, `assessment_row.py`); and `alert_path_report` (`detector/alert_path.py`, `ingestor/alert_path_health.py`) discloses the pre-T027 default posture (`unreachable`, ceiling `0.450` at threshold `0.800`) on startup log, `--config-check`, and `/health`; see [implementation-validation](../004-truthful-detection-contract/evidence/implementation-validation.md) and [reachability](../004-truthful-detection-contract/evidence/reachability.md). **Qualification:** the SC-005 display requirement (effective threshold rendered on alert surfaces) is INCOMPLETE; T019a stays unticked in [tasks.md](../004-truthful-detection-contract/tasks.md) until it is met. |
| G-025 | High | Scoring contract | The 3+ signal bonus is unreachable because the live signal bundle counts at most fresh-wallet and size-anomaly signals; niche only contributes weight, not signal count. | `detector/scorer.py` | **Closed by slice 004**: Unreachable 3+ signal bonus branch is removed from `RiskScorer.calculate_weighted_score` (`detector/scorer.py`) while retaining the neutral `multi_signal_bonus_3: 1.0` key in `004.1` scoring-config envelopes for schema compatibility; in the pre-T027 one-scoring-group posture `signals_triggered <= 1` with bonus `1.0` (two-group `1.2` bonus gated on T027); see [implementation-validation](../004-truthful-detection-contract/evidence/implementation-validation.md). |
| G-026 | High | Capability wiring | `SniperDetector` has isolated tests but is not instantiated by the pipeline; “ML + heuristics” presents it as operational. | detector package/tests vs `pipeline.py` | **Closed by slice 004**: `SniperDetector` (`detector/sniper.py`, `detector/__init__.py`) is explicitly documented and tested as an experimental library module not instantiated by the live pipeline (`README.md`, `tests/detector/test_capability_consistency.py`); see [implementation-validation](../004-truthful-detection-contract/evidence/implementation-validation.md). |
| G-027 | High | Capability wiring | Funding chains are traced and stored only after a fresh-wallet signal; funding suspiciousness is absent from scoring, persisted risk inputs, and alert output despite the public “funding chain analysis” claim. | `pipeline.py`, signal/assessment models, README | **Closed by slice 004**: `FundingTracer` (`profiler/funding.py`, `profiler/__init__.py`) is explicitly documented and tested as best-effort research enrichment that never affects `RiskScorer` scores, signal counts, or `AlertFormatter` alert wording (`README.md`, `tests/detector/test_capability_consistency.py`); see [implementation-validation](../004-truthful-detection-contract/evidence/implementation-validation.md). |
| G-028 | Medium | Research claims | Changelog describes stored assessments as ground truth for future backtests and implies backtest scripts, but no backtest workflow exists in the repository. | CHANGELOG and file inventory | **Closed / Deferred by slice 004**: `README.md` and `CHANGELOG.md` explicitly mark executable backtesting and calibration workflows as deferred (separate future specification required per Proposed Deferrals), no `--backtest` or `--calibrate` CLI options exist, and persisted `004.1` `risk_assessments` rows are documented as future-compatible research storage (`tests/detector/test_capability_consistency.py`); see [implementation-validation](../004-truthful-detection-contract/evidence/implementation-validation.md). |
| G-029a | Medium | Ingestion documentation | The old prediction-market skill repeated the obsolete WebSocket ingestion contract. | [Pruning decision and historical source](docs-pruning.md) | **Closed by documentation-pruning PR**: obsolete draft removed; runtime ingestion gaps remain open. |
| G-029b | Medium | Detection documentation | The old prediction-market skill repeated stale threshold, signal-count, and operational-capability claims. | [Pruning decision and historical source](docs-pruning.md) | **Closed by documentation-pruning PR**: obsolete draft removed; runtime detection gaps remain open. |
| G-030a | Medium | Configuration diagnostics | Issue #93 contains a source URL with both `wss://` and `https://`; current validation would accept or poorly diagnose similar malformed-but-prefixed values. | GitHub issue #93 | **Closed by slice 003**: Strict URL parsing rejects malformed schemes like `wss://https://` without leaving unhandled exceptions; see [verification](../003-safe-observable-operation/evidence/verification.md). |
| G-030b | High | Ingestion/startup | Issue #93's deeper obsolete-protocol and 204.35-second blocking-startup symptoms remain reproducible concerns independent of the malformed user value. | GitHub issue #93 plus code trace | Slice 001; no issue mutation before review → Implemented in slice 001 (local commit on `feat/slice-001-implementation-agy`, unmerged, review pending): obsolete protocol replaced and blocking startup removed; issue #93 untouched. **Open** until merged. |
| G-031 | Blocker | Source coverage | The public trades query is newest-first and bounded to two reachable 10,000-row pages. Aggregate probes found full pages for short windows, ineffective time bounds, and only 320–440 seconds of reachable history across both pages. Without saturation and boundary detection, polling can silently lose trades; the 10-minute horizon cannot be a completeness guarantee. | Official pagination contract plus six bounded aggregate records in slice 001; no wallet data retained | Slice 001 plan defines a complete-through boundary and visible loss path; remains open pending Patrick's contract approval and implementation evidence. → Implemented in slice 001 (local commit on `feat/slice-001-implementation-agy`, unmerged, review pending): Patrick approved the horizon contract on 2026-09-10; boundary proof, recovery page, `possible-data-loss`, and loss events are implemented and tested; the live twelve-cycle run tripped stop-gate condition 3 because of the provider's `outcomeIndex` placeholder, not page depth. **Open** pending the identity-tuple decision. |
| G-032 | High | Detection coverage | The public trades query defaults to `takerOnly=true`; `takerOnly=false` produces multiple distinct wallet observations per transaction. | Official parameter contract plus bounded aggregate probe | Slice 001 recommends explicit all-participant default with composite identities; remains open pending Patrick's approval and implementation. → Implemented in slice 001 (local commit on `feat/slice-001-implementation-agy`, unmerged, review pending): `POLYMARKET_TRADES_COVERAGE=all` sends `takerOnly=false` by default; `taker-only` is explicit; separate boundary namespaces per mode. **Open** until merged. |
| G-033 | High | Storage contract | Slices 003 and 004 both require new delivery dispositions, evidence availability, and reproducibility fields in persisted assessments. Without one owned target schema, independent plans will create migration churn and incompatible records. | Specs 003 FR-012 and 004 FR-003; current risk-assessment schema | **Closed by slice 003**: Alembic migration `003_safe_observable_operation` defines unified schema with delivery disposition, evidence, and reproducibility fields; see [verification](../003-safe-observable-operation/evidence/verification.md). Phase-3 follow-up (2026-09-11): pre-existing rows backfill as `delivery_disposition='unrecorded'` (not a false `dry_run`), and scoring decides at the persisted NUMERIC(4,3) precision so stored records replay the decision. Round-3 follow-up (2026-09-11): runtime weight configuration was removed entirely (weights are constants of `SCORING_ALGORITHM_VERSION` = 003.1), so every stored record maps to exactly one algorithm; a `detector_failure` skip disposition durably explains rows whose evidence is absent because detection failed. Round-4 follow-up (2026-09-11, Patrick's schema decision): the schema now persists `scoring_algorithm_version` (legacy rows backfilled as `legacy-unversioned`) and the canonical per-row `scoring_config`; the deprecated `weights=`/`set_weights()` API is restored for one compatibility window with per-row replayability; and qualifying assessments are persisted as pending rows before any delivery work, closing the computation-to-persistence loss window. Round-10 follow-up (2026-09-11, GPT-6 `REVISE` at `2d5dcc6`): the upstream exception-bearing diagnostics identified as release blockers (profiler token-balance/cache sinks, chain cache/retry sinks, detector metadata-fetch sink, detector batch handlers) are sanitized through the central redaction policy, and the central policy is fail-closed on credential-bearing endpoint paths; regression proof and re-verification are appended in [verification §11](../003-safe-observable-operation/evidence/verification.md). | Round-12 follow-up (2026-09-11, Fable `REVISE` at `76bd4a56`): the sibling ingestion-side sinks the round-11 report proved reachable (trades-source path credentials into poller logs via `redacted_url`/`redact_error`; `metadata_sync.py` f-string sinks and raw `stats.last_error`; publisher/clob/gamma/health/dispatcher/shutdown raw-exception interpolations; deprecation-fenced websocket log/store sites; `__main__.py` pipeline-failure message line) are sanitized through the same central policy, the `@`-in-path fallback bypass is closed, and bare query tokens are fail-closed; §11's over-broad "already redact" sentences are superseded by the per-sink dispositions in [verification §12](../003-safe-observable-operation/evidence/verification.md). Separately dispositioned as not changed with call-path evidence: `observation_boundary.py:130` (field names only), `publisher.py:308` (membership test, never emitted), `dispatcher.py:448-452` (exception class name only), channel response bodies (delivery-side, no configured-credential URL on path), health timeout strings (static text). The `__main__` raw-traceback limitation is honestly recorded. Round-18 follow-up (2026-09-11, escalated Fable correction at `99854bf4`): two round-12 acceptances are superseded — channel response bodies (Discord `response.text`, Telegram `error_code`/`description`/`retry_after`) are now redacted through the channel `_redact` layered over central `redact_text`, and the userinfo/bracket invalid-port exemptions in both `redaction.py` and `config.py` are removed so a port-position token fails closed in every netloc shape; the sibling-logger `exc_info` gap is closed by installing `_RedactingLogFilter` on the console handler in `configure_logging`. The round-18 findings file was unreadable from the round-19 writer session, whose class-keyed, execution-blocked state is recorded in [verification §15](../003-safe-observable-operation/evidence/verification.md); the round-20 completion lane read the findings file, mapped every numbered N-R18 finding to a disposition, closed the remaining defects (central fail-closed exception-message rendering across all message/status sinks, hardened poller port mask, real `httpx.InvalidURL` boundary, release-claim failure coverage, corpus tightening, CLI failure-class mislabel), and verified everything fresh — static/compatibility/services profiles, isolated 3.11/3.12 suites, real-Redis contract, disposable-database migrations, and regression-red controls on the parent — see [verification §16](../003-safe-observable-operation/evidence/verification.md). Round-21 follow-up (2026-09-11, escalated Fable correction at `038bac61`): §16's “central fail-closed exception-message rendering across all message/status sinks” sentence is corrected by appended evidence — the poller's two central failure sinks (`_degrade`/`_fail`) still stringified through `redact_error(str(exc))` and are only now argument-aware via `redact_failure()`; the accepted quoted/whitespace endpoint class is closed consistently between validation, whole-value, and text redaction (`is_scannable_url_text` invariant); channel response echoes are masked per credential component in every escaped/encoded/bare spelling; exception-graph sanitization is cycle-safe and fail-safe; and the prohibited `Pipeline` subclass doubles are replaced by real-boundary injection — dispositions, regression-red proof, and fresh full verification are appended in [verification §17](../003-safe-observable-operation/evidence/verification.md). Round-23 follow-up (2026-09-11, Claude Fable 5 correction at `c4bb3da5`): the GPT-6 REVISE findings at that head are closed — untrusted channel response text (Discord bodies, Telegram `error_code`/`description`/`retry_after`) is withheld from logs entirely instead of enumerated-replacement masked, with only validated plain integers and finite retry delays surviving; `url_credential_components` additionally derives decoded path components and individual query tokens; channel transport errors render through the shared argument-aware `redact_failure_with_secrets()`; `redact_exception_message` is total (hostile `args`/`__str__` collapse to the fixed placeholder at every entry point); and the deprecated weights API restores the pre-slice empty-mapping default fallback and missing-key zero contributions while `scoring_config` records the implied zeros explicitly. Red/green regression proof, independent-probe reruns (18/18), and fresh full verification are appended in [verification §18](../003-safe-observable-operation/evidence/verification.md). Round-25 follow-up (2026-09-11, Claude Fable 5 correction at `f7c425f0`): the GPT-6 REVISE findings at that head are closed — the shared console boundary discards cached `record.exc_text` so an earlier handler's formatter cache can no longer re-emit the raw exception rendering past the sanitized clone (exception-only preformatted records keep their message, cached text withheld); `validated_retry_delay` converts through an overflow-safe path so a JSON integer beyond float range takes the fixed 1.0s fallback instead of escaping both channels' HTTP-error handling as `OverflowError`; and a sole nonempty dict used as a positional logging argument is classified against the record's format string and collapses to the placeholder (keys included) unless the format is genuinely `%(name)s`-only, which keeps redacted named diagnostics rendering. Huge-but-float-representable retry delays remain a pre-existing unbounded-delay class, recorded here for separate hardening. Red/green regression proof (11 parent reds from the review's probes, 11 parent reds from the new native tests), the 38/38 probe rerun, and fresh full verification are appended in [verification §19](../003-safe-observable-operation/evidence/verification.md). |
| G-034 | High | Test quality | Baseline test suite relied on `unittest.mock` across 22 test files with 301 constructors and 52 interaction assertions. | Test inventory and [merge evidence](../002-reproducible-runtime/evidence/agent-guidance.md) | Closed by approved PR117, merged as `357c350`; all nine main-CI jobs passed in run `34308759971`. Working fakes, shared Redis contracts and AST enforcement are live; unrelated product gaps remain open. |

## Proposed Slice Map

| Execution order | Specification | Owns | Explicitly does not own |
|---|---|---|---|
| 1 | `002-reproducible-runtime` | G-007–G-012, G-013a, and G-034 | Product behavior beyond setup, migrations, required checks, and test-double quality |
| 2 | `001-supported-trade-ingestion` | G-001–G-006, G-013b, G-030b, G-031, and G-032; G-029a is closed | Scoring changes; authenticated/private feeds; trading |
| 3 | `003-safe-observable-operation` | G-014–G-021, G-030a, and G-033 | New detector algorithms; real notification smoke tests |
| 4 | `004-truthful-detection-contract` | G-022–G-028; G-029b is closed; consumes G-017/G-032/G-033 outcomes | New uncalibrated scoring signals; backtesting; trading recommendations |

The numeric feature prefix records specification creation order, not execution order. Before every
Spec Kit command, the operator MUST activate the intended slice explicitly via
`SPECIFY_FEATURE_DIRECTORY=specs/<feature-directory>`; the ignored local `.specify/feature.json`
pointer MUST NOT be trusted across slices or clones.

## Proposed Deferrals

| Item | Rationale | Owner / revisit gate |
|---|---|---|
| Backtesting and calibration workflow | No executable workflow exists and implementing a trustworthy one requires an outcome dataset, evaluation horizon, and cost model that are not present. Stored assessments remain future-compatible. | Patrick; separate approved specification |
| Sniper-cluster signal in live scoring | The library exists, but its live data, state retention, calibration, false-positive, and replay contracts are undefined. Calling it operational would be misleading. | Patrick; separate approved specification after core convergence |
| Funding-chain contribution to risk score | Funding is useful research context, but there are no approved weights or validated labels. Keep it as persisted enrichment until calibrated. | Patrick; separate approved specification |
| Book-depth impact in core scoring | A complete all-market depth contract would expand ingestion substantially. Daily volume can make current size scoring truthful without that expansion; unavailable book depth must be explicit. | Patrick; consider after supported ingestion is stable |
| Real Discord/Telegram smoke delivery | The constitution forbids it without explicit authorization. Deterministic fakes and dry-run evidence are sufficient for these slices. | Patrick; optional manual release check |
| Indexer-backed wallet age | Wallet age is recoverable through an additional history/indexer provider, but that adds a new external contract, credential/rate-limit decisions, and failure modes. The core will label unknown age honestly first. | Patrick; separate approved specification after core convergence |
| Python 3.14+ support | The currently declared open upper bound is unverified. Newer minors enter the supported matrix only after locked installation and required gates pass. | Patrick; revisit when the dependency matrix is green on the new minor |

## Verified Non-Gaps and Boundaries

- Both existing migrations define downgrade functions; the gap is that supported-driver execution is untested.
- Secrets are represented with secret-aware configuration fields and the printed summary redacts URL passwords.
- The public trade endpoint currently returns the wallet, market, side, price, size, timestamp,
  outcome, asset, and transaction fields needed by the existing trade model.
- The Market WebSocket is a valid public source for order-book and last-price events, but its
  documented last-trade event does not contain the trader wallet required by this product.
- The codebase contains substantial unit coverage. The gap is behavioral integration and required
  environment coverage, not absence of tests.
- Trading execution, UI work, monetization, and accusations of actual insider conduct remain outside scope.

## Agent Guidance Follow-up

**AG-G001 — root contributor/agent guidance**: Patrick requested a separate root `AGENTS.md` to
codify the approved Spec Kit, safety, quality, test-double, and review practices. Owner: Codex;
scope: slice 002 documentation only. Status: implemented, locally verified, and independently
reviewed after reconciliation with merged PR117; publication and merge remain pending. Acceptance and source mapping are in
[the guidance contract](../002-reproducible-runtime/contracts/agent-guidance.md); completion evidence
belongs in `specs/002-reproducible-runtime/evidence/agent-guidance.md`. The mocks-to-fakes migration
remains a separate work item and is not closed by this document.

## Audit Limitations

- Provider behavior was checked with short, read-only probes on 2026-09-06; no availability promise
  can eliminate future external drift. One aggregate-only five-second trade probe saturated a 10,000-row
  response and found returned timestamps outside the requested bounds, so source-window assumptions now
  require explicit feasibility, saturation, ordering, and loss detection before implementation.
- No production credentials, private endpoints, real webhook destinations, or production data stores
  were used.
- The issue #93 screenshot is evidence of a historical run, not proof that every current user has the
  same malformed environment value.


## T5 / R07-G1 receipt-binding correction — 2026-09-12

The independent probe on `62f5b1e13aa88327b569acf99ff644c6c8e76c41` accepted
unexecuted/file/skipped credit, wrong manifest identity, and deleted/rewritten
ledger history. Those historical JSON rows and manifests remain unchanged; they
are not current pass evidence. The bounded correction requires validator-owned
pytest execution with actual collected IDs and phase outcomes, operator-configured
expected revision checked against real Git HEAD/tree and working input bytes, and
an immutable Git history prefix (including later committed additions). See slice
002 `contracts/traceability.md` and `tests/tooling/test_traceability.py`.

The 34 focused cases, native static/cognitive <=5 and separate cyclomatic <=10,
full supported-version compatibility and owned loopback-service receipts are
recorded in `/home/dev/dispatch-state/pm-t5-binding-fix-r2-20260912-sweep1331/`.
Current receipt documents are written externally after the actual candidate commit,
so no ledger invents its final hash. Status: locally implemented candidate; fresh
independent review remains required. This does not reopen slice 003 or close T3,
T4, T6, T7, T8, release, or remote-CI acceptance.

T5 R2 follow-up: source fingerprints alone did not establish equality with the
configured committed revision when the worktree was dirty. Exact-head credit now
also requires clean committed inputs before/after execution. A recomputed caller
manifest for a modified harness fails the added regression. The preceding local
candidate is preserved as an immutable commit; this is its bounded correction.

T5 R2-INDEX/R2-IGNORED follow-up: `git status` and `ls-files
--exclude-standard` are blind to assume-unchanged/skip-worktree dirty bytes and
to ignored untracked tests. Claimed tests must now be regular committed blobs
whose working bytes equal `git show HEAD:<path>`, and the full committed tree
is byte-compared before/after validator-owned execution. Ignored side-effect
files stay non-blocking. Regressions cover both index flags and an ignored
`tests/.cache/` test; valid execution and ledger history are preserved.

T5 R1-CI-HISTORY follow-up: the blocking Linux compatibility matrix and advisory
Apple compatibility job now request full Git history from the pinned checkout action.
A workflow-bound regression proves the fail-closed validator rejects a real depth-1
local checkout without the immutable baseline, then accepts the same ledger history
after local history restoration. The validator and historical ledgers are unchanged.
Fresh local static cognitive <=5, separate cyclomatic <=10, Python 3.11/3.12/3.13
compatibility, and private loopback PostgreSQL/Redis 7 service gates passed. This is
a local correction candidate; remote CI, independent review, approval, publication,
merge, and main verification remain pending.

## Row 135 Phase 1 — executable story matrix (2026-12-11)

`specs/story-matrix.json` registers 44 stories and 79 acceptance clauses: 67 active and 12
blocked or gap. The fail-closed story gate certifies them only from executed JUnit results, in
two configurations: `hermetic` (compatibility profile) and `services` (services profile, CI
`services` job). See [docs/testing/story-matrix.md](../../docs/testing/story-matrix.md).

This entry records new evidence only. It does not close any G-0xx gap. The clauses that stay
visibly `BLOCKED` are:

- OPEN-01..09, covering OPEN-1..5 from `docs/requirements/REQUIREMENTS.md` and FR-06, FR-07,
  NFR-10, and NFR-20. Owner is Patrick / repo owner; target 2027-01-15.
- OPS-02.AC-4 (ambiguous-delivery observability), OPS-03.AC-3 (wallet/funding warnings), and
  PIPE-03.AC-3 (`possible-data-loss` visibility). Owner is the story-suite owner (Row 135
  Phase 2).

Recorded observation for owner triage: under a fake clock that outruns the real 5-second
periodic ingestion probe, `/health` can report a quiet market's stream as stale until a `/ready`
probe syncs the acquisition time (API-07.AC-2 note in the matrix). The story test probes
`/ready` each cycle the way an orchestrator would. No product behavior was changed.

Local evidence: the hermetic gate passed (54 collected, 54 executed). A services run pointed at
unreachable ports failed closed: 0 skipped, Redis connection errors, gate exit 1. The real
PostgreSQL/Redis certification runs only in the CI `services` job and was not executed locally.

## Row 135 Phase 2 Wave 2 — story gate hardening and remaining gap clauses (2026-12-11)

Appended record. The Phase 1 entry above is unchanged. This entry does not close any G-0xx gap.

The story gate now certifies against an independent, unfiltered `pytest --collect-only` inventory
with full parameterized node IDs (`executed == collected`, case by case). It rejects a selecting
`PYTEST_ADDOPTS` before running and never passes `PYTEST_ADDOPTS`/`PYTEST_PLUGINS` to its pytest
children. Empty-test detection now covers `Test*` methods and only reachable statements, and
requirement reconciliation is checked in both directions. These close Codex findings P1, P2 and P2
against PR #257. Each was reproduced on `fbcdbf5` first, for example `53 passed, 1 deselected` with
gate exit 0 under `PYTEST_ADDOPTS="-k 'not sigint'"`.

The three Phase 1 `gap` clauses are now `active`: OPS-02.AC-4, OPS-03.AC-3 and PIPE-03.AC-3. New
active clauses: API-03.AC-3/AC-4 (`database_unreachable` outranks `redis_unreachable` by
registration order), CLI-01.AC-4 (startup-stage SIGTERM/SIGINT) and GATE-01.AC-6/AC-7. The registry
has 84 clauses: 75 active, 9 blocked (OPEN-01..09, owner decisions), 0 gap. Eight mutation proofs,
two of which also survived the whole pre-existing suite, are in
[docs/testing/story-gate-verification.md](../../docs/testing/story-gate-verification.md).

Local evidence: hermetic gate passed (89 collected, 89 executed). The `services` run of the new
stories happens only in the CI `services` job and was not executed locally.
