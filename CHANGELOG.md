# Changelog

## Unreleased — legacy trades client migration (#300)

`ingestor.trades_source` and its v1 `TradesSourceClient` have been removed under
PIT-DEC-014. Integrations constructing that client should use `V2TradesSource` or
`make_trades_source` from `ingestor.acquisition`, supplying a v2 envelope endpoint.
The old 10,000-row/offset recovery protocol is no longer available. Shared
`TradesPage`, `TradesRequest`, `ResponseHeaders`, source errors, `Clock`, `Sleeper`,
and `start_for` move to `ingestor.source_types`; source errors remain exported by
`ingestor`. HTTP attempt helpers and constants move to `ingestor._http_attempt`;
retry constants move to `ingestor._retry`. `TradesRequest.params`, `PAGE_LIMIT`,
`RECOVERY_OFFSET`, and the inherited `V2SmokeSource.fetch_recovery` are removed;
use v2 page requests and the bounded cursor walk instead. The smoke constructor
continues accepting its existing arguments. Configuration still rejects the retired
official v1 URL.

All notable changes to this project are documented in this file.
The format is loosely based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

- **Configuration migration (Principle V, #330):** `DETECTOR_DEDUP_WINDOW_SECONDS` must be a positive integer. Operators who set it to `0` must choose a positive value before startup; zero does not disable deduplication.

### Changed
- **Observation identity:** Signed-zero prices and sizes now share the identity of zero. Redis
  may contain identities computed with the old spelling until its retained window expires; during
  that transition duplicate suppression or continuity proof can be affected.
- **Provider decimal bounds (Principle V):** Trade and CLOB price inputs must be in [0, 1]; sizes must be nonnegative and below 10^15. Inputs are limited to 28 coefficient digits and exponents from -18 to 14. Previously accepted values outside these bounds are rejected; providers and integrations must supply values within them.
- **Trade row validation (Principle V):** Non-ASCII digit timestamps are rejected as invalid
  rows. Retry-After delay values likewise require ASCII digits.
- **Wallet relationships migration (PIT-DEC-027, Principle V):** The migration drops
  `wallet_relationships` and permanently deletes its rows. External writers and readers must
  export any needed data before upgrading and move to their own storage; the ORM model,
  DTO, and `RelationshipRepository` are removed. Downgrading recreates the empty schema,
  not its former data. Remain on the previous revision until external integrations migrate.
- **RiskScorer constructor migration (PIT-DEC-014, Principle V):** Remove the positional or
  keyword `redis` argument and the `key_prefix` keyword when constructing `RiskScorer`; use
  `RiskScorer()` or retain only supported `weights` and `alert_threshold` keywords. These
  arguments and `detector.scorer.DEFAULT_REDIS_KEY_PREFIX` were unused; scoring is unchanged.
- **Adminer port migration (Principle V):** Compose Adminer now defaults to host port `8081`
  instead of `8080`. To keep `8080`, set `ADMINER_PORT=8080` in `.env` and use a different
  `HEALTH_PORT` or `--health-port` for the tracker. The health port still defaults to `8080`.
- **Data API v2 envelope for every accepted custom `POLYMARKET_TRADES_URL` (`FR-021`, `PIT-DEC-006`)**:
  routed every accepted HTTP(S) `POLYMARKET_TRADES_URL` regardless of URL path through
  `V2TradesSource` in `src/polymarket_insider_tracker/ingestor/acquisition.py` and
  `(V2SmokeSource, V2_PAGE_LIMIT)` in `src/polymarket_insider_tracker/ingestor/v2_smoke.py`, while
  keeping `reject_v1_trades_url` rejecting the retired official v1 route at configuration load.
  - **Migration note — breaking change for private v1-format proxies (`PIT-DEC-006`, Constitution
    Principle V)**: previously, setting `POLYMARKET_TRADES_URL` to a custom HTTP(S) proxy whose path
    was not `/v2/trades` (for example `https://proxy.example.com/trades` or
    `http://localhost:8080/trades`) fell back to the legacy v1 JSON-array client. Now every accepted
    `POLYMARKET_TRADES_URL` requires the Data API v2 `{data, pagination}` envelope. A private proxy
    still returning a v1 JSON array or non-`{data, pagination}` body fails closed on the first
    acquisition cycle with terminal `incompatible-schema`, transitions ingestion to `failed`, leaves
    the durable Redis observation boundary untouched, delivers zero trades, marks `/ready` HTTP
    `503`, and exits with code `1`. Upgrade the proxy to serve the documented Data API v2
    `{data, pagination}` envelope (`taker_only`, `limit`, `start`, `end`, `cursor`), or point
    `POLYMARKET_TRADES_URL` at `https://data-api.polymarket.com/v2/trades` (the default); if your
    proxy cannot yet be upgraded, remain on the prior revision until it is.
- **Isolated `absl-py` CLI parser (`PIT-DEC-004`, `PIT-DEC-006`, `PIT-DEC-007`)**: replaced
  `argparse` in `src/polymarket_insider_tracker/__main__.py` with an isolated
  `absl.flags.FlagValues` parser in `src/polymarket_insider_tracker/cli_flags.py` (never importing
  `absl.app` or `absl.logging`, neutralizing `--flagfile`/`--undefok` before parsing with zero file
  opens, emitting value-free CLI usage diagnostics on `stderr` with exit `2`, preserving eager
  left-to-right `--help`/`-h`/`--version` ordering per `PIT-DEC-007` `#2`, preserving Python
  `int()` base-10 parsing and the out-of-range `--health-port` configuration message per
  `PIT-DEC-007` `#5`, and adding `--nodry-run`/`--dry-run=false` boolean negation).
  - **Migration note — prefix abbreviations rejected (`PIT-DEC-007` `#1`)**: undocumented
    `argparse` prefix abbreviations (`--dry`, `--conf`, `--ver`, `--log`, `--hea`, `--hel`, `--he`,
    `--h`) now fail closed as unknown flags (exit `2`). Switch scripts and operators to full
    canonical flag names (`--dry-run`, `--nodry-run`, `--config-check`, `--version`, `--log-level`,
    `--health-port`, `--help`) or `-h`.
  - **Migration note — `cli_flags` Python API (`PIT-DEC-007` `#3`)**: `main(argv)` is unchanged;
    callers previously using `create_parser().parse_args(argv)`, `parser._actions`,
    `parser.format_help()`, or `apply_cli_overrides(settings, argparse.Namespace)` must migrate to
    `polymarket_insider_tracker.cli_flags` (`parse_cli_flags(argv) -> ParsedCliFlags` with
    tri-state `dry_run: bool | None`, `registered_flag_names()`, `render_help_text()`,
    `CliUsageError`) and `apply_cli_overrides(settings, parsed: ParsedCliFlags)`.
  - **Migration note — no `argparse.ArgumentParser` shim (`PIT-DEC-007` `#4`)**: `create_parser()`
    and `import argparse` are removed completely from `__main__.py`; callers previously checking
    `isinstance(create_parser(), argparse.ArgumentParser)` or calling `.add_argument(...)` must
    construct their own `argparse.ArgumentParser` or wrap `main(argv)` / `parse_cli_flags(argv)`.
- **Truthful detection contract (slice 004)**: establishes calibrated, source-backed
  detection boundaries, reproducible scoring contracts, and truthful capability claims.
  - Versioned `004.1` assessment evidence envelope (`detector_config` + `evaluation_evidence`)
    persisted in `risk_assessments.scoring_config` while preserving `003.1` and `legacy-unversioned`
    reader compatibility.
  - `DETECTOR_FRESH_TRANSACTION_BOUNDARY` (default `5`, exclusive `nonce < B`, deprecating inclusive
    `max_nonce`) and `DETECTOR_SIZE_VOLUME_THRESHOLD` (default `0.02`, strict `>`).
  - Decoupled Gamma 24-hour volume refresh (`0–600 s` recency window), eight-state volume
    classification (`available`, `unavailable`, `unqualified`, `missing`, `invalid`, `nonpositive`,
    `invalid_time`, `stale`), and nullable measured impact companions (`volume_impact_measured`,
    `book_impact_measured` persisted as SQL `NULL` when unmeasured, never fabricated `0.0000`).
  - Pre-T027 non-scoring proxy-wallet posture (`wallet.group_status = unqualified_pre_T027`, live
    `age_state = unknown`, score ceiling `0.450`), removal of the unreachable `3+` signal bonus
    branch (`multi_signal_bonus_3` retained as neutral compatibility key), and `FR-022a` alert-path
    reachability disclosure on startup log, `--config-check`, and `/health`.
  - Explicit capability boundaries: size anomaly + niche modifier operational for scoring;
    proxy-wallet low-activity evaluation recorded as non-scoring observation until T027; funding-chain
    tracing best-effort enrichment only; sniper clustering (`SniperDetector`) removed; executable backtesting and calibration deferred.
- `POLYMARKET_API_KEY` is deprecated and ignored. py-clob-client never accepted a bare key and
  every CLOB endpoint the tracker calls is public, so `ClobClient` no longer takes an `api_key`
  or reads the variable, and its startup log no longer reports `api_key_set`. Settings still
  accept the variable for one release, emit `ApiKeySettingDeprecationWarning` at load and in
  `--config-check`, and never print the value.
- **Supported trade ingestion (slice 001)**: trades are now acquired by
  near-real-time polling of the documented anonymous Data API v2 public trades
  query (`https://data-api.polymarket.com/v2/trades`) through the new
  `TradePoller`, replacing the withdrawn WebSocket activity feed. Every cycle
  starts with one 1,000-row page (`limit=1000`) using a strictly increasing,
  clock-safe `end` cutoff; first starts (no saved boundary) and restarts older
  than the recovery horizon stop after the first page to anchor or re-anchor
  without a continuity proof, while steady-state and within-horizon cycles walk
  returned continuation cursors up to 20 pages (20,000 raw observations per
  cycle, checking cumulative continuity back to the durable complete-through
  boundary after each page with no `offset`-based recovery page), parse rows
  strictly, de-duplicate by a composite observation identity, and deliver new
  observations oldest-first with at-most-once semantics (`PIT-DEC-008`): exact
  repeats are suppressed, while a trade whose downstream callback fails is
  logged, counted, recorded as observed, and is not retried without stalling
  the boundary.
  - The default `POLYMARKET_TRADES_URL` is now the official Data API **v2**
    endpoint (`https://data-api.polymarket.com/v2/trades`); the environment
    variable name is unchanged. An explicitly configured official v1 URL
    (`https://data-api.polymarket.com/trades`) fails configuration validation
    with a migration message naming the v2 replacement — Polymarket retires
    the v1 endpoint on 2026-10-24. For the official v1/v2 pair with the same
    coverage mode, the saved checkpoint and identity window carry over
    automatically, so changing the URL is the whole migration. Custom HTTP(S)
    proxy URLs remain accepted and must serve the documented v2 envelope. No
    fallback or credentials are added.
  - Coverage defaults to all public participant observations
    (`taker_only=false`); `POLYMARKET_TRADES_COVERAGE=taker-only` is an explicit
    operator choice.
  - Steady-state single-page polling at the default 5-second cadence uses 0.67%
    (2/300) of the published 300 requests per 10 seconds limit, and the
    configurable 1-second minimum uses 3.33% (10/300); multi-page cursor walks
    and transient retries are bounded by a local rolling ceiling of 30 physical
    attempt starts per 10 seconds (10% of 300/10 s).
  - Acquisition starts before the market-metadata crawl completes; metadata is
    enrichment for outcome repair and detection, never a startup gate.
  - The durable boundary, identity window, and loss events live in Redis under
    `polymarket:ingest:<source-id>:` with `fakeredis`/real-Redis parity.
  - Boundary transitions follow five explicit cases: (1) first starts (no saved
    boundary) stop after the first page and anchor at the newest eligible row
    (`first-start`) without emitting pre-start rows; (2) restarts older than the
    recovery horizon stop after the first page, write a durable
    `restart-beyond-horizon` loss event, and re-anchor (`re-anchored`) without
    emitting pre-anchor rows; (3) empty responses (zero eligible rows) update
    `last_success_at`, increment `empty_responses`, and stay healthy without
    advancing the boundary or opening a new gap (preserving any already-open
    gap); (4) steady-state or within-horizon walks that prove cumulative
    continuity close any open gap and atomically advance the boundary
    (`proven`); (5) non-empty walks that exhaust pagination or hit the 20-page /
    20,000-row cap without proof enter `possible-data-loss` with a frozen
    boundary while new observations keep flowing, and once the frozen boundary
    ages past the recovery horizon every open gap becomes a durable, logged loss
    event (`horizon-expired` or `continuity-mismatch`) before re-anchoring. The
    10-minute horizon is a retention and loss-detection bound, not a
    completeness guarantee.
  - New settings: `POLYMARKET_TRADES_URL`, `POLYMARKET_TRADES_COVERAGE`,
    `POLYMARKET_TRADES_POLL_INTERVAL_SECONDS`,
    `POLYMARKET_TRADES_RECOVERY_HORIZON_SECONDS`; new status fields, metrics
    (`polymarket_ingest_*`), and the live-safe `scripts/trades_smoke.py`.

### Deprecated
- `POLYMARKET_WS_URL` no longer defaults to a host, is accepted only with a
  `ws://`/`wss://` scheme, emits `WebSocketSettingDeprecationWarning` at load and
  in `--config-check`, and is never used for acquisition. `TradeStreamHandler`
  has since been removed (see Removed).

### Added
- **Risk-assessment persistence**: every signal-bearing trade now writes a row
  to the new `risk_assessments` table, regardless of whether the assessment
  meets the alert threshold. This provides future-compatible research storage;
  executable backtesting and statistical calibration workflows are deferred
  until a separate approved specification (FR-014, US2-4).
  - Pipeline: `Pipeline._score_and_alert` calls `Pipeline._persist_assessment`
    for every assessment; failures are caught and never block alert dispatch.
  - Storage: new `RiskAssessmentModel`, `RiskAssessmentDTO`, and
    `RiskAssessmentRepository` (alembic migration shipped previously).
  - Config: `DETECTOR_PERSIST_ASSESSMENTS` env var (default `true`) controls
    the write path so it can be disabled without code changes.
  - Tests: `tests/test_persist_assessment.py` covers (a) sub-threshold rows are
    persisted with `should_alert=False` and dispatch is skipped, and (b) DB
    failures during persistence do not block dispatching.

### Changed
- Alert threshold (`DETECTOR_ALERT_THRESHOLD`) is now fully env-driven; the
  legacy hard-coded `0.6` default has been raised to `0.80` for production.

### Removed
- Dead code surfaced by the new required Vulture gate. None of these had a caller,
  test, or documented workflow:
  - `DatabaseManager.init_schema()` and `init_schema_async()`. Apply schema with
    `uv run --env-file .env alembic upgrade head`; the module-level `init_db` and
    `init_async_db` helpers remain exported.
  - `GracefulShutdown(exit_on_timeout=...)` and `ShutdownTimeoutError`. The
    parameter was stored but never read; a second signal is the only force-exit
    path, and `wait_with_timeout()` still returns `False` on timeout.
  - `RiskAssessmentRepository.get_by_assessment_id()`, which was never wired to a
    caller or test.
  - Unused constants `AlertHistory.KEY_PREFIX_FEEDBACK`,
    `clob_client.MIN_REQUEST_INTERVAL`, `clob_client.RETRY_STATUS_CODES`,
    `chain.DEFAULT_CONNECTION_POOL_SIZE`, and `chain.DEFAULT_REQUEST_TIMEOUT`,
    plus the private `ClobClient._with_rate_limit` wrapper.
- Unwired code confirmed dead in `docs/requirements/DEAD-CODE.md` (C1-C3). Nothing in
  `python -m polymarket_insider_tracker` reached any of it:
  - The experimental `SniperDetector` (`detector/sniper.py`), `SniperClusterSignal`, the
    `typings/sklearn` stubs, and the `scikit-learn` and `numpy` dependencies.
  - The Redis Streams `EventPublisher` (`ingestor/publisher.py`, `_publisher_codec.py`,
    `_stream_reply.py`) and its `ingestor` re-exports (`EventPublisher`, `PublisherError`,
    `ConsumerGroupExistsError`, `StreamEntry`).
  - The deprecated `TradeStreamHandler` (`ingestor/websocket.py`), its `ingestor` re-exports
    (`TradeStreamHandler`, `TradeStreamError`, `ConnectionState`, `WebSocketStreamStats`), and the
    `websockets` dependency. `POLYMARKET_WS_URL` behaves as before: validated, warned, never used.

### Notes
- Persisted `risk_assessments` rows provide future-compatible research storage.
  Executable backtesting and calibration workflows are deferred until a separate
  approved specification (FR-014, US2-4).
