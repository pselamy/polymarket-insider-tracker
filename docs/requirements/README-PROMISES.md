# README promises

> **Register of record:** [REGISTER.md](REGISTER.md) is now the single reconciled requirement register of record; this file remains as the line-by-line audit of statements in `README.md`.

Every statement in `README.md` that tells a user what the tracker does or how it behaves, one row
each. Audited against `origin/main` at `49f8770` on 2026-12-10.

The README links only to `LICENSE` (line 345) and to external badge targets (CI, python.org,
opensource.org). It does not link any file under `docs/`, so no other document is in scope here.
Paths in the "Delivered by" column are relative to `src/polymarket_insider_tracker/` unless they
start with another top-level directory.

Status values:

- **DELIVERED**: the code does what the sentence says, on the default configuration.
- **PARTLY**: the code does some of it, does it only off the default path, or does it differently.
- **MISSING**: no code does it.

"Test" names the test file that exercises the behaviour, or NONE. A test that only exercises a
non-default path is noted.

## Headline and summary (README lines 3, 9)

| ID | README wording (short quote) | Delivered by | Status | Test |
|---|---|---|---|---|
| RP-01 | "Detect informed money before the market moves." (l.3) | no component measures or claims lead time over price moves | MISSING | NONE. The only effectiveness run, `specs/004-truthful-detection-contract/evidence/t027-partb-run1.md`, is a recall check of trade capture and its verdict is FAIL; nothing tests "before the market moves". |
| RP-02 | "Near-real-time monitoring of suspicious Polymarket trading patterns" (l.9) | `ingestor/trade_poller.py:TradePoller`, `pipeline.py:Pipeline` | DELIVERED | `tests/ingestor/test_trade_poller.py`, `tests/ingestor/test_v2_poller.py`, `tests/integration/test_v2_default_journey.py` |
| RP-03 | "size anomalies relative to usable 24-hour market volume" (l.9) | `detector/size_anomaly.py:SizeAnomalyDetector` | DELIVERED | `tests/detector/test_size_anomaly.py`, `tests/detector/test_size_volume_evidence.py` |
| RP-04 | "with niche-market context" (l.9) | `detector/size_anomaly.py:SizeAnomalyDetector` (`NICHE_MULTIPLIER`, `DEFAULT_NICHE_VOLUME_THRESHOLD`) | DELIVERED | `tests/detector/test_size_anomaly.py`, `tests/detector/test_size_anomaly_edges.py` |
| RP-05 | "low-activity proxy-wallet observations" (l.9) | `detector/fresh_wallet.py:FreshWalletDetector` | DELIVERED (observation only, non-scoring; see RP-38) | `tests/detector/test_fresh_wallet.py`, `tests/detector/test_scorer_g1.py` |
| RP-06 | "best-effort funding-chain enrichment" (l.9) | `profiler/funding.py:FundingTracer`, called from `pipeline.py:Pipeline._persist_funding_transfers` | DELIVERED | `tests/profiler/test_funding.py`, `tests/detector/test_capability_consistency.py` |
| RP-07 | "heuristic risk scoring with versioned `004.1` evidence envelopes" (l.9) | `detector/scorer.py:RiskScorer.assess`, `detector/evidence_document.py`, `assessment_row.py` | DELIVERED | `tests/detector/test_scorer.py`, `tests/detector/test_scoring_config.py`, `tests/detector/test_evidence_document_values.py` |
| RP-08 | "deduplicated Discord/Telegram alert delivery" (l.9) | `alerter/dispatcher.py:AlertDispatcher`, `alerter/channels/discord.py:DiscordChannel`, `alerter/channels/telegram.py:TelegramChannel` | PARTLY. Delivery and deduplication work when an alert is raised, but with the default `DETECTOR_ALERT_THRESHOLD=0.80` no assessment can reach the threshold (ceiling 0.450, see RP-38), so on defaults no alert is ever sent. | `tests/alerter/test_dispatcher.py`, `tests/alerter/test_deduplication.py` (both with lowered thresholds or direct assessments) |

## Supported runtime (README lines 13-25)

| ID | README wording (short quote) | Delivered by | Status | Test |
|---|---|---|---|---|
| RP-09 | "CPython 3.11, 3.12, and 3.13 are supported. Python 3.10 and 3.14+ are intentionally rejected" (l.15) | `pyproject.toml` `requires-python = ">=3.11,<3.14"`; `.github/workflows/ci.yml` compatibility matrix | DELIVERED | CI matrix job `compatibility` (3.11/3.12/3.13). No unit test reads `requires-python`. |
| RP-10 | "Ubuntu 24.04 x86_64 is the blocking Linux reference environment" (l.17) | `.github/workflows/ci.yml` (`runs-on: ubuntu-24.04`) | DELIVERED | `tests/tooling/test_ci_workflow.py` |
| RP-11 | "Apple Silicon macOS (`arm64`) is supported with local release evidence" (l.19) | Local compatibility and service profiles | DELIVERED | See `specs/002-reproducible-runtime/evidence/verification.md` |
| RP-12 | "uv `>=0.11,<0.12` and the checked-in `uv.lock` define reproducible installation. CI installs uv 0.11.26 exactly" (l.21) | `pyproject.toml` `[tool.uv] required-version`; `ci.yml` `version: "0.11.26"`; `mise.toml` | DELIVERED | `tests/tooling/test_ci_workflow.py` (partial: job shape) |
| RP-13 | "Run `... scripts/verify.py --profile all` for the complete local gate, or select `static`, `compatibility`, or `services`" (l.24) | `scripts/verify.py:main`, `scripts/_verify_policy.py:PROFILE_NAMES` | DELIVERED | `tests/tooling/test_verify.py` |

## Foundation quick start (README lines 29-88)

| ID | README wording (short quote) | Delivered by | Status | Test |
|---|---|---|---|---|
| RP-14 | "Foundation Quick Start (under 5 minutes)" (l.29) | the documented command sequence | PARTLY. Individual steps are timed in `specs/002-reproducible-runtime/evidence/verification.md` (seconds each); no recorded end-to-end timing of the full sequence exists. | NONE |
| RP-15 | "It verifies the local runtime and services; it does not contact Polymarket, Polygon, Discord, or Telegram." (l.32) | `scripts/runtime_services.py` (probes only `DATABASE_URL`, `REDIS_URL`) | DELIVERED | `tests/integration/test_runtime_services.py` |
| RP-16 | "`uv sync --locked --all-extras`" installs the project (l.41) | `pyproject.toml`, `uv.lock` | DELIVERED | CI `uv sync --locked` in every job |
| RP-17 | "New configurations use one Psycopg 3 URL for the application and Alembic" (l.54) | `storage/database_url.py`, `alembic/env.py`, `config.py:DatabaseSettings` | DELIVERED | `tests/storage/test_database_url.py`, `tests/storage/test_database_url_contract.py` |
| RP-18 | "`docker compose up -d --wait postgres redis`" starts infrastructure (l.63) | `docker-compose.yml` | DELIVERED | CI `services` job |
| RP-19 | "probes PostgreSQL and Redis, then runs upgrade → downgrade → upgrade against a generated disposable loopback database ... never downgrades or drops the normal application database" (l.73) | `scripts/runtime_services.py:main` (`--phase probe/migrations/all`) | DELIVERED | `tests/integration/test_runtime_services.py` (real services only with `RUN_SERVICE_TESTS=1`) |
| RP-20 | "The `services` verification profile additionally runs the shared Redis behavioral contract ... proving the in-memory `fakeredis` ... matches the real service" (l.75) | `scripts/verify.py` services profile, `tests/integration/test_redis_contract.py` | DELIVERED | `tests/integration/test_redis_contract.py` |
| RP-21 | "`alembic upgrade head`" migrates the application database (l.82) | `alembic/versions/*` (4 revisions) | DELIVERED | `tests/integration/test_migration_backfill.py`, `tests/integration/test_runtime_services.py` |
| RP-22 | "`python -m polymarket_insider_tracker`" starts the tracker (l.84) | `__main__.py:main`, `pipeline.py:Pipeline.run` | DELIVERED | `tests/test_main.py`, `tests/test_pipeline_run.py` |

## CLI options (README lines 90-99)

| ID | README wording (short quote) | Delivered by | Status | Test |
|---|---|---|---|---|
| RP-23 | "`--version` Show version" | `__main__.py:create_parser` | DELIVERED | `tests/test_main.py` |
| RP-24 | "`--config-check` Validate offline configuration syntax and exit" | `__main__.py:run_config_check`, `config_summary.py:print_config_summary` | DELIVERED | `tests/test_main.py` |
| RP-25 | "`--log-level DEBUG` Override log level" | `__main__.py:apply_cli_overrides` | DELIVERED | `tests/test_main.py` |
| RP-26 | "`--dry-run` Run pipeline without sending alerts or writing dedup keys" | `__main__.py:apply_cli_overrides`, `alerter/dispatcher.py:AlertDispatcher.dispatch` | DELIVERED | `tests/alerter/test_deduplication.py`, `tests/integration/test_end_to_end.py` |
| RP-27 | "`--health-port 8080` Override health check HTTP port" | `__main__.py:validate_config` | DELIVERED | `tests/test_main.py` |

## Health and observability endpoints (README lines 101-108)

| ID | README wording (short quote) | Delivered by | Status | Test |
|---|---|---|---|---|
| RP-28 | "serves HTTP health and metrics endpoints on `--health-port` (default `8080` or `HEALTH_PORT`)" | `ingestor/health.py:HealthMonitor.start_http_server` (binds `0.0.0.0`) | DELIVERED | `tests/ingestor/test_health_server.py` |
| RP-29 | "`/live`: HTTP 200 `{"live": true}` while the event loop runs" | `ingestor/health.py:HealthMonitor._handle_live` | DELIVERED | `tests/ingestor/test_health_server.py` |
| RP-30 | "`/ready`: HTTP 200 ... when PostgreSQL, Redis, and trade acquisition can make progress; HTTP 503 when ..." | `ingestor/health.py:HealthMonitor._handle_ready`, `ingestor/readiness.py`, `pipeline.py` component checks | DELIVERED | `tests/ingestor/test_health_server.py`, `tests/ingestor/test_readiness.py` |
| RP-31 | "`/health`: Detailed JSON report with component statuses ... and a top-level `last_error`" | `ingestor/health.py:HealthMonitor._handle_health` | DELIVERED | `tests/ingestor/test_health_server.py`, `tests/test_pipeline_edges.py` |
| RP-32 | "URLs and error text are centrally redacted, so credentials never appear in health output or logs" | `redaction.py`, `__main__.py:_RedactingLogFilter` | DELIVERED | `tests/test_redaction.py`, `tests/test_redaction_text_secrets.py`, `tests/test_redaction_url_shapes.py` |
| RP-33 | "`/metrics`: Prometheus metrics (`polymarket_events_total`, `polymarket_events_per_second`, `polymarket_stream_status`, `polymarket_last_event_timestamp`, `polymarket_health_status`)" | `ingestor/health.py` (module-level `Counter`/`Gauge`) | DELIVERED (the endpoint also exports `polymarket_event_latency_seconds` and the `polymarket_ingest_*` family, not listed here) | `tests/ingestor/test_health_server.py`, `tests/ingestor/test_health.py` |
| RP-34 | "The overall-health gauge is computed from the same combined snapshot as `/health`" | `ingestor/health.py` (comment at l.570) | DELIVERED | `tests/ingestor/test_health.py` |

## Alert delivery and deduplication (README lines 110-114)

| ID | README wording (short quote) | Delivered by | Status | Test |
|---|---|---|---|---|
| RP-35 | "`--dry-run`: ... persists risk assessments with `delivery_disposition="dry_run"` while making zero external notification calls and writing zero deduplication keys" | `alerter/dispatcher.py:AlertDispatcher.dispatch`, `pipeline.py` persistence | DELIVERED | `tests/alerter/test_deduplication.py`, `tests/integration/test_end_to_end.py` |
| RP-36 | "Delivery history is tracked per channel (`alert:dedup:<channel>:<wallet>:<market>`). If delivery fails for one channel, it remains eligible for retry" | `alerter/history.py:AlertHistory` (`KEY_PREFIX_DEDUP`) | DELIVERED | `tests/alerter/test_deduplication.py`, `tests/alerter/test_history.py` |
| RP-37 | "a 60-second window (`alert:ambiguous:<channel>:<wallet>:<market>`) ... acquired atomically before every send attempt ... A send that exceeds its 45s logical deadline is classified ambiguous ... the claim is renewed until the send truly terminates" | `alerter/history.py` (`KEY_PREFIX_AMBIGUOUS`), `alerter/dispatcher.py` (`DEFAULT_SEND_DEADLINE_SECONDS = 45.0`) | DELIVERED | `tests/alerter/test_dispatcher_claim_races.py`, `tests/alerter/test_cas_characterization.py`, `tests/alerter/test_deduplication.py` |

## Scoring disclosures (README lines 183-194)

| ID | README wording (short quote) | Delivered by | Status | Test |
|---|---|---|---|---|
| RP-38 | "In the default pre-T027 posture only the size group scores, so the maximum attainable score is **0.450** ... below the default `0.80` alert threshold" | `detector/scorer.py:size_group_score`, `detector/alert_path.py:alert_path_report` | DELIVERED (as a disclosure). Confirmed by running `alert_path_report(0.80)`: `status=unreachable, ceiling=0.450`. `alert_path_report(0.45)` is `reachable`. | `tests/detector/test_alert_path.py`, `tests/detector/test_reachability.py` |
| RP-39 | "The runtime discloses `default alert path unreachable` on the startup log, `--config-check` (`Alert Path:`), and `/health` (`alert_path`)" | `detector/alert_path.py:log_alert_path`, `AlertPathReport.console_line`, `ingestor/alert_path_health.py` | DELIVERED | `tests/detector/test_alert_path.py` |
| RP-40 | "Risk scoring combines signals with ... default weights (`fresh_wallet: 0.40`, `size_anomaly: 0.35`, `niche_market: 0.25`). The two-group `1.2x` multi-signal bonus is applicable only post-T027" | `detector/scorer.py` (`DEFAULT_WEIGHTS`, `MULTI_SIGNAL_BONUS_2`, `apply_multi_signal_bonus`) | DELIVERED (bonus is unreachable on the live path, as stated) | `tests/detector/test_scorer.py`, `tests/detector/test_scorer_g1.py` |
| RP-41 | "Size Anomalies ... Trade notional `> 2%` ... of usable 24-hour Gamma USD volume (`0–600 s` recency window)" | `detector/size_anomaly.py`, `detector/volume_state.py`, `ingestor/gamma_client.py` | DELIVERED | `tests/detector/test_size_anomaly.py`, `tests/detector/test_volume_state.py`, `tests/ingestor/test_gamma_volume_refresh.py` |
| RP-42 | "Order-book depth impact is **non-operational**" | `detector/size_anomaly.py` (would add book impact to confidence if given depth); `pipeline.py` never passes order-book depth, so book impact is never measured | DELIVERED (as a disclosure: not measured, therefore not scored) | `tests/detector/test_size_impact_companions.py` |
| RP-43 | "Niche Market Context ... `1.5x` multiplier ... (or `0.20` base confidence) when usable 24-hour volume is `< $50,000`, or from a real niche-prone category (`science`, `tech`, `finance`, `other`) only when no volume value was observed" | `detector/size_anomaly.py:SizeAnomalyDetector` | DELIVERED | `tests/detector/test_size_anomaly.py`, `tests/detector/test_size_anomaly_edges.py` |
| RP-44 | "Low-Activity Proxy Wallets ... transaction count `< 5` ... on trades `>= $1,000` ... recorded in the `004.1` evidence envelope with `confidence = null`, contribution `0`" | `detector/fresh_wallet.py:FreshWalletDetector`, `detector/scorer.py:calculate_weighted_score` | DELIVERED | `tests/detector/test_fresh_wallet.py`, `tests/detector/test_fresh_wallet_contract.py`, `tests/detector/test_scorer_g1.py` |
| RP-45 | "Funding Chains ... persisted as research context for candidate wallets; never affects risk score, signal count, or alert wording" | `pipeline.py:Pipeline._persist_wallet_and_funding` (called only for fresh-wallet signals), `profiler/funding.py` | DELIVERED | `tests/detector/test_capability_consistency.py`, `tests/test_pipeline.py` |
| RP-46 | *(Removed in PR #255, `be89ffb`, 2026-12-10)* Formerly "Sniper Clusters ... Standalone DBSCAN clustering library ... not wired into the live pipeline or scorer" | none — deleted in PR #255 (`be89ffb`) along with its README row and ML dependencies | REMOVED (PR #255) | none (deleted with module in PR #255) |
| RP-47 | "Backtesting & Calibration ... Deferred ... no executable backtest or statistical calibration workflow exists" | none, by design | MISSING (disclosed as deferred) | `tests/detector/test_capability_consistency.py` asserts no `--calibrate` flag |
| RP-48 | "Every persisted assessment records `scoring_algorithm_version = "004.1"` and its complete `004.1` evidence envelope; rows created before versioning existed are labeled `legacy-unversioned`" | `detector/scorer.py` (`SCORING_ALGORITHM_VERSION`), `assessment_row.py`, `storage/models.py` (`scoring_config` column), `alembic/versions/rev_20260910_0000_safe_observable_operation.py` | DELIVERED | `tests/integration/test_migration_backfill.py`, `tests/detector/test_scoring_config_messages.py`, `tests/test_assessment_row.py` |
| RP-49 | "Heuristic research signals are evidence for investigation, not proof of illegal activity or financial advice" | README text; alert text avoids prohibited terms (`alerter/formatter.py`) | DELIVERED in the README. The README does not promise that alerts repeat the sentence, and they do not; tests check only that alerts avoid words such as "illegal" and "financial advice". (Spec 004 FR-017 does require alerts to state it; see REQUIREMENTS.md FR-22.) | `tests/detector/test_capability_consistency.py` (prohibited terms) |
| RP-50 | Sample alert: "the real plain-text output of `AlertFormatter` for a fixture assessment; `tests/test_readme_sample.py` pins it" | `alerter/formatter.py:AlertFormatter.format` | DELIVERED | `tests/test_readme_sample.py` |

## Environment variables (README lines 118-144)

Each variable's existence and default is an exposed surface and is listed in
[EXPOSED-API.md](EXPOSED-API.md) (EA-10 to EA-30). Only the promises in the description column
are listed here.

| ID | README wording (short quote) | Delivered by | Status | Test |
|---|---|---|---|---|
| RP-51 | Every default in the variable table (l.120-141) | `config.py` `Field(default=...)` | DELIVERED. Every documented default matches code. The table omits `DETECTOR_DEDUP_WINDOW_SECONDS` (default 3600), which the code reads. | `tests/test_config.py`, `tests/test_config_edges.py` |
| RP-52 | "`POLYGON_RPC_URL` ... (public default works)" and "`POLYGON_FALLBACK_RPC_URL` Fallback RPC endpoint" | `profiler/chain.py:PolygonClient` failover | DELIVERED | `tests/profiler/test_chain_failover.py` |
| RP-53 | "The official v1 URL is retired on 2026-10-24 and is rejected at validation with a migration message" | `endpoints.py:reject_v1_trades_url` | DELIVERED | `tests/test_endpoints.py`, `tests/test_trades_v2_config.py` |
| RP-54 | "`POLYMARKET_TRADES_COVERAGE` ... `all` public participant observations, or the provider's `taker-only` subset" | `config.py:TradesCoverage`, `ingestor/acquisition.py`, `ingestor/trades_source.py` | DELIVERED | `tests/test_config.py`, `tests/ingestor/test_trades_source.py`, `tests/ingestor/test_v2_acquisition.py` |
| RP-55 | "`POLYMARKET_TRADES_POLL_INTERVAL_SECONDS` ... (1–60)"; "`..._RECOVERY_HORIZON_SECONDS` ... (60–3600)" | `config.py:PolymarketSettings` (`ge`/`le`) | DELIVERED | `tests/test_config.py` |
| RP-56 | "`POLYMARKET_WS_URL` ... **Deprecated.** Accepted only with `ws://`/`wss://`, warns, never used" | `config.py:_validate_websocket_url`, `_warn_about_deprecated_websocket_url` | DELIVERED | `tests/test_config.py`, `tests/test_main.py` |
| RP-57 | "`POLYMARKET_API_KEY` ... **Deprecated.** Accepted with a warning and ignored ... no credential is sent" | `deprecated_api_key.py:DeprecatedApiKey`, `config.py:PolymarketSettings.api_key` | DELIVERED | `tests/test_api_key_deprecation.py` |
| RP-58 | "`TELEGRAM_BOT_TOKEN` ... (needs `TELEGRAM_CHAT_ID` too)" | `config.py:TelegramSettings.enabled` | DELIVERED | `tests/test_config.py` |
| RP-59 | "`DETECTOR_ALERT_THRESHOLD` ... [0.0, 1.0] ... (inclusive >=, 0.001 quantum)" | `config.py:DetectorSettings.alert_threshold` (`ge=0.0, le=1.0`), `detector/scorer.py:RiskScorer.assess` | DELIVERED | `tests/test_config.py`, `tests/detector/test_scorer.py` |
| RP-60 | "`DETECTOR_FRESH_TRANSACTION_BOUNDARY` ... Exclusive ... boundary B (> 0)" | `config.py` (`ge=1`), `detector/fresh_wallet.py` | DELIVERED | `tests/test_config.py`, `tests/detector/test_fresh_wallet.py` |
| RP-61 | "`DETECTOR_SIZE_VOLUME_THRESHOLD` ... ratio (0.0, 1.0] ... (strict >)" | `config.py:DetectorSettings.size_volume_threshold` (`gt=0.0`, finite, no upper bound) | PARTLY. The lower bound and strict `>` are implemented. The README's upper bound 1.0 is wrong: `specs/004-truthful-detection-contract/research.md` R03 says "Do not impose an invented maximum of 1 on a volume ratio", and the code follows it (`2.0` loads). The README, not the code, is out of line. | `tests/test_config.py` (`test_detector_settings_size_volume_threshold_ratio_above_one_allowed` pins values above 1) |
| RP-62 | "`DETECTOR_PERSIST_ASSESSMENTS` ... Persist signal-bearing and detector-failure risk assessment rows" | `pipeline.py` `_persist_assessment` | DELIVERED | `tests/test_persist_assessment.py`, `tests/test_pipeline_persistence.py` |
| RP-63 | "`DRY_RUN` ... Skip sending alerts" | `config.py:Settings.dry_run` | DELIVERED | `tests/test_main.py` |
| RP-64 | "No API keys are needed for basic operation ... no credential is ever sent to the trades endpoint" | `ingestor/trades_source.py`, `ingestor/acquisition.py` (no auth headers) | DELIVERED | `tests/test_api_key_deprecation.py`, `tests/test_trades_v2_config.py` |

## Trade ingestion (README lines 146-179)

| ID | README wording (short quote) | Delivered by | Status | Test |
|---|---|---|---|---|
| RP-65 | "acquires trades by **near-real-time polling** of the documented public trades query, not by push delivery ... default every 5 seconds" | `ingestor/trade_poller.py:TradePoller`, `ingestor/_attempt_budget.py` (30 attempts per rolling 10 s) | PARTLY. Polling and the 5 s default are delivered. The "about 1% of the published limit of 200 requests per 10 seconds" figure is v1-era: the spec 001 v2 amendment (`specs/001-supported-trade-ingestion/spec.md` l.342-344) cites a published limit of 300 and a local ceiling of 30 attempt starts per 10 s, and a v2 catch-up walk can use up to that ceiling. The 1% figure holds only for single-page cycles. | `tests/ingestor/test_trade_poller.py`, `tests/ingestor/test_attempt_budget.py` |
| RP-66 | "requests one full 10,000-row page with a strictly increasing `end` cutoff ... the single documented recovery page (`offset=10000`)" | `ingestor/trades_source.py:TradesSourceClient` (`PAGE_LIMIT`, `RECOVERY_OFFSET`) | PARTLY. This is the v1-envelope client. On the default URL (`/v2/trades`) `ingestor/acquisition.py:make_trades_source` selects `V2TradesSource`, which walks a cursor in pages of 1,000 rows, up to 20 pages / 20,000 rows (`ingestor/v2_cursor_walk.py`: `MAX_WALK_PAGES`, `MAX_WALK_ROWS`). The 10,000-row page and `offset=10000` path runs only for a custom URL that is not a `/v2/trades` route. | v1 path: `tests/ingestor/test_trades_source.py`; default v2 path: `tests/ingestor/test_v2_cursor_walk.py`, `tests/ingestor/test_v2_acquisition.py` |
| RP-66a | "reachable depth is two 10,000-row pages (roughly five to seven minutes at observed rates)" (l.164) | `ingestor/trades_source.py` (v1 client only) | PARTLY. True of the v1 client. On the default v2 path reachable depth per cycle is 20 pages of 1,000 rows (`v2_cursor_walk.py:MAX_WALK_PAGES`, `MAX_WALK_ROWS`): the same 20,000 rows, in a different shape. | `tests/ingestor/test_v2_cursor_walk.py` |
| RP-67 | "validates and sorts rows on the client, de-duplicates by a composite observation identity, and delivers each new observation to the detection pipeline **at most once**, oldest first (`PIT-DEC-008`): exact repeats are suppressed, while a trade whose downstream callback fails is logged, counted in `callback_errors` (or surfaced as a processing error in `/health` `last_error` when caught by `Pipeline.process_trade`), recorded as observed, and is not retried without stalling the boundary" (l.183-187; updated from "exactly once" per `PIT-DEC-008`, 2026-12-14) | `ingestor/trade_rows.py`, `ingestor/trade_row_v2.py`, `ingestor/observation_boundary.py`, `ingestor/trade_poller.py` | DELIVERED (at-most-once delivery on callback failure per `PIT-DEC-008`) | `tests/ingestor/test_trade_rows.py`, `tests/ingestor/test_trade_row_v2.py`, `tests/ingestor/test_trade_poller.py`, `tests/test_cli_contract_drift.py` |
| RP-68 | "A durable complete-through boundary, the recent identity window, and loss events live in Redis" | `ingestor/observation_boundary.py` (`KEY_PREFIX = "polymarket:ingest:"`) | DELIVERED | `tests/ingestor/test_observation_boundary.py`, `tests/integration/test_redis_contract.py` |
| RP-69 | "enters the visible `possible-data-loss` state with a frozen boundary while new observations keep flowing" | `ingestor/trade_poller.py` (`IngestionState`) | DELIVERED | `tests/ingestor/test_trade_poller.py`, `tests/ingestor/test_v2_poller.py` |
| RP-70 | "written as a durable, logged loss event (`horizon-expired`, `restart-beyond-horizon`, `continuity-mismatch`) before the boundary re-anchors" | `ingestor/observation_boundary.py`, `ingestor/trade_poller.py` | DELIVERED | `tests/ingestor/test_trade_poller.py`, `tests/ingestor/test_observation_boundary_edges.py` |
| RP-71 | "Acquisition starts before the market-metadata crawl finishes" | `pipeline.py:Pipeline` start order | DELIVERED | `tests/test_pipeline.py` |
| RP-72 | "Status exposes the lifecycle state (`running`, `degraded`, `possible-data-loss`, `failed`), last success and last trade times, provider timestamp lag ... duplicate and invalid-row counts, and recent loss events; Prometheus metrics use the `polymarket_ingest_` prefix" | `ingestor/trade_poller.py:IngestionStatus`, metrics at `ingestor/trade_poller.py:111-134` | DELIVERED | `tests/ingestor/test_trade_poller.py` |
| RP-73 | "A bounded, aggregate-only live-safe smoke check is available on demand and never runs in tests or CI" | `scripts/trades_smoke.py` (`--live` required to contact the network) | DELIVERED | `tests/tooling/test_trades_smoke.py`, `tests/tooling/test_trades_smoke_v2.py` (no network) |

## Architecture, development, services (README lines 218-296)

| ID | README wording (short quote) | Delivered by | Status | Test |
|---|---|---|---|---|
| RP-74 | "Public trades query ──> Ingestor ──> Profiler ──> Detector ──> Alerter" | `pipeline.py:Pipeline`, `pipeline_components.py:build_components` | DELIVERED | `tests/integration/test_pipeline_wiring_characterization.py`, `tests/integration/test_end_to_end.py` |
| RP-75 | "`ingestor/` ... Near-real-time trade poller (strict rows, durable Redis boundary, loss detection) + CLOB REST client with rate limiting" (l.230; deprecated WebSocket handler clause removed in PR #255) | `ingestor/trade_poller.py:TradePoller`, `ingestor/clob_client.py:ClobClient`, `RateLimiter` | DELIVERED (legacy WebSocket module deleted in PR #255, `be89ffb`) | `tests/ingestor/test_trade_poller.py`, `tests/ingestor/test_clob_client.py` |
| RP-76 | "`shutdown.py` Graceful SIGTERM/SIGINT handling with cleanup callbacks" | `shutdown.py:GracefulShutdown` | DELIVERED | `tests/test_shutdown.py`, `tests/test_shutdown_edges.py` |
| RP-77 | "The `static` profile checks the lock, Black ..., Ruff ..., strict mypy, strict Pyright, Vulture ..., and Complexipy" | `scripts/verify.py`, `scripts/_verify_policy.py` | DELIVERED | `tests/tooling/test_verify.py`, `tests/tooling/test_complexipy.py` |
| RP-78 | "Unit tests use working fakes and real values instead of `unittest.mock`; an AST policy test rejects any spelling of that framework" | `tests/tooling/test_test_quality.py` | DELIVERED | `tests/tooling/test_test_quality.py` |
| RP-79 | Docker services: "PostgreSQL 15 \| 5432", "Redis 7 \| 6379 \| Caching, ingestion boundary and alert deduplication state", "Adminer \| 8080", "RedisInsight \| 5540" (l.290-295; "pub/sub" wording and unwired Redis Streams publisher removed in PR #255) | `docker-compose.yml` | PARTLY. Services, ports, and Redis description match after PR #255 (`be89ffb`). Adminer's default host port 8080 equals the tracker's default `HEALTH_PORT` 8080, so `--profile tools` and the tracker collide on defaults. | NONE |

## Troubleshooting, disclaimer, licence (README lines 300-345)

| ID | README wording (short quote) | Delivered by | Status | Test |
|---|---|---|---|---|
| RP-80 | "`degraded` means transient provider failures are being retried with bounded backoff; `failed` means a terminal response (HTTP 400/401/403/404/410 or an incompatible body) stopped acquisition" | `ingestor/_http_attempt.py`, `ingestor/_retry.py`, `ingestor/trade_poller.py` | DELIVERED | `tests/ingestor/test_retry_policy.py`, `tests/ingestor/test_v2_acquisition_failures.py` |
| RP-81 | "A quiet interval shows `last_success_at` advancing while `last_trade_at` does not" | `ingestor/trade_poller.py:IngestionStatus` | DELIVERED | `tests/ingestor/test_trade_poller.py` |
| RP-82 | "Bare `postgresql://` and legacy `postgresql+asyncpg://` values are temporarily normalized with a deprecation warning ... asyncpg query options are rejected" | `storage/database_url.py` | DELIVERED | `tests/storage/test_database_url.py`, `tests/test_config.py` |
| RP-83 | "This software is provided for **educational and research purposes only**" / "does not constitute financial advice" | README text; no execution or order code exists in `src/` | DELIVERED (read-only: no trading code) | `tests/detector/test_capability_consistency.py` (prohibited terms) |
| RP-84 | "MIT License - see LICENSE" | `LICENSE` | DELIVERED | NONE (licence text is not tested; `pyproject.toml` has no `license` field) |

## Summary

- 85 rows (RP-01 to RP-84, plus RP-66a): DELIVERED 75, PARTLY 7 (RP-08, RP-14, RP-61, RP-65,
  RP-66, RP-66a, RP-79), MISSING 2 (RP-01, RP-47), REMOVED 1 (RP-46, deleted in PR #255). RP-51 is DELIVERED but notes one variable the
  README table omits (`DETECTOR_DEDUP_WINDOW_SECONDS`).
- The two items a new user is most likely to hit:
  1. RP-08 / RP-38: on defaults the tracker never sends an alert. This is disclosed at startup,
     in `--config-check` and in `/health`, but the README headline (RP-01, RP-08) reads as if it does.
  2. RP-65, RP-66, RP-66a: the README describes the v1 acquisition mechanics and rate figures; the
     default URL runs the v2 cursor walk.
