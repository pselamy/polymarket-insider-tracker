# Exposed API

> **Register of record:** [REGISTER.md](REGISTER.md) is now the single reconciled requirement register of record; this file remains as the surface inventory of exposed CLI, configuration, HTTP, storage, and Python APIs.

Every surface the repository already exposes to a user, an operator, or other code. Audited against
`origin/main` at `49f8770` on 2026-12-10. Paths are relative to `src/polymarket_insider_tracker/`
unless they start with another top-level directory.

"Test" names a test file that exercises the surface, or NONE. "README" says whether `README.md`
documents the surface (the RP id when it does).

## 1. Command-line interface

The package has no `[project.scripts]` entry in `pyproject.toml`, so there is no installed
`polymarket-insider-tracker` command. The argparse `prog` name is `polymarket-insider-tracker`, which
only appears in `--help` and `--version` output. The only entry point is `python -m polymarket_insider_tracker`.

| ID | Surface | Default | Defined in | Test | README |
|---|---|---|---|---|---|
| EA-01 | `python -m polymarket_insider_tracker` (run the pipeline) | runs until SIGINT/SIGTERM | `__main__.py:main`, `__main__.py:run_pipeline` | `tests/test_main.py`, `tests/test_pipeline_run.py` | RP-22 |
| EA-02 | `--version` prints `polymarket-insider-tracker 0.1.0` | n/a | `__main__.py:create_parser` (`__init__.py:__version__`) | `tests/test_main.py` | RP-23 |
| EA-03 | `--config-check`: validate settings, print a redacted summary including the `Alert Path:` line and WebSocket deprecation warning, exit | off | `__main__.py:run_config_check`, `config_summary.py:print_config_summary` | `tests/test_main.py`, `tests/detector/test_alert_path.py` | RP-24 |
| EA-04 | `--log-level {DEBUG,INFO,WARNING,ERROR,CRITICAL}` | unset (falls back to `LOG_LEVEL`, default `INFO`) | `__main__.py:create_parser`, `apply_cli_overrides` | `tests/test_main.py` | RP-25 |
| EA-05 | `--dry-run` | off (falls back to `DRY_RUN`, default `false`) | `__main__.py:apply_cli_overrides` | `tests/test_main.py`, `tests/alerter/test_deduplication.py` | RP-26 |
| EA-06 | `--health-port INT` (1-65535, checked before settings load) | unset (falls back to `HEALTH_PORT`, default `8080`) | `__main__.py:validate_config` | `tests/test_main.py` | RP-27 |
| EA-07 | Exit codes: `0` success, `1` error, `2` configuration error, `130` interrupted | n/a | `__main__.py` (`EXIT_SUCCESS`, `EXIT_ERROR`, `EXIT_CONFIG_ERROR`, `EXIT_INTERRUPTED`) | `tests/test_main.py`, `tests/test_main_edges.py` | not documented |
| EA-08 | Startup banner printed to stdout | printed on every run | `__main__.py:print_banner` | `tests/test_main.py` | not documented |

### Repository scripts (run from a checkout, not installed)

| ID | Surface | Default | Defined in | Test | README |
|---|---|---|---|---|---|
| EA-09 | `scripts/verify.py --profile {static,compatibility,services,all} [--json]` | `--profile` required | `scripts/verify.py:main`, `scripts/_verify_policy.py:PROFILE_NAMES` | `tests/tooling/test_verify.py` | RP-13, RP-77 |
| EA-10 | `scripts/runtime_services.py [--phase {probe,migrations,all}] [--json]` | `--phase all` | `scripts/runtime_services.py:main` | `tests/integration/test_runtime_services.py` | RP-19 |
| EA-11 | `scripts/trades_smoke.py [--live] [--window-seconds N] [--coverage {all,taker-only,both}] [--json]`; without `--live` makes no request | `--window-seconds 5`, `--coverage both`; reads `POLYMARKET_TRADES_URL` | `scripts/trades_smoke.py` | `tests/tooling/test_trades_smoke.py`, `tests/tooling/test_trades_smoke_v2.py` | RP-73 |
| EA-12 | `scripts/complexipy_gate.py <paths> <complexipy flags>` | flags must match the documented set exactly | `scripts/complexipy_gate.py:main` | `tests/tooling/test_complexipy.py` | yes (Development) |
| EA-13 | `scripts/mutation_gate.py`, `scripts/traceability.py` (maintainer gates) | n/a | `scripts/mutation_gate.py`, `scripts/traceability.py` | `tests/tooling/test_mutation_gate.py`, `tests/tooling/test_traceability.py` | not documented |
| EA-14 | `scripts/spec004_evidence/t027_cli.py {sample,plan,walk,judge}` and `t027_capture.py --out --hours --redis` (research evidence tools; `walk` and `t027_capture` contact the live API) | input/output paths required; `walk --prior/--plan/--raw-dir` and `judge --provenance` optional | `scripts/spec004_evidence/` | `tests/spec004_evidence/test_t027_cli.py`, `tests/spec004_evidence/test_t027_capture.py`, `tests/spec004_evidence/test_t027_walk.py` | not documented |
| EA-15 | `python -m quality.verify` (vendored Relentless CI gates from `quality/checks.json`) | n/a | `quality/` | `tests/quality/` | not documented (AGENTS.md only) |
| EA-16 | `alembic upgrade head` / `downgrade` using `alembic.ini` and `DATABASE_URL` | n/a | `alembic/env.py`, `alembic/versions/` (5 revisions) | `tests/integration/test_migration_backfill.py`, `tests/integration/test_runtime_services.py` | RP-21 |

## 2. Configuration keys and environment variables

All application settings are `pydantic-settings` classes in `config.py`. Every class sets
`env_file=".env"` (read from the current working directory) and `extra="ignore"`, so unknown keys are
silently ignored. CLI flags override `LOG_LEVEL`, `DRY_RUN` and `HEALTH_PORT`.

| ID | Variable | Default | Validation | Defined in | Test | README |
|---|---|---|---|---|---|---|
| EA-17 | `DATABASE_URL` | none (required) | canonical `postgresql+psycopg://`; bare `postgresql://` and `postgresql+asyncpg://` normalized with a warning; asyncpg query options rejected | `config.py:DatabaseSettings.url`, `storage/database_url.py` | `tests/storage/test_database_url.py`, `tests/test_config.py` | RP-17, RP-82 |
| EA-18 | `REDIS_URL` | `redis://localhost:6379` | `redis://` only | `config.py:RedisSettings.url` | `tests/test_config.py` | RP-51 |
| EA-19 | `POLYGON_RPC_URL` | `https://polygon-rpc.com` | HTTP(S) | `config.py:PolygonSettings.rpc_url` | `tests/test_config.py` | RP-52 |
| EA-20 | `POLYGON_FALLBACK_RPC_URL` | none | HTTP(S) | `config.py:PolygonSettings.fallback_rpc_url` | `tests/profiler/test_chain_failover.py` | RP-52 |
| EA-21 | `POLYMARKET_TRADES_URL` | `https://data-api.polymarket.com/v2/trades` | HTTP(S); the official v1 route is rejected | `config.py:PolymarketSettings.trades_url`, `endpoints.py:reject_v1_trades_url` | `tests/test_trades_v2_config.py`, `tests/test_endpoints.py` | RP-53 |
| EA-22 | `POLYMARKET_TRADES_COVERAGE` | `all` | `all` or `taker-only` | `config.py:TradesCoverage` | `tests/test_config.py` | RP-54 |
| EA-23 | `POLYMARKET_TRADES_POLL_INTERVAL_SECONDS` | `5` | 1-60 | `config.py:PolymarketSettings` | `tests/test_config.py` | RP-55 |
| EA-24 | `POLYMARKET_TRADES_RECOVERY_HORIZON_SECONDS` | `600` | 60-3600 | `config.py:PolymarketSettings` | `tests/test_config.py` | RP-55 |
| EA-25 | `POLYMARKET_WS_URL` (deprecated) | none | `ws://`/`wss://` only; warns; never used | `config.py:PolymarketSettings.ws_url` | `tests/test_config.py`, `tests/test_main.py` | RP-56 |
| EA-26 | `POLYMARKET_API_KEY` (deprecated) | none | any string; warns when non-empty; never sent | `config.py:PolymarketSettings.api_key`, `deprecated_api_key.py` | `tests/test_api_key_deprecation.py` | RP-57 |
| EA-27 | `DISCORD_WEBHOOK_URL` | none (channel disabled) | validated webhook URL, held as a secret | `config.py:DiscordSettings` | `tests/test_config.py` | yes |
| EA-28 | `TELEGRAM_BOT_TOKEN` | none (channel disabled) | secret | `config.py:TelegramSettings` | `tests/test_config.py` | RP-58 |
| EA-29 | `TELEGRAM_CHAT_ID` | none | channel enabled only with both token and chat id | `config.py:TelegramSettings.enabled` | `tests/test_config.py` | RP-58 |
| EA-30 | `DETECTOR_ALERT_THRESHOLD` | `0.80` | 0.0-1.0 | `config.py:DetectorSettings.alert_threshold` | `tests/test_config.py`, `tests/detector/test_alert_path.py` | RP-59 |
| EA-31 | `DETECTOR_DEDUP_WINDOW_SECONDS` | `3600` | `>= 0` | `config.py:DetectorSettings.dedup_window_seconds`, used by `pipeline_components.py` for `AlertHistory` | `tests/test_pipeline_components.py` | **not documented** |
| EA-32 | `DETECTOR_FRESH_TRANSACTION_BOUNDARY` | `5` | strict int, 1 to 2^53-1 | `config.py:DetectorSettings` | `tests/test_config.py`, `tests/test_pipeline_components.py` | RP-60 |
| EA-33 | `DETECTOR_SIZE_VOLUME_THRESHOLD` | `0.02` | strict float, `> 0`, finite; no upper bound, by design (spec 004 research R03); the README's `(0.0, 1.0]` is wrong | `config.py:DetectorSettings` | `tests/test_config.py` | RP-61 |
| EA-34 | `DETECTOR_PERSIST_ASSESSMENTS` | `true` | bool | `config.py:DetectorSettings` | `tests/test_persist_assessment.py` | RP-62 |
| EA-35 | `LOG_LEVEL` | `INFO` | one of five level names | `config.py:Settings.log_level` | `tests/test_config.py` | yes |
| EA-36 | `DRY_RUN` | `false` | bool | `config.py:Settings.dry_run` | `tests/test_main.py` | RP-63 |
| EA-37 | `HEALTH_PORT` | `8080` | int, 1-65535 | `config.py:Settings.health_port` | `tests/test_main.py` | RP-28 |
| EA-38 | `.env` file in the working directory, loaded by every settings class | read if present | `config.py` (`env_file=".env"`) | `tests/test_config.py` | RP-16 (step 2) |
| EA-39 | Docker Compose variables `POSTGRES_PORT`, `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, `REDIS_PORT`, `ADMINER_PORT`, `REDIS_INSIGHT_PORT` | `5432`, `polymarket_tracker`, `tracker`, `dev_password`, `6379`, `8081`, `5540` | compose interpolation | `docker-compose.yml` | NONE | RP-79 |
| EA-40 | `.env.example` keys `POSTGRES_HOST`, `REDIS_HOST` | `localhost` | none; **read by nothing** (no code or compose reference) | `.env.example` | NONE | no |
| EA-41 | `RUN_SERVICE_TESTS=1` enables real-service integration tests | unset | test-only | `tests/integration/test_runtime_services.py` | itself | no |

## 3. Outputs and alert payloads

| ID | Surface | Fields / shape | Defined in | Test | README |
|---|---|---|---|---|---|
| EA-42 | Log output to stdout, format `%(asctime)s [%(levelname)s] %(name)s: %(message)s` (DEBUG adds file:line); every record passes a redaction filter | text lines | `__main__.py:configure_logging`, `_RedactingLogFilter` | `tests/test_main.py`, `tests/test_redaction.py` | RP-32 |
| EA-43 | Startup alert-path record: `default alert path {reachable,unreachable}: threshold=… ceiling=… wallet_group_status=… wallet_age_source=…` (WARNING when unreachable) | text | `detector/alert_path.py:AlertPathReport.log_message`, `log_alert_path` | `tests/detector/test_alert_path.py` | RP-39 |
| EA-44 | `FormattedAlert` value: `title`, `body`, `discord_embed`, `telegram_markdown`, `plain_text`, `links` | dataclass | `alerter/models.py`, `alerter/formatter.py:AlertFormatter.format` | `tests/alerter/test_formatter.py` | RP-50 |
| EA-45 | Discord webhook POST body `{"embeds": [embed]}`; embed has `title` ("🚨 Suspicious Activity Detected"), `color` (by risk level), `fields` (Wallet, Risk Score, Trade, Market, Signals, Confidence when detailed), `footer` ("Polymarket Insider Tracker"), `url` (Polygonscan wallet link). 30 sends/minute, 3 retries, 10 s timeout | JSON | `alerter/channels/discord.py:DiscordChannel.send`, `alerter/formatter.py:_build_discord_embed` | `tests/alerter/test_dispatcher.py`, `tests/alerter/test_formatter.py` | RP-08 |
| EA-46 | Telegram `sendMessage` body `{"chat_id", "text", "parse_mode": "MarkdownV2", "disable_web_page_preview": false}` | JSON | `alerter/channels/telegram.py:TelegramChannel.send` | `tests/alerter/test_dispatcher.py`, `tests/alerter/test_formatter.py` | RP-08 |
| EA-47 | Plain-text alert (title, wallet, risk score + level LOW/MEDIUM/HIGH, market, trade, size vs 24h volume, signals, links). No alert format carries a "research only / not financial advice" sentence | text | `alerter/formatter.py:_build_plain_text` | `tests/test_readme_sample.py` | RP-49, RP-50 |
| EA-48 | `--config-check` summary (redacted URLs; `Alert Path:` line) | text | `config_summary.py:print_config_summary`, `config.py:Settings.redacted_summary` | `tests/test_main.py` | RP-24, RP-39 |

## 4. HTTP, WebSocket and webhook surfaces

| ID | Surface | Behaviour | Defined in | Test | README |
|---|---|---|---|---|---|
| EA-49 | HTTP server on `0.0.0.0:<HEALTH_PORT>` (all interfaces, no authentication) | aiohttp `TCPSite` | `ingestor/health.py:HealthMonitor.start_http_server` | `tests/ingestor/test_health_server.py` | RP-28 (bind address not documented) |
| EA-50 | `GET /live` → 200 `{"live": true}` | | `ingestor/health.py:HealthMonitor._handle_live` | `tests/ingestor/test_health_server.py` | RP-29 |
| EA-51 | `GET /ready` → 200/503 `{"ready": …, "components": …, "reason"?}` | | `ingestor/health.py:HealthMonitor._handle_ready` | `tests/ingestor/test_health_server.py`, `tests/ingestor/test_readiness.py` | RP-30 |
| EA-52 | `GET /health` → JSON with `status`, `timestamp`, `uptime_seconds`, `components` (including `ingestion`), `streams` (including `trades`), with `trades` present after trade processing, `last_error`, `alert_path` and freshness fields | | [`ingestor/health.py:322`](../../src/polymarket_insider_tracker/ingestor/health.py#L322), [`health.py:662`](../../src/polymarket_insider_tracker/ingestor/health.py#L662), [`pipeline.py:537`](../../src/polymarket_insider_tracker/pipeline.py#L537), `ingestor/alert_path_health.py` | `tests/ingestor/test_health_server.py`, `tests/detector/test_alert_path.py` | RP-31 |
| EA-53 | `GET /metrics` (Prometheus text): `polymarket_events_total`, `polymarket_events_per_second`, `polymarket_stream_status`, `polymarket_last_event_timestamp`, `polymarket_event_latency_seconds`, `polymarket_health_status`, `polymarket_ingest_state`, `polymarket_ingest_requests_total`, `polymarket_ingest_rows_total`, `polymarket_ingest_boundary_timestamp_seconds`, `polymarket_ingest_provider_lag_seconds`, `polymarket_ingest_page_span_seconds`, `polymarket_ingest_loss_events_total`, `polymarket_ingest_request_duration_seconds` | | `ingestor/health.py:115-150`, `ingestor/trade_poller.py:111-134` | `tests/ingestor/test_health_server.py`, `tests/ingestor/test_trade_poller.py` | RP-33, RP-72 (latency histogram not listed) |
| EA-54 | Outbound: Polymarket Data API `GET /v2/trades` (anonymous; cursor walk, `limit=1000`, ≤20 pages/20,000 rows per cycle) | client | `ingestor/acquisition.py:V2TradesSource`, `ingestor/v2_cursor_walk.py` | `tests/ingestor/test_v2_acquisition.py`, `tests/ingestor/test_v2_cursor_walk.py` | RP-65, RP-66 |
| EA-55 | *(Removed in PR [#339](https://github.com/pselamy/polymarket-insider-tracker/pull/339), `553b574`)* Legacy v1-envelope trades client | removed; use a v2 envelope endpoint | [CHANGELOG.md](../../CHANGELOG.md) (legacy trades client migration) | none | RP-66 |
| EA-56 | Outbound: Gamma `GET /markets` (ranked 24h volume) and `GET /markets/keyset` (open-market rotation) | client | `ingestor/gamma_client.py` | `tests/ingestor/test_gamma_client.py` | RP-41 |
| EA-57 | Outbound: CLOB REST via `py-clob-client` with a token-bucket rate limiter | client | `ingestor/clob_client.py:ClobClient`, `RateLimiter` | `tests/ingestor/test_clob_client.py` | RP-75 |
| EA-58 | Outbound: Polygon JSON-RPC (nonce, balances, transfer logs) with fallback | client | `profiler/chain.py:PolygonClient`, `profiler/_funding_rpc.py` | `tests/profiler/test_chain.py`, `tests/profiler/test_chain_failover.py` | RP-52 |
| EA-59 | Outbound: Discord webhook and Telegram Bot API (see EA-45, EA-46) | client | `alerter/channels/` | `tests/alerter/test_dispatcher.py` | RP-08 |
| EA-60 | *(Removed in PR #255, `be89ffb`, 2026-12-10)* Legacy WebSocket client | removed; no WebSocket client remains in `src/` | removed (PR #255) | none | RP-75 (removed) |

The tracker exposes no inbound webhook and no WebSocket server.

## 5. Persistent state

The application writes no files. `src/` contains no `open(..., "w")`, `write_text`, or file logging
handler. Persistent state lives in PostgreSQL and Redis.

| ID | Surface | Contents | Defined in | Test | README |
|---|---|---|---|---|---|
| EA-61 | PostgreSQL table `risk_assessments` (scores, signal fields, `threshold_at_eval`, `scoring_algorithm_version`, `scoring_config` holding the 004.1 evidence document, `delivery_disposition`, `delivery_channels`, `dry_run`, volume and wallet companions) | rows | `storage/models.py`, `assessment_row.py`, `alembic/versions/rev_20260522_1130_risk_assessments.py`, `rev_20260910_0000_safe_observable_operation.py` | `tests/storage/test_risk_assessments_schema.py`, `tests/test_persist_assessment.py` | RP-48, RP-62 |
| EA-62 | PostgreSQL tables `wallet_profiles`, `funding_transfers` | rows | `storage/models.py`, `storage/repos.py` | `tests/storage/test_repos.py` | RP-45 |
| EA-63 | Retired `wallet_relationships` storage (PIT-DEC-027, #323) | removed | Alembic `005_drop_wallet_relationships` | `tests/integration/test_wallet_relationships_migration.py` | no |
| EA-64 | PostgreSQL table `pipeline_terminal_errors` (`reason`, `worker`, `recorded_at`) | rows | `storage/models.py`, `terminal_errors.py`, `alembic/versions/rev_20260920_0000_terminal_errors.py` | `tests/test_terminal_error_durable.py` | not documented |
| EA-65 | Redis `polymarket:ingest:<source-id>:{checkpoint,identities,loss-events}` | boundary, identity window, loss events | `ingestor/observation_boundary.py` | `tests/ingestor/test_observation_boundary.py`, `tests/integration/test_redis_contract.py` | RP-68 |
| EA-66 | Redis `alert:dedup:<channel>:<wallet>:<market>` (TTL `DETECTOR_DEDUP_WINDOW_SECONDS`), `alert:ambiguous:<channel>:<wallet>:<market>` (60 s), `alert:record:<id>`, `alert:index:time`, `alert:index:wallet:<w>`, `alert:index:market:<m>` | dedup and history | `alerter/history.py:AlertHistory` | `tests/alerter/test_history.py`, `tests/alerter/test_deduplication.py` | RP-36, RP-37 |
| EA-67 | Redis `polymarket:market:<id>` (market metadata cache) | metadata | `ingestor/metadata_sync.py` | `tests/ingestor/test_metadata_sync.py` | no |
| EA-68 | Redis `polymarket:volume:<id>` (24h volume observations) | volume | `ingestor/volume_store.py` | `tests/ingestor/test_volume_store.py` | no |
| EA-69 | *(Removed in PR [#338](https://github.com/pselamy/polymarket-insider-tracker/pull/338), `7e277b4`)* Unused `RiskScorer` Redis prefix and constructor parameters | removed; scoring does not use Redis | [CHANGELOG.md](../../CHANGELOG.md) (RiskScorer constructor migration) | NONE | no |
| EA-70 | Research tool output files (`--out` JSON) | written only by `scripts/spec004_evidence/*` | `scripts/spec004_evidence/` | `tests/spec004_evidence/` | no |

## 6. Public Python modules

Each subpackage declares these names in `__all__` (the top-level package defines only `__version__`). Nothing outside this repository is known to import
them, and the package is not published to PyPI, but they are importable and therefore exposed.

| ID | Module | Exported names | Runtime use by `pipeline.py` | Test |
|---|---|---|---|---|
| EA-71 | `polymarket_insider_tracker` | `__version__` | yes | `tests/test_main.py` |
| EA-72 | `polymarket_insider_tracker.ingestor` | `ClobClient`, `ClobClientError`, `RetryError`, `HealthMonitor`, `HealthReport`, `HealthStatus`, `StreamHealth`, `StreamStatus`, `MarketMetadataSync`, `MetadataSyncError`, `SyncState`, `SyncStats`, `Market`, `MarketMetadata`, `Orderbook`, `OrderbookLevel`, `Token`, `TradeEvent`, `derive_category`, `IngestionState`, `IngestionStatus`, `TradePoller`, `TradeObservation`, `TradesSourceError`, `TradesTerminalError`, `TradesTransientError` | yes | `tests/ingestor/` |
| EA-73 | `polymarket_insider_tracker.ingestor` (former unwired names) | *(Removed in PR #255, `be89ffb`, 2026-12-10)* Redis Streams publisher and WebSocket exports removed from `ingestor/__init__.py` and modules deleted | removed (PR #255) | none |
| EA-74 | `polymarket_insider_tracker.profiler` | `WalletAnalyzer`, `EntityRegistry`, `EntityType`, `FundingChain`, `FundingTracer`, `FundingTransfer`, `PolygonClient`, `PolygonClientError`, `RateLimitError`, `RPCError`, `Transaction`, `WalletInfo`, `WalletProfile` | yes (`EntityRegistry` through `WalletAnalyzer`/`FundingTracer`) | `tests/profiler/` |
| EA-75 | `polymarket_insider_tracker.detector` | `FreshWalletDetector`, `FreshWalletSignal`, `RiskAssessment`, `RiskScorer`, `SignalBundle`, `SizeAnomalyDetector`, `SizeAnomalySignal` | yes | `tests/detector/` |
| EA-76 | `polymarket_insider_tracker.detector` (former unwired names) | *(Removed in PR #255, `be89ffb`, 2026-12-10)* Sniper clustering exports removed from `detector/__init__.py` and `detector/models.py` and module deleted | removed (PR #255) | none |
| EA-77 | `polymarket_insider_tracker.alerter` | `AlertChannel`, `AlertDispatcher`, `AlertFormatter`, `AlertHistory`, `AlertRecord`, `CircuitBreakerState`, `DiscordChannel`, `DispatchResult`, `FormattedAlert`, `TelegramChannel` | yes | `tests/alerter/` |
| EA-78 | `polymarket_insider_tracker.storage` | `Base`, `DatabaseManager`, `FundingRepository`, `FundingTransferDTO`, `FundingTransferModel`, `PipelineTerminalErrorModel`, `WalletProfileDTO`, `WalletProfileModel`, `WalletRepository`, `create_async_db_engine`, `create_async_session_factory`, `create_sync_engine`, `create_sync_session_factory`, `init_async_db`, `init_db` ([storage exports](../../src/polymarket_insider_tracker/storage/__init__.py); relationship exports removed in PR [#341](https://github.com/pselamy/polymarket-insider-tracker/pull/341)) | yes | `tests/storage/` |
| EA-79 | Top-level modules without `__all__` that other code imports: `config` (`Settings`, `get_settings`), `pipeline` (`Pipeline`, `PipelineState`), `shutdown` (`GracefulShutdown`), `redaction`, `endpoints`, `deprecated_api_key` | as named | yes | `tests/test_config.py`, `tests/test_pipeline.py`, `tests/test_shutdown.py`, `tests/test_redaction.py`, `tests/test_endpoints.py`, `tests/test_api_key_deprecation.py` |

## 7. Defaults that make a feature unreachable

| ID | Default | Effect | Evidence |
|---|---|---|---|
| EA-U1 | `DETECTOR_ALERT_THRESHOLD=0.80` against a score ceiling of `0.450` | **Confirmed.** No alert is sent on defaults: Discord, Telegram, deduplication and the ambiguity window never run. The ceiling is `0.75 × (0.35 + 0.25) = 0.450` (niche size signal at saturated confidence); the fresh-wallet group contributes `0` before T027 qualification, so the `1.2×` two-group bonus cannot apply. `alert_path_report(0.80)` returns `unreachable, ceiling 0.450`; `alert_path_report(0.45)` returns `reachable`. | `detector/scorer.py:size_group_score`, `detector/alert_path.py:_best_case_ceiling`, `tests/detector/test_reachability.py` |
| EA-U2 | `DEFAULT_WEIGHTS["fresh_wallet"] = 0.40` | Unreachable on every configuration: `calculate_weighted_score` reads only the size signal while `wallet_group_status = unqualified_pre_T027`, a code constant, not a setting. | `detector/scorer.py:calculate_weighted_score`, `detector/alert_path.py:LIVE_CAPABILITY` |
| EA-U3 | `MULTI_SIGNAL_BONUS_2 = 1.2` | Unreachable for the same reason (needs two scoring groups). | `detector/scorer.py:apply_multi_signal_bonus` |
| EA-U4 | `POLYMARKET_TRADES_URL` default `/v2/trades` | The 10,000-row page and `offset=10000` recovery client (EA-55) was removed, including for custom URLs. Accepted URLs require a v2 envelope. | PR [#339](https://github.com/pselamy/polymarket-insider-tracker/pull/339), [CHANGELOG.md](../../CHANGELOG.md), [`ingestor/acquisition.py:341`](../../src/polymarket_insider_tracker/ingestor/acquisition.py#L341) |
| EA-U5 | `POLYMARKET_WS_URL` | Unreachable by design: the setting is validated with a deprecation warning on load and never read for acquisition (legacy WebSocket handler deleted in PR #255). | `config.py`, `pipeline_components.py` |
| EA-U6 | `HEALTH_PORT=8080` and Compose `ADMINER_PORT=8081` | Resolved: default host ports are distinct. Explicitly choosing Adminer port 8080 requires a different health port. | `docker-compose.yml:42`, `config.py:Settings.health_port` |
| EA-U7 | `DETECTOR_SIZE_VOLUME_THRESHOLD` accepts values `> 1.0` | Not a default, and allowed on purpose (spec 004 research R03: no invented maximum of 1). A value above 1.0 requires a trade larger than the whole 24h volume. Listed because the README claims the range is `(0.0, 1.0]`. | `config.py:DetectorSettings.size_volume_threshold`, `tests/test_config.py:test_detector_settings_size_volume_threshold_ratio_above_one_allowed` |

### Correction (originally appended 2026-12-11; EA-52 row now aligned)

EA-52 previously listed top-level `/health` fields `ingestion` and `trades`. The served body has neither:
per-component status is under `components` (`components.ingestion`) and stream status under
`streams` (`streams.trades` after trade processing). See `src/polymarket_insider_tracker/ingestor/health.py:674` and
`src/polymarket_insider_tracker/ingestor/alert_path_health.py:54`. Story-level HTTP coverage of EA-49 to EA-53
is audited in
[`docs/testing/story-coverage.md`](../testing/story-coverage.md).
