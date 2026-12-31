# Polymarket Insider Tracker

**Monitor public Polymarket trades for size anomalies, niche-market context, and wallet observations.**

[![CI](https://github.com/pselamy/polymarket-insider-tracker/actions/workflows/ci.yml/badge.svg)](https://github.com/pselamy/polymarket-insider-tracker/actions/workflows/ci.yml)
[![Python 3.11–3.13](https://img.shields.io/badge/python-3.11%20%7C%203.12%20%7C%203.13-blue.svg)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

Near-real-time monitoring of suspicious Polymarket trading patterns (size anomalies relative to usable 24-hour market volume with niche-market context, low-activity proxy-wallet observations, and best-effort funding-chain enrichment), heuristic risk scoring with versioned `004.1` evidence envelopes, and deduplicated Discord/Telegram alert delivery.

---

## Supported Runtime

- CPython 3.11, 3.12, and 3.13 are supported. Python 3.10 and 3.14+ are intentionally rejected by
  project metadata until their complete locked matrices are approved.
- Ubuntu 24.04 x86_64 is the blocking Linux reference environment. This does not certify every Linux
  distribution, libc, or architecture.
- Apple Silicon macOS (`arm64`) is supported with local
  release evidence with Docker services.
- uv `>=0.11,<0.12` and the checked-in `uv.lock` define reproducible installation. CI installs uv
  0.11.26 exactly; later uv versions must first be admitted by an approved support change.

Run `uv run --env-file .env python scripts/verify.py --profile all` for the complete local gate, or select `static`,
`compatibility`, or `services` for the independently runnable profiles described below.

---

## Foundation Quick Start (under 5 minutes)

The measured foundation path includes locked Python dependency installation and excludes only the first
download of the PostgreSQL and Redis container images. It verifies the local runtime and services; it
does not contact Polymarket, Polygon, Discord, or Telegram.

### 1. Install

```bash
# Requires: Python 3.11, 3.12, or 3.13; uv 0.11; Docker with Compose
git clone https://github.com/pselamy/polymarket-insider-tracker.git
cd polymarket-insider-tracker
uv sync --locked --all-extras
```

The checked-in `uv.lock` is the reproducible dependency authority. Editable pip installation is an
unsupported convenience and is not equivalent verification evidence.

### 2. Configure

```bash
cp .env.example .env
# Edit .env if the default loopback ports or development credentials conflict locally.
```

New configurations use one Psycopg 3 URL for the application and Alembic:

```text
postgresql+psycopg://tracker:dev_password@localhost:5432/polymarket_tracker
```

### 3. Start infrastructure

```bash
docker compose up -d --wait postgres redis
docker compose ps
```

### 4. Verify services and migrations safely

```bash
uv run --env-file .env python scripts/runtime_services.py --phase all
```

This probes PostgreSQL and Redis, then runs upgrade → downgrade → upgrade against a generated disposable
loopback database. It always attempts to remove that database and never downgrades or drops the normal
application database named in `.env`. The `services` verification profile additionally runs the shared
Redis behavioral contract (`tests/integration/test_redis_contract.py`) against that loopback Redis inside
a disposable key namespace, proving the in-memory `fakeredis` used by unit tests matches the real service.

### 5. Migrate the application database and start

```bash
uv run --env-file .env alembic upgrade head
uv run --env-file .env polymarket-insider-tracker --config-check  # or: uv run --env-file .env python -m polymarket_insider_tracker --config-check
uv run --env-file .env polymarket-insider-tracker                 # or: uv run --env-file .env python -m polymarket_insider_tracker
```

The final command contacts configured external services. It is outside the deterministic foundation
verification above.

### Newcomer walkthrough: disclosure and an offline dry run

After the configuration step above, check the default alert path without contacting services:

```bash
uv run --env-file .env polymarket-insider-tracker --config-check
```

With the default `DETECTOR_ALERT_THRESHOLD=0.80`, the output includes:

<!-- walkthrough-default:start -->
```text
  Dry Run: False
  Alert Path: unreachable (threshold 0.800, best-case score 0.450, wallet group unqualified_pre_T027)
```
<!-- walkthrough-default:end -->

The pre-T027 best-case score is 0.450, so the default threshold cannot be reached. To inspect a
reachable configuration without starting the tracker, run:

```bash
DETECTOR_ALERT_THRESHOLD=0.40 uv run --env-file .env polymarket-insider-tracker --config-check --dry-run
```

The output includes:

<!-- walkthrough-dry-run:start -->
```text
  Dry Run: True
  Alert Path: reachable (threshold 0.400, best-case score 0.450, wallet group unqualified_pre_T027)
```
<!-- walkthrough-dry-run:end -->

For a deterministic offline dry-run alert, run the integration test from the repository root:

```bash
uv run pytest tests/integration/test_newcomer_walkthrough.py::test_newcomer_walkthrough_default_disclosure_and_040_dry_run -v -s
```

It runs a fake public trade source and fake notification channels with the real detector,
formatter and local test database. It prints the [sample alert](#sample-alert), persists the
assessment as `dry_run`, and verifies no notification or alert deduplication/ambiguity key is
written. Persistence in the application is conditional on `DETECTOR_PERSIST_ASSESSMENTS=true`.
The test uses the 0.40 threshold; the application default stays 0.80.

To monitor public trades in a dry run instead, after starting and migrating the infrastructure:

```bash
DETECTOR_ALERT_THRESHOLD=0.40 uv run --env-file .env polymarket-insider-tracker --dry-run
```

This last command contacts configured external data services; press Ctrl+C to stop it. A live
run only formats an alert if a qualifying trade is observed.

### CLI Options

Both entry points invoke the same flat command (`polymarket_insider_tracker.__main__:main`) with identical flags, output, and exit codes:

```text
polymarket-insider-tracker [OPTIONS]
python -m polymarket_insider_tracker [OPTIONS]
```

| Option | Default | Environment Variable | Description |
|--------|---------|----------------------|-------------|
| `-h`, `--help` | `false` | None | Show this help message and exit (without loading configuration). |
| `--version` | `false` | None | Show program version (`polymarket-insider-tracker 0.1.0`) and exit without loading configuration. |
| `--config-check` | `false` | None | Validate offline configuration syntax, print a redacted summary, and exit without starting the pipeline or contacting external services. |
| `--log-level <DEBUG\|INFO\|WARNING\|ERROR\|CRITICAL>` | `INFO` | `LOG_LEVEL` | Override logging level (case-sensitive). |
| `--dry-run`, `--nodry-run` | `false` | `DRY_RUN` | Run pipeline without sending alerts or writing Redis alert deduplication or ambiguity-claim keys. Use `--nodry-run` (or `--dry-run=false`) to override `DRY_RUN=true`. |
| `--health-port <1-65535>` | `8080` | `HEALTH_PORT` | Override HTTP port for `/live`, `/ready`, `/health`, and `/metrics` (base-10 integer in `1`–`65535`). |

**Precedence**: `CLI flag > environment variable (process environment > .env) > default`. A valid CLI flag overrides an invalid environment variable or `.env` value before settings validation runs, and a valid process environment variable overrides an invalid `.env` value. Value flags (`--log-level`, `--health-port`) accept `--flag VALUE` or `--flag=VALUE`. Long boolean flags accept `--flag`, `--no<flag>`, or `--flag=true|false` (no space-separated value; `true`, `false`, `t`, `f`, `1`, `0` case-insensitive); `-h` is accepted only as a bare short alias for `--help`. Repeated occurrences of `--config-check`, `--log-level`, `--dry-run`, and `--health-port` follow last-wins semantics (provided each occurrence parses cleanly), whereas `-h`/`--help` and `--version` are eager and exit immediately on their first true occurrence left-to-right (before any later negation or other eager flag, unless an earlier known-flag parse error occurs or a preceding `--` terminates option parsing). No sub-commands, positional arguments, `--` separator, or Abseil `--flagfile`/`--undefok` directives are accepted (rejected with exit `2` when no eager help or version fires; `--flagfile` never opens a file).

#### Exit Codes

| Code | Meaning |
|------|---------|
| `0` | Success (graceful shutdown, `--config-check` passed, `--help`, `--version`) |
| `1` | Runtime error (unhandled exception, worker crash, health bind failure, or shutdown timeout) |
| `2` | Configuration or CLI usage error (invalid/unknown flag, unexpected positional argument, or failed settings validation) |
| `130` | Interrupted by user (`SIGINT` / `KeyboardInterrupt` before graceful shutdown, or second `SIGINT` during shutdown) |
| `141` | Broken output pipe (downstream `stdout` closed early; `128 + SIGPIPE`) |
| `143` | Terminated by `SIGTERM` (second `SIGTERM` during shutdown, or `SIGTERM` before signal handlers are installed) |
| `128+N` | Other unhandled OS signal `N` (standard POSIX termination status) |

#### CLI Migration Notes (`absl-py` parser, `PIT-DEC-007`)

- **No prefix abbreviations (`PIT-DEC-007` `#1`)**: Undocumented `argparse` prefix abbreviations (such as `--dry`, `--conf`, `--ver`, `--log`, `--hea`, `--hel`, `--he`, `--h`) are rejected as unknown flags (exit `2`). Pass full canonical flag names (`--dry-run`, `--nodry-run`, `--config-check`, `--version`, `--log-level`, `--health-port`, `--help`) or `-h`.
- **Typed `cli_flags` Python API replaces `create_parser()` (`PIT-DEC-007` `#3`)**: `polymarket_insider_tracker.__main__.main(argv)` is unchanged. Callers that imported `create_parser()` or passed an `argparse.Namespace` to `apply_cli_overrides()` should migrate to `polymarket_insider_tracker.cli_flags` (`parse_cli_flags(argv)` returning `ParsedCliFlags` with tri-state `dry_run: bool | None`, `registered_flag_names()`, `render_help_text()`, `CliUsageError`) and pass `ParsedCliFlags` to `apply_cli_overrides(settings, parsed)`.
- **No `argparse.ArgumentParser` return value or shim (`PIT-DEC-007` `#4`)**: `create_parser()` and `import argparse` are removed from `__main__.py` with no compatibility shim; callers that previously checked `isinstance(create_parser(), argparse.ArgumentParser)` or called `.add_argument(...)` should construct their own `argparse.ArgumentParser` or wrap `main(argv)` / `parse_cli_flags(argv)` directly.

### Health & Observability Endpoints

When running, the tracker serves HTTP health and metrics endpoints on `--health-port` (default `8080` or `HEALTH_PORT`). The server is **unauthenticated** and `HEALTH_HOST` defaults to `0.0.0.0`, binding all interfaces: anyone with network access can read the endpoint data below. For local hardening, set `HEALTH_HOST=127.0.0.1` in `.env`, or restrict access with a firewall or network policy.

- **`/live`**: HTTP 200 `{"live": true}` while the event loop runs.
- **`/ready`**: JSON includes `ready`, component names and statuses when checks are registered, and a `reason` on failure. HTTP 200 `{"ready": true, "components": {...}}` when PostgreSQL, Redis, and trade acquisition can make progress; HTTP 503 when a required dependency is unavailable, ingestion has terminally failed, or the trade source has no recent successful acquisition (a source that never connected — or whose last completed fetch is older than the staleness threshold — is `down`, not ready). A recoverable `degraded` or `possible-data-loss` source with fresh successful acquisitions stays ready but is reported as `"degraded"` in the components summary with its error in `/health`.
- **`/health`**: JSON includes `status`, `uptime_seconds`, `last_acquisition_time`, `last_trade_time`, `acquisition_freshness_seconds`, `trade_freshness_seconds`, `total_events_received`, `total_events_per_second`, `components` (status, latency and last error), `streams` (status, event count, rate, last event time and last error), `last_error`, `timestamp`, and the pipeline `alert_path` (`status`, `threshold`, `ceiling`, `wallet_group_status`, `wallet_age_source`). Detailed JSON report with component statuses (`up`, `down`, `degraded`), probe latencies, successful-acquisition timestamps, quiet-period indicators, and a top-level `last_error` carrying the most recent worker or per-trade processing error (`null` when none). URLs and error text are centrally redacted, so credentials never appear in health output or logs.
- **`/metrics`**: Prometheus default process, Python and platform metrics plus registered application metrics: `polymarket_events_total`, `polymarket_events_per_second`, `polymarket_stream_status`, `polymarket_last_event_timestamp`, `polymarket_event_latency_seconds`, `polymarket_health_status`, `polymarket_ingest_state`, `polymarket_ingest_requests_total`, `polymarket_ingest_rows_total`, `polymarket_ingest_boundary_timestamp_seconds`, `polymarket_ingest_provider_lag_seconds`, `polymarket_ingest_page_span_seconds`, `polymarket_ingest_loss_events_total`, and `polymarket_ingest_request_duration_seconds` (with Prometheus histogram and counter series). The overall-health gauge is computed from the same combined snapshot as `/health`, so the two can never disagree about the same state.

### Safe Alert Delivery & Deduplication

- **`--dry-run`**: Skips notification sends and Redis alert deduplication and ambiguity-claim writes. When `DETECTOR_PERSIST_ASSESSMENTS=true` (default), the pipeline attempts to write signal-bearing and detector-failure assessments to PostgreSQL; qualifying alerts have `delivery_disposition="dry_run"`, below-threshold assessments have `below_threshold`, and detector-failure-only assessments have `detector_failure`. When false, those assessment writes are skipped. Fresh-wallet profiles, funding transfers, and terminal errors may still be written to PostgreSQL, and ingestion checkpoints, observed identities, loss events, and market and enrichment caches may still be written to Redis.
- **Channel-Scoped Deduplication**: Delivery history is tracked per channel (`alert:dedup:<channel>:<wallet>:<market>`). If delivery fails for one channel, it remains eligible for retry while successful channels are deduplicated.
- **Ambiguity Suppression Window**: On channel delivery timeout, a 60-second window (`alert:ambiguous:<channel>:<wallet>:<market>`) suppresses immediate duplicate alerts while downstream delivery is indeterminate. The dispatcher attempts to acquire the same key atomically before each send and releases it on a confirmed outcome, so concurrent dispatches of one wallet/market identity are normally suppressed; claim errors favor delivery. A send that exceeds its 45s logical deadline is classified ambiguous regardless of any late result, and if it resists cancellation the guard attempts to renew the claim while the send remains in flight. A duplicate alert remains possible after an ambiguous timeout once the suppression window expires.

#### Outbound Alert Data

When an assessment meets or exceeds `DETECTOR_ALERT_THRESHOLD`, `--dry-run` (`DRY_RUN=true`) is not active, and a delivery channel is configured, the tracker sends an HTTP `POST` JSON payload to the configured third-party endpoint:

- **Discord** (`DISCORD_WEBHOOK_URL`): `POST` to the configured webhook URL (typically a `discord.com` webhook endpoint) with JSON body `{"embeds": [<embed>]}`. The webhook URL path itself authenticates the request.
- **Telegram** (`TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID`): `POST` to `https://api.telegram.org/bot<TELEGRAM_BOT_TOKEN>/sendMessage` on host `api.telegram.org` with JSON body `{"chat_id": ..., "text": ..., "parse_mode": "MarkdownV2", "disable_web_page_preview": false}`. Because `disable_web_page_preview` is `false`, Telegram may fetch link previews for the included Polygonscan and Polymarket URLs.

The production pipeline uses `AlertFormatter(verbosity="detailed")` (`compact` omits the volume-comparison line and Discord confidence field). The table below enumerates every field transmitted in each outbound alert payload:

| Category | Discord Webhook Payload (`embeds[0]`) | Telegram Bot API Payload (`sendMessage` JSON) |
|----------|---------------------------------------|-----------------------------------------------|
| Envelope & routing | `embeds[0].title` (`🚨 Suspicious Activity Detected`) and `embeds[0].color` (integer red/orange/yellow by score thresholds `0.7` / `0.5`). | Top-level `chat_id` (`TELEGRAM_CHAT_ID`), `parse_mode` (`MarkdownV2`), `disable_web_page_preview` (`false`), and `text` starting with `🚨 *Suspicious Activity Detected*`. |
| Wallet identity & explorer link | `Wallet` field with truncated address (`` `0x1234...5678` ``; plus optional `(Age: <N>m)` / `(Age: <N>h)` only if `age_hours` is populated—omitted in live runs where wallet age is unknown) and `embeds[0].url` carrying the **full 42-character wallet address** (`https://polygonscan.com/address/<wallet_address>`). | `*Wallet:*` line with truncated address (`` `0x1234...5678` ``; same optional age suffix when known, omitted in live runs) and `[View Wallet](https://polygonscan.com/address/<wallet_address>)` link carrying the **full 42-character wallet address**. |
| Market context & link | `Market` field with market title (`event_title`, falling back to `market_slug` or `Unknown Market`), linked to `https://polymarket.com/event/<market_slug>` when `market_slug` is present (plain title otherwise). | `*Market:*` line with market title (same fallback), linked to `https://polymarket.com/event/<market_slug>` when `market_slug` is present, plus a `[View Market](https://polymarket.com/event/<market_slug>)` link line when `market_slug` is present. |
| Trade details | `Trade` field with side (`BUY`/`SELL`), outcome label, execution price (`$0.000`), and USDC notional amount (`$0,000.00`). | `*Trade:*` line with side (`BUY`/`SELL`), outcome label, execution price (`$0.000`), and USDC notional amount (`$0,000.00`). |
| Volume comparison (`detailed` only) | `Size vs 24h volume` field (when a size-anomaly signal fired) with trade notional as a percentage of 24h volume and formatted 24h USD volume (e.g., `32.50% of $10,000`, or percentage alone if daily volume is absent), or `unavailable (<state>)` when unmeasured. | `*Size vs 24h volume:*` line (when a size-anomaly signal fired) with the same percentage and 24h USD volume or `unavailable (<state>)`. |
| Risk score, signals & confidence | `Risk Score` field (`0.00` + `LOW`/`MEDIUM`/`HIGH`), `Signals` field when scoring signals fired (`Large Position`, `Niche Market`; wallet group never listed pre-T027), and `Confidence` field (**Discord `detailed` verbosity only**, when size anomaly fired: `Size Anomaly: <N>%`). | `*Risk Score:*` line (`0.00` + `LOW`/`MEDIUM`/`HIGH`) and `*Signals:*` line when scoring signals fired (`Large Position`, `Niche Market`). Does not send the `Confidence` percentage or numeric embed color. |
| Research-only disclaimer | `embeds[0].footer.text`: `Polymarket Insider Tracker \| Heuristic research signals are evidence for investigation, not proof of illegal activity or financial advice.` | Final italicized line with the canonical research-only disclaimer (`Heuristic research signals are evidence for investigation, not proof of illegal activity or financial advice.`). |

**Never sent in outbound alert payloads**:

- **Secrets and infrastructure URLs**: `DATABASE_URL`, `REDIS_URL`, `POLYGON_RPC_URL`, `POLYGON_FALLBACK_RPC_URL`, `POLYMARKET_TRADES_URL`, deprecated `POLYMARKET_API_KEY` and `POLYMARKET_WS_URL`, and channel credentials inside alert JSON bodies (`DISCORD_WEBHOOK_URL` is used only as the HTTP POST target URL and `TELEGRAM_BOT_TOKEN` only in the `api.telegram.org` request URL path; neither is placed in any message body or sent to the other channel).
- **Funding-chain enrichment records**: Polygon ERC20 USDC funding traces (`profiler/funding.py`) are persisted locally to PostgreSQL only and never included in alerts.
- **Non-displayed internal and profile fields**: `trade_id`, `transaction_hash`, `condition_id` (`market_id`), `asset_id`, trade `timestamp`, wallet `nonce`, `matic_balance`, `usdc_balance`, `alert_threshold`, and the persisted `004.1` evidence document.

---

## Environment Variables

| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `DATABASE_URL` | Yes | — | PostgreSQL connection string |
| `REDIS_URL` | No | `redis://localhost:6379` | Redis connection string |
| `POLYGON_RPC_URL` | No | `https://polygon-rpc.com` | Polygon RPC endpoint; the default may require an API key |
| `POLYGON_FALLBACK_RPC_URL` | No | — | Fallback RPC endpoint |
| `POLYMARKET_TRADES_URL` | No | `https://data-api.polymarket.com/v2/trades` | Documented anonymous public trades query (official Data API v2). The official v1 URL is retired on 2026-10-24 and is rejected at validation with a migration message; custom HTTP(S) proxies must serve the documented v2 envelope |
| `POLYMARKET_TRADES_COVERAGE` | No | `all` | `all` public participant observations, or the provider's `taker-only` subset |
| `POLYMARKET_TRADES_POLL_INTERVAL_SECONDS` | No | `5` | Seconds between acquisition cycles. Accepted range: integer 1..60. |
| `POLYMARKET_TRADES_RECOVERY_HORIZON_SECONDS` | No | `600` | Identity retention and loss-detection horizon. Accepted range: integer 60..3600. |
| `POLYMARKET_WS_URL` | No | — | **Deprecated.** Accepted only with `ws://`/`wss://`, warns, never used |
| `POLYMARKET_API_KEY` | No | — | **Deprecated.** Accepted with a warning and ignored: every CLOB and trades request is public and anonymous, so no credential is sent. Will be dropped in a later release |
| `DISCORD_WEBHOOK_URL` | No | — | Discord alerts |
| `TELEGRAM_BOT_TOKEN` | No | — | Telegram alerts (needs `TELEGRAM_CHAT_ID` too) |
| `TELEGRAM_CHAT_ID` | No | — | Telegram chat for alerts |
| `DETECTOR_ALERT_THRESHOLD` | No | `0.80` | Minimum weighted risk score [0.0, 1.0] required to trigger an alert (inclusive >=, 0.001 quantum). In the default pre-T027 posture the highest attainable score is 0.450, so the default alert path is disclosed as unreachable unless lowered (e.g. 0.40). Accepted range: float 0..1 inclusive. |
| `DETECTOR_DEDUP_WINDOW_SECONDS` | No | `3600` | Positive integer seconds for channel/wallet/market delivery deduplication TTL; zero and negative values fail configuration validation (`DETECTOR_DEDUP_WINDOW_SECONDS: has an invalid value`); non-integral values also fail validation. Accepted range: positive integer. |
| `DETECTOR_FRESH_TRANSACTION_BOUNDARY` | No | `5` | Exclusive Polygon transaction-count boundary B (> 0) for proxy-wallet low-activity classification (nonce < B). Accepted range: integer 1..9007199254740991. |
| `DETECTOR_SIZE_VOLUME_THRESHOLD` | No | `0.02` | Finite non-boolean float > 0.0 (no upper bound); zero, negative, or non-finite values produce `DETECTOR_SIZE_VOLUME_THRESHOLD: has an invalid value`. Trade-notional / 24h-volume ratio must strictly exceed this threshold for volume-impact scoring. Accepted range: finite float > 0. |
| `DETECTOR_PERSIST_ASSESSMENTS` | No | `true` | Boolean; invalid values produce a boolean parsing validation error. Controls PostgreSQL writes of signal-bearing and detector-failure assessments, including in dry-run mode (see Safe Alert Delivery & Deduplication) |
| `LOG_LEVEL` | No | `INFO` | Logging level |
| `DRY_RUN` | No | `false` | Boolean; invalid values produce a boolean parsing validation error. Skip notification sends and Redis alert deduplication and ambiguity-claim writes; other persistence continues as described above |
| `HEALTH_HOST` | No | `0.0.0.0` | Non-blank health HTTP bind interface; unauthenticated endpoints are exposed on all interfaces by default. Set `127.0.0.1` for local-only access. |
| `HEALTH_PORT` | No | `8080` | Health check HTTP port. Accepted range: integer 1..65535. |

No API keys are needed for basic operation — the Polymarket public trades query and CLOB REST APIs are
public, and no credential is ever sent to the trades endpoint.

### Trade Ingestion

The tracker acquires trades by **near-real-time polling** of the documented Data API v2 public trades
query, not by push delivery. Every cycle (default every 5 seconds; steady-state single-page polling uses
2 requests per 10 seconds, or 0.67% of the published 300 requests per 10 seconds limit, and the
configurable 1-second minimum uses 10 requests per 10 seconds, or 3.33%) starts with one 1,000-row page
(`limit=1000`) using a strictly increasing, clock-safe `end` cutoff so the provider's shared cache never
serves a stale page, and walks returned continuation cursors up to 20 pages (20,000 raw observations per
cycle, with no `offset`-based recovery request). Every physical attempt—each cursor page and each retry—is
bounded by a local rolling ceiling of 30 attempt starts per 10 seconds (10% of the published 300/10 s
limit). The poller validates and sorts rows on the client, de-duplicates by a composite observation
identity, and delivers each new observation to the detection pipeline **at most once**, oldest first
(`PIT-DEC-008`): exact repeats are suppressed, while a trade whose downstream callback fails is logged,
counted in `callback_errors` (or surfaced as a processing error in `/health` `last_error` when caught by
`Pipeline.process_trade`), recorded as observed, and is not retried without stalling the boundary.
Coverage defaults to all public participant observations (`taker_only=false`); several wallet rows per
transaction are legitimate and distinct, while exact repeats are suppressed.

A durable complete-through boundary, the recent identity window, and loss events live in Redis. How a cycle
updates that boundary depends on the cycle's starting state and result:

- **First start (no saved boundary)**: the walk stops after the first page without checking continuity
  proof; on the first cycle with eligible observations, the poller anchors the boundary at the newest
  eligible row (`first-start`), retains recent identities within the recovery horizon, emits nothing
  downstream, and marks healthy (`running`).
- **Restart older than the recovery horizon**: the walk stops after the first page without checking
  continuity proof; on the first cycle with eligible observations, the poller writes a durable, logged
  `restart-beyond-horizon` loss event, re-anchors the boundary at the newest eligible row (`re-anchored`)
  without emitting pre-anchor rows, and marks healthy (`running`).
- **Empty response** (zero eligible observations at or before the cycle cutoff): does not advance the
  boundary or open a new gap; an empty page with a continuation cursor keeps walking, and a terminal empty
  cycle increments `empty_responses`, updates `last_success_at`, resets transient failure counters, and
  marks healthy (`running`, or preserves an already-open `possible-data-loss` gap and frozen boundary).
- **Walk that proves continuity** (steady state, or a restart within the recovery horizon): after each
  cursor page, the poller checks cumulative continuity back to the saved boundary (the oldest eligible row
  is strictly older than the saved boundary and every retained identity newer than that oldest row
  reappears); once proven, the walk stops, closes any open provisional gap, delivers new eligible
  observations oldest first, atomically advances the boundary to the newest eligible row (`proven`), trims
  identities older than the horizon, and marks healthy (`running`).
- **Walk that exhausts pagination or hits the 20-page (20,000-row) cap without proof** (with eligible
  observations): enters (or stays in) the visible `possible-data-loss` state with a frozen durable
  boundary while new eligible observations keep flowing and their identities are retained provisionally. A
  later cycle that proves back to the frozen boundary closes the gap and resumes proven advances; once the
  frozen boundary ages past the recovery horizon, every open gap is written as a durable, logged loss
  event (`horizon-expired` or `continuity-mismatch`) and the boundary re-anchors (`re-anchored`) before
  returning to `running`.

The 10-minute horizon is a retention and loss-detection bound: reachable depth per cycle is bounded to
up to 20 cursor pages of 1,000 rows (20,000 raw observations total), so the wall-clock span covered
depends on live trade rate and an outage or high-volume burst can produce a recorded loss event before it
is 10 minutes old. Acquisition starts before the market-metadata crawl finishes; metadata only repairs
missing outcomes and enriches detection.

The CLOB crawl caches each page as it arrives. After an interruption it resumes from the cursor
stored in Redis for the cache lifetime. Markets outside the cached pages can still be fetched
individually for detection. An incomplete crawl with an error is visible in `/health`.

The Python `TradePoller.status` property returns an `IngestionStatus` snapshot; its attributes are not top-level `/health` JSON keys (see `src/polymarket_insider_tracker/ingestor/trade_poller.py:138` and `:329`, and `ingestor/health.py:674`). The snapshot exposes the lifecycle state (`running`, `degraded`, `possible-data-loss`, `failed`), last success
and last trade times, provider timestamp lag (freshness, not first-publication latency), duplicate and
invalid-row counts, and recent loss events; Prometheus metrics use the `polymarket_ingest_` prefix.
`POLYMARKET_WS_URL` is deprecated: it is accepted only with a WebSocket scheme, produces an actionable
warning at load and in `--config-check`, and is never used or reinterpreted as an HTTP source.

A bounded, aggregate-only live-safe smoke check is available on demand and never runs in tests or CI:

```bash
uv run --env-file .env python scripts/trades_smoke.py --live --window-seconds 5 --json
```

#### Custom Proxy Migration Note (Data API v2, `PIT-DEC-006`)

- **Breaking change for private v1-format proxies (`FR-021`, `PIT-DEC-006`)**: Previously, setting `POLYMARKET_TRADES_URL` to a custom HTTP(S) proxy whose path was not `/v2/trades` (for example `https://proxy.example.com/trades` or `http://localhost:8080/trades`) fell back to the legacy v1 JSON-array client. Every accepted HTTP(S) `POLYMARKET_TRADES_URL` now speaks the Data API v2 `{data, pagination}` envelope in both production acquisition and `scripts/trades_smoke.py`, while the retired official v1 route (`https://data-api.polymarket.com/trades`) remains rejected at configuration load.
- **Fail-closed behavior if a private proxy still serves v1 JSON arrays**: The tracker fails closed on the first acquisition cycle with terminal `incompatible-schema`, transitions ingestion to `failed`, leaves the durable Redis observation boundary untouched, delivers zero trades, marks `/ready` HTTP `503`, and exits with code `1`.
- **How to migrate**: Upgrade the proxy to serve the documented Data API v2 `{data, pagination}` envelope (supporting `taker_only`, `limit`, `start`, `end`, and `cursor`), or point `POLYMARKET_TRADES_URL` directly at `https://data-api.polymarket.com/v2/trades` (the default). If your proxy cannot yet be upgraded, remain on the prior revision until it is.

---

## What It Detects

| Capability | Status | Description |
|------------|--------|-------------|
| **Size Anomalies** | Operational (Scoring) | Trade notional `> 2%` (`DETECTOR_SIZE_VOLUME_THRESHOLD`) of usable 24-hour Gamma USD volume (`0–600 s` recency window). Order-book depth impact is **non-operational** (`FR-006`). |
| **Niche Market Context** | Operational (Size Modifier) | `1.5x` multiplier on size confidence (or `0.20` base confidence) when usable 24-hour volume is `< $50,000`, or from a real niche-prone category (`science`, `tech`, `finance`, `other`) only when no volume value was observed (`unavailable` or `missing`). Modifies the size group; never counted as a separate detector group (`FR-001`, `FR-005a`). |
| **Low-Activity Proxy Wallets** | Operational Observation (Non-Scoring Pre-T027) | Proxy-wallet (`proxyWallet`) Polygon transaction count `< 5` (`DETECTOR_FRESH_TRANSACTION_BOUNDARY`, exclusive `< B`) on trades `>= $1,000`. Live wallet age has no operational source (`age_state = unknown`); before T027 qualification (`wallet.group_status = unqualified_pre_T027`), observations are recorded in the `004.1` evidence envelope with `confidence = null`, contribution `0`, and `signals_triggered` excluding the wallet group (`FR-007a–c`, `FR-008`). |
| **Funding Chains** | Enrichment Only | Best-effort Polygon ERC20 USDC transfer tracing only (bridged `USDC.e` and native `USDC` via `profiler/funding.py`; native MATIC transfers are not traced), persisted as research context for candidate wallets; never affects risk score, signal count, or alert wording (`FR-013`). |
| **Backtesting & Calibration** | Deferred | Persisted `risk_assessments` rows provide future-compatible research records; no executable backtest or statistical calibration workflow exists in this release (`FR-014`). |

Risk scoring combines signals with the algorithm's immutable default weights (`fresh_wallet: 0.40`, `size_anomaly: 0.35`, `niche_market: 0.25`). The two-group `1.2x` multi-signal bonus is applicable only post-T027 when both signal groups score; the unreachable `3+` signal bonus branch is removed while `multi_signal_bonus_3` stays in `scoring_config` as a neutral compatibility key (`FR-011`). In the default pre-T027 posture only the size group scores, so the maximum attainable score is **0.450** (`0.75 * (0.35 + 0.25)`), below the default `0.80` alert threshold (`DETECTOR_ALERT_THRESHOLD`). The runtime discloses `default alert path unreachable` on the startup log, `--config-check` (`Alert Path:`), and `/health` (`alert_path`). Every persisted assessment records `scoring_algorithm_version = "004.1"` and its complete `004.1` evidence envelope; rows created before versioning existed are labeled `legacy-unversioned`. Heuristic research signals are evidence for investigation, not proof of illegal activity or financial advice (`FR-017`).

### Sample Alert

The block below is the real plain-text output of `AlertFormatter` for a fixture assessment; `tests/test_readme_sample.py` pins it.

<!-- sample-alert:start -->
```text
SUSPICIOUS ACTIVITY DETECTED
==============================

Wallet: 0x7a3c...f91d
Risk Score: 0.45 (LOW); alert threshold 0.400
Market: Will X announce Y by March 2026?
Trade: BUY Yes @ $0.650 | $3,250.00
Size vs 24h volume: 32.50% of $10,000
Signals: Large Position, Niche Market

Wallet: https://polygonscan.com/address/0x7a3c9e2f0d4b8a61c5e7f3b2d9a0c4e8f1a2f91d

Note: Heuristic research signals are evidence for investigation, not proof of illegal activity or financial advice.
```
<!-- sample-alert:end -->

---

## Architecture

```
Public trades query ──> Ingestor ──> Profiler ──> Detector ──> Alerter
(data-api, polled)     (poller)    (on-chain)   (scoring)   (Discord/TG)
        |                                |
   Redis boundary                   Polygon RPC
```

### Components

| Module | Purpose |
|--------|---------|
| `ingestor/` | Near-real-time trade poller (strict rows, durable Redis boundary, loss detection) + CLOB REST client with rate limiting |
| `profiler/` | On-chain Polygon wallet analysis, entity data, and best-effort funding-chain enrichment (research context only; does not affect live risk scores) |
| `detector/` | Size anomaly detection and risk scoring (operational) and pre-T027 low-activity proxy-wallet observation (`FreshWalletDetector`) |
| `alerter/` | Multi-channel dispatch (Discord webhooks, Telegram bot) with dedup |
| `storage/` | SQLAlchemy ORM + Alembic migrations (PostgreSQL) |
| `pipeline.py` | Orchestrator wiring all components together |
| `shutdown.py` | Graceful SIGTERM/SIGINT handling with cleanup callbacks |

---

## Development

See [CONTRIBUTING.md](CONTRIBUTING.md) for setup, tests, and pull requests.

Install the git hooks and run the complete hook set with the locked runner:

```bash
uv sync --locked --all-extras
uv run --locked prek install
uv run --locked prek run --all-files
```

```bash
uv run python scripts/verify.py --profile static
uv run python scripts/verify.py --profile compatibility
uv run --env-file .env python scripts/verify.py --profile services
uv run --env-file .env python scripts/verify.py --profile all
```

The `static` profile checks the lock, Black formatting across the repository, Ruff lint/import rules,
strict mypy, strict Pyright, Vulture dead code detection, Complexipy cognitive complexity analysis, and Ruff C901/E902 cyclomatic and missing-path checks.
Unit tests use working fakes and real values instead of `unittest.mock`; an AST policy test rejects any
spelling of that framework, Redis is `fakeredis` verified by the services-profile contract, and only
external boundaries (alert channels, the CLOB SDK, the Polygon RPC, webhook servers) are faked. Pyright is an additional checker, not a mypy replacement. Its canonical
scope is the complete production package, configured for the lowest supported Python version:

```bash
uv run --isolated --locked --all-extras --python 3.11 pyright
```

`pyproject.toml` keeps that scope in strict mode with no exclusions or baseline. The local stubs under
`typings/` describe only the external `py-clob-client` APIs consumed by the package.
Vulture runs as its own required CI job and verifier gate over `src`, `tests`, `scripts`, `alembic`,
`conftest.py`, and `quality`. It runs at its default confidence
with no baseline, allowlist, ignore list, decorator exemption, or path exclusion:

```bash
uv run --isolated --locked --all-extras --python 3.11 vulture src tests scripts alembic conftest.py quality
```

Complexipy runs as its own required CI job and verifier gate over `src`, `tests`, `scripts`, `alembic`,
`conftest.py`, and `quality`. It enforces a strict maximum cognitive
complexity of 5 for functions and module-level control flow. Explicit flags disable inline suppression,
report-only mode, automatic snapshots, snapshot creation, and cwd-config exclusions:

```bash
uv run --isolated --locked --all-extras --python 3.11 python scripts/complexipy_gate.py src tests scripts alembic conftest.py quality --max-complexity-allowed 5 --no-ignore --ignore-complexity=false --snapshot-ignore=true --snapshot-create=false --exclude=. --check-script=true
```

The launcher validates the exact visible arguments, resolves only the six scope paths to absolute paths,
and invokes the pinned CLI from a fresh temporary working directory. That prevents any repository-working-
directory TOML—including `[diff]` settings—from changing success semantics. `--exclude=.` is a non-matching
CLI pattern and does not exclude repository files.

The static profile also runs Ruff C901 with a maximum per-function cyclomatic complexity of 10 and E902 for missing paths over `src`, `tests`, `scripts`, `alembic`, and `conftest.py`, with inline suppression, Git ignores, and path exclusions disabled.

The `compatibility` profile checks locked imports and the deterministic test suite. The `services`
profile performs real local probes and the disposable migration cycle. Individual commands remain
visible in verifier output and `--help`.

### Docker Services

| Service | Port | Description |
|---------|------|-------------|
| PostgreSQL 15 | 5432 | Primary database |
| Redis 7 | 6379 | Caching, ingestion boundary and alert deduplication state |
| Adminer | 8081 | Database admin UI (optional, `--profile tools`) |
| RedisInsight | 5540 | Redis admin UI (optional, `--profile tools`) |

**Migration:** Adminer now defaults to `http://localhost:8081` instead of port `8080`.
To retain port `8080`, set `ADMINER_PORT=8080` in `.env` and set `HEALTH_PORT` (or
`--health-port`) to a different port when running the tracker.

---

## Troubleshooting

**No trades received**
Check the ingestion state in the logs. `degraded` means transient provider failures are being retried
with bounded backoff; `failed` means a terminal response (HTTP 400/401/403/404/410 or an incompatible
body) stopped acquisition and needs a configuration or provider-contract fix. A terminal ingestion worker failure stops the pipeline with exit code `1`. A quiet interval shows
`last_success_at` advancing while `last_trade_at` does not. Run the live-safe smoke check above to
confirm reachability and schema compatibility.

**`possible-data-loss` in the logs**
The bounded Data API v2 cursor walk (up to 20 pages of 1,000 rows, or 20,000 raw observations total)
returned eligible observations but could not prove continuity to the durable boundary—for example because
more than 20,000 rows were published since the last checkpoint or pagination stopped before reaching it
(empty terminal responses stay healthy and do not open a new gap). Monitoring continues behind a frozen
boundary; if a later cycle proves back to it the gap closes, and once the frozen boundary ages past the
recovery horizon every open gap is recorded as a loss event and the boundary re-anchors. Investigate the
recorded interval rather than assuming coverage.

**`POLYMARKET_WS_URL` deprecation warning**
The WebSocket setting is no longer used. Remove it and configure the `POLYMARKET_TRADES_*` settings.

**Connection timeout / DNS errors**
Verify `https://data-api.polymarket.com` is reachable from your network.

**Database migration errors**
Ensure PostgreSQL is healthy with `docker compose ps` and that `.env` contains a loopback
`postgresql+psycopg://` `DATABASE_URL` matching the Compose credentials. Run
`uv run --env-file .env python scripts/runtime_services.py --phase probe` first, then
`uv run --env-file .env alembic upgrade head`. Bare `postgresql://` and legacy
`postgresql+asyncpg://` values are temporarily normalized with a deprecation warning; migrate them to
the canonical Psycopg spelling. Driver-specific asyncpg query options are rejected before connection.

**Polygon RPC availability**

The default RPC (`https://polygon-rpc.com`) may reject anonymous requests. Set `POLYGON_RPC_URL`
in `.env` to the authenticated endpoint URL supplied by your Polygon RPC provider. The tracker
logs the setting name and HTTP status once when an endpoint returns 401 or 403 and skips that
endpoint until restart. The refusal stays visible in `/health` as `last_error` while a configured
fallback serves wallet reads. Size scoring can continue if every configured endpoint rejects
authentication. Wallet age is unknown because the tracker has no first-transaction history source.
A failed token balance lookup leaves the balance unknown.

After five failed attempts at a retryable HTTP request (about two seconds of backoff
for fast HTTP 503 responses), the primary can pause for up to 60 seconds. If no fallback
can serve the lookup, uncached transaction-count and native-balance reads fail during
that pause, even if the primary has recovered. The tracker skips the fresh-wallet observation
for affected trades, and `/health` can show the wallet profiling error. Size scoring continues.

PublicNode (`https://polygon-bor-rpc.publicnode.com`) and Tenderly
(`https://polygon.gateway.tenderly.co`) are proposed alternatives. Using either requires the
repository owner’s approval and separate, bounded qualification. The runtime default and sample
configuration keep their existing addresses.

---

## Disclaimer

This software is provided for **educational and research purposes only**.

- Trading prediction markets involves significant financial risk
- This tool does not constitute financial advice
- Insider trading is illegal in regulated markets; this tool is for transparency and research
- Users are responsible for compliance with applicable laws

## License

MIT License - see [LICENSE](LICENSE) for details.

## Security

See [SECURITY.md](SECURITY.md) for supported versions and private vulnerability reporting.
