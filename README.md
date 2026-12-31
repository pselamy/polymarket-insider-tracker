# Polymarket Insider Tracker

**Goal: detect informed money before the market moves.**

A free, open-source monitor that scores unusually large bets on Polymarket and can alert you on Discord or Telegram. For researchers, journalists and traders who want to see the evidence. Today: a research preview; by default [no alert can fire yet](#what-it-detects).

[![CI](https://github.com/pselamy/polymarket-insider-tracker/actions/workflows/ci.yml/badge.svg)](https://github.com/pselamy/polymarket-insider-tracker/actions/workflows/ci.yml)
[![Python 3.11–3.13](https://img.shields.io/badge/python-3.11%20%7C%203.12%20%7C%203.13-blue.svg)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

## A bet 70 minutes before the news

At 12:58 a.m. ET on December 28, 2026, a Polymarket account placed its first bet: that the US would strike Cuba.
The market put the chance at roughly 11%. The account had bet $1,127 and collected $9,951
([AP](https://www.click2houston.com/business/2026/12/30/suspicious-polymarket-bets-hit-big-just-before-the-us-strike-on-cuba/)).
The strike was announced 70 minutes after the bet ([BETINT](https://www.betint.net/p/61-brand-new-polymarket-wallets-bet)).
The account was not alone: the analytics firm BETINT counted 61 new accounts with around $17,000 on the strike, and 43 placed their
first bet within an hour of opening the account
([Euronews](https://www.euronews.com/2026/12/30/prediction-market-bets-on-us-attack-on-cuba-draw-scrutiny-over-possible-leaks)).
Timing is not proof, and none of these reports knows who is behind the accounts.

The bets are in public blockchain data, but one small bet says little until someone sets it beside the others. This project
wants to do that while the market is still open. Today, with default settings, it would have missed this case;
[here is what is missing](https://github.com/pselamy/polymarket-insider-tracker/issues/455).

## See an example alert

![Example alert for an invented trade: a $3,250 bet, 32.50% of the market's 24-hour volume of $10,000, with a risk score of 0.45 (LOW) at an alert threshold of 0.400](docs/images/example-alert.svg)

Print it yourself. No keys, no accounts, no Docker; you need Git and [uv](https://docs.astral.sh/uv/) 0.11:

```bash
git clone https://github.com/pselamy/polymarket-insider-tracker.git && cd polymarket-insider-tracker
LOG_LEVEL=ERROR uv run --locked --all-extras pytest tests/integration/test_newcomer_walkthrough.py -qs
```

The second command installs the dependencies, then runs the real detector, scorer and formatter on one invented trade, with
the threshold lowered to 0.40. The test itself contacts no outside service, and the alert appears among the test output.

<details>
<summary>The same alert as text</summary>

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

</details>

## What It Detects

![From a trade to an alert: a public trade is compared with its market's 24-hour volume, when that is known, and scored from 0 to 1, higher in a small market. If the score reaches your threshold, a live run can send an alert to the Discord or Telegram channel you set up. For trades of $1,000 or more the wallet's activity is looked up too, but it does not count yet.](docs/images/trade-to-alert.svg)

| Capability | Today | Description |
|------------|-------|-------------|
| **Unusual size** | Counts towards the score | A trade above 2% (default) of the market's 24-hour volume, when that volume is known |
| **Niche market** | Raises the size score; alone, it adds only a little | A market with less than $50,000 of 24-hour volume |
| **New or quiet wallets** | Recorded, does not count yet | A wallet with fewer than 5 Polygon transactions trading $1,000 or more |
| **Funding chains** | Recorded as context, never scored | A best-effort trace of where the wallet's money came from: ERC20 USDC transfers only (bridged `USDC.e` and native USDC, `profiler/funding.py`); native MATIC transfers are not traced |

**With default settings, no alert can fire.** The best possible score today is 0.450 and the default threshold is 0.80; you can
lower the threshold. New-wallet activity is recorded when a working Polygon endpoint is set, but does not count towards the
score yet. The tracker never places a trade.

Known gaps: no signal looks at many new accounts taking the same side of one market
([#455](https://github.com/pselamy/polymarket-insider-tracker/issues/455)); 24-hour volume is refreshed only for roughly
the top 2,100 markets ([#443](https://github.com/pselamy/polymarket-insider-tracker/issues/443)); wallet data needs a working
Polygon endpoint, and the default one may require a key ([#437](https://github.com/pselamy/polymarket-insider-tracker/issues/437)).
There is no backtest yet. The [scoring contract](docs/scoring.md) has the exact rules and limits.

---

## Run it on live data

You need Docker for PostgreSQL and Redis. Steps 1 to 4 install the tracker and check both services on your machine. They do
not contact Polymarket, Polygon, Discord or Telegram. Step 5 starts it on live public trades.

### 1. Install

```bash
# Requires: Python 3.11, 3.12, or 3.13; uv 0.11; Docker with Compose
git clone https://github.com/pselamy/polymarket-insider-tracker.git
cd polymarket-insider-tracker
uv sync --locked --all-extras
```

This installs the exact versions listed in `uv.lock`. Installing with pip is not supported.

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
loopback database. Once the database is created, it attempts to remove it even if a step fails, and it never downgrades or drops the normal
application database named in `.env`. The `services` verification profile additionally runs the shared
Redis behavioral contract (`tests/integration/test_redis_contract.py`), service-backed journeys and a story gate
against that loopback Redis. The contract compares the in-memory `fakeredis` used by unit tests with the real
service for the operations it covers.

**Do not run the `services` profile against a Redis whose tracker state you want to keep.** Its journeys delete the
saved checkpoint of the default trade source ([#472](https://github.com/pselamy/polymarket-insider-tracker/issues/472)).

### 5. Migrate the application database and start

```bash
uv run --env-file .env alembic upgrade head
uv run --env-file .env polymarket-insider-tracker --config-check  # or: uv run --env-file .env python -m polymarket_insider_tracker --config-check
uv run --env-file .env polymarket-insider-tracker                 # or: uv run --env-file .env python -m polymarket_insider_tracker
```

The last command starts the tracker. It reads live data from Polymarket and Polygon and runs until you press Ctrl+C.
With the default settings it sends no alert. To get alerts, set `DISCORD_WEBHOOK_URL`, or `TELEGRAM_BOT_TOKEN` and
`TELEGRAM_CHAT_ID`, in `.env`, and lower `DETECTOR_ALERT_THRESHOLD` to 0.45 or less.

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

The best possible score today is 0.450, so the default threshold cannot be reached. To inspect a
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
formatter and local test database. It prints the [sample alert](#see-an-example-alert), persists the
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

Exit `1` covers a crash of the trade poller. If the CLOB metadata crawl fails, the tracker logs the
error, keeps polling for trades, and retries the crawl in the background.
`141` applies to `--help`, `--version` and `--config-check`. A first `SIGINT` or `SIGTERM` during a normal run ends with `0`,
or with `1` if the shutdown times out;
the second signal decides between `130` and `143`.

#### CLI Migration Notes (`absl-py` parser)

- **No prefix abbreviations (`PIT-DEC-007` `#1`)**: Undocumented `argparse` prefix abbreviations (such as `--dry`, `--conf`, `--ver`, `--log`, `--hea`, `--hel`, `--he`, `--h`) are rejected as unknown flags (exit `2`). Pass full canonical flag names (`--dry-run`, `--nodry-run`, `--config-check`, `--version`, `--log-level`, `--health-port`, `--help`) or `-h`.
- **Typed `cli_flags` Python API replaces `create_parser()` (`PIT-DEC-007` `#3`)**: `polymarket_insider_tracker.__main__.main(argv)` is unchanged. Callers that imported `create_parser()` or passed an `argparse.Namespace` to `apply_cli_overrides()` should migrate to `polymarket_insider_tracker.cli_flags` (`parse_cli_flags(argv)` returning `ParsedCliFlags` with tri-state `dry_run: bool | None`, `registered_flag_names()`, `render_help_text()`, `CliUsageError`) and pass `ParsedCliFlags` to `apply_cli_overrides(settings, parsed)`.
- **No `argparse.ArgumentParser` return value or shim (`PIT-DEC-007` `#4`)**: `create_parser()` and `import argparse` are removed from `__main__.py` with no compatibility shim; callers that previously checked `isinstance(create_parser(), argparse.ArgumentParser)` or called `.add_argument(...)` should construct their own `argparse.ArgumentParser` or wrap `main(argv)` / `parse_cli_flags(argv)` directly.

### Health & Observability Endpoints

When running, the tracker serves HTTP health and metrics endpoints on `--health-port` (default `8080` or `HEALTH_PORT`). The server is **unauthenticated** and `HEALTH_HOST` defaults to `0.0.0.0`, binding all interfaces: anyone with network access can read the endpoint data below. For local hardening, set `HEALTH_HOST=127.0.0.1` in `.env`, or restrict access with a firewall or network policy.

- **`/live`**: HTTP 200 `{"live": true}` while the event loop runs.
- **`/ready`**: JSON includes `ready`, component names and statuses when checks are registered, and a `reason` on failure. HTTP 200 `{"ready": true, "components": {...}}` when PostgreSQL, Redis, and trade acquisition can make progress; HTTP 503 when a required dependency is unavailable, ingestion has terminally failed, or the trade source has no recent successful acquisition (a source that never connected — or whose last completed fetch is older than the staleness threshold — is `down`, not ready). A recoverable `degraded` or `possible-data-loss` source with fresh successful acquisitions stays ready but is reported as `"degraded"` in the components summary with its error in `/health`.
- **`/health`**: HTTP 503 when `status` is `unhealthy`, otherwise 200. JSON includes `status`, `uptime_seconds`, `last_acquisition_time`, `last_trade_time`, `acquisition_freshness_seconds`, `trade_freshness_seconds`, `total_events_received`, `total_events_per_second`, `components` (status, latency and last error), `streams` (status, event count, rate, last event time and last error), `last_error`, `timestamp`, and the pipeline `alert_path` (`status`, `threshold`, `ceiling`, `wallet_group_status`, `wallet_age_source`). It reports component statuses (`up`, `down`, `degraded`), probe latencies, successful-acquisition timestamps, and quiet-period indicators.
  A Polygon authentication error takes priority in the top-level `last_error` and stays until
  restart. Otherwise `last_error` shows an active CLOB metadata crawl error until a listing
  completes, or the most recent worker or per-trade processing error (`null` when none). URLs and
  error text are centrally redacted to keep credentials out of health output and logs.
- **`/metrics`**: Prometheus default process, Python and platform metrics plus registered application metrics: `polymarket_events_total`, `polymarket_events_per_second`, `polymarket_stream_status`, `polymarket_last_event_timestamp`, `polymarket_event_latency_seconds`, `polymarket_health_status`, `polymarket_ingest_state`, `polymarket_ingest_requests_total`, `polymarket_ingest_rows_total`, `polymarket_ingest_boundary_timestamp_seconds`, `polymarket_ingest_provider_lag_seconds`, `polymarket_ingest_page_span_seconds`, `polymarket_ingest_loss_events_total`, and `polymarket_ingest_request_duration_seconds` (with Prometheus histogram and counter series). The overall-health gauge is computed from the same combined snapshot as `/health`, so the two can never disagree about the same state.

### Safe Alert Delivery & Deduplication

- **`--dry-run`**: Skips notification sends and Redis alert deduplication and ambiguity-claim writes. When `DETECTOR_PERSIST_ASSESSMENTS=true` (default), the pipeline attempts to write signal-bearing and detector-failure assessments to PostgreSQL; qualifying alerts end with `delivery_disposition="dry_run"` (`unrecorded` until the outcome is saved), below-threshold assessments have `below_threshold`, and detector-failure-only assessments have `detector_failure`. When false, those assessment writes are skipped. Fresh-wallet profiles, funding transfers, and terminal errors may still be written to PostgreSQL, and ingestion checkpoints, observed identities, loss events, and market and enrichment caches may still be written to Redis.
- **Channel-Scoped Deduplication**: Delivery history is tracked per channel (`alert:dedup:<channel>:<wallet>:<market>`). If delivery fails for one channel, it remains eligible for retry, by a later qualifying trade of the same wallet and market, while successful channels are deduplicated. After five failures in a row a channel is paused; if three recovery attempts fail too, it stays off until restart ([#471](https://github.com/pselamy/polymarket-insider-tracker/issues/471)).
- **Ambiguity Suppression Window**: On a timeout after the request may have been sent, a 60-second window (`alert:ambiguous:<channel>:<wallet>:<market>`) suppresses immediate duplicate alerts while downstream delivery is indeterminate. The dispatcher attempts to acquire the same key atomically before each send and releases it on a confirmed outcome, so concurrent dispatches of one wallet/market identity are normally suppressed; claim errors favor delivery. A send that exceeds its 45s logical deadline is classified ambiguous regardless of any late result, and if it resists cancellation the guard attempts to renew the claim while the send remains in flight. A duplicate alert remains possible after an ambiguous timeout once the suppression window expires.

#### Outbound Alert Data

When an assessment meets or exceeds `DETECTOR_ALERT_THRESHOLD`, `--dry-run` (`DRY_RUN=true`) is not active, and a delivery channel is configured and not suppressed (deduplication, ambiguity window or paused channel), the tracker sends an HTTP `POST` JSON payload to the configured third-party endpoint, with up to three attempts:

- **Discord** (`DISCORD_WEBHOOK_URL`): `POST` to the configured webhook URL (typically a `discord.com` webhook endpoint) with JSON body `{"embeds": [<embed>]}`. The webhook URL path itself authenticates the request.
- **Telegram** (`TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID`): `POST` to `https://api.telegram.org/bot<TELEGRAM_BOT_TOKEN>/sendMessage` on host `api.telegram.org` with JSON body `{"chat_id": ..., "text": ..., "parse_mode": "MarkdownV2", "disable_web_page_preview": false}`. Because `disable_web_page_preview` is `false`, Telegram may fetch link previews for the included Polygonscan and Polymarket URLs.

The production pipeline uses `AlertFormatter(verbosity="detailed")` (`compact` omits the volume-comparison line and Discord confidence field). The table below enumerates every data field transmitted in each outbound alert payload. Discord fields also carry a layout flag (`inline`). Titles and outcome labels are shortened with `…`, and links are left out, when they do not fit the channel's size limits:

| Category | Discord Webhook Payload (`embeds[0]`) | Telegram Bot API Payload (`sendMessage` JSON) |
|----------|---------------------------------------|-----------------------------------------------|
| Envelope & routing | `embeds[0].title` (`🚨 Suspicious Activity Detected`) and `embeds[0].color` (integer red/orange/yellow by score thresholds `0.7` / `0.5`). | Top-level `chat_id` (`TELEGRAM_CHAT_ID`), `parse_mode` (`MarkdownV2`), `disable_web_page_preview` (`false`), and `text` starting with `🚨 *Suspicious Activity Detected*`. |
| Wallet identity & explorer link | `Wallet` field with truncated address (`` `0x1234...5678` ``; plus optional `(Age: <N>m)` / `(Age: <N>h)` only if `age_hours` is populated—omitted in live runs where wallet age is unknown) and `embeds[0].url` carrying the **full 42-character wallet address** (`https://polygonscan.com/address/<wallet_address>`). | `*Wallet:*` line with truncated address (`` `0x1234...5678` ``; same optional age suffix when known, omitted in live runs) and `[View Wallet](https://polygonscan.com/address/<wallet_address>)` link carrying the **full 42-character wallet address**. |
| Market context & link | `Market` field with market title (`event_title`, falling back to `market_slug` or `Unknown Market`), linked to `https://polymarket.com/event/<market_slug>` when `market_slug` is present (plain title otherwise). | `*Market:*` line with market title (same fallback), linked to `https://polymarket.com/event/<market_slug>` when `market_slug` is present, plus a `[View Market](https://polymarket.com/event/<market_slug>)` link line when `market_slug` is present. |
| Trade details | `Trade` field with side (`BUY`/`SELL`), outcome label, execution price (`$0.000`), and USDC notional amount (`$0,000.00`). | `*Trade:*` line with side (`BUY`/`SELL`), outcome label, execution price (`$0.000`), and USDC notional amount (`$0,000.00`). |
| Volume comparison (`detailed` only) | `Size vs 24h volume` field (when a size-anomaly signal fired) with trade notional as a percentage of 24h volume and formatted 24h USD volume (e.g., `32.50% of $10,000`, or percentage alone if daily volume is absent), or `unavailable (<state>)` when unmeasured. | `*Size vs 24h volume:*` line (when a size-anomaly signal fired) with the same percentage and 24h USD volume or `unavailable (<state>)`. |
| Risk score, signals & confidence | `Risk Score` field (`0.00` + `LOW`/`MEDIUM`/`HIGH`, then the configured alert threshold, `0.000`), `Signals` field when scoring signals fired (`Large Position`, `Niche Market`; wallet group never listed pre-T027), and `Confidence` field (**Discord `detailed` verbosity only**, when size anomaly fired: `Size Anomaly: <N>%`). | `*Risk Score:*` line (`0.00` + `LOW`/`MEDIUM`/`HIGH`, then the configured alert threshold, `0.000`) and `*Signals:*` line when scoring signals fired (`Large Position`, `Niche Market`). Does not send the `Confidence` percentage or numeric embed color. |
| Research-only disclaimer | `embeds[0].footer.text`: `Polymarket Insider Tracker \| Heuristic research signals are evidence for investigation, not proof of illegal activity or financial advice.` | Final italicized line with the canonical research-only disclaimer (`Heuristic research signals are evidence for investigation, not proof of illegal activity or financial advice.`). |

**Never sent in outbound alert payloads**:

- **Secrets and infrastructure URLs**: `DATABASE_URL`, `REDIS_URL`, `POLYGON_RPC_URL`, `POLYGON_FALLBACK_RPC_URL`, `POLYMARKET_TRADES_URL`, deprecated `POLYMARKET_API_KEY` and `POLYMARKET_WS_URL`, and channel credentials inside alert JSON bodies (`DISCORD_WEBHOOK_URL` is used only as the HTTP POST target URL and `TELEGRAM_BOT_TOKEN` only in the `api.telegram.org` request URL path; neither is placed in any message body or sent to the other channel).
- **Funding-chain enrichment records**: Polygon ERC20 USDC funding traces (`profiler/funding.py`) are persisted locally to PostgreSQL only and never included in alerts.
- **Non-displayed internal and profile fields**: `trade_id`, `transaction_hash`, `condition_id` (`market_id`), `asset_id`, trade `timestamp`, wallet `nonce`, `matic_balance`, `usdc_balance`, and the persisted `004.1` evidence document.

---

## Environment Variables

| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `DATABASE_URL` | Yes | — | PostgreSQL connection string |
| `REDIS_URL` | No | `redis://localhost:6379` | Redis connection string |
| `POLYGON_RPC_URL` | No | `https://polygon-rpc.com` | Polygon RPC endpoint; the default may require an API key |
| `POLYGON_FALLBACK_RPC_URL` | No | — | Fallback RPC endpoint |
| `POLYMARKET_TRADES_URL` | No | `https://data-api.polymarket.com/v2/trades` | Documented anonymous public trades query (official Data API v2). The official v1 URL (Data API v1 [retired on November 2, 2026](https://docs.polymarket.com/changelog)) is rejected at validation with a migration message; custom HTTP(S) proxies must serve the documented v2 envelope |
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

No Polymarket key is needed: the public trades query and CLOB REST APIs are public, and no credential is
ever sent to the trades endpoint. The Polygon endpoint is different: the default one may require an API key
(see [Troubleshooting](#troubleshooting)).

### Trade Ingestion

The tracker acquires trades by **near-real-time polling** of the documented Data API v2 public trades
query, not by push delivery. Every cycle (default every 5 seconds; steady-state single-page polling uses
2 requests per 10 seconds, or 0.67% of the published 300 requests per 10 seconds limit, and the
configurable 1-second minimum uses 10 requests per 10 seconds, or 3.33%) starts with one 1,000-row page
(`limit=1000`) using a strictly increasing, clock-safe `end` value (the provider documents
`end` for per-user queries only, see [#467](https://github.com/pselamy/polymarket-insider-tracker/issues/467)), and walks returned continuation cursors up to 20 pages (20,000 raw observations per
cycle, with no `offset`-based recovery request). Every physical attempt—each cursor page and each retry—is
bounded by a local rolling ceiling of 30 attempt starts per 10 seconds (10% of the published 300/10 s
limit). The poller validates and sorts rows on the client, de-duplicates by a composite observation
identity, and delivers each new observation to the detection pipeline **at most once**, oldest first
(`PIT-DEC-008`): exact repeats are suppressed, while a trade whose downstream callback fails is logged,
counted in `callback_errors` (or surfaced as a processing error in `/health` `last_error` when caught by
`Pipeline.process_trade`), recorded as observed, and is not retried without stalling the boundary.
One exception: if the process stops or Redis fails before a delivered trade is saved, that trade can be delivered again
([#473](https://github.com/pselamy/polymarket-insider-tracker/issues/473)).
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
  boundary or open a new gap; an empty page with a continuation cursor keeps walking (except on a first start or a
  restart older than the horizon), and a terminal empty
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
  returning to `running`. After a transient failure while a gap is open, the state stays `degraded` until the gap
  closes, expires, or a new gap opens.

The 10-minute horizon is a retention and loss-detection bound: reachable depth per cycle is bounded to
up to 20 cursor pages of 1,000 rows (20,000 raw observations total), so the wall-clock span covered
depends on live trade rate, and an outage or high-volume burst can open a `possible-data-loss` gap before it
is 10 minutes old. The loss event itself is recorded only once the boundary is older than the horizon. Acquisition starts before the market-metadata crawl finishes; metadata only repairs
missing outcomes and enriches detection.

The CLOB crawl caches each page as it arrives and saves the cursor in Redis with the cache lifetime.
After an interruption, the next sync resumes from that cursor if it is still available. Markets
outside the cached pages can still be fetched individually for detection. Because `/health`
exposes a single `last_error` string, active faults follow a fixed severity order: (1) terminal
pipeline failure, (2) all Polygon RPC endpoints rejected (wallet profiling disabled), (3) active
CLOB metadata crawl failure (clears automatically after a completed listing), (4) single Polygon
RPC endpoint rejected while a fallback serves wallet reads, and (5) recoverable per-trade or
detector processing error.

The Python `TradePoller.status` property returns an `IngestionStatus` snapshot; its attributes are not top-level `/health` JSON keys (see `src/polymarket_insider_tracker/ingestor/trade_poller.py:138` and `:329`, and `ingestor/health.py:674`); `last_error` exists in both, and the one in `/health` is the pipeline's. The snapshot exposes the lifecycle state (`stopped`, `starting`, `running`, `degraded`, `possible-data-loss`, `failed`), last success
and last trade times, provider timestamp lag (freshness, not first-publication latency), duplicate and
invalid-row counts, and recent loss events; the ingestion metrics use the `polymarket_ingest_` prefix.
`POLYMARKET_WS_URL` is deprecated: it is accepted only with a WebSocket scheme, produces an actionable
warning at load and in `--config-check`, and is never used or reinterpreted as an HTTP source.

A bounded, aggregate-only live-safe smoke check is available on demand and never runs in tests or CI:

```bash
uv run --env-file .env python scripts/trades_smoke.py --live --window-seconds 5 --json
```

#### Custom Proxy Migration Note (Data API v2)

- **Breaking change for private v1-format proxies (`FR-021`, `PIT-DEC-006`)**: Previously, setting `POLYMARKET_TRADES_URL` to a custom HTTP(S) proxy whose path was not `/v2/trades` (for example `https://proxy.example.com/trades` or `http://localhost:8080/trades`) fell back to the legacy v1 JSON-array client. Every accepted HTTP(S) `POLYMARKET_TRADES_URL` now speaks the Data API v2 `{data, pagination}` envelope in both production acquisition and `scripts/trades_smoke.py`, while the retired official v1 route (`https://data-api.polymarket.com/trades`) remains rejected at configuration load.
- **Fail-closed behavior if a private proxy still serves v1 JSON arrays**: The tracker fails closed on the first acquisition cycle with terminal `incompatible-schema`, transitions ingestion to `failed`, leaves the durable Redis observation boundary untouched, delivers zero trades, marks `/ready` HTTP `503`, and exits with code `1`.
- **How to migrate**: Upgrade the proxy to serve the documented Data API v2 `{data, pagination}` envelope (supporting `taker_only`, `limit`, `start`, `end`, and `cursor`), or point `POLYMARKET_TRADES_URL` directly at `https://data-api.polymarket.com/v2/trades` (the default). If your proxy cannot yet be upgraded, remain on the prior revision until it is.

---

## Architecture

Simplified: size detection (market data from Gamma and CLOB) and wallet detection (the profiler) run side by side, and the
score waits for both.

```
Public trades query ──> Ingestor ──> Profiler ──> Detector ──> Alerter
(data-api, polled)     (poller)    (on-chain)   (scoring)   (Discord/TG)
        |                                |
   Redis boundary                   Polygon RPC
```

### Components

| Module | Purpose |
|--------|---------|
| `ingestor/` | Near-real-time trade poller (strict rows, durable Redis boundary, loss detection), CLOB and Gamma market-data clients, metadata sync and the health server |
| `profiler/` | On-chain Polygon wallet analysis, entity data, and best-effort funding-chain enrichment (research context only; does not affect live risk scores) |
| `detector/` | Size anomaly detection and risk scoring (operational) and pre-T027 low-activity proxy-wallet observation (`FreshWalletDetector`) |
| `alerter/` | Multi-channel dispatch (Discord webhooks, Telegram bot) with dedup |
| `storage/` | SQLAlchemy ORM + Alembic migrations (PostgreSQL) |
| `pipeline.py` | Orchestrator wiring all components together |
| `shutdown.py` | Graceful SIGTERM/SIGINT handling with cleanup callbacks |

---

## Development

- [Supported runtime](docs/supported-runtime.md): Python versions, operating systems and uv.
- [Verification profiles](docs/verification-profiles.md): the local checks and what each one covers.
- [Scoring contract](docs/scoring.md): signals, weights, thresholds and limits.
- [Recording plan](docs/recordings/README.md): a list of planned scenes; nothing is recorded yet.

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
Check the ingestion state in the logs. `degraded` means transient provider or Redis failures are being retried
with bounded backoff; `failed` means a terminal response (any HTTP status other than 200, 408, 425, 429 and
5xx, or an incompatible body) or an unusable saved checkpoint stopped acquisition and needs a configuration or provider-contract fix. A terminal ingestion worker failure stops the pipeline with exit code `1`. In `/health`, a quiet interval shows
`last_acquisition_time` advancing while `last_trade_time` does not. Run the live-safe smoke check above to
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
endpoint until restart. While a configured fallback serves wallet reads, that single-endpoint
refusal stays visible in `/health` `last_error` whenever no higher-priority fault is active
(terminal pipeline failure, all Polygon endpoints rejected, or an active CLOB metadata crawl
failure) and reappears automatically once a failing metadata crawl recovers. Size scoring can
continue if every configured endpoint rejects authentication. Wallet age is unknown because the
tracker has no first-transaction history source. A failed token balance lookup leaves the balance
unknown.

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

## Contributing

Open an issue or a pull request. [CONTRIBUTING.md](CONTRIBUTING.md) explains setup, tests and review.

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
