# Configuration

## CLI Options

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

## Exit Codes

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
| `DETECTOR_PERSIST_ASSESSMENTS` | No | `true` | Boolean; invalid values produce a boolean parsing validation error. Controls PostgreSQL writes of signal-bearing and detector-failure assessments, including in dry-run mode (see [Safe alert delivery](alert-data.md#safe-alert-delivery-and-deduplication)) |
| `LOG_LEVEL` | No | `INFO` | Logging level |
| `DRY_RUN` | No | `false` | Boolean; invalid values produce a boolean parsing validation error. Skip notification sends and Redis alert deduplication and ambiguity-claim writes; other persistence continues as described in [Safe alert delivery](alert-data.md#safe-alert-delivery-and-deduplication) |
| `HEALTH_HOST` | No | `0.0.0.0` | Non-blank health HTTP bind interface; unauthenticated endpoints are exposed on all interfaces by default. Set `127.0.0.1` for local-only access. |
| `HEALTH_PORT` | No | `8080` | Health check HTTP port. Accepted range: integer 1..65535. |

No Polymarket key is needed: the public trades query and CLOB REST APIs are public, and no credential is
ever sent to the trades endpoint. The Polygon endpoint is different: the default one may require an API key
(see [Troubleshooting](troubleshooting.md)).
