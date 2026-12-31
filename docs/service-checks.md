# Service checks

The [five-minute foundation check](../specs/005-readme-promised-cli/contracts/configuration-and-operations.md#5-clean-checkout-foundation-quick-start-timing-protocol-nfr-004)
starts at `uv sync` and excludes cloning, installing uv and Python, and downloading the first
PostgreSQL and Redis images. The check contacts no market, chain or notification service.

Follow [Run it on live data](../README.md#run-it-on-live-data) through `docker compose up`, then run
`docker compose ps` to see the service status. The checked-in `uv.lock` pins the dependencies.
Installing with pip is unsupported.

## Verify services and migrations safely

```bash
uv run --env-file .env python scripts/runtime_services.py --phase all
```

This probes PostgreSQL and Redis, then runs upgrade → downgrade → upgrade against a disposable
loopback database. Once the database is created, the script attempts to remove it even if a step fails, and it
never downgrades or drops the normal application database named in `.env`. To complete the foundation check, then run the
application database upgrade and config check shown in the README.

The [`services` profile](verification-profiles.md) also runs the shared Redis behavioral contract
(`tests/integration/test_redis_contract.py`), service-backed journeys and the story gate. The Redis
contract compares `fakeredis`, used by unit tests, with the real service for the operations it covers.

The service-backed journeys run against a disposable empty Redis database (leaving the configured
Redis database and any saved tracker checkpoint untouched) and delete their temporary keys on exit.
The story gate uses Redis database 13. It stops without changing anything if that database already
holds keys, and empties it after each story.

Both check for keys only before they start: anything another program writes to one of these databases during
the run is deleted. Do not start a tracker or another program on an unused database of the same
Redis, or on database 13, while the profile runs. A run that is killed can leave its test keys behind;
if the story gate then refuses to start, delete them from database 13 yourself.

## Health and observability endpoints

When running, the tracker serves HTTP health and metrics endpoints on `--health-port` (default `8080` or `HEALTH_PORT`). The server is **unauthenticated** and `HEALTH_HOST` defaults to `0.0.0.0`, binding all interfaces: anyone with network access can read the endpoint data below. For local hardening, set `HEALTH_HOST=127.0.0.1` in `.env`, or restrict access with a firewall or network policy.

- **`/live`**: HTTP 200 `{"live": true}` while the event loop runs.
- **`/ready`**: JSON includes `ready`, component names and statuses when checks are registered, and a `reason` on failure. HTTP 200 `{"ready": true, "components": {...}}` when PostgreSQL, Redis, and trade acquisition can make progress; HTTP 503 when a required dependency is unavailable, ingestion has terminally failed, or the trade source has no recent successful acquisition (a source that never connected — or whose last completed fetch is older than the staleness threshold — is `down`, not ready). A recoverable `degraded` or `possible-data-loss` source with fresh successful acquisitions stays ready but is reported as `"degraded"` in the components summary with its error in `/health`.
- **`/health`**: HTTP 503 when `status` is `unhealthy`, otherwise 200. JSON includes `status`, `uptime_seconds`, `last_acquisition_time`, `last_trade_time`, `acquisition_freshness_seconds`, `trade_freshness_seconds`, `total_events_received`, `total_events_per_second`, `components` (status, latency and last error), `streams` (status, event count, rate, last event time and last error), `last_error`, `timestamp`, the pipeline `alert_path` (`status`, `threshold`, `ceiling`, `wallet_group_status`, `wallet_age_source`), and `alert_channels` (per-channel circuit breaker state: `is_open`, `failure_count`, `half_open_attempts`, `last_failure`, and `next_retry_at`, the earliest timestamp when the next qualifying alert may probe recovery). An open alert-channel circuit marks `/health` `degraded` (HTTP 200) without failing `/ready`, and clears automatically once a recovery probe succeeds on a subsequent qualifying alert; because probes are alert-driven rather than timer-driven, in a quiet market with no qualifying alerts `/health` stays `degraded` and `next_retry_at` can lie in the past until a qualifying alert arrives. It reports component statuses (`up`, `down`, `degraded`), probe latencies, successful-acquisition timestamps, and quiet-period indicators.
  A Polygon authentication error takes priority in the top-level `last_error` and stays until
  restart. Otherwise `last_error` shows an active CLOB metadata crawl error until a listing
  completes, or the most recent worker or per-trade processing error (`null` when none). URLs and
  error text are centrally redacted to keep credentials out of health output and logs.
- **`/metrics`**: Prometheus default process, Python and platform metrics plus registered application metrics: `polymarket_events_total`, `polymarket_events_per_second`, `polymarket_stream_status`, `polymarket_last_event_timestamp`, `polymarket_event_latency_seconds`, `polymarket_health_status`, `polymarket_ingest_state`, `polymarket_ingest_requests_total`, `polymarket_ingest_rows_total`, `polymarket_ingest_boundary_timestamp_seconds`, `polymarket_ingest_provider_lag_seconds`, `polymarket_ingest_page_span_seconds`, `polymarket_ingest_loss_events_total`, and `polymarket_ingest_request_duration_seconds` (with Prometheus histogram and counter series). The overall-health gauge is computed from the same combined snapshot as `/health`, so the two can never disagree about the same state.

## Docker services

| Service | Port | Description |
|---------|------|-------------|
| PostgreSQL 15 | 5432 | Primary database |
| Redis 7 | 6379 | Caching, ingestion boundary and alert deduplication state |
| Adminer | 8081 | Database admin UI (optional, `--profile tools`) |
| RedisInsight | 5540 | Redis admin UI (optional, `--profile tools`) |
