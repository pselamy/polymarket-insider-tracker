# Troubleshooting

**No trades received**
Check the ingestion state in the logs. `degraded` means transient provider or Redis failures are being retried
with bounded backoff; `failed` means a terminal response (any HTTP status other than 200, 408, 425, 429 and
5xx, or an incompatible body) or an unusable saved checkpoint stopped acquisition and needs a configuration or provider-contract fix. A terminal ingestion worker failure stops the pipeline with exit code `1`. In `/health`, a quiet interval shows
`last_acquisition_time` advancing while `last_trade_time` does not. Run the [live smoke check](trade-ingestion.md#live-smoke-check) to
confirm reachability and schema compatibility.

**`possible-data-loss` in the logs**
The [bounded v2 cursor walk](trade-ingestion.md#trade-ingestion) found new observations but could
not prove continuity. This can happen when more rows were published since the last checkpoint than
one cycle can fetch, or when pagination stops before the tracker reaches that checkpoint. Investigate the
recorded interval rather than assuming coverage.

**`POLYMARKET_WS_URL` deprecation warning**
The WebSocket setting is no longer used. Remove it and configure the `POLYMARKET_TRADES_*` settings.

**Connection timeout / DNS errors**
Verify `https://data-api.polymarket.com` is reachable from your network.

**Database migration errors**
Ensure PostgreSQL is healthy with `docker compose ps` and that `.env` contains a loopback
`postgresql+psycopg://` `DATABASE_URL` matching the Compose credentials. Run
`uv run --env-file .env python scripts/runtime_services.py --phase probe` before
[upgrading the database](../README.md#run-it-on-live-data). See the
[PostgreSQL driver migration note](migration-notes.md#postgresql-driver) for legacy URLs.

**Wallet data missing, or rate limiting on Polygon RPC**
The default RPC (`https://polygon-rpc.com`) may require an API key and may have low rate limits: it answered HTTP 401 to every
request in the project's live run of December 20, 2026 ([#437](https://github.com/pselamy/polymarket-insider-tracker/issues/437)).
Set `POLYGON_RPC_URL` in `.env` to the authenticated endpoint URL supplied by your Polygon RPC provider.
`POLYGON_FALLBACK_RPC_URL` is used only after a JSON-RPC level error from the primary endpoint. HTTP errors, refused connections
and timeouts do not lead to it, and an HTTP 401 or 403 switches wallet profiling off ([#468](https://github.com/pselamy/polymarket-insider-tracker/issues/468)).
