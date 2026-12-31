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

**Polygon RPC availability**

The default RPC (`https://polygon-rpc.com`) may reject anonymous requests. Set `POLYGON_RPC_URL`
in `.env` to the authenticated endpoint URL supplied by your Polygon RPC provider. The tracker
logs the setting name and HTTP status once when an endpoint returns 401 or 403 and skips that
endpoint until restart. While a configured fallback serves wallet reads, that single-endpoint
refusal stays visible in `/health` `last_error` whenever no higher-priority fault is active (all
Polygon endpoints rejected or an active CLOB metadata crawl failure) and reappears automatically
once a failing metadata crawl recovers. Size scoring can continue if every configured endpoint
rejects authentication. Wallet age is unknown because the tracker has no first-transaction history
source. A failed token balance lookup leaves the balance unknown.

After five failed attempts at a retryable HTTP request (about two seconds of backoff
for fast HTTP 503 responses), the primary can pause for up to 60 seconds. If no fallback
can serve the lookup, uncached transaction-count and native-balance reads fail during
that pause, even if the primary has recovered. The tracker skips the fresh-wallet observation
for affected trades, and `/health` can show the wallet profiling error. Size scoring continues.

PublicNode (`https://polygon-bor-rpc.publicnode.com`) and Tenderly
(`https://polygon.gateway.tenderly.co`) are proposed alternatives. Using either requires the
repository owner’s approval and separate, bounded qualification. The runtime default and sample
configuration keep their existing addresses.
