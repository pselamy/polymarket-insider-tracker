# Interface Contract: Trades URL Envelope & Truthful Ingestion Mechanics

**Feature**: `specs/005-readme-promised-cli`
**Date**: 2026-12-14
**Governing Requirements**: `FR-020`, `FR-021`, `FR-022`, `FR-033`, `FR-033a`, `FR-033b`, `FR-034`

---

## 1. `POLYMARKET_TRADES_URL` v2-Envelope Contract (`FR-021`)

### 1.1 Configuration Validation (Unchanged from `4380f24`)

- Default when `POLYMARKET_TRADES_URL` is unset: `https://data-api.polymarket.com/v2/trades` (`src/polymarket_insider_tracker/endpoints.py:16`, `src/polymarket_insider_tracker/config.py:287-291`).
- Retired official v1 route (`https://data-api.polymarket.com/trades` across trailing slashes, query strings, plain `http`, explicit default ports `:80`/`:443`, uppercase host, trailing dots, or userinfo): **rejected at configuration load** by `reject_v1_trades_url` (`src/polymarket_insider_tracker/endpoints.py:23-68`) with the value-free migration message naming `https://data-api.polymarket.com/v2/trades` (exit code `2`, `stderr`, zero secret echo).
- Every other syntactically valid HTTP(S) URL (including custom proxies on `/v2/trades`, `/trades`, prefixed paths such as `/polymarket/v2/trades`, loopback hosts, or non-default ports): **accepted** by `PolymarketSettings` (`src/polymarket_insider_tracker/config.py:100-108,123-125,287-291`, `tests/test_trades_v2_config.py:99-118`).

### 1.2 Runtime & Live-Smoke Envelope Selection (New in 005)

At baseline `4380f24`, `uses_v2_envelope(url)` (`src/polymarket_insider_tracker/ingestor/acquisition.py:76,85-87`) returned `True` only when `urlsplit(url).path.rstrip("/") == "/v2/trades"`, causing `make_trades_source` (`acquisition.py:349-378`) and `make_smoke_source` (`src/polymarket_insider_tracker/ingestor/v2_smoke.py:94-135`) to route custom proxies mounted on other paths to the legacy v1 JSON-array `TradesSourceClient`.

In feature `005`:

1. **Production acquisition (`make_trades_source`)**: Every accepted HTTP(S) `POLYMARKET_TRADES_URL` — regardless of URL path — constructs `V2TradesSource` (`src/polymarket_insider_tracker/ingestor/acquisition.py:190-378`) speaking the documented Data API v2 `{data, pagination}` envelope and v2 query parameters (`taker_only=false` / `taker_only=true`, `limit=1000`, `start`, `end`, `cursor`).
2. **Live smoke check (`make_smoke_source`)**: Every accepted HTTP(S) `POLYMARKET_TRADES_URL` — regardless of URL path — constructs `(V2SmokeSource(...), V2_PAGE_LIMIT)` (`V2_PAGE_LIMIT = 1000`; `src/polymarket_insider_tracker/ingestor/v2_smoke.py:55-135`).
3. **Helper cleanup (Vulture safety)**:
   - `uses_v2_envelope(url)` in `acquisition.py` either becomes `return not is_official_v1_trades_url(url)` (if retained for callers importing it) or is removed if unused; `V2_TRADES_PATH` (`acquisition.py:76`) is removed if unreferenced so Vulture reports zero dead code.
   - `TradesSourceClient` (`src/polymarket_insider_tracker/ingestor/trades_source.py:176`) remains the base class of `V2SmokeSource` (`v2_smoke.py:55`) and retains its unit/redaction tests (`tests/ingestor/test_trades_source.py`, `tests/test_redaction.py`).
4. **Fail-closed schema enforcement**: If a custom proxy responds with a v1 JSON array (`[...]`) or any JSON object not conforming to `{data, pagination}`:
   - `V2TradesSource._walk` (`acquisition.py:278-285`) raises `TradesTerminalError(..., reason="incompatible-schema")`.
   - `V2SmokeSource._parse_success` (`v2_smoke.py:81-88`) raises `TradesTerminalError(..., status=200, reason="incompatible-schema")`.
   - `TradePoller._acquire_and_process` (`src/polymarket_insider_tracker/ingestor/trade_poller.py:427-435,448-458,850-854`) catches `TradesTerminalError` before `_process` / any `self.boundary.advance(...)` call, transitions `IngestionState` to `FAILED`, preserves the Redis observation boundary unadvanced, prevents further poll cycles, marks `/ready` HTTP `503`, and triggers pipeline error exit (`EXIT_ERROR = 1`).

### 1.3 Principle V Migration Note (Custom v1 Proxies)

See the [public migration instructions](../../../docs/migration-notes.md#custom-proxy-migration-to-data-api-v2).

> **Breaking change for custom v1 proxies (authorized by `FR-021`, owner clarification 2026-12-13, `PIT-DEC-006`)**:
> Previously, setting `POLYMARKET_TRADES_URL` to a custom HTTP(S) proxy whose path was not `/v2/trades` (for example `https://proxy.example.com/trades` or `http://localhost:8080/trades`) fell back to the legacy v1 JSON-array client.
> Starting in feature 005, **every** accepted `POLYMARKET_TRADES_URL` speaks the Data API v2 `{data, pagination}` envelope.
> - **What happens if you have not upgraded your private proxy**: The tracker fails closed on the first acquisition cycle with terminal `incompatible-schema`, transitions ingestion to `failed`, leaves the durable Redis boundary untouched, and exits with code `1`.
> - **How to migrate**: Upgrade the proxy to serve the documented Data API v2 `{data, pagination}` envelope (supporting `taker_only`, `limit`, `start`, `end`, and `cursor`), or point `POLYMARKET_TRADES_URL` directly at `https://data-api.polymarket.com/v2/trades` (the default). If your proxy cannot yet be upgraded, remain on the prior revision until it is.

---

## 2. Truthful Trade-Ingestion Documentation Alignment (`FR-033`, `FR-033a`, `FR-033b`, `FR-034`, `FR-022`)

The public [trade ingestion reference](../../../docs/trade-ingestion.md) owns the runtime v2
cursor-walk documentation. [Troubleshooting](../../../docs/troubleshooting.md) links to its walk
limits. `.env.example` and `config.py` also describe the request budget. The historical README
locations below identify the 005 baseline at `4380f24`; the current published limit is 300 requests
per 10 seconds, as verified by the drift tests.

| Area | Current Text (`4380f24`) | Verified Runtime Code | Required Documentation / Description Update |
|---|---|---|---|
| Page size & walk depth (`FR-033`, `FR-033b`) | `README.md:150,159-160,164-165,309`: "one full 10,000-row page", "recovery page (`offset=10000`)", "two 10,000-row pages (roughly five to seven minutes at observed rates)" | `v2_page.py:25` (`V2_PAGE_LIMIT = 1_000`), `v2_cursor_walk.py:49-50,136-160,200-220` (`MAX_WALK_PAGES = 20`, up to `20,000` raw rows per cycle), `acquisition.py:248-256` (`fetch_recovery` is a no-op) | State clearly: each cycle performs a bounded v2 cursor walk of up to **20 pages of 1,000 rows (`20,000` raw observations)** with no `offset=10000` recovery fetch; remove the unsubstantiated "five to seven minutes" wall-clock claim and state that wall-clock span depends on live trade rate and can trigger a loss event before the 10-minute (`600 s`) horizon during high-volume bursts. |
| Request-rate budget (`FR-033`, `FR-033a`) | `README.md:149-150`, `.env.example:32`, `config.py:300`: "about 1% of the published limit of 200 requests per 10 seconds; the configurable 1-second minimum stays at 5%" | `_attempt_budget.py:23-24,81-98,136-146` (`AttemptBudget`: `30` physical attempt starts per `10` seconds = `15%` of `200/10 s`), wired at `acquisition.py:215,261-269` | State clearly: steady-state single-page cycles use 2 requests / 10 s at the 5 s default and 10 requests / 10 s at the 1 s minimum, while multi-page catch-up walks (up to 20 pages) and transient retries are bounded by a rolling `30`-attempt-starts-per-`10`-seconds budget (`10%` of the published `300/10 s` limit). At the published `300/10 s` limit, steady-state use is `0.67%` at the default interval and `3.33%` at the minimum. The source description and `.env.example` comment must agree. |
| Query parameter spelling (`FR-022`) | `README.md:154`: `(`takerOnly=false`)` | `v2_page.py:98-99`: sends `taker_only=false` / `taker_only=true` | Update `README.md:154` to `taker_only=false` (matching `V2PageRequest.params()`). |
| Delivery guarantee on callback error (`FR-034`, `PIT-DEC-008`) | `README.md:153`: "delivers each new observation to the detection pipeline exactly once, oldest first" | `trade_poller.py:742-780` (`_deliver_one` catches callback `Exception`, increments `callback_errors`, and still records the identity and advances the boundary; pinned by `tests/ingestor/test_trade_poller.py:345-365`) | Update `README.md:153` to state **at-most-once** delivery, oldest first (`PIT-DEC-008`): exact repeats are suppressed, while a per-observation downstream callback error is logged, counted in `callback_errors`, and surfaced in `/health` `last_error` without retrying that observation or stalling the boundary. |
