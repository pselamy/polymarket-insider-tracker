# Trade Ingestion

The tracker acquires trades by **near-real-time polling** of the documented Data API v2 public trades
query, not by push delivery. Every cycle (default every 5 seconds; steady-state single-page polling uses
2 requests per 10 seconds, or 0.67% of the published 300 requests per 10 seconds limit, and the
configurable 1-second minimum uses 10 requests per 10 seconds, or 3.33%) starts with one 1,000-row page
(`limit=1000`) using a strictly increasing, clock-safe client-enforced `end` cutoff (the provider
documents `start`/`end` for per-user queries only and does not document whether a changing `end`
affects shared caching on non-user `/v2/trades` queries; rows newer than the cycle's `end` are
deferred until a later cycle), and walks returned continuation cursors up to 20 pages (20,000 raw observations per
cycle, with no `offset`-based recovery request). Every physical attempt—each cursor page and each retry—is
bounded by a local rolling ceiling of 30 attempt starts per 10 seconds (10% of the published 300/10 s
limit). The poller validates and sorts rows on the client, de-duplicates by a composite observation
identity, and—for a single running tracker instance per Redis boundary namespace—delivers each new
observation to the detection pipeline **at most once**, oldest first (`PIT-DEC-008`; running two
processes against the same Redis namespace without coordination can deliver a trade twice): exact
repeats are suppressed, while a trade whose downstream callback fails is logged, counted in
`callback_errors` (or surfaced as a processing error in `/health` `last_error` when caught by
`Pipeline.process_trade`), recorded as observed, and is not retried without stalling the boundary.
Each observation's identity is saved to Redis before the callback is invoked, so a failed Redis write
degrades the cycle and retries on the next cycle without delivering the trade twice; if the process
stops between saving the identity and completing the callback, at most that one in-flight observation
is lost on restart rather than delivered again.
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
exposes a single `last_error` string, active faults follow a fixed severity order: (1) all Polygon
RPC endpoints rejected (wallet profiling disabled), (2) active CLOB metadata crawl or Gamma
volume refresh failure (clears automatically after recovery), (3) single Polygon RPC endpoint
rejected while a fallback serves wallet reads, and (4) most recent pipeline worker, persistence,
detector, or trade error.

The Gamma 24-hour volume refresh runs on a 180-second cycle with a 50-page round budget. Each round
starts with the volume-ranked active-market listing (`GET /markets`, 21 pages of 100 rows, offsets 0
through 2,000, up to 5 concurrent requests) covering up to the top 2,100 active markets. The
remaining 29 pages (up to 2,900 rows) rotate sequentially through other open markets with keyset
pagination (`GET /markets/keyset`, `limit=100`, `closed=false`) during the 180-second pause between
ranked refreshes, saving each completed page to Redis before advancing the cursor (1,200-second TTL)
and preserving the last committed cursor if time runs out or the round stops. Ranked observations
stored in a round take precedence over duplicates from keyset in the same round. Markets outside
the top 2,100 can exceed the 600-second freshness window or expire after 1,200 seconds between
visits; see the
[Gamma coverage limits](../specs/004-truthful-detection-contract/data-model.md#gamma-keyset-listing-443).

The Python `TradePoller.status` property returns an `IngestionStatus` snapshot; its attributes are not top-level `/health` JSON keys (see `src/polymarket_insider_tracker/ingestor/trade_poller.py:138` and `:329`, and `ingestor/health.py:674`); `last_error` exists in both, and the one in `/health` is the pipeline's. The snapshot exposes the lifecycle state (`stopped`, `starting`, `running`, `degraded`, `possible-data-loss`, `failed`), last success
and last trade times, provider timestamp lag (freshness, not first-publication latency), duplicate and
invalid-row counts, and recent loss events; the ingestion metrics use the `polymarket_ingest_` prefix.
`POLYMARKET_WS_URL` is deprecated: it is accepted only with a WebSocket scheme, produces an actionable
warning at load and in `--config-check`, and is never used or reinterpreted as an HTTP source.

## Live smoke check

A bounded, aggregate-only live-safe smoke check is available on demand and never runs in tests or CI:

```bash
uv run --env-file .env python scripts/trades_smoke.py --live --window-seconds 5 --json
```
